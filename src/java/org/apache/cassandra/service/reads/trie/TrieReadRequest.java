/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.reads.AlwaysSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Stateful coordinator request tracker for one parallel trie read RPC wave.
///
/// Supports separate asynchronous [#start(boolean)] and blocking [#await()] phases so single-partition `IN`
/// groups and multi-range queries can dispatch multiple requests concurrently, or a task that runs once the responses
/// decide the request ([#whenDecided(Runnable)]), handles local and remote callbacks,
/// speculative read retries, coordinator warning aggregation, and clean release of pooled off-heap responses.
final class TrieReadRequest
{
    private static final Logger logger = LoggerFactory.getLogger(TrieReadRequest.class);

    private static final List<MessageFlag> READ_FLAGS_BASE =
        Collections.singletonList(MessageFlag.CALL_BACK_ON_FAILURE);
    private static final List<MessageFlag> READ_FLAGS_WITH_WARNINGS =
        Collections.unmodifiableList(Arrays.asList(MessageFlag.CALL_BACK_ON_FAILURE, MessageFlag.TRACK_WARNINGS));

    static final long NO_SPECULATION = Long.MAX_VALUE;

    /// What the responses are used for.
    enum ResponseUse
    {
        /// They are merged, or compared and then merged if they differ.
        MERGED,
        /// They are only compared, so they are projected (see [TrieReadCommand#isProjected]). If they differ, others are read.
        COMPARED,
        /// The first one is used as it is.
        SINGLE,
        /// Like `SINGLE`, but only the number of rows is used and what a further read needs to continue after them.
        COUNT
    }

    enum SpeculationMode
    {
        NONE,
        ALWAYS,
        DYNAMIC,
        LOG_INSUFFICIENT;

        static SpeculationMode of(SpeculativeRetryPolicy retryPolicy,
                                  ReplicaPlan.ForTokenRead replicaPlan,
                                  ConsistencyLevel cl)
        {
            if (retryPolicy.equals(NeverSpeculativeRetryPolicy.INSTANCE) || cl == ConsistencyLevel.EACH_QUORUM)
                return NONE;
            boolean hasUncontacted = replicaPlan.contacts().size() < replicaPlan.readCandidates().size();
            if (retryPolicy.equals(AlwaysSpeculativeRetryPolicy.INSTANCE) && replicaPlan.contacts().size() > replicaPlan.readQuorum())
                return ALWAYS;
            if (hasUncontacted)
                return DYNAMIC;
            return cl != ConsistencyLevel.ALL ? LOG_INSUFFICIENT : NONE;
        }
    }

    static final class ParallelReadResult
    {
        final List<Replica> replicas;
        final TrieReadResponse[] responses;

        ParallelReadResult(List<Replica> replicas, TrieReadResponse[] responses)
        {
            this.replicas = replicas;
            this.responses = responses;
        }

        void releaseAll()
        {
            for (int i = 0; i < responses.length; i++)
            {
                if (responses[i] != null)
                    responses[i].release();
            }
        }
    }

    private final List<Replica> replicas;
    private final List<ReadCommand> initialCommands;
    private final Verb verb;
    private final Verb internalRespVerb;
    private final ConsistencyLevel cl;
    private final int blockFor;
    private final int required;
    private final boolean requireData;
    private final ResponseUse responseUse;
    @Nullable
    private final ColumnFamilyStore cfs;
    @Nullable
    private final ReplicaPlan.ForTokenRead tokenPlan;
    private final ReadCommand baseCommand;
    private final SpeculationMode speculationMode;
    private final Dispatcher.RequestTime requestTime;
    private final long deadlineNanos;

    // Guarded by `this`.
    private final TrieReadResponse[] results;
    private final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
    private int received;
    private int failed;
    private int dataReceived;
    private int dispatched;
    private boolean finished;
    @Nullable
    private Runnable onDecided;
    private boolean speculationPending;
    @Nullable
    private Throwable localError;
    @Nullable
    private WarningContext warningContext;
    private boolean speculated;
    private boolean speculationChecked;

    @Nullable
    private final RequestSensors requestSensors = RequestTracker.instance.get();
    private final ExecutionTimeSensorAccumulator executionTimes;

    TrieReadRequest(List<Replica> initialReplicas,
                    List<ReadCommand> initialCommands,
                    Verb verb,
                    ConsistencyLevel cl,
                    int blockFor,
                    boolean requireData,
                    ResponseUse responseUse,
                    @Nullable ColumnFamilyStore cfs,
                    @Nullable ReplicaPlan.ForTokenRead tokenPlan,
                    ReadCommand baseCommand,
                    SpeculationMode speculationMode,
                    Dispatcher.RequestTime requestTime,
                    long deadlineNanos)
    {
        int initialCount = initialReplicas.size();
        int maxSlots = initialCount + (speculationMode == SpeculationMode.DYNAMIC ? 1 : 0);
        this.replicas = new ArrayList<>(maxSlots);
        this.replicas.addAll(initialReplicas);
        this.initialCommands = initialCommands;
        this.verb = verb;
        this.internalRespVerb = verb == Verb.TRIE_RANGE_REQ ? Verb.TRIE_RANGE_RSP : Verb.TRIE_READ_RSP;
        this.cl = cl;
        this.blockFor = blockFor;
        this.required = Math.min(maxSlots, Math.max(1, blockFor));
        this.executionTimes = new ExecutionTimeSensorAccumulator(required);
        this.requireData = requireData;
        this.responseUse = responseUse;
        this.cfs = cfs;
        this.tokenPlan = tokenPlan;
        this.baseCommand = baseCommand;
        this.speculationMode = speculationMode;
        this.requestTime = requestTime;
        this.deadlineNanos = deadlineNanos;
        this.results = new TrieReadResponse[maxSlots];
        this.speculated = speculationMode == SpeculationMode.ALWAYS;
    }

    static TrieReadRequest simple(List<Replica> replicas,
                                  List<ReadCommand> commands,
                                  Verb verb,
                                  ConsistencyLevel cl,
                                  int blockFor,
                                  ResponseUse responseUse,
                                  ReadCommand baseCommand,
                                  Dispatcher.RequestTime requestTime,
                                  long deadlineNanos)
    {
        return new TrieReadRequest(replicas, commands, verb, cl, blockFor, true, responseUse,
                                   null, null, baseCommand, SpeculationMode.NONE, requestTime, deadlineNanos);
    }

    /// Whether the responses are projected, so that they can only be compared.
    boolean isProjected()
    {
        return responseUse == ResponseUse.COMPARED;
    }

    /// Dispatches remote replicas first, then local replicas. A local read of one partition runs on the calling thread if
    /// the read stage has room for it, as in [org.apache.cassandra.service.reads.AbstractReadExecutor]. Pass
    /// `allowInlineLocal = false` when starting several concurrent requests so a local read does not delay dispatching
    /// sibling requests. Local range reads always run on the read stage, so that the caller can time out.
    void start(boolean allowInlineLocal)
    {
        int initialCount = initialCommands.size();
        try
        {
            for (int i = 0; i < initialCount; i++)
            {
                Replica replica = replicas.get(i);
                if (!replica.isSelf())
                    dispatchSlot(i, replica, initialCommands.get(i), false);
            }
            for (int i = 0; i < initialCount; i++)
            {
                Replica replica = replicas.get(i);
                if (replica.isSelf())
                    dispatchSlot(i, replica, initialCommands.get(i), allowInlineLocal);
            }
        }
        catch (Throwable t)
        {
            cancelAndRelease();
            throw t;
        }
    }

    /// Cancels this request and releases the pooled responses it still holds.
    void cancelAndRelease()
    {
        TrieReadResponse[] toRelease;
        synchronized (this)
        {
            finished = true;
            onDecided = null;
            toRelease = Arrays.copyOf(results, results.length);
            Arrays.fill(results, null);
            notifyAll();
        }
        releaseArray(toRelease);
    }

    /// Leaves speculation to a caller that waits with [#whenDecided(Runnable)]: [#await()] doesn't speculate, and if
    /// `speculates`, failures that a speculative retry can make up for don't decide the request before [#speculate()].
    synchronized void leaveSpeculationToCaller(boolean speculates)
    {
        speculationChecked = true;
        speculationPending = speculates && speculationMode == SpeculationMode.DYNAMIC;
    }

    /// Runs `task` once the request is decided: satisfied, failed or ended by [#expire()]. It runs on the thread that
    /// decides the request, without holding the monitor; if the request is decided already, on the next to call
    /// [#checkDecided()]. Responses that arrive later are not kept, and [#await()] returns the result without waiting.
    /// Another thread may wait in `await()` before the request is decided. Once that has returned, or the request is
    /// cancelled, there is nothing left to run.
    synchronized void whenDecided(Runnable task)
    {
        if (!finished)
            onDecided = task;
    }

    /// Runs the task of [#whenDecided(Runnable)] if the request is decided.
    void checkDecided()
    {
        runIfDecided(false);
    }

    /// Decides a request that [#whenDecided(Runnable)] waits for at the deadline.
    void expire()
    {
        runIfDecided(true);
    }

    private void runIfDecided(boolean expired)
    {
        Runnable task;
        synchronized (this)
        {
            if (onDecided == null || !(expired || isDecidedLocked()))
                return;
            finished = true;
            task = onDecided;
            onDecided = null;
            notifyAll();
        }
        task.run();
    }

    private boolean isDecidedLocked()
    {
        return isSatisfiedLocked() || (dispatched + (speculationPending ? 1 : 0) - failed) < required;
    }

    synchronized boolean isSatisfied()
    {
        return isSatisfiedLocked();
    }

    /// Whether the digests of the responses have to be compared to resolve them (see [#needsFurtherRead]).
    boolean comparesDigests()
    {
        return blockFor != 1 && isSatisfied();
    }

    /// Whether the responses of a decided request can't be used as they are, so that resolving them may read from the
    /// replicas again. Another thread may take and release the responses meanwhile.
    boolean needsFurtherRead()
    {
        List<TrieReadResponse> responses = new ArrayList<>();
        synchronized (this)
        {
            if (!isSatisfiedLocked())
                return false;
            for (TrieReadResponse response : results)
            {
                if (response != null)
                {
                    response.retain();
                    responses.add(response);
                }
            }
        }
        try
        {
            return !responses.isEmpty() && !TrieCoordinatorExecutor.areUsable(responses, isProjected(), blockFor, baseCommand);
        }
        finally
        {
            for (int i = 0; i < responses.size(); i++)
                responses.get(i).release();
        }
    }

    /// Evaluates dynamic speculation before blocking for full quorum completion, so a batch of
    /// concurrent partition requests can fire speculative retries together after one delay.
    void maybeSpeculateBeforeAwait()
    {
        boolean alreadySatisfied;
        synchronized (this)
        {
            if (speculationChecked)
                return;
            speculationChecked = true;
            alreadySatisfied = isSatisfiedLocked();
        }
        if (!alreadySatisfied && waitsToSpeculate())
        {
            try
            {
                maybeSpeculate();
            }
            catch (Throwable t)
            {
                cancelAndRelease();
                throw t;
            }
        }
    }

    private boolean waitsToSpeculate()
    {
        return cfs != null
               && (speculationMode == SpeculationMode.DYNAMIC || speculationMode == SpeculationMode.LOG_INSUFFICIENT);
    }

    /// Waits for quorum completion (running dynamic speculation if configured), updates coordinator warnings,
    /// and returns the owned responses or throws [ReadTimeoutException] / [ReadFailureException].
    ParallelReadResult await()
    {
        try
        {
            maybeSpeculateBeforeAwait();

            boolean alreadyDecided;
            synchronized (this)
            {
                alreadyDecided = finished || isSatisfiedLocked();
            }
            if (!alreadyDecided)
                awaitUntil(deadlineNanos, false);
        }
        catch (Throwable t)
        {
            cancelAndRelease();
            throw t;
        }

        int finalReceived;
        boolean hasData;
        boolean hasSpeculated;
        Map<InetAddressAndPort, RequestFailureReason> failureSnapshot;
        Throwable unexpectedLocalErr;
        WarningContext warnings;
        TrieReadResponse[] snapshot;
        synchronized (this)
        {
            finished = true;
            finalReceived = received;
            hasData = dataReceived > 0;
            hasSpeculated = speculated;
            failureSnapshot = new HashMap<>(failures);
            unexpectedLocalErr = localError;
            warnings = warningContext;
            snapshot = Arrays.copyOf(results, replicas.size());
            Arrays.fill(results, null);
        }

        WarningsSnapshot warningsSnapshot = null;
        if (warnings != null)
        {
            warningsSnapshot = warnings.snapshot();
            if (!warningsSnapshot.isEmpty())
                CoordinatorWarnings.update(baseCommand, warningsSnapshot);
        }

        boolean satisfied = finalReceived >= required && (!requireData || hasData);
        if (!satisfied)
        {
            releaseArray(snapshot);
            if (warningsSnapshot != null)
                warningsSnapshot.maybeAbort(baseCommand, cl, finalReceived, blockFor, hasData, failureSnapshot);

            if (unexpectedLocalErr != null)
            {
                if (unexpectedLocalErr instanceof RuntimeException)
                    throw (RuntimeException) unexpectedLocalErr;
                throw new RuntimeException(unexpectedLocalErr);
            }

            boolean timedOut = failureSnapshot.isEmpty() || RequestCallback.isTimeout(failureSnapshot);
            if (!timedOut)
                throw new ReadFailureException(cl, finalReceived, blockFor, hasData, failureSnapshot);

            if (hasSpeculated && cfs != null)
                cfs.metric.speculativeFailedRetries.inc();
            throw new ReadTimeoutException(cl, finalReceived, blockFor, hasData);
        }

        return new ParallelReadResult(replicas, snapshot);
    }

    private void maybeSpeculate()
    {
        long specDeadline = speculationTime();
        if (specDeadline == NO_SPECULATION)
            return;

        awaitUntil(Math.min(specDeadline, deadlineNanos), speculationMode == SpeculationMode.DYNAMIC);
        speculateIfNeeded();
    }

    /// Returns when to speculate if the request isn't satisfied, or [#NO_SPECULATION].
    long speculationTime()
    {
        if (!waitsToSpeculate())
            return NO_SPECULATION;

        long sampleLatencyNanos = MICROSECONDS.toNanos(cfs.sampleReadLatencyMicros);
        long nowPrecise = MonotonicClock.Global.preciseTime.now();
        if (sampleLatencyNanos > baseCommand.getTimeout(NANOSECONDS)
            || nowPrecise + sampleLatencyNanos > requestTime.clientDeadline())
        {
            return NO_SPECULATION;
        }

        return requestTime.startedAtNanos() + sampleLatencyNanos;
    }

    /// Speculates for a request that isn't decided yet (see [#leaveSpeculationToCaller]). Does nothing for a request that
    /// doesn't wait to speculate, as others of the same read may. The caller calls [#checkDecided()] afterwards, as a
    /// failure can now be final.
    void speculate()
    {
        try
        {
            if (waitsToSpeculate())
                speculateIfNeeded();
        }
        finally
        {
            synchronized (this)
            {
                speculationPending = false;
                notifyAll();
            }
        }
    }

    private void speculateIfNeeded()
    {
        boolean dynamic = speculationMode == SpeculationMode.DYNAMIC;
        boolean needMore;
        boolean haveData;
        boolean stillPossibleWithExtra;
        synchronized (this)
        {
            needMore = !finished && !isSatisfiedLocked();
            haveData = dataReceived > 0;
            stillPossibleWithExtra = (dispatched + (dynamic ? 1 : 0) - failed) >= required;
        }

        if (!needMore || !stillPossibleWithExtra || Clock.Global.nanoTime() >= deadlineNanos)
            return;

        if (speculationMode == SpeculationMode.LOG_INSUFFICIENT)
        {
            cfs.metric.speculativeInsufficientReplicas.inc();
            return;
        }

        if (tokenPlan == null)
            return;

        Replica extra = haveData
                        ? tokenPlan.firstUncontactedCandidate(r -> true)
                        : tokenPlan.firstUncontactedCandidate(Replica::isFull);
        if (extra == null)
        {
            cfs.metric.speculativeInsufficientReplicas.inc();
            return;
        }

        ReadCommand retryCmd = haveData
                               ? (extra.isTransient() ? baseCommand.copyAsTransientQuery(extra) : baseCommand.copyAsDigestQuery(extra))
                               : baseCommand;
        int extraSlot;
        synchronized (this)
        {
            if (finished)
                return;
            extraSlot = replicas.size();
            replicas.add(extra);
            speculated = true;
        }
        cfs.metric.speculativeRetries.inc();
        dispatchSlot(extraSlot, extra, retryCmd, false);
    }

    private boolean isSatisfiedLocked()
    {
        return received >= required && (!requireData || dataReceived > 0);
    }

    private void awaitUntil(long targetDeadlineNanos, boolean allowPendingSpeculation)
    {
        synchronized (this)
        {
            while (true)
            {
                if (finished || isSatisfiedLocked())
                    return;
                if ((dispatched + (allowPendingSpeculation || speculationPending ? 1 : 0) - failed) < required)
                    return;
                long remaining = targetDeadlineNanos - Clock.Global.nanoTime();
                if (remaining <= 0L)
                    return;
                long ms = remaining / 1_000_000L;
                int ns = (int) (remaining % 1_000_000L);
                try
                {
                    wait(ms, ns);
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void dispatchSlot(int slot, Replica replica, ReadCommand cmd, boolean allowInlineLocal)
    {
        synchronized (this)
        {
            dispatched++;
        }

        if (replica.isSelf())
        {
            Runnable task = () -> {
                try
                {
                    executeLocalSlot(slot, cmd);
                }
                finally
                {
                    checkDecided();
                }
            };
            if (allowInlineLocal && verb == Verb.TRIE_READ_REQ)
                Stage.READ.maybeExecuteImmediately(task);
            else
                Stage.READ.execute(task);
            return;
        }

        List<MessageFlag> flags = cmd.isTrackingWarnings() ? READ_FLAGS_WITH_WARNINGS : READ_FLAGS_BASE;
        boolean isProjected = isProjected()
                              || (responseUse != ResponseUse.MERGED && TrieReadEligibility.isProjected(baseCommand));
        Message<TrieReadCommand> msg = Message.outWithFlags(verb, new TrieReadCommand(cmd, isProjected), requestTime, flags);
        if (cmd instanceof PartitionRangeReadCommand)
            msg = ((PartitionRangeReadCommand) cmd).addReplicatedRanges(msg);
        MessagingService.instance().sendWithCallback(msg, replica.endpoint(), new ReadRequestCallback<TrieReadResponse>()
        {
            @Override
            public void onResponse(Message<TrieReadResponse> response)
            {
                recordSuccess(slot, response.from(), response.payload, response.header.params(), true);
                checkDecided();
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                recordFailure(from, failureReason, null);
                checkDecided();
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }

            @Override
            public Context sensorsContext()
            {
                return Context.from(baseCommand);
            }

            @Override
            public RequestSensors getRequestSensors()
            {
                return requestSensors;
            }

            @Override
            public void accumulateExecutionTimeSensor(Context context, Type type, double value)
            {
                executionTimes.accumulate(context, type, value);
            }
        });
    }

    private void executeLocalSlot(int slot, ReadCommand cmd)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        if (Clock.Global.nanoTime() >= deadlineNanos)
        {
            recordFailure(self, RequestFailureReason.TIMEOUT, null);
            return;
        }

        MessageParams.reset();
        TrieReadResponse localRsp = null;
        boolean stored = false;
        try
        {
            long startNanos = Clock.Global.nanoTime();
            localRsp = executeLocally(cmd, responseUse, requestTime, deadlineNanos);
            executionTimes.accumulate(Context.from(cmd), Type.READ_EXECUTION_TIME, Clock.Global.nanoTime() - startNanos);
            if (Clock.Global.nanoTime() >= deadlineNanos)
            {
                recordFailure(self, RequestFailureReason.TIMEOUT, null);
                return;
            }
            Map<ParamType, Object> params = MessageParams.isEmpty()
                                            ? Collections.emptyMap()
                                            : MessageParams.addToMessage(Message.internalResponse(internalRespVerb, localRsp)).header.params();
            stored = recordSuccess(slot, self, localRsp, params, false);
        }
        catch (QueryCancelledException | AbortedOperationException e)
        {
            recordFailure(self, RequestFailureReason.TIMEOUT, null);
        }
        catch (RejectException e)
        {
            if (e instanceof TombstoneOverwhelmingException)
            {
                logger.error(e.getMessage());
                recordFailure(self, RequestFailureReason.READ_TOO_MANY_TOMBSTONES, null);
            }
            else if (cmd.isTrackingWarnings())
            {
                logger.error(e.getMessage());
                Map<ParamType, Object> params = MessageParams.isEmpty()
                                                ? Collections.emptyMap()
                                                : MessageParams.addToMessage(Message.internalResponse(internalRespVerb, NoPayload.noPayload)).header.params();
                recordWarningFailure(self, params);
            }
            else
            {
                recordFailure(self, RequestFailureReason.UNKNOWN, e);
            }
        }
        catch (Throwable t)
        {
            recordFailure(self, RequestFailureReason.UNKNOWN, t);
            // The stage logs it and applies the disk failure policy, also if the other replicas are enough for the read.
            throw t;
        }
        finally
        {
            if (!stored && localRsp != null)
                localRsp.release();
            MessageParams.reset();
        }
    }

    synchronized boolean recordSuccess(int slot,
                                       InetAddressAndPort from,
                                       TrieReadResponse rsp,
                                       Map<ParamType, Object> params,
                                       boolean retainPayload)
    {
        if (finished)
            return false;
        if (!params.isEmpty() && WarningContext.isSupported(params.keySet()))
        {
            RequestFailureReason reason = getWarningContextLocked().updateCounters(params, from);
            if (reason != null)
            {
                failures.put(from, reason);
                failed++;
                notifyAll();
                return false;
            }
        }
        executionTimes.onResponse(requestSensors);
        if (retainPayload)
            rsp.retain();
        results[slot] = rsp;
        received++;
        if (!rsp.isDigestResponse())
            dataReceived++;
        notifyAll();
        return true;
    }

    private synchronized void recordFailure(InetAddressAndPort from, RequestFailureReason reason, @Nullable Throwable err)
    {
        if (finished)
            return;
        if (err != null && localError == null)
            localError = err;
        failures.put(from, reason);
        failed++;
        notifyAll();
    }

    private synchronized void recordWarningFailure(InetAddressAndPort from, Map<ParamType, Object> params)
    {
        if (finished)
            return;
        RequestFailureReason reason = null;
        if (!params.isEmpty() && WarningContext.isSupported(params.keySet()))
            reason = getWarningContextLocked().updateCounters(params, from);
        failures.put(from, reason != null ? reason : RequestFailureReason.UNKNOWN);
        failed++;
        notifyAll();
    }

    private WarningContext getWarningContextLocked()
    {
        if (warningContext == null)
            warningContext = new WarningContext();
        return warningContext;
    }

    private static TrieReadResponse executeLocally(ReadCommand cmd, ResponseUse responseUse, Dispatcher.RequestTime requestTime, long deadlineNanos)
    {
        long timeoutNanos = Math.max(1L, deadlineNanos - requestTime.startedAtNanos());
        cmd.setMonitoringTime(requestTime.startedAtNanos(), false, timeoutNanos, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(cmd.metadata());
        TrieReadResponse response = null;
        try
        {
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                switch (responseUse)
                {
                    case COUNT:
                        response = TrieLocalReadExecutor.executeForCount((SinglePartitionReadCommand) cmd, cfs, controller);
                        break;
                    case SINGLE:
                        response = TrieLocalReadExecutor.executeForSingleResponse(cmd, cfs, controller);
                        break;
                    case COMPARED:
                        response = TrieLocalReadExecutor.executeProjected(cmd, cfs, controller);
                        break;
                    default:
                        response = TrieLocalReadExecutor.execute(cmd, cfs, controller);
                }
            }
            return response;
        }
        catch (Throwable t)
        {
            if (response != null)
                response.release();
            throw t;
        }
    }

    private static void releaseArray(TrieReadResponse[] responses)
    {
        for (int i = 0; i < responses.length; i++)
        {
            if (responses[i] != null)
                responses[i].release();
        }
    }
}
