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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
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
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.exceptions.InternalRequestExecutionException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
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
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.reads.AlwaysSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.range.FullRangeReplicaPlan;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Stateful coordinator request tracker for one parallel trie read RPC wave.
///
/// Supports separate asynchronous [#start(boolean)] and blocking [#await()] phases so single-partition `IN`
/// groups and multi-range queries can dispatch multiple requests concurrently, handles local and remote callbacks,
/// speculative read retries, coordinator warning aggregation, and clean release of pooled off-heap responses.
final class TrieReadRequest
{
    private static final Logger logger = LoggerFactory.getLogger(TrieReadRequest.class);

    private static final List<MessageFlag> READ_FLAGS_BASE =
        Collections.singletonList(MessageFlag.CALL_BACK_ON_FAILURE);
    private static final List<MessageFlag> READ_FLAGS_WITH_WARNINGS =
        Collections.unmodifiableList(Arrays.asList(MessageFlag.CALL_BACK_ON_FAILURE, MessageFlag.TRACK_WARNINGS));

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
    }

    private final List<Replica> replicas;
    private final List<ReadCommand> initialCommands;
    private final Verb verb;
    private final Verb internalRespVerb;
    private final ConsistencyLevel cl;
    private final int initialBlockFor;
    private final int initialRequired;
    private final ResponseUse responseUse;
    @Nullable
    private final ColumnFamilyStore cfs;
    @Nullable
    private final ReplicaPlan.ForTokenRead tokenPlan;
    @Nullable
    private final FullRangeReplicaPlan fullRangePlan;
    private final ReadCommand baseCommand;
    private final SpeculationMode speculationMode;
    private final Dispatcher.RequestTime requestTime;
    private final long deadlineNanos;

    // Guarded by `this`.
    private final TrieReadResponse[] results;
    private final Map<InetAddressAndPort, RequestFailureReason> failures;
    private int received;
    private int failed;
    private int dataReceived;
    private int dispatched;
    private boolean finished;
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
                    ResponseUse responseUse,
                    @Nullable ColumnFamilyStore cfs,
                    @Nullable ReplicaPlan.ForTokenRead tokenPlan,
                    @Nullable FullRangeReplicaPlan fullRangePlan,
                    ReadCommand baseCommand,
                    SpeculationMode speculationMode,
                    Dispatcher.RequestTime requestTime,
                    long deadlineNanos)
    {
        int initialCount = initialReplicas.size();
        int maxSlots = fullRangePlan == null ? initialCount + (speculationMode == SpeculationMode.DYNAMIC ? 1 : 0)
                                             : fullRangePlan.get().readCandidates().size();
        this.replicas = new ArrayList<>(maxSlots);
        this.replicas.addAll(initialReplicas);
        this.initialCommands = initialCommands;
        this.verb = verb;
        this.internalRespVerb = verb == Verb.TRIE_RANGE_REQ ? Verb.TRIE_RANGE_RSP : Verb.TRIE_READ_RSP;
        this.cl = cl;
        this.initialBlockFor = blockFor;
        this.initialRequired = Math.min(maxSlots, Math.max(1, blockFor));
        this.fullRangePlan = fullRangePlan;
        this.failures = fullRangePlan == null ? new HashMap<>() : new LinkedHashMap<>();
        this.executionTimes = new ExecutionTimeSensorAccumulator(this::required);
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
        return new TrieReadRequest(replicas, commands, verb, cl, blockFor, responseUse,
                                   null, null, null, baseCommand, SpeculationMode.NONE, requestTime, deadlineNanos);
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

    /// Cancels this request and releases any pooled responses already received.
    void cancelAndRelease()
    {
        TrieReadResponse[] toRelease;
        synchronized (this)
        {
            if (finished)
                return;
            finished = true;
            toRelease = Arrays.copyOf(results, results.length);
            Arrays.fill(results, null);
            notifyAll();
        }
        releaseArray(toRelease);
    }

    /// Evaluates dynamic speculation before blocking for full quorum completion, so a batch of
    /// concurrent partition requests can fire speculative retries together after one delay.
    void maybeSpeculateBeforeAwait()
    {
        if (speculationChecked)
            return;
        speculationChecked = true;
        boolean alreadySatisfied;
        synchronized (this)
        {
            alreadySatisfied = isSatisfiedLocked();
        }
        if (!alreadySatisfied && cfs != null
            && (speculationMode == SpeculationMode.DYNAMIC || speculationMode == SpeculationMode.LOG_INSUFFICIENT))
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

    /// Waits for quorum completion (running dynamic speculation if configured), updates coordinator warnings,
    /// and returns the owned responses or throws [ReadTimeoutException] / [ReadFailureException].
    ParallelReadResult await()
    {
        Map<InetAddressAndPort, RequestFailureReason> rangeFailures = null;
        try
        {
            maybeSpeculateBeforeAwait();
            if (fullRangePlan != null)
                rangeFailures = awaitTopKRange();
            else
                awaitUntil(deadlineNanos, false);
        }
        catch (Throwable t)
        {
            cancelAndRelease();
            throw t;
        }

        int finalReceived;
        boolean hasData;
        Map<InetAddressAndPort, RequestFailureReason> failureSnapshot;
        Throwable unexpectedLocalErr;
        WarningContext warnings;
        TrieReadResponse[] snapshot;
        synchronized (this)
        {
            finished = true;
            finalReceived = received;
            hasData = dataReceived > 0;
            failureSnapshot = rangeFailures == null ? new HashMap<>(failures) : rangeFailures;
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

        boolean satisfied = finalReceived >= required() && hasData;
        if (!satisfied)
        {
            int blockFor = fullRangePlan == null ? initialBlockFor : required();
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

            if (speculated && cfs != null)
                cfs.metric.speculativeFailedRetries.inc();
            throw new ReadTimeoutException(cl, finalReceived, blockFor, hasData);
        }

        return new ParallelReadResult(replicas, snapshot);
    }

    private Map<InetAddressAndPort, RequestFailureReason> awaitTopKRange()
    {
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) baseCommand;
        while (true)
        {
            awaitUntil(deadlineNanos, false);
            InetAddressAndPort from;
            RequestFailureReason reason;
            synchronized (this)
            {
                if (failures.isEmpty() || Clock.Global.nanoTime() >= deadlineNanos)
                    return Collections.emptyMap();
                from = failures.keySet().iterator().next();
                reason = failures.remove(from);
            }

            Set<InetAddressAndPort> others = fullRangePlan.replace(from, reason);
            if (others == null)
                return reason == RequestFailureReason.TIMEOUT ? Collections.emptyMap() : fullRangePlan.failures();
            executionTimes.updateSensors(requestSensors);
            if (others.isEmpty())
                continue;

            Map<InetAddressAndPort, ReplicatedRanges> ranges = fullRangePlan.replicatedRanges(others);
            for (InetAddressAndPort endpoint : others)
            {
                ReplicatedRanges owned = ranges.get(endpoint);
                try
                {
                    if (owned != null)
                        command.validateReplicatedRanges(endpoint, owned);
                }
                catch (InvalidRequestException e)
                {
                    recordFailure(endpoint, RequestFailureReason.UNKNOWN, null);
                    continue;
                }
                Replica replica = fullRangePlan.get().lookup(endpoint);
                int slot = replicas.size();
                replicas.add(replica);
                dispatchSlot(slot, replica, owned == null ? command : command.withReplicatedRanges(owned), false);
            }
        }
    }

    private void maybeSpeculate()
    {
        long sampleLatencyNanos = MICROSECONDS.toNanos(cfs.sampleReadLatencyMicros);
        long nowPrecise = MonotonicClock.Global.preciseTime.now();
        if (sampleLatencyNanos > baseCommand.getTimeout(NANOSECONDS)
            || nowPrecise + sampleLatencyNanos > requestTime.clientDeadline())
        {
            return;
        }

        long specDeadline = requestTime.startedAtNanos() + sampleLatencyNanos;
        boolean dynamic = speculationMode == SpeculationMode.DYNAMIC;
        awaitUntil(Math.min(specDeadline, deadlineNanos), dynamic);

        boolean needMore;
        boolean haveData;
        boolean stillPossibleWithExtra;
        synchronized (this)
        {
            needMore = !isSatisfiedLocked();
            haveData = dataReceived > 0;
            stillPossibleWithExtra = (dispatched + (dynamic ? 1 : 0) - failed) >= required();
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

        cfs.metric.speculativeRetries.inc();
        speculated = true;
        ReadCommand retryCmd = haveData
                               ? (extra.isTransient() ? baseCommand.copyAsTransientQuery(extra) : baseCommand.copyAsDigestQuery(extra))
                               : baseCommand;
        int extraSlot;
        synchronized (this)
        {
            extraSlot = replicas.size();
            replicas.add(extra);
        }
        dispatchSlot(extraSlot, extra, retryCmd, false);
    }

    private int required()
    {
        return fullRangePlan == null ? initialRequired : fullRangePlan.get().readQuorum();
    }

    private boolean isSatisfiedLocked()
    {
        return received >= required() && dataReceived > 0;
    }

    private void awaitUntil(long targetDeadlineNanos, boolean allowPendingSpeculation)
    {
        synchronized (this)
        {
            while (true)
            {
                if (isSatisfiedLocked())
                    return;
                if (fullRangePlan == null ? (dispatched + (allowPendingSpeculation ? 1 : 0) - failed) < required() : !failures.isEmpty())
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
            Runnable task = () -> executeLocalSlot(slot, cmd);
            if (allowInlineLocal && verb == Verb.TRIE_READ_REQ)
                Stage.READ.maybeExecuteImmediately(task);
            else
                Stage.READ.execute(task);
            return;
        }

        List<MessageFlag> flags = cmd.isTrackingWarnings() ? READ_FLAGS_WITH_WARNINGS : READ_FLAGS_BASE;
        TrieReadCommand request = new TrieReadCommand(cmd, responseUse, TrieReadMergeResolver.tableSchemaVersion(baseCommand.metadata()));
        Message<TrieReadCommand> msg = Message.outWithFlags(verb, request, requestTime, flags);
        if (cmd instanceof PartitionRangeReadCommand)
            msg = ((PartitionRangeReadCommand) cmd).addReplicatedRanges(msg);
        MessagingService.instance().sendWithCallback(msg, replica.endpoint(), new ReadRequestCallback<TrieReadResponse>()
        {
            @Override
            public void onResponse(Message<TrieReadResponse> response)
            {
                recordSuccess(slot, response.from(), response.payload, response.header.params(), true);
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                recordFailure(from, failureReason, null);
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
            ColumnFamilyStore store = Keyspace.openAndGetStore(cmd.metadata());
            if (!store.isReadyToServeData() && !SchemaConstants.isLocalSystemKeyspace(cmd.metadata().keyspace))
            {
                logger.error("Cannot service trie reads while bootstrapping!");
                recordFailure(self, RequestFailureReason.UNKNOWN, null);
                return;
            }
            long startNanos = Clock.Global.nanoTime();
            localRsp = executeLocally(cmd, store, responseUse, requestTime, deadlineNanos);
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
            if (t instanceof InternalRequestExecutionException)
            {
                recordFailure(self, RequestFailureReason.forException(t), null);
                if (((InternalRequestExecutionException) t).report())
                    return;
                if (t instanceof IndexNotAvailableException || t instanceof IndexBuildInProgressException)
                {
                    NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.SECONDS, t.getMessage());
                    return;
                }
            }
            else
            {
                recordFailure(self, RequestFailureReason.UNKNOWN, t);
            }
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
        {
            ((TrieReadResponse.TrieDataResponse) rsp).withCommand(baseCommand);
            dataReceived++;
        }
        notifyAll();
        return true;
    }

    private synchronized void recordFailure(InetAddressAndPort from, RequestFailureReason reason, @Nullable Throwable err)
    {
        if (finished)
            return;
        if (err != null && fullRangePlan != null)
            reason = RequestFailureReason.forException(err);
        else if (err != null && localError == null)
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

    private static TrieReadResponse executeLocally(ReadCommand cmd, ColumnFamilyStore store, ResponseUse responseUse, Dispatcher.RequestTime requestTime, long deadlineNanos)
    {
        long timeoutNanos = Math.max(1L, deadlineNanos - requestTime.startedAtNanos());
        cmd.setMonitoringTime(requestTime.startedAtNanos(), false, timeoutNanos, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
        TrieReadResponse response = null;
        try
        {
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                response = TrieLocalReadExecutor.execute(cmd, store, controller, responseUse, TrieReadMergeResolver.tableSchemaVersion(cmd.metadata()));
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
