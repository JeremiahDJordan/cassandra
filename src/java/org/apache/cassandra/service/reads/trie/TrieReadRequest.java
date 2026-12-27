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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.locks.LockSupport;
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
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.AsyncRequest;
import org.apache.cassandra.service.reads.AlwaysSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.service.AsyncRequest.NO_SPECULATION;

/// Stateful coordinator request tracker for one parallel trie read RPC wave.
///
/// Supports separate asynchronous [#start(boolean)] and blocking [#await()] phases so single-partition `IN`
/// groups and multi-range queries can dispatch multiple requests concurrently, or a task that runs once the responses
/// decide the request ([#whenDecided(Runnable)]), handles local and remote callbacks,
/// speculative read retries, coordinator warning aggregation, and clean release of pooled off-heap responses.
final class TrieReadRequest implements AsyncRequest.Part
{
    private static final Logger logger = LoggerFactory.getLogger(TrieReadRequest.class);

    private static final List<MessageFlag> READ_FLAGS_BASE =
        Collections.singletonList(MessageFlag.CALL_BACK_ON_FAILURE);
    private static final List<MessageFlag> READ_FLAGS_WITH_WARNINGS =
        Collections.unmodifiableList(Arrays.asList(MessageFlag.CALL_BACK_ON_FAILURE, MessageFlag.TRACK_WARNINGS));

    // Packed state layout: [63: finished][62: taken][48..61: activeWriters][32..47: received][16..31: dataReceived][0..15: failed]
    private static final long FINISHED_BIT = 1L << 63;
    private static final long TAKEN_BIT = 1L << 62;
    private static final int ACTIVE_SHIFT = 48;
    private static final long ACTIVE_MASK = 0x3FFFL;
    private static final long ACTIVE_ONE = 1L << ACTIVE_SHIFT;
    private static final int RECEIVED_SHIFT = 32;
    private static final long RECEIVED_MASK = 0xFFFFL;
    private static final long RECEIVED_ONE = 1L << RECEIVED_SHIFT;
    private static final int DATA_SHIFT = 16;
    private static final long DATA_MASK = 0xFFFFL;
    private static final long DATA_ONE = 1L << DATA_SHIFT;
    private static final long FAILED_MASK = 0xFFFFL;
    private static final long FAILED_ONE = 1L;

    private static final AtomicLongFieldUpdater<TrieReadRequest> STATE_UPDATER =
        AtomicLongFieldUpdater.newUpdater(TrieReadRequest.class, "state");
    private static final AtomicReferenceFieldUpdater<TrieReadRequest, Runnable> ON_DECIDED_UPDATER =
        AtomicReferenceFieldUpdater.newUpdater(TrieReadRequest.class, Runnable.class, "onDecided");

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
    private final int blockFor;
    private final int required;
    private final ResponseUse responseUse;
    @Nullable
    private final ColumnFamilyStore cfs;
    @Nullable
    private final ReplicaPlan.ForTokenRead tokenPlan;
    private final ReadCommand baseCommand;
    private final UUID schemaVersion;
    private final SpeculationMode speculationMode;
    private final Dispatcher.RequestTime requestTime;
    private final long deadlineNanos;

    // Each slot is written at most once by its callback while activeWriters > 0, and drained once after
    // finished is set and activeWriters reaches 0, by the thread that sets taken.
    private final TrieReadResponse[] results;
    private volatile long state;
    private volatile int dispatched;
    /// The coordinator thread while it is in [#awaitUntil]. No other thread waits there.
    @Nullable
    private volatile Thread waiter;
    /// The thread that uses the responses of the finished request, while it waits for the active writers.
    @Nullable
    private volatile Thread drainWaiter;
    /// The task of [#whenDecided(Runnable)]. The thread that takes it from here runs it.
    @Nullable
    private volatile Runnable onDecided;
    /// Whether a speculative retry that a caller of [#speculate()] can still send may make up for a failure.
    private volatile boolean speculationPending;

    // Entered only on failures or coordinator warnings, never on the normal success path.
    private final Object errorLock = new Object();
    @Nullable
    private Map<InetAddressAndPort, RequestFailureReason> failures;
    @Nullable
    private Throwable localError;
    @Nullable
    private WarningContext warningContext;

    // Written by the thread that speculates, while it is an active writer.
    private boolean speculated;
    // Accessed only by the single coordinator thread.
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
                    ReadCommand baseCommand,
                    SpeculationMode speculationMode,
                    Dispatcher.RequestTime requestTime,
                    long deadlineNanos)
    {
        int initialCount = initialReplicas.size();
        int maxSlots = initialCount + (speculationMode == SpeculationMode.DYNAMIC ? 1 : 0);
        assert maxSlots < ACTIVE_MASK : "Too many replicas for TrieReadRequest: " + maxSlots;
        this.replicas = new ArrayList<>(maxSlots);
        this.replicas.addAll(initialReplicas);
        this.initialCommands = initialCommands;
        this.verb = verb;
        this.internalRespVerb = verb == Verb.TRIE_RANGE_REQ ? Verb.TRIE_RANGE_RSP : Verb.TRIE_READ_RSP;
        this.cl = cl;
        this.blockFor = blockFor;
        this.required = Math.min(maxSlots, Math.max(1, blockFor));
        this.executionTimes = new ExecutionTimeSensorAccumulator(required);
        this.responseUse = responseUse;
        this.cfs = cfs;
        this.tokenPlan = tokenPlan;
        this.baseCommand = baseCommand;
        this.schemaVersion = baseCommand.metadata().trieSchemaVersion();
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
        if (!tryTakeResults())
            return;
        onDecided = null;
        awaitWritersDrained();
        TrieReadResponse[] toRelease = Arrays.copyOf(results, results.length);
        Arrays.fill(results, null);
        releaseArray(toRelease);
    }

    /// Leaves speculation to a caller that waits with [#whenDecided(Runnable)]. If it `speculates`, failures that a
    /// speculative retry can make up for don't decide the request before [#speculate()].
    void leaveSpeculationToCaller(boolean speculates)
    {
        speculationChecked = true;
        speculationPending = speculates && speculationMode == SpeculationMode.DYNAMIC;
    }

    /// Runs the task once the request is satisfied, has failed or has expired, without holding a lock. Responses that
    /// arrive later are not kept, and [#await()] doesn't wait for replicas.
    @Override
    public boolean whenDecided(Runnable task)
    {
        if (!isFinishedOrDecided())
        {
            // Publish the task before re-reading state for Dekker store-load ordering.
            onDecided = task;
            if (!isFinishedOrDecided() || !ON_DECIDED_UPDATER.compareAndSet(this, task, null))
                return true;
        }
        tryMarkFinished();
        return false;
    }

    @Override
    public boolean hasFailed()
    {
        // a response that is being stored can still satisfy an expired request
        return !isSatisfied(awaitWritersDrained());
    }

    @Override
    public void expire()
    {
        endIfDecided(true);
    }

    private void endIfDecided(boolean expired)
    {
        if (!expired && (onDecided == null || !isDecided(state)))
            return;
        if (!tryMarkFinished())
            return;
        Runnable task = ON_DECIDED_UPDATER.getAndSet(this, null);
        if (task != null)
            task.run();
    }

    private boolean isFinishedOrDecided()
    {
        long s = state;
        return s < 0L || isDecided(s);
    }

    private boolean isDecided(long s)
    {
        if (isSatisfied(s))
            return true;
        // Read before dispatched, which counts the retry before this is cleared.
        int pending = speculationPending ? 1 : 0;
        return dispatched + pending - failed(s) < required;
    }

    /// Whether the responses of this finished request have more than what the messaging service treats as a large message.
    boolean hasLargeResponses()
    {
        awaitWritersDrained();
        long bytes = 0;
        for (TrieReadResponse response : results)
        {
            if (response != null && !response.isDigestResponse())
                bytes += ((TrieReadResponse.TrieDataResponse) response).dataSize();
        }
        return bytes > OutboundConnections.LARGE_MESSAGE_THRESHOLD;
    }

    /// Evaluates dynamic speculation before blocking for full quorum completion, so a batch of
    /// concurrent partition requests can fire speculative retries together after one delay.
    void maybeSpeculateBeforeAwait()
    {
        if (speculationChecked)
            return;
        speculationChecked = true;
        if (!isSatisfied(state))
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
        try
        {
            maybeSpeculateBeforeAwait();

            if (!isSatisfied(state))
                awaitUntil(deadlineNanos, false);
        }
        catch (Throwable t)
        {
            cancelAndRelease();
            throw t;
        }

        if (!tryTakeResults())
        {
            long s = state;
            throw new ReadTimeoutException(cl, received(s), blockFor, dataReceived(s) > 0);
        }
        long finalState = awaitWritersDrained();

        int finalReceived = received(finalState);
        boolean hasData = dataReceived(finalState) > 0;
        Map<InetAddressAndPort, RequestFailureReason> failureSnapshot = failures != null ? failures : Collections.emptyMap();
        Throwable unexpectedLocalErr = localError;
        WarningContext warnings = warningContext;
        TrieReadResponse[] snapshot = Arrays.copyOf(results, replicas.size());
        Arrays.fill(results, null);

        WarningsSnapshot warningsSnapshot = null;
        if (warnings != null)
        {
            warningsSnapshot = warnings.snapshot();
            if (!warningsSnapshot.isEmpty())
                CoordinatorWarnings.update(baseCommand, warningsSnapshot);
        }

        boolean satisfied = finalReceived >= required && hasData;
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

            if (speculated && cfs != null)
                cfs.metric.speculativeFailedRetries.inc();
            throw new ReadTimeoutException(cl, finalReceived, blockFor, hasData);
        }

        return new ParallelReadResult(replicas, snapshot);
    }

    private void maybeSpeculate()
    {
        long speculationTime = speculationTime();
        if (speculationTime == NO_SPECULATION)
            return;

        awaitUntil(Math.min(speculationTime, deadlineNanos), speculationMode == SpeculationMode.DYNAMIC);
        speculateIfNeeded();
    }

    private boolean waitsToSpeculate()
    {
        return cfs != null
               && (speculationMode == SpeculationMode.DYNAMIC || speculationMode == SpeculationMode.LOG_INSUFFICIENT);
    }

    /// Returns when to speculate if the request isn't satisfied, or [AsyncRequest#NO_SPECULATION].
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

    /// Speculates for a request that isn't decided yet (see [#leaveSpeculationToCaller]), after which its failures can be
    /// final. Other requests of the same read may wait to speculate when this one doesn't.
    void speculate()
    {
        try
        {
            if (waitsToSpeculate())
                speculateIfNeeded();
        }
        finally
        {
            speculationPending = false;
            endIfDecided(false);
        }
    }

    private void speculateIfNeeded()
    {
        boolean dynamic = speculationMode == SpeculationMode.DYNAMIC;
        long s = state;
        boolean needMore = s >= 0L && !isSatisfied(s);
        boolean haveData = dataReceived(s) > 0;
        boolean stillPossibleWithExtra = (dispatched + (dynamic ? 1 : 0) - failed(s)) >= required;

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
        // As a writer, so that a thread that finishes the request meanwhile waits for the new replica.
        if (!beginWrite())
            return;
        int extraSlot;
        try
        {
            extraSlot = replicas.size();
            replicas.add(extra);
            speculated = true;
        }
        finally
        {
            endWrite(0L);
        }
        cfs.metric.speculativeRetries.inc();
        dispatchSlot(extraSlot, extra, retryCmd, false);
    }

    private static int activeWriters(long s)
    {
        return (int) ((s >>> ACTIVE_SHIFT) & ACTIVE_MASK);
    }

    private static int received(long s)
    {
        return (int) ((s >>> RECEIVED_SHIFT) & RECEIVED_MASK);
    }

    private static int dataReceived(long s)
    {
        return (int) ((s >>> DATA_SHIFT) & DATA_MASK);
    }

    private static int failed(long s)
    {
        return (int) (s & FAILED_MASK);
    }

    private boolean isSatisfied(long s)
    {
        return received(s) >= required && dataReceived(s) > 0;
    }

    private boolean beginWrite()
    {
        while (true)
        {
            long s = state;
            if (s < 0L)
                return false;
            if (STATE_UPDATER.compareAndSet(this, s, s + ACTIVE_ONE))
                return true;
        }
    }

    /// Returns true if this call finished the request.
    private boolean tryMarkFinished()
    {
        return trySet(FINISHED_BIT, FINISHED_BIT);
    }

    /// Finishes the request if it isn't yet, and returns true for the one call that may take the responses.
    private boolean tryTakeResults()
    {
        return trySet(TAKEN_BIT, FINISHED_BIT | TAKEN_BIT);
    }

    /// Sets the given bits unless `unlessSet` is set.
    private boolean trySet(long unlessSet, long bits)
    {
        while (true)
        {
            long s = state;
            if ((s & unlessSet) != 0L)
                return false;
            if (STATE_UPDATER.compareAndSet(this, s, s | bits))
            {
                Thread w = waiter;
                if (w != null)
                    LockSupport.unpark(w);
                return true;
            }
        }
    }

    private long awaitWritersDrained()
    {
        long s = state;
        if (activeWriters(s) == 0)
            return s;
        for (int spins = 0; spins < 64; spins++)
        {
            Thread.onSpinWait();
            s = state;
            if (activeWriters(s) == 0)
                return s;
        }
        Thread current = Thread.currentThread();
        boolean interrupted = false;
        try
        {
            while (true)
            {
                drainWaiter = current;
                s = state;
                if (activeWriters(s) == 0)
                    return s;
                LockSupport.park(this);
                if (Thread.interrupted())
                    interrupted = true;
            }
        }
        finally
        {
            drainWaiter = null;
            if (interrupted)
                current.interrupt();
        }
    }

    /// Ends what [#beginWrite()] began, and adds the counts in `delta`.
    private void endWrite(long delta)
    {
        maybeSignal(STATE_UPDATER.addAndGet(this, delta - ACTIVE_ONE));
    }

    private void maybeSignal(long s)
    {
        Thread toWake = null;
        if (s < 0L)
        {
            if (activeWriters(s) == 0)
                toWake = drainWaiter;
        }
        else if (isSatisfied(s) || (dispatched - failed(s)) < required)
        {
            toWake = waiter;
        }
        if (toWake != null)
            LockSupport.unpark(toWake);
    }

    private void awaitUntil(long targetDeadlineNanos, boolean allowPendingSpeculation)
    {
        Thread current = Thread.currentThread();
        int extraSlots = allowPendingSpeculation ? 1 : 0;
        try
        {
            while (true)
            {
                long s = state;
                if (s < 0L || isSatisfied(s) || (dispatched + extraSlots - failed(s)) < required)
                    return;
                long remaining = targetDeadlineNanos - Clock.Global.nanoTime();
                if (remaining <= 0L)
                    return;

                // Publish waiter before re-reading state for Dekker store-load ordering.
                waiter = current;
                s = state;
                if (s < 0L || isSatisfied(s) || (dispatched + extraSlots - failed(s)) < required)
                    return;

                LockSupport.parkNanos(this, remaining);
                if (Thread.interrupted())
                {
                    current.interrupt();
                    return;
                }
            }
        }
        finally
        {
            waiter = null;
        }
    }

    private void dispatchSlot(int slot, Replica replica, ReadCommand cmd, boolean allowInlineLocal)
    {
        dispatched = dispatched + 1;

        if (replica.isSelf())
        {
            Runnable task = () -> {
                try
                {
                    executeLocalSlot(slot, cmd);
                }
                finally
                {
                    endIfDecided(false);
                }
            };
            if (allowInlineLocal && verb == Verb.TRIE_READ_REQ)
                Stage.READ.maybeExecuteImmediately(task);
            else
                Stage.READ.execute(task);
            return;
        }

        List<MessageFlag> flags = cmd.isTrackingWarnings() ? READ_FLAGS_WITH_WARNINGS : READ_FLAGS_BASE;
        TrieReadCommand request = new TrieReadCommand(cmd, responseUse, schemaVersion);
        Message<TrieReadCommand> msg = Message.outWithFlags(verb, request, requestTime, flags);
        if (cmd instanceof PartitionRangeReadCommand)
            msg = ((PartitionRangeReadCommand) cmd).addReplicatedRanges(msg);
        MessagingService.instance().sendWithCallback(msg, replica.endpoint(), new ReadRequestCallback<TrieReadResponse>()
        {
            @Override
            public void onResponse(Message<TrieReadResponse> response)
            {
                recordSuccess(slot, response.from(), response.payload, response.header.params(), true);
                endIfDecided(false);
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                recordFailure(from, failureReason, null);
                endIfDecided(false);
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
            localRsp = executeLocally(cmd, responseUse, schemaVersion, requestTime, deadlineNanos);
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

    boolean recordSuccess(int slot,
                          InetAddressAndPort from,
                          TrieReadResponse rsp,
                          Map<ParamType, Object> params,
                          boolean retainPayload)
    {
        if (!beginWrite())
            return false;

        long delta = 0L;
        try
        {
            if (!params.isEmpty() && WarningContext.isSupported(params.keySet()))
            {
                RequestFailureReason reason;
                synchronized (errorLock)
                {
                    reason = getWarningContextLocked().updateCounters(params, from);
                    if (reason != null)
                        getFailuresLocked().put(from, reason);
                }
                if (reason != null)
                {
                    delta += FAILED_ONE;
                    return false;
                }
            }
            executionTimes.onResponse(requestSensors);
            if (!rsp.isDigestResponse())
                ((TrieReadResponse.TrieDataResponse) rsp).withCommand(baseCommand);
            if (retainPayload)
                rsp.retain();
            results[slot] = rsp;
            delta += RECEIVED_ONE + (rsp.isDigestResponse() ? 0L : DATA_ONE);
            return true;
        }
        finally
        {
            endWrite(delta);
        }
    }

    void recordFailure(InetAddressAndPort from, RequestFailureReason reason, @Nullable Throwable err)
    {
        if (!beginWrite())
            return;

        long delta = 0L;
        try
        {
            synchronized (errorLock)
            {
                if (err != null && localError == null)
                    localError = err;
                getFailuresLocked().put(from, reason);
            }
            delta += FAILED_ONE;
        }
        finally
        {
            endWrite(delta);
        }
    }

    private void recordWarningFailure(InetAddressAndPort from, Map<ParamType, Object> params)
    {
        if (!beginWrite())
            return;

        long delta = 0L;
        try
        {
            boolean hasWarnings = !params.isEmpty() && WarningContext.isSupported(params.keySet());
            synchronized (errorLock)
            {
                RequestFailureReason reason = hasWarnings ? getWarningContextLocked().updateCounters(params, from) : null;
                getFailuresLocked().put(from, reason != null ? reason : RequestFailureReason.UNKNOWN);
            }
            delta += FAILED_ONE;
        }
        finally
        {
            endWrite(delta);
        }
    }

    private Map<InetAddressAndPort, RequestFailureReason> getFailuresLocked()
    {
        if (failures == null)
            failures = new HashMap<>();
        return failures;
    }

    private WarningContext getWarningContextLocked()
    {
        if (warningContext == null)
            warningContext = new WarningContext();
        return warningContext;
    }

    private static TrieReadResponse executeLocally(ReadCommand cmd,
                                                   ResponseUse responseUse,
                                                   UUID schemaVersion,
                                                   Dispatcher.RequestTime requestTime,
                                                   long deadlineNanos)
    {
        long timeoutNanos = Math.max(1L, deadlineNanos - requestTime.startedAtNanos());
        cmd.setMonitoringTime(requestTime.startedAtNanos(), false, timeoutNanos, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(cmd.metadata());
        TrieReadResponse response = null;
        try
        {
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                response = TrieLocalReadExecutor.execute(cmd, cfs, controller, responseUse, schemaVersion);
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

    static void releaseArray(TrieReadResponse[] responses)
    {
        for (int i = 0; i < responses.length; i++)
        {
            if (responses[i] != null)
                responses[i].release();
        }
    }
}
