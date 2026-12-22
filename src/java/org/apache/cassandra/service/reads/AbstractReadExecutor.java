/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.service.reads;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.internal.ThreadExecutorMap;
import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.transform.DuplicateRowChecker;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy.LocalReadRunnable;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.TraceState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static com.google.common.collect.Iterables.all;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Sends a read request to the replicas needed to satisfy a given ConsistencyLevel.
 *
 * Optionally, may perform additional requests to provide redundancy against replica failure:
 * AlwaysSpeculatingReadExecutor will always send a request to one extra replica, while
 * SpeculatingReadExecutor will wait until it looks like the original request is in danger
 * of timing out before performing extra reads.
 */
public abstract class AbstractReadExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(AbstractReadExecutor.class);

    private static final long NO_SPECULATION = Long.MIN_VALUE;
    // speculation and timeouts of reads that complete without a waiting thread (see completeAsync), created on first use
    private static volatile HashedWheelTimer timer;
    private static volatile Thread timerThread;

    protected final ReadCommand command;
    private   final ReplicaPlan.SharedForTokenRead replicaPlan;
    protected final ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> readRepair;
    protected final DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> digestResolver;
    protected final ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> handler;
    protected final TraceState traceState;
    protected final ColumnFamilyStore cfs;
    protected final Dispatcher.RequestTime requestTime;

    private   final int initialDataRequestCount;
    protected volatile PartitionIterator result = null;
    protected final QueryInfoTracker.ReadTracker readTracker;
    // the armed timeouts of completeAsync, or CANCELLED once the read has completed
    private volatile Object deadlineTimer;
    private volatile Object speculationTimer;
    private static final Object CANCELLED = new Object();
    private static final AtomicReferenceFieldUpdater<AbstractReadExecutor, Object> deadlineTimerUpdater
        = AtomicReferenceFieldUpdater.newUpdater(AbstractReadExecutor.class, Object.class, "deadlineTimer");
    private static final AtomicReferenceFieldUpdater<AbstractReadExecutor, Object> speculationTimerUpdater
        = AtomicReferenceFieldUpdater.newUpdater(AbstractReadExecutor.class, Object.class, "speculationTimer");
    // the time completeAsync's tasks waited for its executor (see completionWaitNanos)
    private volatile long completionWaitNanos;
    static
    {
        MessagingService.instance().latencySubscribers.subscribe(ReadCoordinationMetrics::updateReplicaLatency);
    }
    
    AbstractReadExecutor(ColumnFamilyStore cfs,
                         ReadCommand command,
                         ReplicaPlan.ForTokenRead replicaPlan,
                         int initialDataRequestCount,
                         boolean couldSpeculate,
                         Dispatcher.RequestTime requestTime,
                         QueryInfoTracker.ReadTracker readTracker)
    {
        this.command = command;
        this.replicaPlan = ReplicaPlan.shared(replicaPlan);
        this.initialDataRequestCount = initialDataRequestCount;
        // the ReadRepair and DigestResolver both need to see our updated
        this.readRepair = ReadRepair.create(command, this.replicaPlan, requestTime);
        this.digestResolver = new DigestResolver<>(command, this.replicaPlan, requestTime, readTracker);
        this.handler = new ReadCallback<>(digestResolver, command, this.replicaPlan, requestTime, couldSpeculate);
        this.cfs = cfs;
        this.traceState = Tracing.instance.get();
        this.requestTime = requestTime;
        this.readTracker = readTracker;

        // Set the digest version (if we request some digests). This is the smallest version amongst all our target replicas since new nodes
        // knows how to produce older digest but the reverse is not true.
        // TODO: we need this when talking with pre-3.0 nodes. So if we preserve the digest format moving forward, we can get rid of this once
        // we stop being compatible with pre-3.0 nodes.
        int digestVersion = MessagingService.current_version;
        for (Replica replica : replicaPlan.contacts())
            digestVersion = Math.min(digestVersion, MessagingService.instance().versions.get(replica.endpoint()));
        command.setDigestVersion(digestVersion);

        readTracker.onReplicaPlan(replicaPlan);
    }

    public DecoratedKey getKey()
    {
        Preconditions.checkState(command instanceof SinglePartitionReadCommand,
                                 "Can only get keys for SinglePartitionReadCommand");
        return ((SinglePartitionReadCommand) command).partitionKey();
    }

    public ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> getReadRepair()
    {
        return readRepair;
    }

    protected void makeFullDataRequests(ReplicaCollection<?> replicas)
    {
        assert all(replicas, Replica::isFull);
        makeRequests(command, replicas);
    }

    protected void makeTransientDataRequests(Iterable<Replica> replicas)
    {
        makeRequests(command.copyAsTransientQuery(replicas), replicas);
    }

    protected void makeDigestRequests(Iterable<Replica> replicas)
    {
        assert all(replicas, Replica::isFull);
        // only send digest requests to full replicas, send data requests instead to the transient replicas
        makeRequests(command.copyAsDigestQuery(replicas), replicas);
    }

    private void makeRequests(ReadCommand readCommand, Iterable<Replica> replicas)
    {
        boolean hasLocalEndpoint = false;
        Message<ReadCommand> message = null;

        for (Replica replica: replicas)
        {
            assert replica.isFull() || readCommand.acceptsTransient();

            InetAddressAndPort endpoint = replica.endpoint();
            if (replica.isSelf())
            {
                hasLocalEndpoint = true;
                continue;
            }

            if (traceState != null)
                traceState.trace("reading {} from {}", readCommand.isDigestQuery() ? "digest" : "data", endpoint);

            if (null == message)
            {
                message = readCommand.createMessage(false, requestTime);
            }

            MessagingService.instance().sendWithCallback(message, endpoint, handler);
        }

        // We delay the local (potentially blocking) read till the end to avoid stalling remote requests.
        if (hasLocalEndpoint)
        {
            logger.trace("reading {} locally", readCommand.isDigestQuery() ? "digest" : "data");
            Stage.READ.maybeExecuteImmediately(new LocalReadRunnable(readCommand, handler, requestTime));
        }
    }

    /**
     * Perform additional requests if it looks like the original takes "too much time", as defined
     * by the subclass.
     * May block while it waits to see if the original requests are answered first.
     */
    public abstract void maybeTryAdditionalReplicas();

    /**
     * As {@link #maybeTryAdditionalReplicas()} once it has waited, or decided not to wait. {@code speculate} is
     * whether the speculation time passed before the read completed.
     */
    abstract void maybeTryAdditionalReplicas(boolean speculate);

    /**
     * Whether {@link #maybeTryAdditionalReplicas()} waits for the speculation time at all.
     */
    boolean waitsToSpeculate()
    {
        return true;
    }

    /**
     * send the initial set of requests
     */
    public void executeAsync()
    {
        EndpointsForToken selected = replicaPlan().contacts();
        // The coordinator reconciles and filters the rows of all the replicas of reads whose replicas may return rows
        // that don't match the row filter, so they get no digest requests (see DigestResolver#getData).
        int dataRequestCount = command.returnsCandidateRows() ? selected.size() : initialDataRequestCount;
        EndpointsForToken fullDataRequests = selected.filter(Replica::isFull, dataRequestCount);
        makeFullDataRequests(fullDataRequests);
        makeTransientDataRequests(selected.filterLazily(Replica::isTransient));
        makeDigestRequests(selected.filterLazily(r -> r.isFull() && !fullDataRequests.contains(r)));
    }

    /**
     * @return an executor appropriate for the configured speculative read policy
     */
    public static AbstractReadExecutor getReadExecutor(SinglePartitionReadCommand command,
                                                       ConsistencyLevel consistencyLevel,
                                                       Dispatcher.RequestTime requestTime,
                                                       QueryInfoTracker.ReadTracker readTracker) throws UnavailableException
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(command.metadata().id);
        SpeculativeRetryPolicy retry = cfs.metadata().params.speculativeRetry;

        ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forRead(keyspace,
                                                                    command.partitionKey().getToken(),
                                                                    command.indexQueryPlan(),
                                                                    consistencyLevel,
                                                                    retry);

        if (!replicaPlan.readCandidates().anyMatch(Replica::isSelf))
        {
            ReadCoordinationMetrics.nonreplicaRequests.inc();
        }
        else if (!replicaPlan.contacts().anyMatch(Replica::isSelf))
        {
            ReadCoordinationMetrics.preferredOtherReplicas.inc();
        }

        // Speculative retry is disabled *OR*
        // 11980: Disable speculative retry if using EACH_QUORUM in order to prevent miscounting DC responses
        if (retry.equals(NeverSpeculativeRetryPolicy.INSTANCE) || consistencyLevel == ConsistencyLevel.EACH_QUORUM)
            return new NeverSpeculatingReadExecutor(cfs, command, replicaPlan, requestTime, false, readTracker);

        // There are simply no extra replicas to speculate.
        // Handle this separately so it can record failed attempts to speculate due to lack of replicas
        if (replicaPlan.contacts().size() == replicaPlan.readCandidates().size())
        {
            boolean recordFailedSpeculation = consistencyLevel != ConsistencyLevel.ALL;
            return new NeverSpeculatingReadExecutor(cfs, command, replicaPlan, requestTime, recordFailedSpeculation, readTracker);
        }

        if (retry.equals(AlwaysSpeculativeRetryPolicy.INSTANCE))
            return new AlwaysSpeculatingReadExecutor(cfs, command, replicaPlan, requestTime, readTracker);
        else // PERCENTILE or CUSTOM.
            return new SpeculatingReadExecutor(cfs, command, replicaPlan, requestTime, readTracker);
    }

    public boolean hasLocalRead()
    {
        return replicaPlan().lookup(FBUtilities.getBroadcastAddressAndPort()) != null;
    }

    /**
     * Whether this node is the only replica the read contacts, as long as it doesn't speculate.
     */
    public boolean contactsOnlySelf()
    {
        EndpointsForToken contacts = replicaPlan().contacts();
        return contacts.size() == 1 && contacts.get(0).isSelf();
    }

    /**
     *  Returns true if speculation should occur and if it should then block until it is time to
     *  send the speculative reads
     */
    boolean shouldSpeculateAndMaybeWait()
    {
        long speculateAt = speculationTime();
        return speculateAt != NO_SPECULATION && !handler.awaitUntil(speculateAt);
    }

    /**
     * Returns when to speculate if the read hasn't completed, or {@link #NO_SPECULATION}.
     */
    private long speculationTime()
    {
        long now = preciseTime.now();
        long sampleLatencyNanos = MICROSECONDS.toNanos(cfs.sampleReadLatencyMicros);
        // no latency information, or we're overloaded
        if (sampleLatencyNanos > command.getTimeout(NANOSECONDS))
        {
            logger.trace("Decided not to speculate as {}ns > {}ns", sampleLatencyNanos, command.getTimeout(NANOSECONDS));
            return NO_SPECULATION;
        }

        if (now + sampleLatencyNanos > requestTime.clientDeadline())
        {
            logger.trace("Decided not to speculate as native transport timeout will be reached before speculating");
            return NO_SPECULATION;
        }

        // We track latency based on request processing time, since the amount of time that request spends in the queue
        // is not a representative metric of replica performance.
        if (logger.isTraceEnabled())
            logger.trace("Awaiting {}ns before speculating", sampleLatencyNanos);

        return requestTime.startedAtNanos() + sampleLatencyNanos;
    }

    ReplicaPlan.ForTokenRead replicaPlan()
    {
        return replicaPlan.get();
    }

    void onReadTimeout() {}

    public static class NeverSpeculatingReadExecutor extends AbstractReadExecutor
    {
        /**
         * If never speculating due to lack of replicas
         * log it is as a failure if it should have happened
         * but couldn't due to lack of replicas
         */
        private final boolean logFailedSpeculation;

        public NeverSpeculatingReadExecutor(ColumnFamilyStore cfs, ReadCommand command, ReplicaPlan.ForTokenRead replicaPlan, Dispatcher.RequestTime requestTime, boolean logFailedSpeculation, QueryInfoTracker.ReadTracker readTracker)
        {
            super(cfs, command, replicaPlan, 1, false, requestTime, readTracker);
            this.logFailedSpeculation = logFailedSpeculation;
        }

        public void maybeTryAdditionalReplicas()
        {
            maybeTryAdditionalReplicas(shouldSpeculateAndMaybeWait());
        }

        void maybeTryAdditionalReplicas(boolean speculate)
        {
            if (speculate && logFailedSpeculation)
            {
                cfs.metric.speculativeInsufficientReplicas.inc();
            }
        }

        @Override
        boolean waitsToSpeculate()
        {
            return logFailedSpeculation;
        }
    }

    static class SpeculatingReadExecutor extends AbstractReadExecutor
    {
        private volatile boolean speculated = false;

        public SpeculatingReadExecutor(ColumnFamilyStore cfs,
                                       ReadCommand command,
                                       ReplicaPlan.ForTokenRead replicaPlan,
                                       Dispatcher.RequestTime requestTime,
                                       QueryInfoTracker.ReadTracker readTracker)
        {
            // We're hitting additional targets for read repair (??).  Since our "extra" replica is the least-
            // preferred by the snitch, we do an extra data read to start with against a replica more
            // likely to respond; better to let RR fail than the entire query.
            super(cfs, command, replicaPlan, replicaPlan.readQuorum() < replicaPlan.contacts().size() ? 2 : 1, true, requestTime, readTracker);
        }

        public void maybeTryAdditionalReplicas()
        {
            maybeTryAdditionalReplicas(shouldSpeculateAndMaybeWait());
        }

        void maybeTryAdditionalReplicas(boolean speculate)
        {
            if (speculate)
            {
                //Handle speculation stats first in case the callback fires immediately
                cfs.metric.speculativeRetries.inc();
                speculated = true;

                ReplicaPlan.ForTokenRead replicaPlan = replicaPlan();
                ReadCommand retryCommand;
                Replica extraReplica;
                if (handler.resolver.isDataPresent())
                {
                    extraReplica = replicaPlan.firstUncontactedCandidate(replica -> true);

                    // we should only use a SpeculatingReadExecutor if we have an extra replica to speculate against
                    assert extraReplica != null;

                    // reads whose replicas may return rows that don't match the row filter get no digest requests
                    // (see DigestResolver#getData)
                    if (extraReplica.isTransient())
                        retryCommand = command.copyAsTransientQuery(extraReplica);
                    else if (command.returnsCandidateRows())
                        retryCommand = command;
                    else
                        retryCommand = command.copyAsDigestQuery(extraReplica);
                }
                else
                {
                    extraReplica = replicaPlan.firstUncontactedCandidate(Replica::isFull);
                    retryCommand = command;
                    if (extraReplica == null)
                    {
                        cfs.metric.speculativeInsufficientReplicas.inc();
                        // cannot safely speculate a new data request, without more work - requests assumed to be
                        // unique per endpoint, and we have no full nodes left to speculate against
                        handler.onNoSpeculativeRetry();
                        return;
                    }
                }

                // we must update the plan to include this new node, else when we come to read-repair, we may not include this
                // speculated response in the data requests we make again, and we will not be able to 'speculate' an extra repair read,
                // nor would we be able to speculate a new 'write' if the repair writes are insufficient
                super.replicaPlan.addToContacts(extraReplica);

                if (traceState != null)
                    traceState.trace("speculating read retry on {}", extraReplica);
                logger.trace("speculating read retry on {}", extraReplica);

                MessagingService.instance().sendWithCallback(retryCommand.createMessage(false, requestTime), extraReplica.endpoint(), handler);
            }
            else
            {
                handler.onNoSpeculativeRetry();
            }
        }

        @Override
        void onReadTimeout()
        {
            // a read that completes asynchronously doesn't speculate if its deadline comes first
            if (speculated)
                cfs.metric.speculativeFailedRetries.inc();
        }
    }

    private static class AlwaysSpeculatingReadExecutor extends AbstractReadExecutor
    {
        public AlwaysSpeculatingReadExecutor(ColumnFamilyStore cfs,
                                             ReadCommand command,
                                             ReplicaPlan.ForTokenRead replicaPlan,
                                             Dispatcher.RequestTime requestTime,
                                             QueryInfoTracker.ReadTracker readTracker)
        {
            // presumably, we speculate an extra data request here in case it is our data request that fails to respond,
            // and there are no more nodes to consult
            super(cfs, command, replicaPlan, replicaPlan.contacts().size() > 1 ? 2 : 1, false, requestTime, readTracker);
        }

        public void maybeTryAdditionalReplicas()
        {
            // no-op
        }

        void maybeTryAdditionalReplicas(boolean speculate)
        {
            // no-op
        }

        @Override
        boolean waitsToSpeculate()
        {
            return false;
        }

        @Override
        public void executeAsync()
        {
            super.executeAsync();
            cfs.metric.speculativeRetries.inc();
        }

        @Override
        void onReadTimeout()
        {
            cfs.metric.speculativeFailedRetries.inc();
        }
    }

    public void setResult(PartitionIterator result)
    {
        Preconditions.checkState(this.result == null, "Result can only be set once");
        this.result = DuplicateRowChecker.duringRead(result, this.replicaPlan.get().readCandidates().endpointList());
    }

    public void awaitResponses() throws ReadTimeoutException
    {
        awaitResponses(false);
    }

    /**
     * Wait for the CL to be satisfied by responses
     */
    public void awaitResponses(boolean logBlockingReadRepairAttempt) throws ReadTimeoutException
    {
        try
        {
            handler.awaitResults();
            assert digestResolver.isDataPresent() : "awaitResults returned with no data present.";
        }
        catch (ReadTimeoutException e)
        {
            try
            {
                onReadTimeout();
            }
            finally
            {
                throw e;
            }
        }

        // return immediately, or begin a read repair
        if (digestResolver.responsesMatch())
            setResult(digestResolver.getData());
        else
            startRepair(logBlockingReadRepairAttempt);
    }

    private void startRepair(boolean logBlockingReadRepairAttempt)
    {
        Tracing.trace("Digest mismatch: Mismatch for key {}", getKey());
        readRepair.startRepair(digestResolver, this::setResult);
        if (logBlockingReadRepairAttempt)
        {
            logger.info("Blocking Read Repair triggered for query [{}] at CL.{} with endpoints {}",
                        command.toRedactedCQLString(),
                        replicaPlan().consistencyLevel(),
                        replicaPlan().contacts());
        }
    }

    /**
     * Does what {@link #maybeTryAdditionalReplicas()}, {@link #awaitResponses(boolean)},
     * {@link #maybeSendAdditionalDataRequests()} and {@link #awaitReadRepair()} do after {@link #executeAsync()},
     * without waiting. Speculation and the timeout run on a timer, and the rest on the thread of the response that
     * completes the read, in the given context. A digest mismatch, which may block, and a completion that the timer
     * would run, run on {@code executor}. The returned future completes once {@link #getResult()} is set.
     */
    public Future<Void> completeAsync(RequestContext context, Executor executor, boolean logBlockingReadRepairAttempt)
    {
        AsyncPromise<Void> done = new AsyncPromise<>();
        long deadline = requestTime.computeDeadline(command.getTimeout(NANOSECONDS));
        long speculationTime = waitsToSpeculate() ? speculationTime() : NO_SPECULATION;
        long speculateAt = speculationTime < deadline ? speculationTime : NO_SPECULATION;
        if (speculateAt == NO_SPECULATION)
            maybeTryAdditionalReplicas(false);

        handler.whenSignalled(() -> {
            cancel(deadlineTimerUpdater);
            cancel(speculationTimerUpdater);
            Runnable completion = () -> context.run(() -> onResponses(done, context, executor, logBlockingReadRepairAttempt));
            // the timer thread and the netty event loops (messaging and native) only signal reads
            if (Thread.currentThread() == timerThread || ThreadExecutorMap.currentExecutor() != null)
                execute(executor, countingWait(completion), context, done);
            else
                completion.run();
        });
        if (handler.isSignalled())
            return done;

        arm(deadlineTimerUpdater, deadline, handler::expire);
        if (speculateAt != NO_SPECULATION)
        {
            if (speculateAt > preciseTime.now())
                arm(speculationTimerUpdater, speculateAt, () -> speculate(deadline, context));
            else
                speculate(deadline, context);
        }
        return done;
    }

    /**
     * The time the tasks of {@link #completeAsync} waited for its executor once the read was signalled, or its digests
     * mismatched. A read that waits on its own thread doesn't wait for that, so its latency doesn't include it.
     */
    public long completionWaitNanos()
    {
        return completionWaitNanos;
    }

    private Runnable countingWait(Runnable task)
    {
        long handedOffAt = nanoTime();
        return () -> {
            completionWaitNanos += nanoTime() - handedOffAt;
            task.run();
        };
    }

    /**
     * Runs the task on the executor, or fails the read if the executor doesn't take it or is shut down: a SEP
     * executor that is shut down still accepts tasks, but may not run them.
     */
    private static void execute(Executor executor, Runnable task, RequestContext context, AsyncPromise<Void> done)
    {
        AtomicBoolean claimed = new AtomicBoolean();
        try
        {
            executor.execute(() -> {
                if (claimed.compareAndSet(false, true))
                    task.run();
            });
        }
        catch (Throwable t)
        {
            if (claimed.compareAndSet(false, true))
                context.run(() -> done.tryFailure(new OverloadedException("Unable to complete the read: " + t.getMessage())));
            return;
        }

        if (executor instanceof ExecutorService && ((ExecutorService) executor).isShutdown() && claimed.compareAndSet(false, true))
            context.run(() -> done.tryFailure(new OverloadedException("Server is shutting down")));
    }

    private static HashedWheelTimer timer()
    {
        HashedWheelTimer current = timer;
        if (current != null)
            return current;

        synchronized (AbstractReadExecutor.class)
        {
            if (timer == null)
            {
                NamedThreadFactory threadFactory = new NamedThreadFactory("ReadTimer");
                timer = new HashedWheelTimer(task -> {
                    Thread thread = threadFactory.newThread(task);
                    timerThread = thread;
                    return thread;
                }, 1, MILLISECONDS);
            }
            return timer;
        }
    }

    /**
     * Stops the timer of {@link #completeAsync}; reads still waiting for it don't time out or speculate. The next
     * read that needs it starts a new one.
     */
    public static void shutdownTimer()
    {
        synchronized (AbstractReadExecutor.class)
        {
            if (timer != null)
                timer.stop();
            timer = null;
        }
    }

    private void cancel(AtomicReferenceFieldUpdater<AbstractReadExecutor, Object> timerUpdater)
    {
        Object armed = timerUpdater.getAndSet(this, CANCELLED);
        if (armed instanceof Timeout)
            ((Timeout) armed).cancel();
    }

    private void arm(AtomicReferenceFieldUpdater<AbstractReadExecutor, Object> timerUpdater, long at, Runnable task)
    {
        Timeout armed = timer().newTimeout(ignored -> task.run(), Math.max(0, at - preciseTime.now()), NANOSECONDS);
        if (!timerUpdater.compareAndSet(this, null, armed))
            armed.cancel();
    }

    private void speculate(long deadline, RequestContext context)
    {
        // past the deadline the deadline timer completes the read
        if (handler.isSignalled() || preciseTime.now() >= deadline)
            return;
        try
        {
            // a digest mismatch waits for this before starting its read repair, so the repair sees the replica it adds
            synchronized (this)
            {
                boolean speculate = !handler.isSignalled();
                context.run(() -> maybeTryAdditionalReplicas(speculate));
            }
        }
        catch (Throwable t)
        {
            logger.error("Failed to speculate for read {}", command.toRedactedCQLString(), t);
            handler.onNoSpeculativeRetry();
        }
    }

    private void onResponses(AsyncPromise<Void> done, RequestContext context, Executor executor, boolean logBlockingReadRepairAttempt)
    {
        try
        {
            try
            {
                handler.checkResults();
                assert digestResolver.isDataPresent() : "checkResults returned with no data present.";
            }
            catch (ReadTimeoutException e)
            {
                onReadTimeout();
                throw e;
            }

            if (digestResolver.responsesMatch())
            {
                setResult(digestResolver.getData());
                done.trySuccess(null);
                return;
            }

            execute(executor, countingWait(() -> context.run(() -> {
                try
                {
                    // the read is signalled, so no speculation starts after this; wait for one in progress
                    synchronized (this) {}
                    startRepair(logBlockingReadRepairAttempt);
                    maybeSendAdditionalDataRequests();
                    awaitReadRepair();
                    done.trySuccess(null);
                }
                catch (Throwable t)
                {
                    done.tryFailure(t);
                }
            })), context, done);
        }
        catch (Throwable t)
        {
            done.tryFailure(t);
        }
    }

    public void awaitReadRepair() throws ReadTimeoutException
    {
        try
        {
            readRepair.awaitReads();
        }
        catch (ReadTimeoutException e)
        {
            if (Tracing.isTracing())
                Tracing.trace("Timed out waiting on digest mismatch repair requests");
            else
                logger.trace("Timed out waiting on digest mismatch repair requests");
            // the caught exception here will have CL.ALL from the repair command,
            // not whatever CL the initial command was at (CASSANDRA-7947)
            throw new ReadTimeoutException(replicaPlan().consistencyLevel(), handler.blockFor - 1, handler.blockFor, true);
        }
    }

    boolean isDone()
    {
        return result != null;
    }

    public void maybeSendAdditionalDataRequests()
    {
        if (isDone())
            return;

        readRepair.maybeSendAdditionalReads();
    }

    public PartitionIterator getResult() throws ReadFailureException, ReadTimeoutException
    {
        Preconditions.checkState(result != null, "Result must be set first");
        return result;
    }
}
