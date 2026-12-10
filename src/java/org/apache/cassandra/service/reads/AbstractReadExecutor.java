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

import java.util.function.Predicate;

import com.google.common.base.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.transform.DuplicateRowChecker;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageProxy.LocalReadRunnable;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tracing.TraceState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.collect.Iterables.all;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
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

    protected final ReadCoordinator coordinator;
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
    // whether this read uses the replica response times and the budget of speculative_retry_replica_latency_enabled
    protected final boolean replicaLatency = DatabaseDescriptor.getSpeculativeRetryReplicaLatencyEnabled();
    // whether this read's requests count in ReplicaLoad, for read_replica_load_balancing_enabled
    protected final boolean replicaLoad = DatabaseDescriptor.getReadReplicaLoadBalancingEnabled();
    // whether the speculative retry goes to another replica than the first uncontacted one in plan order
    boolean backupRedirected;
    protected ReadCallback.ReplicaTiming replicaTiming;
    private boolean inFlight;

    AbstractReadExecutor(ReadCoordinator coordinator, ColumnFamilyStore cfs, ReadCommand command, ReplicaPlan.ForTokenRead replicaPlan, int initialDataRequestCount, Dispatcher.RequestTime requestTime)
    {
        this.coordinator = coordinator;
        this.command = command;
        this.replicaPlan = ReplicaPlan.shared(replicaPlan);
        this.initialDataRequestCount = initialDataRequestCount;
        // the ReadRepair and DigestResolver both need to see our updated
        this.readRepair = ReadRepair.create(coordinator, command, this.replicaPlan, requestTime);
        this.digestResolver = new DigestResolver<>(coordinator, command, this.replicaPlan, requestTime);
        this.handler = new ReadCallback<>(digestResolver, command, this.replicaPlan, requestTime);
        this.cfs = cfs;
        this.traceState = Tracing.instance.get();
        this.requestTime = requestTime;


        // Set the digest version (if we request some digests). This is the smallest version amongst all our target replicas since new nodes
        // knows how to produce older digest but the reverse is not true.
        // TODO: we need this when talking with pre-3.0 nodes. So if we preserve the digest format moving forward, we can get rid of this once
        // we stop being compatible with pre-3.0 nodes.
        int digestVersion = MessagingService.current_version;
        for (Replica replica : replicaPlan.contacts())
            digestVersion = Math.min(digestVersion, MessagingService.instance().versions.get(replica.endpoint()));
        command.setDigestVersion(digestVersion);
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
        readCommand = coordinator.maybeAllowOutOfRangeReads(readCommand, replicaPlan().consistencyLevel());

        for (Replica replica: replicas)
        {
            assert replica.isFull() || readCommand.acceptsTransient();

            InetAddressAndPort endpoint = replica.endpoint();
            if (replica.isSelf() && coordinator.localReadSupported())
            {
                hasLocalEndpoint = true;
                continue;
            }

            if (traceState != null)
                traceState.trace("reading {} from {}", readCommand.isDigestQuery() ? "digest" : "data", endpoint);

            if (null == message)
                message = readCommand.createMessage(false, requestTime).withEpoch(ClusterMetadata.current().epoch);

            if (replicaTiming != null)
                replicaTiming.sent(endpoint);
            coordinator.sendReadCommand(message, endpoint, handler);
        }

        // We delay the local (potentially blocking) read till the end to avoid stalling remote requests.
        if (hasLocalEndpoint)
        {
            logger.trace("reading {} locally", readCommand.isDigestQuery() ? "digest" : "data");
            if (replicaTiming != null)
                replicaTiming.sent(FBUtilities.getBroadcastAddressAndPort());
            Stage.READ.maybeExecuteImmediately(new LocalReadRunnable(readCommand, handler, requestTime));
        }
    }

    /**
     * Perform additional requests if it looks like the original will time out.  May block while it waits
     * to see if the original requests are answered first.
     */
    public abstract void maybeTryAdditionalReplicas();

    /**
     * send the initial set of requests
     */
    public void executeAsync()
    {
        if (replicaLatency)
        {
            SpeculationBudget.instance.readStarted();
            inFlight = true;
        }
        if (replicaLatency || replicaLoad)
            replicaTiming = handler.startReplicaTiming(replicaLoad);
        EndpointsForToken selected = replicaPlan().contacts();
        EndpointsForToken fullDataRequests = selected.filter(Replica::isFull, initialDataRequestCount);
        makeFullDataRequests(fullDataRequests);
        EndpointsForToken transientRequests = selected.filter(Replica::isTransient);
        makeTransientDataRequests(transientRequests);
        EndpointsForToken digestRequests = selected.filter(r -> r.isFull() && !fullDataRequests.contains(r));
        makeDigestRequests(digestRequests);
        coordinator.notifyOfInitialContacts(fullDataRequests, transientRequests, digestRequests);
        // a local read may have run before the last requests were sent
        if (replicaTiming != null)
            replicaTiming.requestsSent();
    }

    /**
     * @return an executor appropriate for the configured speculative read policy
     */
    public static AbstractReadExecutor getReadExecutor(ClusterMetadata metadata,
                                                       SinglePartitionReadCommand command,
                                                       ConsistencyLevel consistencyLevel,
                                                       ReadCoordinator coordinator,
                                                       Dispatcher.RequestTime requestTime) throws UnavailableException
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(command.metadata().id);
        SpeculativeRetryPolicy retry = cfs.metadata().params.speculativeRetry;

        ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forRead(metadata,
                                                                    keyspace,
                                                                    command.metadata().id,
                                                                    command.partitionKey().getToken(),
                                                                    command.indexQueryPlan(),
                                                                    consistencyLevel,
                                                                    retry,
                                                                    coordinator);

        // Speculative retry is disabled *OR*
        // 11980: Disable speculative retry if using EACH_QUORUM in order to prevent miscounting DC responses
        if (retry.equals(NeverSpeculativeRetryPolicy.INSTANCE) || consistencyLevel == ConsistencyLevel.EACH_QUORUM)
            return new NeverSpeculatingReadExecutor(coordinator, cfs, command, replicaPlan, requestTime, false);

        if (retry.equals(AlwaysSpeculativeRetryPolicy.INSTANCE))
            return new AlwaysSpeculatingReadExecutor(coordinator, cfs, command, replicaPlan, requestTime);

        // There are simply no extra replicas to speculate.
        // Handle this separately so it can record failed attempts to speculate due to lack of replicas
        if (replicaPlan.contacts().size() == replicaPlan.readCandidates().size())
        {
            boolean recordFailedSpeculation = consistencyLevel != ConsistencyLevel.ALL;
            return new NeverSpeculatingReadExecutor(coordinator, cfs, command, replicaPlan, requestTime, recordFailedSpeculation);
        }
        else // PERCENTILE or CUSTOM.
            return new SpeculatingReadExecutor(coordinator, cfs, command, replicaPlan, requestTime);
    }

    public boolean hasLocalRead()
    {
        return replicaPlan().lookup(FBUtilities.getBroadcastAddressAndPort()) != null;
    }

    /**
     *  Returns true if speculation should occur and if it should then block until it is time to
     *  send the speculative reads
     */
    boolean shouldSpeculateAndMaybeWait()
    {
        long now = preciseTime.now();
        long sampleLatencyNanos = MICROSECONDS.toNanos(cfs.speculationThresholdMicros(replicaLatency));
        // no latency information, or we're overloaded
        if (sampleLatencyNanos > command.getTimeout(NANOSECONDS))
        {
            if (logger.isTraceEnabled())
                logger.trace("Decided not to speculate as {}ns > {}ns", sampleLatencyNanos, command.getTimeout(NANOSECONDS));
            return false;
        }

        if (replicaLatency)
        {
            // the replica response times the threshold follows are measured from when the requests were sent
            long speculateAt = replicaTiming.requestsSentAtNanos() + sampleLatencyNanos;
            long deadline = requestTime.computeDeadline(command.getTimeout(NANOSECONDS));
            if (speculateAt >= deadline || now >= deadline)
                return false;
            return !handler.awaitUntil(speculateAt) && preciseTime.now() < deadline;
        }

        if (now + sampleLatencyNanos > requestTime.clientDeadline())
        {
            logger.trace("Decided not to speculate as native transport timeout will be reached before speculating");
            return false;
        }

        // We track latency based on request processing time, since the amount of time that request spends in the queue
        // is not a representative metric of replica performance.
        if (logger.isTraceEnabled())
            logger.trace("Awaiting {}ns before speculating", sampleLatencyNanos);

        return !handler.awaitUntil(requestTime.startedAtNanos() + sampleLatencyNanos);
    }

    /**
     * Called once the read no longer waits for its first responses, so it no longer counts as a read in flight for
     * {@link SpeculationBudget}. Can be called more than once.
     */
    public void onResponsesDone()
    {
        if (!inFlight)
            return;

        inFlight = false;
        SpeculationBudget.instance.readFinished();
    }

    ReplicaPlan.ForTokenRead replicaPlan()
    {
        return replicaPlan.get();
    }

    /**
     * @return the replica to send a speculative retry to, among the uncontacted candidates that are {@code eligible}:
     * the first in plan order, or with read_replica_load_balancing_enabled one with fewer requests in flight; reads
     * using an index keep the plan order, which prefers replicas whose index is built
     */
    Replica extraReplica(Predicate<Replica> eligible)
    {
        ReplicaPlan.ForTokenRead plan = replicaPlan();
        Replica first = plan.firstUncontactedCandidate(eligible);
        if (first == null || !replicaLoad || command.indexQueryPlan() != null || plan.replicationStrategy().hasTransientReplicas()
            || plan.readCandidates().size() - plan.contacts().size() < 2)
            return first;
        Replica target = ReplicaLoad.instance.backupTarget(first, plan.readCandidates().filter(r -> !r.equals(first) && eligible.test(r) && !plan.contacts().contains(r)));
        backupRedirected = target != first;
        return target;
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

        public NeverSpeculatingReadExecutor(ReadCoordinator coordinator,
                                            ColumnFamilyStore cfs,
                                            ReadCommand command,
                                            ReplicaPlan.ForTokenRead replicaPlan,
                                            Dispatcher.RequestTime requestTime,
                                            boolean logFailedSpeculation)
        {
            super(coordinator, cfs, command, replicaPlan, 1, requestTime);
            this.logFailedSpeculation = logFailedSpeculation;
        }

        public void maybeTryAdditionalReplicas()
        {
            if (shouldSpeculateAndMaybeWait() && logFailedSpeculation)
            {
                cfs.metric.speculativeInsufficientReplicas.inc();
            }
        }
    }

    static class SpeculatingReadExecutor extends AbstractReadExecutor
    {
        private volatile boolean speculated = false;

        public SpeculatingReadExecutor(ReadCoordinator coordinator,
                                       ColumnFamilyStore cfs,
                                       ReadCommand command,
                                       ReplicaPlan.ForTokenRead replicaPlan,
                                       Dispatcher.RequestTime requestTime)
        {
            // We're hitting additional targets for read repair (??).  Since our "extra" replica is the least-
            // preferred by the snitch, we do an extra data read to start with against a replica more
            // likely to respond; better to let RR fail than the entire query.
            super(coordinator, cfs, command, replicaPlan, replicaPlan.readQuorum() < replicaPlan.contacts().size() ? 2 : 1, requestTime);
        }

        public void maybeTryAdditionalReplicas()
        {
            if (shouldSpeculateAndMaybeWait())
            {
                if (replicaLatency)
                {
                    speculateWithinBudget();
                    return;
                }

                //Handle speculation stats first in case the callback fires immediately
                cfs.metric.speculativeRetries.inc();
                speculated = true;

                ReadCommand retryCommand;
                Replica extraReplica;
                if (handler.resolver.isDataPresent())
                {
                    extraReplica = extraReplica(replica -> true);

                    // we should only use a SpeculatingReadExecutor if we have an extra replica to speculate against
                    assert extraReplica != null;

                    retryCommand = extraReplica.isTransient()
                            ? command.copyAsTransientQuery(extraReplica)
                            : command.copyAsDigestQuery(extraReplica);
                }
                else
                {
                    extraReplica = extraReplica(Replica::isFull);
                    retryCommand = command;
                    if (extraReplica == null)
                    {
                        cfs.metric.speculativeInsufficientReplicas.inc();
                        // cannot safely speculate a new data request, without more work - requests assumed to be
                        // unique per endpoint, and we have no full nodes left to speculate against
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

                Message<ReadCommand> message = retryCommand.createMessage(false, requestTime);
                if (backupRedirected)
                    cfs.metric.replicaLoadBackupRedirected.inc();
                if (replicaTiming != null)
                    replicaTiming.sent(extraReplica.endpoint());
                MessagingService.instance().sendWithCallback(message, extraReplica.endpoint(), handler);
            }
        }

        /**
         * Speculates as {@link #maybeTryAdditionalReplicas()} does, if {@link SpeculationBudget} allows it, with the
         * permit held by {@link #replicaTiming} until the extra replica answers or fails.
         */
        private void speculateWithinBudget()
        {
            boolean dataPresent = handler.resolver.isDataPresent();
            Replica extraReplica = dataPresent ? extraReplica(replica -> true) : extraReplica(Replica::isFull);
            if (extraReplica == null)
            {
                cfs.metric.speculativeInsufficientReplicas.inc();
                return;
            }

            // a coordinator's own reads are often the only ones of a read at ONE, slow or not
            InetAddressAndPort around = replicaTiming.onlyPending();
            if (around != null && around.equals(FBUtilities.getBroadcastAddressAndPort()))
                around = null;
            SpeculationBudget.Permit permit = SpeculationBudget.instance.tryAcquire(around);
            if (permit == SpeculationBudget.Permit.REFUSED)
            {
                cfs.metric.speculativeRetriesOverBudget.inc();
                return;
            }
            if (permit == SpeculationBudget.Permit.AROUND_SLOW_REPLICA)
                cfs.metric.speculativeRetriesAroundSlowReplica.inc();

            Message<ReadCommand> message;
            try
            {
                ReadCommand retryCommand;
                if (!dataPresent)
                    retryCommand = command;
                else if (extraReplica.isTransient())
                    retryCommand = command.copyAsTransientQuery(extraReplica);
                else
                    retryCommand = command.copyAsDigestQuery(extraReplica);
                message = retryCommand.createMessage(false, requestTime);
            }
            catch (Throwable t)
            {
                SpeculationBudget.instance.release(around);
                throw t;
            }

            cfs.metric.speculativeRetries.inc();
            speculated = true;
            super.replicaPlan.addToContacts(extraReplica);
            if (backupRedirected)
                cfs.metric.replicaLoadBackupRedirected.inc();
            if (traceState != null)
                traceState.trace("speculating read retry on {}", extraReplica);
            logger.trace("speculating read retry on {}", extraReplica);

            replicaTiming.speculated(extraReplica.endpoint(), true, around);
            MessagingService.instance().sendWithCallback(message, extraReplica.endpoint(), handler);
        }

        @Override
        void onReadTimeout()
        {
            //Shouldn't be possible to get here without first attempting to speculate even if the
            //timing is bad, unless the speculation budget was used up or it was too late to speculate
            assert speculated || replicaLatency;
            if (speculated || !replicaLatency)
                cfs.metric.speculativeFailedRetries.inc();
        }
    }

    private static class AlwaysSpeculatingReadExecutor extends AbstractReadExecutor
    {
        public AlwaysSpeculatingReadExecutor(ReadCoordinator coordinator,
                                             ColumnFamilyStore cfs,
                                             ReadCommand command,
                                             ReplicaPlan.ForTokenRead replicaPlan,
                                             Dispatcher.RequestTime requestTime)
        {
            // presumably, we speculate an extra data request here in case it is our data request that fails to respond,
            // and there are no more nodes to consult
            super(coordinator, cfs, command, replicaPlan, replicaPlan.contacts().size() > 1 ? 2 : 1, requestTime);
        }

        public void maybeTryAdditionalReplicas()
        {
            // no-op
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
            // reads that can't speculate, such as at ALL or EACH_QUORUM, would raise the threshold of those that can
            if (replicaLatency && this instanceof SpeculatingReadExecutor && replicaTiming.latencyNanos() >= 0)
                cfs.recordReplicaReadLatency(replicaTiming.latencyNanos());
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
        finally
        {
            onResponsesDone();
        }

        // return immediately, or begin a read repair
        if (digestResolver.responsesMatch())
        {
            setResult(digestResolver.getData());
        }
        else
        {
            Tracing.trace("Digest mismatch: Mismatch for key {}", getKey());
            readRepair.startRepair(digestResolver, this::setResult);
            if (logBlockingReadRepairAttempt)
            {
                logger.info("Blocking Read Repair triggered for query [{}] at CL.{} with endpoints {}",
                            command.toCQLString(),
                            replicaPlan().consistencyLevel(),
                            replicaPlan().contacts());
            }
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
            throw new ReadTimeoutException(replicaPlan().consistencyLevel(), handler.replicaPlan().readQuorum() - 1, handler.replicaPlan().readQuorum(), true);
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
