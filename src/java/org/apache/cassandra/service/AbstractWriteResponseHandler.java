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
package org.apache.cassandra.service;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlan.ForWrite;
import org.apache.cassandra.metrics.ReplicaResponseSizeMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.writes.thresholds.CoordinatorWriteWarnings;
import org.apache.cassandra.service.writes.thresholds.WriteWarningContext;
import org.apache.cassandra.service.writes.thresholds.WriteWarningsSnapshot;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.lang.Long.MAX_VALUE;
import static java.lang.Math.min;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;
import static org.apache.cassandra.config.DatabaseDescriptor.getCounterWriteRpcTimeout;
import static org.apache.cassandra.config.DatabaseDescriptor.getWriteRpcTimeout;
import static org.apache.cassandra.db.WriteType.COUNTER;
import static org.apache.cassandra.exceptions.RequestFailureReason.COORDINATOR_BEHIND;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;
import static org.apache.cassandra.locator.Replicas.countInOurDc;
import static org.apache.cassandra.schema.Schema.instance;
import static org.apache.cassandra.service.StorageProxy.WritePerformer;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

public abstract class AbstractWriteResponseHandler<T> implements RequestCallback<T>
{
    protected static final Logger logger = LoggerFactory.getLogger(AbstractWriteResponseHandler.class);

    // Count down until all responses and expirations have occured before deciding whether the ideal CL was reached.
    private AtomicInteger responsesAndExpirations;
    private final Condition condition = newOneTimeCondition();
    protected final ReplicaPlan.ForWrite replicaPlan;
    protected final ExecutionTimeSensorAccumulator execTimeAccumulator;

    public final Runnable callback;
    protected final WriteType writeType;
    protected static final AtomicIntegerFieldUpdater<AbstractWriteResponseHandler> failuresUpdater =
        AtomicIntegerFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, "failures");
    private volatile int failures = 0;
    private static final AtomicIntegerFieldUpdater<AbstractWriteResponseHandler> alreadyHintedForRetryOnDifferentSystemUpdater =
        AtomicIntegerFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, "alreadyHintedForRetryOnDifferentSystem");
    // Only write a hint to be applied as a transaction once
    private volatile int alreadyHintedForRetryOnDifferentSystem = 0;
    // Used by CNDB
    protected volatile Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint;
    private final Dispatcher.RequestTime requestTime;
    private @Nullable final Supplier<Mutation> hintOnFailure;
    private volatile WriteWarningContext warningContext;
    private static final AtomicReferenceFieldUpdater<AbstractWriteResponseHandler, WriteWarningContext> warningsUpdater =
        AtomicReferenceFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, WriteWarningContext.class, "warningContext");

    protected final RequestSensors requestSensors;

    private static final AtomicReferenceFieldUpdater<AbstractWriteResponseHandler, ReplicaWarnings.Received> replicaWarningsUpdater =
        AtomicReferenceFieldUpdater.newUpdater(AbstractWriteResponseHandler.class, ReplicaWarnings.Received.class, "replicaWarnings");
    private volatile ReplicaWarnings.Received replicaWarnings;

    /**
      * Delegate to another WriteResponseHandler or possibly this one to track if the ideal consistency level was reached.
      * Will be set to null if ideal CL was not configured
      * Will be set to an AWRH delegate if ideal CL was configured
      * Will be same as "this" if this AWRH is the ideal consistency level
      */
    private AbstractWriteResponseHandler idealCLDelegate;

    /**
     * We don't want to increment the writeFailedIdealCL if we didn't achieve the original requested CL
     */
    private boolean requestedCLAchieved = false;

    /**
     * @param callback           A callback to be called when the write is successful or can't be any more, see {@link #failureReason()}.
     * @param hintOnFailure
     * @param requestTime
     */
    protected AbstractWriteResponseHandler(ForWrite replicaPlan, Runnable callback, WriteType writeType,
                                           Supplier<Mutation> hintOnFailure, Dispatcher.RequestTime requestTime)
    {
        this.replicaPlan = replicaPlan;
        this.callback = callback;
        this.writeType = writeType;
        this.hintOnFailure = hintOnFailure;
        this.requestTime = requestTime;
        this.requestSensors = RequestTracker.instance.get();
        this.execTimeAccumulator = new ExecutionTimeSensorAccumulator(replicaPlan.writeQuorum());
    }

    public int failures()
    {
        return failures;
    }

    public Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint()
    {
        return Collections.unmodifiableMap(getFailureReasonByEndpointMap());
    }

    public void get() throws WriteTimeoutException, WriteFailureException, RetryOnDifferentSystemException
    {
        try
        {
            boolean signaled = await();

            if (!signaled)
                throwTimeout();

            int candidateReplicaCount = candidateReplicaCount();
            if (blockFor() + failures > candidateReplicaCount)
            {
                // failures keeps incrementing, and this.failureReasonByEndpoint keeps getting new entries after signaling.
                // Simpler to reason about what happened by copying this.failureReasonByEndpoint and then inferring
                // failures from it
                final Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint = getFailureReasonByEndpointMap().keySet().stream()
                                            .filter(this::waitingFor) // DatacenterWriteResponseHandler filters errors from remote DCs
                                            .collect(toImmutableMap(Function.identity(), getFailureReasonByEndpointMap()::get));
                final int failures = failureReasonByEndpoint.size();
                if (RequestCallback.isTimeout(failureReasonByEndpoint))
                    throwTimeout();

                int transactionRetryErrors = 0;
                int coordinatorBehindErrors = 0;
                for (RequestFailureReason reason : failureReasonByEndpoint.values())
                {
                    if (reason == RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM)
                        transactionRetryErrors++;
                    if (reason == COORDINATOR_BEHIND)
                        coordinatorBehindErrors++;
                }
                int totalRetriableFailures = transactionRetryErrors + coordinatorBehindErrors;

                // Retrying might fix this
                if (candidateReplicaCount - failures + totalRetriableFailures  >= blockFor())
                {
                    // Doesn't matter which we throw really but for clarity/metrics be specific
                    // Retrying on the correct system might make this write succeed
                    if (transactionRetryErrors > 0)
                        throw new RetryOnDifferentSystemException();
                    if (coordinatorBehindErrors > 0)
                        throw new CoordinatorBehindException("Write request failed due to coordinator behind");
                }

                throw new WriteFailureException(replicaPlan.consistencyLevel(), ackCount(), blockFor(), writeType, getFailureReasonByEndpointMap());
            }

            if (replicaPlan.stillAppliesTo(ClusterMetadata.current()))
            {
                if (warningContext != null)
                {
                    WriteWarningsSnapshot snapshot = warningContext.snapshot();
                    if (!snapshot.isEmpty() && hintOnFailure != null)
                        CoordinatorWriteWarnings.update(hintOnFailure.get(), snapshot);
                }
            }
        }
        finally
        {
            ReplicaWarnings.Received received = replicaWarnings;
            if (received != null)
                ReplicaWarnings.publish(received.snapshot());
        }
    }

    protected WriteWarningContext getWarningContext()
    {
        WriteWarningContext current;
        while (true)
        {
            current = warningContext;
            if (current != null)
                return current;

            current = new WriteWarningContext();
            if (warningsUpdater.compareAndSet(this, null, current))
                return current;
        }
    }

    public boolean await() throws UncheckedInterruptedException
    {
        long timeoutNanos = currentTimeoutNanos();
        try
        {
            return condition.await(timeoutNanos, NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    private void throwTimeout()
    {
        int blockedFor = blockFor();
        int acks = ackCount();
        // It's pretty unlikely, but we can race between exiting await above and here, so
        // that we could now have enough acks. In that case, we "lie" on the acks count to
        // avoid sending confusing info to the user (see CASSANDRA-6491).
        if (acks >= blockedFor)
            acks = blockedFor - 1;
        throw new WriteTimeoutException(writeType, replicaPlan.consistencyLevel(), acks, blockedFor);
    }

    public long currentTimeoutNanos()
    {
        long now = nanoTime();
        long requestTimeout = writeType == COUNTER
                              ? getCounterWriteRpcTimeout(NANOSECONDS)
                              : getWriteRpcTimeout(NANOSECONDS);
        return requestTime.computeTimeout(now, requestTimeout);
    }

    public ReplicaPlan.ForWrite replicaPlan()
    {
        return replicaPlan;
    }

    public WriteType writeType()
    {
        return writeType;
    }

    public Dispatcher.RequestTime requestTime()
    {
        return requestTime;
    }
    
    // Used by CNDB
    public Supplier<Mutation> hintOnFailure()
    {
        return hintOnFailure;
    }

    /**
     * Set a delegate ideal CL write response handler. Note that this could be the same as this
     * if the ideal CL and requested CL are the same.
     */
    public void setIdealCLResponseHandler(AbstractWriteResponseHandler handler)
    {
        this.idealCLDelegate = handler;
        idealCLDelegate.responsesAndExpirations = new AtomicInteger(replicaPlan.contacts().size());
    }

    /**
     * This logs the response but doesn't do any further processing related to this write response handler
     * on whether the CL was achieved. Only call this after the subclass has completed all it's processing
     * since the subclass instance may be queried to find out if the CL was achieved.
     */
    protected final void logResponseToIdealCLDelegate(Message<T> m)
    {
        //Tracking ideal CL was not configured
        if (idealCLDelegate == null)
        {
            return;
        }

        if (idealCLDelegate == this)
        {
            //Processing of the message was already done since this is the handler for the
            //ideal consistency level. Just decrement the counter.
            decrementResponseOrExpired();
        }
        else
        {
            //Let the delegate do full processing, this will loop back into the branch above
            //with idealCLDelegate == this, because the ideal write handler idealCLDelegate will always
            //be set to this in the delegate.
            idealCLDelegate.onResponse(m);
        }
    }

    protected final void logFailureOrTimeoutToIdealCLDelegate()
    {
        //Tracking ideal CL was not configured
        if (idealCLDelegate == null)
        {
            return;
        }

        //The requested CL matched ideal CL so reuse this object
        if (idealCLDelegate == this)
        {
            decrementResponseOrExpired();
        }
        else
        {
            //Have the delegate track the expired response
            idealCLDelegate.decrementResponseOrExpired();
        }
    }

    public void expired()
    {
        logFailureOrTimeoutToIdealCLDelegate();
    }

    /**
     * @return the minimum number of endpoints that must respond.
     */
    public int blockFor()
    {
        // During bootstrap, we have to include the pending endpoints or we may fail the consistency level
        // guarantees (see #833)
        return replicaPlan.writeQuorum();
    }

    /**
     * TODO: this method is brittle for its purpose of deciding when we should fail a query;
     *       this needs to be aware of which nodes are live/down
     * @return the total number of endpoints the request can send to.
     */
    public int candidateReplicaCount()
    {
        if (replicaPlan.consistencyLevel().isDatacenterLocal())
            return countInOurDc(replicaPlan.liveAndDown()).allReplicas();

        return replicaPlan.liveAndDown().size();
    }

    public ConsistencyLevel consistencyLevel()
    {
        return replicaPlan.consistencyLevel();
    }

    /**
     * @return true if the message counts towards the blockFor() threshold
     */
    public boolean waitingFor(InetAddressAndPort from)
    {
        return true;
    }

    /**
     * @return number of responses received
     */
    public abstract int ackCount();

    public Dispatcher.RequestTime getRequestTime()
    {
        return requestTime;
    }

    /**
     * null message means "response from local write"
     */
    public abstract void onResponse(Message<T> msg);

    /**
     * Counts a hint written for a CL.ANY write as a response. Handlers for CL.ANY don't pass it to the ideal CL
     * delegate, which already counted the hinted replicas as expired.
     */
    public void onHintWritten()
    {
        onResponse(null);
    }
    
    /**
     * Track the size of a response message from a replica
     * @param msg the response message
     */
    protected void trackReplicaResponseSize(Message<T> msg)
    {
        if (!ReplicaResponseSizeMetrics.isMetricsEnabled())
            return;
            
        // Only track remote responses (local responses have null from field)
        // Also check that we have a valid payload and serializer
        if (msg != null && msg.from() != null && msg.payload != null && msg.verb().serializer() != null)
        {
            int responseSize = msg.payloadSize(MessagingService.current_version);
            ReplicaResponseSizeMetrics.recordWriteResponseSize(responseSize);
        }
    }

    public void signal()
    {
        //The ideal CL should only count as a strike if the requested CL was achieved.
        //If the requested CL is not achieved it's fine for the ideal CL to also not be achieved.
        if (idealCLDelegate != null && blockFor() + failures <= candidateReplicaCount())
        {
            idealCLDelegate.requestedCLAchieved = true;
            if (idealCLDelegate == this)
            {
                replicaPlan.keyspace().metric.idealCLWriteLatency.addNano(nanoTime() - requestTime.startedAtNanos());
            }
        }

        condition.signalAll();
        if (callback != null)
            callback.run();
    }

    /**
     * @return why the consistency level can't be reached any more, or null if it can. If a replica refused the write
     * because this node was behind, it has caught up, and the reason is {@link RequestFailureReason#COORDINATOR_BEHIND}.
     */
    public @Nullable RequestFailureReason failureReason()
    {
        if (blockFor() + failures <= candidateReplicaCount())
            return null;

        boolean isTimeout = true;
        for (Map.Entry<InetAddressAndPort, RequestFailureReason> entry : getFailureReasonByEndpointMap().entrySet())
        {
            if (!waitingFor(entry.getKey()))
                continue;
            if (entry.getValue() == COORDINATOR_BEHIND)
                return COORDINATOR_BEHIND;
            isTimeout &= entry.getValue() == RequestFailureReason.TIMEOUT;
        }
        return isTimeout ? RequestFailureReason.TIMEOUT : RequestFailureReason.UNKNOWN;
    }

    /**
     * @return true if condition is signaled either for success or failure
     */
    @VisibleForTesting
    public boolean isCompleted()
    {
        return condition.isSignalled();
    }

    /**
     * @return true if condition is signaled for failure
     */
    public boolean isCompletedExceptionally()
    {
        return isCompleted() && blockFor() + failures > candidateReplicaCount();
    }

    @Override
    public void onFailure(InetAddressAndPort from, RequestFailure failure)
    {
        logger.trace("Got failure {} from {}", failure, from);

        int n = waitingFor(from)
                ? failuresUpdater.incrementAndGet(this)
                : failures;

        if (failureReasonByEndpoint == null)
            synchronized (this)
            {
                if (failureReasonByEndpoint == null)
                    failureReasonByEndpoint = new ConcurrentHashMap<>();
            }
        failureReasonByEndpoint.put(from, failure.reason);

        logFailureOrTimeoutToIdealCLDelegate();

        if (blockFor() + n > candidateReplicaCount())
            signal();

        // If the failure was RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM then we only want to hint once
        // and not for each instance since odds are it will be applied as a transaction at all replicas
        if (hintOnFailure != null && StorageProxy.shouldHint(replicaPlan.lookup(from)) && requestTime.shouldSendHints())
        {
            if (failure.reason == RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM)
            {
                if (alreadyHintedForRetryOnDifferentSystemUpdater.compareAndSet(this, 0, 1))
                {
                    if (hintOnFailure instanceof Commit)
                        StorageProxy.submitHintForRetryOnDifferentSystem((Commit) hintOnFailure);
                    else
                        StorageProxy.submitHintForRetryOnDifferentSystem(hintOnFailure.get());
                }
            }
            else if (hintOnFailure instanceof Commit)
            {
                StorageProxy.submitHint((Commit) hintOnFailure, replicaPlan.lookup(from));
            }
            else
            {
                StorageProxy.submitHint(hintOnFailure.get(), replicaPlan.lookup(from), null);
            }
        }
    }

    @Override
    public boolean invokeOnFailure()
    {
        return true;
    }

    @Override
    public RequestSensors getRequestSensors()
    {
        return requestSensors;
    }

    @Override
    public void addReplicaWarnings(Message<?> response)
    {
        if (!waitingFor(response.from()))
            return;

        List<String> warnings = ReplicaWarnings.fromResponse(response);
        if (warnings != null)
            addReplicaWarnings(warnings);
    }

    @Override
    public void addReplicaWarnings(List<String> warnings)
    {
        ReplicaWarnings.received(replicaWarningsUpdater, this).add(warnings);
    }

    /**
     * Drops the replica warnings this handler received and will receive, for a write that isn't the client's.
     */
    public void discardReplicaWarnings()
    {
        ReplicaWarnings.received(replicaWarningsUpdater, this).discard();
    }

    @Override
    public void accumulateExecutionTimeSensor(Context context, Type type, double value)
    {
        execTimeAccumulator.accumulate(context, type, value);
    }

    /**
     * Decrement the counter for all responses/expirations and if the counter
     * hits 0 check to see if the ideal consistency level (this write response handler)
     * was reached using the signal.
     */
    private final void decrementResponseOrExpired()
    {
        int decrementedValue = responsesAndExpirations.decrementAndGet();
        if (decrementedValue == 0)
        {
            // The condition being signaled is a valid proxy for the CL being achieved
            // Only mark it as failed if the requested CL was achieved.
            if (!condition.isSignalled() && requestedCLAchieved)
            {
                replicaPlan.keyspace().metric.writeFailedIdealCL.inc();
            }
        }
    }

    /**
     * Cheap Quorum backup.  If we failed to reach quorum with our initial (full) nodes, reach out to other nodes.
     */
    public void maybeTryAdditionalReplicas(IMutation mutation, WritePerformer writePerformer, String localDC)
    {
        EndpointsForToken uncontacted = replicaPlan.liveUncontacted();
        if (uncontacted.isEmpty())
            return;

        long timeout = MAX_VALUE;
        List<ColumnFamilyStore> cfs = mutation.getTableIds().stream()
                                              .map(instance::getColumnFamilyStoreInstance)
                                              .collect(toList());
        for (ColumnFamilyStore cf : cfs)
            timeout = min(timeout, cf.additionalWriteLatencyMicros);

        // no latency information, or we're overloaded
        if (timeout > mutation.getTimeout(MICROSECONDS))
            return;

        try
        {
            if (!condition.await(timeout, MICROSECONDS))
            {
                for (ColumnFamilyStore cf : cfs)
                    cf.metric.additionalWrites.inc();

                writePerformer.apply(mutation, replicaPlan.withContacts(uncontacted),
                                     (AbstractWriteResponseHandler<IMutation>) this,
                                     localDC,
                                     requestTime);
            }
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    private Map<InetAddressAndPort, RequestFailureReason> getFailureReasonByEndpointMap()
    {
        return failureReasonByEndpoint != null ? failureReasonByEndpoint : Collections.emptyMap();
    }
}
