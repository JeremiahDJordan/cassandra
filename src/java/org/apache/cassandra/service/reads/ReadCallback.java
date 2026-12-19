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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import com.google.common.collect.ImmutableMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.StaleTableMetadataException;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ReplicaResponseSizeMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.atomic.AtomicIntegerFieldUpdater.newUpdater;
import static org.apache.cassandra.exceptions.RequestFailureReason.COORDINATOR_BEHIND;
import static org.apache.cassandra.exceptions.RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM;
import static org.apache.cassandra.tracing.Tracing.isTracing;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

public class ReadCallback<E extends Endpoints<E>, P extends ReplicaPlan.ForRead<E, P>> implements ReadRequestCallback<ReadResponse>
{
    protected static final Logger logger = LoggerFactory.getLogger(ReadCallback.class);

    public final ResponseResolver<E, P> resolver;
    final Condition condition = newOneTimeCondition();
    private final Dispatcher.RequestTime requestTime;
    // this uses a plain reference, but is initialised before handoff to any other threads; the later updates
    // may not be visible to the threads immediately, but ReplicaPlan only contains final fields, so they will never see an uninitialised object
    final ReplicaPlan.Shared<E, P> replicaPlan;
    private final ReadCommand command;
    private static final AtomicIntegerFieldUpdater<ReadCallback> failuresUpdater
            = newUpdater(ReadCallback.class, "failures");
    private volatile int failures = 0;
    private final Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint;
    private volatile WarningContext warningContext;
    private static final AtomicReferenceFieldUpdater<ReadCallback, WarningContext> warningsUpdater
        = AtomicReferenceFieldUpdater.newUpdater(ReadCallback.class, WarningContext.class, "warningContext");
    private volatile boolean couldSpeculate;
    private final int initialContacts;
    private final RequestSensors requestSensors;
    private final ExecutionTimeSensorAccumulator execTimeAccumulator;

    public ReadCallback(ResponseResolver<E, P> resolver, ReadCommand command, ReplicaPlan.Shared<E, P> replicaPlan, Dispatcher.RequestTime requestTime)
    {
        this(resolver, command, replicaPlan, requestTime, false);
    }

    /**
     * @param couldSpeculate whether the caller may send one more request, to a read candidate it hasn't contacted, for
     * a speculative retry (see {@link #onFailure})
     */
    public ReadCallback(ResponseResolver<E, P> resolver, ReadCommand command, ReplicaPlan.Shared<E, P> replicaPlan, Dispatcher.RequestTime requestTime, boolean couldSpeculate)
    {
        this.command = command;
        this.resolver = resolver;
        this.requestTime = requestTime;
        this.replicaPlan = replicaPlan;
        this.failureReasonByEndpoint = new ConcurrentHashMap<>();
        // we don't support read repair (or rapid read protection) for range scans yet (CASSANDRA-6897)
        assert !(command instanceof PartitionRangeReadCommand) || replicaPlan().readQuorum() >= replicaPlan().contacts().size();
        this.couldSpeculate = couldSpeculate;
        this.initialContacts = replicaPlan().contacts().size();

        if (logger.isTraceEnabled())
            logger.trace("Blockfor is {}; setting up requests to {}", replicaPlan().readQuorum(), this.replicaPlan);
        this.requestSensors = RequestTracker.instance.get();
        this.execTimeAccumulator = new ExecutionTimeSensorAccumulator(replicaPlan().readQuorum());
    }

    protected P replicaPlan()
    {
        return replicaPlan.get();
    }

    public ConsistencyLevel consistencyLevel()
    {
        return replicaPlan().consistencyLevel();
    }

    public ReadCommand command()
    {
        return command;
    }

    @Override
    public Context sensorsContext()
    {
        return Context.from(command);
    }

    @Override
    public RequestSensors getRequestSensors()
    {
        return requestSensors;
    }

    @Override
    public void accumulateExecutionTimeSensor(Context context, Type type, double value)
    {
        execTimeAccumulator.accumulate(context, type, value);
    }

    public boolean await(long commandTimeout, TimeUnit unit)
    {
        return awaitUntil(requestTime.computeDeadline(unit.toNanos(commandTimeout)));
    }

    /**
     * In case of speculation, we want to time out the request immediately if we have _also_ hit a deadline.
     *
     * For example, we have a read timeout of 10s, 99% latency of 5 seconds, native_transport_timeout of 12s,
     * and time base is QUEUE:
     *   * Request has spent 3 seconds in the queue. Here, we will wait for 2 seconds and try to speculate
     *   * Request has spent 10 seconds in the queue. Here, we will wait for 0 seconds and try to speculate
     *
     *  If the time base is REQUEST:
     *   * Request has spent 10 seconds in the queue. Here, we will only wait 2 seconds and then try to speculate
     *
     * We should _not_ speculate in all these cases, since by that time we are already past request deadline.
     */
    public boolean awaitUntil(long deadline)
    {
        try
        {
            return condition.awaitUntil(deadline);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    public void awaitResults() throws ReadFailureException, ReadTimeoutException
    {
        boolean signaled = await(command.getTimeout(MILLISECONDS), TimeUnit.MILLISECONDS);
        /**
         * Here we are checking isDataPresent in addition to the responses size because there is a possibility
         * that an asynchronous speculative execution request could be returning after a local failure already
         * signaled. Responses may have been set while the data reference is not yet.
         * See {@link DigestResolver#preprocess(Message)}
         * CASSANDRA-16097
         */
        int received = resolver.responses.size();
        boolean failed = failures > 0 && (replicaPlan().readQuorum() > received || !resolver.isDataPresent());
        // If all messages came back as a TIMEOUT then signaled=true and failed=true.
        // Need to distinguish between a timeout and a failure (network, bad data, etc.), so store an extra field.
        // see CASSANDRA-17828
        boolean timedout = !signaled;
        if (failed)
            timedout = RequestCallback.isTimeout(new HashMap<>(failureReasonByEndpoint));
        WarningContext warnings = warningContext;
        // save the snapshot so abort state is not changed between now and when mayAbort gets called
        WarningsSnapshot snapshot = null;
        if (warnings != null)
        {
            snapshot = warnings.snapshot();
            // this is possible due to a race condition between waiting and responding
            // network thread creates the WarningContext to update metrics, but we are actively reading and see it is empty
            // this is likely to happen when a timeout happens or from a speculative response
            if (!snapshot.isEmpty())
                CoordinatorWarnings.update(command, snapshot);
        }

        if (signaled && !failed && replicaPlan().stillAppliesTo(ClusterMetadata.current()))
            return;

        if (isTracing())
        {
            String gotData = received > 0 ? (resolver.isDataPresent() ? " (including data)" : " (only digests)") : "";
            Tracing.trace("{}; received {} of {} responses{}", !timedout ? "Failed" : "Timed out", received, replicaPlan().readQuorum(), gotData);
        }
        else if (logger.isDebugEnabled())
        {
            String gotData = received > 0 ? (resolver.isDataPresent() ? " (including data)" : " (only digests)") : "";
            logger.debug("{}; received {} of {} responses{}", !timedout ? "Failed" : "Timed out", received, replicaPlan().readQuorum(), gotData);
        }

        if (snapshot != null)
            snapshot.maybeAbort(command, replicaPlan().consistencyLevel(), received, replicaPlan().readQuorum(), resolver.isDataPresent(), failureReasonByEndpoint);

        // failures keeps incrementing, and this.failureReasonByEndpoint keeps getting new entries after signaling.
        // Simpler to reason about what happened by copying this.failureReasonByEndpoint and then inferring
        // failures from it
        final Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint = ImmutableMap.copyOf(this.failureReasonByEndpoint);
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

        // the coordinator has caught up, so a command built from older table metadata would be rejected again
        if (coordinatorBehindErrors > 0)
            StaleTableMetadataException.throwIfStale(command.metadata());

        // TODO (nicetohave): This could be smarter and check if retrying would succeed instead of pessimistically
        // failing unless all errors are retriable
        if (!timedout && totalRetriableFailures > 0 && totalRetriableFailures == failureReasonByEndpoint.size())
        {
            // Doesn't matter which we throw really but for clarity/metrics be specific
            // Retrying on the correct system might make this write succeed
            if (transactionRetryErrors > 0)
                throw new RetryOnDifferentSystemException();
            if (coordinatorBehindErrors > 0)
                throw new CoordinatorBehindException("Read request failed due to coordinator behind");
        }


        // Same as for writes, see AbstractWriteResponseHandler
        throw !timedout
            ? new ReadFailureException(replicaPlan().consistencyLevel(), received, replicaPlan().readQuorum(), resolver.isDataPresent(), failureReasonByEndpoint)
            : new ReadTimeoutException(replicaPlan().consistencyLevel(), received, replicaPlan().readQuorum(), resolver.isDataPresent());
    }

    @Override
    public void onResponse(Message<ReadResponse> message)
    {
        assertWaitingFor(message.from());
        Map<ParamType, Object> params = message.header.params();
        InetAddressAndPort from = message.from();
        if (WarningContext.isSupported(params.keySet()))
        {
            RequestFailure reason = getWarningContext().updateCounters(params, from);
            replicaPlan().collectFailure(message.from(), reason);
            if (reason != null)
            {
                onFailure(message.from(), reason);
                return;
            }
        }
        execTimeAccumulator.onResponse(requestSensors);
        resolver.preprocess(message);
        replicaPlan().collectSuccess(message.from());

        trackReplicaResponseSize(message);

        /*
         * Ensure that data is present and the response accumulator has properly published the
         * responses it has received. This may result in not signaling immediately when we receive
         * the minimum number of required results, but it guarantees at least the minimum will
         * be accessible when we do signal. (see CASSANDRA-16807)
         */
        if (resolver.isDataPresent() && resolver.responses.size() >= replicaPlan().readQuorum())
            condition.signalAll();
    }

    private WarningContext getWarningContext()
    {
        WarningContext current;
        do {

            current = warningContext;
            if (current != null)
                return current;

            current = new WarningContext();
        } while (!warningsUpdater.compareAndSet(this, null, current));
        return current;
    }

    /**
     * Track the size of a response message from a replica
     * @param message the response message
     */
    private void trackReplicaResponseSize(Message<ReadResponse> message)
    {
        if (!ReplicaResponseSizeMetrics.isMetricsEnabled())
            return;

        // Only track remote responses (local responses have null from field)
        // check that we have a valid payload and serializer and the response type supports size tracking
        if (message != null && message.from() != null && message.payload != null
            && message.verb().serializer() != null && message.payload.supportsResponseSizeTracking())
        {
            int responseSize = message.payloadSize(MessagingService.current_version);
            ReplicaResponseSizeMetrics.recordReadResponseSize(responseSize);
        }
    }

    public void response(ReadResponse result)
    {
        Verb kind = command.isRangeRequest() ? Verb.RANGE_RSP : Verb.READ_RSP;
        Message<ReadResponse> message = Message.internalResponse(kind, result);
        message = MessageParams.addToMessage(message);
        onResponse(message);
    }

    @Override
    public boolean trackLatencyForSnitch(Verb responseVerb, boolean isTimeout)
    {
        return true;
    }

    @Override
    public void onFailure(InetAddressAndPort from, RequestFailure failure)
    {
        assertWaitingFor(from);
                
        failureReasonByEndpoint.put(from, failure.reason);

        // counted before couldSpeculate is read, so that either this or onNoSpeculativeRetry sees both changes
        int failed = failuresUpdater.incrementAndGet(this);
        int numContacts = replicaPlan().contacts().size();
        int numCandidates = replicaPlan().readCandidates().size();
        // If the caller may still request a replica as part of the speculative read path, then increase the number of
        // nodes we wait for in case of failures. It requests at most one more than the replicas it contacted first.
        int failFastPoint = (initialContacts < numCandidates && couldSpeculate) ? Math.max(numContacts, initialContacts + 1) : numContacts;
        if (replicaPlan().readQuorum() + failed > failFastPoint)
            condition.signalAll();
    }

    /**
     * Called by a caller that may speculate once it has decided not to send its speculative retry: from then on, the
     * read fails as soon as the replicas it contacted can't give enough responses.
     */
    public void onNoSpeculativeRetry()
    {
        couldSpeculate = false;
        if (replicaPlan().readQuorum() + failures > replicaPlan().contacts().size())
            condition.signalAll();
    }

    @Override
    public boolean invokeOnFailure()
    {
        return true;
    }

    /**
     * Verify that a message doesn't come from an unexpected replica.
     */
    private void assertWaitingFor(InetAddressAndPort from)
    {
        assert !replicaPlan().consistencyLevel().isDatacenterLocal()
               || DatabaseDescriptor.getLocator().local().sameDatacenter(DatabaseDescriptor.getLocator().location(from))
               : "Received read response from unexpected replica: " + from;
    }
}
