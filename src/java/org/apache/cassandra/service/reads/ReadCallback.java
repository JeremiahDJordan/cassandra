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
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.metrics.ReplicaResponseSizeMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.atomic.AtomicIntegerFieldUpdater.newUpdater;
import static org.apache.cassandra.tracing.Tracing.isTracing;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

public class ReadCallback<E extends Endpoints<E>, P extends ReplicaPlan.ForRead<E, P>> implements RequestCallback<ReadResponse>
{
    protected static final Logger logger = LoggerFactory.getLogger(ReadCallback.class);

    public final ResponseResolver<E, P> resolver;
    final Condition condition = newOneTimeCondition();
    private final Dispatcher.RequestTime requestTime;
    final int blockFor; // TODO: move to replica plan as well?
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
    private final boolean couldSpeculate;
    private final RequestSensors requestSensors;
    private final ExecutionTimeSensorAccumulator execTimeAccumulator;
    // set with speculative_retry_replica_latency_enabled or read_replica_load_balancing_enabled
    private volatile ReplicaTiming replicaTiming;

    public ReadCallback(ResponseResolver<E, P> resolver, ReadCommand command, ReplicaPlan.Shared<E, P> replicaPlan, Dispatcher.RequestTime requestTime)
    {
        this.command = command;
        this.resolver = resolver;
        this.requestTime = requestTime;
        this.replicaPlan = replicaPlan;
        this.blockFor = replicaPlan.get().readQuorum();
        this.failureReasonByEndpoint = new ConcurrentHashMap<>();
        // we don't support read repair (or rapid read protection) for range scans yet (CASSANDRA-6897)
        assert !(command instanceof PartitionRangeReadCommand) || blockFor >= replicaPlan().contacts().size();
        SpeculativeRetryPolicy retry = replicaPlan()
                .keyspace()
                .getColumnFamilyStore(command.metadata().id)
                .metadata()
                .params.speculativeRetry;
        this.couldSpeculate = !NeverSpeculativeRetryPolicy.INSTANCE.equals(retry);

        if (logger.isTraceEnabled())
            logger.trace("Blockfor is {}; setting up requests to {}", blockFor, this.replicaPlan);
        this.requestSensors = RequestTracker.instance.get();
        this.execTimeAccumulator = new ExecutionTimeSensorAccumulator(blockFor);
    }

    protected P replicaPlan()
    {
        return replicaPlan.get();
    }

    public ReadCommand command()
    {
        return command;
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
        boolean failed = failures > 0 && (blockFor > received || !resolver.isDataPresent());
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
        if (signaled && !failed)
            return;

        if (isTracing())
        {
            String gotData = received > 0 ? (resolver.isDataPresent() ? " (including data)" : " (only digests)") : "";
            Tracing.trace("{}; received {} of {} responses{}", !timedout ? "Failed" : "Timed out", received, blockFor, gotData);
        }
        else if (logger.isDebugEnabled())
        {
            String gotData = received > 0 ? (resolver.isDataPresent() ? " (including data)" : " (only digests)") : "";
            logger.debug("{}; received {} of {} responses{}", !timedout ? "Failed" : "Timed out", received, blockFor, gotData);
        }

        if (snapshot != null)
            snapshot.maybeAbort(command, replicaPlan().consistencyLevel(), received, blockFor, resolver.isDataPresent(), failureReasonByEndpoint);

        // Same as for writes, see AbstractWriteResponseHandler
        throw !timedout
            ? new ReadFailureException(replicaPlan().consistencyLevel(), received, blockFor, resolver.isDataPresent(), failureReasonByEndpoint)
            : new ReadTimeoutException(replicaPlan().consistencyLevel(), received, blockFor, resolver.isDataPresent());
    }

    public int blockFor()
    {
        return blockFor;
    }

    @Override
    public void onResponse(Message<ReadResponse> message)
    {
        assertWaitingFor(message.from());
        Map<ParamType, Object> params = message.header.params();
        InetAddressAndPort from = message.from();
        if (WarningContext.isSupported(params.keySet()))
        {
            RequestFailureReason reason = getWarningContext().updateCounters(params, from);
            if (reason != null)
            {
                onFailure(message.from(), reason);
                return;
            }
        }
        execTimeAccumulator.onResponse(requestSensors);
        ReplicaTiming timing = replicaTiming;
        if (timing != null)
            timing.onResponse(from, condition.isSignalled());
        resolver.preprocess(message);

        trackReplicaResponseSize(message);

        /*
         * Ensure that data is present and the response accumulator has properly published the
         * responses it has received. This may result in not signaling immediately when we receive
         * the minimum number of required results, but it guarantees at least the minimum will
         * be accessible when we do signal. (see CASSANDRA-16807)
         */
        if (resolver.isDataPresent() && resolver.responses.size() >= blockFor)
            condition.signalAll();
    }

    /**
     * @param trackLoad whether the requests count in {@link ReplicaLoad} until they are answered or fail
     */
    ReplicaTiming startReplicaTiming(boolean trackLoad)
    {
        replicaTiming = new ReplicaTiming(trackLoad);
        return replicaTiming;
    }

    /**
     * The local read of this callback was dropped at its deadline, without a response or failure.
     */
    public void onLocalReadDropped()
    {
        ReplicaTiming timing = replicaTiming;
        if (timing != null)
            timing.markDone(FBUtilities.getBroadcastAddressAndPort());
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
    public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
    {
        assertWaitingFor(from);
        ReplicaTiming timing = replicaTiming;
        if (timing != null)
            timing.onFailure(from);
                
        failureReasonByEndpoint.put(from, failureReason);

        int numContacts = replicaPlan().contacts().size();
        int numCandidates = replicaPlan().readCandidates().size();
        // If potentially there is a replica which could be requested as part of the speculative read path
        // then increase the number of nodes we wait for in case of failures.
        int failFastPoint = (numContacts < numCandidates && couldSpeculate) ? numContacts + 1 : numContacts;
        if (blockFor + failuresUpdater.incrementAndGet(this) > failFastPoint)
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
               || DatabaseDescriptor.getLocalDataCenter().equals(DatabaseDescriptor.getEndpointSnitch().getDatacenter(from))
               : "Received read response from unexpected replica: " + from;
    }

    /**
     * When a read's requests were sent, for the speculative retry threshold of speculative_retry_replica_latency_enabled:
     * the longest response time among the responses the read waited for, each from when its own request was sent,
     * and the {@link SpeculationBudget} permit of its speculative retry, held until that replica answers or fails.
     * With read_replica_load_balancing_enabled, its requests count in {@link ReplicaLoad} until each is done.
     */
    static final class ReplicaTiming
    {
        private static final AtomicLongFieldUpdater<ReplicaTiming> latencyUpdater
            = AtomicLongFieldUpdater.newUpdater(ReplicaTiming.class, "latencyNanos");
        private static final AtomicIntegerFieldUpdater<ReplicaTiming> permitUpdater
            = AtomicIntegerFieldUpdater.newUpdater(ReplicaTiming.class, "permit");

        // only the coordinating thread sets these, before each request is sent
        private volatile Sent sent;
        private volatile long requestsSentAtNanos;
        private volatile long latencyNanos = -1;
        private volatile InetAddressAndPort speculatedTo;
        private volatile int permit;
        private volatile InetAddressAndPort permitAround;
        private final boolean trackLoad;

        ReplicaTiming(boolean trackLoad)
        {
            this.trackLoad = trackLoad;
        }

        void sent(InetAddressAndPort to)
        {
            if (trackLoad)
                ReplicaLoad.instance.sent(to);
            sent = new Sent(to, preciseTime.now(), sent);
        }

        /**
         * Called once the read has sent its first requests: the speculation wait starts then.
         */
        void requestsSent()
        {
            requestsSentAtNanos = preciseTime.now();
        }

        long requestsSentAtNanos()
        {
            return requestsSentAtNanos;
        }

        void speculated(InetAddressAndPort to, boolean holdsPermit, @Nullable InetAddressAndPort around)
        {
            permit = holdsPermit ? 1 : 0;
            permitAround = around;
            speculatedTo = to;
            sent(to);
        }

        /**
         * @return the one replica sent a request that hasn't answered or failed, or null if there are none or several
         */
        @Nullable
        InetAddressAndPort onlyPending()
        {
            InetAddressAndPort pending = null;
            for (Sent s = sent; s != null; s = s.next)
            {
                if (s.done != 0)
                    continue;
                if (pending != null)
                    return null;
                pending = s.to;
            }
            return pending;
        }

        /**
         * @return the longest response time among the responses the read waited for, or -1 if there was none
         */
        long latencyNanos()
        {
            return latencyNanos;
        }

        private void onResponse(InetAddressAndPort from, boolean afterEnoughResponses)
        {
            maybeReleasePermit(from);
            Sent s = markDone(from);
            if (s != null && !afterEnoughResponses)
                latencyUpdater.accumulateAndGet(this, preciseTime.now() - s.atNanos, Math::max);
        }

        private void onFailure(InetAddressAndPort from)
        {
            maybeReleasePermit(from);
            markDone(from);
        }

        /**
         * @return the request to {@code from}, if this is the first time it is answered, fails or is dropped
         */
        private Sent markDone(InetAddressAndPort from)
        {
            for (Sent s = sent; s != null; s = s.next)
            {
                if (s.to.equals(from))
                {
                    if (!Sent.doneUpdater.compareAndSet(s, 0, 1))
                        return null;
                    if (trackLoad)
                        ReplicaLoad.instance.finished(from);
                    return s;
                }
            }
            return null;
        }

        private void maybeReleasePermit(InetAddressAndPort from)
        {
            if (from.equals(speculatedTo) && permitUpdater.compareAndSet(this, 1, 0))
                SpeculationBudget.instance.release(permitAround);
        }

        private static final class Sent
        {
            private static final AtomicIntegerFieldUpdater<Sent> doneUpdater = AtomicIntegerFieldUpdater.newUpdater(Sent.class, "done");

            final InetAddressAndPort to;
            final long atNanos;
            final Sent next;
            volatile int done;

            Sent(InetAddressAndPort to, long atNanos, Sent next)
            {
                this.to = to;
                this.atNanos = atNanos;
                this.next = next;
            }
        }
    }
}
