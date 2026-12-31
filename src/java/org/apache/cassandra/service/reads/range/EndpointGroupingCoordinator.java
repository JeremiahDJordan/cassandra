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

package org.apache.cassandra.service.reads.range;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.MultiRangeReadResponse;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.service.reads.ShortReadPartitionsProtection;
import org.apache.cassandra.service.reads.ShortReadProtection;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Coordinates the process of endpoint grouping queries for given vnode ranges based on concurrency factor:
 * <ol>
 *     <li> Collect token ranges required by concurrency factor in token order and group token ranges by endpoint
 *     <li> Create single-range read callbacks corresponding to each vnode range, note that:
 *        <ul>
 *           <li> In order to maintain proper single result counting for short-read-protection, single-range read callback
 *                cannot start resolving before previous one has finished resolving.
 *        </ul>
 *     <li> Execute {@link MultiRangeReadCommand} on each selected endpoint with all its replicated ranges at once.
 *     <li> Upon receiving individual {@link MultiRangeReadResponse}:
 *        <ol>
 *           <li> It will split multi-range response into single-range responses by queried vnode ranges.
 *           <li> It will pass single-range responses to their corresponding single-range read callback to allow progressive data merging.
 *        </ol>
 *     <li> Return single-range handlers' result in token order.
 * </ol>
 */
public class EndpointGroupingCoordinator
{
    private static final Logger logger = LoggerFactory.getLogger(EndpointGroupingCoordinator.class);
    private static final boolean LOCAL_GROUPING_ENABLED = CassandraRelevantProperties.RANGE_READ_LOCAL_GROUPING_ENABLED.getBoolean();

    /**
     * Returns the response of a vnode range, given its response to the multi-range reads, and reads the range again with
     * single-range requests when its multi-range read fails because it was routed with outdated cluster metadata.
     */
    public interface SingleRangeQuery
    {
        PartitionIterator query(ReplicaPlan.ForRangeRead replicaPlan, boolean isFirst, PartitionIterator groupedResponse);
    }

    private final PartitionRangeReadCommand command;
    private final ReadCoordinator readCoordinator;
    private final DataLimits.Counter counter;
    private final Map<InetAddressAndPort, EndpointQueryContext> endpointContexts;
    private final List<ReadCallback<EndpointsForRange, ReplicaPlan.ForRangeRead>> perRangeHandlers;
    private final List<PartitionIterator> concurrentQueries;

    private final Dispatcher.RequestTime requestTime;
    private QueryInfoTracker.ReadTracker readTracker;
    private final int vnodeRanges;

    private final ExecutionTimeSensorAccumulator execTimeAccumulator;

    /**
     * @param command current range read command
     * @param readCoordinator sends the read commands
     * @param counter the unlimited counter for the command
     * @param replicaPlans to be queried
     * @param concurrencyFactor number of vnode ranges to query at once
     * @param requestTime the start time of the query
     * @param readTracker
     * @param singleRangeQuery returns the response of each vnode range, given its multi-range read response
     */
    public EndpointGroupingCoordinator(PartitionRangeReadCommand command,
                                       ReadCoordinator readCoordinator,
                                       DataLimits.Counter counter,
                                       Iterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                       int concurrencyFactor,
                                       Dispatcher.RequestTime requestTime,
                                       QueryInfoTracker.ReadTracker readTracker,
                                       SingleRangeQuery singleRangeQuery)
    {
        this.command = command;
        this.readCoordinator = readCoordinator;
        this.counter = counter;
        this.requestTime = requestTime;
        this.readTracker = readTracker;
        this.endpointContexts = new HashMap<>();

        // Read callbacks in token order
        perRangeHandlers = new ArrayList<>(concurrencyFactor);
        // Range responses in token order
        concurrentQueries = new ArrayList<>(concurrencyFactor);
        int vnodeRanges = 0;

        while (replicaPlans.hasNext() && vnodeRanges < concurrencyFactor)
        {
            ReplicaPlan.ForRangeRead replicaPlan = replicaPlans.next();
            readTracker.onReplicaPlan(replicaPlan);

            boolean isFirst = vnodeRanges == 0;
            vnodeRanges += replicaPlan.vnodeCount();
            concurrentQueries.add(singleRangeQuery.query(replicaPlan, isFirst, createResponse(replicaPlan, isFirst)));
        }
        this.vnodeRanges = vnodeRanges;

        // Initialise the shared execution-time accumulator with the distinct endpoint count as threshold: the max across
        // all parallel endpoint responses is only correct once every queried endpoint has reported its time.
        execTimeAccumulator = new ExecutionTimeSensorAccumulator(endpointContexts.size());
        for (EndpointQueryContext ctx : endpointContexts.values())
            ctx.setExecTimeAccumulator(execTimeAccumulator);
    }

    public int vnodeRanges()
    {
        return vnodeRanges;
    }

    public PartitionIterator execute()
    {
        for (EndpointQueryContext replica : replicas())
            replica.queryReplica();

        PartitionIterator partitions = counter.applyTo(PartitionIterators.concat(concurrentQueries));

        // Wrap so that close() — which may be called before the iterator is fully consumed
        // (e.g. when a LIMIT is reached) — flushes the execution-time accumulator with
        // whatever responses have arrived so far.
        return new PartitionIterator()
        {
            @Override
            public boolean hasNext()
            {
                return partitions.hasNext();
            }

            @Override
            public RowIterator next()
            {
                return partitions.next();
            }

            @Override
            public void close()
            {
                try
                {
                    partitions.close();
                }
                finally
                {
                    // Drive the accumulator to threshold with the sensors of any handler that
                    // did receive a response; if threshold is already reached this is a no-op.
                    if (!perRangeHandlers.isEmpty())
                    {
                        RequestSensors sensors = perRangeHandlers.get(0).getRequestSensors();
                        while (sensors != null && !execTimeAccumulator.isResponseThresholdReached())
                            execTimeAccumulator.onResponse(sensors);
                    }
                }
            }
        };
    }

    @VisibleForTesting
    public Collection<EndpointQueryContext> endpointRanges()
    {
        return endpointContexts.values();
    }

    /**
     * @return number of endpoints to be queried
     */
    int endpoints()
    {
        return endpointContexts.size();
    }

    private Collection<EndpointQueryContext> replicas()
    {
        return endpointContexts.values();
    }

    /**
     * Create a {@link SingleRangeResponse} for a given vnode range. The responses are collected and concatenated by
     * {@code execute}.
     */
    private SingleRangeResponse createResponse(ReplicaPlan.ForRangeRead replicaPlan, boolean isFirst)
    {
        PartitionRangeReadCommand subrangeCommand = command.forSubRange(replicaPlan.range(), isFirst);
        subrangeCommand = (PartitionRangeReadCommand) readCoordinator.maybeAllowOutOfRangeReads(subrangeCommand, replicaPlan.consistencyLevel());

        ReplicaPlan.SharedForRangeRead sharedReplicaPlan = ReplicaPlan.shared(replicaPlan);

        DataResolver<EndpointsForRange, ReplicaPlan.ForRangeRead> resolver = new EndpointDataResolver(subrangeCommand,
                                                                                                      sharedReplicaPlan,
                                                                                                      NoopReadRepair.instance,
                                                                                                      requestTime,
                                                                                                      readTracker);

        // Create a handler for the range and add it, by replica, to the endpoint contexts.
        ReadCallback<EndpointsForRange, ReplicaPlan.ForRangeRead> handler =
                new ReadCallback<>(resolver, subrangeCommand, sharedReplicaPlan, requestTime);

        perRangeHandlers.add(handler);
        for (Replica replica : replicaPlan.contacts())
        {
            endpointContexts.computeIfAbsent(replica.endpoint(),
                                             k -> new EndpointQueryContext(replica.endpoint(),
                                                                           readCoordinator,
                                                                           command.createLimitedCounter(false).countingFullRowSize(),
                                                                           requestTime)).add(handler);
        }
        return new SingleRangeResponse(resolver, handler, NoopReadRepair.instance);
    }

    /**
     * Collect and query all involved ranges of a given endpoint
     */
    public static class EndpointQueryContext
    {
        private final InetAddressAndPort endpoint;
        private final ReadCoordinator readCoordinator;
        private final List<ReadCallback<?, ?>> handlers;
        // used by SRP to track fetched data from each endpoint to determine if an endpoint is exhausted,
        // aka. no more data can be fetched.
        private final DataLimits.Counter singleResultCounter;
        private final Dispatcher.RequestTime requestTime;
        private ExecutionTimeSensorAccumulator execTimeAccumulator;

        private MultiRangeReadCommand multiRangeCommand;

        public EndpointQueryContext(InetAddressAndPort endpoint,
                                    ReadCoordinator readCoordinator,
                                    DataLimits.Counter singleResultCounter,
                                    Dispatcher.RequestTime requestTime)
        {
            this.endpoint = endpoint;
            this.readCoordinator = readCoordinator;
            this.handlers = new ArrayList<>();
            this.singleResultCounter = singleResultCounter;
            this.requestTime = requestTime;
        }

        /**
         * @param execTimeAccumulator the shared accumulator
         */
        public void setExecTimeAccumulator(ExecutionTimeSensorAccumulator execTimeAccumulator)
        {
            this.execTimeAccumulator = execTimeAccumulator;
        }

        /**
         * @param handler read callback for a given vnode range on the current endpoint
         */
        public void add(ReadCallback<?, ?> handler)
        {
            assert multiRangeCommand == null : "Cannot add range to already queried context";
            handlers.add(handler);
        }

        /**
         * Query a single endpoint with multiple vnode ranges asynchronously
         */
        public void queryReplica()
        {
            assert multiRangeCommand == null : "Can only query given endpoint once";
            this.multiRangeCommand = MultiRangeReadCommand.create(handlers);

            if (LOCAL_GROUPING_ENABLED && readCoordinator.localReadSupported() && endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
            {
                Tracing.trace("Executing {} ranges locally", handlers.size());
                Stage.READ.execute(new LocalRead());
                return;
            }

            SingleEndpointCallback proxy = new SingleEndpointCallback();
            Message<ReadCommand> message = multiRangeCommand.createMessage(false, requestTime);
            readCoordinator.sendReadCommand(message, endpoint, proxy);
        }

        private class LocalRead extends SingleEndpointCallback implements RunnableDebuggableTask
        {
            private final long deadline = requestTime.computeDeadline(Verb.MULTI_RANGE_REQ.expiresAfterNanos());
            private final long createdAtNanos = preciseTime.now();

            @Override
            public void run()
            {
                if (preciseTime.now() > deadline)
                {
                    recordDrop();
                    return;
                }

                // Only warnings carried by the replica response belong to the coordinator.
                ClientWarn.instance.resetWarnings();
                MessageParams.reset();
                ReadResponse response;
                long start = nanoTime();
                try
                {
                    ReadCommandVerbHandler.checkReadiness(multiRangeCommand.metadata());
                    multiRangeCommand.setMonitoringTime(startTimeNanos(), false, deadline - startTimeNanos(),
                                                        DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
                    try (ReadExecutionController controller = multiRangeCommand.executionController();
                         UnfilteredPartitionIterator iterator = multiRangeCommand.executeLocally(controller))
                    {
                        response = multiRangeCommand.createResponse(iterator, controller.getRepairedDataInfo());
                    }
                }
                catch (QueryCancelledException e)
                {
                    logger.debug("Query cancelled (timeout)", e);
                    response = null;
                }
                catch (Throwable t)
                {
                    if (t instanceof RejectException && multiRangeCommand.isTrackingWarnings() && !(t instanceof TombstoneOverwhelmingException))
                    {
                        logger.error(t.getMessage());
                        respond(multiRangeCommand.createEmptyResponse());
                        return;
                    }

                    onFailure(endpoint, RequestFailure.forException(t));
                    if (t instanceof TombstoneOverwhelmingException ||
                        t instanceof IndexNotAvailableException ||
                        t instanceof IndexBuildInProgressException)
                        NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, t.getClass().getName(), 1, SECONDS, "{}", t.getMessage());
                    else if (!(t instanceof AbortedOperationException || t instanceof RetryOnDifferentSystemException))
                        throw t;
                    return;
                }

                if (response == null || !multiRangeCommand.complete())
                {
                    recordDrop();
                    onFailure(endpoint, RequestFailure.TIMEOUT);
                    return;
                }

                accumulateExecutionTimeSensor(sensorsContext(), Type.READ_EXECUTION_TIME, nanoTime() - start);
                respond(response);
                recordLatency();
            }

            private void respond(ReadResponse response)
            {
                onResponse(MessageParams.addToMessage(Message.internalResponse(Verb.MULTI_RANGE_RSP, response)));
            }

            private void recordDrop()
            {
                MessagingService.instance().metrics.recordSelfDroppedMessage(Verb.MULTI_RANGE_REQ, preciseTime.now() - startTimeNanos(), NANOSECONDS);
                recordLatency();
            }

            // like a remote replica, timed from when its read was issued
            private void recordLatency()
            {
                MessagingService.instance().latencySubscribers.add(endpoint, preciseTime.now() - createdAtNanos, NANOSECONDS);
            }

            @Override
            public long creationTimeNanos()
            {
                return requestTime.enqueuedAtNanos();
            }

            @Override
            public long startTimeNanos()
            {
                return requestTime.startedAtNanos();
            }

            @Override
            public String description()
            {
                return multiRangeCommand.toRedactedCQLString();
            }
        }

        @VisibleForTesting
        public InetAddressAndPort endpoint()
        {
            return endpoint;
        }

        @VisibleForTesting
        public int rangesCount()
        {
            return handlers.size();
        }

        @VisibleForTesting
        public MultiRangeReadCommand multiRangeCommand()
        {
            return multiRangeCommand;
        }

        /**
         * A proxy responsible for:
         * 0. propagating failure/timeout to single-range handlers
         * 1. receiving multi-range responses from a given endpoint
         * 2. spliting the multi-range responses by vnode ranges
         * 3. passing the split single-range response to a corresponding read callback which will
         *    start resolving responses if it has got enough responses for the consistency level requirement.
         */
        private class SingleEndpointCallback implements ReadRequestCallback<ReadResponse>
        {
            @Override
            public Context sensorsContext()
            {
                // All handlers share the same table; derive the Context from the first one.
                return Context.from(handlers.get(0).command());
            }

            @Override
            public RequestSensors getRequestSensors()
            {
                // All per-range ReadCallbacks capture the same coordinator RequestSensors via RequestTracker.
                return handlers.get(0).getRequestSensors();
            }

            @Override
            public void accumulateExecutionTimeSensor(Context context, Type type, double value)
            {
                // One endpoint serves all its assigned vnode ranges in a single MULTI_RANGE_REQ round-trip,
                // reporting one execution-time value for all of them.
                execTimeAccumulator.accumulate(context, type, value);
            }

            @Override
            public void onResponse(Message<ReadResponse> response)
            {
                // Count this endpoint's response in the shared accumulator. Once all distinct endpoints
                // have responded, the accumulated max is flushed to the coordinator sensors exactly once.
                execTimeAccumulator.onResponse(getRequestSensors());

                // split single-endpoint multi-range response into per-range handlers.
                MultiRangeReadResponse multiRangeResponse = (MultiRangeReadResponse) response.payload;
                for (ReadCallback<?, ?> handler : handlers)
                {
                    AbstractBounds<PartitionPosition> range = ((PartitionRangeReadCommand) handler.command()).dataRange().keyRange();

                    // extract subrange response in token order
                    ReadResponse subrangeResponse = multiRangeResponse.subrangeResponse(multiRangeCommand, range);
                    handler.onResponse(Message.remoteResponse(response.header.from, Verb.RANGE_RSP, response.header.params(), subrangeResponse));
                }
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                for (ReadCallback<?, ?> handler : handlers)
                    handler.onFailure(from, failure);
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }

            @Override
            public boolean trackLatencyForSnitch(Verb responseVerb, boolean isTimeout)
            {
                return true;
            }
        }
    }

    /**
     * Short-read-protection needs to know if an endpoint has any more data or it has already reached the limit:
     * If the endpoint has no more data, aka. the counter hasn't reached the limit, there is no point in doing SRP.
     * If the endpoint might have more data, aka. the counter has reached the limit, SRP might be needed.
     *
     * With token ordered range query or single partition query, {@link DataResolver} uses a new single result counter
     * per replica for a given range, as all replicas are queried with the same range.
     *
     * But with endpoint grouping, each source is queried with different token ranges. So we need a shared
     * cross-range counter for each replica to know if given endpoint has more data.
     */
    private class EndpointDataResolver<E extends Endpoints<E>, P extends ReplicaPlan.ForRead<E, P>> extends DataResolver<E, P>
    {
        public EndpointDataResolver(ReadCommand command, ReplicaPlan.Shared replicaPlan, ReadRepair readRepair, Dispatcher.RequestTime requestTime, QueryInfoTracker.ReadTracker readTracker)
        {
            super(readCoordinator, command, replicaPlan, readRepair, requestTime, readTracker);
        }

        @Override
        protected UnfilteredPartitionIterator shortReadProtectedResponse(int i, DataResolver.ResolveContext context, Runnable followUpReadCallback)
        {
            UnfilteredPartitionIterator originalResponse = responses.get(i).payload.makeIterator(command);

            if (context.needShortReadProtection())
            {
                DataLimits.Counter singleResultCounter = endpointContexts.get(context.replicas.get(i).endpoint()).singleResultCounter;
                return ShortReadProtection.extend(originalResponse,
                                                  command,
                                                  new EndpointShortReadResponseProtection(command,
                                                                                          context.replicas.get(i),
                                                                                          originalResponse,
                                                                                          () -> responses.clearUnsafe(i),
                                                                                          followUpReadCallback,
                                                                                          singleResultCounter,
                                                                                          context.mergedResultCounter(),
                                                                                          requestTime),
                                                  singleResultCounter);
            }
            else
                return originalResponse;
        }

        /**
         * On replica, {@link MultiRangeReadCommand} stops fetching remaining ranges when it reaches limit.
         *
         * We should do short-read-protection if current range is not fetched due to limit.
         */
        public class EndpointShortReadResponseProtection extends ShortReadPartitionsProtection
        {
            public EndpointShortReadResponseProtection(ReadCommand command,
                                                       Replica source,
                                                       UnfilteredPartitionIterator firstResponse,
                                                       Runnable preFetchCallback,
                                                       Runnable followUpReadCallback,
                                                       DataLimits.Counter singleResultCounter,
                                                       DataLimits.Counter mergedResultCounter,
                                                       Dispatcher.RequestTime requestTime)
            {
                super(readCoordinator, command, source, firstResponse, preFetchCallback, followUpReadCallback, singleResultCounter, mergedResultCounter, requestTime);
            }

            @Override
            public boolean rangeExhausted()
            {
                // if the range is not fetched by original request or SRP, SRP is needed if the replica stopped at the
                // limits before getting to it
                return super.rangeExhausted() && (rangeFetched || !replicaReachedLimits());
            }
        }
    }
}
