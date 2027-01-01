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

package org.apache.cassandra.index.json.search;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.sorted.SearchScores;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * What a coordinator asks the nodes for one page, with the round before it. A node that refuses to search ends
 * all requests, as the page can't be had any more.
 */
final class PageRequests
{
    private static final AtomicLong lastPage = new AtomicLong();

    private final class Request<T> implements ReadRequestCallback<T>
    {
        private final InetAddressAndPort node;
        private final AsyncPromise<T> answer = new AsyncPromise<>();
        private final long started = nanoTime();
        private long elapsed;
        /** By the node itself. */
        private volatile boolean isAnswered;

        private Request(InetAddressAndPort node)
        {
            this.node = node;
        }

        private void onAnswer(T received, Map<ParamType, Object> params)
        {
            elapsed = nanoTime() - started;
            isAnswered = true;
            // a limit has stopped the read of the node, so the answer isn't whole
            RequestFailureReason reason = WarningContext.isSupported(params.keySet()) ? warnings.updateCounters(params, node) : null;
            if (reason == null)
                answer.trySuccess(received);
            else
                fail(this, new MessagingService.FailureResponseException(node, reason));
        }

        private void onFailure(Throwable cause)
        {
            isAnswered = true;
            if (isTurnedAway(cause) || reason(cause) == RequestFailureReason.TIMEOUT)
                SearchScores.instance.onFailure(node);
            fail(this, cause);
        }

        @Override
        public void onResponse(Message<T> response)
        {
            onAnswer(response.payload, response.header.params());
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
        {
            onFailure(new MessagingService.FailureResponseException(from, reason));
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }

        @Override
        public Context sensorsContext()
        {
            return Context.from(command);
        }

        @Override
        public RequestSensors getRequestSensors()
        {
            return sensors;
        }

        @Override
        public void accumulateExecutionTimeSensor(Context context, Type type, double value)
        {
            addTime(value);
        }
    }

    /** By which the nodes know the page. */
    final long page = lastPage.incrementAndGet();
    /** That the client has asked for. */
    private final ReadCommand command;
    private final Dispatcher.RequestTime requestTime;
    private boolean hasSpare;
    final QueryInfoTracker.ReadTracker readTracker;
    @Nullable
    private final RequestSensors sensors = RequestTracker.instance.get();
    /** Of the slowest node in the open round. */
    private double readNanos;
    private final WarningContext warnings = new WarningContext();
    /** What each node has used for the page. */
    private final Map<InetAddressAndPort, Long> usedSteps = new HashMap<>();
    private final List<Request<?>> open = new ArrayList<>();
    /** The first node that has refused, and why. */
    @Nullable
    private InetAddressAndPort refusing;
    @Nullable
    private Throwable refusal;
    /** Whether the page has got the refusal, which stays then. */
    private boolean isRefused;
    /** Why other racks are asked for the page after the first ones. */
    @Nullable
    private PageRequests first;

    PageRequests(ReadCommand command, Dispatcher.RequestTime requestTime, QueryInfoTracker.ReadTracker readTracker)
    {
        this.command = command;
        this.requestTime = requestTime;
        this.readTracker = readTracker;
    }

    // A refusal also excludes the node from the page. EACH_QUORUM needs a spare in the same datacenter.
    void checkSpare(List<ReplicaPlan.ForRangeRead> plans)
    {
        hasSpare = !plans.isEmpty();
        for (ReplicaPlan.ForRangeRead plan : plans)
            hasSpare &= plan.consistencyLevel() != ConsistencyLevel.EACH_QUORUM && plan.readCandidates().size() > plan.contacts().size();
    }

    void clearSpare()
    {
        hasSpare = false;
    }

    /** Leave time after the wait for the coordinator to ask other nodes. */
    boolean mayRefuse(long deadline)
    {
        return hasSpare && deadline - approxTime.now() > MILLISECONDS.toNanos(2 * NodeSearches.MAX_WAIT_MILLIS);
    }

    /**
     * @return requests for another way to the same page, with what the nodes are known to have used
     */
    synchronized PageRequests again()
    {
        PageRequests requests = new PageRequests(command, requestTime, readTracker);
        requests.usedSteps.putAll(usedSteps);
        requests.first = this;
        return requests;
    }

    /**
     * A node that can't search now says nothing about the others, so a page is asked for once more.
     *
     * @return whether to ask {@link #again}, which fails at once if it needs a node that has just refused a search
     */
    synchronized boolean canAskOthers()
    {
        return isTurnedAway(refusal) && first == null && hasSpare;
    }

    /**
     * The page can ask twice even when the statistics had to ask twice.
     */
    List<ReplicaPlan.ForRangeRead> startPage(List<ReplicaPlan.ForRangeRead> plans, boolean mayAskOthers)
    {
        List<ReplicaPlan.ForRangeRead> nearest = withoutRefusal(plans);
        first = null;
        if (mayAskOthers)
            checkSpare(nearest);
        return nearest;
    }

    /** A node that has refused can't be a candidate even if its score is close to the others. */
    List<ReplicaPlan.ForRangeRead> withoutRefusal(List<ReplicaPlan.ForRangeRead> plans)
    {
        if (first == null)
            return plans;
        InetAddressAndPort node = first.refusing;
        Set<InetAddressAndPort> refused = Collections.singleton(node);
        List<ReplicaPlan.ForRangeRead> result = new ArrayList<>(plans.size());
        for (ReplicaPlan.ForRangeRead plan : plans)
        {
            if (plan.readCandidates().contains(node))
            {
                EndpointsForRange candidates = plan.readCandidates().without(refused);
                EndpointsForRange contacts = plan.contacts();
                if (contacts.contains(node))
                {
                    String datacenter = plan.consistencyLevel() == ConsistencyLevel.EACH_QUORUM ? DatabaseDescriptor.getEndpointSnitch().getDatacenter(node) : null;
                    Replica spare = plan.firstUncontactedCandidate(replica -> datacenter == null || datacenter.equals(StatisticsRound.datacenter(replica)));
                    if (spare == null)
                        first.checkRefusal(plan.consistencyLevel(), 0, contacts.size());
                    Set<InetAddressAndPort> chosen = new LinkedHashSet<>(contacts.endpoints());
                    chosen.remove(node);
                    chosen.add(spare.endpoint());
                    contacts = candidates.keep(chosen);
                }
                plan = new ReplicaPlan.ForRangeRead(plan.keyspace(), plan.replicationStrategy(), plan.consistencyLevel(), plan.range(), candidates, contacts, plan.vnodeCount());
            }
            result.add(plan);
        }
        return result;
    }

    static boolean isTurnedAway(ReadFailureException failure)
    {
        return failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_TOO_MANY_SEARCHES)
               || failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_COMPARING_SSTABLES);
    }

    private static boolean isTurnedAway(@Nullable Throwable cause)
    {
        return cause != null && isTurnedAway(reason(cause));
    }

    /**
     * @return whether the node can't search now, which says nothing about the others
     */
    private static boolean isTurnedAway(RequestFailureReason reason)
    {
        return reason == RequestFailureReason.INDEX_TOO_MANY_SEARCHES || reason == RequestFailureReason.INDEX_COMPARING_SSTABLES;
    }

    long usedSteps(InetAddressAndPort node)
    {
        return usedSteps.getOrDefault(node, 0L);
    }

    /**
     * @param before what the requests were sent with; a node can have several of them at the same time
     */
    void countSteps(InetAddressAndPort node, long steps, long before)
    {
        usedSteps.merge(node, steps - before, Long::sum);
    }

    /**
     * @param local answers when the node is this one
     */
    <T> Future<T> send(InetAddressAndPort node, Verb verb, Object payload, Supplier<Future<ReplicaAnswer<T>>> local)
    {
        Request<T> request = new Request<>(node);
        synchronized (this)
        {
            if (refusal != null)
            {
                request.answer.tryFailure(refusal);
                return request.answer;
            }
            open.add(request);
        }

        if (node.equals(FBUtilities.getBroadcastAddressAndPort()))
        {
            local.get().addCallback(received -> {
                addTime(received.elapsedNanos);
                request.onAnswer(received.answer, received.params);
            }, request::onFailure);
        }
        else
        {
            // made now, as the log of slow queries takes the time from there, and a page has several requests
            Message<Object> message = Message.out(verb, payload, requestTime.computeDeadline(verb.expiresAfterNanos())).withFlag(MessageFlag.CALL_BACK_ON_FAILURE);
            if (command.isTrackingWarnings())
                message = message.withFlag(MessageFlag.TRACK_WARNINGS);
            MessagingService.instance().sendWithCallback(message, node, request);
        }
        return request.answer;
    }

    /** The nodes of a round read at the same time. */
    private synchronized void addTime(double nanos)
    {
        readNanos = Math.max(readNanos, nanos);
    }

    private synchronized void tellUsage()
    {
        if (sensors != null)
            sensors.incrementSensor(Context.from(command), Type.READ_EXECUTION_TIME, readNanos);
        readNanos = 0;
        WarningsSnapshot snapshot = warnings.snapshot();
        if (!snapshot.isEmpty())
            CoordinatorWarnings.update(command, snapshot);
    }

    synchronized void finishRound(boolean compareTimes)
    {
        if (compareTimes && open.size() > 1)
        {
            Map<InetAddressAndPort, Long> times = new HashMap<>();
            for (Request<?> request : open)
            {
                if (request.answer.isSuccess())
                    times.merge(request.node, request.elapsed, Math::max);
            }
            SearchScores.instance.record(times);
        }
        open.clear();
        tellUsage();
    }

    private void fail(Request<?> request, Throwable cause)
    {
        List<Request<?>> failed = new ArrayList<>();
        failed.add(request);
        synchronized (this)
        {
            // another node can stand in for a full one, but not for one whose limit has ended the page
            if (refusal == null ? isRefusal(reason(cause)) : !isRefused && isTurnedAway(refusal) && isOverLimit(reason(cause)))
            {
                refusing = request.node;
                refusal = cause;
                failed.addAll(open);
            }
        }
        for (Request<?> other : failed)
            other.answer.tryFailure(cause);
    }

    private static boolean isRefusal(RequestFailureReason reason)
    {
        return reason == RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE || isTurnedAway(reason) || isOverLimit(reason);
    }

    /**
     * @return whether the read of a node has passed a limit of its configuration
     */
    private static boolean isOverLimit(RequestFailureReason reason)
    {
        return reason == RequestFailureReason.READ_TOO_MANY_TOMBSTONES || reason == RequestFailureReason.READ_SIZE;
    }

    static RequestFailureReason reason(Throwable cause)
    {
        return cause instanceof MessagingService.FailureResponseException
               ? ((MessagingService.FailureResponseException) cause).failureReason()
               : RequestFailureReason.forException(cause);
    }

    /**
     * To be called for each answer that has failed. Another replica would have as much to do for a search that is too expensive.
     */
    synchronized void checkRefusal(ConsistencyLevel consistency, int answers, int blockFor)
    {
        if (refusal == null)
            return;
        isRefused = true;
        Map<InetAddressAndPort, RequestFailureReason> reasons = Collections.singletonMap(refusing, reason(refusal));
        warnings.snapshot().maybeAbort(command, consistency, answers, blockFor, false, reasons);
        ReadFailureException exception = new ReadFailureException(consistency, answers, blockFor, false, reasons);
        exception.initCause(refusal);
        throw exception;
    }

    /**
     * To be called by the thread of the query when a round has failed. Tells the nodes that haven't answered not to go on.
     */
    void stop(boolean timedOut)
    {
        tellUsage();
        Set<InetAddressAndPort> nodes = new LinkedHashSet<>();
        synchronized (this)
        {
            for (Request<?> request : open)
            {
                if (!request.isAnswered)
                    nodes.add(request.node);
            }
        }
        for (InetAddressAndPort node : nodes)
        {
            if (timedOut)
                SearchScores.instance.onFailure(node);
            if (node.equals(FBUtilities.getBroadcastAddressAndPort()))
                NodeSearches.instance.stop(node, page);
            else
                MessagingService.instance().send(Message.out(Verb.JSON_SEARCH_STOP, new SearchStop(page)), node);
        }
    }
}
