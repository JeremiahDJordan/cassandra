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
package org.apache.cassandra.service.reads.sorted;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.SortedReadResponse;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.search.TooManySearchesException;
import org.apache.cassandra.locator.InetAddressAndPort;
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
import org.apache.cassandra.service.reads.LocalRead;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.BlockingQueues;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * What a coordinator asks the replicas for a page of a sorted read. The thread that reads the page gets the answers one
 * by one as they arrive, however many replicas it asks.
 */
final class SortedReadRequests
{
    /** Starts with the time, so that a stop from before a restart doesn't name a page of the new process. */
    private static final AtomicLong lastPage = new AtomicLong(currentTimeMillis());

    /**
     * A command for one replica, with its answer or the reason why there is none.
     */
    class Request implements ReadRequestCallback<ReadResponse>
    {
        final InetAddressAndPort node;
        final SortedReadCommand command;
        /** Of its message. */
        private long id;
        @Nullable
        private SortedReadResponse response;
        @Nullable
        private RequestFailureReason failure;
        private final long startedAtNanos = preciseTime.now();
        private long elapsedNanos;
        /** For a local search that waits for its slots. */
        private Runnable endWait = () -> {};

        Request(InetAddressAndPort node, SortedReadCommand command)
        {
            this.node = node;
            this.command = command;
        }

        /**
         * @return {@code null} if the replica has failed
         */
        @Nullable
        SortedReadResponse response()
        {
            return response;
        }

        /**
         * @return how long the answer has taken
         */
        long elapsedNanos()
        {
            return elapsedNanos;
        }

        @Nullable
        RequestFailureReason failure()
        {
            return failure;
        }

        @Override
        public void onResponse(Message<ReadResponse> message)
        {
            // a threshold has stopped the read, so the response isn't one
            Map<ParamType, Object> params = message.header.params();
            failure = WarningContext.isSupported(params.keySet()) ? warnings.updateCounters(params, node) : null;
            if (failure == null)
                response = (SortedReadResponse) message.payload;
            elapsedNanos = preciseTime.now() - startedAtNanos;
            answers.add(this);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
        {
            failure = reason;
            elapsedNanos = preciseTime.now() - startedAtNanos;
            answers.add(this);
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
            addReadNanos(value);
        }
    }

    /** By which the replicas know the page. */
    final long page = lastPage.incrementAndGet();
    private final ReadCommand query;
    private final Dispatcher.RequestTime requestTime;
    final long deadline;
    private final BlockingQueue<Request> answers = BlockingQueues.newBlockingQueue();
    /** Those whose answers weren't taken yet. */
    private final Set<Request> open = new LinkedHashSet<>();
    private final WarningContext warnings = new WarningContext();
    @Nullable
    private final RequestSensors sensors = RequestTracker.instance.get();
    /** Of the slowest replica since the usage was told. */
    private double readNanos;

    /**
     * @param query that the client has asked for
     * @param deadline in the time of {@link org.apache.cassandra.utils.MonotonicClock.Global#preciseTime}
     */
    SortedReadRequests(ReadCommand query, Dispatcher.RequestTime requestTime, long deadline)
    {
        this.query = query;
        this.requestTime = requestTime;
        this.deadline = deadline;
    }

    void send(Request request)
    {
        open.add(request);
        // made now, as the log of slow queries takes the time from there, and a page can have several requests
        Message<ReadCommand> message = Message.<ReadCommand>out(Verb.SORTED_READ_REQ, request.command, deadline).withFlag(MessageFlag.CALL_BACK_ON_FAILURE);
        if (request.command.isTrackingWarnings())
            message = message.withFlag(MessageFlag.TRACK_WARNINGS);
        request.id = message.id();
        MessagingService.instance().sendWithCallback(message, request.node, request);
    }

    /**
     * Reads the coordinator's own replica, in this thread if the read stage has a place. To be called after the other
     * replicas were asked.
     */
    void run(Request request)
    {
        assert request.node.equals(FBUtilities.getBroadcastAddressAndPort());
        open.add(request);
        LocalRead read = new LocalRead(request.command, request, requestTime, deadline, true);
        int slots = request.command.slots();
        if (slots == 0)
        {
            Stage.READ.maybeExecuteImmediately(read);
            return;
        }

        Supplier<Void> search = () -> {
            read.run();
            return null;
        };
        RankedReads.instance.submit(new SearchOfCommand(request.command, deadline), slots, request.command.mayRefuse(), search, endWait -> request.endWait = endWait)
                            .addCallback(done -> {}, failure -> {
                                // the read tells of all other failures itself
                                if (failure instanceof TooManySearchesException)
                                    request.onFailure(request.node, RequestFailureReason.INDEX_TOO_MANY_SEARCHES);
                            });
    }

    /**
     * @param end of the wait if that is before the deadline
     * @return the next answer, or {@code null} if there is none until then
     */
    @Nullable
    Request next(long end)
    {
        try
        {
            Request answer = answers.poll(Math.max(0, Math.min(deadline, end) - preciseTime.now()), NANOSECONDS);
            open.remove(answer);
            return answer;
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    /**
     * Ends the reads whose answers the page doesn't need any more. After the deadline they end by themselves.
     */
    void stop()
    {
        if (open.isEmpty() || preciseTime.now() > deadline)
            return;
        Set<InetAddressAndPort> nodes = new HashSet<>();
        for (Request request : open)
        {
            if (request.node.equals(FBUtilities.getBroadcastAddressAndPort()))
            {
                request.command.stop();
                request.endWait.run();
                continue;
            }
            // there is no answer any more, which would count as a timeout of the node
            MessagingService.instance().callbacks.remove(request.id, request.node);
            if (nodes.add(request.node))
                MessagingService.instance().send(Message.out(Verb.SORTED_READ_STOP, new SortedReadStop(page)), request.node);
        }
        open.clear();
    }

    /**
     * The open requests aren't stopped any more, so that the latency of slow nodes counts as in other reads.
     */
    void letFinish()
    {
        open.clear();
    }

    private synchronized void addReadNanos(double nanos)
    {
        readNanos = Math.max(readNanos, nanos);
    }

    /**
     * Counts what the replicas have used for the query of the client, with the thresholds that they have passed.
     */
    synchronized WarningsSnapshot tellUsage()
    {
        if (sensors != null)
            sensors.incrementSensor(Context.from(query), Type.READ_EXECUTION_TIME, readNanos);
        readNanos = 0;
        WarningsSnapshot snapshot = warnings.snapshot();
        if (!snapshot.isEmpty())
            CoordinatorWarnings.update(query, snapshot);
        return snapshot;
    }
}
