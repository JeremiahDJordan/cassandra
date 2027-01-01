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
package org.apache.cassandra.service.reads;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReadExecution;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.InternalRequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Throwables;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * A read that the coordinator would send to itself, without the message. The callback gets what it would get for one.
 */
public final class LocalRead implements RunnableDebuggableTask, ReadExecution
{
    private static final Logger logger = LoggerFactory.getLogger(LocalRead.class);

    private final ReadCommand command;
    private final ReadRequestCallback<ReadResponse> callback;
    private final Dispatcher.RequestTime requestTime;
    private final long deadline;
    private final long createdAtNanos = preciseTime.now();
    private final boolean keepsWarnings;
    private boolean isRejected;

    /**
     * @param deadline in the time of {@link org.apache.cassandra.utils.MonotonicClock.Global#preciseTime}
     */
    public LocalRead(ReadCommand command, ReadRequestCallback<ReadResponse> callback, Dispatcher.RequestTime requestTime, long deadline)
    {
        this(command, callback, requestTime, deadline, false);
    }

    /**
     * @param keepsWarnings whether the client gets what the read warns of
     */
    public LocalRead(ReadCommand command, ReadRequestCallback<ReadResponse> callback, Dispatcher.RequestTime requestTime, long deadline, boolean keepsWarnings)
    {
        this.keepsWarnings = keepsWarnings;
        this.command = command;
        this.callback = callback;
        this.requestTime = requestTime;
        this.deadline = deadline;
    }

    @Override
    public void run()
    {
        if (preciseTime.now() > deadline)
        {
            recordDrop();
            return;
        }

        // Only warnings carried by the replica response belong to the coordinator.
        if (!keepsWarnings)
            ClientWarn.instance.resetWarnings();
        MessageParams.reset();
        ReadResponse response;
        long start = nanoTime();
        try
        {
            ReadCommandVerbHandler.checkReadiness(command.metadata());
            command.setMonitoringTime(startTimeNanos(), false, deadline - startTimeNanos(), DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
            response = execute(command, false);
        }
        catch (Throwable t)
        {
            if (command.isStopped() && Throwables.isCausedBy(t, AbortedOperationException.class))
                return;
            callback.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.forException(t));
            if (t instanceof TombstoneOverwhelmingException ||
                t instanceof IndexNotAvailableException ||
                t instanceof IndexBuildInProgressException)
                NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, t.getClass().getName(), 1, SECONDS, "{}", t.getMessage());
            else if (!(t instanceof AbortedOperationException)
                     && !(t instanceof InternalRequestExecutionException && ((InternalRequestExecutionException) t).report()))
                throw t;
            return;
        }

        if (isRejected)
        {
            respond(response);
            return;
        }

        if (command.isStopped())
            return;

        if (response == null || !command.complete())
        {
            recordDrop();
            callback.onFailure(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.TIMEOUT);
            return;
        }

        callback.accumulateExecutionTimeSensor(callback.sensorsContext(), Type.READ_EXECUTION_TIME, nanoTime() - start);
        respond(response);
        recordLatency();
    }

    @Override
    public ReadResponse createResponse(ReadCommand command, UnfilteredPartitionIterator iterator, RepairedDataInfo repairedDataInfo)
    {
        return command.createLocalResponse(iterator, repairedDataInfo);
    }

    @Override
    public void onRejection(RejectException rejection)
    {
        logger.error(rejection.getMessage());
        isRejected = true;
    }

    private void respond(ReadResponse response)
    {
        callback.onResponse(MessageParams.addToMessage(Message.internalResponse(command.verb().responseVerb, response)));
    }

    private void recordDrop()
    {
        MessagingService.instance().metrics.recordSelfDroppedMessage(command.verb(), preciseTime.now() - startTimeNanos(), NANOSECONDS);
        recordLatency();
    }

    // like a remote replica, timed from when its read was issued
    private void recordLatency()
    {
        MessagingService.instance().latencySubscribers.add(FBUtilities.getBroadcastAddressAndPort(), preciseTime.now() - createdAtNanos, NANOSECONDS);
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
        return command.toRedactedCQLString();
    }
}
