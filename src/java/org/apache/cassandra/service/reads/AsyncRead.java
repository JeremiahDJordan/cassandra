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

import java.util.Collections;

import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.service.AsyncRequest;
import org.apache.cassandra.utils.Throwables;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * An {@link AbstractReadExecutor} whose read, once its requests have been sent, completes without a waiting thread. The
 * timer speculates, and a digest mismatch is repaired on the request executor.
 */
public abstract class AsyncRead extends AsyncRequest<PartitionIterator>
{
    private final AbstractReadExecutor read;
    private boolean checked;
    private Throwable failure;

    protected AsyncRead(AbstractReadExecutor read, ResourceLimits.Limit inFlight)
    {
        super(Collections.singletonList(read.handler), read.requestTime.computeDeadline(read.command.getTimeout(NANOSECONDS)), inFlight);
        this.read = read;
        long speculationTime = read.speculationTime();
        if (speculationTime < deadlineNanos)
            speculateAtNanos = speculationTime;
        else
            read.maybeTryAdditionalReplicas(false);
    }

    @Override
    protected void speculate()
    {
        synchronized (read)
        {
            read.maybeTryAdditionalReplicas(!read.handler.condition.isSignalled() && preciseTime.now() < deadlineNanos);
        }
    }

    @Override
    protected boolean isReady()
    {
        if (read.hasLargeResponse())
            return false;

        try
        {
            checked = true;
            return read.awaitMatchingResponses();
        }
        catch (Throwable t)
        {
            failure = t;
            return true;
        }
    }

    /**
     * Returns the rows of the responses, after a read repair if they don't match.
     */
    protected final PartitionIterator awaitRows(boolean logBlockingReadRepairAttempt)
    {
        if (failure != null)
            throw Throwables.throwAsUncheckedException(failure);

        if (!checked)
            read.awaitMatchingResponses();
        if (!read.isDone())
        {
            // no speculation starts once the read is decided, but the repair must see the replica that one in progress adds
            synchronized (read) {}
            read.startRepair(logBlockingReadRepairAttempt);
            read.maybeSendAdditionalDataRequests();
            read.awaitReadRepair();
        }
        return read.getResult();
    }
}
