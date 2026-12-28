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

import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.service.QueryInfoTracker;

/**
 * Records the end of a read and its failure, once each, whether the rows are read at the beginning or while they are asked for.
 */
public final class RecordedPartitionIterator implements PartitionIterator
{
    private final Consumer<RequestExecutionException> onFailure;
    private final Runnable onEnd;
    private final PartitionIterator partitions;
    private boolean hasFailed;
    private boolean isClosed;

    /**
     * @param readTracker learns here only of a read that fails before it has an iterator. Others are done when that is closed
     */
    public RecordedPartitionIterator(Function<QueryInfoTracker.ReadTracker, PartitionIterator> read, QueryInfoTracker.ReadTracker readTracker,
                                     Consumer<RequestExecutionException> onFailure, Runnable onEnd)
    {
        this.onFailure = onFailure;
        this.onEnd = onEnd;
        try
        {
            partitions = read.apply(readTracker);
        }
        catch (Throwable t)
        {
            record(t);
            readTracker.onError(t);
            onEnd.run();
            throw t;
        }
    }

    @Override
    public boolean hasNext()
    {
        try
        {
            return partitions.hasNext();
        }
        catch (Throwable t)
        {
            record(t);
            throw t;
        }
    }

    @Override
    public RowIterator next()
    {
        try
        {
            return partitions.next();
        }
        catch (Throwable t)
        {
            record(t);
            throw t;
        }
    }

    private void record(Throwable t)
    {
        // an index can tell the client the cause of a failure as an invalid request
        Throwable failure = t instanceof InvalidRequestException ? t.getCause() : t;
        if (hasFailed || !(failure instanceof UnavailableException || failure instanceof ReadTimeoutException || failure instanceof ReadFailureException))
            return;
        hasFailed = true;
        onFailure.accept((RequestExecutionException) failure);
    }

    @Override
    public void close()
    {
        if (isClosed)
            return;
        isClosed = true;
        try
        {
            partitions.close();
        }
        finally
        {
            onEnd.run();
        }
    }
}
