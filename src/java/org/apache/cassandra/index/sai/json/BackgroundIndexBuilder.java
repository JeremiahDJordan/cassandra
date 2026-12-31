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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.Collections;
import java.util.function.LongConsumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * Runs an opportunistic background task for a JSON index (comparing segments or finding rows without a sort path).
 */
final class BackgroundIndexBuilder extends SecondaryIndexBuilder
{
    private static final Logger logger = LoggerFactory.getLogger(BackgroundIndexBuilder.class);

    interface Work
    {
        void run(LongConsumer addProgress) throws IOException;
    }

    private final TableMetadata table;
    private final long totalRows;
    private final String errorMessage;
    private final Work work;
    private final Runnable onEnd;
    private final TimeUUID id = nextTimeUUID();
    private volatile long rowsDone;

    BackgroundIndexBuilder(TableMetadata table, long totalRows, String errorMessage, Work work, Runnable onEnd)
    {
        this.table = table;
        this.totalRows = totalRows;
        this.errorMessage = errorMessage;
        this.work = work;
        this.onEnd = onEnd;
    }

    @Override
    public void build()
    {
        try
        {
            work.run(rows -> {
                if (isStopRequested())
                    throw new CompactionInterruptedException(getProgress(), trigger());
                rowsDone = Math.min(totalRows, rowsDone + rows);
            });
        }
        catch (AbortedOperationException e)
        {
            logger.debug("Nobody needs the result any more: {}", errorMessage);
        }
        catch (IOException e)
        {
            logger.warn(errorMessage, e);
        }
        finally
        {
            onEnd.run();
        }
    }

    @Override
    public void onNotExecuted()
    {
        onEnd.run();
    }

    @Override
    public OperationProgress getProgress()
    {
        return new OperationProgress(table, OperationType.INDEX_BUILD, rowsDone, totalRows, Unit.KEYS, id, Collections.emptySet(), null);
    }
}
