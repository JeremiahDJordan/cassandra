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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * Writes the segments of sstables that exist.
 */
class JsonIndexBuilder extends SecondaryIndexBuilder
{
    private static final Logger logger = LoggerFactory.getLogger(JsonIndexBuilder.class);

    private final ColumnFamilyStore cfs;
    private final JsonIndexGroup group;
    private final SSTableSegments segments;
    private final List<SSTableReader> sstables;
    private final boolean isFullRebuild;
    private final boolean isFirstBuild;
    private final Runnable countBuilds;
    private final TimeUUID id = nextTimeUUID();
    private final long totalBytes;
    private volatile long bytesDone;
    private final List<Future<Void>> publications = new ArrayList<>();

    JsonIndexBuilder(ColumnFamilyStore cfs, JsonIndexGroup group, SSTableSegments segments, Collection<SSTableReader> sstables, boolean isFullRebuild, boolean isFirstBuild,
                     Runnable countBuilds)
    {
        this.cfs = cfs;
        this.group = group;
        this.segments = segments;
        this.sstables = new ArrayList<>(sstables);
        this.isFullRebuild = isFullRebuild;
        this.isFirstBuild = isFirstBuild;
        this.countBuilds = countBuilds;
        this.totalBytes = SSTableReader.getTotalUncompressedBytes(sstables);
    }

    @Override
    public void build()
    {
        countBuilds.run();
        long before = 0;
        for (SSTableReader sstable : sstables)
        {
            Ref<SSTableReader> reference = sstable.tryRef();
            if (reference != null)
            {
                try
                {
                    // the writer of an sstable that is opened early makes its segment
                    if (sstable.openReason != SSTableReader.OpenReason.EARLY && (isFullRebuild || segments.needsBuild(sstable)))
                        build(sstable, before);
                }
                catch (CompactionInterruptedException e)
                {
                    if (!isFirstBuild || trigger() != StopTrigger.TRUNCATE)
                        throw e;
                    // the index looks for the sstables that the truncate has kept
                    logger.info("Ending the build of the JSON index {}, as {} is truncated", group.index.getIndexMetadata().name, cfs.metadata());
                    return;
                }
                finally
                {
                    reference.release();
                }
            }
            before += sstable.uncompressedLength();
            bytesDone = before;
        }
    }

    private void build(SSTableReader sstable, long before)
    {
        if (!segments.needsSegment(sstable))
            return;
        logger.debug("Building the segment of {}", sstable.descriptor);
        SSTableWatcher.instance.onIndexBuild(sstable, group.getIndexes());
        SSTableSegmentWriter writer = group.writer(sstable, steps -> checkStop());
        try (RandomAccessReader data = sstable.openDataReaderForScan())
        {
            boolean completed = StorageAttachedIndexBuilder.scanPartitions(sstable, data, writer, false, SSTableSegment.ROWS_BETWEEN_CHECKS, () -> {
                checkStop();
                return segments.needsSegment(sstable);
            }, bytes -> bytesDone = before + bytes);
            if (!completed)
            {
                writer.abort(null);
                return;
            }
            writer.complete(sstable);
        }
        catch (IOException e)
        {
            writer.abort(e);
            throw new FSReadError(e, sstable.getDataFile());
        }
        catch (Throwable t)
        {
            writer.abort(t);
            throw t;
        }
        Future<Void> published = segments.publish(sstable, writer.files());
        if (published.isDone())
            FBUtilities.waitOnFuture(published);
        else
            publications.add(published);
    }

    /**
     * @return done when searches can use what this one has built. A stream can delay that, and the next build begins meanwhile
     */
    Future<?> published()
    {
        return FutureCombiner.allOf(publications);
    }

    private void checkStop()
    {
        if (isStopRequested())
            throw new CompactionInterruptedException(getProgress(), trigger());
    }

    @Override
    public OperationProgress getProgress()
    {
        return new OperationProgress(cfs.metadata(), OperationType.INDEX_BUILD, bytesDone, totalBytes, id, sstables);
    }
}
