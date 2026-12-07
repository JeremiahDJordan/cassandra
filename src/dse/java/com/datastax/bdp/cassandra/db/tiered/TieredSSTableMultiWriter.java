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

package com.datastax.bdp.cassandra.db.tiered;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.StringJoiner;
import java.util.function.Function;

import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;

/**
 * Writes a flush or a stream of a table on TieredCompactionStrategy to the tiers, an sstable in each tier that gets
 * data.
 */
public class TieredSSTableMultiWriter implements SSTableMultiWriter
{
    private final TieredStorageStrategy strategy;
    private final LifecycleNewTracker lifecycleNewTracker;
    private final Function<Integer, SSTableWriter> writerFactory;
    private final SSTableWriter[] writers;
    private final TieredRowWriter rowWriter;

    public TieredSSTableMultiWriter(TieredStorageStrategy strategy,
                                    CompactionRealm realm,
                                    long keyCount,
                                    long repairedAt,
                                    TimeUUID pendingRepair,
                                    boolean isTransient,
                                    IntervalSet<CommitLogPosition> commitLogPositions,
                                    int sstableLevel,
                                    SerializationHeader header,
                                    Collection<Index.Group> indexGroups,
                                    LifecycleNewTracker lifecycleNewTracker)
    {
        this.strategy = strategy;
        this.lifecycleNewTracker = lifecycleNewTracker;
        this.writers = new SSTableWriter[strategy.getTiers().size()];
        this.writerFactory = tier -> {
            Descriptor tierDescriptor = realm.newSSTableDescriptor(strategy.getTier(tier).getDirectories().getDirectoryForNewSSTables());
            MetadataCollector metadataCollector = new MetadataCollector(realm.metadata().comparator)
                                                  .commitLogIntervals(commitLogPositions != null ? commitLogPositions : IntervalSet.empty())
                                                  .sstableLevel(sstableLevel);
            return tierDescriptor.getFormat().getWriterFactory().builder(tierDescriptor)
                                 .setKeyCount(keyCount)
                                 .setRepairedAt(repairedAt)
                                 .setPendingRepair(pendingRepair)
                                 .setTransientSSTable(isTransient)
                                 .setTableMetadataRef(realm.metadataRef())
                                 .setMetadataCollector(metadataCollector)
                                 .setSerializationHeader(header)
                                 .addDefaultComponents(indexGroups)
                                 .setSecondaryIndexGroups(indexGroups)
                                 .build(lifecycleNewTracker, realm);
        };
        this.rowWriter = new TieredRowWriter(strategy, this::writer);
    }

    private SSTableWriter writer(int tier)
    {
        if (writers[tier] == null)
            writers[tier] = writerFactory.apply(tier);
        return writers[tier];
    }

    private List<SSTableWriter> writers()
    {
        List<SSTableWriter> created = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers)
        {
            if (writer != null)
                created.add(writer);
        }
        return created;
    }

    @Override
    public void append(UnfilteredRowIterator partition)
    {
        rowWriter.append(partition);
    }

    // a writer that only got a partition it refused, as its key was too long
    private void abortEmptyWriters()
    {
        for (int tier = 0; tier < writers.length; tier++)
        {
            if (writers[tier] != null && writers[tier].getFilePointer() == 0)
            {
                lifecycleNewTracker.untrackNew(writers[tier]);
                writers[tier].abort();
                writers[tier] = null;
            }
        }
    }

    @Override
    public Collection<SSTableReader> finish(boolean openResult, StorageHandler storageHandler)
    {
        abortEmptyWriters();
        List<SSTableReader> readers = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers())
            readers.add(writer.finish(openResult, storageHandler));
        return readers;
    }

    @Override
    public Collection<SSTableReader> finished()
    {
        List<SSTableReader> readers = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers())
            readers.add(writer.finished());
        return readers;
    }

    @Override
    public void openResult(StorageHandler storageHandler)
    {
        for (SSTableWriter writer : writers())
            writer.openResult(storageHandler);
    }

    @Override
    public String getFilename()
    {
        StringJoiner filenames = new StringJoiner(", ");
        for (SSTableWriter writer : writers())
            filenames.add(writer.getFilename());
        return filenames.toString();
    }

    @Override
    public long getBytesWritten()
    {
        long bytes = 0;
        for (SSTableWriter writer : writers())
            bytes += writer.getFilePointer();
        return bytes;
    }

    @Override
    public long getOnDiskBytesWritten()
    {
        long bytes = 0;
        for (SSTableWriter writer : writers())
            bytes += writer.getEstimatedOnDiskBytesWritten();
        return bytes;
    }

    @Override
    public int getSegmentCount()
    {
        return writers().size();
    }

    @Override
    public TableId getTableId()
    {
        return strategy.metadata.id;
    }

    @Override
    public Throwable commit(Throwable accumulate)
    {
        for (SSTableWriter writer : writers())
            accumulate = writer.commit(accumulate);
        return accumulate;
    }

    @Override
    public Throwable abort(Throwable accumulate)
    {
        for (SSTableWriter writer : writers())
        {
            accumulate = Throwables.perform(accumulate, () -> lifecycleNewTracker.untrackNew(writer));
            accumulate = writer.abort(accumulate);
        }
        return accumulate;
    }

    @Override
    public void prepareToCommit()
    {
        abortEmptyWriters();
        for (SSTableWriter writer : writers())
            writer.prepareToCommit();
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(Throwables.close(null, writers()));
    }
}
