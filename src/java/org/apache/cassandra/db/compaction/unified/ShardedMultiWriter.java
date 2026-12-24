/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.db.compaction.unified;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.BooleanSupplier;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.ShardTracker;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * A {@link SSTableMultiWriter} that splits the output sstable at the partition boundaries of the compaction
 * shards used by {@link org.apache.cassandra.db.compaction.UnifiedCompactionStrategy} as long as the size of
 * the sstable so far is sufficiently large.
 * <p/>
 * This is class is similar to {@link ShardedMultiWriter} but for flushing. Unfortunately
 * we currently have 2 separate writers hierarchy that are not compatible and so we must
 * duplicate the functionality of splitting sstables over compaction shards if they have
 * reached a minimum size.
 */
public class ShardedMultiWriter implements SSTableMultiWriter
{
    protected final static Logger logger = LoggerFactory.getLogger(ShardedMultiWriter.class);

    private final CompactionRealm realm;
    private final Descriptor descriptor;
    private final long keyCount;
    private final long repairedAt;
    private final TimeUUID pendingRepair;
    private final boolean isTransient;
    private final IntervalSet<CommitLogPosition> commitLogPositions;
    private final SerializationHeader header;
    @Nullable
    private final CompressionParams compressionParams;
    private final Collection<Index.Group> indexGroups;
    private final LifecycleNewTracker lifecycleNewTracker;
    private final ShardTracker boundaries;
    private final SSTableWriter[] writers;
    private int currentWriter;

    public ShardedMultiWriter(CompactionRealm realm,
                                Descriptor descriptor,
                                long keyCount,
                                long repairedAt,
                                TimeUUID pendingRepair,
                                boolean isTransient,
                                IntervalSet<CommitLogPosition> commitLogPositions,
                                SerializationHeader header,
                                Collection<Index.Group> indexGroups,
                                LifecycleNewTracker lifecycleNewTracker,
                                ShardTracker boundaries)
    {
        this(realm, descriptor, keyCount, repairedAt, pendingRepair, isTransient, commitLogPositions, header, null,
             indexGroups, lifecycleNewTracker, boundaries);
    }

    public ShardedMultiWriter(CompactionRealm realm,
                                Descriptor descriptor,
                                long keyCount,
                                long repairedAt,
                                TimeUUID pendingRepair,
                                boolean isTransient,
                                IntervalSet<CommitLogPosition> commitLogPositions,
                                SerializationHeader header,
                                @Nullable CompressionParams compressionParams,
                                Collection<Index.Group> indexGroups,
                                LifecycleNewTracker lifecycleNewTracker,
                                ShardTracker boundaries)
    {
        this.realm = realm;
        this.descriptor = descriptor;
        this.keyCount = keyCount;
        this.repairedAt = repairedAt;
        this.pendingRepair = pendingRepair;
        this.isTransient = isTransient;
        this.commitLogPositions = commitLogPositions;
        this.header = header;
        this.compressionParams = compressionParams;
        this.indexGroups = indexGroups;
        this.lifecycleNewTracker = lifecycleNewTracker;
        this.boundaries = boundaries;
        this.writers = new SSTableWriter[this.boundaries.count()]; // at least one

        this.currentWriter = 0;
        this.writers[currentWriter] = createWriter(descriptor);
    }

    private SSTableWriter createWriter()
    {
        Descriptor newDesc = realm.newSSTableDescriptor(descriptor.directory);
        return createWriter(newDesc);
    }

    private SSTableWriter createWriter(Descriptor desc)
    {
        SSTableWriter.Builder<?, ?> builder = desc.getFormat().getWriterFactory().builder(desc);
        return builder
               .setKeyCount(forSplittingKeysBy(boundaries.count()))
               .setRepairedAt(repairedAt)
               .setPendingRepair(pendingRepair)
               .setTransientSSTable(isTransient)
               .setTableMetadataRef(realm.metadataRef())
               .setMetadataCollector(new MetadataCollector(realm.metadata().comparator).commitLogIntervals(commitLogPositions))
               .setSerializationHeader(header)
               .setCompressionParams(compressionParams)
               .addDefaultComponents(indexGroups)
               .setSecondaryIndexGroups(indexGroups)
               .build(lifecycleNewTracker, realm);
    }

    private long forSplittingKeysBy(long splits) {
        return splits <= 1 ? keyCount : keyCount / splits;
    }

    @Override
    public void append(UnfilteredRowIterator partition)
    {
        DecoratedKey key = partition.partitionKey();

        // If we have written anything and cross a shard boundary, switch to a new writer.
        final long currentUncompressedSize = writers[currentWriter].getFilePointer();
        if (boundaries.advanceTo(key.getToken()) && currentUncompressedSize > 0)
        {
            logger.debug("Switching writer at boundary {}/{} index {}, with uncompressed size {} for {}.{}",
                         key.getToken(), boundaries.shardStart(), currentWriter,
                         FBUtilities.prettyPrintMemory(currentUncompressedSize),
                         realm.getKeyspaceName(), realm.getTableName());

            writers[++currentWriter] = createWriter();
        }

        writers[currentWriter].append(partition);
    }

    @Override
    public boolean supportsTrieWrite()
    {
        return writers[0].supportsTrieWrite();
    }

    @Override
    public boolean writeTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie,
                             TableMetadata sourceMetadata,
                             BooleanSupplier isAborting)
    {
        if (boundaries.count() <= 1)
        {
            if (isAborting.getAsBoolean())
                return false;
            writers[0].writeTrie(sourceTrie, sourceMetadata, isAborting);
            return !isAborting.getAsBoolean();
        }

        // Walk each shard boundary in ascending order, slicing sourceTrie directly into per-shard writers.
        // The first shard is unbounded below and the last shard is unbounded above so keys outside local ownership
        // boundaries are never silently omitted, matching append().
        int totalShards = boundaries.count();
        boolean wroteAny = false;
        boolean isFirstShard = true;
        while (true)
        {
            if (isAborting.getAsBoolean())
                return false;

            Token start = boundaries.shardStart();
            Token end = boundaries.shardEnd();
            int shardIdx = boundaries.shardIndex();
            boolean isLastShard = end == null || shardIdx + 1 >= totalShards;

            PartitionPosition leftPos = isFirstShard || start == null || start.isMinimum() ? null : start.maxKeyBound();
            PartitionPosition rightPos = isLastShard || end == null || end.isMinimum() ? null : end.maxKeyBound();
            ByteComparable leftBound = leftPos != null ? leftPos.asComparableBound(false) : null;
            ByteComparable rightBound = rightPos != null ? rightPos.asComparableBound(false) : null;

            DeletionAwareTrie<Object, TrieTombstoneMarker> shardSubtrie = sourceTrie.subtrie(leftBound, rightBound);
            if (hasAnyPartition(shardSubtrie))
            {
                if (wroteAny)
                    writers[++currentWriter] = createWriter();
                SSTableWriter writer = writers[currentWriter];
                // An index created since the first writer was opened may need the rows of this shard.
                if (writer.supportsTrieWrite())
                {
                    writer.writeTrie(shardSubtrie, sourceMetadata, isAborting);
                }
                else
                {
                    try (CloseableIterator<TrieBackedPartition> partitions = TrieMemtable.partitionsForFlush(shardSubtrie, sourceMetadata))
                    {
                        while (partitions.hasNext())
                        {
                            if (isAborting.getAsBoolean())
                                return false;
                            try (UnfilteredRowIterator partition = partitions.next().unfilteredIterator())
                            {
                                writer.append(partition);
                            }
                        }
                    }
                }
                wroteAny = true;
            }

            isFirstShard = false;
            if (isLastShard || !boundaries.advanceToNextShard())
                break;
        }
        return !isAborting.getAsBoolean();
    }

    private static boolean hasAnyPartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = trie.cursor(Direction.FORWARD))
        {
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (TrieBackedPartition.isPartitionBoundary(content))
                    return true;
                pos = cursor.advance();
                if (Cursor.isExhausted(pos))
                    return false;
            }
        }
    }

    @Override
    public Collection<SSTableReader> finish(boolean openResult, @Nullable StorageHandler storageHandler)
    {
        List<SSTableReader> sstables = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers)
            if (writer != null)
            {
                boundaries.applyTokenSpaceCoverage(writer);
                sstables.add(writer.finish(openResult, storageHandler));
            }
        return sstables;
    }

    @Override
    public Collection<SSTableReader> finished()
    {
        List<SSTableReader> sstables = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers)
            if (writer != null)
                sstables.add(writer.finished());
        return sstables;
    }

    @Override
    public void openResult(@Nullable StorageHandler storageHandler)
    {
        for (SSTableWriter writer : writers)
            if (writer != null)
                writer.openResult(storageHandler);
    }

    @Override
    public String getFilename()
    {
        for (SSTableWriter writer : writers)
            if (writer != null)
                return writer.getFilename();
        return "";
    }

    @Override
    public long getBytesWritten()
    {
        long bytesWritten = 0;
        for (int i = 0; i <= currentWriter; ++i) 
        {
            if (writers[i] != null)
                bytesWritten += writers[i].getFilePointer();
        }
        return bytesWritten;
    }

    @Override
    public long getOnDiskBytesWritten()
    {
        long bytesWritten = 0;
        for (int i = 0; i <= currentWriter; ++i)
        {
            if (writers[i] != null)
                bytesWritten += writers[i].getEstimatedOnDiskBytesWritten();
        }
        return bytesWritten;
    }

    public int getSegmentCount()
    {
        return currentWriter + 1;
    }

    @Override
    public TableId getTableId()
    {
        return realm.metadata().id;
    }

    @Override
    public Throwable commit(Throwable accumulate)
    {
        Throwable t = accumulate;
        for (SSTableWriter writer : writers)
            if (writer != null)
                t = writer.commit(t);
        return t;
    }

    @Override
    public Throwable abort(Throwable accumulate)
    {
        Throwable t = accumulate;
        for (SSTableWriter writer : writers)
            if (writer != null)
            {
                t = Throwables.perform(t, () -> lifecycleNewTracker.untrackNew(writer));
                t = writer.abort(t);
            }
        return t;
    }

    @Override
    public void prepareToCommit()
    {
        for (SSTableWriter writer : writers)
            if (writer != null)
            {
                boundaries.applyTokenSpaceCoverage(writer);
                writer.prepareToCommit();
            }
    }

    @Override
    public void close()
    {
        for (SSTableWriter writer : writers)
            if (writer != null)
                writer.close();
    }
}
