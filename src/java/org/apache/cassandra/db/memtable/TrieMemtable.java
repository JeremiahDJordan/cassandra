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
package org.apache.cassandra.db.memtable;

import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.concurrent.UnsafeBuffer;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdater;
import org.apache.cassandra.db.partitions.TriePartitionUpdaterLegacyIndex;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.ContentManagerPojo;
import org.apache.cassandra.db.tries.ContentSerializer;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryBaseTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieDumperWithPath;
import org.apache.cassandra.db.tries.TrieEntriesWalker;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.metrics.TrieMemtableMetricsView;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.MBeanWrapper;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.memory.HeapCloner;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.apache.cassandra.utils.memory.MemtableAllocator;
import org.apache.cassandra.utils.memory.MemtableBufferAllocator;
import org.apache.cassandra.utils.memory.NativeAllocator;
import org.github.jamm.Unmetered;

/// Trie memtable implementation. Improves memory usage, garbage collection efficiency and lookup performance.
/// The implementation is described in detail in [TrieMemtable.md](./TrieMemtable.md).
///
/// The configuration takes a single parameter:
/// - shards: the number of shards to split into, defaulting to 8 per available processor.
/// Also see [Memtable_API.md](./Memtable_API.md).
public class TrieMemtable extends AbstractShardedMemtable
{
    private static final Logger logger = LoggerFactory.getLogger(TrieMemtable.class);

    /// Buffer type to use for memtable tries (on- vs off-heap)
    public static final BufferType BUFFER_TYPE = DatabaseDescriptor.getMemtableAllocationType().toBufferType();

    /// Force copy checker (see [org.apache.cassandra.db.tries.InMemoryTrie#apply]) ensuring all modifications apply
    /// atomically and consistently to the whole partition.
    public static final Predicate<InMemoryBaseTrie.NodeFeatures<Object>> FORCE_COPY_PARTITION_BOUNDARY =
        features -> TrieBackedPartition.isPartitionBoundary(features.content());

    public static volatile boolean SHARD_LOCK_FAIRNESS = CassandraRelevantProperties.TRIE_MEMTABLE_SHARD_LOCK_FAIRNESS.getBoolean();

    public static final String TRIE_MEMTABLE_CONFIG_OBJECT_NAME = "org.apache.cassandra.db:type=TrieMemtableConfig";

    /// Shards per available processor when no shard count is configured. Writes to a shard are serialized by its lock.
    private static final int AUTO_SHARDS_PER_PROCESSOR = 8;

    static
    {
        MBeanWrapper.instance.registerMBean(new TrieMemtableConfig(), TRIE_MEMTABLE_CONFIG_OBJECT_NAME, MBeanWrapper.OnException.LOG);
    }

    // Set to true when the memtable requests a switch (e.g. for trie size limit being reached) to ensure only one
    // thread calls cfs.switchMemtableIfCurrent.
    private final AtomicBoolean switchRequested = new AtomicBoolean(false);

    /// Sharded memtable sections. Each is responsible for a contiguous range of the token space (between `boundaries[i]`
    /// and `boundaries[i+1]`), except in the batchlog (see [#shardBoundaries]), and is written to by one thread at a
    /// time, while reads are carried out concurrently (including with any write).
    private final MemtableShard[] shards;

    /// A merged view of the memtable map. Used for partition range queries and flush.
    /// For efficiency, we serve single partition requests off the shard which offers more direct
    /// [org.apache.cassandra.db.tries.InMemoryTrie] methods.
    @VisibleForTesting
    final DeletionAwareTrie<Object, TrieTombstoneMarker> mergedTrie;

    @Unmetered
    private final TrieMemtableMetricsView metrics;

    @Unmetered
    private final TableMetadata actualMetadata;

    /// Made for the first read with a version of the table's metadata, and kept for the next.
    @Unmetered
    private volatile ReadRemapping readRemapping;

    /// The table's metadata when this memtable was created, i.e. `actualMetadata` without the dropped columns put
    /// back. Writes are usually built with this same object, which is how `predatesColumnsOf` recognizes them.
    @Unmetered
    private final TableMetadata tableMetadataAtCreation;

    /// Set to true before any shard begins a deletion or expiring write; guards the fast path in
    /// [#partitionWriteEpoch] and [#totalWriteEpoch].
    private volatile boolean hasDeletionOrExpiringWrites;

    TrieMemtable(AtomicReference<CommitLogPosition> commitLogLowerBound, TableMetadataRef metadataRef, Owner owner, Integer shardCountOption)
    {
        super(commitLogLowerBound, metadataRef, owner, shardCountOption != null ? shardCountOption : getDefaultShardCount());
        this.metrics = TrieMemtableMetricsView.getOrCreate(metadataRef.keyspace, metadataRef.name);
        this.tableMetadataAtCreation = metadataRef.get();
        this.actualMetadata = TrieBackedPartition.withDroppedColumns(tableMetadataAtCreation);
        this.shards = generatePartitionShards(this, boundaries.shardCount(), actualMetadata, metrics, owner.readOrdering());
        this.mergedTrie = makeMergedTrie(shards);
        logger.trace("Created memtable with {} shards", this.shards.length);
    }

    /// Every logged batch writes to the batchlog twice, with keys that are in time order, so shards that are ranges would
    /// not spread these writes. The shards of a trie memtable are read merged and need not be ranges.
    @Override
    protected ShardBoundaries shardBoundaries(TableMetadata metadata, Owner owner, int shardCount)
    {
        boolean isBatchlog = metadata.keyspace.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                             && metadata.name.equals(SystemKeyspace.BATCHES);
        return isBatchlog && shardCount > 1
               ? ShardBoundaries.hashed(shardCount)
               : super.shardBoundaries(metadata, owner, shardCount);
    }

    private static MemtableShard[] generatePartitionShards(TrieMemtable owner,
                                                           int splits,
                                                           TableMetadata metadata,
                                                           TrieMemtableMetricsView metrics,
                                                           OpOrder opOrder)
    {
        if (splits == 1)
            return new MemtableShard[] { new MemtableShard(owner, metadata, metrics, opOrder) };

        MemtableShard[] partitionMapContainer = new MemtableShard[splits];
        for (int i = 0; i < splits; i++)
            partitionMapContainer[i] = new MemtableShard(owner, metadata, metrics, opOrder);

        return partitionMapContainer;
    }

    private static DeletionAwareTrie<Object, TrieTombstoneMarker> makeMergedTrie(MemtableShard[] shards)
    {
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>(shards.length);
        for (MemtableShard shard : shards)
            tries.add(shard.data);
        return DeletionAwareTrie.mergeDistinct(tries);
    }

    /// How the partitions of this memtable are presented with the columns of the given version of the table's metadata.
    public TrieSchemaNormalizer.Remapping remapping(TableMetadata target)
    {
        ReadRemapping last = readRemapping;
        if (last == null || last.target != target)
            readRemapping = last = new ReadRemapping(target, actualMetadata);
        return last.latestDropTime == Long.MIN_VALUE || isNewerThan(last.latestDropTime) ? last.withoutDropTimes : last.withDropTimes;
    }

    private boolean isNewerThan(long timestamp)
    {
        long minTimestamp = getMinTimestamp();
        return minTimestamp != NO_MIN_TIMESTAMP && minTimestamp > timestamp;
    }

    private static TrieSchemaNormalizer.Remapping remapping(TableMetadata source, TableMetadata target, long minTimestamp)
    {
        RegularAndStaticColumns columns = source.regularAndStaticColumns();
        return TrieSchemaNormalizer.remapping(target,
                                              columns,
                                              TrieSchemaNormalizer.staticColumnIndexesFor(source, columns.statics),
                                              TrieSchemaNormalizer.regularColumnIndexesFor(source, columns.regulars),
                                              minTimestamp);
    }

    /// The remappings to the metadata that reads used last. The data of a column dropped and added again only has to be
    /// compared to the time of the drop if the memtable has data that old.
    private static class ReadRemapping
    {
        final TableMetadata target;
        /// The latest time one of the target's columns was dropped at before it was added again, or `Long.MIN_VALUE`.
        final long latestDropTime;
        final TrieSchemaNormalizer.Remapping withDropTimes;
        final TrieSchemaNormalizer.Remapping withoutDropTimes;

        ReadRemapping(TableMetadata target, TableMetadata source)
        {
            this.target = target;
            long latest = Long.MIN_VALUE;
            for (DroppedColumn dropped : target.droppedColumns.values())
            {
                if (target.getColumn(dropped.column.name) != null)
                    latest = Math.max(latest, dropped.droppedTime);
            }
            this.latestDropTime = latest;
            this.withDropTimes = remapping(source, target, EncodingStats.TIMESTAMP_EPOCH);
            this.withoutDropTimes = remapping(source, target, Long.MAX_VALUE);
        }
    }

    /// The renumbering of the columns of updates built with `source`, or null if this memtable does not have them all.
    private static class UpdateRemapping
    {
        final TableMetadata source;
        @Nullable
        final TrieSchemaNormalizer.Remapping remapping;

        UpdateRemapping(TableMetadata source, TableMetadata target)
        {
            this.source = source;
            this.remapping = TriePartitionUpdate.hasColumns(target, source.regularAndStaticColumns())
                             ? remapping(source, target, Long.MAX_VALUE)
                             : null;
        }
    }

    @Override
    public TableMetadata metadata()
    {
        return actualMetadata;
    }

    @Override
    public boolean shouldSwitch(ColumnFamilyStore.FlushReason reason)
    {
        if (super.shouldSwitch(reason))
            return true;
        if (reason != ColumnFamilyStore.FlushReason.SCHEMA_CHANGE)
            return false;
        // Cells are keyed with the ids of this memtable's columns, so it has to be switched if the columns change
        // (super.shouldSwitch already switches for every schema change).
        return !actualMetadata.regularAndStaticColumns().equals(TrieBackedPartition.withDroppedColumns(metadata.get()).regularAndStaticColumns());
    }

    @Override
    public boolean predatesColumnsOf(PartitionUpdate update)
    {
        // Usually one comparison: the update is built with the metadata this memtable was created with. Otherwise,
        // once the table's metadata has changed, the update can have columns or values of types (ALTER TYPE ... ADD)
        // this memtable can't take, and the memtable created by the switch has the current metadata.
        return update.metadata() != tableMetadataAtCreation && metadata.get() != tableMetadataAtCreation;
    }

    @Override
    public boolean isClean()
    {
        for (MemtableShard shard : shards)
            if (!shard.isClean())
                return false;
        return true;
    }

    @VisibleForTesting
    @Override
    public void switchOut(OpOrder.Barrier writeBarrier, AtomicReference<CommitLogPosition> commitLogUpperBound)
    {
        super.switchOut(writeBarrier, commitLogUpperBound);

        for (MemtableShard shard : shards)
            shard.allocator.setDiscarding();
    }

    @Override
    public void writeComplete()
    {
        super.writeComplete();

        for (MemtableShard shard : shards)
            shard.data.stopRecycling();
    }

    @Override
    public void discard()
    {
        super.discard();
        // metrics here are not thread safe, but I think we can live with that
        metrics.lastFlushShardDataSizes.reset();
        for (MemtableShard shard : shards)
        {
            metrics.lastFlushShardDataSizes.update(shard.liveDataSize());
        }
        // the buffer release is a longer-running process, do it in a separate loop to not make the metrics update wait
        for (MemtableShard shard : shards)
        {
            shard.allocator.setDiscarded();
            shard.data.discardBuffers();
        }
    }

    @Override
    public boolean appliesUpdatesAtomically()
    {
        // A failed merge leaves the trie without any of the update's rows and deletions, and put() completes the index
        // transaction under the shard lock.
        return true;
    }

    @Override
    @VisibleForTesting
    public void overwriteAllData()
    {
        super.overwriteAllData();
        for (MemtableShard shard : shards)
        {
            shard.allocator.overwriteAllData();
            shard.data.overwriteAllBuffers();
        }
    }

    /// Should only be called by [ColumnFamilyStore#apply] via `Keyspace#apply`, which supplies the appropriate
    /// [OpOrder.Group].
    ///
    /// `commitLogSegmentPosition` should only be null if this is a secondary index, in which case it is *expected* to
    /// be null.
    @Override
    public long put(PartitionUpdate update, UpdateTransaction indexer, OpOrder.Group opGroup)
    {
        // EncodingStats uses a synthetic epoch for no local deletion time. The minimum goes down before the update is
        // visible, for the reads that purge the tombstones older than it
        if (update.stats().minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime)
            updateMin(minLocalDeletionTime, update.stats().minLocalDeletionTime);
        if (!hasExpiringData && update.stats().minTTL != EncodingStats.NO_STATS.minTTL)
            hasExpiringData = true;
        DecoratedKey key = update.partitionKey();
        MemtableShard shard = shards[boundaries.getShardForKey(key)];
        long colUpdateTimeDelta = shard.put(update, indexer, opGroup);

        if (shard.data.reachedAllocatedSizeThreshold())
            signalFlushRequired(ColumnFamilyStore.FlushReason.TRIE_LIMIT, true);

        return colUpdateTimeDelta;
    }

    @Override
    public void signalFlushRequired(ColumnFamilyStore.FlushReason flushReason, boolean skipIfSignaled)
    {
        if (!switchRequested.getAndSet(true) || !skipIfSignaled)
        {
            logger.info("Scheduling flush for table {} due to {}", this.metadata.get(), flushReason);
            owner.signalFlushRequired(this, flushReason);
        }
    }

    @Override
    public void addMemoryUsageTo(MemoryUsage stats)
    {
        super.addMemoryUsageTo(stats);
        for (MemtableShard shard : shards)
        {
            stats.ownsOnHeap += shard.allocator.onHeap().owns();
            stats.ownsOffHeap += shard.allocator.offHeap().owns();
            stats.ownershipRatioOnHeap += shard.allocator.onHeap().ownershipRatio();
            stats.ownershipRatioOffHeap += shard.allocator.offHeap().ownershipRatio();
        }
    }

    @Override
    public long getLiveDataSize()
    {
        long total = 0L;
        for (MemtableShard shard : shards)
            total += shard.liveDataSize();
        return total;
    }

    /// Samples the rows like [MemtableAverageRowSize], measuring each by walking its branch of the trie with a
    /// [TriePartitionUpdater.DataSizeWalker], which counts what the updater adds to [#getLiveDataSize]: the primary key
    /// liveness, the deletions and the cells, but not the keys (clustering, cell paths), which are part of the trie.
    @Override
    MemtableAverageRowSize sampleAverageRowSize()
    {
        long rowCount = 0;
        TriePartitionUpdater.DataSizeWalker totalSize = new TriePartitionUpdater.DataSizeWalker();
        try (OpOrder.Group protectData = readOrdering().start())
        {
            Iterator<Map.Entry<ByteComparable.Preencoded, DeletionAwareTrie<Object, TrieTombstoneMarker>>> partitions =
                mergedTrie.tailTries(Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY).iterator();
            while (rowCount < MemtableAverageRowSize.MAX_ROWS && partitions.hasNext())
            {
                RowBranches rows = new RowBranches(partitions.next().getValue());
                while (rowCount < MemtableAverageRowSize.MAX_ROWS && rows.hasNext())
                {
                    rowCount++;
                    rows.next().process(Direction.FORWARD, totalSize);
                }
            }
            return new MemtableAverageRowSize(rowCount > 0 ? totalSize.dataSize() / rowCount : 0, operationCount());
        }
    }

    /// The branches of the rows of a partition, without the static row and without covering deletions.
    static class RowBranches
    extends TrieTailsIterator.DeletionAware<Object, TrieTombstoneMarker, Object, DeletionAwareTrie<Object, TrieTombstoneMarker>>
    {
        RowBranches(DeletionAwareTrie<Object, TrieTombstoneMarker> partition)
        {
            super(partition.subtrie(TrieBackedPartition.BOTTOM_PATH, null),
                  Direction.FORWARD,
                  TrieBackedPartition::rowMarker,
                  false);
        }

        @Override
        protected DeletionAwareTrie<Object, TrieTombstoneMarker> mapContent(Object content,
                                                                            DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                                                            byte[] bytes,
                                                                            int byteLength)
        {
            return tailTrie;
        }
    }

    @Override
    public long operationCount()
    {
        long total = 0L;
        for (MemtableShard shard : shards)
            total += shard.currentOperations();
        return total;
    }

    @Override
    public long partitionCount()
    {
        int total = 0;
        for (MemtableShard shard : shards)
            total += shard.partitionCount();
        return total;
    }

    public int getShardCount()
    {
        return shards.length;
    }

    /// Returns the minimum timestamp if one available, otherwise `NO_MIN_TIMESTAMP`.
    /// [EncodingStats] uses a synthetic epoch TS at 2015. We don't want to leak that (CASSANDRA-18118) so we return
    /// `NO_MIN_TIMESTAMP` instead.
    ///
    /// @return The minTS or `NO_MIN_TIMESTAMP` if none available
    @Override
    public long getMinTimestamp()
    {
        long min = Long.MAX_VALUE;
        for (MemtableShard shard : shards)
            min =  EncodingStats.mergeMinTimestamp(min, shard.stats);
        return min != EncodingStats.NO_STATS.minTimestamp ? min : NO_MIN_TIMESTAMP;
    }

    public boolean hasDeletionOrExpiringTimestamp()
    {
        for (MemtableShard shard : shards)
            if (shard.hasDeletionOrExpiringTs)
                return true;
        return false;
    }

    public long maxDeletionOrExpiringTimestamp()
    {
        boolean found = false;
        long max = Long.MIN_VALUE;
        for (MemtableShard shard : shards)
        {
            if (shard.hasDeletionOrExpiringTs)
            {
                long ts = shard.maxDeletionOrExpiringTs;
                if (!found || ts > max)
                {
                    max = ts;
                    found = true;
                }
            }
        }
        return found ? max : Long.MIN_VALUE;
    }

    /// Returns a direct view over the merged trie restricted to `[from, to)` (inclusive/exclusive matching
    /// [#getFlushSet]) for zero-conversion flushing and direct trie reads.
    public DeletionAwareTrie<Object, TrieTombstoneMarker> mergedSubtrie(PartitionPosition from, PartitionPosition to)
    {
        return mergedTrie.subtrie(toComparableBound(from, true), toComparableBound(to, true));
    }

    /// Returns a direct view over the merged trie restricted to the given [AbstractBounds] key range.
    public DeletionAwareTrie<Object, TrieTombstoneMarker> mergedSubtrie(AbstractBounds<PartitionPosition> keyRange)
    {
        boolean isBound = keyRange instanceof Bounds;
        boolean includeStart = isBound || keyRange instanceof IncludingExcludingBounds;
        boolean includeStop = isBound || keyRange instanceof Range;
        return mergedTrie.subtrie(toComparableBound(keyRange.left, includeStart),
                                  toComparableBound(keyRange.right, !includeStop));
    }

    /// Returns the tail trie for a single partition key from the owning shard, or null if absent.
    public DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie(DecoratedKey key)
    {
        return shards[boundaries.getShardForKey(key)].data.branchWithContent(key);
    }

    /// Sentinel returned by [#partitionWriteEpoch] and [#totalWriteEpoch] when a concurrent deletion or expiring shard
    /// write is in flight.
    public static final long UNSTABLE_WRITE_EPOCH = Long.MIN_VALUE;

    /// Returns the monotonic write epoch for `key` in this memtable, `0` if absent or only written by pure live
    /// non-expiring updates, or [#UNSTABLE_WRITE_EPOCH] if a concurrent deletion or expiring write is active on the
    /// owning shard.
    public long partitionWriteEpoch(DecoratedKey key)
    {
        if (!hasDeletionOrExpiringWrites)
            return 0L;
        MemtableShard shard = shards[boundaries.getShardForKey(key)];
        long e1 = shard.writeEpoch();
        if (e1 == 0L)
            return 0L;
        if ((e1 & 1L) != 0L)
            return UNSTABLE_WRITE_EPOCH;
        Object root = shard.data.get(key);
        long partEpoch = root instanceof PartitionData ? ((PartitionData) root).writeEpoch() : 0L;
        long e2 = shard.writeEpoch();
        if (e1 != e2)
            return UNSTABLE_WRITE_EPOCH;
        return partEpoch;
    }

    /// Returns a monotonic write epoch across all shards of this memtable, or [#UNSTABLE_WRITE_EPOCH] if any shard
    /// currently has a deletion or expiring write in flight.
    public long totalWriteEpoch()
    {
        if (!hasDeletionOrExpiringWrites)
            return 0L;
        long total = 0L;
        for (MemtableShard shard : shards)
        {
            long e = shard.writeEpoch();
            if ((e & 1L) != 0L)
                return UNSTABLE_WRITE_EPOCH;
            total += e;
        }
        return total;
    }

    /// Returns the table metadata with which this memtable's column indices are numbered.
    public TableMetadata actualMetadata()
    {
        return actualMetadata;
    }

    @Override
    public DecoratedKey minPartitionKey()
    {
        for (int i = 0; i < shards.length; i++)
        {
            MemtableShard shard = shards[i];
            if (!shard.isClean())
                return shard.minPartitionKey();
        }
        return null;
    }

    @Override
    public DecoratedKey maxPartitionKey()
    {
        for (int i = shards.length - 1; i >= 0; i--)
        {
            MemtableShard shard = shards[i];
            if (!shard.isClean())
                return shard.maxPartitionKey();
        }
        return null;
    }

    @Override
    RegularAndStaticColumns columns()
    {
        for (MemtableShard shard : shards)
            columnsCollector.update(shard.columns);
        return columnsCollector.get();
    }

    @Override
    EncodingStats encodingStats()
    {
        for (MemtableShard shard : shards)
            statsCollector.update(shard.stats);
        return statsCollector.get();
    }

    @Override
    public UnfilteredPartitionIterator partitionIterator(final ColumnFilter columnFilter,
                                                         final DataRange dataRange,
                                                         SSTableReadsListener readsListener)
    {
        AbstractBounds<PartitionPosition> keyRange = dataRange.keyRange();

        boolean isBound = keyRange instanceof Bounds;
        boolean includeStart = isBound || keyRange instanceof IncludingExcludingBounds;
        boolean includeStop = isBound || keyRange instanceof Range;

        DeletionAwareTrie<Object, TrieTombstoneMarker> subMap =
            mergedTrie.subtrie(toComparableBound(keyRange.left, includeStart),
                               toComparableBound(keyRange.right, !includeStop));

        return new MemtableUnfilteredPartitionIterator(actualMetadata,
                                                       metadata.get(),
                                                       true, // even if our data is on-heap, we can recycle
                                                             // cells as soon as the opOrder is closed
                                                       subMap,
                                                       columnFilter,
                                                       dataRange,
                                                       getMinLocalDeletionTime());
        // Note: the minLocalDeletionTime reported by the iterator is the memtable's minLocalDeletionTime. This is okay
        // because we only need to report a lower bound that will eventually advance, and calculating a more precise
        // bound would be an unnecessary expense.
    }

    private static ByteComparable toComparableBound(PartitionPosition position, boolean before)
    {
        return position == null || position.isMinimum() ? null : position.asComparableBound(before);
    }

    public Partition getPartition(DecoratedKey key)
    {
        int shardIndex = boundaries.getShardForKey(key);
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie = shards[shardIndex].data.tailTrie(key);
        // Always copy to heap. Even if our data is on-heap, we can recycle cells as soon as the opOrder is closed.
        return createPartition(metadata(), metadata.get(), true, key, trie);
    }

    private static TrieBackedPartition createPartition(TableMetadata metadata, TableMetadata droppedColumnsSource, boolean copyToHeap, DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        if (trie == null)
            return null;
        PartitionData holder = (PartitionData) trie.get(ByteComparable.EMPTY);
        // If we found a matching path in the trie, it must be the root of this partition (because partition keys are
        // prefix-free, it can't be a prefix for a different path, or have another partition key as prefix) and contain
        // PartitionData (because the attachment of a new or modified partition to the trie is atomic).
        assert holder != null : "Entry for " + key + " without associated PartitionData";

        return TrieBackedPartition.create(key,
                                          holder.columns(),
                                          holder.stats(),
                                          holder.rowCountIncludingStatic(),
                                          holder.tombstoneCount(),
                                          trie,
                                          metadata,
                                          droppedColumnsSource,
                                          copyToHeap,
                                          false);
    }


    @Override
    public Cell<?> getCellForKey(DecoratedKey partitionKey, Clustering<?> clustering, ColumnMetadata column)
    {
        TableMetadata metadata = metadata();
        // The clustering can be a value of the table's current types, see TrieBackedPartition.path.
        ClusteringComparator comparator = this.metadata.get().comparator;
        ByteComparable key = v -> ByteSource.concat(
            partitionKey.asComparableBytes(v),
            comparator.asByteComparable(clustering).asComparableBytes(v),
            TrieBackedRow.columnKey(clustering == Clustering.STATIC_CLUSTERING ? metadata.staticColumns()
                                                                               : metadata.regularColumns(),
                                    column));

        // Only one shard can hold the key; go to it directly to use the fast get of the in-memory trie instead of
        // walking a merge cursor over all shards.
        Object cell = shards[boundaries.getShardForKey(partitionKey)].data.get(key);
        if (!(cell instanceof CellData))
            return null;
        return ((CellData<?, ?>) cell).toCell(column, null)
                                      .clone(HeapCloner.instance); // copy to heap to guard against modifications to the
                                                                   // buffer after the opOrder is closed
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key, Slices slices, ColumnFilter selectedColumns, boolean reversed, SSTableReadsListener listener)
    {
        Partition p = getPartition(key);
        if (p == null)
            return null;
        else
            return p.unfilteredIterator(selectedColumns, slices, reversed);
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key)
    {
        Partition p = getPartition(key);
        return p != null ? p.unfilteredIterator() : null;
    }

    private static DecoratedKey getPartitionKeyFromPath(TableMetadata metadata, ByteComparable path)
    {
        return BufferDecoratedKey.fromByteComparable(path,
                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                     metadata.partitioner);
    }

    /// Make a textual representation of the trie, linking content with its type and key. See
    /// [TrieMemtable.md](TrieMemtable.md) for an example of the output.
    public String dump()
    {
        return mergedTrie.process(Direction.FORWARD, new Dumper(metadata()));
    }

    static final int PARTITIONDATA_OFFSET_ROW_COUNT = 0;
    static final int PARTITIONDATA_OFFSET_TOMBSTONE_COUNT = 4;
    static final int PARTITIONDATA_OFFSET_MAX_DELETION_TS = 8;
    static final int PARTITIONDATA_OFFSET_DELETION_MARKER_COUNT = 16;
    static final int PARTITIONDATA_OFFSET_FLAGS = 20;
    static final int PARTITIONDATA_OFFSET_WRITE_EPOCH = 24;

    public static final int PARTITION_FLAG_HAS_DELETION_BRANCH = 1 << 0;
    public static final int PARTITION_FLAG_HAS_CELL_OR_EXPIRING = 1 << 1;
    public static final int PARTITION_FLAG_HAS_MAX_DELETION_TS = 1 << 2;
    public static final int PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION = 1 << 3;

    /// Metadata object signifying the root node of a partition. Stores row and tombstone counts in a trie cell,
    /// as well as a link to the owning subrange, which is used for compiling encoding statistics and column sets.
    ///
    /// Descends from [TrieBackedPartition.PartitionMarker] to permit tail tries to be passed directly to
    /// [TrieBackedPartition].
    public static class PartitionData implements TrieBackedPartition.PartitionMarker
    {
        public final MemtableShard owner;

        UnsafeBuffer buffer;
        int inBufferPos;

        public PartitionData(MemtableShard owner)
        {
            this(owner, null, 0);
        }

        public PartitionData(MemtableShard owner, UnsafeBuffer buffer, int inBufferPos)
        {
            this.owner = owner;
            this.buffer = buffer;
            this.inBufferPos = inBufferPos;
        }

        public RegularAndStaticColumns columns()
        {
            return owner.columns;
        }

        public boolean hasStaticColumns()
        {
            return owner != null && owner.metadata != null && owner.metadata.hasStaticColumns();
        }

        public EncodingStats stats()
        {
            return owner.stats;
        }

        public int rowCountIncludingStatic()
        {
            return buffer.getInt(inBufferPos + PARTITIONDATA_OFFSET_ROW_COUNT);
        }

        public int tombstoneCount()
        {
            return buffer.getInt(inBufferPos + PARTITIONDATA_OFFSET_TOMBSTONE_COUNT);
        }

        public int totalDeletionBranchMarkers()
        {
            return buffer.getIntVolatile(inBufferPos + PARTITIONDATA_OFFSET_DELETION_MARKER_COUNT);
        }

        public int deletionFlags()
        {
            return buffer.getIntVolatile(inBufferPos + PARTITIONDATA_OFFSET_FLAGS);
        }

        public long writeEpoch()
        {
            return buffer.getLongVolatile(inBufferPos + PARTITIONDATA_OFFSET_WRITE_EPOCH);
        }

        public void incrementWriteEpoch()
        {
            if (buffer != null)
            {
                long next = buffer.getLong(inBufferPos + PARTITIONDATA_OFFSET_WRITE_EPOCH) + 1L;
                // Release store orders this after the odd shard writeEpoch and before the closing even release store.
                buffer.putLongOrdered(inBufferPos + PARTITIONDATA_OFFSET_WRITE_EPOCH, next);
            }
        }

        public boolean hasMaxDeletionOrExpiringTimestamp()
        {
            return (deletionFlags() & PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0;
        }

        public long maxDeletionOrExpiringTimestamp()
        {
            int flags = buffer.getIntVolatile(inBufferPos + PARTITIONDATA_OFFSET_FLAGS);
            if ((flags & PARTITION_FLAG_HAS_MAX_DELETION_TS) == 0)
                return Long.MIN_VALUE;
            return buffer.getLongVolatile(inBufferPos + PARTITIONDATA_OFFSET_MAX_DELETION_TS);
        }

        public void markInsertedRows(int howMany)
        {
            buffer.addIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_ROW_COUNT, howMany);
        }

        public void markAddedTombstones(int howMany)
        {
            buffer.addIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_TOMBSTONE_COUNT, howMany);
        }

        public void markAddedDeletionBranchMarkers(int howMany)
        {
            buffer.addIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_DELETION_MARKER_COUNT, howMany);
        }

        public void recordDeletionTimestamp(long ts, int extraFlags)
        {
            int flags = buffer.getInt(inBufferPos + PARTITIONDATA_OFFSET_FLAGS);
            boolean hasMax = (flags & PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0;
            if (!hasMax || ts > buffer.getLong(inBufferPos + PARTITIONDATA_OFFSET_MAX_DELETION_TS))
                buffer.putLongOrdered(inBufferPos + PARTITIONDATA_OFFSET_MAX_DELETION_TS, ts);
            int newFlags = flags | extraFlags | PARTITION_FLAG_HAS_MAX_DELETION_TS;
            if (newFlags != flags)
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_FLAGS, newFlags);
            if (owner != null)
                owner.recordMaxDeletionOrExpiringTimestamp(ts);
        }

        public void setDeletionFlags(int extraFlags)
        {
            int flags = buffer.getInt(inBufferPos + PARTITIONDATA_OFFSET_FLAGS);
            int newFlags = flags | extraFlags;
            if (newFlags != flags)
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_FLAGS, newFlags);
        }

        @Override
        public String toString()
        {
            return String.format("partition with %d rows and %d tombstones", rowCountIncludingStatic(), tombstoneCount());
        }

        public long unsharedHeapSize()
        {
            return 0;
        }
    }

    class KeySizeAndCountCollector extends TrieEntriesWalker<Object, Void>
    {
        long keySize = 0;
        int keyCount = 0;

        @Override
        public Void complete()
        {
            return null;
        }

        @Override
        protected void content(Object content, byte[] bytes, int byteLength)
        {
            // This is used with processSkippingBranches which should ensure that we only see the partition roots.
            assert content instanceof PartitionData;
            ++keyCount;
            byte[] keyBytes = DecoratedKey.keyFromByteSource(ByteSource.preencoded(bytes, 0, byteLength),
                                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                             metadata().partitioner);
            keySize += keyBytes.length;
        }
    }

    @Override
    public FlushablePartitionSet<TrieBackedPartition> getFlushSet(PartitionPosition from, PartitionPosition to)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> toFlush = mergedTrie.subtrie(toComparableBound(from, true), toComparableBound(to, true));

        var counter = new KeySizeAndCountCollector(); // need to jump over tails keys
        toFlush.processSkippingBranches(Direction.FORWARD, counter);
        int partitionCount = counter.keyCount;
        long partitionKeySize = counter.keySize;

        return new AbstractFlushablePartitionSet<>()
        {
            public Memtable memtable()
            {
                return TrieMemtable.this;
            }

            public PartitionPosition from()
            {
                return from;
            }

            public PartitionPosition to()
            {
                return to;
            }

            public long partitionCount()
            {
                return partitionCount;
            }

            public Iterator<TrieBackedPartition> iterator()
            {
                // The writer walks a row several times. Rows of tables with dropped columns stay trie-backed, as
                // their filter keeps the cells written after a drop.
                TableMetadata current = metadata.get();
                return new PartitionIterator(toFlush, actualMetadata, current, false, current.droppedColumns.isEmpty());
            }

            public long partitionKeysSize()
            {
                return partitionKeySize;
            }
        };
    }

    public static class MemtableShard
    {
        // The following fields are volatile as we have to make sure that when we
        // collect results from all sub-ranges, the thread accessing the value
        // is guaranteed to see the changes to the values. Only the holder of the write lock changes them, and what every
        // write changes is stored without waiting for the store to complete, which the release of the lock does.
        private static final AtomicLongFieldUpdater<MemtableShard> liveDataSizeUpdater = AtomicLongFieldUpdater.newUpdater(MemtableShard.class, "liveDataSize");
        private static final AtomicLongFieldUpdater<MemtableShard> currentOperationsUpdater = AtomicLongFieldUpdater.newUpdater(MemtableShard.class, "currentOperations");
        private static final AtomicLongFieldUpdater<MemtableShard> writeEpochUpdater = AtomicLongFieldUpdater.newUpdater(MemtableShard.class, "writeEpoch");
        private static final AtomicLongFieldUpdater<MemtableShard> maxDeletionOrExpiringTsUpdater = AtomicLongFieldUpdater.newUpdater(MemtableShard.class, "maxDeletionOrExpiringTs");

        // The smallest timestamp for all partitions stored in this shard
        private volatile long minTimestamp = Long.MAX_VALUE;

        private volatile long liveDataSize = 0;

        private volatile long currentOperations = 0;

        /// Seqlock-style monotonic write epoch for deletions and expiring writes on this shard; odd while one is in
        /// flight and even when quiescent.
        private volatile long writeEpoch = 0L;

        private volatile int partitionCount = 0;

        @Unmetered
        private final ReentrantLock writeLock = new ReentrantLock(SHARD_LOCK_FAIRNESS);

        /// Content map for the given shard. This is implemented as an in-memory trie which uses the prefix-free
        /// byte-comparable [ByteSource] representations of keys to address partitions and individual rows within
        /// partitions.
        ///
        /// This map is used in a single-producer, multi-consumer fashion: only one thread will insert items but
        /// several threads may read from it and iterate over it. Iterators (especially partition range iterators)
        /// may operate for a long period of time and thus iterators should not throw `ConcurrentModificationException`s
        /// if the underlying map is modified during iteration, they should provide a weakly consistent view of the map
        /// instead.
        ///
        /// Also, this data is backed by memtable memory. When accessing it callers must specify if it can be accessed
        /// unsafely, meaning that the memtable will not be discarded as long as the data is used, or whether the data
        /// should be copied on heap for off-heap allocators.
        @VisibleForTesting
        final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> data;

        volatile RegularAndStaticColumns columns;

        volatile EncodingStats stats;

        volatile boolean hasDeletionOrExpiringTs;
        volatile long maxDeletionOrExpiringTs = Long.MIN_VALUE;

        void recordMaxDeletionOrExpiringTimestamp(long ts)
        {
            if (!hasDeletionOrExpiringTs || ts > maxDeletionOrExpiringTs)
            {
                maxDeletionOrExpiringTsUpdater.lazySet(this, ts);
                if (!hasDeletionOrExpiringTs)
                    hasDeletionOrExpiringTs = true;
            }
        }

        @Unmetered  // total pool size should not be included in memtable's deep size
        private final MemtableAllocator allocator;

        private final CellDataBufferManager cellDataBufferManager;

        @Unmetered
        private final TrieMemtableMetricsView metrics;

        @Unmetered
        @Nullable
        private final TrieMemtable owner;

        private final TableMetadata metadata;

        /// Made for the first update built with a version of the table's metadata, and kept for the next.
        @Unmetered
        private volatile UpdateRemapping updateRemapping;

        private TriePartitionUpdater noIndexUpdater;
        private TriePartitionUpdaterLegacyIndex legacyIndexUpdater;

        MemtableShard(@Nullable TrieMemtable owner, TableMetadata metadata, TrieMemtableMetricsView metrics, OpOrder opOrder)
        {
            this(owner, metadata, AbstractAllocatorMemtable.MEMORY_POOL.newAllocator(metadata.toString()), metrics, opOrder);
        }

        @VisibleForTesting
        MemtableShard(TableMetadata metadata, MemtableAllocator allocator, TrieMemtableMetricsView metrics, OpOrder opOrder)
        {
            this(null, metadata, allocator, metrics, opOrder);
        }

        private MemtableShard(@Nullable TrieMemtable owner, TableMetadata metadata, MemtableAllocator allocator, TrieMemtableMetricsView metrics, OpOrder opOrder)
        {
            this.owner = owner;
            this.metadata = metadata;
            this.allocator = allocator;
            if (this.allocator instanceof NativeAllocator)
                this.cellDataBufferManager = new NativeBufferManager((NativeAllocator) allocator);
            else
                this.cellDataBufferManager = new SlabBufferManager((MemtableBufferAllocator) allocator,
                                                                   opOrder,
                                                                   BUFFER_TYPE.onHeapSizeWithoutData());

            this.data = InMemoryDeletionAwareTrie.longLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION, BUFFER_TYPE, opOrder,
                                                            new TrieSerializer(cellDataBufferManager, this));
            this.columns = RegularAndStaticColumns.NONE;
            this.stats = EncodingStats.NO_STATS;
            this.metrics = metrics;
        }

        private TriePartitionUpdater getAndConfigureUpdater(UpdateTransaction indexer)
        {
            if (indexer == UpdateTransaction.NO_OP)
            {
                if (noIndexUpdater == null)
                    noIndexUpdater = new TriePartitionUpdater(this, data);
                return noIndexUpdater;
            }
            else
            {
                if (legacyIndexUpdater == null)
                    legacyIndexUpdater = new TriePartitionUpdaterLegacyIndex(this, data, metadata);
                legacyIndexUpdater.setIndexContext(indexer);
                return legacyIndexUpdater;
            }
        }

        /// The update's trie with the column ids of this memtable. If the table has dropped columns, these are not the
        /// ids of the table's columns, and the columns of an update without deletions are renumbered as it is walked.
        private BasicDeletionAwareTrie<Object, TrieTombstoneMarker> asMergableTrie(PartitionUpdate update)
        {
            TableMetadata source = update.metadata();
            if (source != metadata && update instanceof TriePartitionUpdate)
            {
                UpdateRemapping last = updateRemapping;
                if (last == null || last.source != source)
                    updateRemapping = last = new UpdateRemapping(source, metadata);
                DeletionAwareTrie<Object, TrieTombstoneMarker> trie = ((TriePartitionUpdate) update).trie();
                if (last.remapping != null && (last.remapping.isIdentity() || !trie.hasDeletionBranchAtRoot()))
                    return last.remapping.apply(trie).prefixedBy(update.partitionKey());
            }
            return TriePartitionUpdate.asMergableTrie(update, metadata);
        }

        public long put(PartitionUpdate update, UpdateTransaction indexer, OpOrder.Group opGroup)
        {
            // An update that is not a TriePartitionUpdate is presented by a view that generates the trie's content
            // as the mutation walks it. The cells are keyed with the column ids of this memtable's metadata, which the
            // update may not have been built with; such an update is converted before taking the lock.
            BasicDeletionAwareTrie<Object, TrieTombstoneMarker> mergableTrie = asMergableTrie(update);

            boolean locked = writeLock.tryLock();
            if (locked)
            {
                metrics.uncontendedPuts.inc();
            }
            else
            {
                metrics.contendedPuts.inc();
                long lockStartTime = Clock.Global.nanoTime();
                writeLock.lock();
                metrics.contentionTime.addNano(Clock.Global.nanoTime() - lockStartTime);
            }

            TriePartitionUpdater updater = getAndConfigureUpdater(indexer);
            try
            {
                // Merge columns before applying the update, because a reader may otherwise miss a column.
                RegularAndStaticColumns mergedColumns = columns.mergeTo(update.columns());
                if (mergedColumns != columns)
                    columns = mergedColumns;

                // Pure live non-expiring updates skip write-epoch tracking. They add no deletions or expiring entries,
                // publish partition updates atomically via FORCE_COPY_PARTITION_BOUNDARY, and cannot overwrite a
                // tombstone or expiring entry at or above a Step-2 candidate's minTimestampOfInterest without placing
                // a live entry at a higher timestamp that TrieDeletionCheckExecutor.checkCandidates detects and retries.
                boolean trackWriteEpoch = update.mayHaveDeletionOrExpiring();
                Throwable mergeFailure = null;
                if (trackWriteEpoch)
                    beginWriteEpoch();
                try
                {
                    this.cellDataBufferManager.opOrderGroup = opGroup;
                    int partitionsAdded = mergeUpdate(data,
                                                      allocator,
                                                      mergableTrie,
                                                      indexer,
                                                      opGroup,
                                                      updater,
                                                      trackWriteEpoch);
                    if (partitionsAdded > 0)
                        partitionCount += partitionsAdded;
                    // A failed merge leaves the trie unchanged, so the update's effects must not be applied.
                    updateLiveDataSize(updater.dataSize);
                    updateMinTimestamp(update.stats().minTimestamp);
                    updateCurrentOperations(update.operationCount());
                    EncodingStats mergedStats = stats.mergeWith(update.stats());
                    if (!mergedStats.equals(stats))
                        stats = mergedStats;
                }
                catch (Throwable t)
                {
                    mergeFailure = t;
                    throw t;
                }
                finally
                {
                    try
                    {
                        // A failed merge leaves the trie without any of the update's rows and deletions, so the indexes
                        // must not see it either.
                        if (mergeFailure == null)
                            indexer.commit();
                        else
                            abortIndexTransaction(indexer, mergeFailure);
                    }
                    finally
                    {
                        // Mark shard write quiescent (even epoch) only after trie mutation and partition epoch complete,
                        // whether or not they completed normally.
                        if (trackWriteEpoch)
                            endWriteEpoch();
                        this.cellDataBufferManager.opOrderGroup = null;
                    }
                }
            }
            finally
            {
                writeLock.unlock();
            }
            return updater.colUpdateTimeDelta;
        }

        private void beginWriteEpoch()
        {
            if (owner != null && !owner.hasDeletionOrExpiringWrites)
                owner.hasDeletionOrExpiringWrites = true;
            // Mark shard write in-flight (odd epoch) before mutating or publishing any trie data.
            writeEpochUpdater.lazySet(this, writeEpoch + 1L);
            VarHandle.storeStoreFence();
        }

        private void endWriteEpoch()
        {
            writeEpochUpdater.lazySet(this, writeEpoch + 1L);
        }

        long writeEpoch()
        {
            return writeEpoch;
        }

        public boolean isClean()
        {
            return data.isEmpty();
        }

        private void updateMinTimestamp(long timestamp)
        {
            if (timestamp < minTimestamp)
                minTimestamp = timestamp;
        }

        void updateLiveDataSize(long size)
        {
            liveDataSizeUpdater.lazySet(this, liveDataSize + size);
        }

        private void updateCurrentOperations(long op)
        {
            currentOperationsUpdater.lazySet(this, currentOperations + op);
        }

        public int partitionCount()
        {
            return partitionCount;
        }

        long liveDataSize()
        {
            return liveDataSize;
        }

        long currentOperations()
        {
            return currentOperations;
        }

        private DecoratedKey firstPartitionKey(Direction direction)
        {
            // Note: there is no need to skip tails here as this will only be run until we find the first partition.
            Iterator<Map.Entry<ByteComparable.Preencoded, PartitionData>> iter = data.filteredEntryIterator(direction, PartitionData.class);
            if (!iter.hasNext())
                return null;

            Map.Entry<ByteComparable.Preencoded, PartitionData> entry = iter.next();
            return getPartitionKeyFromPath(metadata, entry.getKey());
        }

        public DecoratedKey minPartitionKey()
        {
            return firstPartitionKey(Direction.FORWARD);
        }

        public DecoratedKey maxPartitionKey()
        {
            return firstPartitionKey(Direction.REVERSE);
        }
    }

    /// Merge an update into the given data trie using the given helpers. Extracted to separate method for testing.
    static int mergeUpdate(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> dataTrie,
                           MemtableAllocator allocator,
                           BasicDeletionAwareTrie<Object, TrieTombstoneMarker> updateTrie,
                           UpdateTransaction indexer,
                           OpOrder.Group opGroup,
                           TriePartitionUpdater updater)
    {
        return mergeUpdate(dataTrie, allocator, updateTrie, indexer, opGroup, updater, true);
    }

    static int mergeUpdate(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> dataTrie,
                           MemtableAllocator allocator,
                           BasicDeletionAwareTrie<Object, TrieTombstoneMarker> updateTrie,
                           UpdateTransaction indexer,
                           OpOrder.Group opGroup,
                           TriePartitionUpdater updater,
                           boolean trackWriteEpoch)
    {
        indexer.start();
        // Add the initial trie size on the first operation. This technically isn't correct (other shards
        // do take their memory share even if they are empty) but doing it during construction may cause
        // the allocator to block while we are trying to flush a memtable and become a deadlock.
        long onHeap = dataTrie.isEmpty() ? 0 : dataTrie.usedSizeOnHeap();
        long offHeap = dataTrie.isEmpty() ? 0 : dataTrie.usedSizeOffHeap();
        try
        {
            updater.mergeUpdate(updateTrie, trackWriteEpoch);
        }
        catch (TrieSpaceExhaustedException e)
        {
            // This should never really happen as a flush would be triggered long before this limit is reached.
            throw new AssertionError(e);
        }
        finally
        {
            allocator.offHeap().adjust(dataTrie.usedSizeOffHeap() - offHeap, opGroup);
            allocator.onHeap().adjust((dataTrie.usedSizeOnHeap() - onHeap), opGroup);
        }
        return updater.partitionsAdded;
    }

    /// The partitions of `source`, a part of [#mergedSubtrie], for flush writers.
    public static CloseableIterator<TrieBackedPartition> partitionsForFlush(DeletionAwareTrie<Object, TrieTombstoneMarker> source, TableMetadata metadata)
    {
        return new PartitionIterator(source, metadata, metadata, false, metadata.droppedColumns.isEmpty());
    }

    /// Iterator over partitions of the given trie. Looks for partition markers and presents the branch of each
    /// partition marker as a [TrieBackedPartition].
    static class PartitionIterator extends TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TrieBackedPartition>
                                   implements CloseableIterator<TrieBackedPartition>
    {
        final TableMetadata metadata;
        final TableMetadata droppedColumnsSource;
        final boolean copyToHeap;
        final boolean materializeRows;

        PartitionIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> source, TableMetadata metadata, TableMetadata droppedColumnsSource, boolean copyToHeap, boolean materializeRows)
        {
            super(source, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY);
            this.metadata = metadata;
            this.droppedColumnsSource = droppedColumnsSource;
            this.copyToHeap = copyToHeap;
            this.materializeRows = materializeRows;
        }

        @Override
        protected TrieBackedPartition mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
        {
            PartitionData pd = (PartitionData) content;
            DecoratedKey key = getPartitionKeyFromPath(metadata,
                                                       ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                 bytes, 0, byteLength));
            return TrieBackedPartition.create(key,
                                              pd.columns(),
                                              pd.stats(),
                                              pd.rowCountIncludingStatic(),
                                              pd.tombstoneCount(),
                                              tailTrie,
                                              metadata,
                                              droppedColumnsSource,
                                              copyToHeap,
                                              materializeRows);
        }
    }

    /// The implementation of [UnfilteredPartitionIterator] used to walk partition ranges.
    static class MemtableUnfilteredPartitionIterator
    extends AbstractUnfilteredPartitionIterator
    implements Memtable.MemtableUnfilteredPartitionIterator
    {
        private final TableMetadata metadata;
        private final Iterator<TrieBackedPartition> iter;
        private final ColumnFilter columnFilter;
        private final DataRange dataRange;
        private final long minLocalDeletionTime;

        public MemtableUnfilteredPartitionIterator(TableMetadata metadata,
                                                   TableMetadata droppedColumnsSource,
                                                   boolean copyToHeap,
                                                   DeletionAwareTrie<Object, TrieTombstoneMarker> source,
                                                   ColumnFilter columnFilter,
                                                   DataRange dataRange,
                                                   long minLocalDeletionTime)
        {
            this.iter = new PartitionIterator(source, metadata, droppedColumnsSource, copyToHeap, false);
            this.metadata = droppedColumnsSource;
            this.columnFilter = columnFilter;
            this.dataRange = dataRange;
            this.minLocalDeletionTime = minLocalDeletionTime;
        }

        public long getMinLocalDeletionTime()
        {
            return minLocalDeletionTime;
        }

        public TableMetadata metadata()
        {
            return metadata;
        }

        public boolean hasNext()
        {
            return iter.hasNext();
        }

        public UnfilteredRowIterator next()
        {
            Partition partition = iter.next();
            DecoratedKey key = partition.partitionKey();
            ClusteringIndexFilter filter = dataRange.clusteringIndexFilter(key);

            return filter.getUnfilteredRowIterator(columnFilter, partition);
        }
    }

    public static int getDefaultShardCount()
    {
        return defaultShardCount(AUTO_SHARDS_PER_PROCESSOR);
    }

    public static Factory factory(Map<String, String> optionsCopy)
    {
        String shardsString = optionsCopy.remove(SHARDS_OPTION);
        Integer shardCount = shardsString != null ? Integer.parseInt(shardsString) : null;
        return new TrieMemtableFactory(shardCount);
    }

    @Override
    @VisibleForTesting
    public long unusedReservedOnHeapMemory()
    {
        long size = 0;
        for (MemtableShard shard : shards)
        {
            size += shard.data.unusedReservedOnHeapMemory();
            size += shard.allocator.unusedReservedOnHeapMemory();
        }
        size += this.allocator.unusedReservedOnHeapMemory();
        return size;
    }

    /// Release all recycled content references, including the ones waiting in still incomplete recycling lists.
    /// This is a test method and can cause null pointer exceptions if used on a live trie.
    @VisibleForTesting
    void releaseReferencesUnsafe()
    {
        for (MemtableShard shard : shards)
            shard.data.releaseReferencesUnsafe();
    }

    public static class TrieMemtableConfig implements TrieMemtableConfigMXBean
    {
        @Override
        public void setDefaultShardCount(String shardCount)
        {
            AbstractShardedMemtable.SHARDED_MEMTABLE_CONFIG.setDefaultShardCount(shardCount);
        }

        @Override
        public String getDefaultShardCount()
        {
            return Integer.toString(TrieMemtable.getDefaultShardCount());
        }

        @Override
        public void setShardCount(String shardCount)
        {
            setDefaultShardCount(shardCount);
        }

        @Override
        public String getShardCount()
        {
            return getDefaultShardCount();
        }

        @Override
        public void setLockFairness(String fairness)
        {
            SHARD_LOCK_FAIRNESS = Boolean.parseBoolean(fairness);
            CassandraRelevantProperties.TRIE_MEMTABLE_SHARD_LOCK_FAIRNESS.setBoolean(SHARD_LOCK_FAIRNESS);
            logger.info("Requested setting shard lock fairness to {}; set to: {}", fairness, SHARD_LOCK_FAIRNESS);
        }

        @Override
        public String getLockFairness()
        {
            return "" + SHARD_LOCK_FAIRNESS;
        }
    }

    /// Trie serializer, used for mapping trie data cells to and from the various database objects.
    static class TrieSerializer implements ContentSerializer<Object>
    {
        final CellDataBufferManager manager;
        final MemtableShard owner;

        // Singletons mapped to special trie values (i.e. negative trie pointers)

        /// [TrieBackedRow#COMPLEX_COLUMN_MARKER]
        static final int COMPLEX_COLUMN_ID = 0;
        /// [LivenessInfo#EMPTY]
        static final int EMPTY_LIVENESS_ID = 1;
        /// [TrieTombstoneMarker.LevelMarker#ROW] on the left.
        static final int TOMBSTONE_ROW_MARKER_BEFORE_BRANCH = 2;
        /// [TrieTombstoneMarker.LevelMarker#ROW] on the right.
        static final int TOMBSTONE_ROW_MARKER_AFTER_BRANCH = 3;

        static final int CELL_SIZE = 32;

        // Offset values

        // Offsets 0 to 24 are cells where the length is given in the offset. Lengths above 16 mean cell has no TTL.

        /// Cell without TTL whose value does not fit and is stored externally.
        static final byte TYPE_CELL_EXTERNAL_VALUE_NO_TTL = 0x19;

        /// Cell whose value does not fit and is stored externally.
        static final byte TYPE_CELL_EXTERNAL_VALUE = 0x1A;

        /// Content is [LivenessInfo]
        static final byte TYPE_LIVENESS_INFO = 0x1B;
        /// Content is [TrieTombstoneMarker], to be presented _before_ branch
        static final byte TYPE_TOMBSTONE_MARKER_BEFORE_BRANCH = 0x1C;
        /// Content is [TrieTombstoneMarker], to be presented _after_ branch
        static final byte TYPE_TOMBSTONE_MARKER_AFTER_BRANCH = 0x1D;
        /// Content is [PartitionData]
        static final byte TYPE_PARTITION_DATA = 0x1E;
        // 0x1F for OFFSET_SPECIAL

        // Tombstone flags

        // Offsets of the fields of one side of a tombstone marker.
        static final int OFFSET_TIMESTAMP = 0x18;
        static final int OFFSET_LOCAL_DELETION_TIME = 0x14;
        static final int OFFSET_TOMBSTONE_KIND = 0x13;

        /// Offset to add to the above for the left side of a tombstone marker
        static final int OFFSET_TOMBSTONE_LEFT = -0x00;
        /// Offset to add to the above for the right side of a tombstone marker
        static final int OFFSET_TOMBSTONE_RIGHT = -0x10;

        /// Byte that stores whether the tombstone marker is also a row marker
        static final int OFFSET_TOMBSTONE_IS_ROW_MARKER = 0x00;

        // Liveness info is placed at the start of the cell, as cell data is (see TrieCellData).
        static final int OFFSET_LIVENESS_TIMESTAMP = TrieCellData.OFFSET_TIMESTAMP;
        static final int OFFSET_LIVENESS_LOCAL_DELETION_TIME = TrieCellData.OFFSET_LOCAL_DELETION_TIME;
        static final int OFFSET_LIVENESS_TTL = TrieCellData.OFFSET_TTL;
        static final int LIVENESS_INFO_SIZE = 16;

        @VisibleForTesting
        public TrieSerializer(CellDataBufferManager manager, MemtableShard owner)
        {
            this.manager = manager;
            this.owner = owner;
        }

        @Override
        public int idIfSpecial(Object content, boolean shouldPresentAfterBranch)
        {
            if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                assert !shouldPresentAfterBranch;
                return COMPLEX_COLUMN_ID;
            }
            if (content == LivenessInfo.EMPTY || content instanceof LivenessInfo && LivenessInfo.EMPTY.equals(content))
            {
                assert !shouldPresentAfterBranch;
                return EMPTY_LIVENESS_ID;
            }
            if (content == TrieTombstoneMarker.LevelMarker.ROW)
                return shouldPresentAfterBranch ? TOMBSTONE_ROW_MARKER_AFTER_BRANCH : TOMBSTONE_ROW_MARKER_BEFORE_BRANCH;

            // Everything else takes a trie cell.
            return -1;
        }

        @Override
        public Object special(int id)
        {
            switch (id)
            {
                case COMPLEX_COLUMN_ID:
                    return TrieBackedRow.COMPLEX_COLUMN_MARKER;
                case EMPTY_LIVENESS_ID:
                    return LivenessInfo.EMPTY;
                case TOMBSTONE_ROW_MARKER_BEFORE_BRANCH:
                case TOMBSTONE_ROW_MARKER_AFTER_BRANCH:
                    return TrieTombstoneMarker.LevelMarker.ROW;
                default:
                    throw new AssertionError("Unknown special ID " + id);
            }
        }

        @Override
        public boolean shouldPresentSpecialAfterBranch(int id)
        {
            return id == TOMBSTONE_ROW_MARKER_AFTER_BRANCH;
        }

        @Override
        public boolean shouldPreserveSpecialWithoutChildren(int id)
        {
            // All our specials are level markers that should not survive if the branch becomes empty.
            return false;
        }

        @Override
        public boolean shouldPreserveWithoutChildren(int offset)
        {
            // Row markers that fall under a deletion turn into x->x markers with level id. If there is no
            // substructure (e.g. a complex column deletion), these should disappear.
            return offset != TYPE_TOMBSTONE_MARKER_BEFORE_BRANCH && offset != TYPE_TOMBSTONE_MARKER_AFTER_BRANCH;
        }

        @Override
        public boolean shouldPreserveWithoutChildren(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
        {
            if (buffer.getByte(inBufferPos + OFFSET_TOMBSTONE_IS_ROW_MARKER) == 0)
                return true;
            if (buffer.getLong(inBufferPos + OFFSET_TOMBSTONE_LEFT + OFFSET_TIMESTAMP) !=
                buffer.getLong(inBufferPos + OFFSET_TOMBSTONE_RIGHT + OFFSET_TIMESTAMP))
                return true;
            if (buffer.getInt(inBufferPos + OFFSET_TOMBSTONE_LEFT + OFFSET_LOCAL_DELETION_TIME) !=
                buffer.getInt(inBufferPos + OFFSET_TOMBSTONE_RIGHT + OFFSET_LOCAL_DELETION_TIME))
                return true;
            if (buffer.getByte(inBufferPos + OFFSET_TOMBSTONE_LEFT + OFFSET_TOMBSTONE_KIND) !=
                buffer.getByte(inBufferPos + OFFSET_TOMBSTONE_RIGHT + OFFSET_TOMBSTONE_KIND))
                return true;
            return false;
        }

        @Override
        public int serialize(Object content, boolean shouldPresentAfterBranch, UnsafeBuffer buffer, int inBufferPos)
        throws TrieSpaceExhaustedException
        {
            assert !shouldPresentAfterBranch || content instanceof TrieTombstoneMarker;
            // most common first
            if (content instanceof CellData)
                return TrieCellData.serialize((CellData<?, ?>) content, buffer, inBufferPos, manager);
            else if (content instanceof LivenessInfo)
                return serializeLivenessInfo((LivenessInfo) content, buffer, inBufferPos);
            else if (content instanceof TrieTombstoneMarker)
                return serializeTombstoneMarker((TrieTombstoneMarker) content, shouldPresentAfterBranch, buffer, inBufferPos);
            else if (content instanceof PartitionData)
                return serializePartitionData((PartitionData) content, buffer, inBufferPos);
            else
                throw new AssertionError("Unknown trie content type: " + content);
        }

        private int serializeLivenessInfo(LivenessInfo livenessInfo, UnsafeBuffer buffer, int inBufferPos)
        {
            buffer.putLongOrdered(inBufferPos + OFFSET_LIVENESS_TIMESTAMP, livenessInfo.timestamp());
            buffer.putIntOrdered(inBufferPos + OFFSET_LIVENESS_LOCAL_DELETION_TIME, CellData.deletionTimeLongToUnsignedInteger(livenessInfo.localExpirationTime()));
            buffer.putIntOrdered(inBufferPos + OFFSET_LIVENESS_TTL, livenessInfo.ttl());
            return TYPE_LIVENESS_INFO;
        }

        private int serializeTombstoneMarker(TrieTombstoneMarker marker, boolean shouldPresentAfterBranch, UnsafeBuffer buffer, int inBufferPos)
        {
            assert marker.isBoundary();
            TrieTombstoneMarker.Covering left = marker.leftDeletion();
            TrieTombstoneMarker.Covering right = marker.rightDeletion();
            serializeTombstoneSide(buffer, inBufferPos + OFFSET_TOMBSTONE_LEFT, left);
            serializeTombstoneSide(buffer, inBufferPos + OFFSET_TOMBSTONE_RIGHT, right);
            buffer.putByte(inBufferPos + OFFSET_TOMBSTONE_IS_ROW_MARKER, (byte) (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? 1 : 0));
            return shouldPresentAfterBranch ? TYPE_TOMBSTONE_MARKER_AFTER_BRANCH : TYPE_TOMBSTONE_MARKER_BEFORE_BRANCH;
        }

        private void serializeTombstoneSide(UnsafeBuffer buffer, int inBufferPos, TrieTombstoneMarker.Covering markerSide)
        {
            if (markerSide != null)
            {
                buffer.putLongOrdered(inBufferPos + OFFSET_TIMESTAMP, markerSide.markedForDeleteAt());
                buffer.putIntOrdered(inBufferPos + OFFSET_LOCAL_DELETION_TIME, CellData.deletionTimeLongToUnsignedInteger(markerSide.localDeletionTime()));
                buffer.putByte(inBufferPos + OFFSET_TOMBSTONE_KIND, (byte) markerSide.deletionKind().ordinal());
            }
            else
            {
                buffer.putByte(inBufferPos + OFFSET_TOMBSTONE_KIND, (byte) -1);
            }
        }

        private int serializePartitionData(PartitionData partitionData, UnsafeBuffer buffer, int inBufferPos)
        {
            if (partitionData.buffer == null)
            {
                // We are creating a new partition. Link this buffer/inBufferPos with the argument, so that we can add
                // statistics as we descend into the partition. The allocated cell is zero-initialized, so writeEpoch
                // starts at 0 and is incremented by TriePartitionUpdater only for deletion or expiring updates.
                partitionData.buffer = buffer;
                partitionData.inBufferPos = inBufferPos;
            }
            else
            {
                // We are making a copy of another PartitionData object.
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_ROW_COUNT, partitionData.rowCountIncludingStatic());
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_TOMBSTONE_COUNT, partitionData.tombstoneCount());
                buffer.putLongOrdered(inBufferPos + PARTITIONDATA_OFFSET_MAX_DELETION_TS, partitionData.maxDeletionOrExpiringTimestamp());
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_DELETION_MARKER_COUNT, partitionData.totalDeletionBranchMarkers());
                buffer.putIntOrdered(inBufferPos + PARTITIONDATA_OFFSET_FLAGS, partitionData.deletionFlags());
                buffer.putLongOrdered(inBufferPos + PARTITIONDATA_OFFSET_WRITE_EPOCH, partitionData.writeEpoch());
            }
            return TYPE_PARTITION_DATA;
        }

        @Override
        public int updateInPlace(UnsafeBuffer buffer, int inBufferPos, int offsetBits, Object newContent) throws TrieSpaceExhaustedException
        {
            // We can always set in place, but we may need to release previously held buffer.
            if (releaseNeeded(offsetBits))
                release(buffer, inBufferPos, offsetBits);

            return serialize(newContent, shouldPresentAfterBranch(offsetBits), buffer, inBufferPos);
        }

        @Override
        public void releaseSpecial(int id)
        {
            // nothing to do, our specials are fixed
        }

        @Override
        public Object deserialize(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
        {
            switch (offsetBits)
            {
                case TYPE_CELL_EXTERNAL_VALUE_NO_TTL:
                    return new TrieCellData.ExternalNoTTL(buffer, inBufferPos, manager);
                case TYPE_CELL_EXTERNAL_VALUE:
                    return new TrieCellData.External(buffer, inBufferPos, manager);
                case TYPE_LIVENESS_INFO:
                    return deserializeLivenessInfo(buffer, inBufferPos);
                case TYPE_TOMBSTONE_MARKER_BEFORE_BRANCH:
                case TYPE_TOMBSTONE_MARKER_AFTER_BRANCH:
                    return deserializeTombstoneMarker(buffer, inBufferPos);
                case TYPE_PARTITION_DATA:
                    return new PartitionData(owner, buffer, inBufferPos);
                default:
                    return TrieCellData.embedded(buffer, inBufferPos, offsetBits);
            }
        }

        private LivenessInfo deserializeLivenessInfo(UnsafeBuffer buffer, int inBufferPos)
        {
            long timestamp = buffer.getLong(inBufferPos + OFFSET_LIVENESS_TIMESTAMP);
            long localExpirationTime = CellData.deletionTimeUnsignedIntegerToLong(buffer.getInt(inBufferPos + OFFSET_LIVENESS_LOCAL_DELETION_TIME));
            int ttl = buffer.getInt(inBufferPos + OFFSET_LIVENESS_TTL);
            return LivenessInfo.withExpirationTime(timestamp, ttl, localExpirationTime);
        }

        private TrieTombstoneMarker deserializeTombstoneMarker(UnsafeBuffer buffer, int inBufferPos)
        {
            TrieTombstoneMarker.Covering left = deserializeTombstoneSide(buffer, inBufferPos + OFFSET_TOMBSTONE_LEFT);
            TrieTombstoneMarker.Covering right = deserializeTombstoneSide (buffer, inBufferPos + OFFSET_TOMBSTONE_RIGHT);
            TrieTombstoneMarker.LevelMarker levelMarker = buffer.getByte(inBufferPos + OFFSET_TOMBSTONE_IS_ROW_MARKER) != 0
                                                                   ? TrieTombstoneMarker.LevelMarker.ROW
                                                                   : null;
            return TrieTombstoneMarker.make(left, right, levelMarker);
        }

        private TrieTombstoneMarker.Covering deserializeTombstoneSide(UnsafeBuffer buffer, int inBufferPos)
        {
            byte kind = buffer.getByte(inBufferPos + OFFSET_TOMBSTONE_KIND);
            if (kind < 0)
                return null;
            return TrieTombstoneMarker.covering(buffer.getLong(inBufferPos + OFFSET_TIMESTAMP),
                                                CellData.deletionTimeUnsignedIntegerToLong(buffer.getInt(inBufferPos + OFFSET_LOCAL_DELETION_TIME)),
                                                TrieTombstoneMarker.Kind.values()[kind]);
        }

        @Override
        public boolean shouldPresentAfterBranch(int offsetBits)
        {
            // only markers can be after branch
            return offsetBits == TYPE_TOMBSTONE_MARKER_AFTER_BRANCH;
        }

        @Override
        public boolean releaseNeeded(int offsetBits)
        {
            return manager.releaseNeeded() && (offsetBits == TYPE_CELL_EXTERNAL_VALUE || offsetBits == TYPE_CELL_EXTERNAL_VALUE_NO_TTL);
        }

        @Override
        public void release(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
        {
            TrieCellData.External.release(buffer, inBufferPos, offsetBits, manager);
        }

        @Override
        public int contentSize(int offsetBits)
        {
            if (offsetBits <= TYPE_CELL_EXTERNAL_VALUE)
                return TrieCellData.size(offsetBits);
            if (offsetBits == TYPE_LIVENESS_INFO)
                return LIVENESS_INFO_SIZE;
            return CELL_SIZE;
        }

        @Override
        public void completeMutation()
        {
            manager.completeMutation();
        }

        @Override
        public void abortMutation()
        {
            manager.abortMutation();
        }

        @Override
        public void stopRecycling()
        {
            manager.stopRecycling();
        }

        @Override
        public long usedSizeOnHeap()
        {
            return manager.onHeapSize();
        }

        @Override
        public long usedSizeOffHeap()
        {
            // managed separately in allocator
            return 0;
        }

        @Override
        public long unusedReservedOnHeapMemory()
        {
            return manager.unusedReservedOnHeapMemory();
        }

        @Override
        public void releaseReferencesUnsafe()
        {
            manager.releaseReferencesUnsafe();
        }

        @Override
        public String dumpSpecial(int id)
        {
            return "Payload: " + special(id).toString();
        }

        @Override
        public String dumpContent(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
        {
            // This method dumps the content of the cell using their most common interpretation. While the labels may be
            // incorrect for some types, the data is still presented.
            return String.format("Payload: length/type %02x timestamp %016x ldt %08x ttl %08x data %s",
                                 offsetBits,
                                 buffer.getLong(inBufferPos + TrieCellData.OFFSET_TIMESTAMP),
                                 buffer.getInt(inBufferPos + TrieCellData.OFFSET_LOCAL_DELETION_TIME),
                                 buffer.getInt(inBufferPos + TrieCellData.OFFSET_TTL),
                                 ByteBufferUtil.bytesToHex(buffer.byteBuffer()
                                                                 .duplicate()
                                                                 .position(inBufferPos + 16)
                                                                 .limit(inBufferPos + 32))
            );
        }
    }

    /// Buffer manager for cell data, used to store data that does not fit in its trie cell.
    @VisibleForTesting
    public static abstract class CellDataBufferManager implements TrieCellData.ExternalBufferHandler
    {
        OpOrder.Group opOrderGroup;

        /// On-heap size of any additional structures used to store the references to data
        abstract long onHeapSize();

        /// If true, the release method will be called when a value is no longer in use
        abstract boolean releaseNeeded();

        /// See [org.apache.cassandra.db.tries.MemoryManager#completeMutation]
        abstract void completeMutation();
        /// See [org.apache.cassandra.db.tries.MemoryManager#abortMutation]
        abstract void abortMutation();
        /// See [org.apache.cassandra.db.tries.MemoryManager#stopRecycling]
        abstract void stopRecycling();

        /// See [org.apache.cassandra.db.tries.MemoryManager#unusedReservedOnHeapMemory]
        @VisibleForTesting
        abstract long unusedReservedOnHeapMemory();

        /// See [org.apache.cassandra.db.tries.ContentManager#releaseReferencesUnsafe]
        @VisibleForTesting
        abstract void releaseReferencesUnsafe();
    }

    /// Buffer manager for cell data, used to store data that does not fit in its trie cell.
    ///
    /// This option stores data in ByteBuffers allocated by the given [MemtableBufferAllocator] and keeps a list of the
    /// ByteBuffers it returned in a long-lived [ContentManagerPojo].
    /// It has on-heap presence that is proportional to the number of large data values.
    static class SlabBufferManager extends CellDataBufferManager
    {
        final MemtableBufferAllocator allocator;
        final long bufferSizeOnHeap;
        final ContentManagerPojo<ByteBuffer> buffers;

        @VisibleForTesting
        public SlabBufferManager(MemtableBufferAllocator allocator, OpOrder opOrder, long bufferSizeOnHeap)
        {
            this.allocator = allocator;
            this.bufferSizeOnHeap = bufferSizeOnHeap;
            this.buffers = new ContentManagerPojo<>(Predicates.alwaysTrue(), InMemoryBaseTrie.ExpectedLifetime.LONG,
                                                    opOrder);
        }

        @Override
        public long store(ByteBuffer buffer, int length) throws TrieSpaceExhaustedException
        {
            ByteBuffer cloned = allocator.allocate(length, opOrderGroup);
            FastByteOperations.copy(buffer, buffer.position(), cloned, cloned.position(), length);
            return buffers.addContent(cloned, false);
        }

        @Override
        public ByteBuffer load(long handle, int length)
        {
            return buffers.getContent((int) handle);
        }

        @Override
        long onHeapSize()
        {
            return buffers.usedSizeOnHeap() + buffers.valuesCount() * bufferSizeOnHeap;
        }

        @Override
        public boolean releaseNeeded()
        {
            return true;
        }

        @Override
        public void release(long handle, int length)
        {
            buffers.releaseContent((int) handle);
        }

        @Override
        public void completeMutation()
        {
            buffers.completeMutation();
        }

        @Override
        public void abortMutation()
        {
            buffers.abortMutation();
        }

        @Override
        void stopRecycling()
        {
            buffers.stopRecycling();
        }

        @Override
        @VisibleForTesting
        long unusedReservedOnHeapMemory()
        {
            return buffers.unusedReservedOnHeapMemory();
        }

        @Override
        @VisibleForTesting
        void releaseReferencesUnsafe()
        {
            buffers.releaseReferencesUnsafe();
        }
    }

    /// Buffer manager for cell data, used to store data that does not fit in its trie cell.
    ///
    /// This option stores data in native memory using [NativeAllocator] and returns the memory address as handle.
    /// This storage method has no on-heap presence and is as efficient as it gets. Used when the memtable allocation
    /// type is `offheap_objects`.
    @VisibleForTesting
    public static class NativeBufferManager extends CellDataBufferManager
    {
        final NativeAllocator allocator;

        @VisibleForTesting
        public NativeBufferManager(NativeAllocator allocator)
        {
            this.allocator = allocator;
        }

        @Override
        public long store(ByteBuffer buffer, int length)
        {
            long address = allocator.allocate(length, opOrderGroup);
            MemoryUtil.setBytes(address, buffer);
            return address;
        }

        @Override
        public ByteBuffer load(long address, int length)
        {
            return MemoryUtil.getByteBuffer(address, length, ByteOrder.BIG_ENDIAN);
        }

        @Override
        public void copy(long address, int length, byte[] dst)
        {
            MemoryUtil.getBytes(address, dst, 0, length);
        }

        @Override
        long onHeapSize()
        {
            return 0;
        }

        @Override
        public boolean releaseNeeded()
        {
            return false;
        }

        @Override
        public void release(long handle, int length)
        {
            // Nothing to do as we can't release data in the allocator. Trie will remove its cells as needed.
        }

        @Override
        public void completeMutation()
        {
            // Nothing needed as we can't recycle allocator memory
        }

        @Override
        public void abortMutation()
        {
            // Nothing needed as we can't recycle allocator memory
        }

        @Override
        void stopRecycling()
        {
            // Nothing needed as we can't recycle allocator memory
        }

        @Override
        long unusedReservedOnHeapMemory()
        {
            return 0;
        }

        @Override
        void releaseReferencesUnsafe()
        {
            // no references held
        }
    }

    /// Trie dumper attaching paths and types to cells and a translation of the key for rows and partitions.
    static class Dumper extends TrieDumperWithPath.DeletionAware<Object, TrieTombstoneMarker>
    {
        final TableMetadata metadata;
        Columns columns;
        int rowKeyLength = 0;
        int partitionKeyLength = 0;

        Dumper(TableMetadata metadata)
        {
            this.metadata = metadata;
        }

        @Override
        public String contentToString(Object content)
        {
            if (content instanceof TrieCellData)
            {
                byte[] cellPath = Arrays.copyOfRange(keyBytes, rowKeyLength, keyPos);
                Cell<?> asCell = TrieBackedRow.cellFromCellData((TrieCellData) content, cellPath, cellPath.length, columns);
                return asCell.toString();
            }
            else if (content instanceof LivenessInfo)
            {
                rowKeyLength = keyPos;
                Clustering<?> clustering = metadata.comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                                            ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, keyBytes, partitionKeyLength, keyPos - partitionKeyLength),
                                                                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                columns = metadata.regularAndStaticColumns().columns(clustering == Clustering.STATIC_CLUSTERING);
                return content + " at " + clustering.toString(metadata);
            }
            else if (content instanceof PartitionData)
            {
                partitionKeyLength = keyPos;
                BufferDecoratedKey key = BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, keyBytes, 0, keyPos),
                                                                               TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                               metadata.partitioner);
                return content + " at " + metadata.partitionKeyType.getString(key.getKey());
            }

            return content.toString();
        }

        @Override
        public String deletionToString(TrieTombstoneMarker deletionMarker)
        {
            return deletionMarker.toString();
        }
    }
}
