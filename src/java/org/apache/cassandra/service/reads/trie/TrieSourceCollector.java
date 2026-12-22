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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Collects and wraps [TrieMemtable], [TrieTableReader], and legacy partition/range sources for local trie reads.
final class TrieSourceCollector
{
    private TrieSourceCollector()
    {
    }

    static List<PartitionSource> collectPartitionSources(DecoratedKey key,
                                                         Slices slices,
                                                         ColumnFilter columnFilter,
                                                         @Nullable ReadCommand commandForIntersection,
                                                         ColumnFamilyStore.ViewFragment view,
                                                         TableMetadata currentMeta,
                                                         boolean zeroCopySlices,
                                                         boolean recordSourceIds)
    {
        List<PartitionSource> sources = new ArrayList<>();
        try
        {
            for (Memtable memtable : view.memtables)
            {
                PartitionSource ps;
                if (memtable instanceof TrieMemtable)
                {
                    TrieMemtable tm = (TrieMemtable) memtable;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> raw = tm.partitionTrie(key);
                    ps = raw == null ? null : wrapTrieMemtablePartition(tm, raw, currentMeta);
                }
                else
                {
                    UnfilteredRowIterator iter = memtable.rowIterator(key, slices, columnFilter, false, SSTableReadsListener.NOOP_LISTENER);
                    ps = fromConverted(LegacySourceToTrieAdapter.convertSinglePartition(iter, currentMeta), true, Long.MAX_VALUE);
                }
                if (ps != null)
                {
                    if (recordSourceIds)
                        ps.sourceId = memtable;
                    sources.add(ps);
                }
            }

            for (SSTableReader sstable : view.sstables)
            {
                PartitionSource ps;
                if (sstable instanceof TrieTableReader)
                {
                    TrieTableReader ttr = (TrieTableReader) sstable;
                    if (!ttr.mayContain(key))
                        continue;
                    if (commandForIntersection != null && !sstableIntersectsCommand(ttr, slices, commandForIntersection))
                        continue;
                    TrieTableReader.OpenedPartition opened = ttr.openPartitionForRead(key, currentMeta, zeroCopySlices);
                    ps = opened == null ? null : wrapTrieTablePartition(ttr, opened);
                }
                else
                {
                    if (commandForIntersection != null && !sstableIntersectsCommand(sstable, slices, commandForIntersection))
                        continue;
                    UnfilteredRowIterator iter = sstable.rowIterator(key, slices, columnFilter, false, SSTableReadsListener.NOOP_LISTENER);
                    ps = fromConverted(LegacySourceToTrieAdapter.convertSinglePartition(iter, currentMeta), false, sstable.getMaxTimestamp());
                }
                if (ps != null)
                {
                    if (recordSourceIds)
                        ps.sourceId = sstable.descriptor.id;
                    sources.add(ps);
                }
            }
            return sources;
        }
        catch (Throwable t)
        {
            closeSources(sources);
            throw t;
        }
    }

    static List<RangeSourceCursor> openRangeSourceCursors(PartitionRangeReadCommand command,
                                                          AbstractBounds<PartitionPosition> keyRange,
                                                          ColumnFamilyStore.ViewFragment view,
                                                          TableMetadata currentMeta)
    {
        List<RangeSourceCursor> cursors = new ArrayList<>();
        boolean isPaging = command.dataRange().isPaging();
        Slices requestedSlices = (isPaging || command.dataRange().isReversed())
                                 ? Slices.ALL
                                 : command.dataRange().clusteringIndexFilter(command.metadata().partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER)).getSlices(currentMeta);
        DataRange forwardRange = command.isReversed()
                                 ? new DataRange(keyRange, new ClusteringIndexSliceFilter(
                                     isPaging
                                     ? Slices.ALL
                                     : command.dataRange().clusteringIndexFilter(command.metadata().partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER)).getSlices(currentMeta),
                                     false))
                                 : command.dataRange();

        try
        {
            for (Memtable memtable : view.memtables)
            {
                if (memtable instanceof TrieMemtable)
                {
                    TrieMemtable tm = (TrieMemtable) memtable;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> sub = tm.mergedSubtrie(keyRange);
                    cursors.add(new TrieMemtableRangeCursor(tm, sub, currentMeta));
                }
                else
                {
                    UnfilteredPartitionIterator it = memtable.partitionIterator(command.columnFilter(), forwardRange, SSTableReadsListener.NOOP_LISTENER);
                    cursors.add(new LegacyRangeCursor(it, true, Long.MAX_VALUE, currentMeta));
                }
            }

            for (SSTableReader sstable : view.sstables)
            {
                if (sstable instanceof TrieTableReader)
                {
                    TrieTableReader ttr = (TrieTableReader) sstable;
                    if (!sstableIntersectsCommand(ttr, requestedSlices, command))
                        continue;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> sub = !command.isReversed()
                                                                         ? ttr.subtrieForKeyRangeForStreamingRead(keyRange, currentMeta)
                                                                         : ttr.subtrieForKeyRange(keyRange);
                    if (sub == null)
                        continue;
                    cursors.add(new TrieTableRangeCursor(ttr, sub, currentMeta));
                }
                else
                {
                    if (!sstableIntersectsCommand(sstable, requestedSlices, command))
                        continue;
                    UnfilteredPartitionIterator it = sstable.partitionIterator(command.columnFilter(), forwardRange, SSTableReadsListener.NOOP_LISTENER);
                    cursors.add(new LegacyRangeCursor(it, false, sstable.getMaxTimestamp(), currentMeta));
                }
            }
            return cursors;
        }
        catch (Throwable t)
        {
            for (int i = 0; i < cursors.size(); i++)
            {
                try
                {
                    cursors.get(i).close();
                }
                catch (Throwable suppressed)
                {
                    t.addSuppressed(suppressed);
                }
            }
            throw t;
        }
    }

    static boolean sstableIntersectsCommand(SSTableReader sstable, Slices slices, ReadCommand command)
    {
        if (sstable.getSSTableMetadata().hasPartitionLevelDeletions)
            return true;
        if (!command.columnFilter().fetchedColumns().statics.isEmpty() && !sstable.header.columns().statics.isEmpty())
            return true;
        return slices.intersects(sstable.getSSTableMetadata().coveredClustering);
    }

    @Nullable
    static PartitionSource fromConverted(@Nullable LegacySourceToTrieAdapter.ConvertedPartition conv,
                                         boolean fromMemtable,
                                         long maxTimestamp)
    {
        if (conv == null)
            return null;
        return new PartitionSource(conv.trie, null, fromMemtable, maxTimestamp, conv.hasDeletionOrExpiring,
                                   conv.maxDeletionOrExpiringTs, conv.estimatedDeletionBranchMarkers, conv.deletionFlags, null);
    }

    @Nullable
    static PartitionSource wrapTrieMemtablePartition(TrieMemtable tm,
                                                     DeletionAwareTrie<Object, TrieTombstoneMarker> rawTail,
                                                     TableMetadata currentMeta)
    {
        Object rootObj = rawTail.get(ByteComparable.EMPTY);
        TrieMemtable.PartitionData pd = rootObj instanceof TrieMemtable.PartitionData ? (TrieMemtable.PartitionData) rootObj : null;

        TableMetadata memMeta = tm.actualMetadata();
        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = rawTail;
        if (!memMeta.regularAndStaticColumns().equals(currentMeta.regularAndStaticColumns())
            || TrieSchemaNormalizer.mayHoldDroppedData(currentMeta, memMeta.regularAndStaticColumns(), tm.getMinTimestamp()))
        {
            int[] staticIdx = TrieSchemaNormalizer.staticColumnIndexesFor(memMeta, memMeta.regularAndStaticColumns().statics);
            int[] regularIdx = TrieSchemaNormalizer.regularColumnIndexesFor(memMeta, memMeta.regularAndStaticColumns().regulars);
            normalized = TrieSchemaNormalizer.normalizePartition(rawTail,
                                                                 memMeta.regularAndStaticColumns(),
                                                                 staticIdx,
                                                                 regularIdx,
                                                                 tm.getMinTimestamp(),
                                                                 currentMeta);
        }

        boolean hasDel = pd != null ? pd.hasMaxDeletionOrExpiringTimestamp() : tm.hasDeletionOrExpiringTimestamp();
        long maxDelTs = pd != null ? pd.maxDeletionOrExpiringTimestamp() : tm.maxDeletionOrExpiringTimestamp();
        int estMarkers = pd != null ? pd.totalDeletionBranchMarkers() : Integer.MAX_VALUE;
        int flags = pd != null ? pd.deletionFlags()
                               : (TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                                  | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                  | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION);

        return new PartitionSource(normalized, pd, true, Long.MAX_VALUE, hasDel, maxDelTs, estMarkers, flags, null);
    }

    static PartitionSource wrapTrieTablePartition(TrieTableReader ttr, TrieTableReader.OpenedPartition opened)
    {
        return wrapTrieTablePartition(ttr, opened.trie, opened.rootContent, opened);
    }

    static PartitionSource wrapTrieTablePartition(TrieTableReader ttr, DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedTail)
    {
        return wrapTrieTablePartition(ttr, normalizedTail, normalizedTail.get(ByteComparable.EMPTY), null);
    }

    private static PartitionSource wrapTrieTablePartition(TrieTableReader ttr,
                                                          DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedTail,
                                                          @Nullable Object rootObj,
                                                          @Nullable TrieTableReader.OpenedPartition opened)
    {
        TrieTablePartitionData tpd = rootObj instanceof TrieTablePartitionData ? (TrieTablePartitionData) rootObj : null;

        boolean hasDel = tpd != null ? tpd.hasMaxDeletionOrExpiringTimestamp() : ttr.hasMaxDeletionOrExpiringTimestamp();
        long maxDelTs = tpd != null ? tpd.maxDeletionOrExpiringTimestamp : ttr.maxDeletionOrExpiringTimestamp();
        int estMarkers = tpd != null ? tpd.totalDeletionBranchMarkers : Integer.MAX_VALUE;
        int flags = tpd != null
                    ? tpd.flags
                    : (hasDel
                       ? (TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                          | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                          | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS
                          | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION)
                       : 0);

        EncodingStats stats = opened != null ? opened.encodingStats : null;
        PartitionSource ps = new PartitionSource(normalizedTail, null, false, ttr.getMaxTimestamp(), hasDel, maxDelTs, estMarkers, flags, stats);
        ps.openedPartition = opened;
        return ps;
    }

    static void closeSources(@Nullable List<PartitionSource> sources)
    {
        if (sources == null)
            return;
        for (int i = 0; i < sources.size(); i++)
            sources.get(i).close();
    }

    /// Computes a tight lower bound of [EncodingStats] for streaming reads: if `singlePartitionSources` has a single
    /// identity-schema [TrieTableReader] source, returns its exact stats so raw payload pass-through applies directly.
    static EncodingStats streamingStatsLowerBound(ColumnFamilyStore.ViewFragment view,
                                                  @Nullable List<PartitionSource> singlePartitionSources)
    {
        if (singlePartitionSources != null && singlePartitionSources.size() == 1
            && singlePartitionSources.get(0).sstableEncodingStats != null)
        {
            return singlePartitionSources.get(0).sstableEncodingStats;
        }
        EncodingStats.Collector bounds = new EncodingStats.Collector();
        for (Memtable memtable : view.memtables)
        {
            long minTs = memtable.getMinTimestamp();
            if (minTs != Long.MAX_VALUE)
                bounds.updateTimestamp(minTs);
            long minLdt = memtable.getMinLocalDeletionTime();
            if (minLdt != Long.MAX_VALUE)
                bounds.updateLocalDeletionTime(minLdt);
        }
        for (SSTableReader sstable : view.sstables)
        {
            EncodingStats stats = sstable.header.stats();
            if (stats.minTimestamp != EncodingStats.NO_STATS.minTimestamp)
                bounds.updateTimestamp(stats.minTimestamp);
            if (stats.minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime)
                bounds.updateLocalDeletionTime(stats.minLocalDeletionTime);
            if (stats.minTTL != EncodingStats.NO_STATS.minTTL)
                bounds.updateTTL(stats.minTTL);
        }
        return bounds.get();
    }

    static final class PartitionSource
    {
        final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        final TrieMemtable.PartitionData memtablePartitionData;
        final boolean fromMemtable;
        final long maxTimestamp;
        final boolean hasDeletionOrExpiring;
        final long maxDeletionOrExpiringTs;
        final int estimatedDeletionBranchMarkers;
        final int deletionFlags;
        /// Non-null when this source is an un-normalized [TrieTableReader] whose raw cell payloads match `sstableEncodingStats`.
        @Nullable
        final EncodingStats sstableEncodingStats;
        @Nullable
        Object sourceId;
        @Nullable
        TrieTableReader.OpenedPartition openedPartition;

        PartitionSource(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable TrieMemtable.PartitionData memtablePartitionData,
                        boolean fromMemtable,
                        long maxTimestamp,
                        boolean hasDeletionOrExpiring,
                        long maxDeletionOrExpiringTs,
                        int estimatedDeletionBranchMarkers,
                        int deletionFlags,
                        @Nullable EncodingStats sstableEncodingStats)
        {
            this.trie = trie;
            this.memtablePartitionData = memtablePartitionData;
            this.fromMemtable = fromMemtable;
            this.maxTimestamp = maxTimestamp;
            this.hasDeletionOrExpiring = hasDeletionOrExpiring;
            this.maxDeletionOrExpiringTs = maxDeletionOrExpiringTs;
            this.estimatedDeletionBranchMarkers = estimatedDeletionBranchMarkers;
            this.deletionFlags = deletionFlags;
            this.sstableEncodingStats = sstableEncodingStats;
        }

        boolean currentHasDeletionOrExpiring()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.hasMaxDeletionOrExpiringTimestamp();
            return hasDeletionOrExpiring;
        }

        long currentMaxDeletionOrExpiringTs()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.maxDeletionOrExpiringTimestamp();
            return maxDeletionOrExpiringTs;
        }

        int currentDeletionFlags()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.deletionFlags();
            return deletionFlags;
        }

        @Nullable
        DeletionAwareCursor<Object, TrieTombstoneMarker> claimForwardCursor()
        {
            TrieTableReader.OpenedPartition op = this.openedPartition;
            if (op == null)
                return null;
            this.openedPartition = null;
            return op.claimForwardCursor();
        }

        @Nullable
        Cursor<ByteBuffer> claimRawForwardCursor()
        {
            TrieTableReader.OpenedPartition op = this.openedPartition;
            if (op == null)
                return null;
            this.openedPartition = null;
            return op.claimRawForwardCursor();
        }

        void close()
        {
            TrieTableReader.OpenedPartition op = this.openedPartition;
            if (op != null)
            {
                this.openedPartition = null;
                op.close();
            }
        }
    }

    interface RangeSourceCursor extends AutoCloseable
    {
        boolean advanceToNext();

        DecoratedKey currentKey();

        @Nullable
        PartitionSource currentPartitionSource(TableMetadata targetMeta);

        @Override
        void close();
    }

    private static final class TriePartitionEntry
    {
        final DecoratedKey key;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie;

        TriePartitionEntry(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie)
        {
            this.key = key;
            this.tailTrie = tailTrie;
        }
    }

    private static final class TrieMemtableRangeCursor implements RangeSourceCursor
    {
        private final TrieMemtable memtable;
        private final TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TriePartitionEntry> iterator;
        private TriePartitionEntry current;

        TrieMemtableRangeCursor(TrieMemtable memtable,
                                DeletionAwareTrie<Object, TrieTombstoneMarker> subTrie,
                                TableMetadata currentMeta)
        {
            this.memtable = memtable;
            this.iterator = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(subTrie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
            {
                @Override
                protected TriePartitionEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                {
                    DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(bytes, byteLength)),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        currentMeta.partitioner);
                    return new TriePartitionEntry(dk, tailTrie);
                }
            };
        }

        @Override
        public boolean advanceToNext()
        {
            if (!iterator.hasNext())
            {
                current = null;
                return false;
            }
            current = iterator.next();
            return true;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return current.key;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            return wrapTrieMemtablePartition(memtable, current.tailTrie, targetMeta);
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static final class TrieTableRangeCursor implements RangeSourceCursor
    {
        private final TrieTableReader reader;
        private final TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TriePartitionEntry> iterator;
        private TriePartitionEntry current;

        TrieTableRangeCursor(TrieTableReader reader,
                             DeletionAwareTrie<Object, TrieTombstoneMarker> subTrie,
                             TableMetadata currentMeta)
        {
            this.reader = reader;
            this.iterator = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(subTrie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
            {
                @Override
                protected TriePartitionEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                {
                    DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(bytes, byteLength)),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        currentMeta.partitioner);
                    return new TriePartitionEntry(dk, tailTrie);
                }
            };
        }

        @Override
        public boolean advanceToNext()
        {
            if (!iterator.hasNext())
            {
                current = null;
                return false;
            }
            current = iterator.next();
            return true;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return current.key;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> norm = reader.normalizePartitionTrie(current.tailTrie, targetMeta);
            return wrapTrieTablePartition(reader, norm);
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static final class LegacyRangeCursor implements RangeSourceCursor
    {
        private final UnfilteredPartitionIterator iterator;
        private final boolean fromMemtable;
        private final long maxTimestamp;
        private final TableMetadata targetMeta;
        private DecoratedKey currentKey;
        private PartitionSource currentSource;

        LegacyRangeCursor(UnfilteredPartitionIterator iterator, boolean fromMemtable, long maxTimestamp, TableMetadata targetMeta)
        {
            this.iterator = iterator;
            this.fromMemtable = fromMemtable;
            this.maxTimestamp = maxTimestamp;
            this.targetMeta = targetMeta;
        }

        @Override
        public boolean advanceToNext()
        {
            while (iterator.hasNext())
            {
                UnfilteredRowIterator rowIter = iterator.next();
                DecoratedKey dk = rowIter.partitionKey();
                LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(rowIter, targetMeta);
                if (conv != null)
                {
                    currentKey = dk;
                    currentSource = fromConverted(conv, fromMemtable, maxTimestamp);
                    return true;
                }
            }
            currentKey = null;
            currentSource = null;
            return false;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return currentKey;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            return currentSource;
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }
}
