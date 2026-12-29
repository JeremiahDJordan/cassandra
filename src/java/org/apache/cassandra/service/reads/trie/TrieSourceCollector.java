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
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnpackedCellsTrie;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.LiveSummary;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Collects and wraps [TrieMemtable], [TrieTableReader], and legacy partition/range sources for local trie reads.
final class TrieSourceCollector
{
    private static final SSTableReadsListener READ_COUNTER = new SSTableReadsListener()
    {
        @Override
        public void onSSTablePartitionIndexAccessed(SSTableReader sstable)
        {
            sstable.incrementIndexReadCount();
        }

        @Override
        public void onSSTableSelected(SSTableReader sstable, SelectionReason reason)
        {
            sstable.incrementReadCount();
        }

        @Override
        public void onScanningStarted(SSTableReader sstable)
        {
            sstable.incrementReadCount();
        }
    };

    private TrieSourceCollector()
    {
    }

    /// Collects what the memtables and sstables have for a partition. For a command, sstables whose data is too old to
    /// change its result are left out, most of them without looking the partition up. If it reads rows by their clusterings,
    /// `requestedRows` is given.
    static List<PartitionSource> collectPartitionSources(DecoratedKey key,
                                                         Slices slices,
                                                         ColumnFilter columnFilter,
                                                         @Nullable ReadCommand commandForIntersection,
                                                         @Nullable RequestedRows requestedRows,
                                                         ColumnFamilyStore.ViewFragment view,
                                                         TableMetadata currentMeta,
                                                         boolean zeroCopySlices,
                                                         boolean recordSourceIds)
    {
        return collectPartitionSources(key, slices, columnFilter, commandForIntersection, requestedRows,
                                       view, currentMeta, zeroCopySlices, recordSourceIds, false);
    }

    static List<PartitionSource> collectPartitionSources(DecoratedKey key,
                                                         Slices slices,
                                                         ColumnFilter columnFilter,
                                                         @Nullable ReadCommand commandForIntersection,
                                                         @Nullable RequestedRows requestedRows,
                                                         ColumnFamilyStore.ViewFragment view,
                                                         TableMetadata currentMeta,
                                                         boolean zeroCopySlices,
                                                         boolean recordSourceIds,
                                                         boolean sstablesSorted)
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

            NewerSources newer = null;
            if (commandForIntersection != null)
            {
                newer = new NewerSources(sources, requestedRows);
                if (!sstablesSorted && view.sstables.size() > 1)
                    view.sstables.sort(SSTableReader.maxTimestampDescending);
            }
            for (SSTableReader sstable : view.sstables)
            {
                if (newer != null && newer.areKnownToShadow(sstable))
                    break;
                PartitionSource ps;
                if (sstable instanceof TrieTableReader)
                {
                    TrieTableReader ttr = (TrieTableReader) sstable;
                    if (!ttr.mayContain(key))
                        continue;
                    if (commandForIntersection != null && !sstableIntersectsCommand(ttr, slices, columnFilter))
                        continue;
                    if (newer != null && newer.shadow(ttr))
                        break;
                    TrieTableReader.OpenedPartition opened = ttr.openPartitionForRead(key, currentMeta, zeroCopySlices, READ_COUNTER);
                    try
                    {
                        ps = opened == null ? null : wrapTrieTablePartition(ttr, opened, currentMeta);
                    }
                    catch (Throwable t)
                    {
                        Throwables.close(t, opened);
                        throw t;
                    }
                }
                else
                {
                    if (commandForIntersection != null && !sstableIntersectsCommand(sstable, slices, columnFilter))
                        continue;
                    if (newer != null && newer.shadow(sstable))
                        break;
                    UnfilteredRowIterator iter = sstable.rowIterator(key, slices, columnFilter, false, READ_COUNTER);
                    ps = fromConverted(LegacySourceToTrieAdapter.convertSinglePartition(iter, currentMeta), false, sstable.getMaxTimestamp());
                }
                if (ps != null)
                {
                    if (recordSourceIds)
                        ps.sourceId = sstable.descriptor.id;
                    sources.add(ps);
                }
            }
            if (commandForIntersection != null)
                dropShadowedDeletions(sources);
            return sources;
        }
        catch (Throwable t)
        {
            Throwables.perform(t, () -> closeSources(sources));
            throwIfDamaged(key, view, t);
            throw t;
        }
    }

    /// Throws a [CorruptSSTableException] if a read of the partition `key` ended with `failure` because one of the
    /// sstables it reads is damaged.
    static void throwIfDamaged(DecoratedKey key, ColumnFamilyStore.ViewFragment view, Throwable failure)
    {
        if (!(failure instanceof RuntimeException || failure instanceof AssertionError)
            || failure instanceof RejectException
            || failure instanceof QueryCancelledException
            || failure instanceof AbortedOperationException)
        {
            return;
        }
        for (SSTableReader sstable : view.sstables)
        {
            CorruptSSTableException damage = sstable instanceof TrieTableReader ? ((TrieTableReader) sstable).findDamage(key, failure) : null;
            if (damage != null)
                throw damage;
        }
    }

    /// Finds out whether the sources collected so far are newer than all that older sstables can have for a command.
    private static final class NewerSources
    {
        private final List<PartitionSource> sources;
        @Nullable
        private final RequestedRows requestedRows;
        private int examined;
        private long partitionDeletion = Long.MIN_VALUE;

        NewerSources(List<PartitionSource> sources, @Nullable RequestedRows requestedRows)
        {
            this.sources = sources;
            this.requestedRows = requestedRows;
        }

        /// Whether nothing in the given sstable or in older ones matters.
        boolean shadow(SSTableReader sstable)
        {
            for (; examined < sources.size(); examined++)
                partitionDeletion = Math.max(partitionDeletion, sources.get(examined).partitionDeletionTimestamp());
            return partitionDeletion > sstable.getMaxTimestamp()
                   || (requestedRows != null && requestedRows.areNewerThan(sstable.getMaxTimestamp(), sources));
        }

        /// Like [#shadow], but only uses what was examined before.
        boolean areKnownToShadow(SSTableReader sstable)
        {
            return partitionDeletion > sstable.getMaxTimestamp()
                   || (requestedRows != null && requestedRows.areKnownToBeNewerThan(sstable.getMaxTimestamp()));
        }
    }

    /// Drops the deletions of the sources in which all of them are older than the one of the partition. Other replicas may
    /// have found out without reading these sources that they are not needed.
    private static void dropShadowedDeletions(List<PartitionSource> sources)
    {
        if (sources.size() < 2)
            return;
        long partitionDeletion = Long.MIN_VALUE;
        for (int i = 0; i < sources.size(); i++)
            partitionDeletion = Math.max(partitionDeletion, sources.get(i).partitionDeletionTimestamp());
        if (partitionDeletion == Long.MIN_VALUE)
            return;
        for (int i = 0; i < sources.size(); i++)
        {
            PartitionSource source = sources.get(i);
            if (source.currentHasDeletionOrExpiring() && source.currentMaxDeletionOrExpiringTs() < partitionDeletion)
                source.dropDeletions();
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
                    if (!sstableIntersectsCommand(ttr, requestedSlices, command.columnFilter()))
                        continue;
                    boolean zeroCopySlices = !command.isReversed() && !ttr.needsSchemaNormalization(currentMeta);
                    READ_COUNTER.onScanningStarted(ttr);
                    cursors.add(new TrieTableRangeCursor(ttr, ttr.partitions(keyRange, zeroCopySlices)));
                }
                else
                {
                    if (!sstableIntersectsCommand(sstable, requestedSlices, command.columnFilter()))
                        continue;
                    UnfilteredPartitionIterator it = sstable.partitionIterator(command.columnFilter(), forwardRange, READ_COUNTER);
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

    static boolean sstableIntersectsCommand(SSTableReader sstable, Slices slices, ColumnFilter columnFilter)
    {
        if (sstable.getSSTableMetadata().hasPartitionLevelDeletions)
            return true;
        if (!columnFilter.fetchedColumns().statics.isEmpty() && !sstable.header.columns().statics.isEmpty())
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

        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = tm.remapping(currentMeta).apply(rawTail);

        boolean hasDel = pd != null ? pd.hasMaxDeletionOrExpiringTimestamp() : tm.hasDeletionOrExpiringTimestamp();
        long maxDelTs = pd != null ? pd.maxDeletionOrExpiringTimestamp() : tm.maxDeletionOrExpiringTimestamp();
        int estMarkers = pd != null ? pd.totalDeletionBranchMarkers() : Integer.MAX_VALUE;
        int flags = pd != null ? pd.deletionFlags()
                               : (TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                                  | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                  | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION);

        return new PartitionSource(normalized, pd, true, Long.MAX_VALUE, hasDel, maxDelTs, estMarkers, flags, null);
    }

    static PartitionSource wrapTrieTablePartition(TrieTableReader ttr, TrieTableReader.OpenedPartition opened, TableMetadata currentMeta)
    {
        return wrapTrieTablePartition(ttr, opened.trie, opened.rootContent, opened, currentMeta);
    }

    private static PartitionSource wrapTrieTablePartition(TrieTableReader ttr,
                                                          DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedTail,
                                                          @Nullable Object rootObj,
                                                          @Nullable TrieTableReader.OpenedPartition opened,
                                                          TableMetadata currentMeta)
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

        // Reads find them in the deletion branch of the trie without packed cells.
        if (tpd != null && tpd.hasColumnDeletions())
            flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;

        EncodingStats stats = tpd != null && OnDiskDeletionAwareTrie.rootOfTail(normalizedTail) >= 0 ? tpd.encodingStats : null;
        PartitionSource ps = new PartitionSource(ttr.unpack(normalizedTail, currentMeta), null, false, ttr.getMaxTimestamp(), hasDel, maxDelTs, estMarkers, flags, stats);
        ps.openedPartition = opened;
        ps.hasColumnDeletions = tpd != null && tpd.hasColumnDeletions();
        ps.columns = ttr.remapping(currentMeta).targetColumns();
        ps.sstable = ttr;
        ps.liveSummary = tpd != null ? tpd.liveSummary : null;
        return ps;
    }

    static int countSSTables(List<PartitionSource> sources)
    {
        int count = 0;
        for (int i = 0; i < sources.size(); i++)
        {
            if (!sources.get(i).fromMemtable)
                count++;
        }
        return count;
    }

    static void closeSources(@Nullable List<PartitionSource> sources)
    {
        if (sources == null)
            return;
        Throwable failure = null;
        for (int i = 0; i < sources.size(); i++)
            failure = Throwables.perform(failure, sources.get(i)::close);
        Throwables.maybeFail(failure);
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
        /// The partition without [org.apache.cassandra.db.rows.PackedCells].
        final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        final TrieMemtable.PartitionData memtablePartitionData;
        final boolean fromMemtable;
        final long maxTimestamp;
        final boolean hasDeletionOrExpiring;
        final long maxDeletionOrExpiringTs;
        private final int estimatedDeletionBranchMarkers;
        final int deletionFlags;
        /// What the live content is encoded against if this source is a partition of a [TrieTableReader] as it is on disk.
        @Nullable
        final EncodingStats sstableEncodingStats;
        @Nullable
        Object sourceId;
        /// Remains open until this source is closed, even if its cursor is claimed.
        @Nullable
        TrieTableReader.OpenedPartition openedPartition;
        @Nullable
        TrieTableReader sstable;
        /// The columns of the partition if it is from an sstable.
        @Nullable
        ColumnsByIndex columns;
        private boolean hasColumnDeletions;
        private boolean deletionsDropped;
        /// Set if this source is a partition of [#sstable] that has a summary.
        @Nullable
        LiveSummary liveSummary;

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

        boolean mayHaveDeletionBranch()
        {
            // The flags of a partition in a memtable can change after its trie was taken.
            return fromMemtable || (deletionFlags & TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH) != 0;
        }

        /// The timestamp of the deletion of the whole partition, or `Long.MIN_VALUE`.
        long partitionDeletionTimestamp()
        {
            if (!fromMemtable && (deletionFlags & TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION) == 0)
                return Long.MIN_VALUE;
            TrieTombstoneMarker.Covering deletion = TrieTombstoneMarker.applicableDeletionAtRoot(trie);
            return deletion != null ? deletion.markedForDeleteAt() : Long.MIN_VALUE;
        }

        /// To be used when all the deletions of this source are older than that of the partition in another one.
        void dropDeletions()
        {
            deletionsDropped = true;
        }

        int estimatedDeletionBranchMarkers()
        {
            return deletionsDropped ? 0 : estimatedDeletionBranchMarkers;
        }

        /// Opens a forward cursor over the deletions in the given slices, or all if they are null. Returns null if the
        /// partition has none.
        @Nullable
        RangeCursor<TrieTombstoneMarker> openDeletions(@Nullable TrieSet slices)
        {
            if (deletionsDropped || !mayHaveDeletionBranch())
                return null;
            if (slices != null)
                return trie.deletionBranchAtRoot().intersect(slices).cursor(Direction.FORWARD);
            return openedPartition != null && !hasColumnDeletions ? openedPartition.deletions() : trie.deletionBranchAtRoot().cursor(Direction.FORWARD);
        }

        @Nullable
        DeletionAwareCursor<Object, TrieTombstoneMarker> claimForwardCursor()
        {
            DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = claimPackedForwardCursor();
            return cursor != null ? UnpackedCellsTrie.cursor(cursor, columns) : null;
        }

        /// Like [#claimForwardCursor], for a cursor that gives the [org.apache.cassandra.db.rows.PackedCells] of the partition.
        @Nullable
        private DeletionAwareCursor<Object, TrieTombstoneMarker> claimPackedForwardCursor()
        {
            return openedPartition != null ? openedPartition.claimForwardCursor() : null;
        }

        /// Opens a forward cursor over the partition, which can have [org.apache.cassandra.db.rows.PackedCells].
        DeletionAwareCursor<Object, TrieTombstoneMarker> openPackedForwardCursor()
        {
            DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = claimPackedForwardCursor();
            return cursor != null ? cursor : packedTrie().cursor(Direction.FORWARD);
        }

        /// The partition as it is on disk.
        DeletionAwareTrie<Object, TrieTombstoneMarker> packedTrie()
        {
            return UnpackedCellsTrie.packed(trie);
        }

        @Nullable
        OnDiskCursor<ByteBuffer> claimRawForwardCursor()
        {
            OnDiskCursor<ByteBuffer> claimed = openedPartition != null ? openedPartition.claimRawForwardCursor() : null;
            return claimed != null ? claimed : OnDiskDeletionAwareTrie.rawCursorOfTail(packedTrie(), TrieCellCodec.maxPayloadLength());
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
        private final TrieTablePartitions partitions;

        TrieTableRangeCursor(TrieTableReader reader, TrieTablePartitions partitions)
        {
            this.reader = reader;
            this.partitions = partitions;
        }

        @Override
        public boolean advanceToNext()
        {
            try
            {
                return partitions.advance();
            }
            catch (RuntimeException | AssertionError e)
            {
                throw reader.corrupt(e);
            }
        }

        @Override
        public DecoratedKey currentKey()
        {
            return partitions.key();
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            try
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> trie = partitions.trie();
                DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = reader.normalizePartitionTrie(trie, targetMeta);
                Object rootContent = normalized == trie ? partitions.partitionData() : normalized.get(ByteComparable.EMPTY);
                return wrapTrieTablePartition(reader, normalized, rootContent, null, targetMeta);
            }
            catch (CorruptSSTableException e)
            {
                throw reader.corrupt(e);
            }
        }

        @Override
        public void close()
        {
            partitions.close();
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
