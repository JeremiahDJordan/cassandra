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

package org.apache.cassandra.io.sstable.format.trie;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// Normalizes a partition's deletion-aware trie (or checks if normalization can be skipped) when a source's
/// write-time column numbering or dropped-column state differs from `targetMetadata`.
///
/// Fast path: when every source column has the identical index in `targetMetadata` and the source cannot hold data
/// older than or equal to any `droppedTime` in `targetMetadata`, the trie is returned unmodified (zero-copy).
///
/// Compatibility path: rebuilds the partition's live cells and deletion-branch markers (including `Kind.COLUMN`
/// and on-disk `Kind.CELL` markers) under `targetMetadata`'s column numbering while filtering out dropped columns
/// and any data at `timestamp <= droppedTime` for dropped-and-re-added columns.
public final class TrieSchemaNormalizer
{
    public static final int MISSING_COLUMN_INDEX = -1;

    private TrieSchemaNormalizer()
    {
    }

    public static int[] staticColumnIndexesFor(TableMetadata writeMetadata, Columns statics)
    {
        return columnIndexesForKind(writeMetadata.regularAndStaticColumns().statics, statics);
    }

    public static int[] regularColumnIndexesFor(TableMetadata writeMetadata, Columns regulars)
    {
        return columnIndexesForKind(writeMetadata.regularAndStaticColumns().regulars, regulars);
    }

    private static int[] columnIndexesForKind(Columns allOfKind, Columns subset)
    {
        Object2IntHashMap<ColumnIdentifier> ids = TrieBackedRow.columnIdsMap(allOfKind);
        int[] result = new int[subset.size()];
        int i = 0;
        for (ColumnMetadata col : subset)
        {
            int idx = ids.getValue(col.name);
            result[i++] = idx >= 0 ? idx : MISSING_COLUMN_INDEX;
        }
        return result;
    }

    public static boolean hasLocalIndexes(TableMetadata target,
                                          RegularAndStaticColumns sourceColumns,
                                          int[] staticIndexes,
                                          int[] regularIndexes)
    {
        return hasLocalIndexes(TrieBackedRow.columnIdsMap(target.regularAndStaticColumns().statics),
                               sourceColumns.statics,
                               staticIndexes)
               && hasLocalIndexes(TrieBackedRow.columnIdsMap(target.regularAndStaticColumns().regulars),
                                  sourceColumns.regulars,
                                  regularIndexes);
    }

    private static boolean hasLocalIndexes(Object2IntHashMap<ColumnIdentifier> targetIds, Columns sourceColumns, int[] indexes)
    {
        if (sourceColumns.size() != indexes.length)
            return false;
        int i = 0;
        for (ColumnMetadata col : sourceColumns)
        {
            int recorded = indexes[i++];
            if (recorded == MISSING_COLUMN_INDEX)
                continue; // historical dropped column absent from this sstable's trie
            if (targetIds.getValue(col.name) != recorded)
                return false;
        }
        return true;
    }

    public static boolean mayHoldDroppedData(TableMetadata target, RegularAndStaticColumns sourceColumns, long minTimestamp)
    {
        if (target.droppedColumns.isEmpty())
            return false;
        long latestDrop = Long.MIN_VALUE;
        for (ColumnMetadata col : sourceColumns)
        {
            DroppedColumn dc = target.droppedColumns.get(col.name.bytes);
            if (dc != null && dc.droppedTime > latestDrop)
                latestDrop = dc.droppedTime;
        }
        return latestDrop != Long.MIN_VALUE
               && (minTimestamp == EncodingStats.TIMESTAMP_EPOCH || minTimestamp <= latestDrop);
    }

    public static boolean needsNormalization(TableMetadata target,
                                             RegularAndStaticColumns sourceColumns,
                                             int[] staticIndexes,
                                             int[] regularIndexes,
                                             long minTimestamp)
    {
        return mayHoldDroppedData(target, sourceColumns, minTimestamp)
               || !hasLocalIndexes(target, sourceColumns, staticIndexes, regularIndexes);
    }

    /// Normalize a single partition trie (rooted at the partition key, i.e. `ByteComparable.EMPTY` holds the
    /// partition marker) to `target`'s column numbering and dropped-column rules.
    /// Returns `partitionTrie` directly if no normalization is needed.
    public static DeletionAwareTrie<Object, TrieTombstoneMarker> normalizePartition(
            DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
            RegularAndStaticColumns sourceColumns,
            int[] staticIndexes,
            int[] regularIndexes,
            long minTimestamp,
            TableMetadata target)
    {
        if (partitionTrie == null)
            return null;
        return remapping(target, sourceColumns, staticIndexes, regularIndexes, minTimestamp).apply(partitionTrie);
    }

    /// The remapping of the partitions of a source whose columns are `sourceColumns`, numbered as given by
    /// `staticIndexes` and `regularIndexes`, and whose data is no older than `minTimestamp`, to `target`.
    public static Remapping remapping(TableMetadata target,
                                      RegularAndStaticColumns sourceColumns,
                                      int[] staticIndexes,
                                      int[] regularIndexes,
                                      long minTimestamp)
    {
        if (!needsNormalization(target, sourceColumns, staticIndexes, regularIndexes, minTimestamp))
            return new Remapping(target, null, null, null, null);
        ColumnMapping staticMap = buildMapping(sourceColumns.statics, staticIndexes, target.regularAndStaticColumns().statics, target);
        ColumnMapping regularMap = buildMapping(sourceColumns.regulars, regularIndexes, target.regularAndStaticColumns().regulars, target);
        boolean unknownTimestamps = minTimestamp == EncodingStats.TIMESTAMP_EPOCH;
        ColumnBytes staticBytes = ColumnBytes.of(sourceColumns.statics, staticIndexes, staticMap, minTimestamp, unknownTimestamps);
        ColumnBytes regularBytes = ColumnBytes.of(sourceColumns.regulars, regularIndexes, regularMap, minTimestamp, unknownTimestamps);
        if (staticBytes == null || regularBytes == null)
            return new Remapping(target, staticMap, regularMap, null, null);
        return new Remapping(target, staticMap, regularMap, staticBytes, regularBytes);
    }

    /// How the partitions of a source are presented with the column numbering and dropped columns of a target table
    /// metadata, computed once for the source and the target.
    ///
    /// If the numbering of the source is that of the target and the source cannot hold data of dropped columns, the
    /// partitions are given as they are. If the columns keep their order and are numbered below 128, so that each is a
    /// single byte of the path and renumbering them keeps the order of the paths, the partitions are renumbered and
    /// filtered as they are walked (see [TrieSchemaRemappingCursor]), with only their deletions rebuilt in memory.
    /// Otherwise, each partition is rebuilt in memory.
    public static final class Remapping
    {
        final TableMetadata target;
        private final ColumnsByIndex targetColumns;
        @Nullable
        private final ColumnMapping staticMap;
        @Nullable
        private final ColumnMapping regularMap;
        @Nullable
        final ColumnBytes staticBytes;
        @Nullable
        final ColumnBytes regularBytes;

        private Remapping(TableMetadata target,
                          @Nullable ColumnMapping staticMap,
                          @Nullable ColumnMapping regularMap,
                          @Nullable ColumnBytes staticBytes,
                          @Nullable ColumnBytes regularBytes)
        {
            this.target = target;
            this.targetColumns = ColumnsByIndex.of(target.regularAndStaticColumns());
            this.staticMap = staticMap;
            this.regularMap = regularMap;
            this.staticBytes = staticBytes;
            this.regularBytes = regularBytes;
        }

        public TableMetadata target()
        {
            return target;
        }

        /// The columns by the index they have in the partitions that [#apply] gives.
        public ColumnsByIndex targetColumns()
        {
            return targetColumns;
        }

        /// Whether the partitions are given as they are.
        public boolean isIdentity()
        {
            return staticMap == null;
        }

        /// Whether the partitions are renumbered and filtered as they are walked.
        public boolean isLazy()
        {
            return staticBytes != null;
        }

        /// The partition with the numbering of the target. It can have [org.apache.cassandra.db.rows.PackedCells] if the given one
        /// has.
        public DeletionAwareTrie<Object, TrieTombstoneMarker> apply(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
        {
            if (isIdentity())
                return partitionTrie;
            if (isLazy())
                return new TrieSchemaRemappingCursor.RemappedTrie(partitionTrie, this);
            return materialize(partitionTrie, staticMap, regularMap, target);
        }

        /// The deletion branch of `partitionTrie` renumbered and filtered, or null if none is left.
        @Nullable
        InMemoryRangeTrie<TrieTombstoneMarker> remapDeletions(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
        {
            try
            {
                return TrieSchemaNormalizer.remapDeletions(partitionTrie, staticMap, regularMap, target);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new IllegalStateException("Partition deletions exceeded in-memory trie capacity during schema normalization", e);
            }
        }
    }

    /// The column numbering of a source as single path bytes: for each byte, the byte of the column in the target or
    /// -1 if the column is not presented, and the time the column was dropped at, or `Long.MIN_VALUE` if none of its
    /// data can be that old.
    static final class ColumnBytes
    {
        final int[] targetBySource;
        final long[] droppedTimeBySource;
        /// For each target byte `t`, the smallest source byte presented at `t` or after, 256 if none.
        final int[] ceilingSource;
        /// For each target byte `t`, the largest source byte presented at `t` or before, -1 if none; at index `t + 1`.
        final int[] floorSource;
        /// Whether rows or complex columns may lose all their content.
        final boolean mayRemove;

        private ColumnBytes(int[] targetBySource, long[] droppedTimeBySource, boolean mayRemove)
        {
            this.targetBySource = targetBySource;
            this.droppedTimeBySource = droppedTimeBySource;
            this.mayRemove = mayRemove;
            int[] sourceByTarget = new int[256];
            Arrays.fill(sourceByTarget, -1);
            for (int source = 0; source < 256; ++source)
            {
                if (targetBySource[source] >= 0)
                    sourceByTarget[targetBySource[source]] = source;
            }
            this.ceilingSource = new int[257];
            int next = 256;
            for (int t = 256; t >= 0; --t)
            {
                if (t < 256 && sourceByTarget[t] >= 0)
                    next = sourceByTarget[t];
                ceilingSource[t] = next;
            }
            this.floorSource = new int[257];
            int previous = -1;
            floorSource[0] = previous;
            for (int t = 0; t < 256; ++t)
            {
                if (sourceByTarget[t] >= 0)
                    previous = sourceByTarget[t];
                floorSource[t + 1] = previous;
            }
        }

        /// The bytes of `mapping`, or null if a column of the source or the target is not a single byte or the
        /// columns change order.
        @Nullable
        static ColumnBytes of(Columns sourceColumns, int[] sourceIndexes, ColumnMapping mapping, long minTimestamp, boolean unknownTimestamps)
        {
            boolean mayRemove = false;
            int i = 0;
            for (ColumnMetadata ignored : sourceColumns)
            {
                int source = sourceIndexes[i++];
                if (source == MISSING_COLUMN_INDEX)
                    continue;
                if (source >= 128)
                    return null;
                if (mapping.bySourceIndex.get(source) == null)
                    mayRemove = true;
            }
            int[] targetBySource = new int[256];
            long[] droppedTimeBySource = new long[256];
            Arrays.fill(targetBySource, -1);
            Arrays.fill(droppedTimeBySource, Long.MIN_VALUE);
            int lastTarget = -1;
            for (int source = 0; source < 128; ++source)
            {
                ColumnEntry entry = mapping.bySourceIndex.get(source);
                if (entry == null)
                    continue;
                if (entry.targetEncodedIndex.length != 1)
                    return null;
                int target = entry.targetEncodedIndex[0] & 0xFF;
                if (target <= lastTarget)
                    return null;
                lastTarget = target;
                targetBySource[source] = target;
                if (entry.droppedTime != Long.MIN_VALUE && (unknownTimestamps || minTimestamp <= entry.droppedTime))
                {
                    droppedTimeBySource[source] = entry.droppedTime;
                    mayRemove = true;
                }
            }
            return new ColumnBytes(targetBySource, droppedTimeBySource, mayRemove);
        }
    }

    private static DeletionAwareTrie<Object, TrieTombstoneMarker> materialize(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                                                              ColumnMapping staticMap,
                                                                              ColumnMapping regularMap,
                                                                              TableMetadata target)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> out = TrieBackedRow.newTrie();
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator =
            out.mutator((existing, ed, update, id) -> update != null ? update : existing,
                        (existing, update, onReturn) -> existing != null ? update.mergeWith(existing) : update,
                        false,
                        x -> false,
                        x -> false,
                        null);

        try
        {
            // 1. Copy partition root marker (finalized below if TrieTablePartitionData).
            Object rootContent = partitionTrie.get(ByteComparable.EMPTY);
            if (rootContent == null)
                rootContent = TrieBackedPartition.PARTITION_MARKER;
            out.putSingleton(ByteComparable.EMPTY, rootContent, (a, b) -> b);

            // 2. Rebuild the deletion branch.
            InMemoryRangeTrie<TrieTombstoneMarker> rebuiltDel = remapDeletions(partitionTrie, staticMap, regularMap, target);

            int delBranchMarkers = 0;
            int flags = 0;
            boolean hasMaxDelTs = false;
            long maxDelTs = Long.MIN_VALUE;
            if (rebuiltDel != null)
            {
                flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
                try (RangeCursor<TrieTombstoneMarker> rc = rebuiltDel.cursor(Direction.FORWARD))
                {
                    TriePathReconstructor rpath = new TriePathReconstructor();
                    long rpos = rc.getPositionAndAssertFresh();
                    while (true)
                    {
                        TrieTombstoneMarker m = BasicCursor.content(rc, rpos);
                        if (m != null)
                        {
                            if (m.isBoundary())
                                ++delBranchMarkers;
                            long ts = maxTimestampOf(m);
                            if (ts != Long.MIN_VALUE && (!hasMaxDelTs || ts > maxDelTs))
                            {
                                maxDelTs = ts;
                                hasMaxDelTs = true;
                                flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                            }
                            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(rpath.keyBytes, 0, rpath.keyPos);
                            if (isPartitionOrStatic(m, isStatic))
                                flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                        }
                        long next = rc.advanceMultiple(rpath);
                        if (Cursor.isExhausted(next))
                            break;
                        advancePath(rpath, rpos, next);
                        rpos = next;
                    }
                }
                mutator.delete(rebuiltDel);
            }

            // 3. Walk all live content entries (LivenessInfo, COMPLEX_COLUMN_MARKER, CellData) and remap/filter.
            int liveRows = 0;
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> c = partitionTrie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = c.getPositionAndAssertFresh();
                int currentRowEnd = -1;
                boolean currentRowIsStatic = false;
                LivenessInfo currentRowLiveness = null;
                byte[] currentRowPath = null;
                boolean currentRowEmitted = false;
                byte[] pendingRemappedComplexCol = null;
                byte[] pendingSourceComplexCol = null;
                boolean pendingComplexColEmitted = false;

                while (true)
                {
                    Object content = BasicCursor.content(c, pos);
                    if (content != null && !Cursor.isOnReturnPath(pos))
                    {
                        if (content instanceof LivenessInfo)
                        {
                            currentRowEnd = path.keyPos;
                            currentRowPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                            currentRowIsStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos);
                            currentRowLiveness = (LivenessInfo) content;
                            currentRowEmitted = false;
                            pendingRemappedComplexCol = null;
                            pendingSourceComplexCol = null;
                            pendingComplexColEmitted = false;
                            if (!currentRowLiveness.isEmpty())
                            {
                                out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, currentRowPath),
                                                 currentRowLiveness,
                                                 (a, b) -> b);
                                currentRowEmitted = true;
                                ++liveRows;
                                if (currentRowLiveness.isExpiring())
                                {
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                                    if (currentRowIsStatic)
                                        flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                                    if (!hasMaxDelTs || currentRowLiveness.timestamp() > maxDelTs)
                                    {
                                        maxDelTs = currentRowLiveness.timestamp();
                                        hasMaxDelTs = true;
                                        flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                                    }
                                }
                            }
                        }
                        else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
                        {
                            assert currentRowEnd >= 0;
                            ColumnMapping map = currentRowIsStatic ? staticMap : regularMap;
                            byte[] remappedPath = remapColumnPath(path.keyBytes, currentRowEnd, path.keyPos, map);
                            pendingSourceComplexCol = remappedPath != null ? Arrays.copyOf(path.keyBytes, path.keyPos) : null;
                            pendingRemappedComplexCol = remappedPath;
                            pendingComplexColEmitted = false;
                        }
                        else if (content instanceof PackedCells)
                        {
                            assert currentRowEnd >= 0;
                            ColumnMapping map = currentRowIsStatic ? staticMap : regularMap;
                            byte[] remappedPath = remapColumnPath(path.keyBytes, currentRowEnd, path.keyPos, map);
                            pendingSourceComplexCol = remappedPath != null ? Arrays.copyOf(path.keyBytes, path.keyPos) : null;
                            pendingRemappedComplexCol = remappedPath;
                            pendingComplexColEmitted = false;
                            PackedCells cells = ((PackedCells) content).deletedUpTo(dropTimeForPath(path.keyBytes, currentRowEnd, path.keyPos, map));
                            if (remappedPath != null && !cells.isEmpty())
                            {
                                if (!currentRowEmitted)
                                {
                                    out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, currentRowPath),
                                                     currentRowLiveness,
                                                     (a, b) -> b);
                                    currentRowEmitted = true;
                                    ++liveRows;
                                }
                                out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, remappedPath), cells, (a, b) -> b);
                                pendingComplexColEmitted = true;
                                long maxTimestamp = cells.maxDeletionOrExpiringTimestamp();
                                if (!cells.deletion().isLive())
                                    flags |= TrieTablePartitionData.PARTITION_FLAG_HAS_COLUMN_DELETIONS;
                                if (maxTimestamp != Long.MIN_VALUE)
                                {
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                                    if (currentRowIsStatic)
                                        flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                                    if (!hasMaxDelTs || maxTimestamp > maxDelTs)
                                    {
                                        maxDelTs = maxTimestamp;
                                        hasMaxDelTs = true;
                                        flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                                    }
                                }
                            }
                        }
                        else if (content instanceof CellData)
                        {
                            assert currentRowEnd >= 0;
                            ColumnMapping map = currentRowIsStatic ? staticMap : regularMap;
                            byte[] remappedPath = remapColumnPath(path.keyBytes, currentRowEnd, path.keyPos, map);
                            if (remappedPath != null)
                            {
                                CellData<?, ?> cell = (CellData<?, ?>) content;
                                long dropTime = dropTimeForPath(path.keyBytes, currentRowEnd, path.keyPos, map);
                                if (cell.timestamp() > dropTime)
                                {
                                    if (!currentRowEmitted)
                                    {
                                        out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, currentRowPath),
                                                         currentRowLiveness,
                                                         (a, b) -> b);
                                        currentRowEmitted = true;
                                        ++liveRows;
                                    }
                                    if (pendingSourceComplexCol != null && !pendingComplexColEmitted
                                        && isPrefix(pendingSourceComplexCol, path.keyBytes, path.keyPos))
                                    {
                                        out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pendingRemappedComplexCol),
                                                         TrieBackedRow.COMPLEX_COLUMN_MARKER,
                                                         (a, b) -> b);
                                        pendingComplexColEmitted = true;
                                    }
                                    out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, remappedPath),
                                                     cell,
                                                     (a, b) -> b);
                                    if (cell.isTombstone() || cell.isExpiring())
                                    {
                                        flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                                        if (currentRowIsStatic)
                                            flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                                        if (!hasMaxDelTs || cell.timestamp() > maxDelTs)
                                        {
                                            maxDelTs = cell.timestamp();
                                            hasMaxDelTs = true;
                                            flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    long next = c.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    advancePath(path, pos, next);
                    pos = next;
                }
            }

            if (rootContent instanceof TrieTablePartitionData)
            {
                TrieTablePartitionData orig = (TrieTablePartitionData) rootContent;
                out.putSingleton(ByteComparable.EMPTY,
                                 new TrieTablePartitionData(flags, liveRows, orig.tombstoneCount, delBranchMarkers, maxDelTs),
                                 (a, b) -> b);
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("Partition exceeded in-memory trie capacity during schema normalization", e);
        }

        return out;
    }

    /// Rebuilds the deletion branch of `partitionTrie`: preserves partition, range, and row deletions verbatim, and
    /// reapplies remapped column-level and cell-level deletions via the range-aware mutator so enclosing ranges and
    /// structural row/column level markers stay consistent even when column indexes reorder. Returns null if the
    /// partition has no deletions left.
    @Nullable
    private static InMemoryRangeTrie<TrieTombstoneMarker> remapDeletions(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                                                         ColumnMapping staticMap,
                                                                         ColumnMapping regularMap,
                                                                         TableMetadata target) throws TrieSpaceExhaustedException
    {
        InMemoryRangeTrie<TrieTombstoneMarker> rebuiltDel = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> delMutator =
            rebuiltDel.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
        boolean hasRebuiltDel = false;
        List<RemappedColumnDeletion> remappedColDeletions = new ArrayList<>();
        List<RemappedCellDeletion> remappedCellDeletions = new ArrayList<>();

        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = partitionTrie.cursor(Direction.FORWARD))
        {
            long rootPos = rootCursor.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> delCursor = DeletionAwareCursor.deletionBranchCursor(rootCursor, rootPos))
            {
                if (delCursor == null)
                    return null;
                TriePathReconstructor path = new TriePathReconstructor();
                long dpos = delCursor.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker marker = BasicCursor.content(delCursor, dpos);
                    if (marker != null)
                    {
                        boolean isReturn = Cursor.isOnReturnPath(dpos);
                        if (!isColumnOrCellMarker(marker))
                        {
                            // Partition, range, or row boundary. Drop bare ROW level markers that have no
                            // covering sides; surviving column/cell deletions below reconstruct ROW markers.
                            TrieTombstoneMarker kept = stripBareLevelMarker(marker);
                            if (kept != null)
                            {
                                ByteComparable key = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                               Arrays.copyOf(path.keyBytes, path.keyPos));
                                rebuiltDel.putSingleton(key, kept, isReturn, TrieBackedPartition.mergeTombstoneRanges());
                                hasRebuiltDel = true;
                            }
                        }
                        else if (!isReturn || (marker.pointDeletion() != null && marker.pointDeletion().deletionKind() == TrieTombstoneMarker.Kind.CELL))
                        {
                            collectRemappedColumnOrCellDeletion(path.keyBytes, path.keyPos, marker,
                                                                staticMap, regularMap, target,
                                                                remappedColDeletions, remappedCellDeletions);
                        }
                    }
                    long next = delCursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    advancePath(path, dpos, next);
                    dpos = next;
                }
            }
        }

        // Reapply surviving remapped column-level deletions and their parent ROW level markers.
        for (RemappedColumnDeletion cd : remappedColDeletions)
        {
            ByteComparable colKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cd.colPath);
            delMutator.apply(RangeTrie.branch(colKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, cd.covering));
            applyLevelMarkerBothSides(delMutator, cd.rowPath, TrieTombstoneMarker.LevelMarker.ROW);
            hasRebuiltDel = true;
        }

        // Reapply surviving remapped cell-level point deletions and their parent ROW/COLUMN level markers.
        for (RemappedCellDeletion pt : remappedCellDeletions)
        {
            ByteComparable cellKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pt.cellPath);
            delMutator.apply(RangeTrie.point(cellKey,
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             true,
                                             TrieTombstoneMarker.point(pt.covering, TrieTombstoneMarker.Kind.CELL)));
            applyLevelMarkerBothSides(delMutator, pt.rowPath, TrieTombstoneMarker.LevelMarker.ROW);
            if (pt.complexColPath != null)
                applyLevelMarkerBothSides(delMutator, pt.complexColPath, TrieTombstoneMarker.LevelMarker.COLUMN);
            hasRebuiltDel = true;
        }
        return hasRebuiltDel ? rebuiltDel : null;
    }

    public static void applyLevelMarkerBothSides(InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> delMutator,
                                                 byte[] path,
                                                 TrieTombstoneMarker.LevelMarker levelMarker) throws TrieSpaceExhaustedException
    {
        ByteComparable key = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path);
        delMutator.apply(RangeTrie.point(key, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, levelMarker));
        delMutator.apply(RangeTrie.point(key, TrieBackedPartition.BYTE_COMPARABLE_VERSION, true, levelMarker));
    }

    @Nullable
    static TrieTombstoneMarker stripBareLevelMarker(TrieTombstoneMarker marker)
    {
        if (marker instanceof TrieTombstoneMarker.LevelMarker)
            return null;
        if (marker.pointDeletion() == null && Objects.equals(marker.leftDeletion(), marker.rightDeletion()))
            return null;
        return marker;
    }

    private static boolean isPrefix(byte[] prefix, byte[] full, int fullLen)
    {
        if (prefix.length >= fullLen)
            return false;
        for (int i = 0; i < prefix.length; i++)
        {
            if (prefix[i] != full[i])
                return false;
        }
        return true;
    }

    private static void advancePath(TriePathReconstructor path, long prevPos, long nextPos)
    {
        if (Cursor.ascended(nextPos, prevPos))
        {
            int depth = Cursor.depth(nextPos);
            if (depth > 0)
            {
                path.resetPathLength(depth - 1);
                path.addPathByte(Cursor.incomingTransition(nextPos));
            }
            else
                path.resetPathLength(0);
        }
        else
        {
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
    }

    private static final class ColumnEntry
    {
        final byte[] targetEncodedIndex;
        final long droppedTime;

        ColumnEntry(int targetIndex, long droppedTime)
        {
            this.targetEncodedIndex = encodeColumnIndex(targetIndex);
            this.droppedTime = droppedTime;
        }
    }

    private static final class ColumnMapping
    {
        final Int2ObjectHashMap<ColumnEntry> bySourceIndex = new Int2ObjectHashMap<>();
    }

    private static ColumnMapping buildMapping(Columns sourceColumns, int[] sourceIndexes, Columns targetColumns, TableMetadata target)
    {
        Object2IntHashMap<ColumnIdentifier> targetIds = TrieBackedRow.columnIdsMap(targetColumns);
        ColumnMapping mapping = new ColumnMapping();
        int i = 0;
        for (ColumnMetadata col : sourceColumns)
        {
            int srcIdx = sourceIndexes[i++];
            if (srcIdx == MISSING_COLUMN_INDEX)
                continue;
            int dstIdx = targetIds.getValue(col.name);
            if (dstIdx >= 0)
            {
                DroppedColumn dc = target.droppedColumns.get(col.name.bytes);
                long droppedTime = dc != null ? dc.droppedTime : Long.MIN_VALUE;
                mapping.bySourceIndex.put(srcIdx, new ColumnEntry(dstIdx, droppedTime));
            }
        }
        return mapping;
    }

    private static byte[] encodeColumnIndex(int idx)
    {
        return ByteSourceInverse.readBytes(ByteSource.variableLengthUnsignedInteger(idx));
    }

    /// Reads the byte-comparable unsigned integer encoded by [ByteSource#variableLengthUnsignedInteger] starting at `colStart`.
    public static int decodeColumnIndexAndEnd(byte[] path, int colStart, int pathLen, int[] endPosOut)
    {
        if (colStart < pathLen)
        {
            int b0 = path[colStart] & 0xFF;
            if ((b0 & 0x80) == 0)
            {
                endPosOut[0] = colStart + 1;
                return b0;
            }
        }
        ByteSource.Peekable p = ByteSource.peekable(ByteSource.preencoded(path, colStart, pathLen - colStart));
        long v = ByteSourceInverse.getVariableLengthUnsignedInteger(p);
        int remaining = 0;
        while (p.next() != ByteSource.END_OF_STREAM)
            ++remaining;
        endPosOut[0] = pathLen - remaining;
        return (int) v;
    }

    @Nullable
    private static byte[] remapColumnPath(byte[] fullPath, int rowEnd, int pathLen, ColumnMapping map)
    {
        if (pathLen <= rowEnd)
            return null;
        int[] colEnd = new int[1];
        int srcIdx = decodeColumnIndexAndEnd(fullPath, rowEnd, pathLen, colEnd);
        ColumnEntry entry = map.bySourceIndex.get(srcIdx);
        if (entry == null)
            return null;
        int suffixLen = pathLen - colEnd[0];
        byte[] result = new byte[rowEnd + entry.targetEncodedIndex.length + suffixLen];
        System.arraycopy(fullPath, 0, result, 0, rowEnd);
        System.arraycopy(entry.targetEncodedIndex, 0, result, rowEnd, entry.targetEncodedIndex.length);
        if (suffixLen > 0)
            System.arraycopy(fullPath, colEnd[0], result, rowEnd + entry.targetEncodedIndex.length, suffixLen);
        return result;
    }

    private static long dropTimeForPath(byte[] fullPath, int rowEnd, int pathLen, ColumnMapping map)
    {
        int[] colEnd = new int[1];
        int srcIdx = decodeColumnIndexAndEnd(fullPath, rowEnd, pathLen, colEnd);
        ColumnEntry entry = map.bySourceIndex.get(srcIdx);
        return entry != null ? entry.droppedTime : Long.MAX_VALUE;
    }

    private static final class RemappedColumnDeletion
    {
        final byte[] rowPath;
        final byte[] colPath;
        final TrieTombstoneMarker.Covering covering;

        RemappedColumnDeletion(byte[] rowPath, byte[] colPath, TrieTombstoneMarker.Covering covering)
        {
            this.rowPath = rowPath;
            this.colPath = colPath;
            this.covering = covering;
        }
    }

    private static final class RemappedCellDeletion
    {
        final byte[] rowPath;
        @Nullable
        final byte[] complexColPath;
        final byte[] cellPath;
        final TrieTombstoneMarker.Covering covering;

        RemappedCellDeletion(byte[] rowPath,
                             @Nullable byte[] complexColPath,
                             byte[] cellPath,
                             TrieTombstoneMarker.Covering covering)
        {
            this.rowPath = rowPath;
            this.complexColPath = complexColPath;
            this.cellPath = cellPath;
            this.covering = covering;
        }
    }

    private static void collectRemappedColumnOrCellDeletion(byte[] pathBytes,
                                                            int pathLen,
                                                            TrieTombstoneMarker marker,
                                                            ColumnMapping staticMap,
                                                            ColumnMapping regularMap,
                                                            TableMetadata target,
                                                            List<RemappedColumnDeletion> colDeletionsOut,
                                                            List<RemappedCellDeletion> cellDeletionsOut)
    {
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(pathBytes, 0, pathLen);
        int rowEnd = isStatic ? 1 : findClusteringPrefixEnd(pathBytes, pathLen, target);
        if (rowEnd < 0 || rowEnd >= pathLen)
            return;

        ColumnMapping map = isStatic ? staticMap : regularMap;
        int[] srcColEnd = new int[1];
        int srcIdx = decodeColumnIndexAndEnd(pathBytes, rowEnd, pathLen, srcColEnd);
        ColumnEntry entry = map.bySourceIndex.get(srcIdx);
        if (entry == null)
            return;

        byte[] rowPath = Arrays.copyOf(pathBytes, rowEnd);
        int suffixLen = pathLen - srcColEnd[0];
        byte[] remappedColPath = new byte[rowEnd + entry.targetEncodedIndex.length];
        System.arraycopy(pathBytes, 0, remappedColPath, 0, rowEnd);
        System.arraycopy(entry.targetEncodedIndex, 0, remappedColPath, rowEnd, entry.targetEncodedIndex.length);

        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        if (right != null && right.deletionKind() == TrieTombstoneMarker.Kind.COLUMN
            && right.markedForDeleteAt() > entry.droppedTime
            && suffixLen == 0)
        {
            colDeletionsOut.add(new RemappedColumnDeletion(rowPath, remappedColPath, right));
        }

        TrieTombstoneMarker.Covering pt = marker.pointDeletion();
        if (pt != null && pt.deletionKind() == TrieTombstoneMarker.Kind.CELL
            && pt.markedForDeleteAt() > entry.droppedTime)
        {
            byte[] remappedCellPath;
            byte[] complexColPath;
            if (suffixLen > 0)
            {
                remappedCellPath = new byte[remappedColPath.length + suffixLen];
                System.arraycopy(remappedColPath, 0, remappedCellPath, 0, remappedColPath.length);
                System.arraycopy(pathBytes, srcColEnd[0], remappedCellPath, remappedColPath.length, suffixLen);
                complexColPath = remappedColPath;
            }
            else
            {
                remappedCellPath = remappedColPath;
                complexColPath = null;
            }
            cellDeletionsOut.add(new RemappedCellDeletion(rowPath, complexColPath, remappedCellPath, pt));
        }
    }

    public static int findClusteringPrefixEnd(byte[] pathBytes, int pathLen, TableMetadata target)
    {
        if (TrieBackedPartition.isStaticClusteringPath(pathBytes, 0, pathLen))
            return 1;
        int clusteringSize = target.comparator.size();
        if (clusteringSize == 0)
            return 1; // Clustering.EMPTY encodes as a single ClusteringPrefix.Kind.CLUSTERING byte
        ByteSource.Peekable p = ByteSource.peekable(ByteSource.preencoded(pathBytes, 0, pathLen));
        target.comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                       v -> p,
                                                       TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        int remaining = 0;
        while (p.next() != ByteSource.END_OF_STREAM)
            ++remaining;
        return pathLen - remaining;
    }

    static boolean isColumnOrCellMarker(TrieTombstoneMarker marker)
    {
        return marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN)
               || isColOrCell(marker.leftDeletion())
               || isColOrCell(marker.rightDeletion())
               || isColOrCell(marker.pointDeletion());
    }

    private static boolean isColOrCell(@Nullable TrieTombstoneMarker.Covering c)
    {
        return c != null && (c.deletionKind() == TrieTombstoneMarker.Kind.COLUMN || c.deletionKind() == TrieTombstoneMarker.Kind.CELL);
    }

    private static long maxTimestampOf(TrieTombstoneMarker marker)
    {
        long max = Long.MIN_VALUE;
        if (marker.leftDeletion() != null)
            max = Math.max(max, marker.leftDeletion().markedForDeleteAt());
        if (marker.rightDeletion() != null)
            max = Math.max(max, marker.rightDeletion().markedForDeleteAt());
        if (marker.pointDeletion() != null)
            max = Math.max(max, marker.pointDeletion().markedForDeleteAt());
        return max;
    }

    private static boolean isPartitionOrStatic(TrieTombstoneMarker marker, boolean isStatic)
    {
        if (isStatic)
            return true;
        return (marker.leftDeletion() != null && marker.leftDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
               || (marker.rightDeletion() != null && marker.rightDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
               || (marker.pointDeletion() != null && marker.pointDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION);
    }
}
