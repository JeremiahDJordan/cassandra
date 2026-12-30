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

import javax.annotation.Nullable;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// A cursor over the trie of a partition that presents it with the column numbering and dropped columns of a target
/// table metadata, for a [TrieSchemaNormalizer.Remapping] whose columns are single path bytes that keep their order.
///
/// The column byte of each path below a row is replaced by the target's, and columns the target does not present, cells
/// of dropped columns at or before the drop, and rows and complex columns left with no content are skipped as the
/// source is walked. A row is recognised by its [LivenessInfo]. Only the deletion branch of the partition is rebuilt in
/// memory.
final class TrieSchemaRemappingCursor implements DeletionAwareCursor<Object, TrieTombstoneMarker>
{
    private static final long TRANSITION_BITS = 0x1FFL << Cursor.TRANSITION_SHIFT;

    private final DeletionAwareCursor<Object, TrieTombstoneMarker> source;
    private final TrieSchemaNormalizer.Remapping remapping;
    /// The trie this cursor walks, which holds the rebuilt deletions; null for a tail below the partition root.
    @Nullable
    private final RemappedTrie partition;
    /// Whether this cursor is rooted at the partition, so that a row at depth 1 may be the static row.
    private final boolean atPartitionRoot;
    /// Whether this cursor is rooted at or below a column, whose cells are all it walks.
    private final boolean inColumn;

    /// The depth of the row the cursor is in, or -1.
    private int rowDepth;
    @Nullable
    private TrieSchemaNormalizer.ColumnBytes rowColumns;
    private long columnDroppedTime = Long.MIN_VALUE;
    private long position;

    private TrieSchemaRemappingCursor(DeletionAwareCursor<Object, TrieTombstoneMarker> source,
                                      TrieSchemaNormalizer.Remapping remapping,
                                      @Nullable RemappedTrie partition,
                                      boolean atPartitionRoot,
                                      boolean inColumn,
                                      int rowDepth,
                                      @Nullable TrieSchemaNormalizer.ColumnBytes rowColumns,
                                      long columnDroppedTime)
    {
        this.source = source;
        this.remapping = remapping;
        this.partition = partition;
        this.atPartitionRoot = atPartitionRoot;
        this.inColumn = inColumn;
        this.rowDepth = rowDepth;
        this.rowColumns = rowColumns;
        this.columnDroppedTime = columnDroppedTime;
        long root = source.encodedPosition();
        if (partition == null || partition.deletions() == null)
            root &= ~MAY_HAVE_DELETION_BRANCH_BIT;
        else
            root |= MAY_HAVE_DELETION_BRANCH_BIT;
        this.position = root;
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public Object content()
    {
        Object content = source.content();
        if (!(content instanceof PackedCells))
            return content;
        PackedCells remaining = ((PackedCells) content).deletedUpTo(columnDroppedTime);
        return remaining.count() == 0 && remaining.deletion().isLive() ? TrieBackedRow.COMPLEX_COLUMN_MARKER : remaining;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return source.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        return settle(source.advance());
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        if (!inColumn && rowDepth >= 0 && Cursor.depth(encodedSkipPosition) == rowDepth + 1)
            encodedSkipPosition = sourceSkipPosition(encodedSkipPosition);
        return settle(source.skipTo(encodedSkipPosition));
    }

    /// The position in the source of the first column at or after the target column of `encodedSkipPosition`.
    private long sourceSkipPosition(long encodedSkipPosition)
    {
        int depth = Cursor.depth(encodedSkipPosition);
        int transition = Cursor.incomingTransition(encodedSkipPosition);
        Direction direction = Cursor.direction(encodedSkipPosition);
        if (direction == Direction.FORWARD)
        {
            int source = rowColumns.ceilingSource[Math.max(0, Math.min(256, transition))];
            return source < 256 ? Cursor.encode(depth, source, direction)
                                : Cursor.positionForSkippingBranch(Cursor.encode(depth, 0xFF, direction));
        }
        int source = rowColumns.floorSource[Math.max(-1, Math.min(255, transition)) + 1];
        return source >= 0 ? Cursor.encode(depth, source, direction)
                           : Cursor.positionForSkippingBranch(Cursor.encode(depth, 0, direction));
    }

    /// Moves on from the source position `pos` until it is at a position this cursor presents.
    private long settle(long pos)
    {
        while (true)
        {
            if (Cursor.isExhausted(pos))
                return position = pos;
            int depth = Cursor.depth(pos);
            if (inColumn)
            {
                if (isDroppedCell(BasicCursor.content(source, pos)))
                {
                    pos = skipBranch(pos);
                    continue;
                }
                return position = pos;
            }
            if (rowDepth >= 0 && depth <= rowDepth)
                rowDepth = -1;
            if (rowDepth < 0)
            {
                Object content = BasicCursor.content(source, pos);
                if (content instanceof LivenessInfo && !Cursor.isOnReturnPath(pos))
                {
                    boolean isStatic = atPartitionRoot && depth == 1 && Cursor.incomingTransition(pos) == TrieBackedPartition.STATIC_CLUSTERING_BYTE;
                    TrieSchemaNormalizer.ColumnBytes columns = isStatic ? remapping.staticBytes : remapping.regularBytes;
                    if (((LivenessInfo) content).isEmpty() && columns.mayRemove && !rowHasContent(columns))
                    {
                        pos = skipBranch(pos);
                        continue;
                    }
                    rowDepth = depth;
                    rowColumns = columns;
                }
                return position = pos & ~MAY_HAVE_DELETION_BRANCH_BIT;
            }
            if (depth == rowDepth + 1)
            {
                int sourceByte = Cursor.incomingTransition(pos);
                int targetByte = rowColumns.targetBySource[sourceByte];
                if (targetByte < 0)
                {
                    pos = skipBranch(pos);
                    continue;
                }
                columnDroppedTime = rowColumns.droppedTimeBySource[sourceByte];
                if (columnDroppedTime != Long.MIN_VALUE)
                {
                    Object content = BasicCursor.content(source, pos);
                    if (isDroppedCell(content) || isEmptyColumn(content, columnDroppedTime) && !columnHasContent())
                    {
                        pos = skipBranch(pos);
                        continue;
                    }
                }
                return position = (pos & ~TRANSITION_BITS) | (Cursor.encode(0, targetByte, Cursor.direction(pos)) & TRANSITION_BITS);
            }
            if (isDroppedCell(BasicCursor.content(source, pos)))
            {
                pos = skipBranch(pos);
                continue;
            }
            return position = pos;
        }
    }

    private long skipBranch(long pos)
    {
        return source.skipTo(Cursor.positionForSkippingBranch(pos));
    }

    private boolean isDroppedCell(Object content)
    {
        return columnDroppedTime != Long.MIN_VALUE
               && content instanceof CellData
               && ((CellData<?, ?>) content).timestamp() <= columnDroppedTime;
    }

    /// Whether the node of a column with the given content has nothing itself that is newer than `droppedTime`.
    private static boolean isEmptyColumn(Object content, long droppedTime)
    {
        return content == TrieBackedRow.COMPLEX_COLUMN_MARKER
               || content instanceof PackedCells && ((PackedCells) content).deletedUpTo(droppedTime).isEmpty();
    }

    /// Whether the row the source is at has a cell or deletion of a column this cursor presents.
    private boolean rowHasContent(TrieSchemaNormalizer.ColumnBytes columns)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> row = source.tailCursor(Direction.FORWARD))
        {
            long droppedTime = Long.MIN_VALUE;
            long pos = row.advance();
            while (!Cursor.isExhausted(pos))
            {
                if (Cursor.depth(pos) == 1)
                {
                    int sourceByte = Cursor.incomingTransition(pos);
                    if (columns.targetBySource[sourceByte] < 0)
                    {
                        pos = row.skipTo(Cursor.positionForSkippingBranch(pos));
                        continue;
                    }
                    droppedTime = columns.droppedTimeBySource[sourceByte];
                }
                Object content = BasicCursor.content(row, pos);
                if (content instanceof CellData && ((CellData<?, ?>) content).timestamp() > droppedTime)
                    return true;
                if (content instanceof PackedCells && !isEmptyColumn(content, droppedTime))
                    return true;
                pos = row.advance();
            }
            return false;
        }
    }

    /// Whether the complex column the source is at has a cell newer than its drop.
    private boolean columnHasContent()
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> column = source.tailCursor(Direction.FORWARD))
        {
            long pos = column.advance();
            while (!Cursor.isExhausted(pos))
            {
                Object content = BasicCursor.content(column, pos);
                if (content instanceof CellData && ((CellData<?, ?>) content).timestamp() > columnDroppedTime)
                    return true;
                pos = column.advance();
            }
            return false;
        }
    }

    @Override
    public RangeCursor<TrieTombstoneMarker> deletionBranchCursor(Direction direction)
    {
        if (partition == null || Cursor.depth(position) != 0)
            return null;
        InMemoryRangeTrie<TrieTombstoneMarker> deletions = partition.deletions();
        return deletions != null ? deletions.cursor(direction) : null;
    }

    @Override
    public DeletionAwareCursor<Object, TrieTombstoneMarker> tailCursor(Direction direction)
    {
        DeletionAwareCursor<Object, TrieTombstoneMarker> tail = source.tailCursor(direction);
        try
        {
            int depth = Cursor.depth(position);
            if (inColumn || rowDepth >= 0 && depth > rowDepth)
                return new TrieSchemaRemappingCursor(tail, remapping, null, false, true, -1, null, columnDroppedTime);
            if (rowDepth >= 0)
                return new TrieSchemaRemappingCursor(tail, remapping, null, false, false, 0, rowColumns, Long.MIN_VALUE);
            boolean atRoot = depth == 0;
            return new TrieSchemaRemappingCursor(tail, remapping, atRoot ? partition : null, atRoot && atPartitionRoot, false, -1, null, Long.MIN_VALUE);
        }
        catch (Throwable t)
        {
            tail.close();
            throw t;
        }
    }

    @Override
    public void close()
    {
        source.close();
    }

    /// The trie of a partition as a [TrieSchemaRemappingCursor] or a [TrieSchemaRowRemappingCursor] presents it.
    static final class RemappedTrie implements DeletionAwareTrie<Object, TrieTombstoneMarker>
    {
        private final DeletionAwareTrie<Object, TrieTombstoneMarker> source;
        private final TrieSchemaNormalizer.Remapping remapping;
        private boolean deletionsBuilt;
        @Nullable
        private InMemoryRangeTrie<TrieTombstoneMarker> deletions;

        RemappedTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> source, TrieSchemaNormalizer.Remapping remapping)
        {
            this.source = source;
            this.remapping = remapping;
        }

        @Nullable
        synchronized InMemoryRangeTrie<TrieTombstoneMarker> deletions()
        {
            if (!deletionsBuilt)
            {
                deletions = remapping.remapDeletions(source);
                deletionsBuilt = true;
            }
            return deletions;
        }

        @Override
        public DeletionAwareCursor<Object, TrieTombstoneMarker> makeCursor(Direction direction)
        {
            DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = source.cursor(direction);
            try
            {
                return remapping.isSingleBytes() ? new TrieSchemaRemappingCursor(cursor, remapping, this, true, false, -1, null, Long.MIN_VALUE)
                                                 : new TrieSchemaRowRemappingCursor(cursor, remapping, deletions(), true);
            }
            catch (Throwable t)
            {
                cursor.close();
                throw t;
            }
        }
    }
}
