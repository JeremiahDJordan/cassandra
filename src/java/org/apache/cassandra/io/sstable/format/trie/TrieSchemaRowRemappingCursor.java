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
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Like [TrieSchemaRemappingCursor], for a [TrieSchemaNormalizer.Remapping] whose columns take more than a byte or change their
/// order. Each row is rebuilt in memory when the cursor comes to it, and is then walked instead of that of the source.
final class TrieSchemaRowRemappingCursor implements DeletionAwareCursor<Object, TrieTombstoneMarker>
{
    private final DeletionAwareCursor<Object, TrieTombstoneMarker> source;
    private final TrieSchemaNormalizer.Remapping remapping;
    /// The deletions of the partition, or null if there are none or this is a tail below its root.
    @Nullable
    private final InMemoryRangeTrie<TrieTombstoneMarker> deletions;
    /// Whether this cursor is rooted at the partition, so that a row at depth 1 may be the static row.
    private final boolean atPartitionRoot;
    /// The row the cursor is in, which is at `rowPosition`, or null.
    @Nullable
    private DeletionAwareCursor<Object, TrieTombstoneMarker> row;
    private long rowPosition;
    private long position;

    TrieSchemaRowRemappingCursor(DeletionAwareCursor<Object, TrieTombstoneMarker> source,
                                 TrieSchemaNormalizer.Remapping remapping,
                                 @Nullable InMemoryRangeTrie<TrieTombstoneMarker> deletions,
                                 boolean atPartitionRoot)
    {
        this.source = source;
        this.remapping = remapping;
        this.deletions = deletions;
        this.atPartitionRoot = atPartitionRoot;
        long root = source.encodedPosition();
        this.position = deletions == null ? root & ~MAY_HAVE_DELETION_BRANCH_BIT : root | MAY_HAVE_DELETION_BRANCH_BIT;
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public Object content()
    {
        return row != null ? row.content() : source.content();
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return source.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        if (row == null)
            return settle(source.advance());
        return inRow(row.advance(), Cursor.positionForSkippingBranch(rowPosition));
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        if (row == null)
            return settle(source.skipTo(encodedSkipPosition));
        if (Cursor.depth(encodedSkipPosition) <= Cursor.depth(rowPosition))
            return leaveRow(encodedSkipPosition);
        return inRow(row.skipTo(encodedSkipPosition - Cursor.depthCorrectionValue(rowPosition)), Cursor.positionForSkippingBranch(rowPosition));
    }

    /// The position after a move in the row to `inRow`, or if that is after its end, the one at or after `next`.
    private long inRow(long inRow, long next)
    {
        return Cursor.isExhausted(inRow) ? leaveRow(next) : (position = inRow + Cursor.depthCorrectionValue(rowPosition));
    }

    private long leaveRow(long next)
    {
        row.close();
        row = null;
        return settle(source.skipTo(next));
    }

    /// Moves on from the source position `pos` until it is at a position this cursor presents.
    private long settle(long pos)
    {
        while (!Cursor.isExhausted(pos))
        {
            Object content = BasicCursor.content(source, pos);
            if (!(content instanceof LivenessInfo))
                return position = pos & ~MAY_HAVE_DELETION_BRANCH_BIT;
            boolean isStatic = atPartitionRoot && Cursor.depth(pos) == 1 && Cursor.incomingTransition(pos) == TrieBackedPartition.STATIC_CLUSTERING_BYTE;
            DeletionAwareTrie<Object, TrieTombstoneMarker> rebuilt;
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> sourceRow = source.tailCursor(Direction.FORWARD))
            {
                rebuilt = remapping.rebuildRow(sourceRow, isStatic);
            }
            if (rebuilt != null)
            {
                row = rebuilt.cursor(Cursor.direction(pos));
                rowPosition = pos;
                return position = pos & ~MAY_HAVE_DELETION_BRANCH_BIT;
            }
            pos = source.skipTo(Cursor.positionForSkippingBranch(pos));
        }
        return position = pos;
    }

    @Override
    public RangeCursor<TrieTombstoneMarker> deletionBranchCursor(Direction direction)
    {
        return deletions != null && Cursor.depth(position) == 0 ? deletions.cursor(direction) : null;
    }

    @Override
    public DeletionAwareCursor<Object, TrieTombstoneMarker> tailCursor(Direction direction)
    {
        if (row != null)
            return row.tailCursor(direction);
        DeletionAwareCursor<Object, TrieTombstoneMarker> tail = source.tailCursor(direction);
        try
        {
            boolean atRoot = Cursor.depth(position) == 0;
            return new TrieSchemaRowRemappingCursor(tail, remapping, atRoot ? deletions : null, atRoot && atPartitionRoot);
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
        if (row != null)
            row.close();
        source.close();
    }
}
