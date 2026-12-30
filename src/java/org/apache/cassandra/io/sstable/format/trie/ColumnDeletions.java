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
import java.util.BitSet;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Goes through the deletions of complex columns in the deletion branch of a memtable partition or a row, in the order of their
/// paths, for a writer that takes those of the rows with live content out of the branch and writes them with the columns.
final class ColumnDeletions implements AutoCloseable
{
    private final RangeTrie<TrieTombstoneMarker> branch;
    private final RangeCursor<TrieTombstoneMarker> cursor;
    private final TriePathReconstructor path = new TriePathReconstructor();
    /// The deletion the cursor is at, or null if there are no more.
    @Nullable
    private DeletionTime current;
    private int index = -1;
    /// The numbers of the deletions taken.
    private final BitSet taken = new BitSet();

    /// @param branch the deletion branch, with paths that start at the partition
    ColumnDeletions(RangeTrie<TrieTombstoneMarker> branch)
    {
        this.branch = branch;
        this.cursor = branch.cursor(Direction.FORWARD);
        skip();
    }

    boolean hasNext()
    {
        return current != null;
    }

    /// Compares the path of the next column with another.
    int compareTo(byte[] other, int length)
    {
        return Arrays.compareUnsigned(path.keyBytes, 0, path.keyPos, other, 0, length);
    }

    /// Whether the next column is below `prefix[0, length)`.
    boolean isBelow(byte[] prefix, int length)
    {
        return length < path.keyPos && Arrays.equals(path.keyBytes, 0, length, prefix, 0, length);
    }

    byte[] nextPath()
    {
        return Arrays.copyOf(path.keyBytes, path.keyPos);
    }

    /// Returns the next deletion, which is not left in the branch then, and moves on.
    DeletionTime take()
    {
        DeletionTime deletion = current;
        taken.set(index);
        skip();
        return deletion;
    }

    /// Moves on and leaves the next deletion in the branch.
    void skip()
    {
        index++;
        TrieTombstoneMarker marker;
        do
        {
            marker = cursor.advanceToContent(path);
        }
        while (marker != null && !isStartOfColumn(marker, cursor));
        current = marker != null ? marker.rightDeletion() : null;
    }

    private static boolean isStartOfColumn(TrieTombstoneMarker marker, RangeCursor<TrieTombstoneMarker> cursor)
    {
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        return !Cursor.isOnReturnPath(cursor.encodedPosition())
               && marker.pointDeletion() == null
               && right != null
               && right.deletionKind() == TrieTombstoneMarker.Kind.COLUMN;
    }

    /// The branch without the deletions that were taken, or null if nothing is left of it.
    ///
    /// @param metadata the table that the paths are of
    @Nullable
    RangeTrie<TrieTombstoneMarker> remaining(TableMetadata metadata)
    {
        if (taken.isEmpty())
            return branch;

        InMemoryRangeTrie<TrieTombstoneMarker> rebuilt = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator =
            rebuilt.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
        boolean isEmpty = true;
        List<byte[]> leftPaths = new ArrayList<>();
        List<TrieTombstoneMarker.Covering> left = new ArrayList<>();
        try (RangeCursor<TrieTombstoneMarker> all = branch.cursor(Direction.FORWARD))
        {
            TriePathReconstructor markerPath = new TriePathReconstructor();
            int column = 0;
            TrieTombstoneMarker marker = BasicCursor.content(all, all.getPositionAndAssertFresh());
            if (marker == null)
                marker = all.advanceToContent(markerPath);
            for (; marker != null; marker = all.advanceToContent(markerPath))
            {
                byte[] key = Arrays.copyOf(markerPath.keyBytes, markerPath.keyPos);
                if (TrieSchemaNormalizer.isColumnOrCellMarker(marker))
                {
                    assert marker.pointDeletion() == null : "Deletion of a cell outside of an sstable: " + marker;
                    if (isStartOfColumn(marker, all) && !taken.get(column++))
                    {
                        leftPaths.add(key);
                        left.add(marker.rightDeletion());
                    }
                    continue;
                }
                TrieTombstoneMarker other = TrieSchemaNormalizer.stripBareLevelMarker(marker);
                if (other == null)
                    continue;
                rebuilt.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, key),
                                     other,
                                     Cursor.isOnReturnPath(all.encodedPosition()),
                                     TrieBackedPartition.mergeTombstoneRanges());
                isEmpty = false;
            }
            for (int i = 0; i < left.size(); i++)
            {
                byte[] key = leftPaths.get(i);
                mutator.apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, key),
                                               TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                               left.get(i)));
                int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(key, key.length, metadata);
                TrieSchemaNormalizer.applyLevelMarkerBothSides(mutator, Arrays.copyOf(key, rowEnd), TrieTombstoneMarker.LevelMarker.ROW);
                isEmpty = false;
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("The deletions of a partition exceed the space of an in-memory trie", e);
        }
        return isEmpty ? null : rebuilt;
    }

    @Override
    public void close()
    {
        cursor.close();
    }
}
