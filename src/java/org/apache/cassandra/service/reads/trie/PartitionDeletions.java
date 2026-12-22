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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;

/// The deletion markers of a partition with their paths, in the order of a forward walk. Reads use this instead of the
/// deletion branch for partitions with few markers.
final class PartitionDeletions
{
    static final PartitionDeletions NONE = new PartitionDeletions(0);

    private byte[][] paths;
    private boolean[] onReturnPath;
    private TrieTombstoneMarker[] markers;
    private int size;
    private boolean hasCellDeletions;

    private PartitionDeletions(int capacity)
    {
        paths = new byte[capacity][];
        onReturnPath = new boolean[capacity];
        markers = new TrieTombstoneMarker[capacity];
    }

    /// Reads the deletions from a forward cursor and closes it.
    static PartitionDeletions read(RangeCursor<TrieTombstoneMarker> fresh)
    {
        PartitionDeletions deletions = NONE;
        try (RangeCursor<TrieTombstoneMarker> cursor = fresh)
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long position = cursor.getPositionAndAssertFresh();
            TrieTombstoneMarker marker = BasicCursor.content(cursor, position);
            if (marker == null)
                marker = cursor.advanceToContent(path);
            while (marker != null)
            {
                if (deletions == NONE)
                    deletions = new PartitionDeletions(4);
                deletions.add(path.getTrimmedPathBytes(), Cursor.isOnReturnPath(cursor.encodedPosition()), marker);
                marker = cursor.advanceToContent(path);
            }
        }
        return deletions;
    }

    /// Only the deletion of the whole partition.
    static PartitionDeletions ofPartition(TrieTombstoneMarker.Covering deletion)
    {
        PartitionDeletions deletions = new PartitionDeletions(2);
        deletions.add(new byte[0], false, deletion.asBoundary(Direction.FORWARD));
        deletions.add(new byte[0], true, deletion.asBoundary(Direction.REVERSE));
        return deletions;
    }

    /// The combined deletions of several sources of a partition.
    static PartitionDeletions merge(List<PartitionDeletions> sources)
    {
        PartitionDeletions only = NONE;
        int total = 0;
        for (int i = 0; i < sources.size(); i++)
        {
            PartitionDeletions source = sources.get(i);
            if (source.size == 0)
                continue;
            only = source;
            total += source.size;
        }
        if (total == only.size)
            return only;

        PartitionDeletions merged = new PartitionDeletions(total);
        int[] next = new int[sources.size()];
        List<TrieTombstoneMarker> states = new ArrayList<>(sources.size());
        while (true)
        {
            PartitionDeletions first = null;
            int firstIndex = 0;
            for (int i = 0; i < next.length; i++)
            {
                PartitionDeletions source = sources.get(i);
                if (next[i] < source.size && (first == null || compare(source, next[i], first, firstIndex) < 0))
                {
                    first = source;
                    firstIndex = next[i];
                }
            }
            if (first == null)
                return merged;

            for (int i = 0; i < next.length; i++)
            {
                PartitionDeletions source = sources.get(i);
                if (next[i] == source.size)
                    continue;
                TrieTombstoneMarker state = source.markers[next[i]];
                if (compare(source, next[i], first, firstIndex) == 0)
                    next[i]++;
                else
                    state = state.precedingState(Direction.FORWARD);
                if (state != null)
                    states.add(state);
            }
            TrieTombstoneMarker marker = TrieTombstoneMarker.merge(states);
            states.clear();
            if (marker != null && marker.isBoundary())
                merged.add(first.paths[firstIndex], first.onReturnPath[firstIndex], marker);
        }
    }

    private static int compare(PartitionDeletions a, int i, PartitionDeletions b, int j)
    {
        return comparePositions(a.paths[i], 0, a.paths[i].length, a.onReturnPath[i], b.paths[j], 0, b.paths[j].length, b.onReturnPath[j]);
    }

    /// Compares two positions in the order of a forward walk, in which a position on the return path follows all that is
    /// below it.
    private static int comparePositions(byte[] a, int aStart, int aEnd, boolean aOnReturnPath, byte[] b, int bStart, int bEnd, boolean bOnReturnPath)
    {
        int mismatch = Arrays.mismatch(a, aStart, aEnd, b, bStart, bEnd);
        if (mismatch < 0)
            return Boolean.compare(aOnReturnPath, bOnReturnPath);
        if (mismatch == aEnd - aStart)
            return aOnReturnPath ? 1 : -1;
        if (mismatch == bEnd - bStart)
            return bOnReturnPath ? -1 : 1;
        return Byte.compareUnsigned(a[aStart + mismatch], b[bStart + mismatch]);
    }

    private void add(byte[] path, boolean isOnReturnPath, TrieTombstoneMarker marker)
    {
        if (size == markers.length)
        {
            paths = Arrays.copyOf(paths, size * 2);
            onReturnPath = Arrays.copyOf(onReturnPath, size * 2);
            markers = Arrays.copyOf(markers, size * 2);
        }
        paths[size] = path;
        onReturnPath[size] = isOnReturnPath;
        markers[size++] = marker;
        hasCellDeletions |= isCellDeletion(marker);
    }

    static boolean isCellDeletion(TrieTombstoneMarker marker)
    {
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        return point != null && point.deletionKind() == TrieTombstoneMarker.Kind.CELL;
    }

    boolean hasCellDeletions()
    {
        return hasCellDeletions;
    }

    /// Drops the deletion of the cell whose path is what `key` has after `offset`, if there is one. To be used when
    /// another source has something newer for the cell, as compaction drops the deletion then.
    void dropCellDeletion(byte[] key, int offset)
    {
        int low = 0;
        int high = size - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            int comparison = comparePositions(paths[middle], 0, paths[middle].length, onReturnPath[middle], key, offset, key.length, false);
            if (comparison == 0)
            {
                if (markers[middle] != null && isCellDeletion(markers[middle]))
                    markers[middle] = null;
                return;
            }
            if (comparison < 0)
                low = middle + 1;
            else
                high = middle - 1;
        }
    }

    int size()
    {
        return size;
    }

    byte[] path(int i)
    {
        return paths[i];
    }

    boolean isOnReturnPath(int i)
    {
        return onReturnPath[i];
    }

    /// The marker, or null if it was the deletion of a cell that was dropped.
    @Nullable
    TrieTombstoneMarker marker(int i)
    {
        return markers[i];
    }

    /// The deletion of the whole partition, or null.
    @Nullable
    TrieTombstoneMarker.Covering partitionDeletion()
    {
        return size > 0 && paths[0].length == 0 && !onReturnPath[0] ? markers[0].applicableToPointForward() : null;
    }

    /// Gives the deletions that apply to a series of ascending paths.
    final class Walk
    {
        private int next;

        /// The marker at the given path, or if there is none, the deletion that covers it, or null.
        @Nullable
        TrieTombstoneMarker stateAt(byte[] path, int length)
        {
            while (next < size)
            {
                int comparison = comparePositions(paths[next], 0, paths[next].length, onReturnPath[next], path, 0, length, false);
                if (comparison == 0)
                    return markers[next];
                if (comparison > 0)
                    return markers[next].precedingState(Direction.FORWARD);
                next++;
            }
            return null;
        }
    }
}
