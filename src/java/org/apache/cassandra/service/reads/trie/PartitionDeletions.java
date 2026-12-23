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
import java.util.BitSet;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.Iterables;

import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.utils.Throwables;

/// The deletion markers of a partition with their paths, in the order of a forward walk. Reads use this for partitions
/// with few markers, and otherwise a [Walk] over the deletion branches.
final class PartitionDeletions
{
    static final PartitionDeletions NONE = new PartitionDeletions(0);

    private byte[][] paths;
    private boolean[] onReturnPath;
    private TrieTombstoneMarker[] markers;
    /// Which of the markers were dropped with [#dropCellDeletion], or null if none were.
    @Nullable
    private BitSet dropped;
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
                if (isCellDeletion(markers[middle]))
                {
                    if (dropped == null)
                        dropped = new BitSet();
                    dropped.set(middle);
                }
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
        return dropped != null && dropped.get(i) ? null : markers[i];
    }

    /// The deletion of the whole partition, or null.
    @Nullable
    TrieTombstoneMarker.Covering partitionDeletion()
    {
        return size > 0 && paths[0].length == 0 && !onReturnPath[0] ? markers[0].applicableToPointForward() : null;
    }

    Walk walk()
    {
        return new ListWalk();
    }

    /// Goes through the combined deletions that the given forward cursors have, and closes them. They are read as the walk
    /// goes on.
    static Walk walk(List<RangeCursor<TrieTombstoneMarker>> cursors)
    {
        try
        {
            return cursors.size() == 1 ? new CursorWalk(cursors.get(0)) : new MergedWalk(cursors);
        }
        catch (Throwable t)
        {
            Throwables.close(t, cursors);
            throw t;
        }
    }

    /// Gives the deletions that apply to a series of ascending paths.
    static abstract class Walk implements AutoCloseable
    {
        /// The marker at the given path, or if there is none, the deletion that covers it, or null.
        ///
        /// @param commonLength how much of the path is the same as in the previous call, or 0
        @Nullable
        abstract TrieTombstoneMarker stateAt(byte[] path, int length, int commonLength);

        @Override
        public void close()
        {
        }
    }

    /// A walk that compares the paths with the next marker, unless the part of the path that decided this before is the same.
    private static abstract class ComparingWalk extends Walk
    {
        /// The last state, which is that of all paths that have this much in common with the last one.
        @Nullable
        private TrieTombstoneMarker state;
        private int stateLength = Integer.MAX_VALUE;

        /// The next marker, or null if there are no more.
        @Nullable
        abstract TrieTombstoneMarker next();
        abstract byte[] nextPath();
        abstract int nextLength();
        abstract boolean isNextOnReturnPath();
        abstract void advance();

        boolean isSameAt(int commonLength)
        {
            return commonLength >= stateLength;
        }

        @Override
        TrieTombstoneMarker stateAt(byte[] path, int length, int commonLength)
        {
            if (isSameAt(commonLength))
                return state;
            while (next() != null)
            {
                int mismatch = Arrays.mismatch(nextPath(), 0, nextLength(), path, 0, length);
                boolean isNextPrefix = mismatch == nextLength() || mismatch < 0;
                if (mismatch < 0 && !isNextOnReturnPath())
                {
                    stateLength = Integer.MAX_VALUE;
                    return state = next();
                }
                // A position on the return path follows all that is below it.
                if (isNextPrefix ? isNextOnReturnPath()
                                 : mismatch == length || Byte.compareUnsigned(nextPath()[mismatch], path[mismatch]) > 0)
                {
                    stateLength = isNextPrefix ? nextLength() : mismatch == length ? Integer.MAX_VALUE : mismatch + 1;
                    return state = next().precedingState(Direction.FORWARD);
                }
                advance();
            }
            stateLength = 0;
            return state = null;
        }
    }

    private static final class CursorWalk extends ComparingWalk
    {
        private final RangeCursor<TrieTombstoneMarker> cursor;
        private final TriePathReconstructor nextPath = new TriePathReconstructor();
        private TrieTombstoneMarker next;

        CursorWalk(RangeCursor<TrieTombstoneMarker> cursor)
        {
            this.cursor = cursor;
            next = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            if (next == null)
                advance();
        }

        @Override
        TrieTombstoneMarker next()
        {
            return next;
        }

        @Override
        byte[] nextPath()
        {
            return nextPath.keyBytes;
        }

        @Override
        int nextLength()
        {
            return nextPath.keyPos;
        }

        @Override
        boolean isNextOnReturnPath()
        {
            return Cursor.isOnReturnPath(cursor.encodedPosition());
        }

        @Override
        void advance()
        {
            next = cursor.advanceToContent(nextPath);
        }

        @Override
        public void close()
        {
            cursor.close();
        }
    }

    private final class ListWalk extends ComparingWalk
    {
        private int next;

        @Override
        TrieTombstoneMarker next()
        {
            return next < size ? markers[next] : null;
        }

        @Override
        byte[] nextPath()
        {
            return paths[next];
        }

        @Override
        int nextLength()
        {
            return paths[next].length;
        }

        @Override
        boolean isNextOnReturnPath()
        {
            return onReturnPath[next];
        }

        @Override
        void advance()
        {
            next++;
        }
    }

    private static final class MergedWalk extends Walk
    {
        private final CursorWalk[] walks;
        private final List<TrieTombstoneMarker> states;
        @Nullable
        private TrieTombstoneMarker merged;

        MergedWalk(List<RangeCursor<TrieTombstoneMarker>> cursors)
        {
            walks = new CursorWalk[cursors.size()];
            for (int i = 0; i < walks.length; i++)
                walks[i] = new CursorWalk(cursors.get(i));
            states = new ArrayList<>(walks.length);
        }

        @Override
        TrieTombstoneMarker stateAt(byte[] path, int length, int commonLength)
        {
            boolean isSame = true;
            for (CursorWalk walk : walks)
                isSame &= walk.isSameAt(commonLength);
            if (isSame)
                return merged;
            states.clear();
            for (CursorWalk walk : walks)
            {
                TrieTombstoneMarker state = walk.stateAt(path, length, commonLength);
                if (state != null)
                    states.add(state);
            }
            return merged = states.size() < 2 ? Iterables.getFirst(states, null) : TrieTombstoneMarker.merge(states);
        }

        @Override
        public void close()
        {
            Throwables.maybeFail(Throwables.close(null, walks));
        }
    }
}
