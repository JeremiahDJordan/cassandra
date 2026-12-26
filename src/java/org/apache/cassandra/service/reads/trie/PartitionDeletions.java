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

import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.utils.Throwables;

/// The deletion markers of a partition with their paths, in the order of a forward walk. Reads use this for partitions
/// with few markers, and otherwise a [Walk] over the deletion branches.
final class PartitionDeletions implements AutoCloseable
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

    /// The deletions of the sources that are still to be read, or null if there are no more.
    @Nullable
    private List<ComparingWalk> unread;
    private List<TrieTombstoneMarker> states;

    private PartitionDeletions(int capacity)
    {
        paths = new byte[capacity][];
        onReturnPath = new boolean[capacity];
        markers = new TrieTombstoneMarker[capacity];
    }

    private PartitionDeletions(List<ComparingWalk> unread)
    {
        this(4);
        this.unread = unread;
        this.states = new ArrayList<>(unread.size());
    }

    /// Adds the next combined deletion of the sources to the list. Returns false if there are no more.
    private boolean readNext()
    {
        while (unread != null)
        {
            ComparingWalk first = null;
            for (int i = 0; i < unread.size(); i++)
            {
                ComparingWalk source = unread.get(i);
                if (source.next() != null && (first == null || compare(source, first) < 0))
                    first = source;
            }
            if (first == null)
            {
                close();
                return false;
            }

            for (int i = 0; i < unread.size(); i++)
            {
                ComparingWalk source = unread.get(i);
                if (source.next() == null)
                    continue;
                source.isMatching = compare(source, first) == 0;
                TrieTombstoneMarker state = source.isMatching ? source.next() : source.next().precedingState(Direction.FORWARD);
                if (state != null)
                    states.add(state);
            }
            TrieTombstoneMarker marker = states.size() == 1 ? states.get(0) : TrieTombstoneMarker.merge(states);
            states.clear();
            boolean isAdded = marker != null && marker.isBoundary();
            if (isAdded)
                add(Arrays.copyOf(first.nextPath(), first.nextLength()), first.isNextOnReturnPath(), marker);
            for (int i = 0; i < unread.size(); i++)
            {
                if (unread.get(i).isMatching)
                {
                    unread.get(i).isMatching = false;
                    unread.get(i).advance();
                }
            }
            if (isAdded)
                return true;
        }
        return false;
    }

    private static int compare(ComparingWalk a, ComparingWalk b)
    {
        return comparePositions(a.nextPath(), 0, a.nextLength(), a.isNextOnReturnPath(), b.nextPath(), 0, b.nextLength(), b.isNextOnReturnPath());
    }

    /// Reads all deletions that are not in the list yet.
    void readAll()
    {
        while (readNext())
        {
        }
    }

    /// Reads the deletions up to the given path, and at least the first one.
    void readTo(byte[] path)
    {
        while ((size == 0 || Arrays.compareUnsigned(paths[size - 1], path) < 0) && readNext())
        {
        }
    }

    @Override
    public void close()
    {
        if (unread == null)
            return;
        Throwable failure = Throwables.close(null, unread);
        unread = null;
        Throwables.maybeFail(failure);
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
        List<ComparingWalk> walks = new ArrayList<>(sources.size());
        for (int i = 0; i < sources.size(); i++)
        {
            if (sources.get(i).size == 0)
                continue;
            only = sources.get(i);
            walks.add(only.walk());
        }
        if (walks.size() < 2)
            return only;
        PartitionDeletions merged = new PartitionDeletions(walks);
        merged.readAll();
        return merged;
    }

    /// The combined deletions that the given forward cursors have. They are read when they are needed, and [#close] closes the
    /// cursors.
    static PartitionDeletions of(List<RangeCursor<TrieTombstoneMarker>> cursors)
    {
        return cursors.isEmpty() ? NONE : new PartitionDeletions(openWalks(cursors));
    }

    private static List<ComparingWalk> openWalks(List<RangeCursor<TrieTombstoneMarker>> cursors)
    {
        List<ComparingWalk> walks = new ArrayList<>(cursors.size());
        try
        {
            for (int i = 0; i < cursors.size(); i++)
                walks.add(new CursorWalk(cursors.get(i)));
            return walks;
        }
        catch (Throwable t)
        {
            Throwables.close(t, cursors);
            throw t;
        }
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

    /// Drops the deletion of the cell whose path is the `length` bytes of `key` after `offset`, if there is one. To be used
    /// when another source has something newer for the cell, as compaction drops the deletion then.
    void dropCellDeletion(byte[] key, int offset, int length)
    {
        int low = 0;
        int high = size - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            int comparison = comparePositions(paths[middle], 0, paths[middle].length, onReturnPath[middle], key, offset, offset + length, false);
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

    ComparingWalk walk()
    {
        return new ListWalk();
    }

    /// Goes through the combined deletions that the given forward cursors have, and closes them. They are read as the walk
    /// goes on.
    static Walk walk(List<RangeCursor<TrieTombstoneMarker>> cursors)
    {
        List<ComparingWalk> walks = openWalks(cursors);
        return walks.size() == 1 ? walks.get(0) : new MergedWalk(walks);
    }

    /// Gives the deletions that apply to a series of ascending paths.
    static abstract class Walk implements AutoCloseable
    {
        /// The marker at the given path, or if there is none, the deletion that covers it, or null.
        ///
        /// @param commonLength how much of the path is the same as in the previous call, or 0
        @Nullable
        abstract TrieTombstoneMarker stateAt(byte[] path, int length, int commonLength);

        /// If all that is written at the given timestamp or before is deleted after the path of the last call of [#stateAt],
        /// returns the walk of these deletions, whose next marker is where that may end.
        @Nullable
        abstract ComparingWalk covering(long timestamp);

        @Override
        public void close()
        {
        }
    }

    /// A walk that compares the paths with the next marker, unless the part of the path that decided this before is the same.
    static abstract class ComparingWalk extends Walk
    {
        /// Used by the merge of several walks for those that are at the same marker.
        private boolean isMatching;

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

        @Override
        ComparingWalk covering(long timestamp)
        {
            // Past the marker at the path itself.
            if (state != null && state == next())
                advance();
            TrieTombstoneMarker.Covering deletion = next() != null ? next().precedingState(Direction.FORWARD) : null;
            return deletion != null && deletion.markedForDeleteAt() >= timestamp ? this : null;
        }

        /// The position to skip to with a cursor at the given path, which is before the next marker, to get there.
        long positionOfNext(byte[] path, int length)
        {
            int mismatch = Arrays.mismatch(nextPath(), 0, nextLength(), path, 0, length);
            if (mismatch >= 0 && mismatch < nextLength())
                return Cursor.encode(mismatch + 1, nextPath()[mismatch] & 0xFF, Direction.FORWARD);
            // The marker is on the return path, after all that is below it.
            return nextLength() == 0 ? Cursor.exhaustedPosition(Direction.FORWARD)
                                     : Cursor.positionForSkippingBranch(Cursor.encode(nextLength(), nextPath()[nextLength() - 1] & 0xFF, Direction.FORWARD));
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
            return next < size || readNext() ? markers[next] : null;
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
        private final List<ComparingWalk> walks;
        private final List<TrieTombstoneMarker> states;
        @Nullable
        private TrieTombstoneMarker merged;

        MergedWalk(List<ComparingWalk> walks)
        {
            this.walks = walks;
            this.states = new ArrayList<>(walks.size());
        }

        @Override
        TrieTombstoneMarker stateAt(byte[] path, int length, int commonLength)
        {
            boolean isSame = true;
            for (int i = 0; i < walks.size(); i++)
                isSame &= walks.get(i).isSameAt(commonLength);
            if (isSame)
                return merged;
            states.clear();
            for (int i = 0; i < walks.size(); i++)
            {
                TrieTombstoneMarker state = walks.get(i).stateAt(path, length, commonLength);
                if (state != null)
                    states.add(state);
            }
            return merged = states.isEmpty() ? null : states.size() == 1 ? states.get(0) : TrieTombstoneMarker.merge(states);
        }

        @Override
        ComparingWalk covering(long timestamp)
        {
            for (int i = 0; i < walks.size(); i++)
            {
                ComparingWalk covering = walks.get(i).covering(timestamp);
                if (covering != null)
                    return covering;
            }
            return null;
        }

        @Override
        public void close()
        {
            Throwables.maybeFail(Throwables.close(null, walks));
        }
    }
}
