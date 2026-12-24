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

package org.apache.cassandra.db.rows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import javax.annotation.Nullable;

import org.agrona.DirectBuffer;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// The trie of a partition with [PackedCells], presented with the branch that each of them stands for: a
/// [TrieBackedRow#COMPLEX_COLUMN_MARKER] with the cells below it. The deletions of columns that they have are in the deletion
/// branch of the partition with the others.
public final class UnpackedCellsTrie implements DeletionAwareTrie<Object, TrieTombstoneMarker>
{
    private final DeletionAwareTrie<Object, TrieTombstoneMarker> source;
    private final ColumnsByIndex columns;

    private UnpackedCellsTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> source, ColumnsByIndex columns)
    {
        this.source = source;
        this.columns = columns;
    }

    public static DeletionAwareTrie<Object, TrieTombstoneMarker> of(DeletionAwareTrie<Object, TrieTombstoneMarker> partition, ColumnsByIndex columns)
    {
        return columns.hasComplex() ? new UnpackedCellsTrie(partition, columns) : partition;
    }

    /// The trie of a partition as [#of] was given it.
    public static DeletionAwareTrie<Object, TrieTombstoneMarker> packed(DeletionAwareTrie<Object, TrieTombstoneMarker> partition)
    {
        return partition instanceof UnpackedCellsTrie ? ((UnpackedCellsTrie) partition).source : partition;
    }

    /// Presents a cursor that is at the root of a partition like [#of].
    public static DeletionAwareCursor<Object, TrieTombstoneMarker> cursor(DeletionAwareCursor<Object, TrieTombstoneMarker> partition, ColumnsByIndex columns)
    {
        return columns.hasComplex() ? new UnpackingCursor(partition, columns, true, false, false, 0, null) : partition;
    }

    @Override
    public DeletionAwareCursor<Object, TrieTombstoneMarker> makeCursor(Direction direction)
    {
        return cursor(source.cursor(direction), columns);
    }

    @Override
    public boolean hasDeletionBranchAtRoot()
    {
        return source.hasDeletionBranchAtRoot() || hasColumnDeletions(source.get(ByteComparable.EMPTY));
    }

    private static boolean hasColumnDeletions(@Nullable Object partitionContent)
    {
        return partitionContent instanceof TrieBackedPartition.PartitionMarker
               && ((TrieBackedPartition.PartitionMarker) partitionContent).hasColumnDeletions();
    }

    @Override
    public TrieTombstoneMarker deletionAtRoot()
    {
        return source.deletionAtRoot();
    }

    /// The paths of the given cells below their column, and the cells.
    private static CellsCursor unpack(PackedCells cells, ColumnMetadata column, Direction direction)
    {
        List<byte[]> paths = new ArrayList<>(cells.count());
        List<Object> contents = new ArrayList<>(cells.count());
        for (PackedCells.Reader cell = cells.reader(); cell.next(); )
        {
            paths.add(PackedCells.triePath(column, cell.pathSlice()));
            contents.add(cell.cell());
        }
        if (!direction.isForward())
        {
            Collections.reverse(paths);
            Collections.reverse(contents);
        }
        return new CellsCursor(paths.toArray(new byte[0][]), contents.toArray(), 0, paths.size(), 0, true, direction);
    }

    /// Walks the source, and at each column with [PackedCells] a [CellsCursor].
    private static final class UnpackingCursor implements DeletionAwareCursor<Object, TrieTombstoneMarker>
    {
        private final DeletionAwareCursor<Object, TrieTombstoneMarker> source;
        private final ColumnsByIndex columns;
        /// Whether this is rooted at the partition, so that a row at depth 1 may be the static row.
        private final boolean isAtPartitionRoot;
        /// Whether this is rooted at a partition that has deletions of columns.
        private final boolean hasColumnDeletions;
        private boolean isInRow;
        private boolean isStaticRow;
        /// The depth of the row the cursor is in, which is negative if this is rooted below it.
        private int rowDepth;
        /// The bytes that lead from the row to where the cursor is.
        private byte[] rowPath = new byte[8];
        private final TransitionsReceiver rowPathReceiver = new TransitionsReceiver()
        {
            @Override
            public void addPathByte(int nextByte)
            {
                addRowPathByte(++pathDepth, nextByte);
                if (receiver != null)
                    receiver.addPathByte(nextByte);
            }

            @Override
            public void addPathBytes(DirectBuffer buffer, int pos, int count)
            {
                for (int i = 0; i < count; i++)
                    addPathByte(buffer.getByte(pos + i) & 0xFF);
            }
        };
        private int pathDepth;
        @Nullable
        private TransitionsReceiver receiver;

        /// The cells of the column where the source is, or null if it has no packed ones. Its positions are below `cellsDepth`.
        @Nullable
        private CellsCursor cells;
        private int cellsDepth;
        private long position;

        UnpackingCursor(DeletionAwareCursor<Object, TrieTombstoneMarker> source,
                        ColumnsByIndex columns,
                        boolean isAtPartitionRoot,
                        boolean isInRow,
                        boolean isStaticRow,
                        int rowDepth,
                        @Nullable byte[] rowPath)
        {
            this.source = source;
            this.columns = columns;
            this.isAtPartitionRoot = isAtPartitionRoot;
            this.isInRow = isInRow;
            this.isStaticRow = isStaticRow;
            this.rowDepth = rowDepth;
            if (rowPath != null)
                this.rowPath = rowPath;
            this.position = source.encodedPosition();
            this.hasColumnDeletions = isAtPartitionRoot && hasColumnDeletions(source.content());
            if (hasColumnDeletions)
                position |= MAY_HAVE_DELETION_BRANCH_BIT;
        }

        private void addRowPathByte(int depth, int b)
        {
            int i = depth - rowDepth - 1;
            if (i >= rowPath.length)
                rowPath = Arrays.copyOf(rowPath, Math.max(i + 1, rowPath.length * 2));
            rowPath[i] = (byte) b;
        }

        /// Takes the position that the source has moved to.
        private long sourceAt(long next)
        {
            position = next;
            if (Cursor.isExhausted(next))
                return next;
            int depth = Cursor.depth(next);
            if (depth <= rowDepth)
                isInRow = false;
            Object content = BasicCursor.content(source, next);
            if (isInRow)
            {
                addRowPathByte(depth, Cursor.incomingTransition(next));
                if (content instanceof PackedCells && ((PackedCells) content).count() > 0)
                {
                    int index = (int) ByteSourceInverse.getVariableLengthUnsignedInteger(ByteSource.preencoded(rowPath, 0, depth - rowDepth));
                    ColumnMetadata column = columns.complex(isStaticRow, index);
                    if (column == null)
                        throw new IllegalStateException("Packed cells in a column that is not complex: " + index);
                    cells = unpack((PackedCells) content, column, Cursor.direction(next));
                    cellsDepth = depth;
                }
            }
            else if (content instanceof LivenessInfo)
            {
                isStaticRow = isAtPartitionRoot && depth == 1 && Cursor.incomingTransition(next) == TrieBackedPartition.STATIC_CLUSTERING_BYTE;
                isInRow = true;
                rowDepth = depth;
            }
            return next;
        }

        /// Takes the position that the cells have moved to, or if they have no more, moves on in the source.
        private long cellsAt(long next)
        {
            if (Cursor.isExhausted(next))
            {
                cells = null;
                return sourceAt(source.advance());
            }
            return position = next + cellsDepth * Cursor.DEPTH_ADJUSTMENT_ONE;
        }

        @Override
        public long encodedPosition()
        {
            return position;
        }

        @Override
        public Object content()
        {
            if (cells != null)
                return cells.content();
            Object content = source.content();
            return content instanceof PackedCells ? TrieBackedRow.COMPLEX_COLUMN_MARKER : content;
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return source.byteComparableVersion();
        }

        @Override
        public long advance()
        {
            return cells != null ? cellsAt(cells.advance()) : sourceAt(source.advance());
        }

        @Override
        public long advanceMultiple(TransitionsReceiver receiver)
        {
            if (cells != null)
                return cellsAt(cells.advance());
            if (!isInRow)
                return sourceAt(source.advanceMultiple(receiver));
            this.receiver = receiver;
            this.pathDepth = Cursor.depth(position);
            return sourceAt(source.advanceMultiple(rowPathReceiver));
        }

        @Override
        public long skipTo(long encodedSkipPosition)
        {
            if (cells != null)
            {
                if (Cursor.depth(encodedSkipPosition) > cellsDepth)
                    return cellsAt(cells.skipTo(encodedSkipPosition - cellsDepth * Cursor.DEPTH_ADJUSTMENT_ONE));
                cells = null;
            }
            return sourceAt(source.skipTo(encodedSkipPosition));
        }

        @Override
        public RangeCursor<TrieTombstoneMarker> deletionBranchCursor(Direction direction)
        {
            if (cells != null)
                return null;
            if (!hasColumnDeletions || Cursor.depth(position) != 0)
                return source.deletionBranchCursor(direction);
            RangeTrie<TrieTombstoneMarker> packed = dir -> new ColumnDeletionsCursor(source.tailCursor(dir));
            if ((source.encodedPosition() & MAY_HAVE_DELETION_BRANCH_BIT) == 0)
                return packed.cursor(direction);
            RangeTrie<TrieTombstoneMarker> others = source::deletionBranchCursor;
            return RangeTrie.merge(Arrays.asList(others, packed), TrieTombstoneMarker::merge).cursor(direction);
        }

        @Override
        public DeletionAwareCursor<Object, TrieTombstoneMarker> tailCursor(Direction direction)
        {
            if (cells != null)
                return cells.tailCursor(direction);
            int depth = Cursor.depth(position);
            DeletionAwareCursor<Object, TrieTombstoneMarker> tail = source.tailCursor(direction);
            if (!isInRow)
                return new UnpackingCursor(tail, columns, isAtPartitionRoot && depth == 0, false, false, 0, null);
            return new UnpackingCursor(tail, columns, false, true, isStaticRow, rowDepth - depth, rowPath.clone());
        }

        @Override
        public void close()
        {
            source.close();
        }
    }

    /// Walks the deletions of the columns, which [PackedCells] have. What is below the columns is skipped, as it is newer.
    private static final class ColumnDeletionsCursor implements RangeCursor<TrieTombstoneMarker>
    {
        private final DeletionAwareCursor<Object, TrieTombstoneMarker> source;
        /// The boundary of a deletion that the cursor is at, or null.
        @Nullable
        private TrieTombstoneMarker state;
        /// The end of the deletion that the cursor is at the start of, or null.
        @Nullable
        private TrieTombstoneMarker end;
        private boolean skipsBranch;
        private long position;

        ColumnDeletionsCursor(DeletionAwareCursor<Object, TrieTombstoneMarker> source)
        {
            this.source = source;
            moveTo(source.encodedPosition());
        }

        private long moveTo(long next)
        {
            state = null;
            end = null;
            position = next & ~(MAY_HAVE_CONTENT_BIT | MAY_HAVE_DELETION_BRANCH_BIT);
            if (Cursor.isExhausted(next))
                return position;
            Object content = BasicCursor.content(source, next);
            skipsBranch = content == TrieBackedRow.COMPLEX_COLUMN_MARKER || content instanceof PackedCells;
            if (content instanceof PackedCells && !((PackedCells) content).deletion().isLive())
            {
                TrieTombstoneMarker.Covering deletion = TrieTombstoneMarker.covering(((PackedCells) content).deletion(), TrieTombstoneMarker.Kind.COLUMN);
                Direction direction = Cursor.direction(next);
                state = deletion.asBoundary(direction);
                end = deletion.asBoundary(direction.opposite());
                position |= MAY_HAVE_CONTENT_BIT;
            }
            return position;
        }

        private long moveToEnd()
        {
            state = end;
            end = null;
            long returnPosition = Cursor.depth(position) == 0 ? Cursor.rootReturnPosition(position) : position | ON_RETURN_PATH_BIT;
            return position = returnPosition | MAY_HAVE_CONTENT_BIT;
        }

        @Override
        public TrieTombstoneMarker state()
        {
            return state;
        }

        @Override
        public long encodedPosition()
        {
            return position;
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return source.byteComparableVersion();
        }

        @Override
        public long advance()
        {
            if (end != null)
                return moveToEnd();
            return moveTo(skipsBranch ? source.skipTo(Cursor.positionForSkippingBranch(source.encodedPosition())) : source.advance());
        }

        @Override
        public long skipTo(long encodedSkipPosition)
        {
            if (end != null && Cursor.compare(encodedSkipPosition, position | ON_RETURN_PATH_BIT) <= 0)
                return moveToEnd();
            if (skipsBranch)
            {
                long afterBranch = Cursor.positionForSkippingBranch(source.encodedPosition());
                if (Cursor.compare(encodedSkipPosition, afterBranch) < 0)
                    return moveTo(source.skipTo(afterBranch));
            }
            return moveTo(source.skipTo(encodedSkipPosition));
        }

        @Override
        public RangeCursor<TrieTombstoneMarker> tailCursor(Direction direction)
        {
            return new ColumnDeletionsCursor(source.tailCursor(direction));
        }

        @Override
        public void close()
        {
            source.close();
        }
    }

    /// Walks cells by their paths, none of which is a prefix of another, in the order of `direction`.
    private static final class CellsCursor implements DeletionAwareCursor<Object, TrieTombstoneMarker>
    {
        private final byte[][] paths;
        private final Object[] contents;
        private final int first;
        private final int end;
        /// The length of the path that leads to the root of this cursor.
        private final int rootLength;
        private final boolean hasMarker;
        private final Direction direction;

        /// The path the cursor is on, and how much of it below the root.
        private int current;
        private int depth;
        private long position;

        CellsCursor(byte[][] paths, Object[] contents, int first, int end, int rootLength, boolean hasMarker, Direction direction)
        {
            this.paths = paths;
            this.contents = contents;
            this.first = first;
            this.end = end;
            this.rootLength = rootLength;
            this.hasMarker = hasMarker;
            this.direction = direction;
            this.current = first;
            this.position = Cursor.rootPosition(direction) | (content() != null ? MAY_HAVE_CONTENT_BIT : 0);
        }

        private long moveTo(int path, int newDepth)
        {
            current = path;
            depth = newDepth;
            position = Cursor.encode(depth, paths[path][rootLength + depth - 1] & 0xFF, direction);
            if (rootLength + depth == paths[path].length)
                position |= MAY_HAVE_CONTENT_BIT;
            return position;
        }

        private long exhausted()
        {
            current = end;
            return position = Cursor.exhaustedPosition(direction);
        }

        @Override
        public long encodedPosition()
        {
            return position;
        }

        @Override
        public Object content()
        {
            if (hasMarker && depth == 0)
                return TrieBackedRow.COMPLEX_COLUMN_MARKER;
            return current < end && rootLength + depth == paths[current].length ? contents[current] : null;
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return TrieBackedPartition.BYTE_COMPARABLE_VERSION;
        }

        @Override
        public long advance()
        {
            if (current >= end)
                return exhausted();
            if (rootLength + depth < paths[current].length)
                return moveTo(current, depth + 1);
            int next = current + 1;
            return next < end ? moveTo(next, Arrays.mismatch(paths[current], paths[next]) - rootLength + 1) : exhausted();
        }

        @Override
        public long skipTo(long encodedSkipPosition)
        {
            int skipDepth = Cursor.depth(encodedSkipPosition);
            int transition = Cursor.incomingTransition(encodedSkipPosition);
            int parentLength = rootLength + skipDepth - 1;
            if (skipDepth <= 0 || current >= end)
                return exhausted();
            byte[] from = paths[current];
            for (int i = current; i < end; i++)
            {
                int common = i == current ? from.length : Arrays.mismatch(from, paths[i]);
                if (common < parentLength)
                    return moveTo(i, common - rootLength + 1);
                int next = parentLength < paths[i].length ? paths[i][parentLength] & 0xFF : -1;
                if (next >= 0 && direction.le(transition, next))
                    return moveTo(i, skipDepth);
            }
            return exhausted();
        }

        @Override
        public RangeCursor<TrieTombstoneMarker> deletionBranchCursor(Direction direction)
        {
            return null;
        }

        @Override
        public DeletionAwareCursor<Object, TrieTombstoneMarker> tailCursor(Direction tailDirection)
        {
            int length = rootLength + depth;
            int tailEnd = current;
            while (tailEnd < end && (length == 0 || startsWith(paths[tailEnd], paths[current], length)))
                tailEnd++;
            boolean isMarked = hasMarker && depth == 0;
            if (tailDirection == direction)
                return new CellsCursor(paths, contents, current, tailEnd, length, isMarked, direction);
            byte[][] reversedPaths = Arrays.copyOfRange(paths, current, tailEnd);
            Object[] reversedContents = Arrays.copyOfRange(contents, current, tailEnd);
            Collections.reverse(Arrays.asList(reversedPaths));
            Collections.reverse(Arrays.asList(reversedContents));
            return new CellsCursor(reversedPaths, reversedContents, 0, reversedPaths.length, length, isMarked, tailDirection);
        }

        /// Whether `path` starts with the first `length` bytes of `prefix`.
        private static boolean startsWith(byte[] path, byte[] prefix, int length)
        {
            return path.length >= length && Arrays.equals(path, 0, length, prefix, 0, length);
        }

        @Override
        public void close()
        {
        }
    }
}
