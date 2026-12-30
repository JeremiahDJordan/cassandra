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
import java.util.SortedSet;
import javax.annotation.Nullable;

import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.ColumnSubselection;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// The paths below a static or regular row that have the queried cells, for a forward walk that goes from one to the next
/// without looking at what is between them.
final class QueriedPaths
{
    /// A column, or an element or slice of one. It has the paths from `start` to `end` and those below `end`.
    private static final class Range
    {
        final int column;
        final byte[] start;
        final byte[] end;
        /// Whether this is the path of a single cell.
        final boolean isCell;

        Range(int column, byte[] start, byte[] end, boolean isCell)
        {
            this.column = column;
            this.start = start;
            this.end = end;
            this.isCell = isCell;
        }

        /// Whether a walk that has visited `path` is done with this.
        boolean isBefore(byte[] path, int from, int to)
        {
            int length = to - from;
            int common = Arrays.mismatch(path, from, to, end, 0, end.length);
            if (common < 0)
                return isCell;
            if (common == length)
                return false;
            return common == end.length ? isCell : Byte.compareUnsigned(path[from + common], end[common]) > 0;
        }
    }

    private final ColumnMetadata[] columns;
    /// In the order of their starts.
    private final Range[] ranges;
    /// The first range that the walk of the current row is not done with.
    private int next;
    private final int[] columnEnd = new int[1];

    /// Returns the queried paths, or null if these are all paths.
    ///
    /// @param columns the static or regular columns by their index
    /// @param queried whether each of them, or a part of it, is queried
    @Nullable
    static QueriedPaths of(ColumnMetadata[] columns, boolean[] queried, ColumnFilter filter)
    {
        for (int i = 0; i < columns.length; i++)
        {
            if (!queried[i] || filter.newTester(columns[i]) != null)
                return new QueriedPaths(columns, queried, filter);
        }
        return null;
    }

    private QueriedPaths(ColumnMetadata[] columns, boolean[] queried, ColumnFilter filter)
    {
        this.columns = columns;
        List<Range> all = new ArrayList<>();
        for (int i = 0; i < columns.length; i++)
        {
            if (!queried[i])
                continue;
            byte[] columnPath = ByteSourceInverse.readBytes(ByteSource.variableLengthUnsignedInteger(i));
            SortedSet<ColumnSubselection> parts = filter.newTester(columns[i]) != null ? filter.subSelections().get(columns[i].name) : null;
            if (parts == null)
            {
                all.add(new Range(i, columnPath, columnPath, !columns[i].isComplex()));
                continue;
            }
            for (ColumnSubselection part : parts)
            {
                byte[] start = path(columns[i], columnPath, part.startInclusive());
                byte[] end = path(columns[i], columnPath, part.endInclusive());
                all.add(new Range(i, start, end, start.length > columnPath.length && Arrays.equals(start, end)));
            }
        }
        this.ranges = all.toArray(new Range[0]);
    }

    /// The path of a cell of a complex column, or that of the column if the start or end of a slice is open.
    private static byte[] path(ColumnMetadata column, byte[] columnPath, CellPath cellPath)
    {
        return cellPath.size() == 0
               ? columnPath
               : TrieReadMergeResolver.concat(columnPath, ByteSourceInverse.readBytes(TrieBackedRow.cellPathKey(column, cellPath, TrieBackedPartition.BYTE_COMPARABLE_VERSION)));
    }

    /// To be called before [#advance] is for another row.
    void startRow()
    {
        next = 0;
    }

    /// Advances from a row, or from a position in it that was looked at, towards the next queried cell. The position it
    /// returns has content if there is any on the way, may be that of a cell that is not queried, and is after the row if
    /// that has nothing more.
    ///
    /// @param path      the path to `position`, to which this adds the transitions taken except the last, like
    ///                  [Cursor#advanceMultiple]
    /// @param rowLength the length of the path to the row
    long advance(Cursor<?> cursor, TriePathReconstructor path, long position, boolean isAtContent, int rowLength)
    {
        while (next < ranges.length && ranges[next].isBefore(path.keyBytes, rowLength, path.keyPos))
            next++;
        if (next == ranges.length)
            return rowLength > 0 ? cursor.skipTo(Cursor.positionForSkippingBranch(Cursor.encode(rowLength, path.keyBytes[rowLength - 1] & 0xFF, Direction.FORWARD)))
                                 : Cursor.exhaustedPosition(position);

        byte[] start = ranges[next].start;
        int length = path.keyPos - rowLength;
        int common = Arrays.mismatch(path.keyBytes, rowLength, path.keyPos, start, 0, start.length);
        boolean isInRange = common < 0 || common == start.length
                            || (common < length && Byte.compareUnsigned(path.keyBytes[rowLength + common], start[common]) > 0);
        if (isInRange || (isAtContent && isNextColumn(path, rowLength, ranges[next].column)))
            return cursor.advanceMultiple(path);

        if (cursor instanceof PartitionMergeCursor)
            return ((PartitionMergeCursor) cursor).skipToContent(TrieReadMergeResolver.concat(path.keyBytes, rowLength, start), path);
        return TrieReadMergeResolver.skipAlong(cursor, path, rowLength, start, common, true);
    }

    /// Whether the walk gets to `column` without a skip, as nothing of the column at `path` or of others is before it.
    private boolean isNextColumn(TriePathReconstructor path, int rowLength, int column)
    {
        if (path.keyPos == rowLength)
            return column == 0;
        int current = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowLength, path.keyPos, columnEnd);
        return column == current + 1 && current >= 0 && !columns[current].isComplex();
    }
}
