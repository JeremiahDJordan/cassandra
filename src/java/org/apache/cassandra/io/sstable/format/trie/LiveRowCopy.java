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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Copies the cells of a row of a merge that only one sstable has, or of a branch of a complex column, if all of them are
/// live and have the times of the row. Such cells don't depend on the [org.apache.cassandra.db.rows.EncodingStats] of the
/// partition, and the pointers of the trie are distances, so that what is below the row is the same in another partition. Not
/// for counters.
///
/// It can be used for one row or branch after the other.
public final class LiveRowCopy implements OnDiskCursor.DataDeserializer<Object>, OnDiskCursor.BranchVisitor<Object>, ForwardOnDiskTrieWriter.BranchWriter
{
    /// The size of the timestamp, TTL and local deletion time of a cell, see [org.apache.cassandra.db.rows.CellData#dataSize].
    private static final int CELL_TIMES_SIZE = TypeSizes.LONG_SIZE + TypeSizes.INT_SIZE + TypeSizes.LONG_SIZE;

    private static final Object CELL = new Object();
    private static final Object OTHER_CELL = new Object();
    private static final Object PACKED_CELLS = new Object();

    private OnDiskCursor<Object> source;
    private TrieTableSerDe.ContentSerDe rowSerDe;
    /// Where the data to copy starts and ends.
    private long start;
    private long end;
    private LivenessInfo liveness;
    /// Where the last content that was walked starts.
    private long contentStart;
    private int maxValueLength;
    private int valueLength;
    private PackedCells packedCells;
    /// The depth of the complex column whose cells are walked, or 0 if none. It is negative if a branch of the column is copied.
    private int complexColumnDepth;
    /// Whether a cell of that column has been walked.
    private boolean hasElement;

    /// The deletions of complex columns.
    private final List<DeletionTime> columnDeletions = new ArrayList<>();
    private Predicate<DeletionTime> isPurgeable;

    private int cellCount;
    private int columnCount;
    private long cellDataSize;

    private boolean leaveBranch()
    {
        if (source.leaveBranch(this, this))
            return true;
        rowSerDe.uncopiedPosition = contentStart;
        return false;
    }

    @Override
    public boolean isCompact()
    {
        return true;
    }

    @Override
    public Object deserialize(int first, DataInputPlus in, int length) throws IOException
    {
        long position = OnDiskCursor.position(in);
        // where the byte would be that was left out, as for ContentSerDe
        contentStart = position - 1;
        start = Math.min(start, position);
        valueLength = length;
        return isLiveCell(first);
    }

    private Object isLiveCell(int first)
    {
        return first == TrieCellCodec.LIVE_CELL_WITH_ROW_TIMES && valueLength <= maxValueLength ? CELL : OTHER_CELL;
    }

    @Override
    public Object deserialize(DataInputPlus in, int length) throws IOException
    {
        long position = OnDiskCursor.position(in);
        contentStart = position;
        int first = in.readUnsignedByte();
        int type = TrieCellCodec.type(first);
        // Only cells are copied with a branch of a column. What comes after it is read again by the caller.
        if (complexColumnDepth < 0 && type != TrieCellCodec.TYPE_CELL)
            return OTHER_CELL;
        switch (type)
        {
            case TrieCellCodec.TYPE_CELL:
                start = Math.min(start, position);
                valueLength = length - 1;
                return isLiveCell(first);
            case TrieCellCodec.TYPE_COMPLEX_MARKER:
                start = Math.min(start, position);
                return length == 1 ? TrieBackedRow.COMPLEX_COLUMN_MARKER : OTHER_CELL;
            case TrieCellCodec.TYPE_PACKED_CELLS:
                start = Math.min(start, position);
                packedCells = TrieCellCodec.deserializePackedCells(first, in, position + length, EncodingStats.NO_STATS, liveness, null, false);
                return packedCells.onlyRowTimes() != null ? PACKED_CELLS : OTHER_CELL;
            default:
                // the position after the row
                return rowSerDe.deserialize(first, in, position, length);
        }
    }

    @Override
    public boolean visit(@Nullable Object content, int depth)
    {
        if (complexColumnDepth > 0 && depth <= complexColumnDepth)
            complexColumnDepth = 0;
        if (content == null)
            return true;
        if (complexColumnDepth < 0 && content != CELL)
            return false;

        if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
        {
            complexColumnDepth = depth;
            hasElement = false;
            return true;
        }
        if (content == PACKED_CELLS)
        {
            DeletionTime deletion = packedCells.deletion();
            if (!deletion.isLive())
            {
                if (!deletion.validate() || isPurgeable.test(deletion))
                    return false;
                columnDeletions.add(deletion);
            }
            if (packedCells.count() == 0)
            {
                // the cells can be below
                complexColumnDepth = depth;
                hasElement = false;
                return true;
            }
            ++columnCount;
            cellCount += packedCells.count();
            for (PackedCells.Reader cell = packedCells.reader(); cell.next(); )
                cellDataSize += cell.dataSize();
            return true;
        }
        if (content != CELL)
            return false;

        ++cellCount;
        cellDataSize += CELL_TIMES_SIZE + valueLength;
        if (complexColumnDepth != 0)
            cellDataSize += depth - complexColumnDepth;
        if (complexColumnDepth == 0 || !hasElement)
            ++columnCount;
        hasElement = true;
        return true;
    }

    /// The times of the cells.
    LivenessInfo times()
    {
        return liveness;
    }

    public List<DeletionTime> columnDeletions()
    {
        return columnDeletions;
    }

    int cellCount()
    {
        return cellCount;
    }

    /// The number of columns with cells. A complex one counts as one.
    int columnCount()
    {
        return columnCount;
    }

    /// The size of the cells as [LiveSummary#dataSize] has it.
    long cellDataSize()
    {
        return cellDataSize;
    }

    @Override
    public void writeTo(DataOutputPlus out) throws IOException
    {
        for (long position = start; position < end; )
        {
            ByteBuffer data = source.dataAt(position, end);
            position += data.remaining();
            out.write(data);
        }
    }
}
