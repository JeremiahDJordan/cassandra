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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.MultiCellCapableType;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.memory.HeapCloner;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;

/// The cells of a complex column in a single payload at the node of the column, where otherwise there is a
/// [TrieBackedRow#COMPLEX_COLUMN_MARKER] with a branch that has the cells.
///
/// The payload starts with the type [TrieCellCodec#TYPE_PACKED_CELLS], combined with [#HAS_ONLY_ROW_TIMES] and the codes of
/// the length that all paths and that all values have, and the number of cells with a bit for whether the column has a
/// deletion, which follows. For each cell in the order of the paths follow the header it would have in a payload of its own
/// (see [TrieCellCodec]), the length of the path unless all have the same, the path as other formats serialize it, the length
/// of the value unless all have the same, and the value. There are no headers with [#HAS_ONLY_ROW_TIMES], and only the first
/// cell has one if that has [#IS_COMMON_HEADER].
///
/// The times of the deletion are encoded as differences to the timestamp of the row, or if it has none, to that of the
/// [EncodingStats]. So nothing in a payload with [#HAS_ONLY_ROW_TIMES] depends on the stats.
///
/// A column whose cells are above the size limit, or whose paths have another order in a trie than for their type (see
/// [ColumnMetadata#hasExactCellPathOrderInTries]), has them in the branch below it. If it has a deletion, that is in such a
/// payload without cells at the node of the column, in place of the [TrieBackedRow#COMPLEX_COLUMN_MARKER]. As there can
/// be any number of them, compactions put the deleted cells of such a column in the deletion branch of the partition. A row
/// without live content has no node, and what is deleted of its complex columns is there too. Flushes only put deletions of
/// whole columns there, and write deleted cells to the live trie.
public final class PackedCells
{
    /// All cells are live and have the times of the row.
    static final int HAS_ONLY_ROW_TIMES = 0x40;
    private static final long TICKS_PER_SECOND = 1_000_000;
    static final int PATH_LENGTH_SHIFT = 3;
    static final int LENGTH_MASK = 7;
    /// Set in the header of the first cell if the others have the same.
    static final int IS_COMMON_HEADER = 0x10;

    /// The lengths by their code. Those with the code 0 are written with each path or value.
    private static final int[] LENGTHS = { -1, 0, 1, 2, 4, 8, 16 };

    /// The first byte of the payload.
    private final int header;
    /// The rest of the payload.
    private final ByteBuffer data;
    private final EncodingStats stats;
    @Nullable
    private final LivenessInfo rowTimes;
    @Nullable
    private final DeserializationHelper helper;
    /// The cells with timestamps up to this are deleted.
    private final long deletedUpTo;
    private final int count;
    private final int start;
    private final boolean hasEncodedDeletion;
    private final DeletionTime deletion;

    /// @param payload  must not change while this is used
    /// @param stats    what the cells are encoded against
    /// @param rowTimes the times of the row the cells are from, or null if it has none
    public PackedCells(ByteBuffer payload, EncodingStats stats, @Nullable LivenessInfo rowTimes, @Nullable DeserializationHelper helper) throws IOException
    {
        this(firstByte(payload), afterFirstByte(payload), stats, rowTimes, helper);
    }

    /// Like the other constructor, with the first byte of the payload and the rest of it.
    PackedCells(int header, ByteBuffer data, EncodingStats stats, @Nullable LivenessInfo rowTimes, @Nullable DeserializationHelper helper) throws IOException
    {
        this.header = header;
        this.data = data;
        this.stats = stats;
        this.rowTimes = rowTimes;
        this.helper = helper;
        this.deletedUpTo = Long.MIN_VALUE;
        if (hasOnlyRowTimes() && rowTimes == null)
            throw new IOException("Cells with the times of their row in a row without any");
        if (code(PATH_LENGTH_SHIFT) >= LENGTHS.length || code(0) >= LENGTHS.length)
            throw new IOException("Invalid header of packed cells: " + header);
        int position = data.position();
        int size = vIntSize(data, position);
        long number = VIntCoding.getUnsignedVInt(data, position);
        if (number <= 0 || number >>> 1 > data.remaining())
            throw new IOException("Invalid number of packed cells: " + number);
        this.count = (int) (number >>> 1);
        position += size;
        this.hasEncodedDeletion = (number & 1) != 0;
        if (!hasEncodedDeletion)
        {
            this.deletion = DeletionTime.LIVE;
            this.start = position;
            return;
        }
        long base = baseTimestamp(stats, rowTimes);
        size = vIntSize(data, position);
        long timestampDelta = VIntCoding.getVInt(data, position);
        position += size;
        size = vIntSize(data, position);
        long localDeletionTimeDelta = VIntCoding.getVInt(data, position);
        this.deletion = DeletionTime.build(base - timestampDelta, base / TICKS_PER_SECOND + localDeletionTimeDelta);
        this.start = position + size;
        if (count == 0 && start != data.limit())
            throw new IOException("Packed cells with " + (data.limit() - start) + " bytes after the deletion");
    }

    private static int firstByte(ByteBuffer payload) throws IOException
    {
        if (!payload.hasRemaining())
            throw new IOException("Packed cells without a header");
        return payload.get(payload.position()) & 0xFF;
    }

    private static ByteBuffer afterFirstByte(ByteBuffer payload)
    {
        ByteBuffer rest = payload.duplicate();
        rest.position(payload.position() + 1);
        return rest;
    }

    /// The size of the number at `position`, which must be in `data` as a whole.
    private static int vIntSize(ByteBuffer data, int position) throws IOException
    {
        int size = VIntCoding.computeUnsignedVIntSize(data, position, data.limit());
        if (size < 0 || size > data.limit() - position)
            throw new IOException("Packed cells end in a number");
        return size;
    }

    /// What the times of a deletion are encoded against, which are close to it if timestamps are in microseconds.
    private static long baseTimestamp(EncodingStats stats, @Nullable LivenessInfo rowTimes)
    {
        return rowTimes != null && !rowTimes.isEmpty() ? rowTimes.timestamp() : stats.minTimestamp;
    }

    static void writeDeletion(DeletionTime deletion, EncodingStats stats, @Nullable LivenessInfo rowTimes, DataOutputPlus out) throws IOException
    {
        long base = baseTimestamp(stats, rowTimes);
        out.writeVInt(base - deletion.markedForDeleteAt());
        out.writeVInt(deletion.localDeletionTime() - base / TICKS_PER_SECOND);
    }

    private PackedCells(PackedCells other, ByteBuffer data)
    {
        assert data.position() == 0;
        this.header = other.header;
        this.data = data;
        this.stats = other.stats;
        this.rowTimes = other.rowTimes;
        this.helper = other.helper;
        this.deletedUpTo = other.deletedUpTo;
        this.count = other.count;
        this.start = other.start - other.data.position();
        this.hasEncodedDeletion = other.hasEncodedDeletion;
        this.deletion = other.deletion;
    }

    private PackedCells(PackedCells other, long deletedUpTo, DeletionTime deletion)
    {
        this.deletion = deletion;
        this.hasEncodedDeletion = other.hasEncodedDeletion;
        this.header = other.header;
        this.data = other.data;
        this.stats = other.stats;
        this.rowTimes = other.rowTimes;
        this.helper = other.helper;
        this.count = other.count;
        this.start = other.start;
        this.deletedUpTo = deletedUpTo;
    }

    private int code(int shift)
    {
        return header >> shift & LENGTH_MASK;
    }

    static int lengthCode(int length)
    {
        for (int code = 1; code < LENGTHS.length; code++)
        {
            if (LENGTHS[code] == length)
                return code;
        }
        return 0;
    }

    private boolean hasOnlyRowTimes()
    {
        return (header & HAS_ONLY_ROW_TIMES) != 0;
    }

    /// The cells with newer timestamps than the given one, and the deletion of the column if that is newer.
    public PackedCells deletedUpTo(long timestamp)
    {
        return remainingOf(timestamp, deletion.markedForDeleteAt() <= timestamp ? DeletionTime.LIVE : deletion);
    }

    /// What `covering` does not delete, of the cells and of the deletion of the column.
    public PackedCells deletedBy(DeletionTime covering)
    {
        return remainingOf(covering.markedForDeleteAt(), deletion.supersedes(covering) ? deletion : DeletionTime.LIVE);
    }

    private PackedCells remainingOf(long timestamp, DeletionTime remaining)
    {
        boolean deletesCells = timestamp > deletedUpTo && !(hasOnlyRowTimes() && rowTimes.timestamp() > timestamp);
        if (!deletesCells && remaining == deletion)
            return this;
        return new PackedCells(this, deletesCells ? timestamp : deletedUpTo, remaining);
    }

    /// The cells without the deletion of the column.
    public PackedCells withoutDeletion()
    {
        return deletion.isLive() ? this : new PackedCells(this, deletedUpTo, DeletionTime.LIVE);
    }

    /// The deletion of the column, or [DeletionTime#LIVE]. It is older than the cells.
    public DeletionTime deletion()
    {
        return deletion;
    }

    /// The newest timestamp of the deletion and of the cells that are deleted or expire, or `Long.MIN_VALUE` if there are none.
    public long maxDeletionOrExpiringTimestamp()
    {
        long max = deletion.markedForDeleteAt();
        LivenessInfo times = onlyRowTimes();
        if (times != null)
            return times.isExpiring() && count > 0 ? Math.max(max, times.timestamp()) : max;
        for (Reader cell = reader(); cell.next(); )
        {
            if (cell.localDeletionTime != CellData.NO_DELETION_TIME)
                max = Math.max(max, cell.timestamp);
        }
        return max;
    }

    /// Whether there is no deletion and no cell that is not deleted by [#deletedUpTo].
    public boolean isEmpty()
    {
        return deletion.isLive() && !reader().next();
    }

    /// The times of all cells if they are live and have the times of their row, and none is deleted by [#deletedUpTo].
    @Nullable
    public LivenessInfo onlyRowTimes()
    {
        return hasOnlyRowTimes() && deletedUpTo == Long.MIN_VALUE ? rowTimes : null;
    }

    /// The number of cells if [#onlyRowTimes] is not null, and otherwise the most there can be. If it is 0, the column can have
    /// cells in the branch below it.
    public int count()
    {
        return count;
    }

    /// Writes the payload if it is the same in any partition and row that has the times `targetRowTimes`, otherwise returns false.
    public boolean writePayloadFor(@Nullable LivenessInfo targetRowTimes, DataOutputPlus out) throws IOException
    {
        LivenessInfo times = deletion.isLive() == hasEncodedDeletion ? null : onlyRowTimes();
        if (times == null || !times.equals(targetRowTimes))
            return false;
        out.writeByte(header);
        out.write(data.duplicate());
        return true;
    }

    /// The same cells in a buffer of their own, unless they are on the heap.
    public PackedCells onHeap()
    {
        return data.isDirect() ? new PackedCells(this, HeapCloner.instance.clone(data)) : this;
    }

    public Reader reader()
    {
        return new Reader(this, true);
    }

    /// The size of all cells in `payload` as [Cell#dataSize] has it, for which nothing else needs to be known.
    public static long dataSize(ByteBuffer payload) throws IOException
    {
        long size = 0;
        for (Reader cell = valueReader(payload); cell.next(); )
            size += cell.dataSize();
        return size;
    }

    /// Goes through the paths and values of the cells in `payload`. Their times are not read.
    public static Reader valueReader(ByteBuffer payload) throws IOException
    {
        return new Reader(new PackedCells(payload, EncodingStats.NO_STATS, LivenessInfo.EMPTY, null), false);
    }

    /// The cells in `builder`, which can be changed after this.
    public static PackedCells of(PackedCellsBuilder builder)
    {
        try (DataOutputBuffer out = new DataOutputBuffer(builder.size() + 16))
        {
            builder.writeTo(out, null, EncodingStats.NO_STATS);
            return new PackedCells(out.asNewBuffer(), EncodingStats.NO_STATS, null, null);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /// Adds the cells to `stats`.
    public void collectStats(EncodingStats.Collector stats)
    {
        LivenessInfo times = onlyRowTimes();
        if (times != null)
        {
            stats.update(times);
            return;
        }
        for (Reader cell = reader(); cell.next(); )
        {
            stats.updateTimestamp(cell.timestamp);
            if (cell.localDeletionTime != CellData.NO_DELETION_TIME)
                stats.updateLocalDeletionTime(cell.localDeletionTime);
            if (cell.ttl != CellData.NO_TTL)
                stats.updateTTL(cell.ttl);
        }
    }

    /// The type of the paths of the cells of `column`, by which they are sorted.
    public static AbstractType<?> pathType(ColumnMetadata column)
    {
        return ((MultiCellCapableType<?>) column.type).nameComparator();
    }

    /// The bytes that lead from the node of `column` to that of the cell with the given serialized path.
    public static byte[] triePath(ColumnMetadata column, ByteBuffer path)
    {
        return ByteSourceInverse.readBytes(TrieBackedRow.cellPathKey(column, CellPath.create(path), BYTE_COMPARABLE_VERSION));
    }

    /// Gives [#triePath] to `receiver`.
    public static void addTriePath(ColumnMetadata column, ByteBuffer path, Cursor.TransitionsReceiver receiver)
    {
        ByteSource source = TrieBackedRow.cellPathKey(column, CellPath.create(path), BYTE_COMPARABLE_VERSION);
        for (int next = source.next(); next != ByteSource.END_OF_STREAM; next = source.next())
            receiver.addPathByte(next);
    }

    /// Goes through the cells. The fields are those of the cell it is at.
    public static final class Reader
    {
        private final PackedCells cells;
        private final ByteBuffer data;
        private final ByteBuffer path;
        private final int pathLengthOfAll;
        private final int valueLengthOfAll;
        private final boolean readsTimes;
        private int remaining;
        private int position;
        private boolean hasCommonTimes;
        private int cellStart;

        public boolean isTombstone;
        public long timestamp;
        public long localDeletionTime;
        public int ttl;
        public int pathStart;
        public int pathLength;
        public int valueStart;
        public int valueLength;

        private Reader(PackedCells cells, boolean readsTimes)
        {
            this.readsTimes = readsTimes;
            this.cells = cells;
            this.data = cells.data;
            this.path = data.duplicate();
            this.pathLengthOfAll = LENGTHS[cells.code(PATH_LENGTH_SHIFT)];
            this.valueLengthOfAll = LENGTHS[cells.code(0)];
            this.remaining = cells.count;
            this.position = cells.start;
            if (cells.hasOnlyRowTimes())
            {
                hasCommonTimes = true;
                timestamp = cells.rowTimes.timestamp();
                ttl = cells.rowTimes.ttl();
                localDeletionTime = cells.rowTimes.localExpirationTime();
            }
        }

        /// Goes to the next cell that is not deleted, or returns false if there is none.
        public boolean next()
        {
            while (remaining > 0)
            {
                --remaining;
                readCell();
                if (timestamp > cells.deletedUpTo || cells.deletedUpTo == Long.MIN_VALUE)
                    return true;
            }
            if (position != data.limit())
                throw invalid("Packed cells with " + (data.limit() - position) + " bytes after the last cell");
            return false;
        }

        private void readCell()
        {
            cellStart = position;
            if (!hasCommonTimes)
            {
                readTimes();
                if (hasCommonTimes)
                    cellStart = position;
            }
            pathLength = pathLengthOfAll >= 0 ? pathLengthOfAll : readLength();
            pathStart = skip(pathLength);
            valueLength = valueLengthOfAll >= 0 ? valueLengthOfAll : readValueLength();
            valueStart = skip(valueLength);
        }

        /// Where the cell starts, for [#goTo].
        int cellStart()
        {
            return cellStart;
        }

        /// Goes to a cell that this was at before. [#next] cannot be used after that.
        void goTo(int cellStart)
        {
            position = cellStart;
            readCell();
        }

        private void readTimes()
        {
            if (position >= data.limit())
                throw invalid("Packed cells end before a cell");
            int header = data.get(position++) & 0xFF;
            hasCommonTimes = (header & IS_COMMON_HEADER) != 0;
            if (hasCommonTimes && position - 1 != cells.start)
                throw invalid("Packed cells with common times after the first cell");
            header &= ~IS_COMMON_HEADER;
            if (TrieCellCodec.type(header) != TrieCellCodec.TYPE_CELL)
                throw invalid("Invalid header of a packed cell: " + header);
            if (!readsTimes)
            {
                for (int times = TrieCellCodec.timeCount(header); times > 0; --times)
                    readVInt();
                return;
            }
            isTombstone = (header & TrieCellCodec.IS_DELETED) != 0;
            boolean isExpiring = (header & TrieCellCodec.IS_EXPIRING) != 0;
            try
            {
                TrieCellCodec.checkFlags(header);
                if ((header & TrieCellCodec.HAS_ROW_TIMES) != 0)
                {
                    LivenessInfo rowTimes = cells.rowTimes;
                    TrieCellCodec.checkRowTimes(rowTimes != null);
                    timestamp = rowTimes.timestamp();
                    ttl = isTombstone ? CellData.NO_TTL : rowTimes.ttl();
                    localDeletionTime = isTombstone ? decodeDeletionTime(readVInt()) : rowTimes.localExpirationTime();
                    return;
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            boolean hasTimes = (header & TrieCellCodec.HAS_TIMES) != 0;
            timestamp = cells.stats.minTimestamp + (hasTimes ? VIntCoding.decodeZigZag64(readVInt()) : 0);
            long deletionTime = (isTombstone || isExpiring) && hasTimes ? readVInt() : 0;
            ttl = isExpiring ? cells.stats.minTTL + (hasTimes ? (int) VIntCoding.decodeZigZag64(readVInt()) : 0) : CellData.NO_TTL;
            // An expiring cell without a TTL would be read as a deleted one.
            if (isExpiring && ttl <= 0)
                throw invalid("Invalid TTL: " + ttl);
            localDeletionTime = isTombstone || isExpiring ? decodeDeletionTime(deletionTime) : CellData.NO_DELETION_TIME;
        }

        private long decodeDeletionTime(long encoded)
        {
            return TrieCellCodec.decodeLocalDeletionTime(cells.stats.minLocalDeletionTime + VIntCoding.decodeZigZag64(encoded), ttl, cells.helper);
        }

        private long readVInt()
        {
            if (position >= data.limit())
                throw invalid("Packed cells end before a number");
            int first = data.get(position);
            if (first >= 0)
            {
                position++;
                return first;
            }
            int size = 1 + VIntCoding.numberOfExtraBytesToRead(first);
            if (size > data.limit() - position)
                throw invalid("Packed cells end in a number");
            long value = VIntCoding.getUnsignedVInt(data, position);
            position += size;
            return value;
        }

        private int readLength()
        {
            long length = readVInt();
            if (length < 0 || length > Integer.MAX_VALUE)
                throw invalid("Invalid length in packed cells: " + length);
            return (int) length;
        }

        private int readValueLength()
        {
            int length = readLength();
            int maxValueSize = DatabaseDescriptor.getMaxValueSize();
            if (length > maxValueSize)
                throw invalid("Cell value size " + length + " exceeds max_value_size " + maxValueSize);
            return length;
        }

        /// Moves over the next `length` bytes and returns where they start.
        private int skip(int length)
        {
            int from = position;
            if (length > data.limit() - from)
                throw invalid("Packed cells end in a cell");
            position = from + length;
            return from;
        }

        private static UncheckedIOException invalid(String message)
        {
            return new UncheckedIOException(new IOException(message));
        }

        /// The buffer that `pathStart` and `valueStart` are positions in.
        public ByteBuffer data()
        {
            return data;
        }

        /// The path of the cell, valid until [#next] is called.
        public ByteBuffer path()
        {
            path.limit(pathStart + pathLength).position(pathStart);
            return path;
        }

        public ByteBuffer pathSlice()
        {
            return slice(pathStart, pathLength);
        }

        public ByteBuffer valueSlice()
        {
            return slice(valueStart, valueLength);
        }

        private ByteBuffer slice(int from, int length)
        {
            if (length == 0)
                return ByteBufferUtil.EMPTY_BYTE_BUFFER;
            ByteBuffer slice = data.duplicate();
            slice.limit(from + length).position(from);
            return slice;
        }

        public CellData<?, ?> cell()
        {
            return new BufferCellData(valueSlice(), timestamp, localDeletionTime, ttl, false);
        }

        public Cell<?> toCell(ColumnMetadata column)
        {
            return toCell(column, CellPath.create(pathSlice()), false);
        }

        /// The cell with its path, and without its value if `skipsValue` is set.
        public Cell<?> toCell(ColumnMetadata column, CellPath cellPath, boolean skipsValue)
        {
            return new BufferCell(column, timestamp, ttl, localDeletionTime, skipsValue ? ByteBufferUtil.EMPTY_BYTE_BUFFER : valueSlice(), cellPath);
        }

        /// The size of the cell as [Cell#dataSize] has it.
        public int dataSize()
        {
            return CELL_TIMES_SIZE + pathLength + valueLength;
        }
    }

    /// The size of the timestamp, TTL and local deletion time of a cell, see [CellData#dataSize].
    public static final int CELL_TIMES_SIZE = Long.BYTES + Integer.BYTES + Long.BYTES;
}
