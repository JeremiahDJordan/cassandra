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
import java.nio.ByteBuffer;

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Encoder and decoder of the payloads of the live branch in trie SSTables and trie read responses.
///
/// A payload starts with a byte that says what it is. For a cell and a liveness that is a type and some of the flags below
/// it. With [#HAS_TIMES], these follow as signed variable-length integers: the difference of the timestamp to the one of the
/// [EncodingStats], and if they are deleted or expiring the one of the local deletion time and if they are expiring the one
/// of the TTL. Without it, all of them are those of the stats, which need not be the lowest. The rest of the payload of a
/// cell is its value.
///
/// With [#HAS_ROW_TIMES] instead, a cell has the times of its row, which are those of the liveness of the row, and expires if
/// the row does. A deleted cell only has the timestamp in common with the row, and its local deletion time follows. The
/// cells of a row without a liveness can also have times in common, so such a row has a payload of [#TYPE_LIVENESS] with
/// [#IS_DELETED], which holds only these times.
public final class TrieCellCodec
{
    public static final int TYPE_COMPLEX_MARKER = 5;
    public static final int TYPE_PARTITION_MARKER = 6;
    public static final int TYPE_EMPTY_LIVENESS = 8;
    /// The root of a partition whose live content is encoded against [EncodingStats] of its own, which come first in the
    /// payload. What follows them is only for the reader of the sstable the partition is from.
    public static final int TYPE_PARTITION_DATA = 10;

    // The types that are combined with flags, which take the bits below them.
    public static final int TYPE_LIVENESS = 0x20;
    public static final int TYPE_CELL = 0x40;
    /// The cells of a complex column in one payload, see [PackedCells].
    public static final int TYPE_PACKED_CELLS = 0x80;

    static final int IS_DELETED = 0x01;
    static final int IS_EXPIRING = 0x02;
    static final int HAS_TIMES = 0x04;
    static final int HAS_ROW_TIMES = 0x08;
    /// The first byte of the payload of a live cell with the times of its row. The writers leave it out in the leaves of the
    /// trie (see [org.apache.cassandra.db.tries.OnDiskTrieWriter.DataSerializer#serializeLeaf]).
    public static final int LIVE_CELL_WITH_ROW_TIMES = TYPE_CELL | HAS_ROW_TIMES;
    private static final int KNOWN_FLAGS = IS_DELETED | IS_EXPIRING | HAS_TIMES | HAS_ROW_TIMES;
    private static final int FLAGS_MASK = 0x1F;

    /// The most a cell payload adds to its value: the type with the flags, and the timestamp, local deletion time and TTL
    /// as variable-length integers.
    public static final int MAX_CELL_OVERHEAD = 1 + 3 * VIntCoding.MAX_SIZE;

    private TrieCellCodec()
    {
    }

    /// The type of a payload that starts with the unsigned byte `header`.
    public static int type(int header)
    {
        if (header <= FLAGS_MASK)
            return header;
        if (header >= TYPE_PACKED_CELLS)
            return TYPE_PACKED_CELLS;
        int type = header & ~FLAGS_MASK;
        return type == TYPE_LIVENESS && (header & IS_DELETED) != 0 ? TYPE_EMPTY_LIVENESS : type;
    }

    /// The type of a payload.
    public static int type(ByteBuffer payload)
    {
        return type(payload.get(payload.position()) & 0xFF);
    }

    /// The number of bytes before the value in the payload of a cell.
    public static int cellHeaderLength(ByteBuffer payload) throws IOException
    {
        int length = 1;
        for (int times = timeCount(payload.get(payload.position())); times > 0; --times)
        {
            int size = VIntCoding.computeUnsignedVIntSize(payload, payload.position() + length, payload.limit());
            if (size < 0 || length + size > payload.remaining())
                throw new IOException("Cell payload of " + payload.remaining() + " bytes is too short for its header");
            length += size;
        }
        return length;
    }

    /// Reads what is between the unsigned byte `header`, which the payload of a cell starts with, and the value.
    public static void skipTimes(int header, DataInputPlus in) throws IOException
    {
        for (int times = timeCount(header); times > 0; --times)
            in.readUnsignedVInt();
    }

    /// The size of the liveness in a payload that starts with the unsigned byte `header`, as [LivenessInfo#dataSize] has it.
    public static int livenessDataSize(int header)
    {
        boolean isExpiring = type(header) == TYPE_LIVENESS && (header & IS_EXPIRING) != 0;
        return isExpiring ? Long.BYTES + Integer.BYTES + Long.BYTES : Long.BYTES;
    }

    static int timeCount(int header)
    {
        if ((header & HAS_TIMES) != 0)
            return (header & IS_EXPIRING) != 0 ? 3 : (header & IS_DELETED) != 0 ? 2 : 1;
        return (header & HAS_ROW_TIMES) != 0 && (header & IS_DELETED) != 0 ? 1 : 0;
    }

    /// The longest payload of a valid cell or liveness, from `max_value_size`.
    public static int maxPayloadLength()
    {
        return (int) Math.min(Integer.MAX_VALUE, (long) DatabaseDescriptor.getMaxValueSize() + MAX_CELL_OVERHEAD);
    }

    public static void checkReadToEnd(DataInputPlus in, long start, int length) throws IOException
    {
        long read = OnDiskCursor.position(in) - start;
        if (read != length)
            throw new IOException("Read " + read + " bytes of a payload of " + length);
    }

    /// Whether the times of `cell` take space in its payload unless it has them from its row.
    public static boolean hasTimes(CellData<?, ?> cell, EncodingStats stats)
    {
        return hasTimes(cell.isTombstone(), cell.timestamp(), cell.localDeletionTime(), cell.ttl(), stats);
    }

    static boolean hasTimes(boolean isDeleted, long timestamp, long localDeletionTime, int ttl, EncodingStats stats)
    {
        boolean isExpiring = !isDeleted && ttl != CellData.NO_TTL;
        return timestamp != stats.minTimestamp
               || ((isDeleted || isExpiring) && localDeletionTime != stats.minLocalDeletionTime)
               || (isExpiring && ttl != stats.minTTL);
    }

    /// The times of `cell` in the form of a liveness, for the other cells of its row.
    public static LivenessInfo times(CellData<?, ?> cell)
    {
        return cell.isTombstone() ? LivenessInfo.create(cell.timestamp(), 0)
                                  : LivenessInfo.withExpirationTime(cell.timestamp(), cell.ttl(), cell.localDeletionTime());
    }

    private static boolean hasTimesOf(@Nullable LivenessInfo rowTimes, boolean isDeleted, long timestamp, long localDeletionTime, int ttl)
    {
        if (rowTimes == null || rowTimes.isEmpty() || timestamp != rowTimes.timestamp())
            return false;
        return isDeleted
               || (ttl == rowTimes.ttl()
                   && (ttl == CellData.NO_TTL || localDeletionTime == rowTimes.localExpirationTime()));
    }

    /// Whether nothing but the value of a cell follows the first byte of its payload when it is written with
    /// [#serializeCell], as that byte is [#LIVE_CELL_WITH_ROW_TIMES].
    public static boolean isLiveCellWithRowTimes(CellData<?, ?> cell, @Nullable LivenessInfo rowTimes)
    {
        return !cell.isTombstone() && hasTimesOf(rowTimes, false, cell.timestamp(), cell.localDeletionTime(), cell.ttl());
    }

    /// Writes a cell of a row whose payload will have `rowTimes`, or null if it is not known.
    public static <V> void serializeCell(CellData<V, ?> cell,
                                         @Nullable LivenessInfo rowTimes,
                                         EncodingStats stats,
                                         DataOutputPlus out) throws IOException
    {
        serializeCellHeader(0, cell.isTombstone(), cell.timestamp(), cell.localDeletionTime(), cell.ttl(), rowTimes, stats, out);
        cell.accessor().write(cell.value(), out);
    }

    /// Writes what comes before the value of a cell. `extraFlags` are added to those of the cell.
    static void serializeCellHeader(int extraFlags,
                                    boolean isDeleted,
                                    long timestamp,
                                    long localDeletionTime,
                                    int ttl,
                                    @Nullable LivenessInfo rowTimes,
                                    EncodingStats stats,
                                    DataOutputPlus out) throws IOException
    {
        // A live cell takes the times of its row even if they take no space, so that it does not depend on the stats.
        if ((!isDeleted || hasTimes(true, timestamp, localDeletionTime, ttl, stats))
            && hasTimesOf(rowTimes, isDeleted, timestamp, localDeletionTime, ttl))
        {
            out.writeByte(LIVE_CELL_WITH_ROW_TIMES | extraFlags | (isDeleted ? IS_DELETED : 0));
            if (isDeleted)
                writeLocalDeletionTime(localDeletionTime, stats, out);
        }
        else
        {
            writeHeader(TYPE_CELL | extraFlags, isDeleted, timestamp, localDeletionTime, ttl, stats, out);
        }
    }

    /// Writes `cells` for a row whose payload will have `rowTimes`, or null if it is not known.
    public static void serializePackedCells(PackedCellsBuilder cells,
                                            @Nullable LivenessInfo rowTimes,
                                            EncodingStats stats,
                                            DataOutputPlus out) throws IOException
    {
        cells.writeTo(out, rowTimes, stats);
    }

    /// Reads the rest of a payload of [#TYPE_PACKED_CELLS], for what the parameters are see [#deserializeCell]. The cells are in a
    /// slice of the data if `zeroCopy` is set and it is in one buffer.
    public static PackedCells deserializePackedCells(int header,
                                                     DataInputPlus in,
                                                     long end,
                                                     EncodingStats stats,
                                                     @Nullable LivenessInfo rowTimes,
                                                     @Nullable DeserializationHelper desHelper,
                                                     boolean zeroCopy) throws IOException
    {
        int length = valueLength(in, end);
        ByteBuffer cells = zeroCopy ? OnDiskCursor.readSliceOrCopy(in, length) : ByteBufferUtil.read(in, length);
        return new PackedCells(header, cells, stats, rowTimes, desHelper);
    }

    /// Writes the liveness of a row. If it is empty, `cellTimes` are the times that cells of the row were written with, or
    /// empty or null if there are none.
    public static void serializeLiveness(LivenessInfo info,
                                         @Nullable LivenessInfo cellTimes,
                                         EncodingStats stats,
                                         DataOutputPlus out) throws IOException
    {
        if (!info.isEmpty())
            writeHeader(TYPE_LIVENESS, false, info.timestamp(), info.localExpirationTime(), info.ttl(), stats, out);
        else if (cellTimes != null && !cellTimes.isEmpty())
            writeHeader(TYPE_LIVENESS | IS_DELETED, false, cellTimes.timestamp(), cellTimes.localExpirationTime(), cellTimes.ttl(), stats, out);
        else
            out.writeByte(TYPE_EMPTY_LIVENESS);
    }

    private static void writeHeader(int type,
                                    boolean isDeleted,
                                    long timestamp,
                                    long localDeletionTime,
                                    int ttl,
                                    EncodingStats stats,
                                    DataOutputPlus out) throws IOException
    {
        boolean isExpiring = !isDeleted && ttl != CellData.NO_TTL;
        boolean hasTimes = hasTimes(isDeleted, timestamp, localDeletionTime, ttl, stats);
        out.writeByte(type | (isDeleted ? IS_DELETED : 0) | (isExpiring ? IS_EXPIRING : 0) | (hasTimes ? HAS_TIMES : 0));
        if (!hasTimes)
            return;
        out.writeVInt(timestamp - stats.minTimestamp);
        if (isDeleted || isExpiring)
            writeLocalDeletionTime(localDeletionTime, stats, out);
        if (isExpiring)
            out.writeVInt32(ttl - stats.minTTL);
    }

    private static void writeLocalDeletionTime(long localDeletionTime, EncodingStats stats, DataOutputPlus out) throws IOException
    {
        out.writeVInt32((int) (localDeletionTime - stats.minLocalDeletionTime));
    }

    /// Reads the rest of a cell that starts with the unsigned byte `header` and ends at the position `end`. `rowTimes` are
    /// what [#deserializeRowTimes] gave for its row, or null if it has none. The value of the cell is a slice of the data if
    /// `zeroCopyValueSlices` is set and it is in one buffer. If `currentCell` is given, the cell is that, which leaves the value
    /// unread. It must not be given for counter tables. The header is not checked if the data is `crcVerified`.
    public static CellData<?, ?> deserializeCell(int header,
                                                 DataInputPlus in,
                                                 long end,
                                                 EncodingStats stats,
                                                 @Nullable LivenessInfo rowTimes,
                                                 @Nullable DeserializationHelper desHelper,
                                                 boolean isCounterTable,
                                                 boolean zeroCopyValueSlices,
                                                 @Nullable CurrentCellData currentCell,
                                                 boolean crcVerified) throws IOException
    {
        if (!crcVerified)
            checkFlags(header);
        long timestamp;
        long localDeletionTime;
        int ttl;
        if ((header & HAS_ROW_TIMES) != 0)
        {
            // A wrong position in an index, which has no checksums, can lead to a cell without its row.
            checkRowTimes(rowTimes != null);
            timestamp = rowTimes.timestamp();
            boolean isDeleted = (header & IS_DELETED) != 0;
            ttl = isDeleted ? CellData.NO_TTL : rowTimes.ttl();
            localDeletionTime = isDeleted ? decodeLocalDeletionTime(readDeletionTimeOfRowCell(in, stats), ttl, desHelper)
                                          : rowTimes.localExpirationTime();
        }
        else
        {
            timestamp = readTimestamp(header, in, stats);
            localDeletionTime = readLocalDeletionTime(header, in, stats);
            ttl = readTTL(header, in, stats);
            localDeletionTime = decodeLocalDeletionTime(localDeletionTime, ttl, desHelper);
        }

        int valueLength = valueLength(in, end);
        if (currentCell != null)
            return currentCell.set(in, valueLength, timestamp, CellData.deletionTimeLongToUnsignedInteger(localDeletionTime), ttl);
        checkValueLength(valueLength);
        boolean isCounter = isCounterTable && (header & IS_DELETED) == 0;
        ByteBuffer value = zeroCopyValueSlices && !isCounter ? OnDiskCursor.readSliceOrCopy(in, valueLength)
                                                             : ByteBufferUtil.read(in, valueLength);
        if (isCounter && valueLength > 0 && desHelper != null)
            value = desHelper.maybeClearCounterValue(value, ByteBufferAccessor.instance);
        return new BufferCellData(value, timestamp, localDeletionTime, ttl, isCounter);
    }

    /// Reads a live cell with the times of its row that was written without its first byte, all of which is its value of
    /// `length` bytes.
    public static CellData<?, ?> readLiveCellWithRowTimes(DataInputPlus in, int length, @Nullable LivenessInfo rowTimes, CurrentCellData currentCell) throws IOException
    {
        checkRowTimes(rowTimes != null);
        return currentCell.set(in, length, rowTimes.timestamp(), CellData.deletionTimeLongToUnsignedInteger(rowTimes.localExpirationTime()), rowTimes.ttl());
    }

    static void checkValueLength(int valueLength) throws IOException
    {
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        if (valueLength > maxValueSize)
            throw new IOException("Cell value size " + valueLength + " exceeds max_value_size " + maxValueSize);
    }

    /// Reads the rest of the payload of a row that starts with the unsigned byte `header`. Returns the times its cells can
    /// have in common with it, or null if there are none. They are the liveness of the row if its type is [#TYPE_LIVENESS].
    /// The header is not checked if the data is `crcVerified`.
    @Nullable
    public static LivenessInfo deserializeRowTimes(int header,
                                                   DataInputPlus in,
                                                   EncodingStats stats,
                                                   @Nullable DeserializationHelper desHelper,
                                                   boolean crcVerified) throws IOException
    {
        if (header == TYPE_EMPTY_LIVENESS)
            return null;
        if (!crcVerified)
            checkFlags(header);
        long timestamp = readTimestamp(header, in, stats);
        if (timestamp == LivenessInfo.NO_TIMESTAMP)
            throw new IOException("Empty liveness under the tag of a non-empty one");
        if ((header & IS_EXPIRING) == 0)
            return LivenessInfo.create(timestamp, 0);
        long localExpirationTime = readLocalDeletionTime(header, in, stats);
        int ttl = readTTL(header, in, stats);
        return LivenessInfo.withExpirationTime(timestamp, ttl, decodeLocalDeletionTime(localExpirationTime, ttl, desHelper));
    }

    static void checkFlags(int header) throws IOException
    {
        int flags = header & FLAGS_MASK;
        if ((flags & ~KNOWN_FLAGS) != 0)
            throw new IOException("Invalid trie cell flags: " + flags);
        boolean isCell = (header & TYPE_CELL) != 0;
        if (isCell ? (flags & IS_EXPIRING) != 0 && (flags & (IS_DELETED | HAS_ROW_TIMES)) != 0 || (flags & HAS_TIMES) != 0 && (flags & HAS_ROW_TIMES) != 0
                   : (flags & HAS_ROW_TIMES) != 0)
            throw new IOException("Invalid combination of trie " + (isCell ? "cell" : "liveness") + " flags: " + flags);
    }

    static void checkRowTimes(boolean hasRowTimes) throws IOException
    {
        if (!hasRowTimes)
            throw new IOException("Cell with the times of its row in a row without any");
    }

    private static long readDeletionTimeOfRowCell(DataInputPlus in, EncodingStats stats) throws IOException
    {
        return stats.minLocalDeletionTime + in.readVInt32();
    }

    // What follows the first byte of a cell or liveness, in this order.

    private static long readTimestamp(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        return stats.minTimestamp + ((header & HAS_TIMES) != 0 ? in.readVInt() : 0);
    }

    private static long readLocalDeletionTime(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        if ((header & (IS_DELETED | IS_EXPIRING)) == 0)
            return CellData.NO_DELETION_TIME;
        return stats.minLocalDeletionTime + ((header & HAS_TIMES) != 0 ? in.readVInt32() : 0);
    }

    private static int readTTL(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        if ((header & IS_EXPIRING) == 0)
            return CellData.NO_TTL;
        int ttl = stats.minTTL + ((header & HAS_TIMES) != 0 ? in.readVInt32() : 0);
        // An expiring cell without a TTL would be read as a deleted one.
        if (ttl <= 0)
            throw new IOException("Invalid TTL: " + ttl);
        return ttl;
    }

    private static int valueLength(DataInputPlus in, long end) throws IOException
    {
        long length = end - OnDiskCursor.position(in);
        if (length < 0)
            throw new IOException("Cell read " + -length + " bytes past the end of its payload");
        return (int) length;
    }

    /// `sum` is what the time is encoded against plus the difference to that, both of which are unsigned 32-bit numbers.
    static long decodeLocalDeletionTime(long sum, int ttl, @Nullable DeserializationHelper desHelper)
    {
        long localDeletionTime = CellData.deletionTimeUnsignedIntegerToLong((int) sum);
        return desHelper != null ? Cell.decodeLocalDeletionTime(localDeletionTime, ttl, desHelper) : localDeletionTime;
    }

    /// Decoder that gives the content of each payload in its fields, which [#deserialize(DataInputPlus, int)] fills without
    /// allocating anything but the value, a slice of the data where that is in one buffer.
    public static final class ReusableDecoder implements OnDiskCursor.DataDeserializer<ReusableDecoder>
    {
        private final EncodingStats trieStats;
        /// The stats of the partition last visited if it has its own, or else those of the trie.
        private EncodingStats stats;

        public int type;
        public boolean isTombstone;
        public boolean isExpiring;
        public boolean isEmptyLiveness;
        public long timestamp;
        public int ttl;
        public long localDeletionTime;
        public ByteBuffer valueSlice = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        public PackedCells packedCells;

        /// The times of the row last visited.
        private boolean hasRowTimes;
        private long rowTimestamp;
        private int rowTTL;
        private long rowLocalExpirationTime;

        public ReusableDecoder(EncodingStats stats)
        {
            this.trieStats = stats;
            this.stats = stats;
        }

        @Override
        public boolean isCompact()
        {
            return true;
        }

        @Override
        public ReusableDecoder deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            return deserialize(in.readUnsignedByte(), in, start, length);
        }

        @Override
        public ReusableDecoder deserialize(int first, DataInputPlus in, int length) throws IOException
        {
            return deserialize(first, in, OnDiskCursor.position(in) - 1, length + 1);
        }

        private ReusableDecoder deserialize(int header, DataInputPlus in, long start, int length) throws IOException
        {
            type = type(header);
            switch (type)
            {
                case TYPE_PARTITION_MARKER:
                    stats = trieStats;
                    break;
                case TYPE_COMPLEX_MARKER:
                    break;
                case TYPE_PARTITION_DATA:
                    stats = EncodingStats.serializer.deserialize(in);
                    in.skipBytesFully((int) (length - (OnDiskCursor.position(in) - start)));
                    break;
                case TYPE_EMPTY_LIVENESS:
                    readRowTimes(header, in);
                    isEmptyLiveness = true;
                    timestamp = LivenessInfo.NO_TIMESTAMP;
                    ttl = LivenessInfo.NO_TTL;
                    localDeletionTime = LivenessInfo.NO_EXPIRATION_TIME;
                    break;
                case TYPE_LIVENESS:
                    readRowTimes(header, in);
                    isEmptyLiveness = false;
                    break;
                case TYPE_CELL:
                    readTimes(header, in);
                    valueSlice = OnDiskCursor.readSliceOrCopy(in, valueLength(in, start + length));
                    break;
                case TYPE_PACKED_CELLS:
                    packedCells = deserializePackedCells(header, in, start + length, stats, rowTimes(), null, true);
                    break;
                default:
                    throw new IOException("Unexpected live trie content type tag: " + type);
            }
            checkReadToEnd(in, start, length);
            return this;
        }

        @Nullable
        private LivenessInfo rowTimes()
        {
            return hasRowTimes ? LivenessInfo.withExpirationTime(rowTimestamp, rowTTL, rowLocalExpirationTime) : null;
        }

        private void readRowTimes(int header, DataInputPlus in) throws IOException
        {
            hasRowTimes = header != TYPE_EMPTY_LIVENESS;
            if (!hasRowTimes)
                return;
            readTimes(header & ~IS_DELETED, in);
            rowTimestamp = timestamp;
            rowTTL = ttl;
            rowLocalExpirationTime = localDeletionTime;
        }

        private void readTimes(int header, DataInputPlus in) throws IOException
        {
            checkFlags(header);
            isTombstone = (header & IS_DELETED) != 0;
            isExpiring = (header & IS_EXPIRING) != 0;
            if ((header & HAS_ROW_TIMES) != 0)
            {
                checkRowTimes(hasRowTimes);
                isExpiring = !isTombstone && rowTTL != CellData.NO_TTL;
                timestamp = rowTimestamp;
                ttl = isTombstone ? CellData.NO_TTL : rowTTL;
                localDeletionTime = isTombstone ? decodeLocalDeletionTime(readDeletionTimeOfRowCell(in, stats), ttl, null)
                                                : rowLocalExpirationTime;
                return;
            }
            timestamp = readTimestamp(header, in, stats);
            long encodedLocalDeletionTime = readLocalDeletionTime(header, in, stats);
            ttl = readTTL(header, in, stats);
            localDeletionTime = decodeLocalDeletionTime(encodedLocalDeletionTime, ttl, null);
        }
    }
}
