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
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Encoder and decoder of the payloads of the live branch in trie SSTables and trie read responses.
///
/// A payload starts with a byte that says what it is. For a cell and a liveness that is a type and some of the flags below
/// it. With [#HAS_TIMES], these follow as variable-length integers: the difference of the timestamp to the minimum of the
/// [EncodingStats], and if they are deleted or expiring the one of the local deletion time and if they are expiring the one
/// of the TTL. Without it, all of them are the minimum. The rest of the payload of a cell is its value.
public final class TrieCellCodec
{
    public static final int TYPE_COMPLEX_MARKER = 5;
    public static final int TYPE_PARTITION_MARKER = 6;
    public static final int TYPE_TRIE_TOMBSTONE_MARKER = 7;
    public static final int TYPE_EMPTY_LIVENESS = 8;
    /// The root of a partition whose live content is encoded against [EncodingStats] of its own, which come first in the
    /// payload. What follows them is only for the reader of the sstable the partition is from.
    public static final int TYPE_PARTITION_DATA = 10;

    // The types that are combined with flags, which take the bits below them.
    public static final int TYPE_LIVENESS = 0x20;
    public static final int TYPE_CELL = 0x40;

    private static final int IS_DELETED = 0x01;
    private static final int IS_EXPIRING = 0x02;
    private static final int HAS_TIMES = 0x04;
    private static final int KNOWN_FLAGS = IS_DELETED | IS_EXPIRING | HAS_TIMES;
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
        return header <= FLAGS_MASK ? header : header & ~FLAGS_MASK;
    }

    /// The type of a payload.
    public static int type(ByteBuffer payload)
    {
        return type(payload.get(payload.position()) & 0xFF);
    }

    /// The number of bytes before the value in the payload of a cell.
    public static int cellHeaderLength(ByteBuffer payload) throws IOException
    {
        int header = payload.get(payload.position());
        int length = 1;
        if ((header & HAS_TIMES) != 0)
        {
            for (int times = (header & IS_EXPIRING) != 0 ? 3 : (header & IS_DELETED) != 0 ? 2 : 1; times > 0; --times)
            {
                int size = VIntCoding.computeUnsignedVIntSize(payload, payload.position() + length, payload.limit());
                if (size < 0 || length + size > payload.remaining())
                    throw new IOException("Cell payload of " + payload.remaining() + " bytes is too short for its header");
                length += size;
            }
        }
        return length;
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

    public static <V> void serializeCell(CellData<V, ?> cell, SerializationHeader header, DataOutputPlus out) throws IOException
    {
        writeHeader(TYPE_CELL, cell.isTombstone(), cell.timestamp(), cell.localDeletionTime(), cell.ttl(), header, out);
        cell.accessor().write(cell.value(), out);
    }

    public static void serializeLiveness(LivenessInfo info, SerializationHeader header, DataOutputPlus out) throws IOException
    {
        if (info.isEmpty())
            out.writeByte(TYPE_EMPTY_LIVENESS);
        else
            writeHeader(TYPE_LIVENESS, false, info.timestamp(), info.localExpirationTime(), info.ttl(), header, out);
    }

    private static void writeHeader(int type,
                                    boolean isDeleted,
                                    long timestamp,
                                    long localDeletionTime,
                                    int ttl,
                                    SerializationHeader header,
                                    DataOutputPlus out) throws IOException
    {
        EncodingStats stats = header.stats();
        boolean isExpiring = !isDeleted && ttl != CellData.NO_TTL;
        boolean hasTimes = timestamp != stats.minTimestamp
                           || ((isDeleted || isExpiring) && localDeletionTime != stats.minLocalDeletionTime)
                           || (isExpiring && ttl != stats.minTTL);
        out.writeByte(type | (isDeleted ? IS_DELETED : 0) | (isExpiring ? IS_EXPIRING : 0) | (hasTimes ? HAS_TIMES : 0));
        if (!hasTimes)
            return;
        header.writeTimestamp(timestamp, out);
        if (isDeleted || isExpiring)
            header.writeLocalDeletionTime(localDeletionTime, out);
        if (isExpiring)
            header.writeTTL(ttl, out);
    }

    /// Reads the rest of a cell that starts with the unsigned byte `header` and ends at the position `end`. Its value is a
    /// slice of the data if `zeroCopyValueSlices` is set and it is in one buffer.
    public static CellData<?, ?> deserializeCell(int header,
                                                 DataInputPlus in,
                                                 long end,
                                                 EncodingStats stats,
                                                 @Nullable DeserializationHelper desHelper,
                                                 boolean isCounterTable,
                                                 boolean zeroCopyValueSlices) throws IOException
    {
        checkFlags(header);
        long timestamp = readTimestamp(header, in, stats);
        long localDeletionTime = readLocalDeletionTime(header, in, stats);
        int ttl = readTTL(header, in, stats);
        localDeletionTime = decodeLocalDeletionTime(localDeletionTime, ttl, desHelper);

        int valueLength = valueLength(in, end);
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        if (valueLength > maxValueSize)
            throw new IOException("Cell value size " + valueLength + " exceeds max_value_size " + maxValueSize);
        boolean isCounter = isCounterTable && (header & IS_DELETED) == 0;
        ByteBuffer value = zeroCopyValueSlices && !isCounter ? OnDiskCursor.readSliceOrCopy(in, valueLength)
                                                             : ByteBufferUtil.read(in, valueLength);
        if (isCounter && valueLength > 0 && desHelper != null)
            value = desHelper.maybeClearCounterValue(value, ByteBufferAccessor.instance);
        return new BufferCellData(value, timestamp, localDeletionTime, ttl, isCounter);
    }

    /// Reads the rest of a liveness of [#TYPE_LIVENESS] that starts with the unsigned byte `header`.
    public static LivenessInfo deserializeLiveness(int header,
                                                   DataInputPlus in,
                                                   EncodingStats stats,
                                                   @Nullable DeserializationHelper desHelper) throws IOException
    {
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

    private static void checkFlags(int header) throws IOException
    {
        int flags = header & FLAGS_MASK;
        if ((flags & ~KNOWN_FLAGS) != 0)
            throw new IOException("Invalid trie cell flags: " + flags);
        if ((flags & IS_DELETED) != 0 && ((flags & IS_EXPIRING) != 0 || type(header) == TYPE_LIVENESS))
            throw new IOException("Invalid trie cell flags (deleted and expiring, or a deleted liveness): " + flags);
    }

    // What follows the first byte of a cell or liveness, in this order.

    private static long readTimestamp(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        return stats.minTimestamp + ((header & HAS_TIMES) != 0 ? in.readUnsignedVInt() : 0);
    }

    private static long readLocalDeletionTime(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        if ((header & (IS_DELETED | IS_EXPIRING)) == 0)
            return CellData.NO_DELETION_TIME;
        return stats.minLocalDeletionTime + ((header & HAS_TIMES) != 0 ? in.readUnsignedVInt32() : 0);
    }

    private static int readTTL(int header, DataInputPlus in, EncodingStats stats) throws IOException
    {
        if ((header & IS_EXPIRING) == 0)
            return CellData.NO_TTL;
        int ttl = stats.minTTL + ((header & HAS_TIMES) != 0 ? in.readUnsignedVInt32() : 0);
        if (ttl < 0)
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

    private static long decodeLocalDeletionTime(long localDeletionTime, int ttl, @Nullable DeserializationHelper desHelper)
    {
        if (desHelper != null)
            return Cell.decodeLocalDeletionTime(localDeletionTime, ttl, desHelper);
        return localDeletionTime < 0 ? CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime) : localDeletionTime;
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

        public ReusableDecoder(EncodingStats stats)
        {
            this.trieStats = stats;
            this.stats = stats;
        }

        @Override
        public ReusableDecoder deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            int header = in.readUnsignedByte();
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
                    isEmptyLiveness = true;
                    timestamp = LivenessInfo.NO_TIMESTAMP;
                    ttl = LivenessInfo.NO_TTL;
                    localDeletionTime = LivenessInfo.NO_EXPIRATION_TIME;
                    break;
                case TYPE_LIVENESS:
                    isEmptyLiveness = false;
                    readTimes(header, in);
                    break;
                case TYPE_CELL:
                    readTimes(header, in);
                    valueSlice = OnDiskCursor.readSliceOrCopy(in, valueLength(in, start + length));
                    break;
                default:
                    throw new IOException("Unexpected live trie content type tag: " + type);
            }
            checkReadToEnd(in, start, length);
            return this;
        }

        private void readTimes(int header, DataInputPlus in) throws IOException
        {
            checkFlags(header);
            isTombstone = (header & IS_DELETED) != 0;
            isExpiring = (header & IS_EXPIRING) != 0;
            timestamp = readTimestamp(header, in, stats);
            long encodedLocalDeletionTime = readLocalDeletionTime(header, in, stats);
            ttl = readTTL(header, in, stats);
            localDeletionTime = decodeLocalDeletionTime(encodedLocalDeletionTime, ttl, null);
        }
    }
}
