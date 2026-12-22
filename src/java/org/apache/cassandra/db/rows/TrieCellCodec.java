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
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Shared encoder and decoder for live-branch cell and liveness payloads across trie partition updates,
/// trie SSTables, trie read responses, and coordinator resolvers.
public final class TrieCellCodec
{
    // Tags 0..3 are unused (3 is reserved).
    public static final int TYPE_LIVENESS = 4;
    public static final int TYPE_COMPLEX_MARKER = 5;
    public static final int TYPE_PARTITION_MARKER = 6;
    public static final int TYPE_TRIE_TOMBSTONE_MARKER = 7;
    public static final int TYPE_EMPTY_LIVENESS = 8;
    public static final int TYPE_CELL = 9;
    /// The root of a partition whose live content is encoded against [EncodingStats] of its own, which come first in the
    /// payload. What follows them is only for the reader of the sstable the partition is from.
    public static final int TYPE_PARTITION_DATA = 10;

    public static final int CELL_IS_DELETED = 0x01;
    public static final int CELL_IS_EXPIRING = 0x02;

    /// The most a cell payload adds to its value: the tag, the flags, and the timestamp, local deletion time and TTL
    /// as variable-length integers.
    public static final int MAX_CELL_OVERHEAD = 1 + 1 + 3 * VIntCoding.MAX_SIZE;

    private TrieCellCodec()
    {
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
        boolean isDeleted = cell.isTombstone();
        boolean isExpiring = cell.isExpiring();
        int flags = 0;
        if (isDeleted)
            flags |= CELL_IS_DELETED;
        else if (isExpiring)
            flags |= CELL_IS_EXPIRING;
        out.writeByte(flags);

        header.writeTimestamp(cell.timestamp(), out);
        if (isDeleted || isExpiring)
            header.writeLocalDeletionTime(cell.localDeletionTime(), out);
        if (isExpiring)
            header.writeTTL(cell.ttl(), out);
        cell.accessor().write(cell.value(), out);
    }

    public static CellData<?, ?> deserializeCell(DataInputPlus in,
                                                 long end,
                                                 SerializationHeader header,
                                                 @Nullable DeserializationHelper desHelper,
                                                 boolean isCounterTable,
                                                 boolean zeroCopyValueSlices,
                                                 boolean strictFlagsAndMaxValueSize) throws IOException
    {
        int flags = in.readUnsignedByte();
        if (strictFlagsAndMaxValueSize && (flags & ~(CELL_IS_DELETED | CELL_IS_EXPIRING)) != 0)
            throw new IOException("Invalid trie cell flags: " + flags);
        boolean isDeleted = (flags & CELL_IS_DELETED) != 0;
        boolean isExpiring = (flags & CELL_IS_EXPIRING) != 0;
        if (strictFlagsAndMaxValueSize && isDeleted && isExpiring)
            throw new IOException("Invalid trie cell flags (both deleted and expiring): " + flags);
        boolean isCounter = isCounterTable && !isDeleted;

        long timestamp = header.readTimestamp(in);
        long localDeletionTime = isDeleted || isExpiring ? header.readLocalDeletionTime(in, MessagingService.VERSION_DS_21) : CellData.NO_DELETION_TIME;
        int ttl = isExpiring ? header.readTTL(in) : CellData.NO_TTL;
        if (ttl < 0)
            throw new IOException("Invalid TTL: " + ttl);

        long valueLength = end - OnDiskCursor.position(in);
        if (valueLength < 0)
            throw new IOException("Cell read " + -valueLength + " bytes past the end of its payload");
        if (strictFlagsAndMaxValueSize)
        {
            int maxValueSize = DatabaseDescriptor.getMaxValueSize();
            if (valueLength > maxValueSize)
                throw new IOException("Cell value size " + valueLength + " exceeds max_value_size " + maxValueSize);
        }
        ByteBuffer value = zeroCopyValueSlices && !isCounter
                           ? OnDiskCursor.readSliceOrCopy(in, (int) valueLength)
                           : ByteBufferUtil.read(in, (int) valueLength);
        if (isCounter && valueLength > 0 && desHelper != null)
            value = desHelper.maybeClearCounterValue(value, ByteBufferAccessor.instance);

        if (desHelper != null)
            localDeletionTime = Cell.decodeLocalDeletionTime(localDeletionTime, ttl, desHelper);
        else if (localDeletionTime < 0)
            localDeletionTime = CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime);
        return new BufferCellData(value, timestamp, localDeletionTime, ttl, isCounter);
    }

    public static void serializeLiveness(LivenessInfo info, SerializationHeader header, DataOutputPlus out) throws IOException
    {
        if (info.isEmpty())
        {
            out.writeByte(TYPE_EMPTY_LIVENESS);
            return;
        }
        out.writeByte(TYPE_LIVENESS);
        boolean isExpiring = info.isExpiring();
        out.writeBoolean(isExpiring);
        header.writeTimestamp(info.timestamp(), out);
        if (isExpiring)
        {
            header.writeTTL(info.ttl(), out);
            header.writeLocalDeletionTime(info.localExpirationTime(), out);
        }
    }

    public static LivenessInfo deserializeLiveness(DataInputPlus in,
                                                   SerializationHeader header,
                                                   @Nullable DeserializationHelper desHelper,
                                                   boolean normalizeNegativeLocalExp) throws IOException
    {
        boolean isExpiring = in.readBoolean();
        long ts = header.readTimestamp(in);
        if (ts == LivenessInfo.NO_TIMESTAMP)
            throw new IOException("Empty liveness under the tag of a non-empty one");
        if (isExpiring)
        {
            int ttl = header.readTTL(in);
            long localExp = header.readLocalDeletionTime(in, MessagingService.VERSION_DS_21);
            if (desHelper != null)
                localExp = Cell.decodeLocalDeletionTime(localExp, ttl, desHelper);
            else if (normalizeNegativeLocalExp && localExp < 0)
                localExp = CellData.deletionTimeUnsignedIntegerToLong((int) localExp);
            return LivenessInfo.withExpirationTime(ts, ttl, localExp);
        }
        return LivenessInfo.create(ts, 0);
    }

    /// Allocation-free reusable decoder for live-trie payloads. Populates its fields on every
    /// [#deserialize(DataInputPlus, int)] call using zero-copy value slices when backed by a buffer.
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
            type = in.readByte();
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
                    boolean isExpiringLiveness = in.readBoolean();
                    isExpiring = isExpiringLiveness;
                    timestamp = in.readUnsignedVInt() + stats.minTimestamp;
                    ttl = LivenessInfo.NO_TTL;
                    localDeletionTime = LivenessInfo.NO_EXPIRATION_TIME;
                    if (isExpiringLiveness)
                    {
                        ttl = in.readUnsignedVInt32() + stats.minTTL;
                        localDeletionTime = readLocalDeletionTime(in);
                    }
                    break;
                case TYPE_CELL:
                    int flags = in.readUnsignedByte();
                    isTombstone = (flags & CELL_IS_DELETED) != 0;
                    isExpiring = (flags & CELL_IS_EXPIRING) != 0;
                    timestamp = in.readUnsignedVInt() + stats.minTimestamp;
                    localDeletionTime = isTombstone || isExpiring ? readLocalDeletionTime(in) : CellData.NO_DELETION_TIME;
                    ttl = isExpiring ? in.readUnsignedVInt32() + stats.minTTL : CellData.NO_TTL;
                    long remaining = length - (OnDiskCursor.position(in) - start);
                    if (remaining < 0)
                        throw new IOException("Cell read " + -remaining + " bytes past the end of its payload");
                    valueSlice = OnDiskCursor.readSliceOrCopy(in, (int) remaining);
                    break;
                default:
                    throw new IOException("Unexpected live trie content type tag: " + type);
            }
            checkReadToEnd(in, start, length);
            return this;
        }

        private long readLocalDeletionTime(DataInputPlus in) throws IOException
        {
            long ldt = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
            return ldt < 0 ? CellData.deletionTimeUnsignedIntegerToLong((int) ldt) : ldt;
        }
    }
}
