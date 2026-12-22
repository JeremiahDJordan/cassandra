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
import java.util.Objects;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;

/// On-disk payload serializers and deserializers for [TrieTableFormat] SSTables.
///
/// Tags 4..9 match [org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer] byte-for-byte.
/// Tag 10 (`TYPE_PARTITION_DATA`) encodes [TrieTablePartitionData] at every partition root.
/// The deletion branch [MarkerSerDe] additionally supports on-disk-only [TrieTombstoneMarker.Kind#CELL] markers.
public final class TrieTableSerDe
{
    public static final int TYPE_LIVENESS = 4;
    public static final int TYPE_COMPLEX_MARKER = 5;
    public static final int TYPE_PARTITION_MARKER = 6;
    public static final int TYPE_TRIE_TOMBSTONE_MARKER = 7;
    public static final int TYPE_EMPTY_LIVENESS = 8;
    public static final int TYPE_CELL = 9;
    public static final int TYPE_PARTITION_DATA = 10;

    public static final int CELL_IS_DELETED = 0x01;
    public static final int CELL_IS_EXPIRING = 0x02;

    private TrieTableSerDe()
    {
    }

    private static void checkReadToEnd(DataInputPlus in, long start, int length) throws IOException
    {
        long read = OnDiskCursor.position(in) - start;
        if (read != length)
            throw new IOException("Read " + read + " bytes of a payload of " + length);
    }

    public static final class ContentSerDe implements OnDiskTrieWriter.DataSerializer<Object>, OnDiskCursor.DataDeserializer<Object>
    {
        private final SerializationHeader header;
        private final DeserializationHelper desHelper;
        private final boolean isCounterTable;
        private final boolean zeroCopyValueSlices;

        public ContentSerDe(SerializationHeader header)
        {
            this(header, null, false, false);
        }

        public ContentSerDe(SerializationHeader header, DeserializationHelper desHelper, boolean isCounterTable)
        {
            this(header, desHelper, isCounterTable, false);
        }

        public ContentSerDe(SerializationHeader header, DeserializationHelper desHelper, boolean isCounterTable, boolean zeroCopyValueSlices)
        {
            this.header = header;
            this.desHelper = desHelper;
            this.isCounterTable = isCounterTable;
            this.zeroCopyValueSlices = zeroCopyValueSlices && !isCounterTable;
        }

        @Override
        public void serialize(DataOutputPlus out, Object content) throws IOException
        {
            if (content instanceof CellData)
            {
                out.writeByte(TYPE_CELL);
                serializeCell((CellData<?, ?>) content, out);
                return;
            }
            if (content instanceof LivenessInfo)
            {
                serializeLiveness((LivenessInfo) content, out);
                return;
            }
            if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                out.writeByte(TYPE_COMPLEX_MARKER);
                return;
            }
            if (content instanceof TrieTablePartitionData)
            {
                out.writeByte(TYPE_PARTITION_DATA);
                serializePartitionData((TrieTablePartitionData) content, out);
                return;
            }
            if (content instanceof TrieMemtable.PartitionData)
            {
                out.writeByte(TYPE_PARTITION_DATA);
                serializePartitionData(TrieTablePartitionData.fromMemtable((TrieMemtable.PartitionData) content), out);
                return;
            }
            if (content == TrieBackedPartition.PARTITION_MARKER)
            {
                out.writeByte(TYPE_PARTITION_MARKER);
                return;
            }
            throw new IllegalArgumentException("Unknown content type in TrieTable: " + content.getClass().getName());
        }

        @Override
        public Object deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            Object content = deserializeContent(in, start + length);
            checkReadToEnd(in, start, length);
            return content;
        }

        private Object deserializeContent(DataInputPlus in, long end) throws IOException
        {
            int type = in.readByte();
            switch (type)
            {
                case TYPE_CELL:             return deserializeCell(in, end);
                case TYPE_LIVENESS:         return deserializeLiveness(in);
                case TYPE_EMPTY_LIVENESS:   return LivenessInfo.EMPTY;
                case TYPE_COMPLEX_MARKER:   return TrieBackedRow.COMPLEX_COLUMN_MARKER;
                case TYPE_PARTITION_MARKER: return TrieBackedPartition.PARTITION_MARKER;
                case TYPE_PARTITION_DATA:   return deserializePartitionData(in);
                default:                    throw new IOException("Unknown TrieTable content type tag: " + type);
            }
        }

        private void serializePartitionData(TrieTablePartitionData pd, DataOutputPlus out) throws IOException
        {
            out.writeByte(pd.flags);
            out.writeUnsignedVInt32(pd.rowCountIncludingStatic);
            out.writeUnsignedVInt32(pd.tombstoneCount);
            out.writeUnsignedVInt32(pd.totalDeletionBranchMarkers);
            if (pd.hasMaxDeletionOrExpiringTimestamp())
                out.writeLong(pd.maxDeletionOrExpiringTimestamp);
        }

        private TrieTablePartitionData deserializePartitionData(DataInputPlus in) throws IOException
        {
            int flags = in.readUnsignedByte();
            int rowCount = in.readUnsignedVInt32();
            int tombstoneCount = in.readUnsignedVInt32();
            int delMarkerCount = in.readUnsignedVInt32();
            long maxDelTs = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                            ? in.readLong()
                            : Long.MIN_VALUE;
            return new TrieTablePartitionData(flags, rowCount, tombstoneCount, delMarkerCount, maxDelTs);
        }

        private <V> void serializeCell(CellData<V, ?> cell, DataOutputPlus out) throws IOException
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

        private CellData<?, ?> deserializeCell(DataInputPlus in, long end) throws IOException
        {
            int flags = in.readUnsignedByte();
            if ((flags & ~(CELL_IS_DELETED | CELL_IS_EXPIRING)) != 0)
                throw new IOException("Invalid TrieTable cell flags: " + flags);
            boolean isDeleted = (flags & CELL_IS_DELETED) != 0;
            boolean isExpiring = (flags & CELL_IS_EXPIRING) != 0;
            if (isDeleted && isExpiring)
                throw new IOException("Invalid TrieTable cell flags (both deleted and expiring): " + flags);
            boolean isCounter = isCounterTable && !isDeleted;

            long timestamp = header.readTimestamp(in);
            long localDeletionTime = isDeleted || isExpiring ? header.readLocalDeletionTime(in, MessagingService.VERSION_DS_21) : CellData.NO_DELETION_TIME;
            int ttl = isExpiring ? header.readTTL(in) : CellData.NO_TTL;
            if (ttl < 0)
                throw new IOException("Invalid TTL: " + ttl);

            long valueLength = end - OnDiskCursor.position(in);
            if (valueLength < 0)
                throw new IOException("Cell read " + -valueLength + " bytes past the end of its payload");
            int maxValueSize = DatabaseDescriptor.getMaxValueSize();
            if (valueLength > maxValueSize)
                throw new IOException("Cell value size " + valueLength + " exceeds max_value_size " + maxValueSize);
            ByteBuffer value = zeroCopyValueSlices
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

        private void serializeLiveness(LivenessInfo info, DataOutputPlus out) throws IOException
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

        private LivenessInfo deserializeLiveness(DataInputPlus in) throws IOException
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
                else if (localExp < 0)
                    localExp = CellData.deletionTimeUnsignedIntegerToLong((int) localExp);
                return LivenessInfo.withExpirationTime(ts, ttl, localExp);
            }
            return LivenessInfo.create(ts, 0);
        }
    }

    public static final class MarkerSerDe implements OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker>, OnDiskCursor.DataDeserializer<TrieTombstoneMarker>
    {
        private static final TrieTombstoneMarker.Kind[] KINDS = TrieTombstoneMarker.Kind.values();
        private static final TrieTombstoneMarker.LevelMarker[] LEVEL_MARKERS = TrieTombstoneMarker.LevelMarker.values();

        private final EncodingStats stats;

        public MarkerSerDe(SerializationHeader header)
        {
            this(header.stats());
        }

        public MarkerSerDe(EncodingStats stats)
        {
            this.stats = stats;
        }

        @Override
        public void serialize(DataOutputPlus out, TrieTombstoneMarker marker) throws IOException
        {
            out.writeByte(TYPE_TRIE_TOMBSTONE_MARKER);
            serializeCovering(marker.leftDeletion(), out);
            serializeCovering(marker.rightDeletion(), out);
            serializeCovering(marker.pointDeletion(), out);
            TrieTombstoneMarker.LevelMarker lm = marker.levelMarker();
            assert marker.pointDeletion() == null || lm == null : "Point deletion with a level marker: " + marker;
            out.writeByte(lm == null ? 0 : lm.ordinal() + 1);
        }

        @Override
        public TrieTombstoneMarker deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            int type = in.readByte();
            if (type != TYPE_TRIE_TOMBSTONE_MARKER)
                throw new IOException("Unexpected content type tag " + type + " in a TrieTable deletion branch");
            TrieTombstoneMarker.Covering left = deserializeCovering(in);
            TrieTombstoneMarker.Covering right = deserializeCovering(in);
            TrieTombstoneMarker.Covering point = deserializeCovering(in);
            int levelCode = in.readUnsignedByte();
            checkReadToEnd(in, start, length);

            TrieTombstoneMarker.LevelMarker levelMarker;
            if (levelCode == 0)
                levelMarker = null;
            else if (levelCode <= LEVEL_MARKERS.length)
                levelMarker = LEVEL_MARKERS[levelCode - 1];
            else
                throw new IOException("Invalid TrieTombstoneMarker.LevelMarker code: " + levelCode);

            if (point != null)
            {
                if (left != null && left.equals(right))
                    return new TrieTombstoneMarker.Point(point, left);
                return new TrieTombstoneMarker.Point(point, left, right);
            }
            if (levelMarker == null && Objects.equals(left, right))
                throw new IOException("Deletion marker with identical left and right deletions and no level marker: " + left);
            return TrieTombstoneMarker.make(left, right, levelMarker);
        }

        private void serializeCovering(TrieTombstoneMarker.Covering covering, DataOutputPlus out) throws IOException
        {
            if (covering == null)
            {
                out.writeBoolean(false);
            }
            else
            {
                out.writeBoolean(true);
                out.writeUnsignedVInt(covering.markedForDeleteAt() - stats.minTimestamp);
                out.writeUnsignedVInt32((int) (covering.localDeletionTime() - stats.minLocalDeletionTime));
                out.writeByte(covering.deletionKind().ordinal());
            }
        }

        private TrieTombstoneMarker.Covering deserializeCovering(DataInputPlus in) throws IOException
        {
            if (!in.readBoolean())
                return null;
            long markedAt = in.readUnsignedVInt() + stats.minTimestamp;
            long localDeletionTime = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
            if (markedAt == Long.MIN_VALUE)
                throw new IOException("Live deletion time in a deletion marker");
            if (localDeletionTime < 0)
                localDeletionTime = CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime);
            DeletionTime dt = DeletionTime.build(markedAt, localDeletionTime);
            int ordinal = in.readByte() & 0xFF;
            if (ordinal >= KINDS.length)
                throw new IOException("Invalid TrieTombstoneMarker.Kind ordinal: " + ordinal);
            return TrieTombstoneMarker.covering(dt, KINDS[ordinal]);
        }
    }
}
