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
import java.util.Objects;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/// On-disk payload serializers and deserializers for [TrieTableFormat] SSTables.
///
/// Tags 4..9 match [TrieCellCodec] byte-for-byte.
/// Tag 10 (`TYPE_PARTITION_DATA`) encodes [TrieTablePartitionData] at every partition root.
/// The deletion branch [MarkerSerDe] additionally supports on-disk-only [TrieTombstoneMarker.Kind#CELL] markers.
public final class TrieTableSerDe
{
    public static final int TYPE_LIVENESS = TrieCellCodec.TYPE_LIVENESS;
    public static final int TYPE_COMPLEX_MARKER = TrieCellCodec.TYPE_COMPLEX_MARKER;
    public static final int TYPE_PARTITION_MARKER = TrieCellCodec.TYPE_PARTITION_MARKER;
    public static final int TYPE_TRIE_TOMBSTONE_MARKER = TrieCellCodec.TYPE_TRIE_TOMBSTONE_MARKER;
    public static final int TYPE_EMPTY_LIVENESS = TrieCellCodec.TYPE_EMPTY_LIVENESS;
    public static final int TYPE_CELL = TrieCellCodec.TYPE_CELL;
    public static final int TYPE_PARTITION_DATA = TrieCellCodec.TYPE_PARTITION_DATA;

    public static final int CELL_IS_DELETED = TrieCellCodec.CELL_IS_DELETED;
    public static final int CELL_IS_EXPIRING = TrieCellCodec.CELL_IS_EXPIRING;

    private TrieTableSerDe()
    {
    }

    private static void checkReadToEnd(DataInputPlus in, long start, int length) throws IOException
    {
        TrieCellCodec.checkReadToEnd(in, start, length);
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
            TrieCellCodec.serializeCell(cell, header, out);
        }

        private CellData<?, ?> deserializeCell(DataInputPlus in, long end) throws IOException
        {
            return TrieCellCodec.deserializeCell(in, end, header, desHelper, isCounterTable, zeroCopyValueSlices, true);
        }

        private void serializeLiveness(LivenessInfo info, DataOutputPlus out) throws IOException
        {
            TrieCellCodec.serializeLiveness(info, header, out);
        }

        private LivenessInfo deserializeLiveness(DataInputPlus in) throws IOException
        {
            return TrieCellCodec.deserializeLiveness(in, header, desHelper, true);
        }
    }

    public static final class MarkerSerDe implements OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker>, OnDiskCursor.DataDeserializer<TrieTombstoneMarker>
    {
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
            out.writeByte(levelCode(lm));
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

            TrieTombstoneMarker.LevelMarker levelMarker = levelMarker(levelCode);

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
                out.writeByte(kindCode(covering.deletionKind()));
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
            return TrieTombstoneMarker.covering(dt, kind(in.readByte() & 0xFF));
        }

        // The codes of the deletion kinds and level markers are part of the format and must not change.

        private static int kindCode(TrieTombstoneMarker.Kind kind)
        {
            switch (kind)
            {
                case PARTITION: return 0;
                case RANGE:     return 1;
                case ROW:       return 2;
                case COLUMN:    return 3;
                case CELL:      return 4;
                default:        throw new AssertionError(kind);
            }
        }

        private static TrieTombstoneMarker.Kind kind(int code) throws IOException
        {
            switch (code)
            {
                case 0:  return TrieTombstoneMarker.Kind.PARTITION;
                case 1:  return TrieTombstoneMarker.Kind.RANGE;
                case 2:  return TrieTombstoneMarker.Kind.ROW;
                case 3:  return TrieTombstoneMarker.Kind.COLUMN;
                case 4:  return TrieTombstoneMarker.Kind.CELL;
                default: throw new IOException("Invalid TrieTombstoneMarker.Kind code: " + code);
            }
        }

        private static int levelCode(TrieTombstoneMarker.LevelMarker level)
        {
            if (level == null)
                return 0;
            switch (level)
            {
                case ROW:    return 1;
                case COLUMN: return 2;
                default:     throw new AssertionError(level);
            }
        }

        private static TrieTombstoneMarker.LevelMarker levelMarker(int code) throws IOException
        {
            switch (code)
            {
                case 0:  return null;
                case 1:  return TrieTombstoneMarker.LevelMarker.ROW;
                case 2:  return TrieTombstoneMarker.LevelMarker.COLUMN;
                default: throw new IOException("Invalid TrieTombstoneMarker.LevelMarker code: " + code);
            }
        }
    }
}
