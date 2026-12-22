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
import javax.annotation.Nullable;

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
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/// On-disk payload serializers and deserializers for [TrieTableFormat] SSTables.
///
/// Tags 4..9 match [TrieCellCodec] byte-for-byte.
/// Tag 10 (`TYPE_PARTITION_DATA`) encodes [TrieTablePartitionData] at every partition root. It starts with the
/// [EncodingStats] the live content of the partition is encoded against, so that a partition can be copied to another
/// sstable, or to a read response, as it is. The partition key follows.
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

    // Flags of the partition data besides the ones of TrieMemtable.PartitionData, which take the lowest four bits.
    private static final int PARTITION_HAS_LIVE_SUMMARY = 1 << 4;
    private static final int PARTITION_HAS_LIVE_STATIC_ROW = 1 << 5;
    private static final int PARTITION_HAS_LIVE_EXPIRING = 1 << 6;
    private static final int PARTITION_DELETION_FLAGS = (1 << 4) - 1;

    public static final int CELL_IS_DELETED = TrieCellCodec.CELL_IS_DELETED;
    public static final int CELL_IS_EXPIRING = TrieCellCodec.CELL_IS_EXPIRING;

    private TrieTableSerDe()
    {
    }

    /// The payload of the root of a partition in a read response, whose cells are copied from an sstable partition that is
    /// encoded against `stats`: only those, without the key and what else an sstable has there.
    public static ByteBuffer rawPartitionRoot(EncodingStats stats)
    {
        try (DataOutputBuffer out = new DataOutputBuffer(16))
        {
            out.writeByte(TYPE_PARTITION_DATA);
            EncodingStats.serializer.serialize(stats, out);
            return out.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// Reads the key of a partition from the payload of its root in an sstable.
    static ByteBuffer deserializePartitionKey(DataInputPlus in, int length) throws IOException
    {
        int type = in.readByte();
        if (type != TYPE_PARTITION_DATA)
            throw new IOException("Unexpected content type tag " + type + " at the root of a TrieTable partition");
        EncodingStats.serializer.deserialize(in);
        return readPartitionKey(in);
    }

    private static ByteBuffer readPartitionKey(DataInputPlus in) throws IOException
    {
        int length = in.readUnsignedVInt32();
        if (length > FBUtilities.MAX_UNSIGNED_SHORT)
            throw new IOException("Invalid length " + length + " of a TrieTable partition key");
        return ByteBufferUtil.read(in, length);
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
        /// The one to use outside of the partitions that have their own stats.
        private final ContentSerDe outer;
        /// The key of the partition to write, whose root has it.
        @Nullable
        private final ByteBuffer partitionKey;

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
            this.outer = this;
            this.partitionKey = null;
        }

        private ContentSerDe(ContentSerDe outer, EncodingStats stats, @Nullable ByteBuffer partitionKey)
        {
            this.header = outer.header.withStats(stats);
            this.desHelper = outer.desHelper;
            this.isCounterTable = outer.isCounterTable;
            this.zeroCopyValueSlices = outer.zeroCopyValueSlices;
            this.outer = outer;
            this.partitionKey = partitionKey;
        }

        /// The one to write the live content of the partition `key` with, encoded against `stats`.
        ContentSerDe forPartition(ByteBuffer key, EncodingStats stats)
        {
            return new ContentSerDe(outer, stats, key);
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
                case TYPE_PARTITION_MARKER:
                    OnDiskCursor.replaceDeserializer(in, outer);
                    return TrieBackedPartition.PARTITION_MARKER;
                case TYPE_PARTITION_DATA:
                    TrieTablePartitionData partitionData = deserializePartitionData(in, end);
                    OnDiskCursor.replaceDeserializer(in, new ContentSerDe(outer, partitionData.encodingStats, null));
                    return partitionData;
                default:                    throw new IOException("Unknown TrieTable content type tag: " + type);
            }
        }

        private void serializePartitionData(TrieTablePartitionData pd, DataOutputPlus out) throws IOException
        {
            EncodingStats.serializer.serialize(header.stats(), out);
            ByteBufferUtil.writeWithVIntLength(partitionKey != null ? partitionKey : ByteBufferUtil.EMPTY_BYTE_BUFFER, out);
            LiveSummary live = pd.liveSummary;
            int flags = pd.flags;
            if (live != null)
            {
                flags |= PARTITION_HAS_LIVE_SUMMARY;
                if (live.hasStaticRow)
                    flags |= PARTITION_HAS_LIVE_STATIC_ROW;
                if (live.hasExpiring())
                    flags |= PARTITION_HAS_LIVE_EXPIRING;
            }
            out.writeByte(flags);
            out.writeUnsignedVInt32(pd.rowCountIncludingStatic);
            if (live != null)
            {
                out.writeUnsignedVInt(live.dataSize);
                out.writeUnsignedVInt(live.cellCount);
                out.writeUnsignedVInt(live.columnCount);
                out.writeUnsignedVInt(live.maxTimestamp - header.stats().minTimestamp);
                if (live.hasStaticRow)
                    out.writeUnsignedVInt(live.staticDataSize);
                if (live.hasExpiring())
                    header.writeLocalDeletionTime(live.minLocalExpirationTime, out);
            }
            else
            {
                out.writeUnsignedVInt32(pd.tombstoneCount);
                out.writeUnsignedVInt32(pd.totalDeletionBranchMarkers);
            }
            if (pd.hasMaxDeletionOrExpiringTimestamp())
                out.writeLong(pd.maxDeletionOrExpiringTimestamp);
        }

        private TrieTablePartitionData deserializePartitionData(DataInputPlus in, long end) throws IOException
        {
            EncodingStats stats = EncodingStats.serializer.deserialize(in);
            if (OnDiskCursor.position(in) == end)
                return new TrieTablePartitionData(null, 0, 0, 0, 0, Long.MIN_VALUE, null, stats);
            ByteBuffer key = readPartitionKey(in);
            int allFlags = in.readUnsignedByte();
            int flags = allFlags & PARTITION_DELETION_FLAGS;
            int rowCount = in.readUnsignedVInt32();
            int tombstoneCount = 0;
            int delMarkerCount = 0;
            LiveSummary live = null;
            if ((allFlags & PARTITION_HAS_LIVE_SUMMARY) != 0)
            {
                boolean hasStaticRow = (allFlags & PARTITION_HAS_LIVE_STATIC_ROW) != 0;
                long dataSize = in.readUnsignedVInt();
                long cellCount = in.readUnsignedVInt();
                long columnCount = in.readUnsignedVInt();
                long maxTimestamp = in.readUnsignedVInt() + stats.minTimestamp;
                long staticDataSize = hasStaticRow ? in.readUnsignedVInt() : 0;
                long minLocalExpirationTime = (allFlags & PARTITION_HAS_LIVE_EXPIRING) != 0
                                              ? readLocalDeletionTime(in, stats)
                                              : CellData.NO_DELETION_TIME;
                live = new LiveSummary(hasStaticRow ? rowCount - 1 : rowCount, hasStaticRow, cellCount, columnCount,
                                       dataSize, staticDataSize, maxTimestamp, minLocalExpirationTime);
            }
            else
            {
                tombstoneCount = in.readUnsignedVInt32();
                delMarkerCount = in.readUnsignedVInt32();
            }
            long maxDelTs = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                            ? in.readLong()
                            : Long.MIN_VALUE;
            return new TrieTablePartitionData(key, flags, rowCount, tombstoneCount, delMarkerCount, maxDelTs, live, stats);
        }

        private long readLocalDeletionTime(DataInputPlus in, EncodingStats stats) throws IOException
        {
            long localDeletionTime = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
            return localDeletionTime < 0 ? CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime) : localDeletionTime;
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
