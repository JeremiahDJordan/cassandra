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
import org.apache.cassandra.db.rows.CurrentCellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.PackedCellsBuilder;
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
/// The live content is encoded by [TrieCellCodec], and the cells of small complex columns as [PackedCells].
/// The payload of the root of a partition encodes [TrieTablePartitionData] as one of two types. Both start with a byte that has the
/// type and the length and bytes of the partition key, so that nothing else has to be read for that. Then come flags and what the
/// live content of the partition is encoded against, the times of its [EncodingStats] as differences to the ones of the sstable.
/// They are those of the first content that has any, so that the partition can be written in one pass:
/// ```
/// TYPE_LIVE_PARTITION  for one with a [LiveSummary]: the fields of that, unless a flag says that they follow from others
/// TYPE_PARTITION       for any other: the numbers of rows, tombstones and markers, and the maximum deletion timestamp
/// ```
/// What is below the root depends on nothing outside of the partition, so a partition is copied to another sstable, or to a
/// read response, by copying that and writing a new root (see [#rawPartitionRoot]).
/// The deletion branch [MarkerSerDe] additionally supports on-disk-only [TrieTombstoneMarker.Kind#CELL] markers. What is
/// deleted of complex columns is either there or with their cells, see [org.apache.cassandra.db.rows.PackedCells].
public final class TrieTableSerDe
{
    public static final int TYPE_COMPLEX_MARKER = TrieCellCodec.TYPE_COMPLEX_MARKER;
    public static final int TYPE_PARTITION_MARKER = TrieCellCodec.TYPE_PARTITION_MARKER;
    public static final int TYPE_PARTITION_DATA = TrieCellCodec.TYPE_PARTITION_DATA;

    /// The types of the root of a partition. The lowest bits of the first one are flags.
    private static final int TYPE_LIVE_PARTITION = 0x60;
    private static final int TYPE_PARTITION = 11;
    private static final int LIVE_PARTITION_MASK = 0xE0;

    // Flags of TYPE_LIVE_PARTITION.
    /// The number of rows, including the static one, is left out.
    private static final int LIVE_HAS_ONE_ROW = 1;
    private static final int LIVE_HAS_STATIC_ROW = 1 << 1;
    /// The number of columns is left out.
    private static final int LIVE_HAS_COLUMN_PER_CELL = 1 << 2;
    /// The minimum and maximum timestamps are left out.
    private static final int LIVE_HAS_ONE_TIMESTAMP = 1 << 3;
    /// There is a byte with more flags.
    private static final int LIVE_HAS_MORE_FLAGS = 1 << 4;

    // Flags in the second byte, besides the ones of TrieTablePartitionData.
    /// The minimum local deletion time and TTL of the stats follow the minimum timestamp.
    private static final int HAS_DELETION_TIME_STATS = 1 << 4;
    private static final int LIVE_HAS_EXPIRING = 1 << 5;
    /// The stats have a minimum timestamp. Not set for TYPE_LIVE_PARTITION, which always has one.
    private static final int HAS_MIN_TIMESTAMP = 1 << 6;
    private static final int PARTITION_DATA_FLAGS = (1 << 4) - 1 | TrieTablePartitionData.PARTITION_FLAG_HAS_COLUMN_DELETIONS;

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
        int first = in.readUnsignedByte();
        if (!isPartitionRoot(first))
            throw new IOException("Unexpected content type tag " + first + " at the root of a TrieTable partition");
        return readPartitionKey(in, length);
    }

    private static boolean isPartitionRoot(int first)
    {
        return first == TYPE_PARTITION || (first & LIVE_PARTITION_MASK) == TYPE_LIVE_PARTITION;
    }

    /// Reads the key of a partition, which comes after the type of the payload of its root, of which there are `payloadLength` bytes.
    private static ByteBuffer readPartitionKey(DataInputPlus in, long payloadLength) throws IOException
    {
        int length = in.readUnsignedVInt32();
        if (length < 0 || length > Math.min(payloadLength, FBUtilities.MAX_UNSIGNED_SHORT))
            throw new IOException("Invalid length " + length + " of a TrieTable partition key");
        return ByteBufferUtil.read(in, length);
    }

    /// Writes the payload of the root of the partition `key`, whose live content is encoded against `stats`.
    static void serializePartitionData(TrieTablePartitionData pd,
                                       ByteBuffer key,
                                       EncodingStats stats,
                                       EncodingStats sstableStats,
                                       DataOutputPlus out) throws IOException
    {
        LiveSummary live = pd.liveSummary;
        boolean hasDeletionTimeStats = stats.minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime
                                       || stats.minTTL != EncodingStats.NO_STATS.minTTL;
        int moreFlags = pd.flags | (hasDeletionTimeStats ? HAS_DELETION_TIME_STATS : 0);
        boolean hasMinTimestamp = live != null || stats.minTimestamp != EncodingStats.NO_STATS.minTimestamp;
        int liveFlags = 0;
        if (live != null)
        {
            if (live.hasExpiring())
                moreFlags |= LIVE_HAS_EXPIRING;
            liveFlags = (pd.rowCountIncludingStatic == 1 ? LIVE_HAS_ONE_ROW : 0)
                        | (live.hasStaticRow ? LIVE_HAS_STATIC_ROW : 0)
                        | (live.columnCount == live.cellCount ? LIVE_HAS_COLUMN_PER_CELL : 0)
                        | (live.minTimestamp == stats.minTimestamp && live.maxTimestamp == stats.minTimestamp ? LIVE_HAS_ONE_TIMESTAMP : 0)
                        | (moreFlags != 0 ? LIVE_HAS_MORE_FLAGS : 0);
            out.writeByte(TYPE_LIVE_PARTITION | liveFlags);
            ByteBufferUtil.writeWithVIntLength(key, out);
            if (moreFlags != 0)
                out.writeByte(moreFlags);
        }
        else
        {
            out.writeByte(TYPE_PARTITION);
            ByteBufferUtil.writeWithVIntLength(key, out);
            out.writeByte(moreFlags | (hasMinTimestamp ? HAS_MIN_TIMESTAMP : 0));
        }

        if (hasMinTimestamp)
            out.writeUnsignedVInt(stats.minTimestamp - sstableStats.minTimestamp);
        if (hasDeletionTimeStats)
        {
            out.writeUnsignedVInt32((int) (stats.minLocalDeletionTime - sstableStats.minLocalDeletionTime));
            out.writeUnsignedVInt32(stats.minTTL);
        }

        if (live != null)
        {
            if ((liveFlags & LIVE_HAS_ONE_ROW) == 0)
                out.writeUnsignedVInt32(pd.rowCountIncludingStatic);
            out.writeUnsignedVInt(live.dataSize);
            if (live.hasStaticRow)
                out.writeUnsignedVInt(live.staticDataSize);
            out.writeUnsignedVInt(live.cellCount);
            if ((liveFlags & LIVE_HAS_COLUMN_PER_CELL) == 0)
                out.writeUnsignedVInt(live.columnCount);
            if ((liveFlags & LIVE_HAS_ONE_TIMESTAMP) == 0)
            {
                out.writeUnsignedVInt(stats.minTimestamp - live.minTimestamp);
                out.writeUnsignedVInt(live.maxTimestamp - stats.minTimestamp);
            }
            if (live.hasExpiring())
                out.writeUnsignedVInt32((int) (stats.minLocalDeletionTime - live.minLocalExpirationTime));
        }
        else
        {
            out.writeUnsignedVInt32(pd.rowCountIncludingStatic);
            out.writeUnsignedVInt32(pd.tombstoneCount);
            out.writeUnsignedVInt32(pd.totalDeletionBranchMarkers);
        }
        if (pd.hasMaxDeletionOrExpiringTimestamp())
            out.writeVInt(pd.maxDeletionOrExpiringTimestamp - stats.minTimestamp);
    }

    /// Reads the rest of the payload of the root of a partition, which starts with the unsigned byte `first` and ends at `end`.
    private static TrieTablePartitionData deserializePartitionData(int first, DataInputPlus in, long end, EncodingStats sstableStats) throws IOException
    {
        ByteBuffer key = readPartitionKey(in, end - OnDiskCursor.position(in));
        boolean isLive = first != TYPE_PARTITION;
        int moreFlags = !isLive || (first & LIVE_HAS_MORE_FLAGS) != 0 ? in.readUnsignedByte() : 0;
        int flags = moreFlags & PARTITION_DATA_FLAGS;

        long baseTimestamp = isLive || (moreFlags & HAS_MIN_TIMESTAMP) != 0
                            ? in.readUnsignedVInt() + sstableStats.minTimestamp
                            : EncodingStats.NO_STATS.minTimestamp;
        long minLocalDeletionTime = EncodingStats.NO_STATS.minLocalDeletionTime;
        int minTTL = EncodingStats.NO_STATS.minTTL;
        if ((moreFlags & HAS_DELETION_TIME_STATS) != 0)
        {
            minLocalDeletionTime = CellData.deletionTimeUnsignedIntegerToLong((int) (in.readUnsignedVInt32() + sstableStats.minLocalDeletionTime));
            minTTL = in.readUnsignedVInt32();
        }
        EncodingStats stats = new EncodingStats(baseTimestamp, minLocalDeletionTime, minTTL);

        int rowCount;
        int tombstoneCount = 0;
        int delMarkerCount = 0;
        LiveSummary live = null;
        if (isLive)
        {
            boolean hasStaticRow = (first & LIVE_HAS_STATIC_ROW) != 0;
            rowCount = (first & LIVE_HAS_ONE_ROW) != 0 ? 1 : in.readUnsignedVInt32();
            long dataSize = in.readUnsignedVInt();
            long staticDataSize = hasStaticRow ? in.readUnsignedVInt() : 0;
            long cellCount = in.readUnsignedVInt();
            long columnCount = (first & LIVE_HAS_COLUMN_PER_CELL) != 0 ? cellCount : in.readUnsignedVInt();
            boolean hasOneTimestamp = (first & LIVE_HAS_ONE_TIMESTAMP) != 0;
            long minTimestamp = hasOneTimestamp ? baseTimestamp : baseTimestamp - in.readUnsignedVInt();
            long maxTimestamp = hasOneTimestamp ? baseTimestamp : baseTimestamp + in.readUnsignedVInt();
            long minLocalExpirationTime = (moreFlags & LIVE_HAS_EXPIRING) != 0
                                          ? CellData.deletionTimeUnsignedIntegerToLong((int) (minLocalDeletionTime - in.readUnsignedVInt32()))
                                          : CellData.NO_DELETION_TIME;
            live = new LiveSummary(hasStaticRow ? rowCount - 1 : rowCount, hasStaticRow, cellCount, columnCount,
                                   dataSize, staticDataSize, minTimestamp, maxTimestamp, minLocalExpirationTime);
        }
        else
        {
            rowCount = in.readUnsignedVInt32();
            tombstoneCount = in.readUnsignedVInt32();
            delMarkerCount = in.readUnsignedVInt32();
        }
        long maxDelTs = (flags & TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS) != 0
                        ? in.readVInt() + baseTimestamp
                        : Long.MIN_VALUE;
        return new TrieTablePartitionData(key, flags, rowCount, tombstoneCount, delMarkerCount, maxDelTs, live, stats);
    }

    private static void checkReadToEnd(DataInputPlus in, long start, int length) throws IOException
    {
        TrieCellCodec.checkReadToEnd(in, start, length);
    }

    /// The serializer and deserializer of the live content. Each cursor has one of its own, which keeps what the content below the
    /// partition and the row that the cursor is in is encoded against.
    public static final class ContentSerDe implements OnDiskTrieWriter.DataSerializer<Object>, OnDiskCursor.DataDeserializer<Object>
    {
        /// The stats of the sstable or response, which partitions without their own are encoded against.
        private final EncodingStats sstableStats;
        @Nullable
        private final DeserializationHelper desHelper;
        private final boolean isCounterTable;
        private final boolean zeroCopyValueSlices;
        /// What all cells are read into, or null to make a new one for each.
        @Nullable
        private final CurrentCellData currentCell;
        /// The stats of the partition.
        private EncodingStats stats;
        /// The key of the partition to write, whose root has it.
        @Nullable
        private ByteBuffer partitionKey;
        // Whether the stats of the partition to write have these times, which the first content with any sets.
        private boolean hasTimestampStats = true;
        private boolean hasDeletionTimeStats = true;
        private boolean hasTTLStats = true;
        /// The times that the cells of the row being read or written can have in common, or null if there are none. While a
        /// row without a liveness is written, they are empty until a cell is written.
        @Nullable
        private LivenessInfo rowTimes;
        @Nullable
        private PackedCellsBuilder reencodedCells;
        /// Where the content starts that a [LiveRowCopy] could not copy with the row being read, or -1 if there is none or it has
        /// been read since.
        long uncopiedPosition = -1;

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
            this(header.stats(), desHelper, isCounterTable, zeroCopyValueSlices, false);
        }

        private ContentSerDe(EncodingStats sstableStats, @Nullable DeserializationHelper desHelper, boolean isCounterTable, boolean zeroCopyValueSlices, boolean reusesCell)
        {
            this.sstableStats = sstableStats;
            this.desHelper = desHelper;
            this.isCounterTable = isCounterTable;
            this.zeroCopyValueSlices = zeroCopyValueSlices && !isCounterTable;
            this.currentCell = reusesCell && !isCounterTable ? new CurrentCellData() : null;
            this.stats = sstableStats;
        }

        /// Like this, for readers that are done with a cell when they move on, see [CurrentCellData].
        ContentSerDe withReusedCell()
        {
            return new ContentSerDe(sstableStats, desHelper, isCounterTable, zeroCopyValueSlices, true);
        }

        @Override
        public ContentSerDe forCursor()
        {
            ContentSerDe copy = new ContentSerDe(sstableStats, desHelper, isCounterTable, zeroCopyValueSlices, currentCell != null);
            copy.stats = stats;
            copy.rowTimes = rowTimes;
            return copy;
        }

        /// Makes this write the live content of the partition `key`, encoded against the times of the first content that has any.
        void startPartition(ByteBuffer key)
        {
            partitionKey = key;
            stats = EncodingStats.NO_STATS;
            hasTimestampStats = false;
            hasDeletionTimeStats = false;
            hasTTLStats = false;
            rowTimes = null;
        }

        /// As above, for a partition whose content was encoded against `stats`.
        void startPartition(ByteBuffer key, EncodingStats stats)
        {
            startPartition(key);
            this.stats = stats;
            hasTimestampStats = true;
            hasDeletionTimeStats = true;
            hasTTLStats = true;
        }

        /// What the live content of the partition is encoded against.
        EncodingStats partitionStats()
        {
            return stats;
        }

        private void updateStats(LivenessInfo times)
        {
            if (!times.isEmpty())
                updateStats(times.timestamp(), times.isExpiring(), times.localExpirationTime(), times.ttl());
        }

        private void updateStats(CellData<?, ?> cell)
        {
            updateStats(cell.timestamp(), cell.isTombstone() || cell.isExpiring(), cell.localDeletionTime(), cell.ttl());
        }

        /// Sets the times of the stats that no content written before this has. They must not change after they were used.
        private void updateStats(long timestamp, boolean hasDeletionTime, long localDeletionTime, int ttl)
        {
            if (!hasTimestampStats)
            {
                stats = new EncodingStats(timestamp, stats.minLocalDeletionTime, stats.minTTL);
                hasTimestampStats = true;
            }
            if (!hasDeletionTime)
                return;
            if (!hasDeletionTimeStats)
            {
                stats = new EncodingStats(stats.minTimestamp, localDeletionTime, stats.minTTL);
                hasDeletionTimeStats = true;
            }
            if (!hasTTLStats && ttl != CellData.NO_TTL)
            {
                stats = new EncodingStats(stats.minTimestamp, stats.minLocalDeletionTime, ttl);
                hasTTLStats = true;
            }
        }

        /// A row is written after its cells, which decide what times it has if its liveness is empty.
        @Override
        public boolean startBranch(Object content)
        {
            if (!(content instanceof LivenessInfo))
                return false;
            rowTimes = (LivenessInfo) content;
            updateStats(rowTimes);
            return true;
        }

        @Override
        public void serialize(DataOutputPlus out, Object content) throws IOException
        {
            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                takeTimes(cell);
                updateStats(cell);
                TrieCellCodec.serializeCell(cell, rowTimes, stats, out);
                return;
            }
            if (content instanceof LivenessInfo)
            {
                updateStats((LivenessInfo) content);
                TrieCellCodec.serializeLiveness((LivenessInfo) content, rowTimes, stats, out);
                rowTimes = null;
                return;
            }
            if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                out.writeByte(TYPE_COMPLEX_MARKER);
                return;
            }
            if (content instanceof PackedCells)
            {
                PackedCells cells = (PackedCells) content;
                if (cells.writePayloadFor(rowTimes, out))
                    return;
                if (reencodedCells == null)
                    reencodedCells = new PackedCellsBuilder();
                reencodedCells.clear();
                reencodedCells.addAll(cells);
                serializePackedCells(reencodedCells, out);
                return;
            }
            if (content instanceof PackedCellsBuilder)
            {
                serializePackedCells((PackedCellsBuilder) content, out);
                return;
            }
            if (content instanceof TrieTablePartitionData || content instanceof TrieMemtable.PartitionData)
            {
                serializePartitionData(TrieTablePartitionData.of(content),
                                       partitionKey != null ? partitionKey : ByteBufferUtil.EMPTY_BYTE_BUFFER,
                                       stats,
                                       sstableStats,
                                       out);
                return;
            }
            if (content == TrieBackedPartition.PARTITION_MARKER)
            {
                out.writeByte(TYPE_PARTITION_MARKER);
                return;
            }
            throw new IllegalArgumentException("Unknown content type in TrieTable: " + content.getClass().getName());
        }

        private void serializePackedCells(PackedCellsBuilder cells, DataOutputPlus out) throws IOException
        {
            for (int i = 0; !hasTTLStats && i < cells.count(); i++)
                updateStats(cells.timestamp(i), cells.localDeletionTime(i) != CellData.NO_DELETION_TIME, cells.localDeletionTime(i), cells.ttl(i));
            if (!cells.deletion().isLive())
                updateStats(cells.deletion().markedForDeleteAt(), false, CellData.NO_DELETION_TIME, CellData.NO_TTL);
            if (rowTimes != null && rowTimes.isEmpty())
            {
                LivenessInfo times = cells.firstTimes(stats);
                // The deletion is encoded against the times of the row, so they cannot be decided later.
                if (times == null && !cells.deletion().isLive())
                {
                    // The times that the rest of the row most likely has, unless there is no later timestamp.
                    long deletedAt = cells.deletion().markedForDeleteAt();
                    times = cells.count() > 0 ? cells.times(0) : LivenessInfo.create(Math.max(deletedAt, deletedAt + 1), 0);
                }
                if (times != null)
                    rowTimes = times;
            }
            TrieCellCodec.serializePackedCells(cells, rowTimes, stats, out);
        }

        @Override
        public boolean isCompact()
        {
            return true;
        }

        @Override
        public boolean serializeLeaf(DataOutputPlus out, Object content) throws IOException
        {
            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                takeTimes(cell);
                if (TrieCellCodec.isLiveCellWithRowTimes(cell, rowTimes))
                {
                    writeValue(cell, out);
                    return true;
                }
            }
            serialize(out, content);
            return false;
        }

        /// Makes the times of `cell` those of the row if it is the first one of a row without a liveness that has any.
        private void takeTimes(CellData<?, ?> cell)
        {
            if (rowTimes == null || !rowTimes.isEmpty())
                return;
            updateStats(cell);
            if (TrieCellCodec.hasTimes(cell, stats))
                rowTimes = TrieCellCodec.times(cell);
        }

        private static <V> void writeValue(CellData<V, ?> cell, DataOutputPlus out) throws IOException
        {
            cell.accessor().write(cell.value(), out);
        }

        @Override
        public Object deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            return deserialize(in.readUnsignedByte(), in, start, length);
        }

        @Override
        public Object deserialize(int first, DataInputPlus in, int length) throws IOException
        {
            if (currentCell != null && first == TrieCellCodec.LIVE_CELL_WITH_ROW_TIMES)
                return TrieCellCodec.readLiveCellWithRowTimes(in, length, rowTimes, currentCell);
            return deserialize(first, in, OnDiskCursor.position(in) - 1, length + 1);
        }

        /// Reads the rest of a payload that starts with the unsigned byte `first` at the position `start`.
        Object deserialize(int first, DataInputPlus in, long start, int length) throws IOException
        {
            if (start == uncopiedPosition)
                uncopiedPosition = -1;
            Object content = deserializeContent(first, in, start + length);
            // The value of a cell is all that is left of its payload. The root of a partition is found through the index, which has
            // no checksums.
            if (!(content instanceof CellData) && (content instanceof TrieTablePartitionData || !OnDiskCursor.isCrcVerified(in)))
                checkReadToEnd(in, start, length);
            return content;
        }

        /// The times that the cells of the row being read can have in common, or null if there are none.
        @Nullable
        LivenessInfo rowTimes()
        {
            return rowTimes;
        }

        private Object deserializeContent(int first, DataInputPlus in, long end) throws IOException
        {
            int type = TrieCellCodec.type(first);
            switch (type)
            {
                case TYPE_LIVE_PARTITION:
                case TYPE_PARTITION:
                    TrieTablePartitionData partitionData = deserializePartitionData(first, in, end, sstableStats);
                    startReading(partitionData.encodingStats);
                    return partitionData;
                case TrieCellCodec.TYPE_CELL:
                    return TrieCellCodec.deserializeCell(first, in, end, stats, rowTimes, desHelper, isCounterTable, zeroCopyValueSlices, currentCell, OnDiskCursor.isCrcVerified(in));
                case TrieCellCodec.TYPE_PACKED_CELLS:
                    return TrieCellCodec.deserializePackedCells(first, in, end, stats, rowTimes, desHelper, zeroCopyValueSlices);
                case TrieCellCodec.TYPE_LIVENESS:
                case TrieCellCodec.TYPE_EMPTY_LIVENESS:
                    rowTimes = TrieCellCodec.deserializeRowTimes(first, in, stats, desHelper, OnDiskCursor.isCrcVerified(in));
                    return type == TrieCellCodec.TYPE_LIVENESS ? rowTimes : LivenessInfo.EMPTY;
                case TYPE_COMPLEX_MARKER:   return TrieBackedRow.COMPLEX_COLUMN_MARKER;
                case TYPE_PARTITION_MARKER:
                    startReading(sstableStats);
                    return TrieBackedPartition.PARTITION_MARKER;
                case TYPE_PARTITION_DATA:
                    startReading(EncodingStats.serializer.deserialize(in));
                    return new TrieTablePartitionData(null, 0, 0, 0, 0, Long.MIN_VALUE, null, stats);
                default:                    throw new IOException("Unknown TrieTable content type tag: " + type);
            }
        }

        /// Reads the partition whose root was read last, the live content of which is encoded against `partitionStats`.
        private void startReading(EncodingStats partitionStats)
        {
            stats = partitionStats;
            rowTimes = null;
        }
    }

    /// The payload of a marker starts with a byte that has the codes of the deletions on its left and right, and of its
    /// level marker or that it has a point deletion. The deletions follow in that order. Their timestamps are encoded
    /// against the timestamp that the live content of the partition is encoded against, which most of them are close to.
    public static final class MarkerSerDe implements OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker>, OnDiskCursor.DataDeserializer<TrieTombstoneMarker>
    {
        private static final int RIGHT_SHIFT = 3;
        private static final int LEVEL_SHIFT = 6;
        private static final int DELETION_MASK = 7;
        private static final int HAS_POINT_DELETION = 3;

        private final EncodingStats stats;
        private final long baseTimestamp;

        public MarkerSerDe(SerializationHeader header)
        {
            this(header.stats(), header.stats().minTimestamp);
        }

        private MarkerSerDe(EncodingStats stats, long baseTimestamp)
        {
            this.stats = stats;
            this.baseTimestamp = baseTimestamp;
        }

        @Override
        public boolean isCompact()
        {
            return true;
        }

        private long baseTimestamp(EncodingStats partitionStats)
        {
            return partitionStats.minTimestamp != EncodingStats.NO_STATS.minTimestamp ? partitionStats.minTimestamp : stats.minTimestamp;
        }

        @Override
        public MarkerSerDe forBranchOf(@Nullable Object nodeContent)
        {
            return nodeContent instanceof TrieTablePartitionData ? new MarkerSerDe(stats, baseTimestamp(((TrieTablePartitionData) nodeContent).encodingStats)) : this;
        }

        @Override
        public void serialize(DataOutputPlus out, TrieTombstoneMarker marker) throws IOException
        {
            serialize(out, marker, baseTimestamp);
        }

        /// Writes a marker of a partition whose live content is encoded against `partitionStats`.
        void serialize(DataOutputPlus out, TrieTombstoneMarker marker, EncodingStats partitionStats) throws IOException
        {
            serialize(out, marker, baseTimestamp(partitionStats));
        }

        private void serialize(DataOutputPlus out, TrieTombstoneMarker marker, long baseTimestamp) throws IOException
        {
            TrieTombstoneMarker.Covering left = marker.leftDeletion();
            TrieTombstoneMarker.Covering right = marker.rightDeletion();
            TrieTombstoneMarker.Covering point = marker.pointDeletion();
            TrieTombstoneMarker.LevelMarker level = marker.levelMarker();
            assert point == null || level == null : "Point deletion with a level marker: " + marker;
            out.writeByte(deletionCode(left)
                          | deletionCode(right) << RIGHT_SHIFT
                          | (point != null ? HAS_POINT_DELETION : levelCode(level)) << LEVEL_SHIFT);
            if (left != null)
                serializeTimes(left, baseTimestamp, out);
            if (right != null)
                serializeTimes(right, baseTimestamp, out);
            if (point != null)
            {
                out.writeByte(deletionCode(point));
                serializeTimes(point, baseTimestamp, out);
            }
        }

        @Override
        public TrieTombstoneMarker deserialize(DataInputPlus in, int length) throws IOException
        {
            long start = OnDiskCursor.position(in);
            int header = in.readUnsignedByte();
            TrieTombstoneMarker.Covering left = deserializeDeletion(header & DELETION_MASK, in);
            TrieTombstoneMarker.Covering right = deserializeDeletion((header >> RIGHT_SHIFT) & DELETION_MASK, in);
            int level = header >> LEVEL_SHIFT;
            if (level == HAS_POINT_DELETION)
            {
                TrieTombstoneMarker.Covering point = deserializeDeletion(in.readUnsignedByte(), in);
                checkReadToEnd(in, start, length);
                if (point == null)
                    throw new IOException("Missing point deletion in a deletion marker");
                if (left != null && left.equals(right))
                    return new TrieTombstoneMarker.Point(point, left);
                return new TrieTombstoneMarker.Point(point, left, right);
            }
            checkReadToEnd(in, start, length);
            TrieTombstoneMarker.LevelMarker levelMarker = levelMarker(level);
            if (levelMarker == null && Objects.equals(left, right))
                throw new IOException("Deletion marker with identical left and right deletions and no level marker: " + left);
            return TrieTombstoneMarker.make(left, right, levelMarker);
        }

        private void serializeTimes(TrieTombstoneMarker.Covering deletion, long baseTimestamp, DataOutputPlus out) throws IOException
        {
            out.writeVInt(deletion.markedForDeleteAt() - baseTimestamp);
            out.writeUnsignedVInt32((int) (deletion.localDeletionTime() - stats.minLocalDeletionTime));
        }

        @Nullable
        private TrieTombstoneMarker.Covering deserializeDeletion(int code, DataInputPlus in) throws IOException
        {
            if (code == 0)
                return null;
            TrieTombstoneMarker.Kind kind = kind(code);
            long markedAt = in.readVInt() + baseTimestamp;
            long localDeletionTime = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
            if (markedAt == Long.MIN_VALUE)
                throw new IOException("Live deletion time in a deletion marker");
            if (localDeletionTime < 0)
                localDeletionTime = CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime);
            return TrieTombstoneMarker.covering(DeletionTime.build(markedAt, localDeletionTime), kind);
        }

        // The codes of the deletion kinds and level markers are part of the format and must not change.

        private static int deletionCode(@Nullable TrieTombstoneMarker.Covering deletion)
        {
            if (deletion == null)
                return 0;
            switch (deletion.deletionKind())
            {
                case PARTITION: return 1;
                case RANGE:     return 2;
                case ROW:       return 3;
                case COLUMN:    return 4;
                case CELL:      return 5;
                default:        throw new AssertionError(deletion);
            }
        }

        private static TrieTombstoneMarker.Kind kind(int code) throws IOException
        {
            switch (code)
            {
                case 1:  return TrieTombstoneMarker.Kind.PARTITION;
                case 2:  return TrieTombstoneMarker.Kind.RANGE;
                case 3:  return TrieTombstoneMarker.Kind.ROW;
                case 4:  return TrieTombstoneMarker.Kind.COLUMN;
                case 5:  return TrieTombstoneMarker.Kind.CELL;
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
