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

package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import com.google.common.primitives.Ints;

import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.commitlog.CommitLogSegment;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;

/// Builds the [TriePartitionUpdate] of a CQL write without building its rows or its trie in memory.
///
/// A [RowRecorder] takes the place of the row builder the statement's operations write into and keeps the liveness,
/// cells and deletions they give each row. An [UpdateBuilder] collects the rows of a partition and, when they hold no
/// deletion and no two of them share a clustering, writes them in descending key order with a
/// [ForwardOnDiskTrieWriter] straight into the serialized form of a mutation of that single update, at
/// [MessagingService#VERSION_DS_21] and [MessagingService#VERSION_DS_23], with the layout [TriePartitionUpdateSerializer]
/// gives the same update. The update reads its trie in place from those bytes, and a mutation of only that update takes
/// them as its serialization, so the commit log and the replicas get them as they are. Any other partition, and one
/// that is certain to be larger than a mutation can be, is built by a [TriePartitionUpdate.Builder], as without this
/// class.
public final class TrieWriteEncoder
{
    private TrieWriteEncoder()
    {
    }

    /// Where the update starts in the serialization of a mutation of a single update, after the count of updates and the length
    /// of the update as an int (see `Mutation.MutationSerializer`).
    public static final int SERIALIZED_UPDATE_OFFSET = TypeSizes.sizeofUnsignedVInt(1) + TypeSizes.INT_SIZE;

    /// Whether a serialization of a mutation of a single update at the given version can be taken from
    /// [TriePartitionUpdate#serializedAsMutation].
    public static boolean hasEncoding(int version)
    {
        return version == MessagingService.VERSION_DS_21 || version == MessagingService.VERSION_DS_23 || version == MessagingService.VERSION_DS_24;
    }

    /// Sets the length of the update in `mutation`, the serialization of one of a single update.
    public static void setLengthOfSingleUpdate(ByteBuffer mutation)
    {
        mutation.putInt(TypeSizes.sizeofUnsignedVInt(1), mutation.limit() - SERIALIZED_UPDATE_OFFSET);
    }

    /// The serialization of a mutation of only the given update at the given version, if the update was built with
    /// one, or null.
    public static byte[] serializedAsMutation(PartitionUpdate update, int version)
    {
        if (!(update instanceof TriePartitionUpdate) || !hasEncoding(version))
            return null;
        return ((TriePartitionUpdate) update).serializedAsMutation();
    }

    /// The content [RowRecorder] keeps of a row.
    public static final class RecordedRow
    {
        final Clustering<?> clustering;
        LivenessInfo liveness = LivenessInfo.EMPTY;
        Row.Deletion deletion = Row.Deletion.LIVE;
        final List<Cell<?>> cells = new ArrayList<>();
        List<ColumnMetadata> complexDeletionColumns;
        List<DeletionTime> complexDeletions;

        RecordedRow(Clustering<?> clustering)
        {
            this.clustering = clustering;
        }

        boolean isEmpty()
        {
            return liveness.isEmpty() && deletion.isLive() && cells.isEmpty() && complexDeletions == null;
        }

        boolean hasDeletion()
        {
            return !deletion.isLive() || complexDeletions != null;
        }

        /// Builds the row as the row builder of the table would have.
        Row toRow(TableMetadata metadata)
        {
            Row.Builder builder = PartitionUpdate.rowBuilder(metadata, clustering == Clustering.STATIC_CLUSTERING, false);
            builder.newRow(clustering);
            builder.addPrimaryKeyLivenessInfo(liveness);
            builder.addRowDeletion(deletion);
            if (complexDeletions != null)
            {
                for (int i = 0; i < complexDeletions.size(); i++)
                    builder.addComplexDeletion(complexDeletionColumns.get(i), complexDeletions.get(i));
            }
            for (int i = 0; i < cells.size(); i++)
                builder.addCell(cells.get(i));
            return builder.build();
        }
    }

    /// A [Row.Builder] that keeps what it is given in a [RecordedRow], which [#take] hands over in place of the row
    /// [#build] would give.
    public static final class RowRecorder implements Row.Builder
    {
        private RecordedRow row;

        public RecordedRow take()
        {
            RecordedRow taken = row;
            row = null;
            return taken;
        }

        @Override
        public Row.Builder copy()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isSorted()
        {
            return false;
        }

        @Override
        public void newRow(Clustering<?> clustering)
        {
            assert row == null : "The recorded row was not taken";
            row = new RecordedRow(clustering);
        }

        @Override
        public Clustering<?> clustering()
        {
            return row.clustering;
        }

        @Override
        public void addPrimaryKeyLivenessInfo(LivenessInfo info)
        {
            row.liveness = info;
        }

        @Override
        public void addRowDeletion(Row.Deletion deletion)
        {
            if (!deletion.isLive())
                row.deletion = deletion;
        }

        @Override
        public void addCell(Cell<?> cell)
        {
            row.cells.add(cell);
        }

        @Override
        public void addComplexDeletion(ColumnMetadata column, DeletionTime complexDeletion)
        {
            // a collection written at the lowest timestamp that CQL accepts has a deletion that deletes nothing
            if (complexDeletion.markedForDeleteAt() == Long.MIN_VALUE)
                return;
            if (row.complexDeletions == null)
            {
                row.complexDeletionColumns = new ArrayList<>(1);
                row.complexDeletions = new ArrayList<>(1);
            }
            row.complexDeletionColumns.add(column);
            row.complexDeletions.add(complexDeletion);
        }

        @Override
        public Row build()
        {
            throw new UnsupportedOperationException();
        }
    }

    /// A cell of a row to write, with the parts of its key below the row.
    private static final class CellEntry
    {
        final Cell<?> cell;
        final int columnId;
        /// The key of the cell's path below its column, or null for a simple column.
        final byte[] pathKey;

        CellEntry(Cell<?> cell, int columnId, byte[] pathKey)
        {
            this.cell = cell;
            this.columnId = columnId;
            this.pathKey = pathKey;
        }
    }

    private static final Comparator<CellEntry> CELL_ORDER = (a, b) ->
    {
        int c = Integer.compare(a.columnId, b.columnId);
        if (c != 0 || a.pathKey == null)
            return c;
        return compareUnsigned(a.pathKey, b.pathKey);
    };

    /// A row to write: its key and its cells in key order.
    private static final class RowEntry
    {
        final RecordedRow row;
        final byte[] clusteringKey;
        CellEntry[] cells;

        RowEntry(RecordedRow row, byte[] clusteringKey)
        {
            this.row = row;
            this.clusteringKey = clusteringKey;
        }
    }

    /// The most bytes [ByteSource#variableLengthUnsignedInteger] takes for a column index.
    private static final int MAX_COLUMN_ID_LENGTH = 9;

    private static final Comparator<RowEntry> ROW_ORDER = (a, b) -> compareUnsigned(a.clusteringKey, b.clusteringKey);

    private static int compareUnsigned(byte[] a, byte[] b)
    {
        return FastByteOperations.compareUnsigned(a, 0, a.length, b, 0, b.length);
    }

    /// Collects the rows of a partition recorded by a [RowRecorder]. A row given as a [Row], a partition or range
    /// deletion, and what comes after it go to a [TriePartitionUpdate.Builder], with the rows recorded before.
    public static final class UpdateBuilder implements PartitionUpdate.Builder
    {
        private final TableMetadata metadata;
        private final DecoratedKey key;
        private final RegularAndStaticColumns columns;
        private final List<RecordedRow> rows = new ArrayList<>(1);
        private TriePartitionUpdate.Builder builder;

        public UpdateBuilder(TableMetadata metadata, DecoratedKey key, RegularAndStaticColumns columns)
        {
            this.metadata = metadata;
            this.key = key;
            this.columns = columns;
        }

        public void add(RecordedRow row)
        {
            if (builder != null)
                builder.add(row.toRow(metadata));
            else if (!row.isEmpty())
                rows.add(row);
        }

        @Override
        public void add(Row row)
        {
            builder().add(row);
        }

        @Override
        public void addPartitionDeletion(DeletionTime deletionTime)
        {
            builder().addPartitionDeletion(deletionTime);
        }

        @Override
        public void add(RangeTombstone range)
        {
            builder().add(range);
        }

        private TriePartitionUpdate.Builder builder()
        {
            if (builder == null)
            {
                builder = new TriePartitionUpdate.Builder(metadata, key, columns);
                for (int i = 0; i < rows.size(); i++)
                    builder.add(rows.get(i).toRow(metadata));
                rows.clear();
            }
            return builder;
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return key;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return columns;
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return builder != null ? builder.partitionLevelDeletion() : DeletionTime.LIVE;
        }

        @Override
        public PartitionUpdate build()
        {
            if (builder == null && !rows.isEmpty())
            {
                RowEntry[] entries = sortedRows();
                // An update too large for a mutation is refused with its mutation, and is not written out first.
                if (entries != null && !exceedsMaxMutationSize(entries))
                    return write(entries);
            }
            return builder().build();
        }

        /// Whether a mutation of the rows is certain to be larger than [IMutation#MAX_MUTATION_SIZE] in the commit log:
        /// it holds the partition key and the value of every cell as they are, and a payload tag and flags per cell.
        private boolean exceedsMaxMutationSize(RowEntry[] rows)
        {
            long size = CommitLogSegment.ENTRY_OVERHEAD_SIZE + key.getKey().remaining();
            for (RowEntry row : rows)
            {
                for (CellEntry cell : row.cells)
                    size += 2L + cell.cell.valueSize();
            }
            return size > IMutation.MAX_MUTATION_SIZE;
        }

        /// The rows in key order with their cells in key order, or null if a row has a deletion or shares its
        /// clustering with another, or two cells of a row share a key.
        private RowEntry[] sortedRows()
        {
            Object2IntHashMap<ColumnIdentifier> staticIds = null;
            Object2IntHashMap<ColumnIdentifier> regularIds = null;
            RowEntry[] entries = new RowEntry[rows.size()];
            boolean sorted = true;
            for (int i = 0; i < entries.length; i++)
            {
                RecordedRow row = rows.get(i);
                if (row.hasDeletion())
                    return null;

                boolean isStatic = row.clustering == Clustering.STATIC_CLUSTERING;
                Object2IntHashMap<ColumnIdentifier> columnIds;
                if (isStatic)
                    columnIds = staticIds != null ? staticIds : (staticIds = TrieBackedRow.columnIdsMap(metadata.staticColumns()));
                else
                    columnIds = regularIds != null ? regularIds : (regularIds = TrieBackedRow.columnIdsMap(metadata.regularColumns()));

                ByteComparable clustering = metadata.comparator.asByteComparable(row.clustering);
                RowEntry entry = new RowEntry(row, ByteSourceInverse.readBytes(clustering.asComparableBytes(BYTE_COMPARABLE_VERSION)));
                entry.cells = sortedCells(row.cells, columnIds);
                if (entry.cells == null)
                    return null;
                entries[i] = entry;
                if (i > 0 && sorted && ROW_ORDER.compare(entries[i - 1], entry) >= 0)
                    sorted = false;
            }

            if (!sorted)
            {
                Arrays.sort(entries, ROW_ORDER);
                for (int i = 1; i < entries.length; i++)
                {
                    if (ROW_ORDER.compare(entries[i - 1], entries[i]) == 0)
                        return null;
                }
            }
            return entries;
        }

        private static CellEntry[] sortedCells(List<Cell<?>> cells, Object2IntHashMap<ColumnIdentifier> columnIds)
        {
            CellEntry[] entries = new CellEntry[cells.size()];
            boolean sorted = true;
            for (int i = 0; i < entries.length; i++)
            {
                Cell<?> cell = cells.get(i);
                CellPath path = cell.path();
                byte[] pathKey = path == null
                                 ? null
                                 : ByteSourceInverse.readBytes(TrieBackedRow.cellPathKey(cell.column(), path, BYTE_COMPARABLE_VERSION));
                entries[i] = new CellEntry(cell, columnIds.getValue(cell.column().name), pathKey);
                if (i > 0 && sorted && CELL_ORDER.compare(entries[i - 1], entries[i]) >= 0)
                    sorted = false;
            }

            if (!sorted)
            {
                Arrays.sort(entries, CELL_ORDER);
                for (int i = 1; i < entries.length; i++)
                {
                    if (CELL_ORDER.compare(entries[i - 1], entries[i]) == 0)
                        return null;
                }
            }
            return entries;
        }

        private TriePartitionUpdate write(RowEntry[] rows)
        {
            EncodingStats.Collector statsCollector = new EncodingStats.Collector();
            long dataSize = 0;
            boolean hasStaticRow = false;
            int maxKeyLength = 0;
            int columnCount = 0;
            int rowsColumnCount = 0;
            for (RowEntry row : rows)
            {
                LivenessInfo liveness = row.row.liveness;
                statsCollector.update(liveness);
                dataSize += liveness.dataSize();
                boolean isStatic = row.row.clustering == Clustering.STATIC_CLUSTERING;
                hasStaticRow |= isStatic;
                int maxPathLength = 0;
                int rowColumnCount = 0;
                int lastColumnId = -1;
                for (CellEntry cell : row.cells)
                {
                    statsCollector.update(cell.cell);
                    dataSize += cell.cell.dataSizeWithoutPath();
                    if (cell.pathKey != null)
                        maxPathLength = Math.max(maxPathLength, cell.pathKey.length);
                    if (cell.columnId != lastColumnId)
                        ++rowColumnCount;
                    lastColumnId = cell.columnId;
                }
                maxKeyLength = Math.max(maxKeyLength, row.clusteringKey.length + MAX_COLUMN_ID_LENGTH + maxPathLength);
                columnCount += rowColumnCount;
                if (!isStatic)
                    rowsColumnCount += rowColumnCount;
            }
            EncodingStats stats = statsCollector.get();
            SerializationHeader header = new SerializationHeader(false, metadata, columns, stats);

            byte[] serialized;
            int trieLength;
            try (DataOutputBuffer out = DataOutputBuffer.scratchBuffer.get())
            {
                serializeHeader(rows.length, Ints.saturatedCast(dataSize), header, out);
                int headerLength = out.getLength();
                writeTrie(rows, header, maxKeyLength, out);
                trieLength = out.getLength() - headerLength;

                // The trie is preceded by its length, which is only known once it is written.
                ByteBuffer written = out.buffer();
                serialized = new byte[headerLength + TypeSizes.sizeofUnsignedVInt(trieLength) + trieLength];
                written.get(serialized, 0, headerLength);
                ByteBuffer trieStart = ByteBuffer.wrap(serialized, headerLength, serialized.length - headerLength);
                VIntCoding.writeUnsignedVInt32(trieLength, trieStart);
                written.get(serialized, trieStart.position(), trieLength);
                setLengthOfSingleUpdate(ByteBuffer.wrap(serialized));
            }
            catch (IOException e)
            {
                // The output is in memory.
                throw new AssertionError(e);
            }

            ByteBuffer trieBytes = ByteBuffer.wrap(serialized, serialized.length - trieLength, trieLength).slice();
            if (TriePartitionUpdateSerializer.CHECKS_SERIALIZED_TRIES)
                checkSerialized(trieBytes, header);
            DeserializationHelper helper = new DeserializationHelper(metadata, MessagingService.current_version, DeserializationHelper.Flag.LOCAL);
            DeletionAwareTrie<Object, TrieTombstoneMarker> onDiskTrie =
                OnDiskDeletionAwareTrie.open(trieBytes,
                                             new TriePartitionUpdateSerializer.ContentSerDe(header, helper, false, false),
                                             new TriePartitionUpdateSerializer.MarkerSerDe(header),
                                             BYTE_COMPARABLE_VERSION,
                                             -1);
            return new TriePartitionUpdate(metadata, key, columns, stats, rows.length, 0, Ints.saturatedCast(dataSize),
                                           DeletionTime.LIVE, hasStaticRow, onDiskTrie, serialized, columnCount, rowsColumnCount,
                                           statsCollector.hasDeletionOrExpiring());
        }

        private void checkSerialized(ByteBuffer trieBytes, SerializationHeader header)
        {
            try
            {
                TriePartitionUpdateSerializer.checkSerialized(trieBytes, metadata, header);
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
        }

        /// Writes the partition marker at the root, the liveness of each row at its clustering, the cells of the row
        /// below that, and a complex column marker above the cells of each complex column, as
        /// [TriePartitionUpdate.Builder] places them. The entries are written in descending order, which lays the
        /// trie out as [TriePartitionUpdateSerializer] does.
        private static void writeTrie(RowEntry[] rows, SerializationHeader header, int maxKeyLength, DataOutputPlus out) throws IOException
        {
            byte[] key = new byte[maxKeyLength];
            try (ForwardOnDiskTrieWriter<Object> writer = new ForwardOnDiskTrieWriter<>(out, new TriePartitionUpdateSerializer.ContentSerDe(header), Direction.REVERSE))
            {
                for (int r = rows.length - 1; r >= 0; --r)
                {
                    RowEntry row = rows[r];
                    int rowLength = row.clusteringKey.length;
                    System.arraycopy(row.clusteringKey, 0, key, 0, rowLength);
                    int complexColumnId = -1;
                    for (int c = row.cells.length - 1; c >= 0; --c)
                    {
                        CellEntry cell = row.cells[c];
                        if (complexColumnId >= 0 && cell.columnId != complexColumnId)
                        {
                            writer.add(key, writeColumnId(complexColumnId, key, rowLength), TrieBackedRow.COMPLEX_COLUMN_MARKER);
                            complexColumnId = -1;
                        }
                        int columnLength = writeColumnId(cell.columnId, key, rowLength);
                        if (cell.pathKey == null)
                        {
                            writer.addLeaf(key, columnLength, cell.cell);
                            continue;
                        }
                        complexColumnId = cell.columnId;
                        System.arraycopy(cell.pathKey, 0, key, columnLength, cell.pathKey.length);
                        writer.addLeaf(key, columnLength + cell.pathKey.length, cell.cell);
                    }
                    if (complexColumnId >= 0)
                        writer.add(key, writeColumnId(complexColumnId, key, rowLength), TrieBackedRow.COMPLEX_COLUMN_MARKER);
                    // A row with cells and no primary key liveness has the empty one, which marks it as present.
                    writer.add(key, rowLength, row.row.liveness);
                }
                writer.add(key, 0, PARTITION_MARKER);
                writer.finish();
            }
        }

        private static int writeColumnId(int columnId, byte[] key, int position)
        {
            ByteSource source = ByteSource.variableLengthUnsignedInteger(columnId);
            for (int b = source.next(); b != ByteSource.END_OF_STREAM; b = source.next())
                key[position++] = (byte) b;
            return position;
        }

        /// Writes the serialization of a mutation of only this update, as `Mutation.MutationSerializer` gives it, with
        /// the update as [PartitionUpdate.PartitionUpdateSerializer] and [TriePartitionUpdateSerializer] write it, up to
        /// the length of its trie, and without that of the update.
        private void serializeHeader(int rowCount, int dataSize, SerializationHeader header, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(1);
            out.writeInt(0);
            metadata.id.serialize(out);
            out.writeByte(1);
            ByteBufferUtil.writeWithVIntLength(key.getKey(), out);
            out.writeByte(0);
            out.writeUnsignedVInt32(rowCount);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32(dataSize);
            SerializationHeader.serializer.serializeForMessaging(header, null, out, true);
            TriePartitionUpdateSerializer.serializeColumnIndexes(metadata, header.columns(), out);
        }
    }
}
