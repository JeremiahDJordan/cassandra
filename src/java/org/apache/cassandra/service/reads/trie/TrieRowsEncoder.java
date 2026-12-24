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

package org.apache.cassandra.service.reads.trie;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.EncodedRows;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Writes the rows of trie read responses in the encoding of `ROWS` results, for a selection of plain columns. The values
/// are copied from the tries, without building the rows.
final class TrieRowsEncoder
{
    /// Below the size of humongous objects for all region sizes of G1.
    private static final int MAX_BUFFER_SIZE = 128 * 1024;
    private static final int NULL_LENGTH = -1;
    /// Stands for a missing cell. An empty value can be at the start of the data.
    private static final long NO_CELL = -1;

    private final TableMetadata table;
    private final ColumnMetadata[] columns;
    private final ProtocolVersion protocolVersion;
    private final boolean hasPartitionKeyColumns;
    private final boolean hasClusteringColumns;

    /// The buffers with the rows, except for the current one.
    private final List<ByteBuffer> buffers = new ArrayList<>(1);
    /// If the rows are needed in another order, each of them.
    @Nullable
    private final List<ByteBuffer> rows;
    private byte[] buffer = ByteBufferUtil.EMPTY_BYTE_BUFFER.array();
    private int position;
    private int rowCount;
    private int lastRowSize;

    /// The columns of the current response that are selected.
    private Cells statics;
    private Cells regulars;
    private ByteBuffer trie;

    private ByteBuffer[] partitionKey;
    private boolean hasStaticCells;
    private boolean hasRows;

    /// The clustering of the last row and where each component ends in its path. Those that the next row has in common with
    /// it are not decoded again.
    private final ByteBuffer[] clustering;
    private final int[] clusteringEnds;
    private boolean hasClustering;

    /// Where the values of the current row are.
    private final ByteBuffer[] sources;
    private final int[] positions;
    private final int[] lengths;

    TrieRowsEncoder(TableMetadata table, List<ColumnMetadata> columns, ProtocolVersion protocolVersion, boolean keepsRows)
    {
        this.table = table;
        this.columns = columns.toArray(new ColumnMetadata[0]);
        this.protocolVersion = protocolVersion;
        this.rows = keepsRows ? new ArrayList<>() : null;
        this.clustering = new ByteBuffer[table.comparator.size()];
        this.clusteringEnds = new int[clustering.length];
        this.sources = new ByteBuffer[this.columns.length];
        this.positions = new int[this.columns.length];
        this.lengths = new int[this.columns.length];
        boolean hasPartitionKeyColumns = false;
        boolean hasClusteringColumns = false;
        for (ColumnMetadata column : this.columns)
        {
            hasPartitionKeyColumns |= column.isPartitionKey();
            hasClusteringColumns |= column.isClusteringColumn();
        }
        this.hasPartitionKeyColumns = hasPartitionKeyColumns;
        this.hasClusteringColumns = hasClusteringColumns;
    }

    /// Returns the rows of the responses that were added, with the one at `rowOrder[i]` as row `i` if it is not null.
    EncodedRows build(@Nullable int[] rowOrder)
    {
        assert (rowOrder != null) == (rows != null);
        if (rowOrder == null)
        {
            finishBuffer();
            return new EncodedRows(rowCount, columns.length, lastRowSize, buffers);
        }
        List<ByteBuffer> ordered = new ArrayList<>(rowOrder.length);
        for (int row : rowOrder)
            ordered.add(rows.get(row));
        int lastSize = ordered.isEmpty() ? 0 : ordered.get(ordered.size() - 1).remaining();
        return new EncodedRows(ordered.size(), columns.length, lastSize, ordered);
    }

    void add(TrieReadResponse.TrieDataResponse response)
    {
        int rowsBefore = rowCount;
        if (response.liveTrieLength() > 0 && response.liveTrieRootPos > 0)
            addRows(response);
        if (rowCount - rowsBefore != response.rowCount)
            throw new IllegalStateException("Trie read response has " + (rowCount - rowsBefore) + " rows instead of " + response.rowCount);
    }

    private void addRows(TrieReadResponse.TrieDataResponse response)
    {
        trie = response.liveTrieBuffer();
        statics = new Cells(columns, true, response.staticColumnNames, response.staticColumnIndexes);
        regulars = new Cells(columns, false, response.regularColumnNames, response.regularColumnIndexes);
        boolean isReversed = response.isReversed();
        if (buffer.length == 0)
            buffer = new byte[(int) Math.min(MAX_BUFFER_SIZE, response.liveTrieLength() + 8L * columns.length * response.rowCount)];

        boolean isSinglePartition = response.isSinglePartition();
        int keyLength = 0;
        Content content = new Content();
        Trie<Content> partitions = OnDiskTrie.open(trie, content, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, response.liveTrieRootPos);
        if (isSinglePartition)
        {
            startPartition(response.singlePartitionKey);
            if (isReversed)
                readStaticRow(partitions.tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH), content);
        }

        try (Cursor<Content> cursor = partitions.cursor(isReversed ? Direction.REVERSE : Direction.FORWARD))
        {
            TrackedPath path = new TrackedPath();
            Content next = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            if (next == null)
                next = cursor.advanceToContent(path);
            while (next != null)
            {
                switch (content.type)
                {
                    case TrieCellCodec.TYPE_LIVENESS:
                    case TrieCellCodec.TYPE_EMPTY_LIVENESS:
                        if (TrieBackedPartition.isStaticClusteringPath(path.keyBytes, keyLength, path.keyPos - keyLength))
                        {
                            // The static row of a reversed response comes last, and has been read before.
                            next = readRow(cursor, path, content, isReversed ? null : statics);
                        }
                        else
                        {
                            if (hasClusteringColumns)
                                readClustering(path, keyLength);
                            next = readRow(cursor, path, content, regulars);
                            if (isReversed)
                                regulars.reverseComplex();
                            writeRow();
                            regulars.clear();
                            hasRows = true;
                        }
                        break;
                    case TrieCellCodec.TYPE_PARTITION_MARKER:
                    case TrieCellCodec.TYPE_PARTITION_DATA:
                        if (!isSinglePartition)
                        {
                            finishPartition();
                            keyLength = path.keyPos;
                            startPartition(hasPartitionKeyColumns ? partitionKey(path) : null);
                        }
                        // fall through
                    default:
                        next = cursor.advanceToContent(path);
                }
            }
        }
        finishPartition();
    }

    private ByteBuffer partitionKey(TrackedPath path)
    {
        ByteSource.Peekable source = ByteSource.peekable(ByteSource.preencoded(path.keyBytes, 0, path.keyPos));
        return ByteBuffer.wrap(DecoratedKey.keyFromByteSource(source, TrieBackedPartition.BYTE_COMPARABLE_VERSION, table.partitioner));
    }

    private void startPartition(@Nullable ByteBuffer key)
    {
        partitionKey = hasPartitionKeyColumns ? SelectStatement.getComponents(table, key) : null;
        statics.clear();
        hasClustering = false;
        hasStaticCells = false;
        hasRows = false;
    }

    /// A partition without rows is only in a response with static cells if those are to be returned.
    private void finishPartition()
    {
        if (hasStaticCells && !hasRows)
            writeRow();
        hasStaticCells = false;
    }

    private void readClustering(TrackedPath path, int start)
    {
        // A component only ends at a 0 if the byte after it doesn't escape it, so that one has to be the same too.
        int shared = 0;
        while (hasClustering && shared < clustering.length && clusteringEnds[shared] < path.commonLength)
            start = clusteringEnds[shared++];
        ByteSource.PreencodedBytes source = ByteSource.preencoded(path.keyBytes, start, path.keyPos - start);
        for (int i = shared; i < clustering.length; i++)
        {
            clustering[i] = table.comparator.clusteringComponentFromByteComparable(ByteBufferAccessor.instance, i, source.next(), source,
                                                                                   TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            clusteringEnds[i] = source.position();
        }
        hasClustering = true;
    }

    private void readStaticRow(@Nullable Trie<Content> row, Content content)
    {
        if (row == null)
            return;
        try (Cursor<Content> cursor = row.cursor(Direction.FORWARD))
        {
            TrackedPath path = new TrackedPath();
            readRow(cursor, path, content, statics);
        }
    }

    /// Reads the cells of the row that `cursor` is at, and returns the content after them, where the cursor is then.
    @Nullable
    private Content readRow(Cursor<Content> cursor, TrackedPath path, Content content, @Nullable Cells cells)
    {
        int rowEnd = path.keyPos;
        path.commonLength = rowEnd;
        Content next = cursor.advanceToContent(path);
        while (next != null && path.commonLength >= rowEnd)
        {
            if (content.type == TrieCellCodec.TYPE_CELL || content.type == TrieCellCodec.TYPE_PACKED_CELLS)
            {
                if (cells == statics)
                    hasStaticCells = true;
                if (cells != null && content.type == TrieCellCodec.TYPE_PACKED_CELLS)
                    cells.addPacked(path.keyBytes, rowEnd, path.keyPos, content.value, trie);
                else if (cells != null)
                    cells.add(path.keyBytes, rowEnd, path.keyPos, content.value, trie);
            }
            next = cursor.advanceToContent(path);
        }
        return next;
    }

    /// Writes the row that was read last, or only the static cells of the partition if there was none.
    private void writeRow()
    {
        int size = 4 * columns.length;
        for (int i = 0; i < columns.length; i++)
        {
            ColumnMetadata column = columns[i];
            switch (column.kind)
            {
                case PARTITION_KEY:
                    setValue(i, partitionKey[column.position()]);
                    break;
                case CLUSTERING:
                    setValue(i, hasClustering ? clustering[column.position()] : null);
                    break;
                default:
                    Cells cells = column.isStatic() ? statics : regulars;
                    if (column.isComplex())
                        setValue(i, cells.complex(i, protocolVersion));
                    else
                        setCell(i, cells.simple(i));
            }
            size += Math.max(0, lengths[i]);
        }

        int start = reserve(size);
        for (int i = 0; i < columns.length; i++)
        {
            int length = lengths[i];
            ByteArrayUtil.putInt(buffer, position, length);
            position += 4;
            if (length > 0)
            {
                ByteBufferUtil.copyBytes(sources[i], positions[i], buffer, position, length);
                position += length;
            }
        }
        if (rows != null)
            rows.add(ByteBuffer.wrap(buffer, start, position - start));
        rowCount++;
        lastRowSize = position - start;
    }

    private void setValue(int i, @Nullable ByteBuffer value)
    {
        sources[i] = value;
        positions[i] = value == null ? 0 : value.position();
        lengths[i] = value == null ? NULL_LENGTH : value.remaining();
    }

    private void setCell(int i, long cell)
    {
        sources[i] = trie;
        positions[i] = (int) (cell >>> 32);
        lengths[i] = cell == NO_CELL ? NULL_LENGTH : (int) cell;
    }

    /// Makes room for `size` bytes and returns where they start.
    private int reserve(int size)
    {
        if (buffer.length - position < size)
        {
            finishBuffer();
            buffer = new byte[Math.max(size, Math.min(MAX_BUFFER_SIZE, 2 * buffer.length))];
            position = 0;
        }
        return position;
    }

    private void finishBuffer()
    {
        if (position > 0)
            buffers.add(ByteBuffer.wrap(buffer, 0, position));
    }

    /// What the cursor is at: a type of [TrieCellCodec], and the position and the length of its value if it is a cell, or of the
    /// payload if it is packed cells.
    private static final class Content implements OnDiskCursor.DataDeserializer<Content>
    {
        int type;
        long value;

        @Override
        public boolean isCompact()
        {
            return true;
        }

        @Override
        public Content deserialize(DataInputPlus in, int length) throws IOException
        {
            long end = OnDiskCursor.position(in) + length;
            return deserialize(in.readUnsignedByte(), in, end);
        }

        @Override
        public Content deserialize(int first, DataInputPlus in, int length) throws IOException
        {
            return deserialize(first, in, OnDiskCursor.position(in) + length);
        }

        private Content deserialize(int header, DataInputPlus in, long end) throws IOException
        {
            type = TrieCellCodec.type(header);
            if (type == TrieCellCodec.TYPE_CELL)
            {
                TrieCellCodec.skipTimes(header, in);
                long start = OnDiskCursor.position(in);
                if (start > end)
                    throw new IOException("Cell read " + (start - end) + " bytes past the end of its payload");
                value = start << 32 | (end - start);
            }
            else if (type == TrieCellCodec.TYPE_PACKED_CELLS)
            {
                long start = OnDiskCursor.position(in) - 1;
                value = start << 32 | (end - start);
            }
            return this;
        }
    }

    /// The selected static or regular cells of a row.
    private static final class Cells
    {
        private final ColumnMetadata[] columns;
        /// The index in the trie of each selected column, or -1 if it is not one of these cells or not in the trie.
        private final int[] indexes;
        /// By their index in the trie, the selected columns and their cells, with those of complex columns in lists.
        private final ColumnMetadata[] byIndex;
        private final long[] simple;
        private final List<Cell<?>>[] complex;
        private final int[] columnEnd = new int[1];

        @SuppressWarnings("unchecked")
        Cells(ColumnMetadata[] columns, boolean isStatic, ByteBuffer[] names, int[] trieIndexes)
        {
            this.columns = columns;
            this.indexes = new int[columns.length];
            int next = 0;
            int end = 0;
            for (int i = 0; i < columns.length; i++)
            {
                indexes[i] = -1;
                if (isStatic ? !columns[i].isStatic() : !columns[i].isRegular())
                    continue;
                indexes[i] = TrieNativeReadExecutor.findTrieColId(columns[i].name.bytes, next++, names, trieIndexes);
                end = Math.max(end, indexes[i] + 1);
            }
            this.byIndex = new ColumnMetadata[end];
            this.simple = new long[end];
            Arrays.fill(simple, NO_CELL);
            boolean hasComplex = false;
            for (int i = 0; i < columns.length; i++)
            {
                if (indexes[i] < 0)
                    continue;
                byIndex[indexes[i]] = columns[i];
                hasComplex |= columns[i].isComplex();
            }
            this.complex = hasComplex ? new List[end] : null;
        }

        void clear()
        {
            Arrays.fill(simple, NO_CELL);
            if (complex == null)
                return;
            for (List<Cell<?>> cells : complex)
            {
                if (cells != null)
                    cells.clear();
            }
        }

        /// Adds the cell whose path in the row is the part of `path` from `start` to `end`.
        void add(byte[] path, int start, int end, long value, ByteBuffer trie)
        {
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path, start, end, columnEnd);
            if (index >= byIndex.length || byIndex[index] == null)
                return;
            ColumnMetadata column = byIndex[index];
            if (!column.isComplex())
            {
                simple[index] = value;
                return;
            }
            CellPath cellPath = TrieBackedRow.cellPath(column, ByteSource.peekable(ByteSource.preencoded(path, columnEnd[0], end - columnEnd[0])));
            ByteBuffer slice = trie.duplicate();
            slice.position((int) (value >>> 32)).limit((int) (value >>> 32) + (int) value);
            if (complex[index] == null)
                complex[index] = new ArrayList<>();
            complex[index].add(BufferCell.live(column, 0, slice, cellPath));
        }

        /// Adds the cells in a payload whose path in the row is the part of `path` from `start` to `end`.
        void addPacked(byte[] path, int start, int end, long payload, ByteBuffer trie)
        {
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path, start, end, columnEnd);
            if (index >= byIndex.length || byIndex[index] == null)
                return;
            ByteBuffer slice = trie.duplicate();
            slice.position((int) (payload >>> 32)).limit((int) (payload >>> 32) + (int) payload);
            if (complex[index] == null)
                complex[index] = new ArrayList<>();
            try
            {
                for (PackedCells.Reader cell = PackedCells.valueReader(slice); cell.next(); )
                    complex[index].add(BufferCell.live(byIndex[index], 0, cell.valueSlice(), CellPath.create(cell.pathSlice())));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        /// Puts the cells of each complex column in their order after they were added in reverse.
        void reverseComplex()
        {
            if (complex == null)
                return;
            for (List<Cell<?>> cells : complex)
            {
                if (cells != null)
                    Collections.reverse(cells);
            }
        }

        long simple(int i)
        {
            return indexes[i] < 0 ? NO_CELL : simple[indexes[i]];
        }

        @Nullable
        ByteBuffer complex(int i, ProtocolVersion protocolVersion)
        {
            List<Cell<?>> cells = indexes[i] < 0 ? null : complex[indexes[i]];
            if (cells == null || cells.isEmpty())
                return null;
            return columns[i].type.isCollection()
                   ? ((CollectionType<?>) columns[i].type).serializeForNativeProtocol(cells.iterator())
                   : ((UserType) columns[i].type).serializeForNativeProtocol(cells.iterator(), protocolVersion);
        }
    }
}
