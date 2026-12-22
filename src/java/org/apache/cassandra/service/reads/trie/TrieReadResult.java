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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Result of a coordinator trie read holding one or more resolved [TrieReadResponse.TrieDataResponse] segments.
/// Converts lazily to a [PartitionIterator] or exposes raw segments for direct native protocol encoding.
public final class TrieReadResult implements AutoCloseable
{
    private final ReadCommand command;
    private final TableMetadata metadata;
    private final List<TrieReadResponse.TrieDataResponse> segments;
    /// For a top-k read, result position `i` holds the row at key order `rowOrder[i]` of the only segment.
    @Nullable
    private final int[] rowOrder;
    private final AtomicBoolean released = new AtomicBoolean();

    public TrieReadResult(ReadCommand command,
                          TableMetadata metadata,
                          List<TrieReadResponse.TrieDataResponse> segments)
    {
        this(command, metadata, segments, null);
    }

    public TrieReadResult(ReadCommand command,
                          TableMetadata metadata,
                          List<TrieReadResponse.TrieDataResponse> segments,
                          @Nullable int[] rowOrder)
    {
        assert rowOrder == null || (segments.size() == 1 && rowOrder.length == segments.get(0).rowCount);
        this.command = command;
        this.metadata = metadata;
        this.segments = segments;
        this.rowOrder = rowOrder;
    }

    public static TrieReadResult single(ReadCommand command,
                                        TableMetadata metadata,
                                        TrieReadResponse.TrieDataResponse segment)
    {
        return new TrieReadResult(command, metadata, Collections.singletonList(segment));
    }

    public ReadCommand command()
    {
        return command;
    }

    public TableMetadata metadata()
    {
        return metadata;
    }

    public List<TrieReadResponse.TrieDataResponse> segments()
    {
        if (released.get())
            throw new IllegalStateException("TrieReadResult has already been released");
        return segments;
    }

    @Nullable
    public int[] rowOrder()
    {
        return rowOrder;
    }

    /// Releases any pooled off-heap buffers owned by segments in this result. Idempotent.
    public void release()
    {
        if (!released.compareAndSet(false, true))
            return;
        for (int i = 0; i < segments.size(); i++)
            segments.get(i).release();
    }

    @Override
    public void close()
    {
        release();
    }

    /// Converts all segments to a Cassandra [PartitionIterator], applying the static-only partition rule
    /// (`command.selectsFullPartition()` / `returnStaticContentOnPartitionWithNoRows`) and omitting unqueried columns.
    public PartitionIterator toPartitionIterator()
    {
        if (released.get())
            throw new IllegalStateException("TrieReadResult has already been released");
        try
        {
            List<MaterializedPartition> partitions = new ArrayList<>();
            boolean selectsFullPartition = command.selectsFullPartition();

            for (int i = 0; i < segments.size(); i++)
                decodeSegmentInto(segments.get(i), selectsFullPartition, partitions);

            return new ListPartitionIterator(rowOrder == null ? partitions : reorder(partitions, rowOrder));
        }
        finally
        {
            release();
        }
    }

    /// Returns the rows of `partitions` in `rowOrder` order, grouping consecutive rows of the same partition.
    private List<MaterializedPartition> reorder(List<MaterializedPartition> partitions, int[] rowOrder)
    {
        List<MaterializedPartition> rowPartitions = new ArrayList<>(rowOrder.length);
        List<Row> rows = new ArrayList<>(rowOrder.length);
        for (int p = 0; p < partitions.size(); p++)
        {
            MaterializedPartition partition = partitions.get(p);
            if (partition.rows.isEmpty())
            {
                rowPartitions.add(partition);
                rows.add(null);
            }
            for (int r = 0; r < partition.rows.size(); r++)
            {
                rowPartitions.add(partition);
                rows.add(partition.rows.get(r));
            }
        }
        if (rows.size() != rowOrder.length)
            throw new IllegalStateException("Trie read result has " + rows.size() + " rows but a row order of " + rowOrder.length);

        List<MaterializedPartition> out = new ArrayList<>(rowOrder.length);
        MaterializedPartition current = null;
        List<Row> currentRows = null;
        for (int i = 0; i < rowOrder.length; i++)
        {
            MaterializedPartition partition = rowPartitions.get(rowOrder[i]);
            Row row = rows.get(rowOrder[i]);
            if (current == null || !current.key.equals(partition.key) || row == null || currentRows.isEmpty())
            {
                currentRows = new ArrayList<>(1);
                current = new MaterializedPartition(metadata, partition.key, partition.staticRow, currentRows, partition.reversed);
                out.add(current);
            }
            if (row != null)
                currentRows.add(row);
        }
        return out;
    }

    private void decodeSegmentInto(TrieReadResponse.TrieDataResponse segment,
                                   boolean selectsFullPartition,
                                   List<MaterializedPartition> out)
    {
        if (segment.liveTrieLength() == 0 || segment.liveTrieRootPos <= 0)
            return;

        SerializationHeader header = new SerializationHeader(false,
                                                             metadata,
                                                             metadata.regularAndStaticColumns(),
                                                             segment.liveEncodingStats);
        DeserializationHelper desHelper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
        TrieTableSerDe.ContentSerDe contentSerDe = new TrieTableSerDe.ContentSerDe(header, desHelper, false);

        Trie<Object> trie = OnDiskTrie.open(segment.liveTrieBuffer(),
                                            contentSerDe,
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            false,
                                            segment.liveTrieRootPos);

        Int2IntHashMap staticMap = TrieReadMergeResolver.buildColumnIndexRemap(
            segment.staticColumnNames, segment.staticColumnIndexes, metadata.regularAndStaticColumns().statics);
        Int2IntHashMap regularMap = TrieReadMergeResolver.buildColumnIndexRemap(
            segment.regularColumnNames, segment.regularColumnIndexes, metadata.regularAndStaticColumns().regulars);

        ColumnMetadata[] statics = columnsArray(metadata.regularAndStaticColumns().statics);
        ColumnMetadata[] regulars = columnsArray(metadata.regularAndStaticColumns().regulars);

        if (segment.isSinglePartition())
        {
            DecoratedKey dk = metadata.partitioner.decorateKey(segment.singlePartitionKey);
            MaterializedPartition part = decodePartitionTrie(dk, trie, segment.isReversed(), staticMap, regularMap, statics, regulars, selectsFullPartition);
            if (part != null)
                out.add(part);
            return;
        }

        // Multi-partition segment: walk partition roots in ascending order.
        List<byte[]> partitionPrefixes = new ArrayList<>();
        try (Cursor<Object> cursor = trie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (TrieBackedPartition.isPartitionBoundary(content))
                {
                    partitionPrefixes.add(Arrays.copyOf(path.keyBytes, path.keyPos));
                    long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                    continue;
                }
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }

        for (int i = 0; i < partitionPrefixes.size(); i++)
        {
            byte[] pkPrefix = partitionPrefixes.get(i);
            ByteComparable pkBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkPrefix);
            DecoratedKey dk = BufferDecoratedKey.fromByteComparable(pkBc, TrieBackedPartition.BYTE_COMPARABLE_VERSION, metadata.partitioner);
            Trie<Object> tail = trie.tailTrie(pkBc);
            if (tail == null)
                continue;
            MaterializedPartition part = decodePartitionTrie(dk, tail, segment.isReversed(), staticMap, regularMap, statics, regulars, selectsFullPartition);
            if (part != null)
                out.add(part);
        }
    }

    @Nullable
    private MaterializedPartition decodePartitionTrie(DecoratedKey dk,
                                                      Trie<Object> partitionTrie,
                                                      boolean reversed,
                                                      @Nullable Int2IntHashMap staticMap,
                                                      @Nullable Int2IntHashMap regularMap,
                                                      ColumnMetadata[] statics,
                                                      ColumnMetadata[] regulars,
                                                      boolean selectsFullPartition)
    {
        Row staticRow = Rows.EMPTY_STATIC_ROW;
        if (!command.columnFilter().fetchedColumns().statics.isEmpty())
        {
            Trie<Object> staticTail = partitionTrie.tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH);
            if (staticTail != null)
            {
                Row built = decodeSingleRow(Clustering.STATIC_CLUSTERING, staticTail, true, staticMap, statics);
                if (built != null && !built.isEmpty())
                    staticRow = built;
            }
        }

        List<Row> rows = new ArrayList<>();
        Direction dir = reversed ? Direction.REVERSE : Direction.FORWARD;
        try (Cursor<Object> cursor = partitionTrie.cursor(dir))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (content instanceof LivenessInfo && path.keyPos > 0)
                {
                    if (!TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                    {
                        byte[] ckBytes = Arrays.copyOf(path.keyBytes, path.keyPos);
                        Clustering<?> clustering = metadata.comparator.clusteringFromByteComparable(
                            ByteBufferAccessor.instance,
                            v -> ByteSource.preencoded(ckBytes, 0, ckBytes.length),
                            TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                        Trie<Object> rowTail = partitionTrie.tailTrie(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, ckBytes));
                        if (rowTail != null)
                        {
                            Row row = decodeSingleRow(clustering, rowTail, false, regularMap, regulars);
                            if (row != null && !row.isEmpty())
                                rows.add(row);
                        }
                    }
                    long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                    continue;
                }
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }

        boolean hasStatic = staticRow != null && !staticRow.isEmpty();
        if (rows.isEmpty())
        {
            if (!hasStatic || !selectsFullPartition || command.limits().isContinuationPartition(dk))
                return null;
        }
        return new MaterializedPartition(metadata, dk, staticRow, rows, reversed);
    }

    @Nullable
    private Row decodeSingleRow(Clustering<?> clustering,
                                Trie<Object> rowTail,
                                boolean isStatic,
                                @Nullable Int2IntHashMap colMap,
                                ColumnMetadata[] colsByIdx)
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(clustering);
        boolean hasData = false;

        try (Cursor<Object> cursor = rowTail.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (path.keyPos == 0 && content instanceof LivenessInfo)
                {
                    LivenessInfo info = (LivenessInfo) content;
                    if (!info.isEmpty())
                    {
                        builder.addPrimaryKeyLivenessInfo(info);
                        hasData = true;
                    }
                }
                else if (path.keyPos > 0 && content instanceof CellData)
                {
                    int[] colEnd = new int[1];
                    int srcColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 0, path.keyPos, colEnd);
                    int dstColIdx = colMap == null ? srcColIdx : colMap.get(srcColIdx);
                    if (dstColIdx >= 0 && dstColIdx < colsByIdx.length)
                    {
                        ColumnMetadata col = colsByIdx[dstColIdx];
                        CellData<?, ?> cellData = (CellData<?, ?>) content;
                        DroppedColumn dropped = metadata.droppedColumns.get(col.name.bytes);
                        if (dropped == null || cellData.timestamp() > dropped.droppedTime)
                        {
                            CellPath cellPath = null;
                            if (col.isComplex() && colEnd[0] < path.keyPos)
                            {
                                cellPath = TrieBackedRow.cellPath(
                                    col,
                                    ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEnd[0], path.keyPos - colEnd[0])));
                            }
                            builder.addCell(cellData.toCell(col, cellPath));
                            hasData = true;
                        }
                    }
                }
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }

        if (!hasData)
            return null;
        return builder.build();
    }

    private static ColumnMetadata[] columnsArray(Columns cols)
    {
        ColumnMetadata[] arr = new ColumnMetadata[cols.size()];
        int i = 0;
        for (ColumnMetadata c : cols)
            arr[i++] = c;
        return arr;
    }

    private static final class MaterializedPartition implements RowIterator
    {
        private final TableMetadata metadata;
        private final DecoratedKey key;
        private final Row staticRow;
        private final List<Row> rows;
        private final boolean reversed;
        private int index;

        MaterializedPartition(TableMetadata metadata, DecoratedKey key, Row staticRow, List<Row> rows, boolean reversed)
        {
            this.metadata = metadata;
            this.key = key;
            this.staticRow = staticRow;
            this.rows = rows;
            this.reversed = reversed;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean isReverseOrder()
        {
            return reversed;
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return metadata.regularAndStaticColumns();
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return key;
        }

        @Override
        public Row staticRow()
        {
            return staticRow;
        }

        @Override
        public boolean hasNext()
        {
            return index < rows.size();
        }

        @Override
        public Row next()
        {
            return rows.get(index++);
        }

        @Override
        public void close()
        {
        }
    }

    private static final class ListPartitionIterator implements PartitionIterator
    {
        private final List<MaterializedPartition> partitions;
        private int index;

        ListPartitionIterator(List<MaterializedPartition> partitions)
        {
            this.partitions = partitions;
        }

        @Override
        public boolean hasNext()
        {
            return index < partitions.size();
        }

        @Override
        public RowIterator next()
        {
            return partitions.get(index++);
        }

        @Override
        public void close()
        {
        }
    }
}
