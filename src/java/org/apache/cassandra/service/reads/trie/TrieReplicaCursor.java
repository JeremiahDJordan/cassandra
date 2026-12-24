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

import java.util.Arrays;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.PackedCells;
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

/// Walks the live trie of one replica response one row at a time, in the order of the query within each partition
/// and in ascending order of partitions.
///
/// Each partition is first reported on its own, with a null [#rowKey], then each of its rows with its liveness and its
/// cells. Cell paths are renumbered to the coordinator columns, and cells of columns the coordinator doesn't know or
/// that were written before their column was dropped are left out. Cell values are slices of the response buffer, so
/// the response must stay retained while the rows are in use.
final class TrieReplicaCursor implements AutoCloseable
{
    final TrieDataResolver.ReplicaChunk chunk;
    private final TableMetadata metadata;
    private final TrieDataResolver.CoordinatorColumns columns;
    private final Direction direction;

    /// Partition roots of a range response, walked forward and skipping each partition's branch.
    @Nullable
    private Cursor<Object> partitions;
    private final TriePathReconstructor partitionPath = new TriePathReconstructor();
    private long partitionPos;

    /// Rows of the current partition, rooted at the partition.
    @Nullable
    private Cursor<Object> rows;
    private TriePathReconstructor rowPath;
    private long rowPos;
    @Nullable
    private Object rowContent;
    private byte[] rowPrefix = TrieDataResolver.EMPTY_BYTES;
    private final int[] columnEnd = new int[1];

    private boolean exhausted;

    byte[] pkOss50;
    DecoratedKey partitionKey;
    /// The clustering path of the current row, or null on the start of a partition.
    @Nullable
    byte[] rowKey;
    boolean isStatic;
    @Nullable
    LivenessInfo liveness;
    int cellCount;
    /// Coordinator column index and cell path of each cell, relative to the row.
    byte[][] cellPaths = new byte[8][];
    int[] cellColumns = new int[8];
    int[] cellColumnLengths = new int[8];
    CellData<?, ?>[] cells = new CellData<?, ?>[8];

    TrieReplicaCursor(TrieDataResolver.ReplicaChunk chunk,
                      TableMetadata metadata,
                      TrieDataResolver.CoordinatorColumns columns,
                      boolean reversed)
    {
        this.chunk = chunk;
        this.metadata = metadata;
        this.columns = columns;
        this.direction = reversed ? Direction.REVERSE : Direction.FORWARD;

        TrieReadResponse.TrieDataResponse rsp = chunk.response;
        if (!chunk.hasLiveTrie())
        {
            exhausted = true;
            return;
        }
        SerializationHeader header = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), rsp.liveEncodingStats);
        DeserializationHelper helper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
        Trie<Object> trie = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                            new TrieTableSerDe.ContentSerDe(header, helper, false, true),
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            false,
                                            rsp.liveTrieRootPos);
        if (chunk.singleKey != null)
        {
            partitionKey = chunk.singleKey;
            pkOss50 = chunk.singlePkOss50;
            openRows(trie.cursor(direction));
        }
        else
        {
            partitions = trie.cursor(Direction.FORWARD);
            partitionPos = partitions.getPositionAndAssertFresh();
            if (!nextPartition())
                exhausted = true;
        }
    }

    boolean isExhausted()
    {
        return exhausted;
    }

    /// Moves to the next row, or the start of the next partition. Returns false once the response is exhausted.
    boolean advance()
    {
        if (exhausted)
            return false;
        if (nextRow())
            return true;
        closeRows();
        if (partitions != null && nextPartition())
            return true;
        exhausted = true;
        rowKey = null;
        return false;
    }

    private void openRows(Cursor<Object> cursor)
    {
        rows = cursor;
        rowPath = new TriePathReconstructor();
        rowPos = cursor.getPositionAndAssertFresh();
        rowContent = BasicCursor.content(cursor, rowPos);
        rowKey = null;
    }

    private void closeRows()
    {
        if (rows != null)
        {
            rows.close();
            rows = null;
        }
    }

    private boolean nextPartition()
    {
        while (!Cursor.isExhausted(partitionPos))
        {
            Object content = BasicCursor.content(partitions, partitionPos);
            if (TrieBackedPartition.isPartitionBoundary(content))
            {
                pkOss50 = Arrays.copyOf(partitionPath.keyBytes, partitionPath.keyPos);
                partitionKey = BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkOss50),
                                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                     metadata.partitioner);
                openRows(partitions.tailCursor(direction));
                advancePartitions(partitions.skipTo(Cursor.positionForSkippingBranch(partitionPos)));
                return true;
            }
            advancePartitions(partitions.advanceMultiple(partitionPath));
        }
        return false;
    }

    private void advancePartitions(long next)
    {
        if (!Cursor.isExhausted(next))
            TrieReadMergeResolver.advancePath(partitionPath, partitionPos, next);
        partitionPos = next;
    }

    private boolean nextRow()
    {
        rowKey = null;
        liveness = null;
        cellCount = 0;
        int rowLength = -1;
        while (rows != null && !Cursor.isExhausted(rowPos))
        {
            Object content = rowContent;
            int length = rowPath.keyPos;
            if (rowLength >= 0)
            {
                if (length <= rowLength || !hasRowPrefix(rowLength))
                    return true;
                if (content instanceof CellData)
                    addCell(length, rowLength, (CellData<?, ?>) content);
                else if (content instanceof PackedCells)
                    addPackedCells(length, rowLength, (PackedCells) content);
            }
            else if (length > 0 && content instanceof LivenessInfo)
            {
                rowLength = startRow(length);
                liveness = (LivenessInfo) content;
            }
            else if (length > 0 && content instanceof CellData)
            {
                int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(rowPath.keyBytes, length, metadata);
                if (rowEnd > 0 && rowEnd < length)
                {
                    rowLength = startRow(rowEnd);
                    addCell(length, rowLength, (CellData<?, ?>) content);
                }
            }
            long next = rows.advanceMultiple(rowPath);
            if (!Cursor.isExhausted(next))
            {
                TrieReadMergeResolver.advancePath(rowPath, rowPos, next);
                rowContent = BasicCursor.content(rows, next);
            }
            rowPos = next;
        }
        return rowLength >= 0;
    }

    private int startRow(int length)
    {
        rowPrefix = Arrays.copyOf(rowPath.keyBytes, length);
        isStatic = TrieBackedPartition.isStaticClusteringPath(rowPrefix, 0, length);
        rowKey = isStatic ? TrieDataResolver.STATIC_CLUSTERING_BYTES : rowPrefix;
        return length;
    }

    private boolean hasRowPrefix(int rowLength)
    {
        byte[] key = rowPath.keyBytes;
        for (int i = rowLength - 1; i >= 0; i--)
        {
            if (key[i] != rowPrefix[i])
                return false;
        }
        return true;
    }

    /// Adds the cells of the column whose path has the given length. Only responses in forward order have them.
    private void addPackedCells(int length, int rowLength, PackedCells cells)
    {
        int srcColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(rowPath.keyBytes, rowLength, length, columnEnd);
        Int2IntHashMap map = isStatic ? chunk.staticMap : chunk.regularMap;
        int dstColIdx = map == null ? srcColIdx : map.get(srcColIdx);
        ColumnMetadata[] byIdx = isStatic ? columns.staticByIdx : columns.regularByIdx;
        if (dstColIdx < 0 || dstColIdx >= byIdx.length)
            return;
        if (!direction.isForward())
            throw new IllegalStateException("Packed cells in a trie read response in reverse order");
        for (PackedCells.Reader cell = cells.reader(); cell.next(); )
        {
            byte[] suffix = PackedCells.triePath(byIdx[dstColIdx], cell.pathSlice());
            rowPath.resetPathLength(length);
            for (byte b : suffix)
                rowPath.addPathByte(b & 0xFF);
            addCell(length + suffix.length, rowLength, cell.cell());
        }
        rowPath.resetPathLength(length);
    }

    private void addCell(int length, int rowLength, CellData<?, ?> cell)
    {
        byte[] key = rowPath.keyBytes;
        int srcColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(key, rowLength, length, columnEnd);
        Int2IntHashMap map = isStatic ? chunk.staticMap : chunk.regularMap;
        int dstColIdx = map == null ? srcColIdx : map.get(srcColIdx);
        ColumnMetadata[] byIdx = isStatic ? columns.staticByIdx : columns.regularByIdx;
        if (dstColIdx < 0 || dstColIdx >= byIdx.length)
            return;
        DroppedColumn dropped = metadata.droppedColumns.get(byIdx[dstColIdx].name.bytes);
        if (dropped != null && cell.timestamp() <= dropped.droppedTime)
            return;

        byte[] columnBytes = (isStatic ? columns.staticColumnBytes : columns.regularColumnBytes)[dstColIdx];
        int tailLength = length - columnEnd[0];
        byte[] path = new byte[columnBytes.length + tailLength];
        System.arraycopy(columnBytes, 0, path, 0, columnBytes.length);
        System.arraycopy(key, columnEnd[0], path, columnBytes.length, tailLength);

        if (cellCount == cells.length)
        {
            int size = cellCount * 2;
            cellPaths = Arrays.copyOf(cellPaths, size);
            cellColumns = Arrays.copyOf(cellColumns, size);
            cellColumnLengths = Arrays.copyOf(cellColumnLengths, size);
            cells = Arrays.copyOf(cells, size);
        }
        cellPaths[cellCount] = path;
        cellColumns[cellCount] = dstColIdx;
        cellColumnLengths[cellCount] = columnBytes.length;
        cells[cellCount] = cell;
        ++cellCount;
    }

    @Override
    public void close()
    {
        closeRows();
        if (partitions != null)
        {
            partitions.close();
            partitions = null;
        }
        exhausted = true;
    }
}
