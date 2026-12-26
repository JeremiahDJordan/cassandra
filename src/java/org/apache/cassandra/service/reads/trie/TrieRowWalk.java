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
import java.util.Arrays;
import java.util.Collections;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Goes through the partitions and rows of a response in key order. As the content of the trie, this has the type and
/// place of the payload of the node that the cursor went to last.
final class TrieRowWalk implements OnDiskCursor.DataDeserializer<TrieRowWalk>, ForwardOnDiskTrieWriter.BranchWriter, AutoCloseable
{
    private final OnDiskCursor<TrieRowWalk> cursor;
    private final int[] columnEnd = new int[1];
    private long position;
    private int payloadType;
    private long payloadStart;
    /// If the payload is a cell, where its value starts.
    private long valueStart;
    private long payloadEnd;

    private boolean isStarted;
    private boolean isPartition;
    /// The position of the current partition or row, and whether to go on after its branch.
    private long branchPosition;
    private boolean skipsBranch;

    /// The path to the current partition or row. After [#readValue] it goes on into the row.
    final TriePathReconstructor path = new TriePathReconstructor();
    int partitionLength;
    private int rowLength;
    private int livenessSize;

    TrieRowWalk(TrieReadResponse.TrieDataResponse rsp)
    {
        cursor = (OnDiskCursor<TrieRowWalk>) OnDiskTrie.open(rsp.liveTrieBuffer(), this, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, rsp.liveTrieRootPos)
                                                   .cursor(Direction.FORWARD);
    }

    @Override
    public boolean isCompact()
    {
        return true;
    }

    @Override
    public TrieRowWalk deserialize(DataInputPlus in, int length) throws IOException
    {
        payloadStart = OnDiskCursor.position(in);
        payloadEnd = payloadStart + length;
        return readHeader(in.readUnsignedByte(), in);
    }

    @Override
    public TrieRowWalk deserialize(int first, DataInputPlus in, int length) throws IOException
    {
        payloadEnd = OnDiskCursor.position(in) + length;
        return readHeader(first, in);
    }

    private TrieRowWalk readHeader(int header, DataInputPlus in) throws IOException
    {
        payloadType = TrieCellCodec.type(header);
        if (payloadType == TrieCellCodec.TYPE_CELL)
        {
            TrieCellCodec.skipTimes(header, in);
            valueStart = OnDiskCursor.position(in);
        }
        else if (payloadType == TrieCellCodec.TYPE_LIVENESS || payloadType == TrieCellCodec.TYPE_EMPTY_LIVENESS)
        {
            livenessSize = TrieCellCodec.livenessDataSize(header);
        }
        return this;
    }

    /// Goes to the next partition or row, or returns false if there are no more.
    boolean next()
    {
        if (!isStarted)
            position = cursor.getPositionAndAssertFresh();
        else if (skipsBranch)
            moveTo(cursor.skipTo(Cursor.positionForSkippingBranch(branchPosition)));
        else if (isPartition)
            moveTo(cursor.advanceMultiple(path));
        isStarted = true;
        for (; !Cursor.isExhausted(position); moveTo(cursor.advanceMultiple(path)))
        {
            if (BasicCursor.content(cursor, position) == null)
                continue;
            boolean isRow = payloadType == TrieCellCodec.TYPE_LIVENESS || payloadType == TrieCellCodec.TYPE_EMPTY_LIVENESS;
            isPartition = payloadType == TrieCellCodec.TYPE_PARTITION_MARKER || payloadType == TrieCellCodec.TYPE_PARTITION_DATA;
            if (!isRow && !isPartition)
                continue;
            branchPosition = position;
            skipsBranch = isRow;
            if (isRow)
                rowLength = path.keyPos;
            else
                partitionLength = path.keyPos;
            return true;
        }
        return false;
    }

    /// Makes [#next] go on after the current partition.
    void skipPartition()
    {
        skipsBranch = true;
    }

    private void moveTo(long next)
    {
        if (!Cursor.isExhausted(next))
            TrieReadMergeResolver.advancePath(path, position, next);
        position = next;
    }

    boolean isPartition()
    {
        return isPartition;
    }

    /// Whether this is at a row that is not the static one.
    boolean isRow()
    {
        return !isPartition && !TrieBackedPartition.isStaticClusteringPath(path.keyBytes, partitionLength, rowLength - partitionLength);
    }

    int comparePath(byte[] other)
    {
        return FastByteOperations.compareUnsigned(path.keyBytes, 0, path.keyPos, other, 0, other.length);
    }

    boolean isInPartitionOf(byte[] other)
    {
        return other.length >= partitionLength
               && FastByteOperations.compareUnsigned(path.keyBytes, 0, partitionLength, other, 0, partitionLength) == 0;
    }

    byte[] copyRowPath()
    {
        return Arrays.copyOf(path.keyBytes, rowLength);
    }

    /// The content of the current partition.
    ByteBuffer partitionContent()
    {
        return cursor.dataAt(payloadStart, payloadEnd);
    }

    /// Reads the value of a simple column of the current row, or null if it has none.
    @Nullable
    ByteBuffer readValue(int columnIndex)
    {
        while (true)
        {
            moveTo(cursor.advanceMultiple(path));
            if (Cursor.isExhausted(position) || Cursor.depth(position) <= Cursor.depth(branchPosition))
            {
                skipsBranch = false;
                return null;
            }
            if (BasicCursor.content(cursor, position) == null || payloadType != TrieCellCodec.TYPE_CELL)
                continue;
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowLength, path.keyPos, columnEnd);
            if (index >= columnIndex)
                return index == columnIndex ? cursor.dataAt(valueStart, payloadEnd) : null;
        }
    }

    /// The size of the current row, or of the cells of the static row, as a replica counts it for the response. Goes to the end of
    /// the row.
    private long readDataSize(ColumnsByIndex columns) throws IOException
    {
        boolean isStatic = !isRow();
        long size = isStatic ? 0 : rowLength - partitionLength + livenessSize;
        skipsBranch = false;
        while (true)
        {
            moveTo(cursor.advanceMultiple(path));
            if (Cursor.isExhausted(position) || Cursor.depth(position) <= Cursor.depth(branchPosition))
                return size;
            if (BasicCursor.content(cursor, position) == null)
                continue;
            if (payloadType == TrieCellCodec.TYPE_PACKED_CELLS)
                size += PackedCells.dataSize(cursor.dataAt(payloadStart, payloadEnd));
            else if (payloadType == TrieCellCodec.TYPE_CELL)
                size += PackedCells.CELL_TIMES_SIZE + payloadEnd - valueStart + cellPathSize(columns, isStatic);
        }
    }

    private int cellPathSize(ColumnsByIndex columns, boolean isStatic)
    {
        int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowLength, path.keyPos, columnEnd);
        int length = path.keyPos - columnEnd[0];
        ColumnMetadata column = length > 0 ? columns.complex(isStatic, index) : null;
        return column == null ? length : TrieBackedRow.cellPath(column, ByteSource.peekable(ByteSource.preencoded(path.keyBytes, columnEnd[0], length))).dataSize();
    }

    /// Copies the current row to `writer`.
    void copyRow(ForwardOnDiskTrieWriter<ByteBuffer> writer) throws IOException
    {
        if (cursor.isAtLeafWithPath())
        {
            // a row without cells
            ByteBuffer content = cursor.dataAt(payloadStart, payloadEnd);
            writer.addRaw(path.keyBytes, path.keyPos, content, content.position(), content.remaining());
        }
        else
        {
            writer.addBranch(path.keyBytes, path.keyPos, this);
        }
    }

    @Override
    public void writeTo(DataOutputPlus out) throws IOException
    {
        long end = cursor.currentNodePosition();
        for (long start = cursor.currentBranchStart(); start < end; )
        {
            ByteBuffer data = cursor.dataAt(start, end);
            start += data.remaining();
            out.write(data);
        }
    }

    @Override
    public void close()
    {
        cursor.close();
    }

    /// Copies the first `count` rows of a response in forward order that has more, which owns its data. `countsStaticRows` tells
    /// whether a partition without rows counts as one if it has a static row.
    static TrieReadResponse.TrieDataResponse firstRows(TrieReadResponse.TrieDataResponse response,
                                                       int count,
                                                       boolean countsStaticRows,
                                                       IPartitioner partitioner)
    {
        assert !response.isReversed() && count > 0 && count < response.rowCount;
        int size = (int) Math.min(response.liveTrieLength(), 256 + 2L * response.liveTrieLength() * count / response.rowCount);
        try (PooledDirectDataOutputBuffer buffer = new PooledDirectDataOutputBuffer(Math.max(256, size));
             ForwardOnDiskTrieWriter<ByteBuffer> writer = new ForwardOnDiskTrieWriter<>(buffer, OnDiskTrieWriter.DataSerializer.compact((out, v) -> out.write(v)));
             TrieRowWalk walk = new TrieRowWalk(response))
        {
            byte[] partition = null;
            byte[] lastRow = null;
            ColumnsByIndex columns = response.columnsByIndex();
            long dataSize = 0;
            long staticRowSize = 0;
            boolean hasOnlyStaticRow = false;
            boolean hasStaticRow = false;
            int rows = 0;
            while (rows < count && walk.next())
            {
                if (walk.isPartition())
                {
                    if (hasOnlyStaticRow && countsStaticRows)
                    {
                        dataSize += staticRowSize;
                        if (++rows == count)
                            break;
                    }
                    partition = Arrays.copyOf(walk.path.keyBytes, walk.path.keyPos);
                    hasOnlyStaticRow = false;
                    ByteBuffer content = walk.partitionContent();
                    writer.addRaw(walk.path.keyBytes, walk.path.keyPos, content, content.position(), content.remaining());
                    continue;
                }
                walk.copyRow(writer);
                hasOnlyStaticRow = !walk.isRow();
                hasStaticRow |= hasOnlyStaticRow;
                if (hasOnlyStaticRow)
                {
                    staticRowSize = walk.readDataSize(columns);
                    continue;
                }
                ++rows;
                if (rows == count)
                    lastRow = Arrays.copyOfRange(walk.path.keyBytes, walk.partitionLength, walk.rowLength);
                dataSize += walk.readDataSize(columns);
            }
            if (rows < count)
                throw new IllegalStateException("Trie read response has " + rows + " rows instead of " + response.rowCount);
            if (lastRow == null)
                lastRow = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };

            long root = writer.finish();
            int flags = (response.flags & ~TrieReadResponse.FLAG_HAS_STATIC_ROW) | TrieReadResponse.FLAG_HAS_MORE_DATA;
            ByteBuffer lastKey = response.isSinglePartition() ? null : keyOf(partition, partitioner);
            return response.toBuilder()
                           .flags(hasStaticRow ? flags | TrieReadResponse.FLAG_HAS_STATIC_ROW : flags)
                           .rowCount(count)
                           .logicalLiveDataSize(dataSize)
                           .lastRow(lastKey, lastRow)
                           .truncatedPartitions(Collections.emptyList())
                           .liveTrie(RefCountedTrieBuffer.wrapPooled(buffer.detach()), root)
                           .build();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static ByteBuffer keyOf(byte[] partition, IPartitioner partitioner)
    {
        return BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, partition),
                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                     partitioner).getKey();
    }
}
