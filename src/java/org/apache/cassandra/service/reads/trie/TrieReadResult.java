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
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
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
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.PackedCells;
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
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.QueryInfoTracker;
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
    /// For a top-k read ordered by score, the synthetic column of the scores and the score of each row in key order.
    @Nullable
    private final ColumnMetadata scoreColumn;
    @Nullable
    private final float[] rowScores;
    private final AtomicBoolean released = new AtomicBoolean();
    private final AtomicBoolean converted = new AtomicBoolean();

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
        this(command, metadata, segments, rowOrder, null, null);
    }

    TrieReadResult(ReadCommand command,
                   TableMetadata metadata,
                   List<TrieReadResponse.TrieDataResponse> segments,
                   @Nullable int[] rowOrder,
                   @Nullable ColumnMetadata scoreColumn,
                   @Nullable float[] rowScores)
    {
        assert rowOrder == null || (segments.size() == 1 && rowOrder.length == segments.get(0).rowCount);
        assert rowScores == null || (rowOrder != null && rowScores.length == rowOrder.length);
        this.command = command;
        this.metadata = metadata;
        this.segments = segments;
        this.rowOrder = rowOrder;
        this.scoreColumn = scoreColumn;
        this.rowScores = rowScores;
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
    ///
    /// Without a row order the partitions and their rows are decoded as they are iterated, and the segments are
    /// released when the iterator is closed. A result converts once.
    public PartitionIterator toPartitionIterator()
    {
        if (released.get())
            throw new IllegalStateException("TrieReadResult has already been released");
        if (!converted.compareAndSet(false, true))
            throw new IllegalStateException("TrieReadResult has already been converted");
        if (rowOrder == null)
            return new LazyPartitionIterator();
        try
        {
            List<MaterializedPartition> partitions = new ArrayList<>();
            boolean selectsFullPartition = command.selectsFullPartition();
            for (int i = 0; i < segments.size(); i++)
            {
                SegmentDecoder decoder = SegmentDecoder.open(this, segments.get(i), selectsFullPartition);
                if (decoder == null)
                    continue;
                try
                {
                    LazyPartition partition;
                    while ((partition = decoder.nextPartition()) != null)
                        partitions.add(partition.materialize());
                }
                finally
                {
                    decoder.close();
                }
            }
            return new ListPartitionIterator(reorder(partitions, rowOrder));
        }
        finally
        {
            release();
        }
    }

    /// Like [#toPartitionIterator], reporting the partitions and rows to the given tracker as they are iterated.
    public PartitionIterator toPartitionIterator(QueryInfoTracker.ReadTracker readTracker)
    {
        return PartitionIterators.filteredRowTrackingIterator(toPartitionIterator(), readTracker::onPartition, readTracker::onRow, readTracker::onRow);
    }

    /// Returns the rows of `partitions` in `rowOrder` order with their scores, grouping consecutive rows of the same partition.
    private List<MaterializedPartition> reorder(List<MaterializedPartition> partitions, int[] rowOrder)
    {
        List<MaterializedPartition> rowPartitions = new ArrayList<>(rowOrder.length);
        List<Row> rows = new ArrayList<>(rowOrder.length);
        for (int p = 0; p < partitions.size(); p++)
        {
            MaterializedPartition partition = partitions.get(p);
            if (partition.rows.isEmpty())
            {
                if (rowScores != null)
                    partition = new MaterializedPartition(metadata, partition.key, withScore(partition.staticRow, rows.size()), partition.rows, partition.reversed);
                rowPartitions.add(partition);
                rows.add(null);
            }
            for (int r = 0; r < partition.rows.size(); r++)
            {
                rowPartitions.add(partition);
                rows.add(withScore(partition.rows.get(r), rows.size()));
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

    private Row withScore(Row row, int index)
    {
        return rowScores == null ? row : TopKProcessor.withScore(row, scoreColumn, rowScores[index]);
    }

    /// Decodes the partitions of one segment in order, one at a time.
    private static final class SegmentDecoder implements AutoCloseable
    {
        private final TrieReadResult result;
        private final Trie<Object> trie;
        private final boolean reversed;
        private final boolean selectsFullPartition;
        private final RowDecoder statics;
        private final RowDecoder regulars;
        @Nullable
        private final DecoratedKey singleKey;

        /// Goes through the partition roots of a multi-partition segment, skipping each partition's branch.
        @Nullable
        private final Walk partitions;
        private boolean exhausted;
        @Nullable
        private LazyPartition current;

        private SegmentDecoder(TrieReadResult result, TrieReadResponse.TrieDataResponse segment, boolean selectsFullPartition)
        {
            this.result = result;
            this.reversed = segment.isReversed();
            this.selectsFullPartition = selectsFullPartition;
            TableMetadata metadata = result.metadata;
            SerializationHeader header = new SerializationHeader(false,
                                                                 metadata,
                                                                 metadata.regularAndStaticColumns(),
                                                                 segment.liveEncodingStats);
            DeserializationHelper desHelper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
            this.trie = OnDiskTrie.open(segment.liveTrieBuffer(),
                                        new TrieTableSerDe.ContentSerDe(header, desHelper, false),
                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                        false,
                                        segment.liveTrieRootPos);
            Columns staticColumns = metadata.regularAndStaticColumns().statics;
            Columns regularColumns = metadata.regularAndStaticColumns().regulars;
            this.statics = new RowDecoder(metadata,
                                          staticColumns,
                                          TrieReadMergeResolver.buildColumnIndexRemap(segment.staticColumnNames, segment.staticColumnIndexes, staticColumns),
                                          false);
            this.regulars = new RowDecoder(metadata,
                                           regularColumns,
                                           TrieReadMergeResolver.buildColumnIndexRemap(segment.regularColumnNames, segment.regularColumnIndexes, regularColumns),
                                           reversed);
            this.singleKey = segment.isSinglePartition() ? metadata.partitioner.decorateKey(segment.singlePartitionKey) : null;
            this.partitions = singleKey == null ? new Walk(trie.cursor(Direction.FORWARD)) : null;
        }

        @Nullable
        static SegmentDecoder open(TrieReadResult result, TrieReadResponse.TrieDataResponse segment, boolean selectsFullPartition)
        {
            if (segment.liveTrieLength() == 0 || segment.liveTrieRootPos <= 0)
                return null;
            return new SegmentDecoder(result, segment, selectsFullPartition);
        }

        /// Returns the next partition to return, or null when the segment has no more.
        @Nullable
        LazyPartition nextPartition()
        {
            closeCurrent();
            while (!exhausted)
            {
                if (singleKey != null)
                {
                    exhausted = true;
                    current = result.openPartition(singleKey, trie, reversed, statics, regulars, selectsFullPartition);
                }
                else if (!toPartitionRoot())
                {
                    exhausted = true;
                }
                else
                {
                    DecoratedKey dk = BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                                      partitions.path.keyBytes, 0, partitions.path.keyPos),
                                                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                            result.metadata.partitioner);
                    current = result.openPartition(dk, partitions.cursor::tailCursor, reversed, statics, regulars, selectsFullPartition);
                    partitions.skipBranch();
                }
                if (current != null)
                    return current;
            }
            return null;
        }

        private boolean toPartitionRoot()
        {
            while (!partitions.isExhausted())
            {
                if (TrieBackedPartition.isPartitionBoundary(partitions.content()))
                    return true;
                partitions.advance();
            }
            return false;
        }

        private void closeCurrent()
        {
            if (current != null)
            {
                current.close();
                current = null;
            }
        }

        @Override
        public void close()
        {
            closeCurrent();
            if (partitions != null)
                partitions.close();
            exhausted = true;
        }
    }

    /// A walk of a cursor that keeps the path it is at.
    private static final class Walk implements AutoCloseable
    {
        final Cursor<Object> cursor;
        final TriePathReconstructor path = new TriePathReconstructor();
        private long position;

        Walk(Cursor<Object> cursor)
        {
            this.cursor = cursor;
            this.position = cursor.getPositionAndAssertFresh();
        }

        boolean isExhausted()
        {
            return Cursor.isExhausted(position);
        }

        int depth()
        {
            return Cursor.depth(position);
        }

        @Nullable
        Object content()
        {
            return BasicCursor.content(cursor, position);
        }

        void advance()
        {
            moveTo(cursor.advanceMultiple(path));
        }

        void skipBranch()
        {
            moveTo(cursor.skipTo(Cursor.positionForSkippingBranch(position)));
        }

        private void moveTo(long next)
        {
            if (!Cursor.isExhausted(next))
                TrieReadMergeResolver.advancePath(path, position, next);
            position = next;
        }

        @Override
        public void close()
        {
            cursor.close();
        }
    }

    /// Decodes the static rows or the regular rows of a segment.
    private static final class RowDecoder
    {
        private final TableMetadata metadata;
        private final ColumnMetadata[] columns;
        /// The time each column was dropped, or null if none of the table was.
        @Nullable
        private final long[] droppedTimes;
        /// The index in [#columns] of each column of the segment, or null if they are the same.
        @Nullable
        private final Int2IntHashMap columnMap;
        private final Row.Builder builder;
        private final int[] columnEnd = new int[1];

        RowDecoder(TableMetadata metadata, Columns columns, @Nullable Int2IntHashMap columnMap, boolean reversed)
        {
            this.metadata = metadata;
            this.columns = new ColumnMetadata[columns.size()];
            this.droppedTimes = metadata.droppedColumns.isEmpty() ? null : new long[columns.size()];
            int i = 0;
            for (ColumnMetadata column : columns)
            {
                if (droppedTimes != null)
                {
                    DroppedColumn dropped = metadata.droppedColumns.get(column.name.bytes);
                    droppedTimes[i] = dropped != null ? dropped.droppedTime : Long.MIN_VALUE;
                }
                this.columns[i++] = column;
            }
            this.columnMap = columnMap;
            this.builder = columnMap == null && !reversed ? BTreeRow.sortedBuilder() : BTreeRow.unsortedBuilder();
        }

        /// Reads the row whose liveness `walk` is at, whose path starts with the clustering, and leaves `walk` after it.
        /// Returns null if the row has no data.
        @Nullable
        Row read(Walk walk, Clustering<?> clustering, LivenessInfo liveness)
        {
            int rowDepth = walk.depth();
            int rowEnd = walk.path.keyPos;
            boolean hasData = !liveness.isEmpty();
            builder.newRow(clustering);
            if (hasData)
                builder.addPrimaryKeyLivenessInfo(liveness);
            for (walk.advance(); !walk.isExhausted() && walk.depth() > rowDepth; walk.advance())
            {
                Object content = walk.content();
                if (content instanceof CellData)
                    hasData |= addCell((CellData<?, ?>) content, walk.path.keyBytes, rowEnd, walk.path.keyPos);
                else if (content instanceof PackedCells)
                    hasData |= addPackedCells((PackedCells) content, walk.path.keyBytes, rowEnd, walk.path.keyPos);
            }
            Row row = builder.build();
            return hasData ? row : null;
        }

        private boolean addPackedCells(PackedCells cells, byte[] path, int start, int end)
        {
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path, start, end, columnEnd);
            if (columnMap != null)
                index = columnMap.get(index);
            if (index < 0 || index >= columns.length)
                return false;
            if (droppedTimes != null)
                cells = cells.deletedUpTo(droppedTimes[index]);
            boolean hasCell = false;
            for (PackedCells.Reader cell = cells.reader(); cell.next(); )
            {
                builder.addCell(cell.toCell(columns[index]));
                hasCell = true;
            }
            return hasCell;
        }

        private boolean addCell(CellData<?, ?> cell, byte[] path, int start, int end)
        {
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path, start, end, columnEnd);
            if (columnMap != null)
                index = columnMap.get(index);
            if (index < 0 || index >= columns.length)
                return false;
            if (droppedTimes != null && cell.timestamp() <= droppedTimes[index])
                return false;
            ColumnMetadata column = columns[index];
            CellPath cellPath = column.isComplex() && columnEnd[0] < end
                                ? TrieBackedRow.cellPath(column, ByteSource.peekable(ByteSource.preencoded(path, columnEnd[0], end - columnEnd[0])))
                                : null;
            builder.addCell(cell.toCell(column, cellPath));
            return true;
        }
    }

    /// Opens the partition with the given key, or returns null if it has no rows and isn't returned for its static row.
    @Nullable
    private LazyPartition openPartition(DecoratedKey dk,
                                        Trie<Object> partitionTrie,
                                        boolean reversed,
                                        RowDecoder statics,
                                        RowDecoder regulars,
                                        boolean selectsFullPartition)
    {
        Row staticRow = Rows.EMPTY_STATIC_ROW;
        if (!command.columnFilter().fetchedColumns().statics.isEmpty())
        {
            Trie<Object> staticTail = partitionTrie.tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH);
            if (staticTail != null)
            {
                try (Walk walk = new Walk(staticTail.cursor(Direction.FORWARD)))
                {
                    Object content = walk.content();
                    Row row = statics.read(walk, Clustering.STATIC_CLUSTERING, content instanceof LivenessInfo ? (LivenessInfo) content : LivenessInfo.EMPTY);
                    if (row != null)
                        staticRow = row;
                }
            }
        }

        LazyPartition partition = new LazyPartition(dk, staticRow, partitionTrie.cursor(reversed ? Direction.REVERSE : Direction.FORWARD), reversed, regulars);
        if (!partition.hasNext())
        {
            boolean hasStatic = !staticRow.isEmpty();
            if (!hasStatic || !selectsFullPartition || command.limits().isContinuationPartition(dk))
            {
                partition.close();
                return null;
            }
        }
        return partition;
    }

    /// The rows of one partition, decoded as they are iterated.
    private final class LazyPartition implements RowIterator
    {
        private final DecoratedKey key;
        private final Row staticRow;
        private final boolean reversed;
        private final RowDecoder decoder;
        private final Walk walk;
        @Nullable
        private Row next;

        LazyPartition(DecoratedKey key, Row staticRow, Cursor<Object> cursor, boolean reversed, RowDecoder decoder)
        {
            this.key = key;
            this.staticRow = staticRow;
            this.reversed = reversed;
            this.decoder = decoder;
            this.walk = new Walk(cursor);
        }

        @Nullable
        private Row computeNext()
        {
            while (!walk.isExhausted())
            {
                Object content = walk.content();
                TriePathReconstructor path = walk.path;
                if (!(content instanceof LivenessInfo) || path.keyPos == 0)
                {
                    walk.advance();
                }
                else if (TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                {
                    walk.skipBranch();
                }
                else
                {
                    Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(metadata.comparator, path.keyBytes, 0, path.keyPos);
                    Row row = decoder.read(walk, clustering, (LivenessInfo) content);
                    if (row != null)
                        return row;
                }
            }
            return null;
        }

        MaterializedPartition materialize()
        {
            List<Row> rows = new ArrayList<>();
            while (hasNext())
                rows.add(next());
            return new MaterializedPartition(metadata, key, staticRow, rows, reversed);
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
            if (next == null)
                next = computeNext();
            return next != null;
        }

        @Override
        public Row next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            Row row = next;
            next = null;
            return row;
        }

        @Override
        public void close()
        {
            walk.close();
        }
    }

    /// Iterates the partitions of all segments, decoding each as it is reached, and releases the segments on close.
    private final class LazyPartitionIterator implements PartitionIterator
    {
        private final boolean selectsFullPartition = command.selectsFullPartition();
        private int segmentIndex;
        @Nullable
        private SegmentDecoder decoder;
        @Nullable
        private LazyPartition next;
        private boolean closed;

        @Override
        public boolean hasNext()
        {
            if (closed)
                return false;
            while (next == null)
            {
                if (decoder == null)
                {
                    if (segmentIndex >= segments.size())
                        return false;
                    decoder = SegmentDecoder.open(TrieReadResult.this, segments.get(segmentIndex++), selectsFullPartition);
                    continue;
                }
                next = decoder.nextPartition();
                if (next == null)
                {
                    decoder.close();
                    decoder = null;
                }
            }
            return true;
        }

        @Override
        public RowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            RowIterator partition = next;
            next = null;
            return partition;
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            next = null;
            try
            {
                if (decoder != null)
                    decoder.close();
            }
            finally
            {
                decoder = null;
                release();
            }
        }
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
