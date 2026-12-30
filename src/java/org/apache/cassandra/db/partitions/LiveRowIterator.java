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

import javax.annotation.Nullable;

import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowBuildingFilter;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// The rows of a partition without a deletion branch, built in one walk of its trie.
final class LiveRowIterator extends AbstractUnfilteredRowIterator
{
    private final Cursor<Object> cursor;
    private final TriePathReconstructor path = new TriePathReconstructor();
    private final ColumnFilter selectedColumns;
    private final boolean mayFilterColumns;
    /// Set if rows are filtered while they are built.
    @Nullable
    private final RowBuildingFilter buildingFilter;
    private final Columns regularColumns;
    private final Row.Builder builder;
    private final int[] columnEnd = new int[1];
    private boolean isStarted;
    private boolean closed;
    /// The content that the cursor is at, or null after the last.
    private Object next;

    /// @param cursor a new cursor over the live data of the partition or of slices of it, which is closed with this iterator
    LiveRowIterator(TableMetadata metadata, DecoratedKey key, ColumnFilter selectedColumns, Row staticRow, EncodingStats stats, Cursor<Object> cursor)
    {
        super(metadata, key, DeletionTime.LIVE, selectedColumns.fetchedColumns(), staticRow, cursor.direction() == Direction.REVERSE, stats);
        this.cursor = cursor;
        try
        {
            this.selectedColumns = selectedColumns;
            this.mayFilterColumns = TrieBackedPartition.mayFilterColumns(selectedColumns, metadata);
            this.buildingFilter = mayFilterColumns && !isReverseOrder ? RowBuildingFilter.create(selectedColumns, metadata, metadata.regularColumns()) : null;
            this.regularColumns = metadata.regularColumns();
            // A walk in reverse gives the cells of each row in reverse too.
            this.builder = isReverseOrder ? BTreeRow.unsortedBuilder() : BTreeRow.trieOrderedBuilder();
        }
        catch (Throwable t)
        {
            Throwables.close(t, cursor);
            throw t;
        }
    }

    @Override
    protected Unfiltered computeNext()
    {
        try
        {
            if (!isStarted)
                next = cursor.advanceToContent(path);
            isStarted = true;
            while (next != null)
            {
                if (!(next instanceof LivenessInfo))
                {
                    next = cursor.advanceToContent(path);
                    continue;
                }
                if (TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                {
                    next = skipBranch();
                    continue;
                }

                Row row = readRow();
                if (next == null)
                    close();
                if (buildingFilter != null)
                    row = row.isEmpty() ? null : row;
                else if (mayFilterColumns)
                    row = row.filter(selectedColumns, metadata);
                if (row != null)
                    return row;
            }
            close();
            return endOfData();
        }
        catch (Throwable t)
        {
            Throwables.close(t, this);
            throw t;
        }
    }

    private Row readRow()
    {
        int rowEnd = path.keyPos;
        builder.newRow(TrieBackedPartition.clusteringFromPath(metadata.comparator, path.keyBytes, 0, rowEnd));
        builder.addPrimaryKeyLivenessInfo((LivenessInfo) next);
        if (buildingFilter != null)
            buildingFilter.startRow((LivenessInfo) next);
        next = cursor.advanceToContent(path);
        while (next != null && !(next instanceof LivenessInfo))
        {
            boolean isPacked = next instanceof PackedCells;
            boolean isMarker = next == TrieBackedRow.COMPLEX_COLUMN_MARKER;
            if (isPacked || isMarker || next instanceof CellData)
            {
                int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowEnd, path.keyPos, columnEnd);
                ColumnMetadata column = regularColumns.getSimple(index);
                if (buildingFilter != null && !buildingFilter.includes(index, column))
                {
                    next = isPacked || isMarker ? skipBranch() : cursor.advanceToContent(path);
                    continue;
                }
                if (!isMarker)
                    addCells(column);
            }
            next = cursor.advanceToContent(path);
        }
        return builder.build();
    }

    /// Goes to the next content that is not below the current one. In reverse order, that is only done step by step.
    private Object skipBranch()
    {
        if (isReverseOrder)
            return cursor.advanceToContent(path);
        long position = cursor.skipTo(Cursor.positionForSkippingBranch(cursor.encodedPosition()));
        if (Cursor.isExhausted(position))
            return null;
        path.resetPathLength(Cursor.depth(position) - 1);
        path.addPathByte(Cursor.incomingTransition(position));
        Object content = BasicCursor.content(cursor, position);
        return content != null ? content : cursor.advanceToContent(path);
    }

    /// Adds the cell or packed cells that the cursor is at.
    private void addCells(ColumnMetadata column)
    {
        if (next instanceof PackedCells)
        {
            DeletionTime deletion = ((PackedCells) next).deletion();
            if (!deletion.isLive() && (buildingFilter == null || buildingFilter.includesDeletion(deletion)))
                builder.addComplexDeletion(column, deletion);
            for (PackedCells.Reader cell = ((PackedCells) next).reader(); cell.next(); )
            {
                CellPath cellPath = CellPath.create(cell.pathSlice());
                if (buildingFilter == null || buildingFilter.includesCell(cell.timestamp, cellPath))
                    builder.addCell(cell.toCell(column, cellPath, buildingFilter != null && buildingFilter.skipsValue()));
            }
            return;
        }
        CellPath cellPath = column.isComplex()
                            ? TrieBackedRow.cellPath(column, ByteSource.preencoded(path.keyBytes, columnEnd[0], path.keyPos - columnEnd[0]))
                            : null;
        CellData<?, ?> cell = (CellData<?, ?>) next;
        if (buildingFilter != null && !buildingFilter.includesCell(cell.timestamp(), cellPath))
            return;
        builder.addCell(buildingFilter != null && buildingFilter.skipsValue()
                        ? new BufferCell(column, cell.timestamp(), cell.ttl(), cell.localDeletionTimeAsUnsignedInt(), ByteBufferUtil.EMPTY_BYTE_BUFFER, cellPath)
                        : cell.toCell(column, cellPath));
    }

    @Override
    public void close()
    {
        if (!closed)
        {
            closed = true;
            cursor.close();
        }
    }
}
