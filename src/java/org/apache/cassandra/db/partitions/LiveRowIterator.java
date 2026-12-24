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

import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// The rows of a partition without a deletion branch, built in one walk of its trie.
final class LiveRowIterator extends AbstractUnfilteredRowIterator
{
    private final Cursor<Object> cursor;
    private final TriePathReconstructor path = new TriePathReconstructor();
    private final ColumnFilter selectedColumns;
    private final boolean mayFilterColumns;
    private final Columns regularColumns;
    private final Row.Builder builder;
    private final int[] columnEnd = new int[1];
    private boolean isStarted;
    /// The content that the cursor is at, or null after the last.
    private Object next;

    /// @param cursor a new cursor over the live data of the partition or of slices of it, which is closed with this iterator
    LiveRowIterator(TableMetadata metadata, DecoratedKey key, ColumnFilter selectedColumns, Row staticRow, EncodingStats stats, Cursor<Object> cursor)
    {
        super(metadata, key, DeletionTime.LIVE, selectedColumns.fetchedColumns(), staticRow, cursor.direction() == Direction.REVERSE, stats);
        this.cursor = cursor;
        this.selectedColumns = selectedColumns;
        this.mayFilterColumns = TrieBackedPartition.mayFilterColumns(selectedColumns, metadata);
        this.regularColumns = metadata.regularColumns();
        // A walk in reverse gives the cells of each row in reverse too.
        this.builder = isReverseOrder ? BTreeRow.unsortedBuilder() : BTreeRow.sortedBuilder();
    }

    @Override
    protected Unfiltered computeNext()
    {
        if (!isStarted)
            next = cursor.advanceToContent(path);
        isStarted = true;
        while (next != null)
        {
            if (!(next instanceof LivenessInfo) || TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
            {
                next = cursor.advanceToContent(path);
                continue;
            }

            Row row = readRow();
            if (mayFilterColumns)
                row = row.filter(selectedColumns, metadata);
            if (row != null)
                return row;
        }
        return endOfData();
    }

    private Row readRow()
    {
        int rowEnd = path.keyPos;
        builder.newRow(TrieBackedPartition.clusteringFromPath(metadata.comparator, path.keyBytes, 0, rowEnd));
        builder.addPrimaryKeyLivenessInfo((LivenessInfo) next);
        while ((next = cursor.advanceToContent(path)) != null && !(next instanceof LivenessInfo))
        {
            boolean isPacked = next instanceof PackedCells;
            // Complex columns have markers too.
            if (!isPacked && !(next instanceof CellData))
                continue;
            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowEnd, path.keyPos, columnEnd);
            ColumnMetadata column = regularColumns.getSimple(index);
            if (isPacked)
            {
                DeletionTime deletion = ((PackedCells) next).deletion();
                if (!deletion.isLive())
                    builder.addComplexDeletion(column, deletion);
                for (PackedCells.Reader cell = ((PackedCells) next).reader(); cell.next(); )
                    builder.addCell(cell.toCell(column));
                continue;
            }
            CellPath cellPath = column.isComplex()
                                ? TrieBackedRow.cellPath(column, ByteSource.preencoded(path.keyBytes, columnEnd[0], path.keyPos - columnEnd[0]))
                                : null;
            builder.addCell(((CellData<?, ?>) next).toCell(column, cellPath));
        }
        return builder.build();
    }

    @Override
    public void close()
    {
        cursor.close();
    }
}
