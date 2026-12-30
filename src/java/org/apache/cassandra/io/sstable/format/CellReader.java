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

package org.apache.cassandra.io.sstable.format;

import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.ColumnMetadata;

/**
 * Reads the cells that rows of an sstable have in one simple column. To be used by one thread, while the sstable is
 * referenced.
 */
public interface CellReader extends AutoCloseable
{
    /**
     * The cell of a row, which can be a tombstone, or null if the sstable has none.
     */
    @Nullable
    Cell<?> read(DecoratedKey key, Clustering<?> clustering);

    @Override
    void close();

    /**
     * Reads the row of each cell with the iterators of the sstable.
     */
    final class OfRows implements CellReader
    {
        private final SSTableReader sstable;
        private final ColumnMetadata column;
        private final ColumnFilter columnFilter;

        OfRows(SSTableReader sstable, ColumnMetadata column)
        {
            this.sstable = sstable;
            this.column = column;
            this.columnFilter = ColumnFilter.selection(RegularAndStaticColumns.of(column));
        }

        @Override
        public Cell<?> read(DecoratedKey key, Clustering<?> clustering)
        {
            Slices slices = Slices.with(sstable.metadata().comparator, Slice.make(clustering));
            try (UnfilteredRowIterator rows = sstable.rowIterator(key, slices, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
            {
                while (rows.hasNext())
                {
                    Unfiltered unfiltered = rows.next();
                    // A range tombstone marker can precede the requested row.
                    if (unfiltered.isRow())
                        return ((Row) unfiltered).getCell(column);
                }
                return null;
            }
        }

        @Override
        public void close()
        {
        }
    }
}
