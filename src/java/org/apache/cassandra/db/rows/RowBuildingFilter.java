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

package org.apache.cassandra.db.rows;

import java.util.Arrays;
import java.util.Iterator;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/// Applies a [ColumnFilter] to the cells of rows while these are built, which gives the same rows as
/// [BTreeRow#filter(ColumnFilter, TableMetadata)] does afterwards. The columns of a row and the cells of a column must be
/// given in ascending order.
public final class RowBuildingFilter
{
    /// What does not depend on the row.
    private static final class Column
    {
        final boolean isFetched;
        final boolean isQueried;
        /// Whether cells that are not queried are left out if the liveness of their row makes up for them.
        final boolean dropsOlderCells;
        final long droppedTime;

        Column(ColumnMetadata column, ColumnFilter filter, @Nullable DroppedColumn dropped)
        {
            this.isFetched = filter.fetchedColumns().contains(column);
            this.isQueried = isFetched && filter.fetchedColumnIsQueried(column);
            this.dropsOlderCells = !column.isComplex() || isQueried || !StorageCompatibilityMode.current().isDse();
            this.droppedTime = dropped != null ? dropped.droppedTime : Long.MIN_VALUE;
        }
    }

    private final ColumnFilter filter;
    private final TableMetadata droppedColumnsSource;
    private Column[] columns = new Column[8];

    /// The cells that are not queried are left out if they are older than this.
    private long droppedBefore;
    private int currentIndex;
    private Column current;
    @Nullable
    private ColumnFilter.Tester tester;
    private boolean isLastCellQueried;

    /// The filter for rows that are built from tries, or null if these have to be filtered afterwards because the cells of
    /// one of `columns` may not be in the order that this needs.
    ///
    /// @param filter the columns and cells to select, or null for all
    @Nullable
    public static RowBuildingFilter create(@Nullable ColumnFilter filter, TableMetadata droppedColumnsSource, Columns columns)
    {
        for (Iterator<ColumnMetadata> complexColumns = columns.complexColumns(); complexColumns.hasNext(); )
        {
            if (!complexColumns.next().hasExactCellPathOrderInTries())
                return null;
        }
        return new RowBuildingFilter(filter, droppedColumnsSource);
    }

    private RowBuildingFilter(@Nullable ColumnFilter filter, TableMetadata droppedColumnsSource)
    {
        this.filter = filter != null ? filter : ColumnFilter.all(droppedColumnsSource);
        this.droppedColumnsSource = droppedColumnsSource;
    }

    public void startRow(LivenessInfo liveness)
    {
        currentIndex = -1;
        droppedBefore = DeserializationHelper.dropsOlderNotQueriedCells(filter, liveness) ? liveness.timestamp() : Long.MIN_VALUE;
    }

    /// Whether the row has the column with the given index. To be called before the methods for its cells and deletion.
    public boolean includes(int index, ColumnMetadata column)
    {
        if (index != currentIndex)
        {
            currentIndex = index;
            if (index >= columns.length)
                columns = Arrays.copyOf(columns, Math.max(index + 1, columns.length * 2));
            if (columns[index] == null)
                columns[index] = new Column(column, filter, droppedColumnsSource.droppedColumns.get(column.name.bytes));
            current = columns[index];
            tester = current.isFetched && column.isComplex() ? filter.newTester(column) : null;
        }
        return current.isFetched;
    }

    /// Whether the current column keeps its deletion.
    public boolean includesDeletion(DeletionTime deletion)
    {
        return !isDropped(deletion.markedForDeleteAt());
    }

    /// Whether the current column keeps a cell. If so, [#skipsValue] tells whether that is without its value.
    public boolean includesCell(long timestamp, @Nullable CellPath path)
    {
        if (isDropped(timestamp) || (tester != null && !tester.fetches(path)))
            return false;
        isLastCellQueried = current.isQueried && (tester == null || tester.fetchedCellIsQueried(path));
        return isLastCellQueried || !current.dropsOlderCells || timestamp >= droppedBefore;
    }

    public boolean skipsValue()
    {
        return !isLastCellQueried;
    }

    private boolean isDropped(long timestamp)
    {
        return current.droppedTime != Long.MIN_VALUE && timestamp <= current.droppedTime;
    }
}
