/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.rows;

import java.nio.ByteBuffer;
import java.util.*;

import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.db.*;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.DroppedColumn;

public class DeserializationHelper
{
    /**
     * Flag affecting deserialization behavior (this only affect counters in practice).
     *  - LOCAL: for deserialization of local data (Expired columns are
     *      converted to tombstones (to gain disk space)).
     *  - FROM_REMOTE: for deserialization of data received from remote hosts
     *      (Expired columns are converted to tombstone and counters have
     *      their delta cleared)
     *  - PRESERVE_SIZE: used when no transformation must be performed, i.e,
     *      when we must ensure that deserializing and reserializing the
     *      result yield the exact same bytes. Streaming uses this.
     */
    public enum Flag
    {
        LOCAL, FROM_REMOTE, PRESERVE_SIZE
    }

    private final Flag flag;
    public final int version;

    private final ColumnFilter columnsToFetch;
    private ColumnFilter.Tester tester;

    private final boolean hasDroppedColumns;
    private final boolean mayHaveDroppedColumnsNewerThanDrop;
    private final Map<ByteBuffer, DroppedColumn> droppedColumns;
    private final boolean hasDse51Columns;
    private DroppedColumn currentDroppedComplex;


    public DeserializationHelper(TableMetadata metadata, int version, Flag flag, ColumnFilter columnsToFetch)
    {
        this(metadata, version, flag, columnsToFetch, true);
    }

    /**
     * @param mayHaveDroppedColumnsNewerThanDrop false if the data cannot have cells newer than the drop of a dropped
     * column that {@code columnsToFetch} does not fetch
     */
    public DeserializationHelper(TableMetadata metadata, int version, Flag flag, ColumnFilter columnsToFetch, boolean mayHaveDroppedColumnsNewerThanDrop)
    {
        this.flag = flag;
        this.version = version;
        this.columnsToFetch = columnsToFetch;
        this.droppedColumns = metadata.droppedColumns;
        this.hasDroppedColumns = droppedColumns.size() > 0;
        this.hasDse51Columns = Dse51SystemTables.hasDse51Columns(metadata);
        this.mayHaveDroppedColumnsNewerThanDrop = hasDroppedColumns && mayHaveDroppedColumnsNewerThanDrop;
    }

    public DeserializationHelper(TableMetadata metadata, int version, Flag flag)
    {
        this(metadata, version, flag, null);
    }

    public boolean includes(ColumnMetadata column)
    {
        if (columnsToFetch == null)
            return true;

        if (!columnsToFetch.fetches(column))
            return false;

        // A filter that fetches all columns accepts any column, including a dropped one, whose cells that are newer
        // than the drop are kept. Such a column is not part of the fetched columns, which the result of a read must
        // only contain (for instance to be serialized), so it is skipped.
        return !mayHaveDroppedColumnsNewerThanDrop
               || !columnsToFetch.fetchesAllColumns(column.isStatic())
               || columnsToFetch.fetchedColumns().contains(column);
    }

    public boolean includes(Cell<?> cell, LivenessInfo rowLiveness)
    {
        if (columnsToFetch == null)
            return true;

        // During queries, some columns are included even though they are not queried by the user because
        // we always need to distinguish between having a row (with potentially only null values) and not
        // having a row at all (see #CASSANDRA-7085 for background). In the case where the column is not
        // actually requested by the user however (canSkipValue), we can skip the full cell if the cell
        // timestamp is lower than the row one and the row's liveness can't expire, because in that case, the row
        // timestamp is enough proof of the liveness of the row (see ReadCommand#sourceColumnFilter for a newer
        // liveness of another source). Otherwise, we'll only be able to skip the values of those cells.
        ColumnMetadata column = cell.column();
        if (column.isComplex())
        {
            if (!includes(cell.path()))
                return false;

            return !canSkipValue(cell.path()) || !isOlderThanDroppingLiveness(cell, rowLiveness);
        }
        else
        {
            return columnsToFetch.fetchedColumnIsQueried(column) || !isOlderThanDroppingLiveness(cell, rowLiveness);
        }
    }

    /**
     * Whether a row liveness info proves that its row exists for good, so that the cells of fetched but not queried
     * columns that are older than it can be dropped: a live liveness info that can't expire, unless the filter keeps
     * those cells (see {@link ColumnFilter#withOlderNotQueriedCellsKept}). In the DSE modes, any liveness info, whatever
     * the filter, as DSE replicas drop them, so that responses and their digests are those of the DSE replicas (which
     * keep the cells of a not queried complex column, see BTreeComplexColumn#filter).
     */
    public static boolean dropsOlderNotQueriedCells(ColumnFilter filter, LivenessInfo rowLiveness)
    {
        if (DseCompat.enabled())
            return !rowLiveness.isEmpty();
        return !filter.keepsOlderNotQueriedCells() && !rowLiveness.isEmpty() && !rowLiveness.isExpiring();
    }

    private boolean isOlderThanDroppingLiveness(Cell<?> cell, LivenessInfo rowLiveness)
    {
        return dropsOlderNotQueriedCells(columnsToFetch, rowLiveness) && cell.timestamp() < rowLiveness.timestamp();
    }

    public boolean includes(CellPath path)
    {
        return path == null || tester == null || tester.fetches(path);
    }

    public boolean canSkipValue(ColumnMetadata column)
    {
        return columnsToFetch != null && !columnsToFetch.fetchedColumnIsQueried(column);
    }

    public boolean canSkipValue(CellPath path)
    {
        return path != null && tester != null && !tester.fetchedCellIsQueried(path);
    }

    public void startOfComplexColumn(ColumnMetadata column)
    {
        this.tester = columnsToFetch == null ? null : columnsToFetch.newTester(column);
        this.currentDroppedComplex = droppedColumns.get(column.name.bytes);
    }

    public void endOfComplexColumn()
    {
        this.tester = null;
    }

    public boolean isDropped(Cell<?> cell, boolean isComplex)
    {
        if (hasDroppedColumns)
        {
            DroppedColumn dropped = isComplex ? currentDroppedComplex : droppedColumns.get(cell.column().name.bytes);
            if (dropped != null)
                return cell.timestamp() <= dropped.droppedTime;
        }
        // a column of system.local or system.peers dropped without a record of the table is one of the columns DSE 5.1
        // adds to those tables (Dse51SystemTables#droppedColumn), dropped after any timestamp
        return hasDse51Columns && cell.column().isDropped();
    }

    public boolean isDroppedComplexDeletion(DeletionTime complexDeletion)
    {
        return currentDroppedComplex != null && complexDeletion.markedForDeleteAt() <= currentDroppedComplex.droppedTime;
    }

    public <V> V maybeClearCounterValue(V value, ValueAccessor<V> accessor)
    {
        return flag == Flag.FROM_REMOTE || (flag == Flag.LOCAL && CounterContext.instance().shouldClearLocal(value, accessor))
               ? CounterContext.instance().clearAllLocal(value, accessor)
               : value;
    }
}
