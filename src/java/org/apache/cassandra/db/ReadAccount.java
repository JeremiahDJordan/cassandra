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
package org.apache.cassandra.db;

import javax.annotation.Nullable;

import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;

/**
 * The rows that an index reads for a command and doesn't give to it, because they are old or don't match, or the search
 * ends before. With them the metrics of the table and the sensors have all rows that were read. The thresholds of a read
 * only count the rows that the index gives.
 * <p>
 * Used by the thread of the read.
 */
public final class ReadAccount
{
    private final long nowInSec;
    private final boolean enforceStrictLiveness;
    // of all rows that were read, without those that were given
    private long rows;
    private long liveRows;
    private long tombstones;
    private long bytes;

    ReadAccount(long nowInSec, boolean enforceStrictLiveness)
    {
        this.nowInSec = nowInSec;
        this.enforceStrictLiveness = enforceStrictLiveness;
    }

    /**
     * @param partition of the read of a row by its key
     * @return the same, which counts what is taken from it. A row that is gone because of an older deletion is one tombstone
     */
    public UnfilteredRowIterator countRead(UnfilteredRowIterator partition)
    {
        return Transformation.apply(partition, new Transformation<UnfilteredRowIterator>()
        {
            private boolean hasRow;
            private boolean isDeleted = !partition.partitionLevelDeletion().isLive();

            @Override
            protected Row applyToRow(Row row)
            {
                hasRow = true;
                count(row, 1);
                return row;
            }

            @Override
            protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                isDeleted = true;
                return marker;
            }

            @Override
            protected void onPartitionClose()
            {
                if (isDeleted && !hasRow)
                {
                    rows++;
                    tombstones++;
                }
            }
        });
    }

    /**
     * @param row of one source that was read to find its key
     */
    public void countRead(Row row)
    {
        count(row, 1);
    }

    /**
     * @param value that was read alone, to sort the row, or {@code null} if there is none
     */
    public void countRead(@Nullable Cell<?> value)
    {
        if (value == null)
            return;
        rows++;
        if (value.isLive(nowInSec))
            liveRows++;
        else
            tombstones++;
        bytes += value.dataSize();
    }

    /**
     * @param row that was read and is given to the command, which counts it
     */
    public void countGiven(Row row)
    {
        count(row, -1);
    }

    private void count(Row row, int times)
    {
        int deadCells = 0;
        for (Cell<?> cell : row.cells())
            deadCells += cell.isLive(nowInSec) ? 0 : 1;
        rows += times;
        boolean isLive = row.hasLiveData(nowInSec, enforceStrictLiveness);
        liveRows += isLive ? times : 0;
        tombstones += times * (deadCells == 0 && !isLive ? 1 : deadCells);
        bytes += times * (long) row.dataSize();
    }

    long rows()
    {
        return rows;
    }

    long liveRows()
    {
        return liveRows;
    }

    long tombstones()
    {
        return tombstones;
    }

    long bytes()
    {
        return bytes;
    }

    /**
     * For the next execution of the command.
     */
    void clear()
    {
        rows = 0;
        liveRows = 0;
        tombstones = 0;
        bytes = 0;
    }
}
