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

package org.apache.cassandra.db.compaction.differential;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.ClusteringBoundOrBoundary;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.CursorReadRecords;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.db.compaction.CursorReadRecords.cellRecord;
import static org.apache.cassandra.db.compaction.CursorReadRecords.clustering;
import static org.apache.cassandra.db.compaction.CursorReadRecords.complexRecord;
import static org.apache.cassandra.db.compaction.CursorReadRecords.deletion;
import static org.apache.cassandra.db.compaction.CursorReadRecords.partitionRecord;
import static org.apache.cassandra.db.compaction.CursorReadRecords.rowRecord;
import static org.apache.cassandra.db.compaction.CursorReadRecords.staticRowRecord;

/** Text records, as those of {@link CursorReadRecords}, of the content of an sstable that takes effect. */
public final class SSTableRecords
{
    private SSTableRecords()
    {
    }

    /**
     * The records of the partition without what a deletion of the same partition covers, which one format can keep and
     * another leave out. A range tombstone shows only where the deletion that applies to the clusterings changes. The static
     * row of a table whose static columns were all dropped is left out, as merges of iterators drop it.
     */
    public static void effectiveRecords(TableMetadata metadata, UnfilteredRowIterator partition, DataOutputBuffer value, List<String> out) throws IOException
    {
        DeletionTime partitionDeletion = partition.partitionLevelDeletion();
        List<String> content = new ArrayList<>();
        if (!metadata.staticColumns().isEmpty())
            effectiveRow(partition.staticRow(), true, partitionDeletion, value, content);

        DeletionTime shown = partitionDeletion;
        DeletionTime active = partitionDeletion;
        String position = null;
        while (partition.hasNext())
        {
            Unfiltered unfiltered = partition.next();
            String nextPosition = unfiltered.isRow() ? null : position(((RangeTombstoneMarker) unfiltered).clustering());
            if (position != null && !position.equals(nextPosition) && !active.equals(shown))
            {
                content.add("DEL from " + position + " is " + deletion(active));
                shown = active;
            }
            position = nextPosition;
            if (unfiltered.isRow())
            {
                effectiveRow((Row) unfiltered, false, active, value, content);
            }
            else
            {
                RangeTombstoneMarker marker = (RangeTombstoneMarker) unfiltered;
                DeletionTime open = marker.isOpen(false) ? marker.openDeletionTime(false) : DeletionTime.LIVE;
                active = open.supersedes(partitionDeletion) ? open : partitionDeletion;
            }
        }
        if (position != null && !active.equals(shown))
        {
            content.add("DEL from " + position + " is " + deletion(active));
            shown = active;
        }
        if (!shown.equals(partitionDeletion))
            content.add("OPEN AT END " + deletion(shown));

        if (content.isEmpty() && partitionDeletion.isLive())
            return;
        out.add(partitionRecord(partition.partitionKey().getKey(), partitionDeletion));
        out.addAll(content);
    }

    private static String position(ClusteringBoundOrBoundary<?> bound)
    {
        boolean after = bound.kind().comparedToClustering > 0;
        // an empty value is not the same as none
        return (after ? "after " : "before ") + bound.size() + ':' + clustering(bound);
    }

    private static void effectiveRow(Row row, boolean isStatic, DeletionTime active, DataOutputBuffer value, List<String> out) throws IOException
    {
        Row.Deletion rowDeletion = row.deletion();
        boolean keepsDeletion = !rowDeletion.isLive() && rowDeletion.time().supersedes(active);
        if (keepsDeletion)
            active = rowDeletion.time();
        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        if (active.deletes(liveness))
            liveness = LivenessInfo.EMPTY;

        List<String> data = new ArrayList<>();
        for (ColumnData cd : row)
        {
            if (!cd.column().isComplex())
            {
                if (!active.deletes((Cell<?>) cd))
                    data.add(cellRecord((Cell<?>) cd, value));
                continue;
            }
            ComplexColumnData complex = (ComplexColumnData) cd;
            boolean keepsComplexDeletion = !complex.complexDeletion().isLive() && complex.complexDeletion().supersedes(active);
            DeletionTime columnActive = keepsComplexDeletion ? complex.complexDeletion() : active;
            List<String> cells = new ArrayList<>();
            for (Cell<?> cell : complex)
                if (!columnActive.deletes(cell))
                    cells.add(cellRecord(cell, value));
            if (keepsComplexDeletion || !cells.isEmpty())
                data.add(complexRecord(cd.column(), keepsComplexDeletion ? columnActive : DeletionTime.LIVE, cells.size()));
            data.addAll(cells);
        }
        if (!keepsDeletion && liveness.isEmpty() && data.isEmpty())
            return;
        DeletionTime shown = keepsDeletion ? active : DeletionTime.LIVE;
        out.add(isStatic ? staticRowRecord(liveness, shown)
                         : rowRecord(row.clustering(), liveness, shown, keepsDeletion && rowDeletion.isShadowable()));
        out.addAll(data);
    }
}
