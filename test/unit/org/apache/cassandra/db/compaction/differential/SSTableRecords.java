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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.ClusteringBoundOrBoundary;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;

/**
 * Text records of the content of an sstable.
 * <p>
 * The records, in file order:
 * <pre>
 *   P key=&lt;hex&gt; del=&lt;ts&gt;,&lt;ldt&gt;                                     a partition
 *   SR live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; del=&lt;ts&gt;,&lt;ldt&gt;                            a static row that is not empty
 *   R ck=&lt;hex:...&gt; live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; del=&lt;ts&gt;,&lt;ldt&gt;[ shadowable]     a row
 *   TM &lt;kind&gt; ck=&lt;hex:...&gt; del=&lt;ts&gt;,&lt;ldt&gt;[ open=&lt;ts&gt;,&lt;ldt&gt;]          a range tombstone marker
 *   CPLX &lt;col&gt; del=&lt;ts&gt;,&lt;ldt&gt; n=&lt;count&gt;                                the header of a complex column
 *   CELL &lt;col&gt; path=&lt;hex|-&gt; live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; v=&lt;hex&gt;             one cell
 * </pre>
 */
public final class SSTableRecords
{
    private SSTableRecords()
    {
    }

    /** The records of all that the scanner of the sstable returns. */
    public static List<String> records(SSTableReader sstable) throws IOException
    {
        List<String> out = new ArrayList<>();
        try (ISSTableScanner scanner = sstable.getScanner(); DataOutputBuffer value = new DataOutputBuffer())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    out.add(partitionRecord(partition.partitionKey().getKey(), partition.partitionLevelDeletion()));
                    Row staticRow = partition.staticRow();
                    if (!staticRow.isEmpty())
                    {
                        out.add(staticRowRecord(staticRow.primaryKeyLivenessInfo(), staticRow.deletion().time()));
                        rowRecords(staticRow, value, out);
                    }
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (unfiltered.isRow())
                        {
                            Row row = (Row) unfiltered;
                            out.add(rowRecord(row.clustering(), row.primaryKeyLivenessInfo(), row.deletion().time(), row.deletion().isShadowable()));
                            rowRecords(row, value, out);
                        }
                        else
                        {
                            out.add(markerRecord((RangeTombstoneMarker) unfiltered));
                        }
                    }
                }
            }
        }
        return out;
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

    private static void rowRecords(Row row, DataOutputBuffer value, List<String> out) throws IOException
    {
        for (ColumnData cd : row)
        {
            if (cd.column().isComplex())
            {
                ComplexColumnData complex = (ComplexColumnData) cd;
                out.add(complexRecord(cd.column(), complex.complexDeletion(), complex.cellsCount()));
                for (Cell<?> cell : complex)
                    out.add(cellRecord(cell, value));
            }
            else
            {
                out.add(cellRecord((Cell<?>) cd, value));
            }
        }
    }

    /** @param value a buffer for the cell value, cleared before use */
    private static String cellRecord(Cell<?> cell, DataOutputBuffer value) throws IOException
    {
        String path = cell.path() == null ? "-" : Hex.bytesToHex(ByteBufferUtil.getArray(cell.path().get(0)));
        String hex = "";
        if (cell.valueSize() > 0)
        {
            value.clear();
            cell.column().type.writeValue(cell.buffer(), ByteBufferAccessor.instance, value);
            hex = Hex.bytesToHex(value.toByteArray());
        }
        return cellRecord(cell.column(), path, cell.timestamp(), cell.ttl(), cell.localDeletionTime(), hex);
    }

    private static String markerRecord(RangeTombstoneMarker marker)
    {
        if (marker.isBoundary())
        {
            RangeTombstoneBoundaryMarker boundary = (RangeTombstoneBoundaryMarker) marker;
            return markerRecord(marker.clustering().kind(), marker.clustering(), boundary.endDeletionTime(), boundary.startDeletionTime());
        }
        return markerRecord(marker.clustering().kind(), marker.clustering(), ((RangeTombstoneBoundMarker) marker).deletionTime(), null);
    }

    public static String partitionRecord(ByteBuffer key, DeletionTime deletion)
    {
        return "P key=" + ByteBufferUtil.bytesToHex(key) + " del=" + deletion(deletion);
    }

    public static String rowRecord(ClusteringPrefix<?> clustering, LivenessInfo liveness, DeletionTime deletion, boolean shadowable)
    {
        return "R ck=" + clustering(clustering) +
               " live=" + liveness.timestamp() + ',' + liveness.ttl() + ',' + liveness.localExpirationTime() +
               " del=" + deletion(deletion) + (shadowable ? " shadowable" : "");
    }

    public static String staticRowRecord(LivenessInfo liveness, DeletionTime deletion)
    {
        return "SR live=" + liveness.timestamp() + ',' + liveness.ttl() + ',' + liveness.localExpirationTime() +
               " del=" + deletion(deletion);
    }

    public static String markerRecord(ClusteringPrefix.Kind kind, ClusteringPrefix<?> clustering, DeletionTime deletion, DeletionTime open)
    {
        return "TM " + kind + " ck=" + clustering(clustering) + " del=" + deletion(deletion) +
               (open == null ? "" : " open=" + deletion(open));
    }

    public static String complexRecord(ColumnMetadata column, DeletionTime deletion, int cells)
    {
        return "CPLX " + column.name + " del=" + deletion(deletion) + " n=" + cells;
    }

    public static String cellRecord(ColumnMetadata column, String path, long timestamp, int ttl, long localDeletionTime, String value)
    {
        return "CELL " + column.name + " path=" + path + " live=" + timestamp + ',' + ttl + ',' + localDeletionTime + " v=" + value;
    }

    private static String deletion(DeletionTime deletion)
    {
        return deletion.markedForDeleteAt() + "," + deletion.localDeletionTime();
    }

    private static String clustering(ClusteringPrefix<?> clustering)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < clustering.size(); i++)
        {
            ByteBuffer value = clustering.bufferAt(i);
            sb.append(i == 0 ? "" : ":").append(value == null ? "null" : ByteBufferUtil.bytesToHex(value));
        }
        return sb.toString();
    }
}
