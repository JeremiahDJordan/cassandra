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

package org.apache.cassandra.db.compaction;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.compaction.IteratorFromCursor;
import org.apache.cassandra.io.sstable.compaction.SSTableCursor;
import org.apache.cassandra.io.sstable.compaction.SortedStringTableCursor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;

import static org.junit.Assert.fail;

/**
 * Reads one sstable with the iterator scanner and with a {@link SortedStringTableCursor}, and makes the same
 * text records from each.  The check proves that the cursor reader sees what is on disk.  It does
 * not decide whether compaction keeps or drops a row: the compaction differential decides that.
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
 * A CPLX record is made for a complex column that has no cells as well.  Cell values are the bytes
 * that go to disk: the cursor writes a vint length before a value of variable length, and the
 * iterator side writes the same format through {@code AbstractType.writeValue}.
 */
public final class CursorReadRecords
{
    private CursorReadRecords()
    {
    }

    /**
     * Fails with the first record that differs between the iterator and the cursor read of the sstable.
     * Both reads advance together and the comparison holds the records of one row at a time, so the
     * memory does not grow with the size of the sstable.
     */
    public static void assertCursorReadMatchesIterator(SSTableReader sstable) throws IOException
    {
        compare(sstable, sstable.getScanner(), null, null);
    }

    /**
     * As {@link #assertCursorReadMatchesIterator(SSTableReader)}, and keeps the records, for small sstables.
     * @return the cursor records, which equal the iterator records
     */
    public static List<String> cursorRecordsMatchingIterator(SSTableReader sstable) throws IOException
    {
        List<String> records = new ArrayList<>();
        compare(sstable, sstable.getScanner(), null, records);
        return records;
    }

    /**
     * Reads only the partitions in {@code ranges}: the iterator through {@code getScanner(ranges)}, and
     * the cursor through each range, as compaction reads a subrange.
     * @return the cursor records, which equal the iterator records
     */
    public static List<String> cursorRecordsMatchingIterator(SSTableReader sstable, Collection<Range<Token>> ranges) throws IOException
    {
        List<String> records = new ArrayList<>();
        for (Range<Token> range : ranges)
            compare(sstable, sstable.getScanner(Collections.singleton(range)), range, records);
        return records;
    }

    /** @param range the range the cursor reads, or null for the whole sstable */
    private static void compare(SSTableReader sstable, ISSTableScanner scanner, Range<Token> range, List<String> collect) throws IOException
    {
        try (RecordSource expected = new IteratorRecordSource(scanner, !sstable.metadata().hasStaticColumns(), true);
             RecordSource actual = new CursorRecordSource(new SortedStringTableCursor(sstable, range)))
        {
            assertRecordsEqual(sstable.descriptor.toString(), expected, actual, collect);
        }
    }

    /** The records from the iterator scanner. */
    public static List<String> iteratorRecords(SSTableReader sstable) throws IOException
    {
        List<String> records = new ArrayList<>();
        try (RecordSource source = new IteratorRecordSource(sstable.getScanner(), false, false))
        {
            while (source.next(records))
            {
            }
        }
        return records;
    }

    /** Gives the records of one read: a partition header with its static row, or one row or marker, at a time. */
    interface RecordSource extends AutoCloseable
    {
        /** Adds the next records to {@code out}, which can be none.  False once the read has ended. */
        boolean next(List<String> out) throws IOException;

        @Override
        void close() throws IOException;
    }

    /** The number of records shown before and after the first mismatch. */
    private static final int CONTEXT = 3;

    /**
     * Compares the two reads record by record, and fails at the first record that differs.
     * @param collect gets the matched records; null to keep none
     */
    static void assertRecordsEqual(String sstable, RecordSource expected, RecordSource actual, List<String> collect) throws IOException
    {
        RecordQueue iterator = new RecordQueue(expected);
        RecordQueue cursor = new RecordQueue(actual);
        ArrayDeque<String> before = new ArrayDeque<>(CONTEXT);
        // The last partition header that both reads gave.
        String partition = "<none>";
        for (long i = 0; ; i++)
        {
            String e = iterator.poll();
            String a = cursor.poll();
            if (e == null && a == null)
                return;
            if (e == null || !e.equals(a))
                fail(String.format("the cursor read of %s differs from the iterator read at record %d, after partition header %s:%n" +
                                   "  iterator: %s%n  cursor:   %s%n  context:%s",
                                   sstable, i, partition, e == null ? "<missing>" : e, a == null ? "<missing>" : a,
                                   context(before, iterator, cursor)));
            if (e.startsWith("P "))
                partition = e;
            if (before.size() == CONTEXT)
                before.removeFirst();
            before.addLast(e);
            if (collect != null)
                collect.add(a);
        }
    }

    private static String context(ArrayDeque<String> before, RecordQueue iterator, RecordQueue cursor)
    {
        StringBuilder sb = new StringBuilder();
        for (String record : before)
            sb.append(String.format("%n    both:          %s", record));
        appendNext(sb, "iterator next: ", iterator);
        appendNext(sb, "cursor next:   ", cursor);
        return sb.toString();
    }

    /** Adds up to {@link #CONTEXT} more records of one read.  A read that fails here, for example on the corrupt data that caused the mismatch, must not hide the mismatch. */
    private static void appendNext(StringBuilder sb, String label, RecordQueue records)
    {
        for (int j = 0; j < CONTEXT; j++)
        {
            String record;
            try
            {
                record = records.poll();
            }
            catch (Throwable t)
            {
                sb.append(String.format("%n    %s<read failed: %s>", label, t));
                return;
            }
            if (record == null)
                return;
            sb.append(String.format("%n    %s%s", label, record));
        }
    }

    /** Takes the records of a {@link RecordSource} one at a time. */
    private static final class RecordQueue
    {
        private final RecordSource source;
        private final List<String> buffer = new ArrayList<>();
        private int position;
        private boolean ended;

        RecordQueue(RecordSource source)
        {
            this.source = source;
        }

        /** The next record, or null when the read has ended. */
        String poll() throws IOException
        {
            while (position == buffer.size())
            {
                if (ended)
                    return null;
                buffer.clear();
                position = 0;
                ended = !source.next(buffer);
            }
            return buffer.get(position++);
        }
    }

    private static final class IteratorRecordSource implements RecordSource
    {
        private final ISSTableScanner scanner;
        private final boolean skipStaticRows;
        private final boolean skipEmpty;
        private final DataOutputBuffer value = new DataOutputBuffer();
        private UnfilteredRowIterator partition;

        /**
         * @param skipStaticRows leave out the static rows, as compaction does when the table has no static column any more
         * @param skipEmpty      leave out the rows and complex columns with no content
         */
        IteratorRecordSource(ISSTableScanner scanner, boolean skipStaticRows, boolean skipEmpty)
        {
            this.scanner = scanner;
            this.skipStaticRows = skipStaticRows;
            this.skipEmpty = skipEmpty;
        }

        public boolean next(List<String> out) throws IOException
        {
            if (partition != null && partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow())
                {
                    addRow((Row) unfiltered, value, skipEmpty, out);
                }
                else
                {
                    out.add(markerRecord((RangeTombstoneMarker) unfiltered));
                }
                return true;
            }
            if (partition != null)
            {
                partition.close();
                partition = null;
            }
            if (!scanner.hasNext())
                return false;
            partition = scanner.next();
            out.add(partitionRecord(partition.partitionKey().getKey(), partition.partitionLevelDeletion()));
            if (!skipStaticRows && !partition.staticRow().isEmpty())
                addRow(partition.staticRow(), value, skipEmpty, out);
            return true;
        }

        public void close() throws IOException
        {
            try (ISSTableScanner s = scanner; DataOutputBuffer v = value)
            {
                if (partition != null)
                    partition.close();
            }
        }
    }

    /** The records from a {@link SortedStringTableCursor}, collected into rows and markers as compaction does. */
    private static final class CursorRecordSource implements RecordSource
    {
        private final SSTableCursor cursor;
        private final Row.Builder rowBuilder = BTreeRow.sortedBuilder();
        private final DataOutputBuffer value = new DataOutputBuffer();

        CursorRecordSource(SSTableCursor cursor)
        {
            this.cursor = cursor;
            cursor.advance();
        }

        public boolean next(List<String> out) throws IOException
        {
            switch (cursor.type())
            {
                case EXHAUSTED:
                    return false;
                case PARTITION:
                    out.add(partitionRecord(cursor.partitionKey().getKey(), cursor.partitionLevelDeletion()));
                    cursor.advance();
                    return true;
                case ROW:
                    addRow(IteratorFromCursor.collectRow(cursor, rowBuilder), value, true, out);
                    return true;
                case RANGE_TOMBSTONE:
                    out.add(markerRecord(IteratorFromCursor.collectRangeTombstoneMarker(cursor)));
                    return true;
                default:
                    throw new AssertionError(cursor.type());
            }
        }

        public void close() throws IOException
        {
            try (SSTableCursor c = cursor; DataOutputBuffer v = value)
            {
            }
        }
    }

    /**
     * Adds the records of a row.  With {@code skipEmpty}, adds none if a dropped column left the row
     * with no content, as compaction skips it.
     */
    private static void addRow(Row row, DataOutputBuffer value, boolean skipEmpty, List<String> out) throws IOException
    {
        List<String> cells = new ArrayList<>();
        rowRecords(row, value, skipEmpty, cells);
        if (skipEmpty && cells.isEmpty() && row.primaryKeyLivenessInfo().isEmpty() && row.deletion().isLive())
            return;
        out.add(row.isStatic() ? staticRowRecord(row.primaryKeyLivenessInfo(), row.deletion().time())
                               : rowRecord(row.clustering(), row.primaryKeyLivenessInfo(), row.deletion().time(), row.deletion().isShadowable()));
        out.addAll(cells);
    }

    private static void rowRecords(Row row, DataOutputBuffer value, boolean skipEmpty, List<String> out) throws IOException
    {
        for (ColumnData cd : row)
        {
            if (cd.column().isComplex())
            {
                ComplexColumnData complex = (ComplexColumnData) cd;
                if (skipEmpty && complex.complexDeletion().isLive() && complex.cellsCount() == 0)
                    continue;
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
