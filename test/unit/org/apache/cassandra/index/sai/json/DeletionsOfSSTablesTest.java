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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.sai.disk.json.DeletionsReader;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.reads.sorted.RowKey;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deletions of ranges and partitions are in the segment of the sstable that has them.
 */
public class DeletionsOfSSTablesTest extends JsonIndexTester
{
    private static final String[] ORDERS = { "c ASC, id ASC", "c DESC, id ASC", "c DESC, id DESC" };

    private void createClusteredTable(String order)
    {
        createTable("CREATE TABLE %s (k int, c int, id int, body text, PRIMARY KEY (k, c, id)) WITH CLUSTERING ORDER BY (" + order + ")");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "'");
    }

    private List<SSTableSegment> openSegments()
    {
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        return new ArrayList<>(group.segments.open());
    }

    /**
     * @return the time of the newest deletion of a range or the partition that has the row
     */
    private static long timeAt(DeletionsReader.Cursor ranges, RowKeysReader.Cursor rows, ColumnFamilyStore table, DecoratedKey key, Clustering<?> clustering) throws IOException
    {
        long token = key.getToken().getLongValue();
        return Math.max(rows.partitionDeletion(token, key.getKey()), ranges.timeAt(token, key.getKey(), ByteBuffer.wrap(RowKey.bytesOf(clustering, table.metadata().comparator))));
    }

    private static Clustering<?> clustering(int c, int id)
    {
        return Clustering.make(Int32Type.instance.decompose(c), Int32Type.instance.decompose(id));
    }

    @Test
    public void testRangesInEachOrder() throws Throwable
    {
        for (String order : ORDERS)
        {
            for (boolean isCompacted : new boolean[]{ false, true })
            {
                createClusteredTable(order);
                for (int k = 0; k < 4; k++)
                    for (int c = 0; c < 40; c++)
                        execute("INSERT INTO %s (k, c, id, body) VALUES (?, ?, 1, '{}') USING TIMESTAMP 50", k, c);
                if (isCompacted)
                    flush();
                execute("DELETE FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c >= 10 AND c < 30");
                execute("DELETE FROM %s USING TIMESTAMP 30 WHERE k = 1 AND c > 25");
                execute("DELETE FROM %s USING TIMESTAMP 10 WHERE k = 1 AND c < 5");
                execute("DELETE FROM %s USING TIMESTAMP 15 WHERE k = 1 AND c = 7");
                execute("DELETE FROM %s USING TIMESTAMP 12 WHERE k = 1 AND c = 8 AND id > 3");
                execute("DELETE FROM %s USING TIMESTAMP 40 WHERE k = 2");
                execute("DELETE FROM %s USING TIMESTAMP 45 WHERE k = 2 AND c <= 3");
                // no range, and one without rows
                execute("DELETE FROM %s USING TIMESTAMP 35 WHERE k = 3");
                execute("DELETE FROM %s USING TIMESTAMP 60 WHERE k = 4");
                flush();
                if (isCompacted)
                    compact();
                List<SSTableSegment> segments = openSegments();
                assertThat(segments).hasSize(1);
                ColumnFamilyStore table = getCurrentColumnFamilyStore();
                try (DeletionsReader reader = new DeletionsReader(segments.get(0).segment); DeletionsReader.Cursor cursor = reader.cursor();
                     RowKeysReader.Cursor rows = segments.get(0).keys.cursor())
                {
                    assertThat(reader.oldest()).isEqualTo(10);
                    assertThat(reader.newest()).isEqualTo(60);
                    assertThat(segments.get(0).keys.oldestTimestamp()).isEqualTo(50);
                    for (int k = 0; k < 6; k++)
                    {
                        for (int c = -1; c < 41; c++)
                        {
                            for (int id : new int[]{ 1, 3, 4 })
                            {
                                long time = RowKeysReader.NO_DELETION;
                                if (k == 1)
                                    time = c > 25 ? 30 : c >= 10 ? 20 : c < 5 ? 10 : c == 7 ? 15 : c == 8 && id > 3 ? 12 : time;
                                else if (k == 2)
                                    time = c <= 3 ? 45 : 40;
                                else if (k == 3 || k == 4)
                                    time = k == 3 ? 35 : 60;
                                assertThat(timeAt(cursor, rows, table, table.decorateKey(Int32Type.instance.decompose(k)), clustering(c, id))).as("%s, %d %d %d", order, k, c, id).isEqualTo(time);
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * Only deletions of partitions, one of which has rows in another sstable.
     */
    @Test
    public void testDeletedPartitionsOnly() throws Throwable
    {
        createClusteredTable(ORDERS[0]);
        execute("DELETE FROM %s USING TIMESTAMP 5 WHERE k = 1");
        execute("DELETE FROM %s USING TIMESTAMP 6 WHERE k = 2");
        flush();
        SSTableSegment segment = openSegments().get(0);
        try (DeletionsReader reader = new DeletionsReader(segment.segment); DeletionsReader.Cursor ranges = reader.cursor(); RowKeysReader.Cursor rows = segment.keys.cursor())
        {
            assertThat(reader.isEmpty()).isFalse();
            assertThat(reader.ranges()).isZero();
            assertThat(reader.oldest()).isEqualTo(5);
            assertThat(reader.newest()).isEqualTo(6);
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            assertThat(timeAt(ranges, rows, table, table.decorateKey(Int32Type.instance.decompose(1)), clustering(1, 1))).isEqualTo(5);
            assertThat(timeAt(ranges, rows, table, table.decorateKey(Int32Type.instance.decompose(2)), clustering(1, 1))).isEqualTo(6);
        }
    }

    /**
     * Texts that are empty, begin with each other or are longer than a page, in the order of the table.
     */
    @Test
    public void testRandomDeletions() throws Throwable
    {
        ByteBuffer[] texts = Stream.of("", "\0", "a", "a\0", "a\0\0", "a\0b", "ab", "b", "\u00ff", "z".repeat(300), "z".repeat(5000)).map(UTF8Type.instance::decompose).toArray(ByteBuffer[]::new);
        ByteBuffer[] numbers = IntStream.range(-2, 5).mapToObj(Int32Type.instance::decompose).toArray(ByteBuffer[]::new);
        for (String order : new String[]{ "c ASC, id ASC", "c DESC, id ASC", "c ASC, id DESC", "c DESC, id DESC" })
        {
            Random random = new Random(order.hashCode());
            createTable("CREATE TABLE %s (k int, c text, id int, body text, PRIMARY KEY (k, c, id)) WITH CLUSTERING ORDER BY (" + order + ")");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + JsonIndex.class.getName() + "'");
            for (int flush = 0; flush < 2; flush++)
            {
                for (int i = 0; i < 40; i++)
                    write(random, texts, numbers);
                flush();
                compareWithSSTables(order + ", flushed", texts, numbers);
            }
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of(index));
            compareWithSSTables(order + ", built", texts, numbers);
            compact();
            compareWithSSTables(order + ", compacted", texts, numbers);
        }
    }

    private void write(Random random, ByteBuffer[] texts, ByteBuffer[] numbers)
    {
        ByteBuffer c = texts[random.nextInt(texts.length)];
        ByteBuffer otherC = texts[random.nextInt(texts.length)];
        ByteBuffer id = numbers[random.nextInt(numbers.length)];
        ByteBuffer otherId = numbers[random.nextInt(numbers.length)];
        String from = random.nextBoolean() ? ">" : ">=";
        String to = random.nextBoolean() ? "<" : "<=";
        // many have the same time
        String delete = "DELETE FROM %s USING TIMESTAMP " + (1 + random.nextInt(12)) + " WHERE k = " + random.nextInt(4);
        switch (random.nextInt(8))
        {
            case 0:
                if (random.nextInt(4) == 0)
                    execute(delete);
                break;
            case 1:
                execute(delete + " AND c = ?", c);
                break;
            case 2:
                execute(delete + " AND c " + (random.nextBoolean() ? from : to) + " ?", c);
                break;
            case 3:
                execute(delete + " AND c " + from + " ? AND c " + to + " ?", c, otherC);
                break;
            case 4:
                execute(delete + " AND c = ? AND id " + from + " ? AND id " + to + " ?", c, id, otherId);
                break;
            case 5:
                execute(delete + " AND (c, id) " + from + " (?, ?) AND (c, id) " + to + " (?, ?)", c, id, otherC, otherId);
                break;
            default:
                execute("INSERT INTO %s (k, c, id, body) VALUES (" + random.nextInt(4) + ", ?, ?, '{}') USING TIMESTAMP " + (1 + random.nextInt(12)), c, id);
        }
    }

    /**
     * Places are compared by the comparator of the table, not by their bytes.
     */
    private void compareWithSSTables(String as, ByteBuffer[] texts, ByteBuffer[] numbers) throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        ClusteringComparator comparator = table.metadata().comparator;
        List<SSTableSegment> segments = openSegments();
        assertThat(segments).as(as).hasSameSizeAs(table.getLiveSSTables());
        for (SSTableSegment segment : segments)
        {
            SSTableReader sstable = table.getLiveSSTables().stream().filter(live -> live.descriptor.equals(segment.descriptor)).findFirst().get();
            int ranges = 0;
            try (DeletionsReader reader = new DeletionsReader(segment.segment); DeletionsReader.Cursor cursor = reader.cursor(); RowKeysReader.Cursor rows = segment.keys.cursor();
                 ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        List<RangeTombstoneMarker> markers = new ArrayList<>();
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (!unfiltered.isRow())
                                markers.add((RangeTombstoneMarker) unfiltered);
                        }
                        for (ByteBuffer c : texts)
                        {
                            for (ByteBuffer id : numbers)
                            {
                                Clustering<?> place = Clustering.make(c, id);
                                long expected = partition.partitionLevelDeletion().markedForDeleteAt();
                                RangeTombstoneMarker before = null;
                                for (RangeTombstoneMarker marker : markers)
                                {
                                    if (comparator.compare(marker.clustering(), place) < 0)
                                        before = marker;
                                }
                                if (before != null && before.isOpen(false))
                                    expected = Math.max(expected, before.openDeletionTime(false).markedForDeleteAt());
                                assertThat(timeAt(cursor, rows, table, partition.partitionKey(), place)).as("%s, %s", as, place.toString(table.metadata())).isEqualTo(expected);
                            }
                        }
                        ranges += markers.stream().filter(marker -> marker.isOpen(false)).count();
                    }
                }
                assertThat(reader.ranges()).as(as).isEqualTo(ranges);
            }
        }
    }

    /**
     * As many bounds as rows can be in a segment.
     */
    @Test
    public void testTooManyBounds() throws Throwable
    {
        createClusteredTable(ORDERS[0]);
        int limit = SSTableSegmentWriter.maxRows;
        SSTableSegmentWriter.maxRows = 5;
        try
        {
            for (int c = 0; c < 3; c++)
                execute("DELETE FROM %s WHERE k = 1 AND c = ?", 2 * c);
            flush();
        }
        finally
        {
            SSTableSegmentWriter.maxRows = limit;
        }
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertThat(openSegments()).isEmpty();
    }

    /**
     * It is compared with the segments that have rows in these places.
     */
    @Test
    public void testSSTableWithDeletionsOnly() throws Throwable
    {
        for (String order : ORDERS)
        {
            createClusteredTable(order);
            execute("INSERT INTO %s (k, c, id, body) VALUES (1, 15, 1, '{}')");
            flush();
            SSTableSegment ofRow = openSegments().get(0);
            execute("DELETE FROM %s WHERE k = 1 AND c >= 10");
            flush();
            // has a row before the one that it deletes
            execute("INSERT INTO %s (k, c, id, body) VALUES (1, 1, 1, '{}')");
            execute("DELETE FROM %s WHERE k = 1 AND c >= 14 AND c < 20");
            flush();
            List<SSTableSegment> segments = openSegments();
            assertThat(segments).hasSize(3);
            for (SSTableSegment other : segments)
            {
                if (other == ofRow)
                    continue;
                assertThat(other.keys.overlaps(ofRow.keys)).as(order).isTrue();
                assertThat(ofRow.keys.overlaps(other.keys)).as(order).isTrue();
            }
        }
    }

    @Test
    public void testNoDeletions() throws Throwable
    {
        createClusteredTable(ORDERS[0]);
        execute("INSERT INTO %s (k, c, id, body) VALUES (1, 1, 1, '{}')");
        // has a row of its own in the segment
        execute("DELETE FROM %s WHERE k = 1 AND c = 2 AND id = 1");
        flush();
        try (DeletionsReader reader = new DeletionsReader(openSegments().get(0).segment))
        {
            assertThat(reader.isEmpty()).isTrue();
        }
    }
}
