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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.sai.disk.json.DocumentKeys;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tables with clustering columns, where each row of a partition has a document.
 */
public class RowsOfPartitionsTest extends JsonSAITester
{
    private static WithProperties properties;

    private String index;

    @BeforeClass
    public static void allowClusterings()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Before
    public void createTableWithIndex()
    {
        createTable("CREATE TABLE %s (tenant int, id decimal, doc text, note text, PRIMARY KEY (tenant, id)) WITH CLUSTERING ORDER BY (id DESC)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
    }

    private void insert(int tenant, String id, String kind, long timestamp)
    {
        execute("INSERT INTO %s (tenant, id, doc) VALUES (" + tenant + ", " + id + ", '" + document(kind) + "') USING TIMESTAMP " + timestamp);
    }

    private static String document(String kind)
    {
        return "{\"kind\": \"" + kind + "\"}";
    }

    private List<String> select(String tenants, String kind)
    {
        return selectInOrder(tenants, kind, "");
    }

    /**
     * @param sort of the expression, which can be empty
     * @return the partition and the clustering of each row
     */
    private List<String> selectInOrder(String tenants, String kind, String sort)
    {
        String expression = "{\"filter\": " + document(kind) + (sort.isEmpty() ? "" : ", \"sort\": {" + sort + '}') + '}';
        List<String> rows = new ArrayList<>();
        for (Row row : executeNet("SELECT tenant, id FROM %s WHERE tenant IN (" + tenants + ") AND expr(" + index + ", '" + expression + "')" + (sort.isEmpty() ? "" : " LIMIT 100")))
            rows.add(row.getInt("tenant") + ":" + row.getDecimal("id").stripTrailingZeros().toPlainString());
        return rows;
    }

    private long partitionsRead()
    {
        return getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount();
    }

    private long rowsReadFor(Runnable search)
    {
        long before = partitionsRead();
        search.run();
        return partitionsRead() - before;
    }

    private void assertNoneRead(String kind)
    {
        assertThat(rowsReadFor(() -> assertThat(select("1, 2", kind)).isEmpty())).as(kind).isEqualTo(0);
    }

    @Test
    public void testEachRowHasItsDocument()
    {
        insert(1, "1", "a", 10);
        insert(1, "2", "b", 20);
        insert(1, "3", "c", 30);
        insert(2, "2", "b", 40);
        assertThat(select("1, 2", "a")).containsExactly("1:1");
        assertThat(select("1, 2", "b")).containsExactly("1:2", "2:2");
        assertThat(select("1", "b")).containsExactly("1:2");
        assertThat(select("1, 2, 3", "b")).containsExactly("1:2", "2:2");
        assertThat(select("2", "a")).isEmpty();

        insert(1, "2", "c", 50);
        assertThat(select("1", "b")).isEmpty();
        assertThat(select("1", "c")).containsExactly("1:3", "1:2");
    }

    /**
     * Of a partition where each row is replaced or deleted nothing is read.
     */
    @Test
    public void testReplacedAndDeletedRows()
    {
        String[] newer = { "INSERT INTO %s (tenant, id, doc) VALUES (1, 1.0, '{}') USING TIMESTAMP 20",
                           "INSERT INTO %s (tenant, id, doc) VALUES (1, 1, null) USING TIMESTAMP 20",
                           "DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1 AND id = 1.00",
                           "DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1" };
        for (String write : newer)
        {
            execute("TRUNCATE %s");
            insert(1, "1", "a", 10);
            insert(1, "2", "b", 30);
            insert(2, "1", "c", 10);
            execute(write);
            assertNoneRead("a");
            assertThat(select("1, 2", "b")).as(write).containsExactly("1:2");
            assertThat(select("1, 2", "c")).as(write).containsExactly("2:1");

            insert(1, "1", "d", 40);
            assertThat(select("1, 2", "d")).as(write).containsExactly("1:1");
            assertThat(select("1, 2", "b")).as(write).containsExactly("1:2");
        }
    }

    @Test
    public void testDeletedPartitionBesideOthers()
    {
        for (int id = 0; id < 5000; id++)
        {
            insert(1, String.valueOf(id), "old", 10);
            insert(id + 2, "1", id % 1000 == 0 ? "rare" : "other", 10);
        }
        execute("DELETE FROM %s USING TIMESTAMP 10 WHERE tenant = 1");
        assertNoneRead("old");
        assertThat(select("1, 2, 3", "rare")).containsExactly("2:1");

        insert(1, "7", "old", 11);
        assertThat(select("1, 2", "old")).containsExactly("1:7");
    }

    @Test
    public void testPartitionDeletedAgain()
    {
        insert(1, "1", "a", 10);
        insert(1, "2", "b", 30);
        // leaves one row
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1");
        assertNoneRead("a");
        assertThat(select("1", "b")).containsExactly("1:2");
        execute("DELETE FROM %s USING TIMESTAMP 40 WHERE tenant = 1");
        assertNoneRead("b");

        insert(1, "2", "c", 50);
        insert(1, "3", "d", 70);
        execute("DELETE FROM %s USING TIMESTAMP 60 WHERE tenant = 1");
        assertNoneRead("c");
        assertThat(select("1", "d")).containsExactly("1:3");
        for (int timestamp = 80; timestamp < 85; timestamp++)
            execute("DELETE FROM %s USING TIMESTAMP " + timestamp + " WHERE tenant = 1");
        assertNoneRead("d");
    }

    /**
     * The update has no document, and the deletion is that of a row.
     */
    @Test
    public void testRowDeletedBesideAnotherColumn()
    {
        insert(1, "1", "a", 10);
        insert(1, "2", "b", 10);
        execute("BEGIN UNLOGGED BATCH USING TIMESTAMP 20 " +
                "DELETE FROM %1$s WHERE tenant = 1 AND id = 1; " +
                "UPDATE %1$s SET note = 'new' WHERE tenant = 1 AND id = 2; " +
                "APPLY BATCH");
        assertNoneRead("a");
        assertThat(select("1", "b")).containsExactly("1:2");
    }

    @Test
    public void testManyRowsInAnyOrder()
    {
        int rows = 20_000;
        List<Integer> ids = new ArrayList<>();
        for (int id = 0; id < rows; id++)
            ids.add(id);
        Collections.shuffle(ids, new Random(1));
        for (int id : ids)
            insert(id % 100 == 0 ? 2 : 1, String.valueOf(id), id < 1000 ? "first" : "other", 10);

        assertThat(select("2", "first")).containsExactly("2:900", "2:800", "2:700", "2:600", "2:500", "2:400", "2:300", "2:200", "2:100", "2:0");
        assertThat(select("1", "first")).hasSize(990).doesNotHaveDuplicates();
        for (int id : ids)
            insert(id % 100 == 0 ? 2 : 1, String.valueOf(id), "new", 20);
        assertNoneRead("first");
    }

    /**
     * A batch has no lock while its documents are read, also those after the first one, so other writes go on.
     */
    @Test
    public void testWritesDontWaitForTheDocumentsOfABatch() throws Throwable
    {
        Injections.Hold large = Injections.newHold("large_document")
                                          .add(InvokePointBuilder.newInvokePoint().onClass(DocumentKeys.class).onMethod("read"))
                                          .withLastActionBuilder(action -> action.conditions().when("$1.remaining() > 1000"))
                                          .build();
        Injections.inject(large);
        String document = "{\"kind\": \"a\", \"text\": \"" + "x".repeat(1000) + "\"}";
        Thread writer = new Thread(() -> execute("BEGIN UNLOGGED BATCH USING TIMESTAMP 20 " +
                                                 "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 3, '" + document("a") + "'); " +
                                                 "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 1, ?); " +
                                                 "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 2, ?); " +
                                                 "APPLY BATCH", document, document));
        writer.start();
        try
        {
            large.awaitHeld();
            CompletableFuture.runAsync(() -> insert(1, "2", "b", 10)).get(10, TimeUnit.SECONDS);
        }
        finally
        {
            large.release();
            writer.join();
        }
        assertThat(select("1", "a")).containsExactly("1:3", "1:2", "1:1");
        assertNoneRead("b");
    }

    /**
     * All documents of a batch are looked at before one is written.
     */
    @Test
    public void testRefusedBatchLeavesNothing()
    {
        insert(2, "1", "b", 10);
        String batch = "BEGIN UNLOGGED BATCH " +
                       "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 3, '" + document("a") + "'); " +
                       "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 2, '{\"kind\": '); " +
                       "INSERT INTO %1$s (tenant, id, doc) VALUES (1, 1, '" + document("a") + "'); " +
                       "APPLY BATCH";
        assertThatThrownBy(() -> sessionNet().execute(String.format(batch, KEYSPACE + '.' + currentTable()))).isInstanceOf(InvalidQueryException.class);
        assertThat(executeNet("SELECT * FROM %s").all()).hasSize(1);
        assertNoneRead("a");
    }

    /**
     * A search can take some rows for possible matches when it would have to look for longer to leave them out.
     */
    private void assertFewRead(String tenants, String kind)
    {
        assertThat(rowsReadFor(() -> assertThat(select(tenants, kind)).isEmpty())).as(kind).isLessThan(20);
    }

    private enum Place
    {
        MEMTABLE_AND_SSTABLE, TWO_SSTABLES, ONE_SSTABLE_AFTER_COMPACTION, REBUILT
    }

    /**
     * Writes the first statements to an sstable of their own.
     */
    private void write(Place place, String older, String... newer)
    {
        execute(older);
        insert(1, "2", "kept", 30);
        insert(2, "1", "other", 10);
        flush();
        for (String statement : newer)
            execute(statement);
        if (place == Place.MEMTABLE_AND_SSTABLE)
            return;
        flush();
        if (place == Place.ONE_SSTABLE_AFTER_COMPACTION)
            compact();
        if (place == Place.REBUILT)
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(index));
    }

    @Test
    public void testNewerWritesInOtherSSTables()
    {
        String older = "INSERT INTO %s (tenant, id, doc) VALUES (1, 1, '" + document("old") + "') USING TIMESTAMP 10";
        String[] newer = { "INSERT INTO %s (tenant, id, doc) VALUES (1, 1.0, '{}') USING TIMESTAMP 20",
                           "INSERT INTO %s (tenant, id, doc) VALUES (1, 1, null) USING TIMESTAMP 10",
                           "DELETE FROM %s USING TIMESTAMP 10 WHERE tenant = 1 AND id = 1.00",
                           "DELETE FROM %s USING TIMESTAMP 10 WHERE tenant = 1" };
        for (String write : newer)
        {
            for (Place place : Place.values())
            {
                String message = place + ", " + write;
                execute("TRUNCATE %s");
                write(place, older, write);
                assertThat(select("1, 2", "old")).as(message).isEmpty();
                assertThat(select("1, 2", "kept")).as(message).containsExactly("1:2");
                assertThat(select("1, 2", "other")).as(message).containsExactly("2:1");

                // written before the deletion and applied after it
                insert(1, "1", "late", 5);
                assertThat(select("1, 2", "late")).as(message).isEmpty();
                flush();
                assertThat(select("1, 2", "late")).as(message).isEmpty();
                insert(1, "1", "new", 40);
                flush();
                assertThat(select("1, 2", "new")).as(message).containsExactly("1:1");
                assertThat(select("1, 2", "kept")).as(message).containsExactly("1:2");
            }
        }
    }

    /**
     * The sstable with the deletion has no rows. Its partition comes before or after all others, or between them.
     */
    @Test
    public void testSSTableWithOnlyTheDeletionOfAPartition()
    {
        String[] tenants = { "1", "2", "3", "4", "5" };
        for (String deleted : tenants)
        {
            execute("TRUNCATE %s");
            for (String tenant : tenants)
            {
                for (int id = 0; id < 100; id++)
                    insert(Integer.parseInt(tenant), String.valueOf(id), "old", 10);
                insert(Integer.parseInt(tenant), "100", "new", 30);
            }
            flush();
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = " + deleted);
            flush();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);
            assertFewRead(deleted, "old");
            assertThat(select("1, 2, 3, 4, 5", "old")).hasSize(400).noneMatch(row -> row.startsWith(deleted));
            assertThat(select("1, 2, 3, 4, 5", "new")).hasSize(5);

            compact();
            assertFewRead(deleted, "old");
            assertThat(select("1, 2, 3, 4, 5", "old")).hasSize(400);
            assertThat(select("1, 2, 3, 4, 5", "new")).hasSize(5);
        }
    }

    @Test
    public void testRangeDeletion()
    {
        for (int id = 0; id < 10; id++)
            insert(1, String.valueOf(id), "old", 10);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1 AND id >= 3");
        assertThat(select("1", "old")).containsExactly("1:2", "1:1", "1:0");
        flush();
        assertThat(select("1", "old")).containsExactly("1:2", "1:1", "1:0");
        compact();
        assertThat(select("1", "old")).containsExactly("1:2", "1:1", "1:0");
    }

    /**
     * One sstable has all rows of a partition and others have some of them, a few or none.
     */
    @Test
    public void testManyRowsInSSTables()
    {
        int rows = 10_000;
        for (int id = 0; id < rows; id++)
            insert(1, String.valueOf(id), id < 5000 ? "first" : "second", 10);
        flush();
        for (int id = 0; id < 5000; id++)
            insert(1, String.valueOf(id), "third", 20);
        flush();
        insert(1, "7000", "third", 20);
        insert(1, String.valueOf(rows), "third", 20);
        flush();
        assertFewRead("1", "first");
        assertThat(select("1", "second")).hasSize(4999).doesNotContain("1:7000");
        assertThat(select("1", "third")).hasSize(5002);

        execute("DELETE FROM %s USING TIMESTAMP 10 WHERE tenant = 1");
        flush();
        assertFewRead("1", "second");
        assertThat(select("1", "third")).hasSize(5002);
        compact();
        assertFewRead("1", "second");
        assertThat(select("1", "third")).hasSize(5002);
    }

    /**
     * A search of a partition that a memtable has a deletion of, also the first one.
     */
    @Test
    public void testPartitionDeletedInAMemtable()
    {
        for (String order : new String[]{ "", "\"kind\": 1" })
        {
            execute("TRUNCATE %s");
            for (int id = 0; id < 1000; id++)
                insert(1, String.valueOf(id), "old", 10);
            insert(2, "1", "old", 10);
            flush();
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1");
            assertThat(rowsReadFor(() -> assertThat(selectInOrder("1", "old", order)).isEmpty())).isLessThan(20);
            assertThat(rowsReadFor(() -> assertThat(selectInOrder("1, 2", "old", order)).containsExactly("2:1"))).isLessThan(20);

            insert(1, "7", "old", 30);
            assertThat(selectInOrder("1", "old", order)).containsExactly("1:7");
            flush();
            execute("DELETE FROM %s USING TIMESTAMP 25 WHERE tenant = 1");
            assertThat(selectInOrder("1", "old", order)).containsExactly("1:7");
        }
    }

    /**
     * Which rows a deleted partition had is saved by their numbers in the sstable.
     */
    @Test
    public void testDeletedPartitionAfterRestart() throws Exception
    {
        for (int id = 0; id < 3000; id++)
        {
            insert(1, String.valueOf(id), "old", 10);
            insert(id + 2, "1", id % 1000 == 0 ? "rare" : "other", 10);
        }
        insert(1, "3000", "kept", 30);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE tenant = 1");
        flush();
        for (int restart = 0; restart < 3; restart++)
        {
            assertFewRead("1", "old");
            assertThat(select("1", "kept")).containsExactly("1:3000");
            assertThat(select("1, 2, 1002, 2002, 5", "rare")).containsExactlyInAnyOrder("2:1", "1002:1", "2002:1");
            ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        }

        insert(1, "7", "old", 40);
        assertThat(select("1", "old")).containsExactly("1:7");
        flush();
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(select("1", "old")).containsExactly("1:7");
        assertThat(select("1", "kept")).containsExactly("1:3000");
    }

    /**
     * What an expired row has replaced stays hidden, and the others of the partition stay.
     */
    @Test
    public void testExpiredRows()
    {
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            execute("TRUNCATE %s");
            insert(1, "1", "old", 10);
            insert(1, "2", "old", 10);
            insert(1, "3", "kept", 10);
            insert(2, "1", "kept", 10);
            flush();
            // a document, a row, and the only row of a partition
            execute("UPDATE %s USING TIMESTAMP 20 AND TTL 5 SET doc = '" + document("short") + "' WHERE tenant = 1 AND id = 1");
            execute("INSERT INTO %s (tenant, id, doc) VALUES (1, 2, '" + document("short") + "') USING TIMESTAMP 20 AND TTL 5");
            execute("INSERT INTO %s (tenant, id, doc) VALUES (3, 1, '" + document("short") + "') USING TIMESTAMP 20 AND TTL 5");
            long written = System.nanoTime();
            if (isFlushed)
                flush();
            for (String order : new String[]{ "", "\"kind\": 1" })
            {
                List<String> found = selectInOrder("1, 2, 3", "short", order);
                if (System.nanoTime() - written < TimeUnit.SECONDS.toNanos(4))
                    assertThat(found).containsExactlyInAnyOrder("1:1", "1:2", "3:1");
            }

            Uninterruptibles.sleepUninterruptibly(6, TimeUnit.SECONDS);
            for (int i = 0; i < 2; i++)
            {
                for (String order : new String[]{ "", "\"kind\": 1" })
                {
                    assertThat(selectInOrder("1, 2, 3", "short", order)).isEmpty();
                    assertThat(selectInOrder("1, 2, 3", "old", order)).isEmpty();
                    assertThat(selectInOrder("1, 2, 3", "kept", order)).containsExactlyInAnyOrder("1:3", "2:1");
                }
                flush();
                compact();
            }
            insert(1, "1", "new", 30);
            assertThat(select("1, 3", "new")).containsExactly("1:1");
        }
    }
}
