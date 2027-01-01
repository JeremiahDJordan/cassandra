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
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.sai.disk.json.DocumentKeys;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.lucene.util.SparseFixedBitSet;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches leave out documents that they know to be replaced. That must hold only as long as the newer document or deletion is there, and
 * only for searches that can find the newer document.
 */
public class ReplacedJsonDocumentsTest extends JsonSAITester
{
    private static final Query BY_PRICE = new Query(null, new SortOrder("price", false), 0);
    private static final Query ALL = new Query(null, null, 0);
    private static final long MAX_ROWS_WITH_UNKNOWN_PATH = SortedSearch.maxRowsWithUnknownPath;

    private String index;

    private enum Newer
    {
        DOCUMENT("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 9}') USING TIMESTAMP 20"),
        EXPIRED_DOCUMENT("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 9}') USING TIMESTAMP 20 AND TTL 1"),
        DELETED_ROW("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'a'"),
        DELETED_DOCUMENT("DELETE doc FROM %s USING TIMESTAMP 20 WHERE id = 'a'"),
        /** With the write time of the document that it deletes. */
        DELETED_AT_THE_SAME_TIME("DELETE doc FROM %s USING TIMESTAMP 10 WHERE id = 'a'");

        private final String statement;

        Newer(String statement)
        {
            this.statement = statement;
        }
    }

    private void createTableWithIndex(String options)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS + options);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
    }

    private List<Row> rows(String statement, int pageSize)
    {
        List<Row> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows(statement, pageSize))
            rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
        return rows;
    }

    private List<Row> select(Query query)
    {
        return rows(query.cql(index), 5000);
    }

    private List<String> ids(Query query)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : select(query))
            ids.add(row.id);
        return ids;
    }

    private void assertSameAsScan(String message, Query query, int pageSize)
    {
        List<Row> all = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT id, doc, note FROM %s", 5000))
            all.add(new Row(row.getString("id"), row.getString("doc"), row.getString("note")));
        List<Row> expected = JsonTableModel.select(all, query);
        JsonTableModel.assertSameRows(message + ", pages of " + pageSize + ", " + query, expected, rows(query.cql(index), pageSize));
    }

    private SSTableReader flushOne()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> before = new HashSet<>(table.getLiveSSTables());
        flush();
        Set<SSTableReader> added = new HashSet<>(table.getLiveSSTables());
        added.removeAll(before);
        assertThat(added).hasSize(1);
        return added.iterator().next();
    }

    private void lose(SSTableReader sstable)
    {
        getCurrentColumnFamilyStore().markObsolete(Collections.singleton(sstable), OperationType.UNKNOWN);
    }

    @After
    public void restoreLimits()
    {
        SortedSearch.maxRowsWithUnknownPath = MAX_ROWS_WITH_UNKNOWN_PATH;
        ConditionChoice.readsWithoutIndex = -1;
    }

    @Test
    public void testSSTableWithTheNewerVersionIsLost()
    {
        for (Newer newer : Newer.values())
        {
            for (boolean isOlderInMemtable : new boolean[]{ false, true })
            {
                String message = newer + (isOlderInMemtable ? ", older one in the memtable" : "");
                createTableWithIndex("");
                String older = "INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 1}') USING TIMESTAMP 10";
                execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"price\": 5}') USING TIMESTAMP 10");
                if (!isOlderInMemtable)
                    execute(older);
                flush();
                execute(newer.statement);
                SSTableReader sstable = flushOne();
                if (isOlderInMemtable)
                    execute(older);
                if (newer == Newer.EXPIRED_DOCUMENT)
                    sleepUninterruptibly(2, TimeUnit.SECONDS);

                for (int i = 0; i < 3; i++)
                {
                    assertThat(ids(BY_PRICE)).as(message).isEqualTo(newer == Newer.DOCUMENT ? Arrays.asList("b", "a") : Arrays.asList("b"));
                    assertThat(ids(new Query("{\"price\": 1}", null, 0))).as(message).isEmpty();
                }
                lose(sstable);
                assertThat(ids(BY_PRICE)).as(message).containsExactly("a", "b");
                assertThat(ids(new Query("{\"price\": 1}", null, 0))).as(message).containsExactly("a");
            }
        }
    }

    @Test
    public void testNewerWritesThatDontReplaceTheDocument()
    {
        createTableWithIndex("");
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 1}') USING TIMESTAMP 10");
        flush();
        execute("UPDATE %s USING TIMESTAMP 20 SET note = 'x' WHERE id = 'a'");
        flush();
        execute("DELETE note FROM %s USING TIMESTAMP 30 WHERE id = 'a'");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 9 WHERE id = 'a'");
        execute("INSERT INTO %s (id, note) VALUES ('a', 'y') USING TIMESTAMP 40");
        for (int i = 0; i < 6; i++)
        {
            assertThat(select(BY_PRICE)).containsExactly(new Row("a", "{\"price\": 1}", "y"));
            assertThat(select(ALL)).containsExactly(new Row("a", "{\"price\": 1}", "y"));
            // entries that are rejected, so that the segments are compared
            execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"price\": " + i + "}')");
            flush();
            execute("DELETE FROM %s WHERE id = 'b'");
            flush();
        }
    }

    /**
     * Neither the index nor a flush or compaction needs the file, only a search does.
     */
    @Test
    public void testFirstSearchOpensTheFile()
    {
        createTableWithIndex("");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = cfs.indexManager.listIndexes().iterator().next().getIndexMetadata().name;
        File file = new File(DatabaseDescriptor.getSavedCachesLocation(), cfs.metadata().id.toHexString() + '-' + index + "-DeadRows.db");
        for (int i = 0; i < 3; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": " + i + "}')");
            flush();
        }
        compact();
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 3}')");
        flush();
        assertThat(file.exists()).isFalse();
        assertThat(ids(BY_PRICE)).containsExactly("a");
        assertThat(file.exists()).isTrue();
        dropIndex("DROP INDEX %s." + index);
        assertThat(file.exists()).isFalse();
    }

    @Test
    public void testKeysWithOneToken() throws Throwable
    {
        ByteBuffer key = ByteBufferUtil.bytes("a");
        ByteBuffer other = Murmur3Partitioner.LongToken.keyForToken((Murmur3Partitioner.LongToken) Murmur3Partitioner.instance.getToken(key));
        for (ByteBuffer replaced : new ByteBuffer[]{ key, other })
        {
            ByteBuffer kept = replaced == key ? other : key;
            for (boolean isFlushed : new boolean[]{ false, true })
            {
                createTable("CREATE TABLE %s (id blob PRIMARY KEY, doc text)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\": 1}') USING TIMESTAMP 10", kept);
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\": 1}') USING TIMESTAMP 10", replaced);
                flush();
                execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\": 0}') USING TIMESTAMP 20", replaced);
                if (isFlushed)
                    flush();
                String sorted = "SELECT id FROM %s WHERE expr(" + index + ", '" + BY_PRICE.expression() + "')";
                for (int i = 0; i < 3; i++)
                {
                    for (int pageSize : new int[]{ 1, 10 })
                        assertRowsNet(executeNetWithPaging(sorted, pageSize), row(replaced), row(kept));
                }
                compact();
                assertRowsNet(executeNetWithPaging(sorted, 1), row(replaced), row(kept));
            }
        }
    }

    /**
     * A compaction drops a deletion, then the older document arrives. It is hidden until the compaction ends, and not after that.
     */
    @Test
    public void testDeletionDroppedBeforeAnOlderDocumentArrives() throws Throwable
    {
        int interval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(-1);
        try
        {
            createTableWithIndex(" WITH gc_grace_seconds = 0");
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'a'");
            execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"price\": 5}') USING TIMESTAMP 10");
            flush();
            sleepUninterruptibly(2, TimeUnit.SECONDS);

            Injections.Barrier barrier = Injections.newBarrier("hold_compaction_result", 2, false)
                                                   .add(InvokePointBuilder.newInvokePoint()
                                                                          .onClass(SSTableRewriter.class)
                                                                          .onMethod("doPrepare")
                                                                          .atInvoke("prepareToCommit"))
                                                   .build();
            Injections.inject(barrier);
            Thread compaction = new Thread(this::compact);
            compaction.start();
            while (barrier.getCount() == 2)
                sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 1}') USING TIMESTAMP 10");
            for (int i = 0; i < 3; i++)
                assertThat(ids(BY_PRICE)).containsExactly("b");
            barrier.countDown();
            compaction.join();
            assertThat(execute("SELECT id FROM %s WHERE id = 'a'").size()).isEqualTo(1);
            assertThat(ids(BY_PRICE)).containsExactly("a", "b");
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
        }
    }

    /**
     * As above, but the result is opened early after a query has found that the deletion hides the document. From then on the table has it. The document can also come before
     * the compaction has written anything.
     */
    @Test
    public void testDeletionDroppedInAResultOpenedEarly() throws Throwable
    {
        int interval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(1);
        try
        {
            for (boolean isBeforeFirstRow : new boolean[]{ false, true })
            {
                for (boolean isFlushed : new boolean[]{ false, true })
                {
                    String message = (isFlushed ? "flushed" : "in the memtable") + (isBeforeFirstRow ? " before the first row" : "");
                    createTableWithIndex(" WITH gc_grace_seconds = 0");
                    execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'a'");
                    List<String> others = new ArrayList<>();
                    // their tokens are greater
                    for (String id : new String[]{ "b5", "b6", "b7", "b8", "b9" })
                    {
                        execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP 10", id, "{\"price\": " + (5 + others.size()) + '}');
                        others.add(id);
                    }
                    flush();
                    sleepUninterruptibly(2, TimeUnit.SECONDS);

                    Injections.Barrier beforeOpening = isBeforeFirstRow
                                                       ? barrier("hold_first_row_" + isFlushed, InvokePointBuilder.newInvokePoint().onClass(CompactionAwareWriter.class).onMethod("append"))
                                                       : barrier("hold_opening_" + isFlushed, "switchWriter", "openFinalEarly");
                    Injections.Barrier afterOpening = barrier("hold_opened_result_" + isBeforeFirstRow + isFlushed, "doPrepare", "prepareToCommit");
                    Injections.inject(beforeOpening, afterOpening);
                    Thread compaction = new Thread(this::compact);
                    compaction.start();
                    awaitCompaction(beforeOpening);
                    execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 1}') USING TIMESTAMP 10");
                    if (isFlushed)
                        flush();
                    for (int i = 0; i < 3; i++)
                        assertThat(ids(BY_PRICE)).as(message).isEqualTo(others);
                    beforeOpening.disable();
                    beforeOpening.countDown();
                    awaitCompaction(afterOpening);
                    assertThat(execute("SELECT id FROM %s WHERE id = 'a'").size()).isEqualTo(1);
                    List<String> all = new ArrayList<>(others);
                    all.add(0, "a");
                    for (int i = 0; i < 3; i++)
                        assertThat(ids(BY_PRICE)).as(message).isEqualTo(all);
                    afterOpening.countDown();
                    compaction.join();
                    assertThat(ids(BY_PRICE)).as(message).isEqualTo(all);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
        }
    }

    private static Injections.Barrier barrier(String name, String method, String invoked)
    {
        return barrier(name, InvokePointBuilder.newInvokePoint().onClass(SSTableRewriter.class).onMethod(method).atInvoke(invoked));
    }

    private static Injections.Barrier barrier(String name, InvokePointBuilder place)
    {
        return Injections.newBarrier(name, 2, false).add(place).build();
    }

    private static void awaitCompaction(Injections.Barrier barrier)
    {
        while (barrier.getCount() == 2)
            sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testRandomWritesAndLostSSTables()
    {
        for (int seed = 0; seed < 12; seed++)
        {
            createTableWithIndex(seed % 2 == 0 ? "" : " WITH gc_grace_seconds = 0");
            SortedSearch.maxRowsWithUnknownPath = seed % 3 == 0 ? Long.MAX_VALUE : 0;
            ConditionChoice.readsWithoutIndex = new long[]{ -1, 0, 3, 40, Long.MAX_VALUE }[seed % 5];
            // the first numbers of a Random are alike for seeds in a row
            Random random = new Random(new SplittableRandom(seed).nextLong());
            RandomJsonTable table = new RandomJsonTable(random, 4 + random.nextInt(12));
            for (int round = 0; round < 15; round++)
            {
                for (int i = random.nextInt(30); i > 0; i--)
                {
                    Write write = table.write();
                    execute(write.cql, write.values);
                }
                int step = random.nextInt(10);
                if (step < 6)
                    flush();
                else if (step == 6)
                    compact();
                for (int i = 0; i < 2; i++)
                {
                    for (int j = 0; j < 6; j++)
                    {
                        assertSameAsScan("seed " + seed + ", round " + round, table.query(), 1 + random.nextInt(20));
                        // the next one knows then what is replaced
                        if (seed % 4 < 2)
                            waitForComparisons();
                    }
                    List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
                    if (i == 0 && !sstables.isEmpty() && random.nextInt(3) == 0)
                        lose(sstables.get(random.nextInt(sstables.size())));
                }
            }
        }
    }

    /**
     * A search that began before a row was rewritten finds the older document only, whatever others learn meanwhile.
     */
    @Test
    public void testRowsRewrittenAtTheirPlaceDuringSearches() throws Exception
    {
        int count = 200;
        createTableWithIndex("");
        for (int i = 0; i < count; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + ", \"n\": 0}");
        assertThat(select(BY_PRICE)).hasSize(count);
        AtomicBoolean isOver = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        boolean[] completed = new boolean[6];
        for (int i = 0; i < completed.length; i++)
        {
            int number = i;
            threads.add(new Thread(() -> {
                Random random = new Random(number);
                while (!isOver.get() && failure.get() == null)
                {
                    if (number < 3)
                    {
                        int row = random.nextInt(count);
                        executeNet("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + row, "{\"price\": " + row + ", \"n\": " + random.nextInt(4) + '}');
                    }
                    else if (number == 3)
                    {
                        // rejects entries
                        select(new Query("{\"n\": " + random.nextInt(4) + '}', new SortOrder("price", false), 0));
                    }
                    else
                    {
                        boolean isDescending = random.nextBoolean();
                        List<String> ids = ids(new Query(null, new SortOrder("price", isDescending), 0));
                        assertThat(ids).hasSize(count);
                        for (int row = 0; row < count; row++)
                            assertThat(ids.get(row)).isEqualTo("k" + (isDescending ? count - 1 - row : row));
                    }
                    completed[number] = true;
                }
            }));
        }
        threads.add(new Thread(() -> {
            for (int n = 0; !isOver.get() && failure.get() == null; n++)
            {
                sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
                if (n % 5 == 4)
                    compact();
                else
                    flush();
            }
        }));
        for (Thread thread : threads)
        {
            thread.setUncaughtExceptionHandler((t, e) -> failure.compareAndSet(null, e));
            thread.start();
        }
        sleepUninterruptibly(10, TimeUnit.SECONDS);
        isOver.set(true);
        for (Thread thread : threads)
            thread.join(TimeUnit.MINUTES.toMillis(1));
        if (failure.get() != null)
            throw new AssertionError(failure.get());
        for (Thread thread : threads)
            assertThat(thread.isAlive()).as(thread.getName()).isFalse();
        assertThat(completed).containsOnly(true);
    }

    /**
     * No query has the time to read all replaced documents, but each one goes on where the last one ended.
     */
    @Test
    public void testQueriesThatTimeOutLeaveWhatTheyLearned()
    {
        checkQueriesThatTimeOut(false);
    }

    /**
     * The finished ones are in an sstable of their own, which is compared with the other one while the queries time out.
     */
    @Test
    public void testSegmentsComparedInTheBackground()
    {
        checkQueriesThatTimeOut(true);
    }

    /**
     * What several sstables replace is one set, but only for the searches that see all of them.
     */
    @Test
    public void testOneOfSeveralNewerSSTablesIsLost()
    {
        createTableWithIndex("");
        int items = 200;
        for (int i = 0; i < items; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
        flush();
        List<SSTableReader> newer = new ArrayList<>();
        for (int part = 0; part < 4; part++)
        {
            for (int i = part; i < items; i += 5)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"done\", \"price\": " + i + '}');
            newer.add(flushOne());
        }
        Query pending = new Query("{\"status\": \"pending\"}", new SortOrder("price", false), 0);
        for (SSTableReader lost : newer)
        {
            // the first ones find the replaced documents, the later ones know them
            for (int i = 0; i < 4; i++)
            {
                assertSameAsScan("before the loss of " + lost.descriptor, pending, 7);
                waitForComparisons();
            }
            lose(lost);
            assertSameAsScan("after the loss of " + lost.descriptor, pending, 7);
        }
        assertThat(ids(pending)).hasSize(items);
    }

    /**
     * The newer document can be at the place of the one that it replaces, and then be the first one that a search with a limit leaves out.
     */
    @Test
    public void testNewerDocumentsAtTheSamePlace()
    {
        int versions = 3;
        // the ones before with one version, so that the search ends after each of the versions of a row
        for (int before = 0; before < versions; before++)
        {
            createTableWithIndex("");
            for (int version = 0; version < versions; version++)
            {
                for (int i = version == 0 ? 0 : before; i < 100; i++)
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + ", \"version\": " + version + '}');
                flush();
            }
            assertSameAsScan(before + " rows before", BY_PRICE, 500);
        }
    }

    /**
     * Also when the segments weren't compared, as after a restart.
     */
    @Test
    public void testReplacedRowsArentRead()
    {
        int items = 3000;
        for (SortOrder order : new SortOrder[]{ null, new SortOrder("price", false), new SortOrder("price", true) })
        {
            createTableWithIndex("");
            for (int i = 0; i < items; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
            flush();
            for (int i = 0; i < items; i++)
            {
                if (i == items / 2)
                    continue;
                if (i % 3 > 0)
                    execute("DELETE FROM %s WHERE id = ?", "k" + i);
                else
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"done\", \"price\": " + i + '}');
            }
            flush();
            long before = rowsRead();
            assertThat(ids(new Query("{\"status\": \"pending\"}", order, 0))).containsExactly("k" + items / 2);
            assertThat(rowsRead() - before).as("in the order " + order).isLessThan(20);
        }
    }

    /**
     * While one newer sstable is compared, the others can be, and the result is used as soon as it is there.
     */
    @Test
    public void testOnePairIsComparedForLong() throws Exception
    {
        createTableWithIndex("");
        int items = 1000;
        for (int i = 0; i <= items; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
        SSTableReader older = flushOne();
        List<SSTableReader> newer = new ArrayList<>();
        for (int part = 0; part < 2; part++)
        {
            for (int i = part; i < items; i += 2)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"done\", \"price\": " + i + '}');
            newer.add(flushOne());
        }
        Query pending = new Query("{\"status\": \"pending\"}", new SortOrder("price", false), 0);
        try (JsonIndexView view = view())
        {
            SSTableSegment segment = segment(view, older);
            SSTableSegment slow = segment(view, newer.get(0));
            SSTableSegment other = segment(view, newer.get(1));
            assertThat(segment.pairWith(slow).startComparison()).isTrue();
            assertThat(ids(pending)).containsExactly("k" + items);
            waitForComparisons();
            // as many as there are rows of both
            assertThat(segment.pairWith(slow).cost()).isEqualTo(1501);
            assertThat(segment.foundReplacedBy(slow)).isNull();
            assertThat(segment.foundReplacedBy(other).cardinality()).isEqualTo(items / 2);

            segment.pairWith(slow).endComparison();
            assertThat(ids(pending)).containsExactly("k" + items);
            waitForComparisons();
            assertThat(segment.foundReplacedBy(slow).cardinality()).isEqualTo(items / 2);
        }
    }

    /**
     * A search doesn't wait for a comparison, which can take longer than the search has.
     */
    @Test
    public void testSearchesBeforeSegmentsAreCompared()
    {
        Query pending = createReplaced(3000);
        try (JsonIndexView view = view())
        {
            try (BusyThreads busy = new BusyThreads())
            {
                for (int i = 0; i < 5; i++)
                    assertThat(ids(pending)).hasSize(20).startsWith("k3000");
                assertThat(replaced(view)).isNull();
            }
            waitForComparisons();
            assertThat(replaced(view).cardinality()).isEqualTo(3000);
            assertThat(ids(pending)).hasSize(20).startsWith("k3000");
        }
    }

    /**
     * An index build can take hours, and until a comparison is done each search looks for the replaced documents again.
     */
    @Test
    public void testSegmentsAreComparedDuringIndexBuilds()
    {
        Query pending = createReplaced(3000);
        CountDownLatch isOver = new CountDownLatch(1);
        for (int i = 0; i < DatabaseDescriptor.getConcurrentIndexBuilders(); i++)
            CompactionManager.instance.submitIndexBuild(new BackgroundIndexBuilder(getCurrentColumnFamilyStore().metadata(), 1, "", progress -> awaitUninterruptibly(isOver), () -> {}));
        try (JsonIndexView view = view())
        {
            assertThat(ids(pending)).hasSize(20);
            waitForComparisons();
            assertThat(replaced(view).cardinality()).isEqualTo(3000);
        }
        finally
        {
            isOver.countDown();
        }
    }

    @Test
    public void testIndexIsDroppedBeforeSegmentsAreCompared()
    {
        Query pending = createReplaced(3000);
        File directory = getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables();
        assertThat(filesOfIndexes(directory)).isNotEmpty();
        try (BusyThreads busy = new BusyThreads())
        {
            assertThat(ids(pending)).hasSize(20);
            assertThat(SharedRows.comparer.getPendingTaskCount()).isPositive();
            dropIndex("DROP INDEX %s." + index);
            waitForAssert(() -> assertThat(filesOfIndexes(directory)).isEmpty());
        }
        waitForComparisons();
    }

    private static List<String> filesOfIndexes(File directory)
    {
        List<String> files = new ArrayList<>();
        for (File file : directory.tryList())
        {
            if (file.name().contains("SAI"))
                files.add(file.name());
        }
        return files;
    }

    @Test
    public void testStoppedComparisonBeginsAgain() throws Throwable
    {
        Query pending = createReplaced(3000);
        Injections.Hold comparison = Injections.newHold("comparison")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegment.class).onMethod("compareWith"))
                                               .build();
        Injections.inject(comparison);
        try (JsonIndexView view = view())
        {
            try
            {
                assertThat(ids(pending)).hasSize(20);
                comparison.awaitHeld();
                CompactionManager.instance.stopCompaction(OperationType.INDEX_BUILD.name());
            }
            finally
            {
                comparison.release();
            }
            waitForComparisons();
            assertThat(replaced(view)).isNull();

            assertThat(ids(pending)).hasSize(20).startsWith("k3000");
            waitForComparisons();
            assertThat(replaced(view).cardinality()).isEqualTo(3000);
        }
    }

    /**
     * @return the rows of the older one of two sstables that the other one is known to replace
     */
    private SparseFixedBitSet replaced(JsonIndexView view)
    {
        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(sstables).hasSize(2);
        sstables.sort(SSTableReader.maxTimestampAscending);
        return segment(view, sstables.get(0)).foundReplacedBy(segment(view, sstables.get(1)));
    }

    private static void waitForComparisons()
    {
        // one that begins in between is counted as active
        Util.spinAssertEquals(0, () -> SharedRows.comparer.getPendingTaskCount() + SharedRows.comparer.getActiveTaskCount(), 60);
    }

    /**
     * Has all threads that compare segments until it is closed.
     */
    private static class BusyThreads implements AutoCloseable
    {
        private final CountDownLatch isOver = new CountDownLatch(1);

        private BusyThreads()
        {
            int threads = SharedRows.comparer.getMaximumPoolSize();
            for (int i = 0; i < threads; i++)
                SharedRows.comparer.execute(() -> awaitUninterruptibly(isOver));
            Util.spinAssertEquals(threads, () -> SharedRows.comparer.getActiveTaskCount(), 10);
        }

        @Override
        public void close()
        {
            isOver.countDown();
        }
    }

    /**
     * To know that one sstable replaces nothing in another saves the look-ups of all later searches.
     */
    @Test
    public void testSSTablesWithDifferentRowsAreCompared()
    {
        createTableWithIndex("");
        List<SSTableReader> sstables = new ArrayList<>();
        for (int part = 0; part < 2; part++)
        {
            for (int i = part; i < 1000; i += 2)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
            sstables.add(flushOne());
        }
        try (JsonIndexView view = view())
        {
            SSTableSegment older = segment(view, sstables.get(0));
            SSTableSegment newer = segment(view, sstables.get(1));
            assertThat(select(new Query(null, new SortOrder("price", false), 20))).hasSize(20);
            assertThat(older.foundReplacedBy(newer)).isNull();
            for (int i = 0; i < 2; i++)
                assertThat(select(BY_PRICE)).hasSize(1000);
            waitForComparisons();
            assertThat(older.foundReplacedBy(newer)).isSameAs(SSTableSegment.NO_ROWS);
        }
    }

    private JsonIndexView view()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        return group.view(DataRange.allData(table.getPartitioner()).keyRange());
    }

    private static SSTableSegment segment(JsonIndexView view, SSTableReader sstable)
    {
        for (JsonIndexView.Segment segment : view.segments())
        {
            if (segment.segment.descriptor.equals(sstable.descriptor))
                return segment.segment;
        }
        throw new AssertionError("No segment of " + sstable);
    }

    /**
     * An sstable can have no document at all.
     */
    @Test
    public void testSSTableWithoutDocuments()
    {
        createTableWithIndex("");
        execute("INSERT INTO %s (id, note) VALUES ('a', 'no document')");
        flush();
        try (JsonIndexView view = view())
        {
            assertThat(view.segments()).hasSize(1);
            assertThat(view.segments().get(0).segment.overlaps(DataRange.allData(getCurrentColumnFamilyStore().getPartitioner()).keyRange())).isFalse();
        }
        assertThat(ids(ALL)).isEmpty();
        execute("INSERT INTO %s (id, doc) VALUES ('b', '{\"price\": 1}')");
        flush();
        assertThat(ids(ALL)).containsExactly("b");
        assertThat(ids(BY_PRICE)).containsExactly("b");
    }

    /**
     * The keys that a filter gives to another search tell how many rows it keeps, so each has to be there and no replaced one.
     */
    @Test
    public void testKeysOfAFilter() throws Exception
    {
        Random random = new Random(5);
        createTableWithIndex("");
        Set<String> expected = new TreeSet<>();
        for (int sstable = 0; sstable < 8; sstable++)
        {
            for (int i = 0; i < 300; i++)
            {
                String id = "k" + random.nextInt(400);
                int status = random.nextInt(4);
                if (status == 0)
                    execute("DELETE FROM %s WHERE id = ?", id);
                else
                    execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, "{\"status\": " + status + '}');
                if (status == 1)
                    expected.add(id);
                else
                    expected.remove(id);
            }
            flush();
            assertThat(filteredKeys("{\"filter\": {\"status\": 1}}")).as("with %d sstables", sstable + 1).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private List<String> filteredKeys(String expression) throws IOException
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        List<String> found = new ArrayList<>();
        try (FilteredKeys keys = ofTable.filteredKeys(ofTable.customExpressionFor(table.metadata(), ByteBufferUtil.bytes(expression)),
                                                      List.of(DataRange.allData(table.getPartitioner()).keyRange()), FBUtilities.nowInSeconds(), steps -> {}))
        {
            for (RowKey key = keys.next(); key != null; key = keys.next())
                found.add(UTF8Type.instance.compose(key.partitionKey.getKey()));
        }
        return found;
    }

    /**
     * The batch has another column of the row, but no document. The index knows the deletion all the same, so the rows aren't read.
     */
    @Test
    public void testRowsDeletedAndWrittenWithoutADocument()
    {
        createTableWithIndex("");
        for (int i = 0; i < 200; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"price\": 1}') USING TIMESTAMP 10", "k" + i);
            if (i > 0)
                execute("BEGIN BATCH " +
                        "DELETE FROM %1$s USING TIMESTAMP 20 WHERE id = ?; " +
                        "INSERT INTO %1$s (id, note) VALUES (?, 'new') USING TIMESTAMP 30; " +
                        "APPLY BATCH", "k" + i, "k" + i);
        }
        long before = rowsRead();
        assertThat(ids(BY_PRICE)).containsExactly("k0");
        assertThat(rowsRead() - before).isLessThan(20);
    }

    /**
     * A write has no lock while its document is read, so others to the same shard of the memtable go on.
     */
    @Test
    public void testWritesDontWaitForADocumentThatIsRead() throws Throwable
    {
        createTableWithIndex("");
        Injections.Hold large = Injections.newHold("large_document")
                                          .add(InvokePointBuilder.newInvokePoint().onClass(DocumentKeys.class).onMethod("read"))
                                          .withLastActionBuilder(action -> action.conditions().when("$1.remaining() > 1000"))
                                          .build();
        Injections.inject(large);
        String document = "{\"price\": 1, \"text\": \"" + "x".repeat(1000) + "\"}";
        Thread writer = new Thread(() -> execute("INSERT INTO %s (id, doc) VALUES ('a', ?) USING TIMESTAMP 20", document));
        writer.start();
        try
        {
            large.awaitHeld();
            CompletableFuture.runAsync(() -> execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"price\": 2}') USING TIMESTAMP 10")).get(10, TimeUnit.SECONDS);
        }
        finally
        {
            large.release();
            writer.join();
        }
        assertThat(filteredKeys("{\"filter\": {\"price\": 1}}")).containsExactly("a");
        assertThat(filteredKeys("{\"filter\": {\"price\": 2}}")).isEmpty();
    }

    /**
     * The first page after a restart reads as few rows as the last one before.
     */
    @Test
    public void testReplacedDocumentsAreKnownAfterRestart() throws Exception
    {
        int items = 3000;
        Query pending = createReplaced(items);
        List<String> first = ids(pending);
        assertThat(first).hasSize(20).startsWith("k" + items);
        // it isn't known yet that they were replaced
        long before = rowsRead();
        for (int i = 0; i < 3; i++)
        {
            assertThat(ids(pending)).isEqualTo(first);
            assertThat(rowsRead() - before).isLessThan(100);
            waitForComparisons();
            openIndexAgain();
            before = rowsRead();
        }

        // the outputs of a compaction are other sstables
        compact();
        assertThat(ids(pending)).isEqualTo(first);
        openIndexAgain();
        assertThat(ids(pending)).isEqualTo(first);
    }

    /**
     * @return a query for the 20 documents that aren't replaced, which come after the others
     */
    private Query createReplaced(int items)
    {
        createTableWithIndex("");
        for (int i = 0; i < items + 20; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
        flush();
        for (int i = 0; i < items; i++)
        {
            if (i % 3 > 0)
                execute("DELETE FROM %s WHERE id = ?", "k" + i);
            else
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"done\", \"price\": " + i + '}');
        }
        flush();
        return new Query("{\"status\": \"pending\"}", new SortOrder("price", false), 20);
    }

    /**
     * One of them reads which rows are replaced, and the other one waits for that.
     */
    @Test
    public void testSearchesAtTheSameTimeAfterRestart() throws Throwable
    {
        Query pending = createReplaced(3000);
        List<String> expected = ids(pending);
        waitForComparisons();
        openIndexAgain();
        Injections.Hold reading = Injections.newHold("read_replaced_rows")
                                            .add(InvokePointBuilder.newInvokePoint().onClass(SavedDeadRows.class).onMethod("readPlaces"))
                                            .build();
        Injections.inject(reading);
        long before = rowsRead();
        CompletableFuture<List<String>> first = CompletableFuture.supplyAsync(() -> ids(pending));
        CompletableFuture<List<String>> second;
        try
        {
            reading.awaitHeld();
            second = CompletableFuture.supplyAsync(() -> ids(pending));
            // long enough to read the rows if it doesn't wait
            sleepUninterruptibly(1, TimeUnit.SECONDS);
            assertThat(second.isDone()).isFalse();
        }
        finally
        {
            reading.release();
        }
        assertThat(first.get(10, TimeUnit.SECONDS)).isEqualTo(expected);
        assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo(expected);
        assertThat(rowsRead() - before).isLessThan(200);
    }

    /**
     * As at a restart, with what is on disk only.
     */
    private void openIndexAgain() throws Exception
    {
        openAgain(getCurrentColumnFamilyStore(), index);
    }

    /**
     * As after a restart of the node.
     */
    static void openAgain(ColumnFamilyStore table, String index) throws Exception
    {
        Index before = table.indexManager.getIndexByName(index);
        table.indexManager.unloadAllIndexes();
        before.unregister(table.indexManager);
        Index after = new JsonIndex(table, before.getIndexMetadata());
        after.register(table.indexManager);
        table.indexManager.buildIndex(after).get();
    }

    private long rowsRead()
    {
        return getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount();
    }

    private void checkQueriesThatTimeOut(boolean isFlushed)
    {
        long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        int items = 30_000;
        createTableWithIndex("");
        for (int i = 0; i < items + 20; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"pending\", \"price\": " + i + '}');
        flush();
        for (int i = 0; i < items; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"status\": \"done\", \"price\": " + i + '}');
        if (isFlushed)
            flush();
        int timeouts = 0;
        List<String> page = null;
        long end = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
        // the limit of the steps, which follows the timeout, would end the queries before it
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, Long.MAX_VALUE))
        {
            DatabaseDescriptor.setRangeRpcTimeout(50);
            while (page == null && System.nanoTime() < end)
            {
                try
                {
                    page = ids(new Query("{\"status\": \"pending\"}", new SortOrder("price", false), 20));
                }
                catch (ReadTimeoutException e)
                {
                    timeouts++;
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setRangeRpcTimeout(timeout);
        }
        // those that an sstable replaces are known without reading them
        if (!isFlushed)
            assertThat(timeouts).isGreaterThan(0);
        assertThat(page).as("the page after " + timeouts + " timeouts").hasSize(20).startsWith("k" + items).endsWith("k" + (items + 19));
    }

    /**
     * Two different documents with the same key and write time in two sstables. Filter, sort and words find only the one that SELECT chooses.
     */
    @Test
    public void testTwoDocumentsWithTheSameKeyAndWriteTime() throws Exception
    {
        String first = "{\"tag\": \"alpha\", \"price\": 10, \"title\": \"red apple\"}";
        String second = "{\"tag\": \"beta\", \"price\": 20, \"title\": \"blue berry\"}";
        for (boolean hasClustering : new boolean[]{ false, true })
        {
            for (boolean isFirstFirst : new boolean[]{ true, false })
            {
                String where = (hasClustering ? "with clustering" : "without clustering") + ", " + (isFirstFirst ? "first then second" : "second then first");
                if (hasClustering)
                    createTable("CREATE TABLE %s (id text, c int, doc text, PRIMARY KEY (id, c))");
                else
                    createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() +
                                    "' WITH OPTIONS = {'text_paths': 'title'}");

                String insert = hasClustering
                                ? "INSERT INTO %s (id, c, doc) VALUES (?, ?, ?) USING TIMESTAMP 100"
                                : "INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP 100";
                if (hasClustering)
                {
                    execute(insert, "a", 0, "{\"tag\": \"before\", \"price\": 5, \"title\": \"green plum\"}");
                    execute(insert, "a", 2, "{\"tag\": \"middle\", \"price\": 15, \"title\": \"red blue\"}");
                    execute(insert, "b", 1, "{\"tag\": \"after\", \"price\": 25, \"title\": \"yellow pear\"}");
                    execute(insert, "a", 1, isFirstFirst ? first : second);
                }
                else
                {
                    execute(insert, "before", "{\"tag\": \"before\", \"price\": 5, \"title\": \"green plum\"}");
                    execute(insert, "middle", "{\"tag\": \"middle\", \"price\": 15, \"title\": \"red blue\"}");
                    execute(insert, "a", isFirstFirst ? first : second);
                }
                flush();

                if (hasClustering)
                    execute(insert, "a", 1, isFirstFirst ? second : first);
                else
                    execute(insert, "a", isFirstFirst ? second : first);
                flush();
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);

                String selectRow = hasClustering ? "SELECT doc FROM %s WHERE id = 'a' AND c = 1" : "SELECT doc FROM %s WHERE id = 'a'";
                String winner = executeNet(selectRow).one().getString("doc");
                assertThat(winner).as(where).isIn(first, second);
                boolean isFirstWinner = winner.equals(first);

                assertSameTimeWinner(where + ", before compaction", hasClustering, winner, isFirstWinner);
                openIndexAgain();
                assertSameTimeWinner(where + ", before compaction after restart", hasClustering, winner, isFirstWinner);

                compact();
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
                assertThat(executeNet(selectRow).one().getString("doc")).as(where + ", after compaction").isEqualTo(winner);
                assertSameTimeWinner(where + ", after compaction", hasClustering, winner, isFirstWinner);

                openIndexAgain();
                assertSameTimeWinner(where + ", after compaction and restart", hasClustering, winner, isFirstWinner);
            }
        }
    }

    private void assertSameTimeWinner(String where, boolean hasClustering, String winner, boolean isFirstWinner)
    {
        String target = hasClustering ? "a/1" : "a";
        String before = hasClustering ? "a/0" : "before";
        String middle = hasClustering ? "a/2" : "middle";
        String winningTag = isFirstWinner ? "alpha" : "beta";
        String losingTag = isFirstWinner ? "beta" : "alpha";
        int winningPrice = isFirstWinner ? 10 : 20;
        int losingPrice = isFirstWinner ? 20 : 10;
        String winningWord = isFirstWinner ? "apple" : "berry";
        String losingWord = isFirstWinner ? "berry" : "apple";
        String winningColor = isFirstWinner ? "red" : "blue";
        String losingColor = isFirstWinner ? "blue" : "red";

        assertThat(sameTimeKeys(hasClustering, "{\"filter\": {\"tag\": \"" + winningTag + "\"}}")).as(where + ", winning tag").containsExactly(target);
        assertThat(sameTimeKeys(hasClustering, "{\"filter\": {\"tag\": \"" + losingTag + "\"}}")).as(where + ", losing tag").isEmpty();
        assertThat(sameTimeKeys(hasClustering, "{\"filter\": {\"price\": " + winningPrice + "}}")).as(where + ", winning price").containsExactly(target);
        assertThat(sameTimeKeys(hasClustering, "{\"filter\": {\"price\": " + losingPrice + "}}")).as(where + ", losing price").isEmpty();

        List<String> expectedOrder = new ArrayList<>();
        expectedOrder.add(before);
        if (isFirstWinner)
        {
            expectedOrder.add(target);
            expectedOrder.add(middle);
        }
        else
        {
            expectedOrder.add(middle);
            expectedOrder.add(target);
        }
        if (hasClustering)
            expectedOrder.add("b/1");
        assertThat(sameTimeKeys(hasClustering, "{\"sort\": {\"price\": 1}}")).as(where + ", sort asc").isEqualTo(expectedOrder);
        List<String> reversed = new ArrayList<>(expectedOrder);
        Collections.reverse(reversed);
        assertThat(sameTimeKeys(hasClustering, "{\"sort\": {\"price\": -1}}")).as(where + ", sort desc").isEqualTo(reversed);
        assertThat(sameTimeDocs(hasClustering, "{\"filter\": {\"tag\": \"" + winningTag + "\"}, \"sort\": {\"price\": 1}}")).as(where + ", winner doc").containsExactly(winner);

        assertThat(sameTimeKeys(hasClustering, "{\"query\":{\"match\":{\"title\":\"" + winningWord + "\"}}}")).as(where + ", winning word").containsExactly(target);
        assertThat(sameTimeKeys(hasClustering, "{\"query\":{\"match\":{\"title\":\"" + losingWord + "\"}}}")).as(where + ", losing word").isEmpty();
        assertThat(sameTimeKeys(hasClustering, "{\"query\":{\"match\":{\"title\":\"" + winningColor + "\"}}}")).as(where + ", winning color").containsExactlyInAnyOrder(target, middle);
        assertThat(sameTimeKeys(hasClustering, "{\"query\":{\"match\":{\"title\":\"" + losingColor + "\"}}}")).as(where + ", losing color").containsExactly(middle);
    }

    private List<String> sameTimeKeys(boolean hasClustering, String expression)
    {
        String columns = hasClustering ? "id, c" : "id";
        String partitions = hasClustering ? "id IN ('a', 'b') AND " : "";
        List<String> found = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNet("SELECT " + columns + " FROM %s WHERE " + partitions + "expr(" + index + ", '" + expression + "') LIMIT 10"))
            found.add(hasClustering ? row.getString("id") + '/' + row.getInt("c") : row.getString("id"));
        return found;
    }

    private List<String> sameTimeDocs(boolean hasClustering, String expression)
    {
        String partitions = hasClustering ? "id IN ('a', 'b') AND " : "";
        List<String> found = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNet("SELECT doc FROM %s WHERE " + partitions + "expr(" + index + ", '" + expression + "') LIMIT 10"))
            found.add(row.getString("doc"));
        return found;
    }

    /**
     * A snapshot taken after a search's fragment can contain a newer sstable that isn't in that fragment; its rows must not hide anything in the search.
     */
    @Test
    public void testNewerSnapshotDoesNotHideRowsOfOlderFragment() throws Throwable
    {
        createTableWithIndex("");
        int items = 20;
        List<String> expected = new ArrayList<>(items);
        for (int i = 0; i < items; i++)
        {
            expected.add("k" + i);
            execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP 20", "k" + i, "{\"status\": \"pending\", \"old\": 2}");
        }
        flushOne();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        File directory = table.getDirectories().getDirectoryForNewSSTables();
        Map<File, byte[]> newerFiles = new HashMap<>();
        for (File file : directory.tryList(File::isFile))
            newerFiles.put(file, Files.readAllBytes(file.toPath()));
        table.truncateBlocking();
        LifecycleTransaction.waitForDeletions();

        for (int i = 0; i < items; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP 10", "k" + i, "{\"status\": \"pending\", \"old\": 1}");
        flushOne();
        for (int i = 0; i < items; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?) USING TIMESTAMP 10", "other" + i, "{\"status\": \"other\"}");
        flushOne();
        assertThat(table.getLiveSSTables()).hasSize(2);

        Injections.Hold hold = Injections.newHold("newer_snapshot_hold")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(SSTableSegments.class).onMethod("takeSnapshot"))
                                         .withLastActionBuilder(action -> action.conditions().when("Thread.currentThread().getName().equals(\"older-fragment-search\")"))
                                         .build();
        Injections.inject(hold);
        AtomicReference<List<String>> found = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread search = new Thread(() -> {
            try
            {
                found.set(filteredKeys("{\"filter\": {\"status\": \"pending\"}}"));
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "older-fragment-search");
        search.start();
        try
        {
            hold.awaitHeld();
            for (Map.Entry<File, byte[]> entry : newerFiles.entrySet())
                Files.write(entry.getKey().toPath(), entry.getValue());
            ColumnFamilyStore.loadNewSSTables(KEYSPACE, currentTable());
            assertThat(table.getLiveSSTables()).hasSize(3);
            assertThat(filteredKeys("{\"filter\": {\"old\": 1}}")).isEmpty();
        }
        finally
        {
            hold.release();
            search.join(TimeUnit.SECONDS.toMillis(30));
        }
        assertThat(search.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(found.get()).containsExactlyInAnyOrderElementsOf(expected);
    }
}
