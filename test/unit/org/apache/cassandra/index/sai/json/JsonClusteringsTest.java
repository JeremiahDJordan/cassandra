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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.codahale.metrics.Counter;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.junit.Test;

import com.datastax.driver.core.exceptions.DriverException;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.json.RandomTenantTable.Docs;
import org.apache.cassandra.index.json.query.SearchParser;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.disk.json.MemorySegment;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A JSON index of a table with clustering columns.
 */
public class JsonClusteringsTest extends JsonClusteringsTester
{
    @Test
    public void testFewMatchesInClusteringOrder()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        int size = 16000;
        List<Integer> rare = new ArrayList<>();
        for (int c = 0; c < size; c++)
        {
            boolean match = c % 997 == 0;
            if (match)
                rare.add(c);
            String body = match ? "{\"title\":\"common rare\", \"price\":1}" : "{\"title\":\"common\", \"price\":0}";
            execute("INSERT INTO %s (k, c, body) VALUES (0, ?, ?)", c, body);
        }
        flush();
        // Well below one filter test per row, including the reads of the page.
        try (WithProperties limit = withStepLimit(150_000))
        {
            for (int direction : new int[]{ 1, -1 })
            {
                for (String filter : List.of("\"price\": 1", "\"price\": {\"$gt\": 0}", "\"title\": {\"$match\": \"rare\"}", "\"title\": {\"$match\": \"common\"}"))
                {
                    boolean all = filter.contains("common");
                    List<Integer> expected = new ArrayList<>(rare);
                    if (all)
                    {
                        expected.clear();
                        for (int i = 0; i < 20; i++)
                            expected.add(direction > 0 ? i : size - 1 - i);
                    }
                    else if (direction < 0)
                        Collections.reverse(expected);
                    String expr = "{\"filter\": {" + filter + "}, \"sort\": {\"$key.c\": " + direction + "}}";
                    String query = "SELECT c FROM %s WHERE k = 0 AND expr(" + index + ", '" + expr + "') LIMIT 20";
                    for (int page : new int[]{ 1, 10 })
                    {
                        List<Integer> found = new ArrayList<>();
                        for (UntypedResultSet.Row row : searchRows(query, page))
                            found.add(row.getInt("c"));
                        assertThat(found).as(query).isEqualTo(expected);
                    }
                }
            }
        }
    }

    @Test
    public void testSortByClusteringThenPartition()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        disableCompaction();
        createTenantsIndex();
        for (int k : new int[]{ -1, 2 })
        {
            for (int i = -30; i <= 30; i++)
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", k, i, "{\"price\": 1}");
            if (k == -1)
                flush();
        }
        String byKey = "{\"sort\": {\"$key.c\": 1, \"$key.k\": -1}}";
        String query = "SELECT k, c FROM %s WHERE expr(" + index + ", '" + byKey + "')";
        assertRefused(query, "sort.$key.c");
        assertThatThrownBy(() -> executeSearch(query)).hasMessageContaining("needs named partitions");
        for (int i = 0; i < 2; i++)
        {
            for (boolean descending : new boolean[]{ false, true })
            {
                String order = descending ? query.replace("\"$key.c\": 1", "\"$key.c\": -1") : query;
                List<String> expected = new ArrayList<>();
                List<String> found = new ArrayList<>();
                for (int c = -30; c <= 30; c++)
                    for (int k : new int[]{ 2, -1 })
                        expected.add(k + "/" + (descending ? -c : c));
                for (UntypedResultSet.Row row : searchRows(order + " AND k IN (-1, 2)", 3))
                    found.add(row.getInt("k") + "/" + row.getInt("c"));
                assertThat(found).isEqualTo(expected);
            }
            if (i == 0)
            {
                flush();
                compact();
            }
        }
    }

    @Test
    public void testRandomRowsOfTenants()
    {
        checkRandomRowsOfTenants();
    }

    @Test
    public void testRandomRowsWithOtherClusterings()
    {
        checkRandomRowsWithOtherClusterings();
    }

    /**
     * The SSTables come with the files of the index or without them, as {@code nodetool refresh} takes them.
     */
    @Test
    public void testRefreshedSSTables() throws Exception
    {
        for (boolean hasIndex : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s " + Docs.TEXTS.columns());
            disableCompaction();
            if (hasIndex)
                createTenantsIndex();
            Random random = new Random(20);
            RandomTenantTable table = new RandomTenantTable(random);
            for (int i = 0; i < 300; i++)
            {
                execute(table.write());
                if (i % 100 == 99)
                    flush();
            }
            ColumnFamilyStore store = getCurrentColumnFamilyStore();
            File directory = store.getDirectories().getDirectoryForNewSSTables();
            Map<File, byte[]> files = new HashMap<>();
            for (File file : directory.tryList(File::isFile))
                files.put(file, Files.readAllBytes(file.toPath()));
            store.truncateBlocking();
            LifecycleTransaction.waitForDeletions();
            if (!hasIndex)
                createTenantsIndex();
            assertThat(execute("SELECT * FROM %s")).isEmpty();

            for (Map.Entry<File, byte[]> file : files.entrySet())
                Files.write(file.getKey().toPath(), file.getValue());
            ColumnFamilyStore.loadNewSSTables(KEYSPACE, currentTable());
            assertThat(store.getLiveSSTables()).hasSize(3);
            checkQueries(hasIndex ? "with the index" : "without the index", table, Docs.TEXTS, random);
        }
    }

    @Test
    public void testEmptyFieldInClusteringRejected()
    {
        createTable("CREATE TABLE %s (k int, c frozen<tuple<int, int>>, body text, PRIMARY KEY (k, c)) WITH memtable = 'skiplist'");
        createTenantsIndex();
        String error = String.format(StorageAttachedIndex.EMPTY_CLUSTERING_FIELD_ERROR, index);

        assertInvalidMessage(error, "INSERT INTO %s (k, c, body) VALUES (0, (blobAsInt(0x), 1), '{\"price\": 1}')");
        assertInvalidMessage(error, "DELETE FROM %s WHERE k = 0 AND c = (blobAsInt(0x), 1)");
        String ofBounds = String.format(AbstractJsonIndex.EMPTY_FIELD_IN_BOUND_ERROR, index);
        assertInvalidMessage(ofBounds, "DELETE FROM %s WHERE k = 0 AND c >= (null, 1) AND c < (blobAsInt(0x), 1)");
        assertInvalidMessage(ofBounds, "DELETE FROM %s WHERE k = 0 AND c > (blobAsInt(0x), 1)");

        execute("INSERT INTO %s (k, c, body) VALUES (0, (null, 1), '{\"price\": 1}')");
        assertRows(execute("SELECT c FROM %s WHERE k = 0 AND expr(" + index + ", '" + PRICE_1 + "')"), row(tuple(null, 1)));
    }

    /**
     * A write from another replica isn't checked. The flush has said that the row can't be in a segment, so nothing is built for the searches.
     */
    @Test
    public void testNoBuildsOfAnSSTableWithAnEmptyField() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c frozen<tuple<int, int>>, body text, PRIMARY KEY (k, c)) WITH memtable = 'skiplist'");
        disableCompaction();
        createTenantsIndex();
        ByteBuffer clustering = TupleType.buildValue(new ByteBuffer[]{ ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.bytes(1) });
        new RowUpdateBuilder(currentTableMetadata(), 1, 0).clustering(clustering).add("body", "{\"price\": 1}").build().applyUnsafe();
        Injections.Counter scans = Injections.newCounter("scans_for_an_empty_field")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexBuilder.class).onMethod("scanPartitions"))
                                             .build();
        Injections.inject(scans);
        flush();
        for (int i = 0; i < 3; i++)
        {
            assertThatThrownBy(() -> executeNet("SELECT c FROM %s WHERE k = 0 AND expr(" + index + ", '" + PRICE_1 + "')")).isInstanceOf(DriverException.class);
            waitForAssert(() -> assertThat(CompactionManager.instance.getPendingTasks() + CompactionManager.instance.active.getTableOperations().size()).isZero());
        }
        assertThat(scans.get()).isZero();
        assertThat(execute("SELECT c FROM %s")).hasSize(1);
    }

    /**
     * Both bounds have the same byte-comparable form. A write from another replica or the commit log isn't checked, and the flush goes on without a segment.
     */
    @Test
    public void testRangeWithAnEmptyFieldInABound() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            for (boolean isReplayed : new boolean[]{ false, true })
            {
                String as = memtable + ", replayed " + isReplayed;
                createTable("CREATE TABLE %s (k int, c frozen<tuple<int, int>>, body text, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + '\'');
                disableCompaction();
                createTenantsIndex();
                execute("INSERT INTO %s (k, c, body) VALUES (1, (1, 1), '{\"price\": 1}')");
                ByteBuffer withNull = TupleType.buildValue(new ByteBuffer[]{ null, ByteBufferUtil.bytes(1) });
                ByteBuffer withEmpty = TupleType.buildValue(new ByteBuffer[]{ ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.bytes(1) });
                Slice range = Slice.make(ClusteringBound.inclusiveStartOf(Clustering.make(withNull)), ClusteringBound.exclusiveEndOf(Clustering.make(withEmpty)));
                new RowUpdateBuilder(currentTableMetadata(), 1, 1).addRangeTombstone(new RangeTombstone(range, DeletionTime.build(1, 1))).build().apply();
                if (isReplayed)
                    CommitLog.instance.resetUnsafe(false);
                flush();
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).as(as).isNotEmpty();
                assertThat(getCurrentColumnFamilyStore().getCurrentMemtable().isClean()).as(as).isTrue();
                assertThat(execute("SELECT c FROM %s")).as(as).hasSize(1);
            }
        }
    }

    /**
     * The rows of the partition are linked, also those that were written before and after one that the index couldn't take.
     */
    @Test
    public void testFailedRowOfAPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c)) WITH memtable = 'skiplist'");
        disableCompaction();
        createTenantsIndex();
        Injections.inject(Injections.newCustom("fail_row")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(MemorySegment.class).onMethod("add", "byte[]", "int", "int"))
                                    .add(ActionBuilder.newActionBuilder().conditions()
                                                      .when(Expression.expr(FailedDocumentsTest.class.getName()).method("isLastStep").args())
                                                      .actions().doThrow(IllegalStateException.class, Expression.quote("no space")))
                                    .build(),
                          Injections.newCustom("hold_flush_of_row")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(ColumnFamilyStore.class).onMethod("signalFlushRequired"))
                                    .add(ActionBuilder.newActionBuilder().actions().doReturn("null"))
                                    .build());
        try
        {
            for (int c = 0; c < 9; c++)
            {
                String write = "INSERT INTO %s (k, c, body) VALUES (0, " + c + ", '{\"price\": 1}')";
                FailedDocumentsTest.stepsLeft = c % 3 == 1 ? 2 : -1;
                if (c % 3 == 1)
                    assertThatThrownBy(() -> execute(write)).hasStackTraceContaining("no space");
                else
                    execute(write);
            }
        }
        finally
        {
            FailedDocumentsTest.stepsLeft = -1;
            Injections.deleteAll();
        }
        String query = "SELECT c FROM %s WHERE k = 0 AND expr(" + index + ", '{\"filter\": {\"price\": 1}, \"sort\": {\"price\": 1}}')";
        assertRows(execute(query), row(0), row(2), row(3), row(5), row(6), row(8));
        flush();
        assertThat(execute(query)).hasSize(9);
        execute("DELETE FROM %s WHERE k = 0");
        assertThat(execute(query)).isEmpty();
    }

    @Test
    public void testFieldAddedToATypeInTheClustering()
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int, c frozen<" + type + ">, body text, PRIMARY KEY (k, c))");
        createTenantsIndex();
        String alter = "ALTER TYPE " + KEYSPACE + '.' + type + " ADD d int";
        assertInvalidMessage("is being used in the keys of the following indexes: " + index, alter);
        dropIndex("DROP INDEX %s." + index);
        execute(alter);
    }

    /**
     * One partition has nearly all rows. The other one is deleted as a whole now and then.
     */
    @Test
    public void testIndexThatIsCreatedDuringWrites() throws Exception
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        int rows = 12_000;
        // by row, those of the small partition at the end; -1 for a row that isn't there
        int[] prices = new int[rows + 100];
        for (int row = 0; row < prices.length; row++)
        {
            prices[row] = row % 97;
            execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", row / rows, row % rows, "{\"price\": " + prices[row] + '}');
            if (row % 4000 == 3999)
                flush();
        }
        for (int round = 0; round < 3; round++)
        {
            Random random = new Random(round);
            AtomicBoolean isCreated = new AtomicBoolean();
            CompletableFuture<Integer> writes = CompletableFuture.supplyAsync(() -> {
                int written = 0;
                for (int left = 500; left > 0; written++)
                {
                    writeOrDelete(prices, rows, random);
                    left -= isCreated.get() ? 1 : 0;
                }
                return written;
            });
            try
            {
                index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
            }
            finally
            {
                isCreated.set(true);
            }
            assertThat(writes.get(5, TimeUnit.MINUTES)).isGreaterThan(500);

            for (int i = 0; i < 2; i++)
            {
                String message = "round " + round + (i == 0 ? "" : ", flushed");
                for (int price = 0; price < 100; price += 9)
                {
                    List<String> expected = new ArrayList<>();
                    for (int row = 0; row < prices.length; row++)
                    {
                        if (prices[row] == price)
                            expected.add(row / rows + "/" + row % rows);
                    }
                    assertThat(rows("{\"filter\": {\"price\": " + price + "}}")).as("%s, price %d", message, price).isEqualTo(expected);
                }
                assertThat(rows(BY_PRICE)).as(message).hasSize((int) Arrays.stream(prices).filter(price -> price >= 0).count()).doesNotHaveDuplicates();
                flush();
            }
            dropIndex("DROP INDEX %s." + index);
        }
    }

    /**
     * A search of the whole table doesn't read the rows of large partitions that were deleted after the last flush.
     */
    @Test
    public void testLargePartitionsDeletedBeforeTheFlush() throws Exception
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        // in two sstables, the second has every third row again
        Map<Integer, Set<Integer>> rows = new TreeMap<>();
        for (int part = 0; part < 2; part++)
        {
            for (int k = 0; k < 12; k++)
            {
                for (int c = 0; c < (k % 4 == 3 ? 10 : 300); c += 1 + 2 * part)
                    writeRow(rows, k, c, 1000 + part);
            }
            flush();
        }
        assertPartitions(rows, true);

        for (int k : new int[]{ 0, 3, 5, 6, 11 })
        {
            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = ?", k);
            rows.remove(k);
        }
        assertPartitions(rows, true);
        // rows that are newer than the deletion, in the memtable
        writeRow(rows, 5, 7, 3000);
        writeRow(rows, 5, 1000, 3000);
        assertPartitions(rows, true);
        // a deletion that is older than the rows of the second sstable
        execute("DELETE FROM %s USING TIMESTAMP 1000 WHERE k = 1");
        rows.get(1).removeIf(c -> c % 3 != 0);
        assertPartitions(rows, true);
        execute("DELETE FROM %s USING TIMESTAMP 3000 WHERE k = 1");
        rows.remove(1);
        assertPartitions(rows, true);

        flush();
        assertPartitions(rows, true);
        // the sstable of the newer rows can't be left out, the others can
        execute("DELETE FROM %s USING TIMESTAMP 2500 WHERE k = 5");
        assertPartitions(rows, true);
        // more than the index keeps
        for (int k = 100; k < 100 + 2 * MemtableDocuments.MAX_DELETED_PARTITIONS; k++)
            execute("DELETE FROM %s USING TIMESTAMP 4000 WHERE k = ?", k);
        execute("DELETE FROM %s USING TIMESTAMP 4000 WHERE k = 2");
        rows.remove(2);
        assertPartitions(rows, false);
        flush();
        compact();
        assertPartitions(rows, true);
        // nothing is left of the sstable
        for (int k : List.copyOf(rows.keySet()))
            execute("DELETE FROM %s USING TIMESTAMP 5000 WHERE k = ?", k);
        rows.clear();
        assertPartitions(rows, true);
        writeRow(rows, 2, 4, 6000);
        assertPartitions(rows, true);
    }

    /**
     * A deletion that a truncation has dropped doesn't hide rows that came later with an older time.
     */
    @Test
    public void testPartitionDeletedBeforeTruncation() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
        for (String partitions : new String[]{ "", "k = 0 AND " })
        {
            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 0");
            // a search has the deletion then, but not the sstables
            Injections.Barrier barrier = Injections.newBarrier("hold_view_after_deletions" + partitions.length(), 2, false)
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class).onMethod("deletedInMemtables").atExit())
                                                   .build();
            Injections.inject(barrier);
            try
            {
                String search = String.format("SELECT c FROM %s.%s WHERE %sexpr(%s, '{\"filter\": {\"price\": 1}}')", KEYSPACE, currentTable(), partitions, index);
                CompletableFuture<Integer> found = CompletableFuture.supplyAsync(() -> executeFormattedQuery(search).size());
                Util.spinAssertEquals(1L, barrier::getCount, 15);
                getCurrentColumnFamilyStore().truncateBlocking();
                for (int c = 0; c < 100; c++)
                    execute("INSERT INTO %s (k, c, body) VALUES (0, ?, '{\"price\": 1}') USING TIMESTAMP 1500", c);
                flush();
                barrier.countDown();
                assertThat(found.get(1, TimeUnit.MINUTES)).as(search).isEqualTo(100);
            }
            finally
            {
                Injections.deleteAll();
            }
        }
    }

    /**
     * A write that deletes a partition and has a new version of one of its rows never hides both versions.
     */
    @Test
    public void testPartitionReplacedDuringSearches() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
        String search = "SELECT c FROM %s WHERE expr(" + index + ", '{\"filter\": {\"price\": 1}}')";
        execute("INSERT INTO %s (k, c, body) VALUES (0, 0, '{\"price\": 1}') USING TIMESTAMP 10");
        for (int c = 1; c < 100; c++)
            execute("INSERT INTO %s (k, c, body) VALUES (0, ?, '{\"price\": 2}') USING TIMESTAMP 10", c);
        flush();

        String batch = String.format("BEGIN BATCH DELETE FROM %1$s USING TIMESTAMP 20 WHERE k = 0; " +
                                     "INSERT INTO %1$s (k, c, body) VALUES (0, 0, '{\"price\": 1}') USING TIMESTAMP 30; APPLY BATCH", KEYSPACE + '.' + currentTable());
        // the index has the deletion then, but not the row
        Injections.Barrier barrier = Injections.newBarrier("hold_row_after_deletion", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.class.getName() + "$Shard").onMethod("add"))
                                               .build();
        Injections.inject(barrier);
        try
        {
            CompletableFuture<Void> write = CompletableFuture.runAsync(() -> executeFormattedQuery(batch));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            assertRows(execute(search), row(0));
            assertRows(execute(search.replace("WHERE ", "WHERE k = 0 AND ")), row(0));
            barrier.countDown();
            write.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertRows(execute(search), row(0));
    }

    private void writeRow(Map<Integer, Set<Integer>> rows, int k, int c, long timestamp)
    {
        execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?) USING TIMESTAMP ?", k, c, "{\"price\": " + c % 10 + ", \"title\": \"red" + (c % 3 == 0 ? " shoe" : "") + "\"}", timestamp);
        rows.computeIfAbsent(k, key -> new TreeSet<>()).add(c);
    }

    private void assertPartitions(Map<Integer, Set<Integer>> rows, boolean readsOnlyThese) throws Exception
    {
        Set<String> all = new HashSet<>();
        rows.forEach((k, of) -> of.forEach(c -> all.add(k + "/" + c)));
        String table = '.' + currentTable() + '.';
        Counter fetched = CassandraMetricsRegistry.Metrics.getCounters((name, counter) -> name.contains(table) && name.contains(".TotalRowsFetched")).values().iterator().next();
        String byWords = "{\"query\":{\"match\":{\"title\":\"red\"}}}";
        for (String expression : new String[]{ byWords, BY_PRICE })
        {
            boolean isRanked = expression.equals(byWords);
            Set<String> found = new HashSet<>();
            for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT k, c FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT " + (isRanked ? 1000 : 100_000), 170))
                assertThat(found.add(row.getInt("k") + "/" + row.getInt("c"))).isTrue();
            assertThat(all).as(expression).containsAll(found);
            assertThat(found).as(expression).hasSize(isRanked ? Math.min(1000, all.size()) : all.size());
        }
        for (String expression : new String[]{ "{\"filter\": {\"price\": {\"$gte\": 0}}}", BY_PRICE })
        {
            long before = fetched.getCount();
            Set<String> found = new HashSet<>();
            for (UntypedResultSet.Row row : execute("SELECT k, c FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100000"))
                assertThat(found.add(row.getInt("k") + "/" + row.getInt("c"))).isTrue();
            assertThat(found).as(expression).isEqualTo(all);
            long read = fetched.getCount() - before;
            // small partitions are read
            if (readsOnlyThese)
                assertThat(read).as(expression).isBetween((long) all.size(), all.size() + 60L);
        }
    }

    private void writeOrDelete(int[] prices, int rows, Random random)
    {
        int kind = random.nextInt(200);
        int row = random.nextInt(prices.length);
        if (kind == 0)
        {
            Arrays.fill(prices, rows, prices.length, -1);
            execute("DELETE FROM %s WHERE k = 1");
        }
        else if (kind < 10)
        {
            int from = row % rows;
            int to = Math.min(rows, from + random.nextInt(50));
            Arrays.fill(prices, from, to, -1);
            execute("DELETE FROM %s WHERE k = 0 AND c >= ? AND c < ?", from, to);
        }
        else if (kind < 40)
        {
            prices[row] = -1;
            execute("DELETE FROM %s WHERE k = ? AND c = ?", row / rows, row % rows);
        }
        else
        {
            prices[row] = random.nextInt(100);
            execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", row / rows, row % rows, "{\"price\": " + prices[row] + '}');
        }
    }

    private List<String> rows(String expression)
    {
        List<String> found = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT k, c FROM %s WHERE k IN (0, 1) AND expr(" + index + ", '" + expression + "')", 1000))
            found.add(row.getInt(0) + "/" + row.getInt(1));
        return found;
    }

    /**
     * A node that reads all rows of the partitions finds the same as in the index, in the same order, whether the filter keeps them or not.
     */
    @Test
    public void testRowsInPlaceOfLists()
    {
        createTable("CREATE TABLE %s " + RandomTenantTable.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 40; i++)
        {
            execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES ('t', ?, ?, 1, ?, ?)", i % 4, "d" + i,
                    "{\"title\": \"shoe" + i % 9 + " x".repeat(i % 7) + "\", \"n\": " + i + '}', "note " + i);
            if (i == 25)
                flush();
        }
        execute("DELETE FROM %s WHERE tenant = 't' AND bucket = 1 AND doc = 'd5'");
        execute("DELETE FROM %s WHERE tenant = 't' AND bucket = 2");
        // the rows with 0 or 1 left when divided by 4 remain, but not d5
        String search = "\"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true}}}";
        Map<String, Integer> rowsOfExpressions = Map.of('{' + search, 19, "{\"filter\": {\"n\": {\"$in\": [0, 1, 2, 3, 5, 33]}}, " + search, 3);
        try
        {
            rowsOfExpressions.forEach((expression, rows) -> {
                String query = select("tenant = 't' AND bucket IN (0, 1, 2, 7)", expression).replace("note", RandomTenantTable.SELECTED) + " LIMIT 50";
                NarrowSearches.reset();
                List<String> ofIndex = notes(query, 4);
                assertThat(ofIndex).as(query).hasSize(rows).doesNotHaveDuplicates().doesNotContain("note 5");
                NarrowSearches.readRows();
                assertThat(notes(query, 4)).as(query).isEqualTo(ofIndex);
                assertThat(notes(query, 100)).as(query).isEqualTo(ofIndex);
            });
        }
        finally
        {
            NarrowSearches.reset();
        }
    }

    /**
     * The table takes 1.1 and 1.10 for the same row, and the index has only one of the two forms.
     */
    @Test
    public void testClusteringsThatAreEqualInDifferentBytes()
    {
        createTenants();
        String insert = "INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES ('t', 0, 'd', ";
        execute(insert + "1.10, '{\"price\": 1}', 'old')");
        for (int i = 0; i < 2; i++)
        {
            execute(insert + "1.1, '{\"price\": 1}', 'new')");
            for (String expression : new String[]{ BY_PRICE, PRICE_1 })
            {
                assertThat(executeNet(select("tenant = 't' AND bucket = 0", expression)).all()).as(expression).hasSize(1).allMatch(row -> row.getString(0).equals("new"));
                BigDecimal chunk = executeNet(select("tenant = 't' AND bucket = 0", expression).replace("note", "chunk")).one().getDecimal(0);
                assertThat(chunk).isEqualByComparingTo("1.1");
            }
            flush();
        }
    }

    private static WithProperties withStepLimit(long steps)
    {
        // each search counts for itself
        return new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, steps).set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
    }

    private List<String> notes(com.datastax.driver.core.ResultSet result)
    {
        return result.all().stream().map(row -> row.getString("note")).collect(Collectors.toList());
    }

    /**
     * To count the rows of the words takes far more than the walk through them. When that gets too much, a search in few rows still finds all words.
     */
    @Test
    public void testManyRowsWithTheSameWords()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, note text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        StringBuilder title = new StringBuilder();
        for (int i = 0; i < 600; i++)
            title.append("zz").append((char) ('a' + i / 26)).append((char) ('a' + i % 26)).append("qq ");
        String insert = "INSERT INTO %s (k, c, body, note) VALUES (0, ?, ?, ?)";
        for (int i = 0; i < 1200; i++)
            execute(insert, i, "{\"tenant\": \"big\", \"title\": \"" + title + "\"}", "big");
        execute(insert, 1200, "{\"tenant\": \"small\", \"title\": \"zzzz\"}", "last word");
        execute(insert, 1201, "{\"tenant\": \"small\", \"title\": \"zzaaqq other\"}", "first word");
        String sort = "{\"match_bool_prefix\":{\"title\":\"zz\"}}";
        String narrow = select("k = 0", "{\"query\":{\"bool\":{\"filter\":{\"term\":{\"tenant\":\"small\"}},\"must\":" + sort + "}}}") + " LIMIT 5";
        // each of these long texts takes 180,000 steps to judge
        String wide = select("k = 0", "{\"query\":" + sort + '}') + " LIMIT 5";
        for (int i = 0; i < 2; i++)
        {
            try (WithProperties limit = withStepLimit(800_000))
            {
                assertThat(notes(executeNet(narrow))).containsExactlyInAnyOrder("last word", "first word");
            }
            // More than a tenth of it for the counts. In memory a search would look at all 720,000 rows of the words, so only the best of them count.
            try (WithProperties limit = withStepLimit(i == 0 ? 8_000_000 : 15_000_000))
            {
                assertThat(notes(executeNet(wide))).hasSize(5);
            }
            flush();
        }
    }

    /**
     * More rows of one partition than count as few, and more words than stand for the start of one.
     */
    @Test
    public void testRowsOfOtherWordsInAPartition()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, note text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 1100; i++)
            execute("INSERT INTO %s (k, c, body, note) VALUES (0, ?, ?, ?)", i, "{\"title\": \"" + (i < 6 ? "zorba" : i < 30 ? "zorb" + (char) ('b' + i - 6) : "other") + "\"}", "n" + i);
        String query = select("k = 0", "{\"query\":{\"match_bool_prefix\":{\"title\":{\"query\":\"zorb\",\"max_expansions\":1}}}}") + " LIMIT 100";
        for (int i = 0; i < 2; i++)
        {
            List<String> found = notes(executeNet(query));
            assertThat(found).hasSize(30).doesNotHaveDuplicates();
            assertThat(found.subList(0, 6)).containsExactlyInAnyOrder("n0", "n1", "n2", "n3", "n4", "n5");
            for (int pageSize : new int[]{ 1, 10 })
                assertThat(notes(executeNetWithPaging(query, pageSize))).isEqualTo(found);
            flush();
        }
    }

    /**
     * Without a sort the rows come in the order of the table, whatever the size of the pages is.
     */
    @Test
    public void testPagesInTheOrderOfTheTable()
    {
        String[] decimals = { "-1", "1.1", "1.10", "1.100", "2", "2.50", "1E+3" };
        String[] varints = { "-70000000000000000000", "-129", "0", "127", "128", "70000000000000000000" };
        createTable("CREATE TABLE %s (k int, v varint, d decimal, body text, note text, PRIMARY KEY (k, v, d)) WITH CLUSTERING ORDER BY (v DESC, d ASC)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 100; i++)
                execute("INSERT INTO %s (k, v, d, body, note) VALUES (" + i % 3 + ", " + varints[i % varints.length] + ", " + (i < 42 ? decimals[i % decimals.length] : i + ".0") + ", ?, ?)",
                        "{\"price\": " + (i / 3 + round) % 3 % 2 + '}', round + "/" + i);
            // the first hits of a partition among them
            execute("DELETE FROM %s WHERE k = 0 AND v = 70000000000000000000 AND d < 60");
            execute("DELETE FROM %s WHERE k = 1 AND v = 128");
            execute("DELETE FROM %s WHERE k = 2 AND v = 127 AND d = 1.1");
            if (round < 2)
                flush();

            List<String> expected = new ArrayList<>();
            for (com.datastax.driver.core.Row row : executeNet("SELECT body, note FROM %s WHERE k IN (0, 1, 2, 3)"))
            {
                if (row.getString(0).equals("{\"price\": 1}"))
                    expected.add(row.getString(1));
            }
            assertThat(expected).hasSizeGreaterThan(15);
            String query = select("k IN (0, 1, 2, 3)", PRICE_1);
            for (int pageSize = 1; pageSize <= 100; pageSize++)
                assertThat(notes(executeNetWithPaging(query, pageSize))).as("pages of %d", pageSize).isEqualTo(expected);
            for (int limit : new int[]{ 1, 2, 10, 1000 })
                assertThat(notes(executeNetWithPaging(query + " LIMIT " + limit, 4))).as("LIMIT %d", limit).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
            for (int pageSize : new int[]{ 1, 4, 1000 })
                assertThat(executeNetWithPaging(query.replace("note", "COUNT(*)"), pageSize).one().getLong(0)).isEqualTo(expected.size());
        }
    }

    /**
     * The decimals 1.1 and 1.10 are equal, but are the keys of two partitions.
     */
    @Test
    public void testPartitionsThatAreEqualInDifferentBytes()
    {
        createTable("CREATE TABLE %s (k decimal, c decimal, body text, note text, PRIMARY KEY (k, c))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
        for (String key : new String[]{ "1.1", "1.10", "2" })
        {
            for (String clustering : new String[]{ "1.10", "3" })
                execute("INSERT INTO %s (k, c, body, note) VALUES (" + key + ", " + clustering + ", '{\"price\": 1}', '" + key + '/' + clustering + "')");
        }
        for (int pageSize : new int[]{ 1, 2, 3, 100 })
            assertThat(notes(executeNetWithPaging(select("k IN (1.10, 1.1, 2)", PRICE_1), pageSize)))
                .containsExactlyInAnyOrder("1.1/1.10", "1.1/3", "1.10/1.10", "1.10/3", "2/1.10", "2/3");
        assertThat(notes(executeNet(select("k = 1.10", PRICE_1)))).containsExactly("1.10/1.10", "1.10/3");
    }

    @Test
    public void testListsWithoutPartitions()
    {
        createTenants();
        execute("INSERT INTO %s (tenant, bucket, doc, chunk, body) VALUES ('t', 0, 'd', 1, '{\"price\": 1}')");
        for (String expression : new String[]{ BY_PRICE, PRICE_1 })
        {
            for (String restriction : new String[]{ "tenant IN () AND bucket = 0", "tenant = 't' AND bucket IN ()", "tenant IN () AND bucket IN (0, 1)", "tenant IN () AND bucket IN ()" })
                assertThat(executeNet(select(restriction, expression)).all()).as("%s, %s", restriction, expression).isEmpty();
        }
    }

    private void assertRefused(String query, String message)
    {
        assertThatThrownBy(() -> executeNet(query)).as(query).isInstanceOf(InvalidQueryException.class).hasMessageContaining(message);
    }

    private void assertClausesRefused(String select, String filtering)
    {
        assertRefused(select + " AND doc = 'd'" + filtering, "a restriction of the clustering columns");
        assertRefused(select + " AND doc = 'd' AND chunk = 1" + filtering, "a restriction of the clustering columns");
        assertRefused(select + " AND doc IN ('d', 'e')" + filtering, "a restriction of the clustering columns");
        assertRefused(select + " AND doc > 'a'" + filtering, "a restriction of the clustering columns");
        assertRefused(select + " AND note = 'x' ALLOW FILTERING", select.contains(" IN ") ? "with IN clause for the PRIMARY KEY" : "can only restrict the full partition key");
        assertRefused(select + " OR doc = 'd' ALLOW FILTERING", "");
        assertRefused(select + " PER PARTITION LIMIT 1", "PER PARTITION LIMIT");
        assertRefused(select.replace("note", "tenant, bucket, doc, COUNT(*)") + " GROUP BY tenant, bucket, doc", "GROUP BY");
        assertRefused(select.replace("note", "DISTINCT tenant, bucket"), "DISTINCT");
    }

    @Test
    public void testOrderByClusterings()
    {
        createTenants();
        for (int bucket = 0; bucket < 2; bucket++)
        {
            for (String doc : new String[]{ "a", "b", "c" })
                execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES ('t', ?, ?, 1, ?, ?)", bucket, doc, doc.equals("b") ? "{\"price\": 2}" : "{\"price\": 1}", doc + bucket);
        }
        String one = select("tenant = 't' AND bucket = 0", PRICE_1);
        String both = select("tenant = 't' AND bucket IN (0, 1)", PRICE_1);
        for (int pageSize : new int[]{ 1, 100 })
        {
            assertThat(notes(executeNetWithPaging(one + " ORDER BY doc LIMIT 5", pageSize))).containsExactly("a0", "c0");
            assertThat(notes(executeNetWithPaging(one + " ORDER BY doc DESC LIMIT 5", pageSize))).containsExactly("c0", "a0");
            assertThat(notes(executeNetWithPaging(both + " ORDER BY doc DESC, bucket LIMIT 5", pageSize))).containsExactly("c0", "c1", "a0", "a1");
        }
        assertRefused(select("tenant = 't' AND bucket = 0", BY_PRICE) + " ORDER BY doc", "two orders");
    }

    @Test
    public void testClausesThatAreRefused()
    {
        createTenants();
        execute("INSERT INTO %s (tenant, bucket, doc, chunk, body) VALUES ('t', 0, 'd', 1, '{\"price\": 1}')");
        String partition = "tenant = 't' AND bucket = 0";
        for (String expression : new String[]{ BY_PRICE, PRICE_1, "{}" })
        {
            assertRefused(select("tenant = 't'", expression) + " ALLOW FILTERING", "can only restrict the full partition key");
            assertRefused(select("bucket = 0", expression) + " ALLOW FILTERING", "can only restrict the full partition key");
            assertClausesRefused(select(partition, expression), "");
            assertClausesRefused(select("tenant = 't' AND bucket IN (0, 1)", expression), "");
            // CQL has its own message for these without it
            assertClausesRefused(selectAll(expression), " ALLOW FILTERING");
            assertClausesRefused(select("token(tenant, bucket) > 0", expression), " ALLOW FILTERING");
        }
        assertRefused(select(partition, "{\"filter\": {\"_id\": \"t\"}}"), "_id");
        assertRefused(selectAll("{\"filter\": {\"_id\": \"t\"}}"), "_id");

        createTable("CREATE TABLE %s (k int, c int, body text, s text static, PRIMARY KEY (k, c))");
        assertRefused("CREATE CUSTOM INDEX ON %s (s) USING '" + indexClass() + '\'', "static column s");
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true))
        {
            String rows = "CREATE CUSTOM INDEX ON %s () USING '" + indexClass() + '\'';
            assertRefused(rows, "without static columns");
            createTable("CREATE TABLE %s (k int PRIMARY KEY, body text)");
            createIndex(rows);
            assertRefused("ALTER TABLE %s ADD s text static", "at least one clustering column");
        }
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c)) WITH COMPACT STORAGE");
        assertRefused("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'', "not supported on compact value column");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text) WITH COMPACT STORAGE");
        assertRefused("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'', "static column body");
    }

    @Test
    public void testStaticColumns()
    {
        String create = "CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}";
        for (boolean build : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, body text, s int static, PRIMARY KEY (k, c))");
            disableCompaction();
            if (!build)
                index = createIndex(create);
            for (int c = 1; c <= 3; c++)
                execute("INSERT INTO %s (k, c, body, s) VALUES (1, ?, ?, 1)", c, "{\"price\": " + c + ", \"items\": [{\"n\": 0}, {\"n\": " + c + "}], \"title\": \"red" + " shoe".repeat(c) + "\"}");
            execute("UPDATE %s SET s = 3 WHERE k = 3");
            if (build)
                flush();
            execute("INSERT INTO %s (k, c, body, s) VALUES (2, 4, '{\"price\": 4, \"items\": [{\"n\": 0}, {\"n\": 4}], \"title\": \"red shoe shoe shoe shoe\"}', 2)");
            execute("INSERT INTO %s (k, c, body, s) VALUES (4, 5, null, 4)");
            if (build)
                index = createIndex(create);
            else
            {
                checkStaticRows();
                flush();
            }
            checkStaticRows();

            execute("UPDATE %s SET s = 11 WHERE k = 1");
            execute("DELETE s FROM %s WHERE k = 2");
            checkStaticRows();
            flush();
            checkStaticRows();
            compact();
            checkStaticRows();

            execute("DELETE FROM %s WHERE k = 1");
            assertRowsNet(executeNet("SELECT k, c, s FROM %s WHERE expr(" + index + ", '{}')"), row(2, 4, null));
            flush();
            assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE expr(" + index + ", '{}')"), row(1L));
        }
    }

    private void checkStaticRows()
    {
        String select = "SELECT k, c, s FROM %s WHERE ";
        Object[][] expected = getRows(execute(select + "body IS NOT NULL ALLOW FILTERING"));
        assertThat(expected).hasNumberOfRows(4);
        String filter = "expr(" + index + ", '{\"filter\": {\"$not\": {\"price\": 0}}}')";
        for (String all : List.of(filter, "expr(" + index + ", '{\"filter\": {\"items.1.n\": {\"$gt\": 0}}}')"))
        {
            assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE " + all), row(4L));
            for (int size : new int[]{ 1, 2, 10 })
                assertRowsNet(executeNetWithPaging(select + all, size), expected);
        }

        // Higher prices have longer titles with a single occurrence of red.
        Arrays.sort(expected, (a, b) -> Integer.compare((int) a[1], (int) b[1]));
        String byWords = "{\"query\":{\"match\":{\"title\":\"red\"}}}";
        for (String order : List.of(BY_PRICE, byWords))
        {
            for (String where : List.of("", "k IN (1, 2, 3, 4) AND "))
            {
                for (int size : new int[]{ 1, 2, 10 })
                    assertRowsNet(executeNetWithPaging(select + where + "expr(" + index + ", '" + order + "') LIMIT 10", size), expected);
            }
        }
        assertRowsNet(executeNetWithPaging(select + "k = 1 AND " + filter, 1), Arrays.copyOf(expected, 3));
        assertRowsNet(executeNet(select + "k = 3 AND " + filter));
    }

    @Test
    public void testAddedStaticColumn()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, PRIMARY KEY (k, c))");
        createTenantsIndex();
        execute("INSERT INTO %s (k, c, body) VALUES (1, 1, '{\"price\": 1}')");
        flush();
        execute("ALTER TABLE %s ADD s int static");
        execute("UPDATE %s SET s = 1 WHERE k = 1");
        String from = " FROM %s WHERE expr(" + index + ", '" + PRICE_1 + "')";
        assertRowsNet(executeNet("SELECT k, c, s" + from), row(1, 1, 1));
        assertRefused("SELECT k, c" + from + " AND s = 1 ALLOW FILTERING", "can only restrict the full partition key");
        assertRefused("SELECT DISTINCT k, s" + from, "DISTINCT");
        assertRefused("SELECT k, s" + from + " PER PARTITION LIMIT 1", "PER PARTITION LIMIT");
        flush();
        execute("ALTER TABLE %s DROP s");
        assertRowsNet(executeNet("SELECT *" + from), row(1, 1, "{\"price\": 1}"));
    }

    @Test
    public void testStaticColumnThatChangesBetweenPages()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, s int static, PRIMARY KEY (k, c))");
        createTenantsIndex();
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, body, s) VALUES (1, ?, ?, 1)", c, "{\"price\": " + c + '}');
        for (String expression : List.of("{}", BY_PRICE))
        {
            execute("UPDATE %s SET s = 1 WHERE k = 1");
            ResultSet rows = executeNetWithPaging("SELECT s FROM %s WHERE expr(" + index + ", '" + expression + "')", 1);
            assertThat(rows.one().getInt("s")).isEqualTo(1);
            execute("UPDATE %s SET s = 2 WHERE k = 1");
            // the driver can have asked for the second page already
            rows.one();
            assertThat(rows.one().getInt("s")).isEqualTo(2);
            assertThat(rows.isExhausted()).isTrue();
        }
    }

    @Test
    public void testStaticColumnBesideVector()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, v vector<float, 2>, s int static, PRIMARY KEY (k, c))");
        createTenantsIndex();
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        for (int k = 1; k <= 3; k++)
            execute("INSERT INTO %s (k, c, body, v, s) VALUES (?, 1, ?, [1.0, " + k + ".0], ?)", k, "{\"price\": " + k % 2 + '}', 10 * k);
        execute("UPDATE %s SET s = 4 WHERE k = 4");
        for (int i = 0; i < 2; i++)
        {
            assertRowsNet(executeNet("SELECT k, s FROM %s WHERE expr(" + index + ", '" + PRICE_1 + "') ORDER BY v ANN OF [1.0, 3.0] LIMIT 5"), row(3, 30), row(1, 10));
            flush();
        }
    }

    @Test
    public void testStaticColumnPageWeight()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, s text static, other set<text> static, PRIMARY KEY (k, c))");
        createTenantsIndex();
        execute("UPDATE %s SET s = ?, other = {'" + "y".repeat(2048) + "'} WHERE k = 1", "x".repeat(2048));
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, body) VALUES (1, ?, '{\"price\": 1}')", c);
        try
        {
            Guardrails.instance.setPageWeightThreshold(null, "1KiB");
            ResultSet result = executeNetWithPaging("SELECT c, s FROM %s WHERE expr(" + index + ", '" + BY_PRICE + "')", 10);
            assertThat(result.getAvailableWithoutFetching()).isEqualTo(1);
            assertThat(result.all()).hasSize(3);
            // the ones that aren't selected don't count
            assertThat(executeNetWithPaging("SELECT c FROM %s WHERE expr(" + index + ", '" + BY_PRICE + "')", 10).getAvailableWithoutFetching()).isEqualTo(3);
        }
        finally
        {
            Guardrails.instance.setPageWeightThreshold(null, null);
        }
    }

    /**
     * Each page goes on inside of the partition and reads about as many rows as it returns, or as many as the index finds.
     */
    @Test
    public void testPagesOfALargePartition()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, note text, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        disableCompaction();
        createTenantsIndex();
        int rows = 12_000;
        for (int c = 0; c < rows; c++)
        {
            execute("INSERT INTO %s (k, c, body, note) VALUES (1, ?, ?, ?)", c, "{\"open\": " + (c % 10 != 0) + ", \"rare\": " + (c % 400 == 7) + '}', "n" + c);
            if (c % 5000 == 4999)
                flush();
        }
        for (int k = 2; k < 40; k++)
            execute("INSERT INTO %s (k, c, body, note) VALUES (?, 0, '{\"open\": true, \"rare\": true}', ?)", k, "k" + k);

        // about 2,000 rows can be read by a page
        try (WithProperties limit = withStepLimit(10_000_000))
        {
            for (String sort : new String[]{ "", ", \"sort\": {\"open\": 1}" })
            {
                assertThat(notesOfPages(selectAll("{\"filter\": {\"open\": true}" + sort + '}'), 1000)).doesNotHaveDuplicates().hasSize(rows - rows / 10 + 38);
                assertThat(notesOfPages(selectAll("{\"filter\": {\"rare\": true}" + sort + '}'), 10)).doesNotHaveDuplicates().hasSize(rows / 400 + 38);
                assertThat(notesOfPages(selectAll("{\"filter\": {\"open\": true, \"rare\": true}" + sort + '}'), 10)).doesNotHaveDuplicates().hasSize(rows / 400 + 38);
            }
        }
    }

    /**
     * The rows that are left come once, whatever is deleted behind and before the place where a page has ended.
     */
    @Test
    public void testDeletionsBetweenPages()
    {
        for (String expression : new String[]{ "{\"filter\": {\"price\": 1}}", "{\"sort\": {\"price\": 1}}" })
        {
            createTenants();
            Set<String> left = new TreeSet<>();
            for (int i = 0; i < 300; i++)
            {
                execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES (?, 0, 'd', ?, '{\"price\": 1}', ?)", "t" + i % 3, new BigDecimal(i), "n" + i);
                if (i == 100 || i == 200)
                    flush();
            }
            String query = selectAll(expression);
            byte[] state = null;
            List<String> found = new ArrayList<>();
            for (int page = 0; page == 0 || state != null; page++)
            {
                com.datastax.driver.core.ResultSet result = executeNet(new SimpleStatement(formatQuery(query)).setFetchSize(7).setPagingStateUnsafe(state));
                for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
                    found.add(result.one().getString("note"));
                state = result.getExecutionInfo().getPagingStateUnsafe();
                if (page < 20)
                {
                    int chunk = 10 * page;
                    execute("DELETE FROM %s WHERE tenant = ? AND bucket = 0 AND doc = 'd' AND chunk >= ? AND chunk < ?", "t" + page % 3, new BigDecimal(chunk), new BigDecimal(chunk + 10));
                    if (page % 6 == 5)
                        flush();
                }
            }
            for (UntypedResultSet.Row row : execute("SELECT note FROM %s"))
                left.add(row.getString("note"));
            assertThat(found).doesNotHaveDuplicates().containsAll(left);
        }
    }

    @Test
    public void testTokenRanges()
    {
        createTenants();
        for (int i = 0; i < 60; i++)
            execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES (?, ?, 'd', ?, '{\"price\": 1}', ?)", "t" + i % 5, i % 4, new BigDecimal(i), "n" + i);
        flush();
        for (int i = 60; i < 80; i++)
            execute("INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES (?, ?, 'd', ?, '{\"price\": 1}', ?)", "t" + i % 5, i % 4, new BigDecimal(i), "n" + i);
        for (String expression : new String[]{ PRICE_1, BY_PRICE })
        {
            List<String> all = notesOfPages(selectAll(expression), 5);
            assertThat(all).doesNotHaveDuplicates().hasSize(80);
            long middle = execute("SELECT token(tenant, bucket) AS t FROM %s WHERE tenant = 't1' AND bucket = 1 LIMIT 1").one().getLong("t");
            List<String> parts = notesOfPages(select("token(tenant, bucket) <= " + middle, expression), 5);
            assertThat(parts).isNotEmpty();
            parts.addAll(notesOfPages(select("token(tenant, bucket) > " + middle, expression), 5));
            assertThat(parts).isEqualTo(all);
        }
    }

    /**
     * The filter leaves so few rows that all words that begin so are looked for in them.
     */
    @Test
    public void testStartsOfWordsInFewRows()
    {
        createTable("CREATE TABLE %s (k int, c int, body text, note text, PRIMARY KEY (k, c))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 1500; i++)
        {
            String word = "zz" + (char) ('a' + i / 26 % 26) + (char) ('a' + i % 26) + (char) ('a' + i / 676);
            execute("INSERT INTO %s (k, c, body, note) VALUES (?, ?, ?, ?)", i % 3, i, "{\"rare\": " + (i % 500 == 499) + ", \"title\": \"" + word + "\"}", "n" + i);
            if (i == 1000)
                flush();
        }
        String query = selectAll("{\"query\":{\"bool\":{\"filter\":{\"term\":{\"rare\":true}},\"must\":{\"match_bool_prefix\":{\"title\":{\"query\":\"zz\",\"max_expansions\":2}}}}}}") + " LIMIT 10";
        assertThat(notesOfPages(query, 2)).containsExactlyInAnyOrder("n499", "n999", "n1499");
    }

    /**
     * A word is as rare as the rows that have it are few, not their partitions, so the scores are those of a table with one row for each partition.
     */
    @Test
    public void testScoresCountRows()
    {
        String options = " (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}";
        List<List<Object>> scores = new ArrayList<>();
        for (String key : new String[]{ "k, c", "(k, c)" })
        {
            createTable("CREATE TABLE %s (k int, c int, body text, note text, PRIMARY KEY (" + key + "))");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s" + options);
            // "often" is in many rows of one partition, and "seldom" in one row of each of the others
            for (int i = 0; i < 60; i++)
                execute("INSERT INTO %s (k, c, body, note) VALUES (?, ?, ?, ?)", i < 50 ? 0 : i, i, "{\"title\": \"" + (i < 50 ? "often" : "seldom") + "\"}", "n" + i);
            flush();
            List<Object> found = new ArrayList<>();
            for (com.datastax.driver.core.Row row : executeNet("SELECT note, score() FROM %s WHERE expr(" + index + ", '{\"query\":{\"match\":{\"title\":\"often seldom\"}}}') LIMIT 60"))
                found.add((Integer.parseInt(row.getString(0).substring(1)) < 50 ? "often " : "seldom ") + row.getFloat(1));
            assertThat(found.subList(0, 10)).allMatch(score -> ((String) score).startsWith("seldom"));
            scores.add(found);
        }
        assertThat(scores.get(0)).isEqualTo(scores.get(1));
    }

    private List<String> notesOfPages(String query, int pageSize)
    {
        List<String> notes = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging(query, pageSize))
            notes.add(row.getString("note"));
        return notes;
    }

    private String selectAll(String expression)
    {
        return "SELECT note FROM %s WHERE expr(" + index + ", '" + expression + "')";
    }

    /**
     * The index has the rows that the same batches leave in a table without it.
     */
    @Test
    public void testDeletionsBesideNewRows() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie", "trie_stage3" })
        {
            String columns = " (k int, c int, body text, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + '\'';
            String withoutIndex = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
            disableCompaction();
            String withIndex = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");

            int partitions = 0;
            for (boolean isFlushed : new boolean[]{ true, false })
            {
                // another partition for each batch
                List<String> batches = new ArrayList<>();
                for (String restriction : new String[]{ "", " AND c >= 1", " AND c > 0 AND c < 3" })
                {
                    for (int[] times : new int[][]{ { 100, 100 }, { 100, 101 }, { 101, 100 }, { 0, 0 }, null })
                    {
                        for (boolean isDeletionFirst : new boolean[]{ true, false })
                        {
                            int k = partitions++;
                            for (int c = 0; c < 4; c++)
                                executeInBoth(withIndex, withoutIndex, "INSERT INTO %1$s (k, c, body) VALUES (" + k + ", " + c + ", '" + document("old", 10 * k + c) + "') USING TIMESTAMP 10");
                            boolean isConditional = times == null;
                            boolean hasTimes = !isConditional && times[0] > 0;
                            String deletion = "DELETE FROM %1$s" + (hasTimes ? " USING TIMESTAMP " + times[0] : "") + " WHERE k = " + k + restriction + "; ";
                            StringBuilder rows = new StringBuilder();
                            for (int c : new int[]{ 2, 5 })
                                rows.append("INSERT INTO %1$s (k, c, body) VALUES (").append(k).append(", ").append(c).append(", '").append(document("new", 10 * k + 4 + c)).append("')")
                                    .append(isConditional && c == 5 ? " IF NOT EXISTS" : "").append(hasTimes ? " USING TIMESTAMP " + times[1] : "").append("; ");
                            batches.add("BEGIN BATCH " + (isDeletionFirst ? deletion + rows : rows + deletion) + "APPLY BATCH");
                        }
                    }
                }
                if (isFlushed)
                    flush();
                for (String batch : batches)
                    executeInBoth(withIndex, withoutIndex, batch);
            }

            assertSameRows(memtable + ", in the memtable", withoutIndex, partitions);
            flush();
            assertSameRows(memtable + ", flushed", withoutIndex, partitions);
            for (int k = 0; k < partitions; k += 3)
                executeInBoth(withIndex, withoutIndex, "INSERT INTO %1$s (k, c, body) VALUES (" + k + ", 2, '" + document("new", 10 * k + 7) + "')");
            assertSameRows(memtable + ", written again", withoutIndex, partitions);
            flush();
            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Set.of(index));
            assertSameRows(memtable + ", built again", withoutIndex, partitions);
            compact();
            assertSameRows(memtable + ", compacted", withoutIndex, partitions);
        }
    }

    private static String document(String word, int price)
    {
        return "{\"title\": \"shoe " + word + "\", \"price\": " + price + '}';
    }

    private void executeInBoth(String withIndex, String withoutIndex, String statement)
    {
        for (String table : new String[]{ withIndex, withoutIndex })
            sessionNet().execute(String.format(statement, table));
    }

    private void assertSameRows(String message, String withoutIndex, int partitions)
    {
        TreeMap<Integer, String> expected = new TreeMap<>();
        for (com.datastax.driver.core.Row row : sessionNet().execute("SELECT k, c, body FROM " + withoutIndex))
        {
            String body = row.getString("body");
            expected.put(Integer.parseInt(body.replaceAll("\\D", "")), row.getInt("k") + "/" + row.getInt("c") + ' ' + body);
        }
        assertThat(expected).as(message).hasSizeGreaterThan(partitions);
        assertThat(rows("{\"sort\": {\"price\": 1}}", null)).as(message).containsExactlyElementsOf(expected.values());
        for (int k = 0; k < partitions; k++)
        {
            assertThat(rows("{\"sort\": {\"price\": -1}}", k)).as(message)
                                                               .containsExactlyElementsOf(expected.subMap(10 * k, true, 10 * k + 10, false).descendingMap().values());
        }
        for (String word : new String[]{ "shoe", "old", "new" })
        {
            List<String> withWord = new ArrayList<>();
            for (String row : expected.values())
            {
                if (row.contains(word))
                    withWord.add(row);
            }
            String filter = "{\"query\": {\"bool\": {\"filter\": {\"match\": {\"title\": \"" + word + "\"}}}}}";
            assertThat(rows(filter, null)).as(message).containsExactlyInAnyOrderElementsOf(withWord);
            assertThat(rows("{\"query\": {\"match\": {\"title\": \"" + word + "\"}}}", null)).as(message).containsExactlyInAnyOrderElementsOf(withWord);
            assertThat(executeNet("SELECT count(*) FROM %s WHERE expr(" + index + ", '" + filter + "')").one().getLong(0)).as(message).isEqualTo(withWord.size());
        }
    }

    private List<String> rows(String expression, @Nullable Integer partition)
    {
        List<String> rows = new ArrayList<>();
        String query = "SELECT k, c, body FROM %s WHERE " + (partition == null ? "" : "k = " + partition + " AND ") + "expr(" + index + ", '" + expression + "') LIMIT 1000";
        for (com.datastax.driver.core.Row row : executeNet(query))
            rows.add(row.getInt("k") + "/" + row.getInt("c") + ' ' + row.getString("body"));
        return rows;
    }

    /**
     * Approximate word counts in a named partition with many replaced and deleted rows: all live rows are found,
     * scores are finite and non-negative, all pages of one search keep the same weights across writes and compaction,
     * and after compaction scores and order match a fresh table with no replacements.
     */
    @Test
    public void testApproximateWordCountsWithReplacedAndDeletedRows() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0))
        {
            createTable("CREATE TABLE %s (tenant text, doc int, body text, PRIMARY KEY (tenant, doc))");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");

            Map<Integer, String> live = new TreeMap<>();
            for (int i = 0; i < 600; i++)
            {
                String title = "common"
                               + (i % 2 == 0 ? " red" : "")
                               + (i % 3 == 0 ? " blue" : "")
                               + (i % 5 == 0 ? " shoe" : i % 5 == 1 ? " shoelace" : "")
                               + (i % 17 == 0 ? " rare" : "")
                               + " pad".repeat(i % 6);
                String json = "{\"title\": \"" + title + "\"}";
                execute("INSERT INTO %s (tenant, doc, body) VALUES ('t', ?, ?)", i, json);
                live.put(i, json);
                if (i == 299)
                    flush();
            }
            flush();

            // Replace 40% of rows across an sstable and the memtable, changing words and lengths
            for (int i = 0; i < 240; i++)
            {
                String title = "common"
                               + (i % 4 == 0 ? " red red" : " green")
                               + (i % 6 == 0 ? " blue" : "")
                               + (i % 7 == 0 ? " shoehorn" : "")
                               + " extra".repeat(1 + i % 5);
                String json = "{\"title\": \"" + title + "\"}";
                execute("INSERT INTO %s (tenant, doc, body) VALUES ('t', ?, ?)", i, json);
                live.put(i, json);
                if (i == 119)
                    flush();
            }
            // Delete 30% of rows across single-row, cell, and range deletions in sstable and memtable
            for (int i = 240; i < 300; i++)
            {
                execute("DELETE FROM %s WHERE tenant = 't' AND doc = ?", i);
                live.remove(i);
            }
            for (int i = 300; i < 340; i++)
            {
                execute("DELETE body FROM %s WHERE tenant = 't' AND doc = ?", i);
                live.remove(i);
            }
            flush();
            execute("DELETE FROM %s WHERE tenant = 't' AND doc >= 340 AND doc < 420");
            for (int i = 340; i < 420; i++)
                live.remove(i);

            String[] expressions = {
                "{\"query\":{\"match\":{\"title\":\"common\"}}}",
                "{\"query\":{\"match\":{\"title\":\"red\"}}}",
                "{\"query\":{\"match\":{\"title\":{\"query\":\"common red\",\"operator\":\"and\"}}}}",
                "{\"query\":{\"match\":{\"title\":\"red blue\"}}}",
                "{\"query\":{\"match\":{\"title\":{\"query\":\"red blue\",\"operator\":\"and\"}}}}",
                "{\"query\":{\"match_bool_prefix\":{\"title\":\"sho\"}}}"
            };

            ColumnFamilyStore tableWithReplaced = getCurrentColumnFamilyStore();
            String indexWithReplaced = index;
            DecoratedKey tenantKey = tableWithReplaced.decorateKey(UTF8Type.instance.decompose("t"));

            // Before compaction: all live rows found, valid finite non-negative scores, identical order across page sizes
            List<Integer> preCompactionOrder = null;
            for (String expression : expressions)
            {
                String query = "SELECT doc FROM %s WHERE tenant = 't' AND expr(" + indexWithReplaced + ", '" + expression + "') LIMIT 1000";
                List<Integer> singlePage = docIds(query, 5000);
                List<Integer> paged = docIds(query, 7);
                assertThat(singlePage).as(expression).doesNotHaveDuplicates();
                assertThat(paged).as(expression + ", paged").isEqualTo(singlePage);

                List<Integer> expected = expectedDocs(live, expression);
                assertThat(singlePage).as(expression + ", live set").containsExactlyInAnyOrderElementsOf(expected);

                Map<Integer, Float> scores = partitionScores(tableWithReplaced, indexWithReplaced, tenantKey, expression, false);
                assertThat(scores.keySet()).as(expression + ", scored set").containsExactlyInAnyOrderElementsOf(expected);
                for (Map.Entry<Integer, Float> entry : scores.entrySet())
                {
                    float score = entry.getValue();
                    assertThat(Float.isFinite(score) && score > 0f).as("%s doc %d score %s", expression, entry.getKey(), score).isTrue();
                }

                // Multi-node combined statistics where term count exceeds document count still yield valid scores
                Map<Integer, Float> overCountedScores = partitionScores(tableWithReplaced, indexWithReplaced, tenantKey, expression, true);
                for (Map.Entry<Integer, Float> entry : overCountedScores.entrySet())
                {
                    float score = entry.getValue();
                    assertThat(Float.isFinite(score) && score > 0f).as("%s over-counted doc %d score %s", expression, entry.getKey(), score).isTrue();
                }
                if (expression.equals(expressions[3]))
                    preCompactionOrder = singlePage;
            }
            assertThat(preCompactionOrder).isNotNull().hasSizeGreaterThan(20);

            // Writes and compaction between pages must not change weights of an in-flight paged search
            String pagedQuery = "SELECT doc FROM %s WHERE tenant = 't' AND expr(" + indexWithReplaced + ", '" + expressions[3] + "') LIMIT 1000";
            List<Integer> acrossCompaction = new ArrayList<>();
            byte[] state = null;
            int pageNumber = 0;
            do
            {
                ResultSet result = executeNet(new SimpleStatement(formatQuery(pagedQuery)).setFetchSize(7).setPagingStateUnsafe(state));
                for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
                    acrossCompaction.add(result.one().getInt(0));
                state = result.getExecutionInfo().getPagingStateUnsafe();
                if (pageNumber == 0)
                {
                    execute("INSERT INTO %s (tenant, doc, body) VALUES ('other', 0, '{\"title\": \"red blue\"}')");
                    flush();
                    compact();
                }
                pageNumber++;
            }
            while (state != null);
            assertThat(acrossCompaction).isEqualTo(preCompactionOrder);

            // Capture post-compaction results and scores on the table that had replacements
            Map<String, List<Integer>> compactedOrders = new LinkedHashMap<>();
            Map<String, Map<Integer, Float>> compactedScores = new LinkedHashMap<>();
            for (String expression : expressions)
            {
                String query = "SELECT doc FROM %s WHERE tenant = 't' AND expr(" + indexWithReplaced + ", '" + expression + "') LIMIT 1000";
                compactedOrders.put(expression, docIds(query, 7));
                compactedScores.put(expression, partitionScores(tableWithReplaced, indexWithReplaced, tenantKey, expression, false));
            }

            // Fresh table with only the surviving live rows and no replacements
            createTable("CREATE TABLE %s (tenant text, doc int, body text, PRIMARY KEY (tenant, doc))");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
            for (Map.Entry<Integer, String> entry : live.entrySet())
                execute("INSERT INTO %s (tenant, doc, body) VALUES ('t', ?, ?)", entry.getKey(), entry.getValue());
            flush();

            ColumnFamilyStore freshTable = getCurrentColumnFamilyStore();
            DecoratedKey freshKey = freshTable.decorateKey(UTF8Type.instance.decompose("t"));
            for (String expression : expressions)
            {
                String query = "SELECT doc FROM %s WHERE tenant = 't' AND expr(" + index + ", '" + expression + "') LIMIT 1000";
                assertThat(compactedOrders.get(expression)).as("order after compaction for %s", expression).isEqualTo(docIds(query, 7));
                assertThat(compactedScores.get(expression)).as("scores after compaction for %s", expression)
                                                           .isEqualTo(partitionScores(freshTable, index, freshKey, expression, false));
            }
        }
    }

    private List<Integer> docIds(String query, int pageSize)
    {
        List<Integer> docs = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging(query, pageSize))
            docs.add(row.getInt(0));
        return docs;
    }

    private static List<Integer> expectedDocs(Map<Integer, String> live, String expression)
    {
        List<Integer> expected = new ArrayList<>();
        for (Map.Entry<Integer, String> entry : live.entrySet())
        {
            String body = entry.getValue();
            boolean matches;
            if (expression.contains("\"common\""))
                matches = body.contains("common");
            else if (expression.contains("\"red\""))
                matches = body.contains("red");
            else if (expression.contains("\"common red\""))
                matches = body.contains("common") && body.contains("red");
            else if (expression.contains("\"red blue\"") && expression.contains("\"and\""))
                matches = body.contains("red") && body.contains("blue");
            else if (expression.contains("\"red blue\""))
                matches = body.contains("red") || body.contains("blue");
            else
                matches = body.contains("shoe") || body.contains("shoelace") || body.contains("shoehorn");
            if (matches)
                expected.add(entry.getKey());
        }
        return expected;
    }

    private static Map<Integer, Float> partitionScores(ColumnFamilyStore table, String indexName, DecoratedKey key, String expression, boolean inflateTermCount) throws Exception
    {
        AbstractJsonIndex json = (AbstractJsonIndex) table.indexManager.getIndexByName(indexName);
        JsonExpression search = json.customExpressionFor(table.metadata(), SearchParser.translate(ByteBufferUtil.bytes(expression), json.textPaths(), () -> null,
                                                                                                 1000, false, List.of(), 0, null, false));
        TextQuery query = search.query().sort().search();
        List<AbstractBounds<PartitionPosition>> partitions = List.of(new Bounds<>(key, key));
        TextStatistics stats = json.statistics(query, partitions, null, steps -> {});
        if (inflateTermCount)
        {
            TextStatistics combined = new TextStatistics(query);
            combined.add(stats);
            combined.addTerm(0, query.words().get(0).terms().get(0), 0, 10_000);
            stats = combined;
        }
        search = search.withRankedText(RankedText.of(query, stats, false));
        Map<Integer, Float> scores = new TreeMap<>();
        PartitionRangeReadCommand all = PartitionRangeReadCommand.allDataRead(table.metadata(), FBUtilities.nowInSeconds());
        try (ReadExecutionController controller = all.executionController();
             PartitionIterator iterator = all.executeInternal(controller))
        {
            while (iterator.hasNext())
            {
                try (RowIterator partition = iterator.next())
                {
                    if (!partition.partitionKey().equals(key))
                        continue;
                    while (partition.hasNext())
                    {
                        org.apache.cassandra.db.rows.Row row = partition.next();
                        SortedPlace place = search.place(RowKey.of(partition.partitionKey(), row.clustering(), table.metadata().comparator), row, all.nowInSec());
                        if (place != null)
                            scores.put(Int32Type.instance.compose(row.clustering().bufferAt(0)), SortedPlace.score(place.sortKey));
                    }
                }
            }
        }
        return scores;
    }

    /**
     * The index can't tell the rows apart, so it doesn't answer. The table goes on without it, and a truncate removes what is in its way.
     */
    @Test
    public void testEmptyFieldInClusteringWrittenBeforeIndex()
    {
        // it has the field as null, so the row is the one with null
        String query = "SELECT c FROM %s WHERE k = 0 AND expr(%s, '" + PRICE_1 + "')";
        for (String order : new String[]{ "ASC", "DESC" })
        {
            createTable("CREATE TABLE %s (k int, c frozen<tuple<int, int>>, body text, PRIMARY KEY (k, c)) WITH memtable = 'skiplist' AND CLUSTERING ORDER BY (c " + order + ')');
            disableCompaction();
            execute("INSERT INTO %s (k, c, body) VALUES (0, (null, 1), '{\"price\": 2}')");
            flush();
            execute("INSERT INTO %s (k, c, body) VALUES (0, (blobAsInt(0x), 1), '{\"price\": 1}')");
            index = createIndexAsync("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
            waitForIndexBuilds(index);

            assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isFalse();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);
            compact();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
            assertThat(execute("SELECT c FROM %s")).hasSize(2);

            execute("TRUNCATE %s");
            execute("INSERT INTO %s (k, c, body) VALUES (0, (null, 1), '{\"price\": 1}')");
            assertRows(execute(String.format(query, "%s", index)), row(tuple(null, 1)));
        }
    }
}
