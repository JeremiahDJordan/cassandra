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
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.MemtableSwitch;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.sai.disk.json.MemorySegment;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.tracing.TracingTestImpl;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_COUNT_FROM_LISTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonCountTest extends JsonSAITester
{
    private static final String RED_FILTER = "{\"query\":{\"bool\":{\"filter\":{\"match\":{\"title\":\"red\"}}}}}";
    private static final String RED = "{\"title\": {\"$match\": \"red\"}}";
    private static final String PREFIX = "{\"title\": {\"$match\": {\"query\": \"re\", \"prefix\": true}}}";
    private static final String WORD_PATTERN = "{\"title\": {\"$match\": {\"like\": \"r%d\"}}}";
    private static final String ANY_WORD = "{\"title\": {\"$match\": {\"like\": \"%\"}}}";
    private static final String NO_WORD = "{\"$not\": " + ANY_WORD + '}';
    private static final String NOT_RED = "{\"$not\": " + RED + '}';
    private static final String NOT_PREFIX = "{\"$not\": " + PREFIX + '}';
    private static final String NEITHER = "{\"$nor\": [" + RED + ", {\"title\": {\"$match\": \"blue\"}}]}";
    private static final String MIXED = "{\"title, body\": {\"$match\": {\"query\": \"red running\", \"matchCriteria\": \"all\"}}}";
    private static final String PHRASE = "{\"title\": {\"$phrase\": \"red shoes\"}}";
    private static final String PHRASE_WITHOUT_POSITIONS = "{\"body\": {\"$phrase\": \"red shoes\"}}";
    private static final String ELEMENT = "{\"n\": {\"$elemMatch\": {\"$gt\": 0, \"$lt\": 3}}}";
    private static final String MISSING = "{\"n\": {\"$exists\": false}}";
    private static final String NOT_TWO = "{\"n\": {\"$ne\": 2}}";
    private static final String PARTIAL = "{\"" + "p".repeat(1100) + "\": 1, \"title\": \"red\", \"n\": 2}";
    private final WithProperties settings = new WithProperties();
    private String index;

    @Before
    public void setUpCount() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
    }

    @After
    public void restoreSettings()
    {
        settings.close();
    }

    private void create(String analyzer)
    {
        createWithOptions("{'text_paths': 'title', 'index_analyzer': '" + analyzer + "'}");
    }

    private void createWithOptions(String options)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() +
                            "' WITH OPTIONS = " + options);
    }

    /**
     * A write holds up the switch of the memtables for as long as the count takes, which has too many rows to read them.
     */
    @Test
    public void testCountDuringAMemtableSwitch()
    {
        createWithOptions("{}");
        for (int i = 0; i < 400; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 2 + '}');
        flush();
        execute("INSERT INTO %s (id, doc) VALUES ('last', '{\"n\": 1}')");
        try (MemtableSwitch memtables = new MemtableSwitch(getCurrentColumnFamilyStore()))
        {
            assertCount("{\"n\": 1}", 201, 0);
            execute("INSERT INTO %s (id, doc) VALUES ('last', '{\"n\": 0}')");
            execute("INSERT INTO %s (id, doc) VALUES ('next', '{\"n\": 1}')");
            memtables.writeToOld(formatQuery("INSERT INTO %s (id, doc) VALUES ('k0', '{\"n\": 1}')"));
            assertCount("{\"n\": 1}", 202, 0);
        }
        assertCount("{\"n\": 1}", 202, 0);
    }

    /**
     * The search has its memtables and SSTables, but hasn't compared them yet, when the old memtable is flushed and given up.
     */
    @Test
    public void testFlushOfTheOldMemtableDuringASearch() throws Throwable
    {
        for (boolean isOfRows : new boolean[]{ false, true })
        {
            settings.set(CassandraRelevantProperties.JSON_INDEX_ROWS, isOfRows);
            for (String search : List.of("SELECT id FROM %s WHERE expr(#, '{\"filter\": {\"n\": {\"$gte\": 0}}}') LIMIT 50",
                                         "SELECT id FROM %s WHERE expr(#, '{\"filter\": {\"n\": {\"$gte\": 0}}, \"sort\": {\"n\": -1}}') LIMIT 50",
                                         "SELECT count(*) FROM %s WHERE expr(#, '{\"filter\": {\"n\": {\"$gte\": 0}}}')"))
            {
                createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, n int, m int)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s (" + (isOfRows ? "" : "doc") + ") USING '" + JsonIndex.class.getName() + '\'');
                String insert = formatQuery("INSERT INTO %s (id, doc, n) VALUES ('k#', '{\"n\": ?}', ?)");
                for (int i = 0; i < 10; i++)
                    execute(insert.replace("#", "" + i).replace("?", "" + i));
                String query = formatQuery(search.replace("#", index));
                CompletableFuture<UntypedResultSet> found;
                Injections.Hold hold = Injections.newHold("search_with_its_memtables")
                                                 .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.class).onMethod("complete").atExit())
                                                 .build();
                try (MemtableSwitch memtables = new MemtableSwitch(getCurrentColumnFamilyStore()))
                {
                    execute(insert.replace("#", "1").replace("?", "20"));
                    execute("DELETE FROM %s WHERE id = 'k2'");
                    execute(insert.replace("#", "10").replace("?", "10"));
                    memtables.writeToOld(insert.replace("#", "3").replace("?", "30"));
                    Injections.inject(hold);
                    found = CompletableFuture.supplyAsync(() -> executeFormattedQuery(query));
                    hold.awaitHeld();
                }
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
                // later ones aren't in the search
                execute(insert.replace("#", "11").replace("?", "11"));
                hold.release();
                UntypedResultSet rows = found.get(1, TimeUnit.MINUTES);
                if (search.contains("count"))
                    assertRows(rows, row(10L));
                else if (search.contains("sort"))
                    assertRows(rows, row("k3"), row("k1"), row("k10"), row("k9"), row("k8"), row("k7"), row("k6"), row("k5"), row("k4"), row("k0"));
                else
                    assertRowsIgnoringOrder(rows, row("k3"), row("k1"), row("k10"), row("k9"), row("k8"), row("k7"), row("k6"), row("k5"), row("k4"), row("k0"));
            }
        }
    }

    /**
     * A row is written to the old memtable and then updated in the new one, after the search has taken the rows of one of them.
     */
    @Test
    public void testRowOfBothMemtablesOfASwitch() throws Throwable
    {
        settings.set(CassandraRelevantProperties.JSON_INDEX_ROWS, true);
        createTable("CREATE TABLE %s (id text PRIMARY KEY, n int, m int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, n, m) VALUES ('a', 1, 1)");
        String withoutN = formatQuery("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"n\": {\"$exists\": false}}}')");
        Injections.Hold hold = Injections.newHold("search_with_one_memtable")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexView.class).onMethod("add").atExit())
                                         .build();
        try (MemtableSwitch memtables = new MemtableSwitch(getCurrentColumnFamilyStore()))
        {
            execute("INSERT INTO %s (id, n, m) VALUES ('b', 1, 1)");
            Injections.inject(hold);
            CompletableFuture<UntypedResultSet> found = CompletableFuture.supplyAsync(() -> executeFormattedQuery(withoutN));
            try
            {
                hold.awaitHeld();
                memtables.writeToOld(formatQuery("INSERT INTO %s (id, n, m) VALUES ('k', 1, 1)"));
                execute("UPDATE %s SET m = 2 WHERE id = 'k'");
            }
            finally
            {
                hold.release();
            }
            assertRows(found.get(1, TimeUnit.MINUTES), row(0L));
            for (String id : List.of("a", "b", "k"))
                assertRows(execute("SELECT id FROM %s WHERE id = ? AND expr(" + index + ", '{\"filter\": {\"n\": 1}}')", id), row(id));
            assertRows(execute("SELECT m FROM %s WHERE id = 'k' AND expr(" + index + ", '{\"filter\": {\"n\": 1}}')"), row(2));
        }
    }

    /**
     * Rows move from one memtable to the next and to SSTables, and the old memtable still gets writes. All of them match at any time.
     */
    @Test
    public void testCountsBesideMemtableSwitches() throws Exception
    {
        for (boolean isOfRows : new boolean[]{ false, true })
        {
            settings.set(CassandraRelevantProperties.JSON_INDEX_ROWS, isOfRows);
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, n int, m int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (" + (isOfRows ? "" : "doc") + ") USING '" + JsonIndex.class.getName() + '\'');
            String insert = formatQuery("INSERT INTO %s (id, doc, n, m) VALUES ('#', '{\"n\": 1, \"m\": 1}', 1, 1)");
            String update = formatQuery(isOfRows ? "UPDATE %s SET m = 2 WHERE id = '#'" : "INSERT INTO %s (id, doc) VALUES ('#', '{\"n\": 1, \"m\": 2}')");
            int keys = 40;
            for (int key = 0; key < keys; key++)
                execute(insert.replace("#", "k" + key));
            AtomicInteger started = new AtomicInteger(keys);
            AtomicInteger written = new AtomicInteger(keys);
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            List<CompletableFuture<?>> jobs = new ArrayList<>();
            // the common pool can have fewer threads
            ExecutorService executor = Executors.newFixedThreadPool(4);
            jobs.add(CompletableFuture.runAsync(() -> {
                while (System.nanoTime() < end)
                {
                    try (MemtableSwitch memtables = new MemtableSwitch(getCurrentColumnFamilyStore()))
                    {
                        for (int i = 0; i < 20; i++)
                        {
                            memtables.writeToOld(update.replace("#", "k" + i));
                            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                        }
                    }
                }
            }, executor));
            jobs.add(CompletableFuture.runAsync(() -> {
                for (int i = 0; System.nanoTime() < end; i++)
                {
                    execute(update.replace("#", "k" + i % keys));
                    if (i % 10 == 0)
                    {
                        execute(insert.replace("#", "k" + started.getAndIncrement()));
                        written.incrementAndGet();
                    }
                    Uninterruptibles.sleepUninterruptibly(200, TimeUnit.MICROSECONDS);
                }
            }, executor));
            for (String filter : List.of("{\"n\": 1}", "{\"m\": {\"$gt\": 0}}"))
            {
                jobs.add(CompletableFuture.runAsync(() -> {
                    while (System.nanoTime() < end)
                    {
                        long least = written.get();
                        assertThat(count(filter)).as(filter).isGreaterThanOrEqualTo(least).isLessThanOrEqualTo(started.get());
                    }
                }, executor));
            }
            executor.shutdown();
            CompletableFuture.allOf(jobs.toArray(CompletableFuture[]::new)).get(1, TimeUnit.MINUTES);
            assertThat(count("{\"n\": 1}")).isEqualTo(written.get());
        }
    }

    private long metric(String name)
    {
        return ((Number) getMetricValue(objectName(name, KEYSPACE, currentTable(), index, "TableQueryMetrics"))).longValue();
    }

    private void write(String id, long time, String document)
    {
        new RowUpdateBuilder(currentTableMetadata(), time, id).add("doc", document).build().applyUnsafe();
    }

    private long count(String filter)
    {
        return executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}').one().getLong("count");
    }

    private void assertCount(String filter, long expected, int reads)
    {
        long lists = metric("CountedFromLists");
        long fetched = metric("TotalRowsFetched");
        assertThat(count(filter)).as(filter).isEqualTo(expected);
        assertThat(metric("CountedFromLists") - lists).as(filter).isOne();
        assertThat(metric("TotalRowsFetched") - fetched).as(filter).isEqualTo(reads);
    }

    private void assertRead(String filter, long expected, String reason)
    {
        assertTrace(filter, expected, "by reading rows because " + reason);
    }

    private void assertTrace(String filter, long expected, String message)
    {
        // several threads can read the rows
        TracingTestImpl tracing = new TracingTestImpl(new CopyOnWriteArrayList<>());
        tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.QUERY);
        try
        {
            assertThat(count(filter)).as(filter).isEqualTo(expected);
            assertThat(tracing.getTraces()).as(filter).anyMatch(line -> line.contains(message));
        }
        finally
        {
            tracing.stopSession();
        }
    }

    @Test
    public void testSelectiveAndFullListsWithUpdates()
    {
        create("standard");
        for (int file = 0; file < 2; file++)
        {
            for (int key = 0; key < 1000; key++)
                write(file + "k" + key, 10, key == 0 ? "{\"n\": 1}" : "{\"n\": 2}");
            flush();
        }
        write("0k0", 20, "{\"n\": 2}");
        write("0k0", 30, "{\"n\": 3}");
        write("1k1", 20, "{}");
        assertCount("{\"n\": {\"$exists\": true}}", 1999, 0);
        assertCount("{\"n\": 1}", 1, 0);
        assertCount("{\"n\": 2}", 1997, 0);
        assertCount("{}", 2000, 0);
    }

    /**
     * The memtable has keys that the SSTable lacks, each before one of which the SSTable has a newer version.
     */
    @Test
    public void testNewKeysBetweenOlderVersions()
    {
        create("standard");
        for (int key = 0; key < 200; key++)
            write("k" + key, 20, "{\"n\": 1}");
        flush();
        for (int key = 0; key < 200; key++)
        {
            write("new" + key, 10, "{\"n\": 2}");
            write("k" + key, 10, "{\"n\": 2}");
        }
        assertCount("{\"n\": 1}", 200, 0);
        assertCount("{\"n\": 2}", 200, 0);
        assertCount("{}", 400, 0);
    }

    @Test
    public void testConditionWithManyKeysAfterEstimate()
    {
        create("standard");
        for (int version = 1; version <= 2; version++)
        {
            for (int key = 0; key < 200; key++)
                write("k" + key, version, version == 1 && key != 0 ? "{}" : "{\"a\":1,\"b\":2}");
            flush();
        }
        // The estimate needs only the list of a in the first file.
        assertCount("{\"a\":1,\"b\":{\"$in\":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]}}", 200, 0);
    }

    @Test
    public void testOnlyMatchingTiesAreRead()
    {
        create("standard");
        for (int i = 0; i < 2; i++)
        {
            for (int key = 0; key < 1000; key++)
                write("k" + key, 10, key == 0 ? "{\"title\": \"red\"}" : "{}");
            flush();
        }
        // Finish the comparison before looking for the one key that occurs in both lists.
        assertCount("{}", 1000, 1000);
        assertCount(RED, 1, 1);
        assertCount("{\"n\": 1}", 0, 0);
        write("k0", 20, "{}");
        assertCount(RED, 0, 0);
        write("partial", 10, PARTIAL);
        flush();
        write("partial", 20, "{}");
        assertThat(count("{}")).isEqualTo(1001);
        assertCount(RED, 0, 0);
    }

    @Test
    public void testComparisonLeavesStepsForTheRead()
    {
        create("standard");
        for (int version = 1; version <= 2; version++)
        {
            for (int key = 0; key < 4000; key++)
                write("k" + key, version, key == 0 ? "{}" : "{\"title\": \"red\"}");
            flush();
        }
        try (WithProperties few = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 500_000L))
        {
            assertRead(NOT_RED, 1, "the comparison reached");
            for (int i = 0; i < 10 && metric("CountedFromLists") == 0; i++)
                assertThat(count(NOT_RED)).isOne();
            assertCount(NOT_RED, 1, 0);
        }
    }

    /**
     * ORDER BY with BM25 needs a LIMIT, which is one of the rows that the count itself has.
     */
    @Test
    public void testCountsWithALimit()
    {
        create("standard");
        write("a", 10, "{\"title\": \"red shoe\", \"n\": 1}");
        write("b", 10, "{\"title\": \"red hat\", \"n\": 2}");
        write("c", 10, "{\"title\": \"green hat\", \"n\": 3}");
        for (int pass = 0; pass < 2; pass++)
        {
            for (int limit : new int[]{ 1, 100 })
            {
                assertCountedFromLists("ORDER BY doc.title BM25 OF 'red' LIMIT " + limit, 2);
                assertCountedFromLists("ORDER BY doc.title BM25 OF 'red hat' LIMIT " + limit + " WITH bm25_options = {'operator': 'OR'}", 3);
                assertCountedFromLists("WHERE doc.n > 1 ORDER BY doc.title BM25 OF 'hat' LIMIT " + limit, 2);
                assertCountedFromLists("WHERE doc.n > 1 LIMIT " + limit, 2);
                for (int pageSize : new int[]{ 1, 2, 100 })
                {
                    assertThat(executeNetWithPaging("SELECT count(*) FROM %s WHERE doc.n > 1 LIMIT " + limit, pageSize).one().getLong(0)).isEqualTo(2);
                    assertThat(executeNetWithPaging("SELECT count(*) FROM %s ORDER BY doc.title BM25 OF 'red' LIMIT " + limit, pageSize).one().getLong(0)).isEqualTo(2);
                    assertThat(executeNetWithPaging("SELECT id, count(*) FROM %s WHERE doc.n > 1 GROUP BY id LIMIT " + limit, pageSize).all()).hasSize(Math.min(limit, 2));
                }
            }
            flush();
        }
    }

    private void assertCountedFromLists(String clauses, long expected)
    {
        long lists = metric("CountedFromLists");
        long fetched = metric("TotalRowsFetched");
        assertRows(execute("SELECT count(*) FROM %s " + clauses), row(expected));
        assertThat(metric("CountedFromLists") - lists).as(clauses).isOne();
        assertThat(metric("TotalRowsFetched") - fetched).as(clauses).isZero();
    }

    @Test
    public void testEmptyCountDoesNotWaitForComparison() throws Throwable
    {
        create("standard");
        write("a", 10, "{}");
        flush();
        write("a", 20, "{}");
        flush();
        Injections.Hold hold = Injections.newHold("comparing_versions")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(VersionPairs.class).onMethod("compare"))
                                         .build();
        Injections.inject(hold);
        CompletableFuture<Long> all = CompletableFuture.supplyAsync(() -> count("{}"));
        try
        {
            hold.awaitHeld();
            assertThat(CompletableFuture.supplyAsync(() -> count(RED)).get(10, TimeUnit.SECONDS)).isZero();
        }
        finally
        {
            hold.release();
            assertThat(all.get(1, TimeUnit.MINUTES)).isOne();
        }
    }

    @Test
    public void testFailedListRead() throws Throwable
    {
        create("standard");
        write("a", 10, "{}");
        flush();
        ClientRangeRequestMetrics range = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        long failures = range.failures.getCount();
        String file = "/data/index/rows.db";
        Injection injection = Injections.newCustom("failed_list_read")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(org.apache.cassandra.index.sai.disk.json.RowSearch.class).onMethod("count"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(java.io.IOException.class, Expression.quote(file)))
                                        .build();
        Injections.inject(injection);
        try
        {
            assertThatThrownBy(() -> executeNet("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {}}')"))
            .isInstanceOf(com.datastax.driver.core.exceptions.ReadFailureException.class).hasMessageNotContaining(file);
            assertThat(range.failures.getCount()).isEqualTo(failures + 1);
            assertThat(metric("TotalQueriesCompleted")).isOne();
        }
        finally
        {
            injection.disable();
        }
    }

    @Test
    public void testWordsAndPrefixes()
    {
        create("standard");
        write("a", 10, "{\"title\": \"Red red shoes\"}");
        write("b", 10, "{\"title\": [\"red\", \"blue\"]}");
        write("c", 10, "{\"title\": \"reeds\"}");
        write("d", 10, "{\"title\": \"" + "blue ".repeat(4000) + "shoes\"}");
        for (int pass = 0; pass < 2; pass++)
        {
            assertCount(RED, 2, 0);
            assertCount("{\"title\": {\"$match\": {\"query\": \"rad\", \"fuzzy\": {\"maxEdits\": 1}}}}", 2, 0);
            assertCount(PREFIX, 3, 0);
            assertCount("{\"title\": {\"$match\": {\"query\": \"red shoes\", \"matchCriteria\": \"all\"}}}", 1, 0);
            assertCount("{\"title\": {\"$match\": {\"query\": \"red shoes\", \"matchCriteria\": \"any\"}}}", 3, 0);
            assertCount("{\"title\": {\"$match\": {\"query\": \"red sh\", \"matchCriteria\": \"all\", \"prefix\": true}}}", 1, 0);
            assertCount("{\"title\": {\"$match\": \"green\"}}", 0, 0);
            flush();
        }
    }

    /**
     * The words of several paths in one, and the words near to a short one, in versions that are in several places.
     */
    @Test
    public void testWordsOfSourcesAndExactEdits()
    {
        createWithOptions("{'text_paths': 'title, all', 'sources.all': 'title, attributes.*', 'index_analyzer': 'standard'}");
        String[] documents = { "{\"title\": \"it\", \"attributes\": {\"color\": \"red\"}}", "{\"title\": \"red\"}", "{\"title\": \"at\"}", "{\"title\": \"its\"}",
                               "{\"title\": \"i\", \"attributes\": {\"a\": \"blue\", \"b\": \"it red\"}}", "{\"all\": \"red\"}", "{\"attributes\": {\"color\": \"rad\"}}" };
        for (int round = 0; round < 3; round++)
        {
            for (int key = 0; key < 60; key += round + 1)
                write("k" + key, 10 + round, documents[(key * (round + 3) + round) % documents.length]);
            for (String filter : new String[]{ "{\"all\": {\"$match\": \"red\"}}", "{\"$not\": {\"all\": {\"$match\": \"red\"}}}",
                                               "{\"title\": {\"$match\": {\"query\": \"it\", \"fuzzy\": {\"prefixLength\": 0, \"exactEdits\": true}}}}",
                                               "{\"all\": {\"$match\": {\"query\": \"it\", \"fuzzy\": {\"prefixLength\": 0, \"exactEdits\": true}}}}" })
            {
                long expected;
                try (WithProperties properties = new WithProperties().set(JSON_INDEX_COUNT_FROM_LISTS, false))
                {
                    expected = count(filter);
                }
                assertThat(expected).as(filter).isBetween(1L, 59L);
                assertCount(filter, expected, 0);
            }
            if (round < 2)
                flush();
        }
    }

    @Test
    public void testWordsBeyondTheLimits()
    {
        create("keyword");
        String word = "red" + "x".repeat(1021);
        write("fits", 10, "{\"title\": \"" + word + "\"}");
        write("long", 10, "{\"title\": [\"" + word + "x\", \"blue\"]}");
        write("over", 10, "{\"title\": \"" + word + "x\"}");
        write("partial", 10, PARTIAL);
        for (int pass = 0; pass < 2; pass++)
        {
            assertCount("{\"title\": {\"$match\": \"" + word + "\"}}", 1, 1);
            assertCount(PREFIX, 2, 1);
            assertCount(NOT_PREFIX, 2, 1);
            assertCount(ANY_WORD, 3, 1);
            assertCount(NO_WORD, 1, 1);
            assertCount("{\"title\": {\"$match\": \"blue\"}}", 1, 1);
            assertCount(RED, 1, 1);
            flush();
        }
    }

    @Test
    public void testTextOutsideTheParsedPart()
    {
        create("standard");
        write("short", 10, "{\"title\": \"red\"}");
        write("long", 10, "{\"values\": [" + "0,".repeat(DocumentLimits.MOST_VALUES) + "0], \"title\": \"red\"}");
        write("empty", 10, "{\"title\": \"!\"}");
        for (int pass = 0; pass < 2; pass++)
        {
            assertCount(RED, 2, 1);
            assertCount(NOT_RED, 1, 1);
            assertCount(PREFIX, 2, 1);
            assertCount(NOT_PREFIX, 1, 1);
            assertCount(ANY_WORD, 2, 1);
            assertCount(NO_WORD, 1, 1);
            flush();
        }
    }

    @Test
    public void testOnlyKeysOfCutStringsAreRead()
    {
        create("standard");
        String start = "é".repeat(64);
        write("a", 10, "{\"s\": \"" + start + "a\"}");
        write("b", 10, "{\"s\": \"" + start + "b\"}");
        write("c", 10, "{\"s\": [\"" + start + "a\", \"" + start + "b\"]}");
        write("d", 10, "{\"s\": \"z\"}");
        write("e", 10, "{\"s\": \"" + "x".repeat(150) + "\"}");
        for (int pass = 0; pass < 2; pass++)
        {
            assertCount("{\"s\": \"" + start + "a\"}", 2, 3);
            assertCount("{\"s\": {\"$ne\": \"" + start + "a\"}}", 3, 3);
            assertCount("{\"s\": {\"$in\": [\"z\", \"" + start + "a\"]}}", 3, 3);
            assertCount("{\"s\": {\"$gt\": \"" + start + "a\"}}", 1, 2);
            assertCount("{\"s\": {\"$lt\": \"" + start + "b\"}}", 3, 2);
            assertCount("{\"s\": {\"$lte\": \"" + start + "b\"}}", 4, 2);
            assertCount("{\"$not\": {\"s\": {\"$gt\": \"" + start + "a\"}}}", 4, 2);
            assertCount("{\"$not\": {\"s\": {\"$gt\": \"" + start + "\"}}}", 3, 2);
            assertCount("{\"$not\": {\"s\": {\"$elemMatch\": {\"$eq\": \"" + start + "a\"}}}}", 4, 1);
            flush();
        }
    }

    @Test
    public void testOnlyContainersAreRead()
    {
        create("standard");
        String[] values = { "1", "null", "[]", "{}", "[null]", "[null, 1]", "{\"x\": 1}", "[{\"x\": 1}, 2, 3]", "\"\"" };
        for (int i = 0; i < values.length; i++)
            write("k" + i, 10, "{\"a\": " + values[i] + '}');
        write("none", 10, "{}");
        for (int pass = 0; pass < 2; pass++)
        {
            assertCount("{\"a\": {\"$null\": true}}", 1, 0);
            assertCount("{\"a\": {\"$null\": false}}", 9, 0);
            assertCount("{\"a\": {\"$size\": {\"$gt\": 1}}}", 2, 0);
            assertCount("{\"$not\": {\"a\": {\"$size\": {\"$gt\": 1}}}}", 8, 0);
            assertCount("{\"$not\": {\"a\": {\"$gt\": 0}}}", 9, 0);
            assertCount("{\"a\": {\"$elemMatch\": {\"$in\": [null, 2]}}}", 3, 0);
            assertCount("{\"a\": {\"$elemMatch\": {\"$eq\": {\"x\": 1}}}}", 1, 1);
            assertCount("{\"$not\": {\"a\": {\"$elemMatch\": {\"$eq\": {\"x\": 1}}}}}", 9, 1);
            assertCount("{\"a\": {\"$hasValue\": true}}", 5, 5);
            assertCount("{\"a\": {\"$hasValue\": false}}", 5, 5);
            flush();
        }
    }

    @Test
    public void testDeletedAndInvalidDocuments() throws Exception
    {
        create("standard");
        for (String id : List.of("row", "cell", "partition", "invalid", "tie", "missing"))
            write(id, 10, "{\"title\": \"red\"}");
        flush();
        RowUpdateBuilder.deleteRow(currentTableMetadata(), 20, "row").applyUnsafe();
        execute("DELETE doc FROM %s USING TIMESTAMP 20 WHERE id = 'cell'");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'partition'");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 'absent'");
        write("invalid", 20, "invalid");
        write("tie", 10, "{\"title\": \"yellow\", \"n\": 2}");
        for (int pass = 0; pass < 3; pass++)
        {
            assertCount("{}", 2, 1);
            assertCount(NOT_TWO, 1, 1);
            assertCount(MISSING, 1, 1);
            assertCount(RED, 1, 1);
            assertCount(NOT_RED, 1, 1);
            assertCount(NEITHER, 1, 1);
            if (pass == 0)
                flush();
            else if (pass == 1)
                ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        }
    }

    @Test
    public void testPreparedCountAfterAlterTable()
    {
        create("standard");
        write("a", 10, "{\"title\":\"red\"}");
        var count = sessionNet().prepare(formatQuery("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)"))
                                .bind(RED_FILTER);
        assertThat(sessionNet().execute(count).one().getLong(0)).isOne();
        assertThat(metric("CountedFromLists")).isOne();

        alterTable("ALTER TABLE %s WITH comment = 'shoes'");
        write("b", 20, "{\"title\":\"red shoes\"}");
        assertThat(sessionNet().execute(count).one().getLong(0)).isEqualTo(2);
        assertThat(metric("CountedFromLists")).isEqualTo(2);
        assertThat(metric("TotalRowsFetched")).isZero();
    }

    @Test
    public void testCoordinatorAndStepLimit()
    {
        create("standard");
        write("a", 10, "{\"title\": \"red\"}");
        flush();
        String query = "SELECT count(*) AS matches FROM %s WHERE expr(" + index + ", ?)";
        String expression = RED_FILTER;
        assertRows(executeWithCoordinator(query, expression), row(1L));
        assertRows(QueryProcessor.execute(formatQuery(query), ConsistencyLevel.LOCAL_ONE, expression), row(1L));
        assertThat(metric("CountedFromLists")).isEqualTo(2);
        assertThat(metric("TotalRowsFetched")).isZero();

        assertRows(QueryProcessor.execute(formatQuery(query), ConsistencyLevel.QUORUM, expression), row(1L));
        assertThat(metric("CountedByReading")).isOne();
        assertThat(metric("TotalRowsFetched")).isOne();
        try (WithProperties few = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, 1L))
        {
            assertThatThrownBy(() -> executeWithCoordinator(query, expression)).isInstanceOf(ExpensiveSearch.class);
        }
    }

    @Test
    public void testNegationWithOnlyOneMatch()
    {
        create("standard");
        for (int version = 1; version <= 2; version++)
        {
            for (int key = 0; key < 4000; key++)
                write("k" + key, version, key == version ? "{}" : "{\"title\": \"red blue\", \"n\": [1, 2]}");
            flush();
        }
        // Both lists contain all but one document. Their lengths add up to more than the segment has.
        String notEither = "{\"$not\": {\"n\": {\"$in\": [1, 2]}}}";
        assertThat(count(notEither)).isOne();
        assertCount(NEITHER, 1, 0);
        assertCount(NOT_RED, 1, 0);
        assertCount(notEither, 1, 0);
    }

    @Test
    public void testSelectiveCountsFinishComparingTwoSSTables() throws Exception
    {
        create("standard");
        for (int version = 1; version <= 2; version++)
        {
            for (int key = 0; key < 4000; key++)
                write("k" + key, version, key == version ? "{\"n\": 2}" : "{}");
            flush();
        }

        String filter = "{\"n\": 2}";
        assertThat(count(filter)).isOne();
        assertThat(metric("CountedByReading")).isOne();
        // the count that gave up, and the read
        assertThat(metric("TotalQueriesCompleted")).isOne();
        assertThat(getMBeanAttribute(objectName("SearchSteps", KEYSPACE, currentTable(), index, "PerQuery"), "Count")).isEqualTo(2L);
        for (int i = 0; i < 200 && metric("CountedFromLists") == 0; i++)
            assertThat(count(filter)).isOne();
        assertThat(metric("CountedFromLists")).isOne();
        assertCount(filter, 1, 0);
    }

    @Test
    public void testCountSelectorsAndRestrictions() throws Throwable
    {
        create("standard");
        write("a", 10, "{\"title\": \"red\"}");
        String from = " FROM %s WHERE expr(" + index + ", '" + RED_FILTER + "')";
        assertRows(executeInternal("SELECT count(1)" + from), row(1L));
        assertThat(metric("CountedFromLists")).isOne();
        settings.set(ENABLE_NODELOCAL_QUERIES, true);
        requireNetwork();
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage<?> response = client.execute(formatQuery("SELECT count(*)" + from), ConsistencyLevel.NODE_LOCAL);
            assertThat(((ResultMessage.Rows) response).result.rows.get(0).get(0)).isEqualTo(ByteBufferUtil.bytes(1L));
        }
        assertThat(metric("CountedFromLists")).isEqualTo(2);
        for (String query : List.of("SELECT count(doc)" + from, "SELECT count(id)" + from,
                                    "SELECT count(*)" + from + " GROUP BY id"))
            assertRows(executeInternal(query), row(1L));
        assertRows(executeInternal("SELECT JSON count(*) AS n" + from), row("{\"n\": 1}"));
        assertInvalidMessage("SELECT DISTINCT", "SELECT DISTINCT count(*)" + from);
        assertThat(metric("CountedFromLists")).isEqualTo(2);
    }

    @Test
    public void testTableOptions()
    {
        create("standard");
        alterTable("ALTER TABLE %s WITH default_time_to_live = 600");
        write("a", 10, "{\"title\": \"red\"}");
        assertCount(RED, 1, 0);
        flush();
        assertCount(RED, 1, 0);
        execute("TRUNCATE %s");
        alterTable("ALTER TABLE %s WITH default_time_to_live = 0");
        boolean masking = DatabaseDescriptor.getDynamicDataMaskingEnabled();
        try
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
            alterTable("ALTER TABLE %s ADD note text MASKED WITH DEFAULT");
            write("a", 10, "{\"title\": \"red\"}");
            assertCount(RED, 1, 0);
            execute("TRUNCATE %s");
            alterTable("ALTER TABLE %s DROP note");
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(masking);
        }
        dropIndex("DROP INDEX %s." + index);
        alterTable("ALTER TABLE %s DROP doc");
        alterTable("ALTER TABLE %s ADD doc text");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
        assertRead("{}", 0, "the indexed column was dropped");
    }

    @Test
    public void testCountsWithClusteringColumns()
    {
        createTable("CREATE TABLE %s (id text, c int, doc text, PRIMARY KEY (id, c))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        Random random = new Random(1834);
        boolean[] red = new boolean[8];
        int expected = 0;
        for (int step = 0; step < 24; step++)
        {
            int row = random.nextInt(red.length);
            if (red[row])
                expected--;
            red[row] = random.nextBoolean();
            if (red[row])
                expected++;
            execute("INSERT INTO %s (id, c, doc) VALUES ('a', ?, ?)", row, red[row] ? "{\"title\": \"red\"}" : "{}");
            if (step % 8 == 7)
                flush();
            assertRead(RED, expected, "the table has clustering columns");
        }
    }

    /**
     * The lists have the rows that the same batches leave in a table without the index.
     */
    @Test
    public void testDeletionsBesideNewRows() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie", "trie_stage3" })
        {
            String columns = " (id text PRIMARY KEY, doc text) WITH memtable = '" + memtable + '\'';
            String withoutIndex = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
            String withIndex = KEYSPACE + '.' + createTable("CREATE TABLE %s" + columns);
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            // for fewer rows it can be cheaper to read them
            for (int i = 0; i < 200; i++)
                executeInBoth(withIndex, withoutIndex, "INSERT INTO %s (id, doc) VALUES ('k" + i + "', '{\"title\": \"red blue\"}') USING TIMESTAMP 10");
            for (String state : new String[]{ "flushed", "in the memtable" })
            {
                List<String> batches = new ArrayList<>();
                for (String[] times : new String[][]{ { " USING TIMESTAMP 100", " USING TIMESTAMP 100" }, { " USING TIMESTAMP 100", " USING TIMESTAMP 101" },
                                                      { " USING TIMESTAMP 101", " USING TIMESTAMP 100" }, { "", "" }, { "", " IF NOT EXISTS" } })
                {
                    for (boolean isDeletionFirst : new boolean[]{ true, false })
                    {
                        String id = state + batches.size();
                        // the condition is only met without a row
                        if (!times[1].equals(" IF NOT EXISTS"))
                            executeInBoth(withIndex, withoutIndex, "INSERT INTO %s (id, doc) VALUES ('" + id + "', '{\"title\": \"blue\", \"n\": 2}') USING TIMESTAMP 10");
                        String deletion = "DELETE FROM %1$s" + times[0] + " WHERE id = '" + id + "'; ";
                        String row = "INSERT INTO %1$s (id, doc) VALUES ('" + id + "', '{\"title\": \"red\"}')" + times[1] + "; ";
                        batches.add("BEGIN BATCH " + (isDeletionFirst ? deletion + row : row + deletion) + "APPLY BATCH");
                    }
                }
                if (state.equals("flushed"))
                    flush();
                for (String batch : batches)
                    executeInBoth(withIndex, withoutIndex, batch);
                assertCountsOfOtherTable(memtable, withoutIndex);
            }
            flush();
            assertCountsOfOtherTable(memtable, withoutIndex);
            compact();
            assertCountsOfOtherTable(memtable, withoutIndex);
        }
    }

    private void executeInBoth(String withIndex, String withoutIndex, String statement)
    {
        for (String table : new String[]{ withIndex, withoutIndex })
            sessionNet().execute(String.format(statement, table));
    }

    private void assertCountsOfOtherTable(String message, String withoutIndex)
    {
        long red = 0;
        long blue = 0;
        long withoutNumber = 0;
        for (com.datastax.driver.core.Row row : sessionNet().execute("SELECT doc FROM " + withoutIndex))
        {
            red += row.getString("doc").contains("red") ? 1 : 0;
            blue += row.getString("doc").contains("blue") ? 1 : 0;
            withoutNumber += row.getString("doc").contains("n\":") ? 0 : 1;
        }
        long lists = metric("CountedFromLists");
        assertThat(count(RED)).as(message).isEqualTo(red);
        assertThat(count(MISSING)).as(message).isEqualTo(withoutNumber);
        assertThat(count("{\"title\": {\"$match\": \"blue\"}}")).as(message).isEqualTo(blue);
        assertThat(metric("CountedFromLists") - lists).as(message).isEqualTo(3);
    }

    @Test
    public void testReadInstead()
    {
        create("standard");
        write("a", 10, "{\"title\": \"red\"}");
        try (WithProperties disabled = new WithProperties().set(JSON_INDEX_COUNT_FROM_LISTS, false))
        {
            assertThat(count(RED)).isOne();
            assertThat(metric("TotalRowsFetched")).isOne();
        }
        assertCount(RED, 1, 0);
        assertThat(count("{\"title\": {\"$like\": \"r%\"}}")).isOne();
        assertThat(metric("CountedByReading")).isEqualTo(2);
        assertThat(metric("CountedFromLists")).isOne();
    }

    /**
     * The rows are read only when something can have expired.
     */
    @Test
    public void testDocumentsThatExpire() throws Throwable
    {
        create("standard");
        write("a", 10, "{\"title\": \"red\"}");
        execute("UPDATE %s USING TTL 600 SET doc = '{\"title\": \"red\"}' WHERE id = 'b'");
        beforeAndAfterFlush(() -> assertCount(RED, 2, 0));
        execute("UPDATE %s USING TTL 1 SET doc = '{\"title\": \"red\"}' WHERE id = 'c'");
        Uninterruptibles.sleepUninterruptibly(2, TimeUnit.SECONDS);
        beforeAndAfterFlush(() -> assertRead(RED, 2, "some data can have expired"));
    }

    private static List<String> phrases(String phrase)
    {
        return List.of(phrase, "{\"$not\": " + phrase + '}', "{\"$or\": [" + RED + ", " + phrase + "]}",
                       "{\"$nor\": [" + RED + ", " + phrase + "]}", "{\"$and\": [" + ELEMENT + ", " + phrase + "]}");
    }

    /**
     * A path with the texts of others keeps no positions unless it is named.
     */
    @Test
    public void testPhrasesAtPathsWithTheTextsOfOthers()
    {
        String atAll = "{\"all\": {\"$phrase\": \"red shoes\"}}";
        for (boolean isNamed : new boolean[]{ false, true })
        {
            createWithOptions("{'text_paths': 'title, all', 'sources.all': 'title, body'" + (isNamed ? ", 'phrase_paths': 'all'}" : "}"));
            write("title", 10, "{\"title\": \"red shoes\"}");
            write("body", 10, "{\"body\": \"red shoes\"}");
            write("split", 10, "{\"title\": \"red\", \"body\": \"shoes\"}");
            assertTrace(isNamed ? atAll : PHRASE, isNamed ? 2 : 1, "JSON documents from lists");
            assertRead(isNamed ? PHRASE : atAll, isNamed ? 1 : 2, "the lists cannot decide the filter");
        }
    }

    @Test
    public void testVersionsAgainstTableReads() throws Exception
    {
        createWithOptions("{'text_paths': 'title, body, attributes.*', 'index_analyzer.title': 'english', 'index_analyzer.body': 'standard', " +
                          "'index_analyzer.attributes.*': 'standard', 'typing_paths': 'title', 'phrase_paths': 'title'}");
        write("body", 10, "{\"title\": \"red\", \"body\": \"running\"}");
        write("stem", 10, "{\"title\": \"run\", \"body\": \"red\"}");
        write("other", 10, "{\"body\": \"red run\"}");
        write("missing", 10, "{}");
        assertCount(MIXED, 2, 0);
        assertCount(NEITHER, 3, 0);
        assertCount("{\"title\": {\"$match\": \"the red\"}}", 1, 0);
        write("array", 10, "{\"n\": [1, 1, 2, 2], \"title\": \"red shoes\"}");
        assertCount(ELEMENT, 1, 0);
        write("member", 10, "{\"n\":1,\"title\":\"the and\",\"attributes\":{\"color\":\"red\",\"size\":\"large\"}}");
        write("otherMember", 10, "{\"n\":1,\"title\":\"red\",\"attributes\":{\"color\":\"blue\",\"size\":\"red\"}}");
        List<String> text = new ArrayList<>();
        for (String condition : List.of(WORD_PATTERN, ANY_WORD, "{\"attributes.color\":{\"$match\":\"red\"}}",
                                        "{\"attributes.color\":{\"$match\":{\"like\":\"%\"}}}", "{\"attributes.color\":{\"$match\":{\"regex\":\"(r.*)?\"}}}"))
        {
            for (String filter : List.of(condition, "{\"$not\":" + condition + '}'))
            {
                text.add(filter);
                text.add("{\"$and\":[{\"n\":1}," + filter + "]}");
            }
        }
        Random random = new Random(8123);
        List<String> documents = List.of("invalid", PARTIAL, "{}", "{\"n\": null}", "{\"n\": 1, \"title\": \"red shoes\"}",
                                         "{\"title\": \"blue\", \"body\": \"red\"}", "{\"title\": \"shoes red\", \"body\": \"red shoes\"}", "{\"title\": \"red\", \"body\": \"running\"}",
                                         "{\"n\": 2, \"title\": \"reed\"}", "{\"n\": [1, 2, 2], \"title\": \"red\"}");
        List<String> filters = List.of("{}", MISSING, NOT_TWO, RED, ELEMENT, "{\"$not\": " + ELEMENT + '}', "{\"n\": {\"$all\": [1, 2]}}", PREFIX, NOT_RED, NOT_PREFIX, NEITHER, MIXED, "{\"n\": null}", "{\"n\": {\"$size\": 3}}",
                                       "{\"n\": {\"$in\": [1, 2]}}", "{\"n\": {\"$gt\": 0, \"$lte\": 2}}",
                                       "{\"$or\": [" + RED + ", {\"n\": 1}]}", "{\"title\": {\"$like\": \"r%\"}}", "{\"title\": {\"$regexp\": \"r.*\"}}");
        text.addAll(phrases(PHRASE));
        List<String> phrases = phrases(PHRASE_WITHOUT_POSITIONS);
        for (int step = 0; step < 80; step++)
        {
            String key = "k" + random.nextInt(9);
            long time = 1 + random.nextInt(4) + step / 20;
            switch (random.nextInt(16))
            {
                case 0:
                    flush();
                    break;
                case 1:
                    flush();
                    compact();
                    break;
                case 2:
                    flush();
                    ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
                    break;
                case 3:
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE id = ?", time, key);
                    break;
                case 4:
                    execute("DELETE doc FROM %s USING TIMESTAMP ? WHERE id = ?", time, key);
                    break;
                case 5:
                    execute("UPDATE %s USING TIMESTAMP ? SET doc = null WHERE id = ?", time, key);
                    break;
                case 6:
                    RowUpdateBuilder.deleteRow(currentTableMetadata(), time, key).applyUnsafe();
                    break;
                default:
                    write(key, time, documents.get(random.nextInt(documents.size())));
            }

            long lists = metric("CountedFromLists");
            long reads = metric("CountedByReading");
            JsonIndex json = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
            UntypedResultSet rows = executeInternal("SELECT id, doc FROM %s");
            for (String filter : com.google.common.collect.Iterables.concat(filters, phrases, text))
            {
                JsonExpression expression = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
                JsonMatcher matcher = new JsonMatcher(expression.conditions(), json.textPaths().forQuery(expression.query()));
                long expected = 0;
                for (UntypedResultSet.Row row : rows)
                    if (matcher.matches(row.getBytes("id"), row.getBytes("doc")))
                        expected++;
                if (text.contains(filter))
                    assertTrace(filter, expected, "JSON documents from lists");
                else if (phrases.contains(filter))
                    assertRead(filter, expected, "the lists cannot decide the filter");
                else
                    assertThat(count(filter)).as("step %d, filter %s", step, filter).isEqualTo(expected);
            }
            long used = metric("CountedFromLists") - lists;
            assertThat(used).as("step %d", step).isGreaterThan(text.size() + filters.size() * 3 / 4);
            assertThat(used + metric("CountedByReading") - reads).isEqualTo(filters.size() + phrases.size() + text.size());
        }
    }

    @Test
    public void testWriteBeforeIndexEntry() throws Throwable
    {
        create("standard");
        write("a", 10, "{\"title\": \"red\"}");
        flush();
        Injections.Hold hold = Injections.newHold("before_indexing_counted_document")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(MemorySegment.class)
                                                                .onMethod("add", "org.apache.cassandra.index.sai.disk.json.PreparedDocument"))
                                         .build();
        Injections.inject(hold);
        CompletableFuture<?> write = CompletableFuture.runAsync(() -> write("a", 20, "{\"title\": \"blue\"}"));
        try
        {
            hold.awaitHeld();
            assertCount("{}", 1, 0);
            assertCount(RED, 1, 0);
        }
        finally
        {
            hold.release();
            write.get(1, TimeUnit.MINUTES);
        }
        assertCount(RED, 0, 0);
    }

    @Test
    public void testCountsWhileWriting() throws Exception
    {
        create("standard");
        for (int i = 0; i < 20; i++)
            write("fixed" + i, 10, "{\"title\": \"red\"}");
        flush();
        CountDownLatch start = new CountDownLatch(1);
        CompletableFuture<?>[] jobs = new CompletableFuture<?>[5];
        for (int i = 0; i < jobs.length; i++)
        {
            int worker = i;
            jobs[i] = CompletableFuture.runAsync(() -> {
                try
                {
                    start.await();
                }
                catch (InterruptedException e)
                {
                    throw new AssertionError(e);
                }
                if (worker < 2)
                {
                    for (int n = 0; n < 300; n++)
                        write("changing" + worker, n + 1, n % 2 == 0 ? "{}" : "{\"title\": \"red\"}");
                }
                else if (worker == 2)
                {
                    flush();
                    compact();
                    flush();
                }
                else
                {
                    for (int n = 0; n < 50; n++)
                        assertThat(count(RED)).isBetween(20L, 22L);
                }
            });
        }
        start.countDown();
        CompletableFuture.allOf(jobs).get(1, TimeUnit.MINUTES);
        assertCount(RED, 22, 0);
        flush();
        assertCount(RED, 22, 0);
    }

    /**
     * Counts from index lists agree with documents for text, wildcard and source paths through arrays of objects.
     */
    @Test
    public void testCountsInArraysOfObjects()
    {
        createWithOptions("{'text_paths': 'reviews.text, orders.items.note, attrs.*, all', " +
                          "'sources.all': 'reviews.text, orders.items.*', " +
                          "'phrase_paths': 'reviews.text, orders.items.note, attrs.*, all'}");
        write("a", 10, "{\"reviews\": [{\"text\": \"red shoes\"}, {\"text\": \"blue\"}], \"orders\": [{\"items\": [{\"note\": \"fast ship\"}]}], \"attrs\": [{\"k\": \"red\"}, {\"k\": \"blue\"}]}");
        write("b", 10, "{\"reviews\": [null, \"red\", [{\"text\": \"red\"}], {\"text\": \"red\"}, {\"text\": \"shoes\"}], \"orders\": [{\"items\": [{\"note\": \"fast\"}]}, {\"items\": [{\"note\": \"ship\"}]}]}");
        write("c", 10, "{\"reviews\": [], \"attrs\": [{\"k\": \"red shoes\"}]}");
        write("d", 10, "{\"reviews\": [{\"text\": \"green\"}]}");

        for (int pass = 0; pass < 2; pass++)
        {
            assertCount("{\"reviews.text\": {\"$match\": \"red\"}}", 2, 0);
            assertCount("{\"reviews.text\": {\"$match\": {\"query\": \"red shoes\", \"matchCriteria\": \"all\"}}}", 2, 0);
            assertCount("{\"reviews.text\": {\"$match\": {\"query\": \"re\", \"prefix\": true}}}", 2, 0);
            assertCount("{\"reviews.text\": {\"$phrase\": \"red shoes\"}}", 1, 0);
            assertCount("{\"reviews.text\": {\"$phrase\": \"shoes blue\"}}", 0, 0);
            assertCount("{\"$not\": {\"reviews.text\": {\"$match\": \"red\"}}}", 2, 0);
            assertCount("{\"orders.items.note\": {\"$match\": \"fast ship\"}}", 2, 0);
            assertCount("{\"orders.items.note\": {\"$phrase\": \"fast ship\"}}", 1, 0);
            assertCount("{\"attrs.k\": {\"$match\": \"red\"}}", 2, 0);
            assertCount("{\"attrs.k\": {\"$match\": \"red blue\"}}", 1, 0);
            assertCount("{\"attrs.k\": {\"$phrase\": \"red shoes\"}}", 1, 0);
            assertCount("{\"attrs.k\": {\"$phrase\": \"red blue\"}}", 0, 0);
            assertCount("{\"all\": {\"$match\": \"red fast\"}}", 2, 0);
            assertCount("{\"all\": {\"$phrase\": \"fast ship\"}}", 1, 0);
            if (pass == 0)
                flush();
        }

        // update in a second sstable and delete
        write("b", 20, "{\"reviews\": [{\"text\": \"red shoes\"}]}");
        RowUpdateBuilder.deleteRow(currentTableMetadata(), 20, "d").applyUnsafe();
        for (int pass = 0; pass < 3; pass++)
        {
            assertCount("{\"reviews.text\": {\"$phrase\": \"red shoes\"}}", 2, 0);
            assertCount("{\"reviews.text\": {\"$match\": \"green\"}}", 0, 0);
            assertCount("{\"$not\": {\"reviews.text\": {\"$match\": \"red\"}}}", 1, 0);
            if (pass == 0)
                flush();
            else if (pass == 1)
                compact();
        }
    }

    /**
     * A row can match with columns that are in several segments, and be in several lists.
     */
    @Test
    public void testRowsOfTheTable()
    {
        settings.set(CassandraRelevantProperties.JSON_INDEX_ROWS, true);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, a, b) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (id, a, b) VALUES (2, 1, 2)");
        flush();
        execute("INSERT INTO %s (id, a, b) VALUES (2, 1, 3)");
        assertThat(count("{\"a\": 1}")).isEqualTo(2);
        assertThat(count("{\"a\": {\"$exists\": false}}")).isZero();
        assertThat(metric("CountedFromLists")).isEqualTo(2);
        assertThat(metric("CountedByReading")).isZero();
    }
}
