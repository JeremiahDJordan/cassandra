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

package org.apache.cassandra.index.sai.cql;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.Injections;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests ordered queries on rows that are overwritten after the index has given their keys and before they are read.
 */
public class OrderByOverwrittenRowTest extends SAITester
{
    private static final int ROWS = 20;
    private static final AtomicReference<Runnable> beforeFirstRead = new AtomicReference<>();

    // The place of each row in the order of the query, 10 * k at first
    private final Map<Integer, Integer> places = new HashMap<>();
    private String order;
    private Version bm25Version = Version.LATEST;

    public static void beforeRead()
    {
        Runnable action = beforeFirstRead.getAndSet(null);
        if (action != null)
            action.run();
    }

    @Before
    public void injectBeforeRead() throws Throwable
    {
        Injections.inject(Injections.newCustom("before_read")
                                    .add(newInvokePoint().onClass("org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher$ScoreOrderedResultRetriever")
                                                         .onMethod("readAndValidatePartition")
                                                         .atEntry())
                                    .add(newActionBuilder().actions().doAction(expr(OrderByOverwrittenRowTest.class.getName() + ".beforeRead").args()))
                                    .build());
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testAscending() throws Throwable
    {
        testOldValueInSSTable("n ASC");
        testOldValueInMemtable("n ASC");
    }

    @Test
    public void testDescending() throws Throwable
    {
        testOldValueInSSTable("n DESC");
        testOldValueInMemtable("n DESC");
    }

    @Test
    public void testANN() throws Throwable
    {
        testOldValueInSSTable("v ANN OF [0, 0]");
    }

    @Test
    public void testBM25() throws Throwable
    {
        testOldValueInSSTable("t BM25 OF 'apple'");
    }

    @Test
    public void testBM25BeforeVersionED() throws Throwable
    {
        bm25Version = Version.EC;
        createRows("t BM25 OF 'apple'", true);
        // the memtable's other texts are much shorter
        for (int k = 100; k < 200; k++)
            execute("INSERT INTO %s (k, m, t) VALUES (?, 0, 'pear')", k);
        beforeFirstRead.set(() -> write(2, 5));
        // each index scores with an average document length of its own, so the order isn't exactly the one of a plain sort
        assertTrue(search(5).contains(2));
        assertNull(beforeFirstRead.get());

        // no other text of the memtable matches
        createRows("t BM25 OF 'apple'", true);
        execute("UPDATE %s SET t = 'pear' WHERE k = ?", ROWS);
        beforeFirstRead.set(() -> write(2, 5));
        assertTrue(search(ROWS).contains(2));
        assertNull(beforeFirstRead.get());
    }

    @Test
    public void testBM25OverwrittenBeforeQueryBeforeVersionED() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t text)");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, t) VALUES (1, 'apple')");
        execute("INSERT INTO %s (k, t) VALUES (2, 'apple pear pear')");
        flush();
        execute("INSERT INTO %s (k, t) VALUES (1, 'apple pear pear pear pear pear pear pear pear')");
        execute("INSERT INTO %s (k, t) VALUES (3, 'pear')");
        assertRows(execute("SELECT k FROM %s ORDER BY t BM25 OF 'apple' LIMIT 1"), row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY t BM25 OF 'apple' LIMIT 2"), row(1), row(2));
    }

    @Test
    public void testBM25TextWithoutAllTerms() throws Throwable
    {
        createRows("t BM25 OF 'apple fruit'", true);
        beforeFirstRead.set(() -> {
            execute("UPDATE %s SET t = 'apple' WHERE k = 1");
            places.remove(1);
            write(2, 35);
        });
        List<Integer> found = search(5);
        assertNull(beforeFirstRead.get());
        assertEquals(expected(5), found);
    }

    private void testOldValueInSSTable(String order) throws Throwable
    {
        testOverwrites(order, true);
    }

    private void testOldValueInMemtable(String order) throws Throwable
    {
        testOverwrites(order, false);
    }

    private void testOverwrites(String order, boolean flush) throws Throwable
    {
        // same place, further up, between two other rows of the limit, and after them
        testOverwrites(order, flush, 5, Map.of(2, 20));
        testOverwrites(order, flush, 5, Map.of(2, 5));
        testOverwrites(order, flush, 5, Map.of(1, 35));
        testOverwrites(order, flush, 5, Map.of(1, 55));
        testOverwrites(order, flush, ROWS, Map.of(1, 55));

        // several rows, some of them before and some after the next keys of the index
        testOverwrites(order, flush, 5, Map.of(0, 65, 1, 45, 3, 75, 4, 5));
        testOverwrites(order, flush, 5, Map.of(0, 75, 1, 65, 2, 55, 3, 45, 4, 35));
        testOverwrites(order, flush, 5, Map.of(0, 505, 1, 504, 2, 503, 3, 502, 4, 501));
        testOverwrites(order, flush, ROWS, Map.of(0, 505, 1, 45, 3, 75, 4, 5, 19, 1));

        // more overwritten rows than the limit
        testOverwrites(order, flush, 1, Map.of(0, 501, 1, 502, 2, 503));
    }

    private void testOverwrites(String order, boolean flush, int limit, Map<Integer, Integer> newPlaces) throws Throwable
    {
        createRows(order, flush);
        beforeFirstRead.set(() -> newPlaces.forEach(this::write));
        List<Integer> found = search(limit);
        assertNull(beforeFirstRead.get());
        assertEquals(order + ", flush " + flush + ", limit " + limit + ", new places " + newPlaces, expected(limit), found);
    }

    @Test
    public void testDeletedValue() throws Throwable
    {
        for (String order : new String[]{ "n ASC", "v ANN OF [0, 0]", "t BM25 OF 'apple'" })
        {
            createRows(order, true);
            beforeFirstRead.set(() -> {
                execute("UPDATE %s SET n = null, t = null, v = null WHERE k = 1");
                places.remove(1);
                write(2, 35);
            });
            List<Integer> found = search(5);
            assertNull(beforeFirstRead.get());
            assertEquals(expected(5), found);
        }
    }

    @Test
    public void testFilter() throws Throwable
    {
        for (String order : new String[]{ "n ASC", "v ANN OF [0, 0]", "t BM25 OF 'apple'" })
        {
            createRows(order, true);
            beforeFirstRead.set(() -> {
                write(1, 5);
                execute("UPDATE %s SET m = 1 WHERE k = 1");
                places.remove(1);
                write(2, 35);
            });
            List<Integer> found = search("WHERE m = 0", 5);
            assertNull(beforeFirstRead.get());
            assertEquals(expected(5), found);
        }
    }

    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, n int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, ck, n) VALUES (0, 0, 0)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (0, 1, 1)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (1, 0, 2)");
        execute("INSERT INTO %s (pk, ck, n) VALUES (0, 2, 6)");
        flush();
        execute("INSERT INTO %s (pk, ck, n) VALUES (2, 0, 8)");

        beforeFirstRead.set(() -> {
            execute("UPDATE %s SET n = 5 WHERE pk = 0 AND ck = 0");
            execute("UPDATE %s SET n = 4 WHERE pk = 0 AND ck = 1");
            execute("UPDATE %s SET n = 7 WHERE pk = 1 AND ck = 0");
        });
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY n ASC PER PARTITION LIMIT 1 LIMIT 2"), row(0, 1), row(1, 0));
    }

    @Test
    public void testStaticVector() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2> static, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, [0, 0])");
        execute("INSERT INTO %s (pk, ck) VALUES (0, 1)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 0, [1, 0])");
        flush();
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 0, [3, 0])");

        beforeFirstRead.set(() -> execute("UPDATE %s SET v = [2, 0] WHERE pk = 0"));
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v ANN OF [0, 0] LIMIT 3"), row(1, 0), row(0, 0), row(0, 1));
    }

    @Test
    public void testEmptyText() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t text)");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");
        for (int k = 0; k < 5; k++)
            execute("INSERT INTO %s (k, t) VALUES (?, ?)", k, "t" + k);
        flush();
        execute("INSERT INTO %s (k, t) VALUES (5, 't5')");

        beforeFirstRead.set(() -> execute("INSERT INTO %s (k, t) VALUES (1, '')"));
        assertRows(execute("SELECT k FROM %s ORDER BY t LIMIT 3"), row(1), row(0), row(2));
    }

    @Test
    public void testOverwrittenBeforeQuery() throws Throwable
    {
        for (String order : new String[]{ "n ASC", "n DESC", "v ANN OF [0, 0]", "t BM25 OF 'apple'" })
        {
            createRows(order, true);
            write(0, 35);
            write(3, 5);
            write(4, 500);
            for (int limit : new int[]{ 1, 2, 5, ROWS, 2 * ROWS })
                assertEquals(expected(limit), search(limit));
        }
    }

    private void createRows(String order, boolean flush) throws Throwable
    {
        this.order = order;
        if (order.contains("BM25"))
            SAIUtil.setCurrentVersion(bm25Version);
        places.clear();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m int, n int, t text, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(m) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int k = 0; k < ROWS; k++)
            write(k, 10 * k);
        if (flush)
        {
            flush();
            // The view of a query has no memtable while the memtable is empty.
            write(ROWS, 10 * ROWS);
        }
    }

    private void write(int k, int place)
    {
        places.put(k, place);
        execute("INSERT INTO %s (k, m, n, t, v) VALUES (?, 0, ?, ?, ?)",
                k,
                order.endsWith("DESC") ? -place : place,
                "apple fruit" + " pear".repeat(place),
                vector((float) (place * Math.cos(k)), (float) (place * Math.sin(k))));
    }

    private List<Integer> search(int limit)
    {
        return search("", limit);
    }

    private List<Integer> search(String where, int limit)
    {
        return execute("SELECT k FROM %s " + where + " ORDER BY " + order + " LIMIT " + limit).stream()
                                                                                           .map(row -> row.getInt("k"))
                                                                                           .collect(Collectors.toList());
    }

    private List<Integer> expected(int limit)
    {
        return places.keySet()
                     .stream()
                     .sorted(Comparator.comparing(places::get))
                     .limit(limit)
                     .collect(Collectors.toList());
    }
}
