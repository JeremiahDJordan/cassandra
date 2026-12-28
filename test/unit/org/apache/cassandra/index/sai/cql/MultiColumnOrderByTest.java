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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Tests ORDER BY on several scalar columns, of which only the first one needs an index.
 */
public class MultiColumnOrderByTest extends SAITester.Versioned
{
    private StorageCompatibilityMode savedMode;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void setMode()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void restoreMode()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    /**
     * Runs the checks on the memtable, on its sstable and on compacted sstables of several segments.
     */
    private void checkEverywhere(CheckedFunction check) throws Throwable
    {
        check.apply();
        flush();
        check.apply();
        SegmentBuilder.updateLastValidSegmentRowId(3L);
        FormatJAParityTest.compactWithMode(this, savedMode);
        check.apply();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
    }

    @Test
    public void testTiesAcrossTheLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, d text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");

        // the best rows of each group of a are the last ones in primary key order
        for (int c = 0; c < 6; c++)
            execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, ?, 1, ?, ?)", c, (5 - c) / 2, c % 2 == 0 ? "y" : "x");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 6, 0, 9, 'z')");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 7, 2, 0, 'a')");

        checkEverywhere(() -> {
            assertClusterings("ORDER BY a, b", 6, 4, 5, 2, 3, 0, 1, 7);
            assertClusterings("ORDER BY a ASC, b ASC, d ASC", 6, 5, 4, 3, 2, 1, 0, 7);
            assertClusterings("ORDER BY a ASC, b DESC, d ASC", 6, 1, 0, 3, 2, 5, 4, 7);
            assertClusterings("ORDER BY a DESC, b ASC, d DESC", 7, 4, 5, 2, 3, 0, 1, 6);
            assertClusterings("ORDER BY a DESC, d, b", 7, 5, 3, 1, 4, 2, 0, 6);
        });
    }

    @Test
    public void testNullsOfEachColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        Object[][] rows = { row(1, null, 5), row(2, null, null), row(3, 1, null), row(4, 1, 7), row(5, 1, 6), row(6, null, 4) };
        for (Object[] row : rows)
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, ?, ?, ?)", row);

        checkEverywhere(() -> {
            // without a null placement, the rows with no value for the first column aren't returned, and those with no
            // value for the others come last
            assertClusterings("ORDER BY a, b", 5, 4, 3);
            assertClusterings("ORDER BY a DESC, b DESC", 4, 5, 3);
            assertClusterings("ORDER BY a, b NULLS FIRST", 3, 5, 4);
            assertClusterings("ORDER BY a, b DESC NULLS FIRST", 3, 4, 5);
            assertClusterings("ORDER BY a NULLS FIRST, b", 6, 1, 2, 5, 4, 3);
            assertClusterings("ORDER BY a NULLS FIRST, b DESC NULLS LAST", 1, 6, 2, 4, 5, 3);
            assertClusterings("ORDER BY a DESC NULLS LAST, b NULLS FIRST", 3, 5, 4, 2, 6, 1);
            assertClusterings("ORDER BY a NULLS LAST, b DESC NULLS FIRST", 3, 4, 5, 2, 1, 6);
        });
    }

    /**
     * An empty int has no order, so it is placed as a missing value. An empty text is a value.
     */
    @Test
    public void testEmptyValues() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, d text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 1, 1, blob_as_int(0x), '')");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 2, 1, 3, 'x')");
        execute("INSERT INTO %s (k, c, a) VALUES (1, 3, 1)");

        checkEverywhere(() -> {
            assertClusterings("ORDER BY a, b", 2, 1, 3);
            assertClusterings("ORDER BY a, b DESC NULLS FIRST", 1, 3, 2);
            assertClusterings("ORDER BY a, d", 1, 2, 3);
            assertClusterings("ORDER BY a, d DESC NULLS FIRST", 3, 2, 1);
        });
    }

    @Test
    public void testNormalizedColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, name text, city text, n int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (name) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX ON %s (city) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        execute("INSERT INTO %s (k, c, name, city, n) VALUES (1, 1, 'Bob', 'paris', 2)");
        execute("INSERT INTO %s (k, c, name, city, n) VALUES (1, 2, 'bob', 'Oslo', 1)");
        execute("INSERT INTO %s (k, c, name, city, n) VALUES (1, 3, 'ann', 'Rome', 1)");
        execute("INSERT INTO %s (k, c, name, city, n) VALUES (1, 4, 'ANN', 'oslo', 2)");
        execute("INSERT INTO %s (k, c, name, n) VALUES (1, 5, 'BOB', 1)");

        checkEverywhere(() -> {
            assertClusterings("ORDER BY NORMALIZED(name), n", 3, 4, 2, 5, 1);
            assertClusterings("ORDER BY NORMALIZED(name) DESC, NORMALIZED(city) DESC", 1, 2, 5, 3, 4);
            assertClusterings("ORDER BY n, NORMALIZED(city) NULLS FIRST", 5, 2, 3, 4, 1);
            assertClusterings("ORDER BY n, city", 2, 3, 5, 4, 1);
        });
    }

    @Test
    public void testKeyAndStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 text, c1 int, c2 int, s int static, a int, PRIMARY KEY ((k1, k2), c1, c2)) " +
                    "WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 'b', 20)");
        execute("INSERT INTO %s (k1, k2, s) VALUES (2, 'a', 10)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (1, 'b', 1, 1, 5)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (1, 'b', 2, 2, 5)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (2, 'a', 3, 1, 5)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (2, 'a', 4, 0, 5)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (3, 'c', 0, 3, 5)");
        execute("INSERT INTO %s (k1, k2, c1, c2, a) VALUES (3, 'c', 0, 4, 1)");

        checkEverywhere(() -> {
            assertColumn("c2", "ORDER BY a, k1 DESC, c2", 4, 3, 0, 1, 1, 2);
            assertColumn("c2", "ORDER BY a, k2, c1", 4, 1, 0, 1, 2, 3);
            assertColumn("c1", "ORDER BY a DESC, c1", 0, 1, 2, 3, 4, 0);
            assertColumn("c1", "ORDER BY a DESC, c1 DESC", 4, 3, 2, 1, 0, 0);
            assertColumn("c1", "ORDER BY a DESC, s, c1", 3, 4, 1, 2, 0, 0);
            assertColumn("c1", "ORDER BY a DESC, s DESC NULLS FIRST, c1 DESC", 0, 2, 1, 4, 3, 0);
        });
    }

    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        for (int k = 1; k <= 3; k++)
        {
            for (int c = 0; c < 4; c++)
                execute("INSERT INTO %s (k, c, a, b) VALUES (?, ?, 1, ?)", k, c, 100 - 10 * c - k);
            execute("INSERT INTO %s (k, c, a, b) VALUES (?, 4, 2, 0)", k);
        }
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 5, 0, 50)");

        checkEverywhere(() -> {
            String select = "SELECT k, c FROM %s ORDER BY a, b ";
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 10"), row(1, 5), row(3, 3), row(2, 3));
            assertRows(execute(select + "PER PARTITION LIMIT 1 LIMIT 2"), row(1, 5), row(3, 3));
            assertRows(execute(select + "PER PARTITION LIMIT 2 LIMIT 5"), row(1, 5), row(3, 3), row(2, 3), row(1, 3), row(3, 2));
            assertRows(execute(select + "PER PARTITION LIMIT 5 LIMIT 100"),
                       row(1, 5), row(3, 3), row(2, 3), row(1, 3), row(3, 2), row(2, 2), row(1, 2),
                       row(3, 1), row(2, 1), row(1, 1), row(3, 0), row(2, 0), row(1, 0),
                       row(2, 4), row(3, 4));
        });
    }

    @Test
    public void testUpdatesDeletionsAndExpiration() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        for (int c = 1; c <= 8; c++)
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, ?, 1, ?)", c, c);
        flush();
        assertClusterings("ORDER BY a, b DESC", 8, 7, 6, 5, 4, 3, 2, 1);

        execute("UPDATE %s SET b = 0 WHERE k = 1 AND c = 8");
        execute("DELETE b FROM %s WHERE k = 1 AND c = 7");
        execute("DELETE FROM %s WHERE k = 1 AND c = 6");
        execute("UPDATE %s SET a = 2 WHERE k = 1 AND c = 5");
        execute("UPDATE %s SET a = 0 WHERE k = 1 AND c = 1");
        execute("UPDATE %s USING TTL 1 SET b = 9 WHERE k = 1 AND c = 2");
        execute("UPDATE %s USING TTL 1 SET a = 1 WHERE k = 1 AND c = 3");
        TimeUnit.SECONDS.sleep(2);

        checkEverywhere(() -> {
            assertClusterings("ORDER BY a, b DESC", 1, 4, 8, 2, 7, 5);
            assertClusterings("ORDER BY a, b DESC NULLS FIRST", 1, 2, 7, 4, 8, 5);
            assertClusterings("ORDER BY a NULLS FIRST, b", 3, 1, 8, 4, 2, 7, 5);
        });
    }

    /**
     * Compares the results with the rows of an unordered read, sorted by the test.
     */
    @Test
    public void testManyTies() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, d text, e int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        createIndex("CREATE INDEX ON %s (e) USING 'sai'");
        for (int i = 0; i < 240; i++)
        {
            execute("INSERT INTO %s (k, c, a, b, d, e) VALUES (?, ?, ?, ?, ?, ?)",
                    i % 7, i, i % 9 == 0 ? null : i % 4, i % 11 == 0 ? null : (i * 31) % 5, i % 6 == 0 ? null : "t" + (i * 17) % 4, i % 3);
            if (i == 100)
                flush();
        }
        for (int i = 0; i < 240; i += 13)
            execute("UPDATE %s SET a = ?, b = ? WHERE k = ? AND c = ?", i % 3, 7, i % 7, i);
        execute("DELETE FROM %s WHERE k = 3 AND c > 200");

        checkEverywhere(() -> {
            for (String where : List.of("", "WHERE e = 1 ", "WHERE k = 2 ", "WHERE k = 2 AND c > 50 "))
            {
                Object[][] rows = getRows(execute("SELECT a, b, d, c FROM %s " + where));
                assertSorted(where, rows, true, true, true, "a ASC, b ASC, d ASC");
                assertSorted(where, rows, false, true, false, "a DESC, b ASC, d DESC");
                assertSorted(where, rows, true, false, false, "a ASC, b DESC, d DESC");
            }
        });
    }

    private void assertSorted(String where, Object[][] rows, boolean ascA, boolean ascB, boolean ascD, String orderBy) throws Throwable
    {
        List<Object[]> sorted = new ArrayList<>();
        for (Object[] row : rows)
            if (row[0] != null)
                sorted.add(row);
        sorted.sort(MultiColumnOrderByTest.<Integer>byColumn(0, ascA)
                                          .thenComparing(MultiColumnOrderByTest.<Integer>byColumn(1, ascB))
                                          .thenComparing(MultiColumnOrderByTest.<String>byColumn(2, ascD)));

        for (int limit : new int[]{ 1, 7, 60, 1000 })
        {
            Object[][] expected = sorted.subList(0, Math.min(limit, sorted.size())).toArray(new Object[0][]);
            for (String plan : List.of("", FILTER_THEN_SORT, SORT_THEN_FILTER))
                assertRows(execute("SELECT a, b, d, c FROM %s " + where + "ORDER BY " + orderBy + " LIMIT " + limit + plan), expected);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Comparable<T>> Comparator<Object[]> byColumn(int column, boolean ascending)
    {
        Comparator<T> values = ascending ? Comparator.naturalOrder() : Comparator.reverseOrder();
        return Comparator.comparing(row -> (T) row[column], Comparator.nullsLast(values));
    }

    /**
     * The first column has a restriction that its index searches, with the best rows last in primary key order.
     */
    @Test
    public void testRestrictedFirstColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, t text, name text, flag boolean, b int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        createIndex("CREATE INDEX ON %s (t) USING 'sai'");
        createIndex("CREATE INDEX ON %s (flag) USING 'sai'");
        createIndex("CREATE INDEX ON %s (name) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        for (int c = 0; c < 6; c++)
            execute("INSERT INTO %s (k, c, a, t, name, flag, b) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    c / 3, c, c == 5 ? 2 : 1, c == 5 ? "y" : "", c % 2 == 0 ? "ann" : "ANN", c != 5, 10 - c);
        execute("INSERT INTO %s (k, c, a, t, name, flag, b) VALUES (2, 6, 0, 'x', 'bob', false, 0)");

        checkEverywhere(() -> {
            assertRestricted("a = 1", "a, b", 4, 3, 2, 1, 0);
            assertRestricted("a = 1", "a DESC, b DESC", 0, 1, 2, 3, 4);
            assertRestricted("a = 1", "a NULLS LAST, b", 4, 3, 2, 1, 0);
            assertRestricted("a = 1 AND t = ''", "a, b", 4, 3, 2, 1, 0);
            assertRestricted("k = 0 AND a = 1", "a, b", 2, 1, 0);
            assertRestricted("a >= 1", "a, b", 4, 3, 2, 1, 0, 5);
            assertRestricted("a > 0 AND a < 2", "a DESC, b", 4, 3, 2, 1, 0);
            assertRestricted("a IN (0, 1)", "a, b", 6, 4, 3, 2, 1, 0);
            assertRestricted("a = 1 OR a = 2", "a DESC, b", 5, 4, 3, 2, 1, 0);
            assertRestricted("t = ''", "t, b", 4, 3, 2, 1, 0);
            assertRestricted("t = 'x'", "t DESC, b", 6);
            assertRestricted("t LIKE 'x'", "t, b", 6);
            assertRestricted("flag = true", "flag, b", 4, 3, 2, 1, 0);
            assertRestricted("flag = false", "flag, b", 6, 5);
            assertRestricted("name = 'Ann'", "NORMALIZED(name), b", 5, 4, 3, 2, 1, 0);
        });
    }

    @Test
    public void testPartitionKeyComponentIn() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, c int, a int, b int, PRIMARY KEY ((k1, k2), c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        createIndex("CREATE INDEX ON %s (k1) USING 'sai'");
        for (int c = 0; c < 6; c++)
            execute("INSERT INTO %s (k1, k2, c, a, b) VALUES (?, 0, ?, 1, ?)", c / 2, c, 10 - c);

        checkEverywhere(() -> assertRestricted("k1 IN (0, 1)", "a, b", 3, 2, 1, 0));
    }

    private void assertRestricted(String where, String orderBy, Integer... expected) throws Throwable
    {
        for (String plan : List.of("", FILTER_THEN_SORT, SORT_THEN_FILTER))
            assertColumn("c", "WHERE " + where + " ORDER BY " + orderBy, plan, expected);
    }

    @Test
    public void testIndexHints() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b text, e int)");
        String a = createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        String b = createIndex("CREATE INDEX ON %s (b) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        String e = createIndex("CREATE INDEX ON %s (e) USING 'sai'");
        execute("INSERT INTO %s (k, a, b, e) VALUES (1, 1, 'b', 1)");
        execute("INSERT INTO %s (k, a, b, e) VALUES (2, 1, 'A', 1)");

        for (String included : List.of(a, b, a + ',' + b))
            for (String where : List.of("", "WHERE e = 1 "))
                assertRows(execute("SELECT k FROM %s " + where + "ORDER BY a, NORMALIZED(b) LIMIT 2 WITH included_indexes = {" + included + '}'), row(2), row(1));

        // the values of the column are compared without its index
        assertInvalidMessage(IndexHints.NON_INCLUDABLE_INDEXES_ERROR, "SELECT k FROM %s ORDER BY a, b LIMIT 2 WITH included_indexes = {" + b + '}');
        assertInvalidMessage(IndexContext.MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE,
                             "SELECT k FROM %s WHERE e = 1 ORDER BY a, NORMALIZED(b) LIMIT 2 WITH included_indexes = {" + a + ',' + b + ',' + e + '}');
        assertInvalidMessage(String.format(StatementRestrictions.NORMALIZED_ORDERING_REQUIRES_INDEX_MESSAGE, "b"),
                             "SELECT k FROM %s ORDER BY a, NORMALIZED(b) LIMIT 2 WITH excluded_indexes = {" + b + '}');
    }

    @Test
    public void testSelections() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, d int, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 1, 1, 2, 5)");
        execute("INSERT INTO %s (k, c, a, b, d) VALUES (1, 2, 1, 1, 6)");

        assertRows(execute("SELECT * FROM %s ORDER BY a, b LIMIT 5"), row(1, 2, 1, 1, 6), row(1, 1, 1, 2, 5));
        assertRows(execute("SELECT d FROM %s ORDER BY a, b LIMIT 1"), row(6));
        assertRows(execute("SELECT JSON d FROM %s ORDER BY a, b LIMIT 1"), row("{\"d\": 6}"));
        assertRowsNet(executeNetWithPaging("SELECT d FROM %s ORDER BY a, b LIMIT 5", 1), row(6), row(5));
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, a int, b int, body text, x text, v vector<float, 2>, i inet, dec decimal, " +
                    "vi varint, l list<int>, fl frozen<list<int>>, t tuple<int, int>, du duration, n text, PRIMARY KEY (k, c))");
        for (String column : List.of("a", "s", "c", "v"))
            createIndex("CREATE INDEX ON %s (" + column + ") USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s (n) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");

        for (String orderBy : List.of("v ANN OF [1, 1], a", "a, v ANN OF [1, 1]", "body BM25 OF 'x', a", "a, body BM25 OF 'x'",
                                      "v ANN OF [1, 1], c", "c, v ANN OF [1, 1]", "v ANN OF [1, 1], body BM25 OF 'x'"))
            assertInvalidOrder(StatementRestrictions.SCORED_ORDERING_WITH_OTHER_COLUMNS_MESSAGE, orderBy);

        for (String orderBy : List.of("a, a", "a, b, a DESC", "a, b, b", "a, c, c", "NORMALIZED(n), n"))
            assertInvalidOrder("cannot appear more than once in ORDER BY", orderBy);
        assertInvalidMessage("Column c cannot appear more than once in ORDER BY", "SELECT * FROM %s WHERE k = 1 ORDER BY c, c");

        for (String column : List.of("i", "dec", "vi", "l", "fl", "t", "v", "du"))
            assertInvalidOrder("SAI based ordering on column " + column + " of type", "a, " + column);

        // the first column needs an index
        assertInvalidOrder(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "b"), "b, a");
        assertInvalidOrder(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "body"), "body, a");
        for (String column : List.of("k", "c", "s"))
            assertInvalidOrder(String.format(StatementRestrictions.MULTI_COLUMN_ORDERING_REQUIRES_REGULAR_COLUMN_MESSAGE, column), column + ", a");

        for (String column : List.of("x", "body", "c"))
            assertInvalidOrder(String.format(StatementRestrictions.NORMALIZED_ORDERING_REQUIRES_INDEX_MESSAGE, column), "a, NORMALIZED(" + column + ')');
        for (String column : List.of("k", "c"))
            assertInvalidOrder("NULLS FIRST and NULLS LAST are not supported on PRIMARY KEY column " + column, "a, " + column + " NULLS FIRST");
        // an ordering by one column is refused too
        for (String orderBy : List.of("a", "a, b"))
            assertInvalidMessage(StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE, "SELECT * FROM %s WHERE k IN (1, 2) ORDER BY " + orderBy + " LIMIT 1");

        assertInvalidMessage("requires a LIMIT that is not greater than 1000", "SELECT * FROM %s ORDER BY a, b");
        assertInvalidMessage("requires a LIMIT that is not greater than 1000", "SELECT * FROM %s ORDER BY a, b LIMIT 1001");
        assertInvalidMessage("Top-K queries cannot be run with an offset", "SELECT * FROM %s ORDER BY a, b LIMIT 1 OFFSET 1");
        assertInvalidMessage("Top-K queries can not be run with aggregation", "SELECT count(*) FROM %s ORDER BY a, b LIMIT 1");
        assertInvalidMessage(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_ALL_RESTRICTED_NON_PARTITION_KEY_COLUMNS_INDEXED_MESSAGE,
                             "SELECT * FROM %s WHERE b = 1 ORDER BY a, b LIMIT 1 ALLOW FILTERING");
    }

    private void assertInvalidOrder(String message, String orderBy) throws Throwable
    {
        assertInvalidMessage(message, "SELECT * FROM %s ORDER BY " + orderBy + " LIMIT 1");
    }

    private void assertClusterings(String orderBy, Integer... expected) throws Throwable
    {
        assertColumn("c", orderBy, expected);
    }

    /**
     * Checks the values of a column in the results of the query for every limit up to the number of rows.
     */
    private void assertColumn(String column, String orderBy, Integer... expected) throws Throwable
    {
        assertColumn(column, orderBy, "", expected);
    }

    private void assertColumn(String column, String orderBy, String options, Integer... expected) throws Throwable
    {
        Object[][] rows = new Object[expected.length][];
        for (int i = 0; i < rows.length; i++)
            rows[i] = row(expected[i]);
        for (int limit = 1; limit <= rows.length + 1; limit++)
            assertRows(execute("SELECT " + column + " FROM %s " + orderBy + " LIMIT " + limit + options),
                       Arrays.copyOf(rows, Math.min(limit, rows.length)));
    }
}
