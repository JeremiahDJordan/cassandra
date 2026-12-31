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

import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction.AnalyzerMatchesRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class NullPredicatesTest extends SAITester.Versioned
{
    private StorageCompatibilityMode savedMode;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.GA }, new Object[]{ Version.JA });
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

    @Test
    public void testSparseAndDense() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int, c int, n int, dept text, b blob, tags set<int>, dense int, PRIMARY KEY (k, c))";
        String filtered = KEYSPACE + '.' + createTable(schema);
        createTable(schema);
        disableCompaction();
        for (String column : List.of("n", "dept", "b", "tags", "dense"))
            createIndex("CREATE INDEX ON %s (" + column + ") USING 'sai'");

        for (String table : List.of(filtered, "%s"))
        {
            for (int i = 0; i < 96; i++)
                execute("INSERT INTO " + table + " (k, c, n, dept, dense) VALUES (?, ?, ?, ?, ?)",
                        i / 24, i % 24, i % 3 == 1 ? null : i, i % 5 == 0 ? null : i % 2 == 0 ? "sport" : "", i);
            execute("UPDATE " + table + " SET b = 0x, tags = {1} WHERE k = 1 AND c = 3");
        }
        checkParity(filtered);
        flush();
        checkParity(filtered);
        for (String table : List.of(filtered, "%s"))
        {
            execute("UPDATE " + table + " SET n = null, dept = null WHERE k = 0 AND c = 2");
            execute("UPDATE " + table + " SET n = 100, dept = 'travel' WHERE k = 0 AND c = 10");
            execute("DELETE b, tags FROM " + table + " WHERE k = 1 AND c = 3");
            execute("DELETE FROM " + table + " WHERE k = 2 AND c = 7");
            execute("DELETE FROM " + table + " WHERE k = 3 AND c >= 12");
        }
        checkParity(filtered);
        flush();
        checkParity(filtered);
        SegmentBuilder.updateLastValidSegmentRowId(12L);
        enableCompaction();
        FormatJAParityTest.compactWithMode(this, savedMode);
        checkParity(filtered);
    }

    private void checkParity(String filtered) throws Throwable
    {
        for (String predicate : List.of("n IS NULL", "n IS NOT NULL", "dept IS NULL", "dept IS NOT NULL",
                                        "b IS NULL", "b IS NOT NULL", "tags IS NULL", "tags IS NOT NULL",
                                        "dense IS NULL", "dense IS NOT NULL", "dept != 'sport'",
                                        "(dept != 'sport' OR dept IS NULL)", "dense < 12 AND n IS NULL",
                                        "n IS NOT NULL AND (dept IS NULL OR dense >= 48)"))
        {
            Object[][] expected = getRows(execute("SELECT k, c FROM " + filtered + " WHERE " + predicate + " ALLOW FILTERING"));
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE " + predicate), expected);
            assertRows(execute("SELECT count(*) FROM %s WHERE " + predicate), row((long) expected.length));
        }
    }

    @Test
    public void testMissingColumnInEveryRow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, body text, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, c) VALUES (1, 1)");
        execute("INSERT INTO %s (k, c) VALUES (1, 2)");
        checkMissingColumn();
        flush();
        checkMissingColumn();
    }

    private void checkMissingColumn() throws Throwable
    {
        assertRows(execute("SELECT count(*) FROM %s WHERE n IS NULL"), row(2L));
        assertEmpty(execute("SELECT c FROM %s WHERE n IS NOT NULL"));
        assertRows(execute("SELECT count(*) FROM %s WHERE NOT (body : 'red')"), row(2L));
        assertRows(execute("SELECT c FROM %s ORDER BY n NULLS LAST LIMIT 1"), row(1));
        assertRows(execute("SELECT c FROM %s ORDER BY n DESC NULLS FIRST LIMIT 5"), row(1), row(2));
    }

    @Test
    public void testOrderedNulls() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, dept text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (dept) USING 'sai'");
        execute("INSERT INTO %s (k, c, n, dept) VALUES (1, 1, 20, 'x')");
        execute("INSERT INTO %s (k, c, n, dept) VALUES (1, 2, 10, 'y')");
        execute("INSERT INTO %s (k, c, dept) VALUES (1, 3, 'x')");
        execute("INSERT INTO %s (k, c, dept) VALUES (1, 4, 'x')");
        checkOrder(1, 3);
        flush();
        checkOrder(1, 3);
        execute("DELETE n FROM %s WHERE k = 1 AND c = 1");
        execute("UPDATE %s SET n = 20 WHERE k = 1 AND c = 3");
        checkOrder(3, 1);
        flush();
        checkOrder(3, 1);
    }

    private void checkOrder(int high, int missing) throws Throwable
    {
        assertRows(execute("SELECT c FROM %s ORDER BY n ASC LIMIT 4"), row(2), row(high));
        assertRows(execute("SELECT c FROM %s ORDER BY n ASC NULLS FIRST LIMIT 3"), row(missing), row(4), row(2));
        assertRows(execute("SELECT c FROM %s ORDER BY n DESC NULLS FIRST LIMIT 1"), row(missing));
        assertRows(execute("SELECT c FROM %s ORDER BY n ASC NULLS LAST LIMIT 2"), row(2), row(high));
        assertRows(execute("SELECT c FROM %s ORDER BY n DESC NULLS LAST LIMIT 5"), row(high), row(2), row(missing), row(4));
        assertRows(execute("SELECT c FROM %s WHERE dept = 'x' ORDER BY n NULLS LAST LIMIT 2"), row(high), row(missing));
        assertRows(execute("SELECT c FROM %s WHERE n IS NULL ORDER BY n NULLS FIRST LIMIT 4"), row(missing), row(4));
    }

    @Test
    public void testNegatedMatch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, n int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        execute("INSERT INTO %s (k, n, body) VALUES (1, 1, 'red CAR')");
        execute("INSERT INTO %s (k, n, body) VALUES (2, 1, 'red')");
        execute("INSERT INTO %s (k, n, body) VALUES (3, 2, '')");
        execute("INSERT INTO %s (k, n) VALUES (4, 2)");
        checkNegation(1, 4);
        flush();
        checkNegation(1, 4);
        execute("DELETE body FROM %s WHERE k = 1");
        execute("UPDATE %s SET body = 'car red' WHERE k = 4");
        checkNegation(4, 1);
        flush();
        checkNegation(4, 1);
    }

    private void checkNegation(int match, int absent) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body : ?)", "red car"), row(2), row(3), row(absent));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body : 'RED')"), row(3), row(absent));
        assertRows(execute("SELECT k FROM %s WHERE NOT (body : 'red car') AND body : 'red'"), row(2));
        assertRows(execute("SELECT k FROM %s WHERE n = 2 AND NOT (body : 'red car') AND body IS NOT NULL"), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body : 'car' OR NOT (body : 'red')"),
                                row(1), row(3), row(4));
        assertRows(execute("SELECT count(*) FROM %s WHERE NOT (body : 'red car')"), row(3L));
        assertRows(execute("SELECT count(*) FROM %s WHERE NOT (body : '')"), row(4L));
        assertRows(execute("SELECT k FROM %s WHERE body IS NULL"), row(absent));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body IS NOT NULL"), row(2), row(3), row(match));
    }

    @Test
    public void testRangeDeletionShadowsOnlyTheIndexedCells() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, body text, other int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, c, n, body) VALUES (1, 1, 2, 'red') USING TIMESTAMP 100");
        execute("UPDATE %s USING TIMESTAMP 300 SET other = 1 WHERE k = 1 AND c = 1");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE k = 1 AND c >= 1");
        checkRangeDeletion();
        flush();
        checkRangeDeletion();
    }

    private void checkRangeDeletion() throws Throwable
    {
        assertRows(execute("SELECT c, other FROM %s WHERE n IS NULL"), row(1, 1));
        assertEmpty(execute("SELECT c FROM %s WHERE n IS NOT NULL"));
        assertRows(execute("SELECT c, other FROM %s WHERE NOT (body : 'red')"), row(1, 1));
        assertRows(execute("SELECT c, other FROM %s ORDER BY n NULLS FIRST LIMIT 1"), row(1, 1));
    }

    @Test
    public void testExpiryAndVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>, n int, body text)");
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k) VALUES (1)");
        execute("INSERT INTO %s (k, v, n, body) VALUES (2, [2, 1], 2, 'red')");
        execute("UPDATE %s USING TTL 1 SET v = [1, 2], n = 1, body = 'red' WHERE k = 1");
        flush();
        Thread.sleep(2100);
        for (String column : List.of("v", "n", "body"))
        {
            assertRows(execute("SELECT k FROM %s WHERE " + column + " IS NULL"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE " + column + " IS NOT NULL"), row(2));
        }
        assertRows(execute("SELECT k FROM %s WHERE NOT (body : 'red')"), row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY n NULLS FIRST LIMIT 2"), row(1), row(2));
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int, c int, s int static, n int, PRIMARY KEY (k, c))";
        String filtered = KEYSPACE + '.' + createTable(schema);
        createTable(schema);
        disableCompaction();
        createIndex("CREATE INDEX ON %s (s) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        for (String table : List.of(filtered, "%s"))
        {
            execute("INSERT INTO " + table + " (k, c, s, n) VALUES (1, 1, 1, 5)");
            execute("INSERT INTO " + table + " (k, c) VALUES (1, 2)");
            // no static row
            execute("INSERT INTO " + table + " (k, c, n) VALUES (2, 1, 1)");
            execute("INSERT INTO " + table + " (k, c) VALUES (2, 2)");
            // only a static row
            execute("INSERT INTO " + table + " (k, s) VALUES (3, 3)");
            execute("INSERT INTO " + table + " (k, c, s, n) VALUES (4, 1, 4, 7)");
            execute("DELETE s FROM " + table + " WHERE k = 4");
        }
        beforeAndAfterFlush(() -> {
            for (String table : List.of(filtered, "%s"))
            {
                assertRowsIgnoringOrder(execute("SELECT k, c FROM " + table + " WHERE s IS NULL ALLOW FILTERING"),
                                        row(2, 1), row(2, 2), row(4, 1));
                assertRowsIgnoringOrder(execute("SELECT k, c FROM " + table + " WHERE s IS NOT NULL ALLOW FILTERING"),
                                        row(1, 1), row(1, 2), row(3, null));
                assertRowsIgnoringOrder(execute("SELECT k, c FROM " + table + " WHERE n IS NULL ALLOW FILTERING"),
                                        row(1, 2), row(2, 2));
                assertRowsIgnoringOrder(execute("SELECT k, c FROM " + table + " WHERE s IS NULL OR n IS NULL ALLOW FILTERING"),
                                        row(1, 2), row(2, 1), row(2, 2), row(4, 1));
                assertRows(execute("SELECT k, c FROM " + table + " WHERE s IS NULL AND n IS NULL ALLOW FILTERING"), row(2, 2));
            }
        });
    }

    @Test
    public void testStaticPredicateWithRangeDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, n int, other int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (s) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        execute("INSERT INTO %s (k, s) VALUES (1, 1)");
        execute("INSERT INTO %s (k, c, n) VALUES (1, 0, 2) USING TIMESTAMP 100");
        execute("INSERT INTO %s (k, c, n) VALUES (1, 1, 2) USING TIMESTAMP 100");
        execute("UPDATE %s USING TIMESTAMP 300 SET other = 1 WHERE k = 1 AND c = 1");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE k = 1 AND c >= 1");
        // the value and the deletion that shadows it in one update
        execute("BEGIN UNLOGGED BATCH " +
                "INSERT INTO %1$s (k, s) VALUES (2, 2); " +
                "INSERT INTO %1$s (k, c, n) VALUES (2, 1, 2) USING TIMESTAMP 100; " +
                "UPDATE %1$s USING TIMESTAMP 300 SET other = 1 WHERE k = 2 AND c = 1; " +
                "DELETE FROM %1$s USING TIMESTAMP 200 WHERE k = 2 AND c >= 1; " +
                "APPLY BATCH");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT c, other FROM %s WHERE s = 2 AND n IS NULL"), row(1, 1));
            assertEmpty(execute("SELECT c, other FROM %s WHERE s = 2 AND n IS NOT NULL"));
            assertRows(execute("SELECT c, other FROM %s WHERE s = 1 AND n IS NULL"), row(1, 1));
            assertRows(execute("SELECT c, other FROM %s WHERE s = 1 AND n IS NOT NULL"), row(0, null));
            assertRows(execute("SELECT c, other FROM %s WHERE s = 1 AND n = 2"), row(0, null));
        });
    }

    @Test
    public void testOrderedNullsWithPartitionLevelPredicate() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, s int static, n int, PRIMARY KEY ((a, b), c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (a) USING 'sai'");
        createIndex("CREATE INDEX ON %s (s) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        for (int c = 1; c <= 2; c++)
            execute("INSERT INTO %s (a, b, c, s) VALUES (1, 1, ?, 1)", c);
        execute("INSERT INTO %s (a, b, c, s, n) VALUES (2, 1, 1, 2, 5)");
        execute("INSERT INTO %s (a, b, c, s) VALUES (2, 1, 2, 2)");
        execute("INSERT INTO %s (a, b, c, s, n) VALUES (2, 1, 3, 2, 3)");
        // no ordering returns the row of an empty value that SAI doesn't index
        execute("INSERT INTO %s (a, b, c, s, n) VALUES (2, 1, 4, 2, ?)", ByteBufferUtil.EMPTY_BYTE_BUFFER);
        beforeAndAfterFlush(() -> {
            for (String order : List.of("filter_then_sort", "sort_then_filter"))
            {
                String options = " LIMIT 10 WITH optimizer_options = {'hybrid_sort_order': '" + order + "'}";
                for (String column : List.of("a", "s"))
                {
                    for (String nulls : List.of(" NULLS FIRST", " NULLS LAST"))
                        assertRows(execute("SELECT c FROM %s WHERE " + column + " = 1 ORDER BY n" + nulls + options), row(1), row(2));
                    assertRows(execute("SELECT c FROM %s WHERE " + column + " = 2 ORDER BY n NULLS FIRST" + options), row(2), row(3), row(1));
                    assertRows(execute("SELECT c FROM %s WHERE " + column + " = 2 ORDER BY n DESC NULLS LAST" + options), row(1), row(3), row(2));
                    assertRows(execute("SELECT c FROM %s WHERE " + column + " = 2 ORDER BY n" + options), row(3), row(1));
                }
            }
        });
    }

    @Test
    public void testOrderedNullsWithPredicateOnOrderedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        for (int c = 0; c < 50; c++)
            execute("INSERT INTO %s (k, c, n) VALUES (1, ?, ?)", c, c < 2 ? c : null);
        beforeAndAfterFlush(() -> {
            for (String where : List.of("n >= 0", "n IS NOT NULL", "n IN (0, 1)"))
            {
                for (String nulls : List.of(" NULLS FIRST", " NULLS LAST"))
                {
                    long fetched = rowsFetched();
                    assertRows(execute("SELECT c FROM %s WHERE " + where + " ORDER BY n" + nulls + " LIMIT 10"), row(0), row(1));
                    assertEquals(where + nulls, 2, rowsFetched() - fetched);
                }
            }
            assertRowCount(execute("SELECT c FROM %s WHERE n = 0 OR n IS NULL ORDER BY n NULLS LAST LIMIT 100"), 49);
        });
    }

    @Test
    public void testLiveWritesKeepNullRowsSelective() throws Throwable
    {
        Assume.assumeTrue(version.equals(Version.JA));
        createTable("CREATE TABLE %s (k int, c int, n int, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        for (int c = 0; c < 50; c++)
            if (c != 7)
                execute("INSERT INTO %s (k, c, n) VALUES (1, ?, ?)", c, c);
        execute("INSERT INTO %s (k, c) VALUES (1, 7)");
        flush();
        execute("INSERT INTO %s (k, c, n) VALUES (1, 100, 100)");

        long fetched = rowsFetched();
        assertRows(execute("SELECT c FROM %s WHERE n IS NULL"), row(7));
        assertEquals(2, rowsFetched() - fetched);
    }

    private long rowsFetched()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics
                                        .get(TableQueryMetrics.QueryKind.ALL)
                                        .totalRowsFetched
                                        .getCount();
    }

    @Test
    public void testCollectionElements() throws Throwable
    {
        for (String target : List.of("tags", "KEYS(m)", "VALUES(m)", "ENTRIES(m)"))
        {
            String column = target.equals("tags") ? "tags" : "m";
            createTable("CREATE TABLE %s (k int PRIMARY KEY, tags set<int>, m map<text, int>)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (" + target + ") USING 'sai'");
            for (int k = 1; k <= 4; k++)
                execute("INSERT INTO %s (k) VALUES (?)", k);
            for (int k = 1; k <= 2; k++)
                execute("UPDATE %s SET tags = {1, 2}, m = {'a': 1, 'b': 2} WHERE k = ?", k);
            execute("UPDATE %s USING TTL 1 SET tags = {1}, m = {'a': 1} WHERE k = 3");
            flush();
            execute("UPDATE %s SET tags = tags - {1} WHERE k = 1");
            execute("DELETE m['a'] FROM %s WHERE k = 1");
            execute("UPDATE %s SET tags = tags - {1} WHERE k = 2");
            execute("DELETE m['a'] FROM %s WHERE k = 2");
            execute("UPDATE %s SET tags = tags - {2} WHERE k = 1");
            execute("DELETE m['b'] FROM %s WHERE k = 1");
            Thread.sleep(2100);
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + column + " IS NULL"), row(1), row(3), row(4));
                assertRows(execute("SELECT k FROM %s WHERE " + column + " IS NOT NULL"), row(2));
            });
        }
    }

    @Test
    public void testExpiryAtTheTimeOfTheQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, body text, tags set<int>)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k) VALUES (1)");
        execute("UPDATE %s USING TTL 10000 SET n = 1, body = 'red', tags = {1} WHERE k = 1");
        long now = FBUtilities.nowInSeconds();
        beforeAndAfterFlush(() -> {
            for (String column : List.of("n", "body", "tags"))
            {
                assertRowCount(executeAt(now, "SELECT k FROM %s WHERE " + column + " IS NOT NULL"), 1);
                assertRowCount(executeAt(now, "SELECT k FROM %s WHERE " + column + " IS NULL"), 0);
                assertRowCount(executeAt(now + 20000, "SELECT k FROM %s WHERE " + column + " IS NOT NULL"), 0);
                assertRowCount(executeAt(now + 20000, "SELECT k FROM %s WHERE " + column + " IS NULL"), 1);
            }
            assertRowCount(executeAt(now, "SELECT k FROM %s WHERE NOT (body : 'red')"), 0);
            assertRowCount(executeAt(now + 20000, "SELECT k FROM %s WHERE NOT (body : 'red')"), 1);
        });
    }

    private UntypedResultSet executeAt(long nowInSec, String query)
    {
        return QueryProcessor.executeInternalWithNowInSec(formatQuery(query), nowInSec);
    }

    @Test
    public void testValuesWithoutTerms() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, n int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        execute("INSERT INTO %s (k, body, n) VALUES (1, 'the', 5)");
        execute("INSERT INTO %s (k, body, n) VALUES (2, 'the cat', ?)", ByteBufferUtil.EMPTY_BYTE_BUFFER);
        execute("INSERT INTO %s (k) VALUES (3)");
        checkValuesWithoutTerms();
        // with the empty n, the segment doesn't record the rows with a value, like those that earlier JA versions wrote
        flush();
        checkValuesWithoutTerms();
        FormatJAParityTest.compactWithMode(this, savedMode);
        checkValuesWithoutTerms();
    }

    private void checkValuesWithoutTerms() throws Throwable
    {
        // a query of stopwords has no terms
        assertEmpty(execute("SELECT k FROM %s WHERE body : 'the'"));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body : 'the')"), row(1), row(2), row(3));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body : 'the cat')"), row(1), row(3));
        for (String column : List.of("body", "n"))
        {
            assertRows(execute("SELECT k FROM %s WHERE " + column + " IS NULL"), row(3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + column + " IS NOT NULL"), row(1), row(2));
        }
        assertRows(execute("SELECT k FROM %s ORDER BY n NULLS FIRST LIMIT 10"), row(3), row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY n NULLS LAST LIMIT 10"), row(1), row(3));
    }

    @Test
    public void testRejectedNullPredicates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, n int, v vector<float, 2>, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, n) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (k, c) VALUES (1, 2)");
        for (String predicate : List.of("IS NULL", "IS NOT NULL"))
        {
            for (String column : List.of("k", "c"))
                assertInvalidMessage("Unsupported restriction: " + column + ' ' + predicate,
                                     "SELECT * FROM %s WHERE " + column + ' ' + predicate + " ALLOW FILTERING");
            for (String column : List.of("s", "n", "v"))
                assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                                     "SELECT * FROM %s WHERE " + column + ' ' + predicate);
            assertInvalidMessage("Unsupported restriction: n " + predicate, "UPDATE %s SET n = 1 WHERE k = 1 AND c = 1 AND n " + predicate);
            assertInvalidMessage("Unsupported restriction: n " + predicate, "DELETE FROM %s WHERE k = 1 AND c = 1 AND n " + predicate);
        }
        assertRows(execute("SELECT c FROM %s WHERE n IS NULL ALLOW FILTERING"), row(2));
        assertRows(execute("SELECT c FROM %s WHERE n IS NOT NULL ALLOW FILTERING"), row(1));

        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, "SELECT * FROM %s WHERE n = 1 AND s IS NULL");
    }

    @Test
    public void testMaterializedViewNotNull() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, x int)");
        assertThatThrownBy(() -> createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s " +
                                            "WHERE n IS NOT NULL AND k IS NOT NULL AND x IS NULL PRIMARY KEY (n, k)"))
            .hasStackTraceContaining("Unsupported restriction: x IS NULL");
        createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE n IS NOT NULL AND k IS NOT NULL PRIMARY KEY (n, k)");
        execute("INSERT INTO %s (k, n) VALUES (1, 10)");
        execute("INSERT INTO %s (k, x) VALUES (2, 20)");
        assertRows(execute("SELECT n, k FROM " + KEYSPACE + '.' + currentView()), row(10, 1));
    }

    @Test
    public void testRejectedNullPlacement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, n int, x int, body text, v vector<float, 2>, PRIMARY KEY (k, c))");
        for (String column : List.of("c", "s", "n", "v"))
            createIndex("CREATE INDEX ON %s (" + column + ") USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (String nulls : List.of(" NULLS FIRST", " NULLS LAST"))
        {
            for (String column : List.of("k", "c"))
                assertInvalidMessage("NULLS FIRST and NULLS LAST are not supported on PRIMARY KEY column " + column,
                                     "SELECT * FROM %s ORDER BY " + column + nulls + " LIMIT 1");
            assertInvalidMessage("NULLS FIRST and NULLS LAST require an indexed regular column",
                                 "SELECT * FROM %s ORDER BY s" + nulls + " LIMIT 1");
            for (String column : List.of("x", "body"))
                assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, column),
                                     "SELECT * FROM %s ORDER BY " + column + nulls + " LIMIT 1");
            for (String ordering : List.of("v ANN OF [1, 1]", "body BM25 OF 'red'"))
                assertInvalidThrowMessage("NULLS FIRST and NULLS LAST require a scalar ordering", SyntaxException.class,
                                          "SELECT * FROM %s ORDER BY " + ordering + nulls + " LIMIT 1");
        }
    }

    @Test
    public void testRejectedNegatedMatch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c text, n text, x text, tags set<text>, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        for (String column : List.of("c", "tags"))
            createIndex("CREATE INDEX ON %s (" + column + ") USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertInvalidMessage(String.format(AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, "c"),
                             "SELECT * FROM %s WHERE NOT (c : 'red')");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_ANALYZER_MATCHES_MESSAGE, "n"),
                             "SELECT * FROM %s WHERE NOT (n : 'red') ALLOW FILTERING");
        assertInvalidMessage("Collection column 'tags' (set<text>) cannot be restricted by a 'NOT :' relation",
                             "SELECT * FROM %s WHERE NOT (tags : 'red') ALLOW FILTERING");
        assertInvalidMessage("NOT : restriction is only supported on properly indexed columns. NOT (x : 'red') is not valid.",
                             "SELECT * FROM %s WHERE NOT (x : 'red') ALLOW FILTERING");
    }
}
