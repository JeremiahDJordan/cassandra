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
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

public class NegatedPatternsTest extends SAITester.Versioned
{
    private static final List<String> PLAIN_PATTERNS = List.of("LIKE 'ab%%'", "LIKE '%%c'", "LIKE '%%ab%%'", "LIKE 'abc'", "LIKE 'a_c'",
                                                               "LIKE 'a\\_c' ESCAPE '\\'", "REGEX 'ab[cd]'", "RLIKE '.*'",
                                                               "FUZZY 'abc'~0", "FUZZY 'abc'~1", "FUZZY 'abc'");
    private static final List<String> TOKEN_PATTERNS = List.of("TOKEN_LIKE '_%%'", "TOKEN_LIKE 'sho%%'", "TOKEN_LIKE 'SHO_'", "TOKEN_LIKE 'red'",
                                                               "TOKEN_REGEX '.*'", "TOKEN_REGEX ''", "TOKEN_REGEX 'red?'", "TOKEN_REGEX 'sho.*'",
                                                               "TOKEN_RLIKE 'SH.*'", "TOKEN_REGEX 'r[ea]d'",
                                                               "TOKEN_FUZZY 'SHEO'~0", "TOKEN_FUZZY 'SHEO'~1", "TOKEN_FUZZY 'sheo'~2",
                                                               "FUZZY 'SHEO'~0", "FUZZY 'SHEO'~1", "FUZZY 'sheo'~2");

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

    private void createItems() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, raw text, body text, n int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        insert(1, "abc", "Red shoe");
        insert(2, "abd", "blue shoes");
        insert(3, "xab", "!!!");
        insert(4, "a_c", "");
        insert(5, "", "hat");
        execute("INSERT INTO %s (k, n) VALUES (6, 0)");
        insert(7, "a%c", "red hat");
    }

    private void insert(int k, String v, String body) throws Throwable
    {
        execute("INSERT INTO %s (k, v, raw, body, n) VALUES (?, ?, ?, ?, ?)", k, v, v, body, k % 2);
    }

    @Test
    public void testPlainPatterns() throws Throwable
    {
        createItems();
        beforeAndAfterFlush(() -> {
            for (String column : List.of("v", "raw"))
            {
                assertNegation(column, "LIKE 'ab%%'", 3, 4, 5, 6, 7);
                assertNegation(column, "LIKE '%%bc'", 2, 3, 4, 5, 6, 7);
                assertNegation(column, "LIKE '%%ab%%'", 4, 5, 6, 7);
                assertNegation(column, "LIKE 'abc'", 2, 3, 4, 5, 6, 7);
                assertNegation(column, "LIKE 'a_c'", 2, 3, 5, 6);
                assertNegation(column, "LIKE 'a\\_c' ESCAPE '\\'", 1, 2, 3, 5, 6, 7);
                assertNegation(column, "LIKE 'a!%%%%' ESCAPE '!'", 1, 2, 3, 4, 5, 6);
                assertNegation(column, "REGEX 'ab[cd]'", 3, 4, 5, 6, 7);
                assertNegation(column, "RLIKE '.*'", 6);
                assertNegation(column, "REGEX ''", 1, 2, 3, 4, 6, 7);
                assertNegation(column, "FUZZY 'abc'~0", 2, 3, 4, 5, 6, 7);
                assertNegation(column, "FUZZY 'abc'~1", 3, 5, 6);
                assertNegation(column, "FUZZY 'abc'", 5, 6);
            }
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v NOT LIKE ? ESCAPE ?", "a!_c", "!"),
                                    row(1), row(2), row(3), row(5), row(6), row(7));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (v REGEX ?)", "a.*"), row(3), row(5), row(6));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (v FUZZY ?~?)", "abc", 1), row(3), row(5), row(6));
        });
    }

    private void assertNegation(String column, String pattern, Integer... keys) throws Throwable
    {
        String filtering = column.equals("raw") ? " ALLOW FILTERING" : "";
        assertSelects("NOT (" + column + ' ' + pattern + ')' + filtering, keys);
        if (pattern.startsWith("LIKE"))
            assertSelects(column + " NOT " + pattern + filtering, keys);
    }

    @Test
    public void testTokenPatterns() throws Throwable
    {
        createItems();
        beforeAndAfterFlush(() -> {
            // the rows without an indexed term
            assertNegation("body", "TOKEN_LIKE '_%%'", 3, 4, 6);
            assertNegation("body", "TOKEN_LIKE 'sho%%'", 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_LIKE 'SHO_'", 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_LIKE 'red'", 2, 3, 4, 5, 6);
            assertNegation("body", "TOKEN_LIKE 'sh!_%%' ESCAPE '!'", 1, 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_REGEX '.*'", 3, 4, 6);
            assertNegation("body", "TOKEN_REGEX ''", 1, 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_REGEX 'hat?'", 1, 2, 3, 4, 6);
            assertNegation("body", "TOKEN_REGEX 'sho.*'", 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_RLIKE 'SHO.*'", 1, 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_FUZZY 'SHEO'~0", 1, 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_FUZZY 'SHEO'~1", 2, 3, 4, 5, 6, 7);
            assertNegation("body", "TOKEN_FUZZY 'sheo'~2", 3, 4, 5, 6, 7);
            assertNegation("body", "FUZZY 'SHEO'~0", 1, 2, 3, 4, 5, 6, 7);
            assertNegation("body", "FUZZY 'SHEO'~1", 2, 3, 4, 5, 6, 7);
            assertNegation("body", "FUZZY 'sheo'~2", 3, 4, 5, 6, 7);
        });
    }

    @Test
    public void testCombinedRestrictions() throws Throwable
    {
        createItems();
        beforeAndAfterFlush(() -> {
            assertSelects("n = 1 AND NOT (v LIKE 'ab%%')", 3, 5, 7);
            assertSelects("n = 0 AND NOT (body TOKEN_LIKE '_%%')", 4, 6);
            assertSelects("v LIKE 'a%%' AND v NOT LIKE '%%c'", 2);
            assertSelects("v NOT LIKE 'ab%%' AND v NOT LIKE 'x%%' AND v IS NOT NULL", 4, 5, 7);
            assertSelects("NOT (v REGEX 'ab.') AND NOT (v FUZZY 'abc'~1)", 3, 5, 6);
            assertSelects("v > 'a' AND v NOT LIKE 'ab%%' AND v < 'b'", 4, 7);
            assertSelects("v != 'abc' AND NOT (v LIKE '%%d')", 3, 4, 5, 7);
            assertSelects("body : 'red' AND NOT (body TOKEN_LIKE 'sh%%')", 7);
            assertSelects("body : 'red' AND NOT (body TOKEN_REGEX 'sh.*')", 7);
            assertSelects("body TOKEN_LIKE 'h%%' AND NOT (body TOKEN_FUZZY 'rde'~1)", 5);
            assertSelects("body TOKEN_LIKE 'h%%' AND NOT (body FUZZY 'rde'~1)", 5);
            assertSelects("v = 'xab' OR NOT (body TOKEN_LIKE '_%%')", 3, 4, 6);
            assertSelects("v NOT LIKE 'a%%' OR NOT (v LIKE '%%c')", 2, 3, 5, 6);
            assertSelects("(NOT (v LIKE 'a%%') OR n = 0) AND body IS NOT NULL", 2, 3, 4, 5);
            assertSelects("k = 6 AND v NOT LIKE 'a%%'", 6);
            assertSelects("n = 1 AND NOT (raw LIKE 'ab%%') ALLOW FILTERING", 3, 5, 7);
        });
    }

    @Test
    public void testOrderBy() throws Throwable
    {
        createItems();
        beforeAndAfterFlush(() -> {
            assertOrdered("v NOT LIKE 'ab%%' ORDER BY v", 5, 7, 4, 3);
            assertOrdered("v NOT LIKE 'ab%%' ORDER BY v NULLS FIRST", 6, 5, 7, 4, 3);
            assertOrdered("NOT (v REGEX 'ab.') ORDER BY v DESC NULLS LAST", 3, 4, 7, 5, 6);
            assertOrdered("NOT (v FUZZY 'abc'~1) ORDER BY v NULLS LAST", 5, 3, 6);
            assertOrdered("NOT (body TOKEN_LIKE '_%%') ORDER BY v DESC", 3, 4);
            assertOrdered("NOT (body TOKEN_LIKE '_%%') ORDER BY v DESC NULLS FIRST", 6, 3, 4);
            assertOrdered("NOT (body TOKEN_LIKE 'sh%%') ORDER BY body BM25 OF 'red'", 7);
            assertOrdered("NOT (body TOKEN_REGEX 'sh.*') ORDER BY body BM25 OF 'red'", 7);
            assertOrdered("NOT (body TOKEN_FUZZY 'sheo'~1) ORDER BY body BM25 OF 'red'", 7);
        });
    }

    @Test
    public void testFacets() throws Throwable
    {
        createItems();
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT FACET(QUERIES (v NOT LIKE 'abc', NOT (raw FUZZY 'abc'~0) AS raw, NOT (v REGEX 'ab.') AS regex, " +
                               "NOT (body TOKEN_LIKE '_%%') AS empty, NOT (body TOKEN_REGEX '.*') AS tregex, NOT (body TOKEN_FUZZY 'rde'~1) AS tfuzzy)) FROM %s"),
                       row("queries", "NOT (v LIKE 'abc')", 6L), row("queries", "raw", 6L), row("queries", "regex", 5L),
                       row("queries", "tfuzzy", 5L), row("queries", "empty", 3L), row("queries", "tregex", 3L));
            assertRows(execute("SELECT FACET(n) FROM %s WHERE NOT (body TOKEN_LIKE '_%%')"), row("n", "0", 2L), row("n", "1", 1L));
        });
    }

    @Test
    public void testUpdatesAndCompactions() throws Throwable
    {
        createItems();
        checkComplements(1, 2, 3, 4, 5, 6, 7);
        flush();
        checkComplements(1, 2, 3, 4, 5, 6, 7);

        // values that start or stop to match, in another source than the ones they replace
        insert(1, "zzz", "!!!");
        execute("UPDATE %s SET v = 'abc', raw = 'abc', body = 'shoe' WHERE k = 6");
        insert(8, "abc", "one shoe");
        insert(9, "x", "hat");
        checkUpdated();
        flush();
        checkUpdated();

        execute("DELETE v, raw, body FROM %s WHERE k = 2");
        execute("DELETE FROM %s WHERE k = 5");
        checkDeleted();
        flush();
        checkDeleted();
        for (long lastSegmentRowId : new long[]{ -1L, 2L })
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastSegmentRowId);
            FormatJAParityTest.compactWithMode(this, savedMode);
            checkDeleted();
        }
    }

    private void checkUpdated() throws Throwable
    {
        assertSelects("v NOT LIKE 'ab%%'", 1, 3, 4, 5, 7, 9);
        assertSelects("NOT (body TOKEN_LIKE '_%%')", 1, 3, 4);
        checkComplements(1, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    private void checkDeleted() throws Throwable
    {
        assertSelects("v NOT LIKE 'ab%%'", 1, 2, 3, 4, 7, 9);
        assertSelects("NOT (body TOKEN_LIKE '_%%')", 1, 2, 3, 4);
        checkComplements(1, 2, 3, 4, 6, 7, 8, 9);
    }

    /**
     * Checks that each negation selects the live rows that the pattern doesn't.
     */
    private void checkComplements(Integer... liveKeys) throws Throwable
    {
        for (String pattern : PLAIN_PATTERNS)
        {
            checkComplement("v " + pattern, "", liveKeys);
            checkComplement("raw " + pattern, " ALLOW FILTERING", liveKeys);
        }
        for (String pattern : TOKEN_PATTERNS)
            checkComplement("body " + pattern, "", liveKeys);
    }

    private void checkComplement(String pattern, String suffix, Integer... liveKeys) throws Throwable
    {
        Set<Integer> keys = new TreeSet<>(List.of(liveKeys));
        for (UntypedResultSet.Row row : execute("SELECT k FROM %s WHERE " + pattern + suffix))
            keys.remove(row.getInt("k"));
        assertSelects("NOT (" + pattern + ')' + suffix, keys.toArray(new Integer[0]));
    }

    @Test
    public void testExpiry() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, raw text, body text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k) VALUES (1)");
        execute("UPDATE %s USING TTL 10000 SET v = 'abc', raw = 'abc', body = 'red' WHERE k = 1");
        long now = FBUtilities.nowInSeconds();
        beforeAndAfterFlush(() -> {
            for (String restriction : List.of("NOT (v LIKE 'ab%%')", "v NOT LIKE 'abc'", "NOT (v REGEX 'a.*')", "NOT (v FUZZY 'abd'~1)",
                                              "NOT (body TOKEN_LIKE '_%%')", "NOT (body TOKEN_REGEX '.*')", "NOT (body TOKEN_FUZZY 'rde'~1)",
                                              "NOT (body FUZZY 'rde'~1)", "NOT (raw LIKE '%%c') ALLOW FILTERING"))
            {
                assertRowCount(executeAt(now, "SELECT k FROM %s WHERE " + restriction), 0);
                assertRowCount(executeAt(now + 20000, "SELECT k FROM %s WHERE " + restriction), 1);
            }
        });
    }

    private UntypedResultSet executeAt(long nowInSec, String query)
    {
        return QueryProcessor.executeInternalWithNowInSec(formatQuery(query), nowInSec);
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s text static, raw text static, v text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (s) USING 'sai'");
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        execute("INSERT INTO %s (k, c, s, raw, v) VALUES (1, 1, 'abc', 'abc', 'x')");
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 'abc')");
        execute("INSERT INTO %s (k, c) VALUES (2, 2)");
        // only a static row
        execute("INSERT INTO %s (k, s, raw) VALUES (3, 'x', 'x')");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE s NOT LIKE 'ab%%'"), row(2, 1), row(2, 2), row(3, null));
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE raw NOT LIKE 'ab%%' ALLOW FILTERING"), row(2, 1), row(2, 2), row(3, null));
            assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE v NOT LIKE 'ab%%'"), row(1, 1), row(2, 2));
        });
    }

    /**
     * A flushed index leaves out the matches of the pattern without reading their rows.
     */
    @Test
    public void testMatchesAreNotRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int c = 0; c < 50; c++)
            execute("INSERT INTO %s (k, c, v, body) VALUES (1, ?, ?, ?)", c, c == 7 ? "x" : "item" + c, c == 7 ? "!!!" : "red shoe");
        flush();

        for (String restriction : List.of("NOT (v LIKE 'item%%')", "NOT (v LIKE '%%tem%%')", "NOT (v REGEX 'item[0-9]+')",
                                          "NOT (body TOKEN_LIKE '_%%')", "NOT (body TOKEN_REGEX '.*')", "NOT (body TOKEN_FUZZY 'sheo'~1)",
                                          "NOT (body FUZZY 'sheo'~1)"))
        {
            long fetched = rowsFetched();
            assertRows(execute("SELECT c FROM %s WHERE " + restriction), row(7));
            assertEquals(restriction, 1, rowsFetched() - fetched);
        }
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
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c text, v text, raw text, body text, b blob, tags set<text>, PRIMARY KEY (k, c))");
        for (String column : List.of("c", "v", "tags"))
            createIndex("CREATE INDEX ON %s (" + column + ") USING 'sai'");
        createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String select = "SELECT k FROM %s WHERE ";
        for (String column : List.of("k", "c"))
        {
            assertInvalidMessage("NOT LIKE is not supported on primary key column " + column, select + column + " NOT LIKE 'a%%' ALLOW FILTERING");
            assertInvalidMessage("NOT REGEX is not supported on primary key column " + column, select + "NOT (" + column + " REGEX 'a') ALLOW FILTERING");
            assertInvalidMessage("NOT TOKEN_REGEX is not supported on primary key column " + column, select + "NOT (" + column + " TOKEN_REGEX 'a') ALLOW FILTERING");
            assertInvalidMessage("NOT TOKEN_FUZZY is not supported on primary key column " + column, select + "NOT (" + column + " TOKEN_FUZZY 'a') ALLOW FILTERING");
            assertInvalidMessage("NOT FUZZY is not supported on primary key column " + column,
                                 "SELECT FACET(QUERIES (NOT (" + column + " FUZZY 'a'))) FROM %s");
        }
        assertInvalidMessage("Collection column 'tags' (set<text>) cannot be restricted by a 'NOT LIKE' relation", select + "tags NOT LIKE 'a%%'");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_LIKE_MESSAGE, "body"), select + "NOT (body LIKE 'a%%') ALLOW FILTERING");
        assertInvalidMessage("NOT REGEX is not supported on column body", select + "NOT (body REGEX 'a') ALLOW FILTERING");
        assertInvalidMessage("NOT REGEX requires a text or ascii column", select + "NOT (b REGEX 0x00) ALLOW FILTERING");
        assertInvalidMessage("NOT TOKEN_LIKE requires an analyzed text index on v", select + "NOT (v TOKEN_LIKE 'a%%')");
        assertInvalidMessage("NOT TOKEN_REGEX requires an analyzed text index on v. Use REGEX to match whole values.", select + "NOT (v TOKEN_REGEX 'a.*')");
        assertInvalidMessage("NOT TOKEN_FUZZY requires an analyzed text index on v. Use FUZZY to match whole values.", select + "NOT (v TOKEN_FUZZY 'a'~1)");
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, select + "raw NOT LIKE 'a%%'");

        // the patterns are checked as those of the restrictions that they negate
        assertInvalidMessage("LIKE value can't be empty", select + "v NOT LIKE '%%'");
        assertInvalidMessage("TOKEN_LIKE value can't be empty", select + "NOT (body TOKEN_LIKE '%%')");
        assertInvalidMessage("invalid range", select + "NOT (v REGEX '[z-a]')");
        assertInvalidMessage("invalid range", select + "NOT (body TOKEN_REGEX '[z-a]')");
        assertInvalidMessage("The edit limit must be between 0 and 2", select + "NOT (v FUZZY 'a'~3)");
        assertInvalidMessage("The edit limit must be between 0 and 2", select + "NOT (body TOKEN_FUZZY 'a'~3)");
        assertInvalidMessage("FUZZY requires a single analyzed term", select + "NOT (body FUZZY 'red shoe')");
        assertInvalidMessage("TOKEN_FUZZY requires a single analyzed term", select + "NOT (body TOKEN_FUZZY 'red shoe')");
        assertInvalidMessage("Invalid pattern for LIKE '%<term>' restriction on column v", select + "v NOT LIKE ?", '%' + "ab".repeat(10000));
        assertInvalidMessage("Invalid null or unset value for NOT LIKE on column v", select + "v NOT LIKE ?", (Object) null);

        assertInvalid("DELETE FROM %s WHERE k = 'a' AND c = 'a' AND v NOT LIKE 'a%%'");
        for (String restriction : List.of("NOT (tags CONTAINS LIKE 'a%%')", "NOT (v LIKE 'a%%' AND v LIKE 'b%%')",
                                          "v NOT REGEX 'a'", "body NOT TOKEN_REGEX 'a'", "body NOT TOKEN_FUZZY 'a'"))
            assertInvalidThrow(SyntaxException.class, select + restriction);
    }

    private void assertSelects(String where, Integer... keys) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + where), rows(keys));
        assertRows(execute("SELECT count(*) FROM %s WHERE " + where), row((long) keys.length));
    }

    private void assertOrdered(String query, Integer... keys) throws Throwable
    {
        assertRows(execute("SELECT k FROM %s WHERE " + query + " LIMIT 10"), rows(keys));
        assertRows(execute("SELECT k FROM %s WHERE " + query + " LIMIT 1"), row(keys[0]));
    }

    private static Object[][] rows(Integer... keys)
    {
        List<Object[]> rows = new ArrayList<>(keys.length);
        for (Integer key : keys)
            rows.add(row(key));
        return rows.toArray(new Object[0][]);
    }
}
