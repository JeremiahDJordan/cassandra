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

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

/**
 * Tests ORDER BY (column ^ weight, ...) BM25 OF.
 */
public class MultiColumnBM25Test extends SAITester.Versioned
{
    private static final String OR = " WITH bm25_options = {'operator': 'OR'}";

    private StorageCompatibilityMode savedMode;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    @BeforeClass
    public static void setUpMetrics() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
    }

    @Before
    public void setMode()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void restoreMode()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private void createDocuments()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, summary text, category int, plain text)");
        disableCompaction();
        for (String column : new String[]{ "title", "body", "summary" })
            createIndex("CREATE CUSTOM INDEX " + column + "_idx ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX category_idx ON %s(category) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX plain_idx ON %s(plain) USING 'StorageAttachedIndex'");
    }

    /**
     * Runs the checks on the memtable, on its sstable and on a compacted sstable of several segments.
     */
    private void checkEverywhere(CheckedFunction check) throws Throwable
    {
        check.apply();
        flush();
        check.apply();
        SegmentBuilder.updateLastValidSegmentRowId(2L);
        FormatJAParityTest.compactWithMode(this, savedMode);
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        check.apply();
    }

    private void assertRanking(String clauses, int... keys) throws Throwable
    {
        Object[][] rows = new Object[keys.length][];
        for (int i = 0; i < keys.length; i++)
            rows[i] = row(keys[i]);
        assertRows(execute("SELECT k FROM %s " + clauses), rows);
    }

    private void assertSelected(String clauses, int... keys) throws Throwable
    {
        Object[][] rows = new Object[keys.length][];
        for (int i = 0; i < keys.length; i++)
            rows[i] = row(keys[i]);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s " + clauses), rows);
    }

    @Test
    public void testWeights() throws Throwable
    {
        createDocuments();
        execute("INSERT INTO %s (k, title, body, summary) VALUES (1, 'red shoe', 'blue hat', 'blue hat')");
        execute("INSERT INTO %s (k, title, body, summary) VALUES (2, 'blue hat', 'red shoe', 'blue hat')");
        execute("INSERT INTO %s (k, title, body, summary) VALUES (3, 'blue hat', 'blue hat', 'red shoe')");
        execute("INSERT INTO %s (k, title, body, summary) VALUES (4, 'blue hat', 'blue hat', 'blue hat')");
        execute("INSERT INTO %s (k, title, body, summary) VALUES (5, 'red shoe', 'red shoe', 'red shoe')");

        checkEverywhere(() -> {
            assertRanking("ORDER BY (title ^ 3.0, body ^ 2, summary) BM25 OF 'red shoe' LIMIT 10", 5, 1, 2, 3);
            assertRanking("ORDER BY (title ^ 0.5, body, summary ^ 2.5e0) BM25 OF 'red shoe' LIMIT 10", 5, 3, 2, 1);
            assertRanking("ORDER BY (summary, body ^ 2.0, title ^ 0.5) BM25 OF 'red shoe' LIMIT 3", 5, 2, 3);
            assertSelected("ORDER BY (title, body, summary) BM25 OF 'red shoe' LIMIT 10", 1, 2, 3, 5);
            assertRanking("ORDER BY (title, body, summary) BM25 OF 'red shoe' LIMIT 1", 5);
            assertSelected("ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 10", 1, 2, 5);
        });
    }

    @Test
    public void testSingleColumn() throws Throwable
    {
        createDocuments();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'x')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'red shoe', 'x')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'red shoe with laces', 'x')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'x', 'red shoe')");

        checkEverywhere(() -> {
            for (String column : new String[]{ "title", "(title)", "(title ^ 1)", "(title ^ 2.0)" })
            {
                assertRanking("ORDER BY " + column + " BM25 OF 'red shoe' LIMIT 10", 2, 3);
                assertRanking("ORDER BY " + column + " BM25 OF 'red' LIMIT 10", 1, 2, 3);
                assertRanking("ORDER BY " + column + " BM25 OF 'red shoe' LIMIT 10" + OR, 2, 3, 1);
            }
        });
    }

    @Test
    public void testFiveColumns() throws Throwable
    {
        String[] columns = { "a", "b", "c", "d", "e" };
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a text, b text, c text, d text, e text)");
        disableCompaction();
        for (String column : columns)
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // the row k has the term in k of the columns
        for (int k = 0; k <= columns.length; k++)
        {
            execute("INSERT INTO %s (k, a, b, c, d, e) VALUES (?, 'x', 'x', 'x', 'x', 'x')", k);
            for (int i = 0; i < k; i++)
                execute("UPDATE %s SET " + columns[i] + " = 'red' WHERE k = ?", k);
        }

        checkEverywhere(() -> {
            assertRanking("ORDER BY (a ^ 0.2, b, c, d, e) BM25 OF 'red' LIMIT 10", 5, 4, 3, 2, 1);
            assertRanking("ORDER BY (e ^ 100, d ^ 0.01, c ^ 0.01, b ^ 0.01, a ^ 0.01) BM25 OF 'red' LIMIT 2", 5, 4);
        });
    }

    @Test
    public void testOperators() throws Throwable
    {
        createDocuments();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'shoe')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'red shoe', 'x')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'red', 'red')");
        execute("INSERT INTO %s (k, body) VALUES (4, 'lace')");
        execute("INSERT INTO %s (k, title, body) VALUES (5, 'red', 'shoe lace')");
        execute("INSERT INTO %s (k, title, body) VALUES (6, 'x', 'x')");

        checkEverywhere(() -> {
            String query = "ORDER BY (title, body) BM25 OF 'red shoe lace' LIMIT 10";
            assertRanking(query, 5);
            assertRanking(query + " WITH bm25_options = {'operator': 'AND'}", 5);
            assertSelected(query + OR, 1, 2, 3, 4, 5);
            assertSelected(query + " WITH bm25_options = {'minimum_should_match': '2'}", 1, 2, 5);
            assertSelected(query + " WITH bm25_options = {'minimum_should_match': '70%%'}", 1, 2, 5);
            assertRanking(query + " WITH bm25_options = {'minimum_should_match': '4'}");
            assertSelected(query.replace("red shoe lace", "red shoe"), 1, 2, 5);
            for (String options : new String[]{ "", OR })
            {
                assertSelected(query.replace("red shoe lace", "red") + options, 1, 2, 3, 5);
                assertRanking(query.replace("red shoe lace", "missing") + options);
            }
            assertRanking(query.replace("red shoe lace", "red missing"));
        });
    }

    /**
     * The terms that different analyzers make of the query are searched as a set for each analyzer.
     */
    @Test
    public void testDifferentAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text, code text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'english'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(code) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'running shoes', 'x')");
        execute("INSERT INTO %s (k, title, body) VALUES (2, 'x', 'running shoes')");
        execute("INSERT INTO %s (k, title, body) VALUES (3, 'run', 'shoes')");
        execute("INSERT INTO %s (k, title, body) VALUES (4, 'x', 'run shoe')");
        execute("INSERT INTO %s (k, code) VALUES (5, 'Running Shoes')");

        checkEverywhere(() -> {
            String query = "ORDER BY (title, body, code) BM25 OF 'running shoes' LIMIT 10";
            assertSelected(query, 1, 2, 5);
            assertSelected(query + OR, 1, 2, 3, 5);
            // the analyzers of title and body make the same terms of this query
            assertSelected("ORDER BY (title, body) BM25 OF 'run shoe' LIMIT 10", 1, 4);
            // the analyzer of title drops the whole query
            execute("INSERT INTO %s (k, title, body) VALUES (6, 'the', 'the')");
            assertRanking("ORDER BY (title, body) BM25 OF 'the' LIMIT 10", 6);
            execute("DELETE FROM %s WHERE k = 6");
        });
    }

    @Test
    public void testFilters() throws Throwable
    {
        createDocuments();
        Object[][] documents = { row(1, "red shoe", "x", 1, "a"),
                                 row(2, "red", "shoe", 2, "b"),
                                 row(3, "x", "red shoe", 1, "c"),
                                 row(4, "red hat", "red shoe", 1, null),
                                 row(5, "blue shoe", "x", 1, "a") };
        for (Object[] document : documents)
            execute("INSERT INTO %s (k, title, body, category, plain) VALUES (?, ?, ?, ?, ?)", document);

        checkEverywhere(() -> {
            for (String hint : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
            {
                String order = " ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 10" + hint;
                assertSelected("WHERE category = 1" + order, 1, 3, 4);
                assertSelected("WHERE category = 1 AND plain != 'c'" + order, 1);
                assertSelected("WHERE category = 2 OR plain = 'c'" + order, 2, 3);
                assertSelected("WHERE title : 'hat'" + order, 4);
                assertSelected("WHERE body : 'red' AND category = 1" + order, 3, 4);
                assertSelected("WHERE title : 'red' AND body : 'shoe'" + order, 2, 4);
                assertSelected("WHERE title : 'hat' OR body : 'x'" + order, 1, 4);
                assertSelected("WHERE plain IS NOT NULL" + order, 1, 2, 3);
                assertSelected("WHERE title IS NOT NULL AND summary IS NULL" + order, 1, 2, 3, 4);
                assertSelected("WHERE NOT (title : 'hat')" + order, 1, 2, 3);
                assertSelected("WHERE k = 3" + order, 3);
                assertSelected("WHERE category = 7" + order);
            }
            assertRanking("WHERE category = 1 ORDER BY (title, body ^ 5) BM25 OF 'red shoe' LIMIT 3", 4, 3, 1);
        });
    }

    /**
     * The columns of the rows are in different sstables and the memtable, some of them overwritten or deleted.
     */
    @Test
    public void testSplitRows() throws Throwable
    {
        createDocuments();
        // 1: both terms are in the older title, and the newer body has none
        execute("INSERT INTO %s (k, title, body, category) VALUES (1, 'red shoe', 'red shoe', 1)");
        // 2: the terms are in columns of different sstables
        execute("INSERT INTO %s (k, title, category) VALUES (2, 'red', 1)");
        // 3: the row is deleted, then has one of the terms
        execute("INSERT INTO %s (k, title, body, category) VALUES (3, 'red shoe', 'red shoe', 1)");
        // 4: the title is deleted
        execute("INSERT INTO %s (k, title, body, category) VALUES (4, 'red', 'shoe', 1)");
        // 5: the older values have no term
        execute("INSERT INTO %s (k, title, body, category) VALUES (5, 'x', 'x', 1)");
        // 6: the row is deleted
        execute("INSERT INTO %s (k, title, body, category) VALUES (6, 'red shoe', 'red shoe', 1)");
        flush();
        execute("UPDATE %s SET body = 'x' WHERE k = 1");
        execute("UPDATE %s SET body = 'shoe' WHERE k = 2");
        execute("DELETE FROM %s WHERE k = 3");
        execute("DELETE title FROM %s WHERE k = 4");
        execute("UPDATE %s SET body = 'red shoe' WHERE k = 5");
        flush();
        execute("UPDATE %s SET title = 'red shoe' WHERE k = 5");
        execute("INSERT INTO %s (k, body, category) VALUES (3, 'shoe', 1)");
        execute("DELETE FROM %s WHERE k = 6");
        // 7: the title expired, and the older one is red shoe too
        execute("INSERT INTO %s (k, title, body, category) VALUES (7, 'red shoe', 'red shoe', 1)");
        execute("UPDATE %s USING TTL 1 SET title = 'red shoe' WHERE k = 7");
        // 8: both columns expired
        execute("INSERT INTO %s (k, category) VALUES (8, 1)");
        execute("UPDATE %s USING TTL 1 SET title = 'red shoe', body = 'red shoe' WHERE k = 8");
        Thread.sleep(2000);

        checkEverywhere(() -> {
            for (String filter : new String[]{ "", "WHERE category = 1 " })
            {
                String query = filter + "ORDER BY (title, body) BM25 OF 'red shoe' LIMIT ";
                assertRanking(query + 1, 5);
                assertSelected(query + 10, 1, 2, 5, 7);
                assertSelected(query + 10 + OR, 1, 2, 3, 4, 5, 7);
                assertRanking(query.replace("title, body", "body ^ 100, title") + 1, 5);
            }
        });
    }

    /**
     * The scores of a row whose columns are in several sstables add up, however many rows have a higher score in one of
     * their columns.
     */
    @Test
    public void testSplitRowBeatsRowsWithHigherParts() throws Throwable
    {
        createDocuments();
        for (int k = 0; k < 50; k++)
            execute("INSERT INTO %s (k, title, body, summary) VALUES (?, 'red', 'x y', 'x y')", k);
        execute("INSERT INTO %s (k, title) VALUES (100, 'red filler filler')");
        flush();
        for (int k = 50; k < 100; k++)
            execute("INSERT INTO %s (k, title, body, summary) VALUES (?, 'x y', 'red', 'x y')", k);
        execute("INSERT INTO %s (k, body) VALUES (100, 'red filler filler')");
        flush();
        execute("INSERT INTO %s (k, summary) VALUES (100, 'red filler filler')");

        assertRanking("ORDER BY (title, body, summary ^ 0.1) BM25 OF 'red' LIMIT 1", 100);
    }

    /**
     * The first rows of a limited query are those of a query that returns all the rows.
     */
    @Test
    public void testLimitAcrossSources() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, title text, body text, summary text, PRIMARY KEY (k, c))");
        disableCompaction();
        String[] columns = { "title", "body", "summary" };
        for (String column : columns)
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

        Random random = new Random(7);
        String[] words = { "red", "shoe", "lace", "blue", "hat", "x", "y", "z" };
        for (int source = 0; source < 4; source++)
        {
            for (int i = 0; i < 300; i++)
            {
                StringBuilder text = new StringBuilder();
                for (int w = random.nextInt(12); w >= 0; w--)
                    text.append(words[random.nextInt(words.length)]).append(' ');
                int k = random.nextInt(20);
                int c = random.nextInt(20);
                if (random.nextInt(20) == 0)
                    execute("DELETE FROM %s WHERE k = ? AND c > ?", k, 15);
                else if (random.nextInt(10) == 0)
                    execute("DELETE " + columns[random.nextInt(3)] + " FROM %s WHERE k = ? AND c = ?", k, c);
                else
                    execute("UPDATE %s SET " + columns[random.nextInt(3)] + " = ? WHERE k = ? AND c = ?", text.toString(), k, c);
            }
            for (int k = 0; k < 20; k++)
                execute("UPDATE %s SET s = ? WHERE k = ?", k % 2, k);
            if (source < 3)
                flush();
        }

        checkEverywhere(() -> {
            for (String filter : new String[]{ "", "WHERE k = 3 ", "WHERE s = 1 ", "WHERE title : 'hat' " })
            {
                for (String options : new String[]{ "", OR, " WITH bm25_options = {'minimum_should_match': '2'}" })
                {
                    String query = "SELECT k, c FROM %s " + filter + "ORDER BY (title ^ 2.0, body, summary ^ 0.5) BM25 OF 'red shoe lace' LIMIT ";
                    Object[][] all = getRows(execute(query + 1000 + options));
                    for (int limit : new int[]{ 1, 7, 40 })
                        assertRows(execute(query + limit + options), Arrays.copyOf(all, Math.min(limit, all.length)));
                }
            }
        });
    }

    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, title text, body text, PRIMARY KEY (k, c))");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int k = 0; k < 3; k++)
            for (int c = 0; c < 4; c++)
                execute("INSERT INTO %s (k, c, title, body) VALUES (?, ?, 'red', ?)", k, c, "red" + " x".repeat(3 * c + k));

        checkEverywhere(() -> {
            assertRows(execute("SELECT k, c FROM %s ORDER BY (title, body) BM25 OF 'red' PER PARTITION LIMIT 1 LIMIT 10"),
                       row(0, 0), row(1, 0), row(2, 0));
            assertRows(execute("SELECT k, c FROM %s ORDER BY (title, body) BM25 OF 'red' PER PARTITION LIMIT 2 LIMIT 4"),
                       row(0, 0), row(1, 0), row(2, 0), row(0, 1));
        });
    }

    /**
     * A search whose best rows have their columns in one sstable only reads these rows.
     */
    @Test
    public void testReadsOnlyTheBestRows() throws Throwable
    {
        createDocuments();
        for (int k = 0; k < 200; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, ?, ?)", k, "red" + " x".repeat(k % 100), "shoe" + " x".repeat(k / 2));
        flush();

        assertEquals(5, execute("SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 5").size());
        waitForEquals(objectNameNoIndex("TotalKeysFetched", CQLTester.KEYSPACE, currentTable(), TableQueryMetrics.PerTable.METRIC_TYPE), 5);
    }

    @Test
    public void testBindMarkers() throws Throwable
    {
        createDocuments();
        execute("INSERT INTO %s (k, title, body, category) VALUES (1, 'red', 'x', 1)");
        execute("INSERT INTO %s (k, title, body, category) VALUES (2, 'x', 'red', 1)");

        checkEverywhere(() -> {
            String query = "SELECT k FROM %s ORDER BY (title ^ ?, body ^ ?) BM25 OF ? LIMIT ?";
            assertRows(execute(query, 2.0f, 1.0f, "red", 10), row(1), row(2));
            assertRows(execute(query, 1.0f, 2.0f, "red", 1), row(2));
            assertEmpty(execute(query, 1.0f, 2.0f, "missing", 10));
            assertRows(execute("SELECT k FROM %s ORDER BY (title, body ^ :weight) BM25 OF :query LIMIT 10", 3f, "red"), row(2), row(1));

            String filtered = query.replace("FROM %s", "FROM %s WHERE category = ?");
            assertRows(execute(filtered, 1, 1.0f, 2.0f, "red", 10), row(2), row(1));
            assertRows(execute(filtered, 1, 2.0f, 1.0f, "red", 1), row(1));
            assertEmpty(execute(filtered, 2, 1.0f, 2.0f, "red", 10));
        });

        for (Float weight : new Float[]{ 0f, -1f, Float.NaN, Float.POSITIVE_INFINITY, null })
            assertInvalidMessage("The weight of column title in ORDER BY BM25 must be a positive finite number",
                                 "SELECT k FROM %s ORDER BY (title ^ ?, body) BM25 OF 'red' LIMIT 1", weight);
        assertInvalidMessage("Unsupported null value", "SELECT k FROM %s ORDER BY (title, body) BM25 OF ? LIMIT 1", (Object) null);
        assertInvalidMessage("Unsupported unset value", "SELECT k FROM %s ORDER BY (title, body) BM25 OF ? LIMIT 1", unset());
        assertInvalidMessage("The weight of column title", "SELECT k FROM %s ORDER BY (title ^ ?, body) BM25 OF 'red' LIMIT 1", unset());
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createDocuments();
        String query = "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red' LIMIT 1";
        assertInvalidMessage("Column title cannot appear more than once in ORDER BY", query.replace("body", "title ^ 2"));
        assertInvalidMessage("Undefined column name", query.replace("body", "missing"));
        assertInvalidMessage("BM25 ordering on column category requires an analyzed index", query.replace("body", "category"));
        assertInvalidMessage("BM25 ordering on column plain requires an analyzed index", query.replace("body", "plain"));
        alterTable("ALTER TABLE %s ADD tags set<text>");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertInvalidMessage("BM25 ordering on column tags requires an analyzed index", query.replace("body", "tags"));
        assertInvalidMessage("BM25 ordering on column k requires an analyzed index", query.replace("title", "k"));
        for (String weight : new String[]{ "0", "-2", "0.0", "NaN", "-NaN", "Infinity", "-Infinity", "1e40", "1e-60" })
            assertInvalidMessage("The weight of column body in ORDER BY BM25 must be a positive finite number", query.replace("body", "body ^ " + weight));
        assertInvalidMessage("Invalid STRING constant", query.replace("body", "body ^ 'a'"));
        assertInvalidMessage("ordering is not supported", query.replace("LIMIT", "DESC LIMIT"));
        assertInvalidMessage("BM25 query must contain at least one term", query.replace("'red'", "''"));
        assertInvalidMessage("BM25 query must contain at least one term", query.replace("'red'", "'...'"));
        assertInvalidMessage("ORDER BY with ANN OF or BM25 OF doesn't support other ordering columns", query.replace("LIMIT", ", category LIMIT"));
        assertInvalidMessage("NULLS FIRST and NULLS LAST require a scalar ordering", query.replace("LIMIT", "NULLS LAST LIMIT"));
        assertInvalidMessage("BM25 ordering on column body requires an analyzed index", query + " WITH excluded_indexes = {body_idx}");
        assertInvalidMessage("FACET BY is not supported with ORDER BY BM25 on several columns", query + " FACET BY category");
    }

    @Test
    public void testNonRegularColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c text, s text static, title text, PRIMARY KEY (k, c))");
        for (String column : new String[]{ "c", "s", "title" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (String columns : new String[]{ "(title, %s)", "(%s, title)", "(%s ^ 2)" })
        {
            String query = "SELECT k FROM %s ORDER BY " + columns + " BM25 OF 'red' LIMIT 1";
            assertInvalidMessage("BM25 ordering on static column s is not supported", query.replace(columns, columns.replace("%s", "s")));
            assertInvalidMessage("BM25 ordering on clustering column c is not supported", query.replace(columns, columns.replace("%s", "c")));
        }
    }

    @Test
    public void testAsciiColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a ascii, b text)");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, a, b) VALUES (1, 'red', 'x')");
        execute("INSERT INTO %s (k, a, b) VALUES (2, 'x', 'red \u00e9')");

        assertRanking("ORDER BY (a ^ 2, b) BM25 OF 'red' LIMIT 10", 1, 2);
        for (String columns : new String[]{ "(b, a)", "(a ^ 2)" })
        {
            String query = "SELECT k FROM %s ORDER BY " + columns + " BM25 OF ";
            assertInvalidMessage("Invalid", query + "'\u00e9' LIMIT 1");
            assertInvalidMessage("Invalid", query + "? LIMIT 1", "\u00e9");
        }
    }

    @Test
    public void testIndexHints() throws Throwable
    {
        createDocuments();
        execute("INSERT INTO %s (k, title, body, category) VALUES (1, 'red', 'shoe', 1)");
        String query = "ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 1 WITH included_indexes = ";
        assertRanking(query + "{title_idx}", 1);
        assertRanking(query + "{body_idx}", 1);
        assertRanking(query + "{title_idx, body_idx}", 1);
        assertInvalidMessage(IndexContext.MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE, "SELECT k FROM %s WHERE category = 1 " + query + "{body_idx, category_idx}");
        createIndex("CREATE CUSTOM INDEX title_plain_idx ON %s(title) USING 'StorageAttachedIndex'");
        assertInvalidMessage(IndexHints.NON_INCLUDABLE_INDEXES_ERROR, "SELECT k FROM %s " + query + "{title_plain_idx, body_idx}");
        assertInvalidMessage(IndexContext.MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE,
                             "SELECT k FROM %s WHERE title > 'a' " + query + "{title_plain_idx, body_idx}");
    }

    @Test
    public void testOldIndexVersion()
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createDocuments();
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'shoe')");
        assertInvalidMessage("does not support BM25 scoring of several columns",
                             "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 1");
    }

    /**
     * An index created on an sstable with older index files takes their version until the sstable is upgraded.
     */
    @Test
    public void testOldSSTable() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX body_idx ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, title, body) VALUES (1, 'red', 'shoe')");
        flush();

        SAIUtil.setCurrentVersion(version);
        createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertInvalidThrowMessage(RequestFailureReason.FEATURE_NEEDS_INDEX_REBUILD.name(), ReadFailureException.class,
                                  "SELECT k FROM %s ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 1");
        assertRanking("ORDER BY title BM25 OF 'red' LIMIT 1", 1);

        // system.compaction_history has the columns of the mode that the server started in
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        upgradeSSTables();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertRanking("ORDER BY (title, body) BM25 OF 'red shoe' LIMIT 1", 1);
    }
}
