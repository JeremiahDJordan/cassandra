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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import com.codahale.metrics.Counter;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Tests queries that combine facets, phrases, TOKEN_LIKE, NORMALIZED, null predicates, negated matches and patterns,
 * score() and an ORDER BY on several columns.
 */
@RunWith(Parameterized.class)
public class QueryEnhancementsCombinedTest extends SAITester
{
    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameter(1)
    public boolean countPushdown;

    @Parameterized.Parameters(name = "version={0} countPushdown={1}")
    public static List<Object[]> data()
    {
        return Arrays.asList(new Object[]{ Version.GA, false }, new Object[]{ Version.JA, false }, new Object[]{ Version.JA, true });
    }

    private final WithProperties properties = new WithProperties();
    private StorageCompatibilityMode savedMode;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(version);
        properties.set(SAI_ENABLE_COUNT_PUSHDOWN, countPushdown);
    }

    @After
    public void restoreSettings()
    {
        properties.close();
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testCombinedQueries() throws Throwable
    {
        assumePositions();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, name text, dept text, category text, price int)");
        disableCompaction();
        createSAIIndex("body", "{'index_analyzer': 'standard', 'positions': 'true'}");
        createSAIIndex("name", "{'case_sensitive': 'false'}");
        createSAIIndex("dept", null);
        createSAIIndex("category", null);
        createSAIIndex("price", null);

        insert("{\"k\": 1, \"body\": \"red shoe\", \"name\": \"Bee\", \"dept\": \"sport\", \"category\": \"a\", \"price\": 10}");
        insert("{\"k\": 2, \"body\": \"shoe red\", \"name\": \"apple\", \"category\": \"b\", \"price\": 5}");
        insert("{\"k\": 3, \"body\": \"red big shoe\", \"name\": \"Cat\", \"dept\": \"home\", \"category\": \"a\"}");
        insert("{\"k\": 4, \"body\": \"blue shirt\", \"name\": \"DOG\", \"category\": \"b\", \"price\": 7}");
        checkPredicatesOfFirstRows();
        flush();
        checkPredicatesOfFirstRows();

        insert("{\"k\": 5, \"name\": \"ant\", \"dept\": \"sport\", \"category\": \"a\", \"price\": 3}");
        insert("{\"k\": 6, \"body\": \"red shoe sale\", \"name\": \"eel\", \"dept\": \"home\"}");
        insert("{\"k\": 7, \"body\": \"green hat\", \"dept\": \"sport\", \"category\": \"b\", \"price\": 1}");
        insert("{\"k\": 8, \"body\": \"red shoe\", \"name\": \"Fox\", \"category\": \"b\", \"price\": 2}");
        checkFacets();
        checkPredicates();
        checkOrderings();
        flush();
        checkFacets();
        checkPredicates();
        checkOrderings();

        for (long lastSegmentRowId : new long[]{ -1L, 2L })
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastSegmentRowId);
            FormatJAParityTest.compactWithMode(this, savedMode);
            checkFacets();
            checkPredicates();
            checkOrderings();
        }
    }

    private void assumePositions()
    {
        assumeTrue("Phrases need format JA", version == Version.JA);
    }

    private void insert(String json) throws Throwable
    {
        // the missing columns are unset, as a null would be a deletion
        execute("INSERT INTO %s JSON ? DEFAULT UNSET", json);
    }

    private void checkPredicatesOfFirstRows() throws Throwable
    {
        assertSelects("body IS NOT NULL", 1, 2, 3, 4);
        assertSelects("body IS NULL");
        assertSelects("dept IS NULL AND NOT (body : '\"red shoe\"')", 2, 4);
    }

    private void checkFacets() throws Throwable
    {
        assertFacets("SELECT k FROM %s WHERE body : '\"red shoe\"~1' LIMIT 2 FACET BY dept",
                     2, "{\"dept\": [{\"value\": \"home\", \"count\": 2}, {\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
        assertFacets("SELECT k FROM %s WHERE body TOKEN_LIKE 'sh%%' LIMIT 2 FACET BY dept",
                     2, "{\"dept\": [{\"value\": \"home\", \"count\": 2}, {\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 3}]}");
        assertFacets("SELECT k FROM %s WHERE dept IS NULL LIMIT 2 FACET BY category",
                     2, "{\"category\": [{\"value\": \"b\", \"count\": 3}]}");
        assertFacets("SELECT k FROM %s WHERE dept IS NOT NULL ORDER BY NORMALIZED(name) NULLS FIRST LIMIT 1 FACET BY category",
                     1, "{\"category\": [{\"value\": \"a\", \"count\": 3}, {\"value\": \"b\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
        assertFacets("SELECT k FROM %s WHERE body : '\"shoe red\"~2' ORDER BY category, price LIMIT 2 FACET BY category",
                     2, "{\"category\": [{\"value\": \"b\", \"count\": 2}, {\"value\": \"a\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
        assertRows(execute("SELECT FACET(QUERIES (body : '\"shoe red\"~2' AS slop, NOT (body : '\"shoe red\"~2') AS other)) FROM %s"),
                   row("queries", "slop", 4L), row("queries", "other", 4L));
        assertRows(execute("SELECT FACET(dept) FROM %s WHERE NOT (body : 'red')"), row("dept", "sport", 2L), row("dept", null, 1L));
        assertRows(execute("SELECT FACET(dept, price RANGES (>= 5)) FROM %s"),
                   row("dept", "sport", 3L), row("dept", "home", 2L), row("dept", null, 3L),
                   row("price", ">= 5", 3L), row("price", null, 2L));
        assertRows(execute("SELECT FACET(QUERIES (body TOKEN_LIKE 'sh%%' AS sh, dept IS NOT NULL AS dept, NOT (body : '\"red shoe\"') AS phrase, " +
                           "dept IS NULL AS nodept, NORMALIZED(name) < 'C' AS name)) FROM %s"),
                   row("queries", "sh", 6L), row("queries", "dept", 5L), row("queries", "phrase", 5L),
                   row("queries", "nodept", 3L), row("queries", "name", 3L));
    }

    private void checkPredicates() throws Throwable
    {
        assertSelects("body IS NULL", 5);
        assertSelects("body IS NOT NULL", 1, 2, 3, 4, 6, 7, 8);
        assertSelects("NOT (body : '\"red shoe\"')", 2, 3, 4, 5, 7);
        assertSelects("NOT (body : '\"red shoe\"~1') AND dept IS NOT NULL", 5, 7);
        assertSelects("body : '\"shoe red\"~2'", 1, 2, 6, 8);
        assertSelects("NOT (body : '\"shoe red\"~2')", 3, 4, 5, 7);
        assertSelects("category = 'a' AND NOT (body : '\"red shoe\"')", 3, 5);
        assertSelects("category = 'b' AND dept IS NULL AND body : '\"red shoe\"'", 8);
        assertSelects("body TOKEN_LIKE 'sh%%' AND NOT (body : 'red')", 4);
        assertSelects("body : '\"red shoe\"' AND body TOKEN_LIKE 'sal_'", 6);
        assertSelects("body : '\"red shoe\"' AND body TOKEN_REGEX 'sal.'", 6);
        assertSelects("body : '\"red shoe\"' AND body TOKEN_FUZZY 'sael'~1", 6);
        assertSelects("body : '\"red shoe\"' AND NOT (body TOKEN_LIKE 'sal_')", 1, 8);
        assertSelects("body : '\"red shoe\"' AND NOT (body TOKEN_REGEX 'sal.')", 1, 8);
        assertSelects("body : '\"red shoe\"' AND NOT (body TOKEN_FUZZY 'sael'~1)", 1, 8);
        assertSelects("category = 'b' AND NOT (body TOKEN_LIKE 'sh%%')", 7);
        assertSelects("dept NOT LIKE 'sp%%' AND category IS NOT NULL", 2, 3, 4, 8);
        assertSelects("name IS NOT NULL AND NORMALIZED(name) >= 'C'", 3, 4, 6, 8);
        assertSelects("name IS NULL OR NORMALIZED(name) < 'b'", 2, 5, 7);
    }

    private void checkOrderings() throws Throwable
    {
        assertOrdered("NOT (body : 'red') ORDER BY NORMALIZED(name) DESC", 4, 5);
        assertOrdered("NOT (body : 'red') ORDER BY NORMALIZED(name) DESC NULLS FIRST", 7, 4, 5);
        assertOrdered("NOT (body : 'red') ORDER BY NORMALIZED(name) NULLS LAST", 5, 4, 7);
        assertOrdered("body : '\"red shoe\"' AND dept IS NOT NULL ORDER BY price ASC NULLS LAST", 1, 6);
        assertOrdered("body : '\"red shoe\"' AND dept IS NOT NULL ORDER BY price DESC NULLS FIRST", 6, 1);
        // the ordered index also has the restriction
        assertOrdered("NOT (name : 'BEE') ORDER BY NORMALIZED(name)", 5, 2, 3, 4, 6, 8);
        assertOrdered("NOT (name : 'BEE') ORDER BY NORMALIZED(name) DESC NULLS LAST", 8, 6, 4, 3, 2, 5, 7);
        assertOrdered("NOT (name FUZZY 'BEE'~1) ORDER BY NORMALIZED(name) DESC NULLS LAST", 8, 6, 4, 3, 2, 5, 7);
        assertOrdered("name IS NULL ORDER BY NORMALIZED(name) NULLS LAST", 7);
        assertOrdered("name IS NULL ORDER BY NORMALIZED(name)");

        assertOrdered("body : '\"red shoe\"' ORDER BY category NULLS LAST, price", 1, 8, 6);
        assertOrdered("NOT (body : '\"red shoe\"') ORDER BY category DESC, price NULLS FIRST", 7, 2, 4, 3, 5);
        assertOrdered("body TOKEN_LIKE 'sh%%' AND dept IS NULL ORDER BY category, NORMALIZED(name) DESC", 8, 4, 2);
        assertOrdered("body : '\"shoe red\"~2' ORDER BY category NULLS LAST, price", 1, 8, 2, 6);
        assertOrdered("NOT (body : '\"shoe red\"~2') ORDER BY category DESC, price NULLS FIRST", 7, 4, 3, 5);
        assertOrdered("body : '\"shoe red\"~2' AND NOT (body TOKEN_LIKE 'sal_') ORDER BY category, NORMALIZED(name)", 1, 2, 8);
    }

    @Test
    public void testOrderBySeveralColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, name text, label text, price int, dept text)");
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        createSAIIndex("name", "{'case_sensitive': 'false'}");
        for (String column : List.of("k", "label", "price", "dept"))
            createSAIIndex(column, null);
        insert("{\"k\": 1, \"body\": \"red shoe\", \"name\": \"Bee\", \"label\": \"abc\", \"price\": 10, \"dept\": \"sport\"}");
        insert("{\"k\": 2, \"body\": \"blue shoes\", \"name\": \"bee\", \"label\": \"abd\", \"price\": 5, \"dept\": \"sport\"}");
        insert("{\"k\": 3, \"body\": \"red hat\", \"name\": \"Cat\", \"label\": \"xyz\", \"price\": 10, \"dept\": \"home\"}");
        insert("{\"k\": 4, \"body\": \"green shoe\", \"label\": \"abcd\", \"price\": 7}");
        insert("{\"k\": 5, \"name\": \"ant\", \"label\": \"abx\", \"dept\": \"home\"}");
        insert("{\"k\": 6, \"body\": \"red shirt\", \"name\": \"Ant\", \"price\": 7, \"dept\": \"sport\"}");

        beforeAndAfterFlush(() -> {
            assertOrdered("price BETWEEN 5 AND 10 ORDER BY dept NULLS LAST, price DESC", 3, 1, 6, 2, 4);
            assertOrdered("price BETWEEN 6 AND 10 ORDER BY price, dept DESC NULLS FIRST", 4, 6, 1, 3);
            assertOrdered("label REGEX 'ab.' ORDER BY dept DESC, NORMALIZED(name) DESC, k DESC", 2, 1, 5);
            assertOrdered("label FUZZY 'abc'~1 ORDER BY dept NULLS FIRST, price", 4, 5, 2, 1);
            assertOrdered("name FUZZY 'bea'~1 ORDER BY NORMALIZED(name) NULLS FIRST, price", 2, 1);
            assertOrdered("(k = 3 OR price BETWEEN 6 AND 8) ORDER BY dept DESC NULLS FIRST, price", 4, 6, 3);
            assertOrdered("k > 1 AND dept = 'sport' ORDER BY dept, price DESC", 6, 2);

            assertOrdered("label NOT LIKE 'abc%%' ORDER BY dept NULLS FIRST, price NULLS FIRST", 5, 3, 2, 6);
            assertOrdered("NOT (label REGEX 'ab.') ORDER BY dept DESC NULLS FIRST, price", 4, 6, 3);
            assertOrdered("NOT (name FUZZY 'BEE'~1) ORDER BY dept, price DESC NULLS FIRST", 5, 3, 6);
            assertOrdered("NOT (body TOKEN_LIKE 'sh%%') ORDER BY dept, NORMALIZED(name)", 5, 3);
            // the restriction is on the first column, and on another one
            assertOrdered("dept NOT LIKE 'sp%%' ORDER BY dept NULLS LAST, price", 3, 5, 4);
            assertOrdered("NOT (name FUZZY 'cat'~1) ORDER BY dept, NORMALIZED(name) DESC, k", 5, 1, 2, 6);
            assertFacets("SELECT k FROM %s WHERE price BETWEEN 5 AND 10 ORDER BY dept, price DESC LIMIT 2 FACET BY dept",
                         2, "{\"dept\": [{\"value\": \"sport\", \"count\": 3}, {\"value\": \"home\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
            assertFacets("SELECT k FROM %s WHERE NOT (label REGEX 'ab.') ORDER BY dept NULLS LAST, price LIMIT 1 FACET BY dept",
                         1, "{\"dept\": [{\"value\": \"home\", \"count\": 1}, {\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
        });
    }

    /**
     * With a restriction that no row without a value satisfies, those rows aren't read to place them.
     */
    @Test
    public void testNullPlacementWithRestrictionOfOrderedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, name text)");
        createSAIIndex("name", "{'case_sensitive': 'false'}");
        execute("INSERT INTO %s (k, name) VALUES (0, 'Bee')");
        for (int k = 1; k <= 20; k++)
            execute("INSERT INTO %s (k) VALUES (?)", k);

        Counter rowsFetched = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics()
                                                       .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL).totalRowsFetched;
        beforeAndAfterFlush(() -> {
            for (String restriction : List.of("NORMALIZED(name) >= 'a'", "name : 'BEE'", "name TOKEN_LIKE 'b%%'",
                                              "name TOKEN_REGEX 'b.*'", "name TOKEN_FUZZY 'bea'~1", "name FUZZY 'bea'~1", "name IS NOT NULL"))
            {
                long fetched = rowsFetched.getCount();
                assertOrdered(restriction + " ORDER BY NORMALIZED(name) NULLS FIRST", 0);
                // the row for each of the two queries
                assertEquals(restriction, fetched + 2, rowsFetched.getCount());
            }
        });
    }

    @Test
    public void testDisjunctiveBM25() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, dept text)");
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        createSAIIndex("dept", null);
        insert("{\"k\": 1, \"body\": \"red shoe\", \"dept\": \"sport\"}");
        insert("{\"k\": 2, \"body\": \"red hat\"}");
        insert("{\"k\": 3, \"body\": \"blue shoe\", \"dept\": \"home\"}");
        insert("{\"k\": 4, \"body\": \"green\", \"dept\": \"sport\"}");
        insert("{\"k\": 5, \"dept\": \"sport\"}");

        String order = " ORDER BY body BM25 OF 'red shoe' LIMIT 10";
        String or = " WITH bm25_options = {'operator': 'OR'}";
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body : 'hat')" + order + or), rows(1, 3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE dept IS NULL" + order + or), rows(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_LIKE 'h%%'" + order + or), rows(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'h.*'" + order + or), rows(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'hta'~1" + order + or), rows(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_LIKE 'h%%')" + order + or), rows(1, 3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_REGEX 'h.*')" + order + or), rows(1, 3));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE NOT (body TOKEN_FUZZY 'hta'~1)" + order + or), rows(1, 3));
            assertFacets("SELECT k FROM %s" + order + " FACET BY dept WITH bm25_options = {'operator': 'AND'}",
                         1, "{\"dept\": [{\"value\": \"sport\", \"count\": 1}]}");
        });
        assertInvalidMessage(SelectStatement.FACET_BY_DISJUNCTIVE_BM25_ERROR, "SELECT k FROM %s" + order + " FACET BY dept" + or);
    }

    @Test
    public void testScores() throws Throwable
    {
        requireNetwork();
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        boolean hasPositions = version == Version.JA;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, tag text, a int, b int)");
        createSAIIndex("body", hasPositions ? "{'index_analyzer': 'standard', 'positions': 'true'}" : "{'index_analyzer': 'standard'}");
        createSAIIndex("tag", null);
        createSAIIndex("a", null);
        insert("{\"k\": 1, \"body\": \"red shoe\", \"tag\": \"xa\", \"a\": 1, \"b\": 1}");
        insert("{\"k\": 2, \"body\": \"red red hat\", \"tag\": \"ya\", \"a\": 1, \"b\": 2}");
        insert("{\"k\": 3, \"body\": \"shoe red red red\", \"a\": 2, \"b\": 1}");
        insert("{\"k\": 4, \"body\": \"blue shoe\", \"tag\": \"xb\", \"a\": 2, \"b\": 2}");

        beforeAndAfterFlush(() -> {
            assertScored("WHERE NOT (tag LIKE 'x%%') ORDER BY body BM25 OF 'red'", 3, 2);
            assertScored("WHERE NOT (body TOKEN_LIKE 'h%%') ORDER BY body BM25 OF 'red'", 3, 1);
            assertScored("WHERE tag IS NOT NULL AND a BETWEEN 1 AND 2 ORDER BY body BM25 OF 'red'", 2, 1);
            if (hasPositions)
            {
                assertScored("WHERE body : '\"shoe red\"~2' ORDER BY body BM25 OF 'shoe'", 1, 3);
                assertScored("WHERE NOT (body : '\"red shoe\"') ORDER BY body BM25 OF 'red'", 3, 2);
            }

            // an ordering by a score isn't paged, whatever the fetch size is
            String select = "SELECT k, score() FROM %s ORDER BY body BM25 OF 'red' LIMIT ";
            ResultSet rows = executeNetWithPaging(select + 10, 1);
            assertTrue(rows.isFullyFetched());
            assertEquals(List.of(3, 2, 1), rows.all().stream().map(row -> row.getInt(0)).collect(Collectors.toList()));
            assertThatThrownBy(() -> executeNetWithPaging(select + 1001, 1)).hasMessageContaining("requires a LIMIT that is not greater than 1000");
        });

        for (String order : List.of("a ASC, b DESC", "a NULLS FIRST, b"))
            assertInvalidMessage("score() can only be selected in queries with ORDER BY ... BM25 OF or ORDER BY ... ANN OF",
                                 "SELECT k, score() FROM %s ORDER BY " + order + " LIMIT 5");
        assertInvalidMessage(StatementRestrictions.SCORED_ORDERING_WITH_OTHER_COLUMNS_MESSAGE,
                             "SELECT k, score() FROM %s ORDER BY body BM25 OF 'red', a LIMIT 5");
    }

    private void assertScored(String query, Integer... keys) throws Throwable
    {
        Object[][] rows = getRows(execute("SELECT k, score() FROM %s " + query + " LIMIT 5"));
        assertEquals(query, List.of(keys), Arrays.stream(rows).map(row -> row[0]).collect(Collectors.toList()));
        float previous = Float.POSITIVE_INFINITY;
        for (Object[] row : rows)
        {
            float score = (Float) row[1];
            assertTrue(query, score > 0 && score < previous);
            previous = score;
        }
    }

    @Test
    public void testSortedPaging() throws Throwable
    {
        requireNetwork();
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, name text, dept text)");
        createSAIIndex("name", "{'case_sensitive': 'false'}");
        String[] names = { "bee", "BEE", "Ant", null, "cat", "ant", "Bee", "CAT" };
        for (int k = 0; k < names.length; k++)
            insert(String.format(names[k] == null ? "{\"k\": %d, \"dept\": \"a\"}" : "{\"k\": %d, \"name\": \"%s\", \"dept\": \"a\"}", k, names[k]));

        // rows with equal normalized names are in token order
        List<Integer> tokenOrder = Arrays.stream(getRows(execute("SELECT k FROM %s"))).map(row -> (Integer) row[0]).collect(Collectors.toList());
        beforeAndAfterFlush(() -> {
            for (boolean isAscending : new boolean[]{ true, false })
            {
                Comparator<Integer> byName = Comparator.comparing(k -> names[k].toLowerCase());
                List<Integer> expected = tokenOrder.stream().filter(k -> names[k] != null)
                                                   .sorted(isAscending ? byName : byName.reversed()).collect(Collectors.toList());
                String order = " ORDER BY NORMALIZED(name) " + (isAscending ? "ASC" : "DESC");
                for (int fetchSize : new int[]{ 1, 2, 5, 100 })
                {
                    assertPagedKeys(expected, "SELECT k FROM %s" + order, fetchSize);
                    assertPagedKeys(expected, "SELECT k FROM %s" + order + " FACET BY dept", fetchSize);
                    assertPagedKeys(expected.stream().filter(k -> names[k].toLowerCase().compareTo("b") > 0).collect(Collectors.toList()),
                                    "SELECT k FROM %s WHERE NORMALIZED(name) > 'B'" + order, fetchSize);
                    assertPagedKeys(expected.stream().filter(k -> names[k].equalsIgnoreCase("bee")).collect(Collectors.toList()),
                                    "SELECT k FROM %s WHERE name TOKEN_LIKE 'bee'" + order, fetchSize);
                    assertPagedKeys(expected.stream().filter(k -> !names[k].equalsIgnoreCase("bee")).collect(Collectors.toList()),
                                    "SELECT k FROM %s WHERE NOT (name FUZZY 'BEA'~1)" + order, fetchSize);
                }
            }

            // the rows without a value can't be paged, so a query within the top-K limit returns all its rows at once
            String nullsLast = "SELECT k FROM %s ORDER BY NORMALIZED(name) NULLS LAST";
            ResultSet rows = executeNetWithPaging(nullsLast + " LIMIT 1000", 2);
            assertEquals(names.length, rows.getAvailableWithoutFetching());
            assertThatThrownBy(() -> executeNetWithPaging(nullsLast, 2))
                .hasMessageContaining("Sorted paging doesn't support NULLS FIRST and NULLS LAST");
        });
    }

    /**
     * An ORDER BY on several columns isn't paged, so a query within the top-K limit returns all its rows at once.
     */
    @Test
    public void testSortedPagingBySeveralColumns() throws Throwable
    {
        requireNetwork();
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int)");
        createSAIIndex("a", null);
        for (int k = 0; k < 9; k++)
            execute("INSERT INTO %s (k, a, b) VALUES (?, ?, ?)", k, k / 3, -k);

        String select = "SELECT k FROM %s ORDER BY a, b";
        beforeAndAfterFlush(() -> {
            for (String limit : List.of(" LIMIT 9", " LIMIT 1000"))
            {
                ResultSet rows = executeNetWithPaging(select + limit, 2);
                assertTrue(rows.isFullyFetched());
                assertRowsNet(rows, rows(2, 1, 0, 5, 4, 3, 8, 7, 6));
            }

            String refusal = "Sorted paging doesn't support ORDER BY on several columns";
            for (String limit : List.of("", " LIMIT 1001"))
                assertThatThrownBy(() -> executeNetWithPaging(select + limit, 2)).hasMessageContaining(refusal);

            // the state of a query that orders by the first column only
            byte[] state = executeNetWithPaging("SELECT k FROM %s ORDER BY a", 2).getExecutionInfo().getPagingStateUnsafe();
            Statement statement = new SimpleStatement(formatQuery(select + " LIMIT 1000")).setFetchSize(2).setPagingStateUnsafe(state);
            assertThatThrownBy(() -> sessionNet().execute(statement)).hasMessageContaining(refusal);
        });
    }

    private void assertPagedKeys(List<Integer> expected, String query, int fetchSize) throws Throwable
    {
        ResultSet rows = executeNetWithPaging(query, fetchSize);
        assertTrue(query, rows.getAvailableWithoutFetching() <= fetchSize);
        List<Integer> actual = new ArrayList<>();
        for (Row row : rows)
        {
            actual.add(row.getInt(0));
            assertTrue(query, actual.size() <= expected.size());
        }
        assertEquals(query, expected, actual);
    }

    @Test
    public void testCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, attrs map<text, text>, tags set<text>, dept text, " +
                    "numbers set<int>, words set<text>)");
        assertInvalidMessage("SAI positions require an analyzed text or varchar column",
                             "CREATE INDEX ON %s(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        createSAIIndex("ENTRIES(attrs)", "{'index_analyzer': 'standard'}");
        createSAIIndex("tags", null);
        createSAIIndex("words", "{'index_analyzer': 'standard'}");
        createSAIIndex("dept", null);
        execute("INSERT INTO %s (k, attrs, tags, dept) VALUES (1, {'color': 'dark red'}, {'shoe', 'sale'}, 'sport')");
        execute("INSERT INTO %s (k, attrs, tags) VALUES (2, {'color': 'red dark'}, {'hat'})");
        execute("INSERT INTO %s (k, attrs, tags, dept) VALUES (3, {'color': 'blue', 'size': 'red'}, {'shirt'}, 'home')");
        execute("INSERT INTO %s (k, dept) VALUES (4, 'sport')");

        beforeAndAfterFlush(() -> {
            assertSelects("attrs['color'] : 'red' AND dept IS NULL", 2);
            assertSelects("attrs['size'] : 'red' AND attrs IS NOT NULL", 3);
            assertSelects("attrs IS NULL", 4);
            // an index on map entries has no positions, so the quotes aren't those of a phrase
            assertSelects("attrs['color'] : '\"dark red\"'", 1, 2);
            assertSelects("tags CONTAINS LIKE 'sh%%' AND dept IS NOT NULL", 1, 3);
            assertSelects("tags CONTAINS < 'i' OR tags IS NULL", 2, 4);
            assertOrdered("attrs['color'] : 'red' ORDER BY dept NULLS FIRST, k", 2, 1);
            assertOrdered("tags CONTAINS LIKE 'sh%%' ORDER BY dept DESC, k", 1, 3);
            assertFacets("SELECT k FROM %s WHERE attrs['color'] : 'red' LIMIT 1 FACET BY dept",
                         1, "{\"dept\": [{\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
            assertRows(execute("SELECT FACET(QUERIES (attrs['color'] : 'red' AS red, tags CONTAINS LIKE 'sh%%' AS sh, tags CONTAINS < 'i' AS hat, " +
                               "attrs IS NULL AS missing)) FROM %s"),
                       row("queries", "red", 2L), row("queries", "sh", 2L), row("queries", "hat", 1L), row("queries", "missing", 1L));
        });

        assertInvalidThrow(SyntaxException.class, "SELECT k FROM %s WHERE NOT (attrs['color'] : 'red')");
        assertInvalidThrow(SyntaxException.class, "SELECT k FROM %s WHERE attrs['color'] TOKEN_LIKE 'r%%'");
        // the conditions of facets are refused as those of a WHERE clause are
        assertInvalidMessage("CONTAINS LIKE is not supported on column numbers", "SELECT FACET(QUERIES (numbers CONTAINS LIKE 37)) FROM %s");
        assertInvalidMessage("CONTAINS LIKE is not supported on column words", "SELECT FACET(QUERIES (words CONTAINS LIKE 'a%%')) FROM %s");
        assertInvalidMessage("The condition attrs['color'] : 'red' in a facet needs an index that supports it",
                             "SELECT FACET(QUERIES (attrs['color'] : 'red')) FROM %s WITH excluded_indexes = {*}");
    }

    /**
     * The memtable only has a column deletion, of a row that is in an SSTable.
     */
    @Test
    public void testNegationsWithColumnDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, dept text, price int, attr map<text, text>) WITH memtable = 'trie'");
        disableCompaction();
        createSAIIndex("title", "{'index_analyzer': 'standard'}");
        for (String column : List.of("dept", "price", "ENTRIES(attr)"))
            createSAIIndex(column, null);
        execute("INSERT INTO %s (k, title, dept, price, attr) VALUES (1, 'red shoe', 'x', 1, {'a': '1'})");
        execute("INSERT INTO %s (k, title, dept, price, attr) VALUES (2, 'blue shoe', 'y', 2, {'a': '1'})");
        execute("INSERT INTO %s (k, title, price, attr) VALUES (3, 'red hat', 3, {'a': '1'})");
        execute("INSERT INTO %s (k, dept, price, attr) VALUES (4, 'x', 4, {'a': '1'})");
        flush();

        execute("DELETE attr FROM %s WHERE k = 1");
        beforeAndAfterFlush(() -> {
            assertSelects("dept IS NOT NULL", 1, 2, 4);
            assertSelects("dept != 'x' OR dept IS NULL", 2, 3);
            assertSelects("attr IS NULL", 1);
            assertSelects("NOT (title : 'red')", 2, 4);
            assertSelects("dept NOT LIKE 'x%%'", 2, 3);
            assertSelects("NOT (title TOKEN_LIKE 'sh%%')", 3, 4);
            assertOrdered("NOT (title : 'red') ORDER BY dept, price", 4, 2);
            assertOrdered("price > 0 ORDER BY dept NULLS FIRST, price DESC", 3, 4, 1, 2);
        });
    }

    @Test
    public void testPartitionKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, dept text, category text)");
        createSAIIndex("k", null);
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        createSAIIndex("dept", null);
        createSAIIndex("category", null);
        insert("{\"k\": 1, \"body\": \"red shoe\", \"dept\": \"sport\", \"category\": \"a\"}");
        insert("{\"k\": 2, \"body\": \"red hat\", \"category\": \"a\"}");
        insert("{\"k\": 3, \"body\": \"blue shoe\", \"dept\": \"home\", \"category\": \"b\"}");
        insert("{\"k\": 4, \"body\": \"shirt\", \"category\": \"b\"}");
        insert("{\"k\": 5}");

        beforeAndAfterFlush(() -> {
            assertSelects("k IN (1, 2, 4) AND dept IS NULL", 2, 4);
            assertSelects("k IN (1, 3, 4) AND NOT (body : 'shoe')", 4);
            assertSelects("k IN (1, 2, 3) AND body TOKEN_LIKE 'sh%%'", 1, 3);
            assertSelects("k = 1 OR dept IS NULL", 1, 2, 4, 5);
            assertSelects("k > 3 OR body TOKEN_LIKE 'h%%'", 2, 4, 5);
            assertSelects("k > 1 AND NOT (body : 'shoe')", 2, 4, 5);
            assertSelects("category = 'a' AND (k IN (2, 3) OR dept IS NOT NULL)", 1, 2);
            assertFacets("SELECT k FROM %s WHERE k IN (1, 2, 4) AND category = 'a' LIMIT 1 FACET BY dept",
                         1, "{\"dept\": [{\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 1}]}");
            assertRows(execute("SELECT FACET(category) FROM %s WHERE k = 1 OR dept IS NULL"),
                       row("category", "a", 2L), row("category", "b", 1L), row("category", null, 1L));
            assertRows(execute("SELECT FACET(category) FROM %s WHERE k > 1"),
                       row("category", "b", 2L), row("category", "a", 1L), row("category", null, 1L));
            assertRows(execute("SELECT FACET(QUERIES (k IN (1, 2) AS two, k > 3 OR dept IS NOT NULL AS other)) FROM %s WHERE k > 1"),
                       row("queries", "other", 3L), row("queries", "two", 1L));
        });
        assertInvalidMessage("Unsupported restriction: k IS NULL", "SELECT k FROM %s WHERE k IS NULL OR category = 'a'");
    }

    @Test
    public void testBetweenAndPatterns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, name text, label text, price int, dept text, tags set<text>)");
        createSAIIndex("body", "{'index_analyzer': 'standard'}");
        createSAIIndex("name", "{'case_sensitive': 'false'}");
        for (String column : List.of("k", "label", "price", "dept", "tags"))
            createSAIIndex(column, null);
        execute("INSERT INTO %s (k, body, name, label, price, dept, tags) VALUES (1, 'red shoe', 'Bee', 'abc', 10, 'sport', {'sale'})");
        execute("INSERT INTO %s (k, body, name, label, price) VALUES (2, 'blue shoes', 'apple', 'abd', 5)");
        execute("INSERT INTO %s (k, body, name, label, dept) VALUES (3, 'red hat', 'Cat', 'xyz', 'home')");
        execute("INSERT INTO %s (k, body, label, price, tags) VALUES (4, 'green shoe', 'abcd', 7, {'sale', 'new'})");

        beforeAndAfterFlush(() -> {
            assertSelects("price BETWEEN 5 AND 7 AND dept IS NULL", 2, 4);
            assertSelects("label REGEX 'ab.' OR dept IS NOT NULL", 1, 2, 3);
            assertSelects("label FUZZY 'abx'~1 AND NOT (body : 'red')", 2);
            assertSelects("k IN (1, 2) AND label REGEX 'ab[cx]'", 1);
            assertSelects("(k = 3 OR price BETWEEN 6 AND 8) AND label REGEX '.*[dz]'", 3, 4);
            assertSelects("tags CONTAINS LIKE 'sa%%' AND label FUZZY 'abcx'~1", 1, 4);

            // each condition can hold for another token
            assertSelects("body : 'red' AND body FUZZY 'sheo'~1", 1);
            assertSelects("body : 'red' AND body TOKEN_FUZZY 'sheo'~1", 1);
            assertSelects("body FUZZY 'sheo' AND body TOKEN_LIKE 'blu%%'", 2);
            assertSelects("body TOKEN_FUZZY 'sheo' AND body TOKEN_REGEX 'blu.*'", 2);
            assertSelects("body FUZZY 'rde'~1 AND body FUZZY 'hta'~1", 3);
            assertSelects("body TOKEN_FUZZY 'rde'~1 AND body TOKEN_REGEX 'ha.'", 3);
            assertRows(execute("SELECT k FROM %s WHERE body FUZZY 'hta'~1 ORDER BY body BM25 OF 'red' LIMIT 10"), row(3));
            assertRows(execute("SELECT k FROM %s WHERE body TOKEN_FUZZY 'hta'~1 ORDER BY body BM25 OF 'red' LIMIT 10"), row(3));
            assertRows(execute("SELECT k FROM %s WHERE body TOKEN_REGEX 'h.*' ORDER BY body BM25 OF 'red' LIMIT 10"), row(3));

            assertOrdered("label REGEX 'ab.*' ORDER BY label DESC NULLS LAST", 2, 4, 1);
            assertOrdered("label REGEX 'ab.*' ORDER BY NORMALIZED(name) NULLS LAST", 2, 1, 4);
            assertOrdered("price BETWEEN 5 AND 7 ORDER BY NORMALIZED(name) NULLS FIRST", 4, 2);
            assertOrdered("name FUZZY 'bea'~1 ORDER BY NORMALIZED(name) NULLS FIRST", 1);

            assertFacets("SELECT k FROM %s WHERE label REGEX 'ab.*' LIMIT 1 FACET BY dept",
                         1, "{\"dept\": [{\"value\": \"sport\", \"count\": 1}, {\"value\": null, \"count\": 2}]}");
            assertRows(execute("SELECT FACET(dept) FROM %s WHERE price BETWEEN 5 AND 10"), row("dept", "sport", 1L), row("dept", null, 2L));
            assertRows(execute("SELECT FACET(QUERIES (price BETWEEN 5 AND 10, label REGEX 'ab.' AS ab, body FUZZY 'hta'~1 AS hat, " +
                               "body TOKEN_REGEX 'sh.*' AS sh, body TOKEN_FUZZY 'hta'~1 AS that)) FROM %s"),
                       row("queries", "price >= 5 AND price <= 10", 3L), row("queries", "sh", 3L), row("queries", "ab", 2L),
                       row("queries", "hat", 1L), row("queries", "that", 1L));
        });
        assertInvalidMessage("REGEX is not supported on column body", "SELECT FACET(QUERIES (body REGEX 'red.*')) FROM %s");
        assertInvalidMessage("FUZZY is not supported on column body", "SELECT FACET(QUERIES (body FUZZY 'red')) FROM %s WITH excluded_indexes = {*}");
    }

    private void assertSelects(String where, Integer... keys) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + where), rows(keys));
        assertRows(execute("SELECT count(*) FROM %s WHERE " + where), row((long) keys.length));
    }

    private void assertOrdered(String query, Integer... keys) throws Throwable
    {
        assertRows(execute("SELECT k FROM %s WHERE " + query + " LIMIT 10"), rows(keys));
        assertRows(execute("SELECT k FROM %s WHERE " + query + " LIMIT 1"), rows(keys.length == 0 ? keys : Arrays.copyOf(keys, 1)));
    }

    private static Object[][] rows(Integer... keys)
    {
        return Arrays.stream(keys).map(k -> row(k)).toArray(Object[][]::new);
    }

    private void assertFacets(String query, int rows, String expected) throws Throwable
    {
        requireNetwork();
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            List<ByteBuffer> values = Collections.emptyList();
            ResultMessage<?> response = client.execute(formatQuery(query), values, ConsistencyLevel.ONE);
            assertEquals(rows, ((ResultMessage.Rows) response).result.size());
            assertEquals(expected, UTF8Type.instance.compose(response.getCustomPayload().get("facets")));
        }
    }
}
