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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.IndexContext;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * CONTAINS [KEY] LIKE, and CONTAINS [KEY] with a range operator, on collections. A row matches if one of its elements, or
 * keys, does.
 */
public class CollectionElementSearchTest extends CollectionSearchTester
{
    private static final String[] TAGS = {
        "INSERT INTO %s (k, s, l, m) VALUES (1, {'shoe', 'red'}, ['shoe', 'red'], {'shoe': 'shoe', 'red': 'red'})",
        "INSERT INTO %s (k, s, l, m) VALUES (2, {'shoelace'}, ['shoelace', 'shoelace'], {'shoelace': 'shoelace'})",
        "INSERT INTO %s (k, s, l, m) VALUES (3, {'horseshoe', 'blue'}, ['horseshoe', 'blue'], {'horseshoe': 'horseshoe', 'blue': 'blue'})",
        "INSERT INTO %s (k, s, l, m) VALUES (4, {'100%%', 'a_b'}, ['100%%', 'a_b'], {'100%%': '100%%', 'a_b': 'a_b'})",
        "INSERT INTO %s (k, s, l, m) VALUES (5, {'Shoe', 'axb'}, ['Shoe', 'axb'], {'Shoe': 'Shoe', 'axb': 'axb'})",
        "INSERT INTO %s (k) VALUES (6)",
    };

    // the conditions on the elements of each column of TAGS
    private static final String[] CONTAINS = { "s CONTAINS", "l CONTAINS", "m CONTAINS", "m CONTAINS KEY" };

    private static final String[] SCORES = {
        "INSERT INTO %s (k, s, l, m) VALUES (1, {5, 15}, [5, 15], {5: 5, 15: 15})",
        "INSERT INTO %s (k, s, l, m) VALUES (2, {5, 25}, [25, 5], {5: 5, 25: 25})",
        "INSERT INTO %s (k, s, l, m) VALUES (3, {10}, [10, 10], {10: 10})",
        "INSERT INTO %s (k, s, l, m) VALUES (4, {20, -1}, [20, -1], {20: 20, -1: -1})",
        "INSERT INTO %s (k) VALUES (5)",
    };

    private void createTable(String type, boolean indexed)
    {
        createTable(String.format("CREATE TABLE %%s (k int PRIMARY KEY, s set<%s>, l list<%<s>, m map<%<s, %<s>, n int)", type));
        if (indexed)
        {
            for (String target : new String[]{ "s", "l", "VALUES(m)", "KEYS(m)" })
                createIndex("CREATE INDEX ON %s(" + target + ") USING 'sai'");
        }
    }

    private void checkTags(String filtering) throws Throwable
    {
        for (String contains : CONTAINS)
        {
            assertMatches(contains + " LIKE 'shoe%%'" + filtering, 1, 2);
            assertMatches(contains + " LIKE '%%shoe'" + filtering, 1, 3);
            assertMatches(contains + " LIKE '%%hoe%%'" + filtering, 1, 2, 3, 5);
            assertMatches(contains + " LIKE '_hoe'" + filtering, 1, 5);
            assertMatches(contains + " LIKE 's%%e'" + filtering, 1, 2);
            assertMatches(contains + " LIKE 'shoe'" + filtering, 1);
            assertMatches(contains + " LIKE 'a_b'" + filtering, 4, 5);
            assertMatches(contains + " LIKE 'a!_b' ESCAPE '!'" + filtering, 4);
            assertMatches(contains + " LIKE '%%!%%' ESCAPE '!'" + filtering, 4);
            assertMatches(contains + " LIKE 'x%%'" + filtering);

            // each condition can hold for a different element
            assertMatches(contains + " LIKE 'shoe%%' AND " + contains + " LIKE 'r%%'" + filtering, 1);
            assertMatches(contains + " LIKE 'shoe%%' AND " + contains + " 'red'" + filtering, 1);
            assertMatches(contains + " LIKE 'sho%%' OR " + contains + " LIKE 'b%%'" + filtering, 1, 2, 3);
            assertMatches(contains + " LIKE 'shoe%%' AND " + contains + " > 'shoe'" + filtering, 2);
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + contains + " LIKE ? ESCAPE ?" + filtering, "%!%", "!"), row(4));
        }
        assertMatches("m CONTAINS LIKE 'shoe%%' AND m CONTAINS KEY LIKE '%%d'" + filtering, 1);
    }

    private void checkScores(String filtering) throws Throwable
    {
        for (String contains : CONTAINS)
        {
            assertMatches(contains + " >= 10" + filtering, 1, 2, 3, 4);
            assertMatches(contains + " > 10" + filtering, 1, 2, 4);
            assertMatches(contains + " < 10" + filtering, 1, 2, 4);
            assertMatches(contains + " <= 10" + filtering, 1, 2, 3, 4);
            assertMatches(contains + " < 5" + filtering, 4);
            assertMatches(contains + " > 25" + filtering);

            // 5 and 25 are both outside of the range from 10 to 20, but each satisfies one of the bounds
            assertMatches(contains + " >= 10 AND " + contains + " <= 20" + filtering, 1, 2, 3, 4);
            assertMatches(contains + " > 10 AND " + contains + " < 10" + filtering, 1, 2, 4);
            // two conditions of the same kind
            assertMatches(contains + " >= 5 AND " + contains + " >= 20" + filtering, 2, 4);
            assertMatches(contains + " > 20 OR " + contains + " < 0" + filtering, 2, 4);
            assertMatches(contains + " > 10 AND " + contains + " 5" + filtering, 1, 2);
            assertMatches(contains + " > 10 AND " + contains.replace("CONTAINS", "NOT CONTAINS") + " 5" + filtering, 4);
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + contains + " >= ?" + filtering, 20), row(2), row(4));
        }
        assertMatches("m CONTAINS > 10 AND s CONTAINS < 5" + filtering, 4);
    }

    @Test
    public void testLike() throws Throwable
    {
        withFormats(() -> {
            createTable("text", true);
            for (String insert : TAGS)
                execute(insert);
        }, () -> checkTags(""));
    }

    @Test
    public void testLikeOnMixedFormats() throws Throwable
    {
        createTable("ascii", true);
        withMixedFormats(() -> checkTags(""), TAGS);
    }

    @Test
    public void testLikeWithoutIndex() throws Throwable
    {
        createTable("text", false);
        for (String insert : TAGS)
            execute(insert);
        beforeAndAfterFlush(() -> checkTags(" ALLOW FILTERING"));

        // the other restriction has the index
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        for (int k = 1; k <= 6; k++)
            execute("UPDATE %s SET n = 0 WHERE k = ?", k);
        beforeAndAfterFlush(() -> {
            for (String contains : CONTAINS)
            {
                assertMatches("n = 0 AND " + contains + " LIKE 'shoe%%' ALLOW FILTERING", 1, 2);
                assertMatches("n = 0 AND " + contains + " LIKE '%%hoe' ALLOW FILTERING", 1, 3, 5);
                assertMatches("n = 0 AND " + contains + " LIKE 'shoe%%' AND " + contains + " LIKE '%%e' ALLOW FILTERING", 1, 2);
                assertMatches("n = 0 AND " + contains + " > 'red' ALLOW FILTERING", 1, 2);
            }
        });
    }

    @Test
    public void testRanges() throws Throwable
    {
        withFormats(() -> {
            createTable("int", true);
            for (String insert : SCORES)
                execute(insert);
        }, () -> checkScores(""));
    }

    @Test
    public void testRangesOnMixedFormats() throws Throwable
    {
        createTable("int", true);
        withMixedFormats(() -> checkScores(""), SCORES);
    }

    @Test
    public void testRangesWithoutIndex() throws Throwable
    {
        createTable("int", false);
        for (String insert : SCORES)
            execute(insert);
        beforeAndAfterFlush(() -> checkScores(" ALLOW FILTERING"));
    }

    /**
     * An index finds the rows that filtering finds, for the elements of every type that it serves ranges of.
     */
    @Test
    public void testRangesOfAllTypes() throws Throwable
    {
        Map<String, String[]> values = new LinkedHashMap<>();
        values.put("text", new String[]{ "''", "'a'", "'ab'", "'b'", "'é'" });
        values.put("ascii", new String[]{ "'A'", "'a'", "'ab'", "'b'" });
        values.put("boolean", new String[]{ "false", "true" });
        values.put("tinyint", new String[]{ "-128", "0", "127" });
        values.put("smallint", new String[]{ "-300", "0", "300" });
        values.put("bigint", new String[]{ "-5000000000", "0", "5000000000" });
        values.put("varint", new String[]{ "-1", "0", "100000000000000000000000000000000000000000000000000", "100000000000000000000000000000000000000000000000001" });
        values.put("decimal", new String[]{ "-1.5", "0", "1.00000000000000000000000000000000000000000000000001", "1.00000000000000000000000000000000000000000000000002" });
        values.put("float", new String[]{ "-1.5", "0", "2.5" });
        values.put("double", new String[]{ "-1.5", "0", "2.5" });
        values.put("timestamp", new String[]{ "'1969-01-01'", "'2000-01-01'", "'2020-01-01'" });
        values.put("date", new String[]{ "'1969-01-01'", "'2000-01-01'", "'2020-01-01'" });
        values.put("time", new String[]{ "'00:00:00'", "'12:00:00'" });
        values.put("uuid", new String[]{ "00000000-0000-4000-8000-000000000000", "f0000000-0000-4000-8000-000000000000", "e4f0ba00-1000-11ee-8000-000000000000" });
        values.put("timeuuid", new String[]{ "00000000-1000-11ee-8000-000000000000", "f0000000-1000-11ed-8000-000000000000" });
        values.put("inet", new String[]{ "'1.2.3.4'", "'200.2.3.4'", "'::1'", "'c000::1'" });

        for (Map.Entry<String, String[]> type : values.entrySet())
        {
            String plain = createAndInsert(type.getKey(), type.getValue(), false);
            String indexed = createAndInsert(type.getKey(), type.getValue(), true);
            beforeAndAfterFlush(() -> {
                for (String contains : CONTAINS)
                {
                    for (String operator : new String[]{ "<", "<=", ">", ">=" })
                    {
                        for (String value : type.getValue())
                        {
                            String where = String.format(" WHERE %s %s %s", contains, operator, value);
                            UntypedResultSet expected = execute("SELECT k FROM " + KEYSPACE + '.' + plain + where + " ALLOW FILTERING");
                            assertRowsIgnoringOrder(type.getKey() + where,
                                                    execute("SELECT k FROM " + KEYSPACE + '.' + indexed + where),
                                                    getRows(expected));
                        }
                    }
                }
            });
        }
    }

    /**
     * Creates a table with the rows whose collections have each of the values alone, or the least and the greatest ones.
     */
    private String createAndInsert(String type, String[] values, boolean indexed) throws Throwable
    {
        createTable(type, indexed);
        for (int k = 0; k < values.length; k++)
            execute(String.format("INSERT INTO %%s (k, s, l, m) VALUES (%d, {%s}, [%<s], {%<s: %<s})", k, values[k]));
        execute(String.format("INSERT INTO %%s (k, s, l, m) VALUES (%d, {%s, %s}, [%2$s, %3$s], {%2$s: %2$s, %3$s: %3$s})",
                              values.length, values[0], values[values.length - 1]));
        return currentTable();
    }

    /**
     * A range on a map entry only matches the values of its key, whatever the other conditions on the map are.
     */
    @Test
    public void testDisjunctionWithMapEntryRange() throws Throwable
    {
        for (boolean indexed : new boolean[]{ true, false })
        {
            String filtering = indexed ? "" : " ALLOW FILTERING";
            withFormats(() -> {
                createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>)");
                if (indexed)
                {
                    for (String target : new String[]{ "KEYS(m)", "VALUES(m)", "ENTRIES(m)" })
                        createIndex("CREATE INDEX ON %s(" + target + ") USING 'sai'");
                }
                execute("INSERT INTO %s (k, m) VALUES (1, {'0': 'zzz'})");
                execute("INSERT INTO %s (k, m) VALUES (2, {'a': 'b'})");
                execute("INSERT INTO %s (k, m) VALUES (3, {'a': 'x'})");
                execute("INSERT INTO %s (k, m) VALUES (4, {'z': 'b'})");
                execute("INSERT INTO %s (k, m) VALUES (5, {'0': 'b', 'ab': 'q'})");
            }, () -> {
                for (String condition : new String[]{ "m CONTAINS KEY LIKE 'z%%'", "m CONTAINS KEY > 'y'", "m CONTAINS KEY 'z'" })
                {
                    assertMatches(condition + " OR m['a'] < 'm'" + filtering, 2, 4);
                    assertMatches(condition + " OR m['a'] <= 'b'" + filtering, 2, 4);
                    assertMatches(condition + " OR m['a'] > 'm'" + filtering, 3, 4);
                    assertMatches(condition + " OR m['a'] >= 'x'" + filtering, 3, 4);
                    assertMatches(condition + " OR m['a'] > 'm' OR m['a'] < 'm'" + filtering, 2, 3, 4);
                }
                assertMatches("m CONTAINS LIKE 'zz%%' OR m['a'] < 'm'" + filtering, 1, 2);
                assertMatches("m CONTAINS > 'y' OR m['a'] >= 'x'" + filtering, 1, 3);
            });
        }
    }

    @Test
    public void testUpdatesAndDeletions() throws Throwable
    {
        for (boolean flush : new boolean[]{ false, true })
        {
            createTable("text", true);
            disableCompaction();
            for (int k = 1; k <= 6; k++)
                execute("INSERT INTO %s (k, s, l, m) VALUES (?, {'shoe', 'red'}, ['shoe', 'red'], {'shoe': 'shoe', 'red': 'red'})", k);
            if (flush)
                flush();

            execute("UPDATE %s SET s = s - {'shoe'}, l = l - ['shoe'], m = m - {'shoe'} WHERE k = 1");
            execute("UPDATE %s SET s = {'blue'}, l = ['blue'], m = {'blue': 'blue'} WHERE k = 2");
            execute("DELETE s, l, m FROM %s WHERE k = 3");
            execute("DELETE FROM %s WHERE k = 4");
            execute("UPDATE %s SET s = s + {'zebra'}, l = l + ['zebra'], m = m + {'zebra': 'zebra'} WHERE k = 5");

            runThenFlushThenCompact(() -> {
                for (String contains : CONTAINS)
                {
                    assertMatches(contains + " LIKE 'sho%%'", 5, 6);
                    assertMatches(contains + " LIKE '%%e%%'", 1, 2, 5, 6);
                    assertMatches(contains + " > 'red'", 5, 6);
                    assertMatches(contains + " > 'shoe'", 5);
                    assertMatches(contains + " < 'red'", 2);
                }
            });
        }
    }

    @Test
    public void testExpiration() throws Throwable
    {
        createTable("int", true);
        execute("INSERT INTO %s (k, s, l, m) VALUES (1, {5}, [5], {5: 5})");
        execute("UPDATE %s USING TTL 1 SET s = s + {15}, l = l + [15], m = m + {15: 15} WHERE k = 1");
        TimeUnit.SECONDS.sleep(2);

        runThenFlushThenCompact(() -> {
            for (String contains : CONTAINS)
            {
                assertMatches(contains + " > 10");
                assertMatches(contains + " < 10", 1);
            }
        });
    }

    @Test
    public void testFrozenCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (p frozen<set<text>>, k int, c frozen<list<int>>, m frozen<map<text, int>>, n int, PRIMARY KEY (p, k, c))");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (p, k, c, m, n) VALUES ({'shoe', 'red'}, 1, [5, 25], {'shoe': 5, 'red': 25}, 0)");
        execute("INSERT INTO %s (p, k, c, m, n) VALUES ({'shoelace'}, 2, [10], {'shoelace': 10}, 0)");
        execute("INSERT INTO %s (p, k, c, n) VALUES ({'blue'}, 3, [], 0)");

        beforeAndAfterFlush(() -> {
            for (String index : new String[]{ "", "n = 0 AND " })
            {
                assertMatches(index + "p CONTAINS LIKE 'shoe%%' ALLOW FILTERING", 1, 2);
                assertMatches(index + "p CONTAINS LIKE '%%e' AND p CONTAINS LIKE 'r%%' ALLOW FILTERING", 1);
                assertMatches(index + "p CONTAINS > 'shoe' ALLOW FILTERING", 2);
                assertMatches(index + "c CONTAINS >= 10 ALLOW FILTERING", 1, 2);
                assertMatches(index + "c CONTAINS >= 10 AND c CONTAINS <= 5 ALLOW FILTERING", 1);
                assertMatches(index + "m CONTAINS < 10 ALLOW FILTERING", 1);
                assertMatches(index + "m CONTAINS KEY LIKE 'shoe%%' ALLOW FILTERING", 1, 2);
                assertMatches(index + "m CONTAINS KEY < 'shoe' ALLOW FILTERING", 1);
            }
        });
    }

    /**
     * The elements of a frozen collection keep their order in a descending clustering column.
     */
    @Test
    public void testFrozenCollectionsInDescendingOrder() throws Throwable
    {
        createTable("CREATE TABLE %s (p int, k int, c frozen<list<int>>, m frozen<map<int, text>>, n int, " +
                    "PRIMARY KEY (p, c, m)) WITH CLUSTERING ORDER BY (c DESC, m DESC)");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (p, k, c, m, n) VALUES (0, 1, [5], {5: 'a'}, 0)");
        execute("INSERT INTO %s (p, k, c, m, n) VALUES (0, 2, [10], {10: 'b'}, 0)");
        execute("INSERT INTO %s (p, k, c, m, n) VALUES (0, 3, [15, 5], {15: 'c', 5: 'c'}, 0)");

        beforeAndAfterFlush(() -> {
            for (String index : new String[]{ "", "n = 0 AND " })
            {
                for (String contains : new String[]{ "c CONTAINS", "m CONTAINS KEY" })
                {
                    assertMatches(index + contains + " > 10 ALLOW FILTERING", 3);
                    assertMatches(index + contains + " >= 10 ALLOW FILTERING", 2, 3);
                    assertMatches(index + contains + " < 10 ALLOW FILTERING", 1, 3);
                    assertMatches(index + contains + " <= 5 ALLOW FILTERING", 1, 3);
                }
                assertMatches(index + "m CONTAINS > 'b' ALLOW FILTERING", 3);
                assertMatches(index + "m CONTAINS LIKE 'a%%' ALLOW FILTERING", 1);
            }
        });
    }

    @Test
    public void testStaticCollections() throws Throwable
    {
        withFormats(() -> {
            createTable("CREATE TABLE %s (p int, k int, s set<text> static, m map<int, text> static, PRIMARY KEY (p, k))");
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(KEYS(m)) USING 'sai'");
            execute("INSERT INTO %s (p, k, s, m) VALUES (0, 1, {'shoe', 'red'}, {5: 'a', 25: 'b'})");
            execute("INSERT INTO %s (p, k) VALUES (0, 2)");
            execute("INSERT INTO %s (p, k, s, m) VALUES (1, 3, {'blue'}, {10: 'a'})");
        }, () -> {
            assertMatches("s CONTAINS LIKE 'sh%%'", 1, 2);
            assertMatches("s CONTAINS LIKE '%%e'", 1, 2, 3);
            assertMatches("s CONTAINS < 'red'", 3);
            assertMatches("m CONTAINS KEY > 10", 1, 2);
            assertMatches("m CONTAINS KEY <= 10 AND s CONTAINS LIKE 'b%%'", 3);
            assertMatches("m CONTAINS KEY >= 10 AND k > 1 ALLOW FILTERING", 2, 3);
        });
    }

    /**
     * Without an ESCAPE clause, a backslash in a pattern is a character as any other.
     */
    @Test
    public void testLikeWithBackslash() throws Throwable
    {
        for (boolean indexed : new boolean[]{ true, false })
        {
            createTable("text", indexed);
            execute("INSERT INTO %s (k, s, l, m) VALUES (1, {'a\\%%b'}, ['a\\%%b'], {'a\\%%b': 'a\\%%b'})");
            execute("INSERT INTO %s (k, s, l, m) VALUES (2, {'a%%b'}, ['a%%b'], {'a%%b': 'a%%b'})");
            execute("INSERT INTO %s (k, s, l, m) VALUES (3, {'a\\'}, ['a\\'], {'a\\': 'a\\'})");
            String filtering = indexed ? "" : " ALLOW FILTERING";
            beforeAndAfterFlush(() -> {
                for (String contains : CONTAINS)
                {
                    assertMatches(contains + " LIKE 'a\\%%'" + filtering, 1, 3);
                    assertMatches(contains + " LIKE '%%\\%%b'" + filtering, 1);
                    assertMatches(contains + " LIKE 'a\\'" + filtering, 3);
                    assertMatches(contains + " LIKE 'a_'" + filtering, 3);
                    assertMatches(contains + " LIKE 'a!%%b' ESCAPE '!'" + filtering, 2);
                }
            });
        }
    }

    @Test
    public void testOrderByAndCount() throws Throwable
    {
        withFormats(() -> {
            createTable("int", true);
            createIndex("CREATE INDEX ON %s(n) USING 'sai'");
            for (int k = 1; k <= 10; k++)
                execute("INSERT INTO %s (k, s, l, m, n) VALUES (?, {5, 15, 25}, [15, 15, 25], {15: 15, 25: 25}, ?)", k, 10 - k);
            execute("INSERT INTO %s (k, s, l, m, n) VALUES (11, {5}, [5], {5: 5}, -1)");
        }, () -> {
            for (String contains : CONTAINS)
            {
                String where = "WHERE " + contains + " > 10";
                assertRows(execute("SELECT k FROM %s " + where + " ORDER BY n LIMIT 3"), row(10), row(9), row(8));
                assertRows(execute("SELECT k FROM %s " + where + " ORDER BY n DESC LIMIT 2"), row(1), row(2));
                for (boolean pushdown : new boolean[]{ false, true })
                {
                    try (WithProperties properties = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, pushdown))
                    {
                        assertRows(execute("SELECT COUNT(*) FROM %s " + where), row(10L));
                    }
                }
            }
        });

        createTable("text", true);
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        for (String insert : TAGS)
            execute(insert);
        for (int k = 1; k <= 6; k++)
            execute("UPDATE %s SET n = ? WHERE k = ?", -k, k);
        beforeAndAfterFlush(() -> {
            for (String contains : CONTAINS)
            {
                assertRows(execute("SELECT k FROM %s WHERE " + contains + " LIKE '%%hoe%%' ORDER BY n LIMIT 3"), row(5), row(3), row(2));
                assertRows(execute("SELECT COUNT(*) FROM %s WHERE " + contains + " LIKE '%%e%%'"), row(4L));
            }
        });
    }

    /**
     * Several conditions on a map need ALLOW FILTERING unless there is an index for each of them, which an ordering needs
     * in any case.
     */
    @Test
    public void testConditionWithoutIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, int>, n int)");
        createIndex("CREATE INDEX ON %s(VALUES(m)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (k, m, n) VALUES (1, {'a': 15}, 1)");
        execute("INSERT INTO %s (k, m, n) VALUES (2, {'b': 15}, 2)");
        execute("INSERT INTO %s (k, m, n) VALUES (3, {'a': 5}, 3)");

        String[] conditions = { "m CONTAINS > 10 AND m CONTAINS KEY LIKE 'a%%'",
                                "m CONTAINS > 10 AND m CONTAINS KEY < 'b'",
                                "m CONTAINS > 10 AND m CONTAINS KEY 'a'",
                                "m CONTAINS 15 AND m CONTAINS KEY LIKE 'a%%'",
                                "m CONTAINS > 10 AND m['a'] = 15" };
        for (String condition : conditions)
            assertNeedsFiltering(condition, "");

        String keys = createIndex("CREATE INDEX ON %s(KEYS(m)) USING 'sai'");
        String entries = createIndex("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai'");
        String excluded = " WITH excluded_indexes = {" + keys + ", " + entries + '}';
        beforeAndAfterFlush(() -> {
            for (String condition : conditions)
            {
                assertMatches(condition, 1);
                assertRows(execute("SELECT k FROM %s WHERE " + condition + " ORDER BY n LIMIT 1"), row(1));
                assertNeedsFiltering(condition, excluded);
            }
        });
    }

    private void assertNeedsFiltering(String condition, String options) throws Throwable
    {
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE,
                             "SELECT k FROM %s WHERE " + condition + options);
        assertMatches(condition + " ALLOW FILTERING" + options, 1);
        for (String filtering : new String[]{ "", " ALLOW FILTERING" })
            assertInvalidMessage(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_ALL_RESTRICTED_NON_PARTITION_KEY_COLUMNS_INDEXED_MESSAGE,
                                 "SELECT k FROM %s WHERE " + condition + " ORDER BY n LIMIT 1" + filtering + options);
    }

    @Test
    public void testAnalyzedElements() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>, m map<text, text>)");
        String analyzed = createIndex("CREATE INDEX ON %s(s) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(VALUES(m)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, s, m) VALUES (1, {'Red Shoe'}, {'Red Shoe': 'Red Shoe'})");

        for (String column : new String[]{ "s", "m" })
        {
            String like = String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_CONTAINS_LIKE_MESSAGE, Operator.CONTAINS_LIKE, column);
            assertInvalidMessage(like, "SELECT k FROM %s WHERE " + column + " CONTAINS LIKE 'Red%%' ALLOW FILTERING");
            // a range compares the elements, not their terms
            assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, column),
                                 "SELECT k FROM %s WHERE " + column + " CONTAINS > 'Red'");
            assertMatches(column + " CONTAINS > 'Red' AND " + column + " CONTAINS < 'red' ALLOW FILTERING", 1);
        }
        // the index is on the values of the map, not on its keys
        assertMatches("m CONTAINS KEY LIKE 'Red%%' ALLOW FILTERING", 1);

        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        beforeAndAfterFlush(() -> {
            assertMatches("s CONTAINS LIKE 'Red%%'", 1);
            assertMatches("s CONTAINS LIKE 'red%%'");
            assertMatches("s CONTAINS > 'Red'", 1);
            assertMatches("s CONTAINS 'red' WITH included_indexes = {" + analyzed + '}', 1);
        });
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t text, s set<text>, n set<int>, d list<duration>, m map<int, text>)");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX ON %s(VALUES(m)) USING 'sai'");

        assertInvalidMessage("Cannot use CONTAINS LIKE on non-collection column t", "SELECT k FROM %s WHERE t CONTAINS LIKE 'a%%'");
        assertInvalidMessage("Cannot use CONTAINS > on non-collection column t", "SELECT k FROM %s WHERE t CONTAINS > 'a'");
        assertInvalidMessage("Cannot use CONTAINS KEY LIKE on non-map column s", "SELECT k FROM %s WHERE s CONTAINS KEY LIKE 'a%%'");
        assertInvalidMessage(String.format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_CONTAINS_LIKE_MESSAGE, Operator.CONTAINS_LIKE, "n"),
                             "SELECT k FROM %s WHERE n CONTAINS LIKE ? ALLOW FILTERING", 1);
        assertInvalidMessage("Slice restrictions are not supported on collections containing durations",
                             "SELECT k FROM %s WHERE d CONTAINS > 1h ALLOW FILTERING");
        assertInvalidMessage("LIKE value can't be empty", "SELECT k FROM %s WHERE m CONTAINS LIKE '%%'");
        assertInvalidMessage("LIKE value can't be empty", "SELECT k FROM %s WHERE m CONTAINS LIKE ''");
        assertInvalidMessage("LIKE pattern can't end with its escape character", "SELECT k FROM %s WHERE m CONTAINS LIKE 'a!' ESCAPE '!'");
        assertInvalidMessage("Invalid null or unset value for LIKE on column m", "SELECT k FROM %s WHERE m CONTAINS LIKE ?", (Object) null);
        assertInvalidMessage("Unsupported null value for column n", "SELECT k FROM %s WHERE n CONTAINS > ?", (Object) null);

        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, "SELECT k FROM %s WHERE s CONTAINS LIKE 'a%%'");
        assertInvalidMessage(String.format(StatementRestrictions.HAS_UNSUPPORTED_INDEX_RESTRICTION_MESSAGE_SINGLE, "m"),
                             "SELECT k FROM %s WHERE m CONTAINS KEY > 1");
        assertInvalidMessage("Cannot use DELETE with CONTAINS >", "DELETE FROM %s WHERE k = 0 AND n CONTAINS > 1");
        assertInvalidMessage("Cannot use CONTAINS > in a materialized view",
                             "CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv AS SELECT * FROM %s WHERE k IS NOT NULL AND t IS NOT NULL AND n CONTAINS > 1 PRIMARY KEY (t, k)");
    }

    /**
     * An index on numbers doesn't hold empty values, which are less than the others, as it reports for CONTAINS.
     */
    @Test
    public void testEmptyValue() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<int>)");
        String index = createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        execute("INSERT INTO %s (k, s) VALUES (1, {5})");
        assertInvalidMessage(String.format(IndexContext.UNINDEXED_EMPTY_VALUE_ERROR_MESSAGE, index, "s", index),
                             "SELECT k FROM %s WHERE s CONTAINS <= blobAsInt(0x)");
        beforeAndAfterFlush(() -> {
            assertMatches("s CONTAINS > blobAsInt(0x)", 1);
            assertMatches("s CONTAINS < blobAsInt(0x)");
        });
    }

    /**
     * An empty element is less than the others, but an index on numbers doesn't hold it, so only filtering finds it.
     */
    @Test
    public void testStoredEmptyElement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, l list<int>)");
        String index = createIndex("CREATE INDEX ON %s(l) USING 'sai'");
        execute("INSERT INTO %s (k, l) VALUES (1, [7, blobAsInt(0x)])");
        execute("INSERT INTO %s (k, l) VALUES (2, [blobAsInt(0x)])");
        String filtering = " ALLOW FILTERING WITH excluded_indexes = {" + index + '}';
        beforeAndAfterFlush(() -> {
            assertMatches("l CONTAINS < 10", 1);
            assertMatches("l CONTAINS < 5");
            assertMatches("l CONTAINS >= 7", 1);
            assertMatches("l CONTAINS < 5" + filtering, 1, 2);
            assertMatches("l CONTAINS >= 7" + filtering, 1);
        });
    }

    /**
     * LIKE is not reserved, so it can be the name of a function whose result is the value of a CONTAINS, or of its
     * keyspace.
     */
    @Test
    public void testFunctionNamedLike() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>)");
        execute("INSERT INTO %s (k, s) VALUES (1, {'aa'})");
        execute("INSERT INTO %s (k, s) VALUES (2, {'a%%'})");
        execute("CREATE FUNCTION " + KEYSPACE + ".like (v text) RETURNS NULL ON NULL INPUT RETURNS text LANGUAGE java AS 'return v + v;'");
        try
        {
            assertMatches("s CONTAINS like('a') ALLOW FILTERING", 1);
            assertThat(execute("SELECT k FROM %s WHERE s CONTAINS LIKE 'a%%' ALLOW FILTERING")).hasSize(2);
        }
        finally
        {
            execute("DROP FUNCTION " + KEYSPACE + ".like");
        }

        execute("CREATE KEYSPACE like WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        try
        {
            execute("CREATE FUNCTION like.twice (v text) RETURNS NULL ON NULL INPUT RETURNS text LANGUAGE java AS 'return v + v;'");
            assertMatches("s CONTAINS like.twice('a') ALLOW FILTERING", 1);
        }
        finally
        {
            execute("DROP KEYSPACE like");
        }
    }
}
