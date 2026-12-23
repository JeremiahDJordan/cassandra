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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * BETWEEN on SAI indexes of numeric, decimal, varint and inet columns, of clustering, partition key and static
 * columns, and in the filtering of a read that SAI serves, selects the rows that filtering without an index selects,
 * from the coordinator and from the replica, with a limit and in pages, in memtables and sstables. Bounds out of order
 * select no row. A literal index doesn't serve it.
 */
public class BetweenTest extends SAITester
{
    private static StorageCompatibilityMode configuredMode;

    // served by the indexes
    private static final String[] RESTRICTIONS = { "n BETWEEN 2 AND 5",
                                                   "n BETWEEN 5 AND 2",
                                                   "n BETWEEN 3 AND 3",
                                                   "n BETWEEN 2 AND 5 AND n != 3",
                                                   "n BETWEEN 2 AND 5 OR n = 9",
                                                   "n BETWEEN 5 AND 2 OR n = 9",
                                                   "d BETWEEN 1.0 AND 2.5",
                                                   "d BETWEEN 1.25 AND 1.75",
                                                   "ip BETWEEN '127.0.0.2' AND '127.0.0.4'",
                                                   "ip BETWEEN '::1' AND '::ffff'",
                                                   "t BETWEEN 't2' AND 't5'",
                                                   "c BETWEEN 2 AND 4",
                                                   "c BETWEEN 4 AND 2",
                                                   "c BETWEEN 2 AND 4 AND n > 2" };

    // filtered in a read that the index on n serves
    private static final String[] FILTERED_RESTRICTIONS = { "n >= 0 AND t BETWEEN 't2' AND 't5'",
                                                            "n >= 0 AND t BETWEEN 't2' AND 't5' AND t != 't3'",
                                                            "n >= 0 AND t >= 't2' AND t <= 't5' AND t != 't3'",
                                                            "n >= 0 AND t BETWEEN 't2' AND 't5' AND t NOT IN ('t3', 't4')",
                                                            "n >= 0 AND u BETWEEN 'u2' AND 'u5' AND u != 'u3'",
                                                            "n >= 0 AND u BETWEEN 'u5' AND 'u2'",
                                                            "n >= 0 AND (u BETWEEN 'u2' AND 'u3' OR u = 'u7')" };

    @BeforeClass
    public static void setUpNetwork() throws Throwable
    {
        requireNetwork();

        // BETWEEN is refused in the compatibility modes before 6.0
        configuredMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @AfterClass
    public static void restoreStorageCompatibilityMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(configuredMode);
    }

    @Test
    public void testBetween() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int, c int, n int, d decimal, ip inet, t text, u text, PRIMARY KEY (k, c)) " +
                        "WITH CLUSTERING ORDER BY (c DESC)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        for (String column : new String[]{ "c", "n", "d", "ip", "t" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");

        for (int k = 0; k < 10; k++)
        {
            String ip = k % 2 == 0 ? "127.0.0." + k : "::" + k;
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, c, n, d, ip, t, u) VALUES (?, ?, ?, ?, '" + ip + "', ?, ?)",
                        k, k % 5, k, BigDecimal.valueOf(k).divide(BigDecimal.valueOf(2)), "t" + k, "u" + k);
        }

        beforeAndAfterFlush(() -> {
            for (String restrictions : RESTRICTIONS)
                assertSameRows(unindexed, indexed, restrictions, "");
            for (String restrictions : FILTERED_RESTRICTIONS)
            {
                assertTrue(restrictions, isFilteredBySAI(indexed, restrictions));
                assertSameRows(unindexed, indexed, restrictions, " ALLOW FILTERING");
            }

            String query = "SELECT k FROM " + KEYSPACE + '.' + indexed + " WHERE n BETWEEN 2 AND 7 ORDER BY n %s LIMIT 3";
            assertRows(execute(String.format(query, "ASC")), row(2), row(3), row(4));
            assertRows(execute(String.format(query, "DESC")), row(7), row(6), row(5));
        });
    }

    @Test
    public void testKeyAndStaticColumns() throws Throwable
    {
        String schema = "CREATE TABLE %s (p1 int, p2 int, c int, s int static, v int, PRIMARY KEY ((p1, p2), c))";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        for (String column : new String[]{ "p2", "s", "v" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");

        for (int p = 0; p < 6; p++)
        {
            for (String table : new String[]{ unindexed, indexed })
            {
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (p1, p2, s) VALUES (?, ?, ?)", p, p, p);
                // partitions 4 and 5 have only a static row
                if (p < 4)
                {
                    execute("INSERT INTO " + KEYSPACE + '.' + table + " (p1, p2, c, v) VALUES (?, ?, 0, ?)", p, p, p);
                    execute("INSERT INTO " + KEYSPACE + '.' + table + " (p1, p2, c, v) VALUES (?, ?, 1, ?)", p, p, p + 10);
                }
            }
        }

        beforeAndAfterFlush(() -> {
            for (String restrictions : new String[]{ "p2 BETWEEN 1 AND 3", "s BETWEEN 2 AND 4", "s BETWEEN 4 AND 2",
                                                     "s BETWEEN 1 AND 2 OR v = 13", "s BETWEEN 1 AND 4 AND v BETWEEN 10 AND 12" })
            {
                List<String> expected = primaryKeys(unindexed, restrictions + " ALLOW FILTERING", false);
                assertEquals(restrictions, expected, primaryKeys(indexed, restrictions, false));
                assertEquals(restrictions, expected, primaryKeys(indexed, restrictions, true));
            }
        });
    }

    @Test
    public void testRoundingTypes() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int PRIMARY KEY, vi varint, dl decimal)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        createIndex("CREATE CUSTOM INDEX ON %s(vi) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(dl) USING 'StorageAttachedIndex'");

        // values that only differ past the bytes that the index keeps of them
        BigInteger large = BigInteger.TEN.pow(60);
        BigDecimal precise = new BigDecimal("1." + "0".repeat(60));
        for (int k = 0; k < 6; k++)
        {
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, vi, dl) VALUES (?, ?, ?)",
                        k, large.add(BigInteger.valueOf(k)), precise.add(BigDecimal.valueOf(k, 60)));
        }

        beforeAndAfterFlush(() -> {
            for (int[] bounds : new int[][]{ { 1, 3 }, { 2, 2 }, { 3, 1 } })
            {
                String query = "SELECT k FROM " + KEYSPACE + ".%s WHERE vi BETWEEN ? AND ?";
                BigInteger lower = large.add(BigInteger.valueOf(bounds[0]));
                BigInteger upper = large.add(BigInteger.valueOf(bounds[1]));
                assertEquals(keys(execute(String.format(query, unindexed) + " ALLOW FILTERING", lower, upper)),
                             keys(execute(String.format(query, indexed), lower, upper)));

                query = "SELECT k FROM " + KEYSPACE + ".%s WHERE dl BETWEEN ? AND ?";
                BigDecimal lowerDecimal = precise.add(BigDecimal.valueOf(bounds[0], 60));
                BigDecimal upperDecimal = precise.add(BigDecimal.valueOf(bounds[1], 60));
                assertEquals(keys(execute(String.format(query, unindexed) + " ALLOW FILTERING", lowerDecimal, upperDecimal)),
                             keys(execute(String.format(query, indexed), lowerDecimal, upperDecimal)));
            }
        });
    }

    @Test
    public void testMixedInet() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int PRIMARY KEY, ip inet)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        createIndex("CREATE CUSTOM INDEX ON %s(ip) USING 'StorageAttachedIndex'");

        // IPv4-mapped IPv6 addresses, which a string would give as IPv4 addresses, are written as blobs
        String mapped1234 = "blobAsInet(0x00000000000000000000ffff01020304)";
        String mapped127003 = "blobAsInet(0x00000000000000000000ffff7f000003)";
        String[] addresses = { "'1.0.0.0'", "'1.2.3.4'", "'100::'", mapped1234, "'127.0.0.3'", mapped127003, "'7f00:3::'" };
        for (int k = 0; k < addresses.length; k++)
        {
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, ip) VALUES (?, " + addresses[k] + ')', k);
        }

        beforeAndAfterFlush(() -> {
            for (String restrictions : new String[]{ "ip BETWEEN '1.0.0.0' AND '1.2.3.4'", "ip BETWEEN '::' AND '1.2.3.4'",
                                                     "ip BETWEEN '1.0.0.0' AND " + mapped1234,
                                                     "ip BETWEEN " + mapped1234 + " AND " + mapped127003,
                                                     "ip BETWEEN '127.0.0.2' AND '127.0.0.4'",
                                                     "ip BETWEEN '::1' AND " + mapped127003,
                                                     "ip = '1.2.3.4'", "ip = " + mapped1234 })
                assertSameRows(unindexed, indexed, restrictions, "");
        });
    }

    /**
     * Asserts that the rows of the query with the given restrictions on the indexed table, from the coordinator and
     * the replica, with a limit and in pages, are those of the query filtered on the table without indexes.
     */
    private void assertSameRows(String unindexed, String indexed, String restrictions, String allowFiltering)
    {
        List<Integer> expected = keys(unindexed, restrictions + " ALLOW FILTERING", false);
        List<Integer> limited = keys(unindexed, restrictions + " LIMIT 2 ALLOW FILTERING", false);
        assertEquals(restrictions, expected, keys(indexed, restrictions + allowFiltering, false));
        assertEquals(restrictions, expected, keys(indexed, restrictions + allowFiltering, true));
        assertEquals(restrictions, limited, keys(indexed, restrictions + " LIMIT 2" + allowFiltering, false));
        assertEquals(restrictions, limited, keys(indexed, restrictions + " LIMIT 2" + allowFiltering, true));
        List<Integer> paged = new ArrayList<>();
        executeNetWithPaging("SELECT k FROM " + KEYSPACE + '.' + indexed + " WHERE " + restrictions + allowFiltering, 2)
            .forEach(row -> paged.add(row.getInt("k")));
        Collections.sort(paged);
        assertEquals(restrictions, expected, paged);
    }

    /**
     * BETWEEN with empty bounds gives what the two comparisons give: an index of a non-literal type doesn't hold the
     * empty values, so the range of the empty value alone is refused, and any other is served.
     */
    @Test
    public void testBetweenWithEmptyBounds() throws Throwable
    {
        String empty = "blobAsInt(0x)";
        for (String order : new String[]{ "ASC", "DESC" })
        {
            String table = createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c " + order + ')');
            Map<String, String> indexes = new HashMap<>();
            for (String column : new String[]{ "c", "v" })
                indexes.put(column, createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'"));
            execute("INSERT INTO %s (k, c, v) VALUES (0, blobAsInt(0x), blobAsInt(0x))");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 3, 3)");

            beforeAndAfterFlush(() -> {
                for (String column : indexes.keySet())
                {
                    String index = indexes.get(column);
                    for (String format : new String[]{ "%1$s BETWEEN %2$s AND %3$s", "%1$s >= %2$s AND %1$s <= %3$s" })
                    {
                        assertKeys(table, order, String.format(format, column, empty, "2"), 1);
                        assertKeys(table, order, String.format(format, column, "1", empty));
                        assertKeys(table, order, String.format(format, column, "1", "2"), 1);

                        String selectsEmpty = String.format(format, column, empty, empty);
                        assertRefused(table, order, selectsEmpty, String.format(IndexContext.UNINDEXED_EMPTY_VALUE_ERROR_MESSAGE, index, column, index));
                        assertKeys(table, order, selectsEmpty + " ALLOW FILTERING WITH excluded_indexes = {" + index + '}', 0);
                    }
                    for (String bounds : new String[]{ "null AND 2", "1 AND null", "null AND " + empty, empty + " AND null" })
                        assertRefused(table, order, column + " BETWEEN " + bounds, "Invalid null value for column " + column);
                }
            });
        }
    }

    private void assertKeys(String table, String order, String restrictions, Integer... expected)
    {
        assertEquals(order + ' ' + restrictions, List.of(expected), keys(table, restrictions, false));
    }

    private void assertRefused(String table, String order, String restrictions, String message)
    {
        assertThatThrownBy(() -> keys(table, restrictions, false))
        .as("%s %s", order, restrictions)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(message);
    }

    private static boolean isFilteredBySAI(String table, String restrictions)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions + " ALLOW FILTERING";
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(query, ClientState.forInternalCalls());
        ReadQuery read = select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        return read instanceof ReadCommand && ((ReadCommand) read).isFilteredBySAI();
    }

    private List<Integer> keys(String table, String restrictions, boolean internal)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions;
        return keys(internal ? executeInternal(query) : execute(query));
    }

    private static List<Integer> keys(UntypedResultSet rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("k"));
        Collections.sort(keys);
        return keys;
    }

    private List<String> primaryKeys(String table, String restrictions, boolean internal)
    {
        String query = "SELECT p1, p2, c FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions;
        UntypedResultSet rows = internal ? executeInternal(query) : execute(query);
        List<String> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("p1") + ":" + row.getInt("p2") + ':' + (row.has("c") ? row.getInt("c") : "static"));
        Collections.sort(keys);
        return keys;
    }
}
