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
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Restrictions on the entries of a map combined with other restrictions on the same map: a range with an equality, a
 * {@code !=} or a (NOT) CONTAINS (KEY), and several bounds on the same entry, on a non-frozen and a frozen map. The
 * rows of each query on an indexed table, from the coordinator and from the replica, with and without a limit, and in
 * pages, are those of the query filtered on a table without indexes, before and after flush and compaction.
 */
public class MapEntryRestrictionsTest extends SAITester
{
    private static final String[] MAPS = { null, "{}", "{1: 0}", "{1: 1}", "{1: 2}", "{1: 5, 2: 1}", "{2: 3}",
                                           "{1: 3, 2: 3, 3: 3}", "{1: 1, 2: 1}", "{3: 1}", "{1: 4, 2: 2}", "{2: 1}",
                                           "{1: 5, 2: 1, 3: 3}" };

    // the row that has v = 1, which the restrictions on v = 0 don't select
    private static final int OTHER_V = 12;

    private static final String DIFFERENT_KEYS = "M[1] > 0 AND M[2] != 1";

    // the restrictions, with M for the map, and the keys of the rows they select
    private static final Object[][] QUERIES = {
        { "M[1] > 0 AND M[1] = 1", 3, 8 },
        { "M[1] = 1 AND M[1] > 0", 3, 8 },
        { "M[1] > 0 AND M[1] != 2", 3, 5, 7, 8, 10, 12 },
        { "M[1] != 2 AND M[1] > 0", 3, 5, 7, 8, 10, 12 },
        StorageCompatibilityMode.current().threeValuedNegations()
        ? new Object[]{ DIFFERENT_KEYS, 7, 10 }
        : new Object[]{ DIFFERENT_KEYS, 3, 4, 7, 10 },
        { "M[2] = 1 AND M[1] > 0", 5, 8, 12 },
        { "M[1] > 0 AND M CONTAINS 3", 7, 12 },
        { "M[1] > 0 AND M CONTAINS KEY 2", 5, 7, 8, 10, 12 },
        { "M[1] > 0 AND M NOT CONTAINS 3", 3, 4, 5, 8, 10 },
        { "M[1] > 0 AND M NOT CONTAINS KEY 2", 3, 4 },
        { "M CONTAINS 1 AND M[1] <= 4", 3, 8 },
        { "M[1] > 0 AND M[1] > 1", 4, 5, 7, 10, 12 },
        { "M[1] <= 5 AND M[1] < 3", 2, 3, 4, 8 },
        { "M[1] > 0 AND M[1] < 5 AND M[1] >= 1", 3, 4, 7, 8, 10 },
        { "M[1] < 3 AND M[1] != 1 AND M[1] != 0", 4 },
        { "M[1] > 0 AND M[1] = 1 AND M CONTAINS KEY 2", 8 },
        { "M CONTAINS 3 OR M[1] > 3", 5, 6, 7, 10, 12 },
        { "M[2] = 1 OR M[1] < 1", 2, 5, 8, 11, 12 },
    };

    @BeforeClass
    public static void setUpNetwork() throws Throwable
    {
        requireNetwork();
    }

    @Test
    public void testWithoutIndexes()
    {
        testRestrictions();
    }

    @Test
    public void testEntriesIndex()
    {
        testRestrictions("ENTRIES(m)", "v");
    }

    @Test
    public void testKeysIndex()
    {
        testRestrictions("KEYS(m)", "v");
    }

    @Test
    public void testValuesIndex()
    {
        testRestrictions("VALUES(m)", "v");
    }

    @Test
    public void testFrozenMapIndex()
    {
        testRestrictions("FULL(fm)", "v");
    }

    @Test
    public void testFrozenMapIndexNeedsFiltering()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(FULL(fm)) USING 'StorageAttachedIndex'");

        assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE fm[1] = 1");
        assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE v = 0 AND fm[1] = 1");
    }

    @Test
    public void testPartlyIndexedRestrictionsNeedFiltering()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(m)) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, m) VALUES (0, {1: 1, 2: 3})");
        assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE m CONTAINS KEY 2 AND m[1] > 0");
        assertRows(execute("SELECT k FROM %s WHERE m CONTAINS KEY 2 AND m[1] > 0 ALLOW FILTERING"), row(0));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(m)) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, m) VALUES (0, {1: 1, 2: 3})");
        assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE m[1] > 0 AND m CONTAINS 3");
        assertRows(execute("SELECT k FROM %s WHERE m[1] > 0 AND m CONTAINS 3 ALLOW FILTERING"), row(0));
        assertRows(execute("SELECT k FROM %s WHERE m[1] > 0 AND m[2] = 3"), row(0));
    }

    @Test
    public void testFrozenPartitionKey()
    {
        String schema = "CREATE TABLE %s (fm frozen<map<int, int>> PRIMARY KEY, v int)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int k = 2; k < MAPS.length; k++)
        {
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (fm, v) VALUES (" + MAPS[k] + ", ?)", k);
        }

        for (String restrictions : new String[]{ "fm[1] = 1", "fm[1] != 1", "fm[1] > 1", "fm[1] > 0 AND fm CONTAINS KEY 2" })
        {
            List<Integer> expected = values(unindexed, restrictions, false);
            assertEquals(restrictions, expected, values(indexed, "v >= 0 AND " + restrictions, false));
            assertEquals(restrictions, expected, values(indexed, "v >= 0 AND " + restrictions, true));
        }
    }

    @Test
    public void testLargeEntries()
    {
        String schema = "CREATE TABLE %s (k int PRIMARY KEY, v int, m map<text, text>, fm frozen<map<text, text>>)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        // a value longer and a key as long as an entry of an entries index can't hold
        String large = "x".repeat(70000);
        String largeKey = "k".repeat(65535);
        List<Map<String, String>> maps = List.of(Map.of("small", "ok", "large", large), Map.of(largeKey, "ok"), Map.of("small", "no"));
        for (int k = 0; k < maps.size(); k++)
        {
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, v, m, fm) VALUES (?, 0, ?, ?)", k, maps.get(k), maps.get(k));
        }

        Object[][] queries = { { "[?] = ?", "small", "ok", 0 },
                               { "[?] > ?", "large", "a", 0 },
                               { "[?] = ?", largeKey, "ok", 1 },
                               StorageCompatibilityMode.current().threeValuedNegations()
                               ? new Object[]{ "[?] != ?", largeKey, "ok" }
                               : new Object[]{ "[?] != ?", largeKey, "ok", 0, 2 } };
        for (String column : new String[]{ "m", "fm" })
        {
            for (Object[] query : queries)
            {
                List<Integer> expected = new ArrayList<>();
                for (int i = 3; i < query.length; i++)
                    expected.add((Integer) query[i]);
                String restrictions = column + query[0];
                assertEquals(restrictions, expected, keys(unindexed, restrictions, false, query[1], query[2]));
                assertEquals(restrictions, expected, keys(indexed, "v = 0 AND " + restrictions, false, query[1], query[2]));
                assertEquals(restrictions, expected, keys(indexed, "v = 0 AND " + restrictions, true, query[1], query[2]));
            }
        }
    }

    @Test
    public void testRestrictionsOnTheSameEntry()
    {
        createTable("CREATE TABLE %s (partition int primary key, item_cost map<text, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(entries(item_cost)) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (partition, item_cost) VALUES (0, {'apple': 1, 'orange': 1})");
        execute("INSERT INTO %s (partition, item_cost) VALUES (1, {'apple': 7, 'orange': 2})");
        execute("INSERT INTO %s (partition, item_cost) VALUES (2, {'orange': 3})");

        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] <= 6 AND item_cost['apple'] < 10"), row(0));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] > 0 AND item_cost['apple'] > 1"), row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] > 0 AND item_cost['apple'] = 1"), row(0));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] = 1 AND item_cost['apple'] > 0"), row(0));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] > 0 AND item_cost['apple'] != 1 ALLOW FILTERING"),
                   row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] != 1 AND item_cost['apple'] > 0 ALLOW FILTERING"),
                   row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] > 0 AND item_cost['orange'] != 1 ALLOW FILTERING"),
                   row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost[?] > ? AND item_cost[?] > ?", "apple", 0, "apple", 1),
                   row(1));
    }

    @Test
    public void testBoundsOnDifferentEntries()
    {
        createTable("CREATE TABLE %s (partition int primary key, item_cost map<text, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(entries(item_cost)) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (partition, item_cost) VALUES (0, {'apple': 2, 'orange': 1})");
        execute("INSERT INTO %s (partition, item_cost) VALUES (1, {'apple': 5, 'orange': 4})");

        assertRows(execute("SELECT partition FROM %s WHERE item_cost['apple'] > 1 AND item_cost['orange'] > 3"), row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost[?] > ? AND item_cost[?] > ?", "apple", 1, "orange", 3),
                   row(1));
        assertRows(execute("SELECT partition FROM %s WHERE item_cost[?] < ? AND item_cost[?] < ?", "apple", 6, "orange", 2),
                   row(0));
    }

    @Test
    public void testLegacyEntriesIndex()
    {
        testRestrictions("legacy ENTRIES(m)");
    }

    @Test
    public void testLegacyFrozenMapIndex()
    {
        testRestrictions("legacy FULL(fm)");
    }

    @Test
    public void testBoundsOnTheSameEntryWithBindMarkers()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, int>, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(m)) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, m, fm) VALUES (0, {1: 2, 2: 1}, {1: 2, 2: 1})");
        execute("INSERT INTO %s (k, m, fm) VALUES (1, {1: 5, 2: 4}, {1: 5, 2: 4})");

        for (String column : new String[]{ "m", "fm" })
        {
            String query = "SELECT k FROM %s WHERE " + column + "[?] > ? AND " + column + "[?] > ? ALLOW FILTERING";
            assertRows(execute(query, 1, 1, 1, 3), row(1));
            assertRows(execute(query, 1, 1, 2, 3), row(1));
            assertRowsIgnoringOrder(execute(query, 1, 1, 1, 0), row(0), row(1));
            query = "SELECT k FROM %s WHERE " + column + "[?] < ? AND " + column + "[?] <= ? ALLOW FILTERING";
            assertRows(execute(query, 1, 6, 1, 2), row(0));
        }
    }

    /**
     * @param indexes the targets of the indexes of the table, SAI indexes unless prefixed with {@code legacy}
     */
    private void testRestrictions(String... indexes)
    {
        String schema = "CREATE TABLE %s (k int PRIMARY KEY, v int, m map<int, int>, fm frozen<map<int, int>>)";
        String unindexed = createTable(schema);
        String indexed = createTable(schema);
        for (String target : indexes)
        {
            if (target.startsWith("legacy "))
                createIndex("CREATE INDEX ON %s(" + target.substring(7) + ") USING 'legacy_local_table'");
            else
                createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
        }
        disableCompaction();

        for (int k = 0; k < MAPS.length; k++)
        {
            for (String table : new String[]{ unindexed, indexed })
            {
                int v = k == OTHER_V ? 1 : 0;
                if (MAPS[k] == null)
                    execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, v) VALUES (?, ?)", k, v);
                else
                    execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, v, m, fm) VALUES (?, ?, " + MAPS[k] + ", " + MAPS[k] + ')', k, v);
            }
            if (k == MAPS.length / 2)
                flush();
        }

        boolean indexesV = Arrays.asList(indexes).contains("v");
        checkRestrictions(unindexed, indexed, indexesV, "memtable and sstable");
        flush();
        checkRestrictions(unindexed, indexed, indexesV, "sstables");
        compact();
        checkRestrictions(unindexed, indexed, indexesV, "compacted");
    }

    private void checkRestrictions(String unindexed, String indexed, boolean indexesV, String source)
    {
        for (Object[] query : QUERIES)
        {
            List<Integer> expected = new ArrayList<>();
            for (int i = 1; i < query.length; i++)
                expected.add((Integer) query[i]);

            for (String column : new String[]{ "m", "fm" })
            {
                String restrictions = ((String) query[0]).replace("M", column);
                assertEquals(restrictions, expected, keys(unindexed, restrictions, false));

                // Network reads run in NONE. Rows 3 and 4 have no entry for key 2.
                List<Integer> paged = DIFFERENT_KEYS.equals(query[0]) ? List.of(7, 10) : expected;
                checkRestrictions(unindexed, indexed, restrictions, expected, paged, source);
                if (indexesV)
                {
                    // SAI on v filters the restrictions on the map, which must be in parentheses for that
                    String onV = "v = 0 AND (" + restrictions + ')';
                    List<Integer> expectedOnV = new ArrayList<>(expected);
                    expectedOnV.remove((Integer) OTHER_V);
                    assertEquals(source + ": " + onV, expectedOnV, keys(unindexed, onV, false));
                    assertTrue(onV, isFilteredBySAI(indexed, onV));
                    List<Integer> pagedOnV = new ArrayList<>(paged);
                    pagedOnV.remove((Integer) OTHER_V);
                    checkRestrictions(unindexed, indexed, onV, expectedOnV, pagedOnV, source);
                }
            }
        }
    }

    private void checkRestrictions(String unindexed, String indexed, String restrictions,
                                   List<Integer> expected, List<Integer> pagedExpected, String source)
    {
        List<Integer> limited = keys(unindexed, restrictions + " LIMIT 2", false);
        assertEquals(source + ": " + restrictions, expected, keys(indexed, restrictions, false));
        assertEquals(source + ", replica: " + restrictions, expected, keys(indexed, restrictions, true));
        assertEquals(source + ", limit: " + restrictions, limited, keys(indexed, restrictions + " LIMIT 2", false));
        assertEquals(source + ", replica, limit: " + restrictions, limited, keys(indexed, restrictions + " LIMIT 2", true));
        withStorageCompatibilityMode(StorageCompatibilityMode.NONE, () -> {
            assertEquals(source + ", pages: " + restrictions, pagedExpected, pagedKeys(indexed, restrictions));
            return null;
        });
    }

    private static boolean isFilteredBySAI(String table, String restrictions)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions + " ALLOW FILTERING";
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(query, ClientState.forInternalCalls());
        ReadQuery read = select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        return read instanceof ReadCommand && ((ReadCommand) read).isFilteredBySAI();
    }

    private List<Integer> keys(String table, String restrictions, boolean internal, Object... values)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions + " ALLOW FILTERING";
        UntypedResultSet rows = internal ? executeInternal(query, values) : execute(query, values);
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("k"));
        Collections.sort(keys);
        return keys;
    }

    private List<Integer> pagedKeys(String table, String restrictions)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions + " ALLOW FILTERING";
        List<Integer> keys = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNetWithPaging(query, 2))
            keys.add(row.getInt("k"));
        Collections.sort(keys);
        return keys;
    }

    private List<Integer> values(String table, String restrictions, boolean internal)
    {
        String query = "SELECT v FROM " + KEYSPACE + '.' + table + " WHERE " + restrictions + " ALLOW FILTERING";
        UntypedResultSet rows = internal ? executeInternal(query) : execute(query);
        List<Integer> values = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            values.add(row.getInt("v"));
        Collections.sort(values);
        return values;
    }
}
