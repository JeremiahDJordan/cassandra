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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Indexes on the keys, values and entries of frozen collections (CASSANDRA-18492) give the rows that filtering an
 * unindexed copy of the table gives, from memtables, flushed, compacted and rebuilt indexes.
 */
public class FrozenCollectionElementsIndexTest extends SAITester.Versioned
{
    private static final String[] RESTRICTIONS = {
        "l CONTAINS 1", "l CONTAINS 2", "l CONTAINS 3", "l CONTAINS 4", "l CONTAINS 9", "l NOT CONTAINS 1", "l NOT CONTAINS 3",
        "s CONTAINS 'a'", "s CONTAINS 'b'", "s CONTAINS 'z'", "s NOT CONTAINS 'a'",
        "m CONTAINS KEY 1", "m CONTAINS KEY 3", "m CONTAINS KEY 9", "m NOT CONTAINS KEY 1",
        "m CONTAINS 'a'", "m CONTAINS 'b'", "m CONTAINS 'z'", "m NOT CONTAINS 'a'",
        "m[1] = 'a'", "m[1] != 'a'", "m[1] > 'a'", "m[3] = 'a'", "m[9] = 'z'", "m = {1: 'a'}",
        "pl CONTAINS 1", "pl CONTAINS 2", "pl CONTAINS 5",
        "cl CONTAINS 1", "cl CONTAINS 3",
        "st[1] = 10", "st[1] = 20", "st[3] = 30", "st[2] != 20",
        "l CONTAINS 1 AND m[1] = 'a'", "l CONTAINS 1 AND l CONTAINS 2", "m CONTAINS KEY 1 AND m CONTAINS 'b'"
    };

    private static StorageCompatibilityMode originalMode;

    private String twin;

    @BeforeClass
    public static void setupClass()
    {
        // indexes on the elements of frozen collections are refused in the compatibility modes before 6.0
        originalMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @AfterClass
    public static void restoreStorageCompatibilityMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(originalMode);
    }

    @Test
    public void testMatchesFiltering() throws Throwable
    {
        String schema = "CREATE TABLE %s (pk int, pl frozen<list<int>>, cl frozen<set<int>>, st frozen<map<int, int>> static, " +
                        "l frozen<list<int>>, s frozen<set<text>>, m frozen<map<int, text>>, PRIMARY KEY ((pk, pl), cl))";
        twin = createTable(schema);
        createTable(schema);
        for (String target : new String[]{ "VALUES(pl)", "VALUES(cl)", "ENTRIES(st)", "VALUES(l)", "VALUES(s)", "KEYS(m)", "VALUES(m)", "ENTRIES(m)", "FULL(m)" })
            createIndex("CREATE INDEX ON %s(" + target + ") USING 'sai'");

        write("INSERT INTO %s (pk, pl, cl, st, l, s, m) VALUES (0, [1, 2], {1}, {1: 10}, [1, 2, 3], {'a', 'b'}, {1: 'a', 2: 'b'})");
        write("INSERT INTO %s (pk, pl, cl, l, s, m) VALUES (0, [1, 2], {2}, [3, 3], {'b'}, {2: 'b'})");
        write("INSERT INTO %s (pk, pl, cl, st, l, s, m) VALUES (1, [2], {1, 3}, {2: 20}, [], {}, {})");
        write("INSERT INTO %s (pk, pl, cl, m) VALUES (1, [2], {4}, {3: 'c'})");
        write("INSERT INTO %s (pk, pl, cl, st, l, s, m) VALUES (2, [3, 1], {5}, {1: 20}, [5], {'c'}, {1: 'b', 3: 'a'})");
        write("INSERT INTO %s (pk, pl, cl, l, s, m) VALUES (3, [4], {6}, [1], {'a'}, {1: 'a'})");
        write("INSERT INTO %s (pk, pl, cl, l, m) VALUES (4, [5], {7}, [9], {9: 'z'}) USING TTL 1");
        Thread.sleep(2000);
        assertMatchesTwin();
        // the row written with a TTL has expired
        assertEmpty(execute("SELECT pk FROM %s WHERE l CONTAINS 9"));

        flush();
        assertMatchesTwin();
        assertEmpty(execute("SELECT pk FROM %s WHERE l CONTAINS 9"));

        write("UPDATE %s SET l = [4] WHERE pk = 0 AND pl = [1, 2] AND cl = {1}");
        write("UPDATE %s SET m = null WHERE pk = 2 AND pl = [3, 1] AND cl = {5}");
        write("DELETE FROM %s WHERE pk = 1 AND pl = [2] AND cl = {4}");
        write("UPDATE %s SET st = {3: 30} WHERE pk = 0 AND pl = [1, 2]");
        write("UPDATE %s USING TIMESTAMP 1 SET s = {'z'} WHERE pk = 2 AND pl = [3, 1] AND cl = {5}");
        write("INSERT INTO %s (pk, pl, cl, l, m) VALUES (5, [1], {1}, [1, 1], {1: 'a'})");
        assertMatchesTwin();

        flush();
        assertMatchesTwin();

        compact();
        assertMatchesTwin();

        rebuildTableIndexes();
        waitForTableIndexesQueryable();
        assertMatchesTwin();
    }

    private void write(String query)
    {
        execute(query);
        execute(String.format(query, KEYSPACE + '.' + twin));
    }

    private void assertMatchesTwin()
    {
        for (String restriction : RESTRICTIONS)
        {
            String select = "SELECT pk, pl, cl FROM %s WHERE " + restriction;
            Object[][] expected = getRows(execute(String.format(select, KEYSPACE + '.' + twin) + " ALLOW FILTERING"));
            assertRowsIgnoringOrder(execute(select), expected);
            assertRowsIgnoringOrder(executeInternal(select), expected);
        }
    }
}
