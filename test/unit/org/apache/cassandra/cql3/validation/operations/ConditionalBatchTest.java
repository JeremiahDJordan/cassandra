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

package org.apache.cassandra.cql3.validation.operations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import com.datastax.driver.core.SimpleStatement;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.ClientState;

/**
 * A conditional batch whose conditions hold leaves the same data as the same batch without the conditions.
 */
@RunWith(Parameterized.class)
public class ConditionalBatchTest extends CQLTester
{
    private static final Object[][] NO_ROWS = {};

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object> parameters()
    {
        return Arrays.asList("skiplist", "trie", "trie_stage1", "trie_stage2", "trie_stage3");
    }

    private final List<Runnable> reads = new ArrayList<>();
    private String conditionalTable;
    private String ordinaryTable;
    private int key;

    private void createTables(String definition)
    {
        String query = "CREATE TABLE %s (" + definition + ") WITH memtable = '" + memtable + '\'';
        conditionalTable = KEYSPACE + '.' + createTable(query);
        ordinaryTable = KEYSPACE + '.' + createTable(query);
    }

    /**
     * Runs all statements with and without their conditions. In the queries, {@code %1$s} is the table and {@code %2$d}
     * the partition key.
     */
    private void assertBatch(String select, Object[][] expected, List<String> existing, List<String> statements)
    {
        ++key;
        String batch = "BEGIN BATCH " + String.join("; ", statements) + "; APPLY BATCH";

        for (String table : Arrays.asList(ordinaryTable, conditionalTable))
        {
            for (String statement : existing)
                write(table, statement);
            write(table, batch);

            String query = String.format(select, table, key);
            Runnable read = () -> {
                try
                {
                    assertRows(execute(query), expected);
                }
                catch (AssertionError e)
                {
                    throw new AssertionError(query + " after " + batch, e);
                }
            };
            read.run();
            reads.add(read);
        }
    }

    private void write(String table, String query)
    {
        if (table.equals(conditionalTable))
            assertRows(execute(String.format(query, table, key)), row(true));
        else
            execute(String.format(query.replaceAll(" IF [^;]*", ""), table, key));
    }

    private void flushAndReadAgain()
    {
        flush(KEYSPACE, conditionalTable.substring(KEYSPACE.length() + 1));
        flush(KEYSPACE, ordinaryTable.substring(KEYSPACE.length() + 1));
        reads.forEach(Runnable::run);
    }

    @Test
    public void testDeletionsOfWrittenRows()
    {
        createTables("k int, c1 int, c2 int, s int static, v text, PRIMARY KEY (k, c1, c2)");

        assertDeletion("");
        assertDeletion(" AND c1 = 1",
                       row(2, 1, 5, "old"), row(3, 1, 5, "new"));
        assertDeletion(" AND c1 >= 1",
                       row(null, null, 5, null));
        assertDeletion(" AND c1 >= 2",
                       row(1, 1, 5, "old"), row(1, 2, 5, "old"), row(1, 3, 5, "new"));
        assertDeletion(" AND c1 = 1 AND c2 > 1",
                       row(1, 1, 5, "old"), row(2, 1, 5, "old"), row(3, 1, 5, "new"));
        assertDeletion(" AND c1 = 1 AND c2 = 3",
                       row(1, 1, 5, "old"), row(1, 2, 5, "old"), row(2, 1, 5, "old"), row(3, 1, 5, "new"));

        flushAndReadAgain();
    }

    private void assertDeletion(String restrictions, Object[]... expected)
    {
        List<String> existing = Arrays.asList("INSERT INTO %1$s (k, c1, c2, s, v) VALUES (%2$d, 1, 1, 1, 'old') IF NOT EXISTS",
                                              "INSERT INTO %1$s (k, c1, c2, v) VALUES (%2$d, 1, 2, 'old') IF NOT EXISTS",
                                              "INSERT INTO %1$s (k, c1, c2, v) VALUES (%2$d, 2, 1, 'old') IF NOT EXISTS");
        String delete = "DELETE FROM %1$s WHERE k = %2$d" + restrictions;
        String insert = "INSERT INTO %1$s (k, c1, c2, v) VALUES (%2$d, 1, 3, 'new') IF NOT EXISTS";
        String insertOther = "INSERT INTO %1$s (k, c1, c2, v) VALUES (%2$d, 3, 1, 'new')";
        String updateStatic = "UPDATE %1$s SET s = 5 WHERE k = %2$d IF s = 1";

        String select = "SELECT c1, c2, s, v FROM %1$s WHERE k = %2$d";
        assertBatch(select, expected, existing, Arrays.asList(delete, insert, insertOther, updateStatic));
        assertBatch(select, expected, existing, Arrays.asList(updateStatic, insertOther, insert, delete));
    }

    @Test
    public void testPartitionDeletionWithoutClustering()
    {
        createTables("k int PRIMARY KEY, v int, l set<int>");

        String delete = "DELETE FROM %1$s WHERE k = %2$d";
        String insert = "INSERT INTO %1$s (k, v, l) VALUES (%2$d, 1, {1}) IF NOT EXISTS";
        String select = "SELECT v, l FROM %1$s WHERE k = %2$d";
        assertBatch(select, NO_ROWS, Arrays.asList(), Arrays.asList(delete, insert));
        assertBatch(select, NO_ROWS, Arrays.asList(), Arrays.asList(insert, delete));

        flushAndReadAgain();
    }

    @Test
    public void testCollections()
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTables("k int, c int, v int, s set<int>, l list<int>, m map<int, int>, u " + type + ", " +
                     "static_v int static, static_s set<int> static, static_l list<int> static, static_m map<int, int> static, static_u " + type + " static, " +
                     "PRIMARY KEY (k, c)");

        assertChanges("s", "{1, 2}", set(3), "# = {3}");
        assertChanges("s", "{1, 2}", set(1, 2, 3), "# = # + {3}");
        assertChanges("s", "{1, 2}", set(2), "# = # - {1}");
        assertChanges("s", "{1, 2}", set(3, 4), "# = {3}", "# = # + {4}");

        assertChanges("l", "[1, 2]", list(3), "# = [3]");
        assertChanges("l", "[1, 2]", list(1, 2, 3), "# = # + [3]");
        assertChanges("l", "[1, 2]", list(0, 1, 2), "# = [0] + #");
        assertChanges("l", "[1, 2]", list(2), "# = # - [1]");
        assertChanges("l", "[1, 2]", list(9, 2), "#[0] = 9");
        assertChanges("l", "[1, 2]", list(3, 4), "# = [3]", "# = # + [4]");

        assertChanges("m", "{1: 1, 2: 2}", map(3, 3), "# = {3: 3}");
        assertChanges("m", "{1: 1, 2: 2}", map(1, 1, 2, 2, 3, 3), "# = # + {3: 3}");
        assertChanges("m", "{1: 1, 2: 2}", map(2, 2), "# = # - {1}");
        assertChanges("m", "{1: 1, 2: 2}", map(1, 9, 2, 2), "#[1] = 9");
        assertChanges("m", "{1: 1, 2: 2}", map(3, 3, 4, 4), "# = {3: 3}", "#[4] = 4");

        assertChanges("u", "{a: 1, b: 2}", userType("a", 3, "b", null), "# = {a: 3}");
        assertChanges("u", "{a: 1, b: 2}", userType("a", 3, "b", 2), "#.a = 3");
        assertChanges("u", "{a: 1, b: 2}", userType("a", null, "b", 2), "#.a = null");
        assertChanges("u", "{a: 1, b: 2}", userType("a", 3, "b", 4), "# = {a: 3}", "#.b = 4");

        flushAndReadAgain();
    }

    /**
     * Makes the changes, with {@code #} for the column, in rows 0 and 7 and the static row, without and with a deletion
     * that covers row 7.
     */
    private void assertChanges(String column, String existing, Object expected, String... changes)
    {
        List<String> inserts = new ArrayList<>();
        List<String> statements = new ArrayList<>();
        for (int c : new int[]{ 0, 7 })
            inserts.add(String.format("INSERT INTO %%1$s (k, c, v, static_v, %1$s, static_%1$s) VALUES (%%2$d, %2$d, 1, 1, %3$s, %3$s) IF NOT EXISTS",
                                      column, c, existing));
        for (String change : changes)
        {
            for (int c : new int[]{ 0, 7 })
                statements.add("UPDATE %1$s SET " + change.replace("#", column) + " WHERE k = %2$d AND c = " + c + " IF v = 1");
            statements.add("UPDATE %1$s SET " + change.replace("#", "static_" + column) + " WHERE k = %2$d IF static_v = 1");
        }

        String select = String.format("SELECT c, %1$s, static_%1$s FROM %%1$s WHERE k = %%2$d", column);
        assertBatch(select, new Object[][]{ row(0, expected, expected), row(7, expected, expected) }, inserts, statements);
        statements.add("DELETE FROM %1$s WHERE k = %2$d AND c > 5");
        assertBatch(select, new Object[][]{ row(0, expected, expected) }, inserts, statements);
    }

    @Test
    public void testOverwrittenCollectionThroughPaxos() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x set<int>) WITH memtable = '" + memtable + '\'');

        executeNet("INSERT INTO %s (k, v, x) VALUES (1, 1, {1, 2}) IF NOT EXISTS");
        executeNet("UPDATE %s SET x = {3} WHERE k = 1 IF v = 1");
        assertRowsNet(executeNet("SELECT x FROM %s"), row(set(3)));
        flush();
        assertRowsNet(executeNet("SELECT x FROM %s"), row(set(3)));
    }

    /**
     * Columns dropped and added again keep the values of a client whose clock is behind the drop, as they get the
     * timestamp of the ballot.
     */
    @Test
    public void testReaddedColumnsThroughPaxos() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (k int, c int, v int, x set<int>, s int static, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + '\'');
        long beforeDrop = ClientState.getTimestamp();
        alterTable("ALTER TABLE %s DROP (v, x, s)");
        alterTable("ALTER TABLE %s ADD (v int, x set<int>)");
        alterTable("ALTER TABLE %s ADD s int static");

        String batch = "BEGIN BATCH " +
                       "DELETE FROM %1$s WHERE k = 1 AND c > 5; " +
                       "INSERT INTO %1$s (k, c, v, x) VALUES (1, 1, 1, {1}) IF NOT EXISTS; " +
                       "INSERT INTO %1$s (k, c, v, x) VALUES (1, 7, 1, {1}); " +
                       "UPDATE %1$s SET s = 1 WHERE k = 1; " +
                       "APPLY BATCH";
        assertRowsNet(sessionNet().execute(new SimpleStatement(formatQuery(batch)).setDefaultTimestamp(beforeDrop)), row(true));
        assertRowsNet(executeNet("SELECT c, v, x, s FROM %s"), row(1, 1, set(1), 1));
        flush();
        assertRowsNet(executeNet("SELECT c, v, x, s FROM %s"), row(1, 1, set(1), 1));
    }
}
