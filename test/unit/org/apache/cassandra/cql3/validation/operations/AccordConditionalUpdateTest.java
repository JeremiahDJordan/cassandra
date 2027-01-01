/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.cql3.validation.operations;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;

/**
 * Conditional updates of tables with a {@code transactional_mode}, which Accord executes.
 */
public class AccordConditionalUpdateTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testConditionsOnStaticAndRegularColumn()
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
        exec("INSERT INTO %s (k, c, s, v) VALUES (1, 1, 10, 0)");

        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 10 AND v = 99"), row(false, 0, 10));
        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 99 AND v = 0"), row(false, 0, 10));
        assertRowsNet(exec("SELECT v FROM %s WHERE k = 1"), row(0));

        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 10 AND v = 0"), row(true));
        assertRowsNet(exec("SELECT v FROM %s WHERE k = 1"), row(1));
    }

    // the content of a partition of the tables of assertConditionalUpdate, with rows that all have v = 1
    private static final String STATIC = "INSERT INTO %1$s (k, s) VALUES (%2$d, 1)";
    private static final String ROW_1 = "INSERT INTO %1$s (k, c, v) VALUES (%2$d, 1, 1)";
    private static final String ROW_2 = "INSERT INTO %1$s (k, c, v) VALUES (%2$d, 2, 1)";

    @Test
    public void testStaticConditionWithoutConditionalRow()
    {
        createTables();
        String update = "UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 2 IF s = 1 AND v = null";

        assertConditionalUpdate(contents(), update, row(false));
        assertConditionalUpdate(contents(ROW_1), update, row(false), row(1, null, 1));
        assertConditionalUpdate(contents(STATIC), update, row(true), row(2, 1, 9));
        assertConditionalUpdate(contents(STATIC, ROW_1), update, row(true), row(1, 1, 1), row(2, 1, 9));

        // the answer has the static column if the row doesn't exist
        update = "UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 2 IF s = 1 AND v = 1";
        assertConditionalUpdate(contents(STATIC, ROW_1), update, row(false, null, 1), row(1, 1, 1));

        update = "UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 2 IF s = null AND v = null";
        assertConditionalUpdate(contents(STATIC), update, row(false, null, 1), row(null, 1, null));
        assertConditionalUpdate(contents(ROW_1), update, row(true), row(1, null, 1), row(2, null, 9));

        String batch = "BEGIN BATCH UPDATE %1$s SET s = 9 WHERE k = %2$d IF s = 1; INSERT INTO %1$s (k, c, v) VALUES (%2$d, 2, 9) IF NOT EXISTS; APPLY BATCH";
        assertConditionalUpdate(contents(STATIC, ROW_1), batch, row(true), row(1, 9, 1), row(2, 9, 9));
    }

    @Test
    public void testStaticConditionInPartitionWithTombstones()
    {
        createTables();
        int threshold = DatabaseDescriptor.getTombstoneFailureThreshold();
        DatabaseDescriptor.setTombstoneFailureThreshold(5);
        try
        {
            for (String table : tables)
            {
                exec("INSERT INTO " + table + " (k, s) VALUES (0, 1)");
                for (int c = 0; c < 10; c++)
                    exec("DELETE FROM " + table + " WHERE k = 0 AND c = " + c);
                assertRowsNet(exec("UPDATE " + table + " SET v = 9 WHERE k = 0 AND c = 20 IF s = 1 AND v = null"), row(true));
                assertRowsNet(exec("SELECT s, v FROM " + table + " WHERE k = 0 AND c = 20"), row(1, 9));
            }
        }
        finally
        {
            DatabaseDescriptor.setTombstoneFailureThreshold(threshold);
        }
    }

    @Test
    public void testExistenceOfStaticRow()
    {
        createTables();

        String update = "UPDATE %1$s SET s = 9 WHERE k = %2$d IF EXISTS";
        assertConditionalUpdate(contents(), update, row(false));
        assertConditionalUpdate(contents(ROW_1), update, row(false, KEY, 1, null, null), row(1, null, 1));
        assertConditionalUpdate(contents(STATIC), update, row(true), row(null, 9, null));

        String insert = "INSERT INTO %1$s (k, s) VALUES (%2$d, 9) IF NOT EXISTS";
        assertConditionalUpdate(contents(), insert, row(true), row(null, 9, null));
        assertConditionalUpdate(contents(ROW_1), insert, row(true), row(1, 9, 1));
        assertConditionalUpdate(contents(STATIC), insert, row(false, KEY, null, 1, null), row(null, 1, null));
    }

    @Test
    public void testExistenceOfSeveralStaticColumns()
    {
        createTables(", l list<int> static");
        String list = "INSERT INTO %1$s (k, l) VALUES (%2$d, [1])";
        String update = "UPDATE %1$s SET s = 9 WHERE k = %2$d IF EXISTS";
        for (String content : new String[]{ STATIC, list })
            assertConditionalUpdate(contents(content), update, row(true), row(null, 9, null));
        String insert = "INSERT INTO %1$s (k, s) VALUES (%2$d, 9) IF NOT EXISTS";
        assertConditionalUpdate(contents(STATIC), insert, row(false, KEY, null, null, 1, null), row(null, 1, null));
        assertConditionalUpdate(contents(list), insert, row(false, KEY, null, list(1), null, null), row(null, null, null));
    }

    @Test
    public void testExistenceOfSeveralRows()
    {
        createTables();

        String update1 = "UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 1 IF EXISTS; ";
        String update2 = "UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 2 IF EXISTS; ";
        String batch = "BEGIN BATCH " + update1 + update2 + "APPLY BATCH";
        assertConditionalUpdate(contents(ROW_1), batch, row(false, KEY, 1, null, 1), row(1, null, 1));
        assertConditionalUpdate(contents(ROW_2), batch, row(false, KEY, 2, null, 1), row(2, null, 1));
        assertConditionalUpdate(contents(ROW_1, ROW_2), batch, row(true), row(1, null, 9), row(2, null, 9));

        batch = "BEGIN BATCH " + update1 + "INSERT INTO %1$s (k, c, v) VALUES (%2$d, 2, 9) IF NOT EXISTS; APPLY BATCH";
        assertConditionalUpdate(contents(ROW_1), batch, row(true), row(1, null, 9), row(2, null, 9));

        // neither condition holds
        assertConditionalUpdate(contents(ROW_2), batch, row(false, KEY, 2, null, 1), row(2, null, 1));
        batch = "BEGIN BATCH INSERT INTO %1$s (k, c, v) VALUES (%2$d, 1, 9) IF NOT EXISTS; " + update2 + "APPLY BATCH";
        assertConditionalUpdate(contents(ROW_1), batch, row(false, KEY, 1, null, 1), row(1, null, 1));

        batch = "BEGIN BATCH INSERT INTO %1$s (k, s) VALUES (%2$d, 9) IF NOT EXISTS; " + update2 + "APPLY BATCH";
        assertConditionalUpdate(contents(ROW_1), batch, row(false), row(1, null, 1));
        assertConditionalUpdate(contents(ROW_2), batch, row(true), row(2, 9, 9));
        assertConditionalUpdate(contents(STATIC, ROW_1), batch, row(false, KEY, null, 1, null), row(1, 1, 1));
    }

    @Test
    public void testUpdateOfCurrentValue()
    {
        createTables();

        // the row isn't the first of the partition
        String update = "UPDATE %1$s SET v += 1 WHERE k = %2$d AND c = 2 IF s = 1";
        assertConditionalUpdate(contents(STATIC, ROW_1, ROW_2), update, row(true), row(1, 1, 1), row(2, 1, 2));
        assertConditionalUpdate(contents(STATIC, ROW_1), update, row(true), row(1, 1, 1));

        // a refused update of a missing row doesn't answer with another row
        assertConditionalUpdate(contents(ROW_1), update, row(false), row(1, null, 1));
        update = "BEGIN BATCH UPDATE %1$s SET v += 1 WHERE k = %2$d AND c = 2 IF s = 5; APPLY BATCH";
        assertConditionalUpdate(contents(STATIC, ROW_1), update, row(false, KEY, null, 1), row(1, 1, 1));

        // the static column has a value, but the row doesn't exist
        update = "UPDATE %1$s SET s += 1, v = 9 WHERE k = %2$d AND c = 2 IF v = null";
        assertConditionalUpdate(contents(STATIC, ROW_1), update, row(true), row(1, 2, 1), row(2, 2, 9));

        // the only condition on a row is on another one
        String batch = "BEGIN BATCH UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 1 IF v = 1; UPDATE %1$s SET v += 1 WHERE k = %2$d AND c = 2 IF s = 1; APPLY BATCH";
        assertConditionalUpdate(contents(STATIC, ROW_1, ROW_2), batch, row(true), row(1, 1, 9), row(2, 1, 2));
        // the answer only has the row with the condition
        batch = "BEGIN BATCH UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 2 IF v = 5; UPDATE %1$s SET v += 1 WHERE k = %2$d AND c = 1 IF s = 1; APPLY BATCH";
        assertConditionalUpdate(contents(STATIC, ROW_1, ROW_2), batch, row(false, KEY, 2, 1, 1), row(1, 1, 1), row(2, 1, 1));
    }

    @Test
    public void testExistenceNextToUpdateOfCurrentValue()
    {
        createTables(", l list<int>");
        String batch = "BEGIN BATCH UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 1 IF EXISTS; UPDATE %1$s SET l = l - [1] WHERE k = %2$d AND c = 2; APPLY BATCH";
        assertConditionalUpdate(contents(ROW_2), batch, row(false), row(2, null, 1));

        // the answer doesn't have the static column that only the update needs
        createTables(", l list<int> static");
        String list = "INSERT INTO %1$s (k, s, l) VALUES (%2$d, 1, [1])";
        batch = "BEGIN BATCH UPDATE %1$s SET v = 9 WHERE k = %2$d AND c = 1 IF %3$s; UPDATE %1$s SET l = l - [1] WHERE k = %2$d; APPLY BATCH";
        for (String condition : new String[]{ "EXISTS", "v = 1" })
            assertConditionalUpdate(contents(list), batch.replace("%3$s", condition), row(false), row(null, 1, null));
        assertConditionalUpdate(contents(list, ROW_1), batch.replace("%3$s", "v = 5"), row(false, KEY, 1, 1), row(1, 1, 1));
    }

    @Test
    public void testListsOfRowsWithoutCondition()
    {
        createTables(", l list<int>, sl list<int> static");
        for (String table : tables)
        {
            for (String column : new String[]{ "l", "sl" })
            {
                String where = " WHERE k = %1$d" + (column.equals("l") ? " AND c = 2" : "");
                assertBatchChangingList(table, column, "UPDATE " + table + " SET " + column + " = " + column + " - [1]" + where, list(2));
                assertBatchChangingList(table, column, "UPDATE " + table + " SET " + column + "[0] = 9" + where, list(9, 2));
                assertBatchChangingList(table, column, "DELETE " + column + "[0] FROM " + table + where, list(2));
            }
        }
    }

    /**
     * Runs the change of a list in a batch whose only condition is on another row, first with a condition that isn't met.
     */
    private void assertBatchChangingList(String table, String column, String change, Object expected)
    {
        key++;
        exec("INSERT INTO " + table + " (k, c, v, sl) VALUES (" + key + ", 1, 1, [1, 2])");
        exec("INSERT INTO " + table + " (k, c, v, l) VALUES (" + key + ", 2, 1, [1, 2])");

        String batch = "BEGIN BATCH UPDATE " + table + " SET v = 9 WHERE k = %1$d AND c = 1 IF v = %2$d; " + change + "; APPLY BATCH";
        String select = "SELECT c, " + column + " FROM " + table + " WHERE k = " + key + " AND c = 2";
        assertRowsNet(exec(String.format(batch, key, 5)), row(false, key, 1, 1));
        assertRowsNet(exec(select), row(2, list(1, 2)));
        assertRowsNet(exec(String.format(batch, key, 1)), row(true));
        assertRowsNet(exec(select), row(2, expected));
    }

    private static final Object KEY = new Object();
    private String[] tables;
    private int key;

    private void createTables()
    {
        createTables("");
    }

    private void createTables(String columns)
    {
        String table = "CREATE TABLE %s (k int, c int, s int static, v int" + columns + ", PRIMARY KEY (k, c))";
        // with test_interop_read Accord reads with the consistency level of the statement, as it does for a table that is migrating
        tables = new String[]{ KEYSPACE + '.' + createTable(table),
                               KEYSPACE + '.' + createTable(table + " WITH transactional_mode = 'full'"),
                               KEYSPACE + '.' + createTable(table + " WITH transactional_mode = 'test_interop_read'") };
    }

    private static String[] contents(String... inserts)
    {
        return inserts;
    }

    /**
     * Paxos and Accord have the same result for the update of a new partition with the given contents.
     *
     * @param answer the row that the update returns, with {@code KEY} for the partition key
     * @param rows the clustering, static and regular column of the rows after the update
     */
    private void assertConditionalUpdate(String[] contents, String update, Object[] answer, Object[]... rows)
    {
        key++;
        for (int i = 0; i < answer.length; i++)
            answer[i] = answer[i] == KEY ? key : answer[i];

        for (String table : tables)
        {
            for (String insert : contents)
                exec(String.format(insert, table, key));
            assertRowsNet(exec(String.format(update, table, key)), answer);
            assertRowsNet(exec("SELECT c, s, v FROM " + table + " WHERE k = " + key), rows);
        }
    }

    private ResultSet exec(String query)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        statement.setSerialConsistencyLevel(ConsistencyLevel.SERIAL);
        // the driver's timestamps can be newer than Paxos ballots, which have milliseconds
        statement.setDefaultTimestamp(1);
        return sessionNet().execute(statement);
    }
}
