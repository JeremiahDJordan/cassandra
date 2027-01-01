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

package org.apache.cassandra.index.internal;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests queries by an index that run while a write to the indexed table is being applied.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "Run a query after a row was given to the indexes",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager$WriteTimeTransaction",
                           targetMethod = "onInserted",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.index.internal.CassandraIndexQueryDuringWriteTest.runDuringWrite()"),
                   @BMRule(name = "Run a query after an updated row was given to the indexes",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager$WriteTimeTransaction",
                           targetMethod = "onUpdated",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.index.internal.CassandraIndexQueryDuringWriteTest.runDuringWrite()"),
                   @BMRule(name = "Run a query when a trie memtable starts a row, after it has given the one before to the indexes",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager$WriteTimeTransaction",
                           targetMethod = "startRow",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.index.internal.CassandraIndexQueryDuringWriteTest.runDuringWrite()"),
                   @BMRule(name = "Run a query after the indexes have finished the update",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager$WriteTimeTransaction",
                           targetMethod = "commit",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.index.internal.CassandraIndexQueryDuringWriteTest.runDuringWrite()") })
public class CassandraIndexQueryDuringWriteTest extends CQLTester
{
    private static final String[] MEMTABLES = { "skiplist", "trie_stage1", "trie_stage2", "trie_stage3", "trie" };

    private static volatile Runnable duringWrite;
    private static volatile boolean failIndexWrite;
    private static int queries;

    public static void runDuringWrite()
    {
        Runnable runnable = duringWrite;
        if (runnable == null)
            return;

        queries++;
        runnable.run();
    }

    @After
    public void clearDuringWrite()
    {
        duringWrite = null;
    }

    @Test
    public void testInsertedRows() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
            createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
            execute("INSERT INTO %s (k, c, v) VALUES (0, 3, 1)");

            writeWithQuery("INSERT INTO %1$s (k, c, v) VALUES (0, 1, 1); INSERT INTO %1$s (k, c, v) VALUES (0, 2, 1);");

            assertRows(execute("SELECT c FROM %s WHERE v = 1"), row(1), row(2), row(3));
        }
    }

    @Test
    public void testUpdatedRows() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
            createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
            execute("INSERT INTO %s (k, c, v) VALUES (0, 1, 0)");
            execute("INSERT INTO %s (k, c, v) VALUES (0, 2, 0)");

            writeWithQuery("UPDATE %1$s SET v = 1 WHERE k = 0 AND c = 1; UPDATE %1$s SET v = 1 WHERE k = 0 AND c = 2;");

            assertRows(execute("SELECT c FROM %s WHERE v = 1"), row(1), row(2));
            assertEmpty(execute("SELECT c FROM %s WHERE v = 0"));
        }
    }

    @Test
    @BMRule(name = "Fail the first write to the index",
            targetClass = "org.apache.cassandra.db.CassandraTableWriteHandler",
            targetMethod = "write",
            condition = "NOT $3 AND $1.metadata().isIndex() AND org.apache.cassandra.index.internal.CassandraIndexQueryDuringWriteTest.failIndexWrite()",
            action = "throw new IllegalStateException(\"Failed index write\")")
    public void testFailedEntryKeepsTheOthers() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
            createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");

            failIndexWrite = true;
            String batch = "BEGIN UNLOGGED BATCH INSERT INTO %1$s (k, c, v) VALUES (0, 1, 1); INSERT INTO %1$s (k, c, v) VALUES (0, 2, 2); APPLY BATCH";
            assertThatThrownBy(() -> execute(String.format(batch, KEYSPACE + '.' + currentTable()))).hasStackTraceContaining("Failed index write");

            assertFalse(failIndexWrite);
            assertRows(execute("SELECT c FROM %s WHERE v = 2"), row(2));
        }
    }

    public static boolean failIndexWrite()
    {
        boolean fail = failIndexWrite;
        failIndexWrite = false;
        return fail;
    }

    private void writeWithQuery(String updates) throws Throwable
    {
        queries = 0;
        duringWrite = this::queryByIndex;
        execute(String.format("BEGIN UNLOGGED BATCH " + updates + " APPLY BATCH", KEYSPACE + '.' + currentTable()));
        duringWrite = null;
        // some memtables call both onUpdated and startRow for an updated row
        assertTrue("Expected queries for the two rows and at the end, got " + queries, queries >= 3);
    }

    private void queryByIndex()
    {
        try
        {
            execute("SELECT c FROM %s WHERE v = 1");
        }
        catch (Throwable t)
        {
            throw new RuntimeException(t);
        }
    }
}
