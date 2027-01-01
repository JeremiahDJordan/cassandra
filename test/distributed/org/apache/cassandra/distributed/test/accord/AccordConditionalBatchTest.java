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

package org.apache.cassandra.distributed.test.accord;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * A conditional batch leaves the same data if Accord executes it as if Paxos does.
 */
@RequiresClusterMetadataService
public class AccordConditionalBatchTest extends TestBaseImpl
{
    private static final String[] MEMTABLES = { "skiplist", "trie", "trie_stage3" };
    private static final String[] MODES = { "off", "full", "mixed_reads" };
    private static final String[] DELETIONS = { "", " AND c >= 2", " AND c = 2" };

    private static Cluster cluster;
    private static int key;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        cluster = init(Cluster.build(2)
                              .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                .set("memtable", Map.of("configurations",
                                                                        Map.of("skiplist", Map.of("class_name", "SkipListMemtable"),
                                                                               "trie", Map.of("class_name", "TrieMemtable"),
                                                                               "trie_stage3", Map.of("class_name", "TrieMemtableStage3")))))
                              .start());
        for (String memtable : MEMTABLES)
        {
            for (String mode : MODES)
            {
                String with = ") WITH transactional_mode = '" + mode + "' AND memtable = '" + memtable + '\'';
                cluster.schemaChange("CREATE TABLE " + table("t", memtable, mode) + " (k int, c int, s int static, sl list<int> static, " +
                                     "v int, x set<int>, l list<int>, PRIMARY KEY (k, c)" + with);
                cluster.schemaChange("CREATE TABLE " + table("kv", memtable, mode) + " (k int PRIMARY KEY, v int, x set<int>, l list<int>" + with);
            }
        }
    }

    @AfterClass
    public static void tearDownClass()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testInsertedRow()
    {
        for (String deletion : DELETIONS)
            assertSameAsPaxos("DELETE FROM t WHERE k = ?" + deletion,
                              "INSERT INTO t (k, c, v, x, l) VALUES (?, 2, 9, {9}, [9]) IF NOT EXISTS",
                              "INSERT INTO t (k, c, v) VALUES (?, 3, 9)",
                              "INSERT INTO t (k, c, v) VALUES (?, 0, 9)");
    }

    @Test
    public void testStaticColumns()
    {
        for (String deletion : DELETIONS)
            assertSameAsPaxos("DELETE FROM t WHERE k = ?" + deletion,
                              "UPDATE t SET s = 9, sl = sl + [9] WHERE k = ? IF s = 1");
    }

    @Test
    public void testTableWithoutClusteringColumns()
    {
        assertSameAsPaxos("DELETE FROM kv WHERE k = ?",
                          "INSERT INTO kv (k, v, x, l) VALUES (?, 9, {9}, [9]) IF NOT EXISTS");
    }

    @Test
    public void testOperationsOnDeletedRow()
    {
        for (String deletion : new String[]{ "", " AND c <= 1", " AND c = 1" })
            for (String change : new String[]{ "v = 9", "v += 1", "x = {9}", "x = x + {9}", "x = x - {1}",
                                               "l = [9]", "l = l + [9]", "l = [9] + l", "l = l - [1]", "l[0] = 9" })
                assertSameAsPaxos("DELETE FROM t WHERE k = ?" + deletion,
                                  "UPDATE t SET " + change + " WHERE k = ? AND c = 1 IF v = 1",
                                  "UPDATE t SET x = x + {9}, l = l + [9], s = 9 WHERE k = ? AND c = 2");
    }

    @Test
    public void testDeletedColumns()
    {
        assertSameAsPaxos("DELETE v, x, l FROM t WHERE k = ? AND c = 1",
                          "UPDATE t SET v = 9, x = x + {9}, l = l + [9] WHERE k = ? AND c = 1 IF v = 1");
        assertSameAsPaxos("DELETE v FROM t WHERE k = ? AND c = 1",
                          "UPDATE t USING TTL 1000 SET v += 1, x = x + {9}, l = l + [9] WHERE k = ? AND c = 1 IF v = 1");
        assertSameAsPaxos("DELETE x, l FROM t WHERE k = ? AND c = 1",
                          "UPDATE t SET x = {9}, l = [9] WHERE k = ? AND c = 1 IF v = 1");
    }

    @Test
    public void testOverwrittenCollections()
    {
        assertSameAsPaxos("UPDATE t SET x = {9}, l = [9] WHERE k = ? AND c = 1 IF v = 1",
                          "UPDATE t SET x = x + {8}, sl = [9] WHERE k = ? AND c = 1",
                          "DELETE FROM t WHERE k = ? AND c >= 2");
    }

    @Test
    public void testStatementWithTimestamp()
    {
        assertSameAsPaxos("UPDATE t USING TIMESTAMP 100 SET v = 9, x = {9} WHERE k = ? AND c = 1",
                          "INSERT INTO t (k, c, v) VALUES (?, 2, 9) IF NOT EXISTS");
        assertSameAsPaxos("DELETE FROM t USING TIMESTAMP 100 WHERE k = ? AND c <= 1",
                          "DELETE FROM t USING TIMESTAMP 100 WHERE k = ? AND c = 2",
                          "UPDATE t USING TIMESTAMP 200 SET v = 9, l = l + [9] WHERE k = ? AND c = 1",
                          "INSERT INTO t (k, c, v) VALUES (?, 2, 9) IF NOT EXISTS");
    }

    /**
     * Runs the batch with its statements in both orders on a table for each memtable and transactional mode.
     */
    private static void assertSameAsPaxos(String... statements)
    {
        List<String> reversed = new ArrayList<>(Arrays.asList(statements));
        Collections.reverse(reversed);
        for (List<String> ordered : List.of(Arrays.asList(statements), reversed))
        {
            key++;
            for (String memtable : MEMTABLES)
            {
                String expected = null;
                for (String mode : MODES)
                {
                    String result = executeBatch(ordered, memtable, mode);
                    if (expected == null)
                        expected = result;
                    assertEquals(memtable + ", " + mode + ": " + ordered, expected, result);
                }
            }
        }
    }

    private static String executeBatch(List<String> statements, String memtable, String mode)
    {
        String name = statements.get(0).contains(" kv ") ? "kv" : "t";
        String table = table(name, memtable, mode);
        if (name.equals("t"))
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, s, sl, v, x, l) VALUES (?, 1, 1, [1], 1, {1, 2}, [1, 2]) IF NOT EXISTS", ConsistencyLevel.QUORUM, key);

        StringBuilder batch = new StringBuilder("BEGIN BATCH ");
        for (String statement : statements)
            batch.append(statement.replace(' ' + name + ' ', ' ' + table + ' ').replace("?", Integer.toString(key))).append("; ");
        assertRows(cluster.coordinator(1).execute(batch.append("APPLY BATCH").toString(), ConsistencyLevel.QUORUM), row(true));
        return Arrays.deepToString(cluster.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = ?", ConsistencyLevel.SERIAL, key));
    }

    private static String table(String name, String memtable, String mode)
    {
        return KEYSPACE + '.' + name + '_' + memtable + '_' + mode;
    }
}
