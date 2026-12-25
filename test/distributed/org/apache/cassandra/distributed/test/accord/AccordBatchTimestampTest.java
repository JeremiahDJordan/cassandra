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

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.assertj.core.api.Assertions;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.JavaDriverUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordBatchTimestampTest extends TestBaseImpl
{
    private static final long HOUR_AGO = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()) - TimeUnit.HOURS.toMicros(1);
    private static final String[] TABLES = { "logged_tbl", "unlogged_tbl", "accord_tbl", "other_tbl" };

    private static Cluster cluster;
    private static com.datastax.driver.core.Cluster driver;
    private static Session session;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        cluster = init(Cluster.build(2)
                              .withConfig(c -> c.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                .set("memtable", Map.of("configurations",
                                                                        Map.of("skiplist", Map.of("class_name", "SkipListMemtable"),
                                                                               "trie", Map.of("class_name", "TrieMemtable")))))
                              .start());
        driver = JavaDriverUtils.create(cluster);
        session = driver.connect();
        for (String table : TABLES)
        {
            String mode = table.equals("other_tbl") ? "off" : "full";
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int, c int, v int, w int, PRIMARY KEY (k, c)) " +
                                              "WITH transactional_mode='" + mode + "'"));
        }
    }

    @AfterClass
    public static void tearDownClass()
    {
        if (driver != null)
            driver.close();
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void insertRows()
    {
        for (String table : TABLES)
            for (int k = 1; k <= 2; k++)
                execute("INSERT INTO %s." + table + " (k, c, v, w) VALUES (" + k + ", 1, 0, 0)", null);
    }

    @Test
    public void testClientClockBehind()
    {
        testBatch("", "UPDATE %s SET v = 1 WHERE k = 1 AND c = 1", "UPDATE %s SET v = 1 WHERE k = 2 AND c = 1");
        assertEquals(1, value("SELECT v FROM %s.logged_tbl WHERE k = 1"));
    }

    @Test
    public void testSeveralStatementsForARow()
    {
        testBatch("",
                  "UPDATE %s SET v = 2 WHERE k = 1 AND c = 1",
                  "UPDATE %s SET v = 3 WHERE k = 1 AND c = 1",
                  "UPDATE %s SET v = 1 WHERE k = 2 AND c = 1");
        testBatch("",
                  "DELETE FROM %s WHERE k = 1 AND c = 1",
                  "INSERT INTO %s (k, c, v) VALUES (1, 1, 4)",
                  "DELETE FROM %s WHERE k = 2 AND c = 1");
    }

    /**
     * Accord gives the deletion of a partition an earlier timestamp than the rows. A trie memtable has dropped them by then.
     */
    @Test
    public void testDeleteOfPartitionAndInsert()
    {
        testDeleteOfPartitionAndInsert("skiplist", true);
        testDeleteOfPartitionAndInsert("trie", false);
    }

    private static void testDeleteOfPartitionAndInsert(String memtable, boolean isKept)
    {
        for (String table : new String[]{ "logged_tbl", "unlogged_tbl" })
            cluster.schemaChange(withKeyspace("ALTER TABLE %s." + table + " WITH memtable = '" + memtable + '\''));
        testBatch("",
                  "INSERT INTO %s (k, c, v) VALUES (1, 1, 5)",
                  "DELETE FROM %s WHERE k = 1",
                  "INSERT INTO %s (k, c, v) VALUES (2, 1, 5)");
        assertEquals(isKept ? 1 : 0, execute("SELECT v FROM %s.logged_tbl WHERE k = 1", null).size());
    }

    @Test
    public void testUsingTimestamp()
    {
        testBatch(" USING TIMESTAMP 10", "UPDATE %s SET v = 1 WHERE k = 3 AND c = 1", "UPDATE %s SET v = 1 WHERE k = 4 AND c = 1");
        assertEquals(10, value("SELECT writetime(v) FROM %s.logged_tbl WHERE k = 3"));
        testBatch("", "UPDATE %s USING TIMESTAMP 11 SET v = 2 WHERE k = 3 AND c = 1", "UPDATE %s USING TIMESTAMP 12 SET v = 3 WHERE k = 4 AND c = 1");
        assertEquals(12, value("SELECT writetime(v) FROM %s.logged_tbl WHERE k = 4"));
    }

    @Test
    public void testOwnTimestampForSomeStatements()
    {
        assertMixedTimestampsRejected("BEGIN BATCH " +
                                      "UPDATE %1$s.logged_tbl SET v = 1 WHERE k = 1 AND c = 1; " +
                                      "UPDATE %1$s.logged_tbl USING TIMESTAMP 1 SET v = 1 WHERE k = 2 AND c = 1; " +
                                      "APPLY BATCH");
        assertMixedTimestampsRejected("BEGIN UNLOGGED BATCH " +
                                      "UPDATE %1$s.logged_tbl SET v = 1 WHERE k = 1 AND c = 1; " +
                                      "UPDATE %1$s.logged_tbl USING TIMESTAMP 1 SET v = 1 WHERE k = 2 AND c = 1; " +
                                      "APPLY BATCH");
        assertMixedTimestampsRejected("BEGIN BATCH " +
                                      "UPDATE %1$s.other_tbl SET v = 1 WHERE k = 1 AND c = 1; " +
                                      "UPDATE %1$s.logged_tbl USING TIMESTAMP 1 SET v = 1 WHERE k = 1 AND c = 1; " +
                                      "APPLY BATCH");
        // without a partition on Accord there is nothing to reject
        execute("BEGIN BATCH " +
                "UPDATE %1$s.other_tbl SET v = 1 WHERE k = 1 AND c = 1; " +
                "UPDATE %1$s.other_tbl USING TIMESTAMP 1 SET v = 1 WHERE k = 2 AND c = 1; " +
                "APPLY BATCH", null);
    }

    private static void assertMixedTimestampsRejected(String batch)
    {
        Assertions.assertThatThrownBy(() -> execute(batch, null))
                  .isInstanceOf(InvalidQueryException.class)
                  .hasMessageContaining("different time sources");
        assertEquals(0, value("SELECT v FROM %s.logged_tbl WHERE k = 1"));
        assertEquals(0, value("SELECT v FROM %s.other_tbl WHERE k = 1"));
    }

    /**
     * The batch log would replay the batch with its own timestamps
     */
    @Test
    public void testBatchWithOtherTable()
    {
        execute("BEGIN BATCH " +
                "UPDATE %1$s.accord_tbl SET v = 6 WHERE k = 5 AND c = 1; " +
                "UPDATE %1$s.other_tbl SET v = 6 WHERE k = 5 AND c = 1; " +
                "APPLY BATCH", HOUR_AGO);
        assertEquals(HOUR_AGO, value("SELECT writetime(v) FROM %s.accord_tbl WHERE k = 5"));
        assertEquals(HOUR_AGO, value("SELECT writetime(v) FROM %s.other_tbl WHERE k = 5"));
    }

    /**
     * Execute the batch with a client whose clock is behind, once logged and once unlogged, which has to give the same rows
     */
    private static void testBatch(String using, String... statements)
    {
        for (String table : new String[]{ "logged_tbl", "unlogged_tbl" })
        {
            StringBuilder batch = new StringBuilder("BEGIN ").append(table.equals("logged_tbl") ? "" : "UNLOGGED ").append("BATCH").append(using);
            for (String statement : statements)
                batch.append(' ').append(String.format(statement, KEYSPACE + '.' + table)).append(';');
            execute(batch.append(" APPLY BATCH").toString(), HOUR_AGO);
        }
        String expected = execute("SELECT * FROM %s.unlogged_tbl", null).toString();
        assertEquals(expected, execute("SELECT * FROM %s.logged_tbl", null).toString());
    }

    private static long value(String query)
    {
        Row row = execute(query, null).get(0);
        return ((Number) row.getObject(0)).longValue();
    }

    private static List<Row> execute(String query, Long timestamp)
    {
        SimpleStatement statement = new SimpleStatement(String.format(query, KEYSPACE));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        if (timestamp != null)
            statement.setDefaultTimestamp(timestamp);
        return session.execute(statement).all();
    }
}
