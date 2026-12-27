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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.ACCORD_APPLY_AND_WAIT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_APPLY_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_INTEROP_APPLY_REQ;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Reads of a partition with filters, by Accord.
 */
@RequiresClusterMetadataService
public class AccordFilteringReadTest extends TestBaseImpl
{
    private static Cluster cluster;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        cluster = init(Cluster.build(3).withConfig(config -> config.set("paxos_variant", "v2")
                                                                   .set("dynamic_snitch", false)
                                                                   .set("sai_options", Collections.singletonMap("non_strict_replica_filtering_enabled", true))
                                                                   .with(GOSSIP).with(NETWORK)).start(), 3);
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    /**
     * Accord reads from a quorum while the table is migrated. Rows of one replica don't match on the other one, so that
     * the coordinator has to read more rows than the limit.
     */
    @Test
    public void testLimitWithDivergedReplicas()
    {
        String table = KEYSPACE + ".limited";
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        for (int c = 1; c <= 6; c++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v) VALUES (1, ?, 1)", ALL, c);
        migrateKey("limited");
        for (int node : new int[]{ 2, 3 })
        {
            for (int c : new int[]{ 1, 4 })
                cluster.get(node).executeInternal("UPDATE " + table + " SET v = 2 WHERE k = 1 AND c = ?", c);
        }

        String select = "SELECT c FROM " + table + " WHERE k = 1 AND v = 1";
        assertRows(cluster.coordinator(1).execute(select + " LIMIT 3 ALLOW FILTERING", SERIAL), row(2), row(3), row(5));
        assertRows(cluster.coordinator(1).execute(select + " ORDER BY c DESC LIMIT 3 ALLOW FILTERING", SERIAL), row(6), row(5), row(3));
        assertRows(cluster.coordinator(1).executeWithPaging(select + " ALLOW FILTERING", SERIAL, 2), row(2), row(3), row(5), row(6));
        assertRows(executeTransaction(select + " LIMIT 3 ALLOW FILTERING", SERIAL), row(2), row(3), row(5));

        // the limit per partition applies to the parts together
        assertRows(cluster.coordinator(1).execute(select + " PER PARTITION LIMIT 2 LIMIT 3 ALLOW FILTERING", SERIAL), row(2), row(3));
    }

    /**
     * The coordinator gets the partition in several parts, which all have the static row.
     */
    @Test
    public void testPagesInBytesWithStaticRow()
    {
        String table = KEYSPACE + ".byte_pages";
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, s text static, v int, t text, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        String text = "x".repeat(100);
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, s) VALUES (1, ?)", ALL, "s".repeat(200));
        for (int c = 1; c <= 20; c++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, t) VALUES (1, ?, 1, ?)", ALL, c, text);
        migrateKey("byte_pages");
        for (int node : new int[]{ 2, 3 })
        {
            for (int c = 1; c <= 20; c += 3)
                cluster.get(node).executeInternal("UPDATE " + table + " SET v = 2 WHERE k = 1 AND c = ?", c);
        }

        Iterator<Object[]> rows = cluster.coordinator(1).executeWithPagingInBytes("SELECT c, s, t FROM " + table + " WHERE k = 1 AND v = 1 ALLOW FILTERING", SERIAL, 1000);
        List<Integer> clusterings = new ArrayList<>();
        while (rows.hasNext())
            clusterings.add((Integer) rows.next()[0]);
        assertEquals(Arrays.asList(2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18, 20), clusterings);

        // an aggregation reads its pages in bytes too
        int subPageBytes = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getAggregationSubPageSize().bytes());
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1000)));
        try
        {
            assertRows(cluster.coordinator(1).execute("SELECT count(s), count(t) FROM " + table + " WHERE k = 1 AND v = 1 ALLOW FILTERING", SERIAL), row(13L, 13L));
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(subPageBytes)));
        }
    }

    /**
     * The row 1 has a value that has expired on two replicas, and an older one on the other replica. The row 2 has expired.
     */
    @Test
    public void testExpiredData()
    {
        String table = KEYSPACE + ".expired";
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v) VALUES (1, 1, 1)", ALL);
        migrateKey("expired");
        for (int node : new int[]{ 2, 3 })
            cluster.get(node).executeInternal("UPDATE " + table + " USING TTL 1 SET v = 1 WHERE k = 1 AND c = 1");
        for (int node = 1; node <= 3; node++)
            cluster.get(node).executeInternal("INSERT INTO " + table + " (k, c, v) VALUES (1, 2, 1) USING TTL 1");
        Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);

        String select = "SELECT c FROM " + table + " WHERE k = 1";
        assertRows(cluster.coordinator(1).execute(select, SERIAL), row(1));
        assertRows(executeTransaction(select, SERIAL), row(1));
        String filteringSelect = select + " AND v = 1 ALLOW FILTERING";
        assertRows(cluster.coordinator(1).execute(filteringSelect, SERIAL));
        assertRows(executeTransaction(filteringSelect, SERIAL));
    }

    /**
     * Only a test mode reads a range from several replicas.
     */
    @Test
    public void testExpiredRowInRange()
    {
        String table = KEYSPACE + ".expired_range";
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'test_interop_read'");
        for (int node = 1; node <= 3; node++)
            cluster.get(node).executeInternal("INSERT INTO " + table + " (k, c, v) VALUES (1, 1, 1) USING TTL 1");
        Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);

        assertRows(cluster.coordinator(1).execute("SELECT c FROM " + table, ConsistencyLevel.QUORUM));
    }

    @Test
    public void testIndexes()
    {
        for (String mode : new String[]{ "mixed_reads", "full" })
        {
            String table = createIndexedTable("indexed_" + mode, " WITH transactional_mode = '" + mode + '\'');
            insertRowsMatchingOneOrBothColumns(table);
            assertOnlyRowsMatchingBothColumns(table);
            assertThatThrownBy(() -> cluster.coordinator(1).execute("SELECT c FROM " + table + " WHERE k = 1 AND a = 1 AND b = 1", LOCAL_SERIAL))
                .hasMessageContaining("LOCAL_SERIAL is unsupported with Accord");
        }
    }

    /**
     * Range reads with an index leave its files usable for the next reads and flushes.
     */
    @Test
    public void testRepeatedRangeReadsWithIndex()
    {
        String table = createIndexedTable("indexed_range", " WITH transactional_mode = 'full'");
        for (int k = 1; k <= 3; k++)
        {
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, a) VALUES (?, 1, 1)", ConsistencyLevel.QUORUM, k);
            cluster.forEach(node -> node.flush(KEYSPACE));
            for (int i = 0; i < 3; i++)
                assertEquals(k, cluster.coordinator(1).execute("SELECT k FROM " + table + " WHERE a = 1", ConsistencyLevel.QUORUM).length);
        }
    }

    /**
     * Only one replica has applied an update. The coordinators read from different replicas.
     */
    @Test
    public void testUpdateAppliedOnOneReplica() throws Exception
    {
        String table = createIndexedTable("indexed_one_replica", " WITH transactional_mode = 'mixed_reads'");
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, a, b, d) VALUES (1, 1, 1, 1, 1)", ALL);
        cluster.filters().verbs(ACCORD_APPLY_REQ.id, ACCORD_APPLY_AND_WAIT_REQ.id, ACCORD_INTEROP_APPLY_REQ.id).to(1, 2).drop();
        Future<?> update = cluster.coordinator(3).asyncExecuteWithResult("UPDATE " + table + " SET d = 2 WHERE k = 1 AND c = 1 IF d = 1", ConsistencyLevel.QUORUM);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> cluster.get(3).executeInternal("SELECT d FROM " + table + " WHERE k = 1")[0][0].equals(2));

        for (int node = 1; node <= 3; node++)
            assertRows(cluster.coordinator(node).execute("SELECT d FROM " + table + " WHERE k = 1 AND a = 1 AND b = 1", SERIAL), row(2));
        update.cancel(true);
    }

    /**
     * Accord reads from a quorum, whose replicas all return the rows that match one of the columns too, as these haven't
     * been repaired.
     */
    @Test
    public void testIndexesOnMigratingTable()
    {
        String table = createIndexedTable("indexed_migrating", "");
        migrateKey("indexed_migrating");
        insertRowsMatchingOneOrBothColumns(table);
        assertOnlyRowsMatchingBothColumns(table);
    }

    /**
     * The replicas have to be asked for more rows, as the first one that they return matches only one of the columns. The
     * values of the other row are on different replicas.
     */
    @Test
    public void testLimitWithValuesOnDifferentReplicas()
    {
        String table = createIndexedTable("indexed_limited", "");
        migrateKey("indexed_limited");
        for (int node = 1; node <= 3; node++)
        {
            cluster.get(node).executeInternal("INSERT INTO " + table + " (k, c, a) VALUES (1, 1, 1)");
            cluster.get(node).executeInternal("INSERT INTO " + table + " (k, c, " + (node == 1 ? "a" : "b") + ") VALUES (1, 2, 1)");
        }

        String select = "SELECT c FROM " + table + " WHERE k = 1 AND a = 1 AND b = 1";
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, SERIAL })
            assertRows(executeTransaction(select + " LIMIT 1", cl), row(2));
        assertRows(cluster.coordinator(1).execute(select + " LIMIT 1", SERIAL), row(2));
        assertRows(cluster.coordinator(1).executeWithPaging(select, SERIAL, 1), row(2));
    }

    private static String createIndexedTable(String name, String options)
    {
        String table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, b int, d int, PRIMARY KEY (k, c))" + options);
        for (String column : new String[]{ "a", "b" })
            cluster.schemaChange("CREATE INDEX ON " + table + '(' + column + ") USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
        return table;
    }

    private static void insertRowsMatchingOneOrBothColumns(String table)
    {
        int[][] rows = { { 1, 1, 2 }, { 2, 1, 1 }, { 3, 2, 1 }, { 4, 1, 1 } };
        for (int[] row : rows)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, a, b, d) VALUES (1, ?, ?, ?, ?)", ALL, row[0], row[1], row[2], row[0]);
    }

    private static void assertOnlyRowsMatchingBothColumns(String table)
    {
        String select = "SELECT c FROM " + table + " WHERE k = 1 AND a = 1 AND ";
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, SERIAL })
        {
            assertRows(executeTransaction(select + "b = 1", cl), row(2), row(4));
            assertRows(executeTransaction(select + "b = 1 LIMIT 1", cl), row(2));
            assertRows(executeTransaction(select + "d > 1 ALLOW FILTERING", cl), row(2), row(4));
        }
        assertRows(cluster.coordinator(1).execute(select + "b = 1", SERIAL), row(2), row(4));
        assertRows(cluster.coordinator(1).execute(select + "b = 1 LIMIT 1", SERIAL), row(2));
        assertRows(cluster.coordinator(1).executeWithPaging(select + "b = 1", SERIAL, 1), row(2), row(4));
    }

    /**
     * A single replica answers the read, and filters the rows that the index finds.
     */
    @Test
    public void testDeletedElement()
    {
        String table = KEYSPACE + ".elements";
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, s set<int>, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
        cluster.schemaChange("CREATE INDEX ON " + table + "(a) USING 'legacy_local_table'");
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, a, s) VALUES (1, 1, 1, {1, 2})", ALL);
        cluster.coordinator(1).execute("UPDATE " + table + " SET s = s - {1} WHERE k = 1 AND c = 1", ALL);

        for (String key : new String[]{ "", "k = 1 AND " })
        {
            String select = "SELECT c FROM " + table + " WHERE " + key + "a = 1 AND s CONTAINS ";
            assertRows(cluster.coordinator(1).execute(select + "1 ALLOW FILTERING", SERIAL));
            assertRows(cluster.coordinator(1).execute(select + "2 ALLOW FILTERING", SERIAL), row(1));
        }
    }

    /**
     * Migrates a table to Accord up to the point where Accord can read it, and the key 1.
     */
    private static void migrateKey(String table)
    {
        cluster.schemaChange("ALTER TABLE " + KEYSPACE + '.' + table + " WITH transactional_mode = 'full'");
        cluster.get(1).nodetoolResult("repair", "-skip-paxos", "-skip-accord", KEYSPACE, table).asserts().success();
        cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + '.' + table + " WHERE k = 1", SERIAL);
    }

    private static Object[][] executeTransaction(String select, ConsistencyLevel cl)
    {
        return cluster.coordinator(1).execute("BEGIN TRANSACTION " + select + "; COMMIT TRANSACTION", cl);
    }
}
