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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableFunction;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.metrics.LatencyMetrics;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.Verb;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_RSP;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_RSP;
import static org.apache.cassandra.net.Verb.RANGE_RSP;
import static org.apache.cassandra.net.Verb.READ_RSP;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

/**
 * A request whose table or keyspace the coordinator drops while it waits for a replica returns its own result.
 */
public class ReadDuringDropTest extends TestBaseImpl
{
    @Test
    public void testSinglePartitionReadDuringDropTable() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            testReadDuringDrop(cluster, KEYSPACE, "single_partition", READ_RSP, false, ConsistencyLevel.ALL, m -> m.readLatency.tableOrKeyspaceMetric(), "DROP TABLE " + KEYSPACE + ".single_partition");
        }
    }

    @Test
    public void testRangeReadDuringDropTable() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            String name = createTable(cluster, KEYSPACE, "range");
            Object[][] rows = executeDuringDrop(cluster, RANGE_RSP, false, "SELECT * FROM " + name, ConsistencyLevel.ALL,
                                                awaitLocalLatency(cluster, KEYSPACE, "range", m -> m.rangeLatency.tableOrKeyspaceMetric()), "DROP TABLE " + name);
            assertRows(rows, row(1, 1));
        }
    }

    @Test
    public void testSerialReadDuringDropTable() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            testReadDuringDrop(cluster, KEYSPACE, "serial", READ_RSP, false, ConsistencyLevel.SERIAL, m -> m.readLatency.tableOrKeyspaceMetric(), "DROP TABLE " + KEYSPACE + ".serial");
        }
    }

    @Test
    public void testPaxosV2SerialReadDuringDropTable() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false).set("paxos_variant", "v2")).start()))
        {
            // node 1 needs the table to deserialize the prepare response, so hold it after it arrives
            testReadDuringDrop(cluster, KEYSPACE, "serial_v2", PAXOS2_PREPARE_RSP, true, ConsistencyLevel.SERIAL, m -> m.casPrepare.tableOrKeyspaceMetric(), "DROP TABLE " + KEYSPACE + ".serial_v2");
        }
    }

    @Test
    public void testReadDuringDropKeyspace() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            cluster.schemaChange("CREATE KEYSPACE dropped_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            testReadDuringDrop(cluster, "dropped_ks", "tbl", READ_RSP, false, ConsistencyLevel.ALL, m -> m.readLatency.tableOrKeyspaceMetric(), "DROP KEYSPACE dropped_ks");
        }
    }

    @Test
    public void testCasWriteDuringDropTable() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            String name = KEYSPACE + ".cas";
            cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
            Object[][] rows = executeDuringDrop(cluster, PAXOS_COMMIT_RSP, false, "INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", ConsistencyLevel.QUORUM,
                                                awaitLocalLatency(cluster, KEYSPACE, "cas", m -> m.casCommit.tableOrKeyspaceMetric()), "DROP TABLE " + name);
            assertRows(rows, row(true));
        }
    }

    private static Cluster startCluster() throws IOException
    {
        return init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)).start());
    }

    private static String createTable(Cluster cluster, String keyspace, String table)
    {
        String name = keyspace + '.' + table;
        cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
        cluster.coordinator(1).execute("INSERT INTO " + name + " (pk, v) VALUES (1, 1)", ConsistencyLevel.ALL);
        return name;
    }

    private static void testReadDuringDrop(Cluster cluster, String keyspace, String table, Verb heldResponse, boolean inbound, ConsistencyLevel consistencyLevel,
                                           SerializableFunction<TableMetrics, LatencyMetrics> localLatency, String drop) throws Exception
    {
        String name = createTable(cluster, keyspace, table);
        Object[][] rows = executeDuringDrop(cluster, heldResponse, inbound, "SELECT * FROM " + name + " WHERE pk = 1", consistencyLevel,
                                            awaitLocalLatency(cluster, keyspace, table, localLatency), drop);
        assertRows(rows, row(1, 1));
    }

    /**
     * Waits until node 1 has recorded the latency of its own part of the request, so that the drop doesn't fail it.
     */
    private static Runnable awaitLocalLatency(Cluster cluster, String keyspace, String table, SerializableFunction<TableMetrics, LatencyMetrics> latency)
    {
        return () -> await().until(() -> cluster.get(1).callOnInstance(() -> latency.apply(Keyspace.open(keyspace).getColumnFamilyStore(table).metric).latency.getCount()) > 0);
    }

    /**
     * Runs the query on node 1 and holds node 2's response until node 1 has applied the drop.
     */
    private static Object[][] executeDuringDrop(Cluster cluster, Verb heldResponse, boolean inbound, String query, ConsistencyLevel consistencyLevel, Runnable beforeDrop, String drop) throws Exception
    {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter filter = cluster.filters().inbound(inbound).verbs(heldResponse.id).from(2).to(1).messagesMatching((from, to, msg) -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(dropped);
            return false;
        }).drop();
        try
        {
            CompletableFuture<Object[][]> result = CompletableFuture.supplyAsync(() -> cluster.coordinator(1).execute(query, consistencyLevel));
            assertTrue(held.await(1, MINUTES));
            beforeDrop.run();
            cluster.get(1).schemaChangeInternal(drop);
            dropped.countDown();
            return result.get(1, MINUTES);
        }
        finally
        {
            dropped.countDown();
            filter.off();
        }
    }
}
