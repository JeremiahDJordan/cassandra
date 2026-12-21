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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableFunction;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.metrics.LatencyMetrics;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.MUTATION_RSP;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_RSP;
import static org.apache.cassandra.net.Verb.PAXOS2_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_RSP;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.RANGE_RSP;
import static org.apache.cassandra.net.Verb.READ_RSP;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

/**
 * A request whose table or keyspace a node drops while the request waits for it returns its own result.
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
        try (Cluster cluster = startCasCluster("v2"))
        {
            // node 1 needs the table to deserialize the prepare response, so hold it after it arrives
            testReadDuringDrop(cluster, KEYSPACE, "serial_v2", PAXOS2_PREPARE_RSP, true, ConsistencyLevel.SERIAL, m -> m.casPrepare.tableOrKeyspaceMetric(), "DROP TABLE " + KEYSPACE + ".serial_v2");
        }
    }

    @Test
    public void testReadDuringDropKeyspace() throws Exception
    {
        testReadDuringDropKeyspace(READ_RSP, "SELECT * FROM dropped_read_ks.tbl WHERE pk = 1");
    }

    @Test
    public void testRangeReadDuringDropKeyspace() throws Exception
    {
        testReadDuringDropKeyspace(RANGE_RSP, "SELECT * FROM dropped_read_ks.tbl");
    }

    @Test
    public void testWriteDuringDropKeyspace() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            cluster.schemaChange("CREATE KEYSPACE dropped_write_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE dropped_write_ks.tbl (pk int PRIMARY KEY, v int)");
            executeDuringDrop(cluster, MUTATION_RSP, false, "INSERT INTO dropped_write_ks.tbl (pk, v) VALUES (1, 1)", ConsistencyLevel.ALL,
                              awaitLocalLatency(cluster, "dropped_write_ks", "tbl", m -> m.writeLatency.tableOrKeyspaceMetric()), "DROP KEYSPACE dropped_write_ks");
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

    @Test
    public void testCasProposedToReplicaThatDroppedTable() throws Exception
    {
        testCasProposedToReplicaThatDroppedTable("v1", PAXOS_PROPOSE_REQ);
    }

    @Test
    public void testCasProposedToReplicaThatDroppedTablePaxosV2() throws Exception
    {
        testCasProposedToReplicaThatDroppedTable("v2", PAXOS2_PROPOSE_REQ);
    }

    @Test
    public void testCasCommittedToReplicaThatDroppedTable() throws Exception
    {
        testCasCommittedToReplicaThatDroppedTable("v1");
    }

    @Test
    public void testCasCommittedToReplicaThatDroppedTablePaxosV2() throws Exception
    {
        testCasCommittedToReplicaThatDroppedTable("v2");
    }

    @Test
    public void testCasWithContentionDuringDropTable() throws Exception
    {
        testCasWithContentionDuringDrop("v1", KEYSPACE, "DROP TABLE " + KEYSPACE + ".cas_contention");
    }

    @Test
    public void testCasWithContentionDuringDropTablePaxosV2() throws Exception
    {
        testCasWithContentionDuringDrop("v2", KEYSPACE, "DROP TABLE " + KEYSPACE + ".cas_contention");
    }

    @Test
    public void testCasWithContentionDuringDropKeyspace() throws Exception
    {
        testCasWithContentionDuringDrop("v2", "dropped_ks", "DROP KEYSPACE dropped_ks");
    }

    private static void testReadDuringDropKeyspace(Verb heldResponse, String select) throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            cluster.schemaChange("CREATE KEYSPACE dropped_read_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            createTable(cluster, "dropped_read_ks", "tbl");
            Object[][] rows = executeDuringDrop(cluster, heldResponse, false, select, ConsistencyLevel.ALL,
                                                () -> await().until(() -> cluster.get(1).callOnInstance(() -> {
                                                    ColumnFamilyStore store = Keyspace.open("dropped_read_ks").getColumnFamilyStore("tbl");
                                                    return store.metric.readLatency.tableOrKeyspaceMetric().latency.getCount() + store.metric.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
                                                }) > 0),
                                                "DROP KEYSPACE dropped_read_ks");
            assertRows(rows, row(1, 1));
        }
    }

    private static void testCasProposedToReplicaThatDroppedTable(String paxosVariant, Verb propose) throws Exception
    {
        try (Cluster cluster = startCasCluster(paxosVariant))
        {
            String name = KEYSPACE + ".cas_propose";
            cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
            // node 2 needs the table to deserialize the commit, which only node 1 has to apply at ONE
            cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).from(1).to(2).drop();
            // and to deserialize the proposal, so hold it after it arrives
            Object[][] rows = executeDuringDrop(cluster, propose, true, 1, 2, "INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", ConsistencyLevel.ONE,
                                                () -> {}, "DROP TABLE " + name);
            assertRows(rows, row(true));
        }
    }

    private static void testCasCommittedToReplicaThatDroppedTable(String paxosVariant) throws Exception
    {
        try (Cluster cluster = startCasCluster(paxosVariant))
        {
            String name = KEYSPACE + ".cas_commit";
            cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
            // node 2 needs the table to deserialize the commit, so hold it after it arrives
            Object[][] rows = executeDuringDrop(cluster, PAXOS_COMMIT_REQ, true, 1, 2, "INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", ConsistencyLevel.QUORUM,
                                                () -> {}, "DROP TABLE " + name);
            assertRows(rows, row(true));
        }
    }

    private static void testCasWithContentionDuringDrop(String paxosVariant, String keyspace, String drop) throws Exception
    {
        try (Cluster cluster = startCasCluster(paxosVariant))
        {
            if (!keyspace.equals(KEYSPACE))
                cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            String name = keyspace + ".cas_contention";
            cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
            promiseLaterBallot(cluster, 2, keyspace, "cas_contention");
            Object[][] rows = executeDuringDrop(cluster, PAXOS_COMMIT_RSP, false, "INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", ConsistencyLevel.QUORUM,
                                                awaitLocalLatency(cluster, keyspace, "cas_contention", m -> m.casCommit.tableOrKeyspaceMetric()), drop);
            assertRows(rows, row(true));
        }
    }

    /**
     * The drop runs while the request waits, so give it more time than the default timeouts.
     */
    private static Cluster startCluster() throws IOException
    {
        return init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)
                                                     .set("read_request_timeout", "20s")
                                                     .set("range_request_timeout", "20s")
                                                     .set("write_request_timeout", "20s")).start());
    }

    /**
     * The drop runs while the CAS waits, so give it more time than the default timeouts.
     */
    private static Cluster startCasCluster(String paxosVariant) throws IOException
    {
        return init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)
                                                     .set("paxos_variant", paxosVariant)
                                                     .set("read_request_timeout", "20s")
                                                     .set("write_request_timeout", "20s")
                                                     .set("cas_contention_timeout", "20s")).start());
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
     * Makes the node promise a ballot a minute ahead for partition 1 of the table, so that the first prepare of a
     * CAS on it is rejected there and the CAS counts a contention.
     */
    private static void promiseLaterBallot(Cluster cluster, int node, String keyspace, String table)
    {
        UUID tableId = cluster.get(node).callOnInstance(() -> Schema.instance.getTableMetadata(keyspace, table).id.asUUID());
        String ballotTime = Instant.now().plusSeconds(60).truncatedTo(ChronoUnit.MILLIS).toString();
        cluster.get(node).executeInternal("UPDATE system.paxos SET in_progress_ballot = system.maxTimeuuid('" + ballotTime + "') WHERE row_key = ? AND cf_id = ?",
                                          Int32Type.instance.decompose(1), tableId);
    }

    private static Object[][] executeDuringDrop(Cluster cluster, Verb heldResponse, boolean inbound, String query, ConsistencyLevel consistencyLevel, Runnable beforeDrop, String drop) throws Exception
    {
        return executeDuringDrop(cluster, heldResponse, inbound, 2, 1, query, consistencyLevel, beforeDrop, drop);
    }

    /**
     * Runs the query on node 1 and holds a message between the nodes until its receiver has applied the drop.
     */
    private static Object[][] executeDuringDrop(Cluster cluster, Verb heldMessage, boolean inbound, int fromNode, int toNode, String query, ConsistencyLevel consistencyLevel, Runnable beforeDrop, String drop) throws Exception
    {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter filter = cluster.filters().inbound(inbound).verbs(heldMessage.id).from(fromNode).to(toNode).messagesMatching((from, to, msg) -> {
            held.countDown();
            Uninterruptibles.awaitUninterruptibly(dropped);
            return false;
        }).drop();
        try
        {
            CompletableFuture<Object[][]> result = CompletableFuture.supplyAsync(() -> cluster.coordinator(1).execute(query, consistencyLevel));
            assertTrue(held.await(1, MINUTES));
            beforeDrop.run();
            cluster.get(toNode).schemaChangeInternal(drop);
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
