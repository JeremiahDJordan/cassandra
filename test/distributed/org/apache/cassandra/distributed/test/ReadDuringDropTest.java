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
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.MUTATION_RSP;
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

    @Test
    public void testWriteDuringDropKeyspace() throws Exception
    {
        // the drop runs while the write waits, so give it more time than the default timeout
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)
                                                                      .set("write_request_timeout", "20s")).start()))
        {
            cluster.schemaChange("CREATE KEYSPACE dropped_write_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE dropped_write_ks.tbl (pk int PRIMARY KEY, v int)");
            executeDuringDrop(cluster, MUTATION_RSP, "INSERT INTO dropped_write_ks.tbl (pk, v) VALUES (1, 1)", ConsistencyLevel.ALL,
                              () -> await().until(() -> cluster.get(1).callOnInstance(() -> Keyspace.open("dropped_write_ks").getColumnFamilyStore("tbl").metric.writeLatency.tableOrKeyspaceMetric().latency.getCount()) > 0),
                              "DROP KEYSPACE dropped_write_ks");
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

    private static void testReadDuringDropKeyspace(Verb heldResponse, String select) throws Exception
    {
        // the drop runs while the read waits, so give it more time than the default timeouts
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)
                                                                      .set("read_request_timeout", "20s")
                                                                      .set("range_request_timeout", "20s")).start()))
        {
            cluster.schemaChange("CREATE KEYSPACE dropped_read_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE dropped_read_ks.tbl (pk int PRIMARY KEY, v int)");
            cluster.coordinator(1).execute("INSERT INTO dropped_read_ks.tbl (pk, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            Object[][] rows = executeDuringDrop(cluster, heldResponse, select, ConsistencyLevel.ALL,
                                                () -> await().until(() -> cluster.get(1).callOnInstance(() -> {
                                                    ColumnFamilyStore store = Keyspace.open("dropped_read_ks").getColumnFamilyStore("tbl");
                                                    return store.metric.readLatency.tableOrKeyspaceMetric().latency.getCount() + store.metric.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
                                                }) > 0),
                                                "DROP KEYSPACE dropped_read_ks");
            assertRows(rows, row(1, 1));
        }
    }

    private static void testCasWithContentionDuringDrop(String paxosVariant, String keyspace, String drop) throws Exception
    {
        // the drop runs while the CAS waits, so give it more time than the default timeouts
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("auto_snapshot", false)
                                                                      .set("paxos_variant", paxosVariant)
                                                                      .set("write_request_timeout", "20s")
                                                                      .set("cas_contention_timeout", "20s")).start()))
        {
            if (!keyspace.equals(KEYSPACE))
                cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            String name = keyspace + ".cas_contention";
            cluster.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
            promiseLaterBallot(cluster, 2, keyspace, "cas_contention");
            Object[][] rows = executeDuringDrop(cluster, PAXOS_COMMIT_RSP, "INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", ConsistencyLevel.QUORUM,
                                                () -> awaitLocalCasCommit(cluster, keyspace, "cas_contention"), drop);
            assertRows(rows, row(true));
        }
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

    /**
     * Waits until node 1 has committed the CAS locally, so that the drop doesn't fail its own commit.
     */
    private static void awaitLocalCasCommit(Cluster cluster, String keyspace, String table)
    {
        await().until(() -> cluster.get(1).callOnInstance(() -> Keyspace.open(keyspace).getColumnFamilyStore(table).metric.casCommit.tableOrKeyspaceMetric().latency.getCount()) > 0);
    }

    /**
     * Runs the query on node 1 and holds node 2's response until node 1 has applied the drop.
     */
    private static Object[][] executeDuringDrop(Cluster cluster, Verb heldResponse, String query, ConsistencyLevel consistencyLevel, Runnable beforeDrop, String drop) throws Exception
    {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter filter = cluster.filters().outbound().verbs(heldResponse.id).from(2).to(1).messagesMatching((from, to, msg) -> {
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
