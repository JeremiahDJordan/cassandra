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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordDecommissionTest extends AccordDecommissionTestBase
{
    @Test
    public void testTwoDecommissionsRF2() throws Throwable
    {
        testTwoDecommissions(5, 2);
    }

    @Test
    public void testTwoDecommissionsRF3() throws Throwable
    {
        testTwoDecommissions(6, 3);
    }

    /**
     * Two nodes lose a range when the replication factor is decreased, and get it back from the node that leaves
     */
    @Test
    public void testDecommissionAfterDecreaseOfReplicationFactor() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            // the epoch in which the nodes lose ranges can't be retired before the decommission starts
            keepFromSyncing(cluster, 3);
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            CompletableFuture<NodeToolResult> decommission = decommissionWaitingFor(cluster, 3);
            cluster.filters().reset();
            decommission.get(5, TimeUnit.MINUTES).asserts().success();
            assertFalse(cluster.get(2).logs().grep("go back to nodes that lost them").getResult().isEmpty());
            for (int node : new int[]{ 1, 3, 4 })
                spinUntilTrue(cluster.get(node).callsOnInstance(AccordDecommissionTest::isReady)::call, WAIT_SECONDS);
            assertReadsAndWrites(cluster, 3, 0);
        }
    }

    /**
     * Node 6 has started, but not joined, when node 5 leaves, so it isn't told which epochs are retired
     */
    @Test
    public void testDecommissionOfNodeThatJoinedAfterAnotherLeft() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withTokenSupplier(evenlyDistributedTokens(6))
                                           .withNodeIdTopology(singleDcNetworkTopology(6, "dc0", "rack0"))
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                             .set("progress_barrier_default_consistency_level", NODE_LOCAL)
                                                             .set("write_request_timeout", "10s")
                                                             .set("read_request_timeout", "10s")
                                                             .set("accord.topology_watermark_interval", "1h")
                                                             .set("accord.range_syncpoint_timeout", "20s"))
                                           .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 0)"), ConsistencyLevel.QUORUM, k);

            for (int i = 0; i < 2; i++)
            {
                IInvokableInstance instance = cluster.bootstrap(cluster.newInstanceConfig());
                withProperty(JOIN_RING, false, () -> instance.startup(cluster));
            }

            for (int node : new int[]{ 5, 6 })
            {
                cluster.get(node).nodetoolResult("join").asserts().success();
                CompletableFuture.supplyAsync(() -> cluster.get(node).nodetoolResult("decommission"))
                                 .get(4, TimeUnit.MINUTES).asserts().success();
            }
            assertReads(cluster, 1, 0);
        }
    }

    /**
     * The last epoch that node 4 belongs to needs node 1 or node 4 for a quorum of some ranges
     */
    @Test
    public void testOtherNodeGoesDownAfterDecommission() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            cluster.get(4).nodetoolResult("decommission").asserts().success();
            cluster.get(4).shutdown().get();
            stop(cluster, 1);
            for (int node = 2; node <= 3; node++)
                write(cluster, node, node);
            assertReads(cluster, 2, 3);
        }
    }

    @Test
    public void testDecommissionIfOtherNodesDontGetReady() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            // the nodes don't learn which of the others are ready
            cluster.filters().verbs(Verb.ACCORD_FETCH_WATERMARKS_REQ.id).drop();
            cluster.get(4).nodetoolResult("decommission").asserts().success();
            assertFalse(cluster.get(4).logs().grep("don't know that enough replicas are").getResult().isEmpty());
        }
    }

    private static void testTwoDecommissions(int nodes, int rf) throws Throwable
    {
        try (Cluster cluster = start(nodes, rf))
        {
            // only the replicas of tables that use Accord matter
            cluster.schemaChange("CREATE KEYSPACE ks_rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks_rf1.tbl (k int PRIMARY KEY, v int)");

            cluster.get(2).nodetoolResult("decommission").asserts().success();
            assertTrue(isStale(cluster, 2));
            int value = assertReadsAndWrites(cluster, 3, 0);
            long epoch = epoch(cluster.get(1));

            cluster.get(3).nodetoolResult("decommission").asserts().success();
            assertReadsAndWrites(cluster, 4, value);
            for (int i = 1; i <= nodes; i++)
            {
                if (i == 2 || i == 3) continue;
                long minEpoch = cluster.get(i).callOnInstance(() -> AccordService.instance().topology().minEpoch());
                assertTrue(minEpoch + " <= " + epoch, minEpoch > epoch);
            }
            sync(cluster.get(1));
        }
    }
}
