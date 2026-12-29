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

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.EpochReady;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public abstract class AccordDecommissionTestBase extends TestBaseImpl
{
    static final int KEYS = 20;
    static final long WAIT_SECONDS = 120;

    static
    {
        // the leak detector starts after two minutes, and needs more heap than several nodes leave
        CassandraRelevantProperties.TEST_DEBUG_REF_COUNT.setBoolean(false);
    }

    static Cluster start(int nodes, int rf) throws Throwable
    {
        return start(nodes, rf, "5m");
    }

    static Cluster start(int nodes, int rf, String globalDurabilityCycle) throws Throwable
    {
        return start(nodes, nodes, rf, globalDurabilityCycle);
    }

    static Cluster start(int nodes, int maxNodes, int rf, String globalDurabilityCycle) throws Throwable
    {
        Cluster cluster = init(Cluster.build(nodes)
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(maxNodes))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(maxNodes, "dc0", "rack0"))
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                        .set("progress_barrier_default_consistency_level", NODE_LOCAL)
                                                        .set("write_request_timeout", "10s")
                                                        .set("read_request_timeout", "10s")
                                                        .set("accord.catchup_on_start", "false")
                                                        .set("accord.global_durability_cycle", globalDurabilityCycle)
                                                        .set("accord.range_syncpoint_timeout", "20s"))
                                      .start(), rf);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 0)"), ConsistencyLevel.QUORUM, k);
        return cluster;
    }

    // through node 1 and all nodes from the given one on, returns the value of all rows afterwards
    static int assertReadsAndWrites(Cluster cluster, int from, int current)
    {
        for (int i = 1; i <= cluster.size(); i++)
        {
            if (i > 1 && i < from) continue;
            assertReads(cluster, i, current);
            current++;
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(i).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, current);
            assertReads(cluster, i, current);
        }
        return current;
    }

    static void assertReads(Cluster cluster, int node, int expected)
    {
        for (int k = 0; k < KEYS; k++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("BEGIN TRANSACTION SELECT * FROM %s.tbl WHERE k = " + k + "; COMMIT TRANSACTION"), ConsistencyLevel.QUORUM),
                       row(k, expected));
    }

    // no sync point completes, so no epoch is retired
    static void keepFromSyncing(Cluster cluster, int node)
    {
        // from the node as well, as it responds to its own sync points
        int[] verbs = { Verb.ACCORD_APPLY_AND_WAIT_REQ.id, Verb.ACCORD_WAIT_UNTIL_APPLIED_REQ.id };
        cluster.filters().verbs(verbs).to(node).drop();
        cluster.filters().verbs(verbs).from(node).drop();
    }

    // starts the decommission of node 2, which waits for the given node
    static CompletableFuture<NodeToolResult> decommissionWaitingFor(Cluster cluster, int node) throws Throwable
    {
        return waitingFor(cluster, node, "decommission");
    }

    // runs the command on node 2, which waits for the given node
    static CompletableFuture<NodeToolResult> waitingFor(Cluster cluster, int node, String... command) throws Throwable
    {
        keepFromSyncing(cluster, node);
        CompletableFuture<NodeToolResult> result = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult(command));
        cluster.get(2).logs().watchFor(Duration.ofSeconds(WAIT_SECONDS), "still waiting");
        return result;
    }

    static boolean isReady()
    {
        return AccordService.instance().epochReadyFor(ClusterMetadata.current(), EpochReady::reads).isDone();
    }

    static void assertRefused(Cluster cluster, int node, String error)
    {
        cluster.get(node).nodetoolResult("decommission").asserts().failure().errorContains(error);
        assertMode(cluster.get(node), StorageService.Mode.NORMAL);
    }

    // needs a response from all replicas
    static void sync(IInvokableInstance instance)
    {
        instance.runOnInstance(() -> {
            Ranges ranges = AccordService.instance().topology().current().ranges();
            TxnId min = TxnId.minForEpoch(AccordService.instance().topology().epoch());
            AccordService.toFuture(AccordService.instance().sync("test", min, ranges, null, null, SyncLocal.NoLocal, SyncRemote.All, SyncReadable.UnknownReadable, 5, TimeUnit.MINUTES))
                         .awaitThrowUncheckedOnInterrupt().rethrowIfFailed();
        });
    }

    static boolean isStale(Cluster cluster, int node)
    {
        int id = nodeId(cluster, node);
        return cluster.get(1).callOnInstance(() -> ClusterMetadata.current().accordNodeInfos.stale().contains(AccordTopology.tcmIdToAccord(new NodeId(id))));
    }

    static int nodeId(Cluster cluster, int node)
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(cluster.get(node).broadcastAddress());
        return cluster.get(1).callOnInstance(() -> ClusterMetadata.current().directory.peerId(endpoint).id());
    }

    static long epoch(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    static void assertMode(IInvokableInstance instance, StorageService.Mode mode)
    {
        String expected = mode.toString();
        assertEquals(expected, instance.callOnInstance(() -> StorageService.instance.operationMode().toString()));
    }

    static void awaitAlive(IInvokableInstance instance, IInvokableInstance peer, boolean alive)
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(peer.broadcastAddress());
        instance.runOnInstance(() -> spinUntilTrue(() -> FailureDetector.instance.isAlive(endpoint) == alive, WAIT_SECONDS));
    }

    static void join(Cluster cluster)
    {
        cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", true)).startup(cluster);
    }

    static void stop(Cluster cluster, int node) throws Throwable
    {
        cluster.get(node).shutdown(false).get();
        for (int i = 1; i <= cluster.size(); i++)
        {
            if (!cluster.get(i).isShutdown())
                awaitAlive(cluster.get(i), cluster.get(node), false);
        }
    }

    static void write(Cluster cluster, int node, int value)
    {
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, value);
    }
}
