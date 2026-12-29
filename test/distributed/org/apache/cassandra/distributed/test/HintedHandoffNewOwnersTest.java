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

import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.transformations.PrepareJoin;
import org.apache.cassandra.tcm.transformations.PrepareLeave;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.HintedHandoffAddRemoveNodesTest.count;
import static org.apache.cassandra.distributed.test.HintedHandoffAddRemoveNodesTest.countTotalHints;
import static org.apache.cassandra.distributed.test.HintedHandoffAddRemoveNodesTest.populate;
import static org.apache.cassandra.distributed.test.HintedHandoffAddRemoveNodesTest.verify;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Tests around nodes that take over ranges of other nodes for which there are hints.
 */
@RequiresClusterMetadataService
public class HintedHandoffNewOwnersTest extends TestBaseImpl
{
    /**
     * A replica gets the hints after it has streamed its data to a joining node.
     */
    @Test
    public void shouldDeliverHintsToJoiningNode() throws Exception
    {
        try (Cluster cluster = builder().withNodes(2)
                                        .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, 1))
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                        .withConfig(config -> config.with(NETWORK, GOSSIP))
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.join_missed_test (key int PRIMARY KEY, value int)"));

            cluster.get(1).shutdown().get();
            cluster.get(2).runOnInstance(() -> HintsService.instance.pauseDispatch());
            populate(cluster, "join_missed_test", 2, 0, 100, ConsistencyLevel.ANY);
            assertThat(countTotalHints(cluster.get(2))).isGreaterThan(0);
            cluster.get(1).startup();

            // the joining node has streamed its data before this step
            Callable<?> streamed = ClusterUtils.pauseBeforeCommit(cluster.get(1), t -> t instanceof PrepareJoin.MidJoin);
            IInvokableInstance joining = cluster.bootstrap(cluster.newInstanceConfig()
                                                                  .set("auto_bootstrap", true)
                                                                  .set(Constants.KEY_DTEST_FULL_STARTUP, true));
            Future<?> startup = CompletableFuture.runAsync(joining::startup);
            // the pause below only waits for 30 seconds, and a node needs longer until it streams
            await().atMost(2, MINUTES).until(() -> cluster.get(1).callOnInstance(() -> !ClusterMetadata.current().inProgressSequences.isEmpty()));
            streamed.call();

            cluster.get(2).runOnInstance(() -> HintsService.instance.resumeDispatch());
            await().atMost(60, SECONDS).untilAsserted(() -> verify(cluster, "join_missed_test", 2, 0, 100, ConsistencyLevel.ONE));

            ClusterUtils.unpauseCommits(cluster.get(1));
            startup.get(2, MINUTES);
            await().atMost(60, SECONDS).untilAsserted(() -> verify(cluster, "join_missed_test", 2, 0, 100, ConsistencyLevel.ONE));
        }
    }

    /**
     * The leaving node was down for the writes. It gets hints after it has streamed its data to the new owner, or none before
     * it has left.
     */
    @Test
    public void shouldDeliverHintsOfDecommissionedNodeToNewOwners() throws Exception
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_missed_test (key int PRIMARY KEY, value int)"));

            cluster.get(3).shutdown().get();
            for (int node = 1; node <= 2; node++)
            {
                cluster.get(node).runOnInstance(() -> HintsService.instance.pauseDispatch());
                populate(cluster, "decom_missed_test", node, 100 * node, 100, ConsistencyLevel.ANY);
                assertThat(countTotalHints(cluster.get(node))).isGreaterThan(0);
            }
            cluster.get(3).startup();

            // the leaving node has streamed its data before this step
            Callable<?> streamed = ClusterUtils.pauseBeforeCommit(cluster.get(1), t -> t instanceof PrepareLeave.MidLeave);
            Future<NodeToolResult> decommission = CompletableFuture.supplyAsync(() -> cluster.get(3).nodetoolResult("decommission", "--force"));
            streamed.call();

            cluster.setUncaughtExceptionsFilter(t -> t.toString().contains("Failed to transfer all hints to "));
            // node 1 is the new owner. The leaving node refuses its hints, node 2 has to find its hints again after a restart
            UUID leaving = cluster.get(3).callOnInstance(() -> StorageService.instance.getLocalHostUUID());
            assertThatThrownBy(() -> cluster.get(1).runOnInstance(() -> FBUtilities.waitOnFuture(HintsService.instance.transferHints(() -> leaving))))
                .hasStackTraceContaining("Failed to transfer all hints to ");
            ClusterUtils.unpauseCommits(cluster.get(1));
            decommission.get(2, MINUTES).asserts().success();
            cluster.get(2).shutdown().get();
            cluster.get(2).startup();

            await().atMost(60, SECONDS).untilAsserted(() -> verify(cluster, "decom_missed_test", 1, 100, 200, ConsistencyLevel.ONE));
        }
    }

    /**
     * A hint that is written again for the new owner isn't delivered after the gc grace of the original one.
     */
    @Test
    public void shouldNotExtendHintsOfDecommissionedNode() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.HINT_DISPATCH_INTERVAL_MS, 1000);
             Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    .set("write_request_timeout", "2s"))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_live_test (key int PRIMARY KEY, value int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_expiring_test (key int PRIMARY KEY, value int)"));

            cluster.get(3).shutdown().get();
            cluster.get(2).runOnInstance(() -> HintsService.instance.pauseDispatch());
            populate(cluster, "decom_live_test", 2, 0, 100, ConsistencyLevel.ANY);
            populate(cluster, "decom_expiring_test", 2, 0, 100, ConsistencyLevel.ANY);
            long written = System.currentTimeMillis();
            cluster.get(3).startup();
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(3).shutdown().get();

            cluster.filters().verbs(Verb.HINT_REQ.id).from(2).to(1).drop();
            long mark = cluster.get(2).logs().mark();
            cluster.get(2).runOnInstance(() -> HintsService.instance.resumeDispatch());
            cluster.get(2).logs().watchFor(mark, "Finished hinted handoff of file .* to destination the current replicas: [^,]*$");

            long before = count(cluster, "decom_expiring_test", 1);
            assertThat(before).isEqualTo(count(cluster, "decom_live_test", 1));
            // the original hints have this age, those written for the new owner are younger
            long gcGraceSeconds = MILLISECONDS.toSeconds(System.currentTimeMillis() - written);
            cluster.schemaChangeIgnoringStoppedInstances(withKeyspace("ALTER TABLE %s.decom_expiring_test WITH gc_grace_seconds = " + gcGraceSeconds));
            mark = cluster.get(2).logs().mark();
            cluster.filters().reset();
            cluster.get(2).logs().watchFor(mark, "Finished hinted handoff of file .* to destination /127.0.0.1:7012: [^,]*$");
            verify(cluster, "decom_live_test", 2, 0, 100, ConsistencyLevel.ONE);
            assertThat(count(cluster, "decom_live_test", 1)).isGreaterThan(before);
            assertThat(count(cluster, "decom_expiring_test", 1)).isEqualTo(before);
        }
    }

    /**
     * The table is on Accord by the time the hints are dispatched, so they are applied by transactions and no new hints are written.
     */
    @Test
    public void shouldApplyHintsOfDecommissionedNodeOnAccord() throws Exception
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    .set("accord.enabled", true)
                                                                    .set("paxos_variant", "v2"))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_accord_test (key int PRIMARY KEY, value int)"));

            cluster.get(3).shutdown().get();
            cluster.get(2).runOnInstance(() -> HintsService.instance.pauseDispatch());
            populate(cluster, "decom_accord_test", 2, 0, 100, ConsistencyLevel.ANY);
            long hints = countTotalHints(cluster.get(2));
            assertThat(hints).isGreaterThan(0);
            cluster.get(3).startup();
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(3).shutdown().get();
            cluster.schemaChangeIgnoringStoppedInstances(withKeyspace("ALTER TABLE %s.decom_accord_test WITH transactional_mode = 'full'"));

            long mark = cluster.get(2).logs().mark();
            cluster.get(2).runOnInstance(() -> HintsService.instance.resumeDispatch());
            cluster.get(2).logs().watchFor(mark, "Finished hinted handoff of file .* to destination the current replicas: [^,]*$");
            assertThat(countTotalHints(cluster.get(2))).isEqualTo(hints);
            await().atMost(60, SECONDS).untilAsserted(() -> assertThat(count(cluster, "decom_accord_test", 1) + count(cluster, "decom_accord_test", 2)).isEqualTo(100));
        }
    }
}
