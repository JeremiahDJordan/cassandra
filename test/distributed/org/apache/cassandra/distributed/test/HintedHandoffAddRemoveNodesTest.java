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

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.transformations.PrepareJoin;
import org.apache.cassandra.tcm.transformations.PrepareLeave;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.DatabaseDescriptor.setPhiConvictThreshold;
import static org.apache.cassandra.config.DatabaseDescriptor.setProgressBarrierMinConsistencyLevel;
import static org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.TWO;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * Tests around removing and adding nodes from and to a cluster while hints are still outstanding.
 */
public class HintedHandoffAddRemoveNodesTest extends TestBaseImpl
{
    @SuppressWarnings("Convert2MethodRef")
    @Test
    public void shouldAvoidHintTransferOnDecommission() throws Exception
    {
        // This test was written with expectation that auth table is going to be empty. Since auth setup became syncrhonous for tests
        // we need to skip it now, since otherwise streaming will fail.
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SKIP_AUTH_SETUP, "true");
             Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(config -> config.set("transfer_hints_on_decommission", false)
                                                                         .set("progress_barrier_timeout", "1000ms")
                                                                         .set("progress_barrier_backoff", "100ms")
                                                                         // Just to make test pass faster
                                                                         .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                         .set("progress_barrier_default_consistency_level", NODE_LOCAL)
                                                                         .with(GOSSIP, NETWORK))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_no_hints_test (key int PRIMARY KEY, value int)"));

            int secondNode = 2;
            cluster.coordinator(secondNode).execute(withKeyspace("INSERT INTO %s.decom_no_hints_test (key, value) VALUES (?, ?)"), ALL, 0, 0);
            long hintsBeforeShutdown = countTotalHints(cluster.get(secondNode));
            assertThat(hintsBeforeShutdown).isEqualTo(0);
            long hintsDelivered = countHintsDelivered(cluster.get(secondNode));
            assertThat(hintsDelivered).isEqualTo(0);

            // Shutdown node 3 so hints can be written against it.
            cluster.get(3).shutdown().get();

            cluster.coordinator(secondNode).execute(withKeyspace("INSERT INTO %s.decom_no_hints_test (key, value) VALUES (?, ?)"), TWO, 0, 0);
            Awaitility.await().until(() -> countTotalHints(cluster.get(secondNode)) > 0);
            long hintsAfterShutdown = countTotalHints(cluster.get(secondNode));
            assertThat(hintsAfterShutdown).isEqualTo(1);

            cluster.get(secondNode).runOnInstance(() -> setProgressBarrierMinConsistencyLevel(org.apache.cassandra.db.ConsistencyLevel.ONE));

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 3);
            cluster.get(secondNode).nodetoolResult("decommission", "--force").asserts().success();
            long hintsDeliveredByDecom = countHintsDelivered(cluster.get(secondNode));
            String mode = cluster.get(secondNode).callOnInstance(() -> StorageService.instance.getOperationMode());
            assertEquals(StorageService.Mode.DECOMMISSIONED.toString(), mode);
            assertThat(hintsDeliveredByDecom).isEqualTo(0);
        }
    }

    /**
     * The hints for Accord mutations are not for a host, so they can't be transferred to one.
     */
    @Test
    public void shouldDeliverAccordHintsDuringDecommission() throws Exception
    {
        // only the transfer dispatches the hint
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.HINT_DISPATCH_INTERVAL_MS, TimeUnit.HOURS.toMillis(1));
             Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                    // Just to make test pass faster
                                                                    .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                    .set("progress_barrier_default_consistency_level", NODE_LOCAL))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_accord_hint_test (key int PRIMARY KEY, value int) WITH " + TransactionalMode.full.asCqlParam()));
            ClusterUtils.awaitAccordEpochReady(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)).getEpoch());

            cluster.get(2).runOnInstance(() -> {
                HintsService.instance.pauseDispatch();
                PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(Schema.instance.getTableMetadata(KEYSPACE, "decom_accord_hint_test"), 1);
                builder.row().add("value", 2);
                HintsService.instance.write(RETRY_ON_DIFFERENT_SYSTEM_UUID, Hint.create(builder.buildAsMutation(), Clock.Global.currentTimeMillis()));
            });

            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT key, value FROM %s.decom_accord_hint_test WHERE key = 1"), ConsistencyLevel.SERIAL), row(1, 2));
        }
    }

    /**
     * Replaces Python dtest {@code hintedhandoff_test.py:TestHintedHandoff.test_hintedhandoff_decom()}.
     */
    @Test
    public void shouldStreamHintsDuringDecommission() throws Exception
    {
        try (Cluster cluster = builder().withNodes(5)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    // Just to make test pass faster
                                                                    .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                    .set("progress_barrier_default_consistency_level", NODE_LOCAL))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_hint_test (key int PRIMARY KEY, value int)"));
            
            cluster.get(5).shutdown().get();
            
            // Write data using the second node as the coordinator...
            populate(cluster, "decom_hint_test", 2, 0, 128, ConsistencyLevel.ONE);

            // ...and verify that we've accumulated hints intended for node 4, which is down.
            Awaitility.await().until(() -> countTotalHints(cluster.get(2)) > 0);
            long totalHints = countTotalHints(cluster.get(2));

            // Decomision node 2...
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            // ...and verify that all data still exists on either node 2 or 3.
            verify(cluster, "decom_hint_test", 1, 0, 128, ConsistencyLevel.ONE);
            
            // Start node 5 back up and verify that all hints were delivered.
            cluster.get(5).startup();
            await().atMost(30, SECONDS).pollDelay(3, SECONDS).until(() -> count(cluster, "decom_hint_test", 4) >= totalHints);

            // Now decommission both node 4
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(4).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(5).nodetoolResult("decommission", "--force").asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2, 3, 4, 5);
            // ...and verify that even if we drop below the replication factor of 2, all data has been preserved.
            verify(cluster, "decom_hint_test", 1, 0, 128, ConsistencyLevel.ONE);
        }
    }

    @Test
    public void shouldNotTransferHintsToLeftNodeOnDecommission() throws Exception
    {
        // node 2 is the closest peer of node 3 by rack; node 5, alone in dc1, is the node the hints are for
        try (Cluster cluster = builder().withNodes(5)
                                        .withNodeIdTopology(Map.of(1, NetworkTopology.dcAndRack("dc0", "rack0"),
                                                                   2, NetworkTopology.dcAndRack("dc0", "rack1"),
                                                                   3, NetworkTopology.dcAndRack("dc0", "rack1"),
                                                                   4, NetworkTopology.dcAndRack("dc0", "rack0"),
                                                                   5, NetworkTopology.dcAndRack("dc1", "rack0")))
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    .set("dynamic_snitch", false)
                                                                    .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                    .set("progress_barrier_default_consistency_level", NODE_LOCAL))
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'dc0': 1, 'dc1': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.decom_left_hint_test (key int PRIMARY KEY, value int)"));

            cluster.get(5).shutdown().get();
            populate(cluster, "decom_left_hint_test", 3, 0, 128, ConsistencyLevel.ONE);
            Awaitility.await().until(() -> countTotalHints(cluster.get(3)) >= 128);

            // node 3 doesn't convict node 2 once node 2 stops gossiping
            cluster.get(3).runOnInstance(() -> setPhiConvictThreshold(Double.MAX_VALUE));
            // node 2's announcement that it has left can mark it down on node 3 before node 3 quarantines it
            cluster.filters().outbound().verbs(Verb.GOSSIP_DIGEST_ACK2.id).from(2).drop();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 5);
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2, 5);
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();

            cluster.get(5).startup();
            await().atMost(30, SECONDS).pollDelay(3, SECONDS).until(() -> count(cluster, "decom_left_hint_test", 5) >= 128);
        }
    }

    @Test
    public void shouldBootstrapWithHintsOutstanding() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.CONSISTENT_RANGE_MOVEMENT, "false");
             Cluster cluster = builder().withNodes(3)
                                        .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4, 1))
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    // Just to make test pass faster
                                                                    .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                    .set("progress_barrier_default_consistency_level", NODE_LOCAL))
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.boot_hint_test (key int PRIMARY KEY, value int)"));

            cluster.get(3).shutdown().get();

            // Write data using the second node as the coordinator...
            populate(cluster, "boot_hint_test", 2, 0, 128, ConsistencyLevel.ONE);

            // ...and verify that we've accumulated hints intended for node 3, which is down.
            Awaitility.await().until(() -> countTotalHints(cluster.get(2)) > 0);
            long totalHints = countTotalHints(cluster.get(2));

            // Bootstrap a new/4th node into the cluster...
            bootstrapAndJoinNode(cluster);

            // ...and verify that all data is available.
            verify(cluster, "boot_hint_test", 4, 0, 128, ConsistencyLevel.ONE);

            // Finally, bring node 3 back up and verify that all hints were delivered.
            cluster.get(3).startup();
            await().atMost(30, SECONDS).pollDelay(3, SECONDS).until(() -> count(cluster, "boot_hint_test", 3) >= totalHints);
            verify(cluster, "boot_hint_test", 3, 0, 128, ConsistencyLevel.ONE);
            verify(cluster, "boot_hint_test", 3, 0, 128, ConsistencyLevel.TWO);
        }
    }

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
                .hasStackTraceContaining("Failed to transfer all hints to " + leaving);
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

    @SuppressWarnings("Convert2MethodRef")
    private long countTotalHints(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> StorageMetrics.totalHints.getCount());
    }

    @SuppressWarnings("Convert2MethodRef")
    private long countHintsDelivered(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> HintsServiceMetrics.hintsSucceeded.getCount());
    }

    @SuppressWarnings("SameParameterValue")
    private void populate(Cluster cluster, String table, int coordinator, int start, int count, ConsistencyLevel cl)
    {
        for (int i = start; i < start + count; i++)
            cluster.coordinator(coordinator)
                   .execute("INSERT INTO " + KEYSPACE + '.' + table + " (key, value) VALUES (?, ?)", cl, i, i);
    }

    @SuppressWarnings("SameParameterValue")
    private void verify(Cluster cluster, String table, int coordinator, int start, int count, ConsistencyLevel cl)
    {
        for (int i = start; i < start + count; i++)
        {
            Object[][] row = cluster.coordinator(coordinator)
                                    .execute("SELECT key, value FROM " + KEYSPACE + '.' + table + " WHERE key = ?", cl, i);
            assertRows(row, row(i, i));
        }
    }

    private long count(Cluster cluster, String table, int node)
    {
        return (Long) cluster.get(node).executeInternal("SELECT COUNT(*) FROM " + KEYSPACE + '.' + table)[0][0];
    }

    /**
     * The leaving node writes hints after it has transferred those it had, as it still coordinates writes.
     */
    @Test
    public void shouldTransferHintsWrittenAfterLeaving() throws Exception
    {
        try (Cluster cluster = builder().withNodes(5)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                    // Just to make test pass faster
                                                                    .set("progress_barrier_min_consistency_level", NODE_LOCAL)
                                                                    .set("progress_barrier_default_consistency_level", NODE_LOCAL))
                                        .withInstanceInitializer(WritesAfterLeaving::install)
                                        .withoutVNodes()
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.late_hint_test (key int PRIMARY KEY, value int)"));
            // node 5 doesn't get any ranges of node 2
            cluster.get(5).shutdown().get();

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 5);
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
            long totalHints = countTotalHints(cluster.get(2));
            assertThat(totalHints).isGreaterThan(0);

            // Bring node 5 back up and verify that it gets the writes that it missed.
            cluster.get(5).startup();
            await().atMost(60, SECONDS).pollDelay(3, SECONDS).until(() -> count(cluster, "late_hint_test", 5) >= totalHints);
        }
    }

    /**
     * Has node 2 coordinate writes when it has left the ring, before its client servers are stopped.
     */
    public static class WritesAfterLeaving
    {
        static final int ROWS = 64;

        static void install(ClassLoader cl, int node)
        {
            if (node == 2)
                new ByteBuddy().rebase(Gossiper.class)
                               .method(named("unsafeBroadcastLeftStatus"))
                               .intercept(MethodDelegation.to(WritesAfterLeaving.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void unsafeBroadcastLeftStatus(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            for (int i = 0; i < ROWS; i++)
                QueryProcessor.process(String.format("INSERT INTO %s.late_hint_test (key, value) VALUES (%d, %d)", KEYSPACE, i, i),
                                       org.apache.cassandra.db.ConsistencyLevel.ONE);
        }
    }
}
