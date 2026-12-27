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
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.CMSOperations;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeState;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.start;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordBehindClusterMetadataTest extends TestBaseImpl
{
    private static final String REFUSED = "Until Accord has caught up, a change of the topology or of the Accord tables could leave replicas without data";
    private static final String FETCH_TIMEOUT = "timeout when sending TCM_FETCH_CMS_LOG_REQ";

    /**
     * After a start with a dump of the cluster metadata, Accord doesn't get the epochs up to that of the dump
     */
    @Test
    public void testChangesAreRefusedBehindEpochGap() throws Exception
    {
        try (Cluster cluster = builder().withNodes(4)
                                        .withoutVNodes()
                                        .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(6))
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(6, "dc0", "rack0"))
                                        .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                          .set("accord.enabled", true)
                                                          .set("paxos_variant", "v2")
                                                          .set("accord.expire_epoch_wait", "5s")
                                                          // the catch-up of node 1 can't finish while node 4 gets no messages
                                                          .set("accord.catchup_on_start_fail_latency", "5s")
                                                          // the nodes whose start is refused are stopped with the cluster
                                                          .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
            cluster.schemaChange("CREATE TABLE ks.plain (k int PRIMARY KEY, v int)");
            String filename = dump(cluster.get(1));
            cluster.get(1).shutdown().get();
            // node 4 only learns of the new metadata if it asks for it
            Set<Integer> answers = Set.of(Verb.TCM_FETCH_CMS_LOG_RSP.id, Verb.TCM_COMMIT_RSP.id, Verb.ACCORD_FETCH_TOPOLOGY_RSP.id);
            cluster.filters().allVerbs().to(4).messagesMatching((from, to, message) -> !answers.contains(message.verb())).drop();
            start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));
            assertCommandRefused(cluster, 4, "move", "1234");
            cluster.filters().reset();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            assertStatementRefused(cluster, "CREATE TABLE ks.accord2 (k int PRIMARY KEY) WITH transactional_mode = 'full'");
            assertStatementRefused(cluster, "ALTER TABLE ks.plain WITH transactional_mode = 'full'");
            assertStatementRefused(cluster, "ALTER TABLE ks.accord WITH transactional_mode = 'off'");
            assertStatementRefused(cluster, "ALTER KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 4}");
            cluster.schemaChange("CREATE TABLE ks.plain2 (k int PRIMARY KEY)");

            assertCommandRefused(cluster, 4, "decommission", "--force");
            assertStates(cluster, 4, NodeState.JOINED);

            IInvokableInstance joining = ClusterUtils.addInstance(cluster, c -> c.set("auto_bootstrap", true));
            assertThatThrownBy(joining::startup).hasStackTraceContaining(REFUSED);
            assertStates(cluster, 4, NodeState.JOINED);

            String nodeId = cluster.get(4).callOnInstance(() -> ClusterMetadata.current().myNodeId().toUUID().toString());
            ClusterUtils.stopUnchecked(cluster.get(4));
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(4), "Down");
            assertCommandRefused(cluster, 1, "removenode", nodeId, "--force");
            assertThatThrownBy(() -> ClusterUtils.replaceHostAndStart(cluster, cluster.get(4))).hasStackTraceContaining(REFUSED);
            assertStates(cluster, 4, NodeState.JOINED);

            // the last resort isn't refused
            long mark = cluster.get(1).logs().mark();
            NodeToolResult result = cluster.get(1).nodetoolResult("assassinate", cluster.get(4).config().broadcastAddress().getHostString());
            result.asserts().success().stderrContains("Run a full repair");
            assertThat(cluster.get(1).logs().grep(mark, "The nodes that take over ranges can lack rows of the Accord tables").getResult()).isNotEmpty();
            assertStates(cluster, 3, NodeState.JOINED);
        }
    }

    @Test
    public void testChangesWaitForSlowAccord() throws Exception
    {
        try (Cluster cluster = builder().withNodes(4)
                                        .withInstanceInitializer(BBHelper::install)
                                        .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                          .set("accord.enabled", true)
                                                          .set("accord.expire_epoch_wait", "60s"))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
            for (int k = 0; k < 20; k++)
                cluster.coordinator(1).execute("INSERT INTO ks.accord (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);

            assertWaits(cluster, 4, "CREATE TABLE ks.accord2 (k int PRIMARY KEY) WITH transactional_mode = 'full'", null);
            assertWaits(cluster, 4, null, "decommission");
        }
    }

    /**
     * A node that catches up from a snapshot of the cluster metadata skips epochs, which Accord has to fetch from the other nodes
     */
    /**
     * A member of the CMS that is down and asked first must not get a change refused, also if it isn't known to be down yet
     */
    @Test
    public void testChangesWithUnavailableCMSMember() throws Exception
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withoutVNodes()
                                        .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                        .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                          .set("accord.enabled", true)
                                                          .set("accord.expire_epoch_wait", "5s")
                                                          .set("cms_commit_member_preference_policy", "deterministic"))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            IInvokableInstance node4 = bootstrapAndJoinNode(cluster);

            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.TCM_FETCH_CMS_LOG_REQ.id).from(4).to(1).drop();
            long mark = node4.logs().mark();
            node4.coordinator().execute("CREATE TABLE ks.accord2 (k int PRIMARY KEY) WITH transactional_mode = 'full'", ConsistencyLevel.ONE);
            assertThat(node4.logs().grep(mark, FETCH_TIMEOUT).getResult()).isNotEmpty();
            filter.off();

            cluster.get(1).shutdown().get();
            ClusterUtils.awaitRingStatus(node4, cluster.get(1), "Down");
            mark = node4.logs().mark();
            node4.coordinator().execute("CREATE TABLE ks.accord3 (k int PRIMARY KEY) WITH transactional_mode = 'full'", ConsistencyLevel.ONE);
            assertThat(node4.logs().grep(mark, FETCH_TIMEOUT).getResult()).isEmpty();
        }
    }

    @Test
    public void testDecommissionAfterCatchUpFromSnapshot() throws Exception
    {
        try (Cluster cluster = builder().withNodes(4)
                                        .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                          .set("accord.enabled", true)
                                                          .set("metadata_snapshot_frequency", 5))
                                        .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
            cluster.schemaChange("CREATE TABLE ks.plain (k int PRIMARY KEY, v int)");

            cluster.filters().allVerbs().to(4).drop();
            cluster.filters().allVerbs().from(4).drop();
            for (int i = 0; i < 20; i++)
                cluster.coordinator(1).execute("ALTER TABLE ks.plain WITH comment = '" + i + "'", ConsistencyLevel.ONE);
            cluster.filters().reset();

            cluster.get(4).runOnInstance(() -> ClusterMetadataService.instance().processor().fetchLogAndWait());
            cluster.get(4).nodetoolResult("decommission").asserts().success();
        }
    }

    /**
     * Runs the statement or the command while Accord on the node is behind, and lets Accord go on when nothing has been committed
     */
    private static void assertWaits(Cluster cluster, int node, String statement, String command) throws Exception
    {
        IInvokableInstance instance = cluster.get(node);
        instance.runOnInstance(BBHelper::block);
        try
        {
            cluster.get(1).runOnInstance(() -> CMSOperations.instance.snapshotClusterMetadata());
            long epoch = epoch(cluster.get(1));
            instance.runOnInstance(() -> await().atMost(1, TimeUnit.MINUTES)
                                                .until(() -> AccordService.instance().currentEpoch() < ClusterMetadata.current().epoch.getEpoch()));
            long mark = instance.logs().mark();
            CompletableFuture<Void> change = CompletableFuture.runAsync(() -> {
                if (statement != null)
                    instance.coordinator().execute(statement, ConsistencyLevel.ONE);
                else
                    instance.nodetoolResult(command).asserts().success();
            });
            instance.logs().watchFor(mark, Duration.ofMinutes(1), "Waiting for Accord to catch up with the cluster metadata");
            assertThat(change).isNotDone();
            assertEquals(epoch, epoch(cluster.get(1)));
            instance.runOnInstance(BBHelper::unblock);
            change.get(3, TimeUnit.MINUTES);
        }
        finally
        {
            instance.runOnInstance(BBHelper::unblock);
        }
    }

    private static void assertStatementRefused(Cluster cluster, String statement)
    {
        String schema = schemaVersion(cluster);
        assertThatThrownBy(() -> cluster.coordinator(2).execute(statement, ConsistencyLevel.ONE)).hasMessageContaining(REFUSED);
        assertEquals(schema, schemaVersion(cluster));
    }

    private static void assertCommandRefused(Cluster cluster, int node, String... command)
    {
        NodeToolResult result = cluster.get(node).nodetoolResult(command);
        result.asserts().failure();
        assertThat(result.getStdout() + result.getStderr()).contains(REFUSED).doesNotContain("StackTrace");
    }

    /**
     * No operation has started, and only the given number of nodes has a place in the ring
     */
    private static void assertStates(Cluster cluster, int nodes, NodeState state)
    {
        String name = state.name();
        cluster.get(1).runOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            assertTrue(metadata.inProgressSequences.isEmpty());
            assertEquals(nodes, metadata.directory.states.values().stream().filter(s -> s.name().equals(name)).count());
        });
    }

    private static long epoch(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    private static String schemaVersion(Cluster cluster)
    {
        return cluster.get(2).callOnInstance(() -> ClusterMetadata.current().schema.getVersion().toString());
    }

    private static String dump(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            try
            {
                return CMSOperations.instance.dumpClusterMetadata();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    public static class BBHelper
    {
        private static volatile CountDownLatch blocked = new CountDownLatch(0);

        static void install(ClassLoader cl, int node)
        {
            if (node != 4)
                return;

            new ByteBuddy().rebase(AccordService.class)
                           .method(named("maybeReportMetadata"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void maybeReportMetadata(@SuperCall Callable<Void> zuper) throws Exception
        {
            blocked.await();
            zuper.call();
        }

        static void block()
        {
            blocked = new CountDownLatch(1);
        }

        static void unblock()
        {
            blocked.countDown();
        }
    }
}
