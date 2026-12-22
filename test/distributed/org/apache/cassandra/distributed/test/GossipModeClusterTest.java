/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.FixedValue;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleLocationProvider;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.migration.GossipTopologyDriver;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.FreshNodeAdmissionTest.assertStartupRefused;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class GossipModeClusterTest extends TestBaseImpl
{
    /**
     * Nodes in HCD_2 without gossip form a ring in gossip mode, take schema changes and data, and a restarted node
     * starts from what its peers show.
     */
    @Test
    public void testWithoutGossip() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.set("storage_compatibility_mode", "HCD_2")).start()))
        {
            awaitGossipModeRingAndPlacements(cluster);
            assertSchemaChangeAndData(cluster);

            cluster.get(2).shutdown().get();
            cluster.get(2).startup();
            awaitGossipModeRingAndPlacements(cluster);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.ALL), row(1, 1));
        }
    }

    /**
     * A cluster formed through gossip in HCD_2 initializes its metadata service after a rolling restart in NONE.
     */
    @Test
    public void testFoundedThroughGossipThenInitialized() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.get(1).logs().watchFor("Admission decided GOSSIP_FOUND");
            awaitGossipModeRingAndPlacements(cluster);
            assertSchemaChangeAndData(cluster);
            cluster.get(2).nodetoolResult("rebuild").asserts().success();

            restartInNone(cluster, 1, 2, 3);
            awaitGossipModeRingAndPlacements(cluster);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IInvokableInstance node : cluster)
                await().atMost(1, MINUTES).until(() -> node.callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD w int"));
            cluster.coordinator(2).execute(withKeyspace("UPDATE %s.tbl SET w = 2 WHERE k = 1"), ConsistencyLevel.ALL);
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT k, v, w FROM %s.tbl WHERE k = 1"), ConsistencyLevel.ALL), row(1, 1, 2));
        }
    }

    /**
     * The seed that founds the ring has written the replicated system keyspaces' rows when it announces that it is
     * normal.
     */
    @Test
    public void testFoundingRowsWrittenBeforeNormal() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withInstanceInitializer(FoundingRows::install)
                                      .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                      .start())
        {
            cluster.get(1).logs().watchFor("Admission decided GOSSIP_FOUND");
            assertEquals(Arrays.asList("system_auth", "system_distributed", "system_traces"),
                         cluster.get(1).callOnInstance(() -> FoundingRows.atAnnouncement));
        }
    }

    /**
     * The cluster's start fails when a node started to join the ring stays out of it, here after a failed bootstrap.
     */
    @Test
    public void testStartupFailsWhenANodeDoesNotJoin() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withInstanceInitializer(GossipModeClusterTest::failBootstrapOfNode2)
                                      .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                        .set("storage_compatibility_mode", "HCD_2")
                                                        .set("auto_bootstrap", true))
                                      .createWithoutStarting())
        {
            assertThatThrownBy(cluster::startup).hasMessageContaining("doesn't see")
                                                .hasMessageContaining("127.0.0.2:7012");
        }
    }

    /**
     * A node that lost its data after a failed bootstrap, and that its peers still show as bootstrapping, bootstraps
     * again with the configured data center and rack.
     */
    @Test
    public void testLocationOfNodeBootstrappingAgainWithoutItsData() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withInstanceInitializer(GossipModeClusterTest::failBootstrapOfNode2)
                                      .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                        .set("storage_compatibility_mode", "HCD_2")
                                                        .set("auto_bootstrap", true))
                                      .createWithoutStarting())
        {
            IInvokableInstance node = cluster.get(2);
            cluster.get(1).startup();
            node.startup();
            ClusterUtils.cleanup(node);
            for (IInvokableInstance instance : cluster)
                await().atMost(1, MINUTES).untilAsserted(() -> assertEquals("datacenter0/rack0", instance.callOnInstance(() -> {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    return metadata.directory.location(metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.2"))).toString();
                })));
            assertRows(node.executeInternal("SELECT data_center, rack FROM system.local"), row("datacenter0", "rack0"));
        }
    }

    /**
     * A node of a cluster without gossip that is started not to join the ring doesn't hold up the cluster's startup.
     */
    @Test
    public void testStartupWithANodeNotJoining() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(c -> {
                                          c.set("storage_compatibility_mode", "HCD_2");
                                          if (c.num() == 2)
                                              c.set(Constants.KEY_DTEST_JOIN_RING, false);
                                      })
                                      .start())
        {
            assertEquals("GOSSIP", cluster.get(1).callOnInstance(() -> ClusterMetadataService.state().name()));
            assertEquals(false, cluster.get(2).callOnInstance(() -> StorageService.instance.isJoined()));
        }
    }

    /**
     * A node that bootstraps into a gossip-mode ring serves clients once its peers have it joined.
     */
    @Test
    public void testPeersHaveJoinedNodeWhenStartupReturns() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                      .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                      .start())
        {
            IInvokableInstance joiner = cluster.bootstrap(cluster.newInstanceConfig()
                                                                 .set("auto_bootstrap", true)
                                                                 .set(Constants.KEY_DTEST_FULL_STARTUP, true));
            joiner.startup(cluster);
            for (int node = 1; node <= 2; node++)
                assertEquals(NodeState.JOINED.name(), cluster.get(node).callOnInstance(() -> peerState("127.0.0.3")));
        }
    }

    /**
     * A node that bootstraps into a gossip-mode ring logs DataStax 5.0's JOINING messages, each once.
     */
    @Test
    public void testBootstrapLogsJoiningMessages() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                      .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                      .start())
        {
            IInvokableInstance joiner = cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", true));
            joiner.startup(cluster);
            List<String> messages = joiner.logs().grep("calculation complete|Starting to bootstrap").getResult().stream()
                                          .map(line -> line.substring(line.indexOf(" - ") + 3))
                                          .collect(Collectors.toList());
            assertEquals(Arrays.asList("JOINING: calculation complete, ready to bootstrap", "JOINING: Starting to bootstrap..."), messages);
        }
    }

    /**
     * A gossip-mode node builds a new view once its peers have the view, so that they can take the rows it sends them.
     */
    @Test
    public void testViewBuildWaitsForPeersToHaveTheView() throws Throwable
    {
        int rows = 100;
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("storage_compatibility_mode", "HCD_2")
                                                             .set("materialized_views_enabled", true))
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            // keyed by v, half of the view's rows are on the other node than their base row
            for (int i = 0; i < rows; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, i, rows + i);

            CountDownLatch release = new CountDownLatch(1);
            cluster.filters().verbs(SCHEMA_PUSH_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                Uninterruptibles.awaitUninterruptibly(release, 1, MINUTES);
                return false;
            }).drop();
            IMessageFilters.Filter noPulls = cluster.filters().verbs(SCHEMA_PULL_REQ.id).drop();
            IInvokableInstance node = cluster.get(1);
            try
            {
                node.schemaChangeInternal(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT k, v FROM %<s.tbl " +
                                                       "WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)"));
                await().during(2, SECONDS).atMost(1, MINUTES).until(() -> !isViewBuilt(node));
            }
            finally
            {
                noPulls.off();
                release.countDown();
            }
            for (IInvokableInstance instance : cluster)
            {
                await().atMost(1, MINUTES).until(() -> isViewBuilt(instance));
                assertEquals(0, instance.logs().grep("Failed to get schema to converge|UnknownTableException").getResult().size());
            }
            // the rows for the other node are written asynchronously
            await().atMost(1, MINUTES).until(() -> cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.mv"), ConsistencyLevel.ALL).length == rows);
        }
    }

    /**
     * While a peer doesn't get the schema, the builds queued in other keyspaces don't hold up a schema change for the
     * wait of each of their tasks.
     */
    @Test
    public void testSchemaChangeWhileViewBuildsWaitForPeers() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("storage_compatibility_mode", "HCD_2")
                                                             .set("materialized_views_enabled", true))
                                           .start(), 1))
        {
            cluster.schemaChange("CREATE KEYSPACE other WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            for (String keyspace : new String[]{ KEYSPACE, "other" })
                cluster.schemaChange("CREATE TABLE " + keyspace + ".tbl (k int PRIMARY KEY, v int)");
            cluster.filters().verbs(SCHEMA_PUSH_REQ.id, SCHEMA_PULL_REQ.id).drop();

            IInvokableInstance node = cluster.get(1);
            String view = "CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s.tbl WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)";
            node.schemaChangeInternal(String.format(view, KEYSPACE + ".mv", KEYSPACE));
            node.schemaChangeInternal(String.format(view, "other.mv1", "other"));
            // stops the build of mv1, queued behind the one in the first keyspace
            long start = System.nanoTime();
            node.schemaChangeInternal(String.format(view, "other.mv2", "other"));
            assertTrue(System.nanoTime() - start < MINUTES.toNanos(1));
            await().atMost(1, MINUTES).until(() -> isViewBuilt(node));
            assertEquals(1, node.logs().grep("Failed to get schema to converge before building view " + KEYSPACE + ".mv").getResult().size());
        }
    }

    private static boolean isViewBuilt(IInvokableInstance node)
    {
        return node.executeInternal("SELECT view_name FROM system.built_views WHERE keyspace_name = ? AND view_name = 'mv'", KEYSPACE).length == 1;
    }

    /**
     * A gossip-mode node that restarts waits once for gossip to settle, after it joins.
     */
    @Test
    public void testRestartSettlesOnce() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            IInvokableInstance node = cluster.get(3);
            long mark = node.logs().mark();
            node.shutdown().get();
            node.config().set(Constants.KEY_DTEST_FULL_STARTUP, true);
            node.startup();
            assertEquals(1, node.logs().grep(mark, "Waiting for gossip to settle").getResult().size());
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl2 (k int PRIMARY KEY, v int)"), false, cluster.get(1));
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl2 (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        }
    }

    /**
     * A gossip-mode node that restarts marks its peers down before gossip starts, not after, and gossip marks them up.
     */
    @Test
    public void testRestartMarksPeersDownBeforeGossipStarts() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start())
        {
            IInvokableInstance node = cluster.get(2);
            long mark = node.logs().mark();
            node.shutdown().get();
            node.config().set(Constants.KEY_DTEST_FULL_STARTUP, true);
            node.startup();
            // the registration is logged before gossip starts
            List<String> messages = node.logs().grep(mark, "/127.0.0.1:7012 is now|This node is registered").getResult().stream()
                                        .map(line -> line.substring(line.indexOf(" - ") + 3))
                                        .collect(Collectors.toList());
            assertEquals(Arrays.asList("InetAddress /127.0.0.1:7012 is now DOWN",
                                       "This node is registered, moving state to REGISTERED and interrupting any previously established peer connections",
                                       "InetAddress /127.0.0.1:7012 is now UP"),
                         messages);
        }
    }

    /**
     * A gossip-mode node that isn't normal refuses to decommission before the decommission starts.
     */
    @Test
    public void testDecommissionOfDrainedNodeRefused() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start())
        {
            IInvokableInstance node = cluster.get(2);
            node.nodetoolResult("drain").asserts().success();
            long mark = node.logs().mark();
            node.nodetoolResult("decommission").asserts().failure().errorContains("Node in DRAINED state");
            assertEquals(0, node.logs().grep(mark, "Error while decommissioning node|DECOMMISSIONING").getResult().size());
        }
    }

    private static String peerState(String address)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        return metadata.directory.peerState(metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address))).name();
    }

    public static void failBootstrapOfNode2(ClassLoader cl, int node)
    {
        if (node != 2)
            return;
        new ByteBuddy().rebase(BootstrapAndJoin.class)
                       .method(named("bootstrap").and(takesArguments(6)))
                       .intercept(FixedValue.value(false))
                       .make()
                       .load(cl, ClassLoadingStrategy.Default.INJECTION);
    }

    @Test
    public void testNewClusterInUpgradingRefused() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(c -> c.set("storage_compatibility_mode", "UPGRADING")).createWithoutStarting())
        {
            assertThatThrownBy(() -> cluster.get(1).startup())
            .hasStackTraceContaining("a new cluster can't start with storage_compatibility_mode: UPGRADING; start a new cluster in NONE, or in HCD_2");
        }
    }

    @Test
    public void testSourceModeRefusedNextToTheMetadataService() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                                      .set("storage_compatibility_mode", "NONE")
                                                                      .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);

            // a node with a metadata log
            IInvokableInstance node = cluster.get(2);
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "HCD_2");
            assertStartupRefused(node, "This node has a cluster metadata log, so it can't start with storage_compatibility_mode: HCD_2; set it to NONE");
            node.config().set("storage_compatibility_mode", "NONE");
            node.startup();

            // a new node
            IInvokableInstance added = ClusterUtils.addInstance(cluster, cluster.get(1).config(), c -> c.set("storage_compatibility_mode", "HCD_2"));
            assertStartupRefused(added, "The cluster metadata service is initialized (seen on [/127.0.0.1:7012, /127.0.0.2:7012])",
                                 "so this node can't start with storage_compatibility_mode: HCD_2; set it to NONE");
            awaitPeersUp(cluster.get(1), cluster.get(2));
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.ALL), row(1, 1));
        }
    }

    /**
     * Before the metadata service is initialized, a node whose configuration names another data center and rack keeps
     * the ones it has in the ring, or, if no seed answers, the ones it saved.
     */
    @Test
    public void testConfiguredLocationOfARegisteredNode() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.IGNORE_DC, true)
                                                             .set(CassandraRelevantProperties.IGNORE_RACK, true)
                                                             .set(CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS, 1);
             Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                           .start()))
        {
            IInvokableInstance node = cluster.get(2);
            node.config().set("initial_location_provider", SimpleLocationProvider.class.getName());
            node.shutdown().get();
            node.startup();
            assertLocation(node, "datacenter0", "rack0");

            // the only seed is down; the second start reads what the first one saved
            cluster.get(1).shutdown().get();
            for (int i = 0; i < 2; i++)
            {
                node.shutdown().get();
                node.startup();
                assertLocation(node, "datacenter0", "rack0");
            }
        }
    }

    private static void assertLocation(IInvokableInstance node, String datacenter, String rack)
    {
        assertEquals(new Location(datacenter, rack).toString(), node.callOnInstance(() -> ClusterMetadata.current().locator.local().toString()));
        assertRows(node.executeInternal("SELECT data_center, rack FROM system.local"), row(datacenter, rack));
    }

    /**
     * A node whose configuration names another data center than the one it ran in doesn't start until the metadata
     * service is initialized, nor when it discards an incomplete initialization; then it starts and keeps its data center.
     */
    @Test
    public void testChangedDatacenter() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("storage_compatibility_mode", "HCD_2")
                                                             .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            IInvokableInstance node = cluster.get(2);
            Object provider = node.config().get("initial_location_provider");
            node.shutdown().get();
            node.config().set("initial_location_provider", SimpleLocationProvider.class.getName());
            assertStartupRefused(node, "Cannot start node if snitch's data center (datacenter1) differs from previous data center (datacenter0)");
            node.config().set("initial_location_provider", provider);
            node.startup();
            awaitPeersUp(cluster);
            assertLocation(node, "datacenter0", "rack0");

            restartInNone(cluster, 1, 2);
            // the first entry of an initialization that the node started
            node.runOnInstance(() -> {
                try
                {
                    PreInitialize preInitialize = PreInitialize.withFirstCMS(FBUtilities.getBroadcastAddressAndPort(), DatabaseDescriptor.getLocalDataCenter());
                    QueryProcessor.executeInternal("INSERT INTO system.local_metadata_log (epoch, entry_id, transformation, kind) VALUES (1, 1, ?, ?)",
                                                   Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(preInitialize), Transformation.Kind.PRE_INITIALIZE_CMS.id);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            node.shutdown().get();
            node.config().set("initial_location_provider", SimpleLocationProvider.class.getName());
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION, true))
            {
                assertStartupRefused(node, "Cannot start node if snitch's data center (datacenter1) differs from previous data center (datacenter0)");
            }
            node.config().set("initial_location_provider", provider);
            node.startup();
            awaitPeersUp(cluster);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            await().atMost(1, MINUTES).until(() -> node.callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)));
            node.shutdown().get();
            node.config().set("initial_location_provider", SimpleLocationProvider.class.getName());
            node.startup();
            assertEquals("datacenter0", node.callOnInstance(() -> ClusterMetadata.current().locator.local().datacenter));
        }
    }

    /**
     * A node that starts while a peer is shut down shows the peer as down and refuses TRUNCATE, until the peer is back.
     */
    @Test
    public void testShutDownPeerOfAStartingNode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k) VALUES (1)"), ConsistencyLevel.ALL);
            cluster.get(2).shutdown().get();
            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            cluster.get(3).nodetoolResult("status").asserts().success().stdoutContains("DN  127.0.0.2");
            assertTrue(cluster.get(3).callOnInstance(() -> Gossiper.instance.getEndpointDowntime(InetAddressAndPort.getByNameUnchecked("127.0.0.2")) > 0));
            assertThatThrownBy(() -> cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL))
            .hasMessageContaining("Cannot achieve consistency level ALL");

            cluster.get(2).startup();
            awaitPeersUp(cluster);
            cluster.get(3).nodetoolResult("status").asserts().success().stdoutContains("UN  127.0.0.2");
            cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k FROM %s.tbl"), ConsistencyLevel.ALL));
        }
    }

    // a rolling restart of the nodes in NONE, as a cluster created on this release takes before its initialization
    static void restartInNone(Cluster cluster, int... nodes) throws Exception
    {
        for (int node : nodes)
        {
            cluster.get(node).shutdown().get();
            cluster.get(node).config().set("storage_compatibility_mode", "NONE");
            cluster.get(node).startup();
            awaitPeersUp(cluster);
        }
    }

    static void awaitPeersUp(Cluster cluster)
    {
        awaitPeersUp(cluster.stream().filter(node -> !node.isShutdown()).toArray(IInvokableInstance[]::new));
    }

    private static void awaitPeersUp(IInvokableInstance... nodes)
    {
        for (IInvokableInstance node : nodes)
        {
            for (IInvokableInstance peer : nodes)
            {
                if (node != peer)
                    ClusterUtils.awaitRingStatus(node, peer, "Up");
            }
        }
    }

    private static void assertSchemaChangeAndData(Cluster cluster)
    {
        // the replicated system keyspaces, which the seed that founded the ring wrote to the schema tables
        cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.schemaChange("ALTER TABLE system_distributed.repair_history WITH comment = 'founded'");
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
        Set<String> versions = cluster.stream().map(node -> node.callOnInstance(() -> Schema.instance.getVersion().toString())).collect(Collectors.toSet());
        assertEquals(1, versions.size());
        // coordinated by a node the change was pushed to
        cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1"), ConsistencyLevel.ALL), row(1, 1));
    }

    public static class FoundingRows
    {
        static volatile List<String> atAnnouncement;

        public static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(GossipTopologyDriver.class)
                           .method(named("checkNoMetadataService"))
                           .intercept(MethodDelegation.to(FoundingRows.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void checkNoMetadataService(@SuperCall Callable<?> zuper) throws Exception
        {
            UntypedResultSet rows = QueryProcessor.executeInternal("SELECT keyspace_name FROM system_schema.keyspaces");
            atAnnouncement = rows.stream()
                                 .map(row -> row.getString("keyspace_name"))
                                 .filter(name -> name.equals("system_auth") || name.equals("system_distributed") || name.equals("system_traces"))
                                 .sorted()
                                 .collect(Collectors.toList());
            zuper.call();
        }
    }

    /** Waits until every node runs in gossip mode with a derived ring and placements that hold every node. */
    static void awaitGossipModeRingAndPlacements(Cluster cluster)
    {
        Set<String> expected = cluster.stream().map(node -> node.config().broadcastAddress().getAddress().getHostAddress()).collect(Collectors.toSet());
        for (IInvokableInstance node : cluster)
        {
            await().atMost(1, MINUTES).untilAsserted(() -> {
                assertEquals("GOSSIP", node.callOnInstance(() -> ClusterMetadataService.state().name()));
                List<String> ring = node.callOnInstance(() -> {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    return metadata.directory.peerIds()
                                             .stream()
                                             .filter(id -> metadata.directory.peerState(id) == NodeState.JOINED)
                                             .map(id -> metadata.directory.endpoint(id).getAddress().getHostAddress())
                                             .collect(Collectors.toList());
                });
                assertEquals(expected, new HashSet<>(ring));
                List<String> replicas = node.callOnInstance(() -> {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    return metadata.placements().get(metadata.schema.getKeyspaceMetadata(KEYSPACE).params.replication)
                                   .writes.byEndpoint().keySet().stream()
                                   .map(endpoint -> endpoint.getAddress().getHostAddress())
                                   .collect(Collectors.toList());
                });
                assertEquals(expected, new HashSet<>(replicas));
            });
        }
    }
}
