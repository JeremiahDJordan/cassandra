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
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleLocationProvider;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.AssertionUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static java.util.concurrent.TimeUnit.MINUTES;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.TestEndpointCache.toCassandraInetAddressAndPort;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.FreshNodeAdmissionTest.assertStartupRefused;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.awaitPeersUp;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.restartInNone;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Nodes of a cluster that restart before the metadata service is initialized, and in a mode before 6.0 after it.
 */
public class GossipModeRestartTest extends TestBaseImpl
{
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
     * The first states that the peers get from a restarted node have its messaging version, which its version in the
     * cluster metadata is derived from, and its sstable versions.
     */
    @Test
    public void testFirstStatesAfterRestartHaveVersions() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                      .withInstanceInitializer(FirstStates::install)
                                      .start())
        {
            IInvokableInstance node = cluster.get(1);
            node.shutdown().get();
            Received.missing.clear();
            Received.byPeers = new CountDownLatch(2);
            InetSocketAddress address = node.config().broadcastAddress();
            for (int peer : new int[]{ 2, 3 })
                cluster.get(peer).runOnInstance(() -> Gossiper.instance.register(new FirstStates(toCassandraInetAddressAndPort(address))));
            node.startup();
            assertEquals(Collections.emptyList(), new ArrayList<>(Received.missing));
        }
        finally
        {
            Received.byPeers = null;
        }
    }

    @Shared
    public static class Received
    {
        public static final Queue<String> missing = new ConcurrentLinkedQueue<>();
        public static volatile CountDownLatch byPeers;
    }

    /**
     * Holds the restart of node 1 right after gossip has started until the peers have its first states.
     */
    public static class FirstStates implements IEndpointStateChangeSubscriber
    {
        private final InetAddressAndPort node;
        private boolean received;

        FirstStates(InetAddressAndPort node)
        {
            this.node = node;
        }

        @Override
        public void onJoin(InetAddressAndPort endpoint, EndpointState state)
        {
            if (received || !endpoint.equals(node))
                return;
            received = true;
            for (ApplicationState version : new ApplicationState[]{ ApplicationState.NET_VERSION, ApplicationState.SSTABLE_VERSIONS })
            {
                if (state.getApplicationState(version) == null)
                    Received.missing.add(FBUtilities.getBroadcastAddressAndPort() + " got no " + version);
            }
            Received.byPeers.countDown();
        }

        static void install(ClassLoader cl, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(GossipSchemaCoordinator.class)
                           .method(named("start").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(FirstStates.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void start(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            CountDownLatch byPeers = Received.byPeers;
            if (byPeers != null)
                assertTrue("The peers didn't get the states of the node", byPeers.await(1, MINUTES));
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
     * A node whose schema tables hold views in DSE's format, as those of DataStax 5.0 can, starts in no mode until they
     * are gone.
     */
    @Test
    public void testViewsInDseFormatRefused() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("storage_compatibility_mode", "HCD_2")
                                                             .set("materialized_views_enabled", true)
                                                             .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            for (String view : new String[]{ "legacy", "mv1", "mv2" })
                cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s." + view + " AS SELECT * FROM %1$s.tbl " +
                                                  "WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)"));
            IInvokableInstance node = cluster.get(1);
            setViewVersion(node, "legacy", 0);
            setViewVersion(node, "mv1", 1);
            setViewVersion(node, "mv2", 1);
            node.shutdown().get();
            for (String mode : new String[]{ "HCD_2", "UPGRADING", "NONE" })
            {
                node.config().set("storage_compatibility_mode", mode);
                assertStartupRefused(node, withKeyspace("These materialized views are in the format of DSE 6.7 and later, which this release " +
                                                        "doesn't support: %1$s.mv1, %1$s.mv2. Keep the cluster on DataStax 5.0"));
            }
        }
    }

    private static void setViewVersion(IInvokableInstance node, String view, int version)
    {
        node.executeInternal("UPDATE system_schema.views SET version = ? WHERE keyspace_name = ? AND view_name = ?", version, KEYSPACE, view);
        node.flush(SchemaConstants.SCHEMA_KEYSPACE_NAME);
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

    /**
     * A node that restarts in a gossip mode ignores requests until it has rebuilt its uncommitted Paxos state.
     */
    @Test
    public void testRequestsDuringPaxosStateRebuild() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                           .withInstanceInitializer(BlockedRebuild::install)
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY)"));
            for (int k = 0; k < 20; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k) VALUES (?)"), ConsistencyLevel.ONE, k);
            String select = withKeyspace("SELECT k FROM %s.tbl WHERE k = ?");
            Object key = cluster.get(2).executeInternal(withKeyspace("SELECT k FROM %s.tbl"))[0][0];

            // node 1 sends the read although node 2 doesn't gossip yet
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setPhiConvictThreshold(Double.MAX_VALUE));
            ClusterUtils.stopAbrupt(cluster, cluster.get(2));
            BlockedRebuild.State.released = new CountDownLatch(1);
            BlockedRebuild.State.blocked = new CountDownLatch(1);
            CompletableFuture<Void> startup = CompletableFuture.runAsync(() -> cluster.get(2).startup());
            try
            {
                assertTrue(BlockedRebuild.State.blocked.await(2, MINUTES));
                assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ConsistencyLevel.ONE, key))
                    .is(AssertionUtils.isInstanceof(RequestTimeoutException.class));
            }
            finally
            {
                BlockedRebuild.State.released.countDown();
            }
            startup.get(2, MINUTES);
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.ONE, key), row(key));
        }
    }

    public static class BlockedRebuild
    {
        static void install(ClassLoader cl, int node)
        {
            if (node == 2)
                new ByteBuddy().rebase(PaxosState.class)
                               .method(named("maybeRebuildUncommittedState"))
                               .intercept(MethodDelegation.to(BlockedRebuild.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void maybeRebuildUncommittedState(@SuperCall Callable<Void> zuper) throws Exception
        {
            State.blocked.countDown();
            State.released.await();
            zuper.call();
        }

        @Shared
        public static class State
        {
            public static volatile CountDownLatch blocked = new CountDownLatch(0);
            public static volatile CountDownLatch released = new CountDownLatch(0);
        }
    }
}
