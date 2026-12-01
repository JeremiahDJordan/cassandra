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
package org.apache.cassandra.tcm.migration;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class GossipTopologyDriverTest
{
    private static final KeyspaceMetadata KEYSPACE = KeyspaceMetadata.create("ks", KeyspaceParams.simple(2));
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort self;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static InetAddressAndPort joiner;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        self = FBUtilities.getBroadcastAddressAndPort();
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        joiner = InetAddressAndPort.getByName("127.0.0.5");
    }

    @Before
    public void setUp()
    {
        annul();
        put(self, normal(1, new UUID(0, 1), 100));
        put(peer1, normal(1, new UUID(0, 2), 200));
        put(peer2, normal(1, new UUID(0, 3), 300));
        setUpMetadata(Keyspaces.of(KEYSPACE));
    }

    @After
    public void tearDown()
    {
        annul();
    }

    @Test
    public void testNoStartupCommitBeforeInitialization()
    {
        ClusterMetadata before = ClusterMetadata.current();
        // node ids follow the host ids before the first epoch: the one this node registered with can name a peer after
        // a join
        NodeId stale = before.directory.peerId(peer1);
        org.apache.cassandra.tcm.transformations.Startup.maybeExecuteStartupTransformation(stale);
        assertSame(before, ClusterMetadata.current());
    }

    @Test
    public void testAdmissionPublishesStatus()
    {
        GossipTopologyDriver.admit(GossipMetadataPublisher.instance,
                                   metadata -> metadata,
                                   metadata -> Gossiper.instance.addLocalApplicationState(ApplicationState.STATUS_WITH_PORT,
                                                                                         vvf.leaving(Collections.singleton(t(100)))));
        // published by the time the operation goes on, with the replica gaining the leaving node's range pending
        assertEquals(NodeState.LEAVING, ClusterMetadata.current().myNodeState());
        assertEquals(Collections.singleton(peer2), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(50)).pending().endpoints());
    }

    @Test
    public void testAdmissionChecksCurrentGossip()
    {
        // gossip shows a peer leaving that no derivation has published yet
        put(peer1, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer1), vvf.leaving(Collections.singleton(t(200)))));
        List<String> announced = new ArrayList<>();
        assertThatThrownBy(() -> GossipTopologyDriver.admit(GossipMetadataPublisher.instance,
                                                            metadata -> {
                                                                GossipTopologyDriver.checkNoOtherRingChange(metadata, metadata.myNodeId());
                                                                return metadata;
                                                            },
                                                            metadata -> announced.add("LEAVING")))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining(peer1 + " LEAVING");
        assertTrue(announced.isEmpty());
        assertEquals(NodeState.JOINED, ClusterMetadata.current().myNodeState());
    }

    @Test
    public void testFencedAdmissionRefused() throws Exception
    {
        GossipMetadataPublisher fenced = new GossipMetadataPublisher(() -> ClusterMetadataService.instance().log(),
                                                                     () -> Gossiper.instance.getEndpointStates(),
                                                                     endpoint -> false,
                                                                     () -> true);
        try
        {
            List<String> announced = new ArrayList<>();
            assertThatThrownBy(() -> GossipTopologyDriver.admit(fenced, metadata -> metadata, metadata -> announced.add("LEAVING")))
            .isInstanceOf(GossipMetadataPublisher.FencedException.class);
            assertTrue(announced.isEmpty());
        }
        finally
        {
            fenced.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testRingChangeDuringRingDelayAbandoned()
    {
        StorageService.instance.unsafeSetInitialized();
        try
        {
            // another node starts leaving while this node waits out the ring delay of its move
            CompletableFuture<Void> move = CompletableFuture.runAsync(() -> GossipTopologyDriver.move(t(250)));
            Util.spinAssertEquals(VersionedValue.STATUS_MOVING, () -> Gossiper.instance.getEndpointStateForEndpoint(self).getStatus());
            put(peer1, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer1), vvf.leaving(Collections.singleton(t(200)))));
            assertThatThrownBy(move::join).hasCauseInstanceOf(UnsupportedOperationException.class)
                                          .hasMessageContaining(peer1 + " LEAVING");
            // back to normal with its token, as nothing was streamed
            assertEquals(VersionedValue.STATUS_NORMAL, Gossiper.instance.getEndpointStateForEndpoint(self).getStatus());
            assertEquals(StorageService.Mode.NORMAL, StorageService.instance.operationMode());
            assertEquals(Collections.singletonList(t(100)), ClusterMetadata.current().tokenMap.tokens(ClusterMetadata.current().myNodeId()));

            // the metadata service's initialization starts during the ring delay
            put(peer1, normal(1, new UUID(0, 2), 200));
            move = CompletableFuture.runAsync(() -> GossipTopologyDriver.move(t(250)));
            Util.spinAssertEquals(VersionedValue.STATUS_MOVING, () -> Gossiper.instance.getEndpointStateForEndpoint(self).getStatus());
            GossipMetadataPublisher.instance.runBlocking(p -> { p.freeze(); return null; });
            assertThatThrownBy(move::join).hasCauseInstanceOf(GossipMetadataPublisher.FencedException.class);
            assertEquals(StorageService.Mode.MOVE_FAILED, StorageService.instance.operationMode());
        }
        finally
        {
            GossipMetadataPublisher.instance.runBlocking(p -> { p.unfreeze(); return null; });
            StorageService.instance.clearTransientMode();
            StorageService.instance.unsafeSetUninitialized();
        }
    }

    @Test
    public void testAssassinationFenced() throws Exception
    {
        GossipMetadataPublisher fenced = new GossipMetadataPublisher(() -> ClusterMetadataService.instance().log(),
                                                                     () -> Gossiper.instance.getEndpointStates(),
                                                                     endpoint -> false,
                                                                     () -> true);
        try
        {
            assertThatThrownBy(() -> GossipTopologyDriver.assassinate(fenced, joiner))
            .isInstanceOf(GossipMetadataPublisher.FencedException.class);
            assertNull(Gossiper.instance.getEndpointStateForEndpoint(joiner));
        }
        finally
        {
            fenced.shutdownAndWait(1, TimeUnit.MINUTES);
        }
        GossipTopologyDriver.assassinate(GossipMetadataPublisher.instance, joiner);
        assertEquals(VersionedValue.STATUS_LEFT, Gossiper.instance.getEndpointStateForEndpoint(joiner).getStatus());
    }

    @Test
    public void testTransientKeyspaceRefused()
    {
        boolean enabled = DatabaseDescriptor.isTransientReplicationEnabled();
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
        try
        {
            KeyspaceMetadata transientKeyspace = KeyspaceMetadata.create("tr", KeyspaceParams.create(true, ImmutableMap.of("class", "SimpleStrategy", "replication_factor", "3/1")));
            setUpMetadata(Keyspaces.of(KEYSPACE, transientKeyspace));
            assertThatThrownBy(() -> GossipTopologyDriver.checkNoTransientReplication(ClusterMetadata.current()))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("transient replication: tr");
        }
        finally
        {
            DatabaseDescriptor.setTransientReplicationEnabledUnsafe(enabled);
        }
        setUpMetadata(Keyspaces.of(KEYSPACE));
        GossipTopologyDriver.checkNoTransientReplication(ClusterMetadata.current());
    }

    @Test
    public void testOtherRingChangesRefused()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        GossipTopologyDriver.checkNoOtherRingChange(metadata, metadata.myNodeId());
        GossipTopologyDriver.checkJoinRangeMovement(metadata, metadata.myNodeId(), true, false);

        put(joiner, withStatus(normal(2, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        ClusterMetadata withJoiner = ClusterMetadata.current();
        assertThatThrownBy(() -> GossipTopologyDriver.checkNoOtherRingChange(withJoiner, withJoiner.myNodeId()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining(joiner + " BOOTSTRAPPING");
        // a joiner follows DataStax 5.0's consistent range movement rule
        assertThatThrownBy(() -> GossipTopologyDriver.checkJoinRangeMovement(withJoiner, withJoiner.myNodeId(), true, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("cassandra.consistent.rangemovement");
        GossipTopologyDriver.checkJoinRangeMovement(withJoiner, withJoiner.myNodeId(), false, false);
        GossipTopologyDriver.checkJoinRangeMovement(withJoiner, withJoiner.myNodeId(), true, true);
        // the joiner's own state isn't another ring change
        GossipTopologyDriver.checkJoinRangeMovement(withJoiner, withJoiner.directory.peerId(joiner), true, false);
    }

    @Test
    public void testDecommissionReplicationChecked()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        GossipTopologyDriver.checkReplicationForDecommission(metadata, metadata.myNodeId(), false);

        setUpMetadata(Keyspaces.of(KeyspaceMetadata.create("ks3", KeyspaceParams.simple(3))));
        ClusterMetadata rf3 = ClusterMetadata.current();
        assertThatThrownBy(() -> GossipTopologyDriver.checkReplicationForDecommission(rf3, rf3.myNodeId(), false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Not enough live nodes to maintain replication factor in keyspace ks3 (RF = 3, N = 3)");
        GossipTopologyDriver.checkReplicationForDecommission(rf3, rf3.myNodeId(), true);

        // a node leaving doesn't count, as in DataStax 5.0
        annul();
        put(self, normal(1, new UUID(0, 1), 100));
        put(peer1, withStatus(normal(1, new UUID(0, 2), 200), vvf.leaving(Collections.singleton(t(200)))));
        setUpMetadata(Keyspaces.of(KEYSPACE));
        ClusterMetadata alone = ClusterMetadata.current();
        assertThatThrownBy(() -> GossipTopologyDriver.checkReplicationForDecommission(alone, alone.myNodeId(), true))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("no other normal nodes in the ring");
    }

    @Test
    public void testMoveChecked()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        GossipTopologyDriver.checkMove(metadata, metadata.myNodeId(), t(250));
        assertThatThrownBy(() -> GossipTopologyDriver.checkMove(metadata, metadata.myNodeId(), t(200)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("already owned by another node");

        put(self, normal(1, new UUID(0, 1), 100, 400));
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        ClusterMetadata vnodes = ClusterMetadata.current();
        assertThatThrownBy(() -> GossipTopologyDriver.checkMove(vnodes, vnodes.myNodeId(), t(250)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("more than one token");
    }

    @Test
    public void testRemovalChecked()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        assertEquals(peer2, GossipTopologyDriver.checkRemoval(metadata, new UUID(0, 3)));
        assertThatThrownBy(() -> GossipTopologyDriver.checkRemoval(metadata, new UUID(0, 9)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Host ID not found.");
        assertThatThrownBy(() -> GossipTopologyDriver.checkRemoval(metadata, new UUID(0, 1)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot remove self");

        put(joiner, withStatus(normal(2, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        assertThatThrownBy(() -> GossipTopologyDriver.checkRemoval(ClusterMetadata.current(), new UUID(0, 5)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Node to be removed is not a member of the token ring");
    }

    @Test
    public void testRemovalHostIdParsed()
    {
        assertEquals(new UUID(0, 3), GossipTopologyDriver.removalHostId(new UUID(0, 3).toString()));
        assertThatThrownBy(() -> GossipTopologyDriver.removalHostId("force"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("removenode --force <host id>");
        assertThatThrownBy(() -> GossipTopologyDriver.removalHostId("3"))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Host ID not found.");
    }

    @Test
    public void testRemovalWaitsForGainingNodes()
    {
        KeyspaceMetadata single = KeyspaceMetadata.create("ks1", KeyspaceParams.simple(1));
        setUpMetadata(Keyspaces.of(single));
        ClusterMetadata metadata = ClusterMetadata.current();
        // a single replica's data is lost, there is nothing to wait for
        assertTrue(GossipTopologyDriver.replicatingNodes(metadata, metadata.directory.peerId(peer2)).isEmpty());

        setUpMetadata(Keyspaces.of(KEYSPACE, single));
        ClusterMetadata rf2 = ClusterMetadata.current();
        // without peer2 at 300, this node gains (100, 200] and peer1 gains (200, 300]
        assertEquals(ImmutableSet.of(self, peer1), GossipTopologyDriver.replicatingNodes(rf2, rf2.directory.peerId(peer2)));
        // a gaining node that is down isn't waited for
        Gossiper.instance.getEndpointStateForEndpoint(peer1).markDead();
        assertEquals(Collections.singleton(self), GossipTopologyDriver.replicatingNodes(rf2, rf2.directory.peerId(peer2)));
    }

    @Test
    public void testRemovingAnnounced()
    {
        int generation = Gossiper.instance.getEndpointStateForEndpoint(peer2).getHeartBeatState().getGeneration();
        GossipTopologyDriver.admit(GossipMetadataPublisher.instance,
                                   metadata -> metadata,
                                   metadata -> Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.advertiseRemoving(peer2, new UUID(0, 3), new UUID(0, 1))));
        EndpointState removing = Gossiper.instance.getEndpointStateForEndpoint(peer2);
        assertTrue(removing.getHeartBeatState().getGeneration() > generation);
        assertEquals(VersionedValue.REMOVING_TOKEN, removing.getStatus());
        assertEquals(vvf.removalCoordinator(new UUID(0, 1)).value, removing.getApplicationState(ApplicationState.REMOVAL_COORDINATOR).value);
        assertEquals(NodeState.LEAVING, ClusterMetadata.current().directory.peerState(peer2));
    }

    @Test
    public void testRegistrationThroughGossip()
    {
        // a booted member keeps its node
        ClusterMetadata metadata = ClusterMetadata.current();
        UUID hostId = SystemKeyspace.getLocalHostId();
        SystemKeyspace.setLocalHostId(new UUID(0, 1));
        try
        {
            assertEquals(metadata.myNodeId(), GossipTopologyDriver.register());

            // a new node at the address of another node is refused
            SystemKeyspace.setLocalHostId(new UUID(0, 9));
            assertThatThrownBy(GossipTopologyDriver::register)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("A node with address " + self + " already exists");

            // a new node registers with its host id and location in gossip, without a status
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(self));
            put(self, new EndpointState(new HeartBeatState(1, 0)));
            GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
            assertEquals(null, ClusterMetadata.current().directory.peerId(self));
            GossipTopologyDriver.register();
            ClusterMetadata registered = ClusterMetadata.current();
            assertEquals(NodeState.REGISTERED, registered.myNodeState());
            assertEquals(new UUID(0, 9), registered.directory.hostId(registered.myNodeId()));
            assertEquals(new UUID(0, 9).toString(), Gossiper.instance.getEndpointStateForEndpoint(self).getApplicationState(ApplicationState.HOST_ID).value);
            assertTrue(registered.tokenMap.tokens(registered.myNodeId()).isEmpty());
        }
        finally
        {
            SystemKeyspace.setLocalHostId(hostId);
        }
    }

    @Test
    public void testReplacingStatusAsDataStax50()
    {
        Map<ApplicationState, String> states = new EnumMap<>(ApplicationState.class);
        for (Pair<ApplicationState, VersionedValue> state : GossipTopologyDriver.replacingStatus(peer2))
            states.put(state.left, state.right.value);
        assertEquals(vvf.bootReplacingWithPort(peer2).value, states.get(ApplicationState.STATUS_WITH_PORT));
        assertEquals(vvf.bootReplacing(peer2.getAddress()).value, states.get(ApplicationState.STATUS));
    }

    @Test
    public void testWriteSurveyRefused()
    {
        // a new node with its host id, without a status
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(self));
        EndpointState registered = new EndpointState(new HeartBeatState(2, 0));
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.HOST_ID, ApplicationState.DC, ApplicationState.RACK, ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION })
            registered.addApplicationState(state, normal(2, new UUID(0, 9), 100).getApplicationState(state));
        put(self, registered);
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        assertEquals(NodeState.REGISTERED, ClusterMetadata.current().myNodeState());
        assertThatThrownBy(() -> GossipTopologyDriver.startup(false, true, false))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Write survey mode is not supported before the cluster metadata service is initialized");
    }

    @Test
    public void testJoinWithoutStreamingFenced() throws Exception
    {
        // a new node admitted to join without streaming, as a seed does, that is fenced before it announces normal
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(self));
        EndpointState registered = new EndpointState(new HeartBeatState(2, 0));
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.HOST_ID, ApplicationState.DC, ApplicationState.RACK, ApplicationState.RELEASE_VERSION, ApplicationState.NET_VERSION })
            registered.addApplicationState(state, normal(2, new UUID(0, 9), 100).getApplicationState(state));
        put(self, registered);
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        SystemKeyspace.BootstrapState bootstrapState = SystemKeyspace.getBootstrapState();
        // fenced as a prepare of the metadata service's initialization fences it
        AtomicReference<CMSInitializationRequest.Initiator> initiator = electionInitiator();
        initiator.set(new CMSInitializationRequest.Initiator(peer1, UUID.randomUUID()));
        GossipMetadataPublisher.instance.runBlocking(p -> { p.freeze(); return null; });
        try
        {
            assertThatThrownBy(() -> GossipTopologyDriver.finishJoiningRing(Collections.singleton(t(150)), false, null))
            .isInstanceOf(GossipMetadataPublisher.FencedException.class);
            assertNull(Gossiper.instance.getEndpointStateForEndpoint(self).getApplicationState(ApplicationState.STATUS_WITH_PORT));
            assertEquals(bootstrapState, SystemKeyspace.getBootstrapState());
        }
        finally
        {
            initiator.set(null);
            GossipMetadataPublisher.instance.runBlocking(p -> { p.unfreeze(); return null; });
        }
        assertEquals(NodeState.REGISTERED, ClusterMetadata.current().myNodeState());
    }

    @Test
    public void testMemberHasNothingToJoin()
    {
        assertEquals(NodeState.JOINED, ClusterMetadata.current().myNodeState());
        assertFalse(GossipTopologyDriver.startup(true, true, false));
    }

    @SuppressWarnings("unchecked")
    private static AtomicReference<CMSInitializationRequest.Initiator> electionInitiator() throws Exception
    {
        Field field = Election.class.getDeclaredField("initiator");
        field.setAccessible(true);
        return (AtomicReference<CMSInitializationRequest.Initiator>) field.get(Election.instance);
    }

    private static void setUpMetadata(Keyspaces keyspaces)
    {
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        ClusterMetadataService.instance().setFromGossip(GossipHelper.fromEndpointStates(Gossiper.instance.getEndpointStates(),
                                                                                        Murmur3Partitioner.instance,
                                                                                        new DistributedSchema(keyspaces)));
    }

    private static void annul()
    {
        Gossiper.runInGossipStageBlocking(() -> {
            for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ self, peer1, peer2, joiner })
                Gossiper.instance.unsafeAnnulEndpoint(endpoint);
        });
    }

    private static void put(InetAddressAndPort endpoint, EndpointState state)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.endpointStateMap.put(endpoint, state));
    }

    private static EndpointState normal(int generation, UUID hostId, long... tokenValues)
    {
        List<Token> tokens = new ArrayList<>();
        for (long token : tokenValues)
            tokens.add(t(token));
        EndpointState state = new EndpointState(new HeartBeatState(generation, 0));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("6.0.0.0"));
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(MessagingService.current_version));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(tokens));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(tokens));
        return state;
    }

    private static EndpointState withStatus(EndpointState state, VersionedValue status)
    {
        EndpointState copy = new EndpointState(state);
        copy.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        return copy;
    }

    private static Token t(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
