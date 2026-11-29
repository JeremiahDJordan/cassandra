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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableSet;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.service.IEndpointLifecycleSubscriber;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.listeners.ClientNotificationListener;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class GossipRingListenerTest
{
    private static final KeyspaceMetadata KEYSPACE = KeyspaceMetadata.create("ks", KeyspaceParams.simple(2));
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort peer1;
    private static InetAddressAndPort peer2;
    private static InetAddressAndPort peer3;
    private static InetAddressAndPort joiner;

    private final GossipRingListener listener = new GossipRingListener();
    private final List<String> events = Collections.synchronizedList(new ArrayList<>());
    private final IEndpointLifecycleSubscriber subscriber = new IEndpointLifecycleSubscriber()
    {
        public void onJoinCluster(InetAddressAndPort endpoint)
        {
            events.add("JOIN " + endpoint);
        }

        public void onLeaveCluster(InetAddressAndPort endpoint)
        {
            events.add("LEAVE " + endpoint);
        }

        public void onUp(InetAddressAndPort endpoint) {}

        public void onDown(InetAddressAndPort endpoint) {}

        public void onMove(InetAddressAndPort endpoint)
        {
            events.add("MOVE " + endpoint);
        }
    };

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        peer1 = InetAddressAndPort.getByName("127.0.0.2");
        peer2 = InetAddressAndPort.getByName("127.0.0.3");
        peer3 = InetAddressAndPort.getByName("127.0.0.4");
        joiner = InetAddressAndPort.getByName("127.0.0.5");
    }

    @Before
    public void setUp()
    {
        Gossiper.runInGossipStageBlocking(() -> {
            for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ peer1, peer2, peer3, joiner })
                Gossiper.instance.unsafeAnnulEndpoint(endpoint);
        });
        put(peer1, normal(1, new UUID(0, 1), 100));
        put(peer2, normal(1, new UUID(0, 2), 200));
        put(peer3, normal(1, new UUID(0, 3), 300));

        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(Murmur3Partitioner.instance).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .withListener(new ClientNotificationListener())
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
                                                                                        new DistributedSchema(Keyspaces.of(KEYSPACE))));
        StorageService.instance.register(subscriber);
    }

    @After
    public void tearDown()
    {
        StorageService.instance.unregister(subscriber);
    }

    @Test
    public void testBootstrapFollowed()
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 150), vvf.bootstrapping(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.BOOTSTRAPPING, ClusterMetadata.current().directory.peerState(joiner));
        // the joiner gains the range up to its token, which peer2 and peer3 replicate
        ReplicaLayout.ForTokenWrite layout = ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150));
        assertEquals(Collections.singleton(joiner), layout.pending().endpoints());
        assertTrue(StorageService.instance.getJoiningNodesWithPort().contains(joiner.getHostAddressAndPort()));
        assertTrue("a joining node is a fat client until it joins", Gossiper.instance.isGossipOnlyMember(joiner));

        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(150)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(joiner));
        assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).pending().isEmpty());
        assertEquals(Collections.singletonList("JOIN " + joiner), events);
        assertFalse(Gossiper.instance.isGossipOnlyMember(joiner));
    }

    @Test
    public void testReplacedNodeEvicted()
    {
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.BOOT_REPLACING, ClusterMetadata.current().directory.peerState(joiner));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertTrue(ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(200)).pending().endpoints().contains(joiner));

        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertTrue(Gossiper.instance.isQuarantined(peer2));
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(Collections.singletonList("JOIN " + joiner), events);

        // the replacement moves away from the replaced node's token, which stays out of the ring
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.moving(t(250))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        EndpointState moved = withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(250))));
        moved.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t(250))));
        put(joiner, moved);
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(t(250), ClusterMetadata.current().tokenMap.tokens(ClusterMetadata.current().directory.peerId(joiner)).get(0));
        assertEquals("JOIN " + joiner + ", MOVE " + joiner, String.join(", ", events));
    }

    @Test
    public void testReplacementStartedEarlier()
    {
        // the replaced node's generation is ahead of the replacement's, as with a clock ahead when it last started
        put(peer2, normal(500, new UUID(0, 2), 200));
        change(peer2, ApplicationState.STATUS_WITH_PORT);
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(300, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        // a derivation publishes the replacement as normal before the listener sees its status
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(joiner));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertNull(ClusterMetadata.current().directory.peerId(peer2));
        assertEquals(Collections.singletonList(t(200)), ClusterMetadata.current().tokenMap.tokens(ClusterMetadata.current().directory.peerId(joiner)));
        assertEquals(ImmutableSet.of(joiner, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());
    }

    @Test
    public void testLiveReplacedNodeKept()
    {
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(200)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertTrue(Gossiper.instance.isAlive(peer2));
        assertNotNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertFalse(Gossiper.instance.isQuarantined(peer2));
    }

    @Test
    public void testFailedReplacementForgotten()
    {
        Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
        put(joiner, withStatus(normal(1000, new UUID(0, 5), 200), vvf.bootReplacingWithPort(peer2)));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        // the replacement fails and is removed from gossip, then another node joins at its address
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(joiner));
        Gossiper.runInGossipStageBlocking(() -> listener.onRemove(joiner));
        put(joiner, withStatus(normal(2000, new UUID(0, 6), 250), vvf.bootstrapping(Collections.singleton(t(250)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        put(joiner, withStatus(Gossiper.instance.getEndpointStateForEndpoint(joiner), vvf.normal(Collections.singleton(t(250)))));
        change(joiner, ApplicationState.STATUS_WITH_PORT);
        assertNotNull(Gossiper.instance.getEndpointStateForEndpoint(peer2));
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(ClusterMetadata.current().directory.peerId(peer2)));
    }

    @Test
    public void testRestartBeforeStatus()
    {
        // a new generation announces the node's own states first, its status later
        EndpointState restarted = new EndpointState(new HeartBeatState(2, 0));
        for (Map.Entry<ApplicationState, VersionedValue> state : normal(2, new UUID(0, 2), 200).states())
        {
            if (state.getKey() != ApplicationState.STATUS_WITH_PORT)
                restarted.addApplicationState(state.getKey(), state.getValue());
        }
        // the host id and tokens come before the datacenter and rack
        EndpointState withoutLocation = new EndpointState(restarted.getHeartBeatState());
        for (Map.Entry<ApplicationState, VersionedValue> state : restarted.states())
        {
            if (state.getKey() != ApplicationState.DC && state.getKey() != ApplicationState.RACK)
                withoutLocation.addApplicationState(state.getKey(), state.getValue());
        }
        put(peer2, withoutLocation);
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.HOST_ID, ApplicationState.TOKENS })
            change(peer2, state);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertEquals(ImmutableSet.of(peer2, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());

        put(peer2, restarted);
        for (ApplicationState state : new ApplicationState[]{ ApplicationState.DC, ApplicationState.RACK })
            change(peer2, state);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertEquals(ImmutableSet.of(peer2, peer3), ReplicaLayout.forTokenWriteLiveAndDown(ClusterMetadata.current(), KEYSPACE, t(150)).all().endpoints());

        put(peer2, withStatus(restarted, vvf.normal(Collections.singleton(t(200)))));
        change(peer2, ApplicationState.STATUS_WITH_PORT);
        assertEquals(NodeState.JOINED, ClusterMetadata.current().directory.peerState(peer2));
        assertTrue(events.isEmpty());
    }

    @Test
    public void testLeftNodeExcised() throws Throwable
    {
        // hints are dropped once writes to the node have timed out
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            Nodes.peers().update(peer3, peer -> peer.setHostId(new UUID(0, 3)), true);
            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.leaving(Collections.singleton(t(300)))));
            change(peer3, ApplicationState.STATUS_WITH_PORT);
            assertEquals(NodeState.LEAVING, ClusterMetadata.current().directory.peerState(peer3));
            assertFalse("a leaving node isn't a fat client", Gossiper.instance.isGossipOnlyMember(peer3));

            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.left(Collections.singleton(t(300)), Gossiper.computeExpireTime())));
            change(peer3, ApplicationState.STATUS_WITH_PORT);
            assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(peer3));
            assertTrue(Gossiper.instance.isQuarantined(peer3));
            assertNotNull("its state is kept until it expires", Gossiper.instance.getEndpointStateForEndpoint(peer3));
            assertFalse("its peers row is removed", Nodes.peers().get(peer3).isExisting());
            assertEquals(Collections.singletonList("LEAVE " + peer3), events);

            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (excised.get() == 0 && System.nanoTime() < deadline)
                Thread.sleep(10);
            assertEquals(1, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    @Test
    public void testLeftNodeExcisedAfterItsPublication() throws Throwable
    {
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised_after_publication")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            put(peer3, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer3), vvf.left(Collections.singleton(t(300)), Gossiper.computeExpireTime())));
            // a derivation queued for another change publishes the node as left before the listener sees its status
            GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
            assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(peer3));
            change(peer3, ApplicationState.STATUS_WITH_PORT);

            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (excised.get() == 0 && System.nanoTime() < deadline)
                Thread.sleep(10);
            assertEquals(1, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    @Test
    public void testOldAddressLeftKeepsHints() throws Throwable
    {
        DatabaseDescriptor.setWriteRpcTimeout(100);
        Injections.Counter excised = Injections.newCounter("hints_excised_old_address")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(HintsService.class).onMethod("excise"))
                                               .build();
        Injections.inject(excised);
        try
        {
            // peer2's node restarts at another address, then its old address is announced as left
            Gossiper.instance.getEndpointStateForEndpoint(peer2).markDead();
            put(joiner, normal(1000, new UUID(0, 2), 200));
            change(joiner, ApplicationState.STATUS_WITH_PORT);
            assertEquals(joiner, ClusterMetadata.current().directory.endpoint(ClusterMetadata.current().directory.nodeIdFromHostId(new UUID(0, 2))));
            put(peer2, withStatus(Gossiper.instance.getEndpointStateForEndpoint(peer2), vvf.left(Collections.singleton(t(200)), Gossiper.computeExpireTime())));
            change(peer2, ApplicationState.STATUS_WITH_PORT);
            Thread.sleep(1000);
            assertEquals(0, excised.get());
        }
        finally
        {
            excised.disable();
        }
    }

    private void change(InetAddressAndPort endpoint, ApplicationState state)
    {
        Gossiper.runInGossipStageBlocking(() -> listener.onChange(endpoint, state, Gossiper.instance.getEndpointStateForEndpoint(endpoint).getApplicationState(state)));
        GossipMetadataPublisher.instance.runBlocking(publisher -> null);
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
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("5.0.10.0"));
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_20));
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
