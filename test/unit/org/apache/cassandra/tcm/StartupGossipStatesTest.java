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
package org.apache.cassandra.tcm;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_SKIP_WAITING_TO_SETTLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The gossip states a node in gossip mode starts with: its peers' states from the shadow round, transitional ones
 * included, beside the cluster metadata derived from them.
 */
public class StartupGossipStatesTest
{
    private static VersionedValue.VersionedValueFactory vvf;
    private static InetAddressAndPort leaving;
    private static InetAddressAndPort joining;
    private static InetAddressAndPort moving;
    private static InetAddressAndPort removing;
    private static InetAddressAndPort restarted;
    private static InetAddressAndPort announced;
    private static InetAddressAndPort stopped;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        leaving = InetAddressAndPort.getByName("127.0.0.2");
        joining = InetAddressAndPort.getByName("127.0.0.3");
        moving = InetAddressAndPort.getByName("127.0.0.4");
        removing = InetAddressAndPort.getByName("127.0.0.5");
        restarted = InetAddressAndPort.getByName("127.0.0.6");
        announced = InetAddressAndPort.getByName("127.0.0.7");
        stopped = InetAddressAndPort.getByName("127.0.0.8");
    }

    @After
    public void tearDown()
    {
        Gossiper.instance.clearUnsafe();
        Nodes.peers().remove(restarted, true, true);
        Nodes.peers().remove(leaving, true, true);
    }

    @Test
    public void testPeersKeepTheirStates()
    {
        Gossiper.instance.clearUnsafe();
        UUID restartedHostId = UUID.randomUUID();
        UUID leavingHostId = UUID.randomUUID();
        // the stored rows: a peer restarting, and one whose stored tokens are older than its gossip state
        Nodes.peers().update(restarted, peer -> peer.setHostId(restartedHostId).setTokens(Collections.singleton(t(600))).setDataCenter("dc1").setRack("rack1"), true);
        Nodes.peers().update(leaving, peer -> peer.setHostId(leavingHostId).setTokens(Collections.singleton(t(150))).setDataCenter("dc1").setRack("rack1"), true);

        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(FBUtilities.getBroadcastAddressAndPort(), state(UUID.randomUUID(), t(100), vvf.normal(Collections.singleton(t(100)))));
        states.put(leaving, state(leavingHostId, t(200), vvf.leaving(Collections.singleton(t(200)))));
        states.put(joining, state(UUID.randomUUID(), t(300), vvf.bootstrapping(Collections.singleton(t(300)))));
        states.put(moving, state(UUID.randomUUID(), t(400), vvf.moving(t(450))));
        UUID removedHostId = UUID.randomUUID();
        EndpointState removingState = state(UUID.randomUUID(), t(500), vvf.removingNonlocal(removedHostId));
        states.put(removing, removingState);
        // a restarted peer that has announced its host id and tokens, not yet its datacenter, rack and status
        EndpointState restartedState = new EndpointState(new HeartBeatState(2, 1));
        restartedState.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(restartedHostId));
        restartedState.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(t(600))));
        states.put(restarted, restartedState);
        // a new peer that has announced its datacenter alone
        EndpointState announcedState = new EndpointState(new HeartBeatState(1, 1));
        announcedState.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        states.put(announced, announcedState);
        EndpointState stoppedState = state(UUID.randomUUID(), t(800), vvf.shutdown(true));
        states.put(stopped, stoppedState);

        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE);
        ClusterMetadata initial = GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, schema);
        assertEquals(NodeState.LEAVING, initial.directory.peerState(leaving));
        assertEquals(Collections.singletonList(t(200)), initial.tokenMap.tokens(initial.directory.peerId(leaving)));
        assertEquals(NodeState.BOOTSTRAPPING, initial.directory.peerState(joining));
        assertEquals(NodeState.MOVING, initial.directory.peerState(moving));
        assertEquals(NodeState.LEAVING, initial.directory.peerState(removing));
        assertEquals(NodeState.JOINED, initial.directory.peerState(restarted));
        assertEquals(Collections.singletonList(t(600)), initial.tokenMap.tokens(initial.directory.peerId(restarted)));
        assertNull(initial.directory.peerId(announced));

        Startup.populateGossip(initial, states, null);
        Map<InetAddressAndPort, EndpointState> gossip = Gossiper.instance.endpointStateMap;
        assertNull(gossip.get(FBUtilities.getBroadcastAddressAndPort()));
        assertEquals(VersionedValue.STATUS_LEAVING, gossip.get(leaving).getStatus());
        assertEquals(VersionedValue.STATUS_BOOTSTRAPPING, gossip.get(joining).getStatus());
        assertEquals(VersionedValue.STATUS_MOVING, gossip.get(moving).getStatus());
        assertEquals(removingState.getApplicationState(ApplicationState.STATUS_WITH_PORT), gossip.get(removing).getApplicationState(ApplicationState.STATUS_WITH_PORT));
        assertEquals("", gossip.get(restarted).getStatus());
        assertEquals(2, gossip.get(restarted).getHeartBeatState().getGeneration());
        assertTrue(gossip.containsKey(announced));
        assertFalse(Gossiper.instance.isQuarantined(announced));
        assertFalse(gossip.get(stopped).isAlive());
        assertTrue(gossip.get(leaving).isAlive());
        // the members' states write their peers rows, which clearing gossip removed
        for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ leaving, joining, moving, stopped })
            assertEquals(states.get(endpoint).getApplicationState(ApplicationState.HOST_ID).value, Nodes.peers().get(endpoint).getHostId().toString());
        assertEquals("5.0.4", Nodes.peers().get(leaving).getReleaseVersion().toString());
        assertNull(Nodes.peers().get(announced));

        // the metadata derived from the states gossip holds is the startup's
        Map<InetAddressAndPort, EndpointState> gossipStates = new HashMap<>(gossip);
        gossipStates.put(FBUtilities.getBroadcastAddressAndPort(), states.get(FBUtilities.getBroadcastAddressAndPort()));
        ClusterMetadata derived = GossipHelper.fromEndpointStates(gossipStates, Murmur3Partitioner.instance, schema);
        assertEquals(initial.directory.states.size(), derived.directory.states.size());
        for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ leaving, joining, moving, removing, restarted, stopped })
            assertEquals(initial.directory.peerState(endpoint), derived.directory.peerState(endpoint));
    }

    @Test
    public void testNodesLeftOutAreQuarantined() throws Exception
    {
        InetAddressAndPort replaced = InetAddressAndPort.getByName("127.0.0.9");
        InetAddressAndPort oldAddress = InetAddressAndPort.getByName("127.0.0.10");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(FBUtilities.getBroadcastAddressAndPort(), state(UUID.randomUUID(), t(100), vvf.normal(Collections.singleton(t(100)))));
        // a node whose token a node that started later took
        states.put(replaced, state(UUID.randomUUID(), t(200), vvf.normal(Collections.singleton(t(200))), 1));
        states.put(leaving, state(UUID.randomUUID(), t(200), vvf.normal(Collections.singleton(t(200))), 5));
        ClusterMetadata initial = GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, new DistributedSchema(Keyspaces.NONE));
        assertNull(initial.directory.peerId(replaced));

        try (WithProperties properties = new WithProperties().set(GOSSIPER_SKIP_WAITING_TO_SETTLE, -1))
        {
            Startup.populateGossip(initial, states, oldAddress);
        }
        assertNull(Gossiper.instance.endpointStateMap.get(replaced));
        assertTrue(Gossiper.instance.isQuarantined(replaced));
        assertTrue(Gossiper.instance.isQuarantined(oldAddress));
        assertTrue(Gossiper.instance.endpointStateMap.containsKey(leaving));
        // the installed peer is marked down until gossip hears from it; the failure detector has no sample for the others
        assertFalse(Gossiper.instance.isAlive(leaving));
        assertFalse(FailureDetector.instance.toString().contains(replaced.toString()));
    }

    @Test
    public void testStoredStatesOfIncompleteRows() throws Exception
    {
        InetAddressAndPort withoutHostId = InetAddressAndPort.getByName("127.0.0.11");
        InetAddressAndPort withoutRack = InetAddressAndPort.getByName("127.0.0.12");
        try
        {
            // the stored states are in the configured partitioner's tokens
            Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
            UUID leavingHostId = UUID.randomUUID();
            Nodes.peers().update(leaving, peer -> peer.setHostId(leavingHostId).setTokens(Collections.singleton(token)).setDataCenter("dc1").setRack("rack1"), true);
            // a node that didn't join the ring, and rows without what places a node
            Nodes.peers().update(joining, peer -> peer.setHostId(UUID.randomUUID()).setDataCenter("dc1").setRack("rack1"), true);
            Nodes.peers().update(withoutHostId, peer -> peer.setDataCenter("dc1"), true);
            Nodes.peers().update(withoutRack, peer -> peer.setHostId(UUID.randomUUID()).setDataCenter("dc1"), true);

            Map<InetAddressAndPort, EndpointState> stored = GossipHelper.storedEpstate(1);
            assertEquals(VersionedValue.STATUS_NORMAL, stored.get(leaving).getStatus());
            assertEquals("", stored.get(joining).getStatus());
            assertNull(stored.get(withoutHostId));
            assertNull(stored.get(withoutRack));
            ClusterMetadata initial = GossipHelper.fromEndpointStates(stored, DatabaseDescriptor.getPartitioner(), new DistributedSchema(Keyspaces.NONE));
            assertEquals(NodeState.JOINED, initial.directory.peerState(leaving));
            assertEquals(NodeState.REGISTERED, initial.directory.peerState(joining));
        }
        finally
        {
            Nodes.peers().remove(joining, true, true);
            Nodes.peers().remove(withoutHostId, true, true);
            Nodes.peers().remove(withoutRack, true, true);
        }
    }

    @Test
    public void testStoredPreferredIPs() throws Exception
    {
        InetAddressAndPort preferred = InetAddressAndPort.getByName("127.0.0.60");
        Nodes.peers().update(restarted, peer -> peer.setHostId(UUID.randomUUID()).setTokens(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken())).setDataCenter("dc1").setRack("rack1")
                                                    .setPreferredAddressAndPort(preferred), true);
        // the storage port of a node before 4.0 that DataStax 4.0 stored as the preferred IP
        InetAddressAndPort storagePort = InetAddressAndPort.getByName("7000");
        Nodes.peers().update(leaving, peer -> peer.setHostId(UUID.randomUUID()).setTokens(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken())).setDataCenter("dc1").setRack("rack1")
                                                  .setPreferredAddressAndPort(storagePort), true);

        ClusterMetadata initial = GossipHelper.fromEndpointStates(GossipHelper.storedEpstate(1), DatabaseDescriptor.getPartitioner(), new DistributedSchema(Keyspaces.NONE));
        assertEquals(preferred, initial.directory.getNodeAddresses(initial.directory.peerId(restarted)).localAddress);
        assertEquals(leaving, initial.directory.getNodeAddresses(initial.directory.peerId(leaving)).localAddress);
    }

    private static EndpointState state(UUID hostId, Token token, VersionedValue status)
    {
        return state(hostId, token, status, 1);
    }

    private static EndpointState state(UUID hostId, Token token, VersionedValue status, int generation)
    {
        EndpointState state = new EndpointState(new HeartBeatState(generation, 1));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(Collections.singleton(token)));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("5.0.4"));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        return state;
    }

    private static Token t(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
