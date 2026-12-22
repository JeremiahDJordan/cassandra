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

import java.net.InetAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UTF8Type;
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
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_SKIP_WAITING_TO_SETTLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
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

    /** A DSE 5.1 node stored its peers in system.peers only, and reads them there after a rollback. */
    @Test
    public void testPeersStoredByDse51StayThroughTheStart() throws Exception
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort moved = InetAddressAndPort.getByName("127.0.0.13");
        InetAddressAndPort left = InetAddressAndPort.getByName("127.0.0.14");
        InetAddressAndPort withoutRack = InetAddressAndPort.getByName("127.0.0.15");
        InetAddressAndPort leftWithoutRack = InetAddressAndPort.getByName("127.0.0.16");
        InetAddressAndPort oldAddress = InetAddressAndPort.getByName("127.0.0.17");
        InetAddressAndPort beforeRollback = InetAddressAndPort.getByName("127.0.0.18");
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        String release = QueryProcessor.executeInternal("SELECT release_version FROM system.local").one().getString("release_version");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try
        {
            // an earlier upgrade stored a peer that left the cluster after the rollback
            Nodes.peers().update(beforeRollback, peer -> peer.setHostId(UUID.randomUUID()).setDataCenter("dc1").setRack("rack1"), true);
            QueryProcessor.executeInternal("DELETE FROM system.peers WHERE peer = ?", beforeRollback.getAddress());
            setLocalRelease("3.11.3.5151");
            for (InetAddressAndPort peer : new InetAddressAndPort[]{ self, leaving, stopped, moved, left, leftWithoutRack, oldAddress })
                storeAsDse51(peer, "rack1");
            storeAsDse51(withoutRack, null);
            Nodes.getInstance().reload();
            assertNull(Nodes.peers().get(beforeRollback));
            IPeerInfo movedPeer = Nodes.peers().get(moved);

            Map<InetAddressAndPort, EndpointState> states = GossipHelper.storedEpstate(1);
            states.put(self, state(UUID.randomUUID(), t(100), vvf.normal(Collections.singleton(t(100)))));
            // upgraded, forgotten by the live nodes, at another address, and decommissioned
            states.get(leaving).addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("6.0.0"));
            states.remove(stopped);
            states.remove(oldAddress);
            states.put(restarted, states.remove(moved));
            VersionedValue leftStatus = StorageService.instance.valueFactory.left(Nodes.peers().get(left).getTokens(), Gossiper.computeExpireTime());
            states.get(left).addApplicationState(ApplicationState.STATUS_WITH_PORT, leftStatus);
            EndpointState leftState = new EndpointState(new HeartBeatState(1, 1));
            leftState.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(Nodes.peers().get(leftWithoutRack).getHostId()));
            leftState.addApplicationState(ApplicationState.STATUS_WITH_PORT, leftStatus);
            states.put(leftWithoutRack, leftState);
            ClusterMetadata initial = GossipHelper.fromEndpointStates(states, DatabaseDescriptor.getPartitioner(), new DistributedSchema(Keyspaces.NONE));
            Startup.populateGossip(initial, states, oldAddress);

            Nodes.getInstance().awaitInflightUpdateCompletion();
            for (String table : new String[]{ "peers", "peers_v2" })
            {
                Map<InetAddress, UntypedResultSet.Row> stored = new HashMap<>();
                for (UntypedResultSet.Row row : QueryProcessor.executeInternal("SELECT * FROM system." + table))
                    stored.put(row.getInetAddress("peer"), row);
                assertEquals(table, Set.of(leaving.getAddress(), stopped.getAddress(), restarted.getAddress(), withoutRack.getAddress()), stored.keySet());
                assertEquals("6.0.0", stored.get(leaving.getAddress()).getString("release_version"));
                assertEquals(movedPeer.getHostId(), stored.get(restarted.getAddress()).getUUID("host_id"));
                assertEquals(movedPeer.getTokens().size(), stored.get(restarted.getAddress()).getSet("tokens", UTF8Type.instance).size());
            }

            // the commit log replayed by the next start holds the removal of a peer
            setLocalRelease("6.0.0.0");
            for (String table : new String[]{ "peers", "peers_v2" })
                QueryProcessor.executeInternal("DELETE FROM system." + table + " WHERE peer = ?", stopped.getAddress());
            Nodes.getInstance().reload();
            assertNull(Nodes.peers().get(stopped));
            assertNotNull(Nodes.peers().get(withoutRack));

            // peers that aren't written yet
            for (int i = 100; i < 200; i++)
                Nodes.peers().update(InetAddressAndPort.getByName("127.0.1." + i), peer -> peer.setHostId(UUID.randomUUID()));
            Nodes.getInstance().reload();
            for (int i = 100; i < 200; i++)
                assertNotNull(Nodes.peers().get(InetAddressAndPort.getByName("127.0.1." + i)));
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            setLocalRelease(release);
        }
    }

    private static void setLocalRelease(String release)
    {
        QueryProcessor.executeInternal("UPDATE system.local SET release_version = ? WHERE key = 'local'", release);
    }

    /** A node that starts from its stored peers relays them to DSE 5.1 nodes, which read the pre-4.0 states only. */
    @Test
    public void testStoredStatesHaveThoseOfDse51() throws Exception
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        InetAddressAndPort preferred = InetAddressAndPort.getByName("127.0.0.60");
        InetAddressAndPort nativeAddress = InetAddressAndPort.getByName("127.0.0.61:9042");
        Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
        Nodes.peers().update(leaving, peer -> peer.setHostId(UUID.randomUUID()).setTokens(Collections.singleton(token)).setDataCenter("dc1").setRack("rack1")
                                                  .setPreferredAddressAndPort(preferred).setNativeTransportAddressAndPort(nativeAddress), true);
        try
        {
            EndpointState state = GossipHelper.storedEpstate(1).get(leaving);
            assertNull(state.getApplicationState(ApplicationState.STATUS));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            state = GossipHelper.storedEpstate(1).get(leaving);
            assertEquals(state.getApplicationState(ApplicationState.STATUS_WITH_PORT).value, state.getApplicationState(ApplicationState.STATUS).value);
            assertEquals("127.0.0.60", state.getApplicationState(ApplicationState.INTERNAL_IP).value);
            assertEquals("127.0.0.61", state.getApplicationState(ApplicationState.RPC_ADDRESS).value);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private static void storeAsDse51(InetAddressAndPort peer, String rack)
    {
        QueryProcessor.executeInternal("INSERT INTO system.peers (peer, data_center, rack, host_id, release_version, rpc_address, tokens) VALUES (?, 'dc1', ?, ?, '3.11.3.5151', ?, ?)",
                                       peer.getAddress(), rack, UUID.randomUUID(), peer.getAddress(),
                                       Collections.singleton(DatabaseDescriptor.getPartitioner().getTokenFactory().toString(DatabaseDescriptor.getPartitioner().getRandomToken())));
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
