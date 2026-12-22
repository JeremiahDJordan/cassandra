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

package org.apache.cassandra.tcm.compatibility;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.gms.ApplicationState.DC;
import static org.apache.cassandra.gms.ApplicationState.HOST_ID;
import static org.apache.cassandra.gms.ApplicationState.INTERNAL_ADDRESS_AND_PORT;
import static org.apache.cassandra.gms.ApplicationState.NATIVE_ADDRESS_AND_PORT;
import static org.apache.cassandra.gms.ApplicationState.NET_VERSION;
import static org.apache.cassandra.gms.ApplicationState.RACK;
import static org.apache.cassandra.gms.ApplicationState.RELEASE_VERSION;
import static org.apache.cassandra.gms.ApplicationState.STATUS_WITH_PORT;
import static org.apache.cassandra.gms.ApplicationState.TOKENS;
import static org.apache.cassandra.gms.VersionedValue.REMOVED_TOKEN;
import static org.apache.cassandra.gms.VersionedValue.REMOVING_TOKEN;
import static org.apache.cassandra.gms.VersionedValue.STATUS_BOOTSTRAPPING;
import static org.apache.cassandra.gms.VersionedValue.STATUS_BOOTSTRAPPING_REPLACE;
import static org.apache.cassandra.gms.VersionedValue.STATUS_LEAVING;
import static org.apache.cassandra.gms.VersionedValue.STATUS_MOVING;
import static org.apache.cassandra.locator.InetAddressAndPort.getByName;
import static org.apache.cassandra.tcm.compatibility.GossipHelper.fromEndpointStates;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class GossipHelperTest
{
    private static KeyspaceMetadata KSM, KSM_NTS;
    private static final VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        KSM = KeyspaceMetadata.create("ks", KeyspaceParams.simple(3));
        KSM_NTS = KeyspaceMetadata.create("ks_nts", KeyspaceParams.nts("dc1", 3, "dc2", 3));
    }
    @Test
    public void singleInstanceFromGossipTest() throws UnknownHostException
    {
        Keyspaces kss = Keyspaces.NONE.with(KSM);
        DistributedSchema schema = new DistributedSchema(kss);
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        InetAddressAndPort endpoint = getByName("127.0.0.2"); // 127.0.0.1 is localhost, avoid that
        InetAddressAndPort internal = getByName("127.0.0.3");
        InetAddressAndPort nativeAddress = getByName("127.0.0.4");
        UUID hostId = UUID.randomUUID();
        Token token = t(12345);
        epstates.put(endpoint, epstate(internal, nativeAddress, token, hostId, "dc1"));
        ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        NodeId nodeId = metadata.directory.peerId(endpoint);
        assertEquals(hostId, metadata.directory.hostId(nodeId));
        assertEquals(token, metadata.tokenMap.tokens(nodeId).iterator().next());
        assertEquals("dc1", metadata.directory.location(nodeId).datacenter);
        assertEquals("rack1", metadata.directory.location(nodeId).rack);
        assertEquals(Version.OLD, metadata.directory.versions.get(nodeId).serializationVersion());
        assertEquals(new CassandraVersion("3.0.24"), metadata.directory.versions.get(nodeId).cassandraVersion);
        assertEquals(internal, metadata.directory.addresses.get(nodeId).localAddress);
        assertEquals(nativeAddress, metadata.directory.addresses.get(nodeId).nativeAddress);

        DataPlacements dp = metadata.placements();
        assertEquals(1, dp.get(KSM.params.replication).reads.forToken(token).get().size());
        assertTrue(dp.get(KSM.params.replication).reads.forToken(token).get().contains(endpoint));
        assertEquals(1, dp.get(KSM.params.replication).writes.forToken(token).get().size());
        assertTrue(dp.get(KSM.params.replication).writes.forToken(token).get().contains(endpoint));
    }

    @Test
    public void nodesInADseModeAreNotUpgraded()
    {
        String[] netVersions = { "12", "1024", String.valueOf(MessagingService.current_version) };
        for (String netVersion : netVersions)
        {
            EndpointState state = new EndpointState(new HeartBeatState(1, 0));
            state.addApplicationState(NET_VERSION, VersionedValue.unsafeMakeVersionedValue(netVersion, 1));
            state.addApplicationState(ApplicationState.X_11_PADDING, vvf.dseState("5.1.51"));
            assertEquals(netVersion, Version.OLD, GossipHelper.getNodeVersion(NodeVersion.CURRENT.cassandraVersion, state).serializationVersion());
        }
        EndpointState upgrading = new EndpointState(new HeartBeatState(1, 0));
        upgrading.addApplicationState(NET_VERSION, vvf.networkVersion(MessagingService.current_version));
        assertEquals(NodeVersion.CURRENT, GossipHelper.getNodeVersion(NodeVersion.CURRENT.cassandraVersion, upgrading));
    }

    @Test
    public void transitionalStates() throws UnknownHostException
    {
        Keyspaces kss = Keyspaces.NONE.with(KSM);
        DistributedSchema schema = new DistributedSchema(kss);
        InetAddressAndPort endpoint = getByName("127.0.0.2");
        InetAddressAndPort normal = getByName("127.0.0.3");
        Object[][] expected = { { STATUS_BOOTSTRAPPING, NodeState.BOOTSTRAPPING, false },
                                { STATUS_BOOTSTRAPPING_REPLACE, NodeState.BOOT_REPLACING, false },
                                { STATUS_LEAVING, NodeState.LEAVING, true },
                                { REMOVING_TOKEN, NodeState.LEAVING, true },
                                { STATUS_MOVING, NodeState.MOVING, true },
                                { REMOVED_TOKEN, NodeState.LEFT, false } };
        for (Object[] row : expected)
        {
            Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
            epstates.put(normal, epstate(normal, normal, t(1000), UUID.randomUUID(), "dc1"));
            epstates.put(endpoint, withState((String) row[0]));
            ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
            NodeId nodeId = metadata.directory.peerId(endpoint);
            assertEquals(row[0].toString(), row[1], metadata.directory.peerState(nodeId));
            boolean owner = (Boolean) row[2];
            assertEquals(row[0].toString(), owner ? Collections.singletonList(t(0)) : Collections.emptyList(), metadata.tokenMap.tokens(nodeId));
            assertEquals(row[0].toString(), owner, metadata.directory.allDatacenterEndpoints().containsValue(endpoint));
            assertEquals(row[0].toString(), owner, metadata.placement(KSM.params.replication).reads.forToken(t(0)).get().contains(endpoint));
        }

        // a joiner before it announces its status
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        EndpointState complete = epstate(endpoint, endpoint, t(0), UUID.randomUUID(), "dc1");
        EndpointState registered = new EndpointState(complete.getHeartBeatState());
        for (Map.Entry<ApplicationState, VersionedValue> state : complete.states())
            if (state.getKey() != STATUS_WITH_PORT && state.getKey() != TOKENS)
                registered.addApplicationState(state.getKey(), state.getValue());
        epstates.put(endpoint, registered);
        ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        assertEquals(NodeState.REGISTERED, metadata.directory.peerState(metadata.directory.peerId(endpoint)));
    }

    @Test
    public void restartWithoutStatus() throws UnknownHostException
    {
        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE.with(KSM));
        InetAddressAndPort restarted = getByName("127.0.0.2");
        InetAddressAndPort normal = getByName("127.0.0.3");
        InetAddressAndPort joiner = getByName("127.0.0.4");
        UUID hostId = UUID.randomUUID();
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        epstates.put(normal, epstate(normal, normal, t(1000), UUID.randomUUID(), "dc1"));
        epstates.put(restarted, epstate(restarted, restarted, t(0), hostId, "dc1"));
        ClusterMetadata before = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);

        // a new generation of the node, and a joiner announcing tokens, before their statuses arrive
        epstates.put(restarted, withoutStatus(epstate(2, restarted, restarted, t(0), hostId, "dc1")));
        epstates.put(joiner, withoutStatus(epstate(joiner, joiner, t(500), UUID.randomUUID(), "dc1")));
        ClusterMetadata after = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, before.directory);
        assertEquals(NodeState.JOINED, after.directory.peerState(after.directory.peerId(restarted)));
        assertEquals(Collections.singletonList(t(0)), after.tokenMap.tokens(after.directory.peerId(restarted)));
        assertEquals(NodeState.REGISTERED, after.directory.peerState(after.directory.peerId(joiner)));
        assertTrue(after.tokenMap.tokens(after.directory.peerId(joiner)).isEmpty());
        assertTrue(after.placement(KSM.params.replication).reads.forToken(t(0)).get().contains(restarted));

        // without a previous directory, the stored peers with tokens are in the ring
        assertEquals(NodeState.REGISTERED, fromEndpointStates(epstates, Murmur3Partitioner.instance, schema).directory.peerState(restarted));
        Nodes.peers().update(restarted, peer -> peer.setHostId(hostId).setTokens(Collections.singleton(t(0))), true);
        try
        {
            ClusterMetadata started = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
            assertEquals(NodeState.JOINED, started.directory.peerState(restarted));
            assertEquals(NodeState.REGISTERED, started.directory.peerState(joiner));
        }
        finally
        {
            Nodes.peers().remove(restarted, true, true);
        }
    }

    @Test
    public void restartBeforeLocation() throws UnknownHostException
    {
        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE.with(KSM));
        InetAddressAndPort restarted = getByName("127.0.0.2");
        InetAddressAndPort normal = getByName("127.0.0.3");
        UUID hostId = new UUID(0, 1);
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        epstates.put(restarted, epstate(restarted, restarted, t(1000), hostId, "dc2"));
        epstates.put(normal, epstate(normal, normal, t(3000), new UUID(0, 3), "dc1"));
        ClusterMetadata before = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);

        // a new generation announces the host id and tokens before the datacenter and rack
        epstates.put(restarted, only(epstate(2, restarted, restarted, t(1000), hostId, "dc2"), HOST_ID, TOKENS));
        ClusterMetadata after = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, before.directory);
        NodeId restartedId = after.directory.peerId(restarted);
        assertEquals(NodeState.JOINED, after.directory.peerState(restartedId));
        assertEquals(before.directory.location(before.directory.peerId(restarted)), after.directory.location(restartedId));
        assertEquals(Collections.singletonList(t(1000)), after.tokenMap.tokens(restartedId));

        // without a previous directory, from the stored peers
        assertNull(fromEndpointStates(epstates, Murmur3Partitioner.instance, schema).directory.peerId(restarted));
        Nodes.peers().update(restarted, peer -> peer.setHostId(hostId).setTokens(Collections.singleton(t(1000))).setDataCenter("dc2").setRack("rack1"), true);
        try
        {
            ClusterMetadata started = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
            assertEquals(NodeState.JOINED, started.directory.peerState(restarted));
            assertEquals(before.directory.location(before.directory.peerId(restarted)), started.directory.location(started.directory.peerId(restarted)));
        }
        finally
        {
            Nodes.peers().remove(restarted, true, true);
        }
    }

    @Test
    public void hibernatingRestart() throws UnknownHostException
    {
        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE.with(KSM));
        InetAddressAndPort restarted = getByName("127.0.0.2");
        InetAddressAndPort normal = getByName("127.0.0.3");
        UUID hostId = new UUID(0, 1);
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        epstates.put(restarted, epstate(restarted, restarted, t(1000), hostId, "dc2"));
        epstates.put(normal, epstate(normal, normal, t(3000), new UUID(0, 3), "dc1"));
        ClusterMetadata before = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        epstates.get(restarted).addApplicationState(STATUS_WITH_PORT, vvf.left(Collections.singleton(t(1000)), 1));
        ClusterMetadata left = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        ClusterMetadata hibernated = null;

        // an old endpoint in gossip only
        epstates.put(restarted, hibernating(only(epstate(2, restarted, restarted, t(1000), hostId, "dc2"), HOST_ID, DC, RACK)));
        assertNull(fromEndpointStates(epstates, Murmur3Partitioner.instance, schema).directory.peerId(restarted));

        Nodes.peers().update(restarted, peer -> peer.setHostId(hostId).setTokens(Collections.singleton(t(1000))).setDataCenter("dc2").setRack("rack1"), true);
        try
        {
            // a node that left owns no tokens
            assertEquals(Collections.singletonList(t(3000)), fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, left).tokenMap.tokens());

            // a new generation hibernates without tokens, with and without its datacenter and rack, or with tokens only, as a
            // replacement at the same address
            for (ApplicationState[] announced : new ApplicationState[][]{ { HOST_ID, DC, RACK }, { HOST_ID }, { HOST_ID, TOKENS } })
            {
                epstates.put(restarted, hibernating(only(epstate(2, restarted, restarted, t(1000), hostId, "dc2"), announced)));
                hibernated = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, before);
                assertEquals(NodeState.JOINED, hibernated.directory.peerState(restarted));
                assertEquals(before.directory.location(before.directory.peerId(restarted)), hibernated.directory.location(hibernated.directory.peerId(restarted)));
                assertEquals(before.tokenMap, hibernated.tokenMap);
                assertEquals(before.placements(), hibernated.placements());

                // without a previous directory, from the stored peers
                ClusterMetadata started = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
                assertEquals(NodeState.JOINED, started.directory.peerState(restarted));
                assertEquals(Collections.singletonList(t(1000)), started.tokenMap.tokens(started.directory.peerId(restarted)));
            }

            // the tokens it announces once it is normal are its own
            epstates.put(restarted, epstate(2, restarted, restarted, t(2000), hostId, "dc2"));
            ClusterMetadata joined = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, hibernated);
            assertEquals(Collections.singletonList(t(2000)), joined.tokenMap.tokens(joined.directory.peerId(restarted)));

            // a stored peer without a rack still has its tokens
            Nodes.peers().update(restarted, peer -> peer.setRack(null), true);
            epstates.put(restarted, hibernating(only(epstate(2, restarted, restarted, t(1000), hostId, "dc2"), HOST_ID, DC, RACK)));
            ClusterMetadata withoutRack = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
            assertEquals(Collections.singletonList(t(1000)), withoutRack.tokenMap.tokens(withoutRack.directory.peerId(restarted)));

            // another node at the address doesn't get them
            epstates.put(restarted, hibernating(only(epstate(2, restarted, restarted, t(1000), new UUID(0, 2), "dc2"), HOST_ID, DC, RACK)));
            for (ClusterMetadata replaced : new ClusterMetadata[]{ fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, before),
                                                                   fromEndpointStates(epstates, Murmur3Partitioner.instance, schema) })
                assertTrue(replaced.tokenMap.tokens(replaced.directory.peerId(restarted)).isEmpty());
        }
        finally
        {
            Nodes.peers().remove(restarted, true, true);
        }
    }

    private static EndpointState hibernating(EndpointState epstate)
    {
        // DSE announces the status without port only
        epstate.addApplicationState(ApplicationState.STATUS, vvf.hibernate(true));
        return epstate;
    }

    @Test
    public void newHostAtStoredAddress() throws UnknownHostException
    {
        // the peers row of a node that had the address before, which left unseen
        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE.with(KSM));
        InetAddressAndPort reused = getByName("127.0.0.21");
        InetAddressAndPort normal = getByName("127.0.0.22");
        Nodes.peers().update(reused, peer -> peer.setHostId(new UUID(0, 1)).setTokens(Collections.singleton(t(100))).setDataCenter("dc1").setRack("rack1"), true);
        try
        {
            // a new node there announces its host id, datacenter and rack before its tokens and status
            EndpointState joining = new EndpointState(new HeartBeatState(2, 0));
            joining.addApplicationState(HOST_ID, vvf.hostId(new UUID(0, 11)));
            joining.addApplicationState(DC, vvf.datacenter("dc2"));
            joining.addApplicationState(RACK, vvf.rack("rack2"));
            joining.addApplicationState(RELEASE_VERSION, vvf.releaseVersion("5.0.10.1"));
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(Collections.singletonMap(reused, joining)));
            assertTrue(Nodes.peers().get(reused).getTokens().isEmpty());

            Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
            epstates.put(reused, joining);
            epstates.put(normal, epstate(normal, normal, t(200), new UUID(0, 2), "dc1"));
            ClusterMetadata started = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
            assertEquals(NodeState.REGISTERED, started.directory.peerState(reused));
            assertTrue(started.tokenMap.tokens(started.directory.peerId(reused)).isEmpty());
        }
        finally
        {
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(reused));
            Nodes.peers().remove(reused, true, true);
        }
    }

    @Test
    public void movingRestartBeforeStatus() throws UnknownHostException
    {
        KeyspaceMetadata ksm = KeyspaceMetadata.create("ks_one", KeyspaceParams.simple(1));
        DistributedSchema schema = new DistributedSchema(Keyspaces.NONE.with(ksm));
        InetAddressAndPort restarted = getByName("127.0.0.2");
        InetAddressAndPort mover = getByName("127.0.0.3");
        InetAddressAndPort normal = getByName("127.0.0.4");
        UUID hostId = new UUID(0, 1);
        UUID moverHostId = new UUID(0, 2);
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        epstates.put(restarted, epstate(restarted, restarted, t(1000), hostId, "dc1"));
        EndpointState moving = epstate(mover, mover, t(2000), moverHostId, "dc1");
        moving.addApplicationState(STATUS_WITH_PORT, vvf.moving(t(2500)));
        epstates.put(mover, moving);
        epstates.put(normal, epstate(normal, normal, t(3000), new UUID(0, 3), "dc1"));
        ClusterMetadata before = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);

        // new generations without a status: a moving node keeps its move, a node without tokens yet its tokens
        epstates.put(restarted, only(epstate(2, restarted, restarted, t(1000), hostId, "dc1"), HOST_ID));
        epstates.put(mover, only(epstate(2, mover, mover, t(2000), moverHostId, "dc1"), HOST_ID, TOKENS));
        ClusterMetadata after = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, before);
        assertEquals(NodeState.MOVING, after.directory.peerState(after.directory.peerId(mover)));
        assertEquals(t(2500), after.gossipModeRing().changes.movingTo(after.directory.peerId(mover)));
        assertEquals(before.tokenMap, after.tokenMap);
        assertEquals(before.placements(), after.placements());
    }

    private static EndpointState only(EndpointState complete, ApplicationState... kept)
    {
        EndpointState epstate = new EndpointState(complete.getHeartBeatState());
        for (ApplicationState state : kept)
            epstate.addApplicationState(state, complete.getApplicationState(state));
        return epstate;
    }

    private static EndpointState withoutStatus(EndpointState complete)
    {
        EndpointState epstate = new EndpointState(complete.getHeartBeatState());
        for (Map.Entry<ApplicationState, VersionedValue> state : complete.states())
            if (state.getKey() != STATUS_WITH_PORT)
                epstate.addApplicationState(state.getKey(), state.getValue());
        return epstate;
    }

    @Test
    public void testPlacements() throws UnknownHostException
    {
        int nodes = 10;
        Keyspaces kss = Keyspaces.NONE.with(KSM_NTS);
        DistributedSchema schema = new DistributedSchema(kss);

        Map<Integer, Token> endpoints = new HashMap<>();
        for (int i = 1; i < nodes; i++)
        {
            long t = i * 1000L;
            endpoints.put(i, t(t));
            endpoints.put(++i, t(t + 1));
        }
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        for (Map.Entry<Integer, Token> entry : endpoints.entrySet())
        {
            UUID hostId = UUID.randomUUID();
            int num = entry.getKey();
            InetAddressAndPort endpoint = getByName("127.0.0."+num);
            epstates.put(endpoint, epstate(endpoint, endpoint, entry.getValue(), hostId, num % 2 == 1 ? "dc1" : "dc2"));
        }
        ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        verifyPlacements(endpoints, metadata);
    }

    @Test
    public void testPlacementsAfterPrevious() throws UnknownHostException
    {
        DistributedSchema schema = new DistributedSchema(Keyspaces.of(KSM, KSM_NTS));
        ClusterMetadata previous = fromEndpointStates(ringStates(), Murmur3Partitioner.instance, schema);
        assertPlacementsAfter(previous, ringStates(), schema);

        // a joining node whose host id sorts first, so the other nodes get other node ids
        Map<InetAddressAndPort, EndpointState> epstates = ringStates();
        InetAddressAndPort joining = getByName("127.0.0.20");
        EndpointState joiningState = epstate(joining, joining, t(1500), new UUID(0, 1), "dc1");
        joiningState.addApplicationState(STATUS_WITH_PORT, vvf.bootstrapping(Collections.singleton(t(1500))));
        epstates.put(joining, joiningState);
        assertPlacementsAfter(previous, epstates, schema);

        epstates = ringStates();
        epstates.get(getByName("127.0.0.2")).addApplicationState(RACK, vvf.rack("rack2"));
        assertPlacementsAfter(previous, epstates, schema);

        epstates = ringStates();
        epstates.get(getByName("127.0.0.3")).addApplicationState(STATUS_WITH_PORT, vvf.normal(Collections.singleton(t(2500))));
        epstates.get(getByName("127.0.0.3")).addApplicationState(TOKENS, vvf.tokens(Collections.singleton(t(2500))));
        assertPlacementsAfter(previous, epstates, schema);

        epstates = ringStates();
        epstates.remove(getByName("127.0.0.9"));
        assertPlacementsAfter(previous, epstates, schema);

        assertPlacementsAfter(previous, ringStates(), new DistributedSchema(Keyspaces.of(KSM.withSwapped(KeyspaceParams.simple(2)), KSM_NTS)));
    }

    private static Map<InetAddressAndPort, EndpointState> ringStates() throws UnknownHostException
    {
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        for (int i = 1; i <= 8; i++)
        {
            InetAddressAndPort endpoint = getByName("127.0.0." + (i + 1));
            epstates.put(endpoint, epstate(endpoint, endpoint, t(i * 1000L), new UUID(0, i * 2), i % 2 == 1 ? "dc1" : "dc2"));
        }
        return epstates;
    }

    private static void assertPlacementsAfter(ClusterMetadata previous, Map<InetAddressAndPort, EndpointState> epstates, DistributedSchema schema)
    {
        ClusterMetadata expected = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        ClusterMetadata derived = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema, previous);
        assertEquals(expected.tokenMap, derived.tokenMap);
        assertEquals(expected.placements(), derived.placements());
    }

    @Test
    public void versionFromMessagingVersionTest() throws UnknownHostException
    {
        Object[][] expected = { { "5.0.4", MessagingService.VERSION_50, Version.OLD },
                                { "6.0.0", MessagingService.VERSION_60, Version.V10 },
                                { "5.0.10.1", MessagingService.VERSION_DS_22, Version.OLD },
                                { "6.0.0.0", MessagingService.VERSION_DS_22, Version.OLD },
                                { "6.0.0.0", MessagingService.VERSION_DS_30, NodeVersion.CURRENT_METADATA_VERSION },
                                { "5.0.10.1", MessagingService.VERSION_DS_30, NodeVersion.CURRENT_METADATA_VERSION } };
        for (Object[] row : expected)
        {
            InetAddressAndPort endpoint = getByName("127.0.0.2");
            EndpointState epstate = epstate(endpoint, endpoint, t(0), UUID.randomUUID(), "dc1");
            epstate.addApplicationState(RELEASE_VERSION, vvf.releaseVersion((String) row[0]));
            epstate.addApplicationState(NET_VERSION, vvf.networkVersion((Integer) row[1]));

            NodeVersion version = GossipHelper.getNodeVersion(epstate.getReleaseVersion(), epstate);
            assertEquals(new CassandraVersion((String) row[0]), version.cassandraVersion);
            assertEquals(Arrays.toString(row), row[2], version.serializationVersion());

            ClusterMetadata metadata = fromEndpointStates(Collections.singletonMap(endpoint, epstate),
                                                          Murmur3Partitioner.instance,
                                                          new DistributedSchema(Keyspaces.NONE.with(KSM)));
            assertEquals(version, metadata.directory.versions.get(metadata.directory.peerId(endpoint)));
            // nodes that don't read the metadata log, such as 5.0 nodes, leave the common version at the current one
            assertEquals(Arrays.toString(row), row[2] == Version.OLD ? NodeVersion.CURRENT_METADATA_VERSION : row[2], metadata.directory.commonSerializationVersion);
        }

        // without a messaging version, a node isn't upgraded whatever its release version
        EndpointState epstate = epstate(getByName("127.0.0.2"), getByName("127.0.0.2"), t(0), UUID.randomUUID(), "dc1");
        epstate.addApplicationState(RELEASE_VERSION, vvf.releaseVersion("6.0.0"));
        assertEquals(Version.OLD, GossipHelper.getNodeVersion(epstate.getReleaseVersion(), epstate).serializationVersion());

        // without a release version, the messaging version decides
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_22));
        epstate = new EndpointState(new HeartBeatState(1, 1), states);
        assertEquals(Version.OLD, GossipHelper.getNodeVersion(epstate.getReleaseVersion(), epstate).serializationVersion());
        epstate.addApplicationState(NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_30));
        assertEquals(NodeVersion.CURRENT, GossipHelper.getNodeVersion(epstate.getReleaseVersion(), epstate));
    }

    @Test
    public void clusterVersionsTest() throws UnknownHostException
    {
        Object[][] versions = { { "6.0.0.0", MessagingService.VERSION_DS_30 },
                                { "5.0.10.1", MessagingService.VERSION_DS_22 },
                                { "6.0.0", MessagingService.VERSION_60 } };
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        for (int i = 0; i < versions.length; i++)
        {
            InetAddressAndPort endpoint = getByName("127.0.0." + (i + 2));
            EndpointState epstate = epstate(endpoint, endpoint, t(i * 1000L), UUID.randomUUID(), "dc1");
            epstate.addApplicationState(RELEASE_VERSION, vvf.releaseVersion((String) versions[i][0]));
            epstate.addApplicationState(NET_VERSION, vvf.networkVersion((Integer) versions[i][1]));
            epstates.put(endpoint, epstate);
        }
        Directory directory = fromEndpointStates(epstates, Murmur3Partitioner.instance, new DistributedSchema(Keyspaces.NONE.with(KSM))).directory;

        Directory expected = new Directory();
        for (NodeId id : directory.peerIds())
            expected = expected.withNonUpgradedNode(directory.getNodeAddresses(id), directory.location(id), directory.version(id), directory.peerState(id), directory.hostId(id));
        assertEquals(new CassandraVersion("5.0.10.1"), directory.clusterMinVersion.cassandraVersion);
        assertEquals(expected.clusterMinVersion, directory.clusterMinVersion);
        assertEquals(expected.clusterMaxVersion, directory.clusterMaxVersion);
        assertEquals(expected.commonSerializationVersion, directory.commonSerializationVersion);
    }

    @Test
    public void duplicateHostIdTest() throws UnknownHostException
    {
        int nodes = 10;
        Keyspaces kss = Keyspaces.NONE.with(KSM_NTS);
        DistributedSchema schema = new DistributedSchema(kss);

        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        UUID toDupe = UUID.randomUUID();
        for (int i = 1; i < nodes; i++)
        {
            long t = i * 1000L;
            InetAddressAndPort endpoint = getByName("127.0.0."+i);
            Token token = t(t);
            UUID hostId = i == 1 ? toDupe : UUID.randomUUID();
            EndpointState endpointState = epstate(100, endpoint, endpoint, token, hostId, i % 2 == 1 ? "dc1" : "dc2");
            epstates.put(endpoint, endpointState);
        }

        InetAddressAndPort oldDuplicate = getByName("127.0.0." + nodes);
        epstates.put(oldDuplicate, epstate(50, oldDuplicate, oldDuplicate, t(nodes), toDupe, "dc2"));

        ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, schema);
        assertEquals(epstates.size() - 1, metadata.directory.addresses.size());
        assertNull(metadata.directory.peerId(oldDuplicate));
    }

    @Test
    public void endpointsWithoutNodeStatesSkipped() throws UnknownHostException
    {
        // states of nodes that haven't announced their host id, datacenter or rack yet
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();
        InetAddressAndPort member = getByName("127.0.0.2");
        epstates.put(member, epstate(member, member, t(1), UUID.randomUUID(), "dc1"));
        int i = 3;
        for (ApplicationState missing : new ApplicationState[]{ ApplicationState.HOST_ID, ApplicationState.DC, ApplicationState.RACK })
        {
            InetAddressAndPort endpoint = getByName("127.0.0." + i);
            EndpointState complete = epstate(endpoint, endpoint, t(100 * i++), UUID.randomUUID(), "dc1");
            EndpointState incomplete = new EndpointState(complete.getHeartBeatState());
            for (Map.Entry<ApplicationState, VersionedValue> state : complete.states())
                if (state.getKey() != missing)
                    incomplete.addApplicationState(state.getKey(), state.getValue());
            epstates.put(endpoint, incomplete);
        }

        ClusterMetadata metadata = fromEndpointStates(epstates, Murmur3Partitioner.instance, new DistributedSchema(Keyspaces.NONE.with(KSM)));
        assertEquals(Collections.singleton(member), metadata.directory.allAddresses());
    }

    private static void verifyPlacements(Map<Integer, Token> endpoints, ClusterMetadata metadata) throws UnknownHostException
    {
        // quick check to make sure cm.placements is populated
        for (Map.Entry<Integer, Token> entry : endpoints.entrySet())
        {
            int num = entry.getKey();
            InetAddressAndPort endpoint = getByName("127.0.0."+num);
            NodeId nodeId = metadata.directory.peerId(endpoint);
            assertEquals(entry.getValue(), metadata.tokenMap.tokens(nodeId).iterator().next());
        }

        ReplicaGroups reads = metadata.placement(KSM_NTS.params.replication).reads;
        ReplicaGroups writes = metadata.placement(KSM_NTS.params.replication).writes;
        assertEquals(reads, writes);
        // tokens are
        // dc1: 1: 1000, 3: 3000, 5: 5000, 6: 7000, 7: 9000
        // dc2: 2: 1001, 4: 3001, 6: 5001, 8: 7001, 10:9001

        // token 0 and 10000 should exist on nodes 1, 2, 3, 4, 5, 6
        for (Token t : new Token[] { t(0), t(10000) })
            verify(reads.forToken(t).get(), 1, 2, 3, 4, 5, 6);

        // token 6000 should be on nodes 7, 8, 9, 10, 1, 2;
        verify(reads.forToken(t(6000)).get(), 7, 8, 9, 10, 1, 2);
        // token 7000 should be on nodes 7, 8, 9, 10, 1, 2;
        verify(reads.forToken(t(7000)).get(), 7, 8, 9, 10, 1, 2);
        // token 5001 should be on nodes 6, 7, 8, 9, 10, 1
        verify(reads.forToken(t(5001)).get(), 6, 7, 8, 9, 10, 1);
    }

    private static void verify(EndpointsForToken eps, int ... endpoints) throws UnknownHostException
    {
        assertEquals(endpoints.length, eps.size());
        for (int i : endpoints)
        {
            InetAddressAndPort ep = getByName("127.0.0." + i);
            assertTrue("endpoint "+ep+" should be in " + eps, eps.contains(ep));
        }
    }
    private static EndpointState epstate(InetAddressAndPort internalAddress, InetAddressAndPort nativeAddress, Token token, UUID hostId, String dc)
    {
        return epstate(1, internalAddress, nativeAddress, token, hostId, dc);
    }
    private static EndpointState epstate(int generation, InetAddressAndPort internalAddress, InetAddressAndPort nativeAddress, Token token, UUID hostId, String dc)
    {
        Map<ApplicationState, VersionedValue> versionedValues = new EnumMap<>(ApplicationState.class);
        versionedValues.put(STATUS_WITH_PORT, vvf.normal(Collections.singleton(token)));
        versionedValues.put(TOKENS, vvf.tokens(Collections.singleton(token)));
        versionedValues.put(HOST_ID, vvf.hostId(hostId));
        versionedValues.put(DC, vvf.datacenter(dc));
        versionedValues.put(RACK, vvf.datacenter("rack1"));
        versionedValues.put(RELEASE_VERSION, vvf.releaseVersion("3.0.24"));
        versionedValues.put(NATIVE_ADDRESS_AND_PORT, vvf.nativeaddressAndPort(nativeAddress));
        versionedValues.put(INTERNAL_ADDRESS_AND_PORT, vvf.internalAddressAndPort(internalAddress));
        return new EndpointState(new HeartBeatState(generation, 1), versionedValues);
    }

    private EndpointState withState(String status) throws UnknownHostException
    {
        EndpointState epstate = epstate(getByName("127.0.0.2"), getByName("127.0.0.2"), t(0), UUID.randomUUID(), "dc1");
        switch (status)
        {
            case STATUS_BOOTSTRAPPING:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.bootstrapping(Collections.singleton(t(0))));
                break;
            case STATUS_LEAVING:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.leaving(Collections.singleton(t(0))));
                break;
            case STATUS_MOVING:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.moving(t(0)));
                break;
            case STATUS_BOOTSTRAPPING_REPLACE:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.bootReplacing(InetAddress.getByName("127.0.0.3")));
                break;
            case REMOVING_TOKEN:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.removingNonlocal(UUID.randomUUID()));
                break;
            case REMOVED_TOKEN:
                epstate.addApplicationState(STATUS_WITH_PORT, vvf.removedNonlocal(UUID.randomUUID(), 0));
                break;
            default:
                throw new IllegalArgumentException("bad status: "+status);
        }
        return epstate;
    }

    private static Token t(long l)
    {
        return new Murmur3Partitioner.LongToken(l);
    }
}
