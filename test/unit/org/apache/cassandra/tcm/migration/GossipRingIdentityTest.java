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

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import com.google.common.collect.ImmutableSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.locator.InetAddressAndPort.getByName;
import static org.apache.cassandra.tcm.compatibility.GossipHelper.fromEndpointStates;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class GossipRingIdentityTest
{
    private static final VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
    private static final DistributedSchema SCHEMA = new DistributedSchema(Keyspaces.of(KeyspaceMetadata.create("ks", KeyspaceParams.simple(2))));
    private static InetAddressAndPort self;

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        self = FBUtilities.getBroadcastAddressAndPort();
    }

    @Test
    public void testReplacedNodeLeftOut() throws UnknownHostException
    {
        InetAddressAndPort old = getByName("127.0.0.2");
        InetAddressAndPort replacement = getByName("127.0.0.3");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, UUID.randomUUID(), t(100)));
        states.put(old, normal(1, UUID.randomUUID(), t(200), t(300)));
        states.put(replacement, normal(2, UUID.randomUUID(), t(200), t(300)));

        GossipRingIdentity identity = identity(states, Directory.EMPTY);
        assertEquals(Collections.singleton(old), identity.replaced);
        assertEquals(ImmutableSet.of(self, replacement), identity.endpoints.keySet());
        assertEquals(ImmutableSet.of(t(200), t(300)), ImmutableSet.copyOf(identity.tokens(replacement)));

        ClusterMetadata metadata = fromEndpointStates(states, Murmur3Partitioner.instance, SCHEMA);
        assertNull(metadata.directory.peerId(old));
        assertEquals(ImmutableSet.of(t(200), t(300)), ImmutableSet.copyOf(metadata.tokenMap.tokens(metadata.directory.peerId(replacement))));
        assertEquals(ImmutableSet.of(self, replacement), metadata.placements().get(SCHEMA.getKeyspaces().get("ks").get().params.replication)
                                                                 .reads.forToken(t(250)).get().endpoints());
    }

    @Test
    public void testPartlyTakenOverNodeKeepsItsOtherTokens() throws UnknownHostException
    {
        InetAddressAndPort first = getByName("127.0.0.2");
        InetAddressAndPort later = getByName("127.0.0.3");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, UUID.randomUUID(), t(100)));
        states.put(first, normal(1, UUID.randomUUID(), t(200), t(300)));
        states.put(later, normal(2, UUID.randomUUID(), t(300)));

        GossipRingIdentity identity = identity(states, Directory.EMPTY);
        assertTrue(identity.replaced.isEmpty());
        assertEquals(Collections.singletonList(t(200)), identity.tokens(first));
        assertEquals(Collections.singletonList(t(300)), identity.tokens(later));
    }

    @Test
    public void testLocalNodeNeverTakenOver() throws UnknownHostException
    {
        InetAddressAndPort peer = getByName("127.0.0.2");
        InetAddressAndPort duplicate = getByName("127.0.0.3");
        UUID hostId = UUID.randomUUID();
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, hostId, t(100)));
        states.put(peer, normal(5, UUID.randomUUID(), t(100)));
        states.put(duplicate, normal(5, hostId, t(300)));

        GossipRingIdentity identity = identity(states, Directory.EMPTY);
        assertEquals(Collections.singleton(duplicate), identity.duplicates);
        assertEquals(Collections.singleton(peer), identity.replaced);
        assertEquals(Collections.singleton(self), identity.endpoints.keySet());
        assertEquals(Collections.singletonList(t(100)), identity.tokens(self));
    }

    @Test
    public void testEqualGenerations() throws UnknownHostException
    {
        InetAddressAndPort old = getByName("127.0.0.2");
        InetAddressAndPort replacement = getByName("127.0.0.3");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, UUID.randomUUID(), t(100)));
        states.put(old, normal(1, UUID.randomUUID(), t(200)));
        states.put(replacement, normal(1, UUID.randomUUID(), t(200)));

        // a replacement takes over the node it was replacing, and keeps its tokens afterwards
        Directory replacing = directory(old, NodeState.JOINED, replacement, NodeState.BOOT_REPLACING);
        assertEquals(Collections.singleton(old), identity(states, replacing).replaced);
        Directory replaced = fromEndpointStates(states, Murmur3Partitioner.instance, SCHEMA, replacing).directory;
        assertNull(replaced.peerId(old));
        assertEquals(Collections.singleton(old), identity(states, replaced).replaced);

        // without a replacement, the node that had the token keeps it
        Directory joined = directory(old, NodeState.JOINED, replacement, NodeState.REGISTERED);
        assertEquals(Collections.singleton(replacement), identity(states, joined).replaced);
        assertEquals(Collections.singleton(replacement), identity(states, directory(old, NodeState.JOINED)).replaced);
        // and with no previous node, the lower address
        assertEquals(Collections.singleton(replacement), identity(states, Directory.EMPTY).replaced);
    }

    @Test
    public void testReplacementStartedEarlier() throws UnknownHostException
    {
        // the replaced node's generation is ahead of the replacement's, as with a clock ahead when it last started
        InetAddressAndPort old = getByName("127.0.0.2");
        InetAddressAndPort replacement = getByName("127.0.0.3");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, UUID.randomUUID(), t(100)));
        states.put(old, normal(500, UUID.randomUUID(), t(200)));
        states.put(replacement, normal(300, UUID.randomUUID(), t(200)));

        Directory replacing = directory(old, NodeState.JOINED, replacement, NodeState.BOOT_REPLACING);
        assertEquals(Collections.singleton(old), identity(states, replacing).replaced);
        assertEquals(Collections.singletonList(t(200)), identity(states, replacing).tokens(replacement));
        // a node that wasn't replacing doesn't take a token from a node that started later
        assertEquals(Collections.singleton(replacement), identity(states, directory(old, NodeState.JOINED, replacement, NodeState.REGISTERED)).replaced);
    }

    private static Directory directory(Object... endpointsAndStates)
    {
        Directory directory = new Directory();
        for (int i = 0; i < endpointsAndStates.length; i += 2)
            directory = directory.withNonUpgradedNode(new NodeAddresses((InetAddressAndPort) endpointsAndStates[i]),
                                                      new Location("dc1", "rack1"),
                                                      NodeVersion.CURRENT,
                                                      (NodeState) endpointsAndStates[i + 1],
                                                      UUID.randomUUID());
        return directory;
    }

    @Test
    public void testNodesByHostId() throws UnknownHostException
    {
        InetAddressAndPort peer = getByName("127.0.0.2");
        InetAddressAndPort left = getByName("127.0.0.3");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(self, normal(1, UUID.fromString("00000000-0000-0000-0000-000000000005"), t(100)));
        states.put(peer, normal(1, UUID.fromString("00000000-0000-0000-0000-000000000006"), t(200)));
        ClusterMetadata withoutLeft = fromEndpointStates(states, Murmur3Partitioner.instance, SCHEMA);

        // a node that left, with a host id that sorts first, shifts the node ids
        EndpointState leftState = normal(1, UUID.fromString("00000000-0000-0000-0000-000000000001"), t(300));
        leftState.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.left(Collections.singleton(t(300)), 0));
        states.put(left, leftState);
        ClusterMetadata withLeft = fromEndpointStates(states, Murmur3Partitioner.instance, SCHEMA);

        assertNotEquals(withoutLeft.directory.peerId(peer), withLeft.directory.peerId(peer));
        assertEquals(GossipRingIdentity.nodes(withoutLeft.directory, withoutLeft.tokenMap),
                     GossipRingIdentity.nodes(withLeft.directory, withLeft.tokenMap));

        // a node with another token is another node
        states.put(peer, normal(1, UUID.fromString("00000000-0000-0000-0000-000000000006"), t(250)));
        ClusterMetadata moved = fromEndpointStates(states, Murmur3Partitioner.instance, SCHEMA);
        assertNotEquals(GossipRingIdentity.nodes(withLeft.directory, withLeft.tokenMap),
                        GossipRingIdentity.nodes(moved.directory, moved.tokenMap));
    }

    private static GossipRingIdentity identity(Map<InetAddressAndPort, EndpointState> states, Directory previous)
    {
        return GossipRingIdentity.of(states, Murmur3Partitioner.instance, previous);
    }

    private static EndpointState normal(int generation, UUID hostId, Token... tokens)
    {
        Collection<Token> tokenList = Arrays.asList(tokens);
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.STATUS_WITH_PORT, vvf.normal(tokenList));
        states.put(ApplicationState.TOKENS, vvf.tokens(tokenList));
        states.put(ApplicationState.HOST_ID, vvf.hostId(hostId));
        states.put(ApplicationState.DC, vvf.datacenter("dc1"));
        states.put(ApplicationState.RACK, vvf.rack("rack1"));
        states.put(ApplicationState.RELEASE_VERSION, vvf.releaseVersion("5.0.10.0"));
        return new EndpointState(new HeartBeatState(generation, 1), states);
    }

    private static Token t(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
