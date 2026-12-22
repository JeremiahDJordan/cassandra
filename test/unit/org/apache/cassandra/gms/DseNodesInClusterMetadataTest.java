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

package org.apache.cassandra.gms;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import com.fasterxml.jackson.databind.JsonNode;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.GossipState;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.CC4NodesFileReader;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The nodes of a DSE 6.8.66 cluster in the cluster metadata a node in the DSE 6 mode derives from their gossip states,
 * got by its shadow round or by gossip. The states are those {@code gossipinfo} printed on the first of the three nodes,
 * with the tokens it hides from the {@code nodes/local} and {@code nodes/peers} of that node.
 */
public class DseNodesInClusterMetadataTest
{
    /** DSE's ordinals of the states that this software has at another ordinal or under another name. */
    private static final Map<String, Integer> DSE_ORDINALS = new HashMap<>();
    static
    {
        DSE_ORDINALS.put("NATIVE_TRANSPORT_ADDRESS", 8);
        DSE_ORDINALS.put("DSE_GOSSIP_STATE", 9);
        DSE_ORDINALS.put("NATIVE_TRANSPORT_READY", 14);
        DSE_ORDINALS.put("NATIVE_TRANSPORT_PORT", 15);
        DSE_ORDINALS.put("NATIVE_TRANSPORT_PORT_SSL", 16);
        DSE_ORDINALS.put("STORAGE_PORT", 17);
        DSE_ORDINALS.put("STORAGE_PORT_SSL", 18);
        DSE_ORDINALS.put("JMX_PORT", 19);
        DSE_ORDINALS.put("SCHEMA_COMPATIBILITY_VERSION", 20);
    }
    private static final KeyspaceMetadata KEYSPACE = KeyspaceMetadata.create("ks", KeyspaceParams.simple(1));
    private static final VersionedValue.VersionedValueFactory FACTORY =
        new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);

    private static final Path GOSSIP_INFO = DseFixtures.ROOT.resolve("gossip/dse-6.8.66/gossipinfo.txt");
    private static final Path NODES = DseFixtures.ROOT.resolve("nodes/dse-6.8.66");

    private static final List<InetAddressAndPort> nodes = new ArrayList<>();

    private final Map<UUID, List<Token>> tokens = new HashMap<>();
    private StorageCompatibilityMode modeBefore;
    private int nativePortBefore;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        for (int node = 1; node <= 3; node++)
            nodes.add(InetAddressAndPort.getByName("127.0.0." + node + ":7000"));
    }

    @Before
    public void setUp() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // another one than DSE's, 9042
        nativePortBefore = DatabaseDescriptor.getNativeTransportPort();
        DatabaseDescriptor.setNativeTransportPort(9043);
        readTokens(readNodesFile(NODES.resolve("local")));
        for (JsonNode peer : readNodesFile(NODES.resolve("peers")))
            readTokens(peer);
        MessagingService.instance().outboundSink.add((message, to, type) -> false);
    }

    @After
    public void tearDown()
    {
        if (modeBefore != null)
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            DatabaseDescriptor.setNativeTransportPort(nativePortBefore);
        }
        MessagingService.instance().outboundSink.clear();
        Gossiper.runInGossipStageBlocking(() -> nodes.forEach(Gossiper.instance::unsafeAnnulEndpoint));
    }

    @Test
    public void testNodesOfTheShadowRound() throws Exception
    {
        Map<InetAddressAndPort, EndpointState> states = received();
        Message<GossipDigestAck> ack = Message.builder(Verb.GOSSIP_DIGEST_ACK, new GossipDigestAck(Collections.emptyList(), states))
                                              .from(nodes.get(0))
                                              .build();
        NewGossiper.ShadowRound round = NewGossiper.instance.doShadowRound(Collections.singleton(nodes.get(0)), answers -> {
            if (answers.answered.isEmpty())
                GossipDigestAckVerbHandler.instance.doVerb(ack);
            return !answers.answered.isEmpty();
        });
        assertDseNodes(round.states);
    }

    @Test
    public void testNodesOfGossip() throws Exception
    {
        Map<InetAddressAndPort, EndpointState> states = received();
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(states));
        assertDseNodes(gossiped());
    }

    /** DSE announces a restart with STATUS hibernate and no TOKENS until the node has joined: it stays in the ring, down. */
    @Test
    public void testRestartingNode() throws Exception
    {
        Map<InetAddressAndPort, EndpointState> states = received();
        InetAddressAndPort restarting = nodes.get(1);
        byte[] restart;
        try
        {
            // the states are written outside the DSE modes
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            restart = dseState(restarting, 1, state -> state.name.equals("TOKENS") ? null : state.name.equals("STATUS") ? "hibernate,true" : state.value);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        }
        DistributedSchema schema = new DistributedSchema(Keyspaces.of(KEYSPACE));
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(states));
        ClusterMetadata before = GossipHelper.fromEndpointStates(gossiped(), Murmur3Partitioner.instance, schema);
        EndpointState next = read(restart);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(Collections.singletonMap(restarting, next)));
        assertThat(Gossiper.instance.getEndpointStateForEndpoint(restarting).getApplicationState(ApplicationState.TOKENS)).isNull();
        assertThat(Gossiper.instance.isAlive(restarting)).isFalse();
        assertDseNodes(GossipHelper.fromEndpointStates(gossiped(), Murmur3Partitioner.instance, schema, before));
    }

    private static Map<InetAddressAndPort, EndpointState> gossiped()
    {
        Map<InetAddressAndPort, EndpointState> applied = new HashMap<>();
        for (InetAddressAndPort node : nodes)
            applied.put(node, Gossiper.instance.getEndpointStateForEndpoint(node));
        return applied;
    }

    private void assertDseNodes(Map<InetAddressAndPort, EndpointState> states) throws Exception
    {
        DistributedSchema schema = new DistributedSchema(Keyspaces.of(KEYSPACE));
        assertDseNodes(GossipHelper.fromEndpointStates(states, Murmur3Partitioner.instance, schema));
    }

    private void assertDseNodes(ClusterMetadata metadata) throws Exception
    {
        for (InetAddressAndPort endpoint : nodes)
        {
            NodeId id = metadata.directory.peerId(endpoint);
            assertThat(id).as("node id of " + endpoint).isNotNull();
            assertThat(metadata.directory.peerState(id)).isEqualTo(NodeState.JOINED);
            assertThat(metadata.directory.hostId(id)).isEqualTo(hostId(endpoint));
            assertThat(metadata.directory.location(id).datacenter).isEqualTo("Cassandra");
            assertThat(metadata.directory.location(id).rack).isEqualTo("rack1");
            assertThat(metadata.directory.version(id).cassandraVersion).isEqualTo(new CassandraVersion("4.0.0.6866"));
            assertThat(metadata.directory.version(id).serializationVersion()).isEqualTo(Version.OLD);
            // DSE gossips its storage port, but its local address only when that isn't the broadcast address
            assertThat(metadata.directory.getNodeAddresses(id).localAddress).isEqualTo(endpoint.withPort(DatabaseDescriptor.getStoragePort()));
            assertThat(metadata.directory.getNodeAddresses(id).nativeAddress).isEqualTo(endpoint.withPort(9042));
            assertThat(metadata.tokenMap.tokens(id)).containsExactlyInAnyOrderElementsOf(tokens.get(hostId(endpoint)));
            for (Token token : tokens.get(hostId(endpoint)))
                assertThat(metadata.placement(KEYSPACE.params.replication).reads.forToken(token).get().endpoints()).containsExactly(endpoint);
        }
        assertThat(metadata.tokenMap.tokens()).hasSize(48);
    }

    /** The states of the nodes as read from a DSE node's message, in the DSE 6 mode, in which the test goes on. */
    private Map<InetAddressAndPort, EndpointState> received() throws Exception
    {
        Map<InetAddressAndPort, byte[]> sent = new HashMap<>();
        for (InetAddressAndPort node : nodes)
            sent.put(node, dseState(node, 0, state -> state.value));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, byte[]> state : sent.entrySet())
            states.put(state.getKey(), read(state.getValue()));
        return states;
    }

    private static EndpointState read(byte[] sent) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(sent))
        {
            return EndpointState.serializer.deserialize(in, DseCompat.DSE_DIALECT);
        }
    }

    private static List<GossipState> captured(InetAddressAndPort node) throws IOException
    {
        return DseFixtures.dse51().gossipStates(GOSSIP_INFO, '/' + node.getHostAddress(false));
    }

    /**
     * The captured states of the node with the given values, those with none left out, and its tokens, at DSE's ordinals:
     * written outside the DSE modes.
     */
    private byte[] dseState(InetAddressAndPort node, int restarts, Function<GossipState, String> values) throws IOException
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (GossipState state : captured(node))
        {
            Integer dseOrdinal = DSE_ORDINALS.get(state.name);
            ApplicationState key = dseOrdinal == null ? ApplicationState.valueOf(state.name) : ApplicationState.values()[dseOrdinal];
            String value = values.apply(state);
            if (value == null)
                continue;
            if (key == ApplicationState.TOKENS)
                value = FACTORY.tokens(tokens.get(hostId(node))).value;
            states.put(key, VersionedValue.unsafeMakeVersionedValue(value, state.version));
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            EndpointState.serializer.serialize(new EndpointState(new HeartBeatState(1797931046 + restarts, 242), states), out, DseCompat.DSE_DIALECT);
            return out.toByteArray();
        }
    }

    private static JsonNode readNodesFile(Path file) throws IOException
    {
        return CC4NodesFileReader.createCC4ObjectMapper().readTree(Files.readAllBytes(file));
    }

    private void readTokens(JsonNode node) throws IOException
    {
        List<Token> ofNode = new ArrayList<>();
        for (JsonNode token : node.get("tokens"))
            ofNode.add(Murmur3Partitioner.instance.getTokenFactory().fromByteArray(ByteBuffer.wrap(token.binaryValue())));
        JsonNode bits = node.get("host_id");
        tokens.put(new UUID(bits.get(0).longValue(), bits.get(1).longValue()), ofNode);
    }

    private static UUID hostId(InetAddressAndPort node) throws IOException
    {
        for (GossipState state : captured(node))
            if (state.name.equals("HOST_ID"))
                return UUID.fromString(state.value);
        throw new AssertionError("No host id of " + node);
    }
}
