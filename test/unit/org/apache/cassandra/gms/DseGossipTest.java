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
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;

import com.google.common.collect.ImmutableMap;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Endpoint states exchanged with DSE 6 nodes at messaging version 11, by DSE 6's application state ordinals. The
 * values of a DSE node are those of the {@code nodetool gossipinfo} of a DSE 6.9.26 node.
 */
public class DseGossipTest
{
    private static final String DSE_GOSSIP_STATE = "{\"graph\":false,\"active\":\"true\",\"cluster_name\":\"Test Cluster\",\"dse_version\":\"6.9.26\"," +
                                                   "\"partitioner_name\":\"org.apache.cassandra.dht.Murmur3Partitioner\",\"workloads\":\"Cassandra\"," +
                                                   "\"workload\":\"Cassandra\",\"server_id\":\"28-A4-4A-CB-3D-F1\",\"health\":0.6}";

    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    /** The endpoint state of a DSE 6.9.26 node, by DSE ordinal, plus DSE's last padding state. */
    private static Map<Integer, VersionedValue> dseNode()
    {
        Map<Integer, VersionedValue> states = new HashMap<>();
        states.put(0, value("NORMAL,-660323125693613959", 23));
        states.put(1, value("272483.0", 797));
        states.put(2, value("1a50fe72-f814-3069-b1f3-46399971119e", 669));
        states.put(3, value("Cassandra", 14));
        states.put(4, value("rack1", 17));
        states.put(5, value("4.0.0.6926", 4));
        states.put(8, value("127.0.0.1", 3));
        states.put(9, value(DSE_GOSSIP_STATE, 808));
        states.put(11, value("1536", 1));
        states.put(12, value("55771b40-b5c1-4123-94e5-8af8ce644811", 2));
        states.put(13, value("token", 22));
        states.put(14, value("true", 41));
        states.put(15, value("9042", 7));
        states.put(16, value("9042", 8));
        states.put(17, value("7000", 9));
        states.put(18, value("7001", 10));
        states.put(19, value("7199", 11));
        states.put(20, value("2", 5));
        states.put(31, value("x10", 13));
        return states;
    }

    @Test
    public void testDseNodeStates() throws IOException
    {
        EndpointState state = deserialize(dseNode());
        assertThat(state.getApplicationState(ApplicationState.STATUS).value).isEqualTo("NORMAL,-660323125693613959");
        assertThat(state.getStatus()).isEqualTo(VersionedValue.STATUS_NORMAL);
        assertThat(state.getApplicationState(ApplicationState.NET_VERSION).value).isEqualTo("1536");
        assertThat(state.getApplicationState(ApplicationState.RPC_READY).value).isEqualTo("true");
        assertThat(state.getApplicationState(ApplicationState.RPC_ADDRESS).value).isEqualTo("127.0.0.1");
        VersionedValue nativeAddress = state.getApplicationState(ApplicationState.NATIVE_ADDRESS_AND_PORT);
        assertThat(nativeAddress.value).isEqualTo("127.0.0.1:9042");
        assertThat(nativeAddress.version).isEqualTo(7);
        assertThat(state.getApplicationState(ApplicationState.INTERNAL_ADDRESS_AND_PORT)).isNull();
        assertThat(state.getApplicationState(ApplicationState.STATUS_WITH_PORT).value).isEqualTo("NORMAL,-660323125693613959");
        assertThat(state.getApplicationState(ApplicationState.SSTABLE_VERSIONS)).isNull();
        assertThat(state.getApplicationState(ApplicationState.INDEX_STATUS)).isNull();
        assertThat(state.getApplicationState(ApplicationState.X10)).isNull();
        // kept to relay to other DSE nodes
        assertThat(state.getApplicationState(ApplicationState.X_11_PADDING).value).isEqualTo(DSE_GOSSIP_STATE);
        assertThat(state.getApplicationState(ApplicationState.X3).value).isEqualTo("7000");
        assertThat(state.getApplicationState(ApplicationState.X6).value).isEqualTo("2");
    }

    @Test
    public void testRelayDseNodeStates() throws IOException
    {
        Map<Integer, VersionedValue> expected = dseNode();
        expected.remove(31);
        // NATIVE_ADDRESS_AND_PORT, derived from 8 and 15, gives the same values back
        assertThat(serialize(deserialize(dseNode()))).isEqualTo(expected);
    }

    @Test
    public void testOwnStatesForDse() throws IOException
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        Map<ApplicationState, VersionedValue> states = new HashMap<>();
        states.put(ApplicationState.STATUS_WITH_PORT, value("NORMAL,-660323125693613959", 30));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, value("127.0.0.2:7000", 2));
        states.put(ApplicationState.NATIVE_ADDRESS_AND_PORT, value("127.0.0.2:9042", 3));
        states.put(ApplicationState.RELEASE_VERSION, value("5.0.0.1-0b982c438bfc", 4));
        states.put(ApplicationState.NET_VERSION, value(Integer.toString(current_version), 5));
        states.put(ApplicationState.SSTABLE_VERSIONS, value("big-nb", 6));
        states.put(ApplicationState.DISK_USAGE, value("0.5", 7));
        states.put(ApplicationState.INDEX_STATUS, value("{}", 8));
        states.put(ApplicationState.X10, value("mode=DSE_6_9;compat=DSE_6_9", 9));
        states.put(ApplicationState.HOST_ID, value("55771b40-b5c1-4123-94e5-8af8ce644812", 10));
        // DSE's schema compatibility version, which a node in a DSE mode advertises
        states.put(ApplicationState.X6, value("2", 11));
        state.addApplicationStates(states);

        Map<Integer, VersionedValue> expected = new HashMap<>();
        expected.put(0, value("NORMAL,-660323125693613959", 30));
        expected.put(7, value("127.0.0.2", 2));
        expected.put(17, value("7000", 2));
        expected.put(8, value("127.0.0.2", 3));
        expected.put(15, value("9042", 3));
        expected.put(5, value("5.0.0.1", 4));
        expected.put(11, value(Integer.toString(current_version), 5));
        expected.put(21, value("0.5", 7));
        expected.put(12, value("55771b40-b5c1-4123-94e5-8af8ce644812", 10));
        expected.put(20, value("2", 11));
        // our states that DSE doesn't define, in DSE's padding states
        expected.put(22, value("NORMAL,-660323125693613959", 30));
        expected.put(23, value("127.0.0.2:7000", 2));
        expected.put(24, value("127.0.0.2:9042", 3));
        expected.put(25, value("big-nb", 6));
        expected.put(26, value("{}", 8));
        expected.put(30, value("mode=DSE_6_9;compat=DSE_6_9", 9));
        assertThat(serialize(state)).isEqualTo(expected);

        // read back by another node of this software, through a DSE node or over a connection at 11
        states.put(ApplicationState.RELEASE_VERSION, value("5.0.0.1", 4));
        assertThat(deserialize(expected).states()).containsExactlyInAnyOrderElementsOf(states.entrySet());
    }

    @Test
    public void testShutdownRelayedByDse() throws IOException
    {
        // DSE marks a node of this software shut down in the STATUS it relays, not in our STATUS_WITH_PORT
        Map<Integer, VersionedValue> relayed = new HashMap<>();
        relayed.put(0, value("shutdown,true", 40));
        relayed.put(22, value("NORMAL,-660323125693613959", 30));
        assertThat(deserialize(relayed).getApplicationState(ApplicationState.STATUS_WITH_PORT)).isEqualTo(value("shutdown,true", 40));
        relayed.remove(22);
        assertThat(deserialize(relayed).getApplicationState(ApplicationState.STATUS_WITH_PORT)).isEqualTo(value("shutdown,true", 40));
    }

    @Test
    public void testNewerStateWinsForDse() throws IOException
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.RPC_ADDRESS, value("127.0.0.2", 3));
        state.addApplicationState(ApplicationState.NATIVE_ADDRESS_AND_PORT, value("127.0.0.5:9042", 9));
        assertThat(serialize(state).get(8)).isEqualTo(value("127.0.0.5", 9));
    }

    @Test
    public void testStatusWithAddressForDse() throws IOException
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, value("BOOT_REPLACE,127.0.0.3:7000", 2));
        assertThat(serialize(state).get(0).value).isEqualTo("BOOT_REPLACE,127.0.0.3");
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, value("BOOT_REPLACE,[2001:db8::1]:7000", 3));
        assertThat(serialize(state).get(0).value).isEqualTo("BOOT_REPLACE,2001:db8::1");
    }

    /**
     * DSE 5.1.51's states, from the GOSSIP_DIGEST_ACK node 127.0.51.11 sent (messages/dse-5.1.51/gossip-digest-ack.txt), read
     * in DSE_5_1 and relayed back unchanged at DSE 5.1's ordinals.
     */
    @Test
    public void testDse51NodeStates() throws IOException
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        String line = Files.readAllLines(DseFixtures.ROOT.resolve("messages").resolve("dse-5.1.51").resolve("gossip-digest-ack.txt"))
                           .stream().filter(l -> l.startsWith("states ")).findFirst().get();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.51.11");
        GossipDigestAck ack;
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(line.substring(line.lastIndexOf(' ') + 1))))
        {
            ack = (GossipDigestAck) Message.serializer.deserialize(in, peer, VERSION_3014).payload;
        }
        assertThat(ack.epStateMap).hasSize(3);
        for (Map.Entry<InetAddressAndPort, EndpointState> node : ack.epStateMap.entrySet())
        {
            EndpointState state = node.getValue();
            assertThat(state.getApplicationState(ApplicationState.NET_VERSION).value).isEqualTo("11");
            assertThat(state.getApplicationState(ApplicationState.RELEASE_VERSION).value).isEqualTo("3.11.3.5151");
            assertThat(state.getApplicationState(ApplicationState.STATUS_WITH_PORT)).isEqualTo(state.getApplicationState(ApplicationState.STATUS));
            assertThat(state.getApplicationState(ApplicationState.NATIVE_ADDRESS_AND_PORT).value)
            .isEqualTo(state.getApplicationState(ApplicationState.RPC_ADDRESS).value + ':' + DatabaseDescriptor.getNativeTransportPort());
            assertThat(state.getApplicationState(ApplicationState.X_11_PADDING).value).contains("\"dse_version\":\"5.1.51\"");

            Map<Integer, VersionedValue> relayed = serialize(state);
            assertThat(relayed.keySet()).allMatch(ordinal -> ordinal < 21);
            assertThat(relayed.get(ApplicationState.STATUS.ordinal())).isEqualTo(state.getApplicationState(ApplicationState.STATUS));
            assertThat(relayed.get(ApplicationState.NET_VERSION.ordinal()).value).isEqualTo("11");
        }
    }

    @Test
    public void testOwnStatesForDse51() throws IOException
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        Map<ApplicationState, VersionedValue> states = new HashMap<>();
        states.put(ApplicationState.STATUS_WITH_PORT, value("NORMAL,-660323125693613959", 30));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, value("127.0.0.2:7000", 2));
        states.put(ApplicationState.NATIVE_ADDRESS_AND_PORT, value("127.0.0.2:9042", 3));
        states.put(ApplicationState.RELEASE_VERSION, value("5.0.0.1", 4));
        states.put(ApplicationState.NET_VERSION, value(Integer.toString(current_version), 5));
        states.put(ApplicationState.SSTABLE_VERSIONS, value("big-me", 6));
        states.put(ApplicationState.INDEX_STATUS, value("{}", 8));
        states.put(ApplicationState.X10, value("mode=DSE_5_1;compat=DSE_5_1", 9));
        states.put(ApplicationState.HOST_ID, value("55771b40-b5c1-4123-94e5-8af8ce644812", 10));
        state.addApplicationStates(states);

        // nothing past DSE 5.1's 25 states; NET_VERSION as 11, with the real one beside it
        Map<Integer, VersionedValue> expected = new HashMap<>();
        expected.put(0, value("NORMAL,-660323125693613959", 30));
        expected.put(7, value("127.0.0.2", 2));
        expected.put(8, value("127.0.0.2", 3));
        expected.put(5, value("5.0.0.1", 4));
        expected.put(11, value("11", 5));
        expected.put(12, value("55771b40-b5c1-4123-94e5-8af8ce644812", 10));
        expected.put(15, value("127.0.0.2:7000", 2));
        expected.put(16, value("127.0.0.2:9042", 3));
        expected.put(17, value("NORMAL,-660323125693613959", 30));
        expected.put(18, value("big-me", 6));
        expected.put(20, value("{}", 8));
        expected.put(21, value("mode=DSE_5_1;compat=DSE_5_1", 9));
        expected.put(22, value(Integer.toString(current_version), 5));
        assertThat(serialize(state)).isEqualTo(expected);

        // read back by another node of this software through a DSE 5.1 node
        assertThat(deserialize(expected).states()).containsExactlyInAnyOrderElementsOf(states.entrySet());

        // a part of the states, as gossip sends those newer than a peer has
        EndpointState netVersion = new EndpointState(new HeartBeatState(1, 1));
        netVersion.addApplicationState(ApplicationState.NET_VERSION, value(Integer.toString(current_version), 11));
        assertThat(serialize(netVersion)).isEqualTo(ImmutableMap.of(11, value("11", 11), 22, value(Integer.toString(current_version), 11)));
        // DSE 5.1 marks a node of this software shut down in the STATUS it relays
        expected.put(0, value("shutdown,true", 40));
        assertThat(deserialize(expected).getApplicationState(ApplicationState.STATUS_WITH_PORT)).isEqualTo(value("shutdown,true", 40));
    }

    private static VersionedValue value(String value, int version)
    {
        return VersionedValue.unsafeMakeVersionedValue(value, version);
    }

    /** Reads the endpoint state of a DSE node, written by DSE ordinal. */
    private static EndpointState deserialize(Map<Integer, VersionedValue> states) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            HeartBeatState.serializer.serialize(new HeartBeatState(1790256234, 819), out, VERSION_3014);
            out.writeInt(states.size());
            for (Map.Entry<Integer, VersionedValue> state : states.entrySet())
            {
                out.writeInt(state.getKey());
                VersionedValue.serializer.serialize(state.getValue(), out, VERSION_3014);
            }
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return EndpointState.serializer.deserialize(in, VERSION_3014);
            }
        }
    }

    /** The states written for a DSE node, by DSE ordinal. */
    private static Map<Integer, VersionedValue> serialize(EndpointState state) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            EndpointState.serializer.serialize(state, out, VERSION_3014);
            assertThat(out.getLength()).isEqualTo(EndpointState.serializer.serializedSize(state, VERSION_3014));
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                HeartBeatState.serializer.deserialize(in, VERSION_3014);
                Map<Integer, VersionedValue> states = new HashMap<>();
                int size = in.readInt();
                for (int i = 0; i < size; i++)
                    states.put(in.readInt(), VersionedValue.serializer.deserialize(in, VERSION_3014));
                return states;
            }
        }
    }
}
