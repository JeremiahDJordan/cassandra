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
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/**
 * In DSE 6 compatibility mode the gossip states are written and read with DSE's application-state ordinals at the
 * pre-4.0 dialect, and with this software's at 4.0 and later, whoever the peer is.
 */
public class DsePeerGossipTest
{
    private static final int DIALECT = DseCompat.DSE_DIALECT;
    private static final List<Token> TOKENS =
        Collections.singletonList(Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes("k")));

    // DSE's ordinals that differ from this software's
    private static final int DSE_NATIVE_TRANSPORT_PORT = 15;
    private static final int DSE_STORAGE_PORT = 17;
    // DSE's ordinal that is the same here (this software's X_11_PADDING)
    private static final int DSE_GOSSIP_STATE = 9;

    private static InetAddressAndPort subject;

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void startup() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        subject = InetAddressAndPort.getByName("127.0.0.214");
        // the gossiper checks that state changes run on the gossip stage; the property is read at class initialisation
        try (WithProperties properties = new WithProperties().set(GOSSIP_DISABLE_THREAD_VALIDATION, true))
        {
            Gossiper.instance.getClass();
        }
    }

    @Before
    public void dse6()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    /** The state this node gossips about an endpoint of this software. */
    private static EndpointState ourState() throws Exception
    {
        VersionedValue.VersionedValueFactory factory =
            new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.STATUS_WITH_PORT, factory.normal(TOKENS));
        states.put(ApplicationState.NATIVE_ADDRESS_AND_PORT,
                   factory.nativeaddressAndPort(InetAddressAndPort.getByName("10.0.0.5:9042")));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT,
                   factory.internalAddressAndPort(InetAddressAndPort.getByName("10.0.0.5:7000")));
        states.put(ApplicationState.SSTABLE_VERSIONS, VersionedValue.unsafeMakeVersionedValue("bti-da", 4));
        states.put(ApplicationState.NET_VERSION, factory.networkVersion());
        states.put(ApplicationState.DC, factory.datacenter("dc1"));
        states.put(ApplicationState.RELEASE_VERSION, factory.releaseVersion("5.0.7.0-abc1234def"));
        return new EndpointState(new HeartBeatState(7, 8), states);
    }

    /** A state from {@code ordinal, value} pairs, keyed by the constants of this software with those ordinals. */
    private static EndpointState raw(Object... ordinalsAndValues)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (int i = 0; i < ordinalsAndValues.length; i += 2)
            states.put(ApplicationState.values()[(Integer) ordinalsAndValues[i]],
                       VersionedValue.unsafeMakeVersionedValue((String) ordinalsAndValues[i + 1], 1));
        return new EndpointState(new HeartBeatState(5, 6), states);
    }

    private static Map<Integer, String> byOrdinal(EndpointState state)
    {
        Map<Integer, String> values = new HashMap<>();
        for (Map.Entry<ApplicationState, VersionedValue> e : state.states())
            values.put(e.getKey().ordinal(), e.getValue().value);
        return values;
    }

    private static <T> byte[] write(IVersionedSerializer<T> serializer, T message, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(message, out, version);
            assertThat((long) out.getLength()).as("serialized size")
                                              .isEqualTo(serializer.serializedSize(message, version));
            return out.toByteArray();
        }
    }

    private static <T> T read(IVersionedSerializer<T> serializer, byte[] bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return serializer.deserialize(in, version);
        }
    }

    /** {@code state} of {@link #subject} carried by an ack and by an ack2 written and read at {@code version}. */
    private static List<EndpointState> exchanged(EndpointState state, int version) throws IOException
    {
        Map<InetAddressAndPort, EndpointState> states = Collections.singletonMap(subject, state);
        GossipDigestAck ack = new GossipDigestAck(Collections.emptyList(), states);
        GossipDigestAck2 ack2 = new GossipDigestAck2(states);
        byte[] ackBytes = write(GossipDigestAck.serializer, ack, version);
        byte[] ack2Bytes = write(GossipDigestAck2.serializer, ack2, version);
        GossipDigestAck ackRead = read(GossipDigestAck.serializer, ackBytes, version);
        GossipDigestAck2 ack2Read = read(GossipDigestAck2.serializer, ack2Bytes, version);
        return List.of(ackRead.getEndpointStateMap().get(subject), ack2Read.epStateMap.get(subject));
    }

    /** As {@link #below40(EndpointState, int, boolean, boolean)} at the dialect. */
    private EndpointState atTheDialect(EndpointState state, boolean writtenInTheMode, boolean readInTheMode)
    throws IOException
    {
        return below40(state, DIALECT, writtenInTheMode, readInTheMode);
    }

    /**
     * {@code state} written and read at {@code version} by the endpoint-state serializer, with the mode on or off on
     * each side: with it off, the ordinals are those on the wire.
     */
    private EndpointState below40(EndpointState state, int version, boolean writtenInTheMode, boolean readInTheMode)
    throws IOException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(writtenInTheMode ? mode : modeBefore);
            byte[] bytes = write(EndpointState.serializer, state, version);
            DatabaseDescriptor.setStorageCompatibilityMode(readInTheMode ? mode : modeBefore);
            return read(EndpointState.serializer, bytes, version);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void statesAreWrittenWithDseOrdinalsBelow40Only() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        // 10 as 11: every version below 4.0
        assertThat(byOrdinal(below40(ourState(), MessagingService.VERSION_30, true, false)))
        .isEqualTo(byOrdinal(atTheDialect(ourState(), true, false)));
        // read back without the mode, DSE's native transport port is a bare port at INTERNAL_ADDRESS_AND_PORT's ordinal,
        // which is dropped: read in the mode, it is in its padding slot
        assertThat(byOrdinal(atTheDialect(ourState(), true, true)))
        .containsEntry(DseGossipStates.NATIVE_TRANSPORT_PORT_SLOT.ordinal(), "9042");
        Map<Integer, String> sent = byOrdinal(atTheDialect(ourState(), true, false));
        assertThat(sent).containsEntry(ApplicationState.STATUS.ordinal(), "NORMAL," + TOKENS.get(0))
                        .containsEntry(ApplicationState.RPC_ADDRESS.ordinal(), "10.0.0.5")
                        .containsEntry(ApplicationState.INTERNAL_IP.ordinal(), "10.0.0.5")
                        .containsEntry(DSE_STORAGE_PORT, "7000")
                        .containsEntry(ApplicationState.NET_VERSION.ordinal(), "12")
                        .containsEntry(ApplicationState.DC.ordinal(), "dc1")
                        .containsEntry(ApplicationState.RELEASE_VERSION.ordinal(), "5.0.7.0")
                        .hasSize(7);
        // at 4.0 and later the states go as they are
        for (EndpointState received : exchanged(ourState(), MessagingService.current_version))
            assertThat(byOrdinal(received)).isEqualTo(byOrdinal(ourState()));
    }

    @Test
    public void statesAreReadFromDseOrdinalsBelow40Only() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        EndpointState fromDse = raw(ApplicationState.NET_VERSION.ordinal(), "1536",
                                    ApplicationState.RPC_ADDRESS.ordinal(), "10.0.0.8",
                                    DSE_NATIVE_TRANSPORT_PORT, "9042",
                                    DSE_STORAGE_PORT, "7000");
        // written with these ordinals and read back translated: DSE's 15 and 17 land in padding slots
        assertThat(byOrdinal(atTheDialect(fromDse, false, true)))
        .containsEntry(DseGossipStates.NATIVE_TRANSPORT_PORT_SLOT.ordinal(), "9042")
        .containsEntry(DseGossipStates.STORAGE_PORT_SLOT.ordinal(), "7000")
        .containsEntry(ApplicationState.RPC_ADDRESS.ordinal(), "10.0.0.8")
        .doesNotContainKeys(ApplicationState.INTERNAL_ADDRESS_AND_PORT.ordinal(),
                            ApplicationState.STATUS_WITH_PORT.ordinal());
        // at 4.0 and later nothing is translated, but a bare port at INTERNAL_ADDRESS_AND_PORT's ordinal is dropped
        Map<Integer, String> asSent = new HashMap<>(byOrdinal(fromDse));
        asSent.remove(ApplicationState.INTERNAL_ADDRESS_AND_PORT.ordinal());
        for (EndpointState received : exchanged(fromDse, MessagingService.current_version))
            assertThat(byOrdinal(received)).isEqualTo(asSent);
    }

    /**
     * The states of this software exchanged at the dialect, as between two upgraded nodes while one still takes the
     * other for a DSE node: the addresses and ports come back whole; STATUS_WITH_PORT and SSTABLE_VERSIONS are
     * missing until the two exchange gossip at 4.0 or later, and the release version loses its suffix.
     */
    @Test
    public void ourStatesSurviveARoundTripAtTheDialect() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        EndpointState sent = ourState();
        for (EndpointState received : exchanged(sent, DIALECT))
        {
            DseGossipStates.deriveAddressesAndPorts(subject, received, null);
            for (ApplicationState state : new ApplicationState[]{ ApplicationState.INTERNAL_ADDRESS_AND_PORT,
                                                                  ApplicationState.NATIVE_ADDRESS_AND_PORT,
                                                                  ApplicationState.NET_VERSION, ApplicationState.DC })
            {
                VersionedValue expected = sent.getApplicationState(state);
                assertThat(received.getApplicationState(state).value).as(state.name()).isEqualTo(expected.value);
                assertThat(received.getApplicationState(state).version).as(state.name()).isEqualTo(expected.version);
            }
            assertThat(received.getApplicationState(ApplicationState.STATUS).value)
            .isEqualTo("NORMAL," + TOKENS.get(0));
            assertThat(received.getApplicationState(ApplicationState.RELEASE_VERSION).value).isEqualTo("5.0.7.0");
            assertThat(received.getApplicationState(ApplicationState.STATUS_WITH_PORT)).isNull();
            assertThat(received.getApplicationState(ApplicationState.SSTABLE_VERSIONS)).isNull();
        }
    }

    /**
     * The states of this node sent to {@code dsePeer} when it asks for those above {@code askedAbove}: by the answer to a
     * syn ({@code Gossiper.examineGossiper}) and by the ack2 answering an ack ({@code requestedStates}), which must
     * agree; null when neither sends any.
     */
    private static EndpointState ownStatesSent(InetAddressAndPort dsePeer, int generation, int askedAbove)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        List<GossipDigest> digests = Collections.singletonList(new GossipDigest(self, generation, askedAbove));
        Map<InetAddressAndPort, EndpointState> answeringSyn = new HashMap<>();
        Gossiper.instance.examineGossiper(digests, new ArrayList<>(), answeringSyn);
        EndpointState sent = GossipDigestAckVerbHandler.requestedStates(digests, dsePeer).get(self);
        if (sent == null)
        {
            assertThat(answeringSyn).as("the answer to a syn sends nothing either").doesNotContainKey(self);
            return null;
        }
        assertThat(byOrdinal(answeringSyn.get(self))).as("the answer to a syn and the ack2 send the same states")
                                                     .isEqualTo(byOrdinal(sent));
        assertThat(answeringSyn.get(self).getHeartBeatState().getHeartBeatVersion())
        .isEqualTo(sent.getHeartBeatState().getHeartBeatVersion());
        return sent;
    }

    /**
     * DSE fires its listeners for every state a message carries, so a DSE node would handle this node's STATUS as new
     * every gossip round if it was sent more than the states it asks for. Another node of this software is sent all of
     * them, which a DSE node may have relayed to it without those DSE doesn't have; outside the DSE modes it isn't.
     */
    @Test
    public void onlyAnUpgradedPeerIsSentMoreThanTheStatesOfThisNodeItAsksFor() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.248");
        InetAddressAndPort upgradedPeer = InetAddressAndPort.getByName("127.0.0.249");
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.INDEX_STATUS, VersionedValue.unsafeMakeVersionedValue("{}", 2));
        states.put(ApplicationState.STATUS_WITH_PORT, VersionedValue.unsafeMakeVersionedValue("NORMAL,1", 3));
        states.put(ApplicationState.STATUS, VersionedValue.unsafeMakeVersionedValue("NORMAL,1", 4));
        states.put(ApplicationState.DC, VersionedValue.unsafeMakeVersionedValue("dc1", 5));
        states.put(ApplicationState.LOAD, VersionedValue.unsafeMakeVersionedValue("1.0", 9));
        int generation = 7;
        EndpointState own = new EndpointState(new HeartBeatState(generation, 10), states);
        EndpointState before = Gossiper.instance.endpointStateMap.put(self, own);
        MessagingService.instance().versions.set(dsePeer, DIALECT);
        MessagingService.instance().versions.set(upgradedPeer, MessagingService.current_version);
        try
        {
            // the heartbeat moved since the peer's digest (8): the peer gets it and LOAD, the only state above 8
            EndpointState sent = ownStatesSent(dsePeer, generation, 8);
            assertThat(sent.getHeartBeatState().getHeartBeatVersion()).isEqualTo(10);
            assertThat(byOrdinal(sent)).containsOnlyKeys(ApplicationState.LOAD.ordinal());
            // nothing for a digest that is up to date, everything for a peer that has none of the states
            assertThat(ownStatesSent(dsePeer, generation, 10)).isNull();
            assertThat(byOrdinal(ownStatesSent(dsePeer, generation, HeartBeatState.EMPTY_VERSION))).isEqualTo(byOrdinal(own));

            List<GossipDigest> digests = Collections.singletonList(new GossipDigest(self, generation, 8));
            EndpointState sentWhole = GossipDigestAckVerbHandler.requestedStates(digests, upgradedPeer).get(self);
            assertThat(byOrdinal(sentWhole)).isEqualTo(byOrdinal(own));
            // the peer had the relayed states: a later heartbeat, and no INDEX_STATUS
            states.remove(ApplicationState.INDEX_STATUS);
            Gossiper.instance.endpointStateMap.put(subject, new EndpointState(new HeartBeatState(generation, 8), states));
            Gossiper.instance.applyStateLocally(Collections.singletonMap(subject, sentWhole));
            assertThat(Gossiper.instance.getEndpointStateForEndpoint(subject).getApplicationState(ApplicationState.INDEX_STATUS).value).isEqualTo("{}");

            InetAddressAndPort unknownPeer = InetAddressAndPort.getByName("127.0.0.250");
            assertThat(byOrdinal(ownStatesSent(unknownPeer, generation, 8))).containsOnlyKeys(ApplicationState.LOAD.ordinal());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            assertThat(byOrdinal(ownStatesSent(upgradedPeer, generation, 8))).containsOnlyKeys(ApplicationState.LOAD.ordinal());
        }
        finally
        {
            MessagingService.instance().versions.reset(dsePeer);
            MessagingService.instance().versions.reset(upgradedPeer);
            Gossiper.instance.endpointStateMap.remove(subject);
            if (before == null)
                Gossiper.instance.endpointStateMap.remove(self);
            else
                Gossiper.instance.endpointStateMap.put(self, before);
        }
    }

    /**
     * The DSE_GOSSIP_STATE this node gossips, which tells DSE nodes the DSE version that keeps them from sending this
     * node the range reads of an index query with READS.MULTI_RANGE_READ ({@code DseCompat.gossipedDseVersion}, covered
     * by {@code Dse6StartupChecksTest}), and what it runs.
     */
    @Test
    public void thisNodeGossipsADseStateThatDseReadsAtItsOwnOrdinal() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        String json = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance).dseState("6.8.1").value;
        Map<String, Object> state = JsonUtils.fromJsonMap(json);
        // the keys and types DSE gossips (test/data/dse-compat/gossip/dse-6.9.26/gossipinfo.txt)
        assertThat(state).containsExactly(entry("cluster_name", DatabaseDescriptor.getClusterName()),
                                          entry("dse_version", "6.8.1"),
                                          entry("graph", false),
                                          entry("workload", "Cassandra"),
                                          entry("workloads", "Cassandra"),
                                          entry("active", "true"),
                                          entry("partitioner_name", DatabaseDescriptor.getPartitionerName()));

        // written at the dialect at its own ordinal, that of DSE's DSE_GOSSIP_STATE, with its version
        EndpointState withDseState = ourState();
        withDseState.addApplicationState(ApplicationState.X_11_PADDING,
                                         VersionedValue.unsafeMakeVersionedValue(json, 42));
        EndpointState sent = atTheDialect(withDseState, true, false);
        assertThat(byOrdinal(sent)).containsEntry(DSE_GOSSIP_STATE, json);
        assertThat(sent.getApplicationState(ApplicationState.values()[DSE_GOSSIP_STATE]).version).isEqualTo(42);
    }

    @Test
    public void nothingIsTranslatedWithTheModeOff() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        EndpointState state = raw(DSE_STORAGE_PORT, "7000", ApplicationState.DC.ordinal(), "dc2");
        assertThat(byOrdinal(atTheDialect(state, false, false))).isEqualTo(byOrdinal(state));
        assertThat(EndpointStateSerializer.dseOrdinals(DIALECT)).isFalse();
    }
}
