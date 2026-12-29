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

package org.apache.cassandra.gms;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.net.InetAddresses;

import org.assertj.core.api.Assertions;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.quicktheories.core.Gen;
import org.quicktheories.impl.Constraint;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.gms.VersionedValue.VersionedValueFactory;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SeedProvider;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.OutboundSink;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.CassandraGenerators;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SHUTDOWN_ANNOUNCE_DELAY_IN_MS;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.quicktheories.QuickTheory.qt;

public class GossiperTest
{
    ArrayList<Token> endpointTokens = new ArrayList<>();
    List<InetAddressAndPort> hosts = new ArrayList<>();
    List<UUID> hostIds = new ArrayList<>();
    private SeedProvider originalSeedProvider;
    private IPartitioner partitioner;

    @BeforeClass
    public static void init() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(RandomPartitioner.instance);
        ServerTestUtils.cleanupAndLeaveDirs();
        GOSSIP_DISABLE_THREAD_VALIDATION.setBoolean(true);
        CommitLog.instance.start();
    }

    final VersionedValueFactory factory = new VersionedValueFactory(null);


    @Before
    public void setup()
    {
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(StubClusterMetadataService.forTesting());
        originalSeedProvider = DatabaseDescriptor.getSeedProvider();
        partitioner = DatabaseDescriptor.getPartitioner();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setSeedProvider(originalSeedProvider);
    }

    @AfterClass
    public static void afterClass()
    {
        Gossiper.instance.stop();
    }

    /** A peer asks for the states above a version, and we learn that the node has restarted before we answer. */
    @Test
    public void testAckOfNodeThatRestartedSinceTheDigest() throws UnknownHostException
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.251");
        InetAddressAndPort restarted = InetAddressAndPort.getByName("127.0.0.252");
        try
        {
            EndpointState before = new EndpointState(new HeartBeatState(1, 0));
            before.addApplicationState(ApplicationState.DC, VersionedValue.unsafeMakeVersionedValue("dc1", 15));
            Gossiper.instance.endpointStateMap.put(restarted, before);
            List<GossipDigest> requested = new ArrayList<>();
            Gossiper.instance.examineGossiper(Collections.singletonList(new GossipDigest(restarted, 1, 22)), requested, Maps.newHashMap());
            Assertions.assertThat(requested).hasSize(1);
            Assertions.assertThat(requested.get(0).getMaxVersion()).isEqualTo(15);
            Assertions.assertThat(GossipDigestAckVerbHandler.requestedStates(requested, peer)).doesNotContainKey(restarted);

            EndpointState after = new EndpointState(new HeartBeatState(2, 0));
            after.addApplicationState(ApplicationState.HOST_ID, VersionedValue.unsafeMakeVersionedValue(UUID.randomUUID().toString(), 8));
            after.addApplicationState(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue("12", 19));
            Gossiper.instance.endpointStateMap.put(restarted, after);
            EndpointState sent = GossipDigestAckVerbHandler.requestedStates(requested, peer).get(restarted);
            Assertions.assertThat(sent.getHeartBeatState().getGeneration()).isEqualTo(2);
            Assertions.assertThat(sent.getApplicationState(ApplicationState.HOST_ID)).isNotNull();
            Assertions.assertThat(sent.getApplicationState(ApplicationState.NET_VERSION)).isNotNull();
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(restarted);
        }
    }

    /** A peer of an earlier release sends only some of the states of a node that has restarted. */
    @Test
    public void testPartialStateOfNodeThatRestartedInGossipMode() throws UnknownHostException
    {
        StubClusterMetadataService service = StubClusterMetadataService.forTesting();
        service.setMetadata(service.metadata().forceEpoch(Epoch.UPGRADE_GOSSIP));
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(service);
        VersionedValue hibernate = VersionedValue.unsafeMakeVersionedValue(VersionedValue.HIBERNATE + ",true", 20);
        VersionedValue left = VersionedValue.unsafeMakeVersionedValue(VersionedValue.STATUS_LEFT + ",1,1", 20);

        VersionedValue normal = VersionedValue.unsafeMakeVersionedValue(VersionedValue.STATUS_NORMAL + ",1", 20);

        assertEquals(1, generationAfterRestart(null));
        assertEquals(1, generationAfterRestart(hibernate));
        assertEquals(1, generationAfterRestart(normal, ApplicationState.HOST_ID));
        assertEquals(2, generationAfterRestart(left));
        assertEquals(2, generationAfterRestart(normal, ApplicationState.HOST_ID, ApplicationState.DC, ApplicationState.RACK));
    }

    /**
     * Applies a state of generation 2, with the given status and states, of a node that has one of generation 1.
     *
     * @return the generation in the next digest
     */
    private static int generationAfterRestart(VersionedValue status, ApplicationState... states) throws UnknownHostException
    {
        InetAddressAndPort restarted = InetAddressAndPort.getByName("127.0.0.252");
        Map<ApplicationState, VersionedValue> nodeStates = ImmutableMap.of(ApplicationState.HOST_ID, VersionedValue.unsafeMakeVersionedValue(UUID.randomUUID().toString(), 8),
                                                                           ApplicationState.DC, VersionedValue.unsafeMakeVersionedValue("dc1", 4),
                                                                           ApplicationState.RACK, VersionedValue.unsafeMakeVersionedValue("rack1", 5));
        try
        {
            EndpointState before = new EndpointState(new HeartBeatState(1, 0));
            before.addApplicationStates(nodeStates);
            Gossiper.instance.endpointStateMap.put(restarted, before);

            EndpointState after = new EndpointState(new HeartBeatState(2, 0));
            after.addApplicationState(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue("12", 19));
            for (ApplicationState state : states)
                after.addApplicationState(state, nodeStates.get(state));
            if (status != null)
                after.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
            Gossiper.instance.applyStateLocally(ImmutableMap.of(restarted, after));

            List<GossipDigest> digests = new ArrayList<>();
            Gossiper.instance.makeGossipDigest(digests);
            return digests.stream().filter(d -> d.getEndpoint().equals(restarted)).findFirst().get().getGeneration();
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(restarted);
        }
    }

    /** DSE nodes gossip the status without port only, which can come after the first states of a generation. */
    @Test
    public void testLivePeerThatHibernatesIsMarkedDown() throws UnknownHostException
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.60");
        Gossiper.instance.register(StorageService.instance);
        try
        {
            Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), 1);
            EndpointState live = Gossiper.instance.getEndpointStateForEndpoint(peer);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.realMarkAlive(peer, live));
            assertTrue(FailureDetector.instance.isAlive(peer));

            VersionedValue status = StorageService.instance.valueFactory.hibernate(true);
            EndpointState hibernating = new EndpointState(new HeartBeatState(1, status.version));
            hibernating.addApplicationState(ApplicationState.STATUS, status);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(Collections.singletonMap(peer, hibernating)));
            assertFalse(FailureDetector.instance.isAlive(peer));
        }
        finally
        {
            Gossiper.instance.unregister(StorageService.instance);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(peer));
        }
    }

    @Test
    public void testPaddingIntact() throws Exception
    {
        // sanity check that all 10 pads still exist
        assert ApplicationState.X1 == ApplicationState.X1;
        assert ApplicationState.X2 == ApplicationState.X2;
        assert ApplicationState.X3 == ApplicationState.X3;
        assert ApplicationState.X4 == ApplicationState.X4;
        assert ApplicationState.X5 == ApplicationState.X5;
        assert ApplicationState.X6 == ApplicationState.X6;
        assert ApplicationState.X7 == ApplicationState.X7;
        assert ApplicationState.X8 == ApplicationState.X8;
        assert ApplicationState.X9 == ApplicationState.X9;
        assert ApplicationState.X10 == ApplicationState.X10;
    }

    @Test
    public void testLargeGenerationJump() throws UnknownHostException, InterruptedException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);

            EndpointState initialRemoteState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            HeartBeatState initialRemoteHeartBeat = initialRemoteState.getHeartBeatState();

            //Util.initGossipTokens should have initialized remoteHost's HeartBeatState's generation to 1
            assertEquals(initialRemoteHeartBeat.getGeneration(), 1);

            HeartBeatState proposedRemoteHeartBeat = new HeartBeatState(initialRemoteHeartBeat.getGeneration() + Gossiper.MAX_GENERATION_DIFFERENCE + 1);
            EndpointState proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);

            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            //The generation should have been updated because it isn't over Gossiper.MAX_GENERATION_DIFFERENCE in the future
            HeartBeatState actualRemoteHeartBeat = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState();
            assertEquals(proposedRemoteHeartBeat.getGeneration(), actualRemoteHeartBeat.getGeneration());

            //Propose a generation 10 years in the future - this should be rejected.
            HeartBeatState badProposedRemoteHeartBeat = new HeartBeatState((int) (System.currentTimeMillis() / 1000) + Gossiper.MAX_GENERATION_DIFFERENCE * 10);
            EndpointState badProposedRemoteState = new EndpointState(badProposedRemoteHeartBeat);

            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, badProposedRemoteState));

            actualRemoteHeartBeat = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState();

            //The generation should not have been updated because it is over Gossiper.MAX_GENERATION_DIFFERENCE in the future
            assertEquals(proposedRemoteHeartBeat.getGeneration(), actualRemoteHeartBeat.getGeneration());
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
        }
    }

    /**
     * Outside the DSE modes, gossip doesn't apply the states of DSE nodes and of nodes of an earlier release in a DSE
     * mode, whatever their status; it applies those of Apache releases at messaging version 12 and of this release in
     * a DSE 6 mode. A node whose state it applied keeps that state when it later gossips a DSE version, in the same
     * generation, a new one or a shutdown message.
     */
    @Test
    public void testDseStatesAreNotApplied() throws UnknownHostException
    {
        try
        {
            // DSE 6.8.65, a DSE node that left, and DataStax 5.0 in DSE_6_8 with and without DSE's gossip state, and in DSE_5_1
            String[] ignored = { gossip("127.0.0.3", "4.0.0.6865", DseCompat.DSE_681_VERSION, null, false),
                                 gossip("127.0.0.4", "4.0.0.6865", DseCompat.DSE_681_VERSION, null, true),
                                 gossip("127.0.0.5", "5.0.10.0", DseCompat.NET_VERSION_PUBLISHED, "6.8.1", false),
                                 gossip("127.0.0.6", "5.0.10.0", DseCompat.NET_VERSION_PUBLISHED, null, false),
                                 gossip("127.0.0.7", "5.0.10.0", MessagingService.VERSION_DS_22, "5.1.51", false) };
            // Apache Cassandra 4.0, Apache Cassandra 5.0 in CASSANDRA_4, and this release in a DSE 6 mode
            String apache40 = gossip("127.0.0.8", "4.0.11", MessagingService.VERSION_40, null, false);
            String[] applied = { apache40,
                                 gossip("127.0.0.9", "5.0.9", MessagingService.VERSION_40, null, false),
                                 gossip("127.0.0.10", "6.0.0.0", DseCompat.NET_VERSION_PUBLISHED, "6.8.1", false) };
            for (String address : ignored)
                assertNull(address, Gossiper.instance.getEndpointStateForEndpoint(InetAddressAndPort.getByName(address)));
            for (String address : applied)
                assertNotNull(address, Gossiper.instance.getEndpointStateForEndpoint(InetAddressAndPort.getByName(address)));

            InetAddressAndPort member = InetAddressAndPort.getByName(apache40);
            EndpointState delta = new EndpointState(new HeartBeatState(1, 2));
            delta.addApplicationState(ApplicationState.NET_VERSION, factory.networkVersion(DseCompat.DSE_681_VERSION));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(member, delta));
            EndpointState restarted = new EndpointState(new HeartBeatState(2, 1));
            restarted.addApplicationState(ApplicationState.RELEASE_VERSION, factory.releaseVersion("4.0.0.6865"));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(member, restarted));
            EndpointState shutdown = new EndpointState(new HeartBeatState(2, 2));
            shutdown.addApplicationState(ApplicationState.RELEASE_VERSION, factory.releaseVersion("4.0.0.6865"));
            shutdown.addApplicationState(ApplicationState.STATUS_WITH_PORT, factory.shutdown(true));
            Gossiper.instance.markAsShutdown(member, shutdown);
            EndpointState kept = Gossiper.instance.getEndpointStateForEndpoint(member);
            assertEquals(1, kept.getHeartBeatState().getGeneration());
            assertEquals(String.valueOf(MessagingService.VERSION_40), kept.getApplicationState(ApplicationState.NET_VERSION).value);
            assertEquals("4.0.11", kept.getApplicationState(ApplicationState.RELEASE_VERSION).value);
            assertEquals(VersionedValue.STATUS_NORMAL, kept.getStatus());
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
        }
    }

    /** Gives gossip a node's state in generation 1, normal or left, as another node relays it. */
    private String gossip(String address, String release, int netVersion, String dseVersion, boolean left) throws UnknownHostException
    {
        VersionedValueFactory values = new VersionedValueFactory(partitioner);
        Collection<Token> tokens = Collections.singleton(partitioner.getRandomToken());
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, values.releaseVersion(release));
        state.addApplicationState(ApplicationState.NET_VERSION, values.networkVersion(netVersion));
        state.addApplicationState(ApplicationState.HOST_ID, values.hostId(UUID.randomUUID()));
        state.addApplicationState(ApplicationState.TOKENS, values.tokens(tokens));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, left ? values.left(tokens, Gossiper.computeExpireTime()) : values.normal(tokens));
        if (dseVersion != null)
            state.addApplicationState(ApplicationState.X_11_PADDING, values.dseState(dseVersion));
        Gossiper.instance.applyStateLocally(ImmutableMap.of(InetAddressAndPort.getByName(address), state));
        return address;
    }

    int stateChangedNum = 0;

    @Test
    public void testDuplicatedStateUpdate() throws Exception
    {
        VersionedValueFactory valueFactory =
        new VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        SimpleStateChangeListener stateChangeListener = null;
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);

            EndpointState initialRemoteState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            HeartBeatState initialRemoteHeartBeat = initialRemoteState.getHeartBeatState();

            //Util.initGossipTokens should have initialized remoteHost's HeartBeatState's generation to 1
            assertEquals(initialRemoteHeartBeat.getGeneration(), 1);

            HeartBeatState proposedRemoteHeartBeat = new HeartBeatState(initialRemoteHeartBeat.getGeneration());
            EndpointState proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);

            final Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
            VersionedValue tokensValue = valueFactory.tokens(Collections.singletonList(token));
            proposedRemoteState.addApplicationState(ApplicationState.TOKENS, tokensValue);

            stateChangeListener = new SimpleStateChangeListener();
            stateChangeListener.setOnChangeVerifier(onChangeParams -> {
                assertEquals(ApplicationState.TOKENS, onChangeParams.state);
                stateChangedNum++;
            });
            Gossiper.instance.register(stateChangeListener);

            stateChangedNum = 0;
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));
            assertEquals(1, stateChangedNum);

            HeartBeatState actualRemoteHeartBeat = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState();
            assertEquals(proposedRemoteHeartBeat.getGeneration(), actualRemoteHeartBeat.getGeneration());

            // Clone a new HeartBeatState
            proposedRemoteHeartBeat = new HeartBeatState(initialRemoteHeartBeat.getGeneration(), proposedRemoteHeartBeat.getHeartBeatVersion());
            proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);

            // Bump the heartbeat version and use the same TOKENS state
            proposedRemoteState.updateHeartBeat();
            proposedRemoteState.addApplicationState(ApplicationState.TOKENS, tokensValue);

            // The following state change should only update heartbeat without updating the TOKENS state
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));
            // TOKENS are maintained in ClusterMetadata. Although present in ApplicationState for backwards
            // compatibility, they don't trigger state changes any more.
            assertEquals(1, stateChangedNum);

            actualRemoteHeartBeat = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState();
            assertEquals(proposedRemoteHeartBeat.getGeneration(), actualRemoteHeartBeat.getGeneration());
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
            if (stateChangeListener != null)
                Gossiper.instance.unregister(stateChangeListener);
        }
    }

    @Test
    public void testShutdownStateNotMarkedAliveByEcho() throws Exception
    {
        VersionedValue.VersionedValueFactory valueFactory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        InetAddressAndPort remoteHostAddress = hosts.get(1);
        int generation = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState().getGeneration();

        // the endpoint shuts down while the echo to its newer generation is in flight
        MockMessagingSpy echoes = MockMessagingService.when(verb(Verb.ECHO_REQ)).respond((request, to) -> {
            EndpointState proposedRemoteState = new EndpointState(new HeartBeatState(generation + 1));
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.shutdown(true));
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState)));
            return request.emptyResponse();
        });
        try
        {
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, new EndpointState(new HeartBeatState(generation + 1))));

            Util.spinAssertEquals(1, echoes::mockedMessageResponses);
            assertFalse(FailureDetector.instance.isAlive(remoteHostAddress));
        }
        finally
        {
            MockMessagingService.cleanup();
            Gossiper.instance.clearUnsafe();
        }
    }

    @Test
    public void testShutdownStateFromPeerMarksDead() throws Exception
    {
        VersionedValue.VersionedValueFactory valueFactory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);
            int generation = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).getHeartBeatState().getGeneration();
            assertTrue(FailureDetector.instance.isAlive(remoteHostAddress));

            // the endpoint's shutdown in its current generation, gossiped by another node
            EndpointState proposedRemoteState = new EndpointState(new HeartBeatState(generation));
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.shutdown(true));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            assertFalse(FailureDetector.instance.isAlive(remoteHostAddress));
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
        }
    }

    @Test
    public void testNewerGenerationShutdownStateMarksDead() throws Exception
    {
        VersionedValue.VersionedValueFactory valueFactory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);
            EndpointState localState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            Gossiper.instance.realMarkAlive(remoteHostAddress, localState);

            EndpointState proposedRemoteState = new EndpointState(new HeartBeatState(localState.getHeartBeatState().getGeneration() + 1));
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.shutdown(true));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            assertFalse(Gossiper.instance.getLiveMembers().contains(remoteHostAddress));
            assertTrue(Gossiper.instance.getUnreachableMembers().contains(remoteHostAddress));
        }
        finally
        {
            Gossiper.instance.clearUnsafe();
        }
    }

    @Test
    public void testShutdownStateWhileEchoPendingMarksDead() throws Exception
    {
        VersionedValue.VersionedValueFactory valueFactory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        MockMessagingService.when(verb(Verb.ECHO_REQ)).dontReply();
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);
            EndpointState localState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            Gossiper.instance.realMarkAlive(remoteHostAddress, localState);
            int generation = localState.getHeartBeatState().getGeneration() + 1;

            // a newer generation whose echo isn't answered yet, then its shutdown
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, new EndpointState(new HeartBeatState(generation))));
            EndpointState proposedRemoteState = new EndpointState(new HeartBeatState(generation));
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.shutdown(true));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            assertFalse(Gossiper.instance.getLiveMembers().contains(remoteHostAddress));
            assertTrue(Gossiper.instance.getUnreachableMembers().contains(remoteHostAddress));
        }
        finally
        {
            MockMessagingService.cleanup();
            Gossiper.instance.clearUnsafe();
        }
    }

    @Test
    public void testPeerIsUnreachableUntilItAnswersEcho() throws Exception
    {
        Gossiper.instance.clearUnsafe();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        ClusterMetadataTestHelper.register(peer);
        try
        {
            MockMessagingService.when(verb(Verb.ECHO_REQ)).dontReply();
            Gossiper.instance.applyStateLocally(ImmutableMap.of(peer, new EndpointState(new HeartBeatState(2))));
            assertFalse(Gossiper.instance.getLiveMembers().contains(peer));
            assertTrue(Gossiper.instance.getUnreachableMembers().contains(peer));
            Util.spinAssertEquals(true, () -> Gossiper.instance.getEndpointDowntime(peer) > 0, 10);

            MockMessagingService.cleanup();
            MockMessagingService.when(verb(Verb.ECHO_REQ)).respondWithPayloadForEachReceiver((Message<NoPayload> echo) -> NoPayload.noPayload, Verb.ECHO_RSP);
            Gossiper.instance.applyStateLocally(ImmutableMap.of(peer, new EndpointState(new HeartBeatState(3))));
            Util.spinAssertEquals(false, () -> Gossiper.instance.getUnreachableMembers().contains(peer), 10);
            assertTrue(Gossiper.instance.getLiveMembers().contains(peer));
            assertEquals(0, Gossiper.instance.getEndpointDowntime(peer));
        }
        finally
        {
            MockMessagingService.cleanup();
            Gossiper.instance.clearUnsafe();
        }
    }

    // Note: This test might fail if for some reason the node broadcast address is in 127.99.0.0/16
    @Test
    public void testReloadSeeds() throws UnknownHostException
    {
        Gossiper gossiper = new Gossiper(false);
        List<String> loadedList;

        // Initialize the seed list directly to a known set to start with
        gossiper.seeds.clear();
        InetAddressAndPort addr = InetAddressAndPort.getByAddress(InetAddress.getByName("127.99.1.1"));
        int nextSize = 4;
        List<InetAddressAndPort> nextSeeds = new ArrayList<>(nextSize);
        for (int i = 0; i < nextSize; i ++)
        {
            gossiper.seeds.add(addr);
            nextSeeds.add(addr);
            addr = InetAddressAndPort.getByAddress(InetAddresses.increment(addr.getAddress()));
        }
        Assert.assertEquals(nextSize, gossiper.seeds.size());

        // Add another unique address to the list
        addr = InetAddressAndPort.getByAddress(InetAddresses.increment(addr.getAddress()));
        nextSeeds.add(addr);
        nextSize++;
        DatabaseDescriptor.setSeedProvider(new TestSeedProvider(nextSeeds));
        loadedList = gossiper.reloadSeeds();

        // Check that the new entry was added
        Assert.assertEquals(nextSize, loadedList.size());
        for (InetAddressAndPort a : nextSeeds)
            assertTrue(loadedList.contains(a.toString()));

        // Check that the return value of the reloadSeeds matches the content of the getSeeds call
        // and that they both match the internal contents of the Gossiper seeds list
        Assert.assertEquals(loadedList.size(), gossiper.getSeeds().size());
        for (InetAddressAndPort a : gossiper.seeds)
        {
            assertTrue(loadedList.contains(a.toString()));
            assertTrue(gossiper.getSeeds().contains(a.toString()));
        }

        // Add a duplicate of the last address to the seed provider list
        int uniqueSize = nextSize;
        nextSeeds.add(addr);
        nextSize++;
        DatabaseDescriptor.setSeedProvider(new TestSeedProvider(nextSeeds));
        loadedList = gossiper.reloadSeeds();

        // Check that the number of seed nodes reported hasn't increased
        Assert.assertEquals(uniqueSize, loadedList.size());
        for (InetAddressAndPort a : nextSeeds)
            assertTrue(loadedList.contains(a.toString()));

        // Create a new list that has no overlaps with the previous list
        addr = InetAddressAndPort.getByAddress(InetAddress.getByName("127.99.2.1"));
        int disjointSize = 3;
        List<InetAddressAndPort> disjointSeeds = new ArrayList<>(disjointSize);
        for (int i = 0; i < disjointSize; i ++)
        {
            disjointSeeds.add(addr);
            addr = InetAddressAndPort.getByAddress(InetAddresses.increment(addr.getAddress()));
        }
        DatabaseDescriptor.setSeedProvider(new TestSeedProvider(disjointSeeds));
        loadedList = gossiper.reloadSeeds();

        // Check that the list now contains exactly the new other list.
        Assert.assertEquals(disjointSize, gossiper.getSeeds().size());
        Assert.assertEquals(disjointSize, loadedList.size());
        for (InetAddressAndPort a : disjointSeeds)
        {
            assertTrue(gossiper.getSeeds().contains(a.toString()));
            assertTrue(loadedList.contains(a.toString()));
        }

        // Set the seed node provider to return an empty list
        DatabaseDescriptor.setSeedProvider(new TestSeedProvider(new ArrayList<InetAddressAndPort>()));
        loadedList = gossiper.reloadSeeds();

        // Check that the in memory seed node list was not modified
        Assert.assertEquals(disjointSize, loadedList.size());
        for (InetAddressAndPort a : disjointSeeds)
            assertTrue(loadedList.contains(a.toString()));

        // Change the seed provider to one that throws an unchecked exception
        DatabaseDescriptor.setSeedProvider(new ErrorSeedProvider());
        loadedList = gossiper.reloadSeeds();

        // Check for the expected null response from a reload error
        assertNull(loadedList);

        // Check that the in memory seed node list was not modified and the exception was caught
        Assert.assertEquals(disjointSize, gossiper.getSeeds().size());
        for (InetAddressAndPort a : disjointSeeds)
            assertTrue(gossiper.getSeeds().contains(a.toString()));
    }

    @Test
    public void testNotFireDuplicatedNotificationsWithUpdateContainsOldAndNewState() throws UnknownHostException
    {
        VersionedValueFactory valueFactory =
        new VersionedValueFactory(DatabaseDescriptor.getPartitioner());

        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);

        SimpleStateChangeListener stateChangeListener = null;
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);
            EndpointState initialRemoteState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            HeartBeatState initialRemoteHeartBeat = initialRemoteState.getHeartBeatState();
            //Util.initGossipTokens should have initialized remoteHost's HeartBeatState's generation to 1
            assertEquals(initialRemoteHeartBeat.getGeneration(), 1);

            // Test begins
            AtomicInteger notificationCount = new AtomicInteger(0);
            HeartBeatState proposedRemoteHeartBeat = new HeartBeatState(initialRemoteHeartBeat.getGeneration());
            EndpointState proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);
            final Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
            proposedRemoteState.addApplicationState(ApplicationState.STATUS, valueFactory.normal(Collections.singletonList(token)));

            stateChangeListener = new SimpleStateChangeListener();
            Gossiper.instance.register(stateChangeListener);

            // STEP 1. register verifier and apply state with just STATUS
            // simulate applying gossip state from a v3 peer
            stateChangeListener.setOnChangeVerifier(onChangeParams -> {
                notificationCount.getAndIncrement();
                assertEquals("It should fire notification for STATUS when gossiper local state not yet has STATUS_WITH_PORT",
                             ApplicationState.STATUS, onChangeParams.state);
            });
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            // STEP 2. includes both STATUS and STATUS_WITH_PORT. The gossiper knows that the remote peer is now in v4
            // update verifier and apply state again
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.normal(Collections.singletonList(token)));
            stateChangeListener.setOnChangeVerifier(onChangeParams -> {
                notificationCount.getAndIncrement();
                assertEquals("It should only fire notification for STATUS_WITH_PORT",
                             ApplicationState.STATUS_WITH_PORT, onChangeParams.state);
            });
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            // STEP 3. somehow, the peer send only the STATUS in the update.
            proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);
            proposedRemoteState.addApplicationState(ApplicationState.STATUS, valueFactory.normal(Collections.singletonList(token)));
            stateChangeListener.setOnChangeVerifier(onChangeParams -> {
                notificationCount.getAndIncrement();
                fail("It should not fire notification for STATUS");
            });
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));

            assertEquals("Expect exact 2 notifications with the test setup",
                         2, notificationCount.get());
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
            if (stateChangeListener != null)
                Gossiper.instance.unregister(stateChangeListener);
        }
    }

    @Test
    public void testHeartbeatsOfQuarantinedEndpoint() throws UnknownHostException
    {
        VersionedValue.VersionedValueFactory valueFactory = new VersionedValue.VersionedValueFactory(partitioner);
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        InetAddressAndPort endpoint = hosts.get(1);
        List<Token> tokens = Collections.singletonList(endpointTokens.get(1));
        try
        {
            Gossiper.instance.injectApplicationState(endpoint, ApplicationState.STATUS_WITH_PORT, valueFactory.left(tokens, Gossiper.computeExpireTime()));
            Gossiper.instance.removeEndpoint(endpoint);
            assertFalse(isHeartbeat(endpoint, new HeartBeatState(1, VersionGenerator.getNextVersion())));
            assertFalse(isHeartbeat(endpoint, new HeartBeatState(2, 1)));

            // another node bootstraps with the same address
            Gossiper.instance.injectApplicationState(endpoint, ApplicationState.STATUS_WITH_PORT, valueFactory.bootstrapping(tokens));
            assertTrue(isHeartbeat(endpoint, new HeartBeatState(1, VersionGenerator.getNextVersion())));
            assertTrue(isHeartbeat(endpoint, new HeartBeatState(2, 1)));
        }
        finally
        {
            Gossiper.instance.endpointStateMap.clear();
            Gossiper.instance.clearQuarantinedEndpoints();
            FailureDetector.instance.remove(endpoint);
        }
    }

    private static boolean isHeartbeat(InetAddressAndPort endpoint, HeartBeatState remote)
    {
        FailureDetector.instance.remove(endpoint);
        Gossiper.instance.notifyFailureDetector(ImmutableMap.of(endpoint, new EndpointState(remote)));
        // lists the endpoints with their intervals between heartbeats
        return FailureDetector.instance.toString().contains(endpoint.toString());
    }

    @Test
    public void orderingComparator()
    {
        qt().forAll(epStateMapGen()).checkAssert(map -> {
            Comparator<Map.Entry<InetAddressAndPort, EndpointState>> comp = Gossiper.stateOrderMap();
            List<Map.Entry<InetAddressAndPort, EndpointState>> elements = new ArrayList<>(map.entrySet());
            for (int i = 0; i < elements.size(); i++)
            {
                for (int j = 0; j < elements.size(); j++)
                {
                    Map.Entry<InetAddressAndPort, EndpointState> e1 = elements.get(i);
                    boolean e1Bootstrapping = VersionedValue.BOOTSTRAPPING_STATUS.contains(Gossiper.getGossipStatus(e1.getValue()));
                    Map.Entry<InetAddressAndPort, EndpointState> e2 = elements.get(j);
                    boolean e2Bootstrapping = VersionedValue.BOOTSTRAPPING_STATUS.contains(Gossiper.getGossipStatus(e2.getValue()));
                    Ordering ordering = Ordering.compare(comp, e1, e2);

                    if (e1Bootstrapping == e2Bootstrapping)
                    {
                        // check generation
                        Ordering sub = Ordering.compare(e1.getValue().getHeartBeatState().getGeneration(), e2.getValue().getHeartBeatState().getGeneration());
                        if (sub == Ordering.EQ)
                        {
                            // check addressWPort
                            sub = Ordering.compare(e1.getKey(), e2.getKey());
                        }
                        Assertions.assertThat(ordering)
                                  .describedAs("Both elements bootstrap check were equal: %s == %s", e1Bootstrapping, e2Bootstrapping)
                                  .isEqualTo(sub);
                    }
                    else if (e1Bootstrapping)
                    {
                        Assertions.assertThat(ordering).isEqualTo(Ordering.GT);
                    }
                    else
                    {
                        Assertions.assertThat(ordering).isEqualTo(Ordering.LT);
                    }
                }
            }
        });
    }

    enum Ordering
    {
        LT, EQ, GT;

        static <T> Ordering compare(Comparator<T> comparator, T a, T b)
        {
            int rc = comparator.compare(a, b);
            if (rc < 0) return LT;
            if (rc == 0) return EQ;
            return GT;
        }

        static <T extends Comparable<T>> Ordering compare(T a, T b)
        {
            return compare(Comparator.naturalOrder(), a, b);
        }
    }

    private static Gen<Map<InetAddressAndPort, EndpointState>> epStateMapGen()
    {
        Gen<InetAddressAndPort> addressAndPorts = CassandraGenerators.INET_ADDRESS_AND_PORT_GEN;
        Gen<EndpointState> states = CassandraGenerators.endpointStates();
        Constraint sizeGen = Constraint.between(2, 10);
        Gen<Map<InetAddressAndPort, EndpointState>> mapGen = rs -> {
            int size = Math.toIntExact(rs.next(sizeGen));
            Map<InetAddressAndPort, EndpointState> map = Maps.newHashMapWithExpectedSize(size);
            for (int i = 0; i < size; i++)
            {
                while (true)
                {
                    InetAddressAndPort address = addressAndPorts.generate(rs);
                    if (map.containsKey(address)) continue;
                    map.put(address, states.generate(rs));
                    break;
                }
            }
            return map;
        };
        return mapGen;
    }

    static class SimpleStateChangeListener implements IEndpointStateChangeSubscriber
    {
        static class OnChangeParams
        {
            InetAddressAndPort endpoint;
            ApplicationState state;
            VersionedValue value;

            OnChangeParams(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
            {
                this.endpoint = endpoint;
                this.state = state;
                this.value = value;
            }
        }

        private volatile Consumer<OnChangeParams> onChangeVerifier;

        public void setOnChangeVerifier(Consumer<OnChangeParams> verifier)
        {
            onChangeVerifier = verifier;
        }

        public void onJoin(InetAddressAndPort endpoint, EndpointState epState) {}
        public void beforeChange(InetAddressAndPort endpoint, EndpointState currentState, ApplicationState newStateKey, VersionedValue newValue) {}
        public void onAlive(InetAddressAndPort endpoint, EndpointState state) {}
        public void onDead(InetAddressAndPort endpoint, EndpointState state) {}
        public void onRemove(InetAddressAndPort endpoint) {}
        public void onRestart(InetAddressAndPort endpoint, EndpointState state) {}

        public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
        {
            onChangeVerifier.accept(new OnChangeParams(endpoint, state, value));
        }
    }

    static class TestSeedProvider implements SeedProvider
    {
        private List<InetAddressAndPort> seeds;

        TestSeedProvider(List<InetAddressAndPort> seeds)
        {
            this.seeds = seeds;
        }

        @Override
        public List<InetAddressAndPort> getSeeds()
        {
            return seeds;
        }
    }

    // A seed provider for testing which throws assertion errors when queried
    static class ErrorSeedProvider implements SeedProvider
    {
        @Override
        public List<InetAddressAndPort> getSeeds()
        {
            assert(false);
            return new ArrayList<>();
        }
    }

    @Test
    public void testSilentBootstrappingNodeKeptLongerInGossipMode() throws UnknownHostException
    {
        InetAddressAndPort joining = InetAddressAndPort.getByName("127.0.0.12");
        InetAddressAndPort registered = InetAddressAndPort.getByName("127.0.0.13");
        Token token = partitioner.getRandomToken();
        VersionedValueFactory values = new VersionedValueFactory(partitioner);
        EndpointState joiningState = nodeState(UUID.randomUUID());
        joiningState.addApplicationState(ApplicationState.TOKENS, values.tokens(Collections.singleton(token)));
        joiningState.addApplicationState(ApplicationState.STATUS_WITH_PORT, values.bootstrapping(Collections.singleton(token)));
        EndpointState registeredState = nodeState(UUID.randomUUID());
        Map<InetAddressAndPort, EndpointState> states = ImmutableMap.of(joining, joiningState, registered, registeredState);
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(partitioner).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        log.unsafeSetCommittedFromGossip(GossipHelper.fromEndpointStates(states, partitioner, DistributedSchema.empty()));
        try
        {
            // silent for longer than a fat client may be, not as long as a bootstrapping node may be
            long silence = TimeUnit.MILLISECONDS.toNanos(Gossiper.QUARANTINE_DELAY);
            for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
            {
                entry.getValue().unsafeSetUpdateTimestamp(nanoTime() - silence);
                Gossiper.instance.endpointStateMap.put(entry.getKey(), entry.getValue());
            }
            Gossiper.instance.doStatusCheck();
            assertNotNull(Gossiper.instance.getEndpointStateForEndpoint(joining));
            assertNull(Gossiper.instance.getEndpointStateForEndpoint(registered));
        }
        finally
        {
            Gossiper.instance.endpointStateMap.clear();
            Gossiper.instance.clearQuarantinedEndpoints();
        }
    }

    private EndpointState nodeState(UUID hostId)
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.HOST_ID, factory.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, factory.datacenter("dc1"));
        state.addApplicationState(ApplicationState.RACK, factory.rack("rack1"));
        return state;
    }

    @Test
    public void testShutdownMarksNodeAsDead() throws UnknownHostException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);

            EndpointState initialRemoteState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);
            HeartBeatState initialRemoteHeartBeat = initialRemoteState.getHeartBeatState();

            // Util.initGossipTokens should have initialized remoteHost's HeartBeatState's generation to 1
            assertEquals(initialRemoteHeartBeat.getGeneration(), 1);

            VersionedValueFactory factory = new VersionedValueFactory(null);
            HeartBeatState proposedRemoteHeartBeat = new HeartBeatState(initialRemoteHeartBeat.getGeneration() + Gossiper.MAX_GENERATION_DIFFERENCE + 1);
            EndpointState proposedRemoteState = new EndpointState(proposedRemoteHeartBeat);
            proposedRemoteState.addApplicationState(ApplicationState.STATUS_WITH_PORT, factory.shutdown(true));

            assertTrue(Gossiper.instance.isAlive(remoteHostAddress));
            Gossiper.instance.applyStateLocally(ImmutableMap.of(remoteHostAddress, proposedRemoteState));
            assertFalse(Gossiper.instance.isAlive(remoteHostAddress));
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
        }

    }

    @Test
    public void testEchoSentAgainAfterFailure() throws UnknownHostException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        InetAddressAndPort remote = hosts.get(1);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(remote);
        try (EchoCapture echoes = new EchoCapture(remote, state))
        {
            Runnable gossipFromRemote = gossipFrom(remote, state.getHeartBeatState().getGeneration());

            gossipFromRemote.run();
            assertEquals(1, echoes.size());

            // the echo request expires unanswered; onFailure runs asynchronously, so gossip until a new echo is sent
            MessagingService.instance().callbacks.onExpired(echoes.get(0), remote);
            Util.spinAssertEquals(2, () -> {
                gossipFromRemote.run();
                return echoes.size();
            }, 10);
        }
    }

    @Test
    public void testLateEchoFailureKeepsNewerEchoForSameState() throws UnknownHostException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        InetAddressAndPort remote = hosts.get(1);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(remote);
        try (EchoCapture echoes = new EchoCapture(remote, state))
        {
            Runnable gossipFromRemote = gossipFrom(remote, state.getHeartBeatState().getGeneration());

            gossipFromRemote.run();
            // marking the node dead again drops the pending echo, the next gossip sends a new one for the same state
            Gossiper.instance.markDead(remote, state);
            gossipFromRemote.run();
            assertEquals(2, echoes.size());

            assertLateFailureKeepsNewerEcho(remote, echoes, gossipFromRemote);
        }
    }

    @Test
    public void testLateEchoFailureKeepsNewerEchoForNewGeneration() throws UnknownHostException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        InetAddressAndPort remote = hosts.get(1);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(remote);
        try (EchoCapture echoes = new EchoCapture(remote, state))
        {
            int generation = state.getHeartBeatState().getGeneration();

            gossipFrom(remote, generation).run();
            // the node restarts: a new state replaces the pending echo and a new echo is sent
            Runnable gossipFromRestarted = gossipFrom(remote, generation + 1);
            gossipFromRestarted.run();
            assertEquals(2, echoes.size());

            assertLateFailureKeepsNewerEcho(remote, echoes, gossipFromRestarted);
        }
    }

    /** Fails the first echo, then checks the second one is still pending and its response marks the node alive. */
    private static void assertLateFailureKeepsNewerEcho(InetAddressAndPort remote, EchoCapture echoes, Runnable gossip)
    {
        RequestCallbacks callbacks = MessagingService.instance().callbacks;
        RequestCallbacks.CallbackInfo first = callbacks.remove(echoes.get(0).id(), remote);
        assertNotNull(first);
        first.callback.onFailure(remote, RequestFailure.TIMEOUT);

        gossip.run();
        assertEquals(2, echoes.size());
        Message<?> second = echoes.get(1);
        callbacks.removeAndRespond(second.id(), remote, second.emptyResponse());
        assertTrue(Gossiper.instance.isAlive(remote));
    }

    /** Gossip from {@code remote} with the given generation and a heartbeat version higher than the initial one. */
    private static Runnable gossipFrom(InetAddressAndPort remote, int generation)
    {
        HeartBeatState heartBeat = new HeartBeatState(generation, 1000);
        return () -> Gossiper.instance.applyStateLocally(ImmutableMap.of(remote, new EndpointState(heartBeat)));
    }

    /**
     * Marks {@code remote} dead, captures the echo requests sent to it and drops all outbound messages. On close,
     * removes the sink and the callbacks of the captured echoes, and clears the gossip state.
     */
    private static final class EchoCapture implements AutoCloseable
    {
        private final InetAddressAndPort remote;
        private final List<Message<?>> echoes = new CopyOnWriteArrayList<>();
        private final OutboundSink.Filter sink;

        private EchoCapture(InetAddressAndPort remote, EndpointState state)
        {
            this.remote = remote;
            sink = (message, to, type) -> {
                if (message.verb() == Verb.ECHO_REQ && to.equals(remote))
                    echoes.add(message);
                return false;
            };
            MessagingService.instance().outboundSink.add(sink);
            Gossiper.instance.markDead(remote, state);
        }

        private int size()
        {
            return echoes.size();
        }

        private Message<?> get(int i)
        {
            return echoes.get(i);
        }

        @Override
        public void close()
        {
            MessagingService.instance().outboundSink.remove(sink);
            for (Message<?> echo : echoes)
                MessagingService.instance().callbacks.remove(echo.id(), remote);
            Gossiper.instance.clearUnsafe();
        }
    }

    @Test
    public void testShutdownStateIsWiredToNodes() throws UnknownHostException
    {
        Util.initGossipTokens(partitioner, endpointTokens, hosts, hostIds, 2);
        for (InetAddressAndPort host : hosts)
            ClusterMetadataTestHelper.register(host);
        try
        {
            InetAddressAndPort remoteHostAddress = hosts.get(1);
            EndpointState initialRemoteState = Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress);

            UUID schemaAtShutdown = UUID.randomUUID();
            EndpointState shutdownState = new EndpointState(new HeartBeatState(initialRemoteState.getHeartBeatState().getGeneration()));
            shutdownState.addApplicationState(ApplicationState.STATUS_WITH_PORT, factory.shutdown(true));
            shutdownState.addApplicationState(ApplicationState.SCHEMA, factory.schema(schemaAtShutdown));
            Gossiper.instance.markAsShutdown(remoteHostAddress, shutdownState);

            assertFalse(Gossiper.instance.isAlive(remoteHostAddress));
            // the state from the shutdown message reaches Nodes...
            assertEquals(schemaAtShutdown, Nodes.getSchemaVersion(remoteHostAddress, null));

            // ...and so do later changes to it
            UUID laterSchema = UUID.randomUUID();
            Gossiper.instance.getEndpointStateForEndpoint(remoteHostAddress).addApplicationState(ApplicationState.SCHEMA, factory.schema(laterSchema));
            assertEquals(laterSchema, Nodes.getSchemaVersion(remoteHostAddress, null));

            // while the state it replaced no longer updates Nodes
            initialRemoteState.addApplicationState(ApplicationState.SCHEMA, factory.schema(UUID.randomUUID()));
            assertEquals(laterSchema, Nodes.getSchemaVersion(remoteHostAddress, null));
        }
        finally
        {
            // clean up the gossip states
            Gossiper.instance.endpointStateMap.clear();
        }
    }

    /**
     * {@link Gossiper#announceShutdown()} (used by a replacing node that gives up because it can't contact any seed)
     * must send a GOSSIP_SHUTDOWN that the verb's serializer accepts (see {@code Gossiper.shutdownMessage}).
     */
    @Test
    public void testAnnounceShutdownSendsGossipShutdownPayload() throws Exception
    {
        Gossiper.instance.start(0);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        Gossiper.instance.liveEndpoints.add(peer);
        List<Message<?>> sent = new CopyOnWriteArrayList<>();
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            if (message.verb() == Verb.GOSSIP_SHUTDOWN && to.equals(peer))
                sent.add(message);
            return false;
        });
        try (WithProperties properties = new WithProperties().set(SHUTDOWN_ANNOUNCE_DELAY_IN_MS, 0))
        {
            Gossiper.instance.announceShutdown();
        }
        finally
        {
            MessagingService.instance().outboundSink.clear();
            Gossiper.instance.liveEndpoints.remove(peer);
        }

        assertEquals(1, sent.size());
        Message<?> message = sent.get(0);
        assertTrue("payload: " + message.payload, message.payload instanceof GossipShutdown);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, MessagingService.current_version);
        }
    }
}
