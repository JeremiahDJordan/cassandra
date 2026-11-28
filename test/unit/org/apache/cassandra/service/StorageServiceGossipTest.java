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

package org.apache.cassandra.service;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsByRange;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.SystemReplicas;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/*
 * This class contains tests that were originally added to StorageServiceGossipTest in CC tickets. In C* 5.0 
 * testScheduledExecutorsShutdownOnDrain was added that calls StorageService.instance.drain(), which also shuts
 * down the executor used by the gossip stage and is needed for some of these CC tests. Not finding a way to
 * make these tests work after drain is called, it was easier to move them to a separate class.
 */
public class StorageServiceGossipTest
{
    public static final String KEYSPACE = "StorageServiceGossipTest";
    public static final String COLUMN_FAMILY = "StorageServiceGossipTestColumnFamily";
    static InetAddressAndPort aAddress;
    static InetAddressAndPort bAddress;
    static Token startToken;
    static Token endToken;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        CassandraRelevantProperties.TEST_ALLOW_LOCAL_STRATEGY.setBoolean(true);

        aAddress = InetAddressAndPort.getByName("127.0.0.1");
        bAddress = InetAddressAndPort.getByName("127.0.0.2");

        ServerTestUtils.prepareServerNoRegister();
        startToken = StorageService.instance.getTokenFactory().fromString("788");
        endToken = StorageService.instance.getTokenFactory().fromString("789");
        ServerTestUtils.registerLocal(Set.of(startToken, endToken));
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.local(),
                                    SchemaLoader.standardCFMD(KEYSPACE, COLUMN_FAMILY));
        ServerTestUtils.markCMS();
    }

    private static final Token threeToken = new RandomPartitioner.BigIntegerToken("3");
    private static final Token sixToken = new RandomPartitioner.BigIntegerToken("6");

    @Before
    public void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
        ServerTestUtils.resetCMS();

        CommitLog.instance.start();
        Nodes.peers().get().forEach(p -> Nodes.peers().remove(p.getPeerAddressAndPort(), false, true));
    }

    @Test
    public void testStreamCandidatesDontIncludeDeadNodes()
    {
        List<InetAddressAndPort> endpoints = Arrays.asList(aAddress, bAddress);

        RandomPartitioner partitioner = RandomPartitioner.instance;
        Util.joinNodeToRing(aAddress, threeToken, partitioner);
        Util.joinNodeToRing(bAddress, sixToken, partitioner);

        Replica liveReplica = SystemReplicas.getSystemReplica(aAddress);
        Replica deadReplica = SystemReplicas.getSystemReplica(bAddress);
        Util.markNodeAsDead(bAddress);

        EndpointsForRange result = StorageService.getStreamCandidates(endpoints);
        assertTrue("Live node should be in replica list", result.contains(liveReplica));
        assertFalse("Dead node should not be in replica list", result.contains(deadReplica));
    }

    @Test
    public void testTokensInLocalDC()
    {
        InetAddressAndPort localAddress = FBUtilities.getBroadcastAddressAndPort();

        EndpointsByRange endpointsByRange = StorageService.instance.getRangeToAddressMapInLocalDC(KEYSPACE);
        boolean rangeCoversEndpoint = endpointsByRange.get(new Range(startToken, endToken)).endpointList().contains(localAddress);
        assertTrue("Endpoint was not in EndpointsByRange", rangeCoversEndpoint);
    }

    private static class TestEndpointSubscriber implements IEndpointLifecycleSubscriber
    {
        private boolean sawUpCall = false;

        @Override
        public void onJoinCluster(InetAddressAndPort endpoint) {}

        @Override
        public void onLeaveCluster(InetAddressAndPort endpoint) {}

        @Override
        public void onMove(InetAddressAndPort endpoint)  {}

        @Override
        public void onDown(InetAddressAndPort endpoint) {}

        @Override
        public void onUp(InetAddressAndPort endpoint)
        {
            sawUpCall = true;
        }

        public boolean upCalled()
        {
            return sawUpCall;
        }

        public void reset()
        {
            sawUpCall = false;
        }
    }

    @Test
    public void testOnJoinNotifiesNetVersionBeforeSchema() throws UnknownHostException
    {
        StorageService ss = StorageService.instance;
        InetAddressAndPort node = InetAddressAndPort.getByName("127.0.0.202");
        EndpointState epState = new EndpointState(HeartBeatState.empty());
        epState.addApplicationState(ApplicationState.SCHEMA, ss.valueFactory.schema(UUID.randomUUID()));
        epState.addApplicationState(ApplicationState.NET_VERSION, ss.valueFactory.networkVersion());

        List<ApplicationState> notified = new ArrayList<>();
        IEndpointStateChangeSubscriber subscriber = new IEndpointStateChangeSubscriber()
        {
            @Override
            public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
            {
                if (endpoint.equals(node) && (state == ApplicationState.NET_VERSION || state == ApplicationState.SCHEMA))
                    notified.add(state);
            }
        };
        Gossiper.instance.register(subscriber);
        try
        {
            ss.onJoin(node, epState);
        }
        finally
        {
            Gossiper.instance.unregister(subscriber);
        }
        assertEquals(Arrays.asList(ApplicationState.NET_VERSION, ApplicationState.SCHEMA), notified);
    }

    @Test
    public void testUpNotifications() throws UnknownHostException
    {
        StorageService ss = StorageService.instance;
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        TestEndpointSubscriber subscriber = new TestEndpointSubscriber();
        ss.register(subscriber);
        InetAddressAndPort liveNode = InetAddressAndPort.getByName("127.0.0.200");
        Token token = ss.getTokenFactory().fromString("200");
        ClusterMetadataTestHelper.addEndpoint(liveNode, token);
        Gossiper.instance.initializeNodeUnsafe(liveNode, ClusterMetadata.current().directory.peerId(liveNode).toUUID(), 1);
        Gossiper.instance.injectApplicationState(liveNode, ApplicationState.RPC_READY, new VersionedValue.VersionedValueFactory(partitioner).rpcReady(true));

        assertTrue("liveNode was not member of ring", isMember(liveNode));
        ss.onAlive(liveNode, null);
        assertTrue("onUp() notification never called", subscriber.upCalled());

        subscriber.reset();

        InetAddressAndPort deadNode = InetAddressAndPort.getByName("127.0.0.201");
        assertFalse("deadNode was member of ring but shouldn't be", isMember(deadNode));
        ss.onAlive(deadNode, null);
        assertFalse("onUp() notification should not have been called", subscriber.upCalled());
    }

    private static boolean isMember(InetAddressAndPort endpoint)
    {
        return ClusterMetadata.current().directory.allJoinedEndpoints().contains(endpoint);
    }

    @Test
    public void testTokenOwnership() throws UnknownHostException
    {
        StorageService ss = StorageService.instance;

        Map<InetAddress, Float> map =  ss.getOwnership();
        List<Float> ownershipList = map.values().stream().collect(Collectors.toList());
        List<Float> singleValueList = Arrays.asList(Float.valueOf(1.0f));
        assertEquals("Only node in the ring should own all tokens", singleValueList, ownershipList);
    }
}
