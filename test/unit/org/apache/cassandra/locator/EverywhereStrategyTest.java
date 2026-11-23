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

package org.apache.cassandra.locator;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import com.google.common.collect.Sets;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class EverywhereStrategyTest
{
    private static final String KEYSPACE = "keyspace";

    private final Random random = new Random();

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Before
    public void resetClusterMetadata()
    {
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(ClusterMetadataTestHelper.syncInstanceForTest());
        ClusterMetadataService.instance().log().unsafeBootstrapForTesting(FBUtilities.getBroadcastAddressAndPort());
    }

    @Test
    public void allRingMembersAreReplicas() throws Throwable
    {
        populateRing(3, 1);

        EverywhereStrategy strategy = createStrategy();

        assertAllNodesCoverFullRing(strategy, ClusterMetadata.current());
    }

    @Test
    public void allRingMembersAreReplicasWithvnodes() throws Throwable
    {
        populateRing(5, 8);

        EverywhereStrategy strategy = createStrategy();

        assertAllNodesCoverFullRing(strategy, ClusterMetadata.current());
    }

    @Test
    public void bootstrappingNodesAreNotIncludedAsReplicas() throws Throwable
    {
        populateRing(3, 1);

        startBootstrap(InetAddressAndPort.getByName("127.0.0.4"));

        EverywhereStrategy strategy = createStrategy();

        assertAllNodesCoverFullRing(strategy, ClusterMetadata.current());
    }

    @Test
    public void leavingNodesDoNotAddPendingRanges() throws Throwable
    {
        populateRing(3, 1);
        ClusterMetadataTestHelper.createKeyspace(KEYSPACE, KeyspaceParams.everywhere());
        InetAddressAndPort leavingEndpoint = ringMembers(ClusterMetadata.current()).iterator().next();
        // forced: the replication factor check of PrepareLeave counts every ring member for EverywhereStrategy
        ClusterMetadataTestHelper.lazyLeave(leavingEndpoint, true).prepareLeave().startLeave();

        ClusterMetadata metadata = ClusterMetadata.current();
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaceMetadata(KEYSPACE);
        for (Token token : metadata.tokenMap.tokens())
            assertTrue("pending endpoints must be empty", metadata.pendingEndpointsFor(keyspace, token).get().isEmpty());
    }

    @Test
    public void bootstrapNodesNeedFullRingOnPendingRangesCalculation() throws Throwable
    {
        populateRing(3, 1);
        ClusterMetadataTestHelper.createKeyspace(KEYSPACE, KeyspaceParams.everywhere());

        InetAddressAndPort bootstrapNode = InetAddressAndPort.getByName("127.0.0.4");
        startBootstrap(bootstrapNode);

        ClusterMetadata metadata = ClusterMetadata.current();
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaceMetadata(KEYSPACE);
        for (Token token : metadata.tokenMap.tokens())
        {
            EndpointsForToken pendingNodes = metadata.pendingEndpointsFor(keyspace, token).get();
            // only the bootstrap node has pending ranges
            assertEquals(1, pendingNodes.size());
            assertTrue(pendingNodes.endpoints().contains(bootstrapNode));
        }

        List<Range<Token>> normalizedRanges = Range.normalize(metadata.writeRanges(keyspace, bootstrapNode).ranges());
        assertEquals(1, normalizedRanges.size());
        Range<Token> tokenRange = normalizedRanges.get(0);
        // it must cover all ranges
        assertEquals(tokenRange.left, tokenRange.right);
    }

    @Test
    public void allRingMembersContributeToReplicationFactor() throws Throwable
    {
        populateRing(10, 5);

        EverywhereStrategy strategy = createStrategy();

        assertEquals(10, strategy.getReplicationFactor().fullReplicas);
        assertEquals(10, strategy.getReplicationFactor().allReplicas);
    }

    @Test
    public void noRecognizedOptions() throws Throwable
    {
        populateRing(10, 5);

        EverywhereStrategy strategy = createStrategy();

        assertTrue("EverywhereStrategy should have no options", strategy.recognizedOptions(ClusterMetadata.current()).isEmpty());
    }

    private EverywhereStrategy createStrategy()
    {
        return new EverywhereStrategy(KEYSPACE, Collections.emptyMap());
    }

    private void populateRing(int nodeCount, int tokens) throws UnknownHostException
    {
        for (int i = 1; i <= nodeCount; i++)
        {
            InetAddress byName = InetAddress.getByName(String.format("127.0.0.%d", i));
            Set<Token> nodeTokens = new HashSet<>();
            while (nodeTokens.size() < tokens)
                nodeTokens.add(getRandomToken());
            ClusterMetadataTestHelper.addEndpoint(InetAddressAndPort.getByAddress(byName), nodeTokens);
        }
    }

    private void startBootstrap(InetAddressAndPort endpoint)
    {
        ClusterMetadataTestHelper.register(endpoint);
        ClusterMetadataTestHelper.lazyJoin(endpoint, getRandomToken()).prepareJoin().startJoin();
    }

    private static Set<InetAddressAndPort> ringMembers(ClusterMetadata metadata)
    {
        Set<InetAddressAndPort> members = new HashSet<>();
        for (Token token : metadata.tokenMap.tokens())
            members.add(metadata.directory.endpoint(metadata.tokenMap.owner(token)));
        return members;
    }

    private void assertAllNodesCoverFullRing(AbstractReplicationStrategy strategy, ClusterMetadata metadata)
    {
        Set<InetAddressAndPort> ringMembers = ringMembers(metadata);
        for (Token ringToken : metadata.tokenMap.tokens())
        {
            EndpointsForRange endpointsForRange = strategy.calculateNaturalReplicas(ringToken, metadata);
            assertEquals(ringMembers.size(), endpointsForRange.size());
            assertEquals(ringMembers, Sets.newHashSet(endpointsForRange.endpoints()));
        }
    }

    private Token getRandomToken()
    {
        return Murmur3Partitioner.instance.getRandomToken(random);
    }
}
