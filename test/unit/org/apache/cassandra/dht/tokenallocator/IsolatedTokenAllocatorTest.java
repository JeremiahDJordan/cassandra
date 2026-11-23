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

package org.apache.cassandra.dht.tokenallocator;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class IsolatedTokenAllocatorTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        DatabaseDescriptor.getRawConfig().num_tokens = 8;
    }

    @Before
    public void resetClusterMetadata()
    {
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(ClusterMetadataTestHelper.syncInstanceForTest());
        ClusterMetadataService.instance().log().unsafeBootstrapForTesting(FBUtilities.getBroadcastAddressAndPort());
    }

    // This test ensures that as we increase shards, we maintain the invariant that lower level splits are
    // always higher level splits.
    @Test
    public void testTokenAllocationForSingleNode() throws UnknownHostException
    {
        var networkTopology = new NetworkTopologyStrategy("0", Map.of());

        var dc = DatabaseDescriptor.getLocator().local().datacenter;
        // Initialize the token metadata with 8 nodes
        var tokens = generateFakeEndpoints(networkTopology, 1, 1, 8, dc, "0");
        tokens.sort(Token::compareTo);

        var nodeTokens = ClusterMetadata.current().tokenMap.tokens();
        assertEquals(8, nodeTokens.size());
        assertArrayEquals(nodeTokens.toArray(), tokens.toArray());

        // Inductively demonstrate that each higher level split contains all the previous splits.
        List<Token> previousTokens = List.of();
        for (int i = 1; i < 256; i++)
        {
            var newTokens = IsolatedTokenAllocator.allocateTokens(i, networkTopology);
            assertEquals(i, newTokens.size());
            assertTrue(newTokens.containsAll(previousTokens));
            // The original 8 tokens must not be in the "new" tokens
            assertTrue(newTokens.stream().noneMatch(nodeTokens::contains));
            previousTokens = newTokens;
        }
    }

    // Test confirms that the IsolatedTokenAllocator generates token splits in the same way that we generate new
    // tokens for added nodes.
    @Test
    public void testTokenAllocationForMultipleNodesOneRack() throws UnknownHostException
    {
        var networkTopology = new NetworkTopologyStrategy("0", Map.of());

        var dc = DatabaseDescriptor.getLocator().local().datacenter;

        // Add the first node
        var tokens1 = generateFakeEndpoints(networkTopology, 1, 1, 8, dc, "0");
        // Generate the next set of tokens
        var nextTokens = IsolatedTokenAllocator.allocateTokens(8, networkTopology);
        // The newTokens should not include any tokens from tokens1
        assertTrue(nextTokens.stream().noneMatch(tokens1::contains));
        // We expect the newly added tokens to contain the splits defined in nextTokens
        var tokens2 = generateFakeEndpoints(networkTopology, 2, 2, 8, dc, "0");
        // tokens2 should contain nextTokens
        assertTrue(tokens2.containsAll(nextTokens));

        // Confirm for next 24 tokens (3 nodes worth)
        nextTokens = IsolatedTokenAllocator.allocateTokens(24, networkTopology);
        assertEquals(24, nextTokens.size());
        var tokens345 = generateFakeEndpoints(networkTopology, 3, 5, 8, dc, "0");
        assertTrue(tokens345.containsAll(nextTokens));
    }

    // Test confirms that the IsolatedTokenAllocator generates token splits in the same way that we generate new
    // tokens for added nodes.
    @Test
    public void testTokenAllocationForMultiNodeMultiRack() throws UnknownHostException
    {
        var dc = DatabaseDescriptor.getLocator().local().datacenter;
        var rf = Map.of(dc, "3");
        var networkTopology = new NetworkTopologyStrategy("0", rf);


        var existingTokens = new ArrayList<>();
        // Set up 1 node in each of 3 racks
        for (int i = 0; i < 3; i++)
           existingTokens.addAll(generateFakeEndpoints(networkTopology, 1, 1, 8, dc, Integer.toString(i)));

        // Generate the next set of tokens
        var nextTokens = IsolatedTokenAllocator.allocateTokens(16, networkTopology);
        // The nextTokens should not include any tokens from existingTokens
        assertTrue(nextTokens.stream().noneMatch(existingTokens::contains));
        var newlyAddedTokens = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            newlyAddedTokens.addAll(generateFakeEndpoints(networkTopology, 2, 3, 8, dc, Integer.toString(i)));
        assertTrue(newlyAddedTokens.containsAll(nextTokens));
    }

    // Generates endpoints and joins them to the cluster metadata.
    private List<Token> generateFakeEndpoints(AbstractReplicationStrategy rs, int firstNodeId, int lastNodId, int vnodes, String dc, String rack) throws UnknownHostException
    {
        System.out.printf("Adding nodes %d through %d to dc=%s, rack=%s.%n", firstNodeId, lastNodId, dc, rack);
        var result = new ArrayList<Token>();
        for (int i = firstNodeId; i <= lastNodId; i++)
        {
            // leave .1 for myEndpoint
            InetAddressAndPort addr = InetAddressAndPort.getByName("127.0." + rack + '.' + (i + 1));
            ClusterMetadataTestHelper.register(addr, dc, rack);
            var tokens = TokenAllocation.allocateTokens(ClusterMetadata.current(), rs, addr, vnodes);
            ClusterMetadataTestHelper.join(addr, tokens);
            result.addAll(tokens);
        }
        return result;
    }
}
