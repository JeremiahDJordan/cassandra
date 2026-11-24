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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;

import org.apache.commons.math3.stat.descriptive.SummaryStatistics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Location;

/**
 * A utility class that allocates additional tokens for a given {@link AbstractReplicationStrategy} by creating mock
 * nodes and then allocating tokens for them. The source metadata and replication strategy are not modified. This
 * class relies on the detail that the allocation of new tokens for bootstrapping nodes is deterministic.
 */
public class IsolatedTokenAllocator
{
    private static final Logger logger = LoggerFactory.getLogger(IsolatedTokenAllocator.class);

    public static List<Token> allocateTokens(int additionalSplits, AbstractReplicationStrategy source)
    {
        Preconditions.checkArgument(additionalSplits > 0, "additionalSplits must be greater than zero");
        Preconditions.checkNotNull(source);

        List<Token> allocatedTokens = new ArrayList<>();
        ClusterMetadata metadata = ClusterMetadata.current();
        QuietAllocator allocator = new QuietAllocator(metadata, source);

        // Distribute nodes among the racks in round-robin fashion in the order the user is supposed to start them.
        String localDc = metadata.locator.local().datacenter;
        // Get a list to consistently iterate over the racks as we allocate nodes.
        Multimap<String, InetAddressAndPort> localRacks = metadata.directory.datacenterRacks(localDc);
        assert localRacks != null && !localRacks.isEmpty() : "No racks found for local datacenter " + localDc;
        // Because we have RF=racks, we do not need to worry about the order of the racks. If we wnat to make anything
        // else work, we probably need to know the order of the racks here to ensure we do it the same way each time.
        // Issues could arise where we allocate a token for one rack, but that isn't the rack
        // that bootstraps a new node next.
        var racks = Iterators.cycle(localRacks.keySet());
        int nodeId = 0;
        while (allocatedTokens.size() < additionalSplits)
        {
            // Allocate tokens for current node, distributing tokens round-robin among the racks.
            var newTokens = allocator.allocateTokensForNode(nodeId, localDc, racks.next());
            int remainingTokensNeeded = additionalSplits - allocatedTokens.size();
            if (newTokens.size() > remainingTokensNeeded)
            {
                var iter = newTokens.iterator();
                for (int i = 0; i < remainingTokensNeeded; i++)
                    allocatedTokens.add(iter.next());
                return allocatedTokens;
            }
            else
            {
                allocatedTokens.addAll(newTokens);
            }
            nodeId++;
        }
        return allocatedTokens;
    }

    /**
     * A token allocator that registers its mock nodes in its own copy of the cluster metadata, so that added nodes
     * are not communicated to the rest of the system.
     */
    private static class QuietAllocator
    {
        private final TokenAllocation allocation;
        private final Map<String, SummaryStatistics> lastCheckPoint = Maps.newHashMap();

        private QuietAllocator(ClusterMetadata metadata, AbstractReplicationStrategy rs)
        {
            this.allocation = TokenAllocation.create(metadata, rs, DatabaseDescriptor.getNumTokens());
        }

        private Collection<Token> allocateTokensForNode(int nodeId, String datacenter, String rackId)
        {
            // Register the mock node in the allocation's metadata to inform token allocation
            InetAddressAndPort fakeNodeAddressAndPort = getLoopbackAddressWithPort(nodeId);
            allocation.addNodeToMetadata(fakeNodeAddressAndPort, new Location(datacenter, rackId));

            // Allocate tokens
            Collection<Token> tokens = allocation.allocate(fakeNodeAddressAndPort);

            // Validate ownership stats
            validateAllocation(nodeId, datacenter, rackId);

            return tokens;
        }

        private void validateAllocation(int nodeId, String datacenter, String rackId)
        {
            SummaryStatistics newOwnership = allocation.getAllocationRingOwnership(datacenter, rackId);
            SummaryStatistics oldOwnership = lastCheckPoint.put(rackId, newOwnership);
            if (oldOwnership != null)
                logger.debug(String.format("Replicated node load in rack=%s before allocating node %d: %s.", rackId, nodeId,
                                           TokenAllocation.statToString(oldOwnership)));
            logger.debug(String.format("Replicated node load in rack=%s after allocating node %d: %s.", rackId, nodeId,
                                       TokenAllocation.statToString(newOwnership)));
            if (oldOwnership != null && oldOwnership.getStandardDeviation() != 0.0)
            {
                double stdDevGrowth = newOwnership.getStandardDeviation() - oldOwnership.getStandardDeviation();
                if (stdDevGrowth > TokenAllocation.WARN_STDEV_GROWTH)
                {
                    logger.warn(String.format("Growth of %.2f%% in token ownership standard deviation after allocating node %d on rack %s above warning threshold of %d%%",
                                              stdDevGrowth * 100, nodeId, rackId, (int)(TokenAllocation.WARN_STDEV_GROWTH * 100)));
                }
            }
        }
    }

    private static InetAddressAndPort getLoopbackAddressWithPort(int port)
    {
        try
        {
            return InetAddressAndPort.getByAddressOverrideDefaults(InetAddress.getByName("127.0.0.1"), port);
        }
        catch (UnknownHostException e)
        {
            throw new IllegalStateException("Unexpected UnknownHostException", e);
        }
    }
}
