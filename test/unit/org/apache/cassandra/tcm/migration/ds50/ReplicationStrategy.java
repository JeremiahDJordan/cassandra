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
package org.apache.cassandra.tcm.migration.ds50;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Multimap;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EverywhereStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.RangesByEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection.Builder.Conflict;
import org.apache.cassandra.locator.ReplicationFactor;
import org.apache.cassandra.locator.SimpleStrategy;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.utils.Pair;

/**
 * DataStax 5.0's replica calculation over {@link TokenMetadata} ({@code 31ed944dafe}): the {@code TokenMetadata}
 * methods of {@code AbstractReplicationStrategy}, and {@code calculateNaturalReplicas} of {@code SimpleStrategy},
 * {@code NetworkTopologyStrategy} (with the snitch's default {@code acceptsNodesFromSameRack}, without validating the
 * replication factor) and {@code EverywhereStrategy}.
 */
public abstract class ReplicationStrategy
{
    public abstract EndpointsForRange calculateNaturalReplicas(Token searchToken, TokenMetadata tokenMetadata);

    public static ReplicationStrategy of(ReplicationParams params)
    {
        if (params.klass == SimpleStrategy.class)
            return new Simple(ReplicationFactor.fromString(params.options.get(SimpleStrategy.REPLICATION_FACTOR)));
        if (params.klass == NetworkTopologyStrategy.class)
            return new NetworkTopology(params.options);
        if (params.klass == EverywhereStrategy.class)
            return new Everywhere();
        throw new IllegalArgumentException("No DataStax 5.0 reference for " + params);
    }

    public RangesByEndpoint getAddressReplicas(TokenMetadata metadata)
    {
        RangesByEndpoint.Builder map = new RangesByEndpoint.Builder();

        for (Token token : metadata.sortedTokens())
        {
            Range<Token> range = metadata.getPrimaryRangesFor(List.of(token)).iterator().next();
            for (Replica replica : calculateNaturalReplicas(token, metadata))
            {
                Preconditions.checkState(range.equals(replica.range()));
                map.put(replica.endpoint(), replica);
            }
        }

        return map.build();
    }

    public RangesAtEndpoint getAddressReplicas(TokenMetadata metadata, InetAddressAndPort endpoint)
    {
        RangesAtEndpoint.Builder builder = RangesAtEndpoint.builder(endpoint);
        for (Token token : metadata.sortedTokens())
        {
            Range<Token> range = metadata.getPrimaryRangesFor(List.of(token)).iterator().next();
            Replica replica = calculateNaturalReplicas(token, metadata)
                    .byEndpoint().get(endpoint);
            if (replica != null)
            {
                Preconditions.checkState(range.equals(replica.range()));
                builder.add(replica, Conflict.DUPLICATE);
            }
        }
        return builder.build();
    }

    public static class Simple extends ReplicationStrategy
    {
        private final ReplicationFactor rf;

        public Simple(ReplicationFactor rf)
        {
            this.rf = rf;
        }

        @Override
        public EndpointsForRange calculateNaturalReplicas(Token token, TokenMetadata metadata)
        {
            ArrayList<Token> ring = metadata.sortedTokens();
            if (ring.isEmpty())
                return EndpointsForRange.empty(new Range<>(metadata.partitioner.getMinimumToken(), metadata.partitioner.getMinimumToken()));

            Token replicaEnd = TokenMetadata.firstToken(ring, token);
            Token replicaStart = metadata.getPredecessor(replicaEnd);
            Range<Token> replicaRange = new Range<>(replicaStart, replicaEnd);
            Iterator<Token> iter = TokenMetadata.ringIterator(ring, token, false);

            EndpointsForRange.Builder replicas = new EndpointsForRange.Builder(replicaRange, rf.allReplicas);

            // Add the token at the index by default
            while (replicas.size() < rf.allReplicas && iter.hasNext())
            {
                Token tk = iter.next();
                InetAddressAndPort ep = metadata.getEndpoint(tk);
                if (!replicas.endpoints().contains(ep))
                    replicas.add(new Replica(ep, replicaRange, replicas.size() < rf.fullReplicas));
            }

            return replicas.build();
        }
    }

    public static class NetworkTopology extends ReplicationStrategy
    {
        private final Map<String, ReplicationFactor> datacenters;

        public NetworkTopology(Map<String, String> configOptions)
        {
            Map<String, ReplicationFactor> newDatacenters = new HashMap<>();
            for (Map.Entry<String, String> entry : configOptions.entrySet())
                newDatacenters.put(entry.getKey(), ReplicationFactor.fromString(entry.getValue()));
            datacenters = Collections.unmodifiableMap(newDatacenters);
        }

        /**
         * Endpoint adder applying the replication rules for a given DC.
         */
        private static final class DatacenterEndpoints
        {
            /** List accepted endpoints get pushed into. */
            EndpointsForRange.Builder replicas;

            /**
             * Racks encountered so far. Replicas are put into separate racks while possible.
             * For efficiency the set is shared between the instances, using the location pair (dc, rack) to make sure
             * clashing names aren't a problem.
             */
            Set<Pair<String, String>> racks;

            /** Number of replicas left to fill from this DC. */
            int rfLeft;
            int acceptableRackRepeats;
            int transients;

            DatacenterEndpoints(ReplicationFactor rf,
                                int rackCount,
                                int nodeCount,
                                EndpointsForRange.Builder replicas,
                                Set<Pair<String, String>> racks)
            {
                this.replicas = replicas;
                this.racks = racks;
                // If there aren't enough nodes in this DC to fill the RF, the number of nodes is the effective RF.
                this.rfLeft = Math.min(rf.allReplicas, nodeCount);
                // If there aren't enough racks in this DC to fill the RF, we'll still use at least one node from each rack,
                // and the difference is to be filled by the first encountered nodes.
                acceptableRackRepeats = rf.allReplicas - rackCount;

                // if we have fewer replicas than rf calls for, reduce transients accordingly
                int reduceTransients = rf.allReplicas - this.rfLeft;
                transients = Math.max(rf.transientReplicas() - reduceTransients, 0);
            }

            /**
             * Attempts to add an endpoint to the replicas for this datacenter, adding to the replicas set if successful.
             * Returns true if the endpoint was added, and this datacenter does not require further replicas.
             */
            boolean addEndpointAndCheckIfDone(InetAddressAndPort ep, Pair<String,String> location, Range<Token> replicatedRange)
            {
                if (done())
                    return false;

                if (replicas.endpoints().contains(ep))
                    // Cannot repeat a node.
                    return false;

                Replica replica = new Replica(ep, replicatedRange, rfLeft > transients);

                if (racks.add(location))
                {
                    // New rack.
                    --rfLeft;
                    replicas.add(replica, Conflict.NONE);
                    return done();
                }
                if (acceptableRackRepeats <= 0)
                    // There must be rfLeft distinct racks left, do not add any more rack repeats.
                    return false;

                replicas.add(replica, Conflict.NONE);
                // Added a node that is from an already met rack to match RF when there aren't enough racks.
                --acceptableRackRepeats;
                --rfLeft;
                return done();
            }

            boolean done()
            {
                assert rfLeft >= 0;
                return rfLeft == 0;
            }
        }

        /**
         * calculate endpoints in one pass through the tokens by tracking our progress in each DC.
         */
        @Override
        public EndpointsForRange calculateNaturalReplicas(Token searchToken, TokenMetadata tokenMetadata)
        {
            ArrayList<Token> sortedTokens = tokenMetadata.sortedTokens();
            // handle the case of an empty ring and return an empty EndpointsForRange
            if (sortedTokens.isEmpty())
                return EndpointsForRange.empty(new Range<>(tokenMetadata.partitioner.getMinimumToken(), tokenMetadata.partitioner.getMinimumToken()));

            // we want to preserve insertion order so that the first added endpoint becomes primary
            Token replicaEnd = TokenMetadata.firstToken(sortedTokens, searchToken);
            Token replicaStart = tokenMetadata.getPredecessor(replicaEnd);
            Range<Token> replicatedRange = new Range<>(replicaStart, replicaEnd);

            EndpointsForRange.Builder builder = new EndpointsForRange.Builder(replicatedRange);
            Set<Pair<String, String>> seenRacks = new HashSet<>();

            TokenMetadata.Topology topology = tokenMetadata.getTopology();
            // all endpoints in each DC, so we can check when we have exhausted all the members of a DC
            Multimap<String, InetAddressAndPort> allEndpoints = topology.getDatacenterEndpoints();
            // all racks in a DC so we can check when we have exhausted all racks in a DC
            Map<String, ImmutableMultimap<String, InetAddressAndPort>> racks = topology.getDatacenterRacks();
            assert !allEndpoints.isEmpty() && !racks.isEmpty() : "not aware of any cluster members";

            int dcsToFill = 0;
            Map<String, DatacenterEndpoints> dcs = new HashMap<>(datacenters.size() * 2);

            // Create a DatacenterEndpoints object for each non-empty DC.
            for (Map.Entry<String, ReplicationFactor> en : datacenters.entrySet())
            {
                String dc = en.getKey();
                ReplicationFactor rf = en.getValue();
                int nodeCount = sizeOrZero(allEndpoints.get(dc));

                if (rf.allReplicas <= 0 || nodeCount <= 0)
                    continue;

                DatacenterEndpoints dcEndpoints = new DatacenterEndpoints(rf, sizeOrZero(racks.get(dc)), nodeCount, builder, seenRacks);
                dcs.put(dc, dcEndpoints);
                ++dcsToFill;
            }

            Iterator<Token> tokenIter = TokenMetadata.ringIterator(sortedTokens, searchToken, false);
            while (dcsToFill > 0 && tokenIter.hasNext())
            {
                Token next = tokenIter.next();
                InetAddressAndPort ep = tokenMetadata.getEndpoint(next);
                Pair<String, String> location = topology.getLocation(ep);
                DatacenterEndpoints dcEndpoints = dcs.get(location.left);
                if (dcEndpoints != null && dcEndpoints.addEndpointAndCheckIfDone(ep, location, replicatedRange))
                    --dcsToFill;
            }
            return builder.build();
        }

        private int sizeOrZero(Multimap<?, ?> collection)
        {
            return collection != null ? collection.asMap().size() : 0;
        }

        private int sizeOrZero(Collection<?> collection)
        {
            return collection != null ? collection.size() : 0;
        }
    }

    public static class Everywhere extends ReplicationStrategy
    {
        @Override
        public EndpointsForRange calculateNaturalReplicas(Token searchToken, TokenMetadata tokenMetadata)
        {
            // Even if primary range repairs do not make a lot of sense for this strategy we want the behavior to be
            // correct if somebody use it.
            // Primary range repair expect the first endpoint of the list to be the primary range owner.
            Set<Replica> replicas = new LinkedHashSet<>();
            Iterator<Token> iter = TokenMetadata.ringIterator(tokenMetadata.sortedTokens(), searchToken, false);

            if (iter.hasNext())
            {
                Token end = iter.next();
                Token start = tokenMetadata.getPredecessor(end);
                Range<Token> range = new Range<>(start, end);

                InetAddressAndPort endpoint = tokenMetadata.getEndpoint(end);
                replicas.add(Replica.fullReplica(endpoint, range));

                while (iter.hasNext())
                {
                    endpoint = tokenMetadata.getEndpoint(iter.next());
                    replicas.add(Replica.fullReplica(endpoint, range));
                }
            }

            return EndpointsForRange.copyOf(replicas);
        }
    }
}
