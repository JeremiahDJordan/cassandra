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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.base.Suppliers;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.RangesByEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.PlacementProvider;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;

/**
 * The write placements of cluster metadata in gossip mode while DataStax 5.0 nodes change the ring: the natural
 * replicas and DataStax 5.0's pending replicas ({@code TokenMetadata.calculatePendingRanges}), calculated the same way
 * on 6.0's placements: first what the replicas of the leaving nodes' ranges gain once every leaving node is gone, then,
 * for each bootstrapping or replacing node, its ranges once it joins that ring, then, in a separate pass, the ranges
 * each moving node and its neighbours gain by the move. Also the placements once every ring change has completed, which
 * stand for the in-progress sequences of the metadata service.
 */
public final class GossipPendingRanges
{
    private static final Logger logger = LoggerFactory.getLogger(GossipPendingRanges.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /**
     * The ring changes in flight, as gossip shows them.
     */
    public static final class RingChanges
    {
        private final Map<NodeId, Collection<Token>> bootstrapTokens = new LinkedHashMap<>();
        private final Set<NodeId> replaced = new HashSet<>();
        private final Set<NodeId> leaving = new HashSet<>();
        private final Map<NodeId, Token> moving = new LinkedHashMap<>();

        /** A bootstrapping node, or a replacing one, which announces the tokens of the node it replaces. */
        public void bootstrap(NodeId node, Collection<Token> tokens)
        {
            bootstrapTokens.put(node, tokens);
        }

        /** The node a replacement takes over, gone once the replacement completes. */
        public void replaced(NodeId node)
        {
            replaced.add(node);
        }

        /** A node being decommissioned or removed. */
        public void leave(NodeId node)
        {
            leaving.add(node);
        }

        public void move(NodeId node, Token token)
        {
            moving.put(node, token);
        }

        /** The token the node moves to, null if it isn't moving. */
        @Nullable
        public Token movingTo(NodeId node)
        {
            return moving.get(node);
        }

        public boolean isEmpty()
        {
            return bootstrapTokens.isEmpty() && leaving.isEmpty() && moving.isEmpty();
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof RingChanges))
                return false;
            RingChanges that = (RingChanges) o;
            return bootstrapTokens.equals(that.bootstrapTokens) && replaced.equals(that.replaced) && leaving.equals(that.leaving) && moving.equals(that.moving);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(bootstrapTokens, replaced, leaving, moving);
        }
    }

    /**
     * The ring changes in flight and the placements once they have completed, which the cluster metadata keeps.
     */
    public static final class InFlight
    {
        public final RingChanges changes;
        /** The placements once every ring change has completed, calculated when first asked for. */
        public final Supplier<DataPlacements> settled;

        private InFlight(RingChanges changes, Supplier<DataPlacements> settled)
        {
            this.changes = changes;
            this.settled = settled;
        }
    }

    public final DataPlacements placements;
    public final InFlight inFlight;

    private GossipPendingRanges(DataPlacements placements, RingChanges changes, Supplier<DataPlacements> settled)
    {
        this.placements = placements;
        this.inFlight = new InFlight(changes, settled);
    }

    /**
     * @param metadata the cluster metadata with the natural tokens
     * @param natural the placements of the natural tokens
     */
    public static GossipPendingRanges calculate(ClusterMetadata metadata,
                                                DataPlacements natural,
                                                RingChanges changes,
                                                Keyspaces keyspaces,
                                                PlacementProvider provider)
    {
        if (changes.isEmpty())
            return new GossipPendingRanges(natural, changes, () -> natural);

        Map<ReplicationParams, AbstractReplicationStrategy> strategies = new HashMap<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            if (keyspace.params.replication.isLocal() || keyspace.params.replication.isMeta())
                continue;
            strategies.putIfAbsent(keyspace.params.replication, keyspace.replicationStrategy);
            if (keyspace.replicationStrategy.isPartitioned() && keyspace.replicationStrategy.getReplicationFactor().hasTransientReplicas())
                noSpamLogger.warn("Keyspace {} uses transient replication: ring changes before the metadata service is initialized follow DataStax 5.0's pending ranges, which aren't supported with transient replicas", keyspace.name);
        }

        Ring base = new Ring(metadata, metadata.directory, metadata.tokenMap);
        Ring allLeft = base.copy();
        for (NodeId leaving : changes.leaving)
            allLeft.removeEndpoint(leaving);

        Map<NodeId, Ring> withBootstrap = new LinkedHashMap<>();
        for (Map.Entry<NodeId, Collection<Token>> bootstrap : changes.bootstrapTokens.entrySet())
        {
            Ring cloned = allLeft.copy();
            cloned.updateNormalTokens(bootstrap.getValue(), bootstrap.getKey());
            withBootstrap.put(bootstrap.getKey(), cloned);
        }

        // the move pass changes the ring after all leave operations from one move to the next, so the order of the moves
        // matters: DataStax 5.0 takes them in the order of a hash set of target tokens and endpoints, and moves in one
        // bucket of it in the order it learnt them, which gossip doesn't keep; those are taken by host id here
        Set<Pair<Token, InetAddressAndPort>> moves = new HashSet<>();
        changes.moving.forEach((node, token) -> moves.add(Pair.create(token, metadata.directory.endpoint(node))));
        List<NodeId> movingNodes = new ArrayList<>();
        List<Ring> beforeMove = new ArrayList<>();
        List<Ring> afterMove = new ArrayList<>();
        Ring moved = allLeft.copy();
        for (Pair<Token, InetAddressAndPort> move : moves)
        {
            NodeId movingNode = metadata.directory.peerId(move.right);
            movingNodes.add(movingNode);
            beforeMove.add(moved.copy());
            moved.updateNormalToken(move.left, movingNode);
            afterMove.add(moved.copy());
            moved.removeEndpoint(movingNode);
        }

        DataPlacements.Builder placements = DataPlacements.builder(natural.size());
        natural.asMap().forEach((params, current) -> {
            AbstractReplicationStrategy strategy = strategies.get(params);
            if (strategy == null)
            {
                placements.with(params, current);
                return;
            }
            PendingRanges pending = new PendingRanges();

            // the leaving nodes' ranges: what other nodes replicate once all leaving nodes are gone
            Set<Range<Token>> removeAffectedRanges = new HashSet<>();
            for (NodeId leaving : changes.leaving)
                removeAffectedRanges.addAll(base.allAddressReplicas(strategy).get(metadata.directory.endpoint(leaving)).ranges());
            for (Range<Token> range : removeAffectedRanges)
            {
                Set<InetAddressAndPort> currentReplicas = base.replicas(strategy, range.right).endpoints();
                for (Replica newReplica : allLeft.replicas(strategy, range.right))
                {
                    if (currentReplicas.contains(newReplica.endpoint()))
                        continue;
                    for (Replica pendingReplica : newReplica.subtractSameReplication(base.allAddressReplicas(strategy).get(newReplica.endpoint())))
                        pending.add(range, pendingReplica);
                }
            }

            // each bootstrapping node, alone in the ring after all leave operations
            for (Map.Entry<NodeId, Ring> bootstrap : withBootstrap.entrySet())
            {
                InetAddressAndPort endpoint = metadata.directory.endpoint(bootstrap.getKey());
                for (Replica replica : bootstrap.getValue().addressReplicas(strategy, endpoint))
                    pending.add(replica.range(), replica);
            }

            // each moving node: the ranges it and other nodes gain, before and after the move
            for (int i = 0; i < movingNodes.size(); i++)
            {
                InetAddressAndPort endpoint = metadata.directory.endpoint(movingNodes.get(i));
                Ring before = beforeMove.get(i);
                Ring after = afterMove.get(i);
                Set<Replica> moveAffectedReplicas = new HashSet<>();
                before.addressReplicas(strategy, endpoint).forEach(moveAffectedReplicas::add);
                after.addressReplicas(strategy, endpoint).forEach(moveAffectedReplicas::add);

                for (Replica replica : moveAffectedReplicas)
                {
                    Set<InetAddressAndPort> currentEndpoints = base.replicas(strategy, replica.range().right).endpoints();
                    Set<InetAddressAndPort> newEndpoints = after.replicas(strategy, replica.range().right).endpoints();
                    for (InetAddressAndPort address : Sets.difference(newEndpoints, currentEndpoints))
                    {
                        RangesAtEndpoint oldReplicas = base.addressReplicas(strategy, address);
                        RangesAtEndpoint newReplicas = after.addressReplicas(strategy, address).filter(r -> !oldReplicas.contains(r));
                        for (Replica newReplica : newReplicas)
                        {
                            for (Replica pendingReplica : newReplica.subtractSameReplication(oldReplicas))
                                pending.add(pendingReplica.range(), pendingReplica);
                        }
                    }
                }
            }
            placements.with(params, new DataPlacement(current.reads, pending.withNatural(current.reads)));
        });

        // a copy of the ring after all leave operations, without what was calculated on it above
        Ring settled = allLeft.copy();
        return new GossipPendingRanges(placements.build(), changes, Suppliers.memoize(() -> settled(changes, settled, keyspaces, provider)));
    }

    /** The placements once every change completes, on a copy of the ring after all leave operations. */
    private static DataPlacements settled(RingChanges changes, Ring settled, Keyspaces keyspaces, PlacementProvider provider)
    {
        for (Map.Entry<NodeId, Collection<Token>> bootstrap : changes.bootstrapTokens.entrySet())
            settled.updateNormalTokens(bootstrap.getValue(), bootstrap.getKey());
        for (NodeId replaced : changes.replaced)
            settled.removeEndpoint(replaced);
        changes.moving.forEach((node, token) -> settled.updateNormalToken(token, node));
        return settled.placements(keyspaces, provider);
    }

    /**
     * The replicas each range of a leaving or removed node gains once every leaving node and it are gone, by keyspace
     * replication, as DataStax 5.0's {@code StorageService.getChangedReplicasForLeaving}: for each of the node's ranges,
     * the new natural replicas that don't replicate it now, or replicate it transiently and will fully.
     */
    public static Map<ReplicationParams, EndpointsByReplica> changedReplicasForLeaving(ClusterMetadata metadata, NodeId node, Keyspaces keyspaces)
    {
        Ring base = new Ring(metadata, metadata.directory, metadata.tokenMap);
        Ring allLeft = base.copy();
        for (NodeId peer : metadata.directory.peerIds())
        {
            if (peer.equals(node) || metadata.directory.peerState(peer) == NodeState.LEAVING)
                allLeft.removeEndpoint(peer);
        }
        InetAddressAndPort endpoint = metadata.directory.endpoint(node);

        Map<ReplicationParams, EndpointsByReplica> changed = new HashMap<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            ReplicationParams params = keyspace.params.replication;
            if (params.isLocal() || params.isMeta() || changed.containsKey(params))
                continue;
            AbstractReplicationStrategy strategy = keyspace.replicationStrategy;
            EndpointsByReplica.Builder changedRanges = new EndpointsByReplica.Builder();
            for (Replica replica : base.addressReplicas(strategy, endpoint))
            {
                EndpointsForRange currentReplicas = base.replicas(strategy, replica.range().right);
                EndpointsForRange newReplicas = allLeft.replicas(strategy, replica.range().right).filter(newReplica -> {
                    Replica currentReplica = currentReplicas.byEndpoint().get(newReplica.endpoint());
                    return currentReplica == null || (currentReplica.isTransient() && newReplica.isFull());
                });
                changedRanges.putAll(replica, newReplicas, ReplicaCollection.Builder.Conflict.NONE);
            }
            changed.put(params, changedRanges.build());
        }
        return changed;
    }

    /**
     * Pending replicas by the range they are pending for, as DataStax 5.0's {@code PendingRangeMaps}.
     */
    private static final class PendingRanges
    {
        private final List<Range<Token>> ranges = new ArrayList<>();
        private final List<Replica> replicas = new ArrayList<>();

        void add(Range<Token> range, Replica replica)
        {
            ranges.add(range);
            replicas.add(replica);
        }

        /**
         * The natural replicas with the pending ones, over the natural ranges split wherever a pending range starts or
         * ends.
         */
        ReplicaGroups withNatural(ReplicaGroups natural)
        {
            if (ranges.isEmpty() || natural.ranges.isEmpty())
                return natural;

            Set<Token> boundSet = new TreeSet<>();
            for (Range<Token> range : ranges)
            {
                for (Range<Token> unwrapped : range.unwrap())
                {
                    boundSet.add(unwrapped.left);
                    boundSet.add(unwrapped.right);
                }
            }
            List<Token> bounds = new ArrayList<>(boundSet);
            // the pending replicas from each bound to the next, or to the end of the ring
            List<List<Replica>> pendingFrom = new ArrayList<>(bounds.size());
            for (int i = 0; i < bounds.size(); i++)
                pendingFrom.add(new ArrayList<>());
            for (int j = 0; j < ranges.size(); j++)
            {
                for (Range<Token> unwrapped : ranges.get(j).unwrap())
                {
                    int start = Collections.binarySearch(bounds, unwrapped.left);
                    int end = unwrapped.right.isMinimum() ? bounds.size() : Collections.binarySearch(bounds, unwrapped.right);
                    for (int i = start; i < end; i++)
                        pendingFrom.get(i).add(replicas.get(j));
                }
            }

            List<VersionedEndpoints.ForRange> writes = new ArrayList<>(natural.ranges.size() + bounds.size());
            for (VersionedEndpoints.ForRange group : natural.endpoints)
            {
                Range<Token> range = group.range();
                // the bound at or before the start of the range, and the next one
                int next = Collections.binarySearch(bounds, range.left);
                next = next >= 0 ? next + 1 : -next - 1;
                int from = next - 1;
                if ((from < 0 || pendingFrom.get(from).isEmpty()) && (next == bounds.size() || !inside(bounds.get(next), range)))
                {
                    writes.add(group);
                    continue;
                }
                Token left = range.left;
                while (next < bounds.size() && inside(bounds.get(next), range))
                {
                    writes.add(withPending(group, new Range<>(left, bounds.get(next)), from < 0 ? Collections.emptyList() : pendingFrom.get(from)));
                    left = bounds.get(next);
                    from = next++;
                }
                writes.add(withPending(group, new Range<>(left, range.right), from < 0 ? Collections.emptyList() : pendingFrom.get(from)));
            }
            return ReplicaGroups.ofSorted(writes);
        }

        private static boolean inside(Token bound, Range<Token> range)
        {
            return bound.compareTo(range.left) > 0 && (range.right.isMinimum() || bound.compareTo(range.right) < 0);
        }

        // a pending replica's own range can be smaller than the range it is pending for, as in DataStax 5.0; a node with
        // several replicas, natural or pending, is a full one if one of them is, as DataStax 5.0's writes take it
        private static VersionedEndpoints.ForRange withPending(VersionedEndpoints.ForRange natural, Range<Token> range, List<Replica> pending)
        {
            Map<InetAddressAndPort, Boolean> full = new LinkedHashMap<>();
            for (Replica replica : natural.get())
                full.put(replica.endpoint(), replica.isFull());
            for (Replica replica : pending)
                full.merge(replica.endpoint(), replica.isFull(), Boolean::logicalOr);
            EndpointsForRange.Builder replicasForRange = EndpointsForRange.builder(range, full.size());
            full.forEach((endpoint, isFull) -> replicasForRange.add(new Replica(endpoint, range, isFull)));
            return VersionedEndpoints.forRange(natural.lastModified(), replicasForRange.build());
        }
    }

    /**
     * A token map and the directory's datacenters and racks, as DataStax 5.0's {@code TokenMetadata} clones, with the
     * natural replicas of its ranges, which wrap around the ring as DataStax 5.0's do, calculated where they are asked
     * for.
     */
    private static final class Ring
    {
        private final ClusterMetadata template;
        private Directory directory;
        private TokenMap tokenMap;
        private ClusterMetadata metadata;
        private final Map<AbstractReplicationStrategy, Map<Token, EndpointsForRange>> replicas = new IdentityHashMap<>();
        private final Map<AbstractReplicationStrategy, RangesByEndpoint> byEndpoint = new IdentityHashMap<>();
        private final Map<AbstractReplicationStrategy, Map<InetAddressAndPort, RangesAtEndpoint>> endpointReplicas = new IdentityHashMap<>();

        Ring(ClusterMetadata template, Directory directory, TokenMap tokenMap)
        {
            this.template = template;
            this.directory = directory;
            this.tokenMap = tokenMap;
        }

        Ring copy()
        {
            return new Ring(template, directory, tokenMap);
        }

        /** The natural replicas of the range that ends at or holds the token, as {@code calculateNaturalReplicas}. */
        EndpointsForRange replicas(AbstractReplicationStrategy strategy, Token token)
        {
            if (tokenMap.isEmpty())
                return EndpointsForRange.empty(new Range<>(token, token));
            return replicas.computeIfAbsent(strategy, s -> new HashMap<>())
                           .computeIfAbsent(token, t -> strategy.calculateNaturalReplicas(t, metadata()));
        }

        /** The replicas of the endpoint, as {@code getAddressReplicas(metadata, endpoint)}. */
        RangesAtEndpoint addressReplicas(AbstractReplicationStrategy strategy, InetAddressAndPort endpoint)
        {
            RangesByEndpoint all = byEndpoint.get(strategy);
            if (all != null)
                return all.get(endpoint);
            return endpointReplicas.computeIfAbsent(strategy, s -> new HashMap<>()).computeIfAbsent(endpoint, e -> {
                RangesAtEndpoint.Builder builder = RangesAtEndpoint.builder(e);
                for (Token token : tokenMap.tokens())
                {
                    for (Replica replica : strategy.calculateNaturalReplicas(token, metadata()))
                    {
                        if (replica.endpoint().equals(e))
                            builder.add(replica, ReplicaCollection.Builder.Conflict.DUPLICATE);
                    }
                }
                return builder.build();
            });
        }

        /** The replicas of every endpoint, as {@code getAddressReplicas(metadata)}, calculated once per strategy. */
        RangesByEndpoint allAddressReplicas(AbstractReplicationStrategy strategy)
        {
            return byEndpoint.computeIfAbsent(strategy, s -> {
                RangesByEndpoint.Builder builder = new RangesByEndpoint.Builder();
                for (Token token : tokenMap.tokens())
                {
                    for (Replica replica : s.calculateNaturalReplicas(token, metadata()))
                        builder.put(replica.endpoint(), replica);
                }
                return builder.build();
            });
        }

        private ClusterMetadata metadata()
        {
            if (metadata == null)
                metadata = new ClusterMetadata(template.epoch,
                                               template.partitioner,
                                               template.schema,
                                               directory,
                                               tokenMap,
                                               DataPlacements.empty(),
                                               template.accordNodeInfos,
                                               template.lockedRanges,
                                               template.inProgressSequences,
                                               template.consensusMigrationState,
                                               template.extensions,
                                               template.cmsMembership);
            return metadata;
        }

        void removeEndpoint(NodeId node)
        {
            tokenMap = tokenMap.unassignTokens(node);
            directory = directory.withoutRackAndDC(node);
            changed();
        }

        // a node that has one of the tokens loses it, as to a replacement
        void updateNormalTokens(Collection<Token> tokens, NodeId node)
        {
            tokenMap = tokenMap.reassignTokens(node, tokens);
            if (!directory.allDatacenterEndpoints().containsValue(directory.endpoint(node)))
                directory = directory.withRackAndDC(node);
            changed();
        }

        void updateNormalToken(Token token, NodeId node)
        {
            updateNormalTokens(Collections.singleton(token), node);
        }

        private void changed()
        {
            metadata = null;
            replicas.clear();
            byEndpoint.clear();
            endpointReplicas.clear();
        }

        DataPlacements placements(Keyspaces keyspaces, PlacementProvider provider)
        {
            if (tokenMap.isEmpty())
                return DataPlacements.empty();
            return provider.calculatePlacements(Epoch.UPGRADE_GOSSIP, tokenMap.toRanges(), metadata(), keyspaces);
        }
    }
}
