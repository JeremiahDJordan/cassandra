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

package org.apache.cassandra.service.accord.topology;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.local.Node;
import accord.local.Node.Id;
import accord.primitives.Ranges;
import accord.topology.EpochReady;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.topology.TopologyRange;
import accord.utils.Invariants;
import accord.utils.SortedArrays.SortedArrayList;
import accord.utils.TinyEnumSet;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesByEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.TCMMetrics;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.schema.Diff;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.IAccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.Retry;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.PlacementDeltas;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.tcm.sequences.BootstrapAndReplace;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.sequences.Move;
import org.apache.cassandra.tcm.sequences.UnbootstrapAndLeave;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Deterministically computes accord topology from a ClusterMetadata instance
 */
public class AccordTopology
{
    private static final Logger logger = LoggerFactory.getLogger(AccordTopology.class);

    /** Introduces pending replicas without a vote on the fast path, which all nodes have to treat alike */
    private static final CassandraVersion MIN_VERSION_PENDING_REPLICAS = new CassandraVersion("6.0-alpha3-SNAPSHOT");

    public static Id tcmIdToAccord(NodeId nodeId)
    {
        return new Id(nodeId.id());
    }

    public static class ShardLookup extends HashMap<accord.primitives.Range, Shard>
    {
        private Shard createOrReuse(TinyEnumSet<Shard.Flag> flags, accord.primitives.Range range, SortedArrayList<Id> nodes, SortedArrayList<Id> fastPath, SortedArrayList<Id> hardRemoved)
        {
            Shard prev = get(range);
            if (prev != null
                && prev.flags().bitset() == flags.bitset()
                && prev.nodes.equals(nodes)
                && prev.fastPathElectorateSize == fastPath.size()
                && prev.nodes.without(prev.notInFastPath).equals(fastPath)
                && hardRemoved.size() == prev.hardRemoved.size() && prev.hardRemoved.containsAll(hardRemoved))
                return prev;

            return Shard.create(range, nodes, fastPath, hardRemoved, flags);
        }
    }

    public static class KeyspaceShard
    {
        private final KeyspaceMetadata keyspace;
        private final List<Range<Token>> ranges;
        private final SortedArrayList<Id> nodes;
        private final SortedArrayList<Id> pending;

        private KeyspaceShard(KeyspaceMetadata keyspace, List<Range<Token>> ranges, SortedArrayList<Id> nodes, SortedArrayList<Id> pending)
        {
            this.keyspace = keyspace;
            this.ranges = ranges;
            this.nodes = nodes;
            this.pending = pending;
        }

        // return the keyspace fast path strategy if the inherit keyspace strategy is used
        private FastPathStrategy strategyFor(TableMetadata metadata)
        {
            FastPathStrategy tableStrategy = metadata.params.fastPath;
            FastPathStrategy strategy = tableStrategy.kind() != FastPathStrategy.Kind.INHERIT_KEYSPACE
                                        ? tableStrategy : keyspace.params.fastPath;
            Invariants.require(strategy.kind() != FastPathStrategy.Kind.INHERIT_KEYSPACE);
            return strategy;
        }

        List<Shard> createForTable(Epoch epoch, TableMetadata metadata, SortedArrayList<Id> unavailable, SortedArrayList<Id> hardRemoved, Map<Id, String> dcMap, ShardLookup lookup)
        {
            Ranges ranges = this.ranges.stream()
                                       .map(range -> Ranges.single(AccordTopology.range(metadata.id, range)))
                                       .reduce(Ranges.EMPTY, Ranges::with)
                                       .mergeTouching();

            SortedArrayList<Id> electorate = electorate(strategyFor(metadata), unavailable, dcMap);

            List<Shard> shards = new ArrayList<>(ranges.size());
            for (accord.primitives.Range range : ranges)
            {
                TinyEnumSet<Shard.Flag> flags = Shard.NO_FLAGS;
                if (metadata.params.pendingDrop)
                    flags = flags.with(Shard.Flag.PENDING_REMOVAL);
                if (metadata.epoch.isEqualOrAfter(epoch))
                    flags = flags.with(Shard.Flag.MUST_WITNESS);
                shards.add(lookup.createOrReuse(flags, range, nodes, electorate, hardRemoved.intersecting(nodes)));
            }
            return shards;
        }

        /**
         * If a pending replica is hard removed because its bootstrap was aborted, the others only need a quorum of the established
         * replicas if it had no vote on the fast path. The electorate can't be smaller than the slow quorum.
         */
        private SortedArrayList<Id> electorate(FastPathStrategy strategy, SortedArrayList<Id> unavailable, Map<Id, String> dcMap)
        {
            SortedArrayList<Id> established = nodes.without(pending);
            if (pending.isEmpty() || established.isEmpty())
                return strategy.calculateFastPath(nodes, unavailable, dcMap);

            SortedArrayList<Id> electorate = strategy.calculateFastPath(established, unavailable, dcMap);
            int slowQuorum = Shard.slowQuorumSize(nodes.size());
            for (Id id : Iterables.concat(established.without(unavailable), established, pending))
            {
                if (electorate.size() >= slowQuorum)
                    break;
                electorate = electorate.with(SortedArrayList.ofSorted(id));
            }
            return electorate;
        }

        private static KeyspaceShard forRange(KeyspaceMetadata keyspace, List<Range<Token>> ranges, Directory directory, Set<InetAddressAndPort> readEndpoints, Set<InetAddressAndPort> writeEndpoints, Set<InetAddressAndPort> pendingEndpoints)
        {
            // TCM doesn't create wrap around ranges
            for (Range<Token> range : ranges)
                Invariants.requireArgument(!range.isWrapAround() || range.right.equals(range.right.minValue()),
                                         "wrap around range %s found", range);

            Sets.SetView<InetAddressAndPort> readOnly = Sets.difference(readEndpoints, writeEndpoints);
            Invariants.require(readOnly.isEmpty(), "Read only replicas detected: %s", readOnly);

            return new KeyspaceShard(keyspace, ranges, toIds(directory, writeEndpoints), toIds(directory, pendingEndpoints));
        }

        private static SortedArrayList<Id> toIds(Directory directory, Set<InetAddressAndPort> endpoints)
        {
            Id[] ids = new Id[endpoints.size()];
            int i = 0;
            for (InetAddressAndPort endpoint : endpoints)
                ids[i++] = tcmIdToAccord(directory.peerId(endpoint));
            return SortedArrayList.copyUnsorted(Arrays.asList(ids), Id[]::new);
        }

        public static List<KeyspaceShard> forKeyspace(KeyspaceMetadata keyspace, DataPlacements placements, Directory directory)
        {
            return forKeyspace(keyspace, placements, directory, Collections.emptyList());
        }

        private static List<KeyspaceShard> forKeyspace(KeyspaceMetadata keyspace, DataPlacements placements, Directory directory, List<PlacementDeltas> pendingDeltas)
        {
            class Group
            {
                private final Set<InetAddressAndPort> reads, writes, pending;

                Group(Set<InetAddressAndPort> reads, Set<InetAddressAndPort> writes, Set<InetAddressAndPort> pending)
                {
                    this.reads = reads;
                    this.writes = writes;
                    this.pending = pending;
                }

                @Override
                public boolean equals(Object o)
                {
                    if (this == o) return true;
                    if (o == null || getClass() != o.getClass()) return false;
                    Group group = (Group) o;
                    return reads.equals(group.reads) && writes.equals(group.writes) && pending.equals(group.pending);
                }

                @Override
                public int hashCode()
                {
                    return Objects.hash(reads, writes, pending);
                }
            }
            ReplicationParams replication = keyspace.params.replication;
            DataPlacement placement = placements.get(replication);
            List<RangesByEndpoint> pendingReplicas = new ArrayList<>(pendingDeltas.size());
            for (PlacementDeltas deltas : pendingDeltas)
                pendingReplicas.add(deltas.get(replication).writes.additions(directory));

            List<Range<Token>> ranges = placement.reads.sortedRanges();
            List<KeyspaceShard> shards = new ArrayList<>(ranges.size());
            Map<Group, List<Range<Token>>> groupRanges = new LinkedHashMap<>();
            for (Range<Token> range : ranges)
            {
                VersionedEndpoints.ForRange reads = placement.reads.forRange(range);
                VersionedEndpoints.ForRange writes = placement.writes.forRange(range);
                Set<InetAddressAndPort> pending = pending(pendingReplicas, range, Sets.difference(writes.endpoints(), reads.endpoints()));
                groupRanges.computeIfAbsent(new Group(reads.endpoints(), writes.endpoints(), pending), i -> new ArrayList<>()).add(range);
            }
            for (Map.Entry<Group, List<Range<Token>>> e : groupRanges.entrySet())
            {
                Group group = e.getKey();
                shards.add(forRange(keyspace, e.getValue(), directory, group.reads, group.writes, group.pending));
            }
            return shards;
        }

        private static Set<InetAddressAndPort> pending(List<RangesByEndpoint> pendingReplicas, Range<Token> range, Set<InetAddressAndPort> writeOnly)
        {
            Set<InetAddressAndPort> pending = new HashSet<>();
            for (InetAddressAndPort endpoint : writeOnly)
            {
                for (RangesByEndpoint added : pendingReplicas)
                {
                    for (Replica replica : added.get(endpoint))
                    {
                        if (replica.range().intersects(range))
                            pending.add(endpoint);
                    }
                }
            }
            return pending;
        }

        public SortedArrayList<Id> nodes()
        {
            return nodes;
        }

        public List<Range<Token>> ranges()
        {
            return ranges;
        }
    }

    public static TokenRange minRange(TableId table, Token token)
    {
        return TokenRange.create(TokenKey.min(table, token.getPartitioner()), new TokenKey(table, token));
    }

    public static TokenRange maxRange(TableId table, Token token)
    {
        return TokenRange.create(new TokenKey(table, token), TokenKey.max(table, token.getPartitioner()));
    }

    public static TokenRange fullRange(TableId table, IPartitioner partitioner)
    {
        return TokenRange.create(TokenKey.min(table, partitioner), TokenKey.max(table, partitioner));
    }

    public static TokenRange range(TableId table, Range<Token> range)
    {
        Token minToken = range.left.minValue();
        return TokenRange.create(range.left.equals(minToken) ? TokenKey.min(table, minToken.getPartitioner()) : new TokenKey(table, range.left),
                                 range.right.equals(minToken) ? TokenKey.max(table, minToken.getPartitioner()) : new TokenKey(table, range.right));
    }

    public static accord.primitives.Ranges toAccordRanges(TableId tableId, Collection<Range<Token>> ranges)
    {
        List<Range<Token>> normalizedRanges = Range.normalize(ranges);
        TokenRange[] tokenRanges = new TokenRange[normalizedRanges.size()];
        for (int i = 0; i < normalizedRanges.size(); i++)
            tokenRanges[i] = range(tableId, normalizedRanges.get(i));
        return Ranges.of(tokenRanges);
    }

    private static Map<Id, String> createDCMap(Directory directory)
    {
        ImmutableMap.Builder<Id, String> builder = ImmutableMap.builder();
        directory.knownDatacenters().forEach(dc -> {
            Set<InetAddressAndPort> dcEndpoints = directory.datacenterEndpoints(dc);
            // nodes aren't added to the endpointsToDCMap until they've joined
            if (dcEndpoints == null)
                return;
            dcEndpoints.forEach(ep -> {
                NodeId tid = directory.peerId(ep);
                Id aid = tcmIdToAccord(tid);
                builder.put(aid, dc);
            });
        });
        return builder.build();
    }

    /**
     * The write replicas that the operations in progress have added and that don't serve reads yet. After its middle step, the
     * replicas of an operation that only get writes are those that it removes.
     *
     * The result has to be the same on all nodes, so replicas aren't treated as pending in epochs that a version without this knows.
     */
    private static List<PlacementDeltas> pendingDeltas(Directory directory, InProgressSequences sequences)
    {
        if (directory.clusterMinVersion.cassandraVersion.compareTo(MIN_VERSION_PENDING_REPLICAS) < 0)
            return Collections.emptyList();

        List<PlacementDeltas> deltas = new ArrayList<>();
        for (MultiStepOperation<?> operation : sequences)
        {
            switch (operation.nextStep())
            {
                case MID_JOIN: deltas.add(((BootstrapAndJoin) operation).startJoin.delta()); break;
                case MID_REPLACE: deltas.add(((BootstrapAndReplace) operation).startReplace.delta()); break;
                case MID_MOVE: deltas.add(((Move) operation).startMove.delta()); break;
                case MID_LEAVE: deltas.add(((UnbootstrapAndLeave) operation).startLeave.delta()); break;
            }
        }
        return deltas;
    }

    public static Topology createAccordTopology(Epoch epoch, DistributedSchema schema, DataPlacements placements, Directory directory,
                                                AccordNodeInfos nodeInfo, InProgressSequences sequences, ShardLookup lookup)
    {
        List<PlacementDeltas> pendingDeltas = pendingDeltas(directory, sequences);
        List<Shard> res = new ArrayList<>();
        SortedArrayList<Id> excludeFromFastQuorum = nodeInfo.excludedFromFastQuorum();
        SortedArrayList<Id> hardRemoved = nodeInfo.hardRemoved();
        Map<Id, String> dcMap = createDCMap(directory);

        for (KeyspaceMetadata keyspace : schema.getKeyspaces())
        {
            List<TableMetadata> tables = keyspace.tables.stream().filter(TableMetadata::requiresAccordSupport).collect(Collectors.toList());
            if (tables.isEmpty())
                continue;
            List<KeyspaceShard> ksShards = KeyspaceShard.forKeyspace(keyspace, placements, directory, pendingDeltas);
            tables.forEach(table -> ksShards.forEach(shard -> res.addAll(shard.createForTable(epoch, table, excludeFromFastQuorum, hardRemoved, dcMap, lookup))));
        }

        res.sort((a, b) -> a.range.compare(b.range));
        SortedArrayList<Node.Id> removed = SortedArrayList.ofUnsorted(
            directory.removedNodes().stream()
                     .filter(n -> n.removedIn.equals(epoch))
                     .map(n -> tcmIdToAccord(n.id))
                     .toArray(Id[]::new)
        );

        return new Topology(epoch.getEpoch(), removed, hardRemoved, nodeInfo.stale(), res.toArray(new Shard[0]));
    }

    public static Topology createAccordTopology(ClusterMetadata metadata, ShardLookup lookup)
    {
        return createAccordTopology(metadata.epoch, metadata.schema, metadata.placements(), metadata.directory, metadata.accordNodeInfos, metadata.inProgressSequences, lookup);
    }

    public static Topology createAccordTopology(ClusterMetadata metadata, Topology current)
    {
        return createAccordTopology(metadata, createShardLookup(current));
    }

    public static Topology createAccordTopology(ClusterMetadata metadata)
    {
        return createAccordTopology(metadata, (Topology) null);
    }

    public static AccordEndpointInfos directoryToMapping(long epoch, Directory directory, AccordNodeInfos nodeInfos)
    {
        AccordEndpointInfos.Builder builder = AccordEndpointInfos.builder(epoch, directory.peerIds().size() + directory.removedNodes().size(), nodeInfos);
        // There are cases where nodes are removed from the cluster (host replacement, decom, etc.), but inflight events
        // may still be happening; keep the ids around so pending events do not fail with a mapping error
        for (Directory.RemovedNode removedNode : directory.removedNodes())
            builder.removed(removedNode.endpoint, tcmIdToAccord(removedNode.id));

        for (NodeId id : directory.peerIds())
        {
            // a node that has left does not respond, though it is not marked down until gossip notices
            if (directory.peerState(id) == NodeState.LEFT) builder.removed(directory.endpoint(id), tcmIdToAccord(id));
            else builder.add(directory.endpoint(id), tcmIdToAccord(id));
        }
        return builder.build();
    }

    private static ShardLookup createShardLookup(Topology topology)
    {
        ShardLookup map = new ShardLookup();

        if (topology == null)
            return map;

        topology.forEach(shard -> map.put(shard.range, shard));
        return map;
    }
    private static boolean hasAccordSchemaChange(TableMetadata before, TableMetadata after)
    {
        return after.requiresAccordSupport() && (before == null || !before.requiresAccordSupport());
    }

    private static boolean hasAccordSchemaChange(TableMetadata created)
    {
        return hasAccordSchemaChange(null, created);
    }

    private static boolean hasAccordSchemaChange(Diff.Altered<TableMetadata> diff)
    {
        return hasAccordSchemaChange(diff.before, diff.after);
    }

    private static boolean hasAccordSchemaChange(Keyspaces.KeyspacesDiff keyspacesDiff)
    {
        for (KeyspaceMetadata.KeyspaceDiff keyspaceDiff : keyspacesDiff.altered)
        {
            if (Iterables.any(keyspaceDiff.tables.created, AccordTopology::hasAccordSchemaChange))
                return true;

            if (Iterables.any(keyspaceDiff.tables.altered, AccordTopology::hasAccordSchemaChange))
                return true;
        }

        return false;
    }

    private static boolean changesAccordReplicas(Keyspaces.KeyspacesDiff keyspacesDiff)
    {
        if (hasAccordSchemaChange(keyspacesDiff))
            return true;

        for (KeyspaceMetadata.KeyspaceDiff diff : keyspacesDiff.altered)
        {
            if (!diff.before.params.replication.equals(diff.after.params.replication)
                && Iterables.any(diff.after.tables, TableMetadata::requiresAccordSupport))
                return true;

            for (Diff.Altered<TableMetadata> table : diff.tables.altered)
            {
                if (table.before.params.transactionalMode != table.after.params.transactionalMode)
                    return true;
            }
        }

        return false;
    }

    /**
     * Waits until Accord has caught up with the cluster metadata, before the nodes of the cluster or their tokens change.
     *
     * @throws IllegalStateException if Accord doesn't catch up in time
     */
    public static void awaitCaughtUpForTopologyChange(ClusterMetadata metadata)
    {
        if (isAccordEnabledOnThisNode() && metadata.schema.hasAccordKeyspaces())
        {
            String behind = awaitCaughtUp();
            if (behind != null)
                throw new IllegalStateException("The operation is refused, try again later. " + behind);
        }
    }

    /**
     * Waits until Accord has caught up with the cluster metadata, if the schema change is one that Accord has to follow.
     *
     * @throws InvalidRequestException if Accord doesn't catch up in time
     */
    public static void awaitCaughtUpForSchemaChange(ClusterMetadata metadata, Keyspaces.KeyspacesDiff keyspacesDiff)
    {
        // Accord has no epoch before the first Accord table
        if (isAccordEnabledOnThisNode() && changesAccordReplicas(keyspacesDiff)
            && (metadata.schema.hasAccordKeyspaces() || AccordService.unsafeInstance().currentEpoch() > 0))
        {
            String behind = awaitCaughtUp();
            if (behind != null)
                throw new InvalidRequestException("The schema change is refused, try again later. " + behind);
        }
    }

    /**
     * Says so if Accord doesn't follow a topology change that had to go on without it
     */
    public static void warnIfBehind(ClusterMetadata metadata)
    {
        if (!isAccordEnabledOnThisNode() || !metadata.schema.hasAccordKeyspaces())
            return;

        String behind = awaitCaughtUp();
        if (behind != null)
            logger.warn("{} The nodes that take over ranges can lack rows of the Accord tables. Run a full repair of these tables once Accord has caught up.", behind);
    }

    private static boolean isAccordEnabledOnThisNode()
    {
        return AccordService.isSetupOrStarting() && AccordService.unsafeInstance().isEnabled();
    }

    /**
     * Accord moves the data of its tables when its own topology changes. If it doesn't get a change, the new replicas lack data.
     *
     * @return null if Accord has caught up, or what is missing
     */
    @Nullable
    private static String awaitCaughtUp()
    {
        if (!AccordService.isStarted())
            return "Accord isn't running on this node.";

        IAccordService service = AccordService.instance();
        logger.debug("Waiting for Accord to catch up with the cluster metadata");

        // this node can be behind the CMS, which commits the change at its own epoch
        // a member that is down, but not known to be, takes a whole request timeout before the next one is asked
        long deadlineNanos = nanoTime() + DatabaseDescriptor.getCmsAwaitTimeout().to(NANOSECONDS);
        long epoch;
        try
        {
            Retry retry = Retry.until(deadlineNanos, TCMMetrics.instance.fetchLogRetries);
            epoch = Stage.INTERNAL_METADATA.submit(() -> ClusterMetadataService.instance().processor().fetchLogAndWait(null, retry))
                                           .get(deadlineNanos - nanoTime(), NANOSECONDS).epoch.getEpoch();
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException | TimeoutException e)
        {
            logger.warn("Could not fetch the latest cluster metadata", e);
            return "The latest cluster metadata could not be fetched from the CMS, so it isn't known whether Accord is behind.";
        }

        long current = service.currentEpoch();
        if (current >= epoch)
            return null;

        deadlineNanos = nanoTime() + service.agent().expireEpochWait(NANOSECONDS);
        try
        {
            fetchSkippedEpochs(service, current + 1, epoch, deadlineNanos);
            service.epochReady(Epoch.create(epoch), EpochReady::active).get(deadlineNanos - nanoTime(), NANOSECONDS);
            return null;
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException | TimeoutException e)
        {
            current = service.currentEpoch();
            if (current >= epoch)
                return null;

            logger.warn("Accord has not caught up with epoch {}", epoch, e);
            String state = current == 0 ? "Accord doesn't have any epoch yet"
                                        : "Accord is at epoch " + current + " and waits for epoch " + (current + 1);
            return state + ", but the cluster metadata is at epoch " + epoch + ". Until Accord has caught up, a change of the topology or of " +
                   "the Accord tables could leave replicas without data. If the cluster was started with a dump of the cluster " +
                   "metadata, see \"Recovery of the cluster metadata\" in the documentation on operating Accord.";
        }
    }

    /**
     * A node that has caught up from a snapshot of the cluster metadata has skipped epochs. Accord needs them, but only fetches them when a
     * message refers to a later one.
     */
    private static void fetchSkippedEpochs(IAccordService service, long from, long to, long deadlineNanos) throws InterruptedException, ExecutionException, TimeoutException
    {
        List<InetAddressAndPort> peers = new ArrayList<>(ClusterMetadata.current().directory.allJoinedEndpoints());
        peers.remove(FBUtilities.getBroadcastAddressAndPort());
        if (peers.isEmpty())
            return;

        // the first live peer that answers may lack the epochs too, so the next try asks another one
        Collections.shuffle(peers);
        TopologyRange range = FetchTopologies.fetch(SharedContext.Global.instance, peers, from, to).get(deadlineNanos - nanoTime(), NANOSECONDS);
        range.forEach(service.topology()::reportTopology, Math.max(from, range.min), Integer.MAX_VALUE);
    }

    /**
     * If an accord related schema change occurs, we need to wait until accord has processed them
     * before unblocking the change
     */
    public static void awaitTopologyReadiness(Keyspaces.KeyspacesDiff keyspacesDiff, Epoch epoch)
    {
        if (!AccordService.isSetup())
            return;

        if (!hasAccordSchemaChange(keyspacesDiff))
            return;

        try
        {
            ClusterMetadataService.instance().fetchLogFromCMS(epoch);
            IAccordService service = AccordService.instance();
            service.epochReady(epoch, EpochReady::reads).get(service.agent().expireEpochWait(MILLISECONDS), MILLISECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException | TimeoutException e)
        {
            throw new RuntimeException(e);
        }
    }

}
