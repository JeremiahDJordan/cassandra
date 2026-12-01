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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.tcm.ownership.PlacementProvider;
import org.apache.cassandra.tcm.ownership.PlacementTransitionPlan;
import org.apache.cassandra.tcm.sequences.Move;
import org.apache.cassandra.tcm.sequences.UnbootstrapStreams;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CONSISTENT_SIMULTANEOUS_MOVES_ALLOW;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSIONED;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSION_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.MOVE_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.NORMAL;

/**
 * Drives the ring changes of this node before the metadata service is initialized, with DataStax 5.0's gossip
 * protocol, so that DataStax 5.0 nodes and nodes of this release follow them alike.
 * <p>
 * Each operation checks its preconditions, then admits itself in one task of the {@link GossipMetadataPublisher}: the
 * task fails while the metadata service is being initialized, derives the metadata from the current gossip states,
 * checks the preconditions again and plans the movements on it with the {@link PlacementProvider}, announces the
 * operation's first gossip status and publishes the metadata with it. An initialization that starts afterwards sees
 * the ring change, and one that started before refuses it. The operation then waits {@link StorageService#RING_DELAY_MILLIS}
 * for the ring to learn the status, streams with the planned movements and announces its last status.
 * <p>
 * A decommission or move is planned against a ring without other changes in flight, and refused while another node
 * joins, leaves or moves. No ring change is admitted while a keyspace uses transient replication, whose pending replicas
 * gossip mode follows only as full replicas.
 */
public final class GossipTopologyDriver
{
    private static final Logger logger = LoggerFactory.getLogger(GossipTopologyDriver.class);

    /**
     * Whether the ring changes of nodes in gossip mode go through this driver; until then they are refused before the
     * metadata service is initialized.
     */
    public static final boolean ACTIVE = false;

    // the operation this node drives, one at a time
    private static final AtomicReference<String> running = new AtomicReference<>();

    private GossipTopologyDriver()
    {
    }

    /**
     * Whether a ring change of this node goes through this driver: it is switched on and the node has no metadata
     * epoch yet.
     */
    public static boolean routes()
    {
        return ACTIVE && ClusterMetadataService.state() == ClusterMetadataService.State.GOSSIP;
    }

    /**
     * Decommissions this node as DataStax 5.0 does: it announces {@code LEAVING}, waits for the ring to learn it and
     * for the batches in flight, streams its ranges to their new replicas and its hints to a peer, announces
     * {@code LEFT} and, if asked to, shuts down its networking.
     */
    public static void decommission(boolean shutdownNetworking, boolean force)
    {
        StorageService.Mode mode = StorageService.instance.operationMode();
        if (mode == DECOMMISSIONED)
        {
            logger.info("This node was already decommissioned. There is no point in decommissioning it again.");
            return;
        }
        start("decommission");
        boolean announced = false;
        try
        {
            if (mode != StorageService.Mode.LEAVING && mode != NORMAL && mode != DECOMMISSION_FAILED)
                throw new UnsupportedOperationException("Node in " + mode + " state; wait for status to become normal or restart");

            // a decommission that announced LEAVING and failed resumes without streaming again what it streamed
            boolean resuming = ClusterMetadata.current().myNodeState() == NodeState.LEAVING && mode != NORMAL;
            announced = resuming;
            if (!resuming)
            {
                logger.info("resetting transferred ranges to force re-streaming");
                SystemKeyspace.resetTransferredRanges();
            }
            StorageService.instance.clearTransientMode();

            Pair<ClusterMetadata, PlacementTransitionPlan> admitted = admit(GossipMetadataPublisher.instance, metadata -> {
                NodeId self = metadata.myNodeId();
                checkNoTransientReplication(metadata);
                checkNoOtherRingChange(metadata, self);
                NodeState state = metadata.directory.peerState(self);
                if (state != NodeState.JOINED && !(resuming && state == NodeState.LEAVING))
                    throw new UnsupportedOperationException("local node is not a member of the token ring yet");
                if (state == NodeState.JOINED)
                    checkReplicationForDecommission(metadata, self, force);
                return Pair.create(metadata, placementProvider().planForDecommission(metadata, self, nonLocalKeyspaces(metadata)));
            }, planned -> {
                DatabaseDescriptor.getSeverityDuringDecommission().ifPresent(DynamicEndpointSnitch::addSeverity);
                Collection<Token> tokens = planned.left.tokenMap.tokens(planned.left.myNodeId());
                announce(StorageService.instance.valueFactory.leaving(tokens));
            });
            announced = true;

            long timeout = Math.max(StorageService.RING_DELAY_MILLIS, BatchlogManager.getBatchlogTimeout());
            logger.info("LEAVING: sleeping {} ms for batch processing and pending range setup", timeout);
            Uninterruptibles.sleepUninterruptibly(timeout, MILLISECONDS);

            ClusterMetadata metadata = admitted.left;
            PlacementTransitionPlan plan = admitted.right;
            NodeId self = metadata.myNodeId();
            try
            {
                checkNoOtherRingChangeAfterRingDelay(GossipMetadataPublisher.instance, metadata.tokenMap.tokens(self));
            }
            catch (UnsupportedOperationException e)
            {
                // the refusal leaves the node normal
                announced = false;
                throw e;
            }
            MovementMap movements = UnbootstrapStreams.movementMap(metadata.directory, self, plan.addToWrites(), plan.removeFromWrites());
            movements.forEach((params, eps) -> logger.info("Unbootstrap movements: {}: {}", params, eps));
            UnbootstrapStreams.unbootstrap(Schema.instance.getNonLocalStrategyKeyspaces(), movements);

            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.NEEDS_BOOTSTRAP);
            announce(StorageService.instance.valueFactory.left(metadata.tokenMap.tokens(self), Gossiper.computeExpireTime()));
            publishAnnouncement();
            long delay = Math.max(StorageService.RING_DELAY_MILLIS, Gossiper.intervalInMillis * 2);
            logger.info("Announcing that I have left the ring for {}ms", delay);
            Uninterruptibles.sleepUninterruptibly(delay, MILLISECONDS);
        }
        catch (ExecutionException e)
        {
            StorageService.instance.markDecommissionFailed();
            logger.error("Error while decommissioning node: {}", e.getCause().getMessage());
            throw new RuntimeException("Error while decommissioning node: " + e.getCause().getMessage());
        }
        catch (InterruptedException e)
        {
            StorageService.instance.markDecommissionFailed();
            Thread.currentThread().interrupt();
            throw new RuntimeException("Node interrupted while decommissioning");
        }
        catch (Throwable t)
        {
            // a decommission refused before it announced LEAVING leaves the node normal
            if (announced)
                StorageService.instance.markDecommissionFailed();
            logger.error("Error while decommissioning node: {}", t.getMessage());
            throw t;
        }
        finally
        {
            running.set(null);
        }
        if (shutdownNetworking)
            StorageService.instance.shutdownNetworking();
    }

    /**
     * Moves this node, which has a single token, to the new token as DataStax 5.0 does: it announces {@code MOVING},
     * waits for the ring to learn it, fetches the ranges it gains and sends those it loses, and announces
     * {@code NORMAL} with the new token.
     */
    public static void move(Token newToken)
    {
        if (newToken == null)
            throw new IllegalArgumentException("Can't move to the undefined (null) token.");
        start("move");
        boolean announced = false;
        try
        {
            StorageService.Mode mode = StorageService.instance.operationMode();
            if (mode != NORMAL && mode != MOVE_FAILED)
                throw new UnsupportedOperationException("Node in " + mode + " state; wait for status to become normal or restart");
            StorageService.instance.clearTransientMode();

            Pair<ClusterMetadata, PlacementTransitionPlan> admitted = admit(GossipMetadataPublisher.instance, metadata -> {
                NodeId self = metadata.myNodeId();
                checkNoTransientReplication(metadata);
                checkNoOtherRingChange(metadata, self);
                checkMove(metadata, self, newToken);
                return Pair.create(metadata, placementProvider().planForMove(metadata, self, Collections.singleton(newToken), nonLocalKeyspaces(metadata)));
            }, planned -> announce(StorageService.instance.valueFactory.moving(newToken)));
            announced = true;

            ClusterMetadata metadata = admitted.left;
            PlacementTransitionPlan plan = admitted.right;
            logger.info("MOVING: Moving {} from {} to {}.", FBUtilities.getBroadcastAddressAndPort(), metadata.tokenMap.tokens(metadata.myNodeId()), newToken);
            logger.info("MOVING: Sleeping {} ms before start streaming/fetching ranges", StorageService.RING_DELAY_MILLIS);
            Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, MILLISECONDS);
            try
            {
                checkNoOtherRingChangeAfterRingDelay(GossipMetadataPublisher.instance, metadata.tokenMap.tokens(metadata.myNodeId()));
            }
            catch (UnsupportedOperationException e)
            {
                // the refusal leaves the node normal
                announced = false;
                throw e;
            }

            StorageService.instance.repairPaxosForTopologyChange("move");
            DataPlacements placements = startPlacements(metadata, plan);
            MovementMap movements = Move.movementMap(FailureDetector.instance,
                                                     placements,
                                                     metadata.directory,
                                                     plan.toSplit,
                                                     plan.addToWrites(),
                                                     plan.moveReads(),
                                                     StorageService.useStrictConsistency);
            logger.info("MOVING: fetching new ranges and streaming old ranges");
            relocationStreams(Schema.instance.getNonLocalStrategyKeyspaces(), movements).execute().get();

            SystemKeyspace.updateLocalTokens(Collections.singleton(newToken));
            List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
            states.add(Pair.create(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(Collections.singleton(newToken))));
            states.addAll(status(StorageService.instance.valueFactory.normal(Collections.singleton(newToken))));
            Gossiper.instance.addLocalApplicationStates(states);
            publishAnnouncement();
            logger.debug("Successfully moved to new token {}", newToken);
        }
        catch (ExecutionException e)
        {
            StorageService.instance.markMoveFailed();
            throw new RuntimeException("Interrupted while waiting for stream/fetch ranges to finish: " + e.getMessage());
        }
        catch (InterruptedException e)
        {
            StorageService.instance.markMoveFailed();
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while moving");
        }
        catch (Throwable t)
        {
            if (announced)
                StorageService.instance.markMoveFailed();
            throw t;
        }
        finally
        {
            running.set(null);
        }
    }

    /**
     * The streams of this node for the movements of a move, which name no tables: a DataStax 5.0 source sends the
     * tables it has.
     */
    private static StreamPlan relocationStreams(Keyspaces keyspaces, MovementMap movements)
    {
        StreamPlan plan = new StreamPlan(StreamOperation.RELOCATION);
        Map<ReplicationParams, EndpointsByReplica> byReplication = movements.asMap();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            EndpointsByReplica endpoints = byReplication.get(keyspace.params.replication);
            if (endpoints == null)
                continue;
            for (Map.Entry<Replica, Replica> movement : endpoints.flattenEntries())
            {
                Replica destination = movement.getKey();
                Replica source = movement.getValue();
                logger.info("Stream source: {} destination: {}", source, destination);
                if (source.isSelf())
                    plan.transferRanges(destination.endpoint(), keyspace.name, RangesAtEndpoint.of(destination));
                else if (destination.isFull())
                    plan.requestRanges(source.endpoint(), keyspace.name, RangesAtEndpoint.of(destination), RangesAtEndpoint.empty(destination.endpoint()));
                else
                    plan.requestRanges(source.endpoint(), keyspace.name, RangesAtEndpoint.empty(destination.endpoint()), RangesAtEndpoint.of(destination));
            }
        }
        return plan;
    }

    /**
     * Abandons a decommission or move that another node's ring change, gossiped after this node's admission, now
     * overlaps, as two operations started at once both see each other only after their ring delays: this node, which
     * hasn't streamed since the admission, announces {@code NORMAL} with its tokens again, and the operation is refused
     * as at admission.
     */
    private static void checkNoOtherRingChangeAfterRingDelay(GossipMetadataPublisher publisher, Collection<Token> tokens)
    {
        UnsupportedOperationException refusal = publisher.runBlocking(p -> {
            ClusterMetadata current = p.publish(null, () -> {});
            if (current == null)
                throw new IllegalStateException("The metadata service was initialized; retry the operation");
            try
            {
                checkNoOtherRingChange(current, current.myNodeId());
                return null;
            }
            catch (UnsupportedOperationException e)
            {
                List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
                states.add(Pair.create(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens)));
                states.addAll(status(StorageService.instance.valueFactory.normal(tokens)));
                Gossiper.instance.addLocalApplicationStates(states);
                p.publish(null, () -> {});
                return e;
            }
        });
        if (refusal != null)
            throw refusal;
    }

    private static void start(String operation)
    {
        String other = running.compareAndExchange(null, operation);
        if (other != null)
            throw new IllegalStateException("This node is already running a " + other + "; wait for it to complete");
    }

    /**
     * Admits a ring change in one publisher task: fails while the metadata service is being initialized, publishes
     * the metadata derived from the current gossip states, checks and plans the change on it, announces the change and
     * publishes the metadata derived with the announcement.
     *
     * @return the plan
     * @throws GossipMetadataPublisher.FencedException while the metadata service is being initialized
     */
    @VisibleForTesting
    static <T> T admit(GossipMetadataPublisher publisher, Function<ClusterMetadata, T> checkAndPlan, Consumer<T> announce)
    {
        return publisher.runBlocking(p -> {
            p.checkFence();
            ClusterMetadata current = p.publish(null, () -> {});
            if (current == null)
                throw new IllegalStateException("The metadata service was initialized; retry the operation");
            T plan = checkAndPlan.apply(current);
            announce.accept(plan);
            p.publish(null, () -> {});
            return plan;
        });
    }

    /**
     * Publishes the metadata with the status this node announced, or, while the publisher is frozen, leaves it to the
     * derivation that follows.
     */
    private static void publishAnnouncement()
    {
        try
        {
            GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));
        }
        catch (GossipMetadataPublisher.FencedException e)
        {
            GossipRingListener.ringChanged();
        }
    }

    private static void announce(VersionedValue status)
    {
        Gossiper.instance.addLocalApplicationStates(status(status));
    }

    private static List<Pair<ApplicationState, VersionedValue>> status(VersionedValue status)
    {
        List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
        states.add(Pair.create(ApplicationState.STATUS_WITH_PORT, status));
        states.add(Pair.create(ApplicationState.STATUS, status));
        return states;
    }

    /**
     * Refuses a ring change while a keyspace uses transient replication: before the metadata service is initialized,
     * pending transient replicas are followed as full replicas.
     */
    @VisibleForTesting
    static void checkNoTransientReplication(ClusterMetadata metadata)
    {
        for (KeyspaceMetadata keyspace : metadata.schema.getKeyspaces())
        {
            if (keyspace.replicationStrategy.getReplicationFactor().hasTransientReplicas())
                throw new UnsupportedOperationException(String.format("Ring changes before the cluster metadata service is initialized are not supported " +
                                                                      "while a keyspace uses transient replication: %s", keyspace.name));
        }
    }

    /**
     * Refuses a decommission or move while another node joins, leaves or moves: the plan is made against a settled
     * ring.
     */
    @VisibleForTesting
    static void checkNoOtherRingChange(ClusterMetadata metadata, NodeId self)
    {
        List<String> others = otherRingChanges(metadata, self);
        if (!others.isEmpty())
            throw new UnsupportedOperationException("Other bootstrapping/leaving/moving nodes detected, cannot change the ring " +
                                                    "before the cluster metadata service is initialized until they complete: " + others);
    }

    /**
     * Refuses a bootstrap or replacement while another node joins, leaves or moves, as DataStax 5.0 does with
     * {@code cassandra.consistent.rangemovement} true unless simultaneous moves are allowed.
     */
    @VisibleForTesting
    static void checkJoinRangeMovement(ClusterMetadata metadata, NodeId self, boolean strictConsistency, boolean allowSimultaneousMoves)
    {
        List<String> others = otherRingChanges(metadata, self);
        if (strictConsistency && !allowSimultaneousMoves && !others.isEmpty())
            throw new UnsupportedOperationException(String.format("Other bootstrapping/leaving/moving nodes detected, cannot bootstrap while %s is true. Nodes detected: %s",
                                                                  CassandraRelevantProperties.CONSISTENT_RANGE_MOVEMENT.getKey(), others));
    }

    /** DataStax 5.0 allows simultaneous moves only with a single token. */
    static boolean allowSimultaneousMoves()
    {
        return CONSISTENT_SIMULTANEOUS_MOVES_ALLOW.getBoolean() && DatabaseDescriptor.getNumTokens() == 1;
    }

    private static List<String> otherRingChanges(ClusterMetadata metadata, NodeId self)
    {
        List<String> others = new ArrayList<>();
        Directory directory = metadata.directory;
        for (Map.Entry<NodeId, NodeState> entry : directory.states.entrySet())
        {
            if (entry.getKey().equals(self))
                continue;
            switch (entry.getValue())
            {
                case BOOTSTRAPPING:
                case BOOT_REPLACING:
                case LEAVING:
                case MOVING:
                    others.add(directory.endpoint(entry.getKey()) + " " + entry.getValue());
            }
        }
        return others;
    }

    /**
     * Refuses a decommission that leaves fewer nodes than a keyspace's replication factor, in this node's datacenter
     * for a {@link NetworkTopologyStrategy} keyspace, unless forced, as DataStax 5.0 does.
     */
    @VisibleForTesting
    static void checkReplicationForDecommission(ClusterMetadata metadata, NodeId self, boolean force)
    {
        Directory directory = metadata.directory;
        Set<NodeId> members = metadata.tokenMap.tokens().stream()
                                       .map(metadata.tokenMap::owner)
                                       .filter(node -> directory.peerState(node) != NodeState.LEAVING)
                                       .collect(Collectors.toSet());
        if (members.size() < 2 && members.contains(self))
            throw new UnsupportedOperationException("no other normal nodes in the ring; decommission would be pointless");
        if (force)
            return;

        String dc = directory.location(self).datacenter;
        for (KeyspaceMetadata keyspace : nonLocalKeyspaces(metadata))
        {
            int rf;
            Set<NodeId> nodes;
            if (keyspace.replicationStrategy instanceof NetworkTopologyStrategy)
            {
                rf = ((NetworkTopologyStrategy) keyspace.replicationStrategy).getReplicationFactor(dc).allReplicas;
                nodes = members.stream().filter(node -> directory.location(node).datacenter.equals(dc)).collect(Collectors.toSet());
            }
            else
            {
                rf = keyspace.replicationStrategy.getReplicationFactor().allReplicas;
                nodes = members;
            }
            if (nodes.size() <= rf && nodes.contains(self))
                throw new UnsupportedOperationException("Not enough live nodes to maintain replication factor in keyspace "
                                                        + keyspace.name + " (RF = " + rf + ", N = " + nodes.size() + ")."
                                                        + " Perform a forceful decommission to ignore.");
        }
    }

    @VisibleForTesting
    static void checkMove(ClusterMetadata metadata, NodeId self, Token newToken)
    {
        NodeState state = metadata.directory.peerState(self);
        if (state != NodeState.JOINED && state != NodeState.MOVING)
            throw new UnsupportedOperationException("local node is not a member of the token ring yet");
        if (metadata.tokenMap.tokens().contains(newToken))
            throw new IllegalArgumentException(String.format("target token %s is already owned by another node.", newToken));
        // this doesn't make any sense in a vnodes environment
        if (metadata.tokenMap.tokens(self).size() > 1)
        {
            logger.error("Invalid request to move(Token); This node has more than one token and cannot be moved thusly.");
            throw new UnsupportedOperationException("This node has more than one token and cannot be moved thusly.");
        }
    }

    private static Keyspaces nonLocalKeyspaces(ClusterMetadata metadata)
    {
        return metadata.schema.getKeyspaces().filter(keyspace -> !keyspace.params.replication.isLocal());
    }

    /**
     * The placements a ring change streams from: those of the ring before the change, with its ranges split at the new
     * tokens and its new replicas added to the writes, as the metadata service has them when the sequence streams.
     */
    private static DataPlacements startPlacements(ClusterMetadata metadata, PlacementTransitionPlan plan)
    {
        DataPlacements base = placementProvider().calculatePlacements(metadata.nextEpoch(), metadata.tokenMap.toRanges(), metadata, nonLocalKeyspaces(metadata));
        DataPlacements split = plan.toSplit.apply(metadata.directory, metadata.nextEpoch(), base);
        return plan.addToWrites().apply(metadata.directory, metadata.nextEpoch(), split);
    }

    private static PlacementProvider placementProvider()
    {
        return ClusterMetadataService.instance().placementProvider();
    }
}
