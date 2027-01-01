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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.repair.autorepair.AutoRepairUtils;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Startup;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.discovery.Discovery;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.tcm.ownership.PlacementProvider;
import org.apache.cassandra.tcm.ownership.PlacementTransitionPlan;
import org.apache.cassandra.tcm.sequences.BootstrapAndJoin;
import org.apache.cassandra.tcm.sequences.BootstrapAndReplace;
import org.apache.cassandra.tcm.sequences.Move;
import org.apache.cassandra.tcm.sequences.ReplaceSameAddress;
import org.apache.cassandra.tcm.sequences.UnbootstrapStreams;
import org.apache.cassandra.tracing.TraceKeyspace;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.CONSISTENT_SIMULTANEOUS_MOVES_ALLOW;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_ENDPOINTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_VERSIONS;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSIONED;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSION_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.MOVE_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.NORMAL;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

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

    // as DataStax 5.0 waits for the schema by default
    private static final long SCHEMA_DELAY_MILLIS = 30_000;

    // the operation this node drives, one at a time
    private static final AtomicReference<String> running = new AtomicReference<>();
    // the node this node removes as the removal coordinator
    private static volatile InetAddressAndPort removing;
    private static volatile UUID removingHostId;
    private static volatile Collection<Token> removingTokens;
    // whether this node starts a new gossip-mode ring
    private static volatile boolean founding;
    // the host id of the node a replacement at its address replaces, as the ring showed it when this node started
    private static volatile UUID replacedHostId;

    private GossipTopologyDriver()
    {
    }

    /**
     * Whether a ring change of this node goes through this driver: the node has no metadata epoch yet.
     */
    public static boolean routes()
    {
        return ClusterMetadataService.state() == ClusterMetadataService.State.GOSSIP;
    }

    /**
     * Decommissions this node as DataStax 5.0 does: it announces {@code LEAVING}, waits for the ring to learn it and
     * for the batches in flight, streams its ranges to their new replicas and its hints to a peer, announces
     * {@code LEFT} and, if asked to, shuts down its networking.
     */
    public static void decommission(boolean shutdownNetworking, boolean force)
    {
        DseUpgradeGuards.refuseWhileUpgrading("decommission");
        StorageService.Mode mode = StorageService.instance.operationMode();
        if (mode == DECOMMISSIONED)
        {
            logger.info("This node was already decommissioned. There is no point in decommissioning it again.");
            return;
        }
        if (mode != StorageService.Mode.LEAVING && mode != NORMAL && mode != DECOMMISSION_FAILED)
            throw new UnsupportedOperationException("Node in " + mode + " state; wait for status to become normal or restart");
        StorageService.instance.checkNoKeptBatches();
        start("decommission");
        logger.debug("DECOMMISSIONING");
        boolean announced = false;
        try
        {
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
            String message = BatchlogManager.failureMessage(e.getCause());
            logger.error("Error while decommissioning node: {}", message);
            throw new RuntimeException("Error while decommissioning node: " + message);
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
     * Removes a dead node with DataStax 5.0's protocol, this node coordinating: after making sure the node doesn't
     * gossip for {@link StorageService#RING_DELAY_MILLIS}, it gossips the node as removing with itself as the removal
     * coordinator, and waits until every live node that gains replicas of the node's ranges, itself included, has
     * fetched them and confirmed with {@code REPLICATION_DONE_REQ}, also after a failed stream. Then it removes the
     * node and gossips it as removed. A node that never confirms holds the removal until {@link #forceRemoveCompletion}.
     *
     * @param force if the node is being removed, by this node or as gossip shows, completes the removals in progress as
     *              {@link #forceRemoveCompletion} does; otherwise ignored, as the removal doesn't check the replication
     *              factor
     */
    public static void removeNode(UUID hostId, boolean force)
    {
        if (force && (hostId.equals(removingHostId) || isGossipedRemoving(hostId)))
        {
            forceRemoveCompletion();
            return;
        }
        DseUpgradeGuards.refuseWhileUpgrading("removenode");
        start("removenode");
        try
        {
            removeNode(hostId);
        }
        finally
        {
            running.set(null);
        }
    }

    private static void removeNode(UUID hostId)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        ClusterMetadata metadata = ClusterMetadata.current();
        InetAddressAndPort endpoint = checkRemoval(metadata, hostId);
        if (metadata.directory.peerState(endpoint) == NodeState.LEAVING)
            logger.warn("Node {} is already being removed, continuing removal anyway", endpoint);
        if (!StorageService.instance.replicatingNodes().isEmpty())
            throw new UnsupportedOperationException("This node is already processing a removal. Wait for it to complete, or, if it has failed, use 'removenode --force <host id>' with the host id of the node being removed.");
        UUID localHostId = metadata.directory.hostId(metadata.myNodeId());

        int generation = Gossiper.instance.getEndpointStateForEndpoint(endpoint).getHeartBeatState().getGeneration();
        logger.info("Removing host: {}", hostId);
        logger.info("Sleeping for {}ms to ensure {} does not change", StorageService.RING_DELAY_MILLIS, endpoint);
        Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, MILLISECONDS);

        Collection<Token> tokens;
        try
        {
            tokens = admit(GossipMetadataPublisher.instance, current -> {
                InetAddressAndPort again = checkRemoval(current, hostId);
                if (!again.equals(endpoint) || Gossiper.instance.getEndpointStateForEndpoint(endpoint).getHeartBeatState().getGeneration() != generation)
                    throw new RuntimeException("Endpoint " + endpoint + " generation changed while trying to remove it");
                checkNoTransientReplication(current);
                // set before the gossip shows the removal, which the gaining nodes confirm
                StorageService.instance.replicatingNodes().addAll(replicatingNodes(current, current.directory.peerId(endpoint)));
                removing = endpoint;
                removingHostId = hostId;
                return current.tokenMap.tokens(current.directory.peerId(endpoint));
            }, removed -> Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.advertiseRemoving(endpoint, hostId, localHostId)));
        }
        catch (Throwable t)
        {
            clearRemoval();
            throw t;
        }
        removingTokens = tokens;
        try
        {
            // this node fetches what it gains as every other node does, and confirms to itself
            GossipReplicaRestoration.restoreLater(endpoint);
            while (!StorageService.instance.replicatingNodes().isEmpty())
                Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);

            // unless forceRemoveCompletion completed it
            if (removing != null)
                completeRemoval(endpoint, hostId, tokens);
        }
        finally
        {
            clearRemoval();
        }
        logger.info("Removed {} ({})", endpoint, hostId);
    }

    /**
     * The host id {@code nodetool removenode} names: DataStax 5.0's {@code removenode force} is
     * {@code removenode --force <host id>} here.
     */
    public static UUID removalHostId(String hostId)
    {
        if ("force".equalsIgnoreCase(hostId))
            throw new IllegalArgumentException("Before the cluster metadata service is initialized, complete a removal with removenode --force <host id>");
        try
        {
            return UUID.fromString(hostId);
        }
        catch (IllegalArgumentException e)
        {
            throw new UnsupportedOperationException("Host ID not found.");
        }
    }

    /**
     * Completes the removal this node coordinates without waiting for the gaining nodes that haven't confirmed, and
     * removes the other nodes gossip shows as removing, as DataStax 5.0's {@code removenode force} does.
     */
    public static void forceRemoveCompletion()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        List<InetAddressAndPort> removingEndpoints = new ArrayList<>();
        for (Map.Entry<NodeId, NodeState> entry : metadata.directory.states.entrySet())
        {
            InetAddressAndPort endpoint = metadata.directory.endpoint(entry.getKey());
            if (entry.getValue() == NodeState.LEAVING && VersionedValue.REMOVING_TOKEN.equals(status(endpoint)))
                removingEndpoints.add(endpoint);
        }
        if (StorageService.instance.replicatingNodes().isEmpty() && removingEndpoints.isEmpty())
        {
            logger.warn("No nodes to force removal on, call 'removenode' first");
            return;
        }
        DseUpgradeGuards.warnIfUpgrading("removenode force", removingEndpoints);
        logger.warn("Removal not confirmed for {}", StorageService.instance.replicatingNodes());
        for (InetAddressAndPort endpoint : removingEndpoints)
        {
            NodeId node = metadata.directory.peerId(endpoint);
            completeRemoval(endpoint, metadata.directory.hostId(node), metadata.tokenMap.tokens(node));
        }
        clearRemoval();
    }

    /**
     * The removal this node coordinates, as DataStax 5.0 shows it.
     */
    public static String removalStatus(boolean withPort)
    {
        InetAddressAndPort endpoint = removing;
        Collection<Token> tokens = removingTokens;
        if (endpoint == null || tokens == null)
            return "No token removals in process.";
        List<String> waiting = StorageService.instance.replicatingNodes().stream()
                                             .map(node -> node.toString(withPort))
                                             .collect(Collectors.toList());
        return String.format("Removing token (%s). Waiting for replication confirmation from [%s].",
                             tokens.iterator().next(), String.join(",", waiting));
    }

    /**
     * Gossips the endpoint as left after making sure it doesn't gossip for {@link StorageService#RING_DELAY_MILLIS},
     * as DataStax 5.0's assassinate does.
     */
    public static void assassinate(InetAddressAndPort endpoint)
    {
        DseUpgradeGuards.warnIfUpgrading("assassinate", endpoint);
        assassinate(GossipMetadataPublisher.instance, endpoint);
    }

    /**
     * @throws GossipMetadataPublisher.FencedException while the metadata service is being initialized, as for the
     *                                                 other ring changes
     */
    @VisibleForTesting
    static void assassinate(GossipMetadataPublisher publisher, InetAddressAndPort endpoint)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId node = metadata.directory.peerId(endpoint);
        Collection<Token> tokens = node == null ? Collections.emptyList() : metadata.tokenMap.tokens(node);
        if (tokens.isEmpty())
        {
            logger.warn("Trying to assassinate an endpoint {} that does not have any tokens assigned. This should not have happened, trying to continue with a random token.", endpoint);
            tokens = Collections.singletonList(metadata.partitioner.getRandomToken());
        }
        logger.warn("Assassinating {} via gossip", endpoint);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        int generation = state == null ? 0 : state.getHeartBeatState().getGeneration();
        int heartbeat = state == null ? 0 : state.getHeartBeatState().getHeartBeatVersion();
        if (state != null)
        {
            logger.info("Sleeping for {}ms to ensure {} does not change", StorageService.RING_DELAY_MILLIS, endpoint);
            Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, MILLISECONDS);
        }
        Collection<Token> left = tokens;
        admit(publisher, current -> endpoint, assassinated -> Gossiper.instance.assassinateInGossipMode(endpoint, generation, heartbeat, left));
        Uninterruptibles.sleepUninterruptibly(Gossiper.intervalInMillis * 4, MILLISECONDS);
        logger.warn("Finished assassinating {}", endpoint);
    }

    /**
     * The endpoint of the node to remove, refusing what DataStax 5.0 refuses: an unknown host id, a node outside the
     * ring, this node, a live node.
     */
    @VisibleForTesting
    static InetAddressAndPort checkRemoval(ClusterMetadata metadata, UUID hostId)
    {
        NodeId node = metadata.directory.nodeIdFromHostId(hostId);
        InetAddressAndPort endpoint = node == null ? null : metadata.directory.endpoint(node);
        if (endpoint == null)
            throw new UnsupportedOperationException("Host ID not found.");
        if (metadata.tokenMap.tokens(node).isEmpty())
            throw new UnsupportedOperationException("Node to be removed is not a member of the token ring");
        if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
            throw new UnsupportedOperationException("Cannot remove self");
        if (Gossiper.instance.getLiveMembers().contains(endpoint))
            throw new UnsupportedOperationException("Node " + endpoint + " is alive and owns this ID. Use decommission command to remove it from the ring");
        return endpoint;
    }

    /**
     * The live nodes that gain replicas of the removed node's ranges in keyspaces with more than one replica, which
     * confirm the removal; a down node is left out with a warning, as DataStax 5.0 does.
     */
    @VisibleForTesting
    static Set<InetAddressAndPort> replicatingNodes(ClusterMetadata metadata, NodeId removed)
    {
        Keyspaces keyspaces = nonLocalKeyspaces(metadata);
        Map<ReplicationParams, EndpointsByReplica> changed = GossipPendingRanges.changedReplicasForLeaving(metadata, removed, keyspaces);
        Set<InetAddressAndPort> replicating = new HashSet<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            // with a single replica the data is lost, so there is nothing to wait for
            if (keyspace.replicationStrategy.getReplicationFactor().allReplicas == 1)
                continue;
            EndpointsByReplica changedReplicas = changed.get(keyspace.params.replication);
            if (changedReplicas == null)
                continue;
            for (Replica replica : changedReplicas.flattenValues())
            {
                if (FailureDetector.instance.isAlive(replica.endpoint()))
                    replicating.add(replica.endpoint());
                else
                    logger.warn("Endpoint {} is down and will not receive data for re-replication of {}", replica.endpoint(), metadata.directory.endpoint(removed));
            }
        }
        return replicating;
    }

    // removes the node from gossip and the peers table, drops its hints once writes to it have timed out, and gossips it as removed
    private static void completeRemoval(InetAddressAndPort endpoint, UUID hostId, Collection<Token> tokens)
    {
        logger.info("Removing tokens {} for {}", tokens, endpoint);
        // enough time for writes to expire and the timeout callbacks, which write most hints, to fire
        long delay = DatabaseDescriptor.getMinRpcTimeout(MILLISECONDS) + DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS);
        ScheduledExecutors.optionalTasks.schedule(() -> HintsService.instance.excise(hostId), delay, MILLISECONDS);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.removeEndpoint(endpoint));
        Nodes.peers().remove(endpoint, true, false);
        Gossiper.instance.advertiseTokenRemoved(endpoint, hostId);
        publishAnnouncement();
    }

    private static void clearRemoval()
    {
        removing = null;
        removingHostId = null;
        removingTokens = null;
        StorageService.instance.replicatingNodes().clear();
    }

    private static boolean isGossipedRemoving(UUID hostId)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId node = metadata.directory.nodeIdFromHostId(hostId);
        return node != null && VersionedValue.REMOVING_TOKEN.equals(status(metadata.directory.endpoint(node)));
    }

    private static String status(InetAddressAndPort endpoint)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        return state == null ? null : state.getStatus();
    }

    /**
     * Registers this node without a commit: its host id, location, addresses and release in its gossip state make it a
     * node of the gossip-mode directory, without a status until it joins. A node that has a host id keeps it, a
     * replacement of a node at the same address takes that node's host id, as DataStax 5.0 does, so that it gets that
     * node's hints, and a new node gets a random one.
     *
     * @return this node's id in the cluster metadata the registration publishes
     */
    public static NodeId register()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        UUID hostId = SystemKeyspace.getLocalHostId();
        NodeId id = metadata.directory.peerId(self);
        boolean present = id != null && metadata.directory.peerState(id) != NodeState.LEFT;
        if (present && metadata.directory.hostId(id).equals(hostId))
            return id;

        DatabaseDescriptor.getInitialLocationProvider().validate(metadata);
        if (StorageService.isReplacingSameAddress())
        {
            if (replacedHostId == null)
                throw new IllegalStateException("Tried to replace same address, but node does not seem to be registered");
            hostId = replacedHostId;
        }
        else if (present && !(metadata.directory.peerState(id) == NodeState.BOOTSTRAPPING && StorageService.instance.shouldBootstrap()))
        {
            throw new IllegalStateException(String.format("A node with address %s already exists, cancelling join. Use cassandra.replace_address if you want to replace this node.", self));
        }
        else if (hostId == null)
        {
            hostId = UUID.randomUUID();
        }
        SystemKeyspace.setLocalHostId(hostId);

        VersionedValue.VersionedValueFactory valueFactory = StorageService.instance.valueFactory;
        NodeAddresses addresses = NodeAddresses.current();
        // not the locator's: it takes the location from the directory if that had a node at this address at startup, whose
        // states gossip doesn't keep
        Location location = DatabaseDescriptor.getInitialLocationProvider().initialLocation();
        List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
        states.add(Pair.create(ApplicationState.HOST_ID, valueFactory.hostId(hostId)));
        states.add(Pair.create(ApplicationState.DC, valueFactory.datacenter(location.datacenter)));
        states.add(Pair.create(ApplicationState.RACK, valueFactory.rack(location.rack)));
        states.add(Pair.create(ApplicationState.RELEASE_VERSION, valueFactory.releaseVersion()));
        states.add(Pair.create(ApplicationState.RPC_ADDRESS, valueFactory.rpcaddress(addresses.nativeAddress.getAddress())));
        states.add(Pair.create(ApplicationState.NATIVE_ADDRESS_AND_PORT, valueFactory.nativeaddressAndPort(addresses.nativeAddress)));
        states.add(Pair.create(ApplicationState.INTERNAL_ADDRESS_AND_PORT, valueFactory.internalAddressAndPort(addresses.localAddress)));
        states.add(Pair.create(ApplicationState.SCHEMA, valueFactory.schema(metadata.schema.getVersion())));
        Gossiper.instance.addLocalApplicationStates(states);
        GossipMetadataPublisher.instance.runBlocking(p -> p.publish(null, () -> {}));

        NodeId registered = ClusterMetadata.current().directory.peerId(self);
        if (registered == null)
            throw new IllegalStateException("Could not register " + self + " in the gossip-mode cluster metadata");
        logger.info("Registered with endpoint {}, host id {}, through gossip", self, hostId);
        return registered;
    }

    // a new node is refused at the address of a node the ring has states for, unless that node left or was removed, or
    // its bootstrap failed and this node bootstraps, as in DataStax 5.0, which also lets a bootstrapping node take the
    // address of a moving, leaving or replacing node; a hibernating node is a replacement that was attempted
    private static boolean isAddressTaken(EndpointState previous)
    {
        if (Gossiper.isHibernate(previous))
            return true;
        if (previous.getApplicationState(ApplicationState.HOST_ID) == null || Gossiper.instance.isDeadState(previous))
            return false;
        return !(VersionedValue.STATUS_BOOTSTRAPPING.equals(previous.getStatus()) && StorageService.instance.shouldBootstrap());
    }

    /**
     * Gives a new node that joins a gossip-mode ring the cluster metadata derived from the gossip states its shadow
     * round got, and gossip these states, instead of the vote for a metadata service; not those that gossip ignores
     * ({@link DsePeers#ignoresGossipState}).
     */
    public static void initializeForGossipJoin(Map<InetAddressAndPort, EndpointState> shadowRoundStates)
    {
        refuseNewNodeWhileUpgradingFromDse();
        Map<InetAddressAndPort, EndpointState> states = DsePeers.withoutIgnoredGossipStates(shadowRoundStates);
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        EndpointState previous = shadowRoundStates.get(self);
        if (previous != null && !StorageService.isReplacingSameAddress() && isAddressTaken(previous))
            throw new IllegalStateException(String.format("A node with address %s already exists, cancelling join. Use cassandra.replace_address if you want to replace this node.", self));
        ClusterMetadata schemaOnly = GossipHelper.emptyWithSchemaFromSystemTables().forceEpoch(Epoch.UPGRADE_GOSSIP);
        ClusterMetadata initial = GossipHelper.fromEndpointStates(schemaOnly.schema, states);
        logger.info("Created initial ClusterMetadata {} to join the ring through gossip", initial.conciseToString());
        LocalLog log = ClusterMetadataService.instance().log();
        ClusterMetadata empty = log.metadata();
        // the listeners get the schema alone, as the log's ready() gives it to them on a node that booted before, then
        // the ring is set without notifying them, as the gossip states it comes from are already in gossip
        log.unsafeSetCommittedFromGossip(schemaOnly);
        log.notifyListeners(empty);
        log.unsafeSetCommittedFromGossip(initial);
        NodeId replaced = initial.directory.peerId(FBUtilities.getBroadcastAddressAndPort());
        if (StorageService.isReplacingSameAddress() && replaced != null)
            replacedHostId = initial.directory.hostId(replaced);
        // a new node records the mode it starts in as the upgraded nodes did, so that it keeps their layout
        if (DatabaseDescriptor.getStorageCompatibilityMode().isBefore(6))
            UpgradeSourceRecord.record(DatabaseDescriptor.getStorageCompatibilityMode());
        Startup.populateGossip(initial, states, null);
        Gossiper.instance.maybeInitializeLocalState(SystemKeyspace.incrementAndGetGeneration());
    }

    /**
     * Refuses a start from the stored peers, as no seed answered, of a node whose bootstrap isn't complete: the stored
     * state would make it a member of the ring with the tokens it saved before streaming. DataStax 5.0 refuses it too.
     */
    public static void checkStartFromStoredPeers() throws StartupException
    {
        if (routes() && !SystemKeyspace.bootstrapComplete())
            throw new StartupException(StartupException.ERR_WRONG_MACHINE_STATE,
                                       "Unable to contact any seeds: " + DatabaseDescriptor.getSeeds() + "; a node whose bootstrap isn't " +
                                       "complete starts only when a seed answers");
    }

    /**
     * Starts a new gossip-mode ring on a seed that found no other node, as a DataStax 5.0 seed starts alone; the seed
     * joins without streaming and writes the definitions of the replicated system keyspaces in its schema layout.
     */
    public static void initializeForGossipFound()
    {
        founding = true;
        initializeForGossipJoin(Collections.emptyMap());
    }

    /**
     * Joins the ring through gossip on the node's first boot, or resumes its bootstrap: a new node bootstraps, or joins
     * without streaming if it is a seed or doesn't bootstrap; a replacement streams the replaced node's ranges and takes
     * its tokens. Write survey mode isn't supported before the metadata service is initialized.
     *
     * @return false if this node has nothing to join or resume, as a member of the ring that isn't moving
     */
    public static boolean startup(boolean finishJoiningRing, boolean shouldBootstrap, boolean isReplacing)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        NodeState state = metadata.directory.peerState(metadata.myNodeId());
        boolean resuming = state == NodeState.BOOTSTRAPPING || state == NodeState.BOOT_REPLACING;
        boolean replacingSameAddress = isReplacing && StorageService.isReplacingSameAddress() && state == NodeState.JOINED;
        if (state == NodeState.MOVING)
        {
            // the ring keeps the move this node announced, which the same move completes
            logger.info("This node was moving when it stopped; run the same nodetool move again to complete it");
            StorageService.instance.markMoveFailed();
            return true;
        }
        if (state != NodeState.REGISTERED && !resuming && !replacingSameAddress)
            return false;
        if (!finishJoiningRing)
            throw new IllegalStateException("Write survey mode is not supported before the cluster metadata service is initialized; " +
                                            "start the node without -D" + CassandraRelevantProperties.TEST_WRITE_SURVEY.getKey());
        refuseNewNodeWhileUpgradingFromDse();
        start("bootstrap");
        try
        {
            awaitJoinedPeersMarkedUp();
            if (isReplacing)
                replace(shouldBootstrap, replacingSameAddress);
            else
                join(shouldBootstrap || (resuming && SystemKeyspace.bootstrapInProgress()));
        }
        finally
        {
            running.set(null);
        }
        return true;
    }

    // a former DSE node restarts on its own data, imported with its bootstrap complete
    private static void refuseNewNodeWhileUpgradingFromDse()
    {
        if (!SystemKeyspace.bootstrapComplete())
            DseUpgradeGuards.refuseAtStartupWhileUpgrading(StorageService.instance.isReplacing() ? "replacing a node" : "bootstrapping a new node");
    }

    /**
     * Resumes a bootstrap that failed, as {@code nodetool bootstrap resume} asks.
     */
    public static void resumeBootstrap()
    {
        start("bootstrap");
        try
        {
            if (DatabaseDescriptor.getReplaceAddress() != null && !SystemKeyspace.bootstrapComplete())
                replace(true, StorageService.isReplacingSameAddress());
            else
                join(true);
        }
        finally
        {
            running.set(null);
        }
    }

    private static void join(boolean bootstrap)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        if (bootstrap)
        {
            if (SystemKeyspace.bootstrapInProgress())
                logger.warn("Detected previous bootstrap failure; retrying");
            else
                SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.IN_PROGRESS);
            logger.info("JOINING: waiting for ring information");
            awaitSchemaAgreement(GossipSchemaCoordinator.instance());
            logger.info("JOINING: schema complete, ready to bootstrap");
        }
        Collection<Token> saved = SystemKeyspace.getSavedTokens();
        Collection<Token> tokens = saved.isEmpty() ? BootStrapper.getBootstrapTokens(ClusterMetadata.current(), self) : saved;
        if (!saved.isEmpty() && saved.size() != DatabaseDescriptor.getNumTokens())
            throw new ConfigurationException("Cannot change the number of tokens from " + saved.size() + " to " + DatabaseDescriptor.getNumTokens());

        Pair<ClusterMetadata, PlacementTransitionPlan> admitted = admit(GossipMetadataPublisher.instance, metadata -> {
            NodeId node = metadata.myNodeId();
            checkNoTransientReplication(metadata);
            checkJoinRangeMovement(metadata, node, StorageService.useStrictConsistency, allowSimultaneousMoves());
            NodeState state = metadata.directory.peerState(node);
            if (state != NodeState.REGISTERED && state != NodeState.BOOTSTRAPPING)
                throw new UnsupportedOperationException("This node is already a member of the token ring; bootstrap aborted. (If replacing a dead node, remove the old one from the ring first.)");
            for (Token token : tokens)
            {
                NodeId owner = metadata.tokenMap.owner(token);
                if (owner != null && !owner.equals(node))
                    throw new ConfigurationException("Bootstrapping to existing token " + token + " is not allowed (decommission/removenode the old node first).");
            }
            return Pair.create(metadata, bootstrap ? placementProvider().planForJoin(metadata, node, new HashSet<>(tokens), nonLocalKeyspaces(metadata)) : null);
        }, planned -> {
            if (bootstrap)
            {
                logger.info("JOINING: calculation complete, ready to bootstrap");
                List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
                states.add(Pair.create(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens)));
                states.addAll(status(StorageService.instance.valueFactory.bootstrapping(tokens)));
                Gossiper.instance.addLocalApplicationStates(states);
            }
        });

        if (bootstrap)
        {
            logger.info("JOINING: sleeping {} ms for pending range setup", StorageService.RING_DELAY_MILLIS);
            Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, MILLISECONDS);
            checkSeenAnySeed();
            ClusterMetadata metadata = admitted.left;
            PlacementTransitionPlan plan = admitted.right;
            Pair<MovementMap, MovementMap> movements = BootstrapAndJoin.getMovementMaps(metadata.directory, self, startPlacements(metadata, plan),
                                                                                        plan.addToWrites(), plan.removeFromWrites());
            if (!BootstrapAndJoin.bootstrap(tokens, StorageService.INDEFINITE, metadata, null, movements.left, movements.right))
            {
                StorageService.instance.markBootstrapFailed();
                logger.warn("Some data streaming failed. Use nodetool to check bootstrap state and resume. For more, see `nodetool help bootstrap`. {}", SystemKeyspace.getBootstrapState());
                return;
            }
        }
        // before the tokens and the completed bootstrap are saved, after which a restart doesn't found the ring again
        if (founding)
            writeReplicatedSystemKeyspaces();
        finishJoiningRing(tokens, bootstrap, null);
    }

    // as rows: the gossip-mode schema holds these definitions already, so a schema change would write nothing; seeds that
    // found rings at the same time write the same rows
    private static void writeReplicatedSystemKeyspaces()
    {
        List<Pair<KeyspaceMetadata, Long>> keyspaces = new ArrayList<>();
        keyspaces.add(Pair.create(TraceKeyspace.metadata(), TraceKeyspace.GENERATION));
        keyspaces.add(Pair.create(SystemDistributedKeyspace.metadata(), SystemDistributedKeyspace.GENERATION));
        keyspaces.add(Pair.create(AuthKeyspace.metadata(), AuthKeyspace.GENERATION));
        for (Pair<KeyspaceMetadata, Long> keyspace : keyspaces)
        {
            if (GossipSchemaCoordinator.instance().writeRows(keyspace.left, keyspace.right) == null)
                throw new IllegalStateException("The cluster metadata service was initialized before " + keyspace.left.name + " was created");
        }
        founding = false;
    }

    private static void replace(boolean shouldBootstrap, boolean sameAddress)
    {
        BootstrapAndReplace.checkUnsafeReplace(shouldBootstrap);
        InetAddressAndPort replaced = DatabaseDescriptor.getReplaceAddress();
        if (SystemKeyspace.bootstrapInProgress())
            logger.warn("Detected previous bootstrap failure; retrying");
        else
            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.IN_PROGRESS);
        awaitSchemaAgreement(GossipSchemaCoordinator.instance());
        long sleep = sameAddress ? StorageService.RING_DELAY_MILLIS : Math.max(CassandraRelevantProperties.BROADCAST_INTERVAL_MS.getInt(), StorageService.RING_DELAY_MILLIS * 2L);
        logger.info("Sleeping for {}ms waiting to make sure no new gossip updates happen for {}", sleep, replaced);
        Uninterruptibles.sleepUninterruptibly(sleep, MILLISECONDS);

        Pair<ClusterMetadata, PlacementTransitionPlan> admitted = admit(GossipMetadataPublisher.instance, metadata -> {
            NodeId self = metadata.myNodeId();
            NodeId replacedId = sameAddress ? self : metadata.directory.peerId(replaced);
            checkNoTransientReplication(metadata);
            checkJoinRangeMovement(metadata, self, StorageService.useStrictConsistency, allowSimultaneousMoves());
            if (replacedId == null || (!sameAddress && metadata.directory.peerState(replacedId) != NodeState.JOINED))
                throw new UnsupportedOperationException(String.format("Cannot replace node %s which is not currently joined", replaced));
            if (!sameAddress)
                checkReplacedIsDead(replaced);
            return Pair.create(metadata, sameAddress ? null : placementProvider().planForReplacement(metadata, replacedId, self, nonLocalKeyspaces(metadata)));
        }, planned -> {
            logger.info("JOINING: calculation complete, ready to bootstrap");
            NodeId replacedId = sameAddress ? planned.left.myNodeId() : planned.left.directory.peerId(replaced);
            Collection<Token> tokens = planned.left.tokenMap.tokens(replacedId);
            List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
            states.add(Pair.create(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens)));
            // with the same address, writes aren't sent to the replacement until it is normal, as in DataStax 5.0
            states.addAll(sameAddress ? status(StorageService.instance.valueFactory.hibernate(true)) : replacingStatus(replaced));
            Gossiper.instance.addLocalApplicationStates(states);
        });

        ClusterMetadata metadata = admitted.left;
        NodeId self = metadata.myNodeId();
        NodeId replacedId = sameAddress ? self : metadata.directory.peerId(replaced);
        Collection<Token> tokens = metadata.tokenMap.tokens(replacedId);
        if (sameAddress)
        {
            logger.warn("Writes will not be forwarded to this node during replacement because it has the same address as " +
                        "the node to be replaced ({}). If the previous node has been down for longer than max_hint_window, " +
                        "repair must be run after the replacement process in order to make this node consistent.", replaced);
        }
        else
        {
            logger.info("JOINING: sleeping {} ms for pending range setup", StorageService.RING_DELAY_MILLIS);
            Uninterruptibles.sleepUninterruptibly(StorageService.RING_DELAY_MILLIS, MILLISECONDS);
        }
        checkSeenAnySeed();
        logger.info("JOINING: Replacing a node with token(s): {}", tokens);
        if (shouldBootstrap)
        {
            MovementMap movements = sameAddress
                                    ? ReplaceSameAddress.movementMap(self, metadata.placements(), metadata.directory)
                                    : BootstrapAndReplace.movementMap(replacedId, admitted.right.addToWrites(), startPlacements(metadata, admitted.right), metadata.directory);
            if (!BootstrapAndJoin.bootstrap(tokens, StorageService.INDEFINITE, metadata, replaced, movements, null))
            {
                StorageService.instance.markBootstrapFailed();
                if (sameAddress)
                    logger.warn("Some data streaming failed. Restart the node to resume the replacement. {}", SystemKeyspace.getBootstrapState());
                else
                    logger.warn("Some data streaming failed. Use nodetool to check bootstrap state and resume. For more, see `nodetool help bootstrap`. {}", SystemKeyspace.getBootstrapState());
                return;
            }
        }
        else
        {
            SystemKeyspace.updateLocalTokens(tokens);
        }
        finishJoiningRing(tokens, shouldBootstrap, sameAddress ? null : replaced);
    }

    /**
     * Joins the ring with the given tokens, unless the metadata service has been initialized meanwhile: this node,
     * which isn't a member of it, then joins through it after a restart.
     */
    @VisibleForTesting
    public static void finishJoiningRing(Collection<Token> tokens, boolean didBootstrap, InetAddressAndPort replaced)
    {
        // The other nodes wouldn't learn of the end of the join, and the next start would skip the bootstrap.
        if (StorageService.instance.isShutdown())
            throw new IllegalStateException("Unable to finish joining the ring because the node is shutting down.");

        logger.info("JOINING: Finish joining ring");
        if (didBootstrap)
        {
            for (ColumnFamilyStore cfs : ColumnFamilyStore.all())
            {
                if (Schema.instance.getUserKeyspaces().names().contains(cfs.keyspace.getName()))
                    cfs.indexManager.executePreJoinTasksBlocking(true);
            }
        }
        // before the bootstrap is complete, forgetting the streamed ranges on a refusal, so that the node streams
        // again when restarted as the refusal asks
        try
        {
            checkNoMetadataService();
        }
        catch (IllegalStateException e)
        {
            SystemKeyspace.resetAvailableStreamedRanges();
            throw e;
        }
        List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
        states.add(Pair.create(ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens)));
        states.addAll(status(StorageService.instance.valueFactory.normal(tokens)));
        Runnable announceNormal = () -> {
            SystemKeyspace.setBootstrapState(SystemKeyspace.BootstrapState.COMPLETED);
            SystemKeyspace.updateLocalTokens(tokens);
            Gossiper.instance.addLocalApplicationStates(states);
        };
        if (didBootstrap || replaced != null)
        {
            if (replaced != null)
                GossipRingListener.logCompletedReplacement(FBUtilities.getBroadcastAddressAndPort(), replaced, tokens);
            announceNormal.run();
            publishAnnouncement();
        }
        else
        {
            // a join that announced no other status changes the ring only here, so this is its admission
            admit(GossipMetadataPublisher.instance, metadata -> null, ignored -> announceNormal.run());
        }
        if (replaced != null && !FailureDetector.instance.isAlive(replaced))
            GossipHelper.removeAndEvict(replaced);
        StorageService.instance.clearTransientMode();
        if (didBootstrap)
            AutoRepairUtils.runRepairOnNewlyBootstrappedNodeIfEnabled();
        logger.info("NORMAL");
    }

    /**
     * Refuses to join the ring through gossip once a peer answers that the metadata service is initialized. An
     * initialization committed after this check, before the peers learn that this node is normal, isn't seen.
     */
    @VisibleForTesting
    static void checkNoMetadataService()
    {
        // a node of an earlier release has no metadata service, and drops the connection a discovery request comes on
        Set<InetAddressAndPort> peers = Gossiper.instance.getLiveMembers().stream()
                                                .filter(peer -> !peer.equals(FBUtilities.getBroadcastAddressAndPort()) && isOfThisRelease(peer))
                                                .collect(Collectors.toSet());
        Collection<Pair<InetAddressAndPort, Discovery.DiscoveredNodes>> answers =
            MessageDelivery.fanoutAndWait(MessagingService.instance(), peers, Verb.TCM_DISCOVER_REQ, NoPayload.noPayload,
                                          DatabaseDescriptor.getRpcTimeout(MILLISECONDS), MILLISECONDS);
        for (Pair<InetAddressAndPort, Discovery.DiscoveredNodes> answer : answers)
        {
            if (answer.right.kind() == Discovery.DiscoveredNodes.Kind.CMS_ONLY)
                throw new IllegalStateException("The cluster metadata service was initialized while this node joined the ring; " +
                                                (DatabaseDescriptor.getStorageCompatibilityMode().isBefore(6)
                                                 ? "restart this node with storage_compatibility_mode: NONE"
                                                 : "restart this node") + " to join through the metadata service");
        }
    }

    /**
     * Waits, at most as long as gossip takes to settle, for gossip to mark up the joined peers that the start marked
     * down ({@link Gossiper#convictPeers}), so that the schema agreement and the checks of the join count them.
     */
    private static void awaitJoinedPeersMarkedUp()
    {
        if (CassandraRelevantProperties.GOSSIPER_SKIP_WAITING_TO_SETTLE.getInt() == 0)
            return;
        long timeout = CassandraRelevantProperties.GOSSIP_SETTLE_MIN_WAIT_MS.getLong()
                       + CassandraRelevantProperties.GOSSIP_SETTLE_POLL_INTERVAL_MS.getLong() * CassandraRelevantProperties.GOSSIP_SETTLE_POLL_SUCCESSES_REQUIRED.getInt();
        long deadline = nanoTime() + MILLISECONDS.toNanos(timeout);
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort replaced = DatabaseDescriptor.getReplaceAddress();
        while (nanoTime() < deadline && !ClusterMetadata.current().directory.allJoinedEndpoints().stream()
                                                        .allMatch(endpoint -> endpoint.equals(self) || endpoint.equals(replaced) || FailureDetector.instance.isAlive(endpoint)))
            Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);
    }

    /**
     * Waits until this node has a schema and every live member of the ring gossips its version, as the gossip-mode
     * schema coordinator gets it from them. DataStax 4.0 nodes never do, as they compute another version for the same
     * schema, so the operator can have members or versions skipped. Without a schema this node would stream no user
     * table, so it never goes on without one.
     */
    @VisibleForTesting
    static void awaitSchemaAgreement(GossipSchemaCoordinator coordinator)
    {
        long timeout = CassandraRelevantProperties.BOOTSTRAP_SCHEMA_DELAY_MS.getLong(SCHEMA_DELAY_MILLIS);
        long deadline = nanoTime() + MILLISECONDS.toNanos(timeout);
        while (true)
        {
            ClusterMetadata metadata = ClusterMetadata.current();
            UUID version = metadata.schema.getVersion();
            boolean hasSchema = !SchemaConstants.emptyVersion.equals(version);
            Map<String, Set<InetAddressAndPort>> differing = differingSchemaVersions(metadata, coordinator);
            if (hasSchema && differing.isEmpty())
                return;
            if (nanoTime() > deadline)
            {
                if (!hasSchema)
                    throw new IllegalStateException(String.format("Could not get the schema in %d ms. At least one node of this release or 5.0 must be up to supply it, " +
                                                                  "and not be skipped with -D%s or -D%s; DataStax 4.0 nodes can't supply it. " +
                                                                  "A schema with materialized views in the format of DSE 6.7 and later can't be applied",
                                                                  timeout, IGNORED_SCHEMA_CHECK_ENDPOINTS.getKey(), IGNORED_SCHEMA_CHECK_VERSIONS.getKey()));

                String message = String.format("Could not achieve schema agreement in %d ms; our version: %s, differing versions -> endpoints: %s", timeout, version, differing);
                if (BOOTSTRAP_SKIP_SCHEMA_CHECK.getBoolean())
                {
                    logger.warn("{}. Going on, as -D{}=true is set", message, BOOTSTRAP_SKIP_SCHEMA_CHECK.getKey());
                    return;
                }
                throw new IllegalStateException(String.format("%s. Use -D%s=true to ignore this, -D%s=<ep1[,epN]> to skip specific endpoints, " +
                                                              "or -D%s=<ver1[,verN]> to skip specific schema versions",
                                                              message, BOOTSTRAP_SKIP_SCHEMA_CHECK.getKey(),
                                                              IGNORED_SCHEMA_CHECK_ENDPOINTS.getKey(), IGNORED_SCHEMA_CHECK_VERSIONS.getKey()));
            }
            Uninterruptibles.sleepUninterruptibly(1, SECONDS);
        }
    }

    private static Map<String, Set<InetAddressAndPort>> differingSchemaVersions(ClusterMetadata metadata, GossipSchemaCoordinator coordinator)
    {
        UUID version = metadata.schema.getVersion();
        Map<String, Set<InetAddressAndPort>> differing = new HashMap<>();
        for (InetAddressAndPort endpoint : metadata.directory.allJoinedEndpoints())
        {
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) || !FailureDetector.instance.isAlive(endpoint))
                continue;
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            VersionedValue schema = state == null ? null : state.getApplicationState(ApplicationState.SCHEMA);
            UUID peerVersion = schema == null ? null : UUID.fromString(schema.value);
            if (!version.equals(peerVersion) && !coordinator.isIgnored(endpoint, peerVersion))
                differing.computeIfAbsent(DistributedSchema.schemaVersionToString(peerVersion), v -> new HashSet<>()).add(endpoint);
        }
        return differing;
    }

    private static void checkSeenAnySeed()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Set<InetAddressAndPort> seeds = DatabaseDescriptor.getSeeds();
        if (seeds.stream().noneMatch(seed -> seed.equals(self) || Gossiper.instance.getEndpointStateForEndpoint(seed) != null))
            throw new IllegalStateException("Unable to contact any seeds: " + seeds);
    }

    // the replaced node gossiped nothing within the ring delay and is down, as DataStax 5.0 requires
    private static void checkReplacedIsDead(InetAddressAndPort replaced)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(replaced);
        if (state == null)
            return;
        long allowedDelay = nanoTime() - MILLISECONDS.toNanos(StorageService.RING_DELAY_MILLIS);
        if (state.getUpdateTimestamp() > allowedDelay || state.isAlive())
        {
            logger.error("Unable to replace node {}. The node is reporting as {}alive with updateTimestamp={}, allowedDelay={}",
                         replaced, state.isAlive() ? "" : "not ", state.getUpdateTimestamp(), allowedDelay);
            throw new UnsupportedOperationException("Cannot replace a live node... ");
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
     * Whether the peer gossips a messaging version of this release.
     */
    static boolean isOfThisRelease(InetAddressAndPort peer)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
        VersionedValue version = state == null ? null : state.getApplicationState(ApplicationState.NET_VERSION);
        try
        {
            return version != null && MessagingService.isVersion60OrLater(Integer.parseInt(version.value));
        }
        catch (NumberFormatException e)
        {
            return false;
        }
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

    /**
     * The status of a replacement of another node, as DataStax 5.0 announces it: the legacy status names the replaced
     * node's address without its port.
     */
    @VisibleForTesting
    static List<Pair<ApplicationState, VersionedValue>> replacingStatus(InetAddressAndPort replaced)
    {
        List<Pair<ApplicationState, VersionedValue>> states = new ArrayList<>();
        states.add(Pair.create(ApplicationState.STATUS_WITH_PORT, StorageService.instance.valueFactory.bootReplacingWithPort(replaced)));
        states.add(Pair.create(ApplicationState.STATUS, StorageService.instance.valueFactory.bootReplacing(replaced.getAddress())));
        return states;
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
            throw new UnsupportedOperationException("Other bootstrapping/leaving/moving nodes detected; before the cluster metadata " +
                                                    "service is initialized, wait until they complete: " + others);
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
