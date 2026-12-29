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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.coordinate.EpochTimeout;
import accord.local.Node;
import accord.local.durability.DurabilityResults;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.ActiveEpoch;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.topology.TopologyManager;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.PlacementTransitionPlan;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.tcm.sequences.UnbootstrapAndLeave;
import org.apache.cassandra.tcm.transformations.AccordMarkStale;
import org.apache.cassandra.tcm.transformations.AlterSchema;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.Future;

import static accord.local.durability.DurabilityService.SyncLocal.NoLocal;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.All;
import static accord.primitives.Routables.Slice.Minimal;
import static accord.primitives.Txn.Kind.ExclusiveSyncPoint;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Accord transactions need a quorum of the replicas of every earlier epoch that is not ready for coordination yet, and
 * sync points of every epoch that is not retired, for which all replicas are needed. A node that is decommissioned
 * therefore waits, while it is still a member, until the earlier epochs have been retired by all nodes. Once it has
 * left it is marked stale, so that the last epochs it belongs to can be retired without it. It is not marked before, as
 * a marked node misses what is retired without it, and would not catch up if the decommission was aborted.
 */
public class AccordDecommission
{
    private static final Logger logger = LoggerFactory.getLogger(AccordDecommission.class);

    private static final String SKIP = "Use nodetool decommission --skip-accord-wait to leave without waiting, " +
                                       "after which Accord transactions can fail until the remaining nodes no longer need this one";

    private static final String RESUME_MOVE = "Use nodetool move --resume to resume the move, or nodetool abortmove to abort it";

    private static final String ALTER_ANYWAY = "To make the change without waiting, after which Accord transactions can fail until all replicas of Accord tables " +
                                               "have responded, restart this node with -D" + ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT.getKey() + "=true";

    private static final String NOT_CHANGED = "The replication is not changed. ";

    private static final String RETURNS_RANGES = "This change would return ranges of Accord tables to replicas that owned them in an earlier epoch that Accord still keeps. ";

    private static final String RANGES_GO_BACK = "Ranges {} go back to nodes that lost them. All replicas have to retire the earlier epochs first";

    // how long a replication change that returns no ranges waits for the other nodes
    private static final long MAX_NOTIFY_NANOS = TimeUnit.SECONDS.toNanos(2);

    /**
     * The decommission or move of this node that waits for Accord at the moment, if any
     */
    public static final AtomicReference<MultiStepOperation<?>> waiting = new AtomicReference<>();

    private AccordDecommission() {}

    private static boolean isRequired(ClusterMetadata metadata)
    {
        return AccordService.isStarted() && metadata.schema.hasAccordKeyspaces();
    }

    private static boolean isRequired(ClusterMetadata metadata, String keyspace)
    {
        KeyspaceMetadata altered = metadata.schema.getKeyspaces().getNullable(keyspace);
        if (altered == null || !AccordService.isStarted())
            return false;

        for (TableMetadata table : altered.tables)
        {
            if (table.requiresAccordSupport())
                return true;
        }
        return false;
    }

    /**
     * Fails if a node that has to respond before this one leaves is not able to, or if this one could not be marked stale
     * after it has left.
     */
    public static void checkCanLeave(ClusterMetadata metadata, NodeId leaving)
    {
        if (!isRequired(metadata))
            return;

        DataPlacements placements = placementsWhileLeaving(metadata, leaving);
        // another operation has locked the ranges, for which the decommission is rejected
        if (placements == null)
            return;

        Topology whileLeaving = AccordTopology.createAccordTopology(metadata.transformer().with(placements).build().metadata);
        checkCanBeMarked(metadata, whileLeaving, leaving);
        List<Shard> shards = keptShards(whileLeaving);
        SortedArrayList<Node.Id> unable = unableToRespond(metadata, shards);
        if (!unable.isEmpty())
            throw new IllegalStateException("Can't decommission. " + describe(metadata, shards, unable, wayOut()));
    }

    private static void checkCanBeMarked(ClusterMetadata metadata, Topology whileLeaving, NodeId leaving)
    {
        SortedArrayList<Node.Id> ineligible = ineligible(metadata);
        for (Shard shard : whileLeaving.shards())
        {
            if (!toleratesMark(shard, ineligible, leaving))
                throw new IllegalStateException(String.format("Can't decommission, as range %s has too few other Accord replicas that are not stale. " +
                                                              "Accord transactions on its keys would time out once this node has left. " +
                                                              "Increase the replication factor or let stale replicas rejoin. " +
                                                              "Use nodetool decommission --skip-accord-wait to leave anyway.", shard.range));
        }
    }

    /**
     * The placements that include both the node that leaves and those that gain its ranges, null if the ranges are locked
     */
    @Nullable
    private static DataPlacements placementsWhileLeaving(ClusterMetadata metadata, NodeId leaving)
    {
        MultiStepOperation<?> inProgress = metadata.inProgressSequences.get(leaving);
        if (inProgress == null)
        {
            PlacementTransitionPlan plan = ClusterMetadataService.instance().placementProvider().planForDecommission(metadata, leaving, metadata.schema.getKeyspaces());
            if (!metadata.lockedRanges.intersects(plan.affectedRanges()).equals(LockedRanges.NOT_LOCKED))
                return null;
            return plan.addToWrites().apply(metadata.directory, metadata.nextEpoch(), metadata.placements());
        }
        if (inProgress.nextStep() == Transformation.Kind.START_LEAVE)
            return ((UnbootstrapAndLeave) inProgress).startLeave.delta().apply(metadata.directory, metadata.nextEpoch(), metadata.placements());
        return metadata.placements();
    }

    /**
     * To be called before the first step of a decommission or a move. A node that gets back ranges refuses all requests
     * for the epoch in which it lost them until this is retired, which needs its response to some of them.
     */
    public static void prepareToMoveRanges(MultiStepOperation<?> operation)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        // the caller checks whether it was cancelled
        if (!isRequired(metadata) || !operation.equals(metadata.inProgressSequences.get(metadata.myNodeId())))
            return;

        TopologyManager topology = AccordService.instance().topology();
        awaitEpoch(topology, metadata.epoch.getEpoch());
        Ranges returned = returnedRanges(AccordTopology.createAccordTopology(metadata),
                                         AccordTopology.createAccordTopology(operation.applyTo(metadata).success().metadata));
        if (returned.isEmpty())
        {
            // the epochs can be retired here, but not yet on the nodes whose requests would be refused
            notifyRetired();
            return;
        }

        logger.info(RANGES_GO_BACK, returned);
        retireEarlierEpochs(metadata);
    }

    /**
     * The ranges that nodes gain and that they owned before in an epoch that is still kept, even if it is retired for them.
     * A request for several ranges includes the earliest epoch that any of them needs, and is refused as a whole.
     */
    private static Ranges returnedRanges(Topology current, Topology next)
    {
        Ranges returned = Ranges.EMPTY;
        for (Map.Entry<Node.Id, Ranges> e : Topology.computeNodeAdditions(current, next).entrySet())
        {
            for (ActiveEpoch epoch : AccordService.instance().topology().active())
            {
                if (epoch.epoch() < current.epoch())
                    returned = returned.with(e.getValue().slice(epoch.all().rangesForNode(e.getKey()), Minimal));
            }
        }
        return returned;
    }

    /**
     * To be called before the replication of a keyspace changes. If this returns ranges to nodes that lost them, it does the
     * same as {@link #prepareToMoveRanges}, but only for {@code accord.expire_epoch_wait}.
     */
    public static void prepareToAlterReplication(String keyspace, SchemaTransformation change)
    {
        if (!isRequired(ClusterMetadata.current(), keyspace))
            return;

        ClusterMetadata metadata = fetchLatest();
        Transformation.Result altered = new AlterSchema(change).execute(metadata);
        // the commit reports the reason
        if (altered.isRejected())
            return;

        Topology current = AccordTopology.createAccordTopology(metadata);
        Topology next = AccordTopology.createAccordTopology(altered.success().metadata);
        Ranges added = Ranges.EMPTY;
        for (Ranges ranges : Topology.computeNodeAdditions(current, next).values())
            added = added.with(ranges);
        if (added.isEmpty())
            return;

        long deadline = epochDeadline();
        TopologyManager topology = AccordService.instance().topology();
        String behind = awaitEpoch(topology, metadata.epoch.getEpoch(), deadline);
        if (behind != null)
            throw new InvalidRequestException(NOT_CHANGED + behind + " Try again when it has. " + ALTER_ANYWAY + '.');

        Ranges returned = returnedRanges(current, next);
        if (!returned.isEmpty())
            retireEarlierEpochs(metadata, current, returned, deadline);
        else
            deadline = Math.min(deadline, nanoTime() + MAX_NOTIFY_NANOS);
        // a node that doesn't confirm learns of it later
        notifyRetired(deadline, new HashSet<>());
    }

    private static void retireEarlierEpochs(ClusterMetadata metadata, Topology current, Ranges returned, long deadline)
    {
        logger.info(RANGES_GO_BACK, returned);
        List<Shard> shards = keptShards(current);
        SortedArrayList<Node.Id> unable = unableToRespond(metadata, shards);
        if (!unable.isEmpty())
            throw new InvalidRequestException(NOT_CHANGED + RETURNS_RANGES + describe(metadata, shards, unable, ALTER_ANYWAY));

        long epoch = metadata.epoch.getEpoch();
        String notApplied = NOT_CHANGED + RETURNS_RANGES + String.format("Accord replicas have not applied all transactions from before epoch %d yet. Try again later. %s.", epoch, ALTER_ANYWAY);
        long remaining = deadline - nanoTime();
        if (remaining <= 0)
            throw new InvalidRequestException(notApplied);

        // a request that outlives the statement would add up with those of its repeats
        Future<DurabilityResults> applied = requestApplied("Replication change", epoch, current.ranges(), remaining, NANOSECONDS);
        if (!applied.awaitUntilThrowUncheckedOnInterrupt(deadline) || !applied.isSuccess())
            throw new InvalidRequestException(notApplied, applied.cause());
        markRetired(applied.getNow());
    }

    /**
     * This node can be behind the CMS, and not know yet of the change that took the ranges away. If the CMS can't be reached
     * the commit will fail, so this doesn't.
     */
    private static ClusterMetadata fetchLatest()
    {
        try
        {
            return ClusterMetadataService.instance().processor().fetchLogAndWait();
        }
        catch (RuntimeException e)
        {
            logger.warn("Could not fetch the latest cluster metadata, checking the replication change with that of epoch {}", ClusterMetadata.current().epoch, e);
            return ClusterMetadata.current();
        }
    }

    /**
     * To be called before the last step of the decommission. Can be repeated if it fails.
     */
    public static void prepareToLeave()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!isRequired(metadata) || !retireEarlierEpochs(metadata))
            return;

        // another replica can have been marked stale meanwhile
        metadata = ClusterMetadata.current();
        checkCanBeMarked(metadata, AccordTopology.createAccordTopology(metadata), metadata.myNodeId());
    }

    private static boolean retireEarlierEpochs(ClusterMetadata metadata)
    {
        long startedAt = nanoTime();
        logger.info("Waiting for Accord to retire the epochs before {}", metadata.epoch);
        DurabilityResults applied = awaitApplied(metadata.epoch.getEpoch());
        // there are no ranges any more
        if (applied == null)
            return false;

        markRetired(applied);
        Set<InetAddressAndPort> down = notifyRetired();
        logger.info("Retired the Accord epochs before {} on all nodes that are up. Nodes that are down: {}. Took {}s", metadata.epoch, down, NANOSECONDS.toSeconds(nanoTime() - startedAt));
        return true;
    }

    private static void markRetired(DurabilityResults applied)
    {
        TopologyManager topology = AccordService.instance().topology();
        for (Map.Entry<TxnId, Ranges> e : applied.rangesByTxnId().entrySet())
        {
            topology.onEpochClosed(e.getValue(), e.getKey());
            topology.onEpochRetired(e.getValue(), e.getKey());
        }
    }

    private static long epochDeadline()
    {
        return nanoTime() + AccordService.instance().agent().expireEpochWait(NANOSECONDS);
    }

    private static void awaitEpoch(TopologyManager topology, long epoch)
    {
        String behind = awaitEpoch(topology, epoch, epochDeadline());
        if (behind != null)
            throw new IllegalStateException(behind + " Resume when it has. " + wayOut() + '.');
    }

    /**
     * @return null if Accord has caught up with the given epoch, or else a description of where it is
     */
    @Nullable
    private static String awaitEpoch(TopologyManager topology, long epoch, long deadline)
    {
        Future<Void> caughtUp = AccordService.toFuture(topology.await(epoch, null));
        if (!caughtUp.awaitUntilThrowUncheckedOnInterrupt(deadline) || caughtUp.cause() instanceof EpochTimeout)
            return String.format("Accord is at epoch %d and has not caught up with epoch %d of the cluster metadata.", topology.epoch(), epoch);
        caughtUp.rethrowIfFailed();
        return null;
    }

    private static DurabilityResults awaitApplied(long epoch)
    {
        TopologyManager topology = AccordService.instance().topology();
        awaitEpoch(topology, epoch);
        SortedArrayList<Node.Id> unable = unableToRespond(ClusterMetadata.current(), keptShards(topology.current()));
        SortedArrayList<Node.Id> stale = null;
        Future<DurabilityResults> applied = null;
        while (true)
        {
            // sync points that were started before a replica was marked keep waiting for it
            SortedArrayList<Node.Id> currentStale = ClusterMetadata.current().accordNodeInfos.stale();
            if (applied == null || !currentStale.equals(stale))
            {
                stale = currentStale;
                // the progress of a request is lost when it times out, so this does not use the timeout for a single sync point
                applied = requestApplied("Range movement", epoch, topology.current().ranges(), 1L, TimeUnit.HOURS);
            }

            if (applied.awaitThrowUncheckedOnInterrupt(DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos(), NANOSECONDS))
            {
                if (applied.isSuccess())
                    return applied.getNow();
                if (!(applied.cause() instanceof TimeoutException))
                    throw new RuntimeException("Failed to wait for the Accord replicas", applied.cause());
                applied = null;
            }

            ClusterMetadata metadata = ClusterMetadata.current();
            List<Shard> shards = keptShards(topology.current());
            SortedArrayList<Node.Id> stillUnable = unableToRespond(metadata, shards);
            unable = unable.intersecting(stillUnable);
            if (!unable.isEmpty())
                throw new IllegalStateException(String.format("Accord replicas have not applied all transactions from before epoch %d. %s", epoch, describe(metadata, shards, unable, wayOut())));
            logger.info("Accord replicas have not applied all transactions from before epoch {} yet, still waiting. Nodes that are down or have left: {}. " +
                        "To stop waiting restart this node, then resume or abort the operation.", epoch, stillUnable);
            unable = stillUnable;
        }
    }

    private static Future<DurabilityResults> requestApplied(String requestedBy, long epoch, Ranges ranges, long timeout, TimeUnit units)
    {
        return AccordService.toFuture(AccordService.instance().node().durability().sync(requestedBy, ExclusiveSyncPoint, TxnId.minForEpoch(epoch), ranges,
                                                                                        null, null, NoLocal, All, UnknownReadable, timeout, units));
    }

    private static Set<InetAddressAndPort> notifyRetired()
    {
        Set<InetAddressAndPort> down = new HashSet<>();
        Set<InetAddressAndPort> unconfirmed = notifyRetired(nanoTime() + DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos(), down);
        if (!unconfirmed.isEmpty())
            throw new IllegalStateException(String.format("%s did not confirm that they have retired earlier Accord epochs. Resume when they respond. %s.", unconfirmed, wayOut()));
        return down;
    }

    /**
     * Other nodes would learn of the retired epochs only when they next fetch them from a peer, see {@link WatermarkCollector}
     *
     * @return the nodes that are up and did not confirm in time
     */
    private static Set<InetAddressAndPort> notifyRetired(long deadline, Set<InetAddressAndPort> down)
    {
        List<AccordSyncPropagator.Notification> notifications = new ArrayList<>();
        AccordService.instance().topologyService().watermarkCollector().forEachRetiredEpoch((ranges, epoch) -> notifications.add(new AccordSyncPropagator.Notification(epoch, Collections.emptySet(), ranges, ranges)));

        Set<InetAddressAndPort> unconfirmed = new HashSet<>(ClusterMetadata.current().directory.allJoinedEndpoints());
        unconfirmed.remove(self());
        while (true)
        {
            Map<InetAddressAndPort, List<Future<?>>> pending = new HashMap<>();
            for (InetAddressAndPort peer : unconfirmed)
            {
                if (!FailureDetector.instance.isAlive(peer))
                {
                    down.add(peer);
                    continue;
                }

                List<Future<?>> responses = new ArrayList<>();
                for (AccordSyncPropagator.Notification notification : notifications)
                    responses.add(MessagingService.instance().sendWithResult(Message.out(Verb.ACCORD_SYNC_NOTIFY_REQ, notification), peer));
                pending.put(peer, responses);
            }

            unconfirmed.clear();
            for (Map.Entry<InetAddressAndPort, List<Future<?>>> e : pending.entrySet())
            {
                if (!allSucceeded(e.getValue(), deadline))
                    unconfirmed.add(e.getKey());
            }

            if (unconfirmed.isEmpty() || nanoTime() >= deadline)
                return unconfirmed;

            logger.info("{} did not confirm that they have retired earlier Accord epochs, trying again", unconfirmed);
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        }
    }

    private static boolean allSucceeded(Collection<Future<?>> responses, long deadline)
    {
        boolean success = true;
        for (Future<?> response : responses)
            success &= response.awaitUntilThrowUncheckedOnInterrupt(deadline) && response.isSuccess();
        return success;
    }

    /**
     * To be called after the last step of the decommission. The node has left by then, so this only warns if it fails.
     */
    public static void markStale(NodeId left)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!isRequired(metadata) || metadata.directory.peerState(left) != NodeState.LEFT || metadata.accordNodeInfos.stale().contains(AccordTopology.tcmIdToAccord(left)))
            return;

        try
        {
            // the current placements, which AccordMarkStale checks, no longer include the node
            SortedArrayList<Node.Id> ineligible = ineligible(metadata);
            for (Shard shard : keptShards(AccordTopology.createAccordTopology(metadata)))
            {
                if (!toleratesMark(shard, ineligible, left))
                {
                    logger.warn("Not marking node {} stale for Accord, as too few replicas would remain for the last epochs it belongs to. " +
                                "These epochs are not retired, and Accord transactions and syncs that need them can fail", left.id());
                    return;
                }
            }

            ClusterMetadataService.instance().commit(new AccordMarkStale(Collections.singleton(left)),
                                                     success -> success,
                                                     (code, message) -> { throw new IllegalStateException(message); },
                                                     nanoTime() + DatabaseDescriptor.getRpcTimeout(NANOSECONDS));
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Could not mark node {} stale for Accord. Run nodetool accord mark_stale {} on another node, " +
                        "or later decommissions will wait for it", left.id(), left.id(), t);
        }
    }

    /**
     * The nodes that Accord does not wait for, but that count as failures: those that are marked stale, hard removed,
     * replaced or unregistered
     */
    public static SortedArrayList<Node.Id> ineligible(ClusterMetadata metadata)
    {
        List<Node.Id> removed = new ArrayList<>();
        for (Directory.RemovedNode node : metadata.directory.removedNodes())
            removed.add(AccordTopology.tcmIdToAccord(node.id));
        return metadata.accordNodeInfos.stale().with(metadata.accordNodeInfos.hardRemoved()).with(SortedArrayList.copyUnsorted(removed, Node.Id[]::new));
    }

    private static boolean tolerates(Shard shard, SortedArrayList<Node.Id> ineligible)
    {
        return ineligible.intersecting(shard.nodes).size() <= shard.maxFailures;
    }

    private static boolean toleratesMark(Shard shard, SortedArrayList<Node.Id> ineligible, NodeId id)
    {
        Node.Id accordId = AccordTopology.tcmIdToAccord(id);
        return !shard.nodes.contains(accordId) || tolerates(shard, ineligible.with(SortedArrayList.ofSorted(accordId)));
    }

    /**
     * The shards of the given topology, and those of earlier epochs that are not retired
     */
    public static List<Shard> openShards(Topology current)
    {
        List<Shard> shards = new ArrayList<>(current.shards());
        for (ActiveEpoch epoch : AccordService.unsafeInstance().topology().active())
        {
            Ranges retired = epoch.retired();
            for (Shard shard : epoch.all().shards())
            {
                if (!retired.containsAll(Ranges.of(shard.range)))
                    shards.add(shard);
            }
        }
        return shards;
    }

    /**
     * The shards of the given topology, and those that its ranges had in all earlier epochs that are still kept. A sync point
     * can include a shard that is retired if it also covers a range that is not, but none of a dropped table.
     */
    private static List<Shard> keptShards(Topology current)
    {
        List<Shard> shards = new ArrayList<>(current.shards());
        for (ActiveEpoch epoch : AccordService.unsafeInstance().topology().active())
        {
            for (Shard shard : epoch.all().shards())
            {
                if (current.ranges().intersects(shard.range))
                    shards.add(shard);
            }
        }
        return shards;
    }

    /**
     * The nodes that keep the given shards from completing: those that are down or have left without a mark, and those
     * that are ineligible in a shard that does not tolerate as many
     */
    private static SortedArrayList<Node.Id> unableToRespond(ClusterMetadata metadata, List<Shard> shards)
    {
        SortedArrayList<Node.Id> ineligible = ineligible(metadata);
        SortedArrayList<Node.Id> unable = SortedArrayList.ofSorted();
        for (Shard shard : shards)
        {
            boolean tolerated = tolerates(shard, ineligible);
            for (Node.Id id : shard.nodes)
            {
                if (ineligible.contains(id) ? !tolerated : !canRespond(metadata, new NodeId(id.id)))
                    unable = unable.with(SortedArrayList.ofSorted(id));
            }
        }
        return unable;
    }

    private static boolean canRespond(ClusterMetadata metadata, NodeId id)
    {
        InetAddressAndPort endpoint = metadata.directory.endpoint(id);
        // a node that was added after this metadata
        if (endpoint == null)
            return true;
        return metadata.directory.peerState(id) != NodeState.LEFT && (endpoint.equals(self()) || FailureDetector.instance.isAlive(endpoint));
    }

    private static String describe(ClusterMetadata metadata, List<Shard> shards, SortedArrayList<Node.Id> unable, String wayOut)
    {
        List<String> nodes = new ArrayList<>();
        for (Node.Id id : unable)
        {
            InetAddressAndPort endpoint = metadata.directory.endpoint(new NodeId(id.id));
            nodes.add(id.id + " (" + (endpoint == null ? "replaced or unregistered" : endpoint) + ')');
        }

        SortedArrayList<Node.Id> ineligible = ineligible(metadata).with(unable);
        String remedy = "Restart those that are down, or run nodetool accord mark_stale with the ids of those that will not return";
        for (Shard shard : shards)
        {
            if (!tolerates(shard, ineligible))
                remedy = "Restart those that are down. They can't be marked stale, as too few replicas would be left for range " + shard.range +
                         ". Mark those that have left and will never start again with nodetool accord mark_hard_removed, " +
                         "and try again once the newest epochs are ready in system_views.accord_epochs on every node. " +
                         "If a node has just restarted, try again after a minute";
        }
        return String.format("Accord needs a response from nodes %s, which are down, have left or are marked stale. %s. %s.", nodes, remedy, wayOut);
    }

    private static String wayOut()
    {
        MultiStepOperation<?> operation = waiting.get();
        return operation != null && operation.kind() == MultiStepOperation.Kind.MOVE ? RESUME_MOVE : SKIP;
    }

    private static InetAddressAndPort self()
    {
        return FBUtilities.getBroadcastAddressAndPort();
    }
}
