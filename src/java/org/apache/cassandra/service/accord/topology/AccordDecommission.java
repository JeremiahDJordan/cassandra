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
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;

import org.agrona.collections.Long2LongHashMap;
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
import org.apache.cassandra.net.NoPayload;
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

    private static final String SKIP_REMOVE = "Use nodetool removenode --skip-accord-wait to remove the node anyway, after which Accord " +
                                              "transactions can fail, and nodes that take over ranges or join may not get ready";

    private static final String ALTER_ANYWAY = "To make the change without waiting, after which Accord transactions can fail until all replicas of Accord tables " +
                                               "have responded, restart this node with -D" + ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT.getKey() + "=true";

    private static final String NOT_CHANGED = "The replication is not changed. ";

    private static final String RETURNS_RANGES = "This change would return ranges of Accord tables to replicas that owned them in an earlier epoch that Accord still keeps. ";

    private static final String RANGES_GO_BACK = "Ranges {} go back to nodes that lost them. All replicas have to retire the earlier epochs first";

    // how long a replication change that returns no ranges waits for the other nodes
    private static final long MAX_NOTIFY_NANOS = TimeUnit.SECONDS.toNanos(2);

    /**
     * The decommission or move of this node, and the removals by it, that wait for Accord at the moment
     */
    public static final Set<MultiStepOperation<?>> waiting = new CopyOnWriteArraySet<>();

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
            throw new IllegalStateException("Can't decommission. " + describe(metadata, shards, unable, SKIP));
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
     * Fails if the given node, which is down, can't be marked stale before it is removed, or if another node that has to
     * respond before it is removed is not able to. Only the ranges that it replicates matter, unless ranges are returned.
     *
     * @return whether the node replicates tables that use Accord
     */
    public static boolean checkCanRemove(ClusterMetadata metadata, NodeId toRemove)
    {
        return checkCanRemove(metadata, toRemove, "Nothing has been changed", SKIP_REMOVE);
    }

    private static boolean checkCanRemove(ClusterMetadata metadata, NodeId toRemove, String state, String wayOut)
    {
        if (!isRequired(metadata))
            return false;

        Topology current = AccordTopology.createAccordTopology(metadata);
        Ranges ranges = current.rangesForNode(AccordTopology.tcmIdToAccord(toRemove));
        if (ranges.isEmpty())
            return false;

        SortedArrayList<Node.Id> ineligible = ineligible(metadata);
        checkEnoughReplicas(current, ranges, ineligible, toRemove, state);

        DataPlacements placements = placementsWhileLeaving(metadata, toRemove);
        // another operation has locked the ranges, for which the removal is rejected
        if (placements == null)
            return true;

        Topology whileLeaving = AccordTopology.createAccordTopology(metadata.transformer().with(placements).build().metadata);
        boolean regains = !returnedRanges(current, whileLeaving).isEmpty();
        String notMarked = regains ? whyNotMarked(metadata, toRemove) : null;
        if (notMarked != null)
            throw new IllegalStateException(String.format("Can't remove node %d, as it has to be marked stale for Accord first. %s. %s %s.", toRemove.id(), state, notMarked, wayOut));

        // a node that takes over ranges can be marked as well
        checkEnoughReplicas(whileLeaving, ranges, ineligible, toRemove, state);
        ineligible = ineligible.with(SortedArrayList.ofSorted(AccordTopology.tcmIdToAccord(toRemove)));
        List<Shard> shards = regains ? keptShards(whileLeaving) : openShards(whileLeaving, ranges);
        SortedArrayList<Node.Id> unable = unableToRespond(metadata, shards, ineligible);
        // the nodes that take over ranges only need a quorum, but all replicas have to respond before a range is returned
        if (!regains)
            unable = withoutQuorum(shards, ineligible, unable);
        if (!unable.isEmpty())
            throw new IllegalStateException(String.format("Can't remove node %d. %s. %s", toRemove.id(), state, describe(metadata, shards, unable, ineligible, wayOut)));
        return true;
    }

    private static void checkEnoughReplicas(Topology topology, Ranges ranges, SortedArrayList<Node.Id> ineligible, NodeId toRemove, String state)
    {
        for (Shard shard : topology.shards())
        {
            if (ranges.intersects(shard.range) && !toleratesMark(shard, ineligible, toRemove))
                throw new IllegalStateException(String.format("Can't remove node %d. %s. %s", toRemove.id(), state, describeTooFewReplicas(shard, ineligible, toRemove)));
        }
    }

    private static String describeTooFewReplicas(Shard shard, SortedArrayList<Node.Id> ineligible, NodeId toRemove)
    {
        if (shard.nodes.size() == 1)
            return String.format("It is the only replica of range %s. Start the node again. If this is not possible, use nodetool removenode --skip-accord-wait, " +
                                 "after which the data of the range is lost and Accord transactions on it can fail for good.", shard.range);

        SortedArrayList<Node.Id> others = ineligible.intersecting(shard.nodes).without(AccordTopology.tcmIdToAccord(toRemove)::equals);
        if (!others.isEmpty())
            return String.format("Nodes %s of the replicas %s of range %s are marked stale, so too few would remain. " +
                                 "Let them rejoin with nodetool accord mark_rejoining first.", others, shard.nodes, shard.range);

        return String.format("With %d replicas of range %s, it can't be marked stale. If the node will never start again, replace it with a new node, or run " +
                             "nodetool removenode --skip-accord-wait and then nodetool accord mark_hard_removed %d. The latter doesn't help if the node " +
                             "had joined shortly before. The mark can't be undone, and transactions that only this node knows are lost.",
                             shard.nodes.size(), shard.range, toRemove.id());
    }

    private static SortedArrayList<Node.Id> withoutQuorum(List<Shard> shards, SortedArrayList<Node.Id> ineligible, SortedArrayList<Node.Id> unable)
    {
        SortedArrayList<Node.Id> all = ineligible.with(unable);
        SortedArrayList<Node.Id> result = SortedArrayList.ofSorted();
        for (Shard shard : shards)
        {
            if (!tolerates(shard, all))
                result = result.with(unable.intersecting(shard.nodes));
        }
        return result;
    }

    /**
     * {@link AccordMarkStale} also refuses a node because of keyspaces without Accord tables, but doesn't check earlier epochs
     *
     * @return null if the node can be marked stale or is marked already
     */
    @Nullable
    private static String whyNotMarked(ClusterMetadata metadata, NodeId id)
    {
        if (isMarked(metadata, id))
            return null;

        AccordMarkStale mark = new AccordMarkStale(Collections.singleton(id));
        if (!mark.eligibleToCommit(metadata))
            return "Nodes of an earlier version don't support this.";

        SortedArrayList<Node.Id> ineligible = ineligible(metadata);
        for (Shard shard : keptShards(AccordTopology.createAccordTopology(metadata)))
        {
            if (!toleratesMark(shard, ineligible, id))
                return String.format("Too few of the replicas %s of range %s would remain in an earlier epoch that Accord still keeps. Try again once system_views.accord_epochs no longer has it.", shard.nodes, shard.range);
        }

        Transformation.Result marked = mark.execute(metadata);
        return marked.isRejected() ? marked.rejected().reason + " Replace the node with a new one, or increase the replication factor of this keyspace first." : null;
    }

    private static boolean isMarked(ClusterMetadata metadata, NodeId id)
    {
        return metadata.accordNodeInfos.stale().with(metadata.accordNodeInfos.hardRemoved()).contains(AccordTopology.tcmIdToAccord(id));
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
        awaitEpoch(topology, metadata.epoch.getEpoch(), operation);
        Ranges returned = returnedRanges(AccordTopology.createAccordTopology(metadata),
                                         AccordTopology.createAccordTopology(operation.applyTo(metadata).success().metadata));
        if (returned.isEmpty())
        {
            // the epochs can be retired here, but not yet on the nodes whose requests would be refused
            notifyRetired(operation);
            return;
        }

        logger.info(RANGES_GO_BACK, returned);
        retireEarlierEpochs(metadata, operation);
    }

    /**
     * To be called before the first step of the removal of a node that is down. Does the same as {@link #prepareToMoveRanges}.
     * This node can't respond, so it is marked stale first.
     */
    public static void prepareToRemove(MultiStepOperation<?> operation, NodeId toRemove)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        // the caller checks whether it was cancelled
        if (!isRequired(metadata) || !operation.equals(metadata.inProgressSequences.get(toRemove)))
            return;

        // replicas or the replication can have changed since the first check
        if (!checkCanRemove(metadata, toRemove, String.format("Run nodetool abortremovenode --node %d first", toRemove.id()), wayOut(operation)))
            return;

        String notMarked = whyNotMarked(metadata, toRemove);
        if (notMarked != null)
            logger.warn("Node {} is not marked stale for Accord before it is removed. {}", toRemove.id(), notMarked);
        else if (!isMarked(metadata, toRemove))
            metadata = commitStale(toRemove);
        if (operation.isSuperseded())
            return;

        TopologyManager topology = AccordService.instance().topology();
        awaitEpoch(topology, metadata.epoch.getEpoch(), operation);
        Ranges returned = returnedRanges(AccordTopology.createAccordTopology(metadata),
                                         AccordTopology.createAccordTopology(operation.applyTo(metadata).success().metadata));
        if (returned.isEmpty())
        {
            // a node that doesn't confirm learns of it later
            notifyRetired(nanoTime() + MAX_NOTIFY_NANOS, new HashSet<>());
        }
        else
        {
            logger.info(RANGES_GO_BACK, returned);
            retireEarlierEpochs(metadata, operation);
        }

        InetAddressAndPort endpoint = metadata.directory.endpoint(toRemove);
        if (FailureDetector.instance.isAlive(endpoint))
            throw new IllegalStateException(String.format("Node %1$d (%2$s) is up again, so it is not removed. To remove it, stop it, run nodetool abortremovenode --node %1$d, and remove it again. " +
                                                          "To keep it, run nodetool abortremovenode --node %1$d on node %1$d itself. If nodetool accord describe shows it as stale, " +
                                                          "stop it then, and run nodetool accord mark_rejoining %1$d on another node.",
                                                          toRemove.id(), endpoint));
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
    public static void prepareToLeave(MultiStepOperation<?> operation)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!isRequired(metadata) || !retireEarlierEpochs(metadata, operation))
            return;

        // another replica can have been marked stale meanwhile
        metadata = ClusterMetadata.current();
        checkCanBeMarked(metadata, AccordTopology.createAccordTopology(metadata), metadata.myNodeId());
    }

    private static boolean retireEarlierEpochs(ClusterMetadata metadata, MultiStepOperation<?> operation)
    {
        long startedAt = nanoTime();
        logger.info("Waiting for Accord to retire the epochs before {}", metadata.epoch);
        DurabilityResults applied = awaitApplied(metadata.epoch.getEpoch(), operation);
        // there are no ranges any more
        if (applied == null)
            return false;

        markRetired(applied);
        Set<InetAddressAndPort> down = notifyRetired(operation);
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

    private static void awaitEpoch(TopologyManager topology, long epoch, MultiStepOperation<?> operation)
    {
        String behind = awaitEpoch(topology, epoch, epochDeadline());
        if (behind != null)
            throw new IllegalStateException(behind + " Try again when it has. " + wayOut(operation) + '.');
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

    private static DurabilityResults awaitApplied(long epoch, MultiStepOperation<?> operation)
    {
        TopologyManager topology = AccordService.instance().topology();
        awaitEpoch(topology, epoch, operation);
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

            if (operation.isSuperseded())
                throw new IllegalStateException("The operation was cancelled");

            ClusterMetadata metadata = ClusterMetadata.current();
            List<Shard> shards = keptShards(topology.current());
            SortedArrayList<Node.Id> stillUnable = unableToRespond(metadata, shards);
            unable = unable.intersecting(stillUnable);
            if (!unable.isEmpty())
                throw new IllegalStateException(String.format("Accord replicas have not applied all transactions from before epoch %d. %s", epoch, describe(metadata, shards, unable, wayOut(operation))));
            logger.info("Accord replicas have not applied all transactions from before epoch {} yet, still waiting. Nodes that are down or have left: {}. " +
                        "To stop waiting {}.", epoch, stillUnable,
                        operation.kind() == MultiStepOperation.Kind.REMOVE ? "run nodetool abortremovenode with --node and the id of the removed node" : "restart this node, then resume or abort the operation");
            unable = stillUnable;
        }
    }

    private static Future<DurabilityResults> requestApplied(String requestedBy, long epoch, Ranges ranges, long timeout, TimeUnit units)
    {
        return AccordService.toFuture(AccordService.instance().node().durability().sync(requestedBy, ExclusiveSyncPoint, TxnId.minForEpoch(epoch), ranges,
                                                                                        null, null, NoLocal, All, UnknownReadable, timeout, units));
    }

    private static Set<InetAddressAndPort> notifyRetired(MultiStepOperation<?> operation)
    {
        Set<InetAddressAndPort> down = new HashSet<>();
        Set<InetAddressAndPort> unconfirmed = notifyRetired(nanoTime() + DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos(), down);
        if (!unconfirmed.isEmpty())
            throw new IllegalStateException(String.format("%s did not confirm that they have retired earlier Accord epochs. Try again when they respond. %s.", unconfirmed, wayOut(operation)));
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

            commitStale(left);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Could not mark node {} stale for Accord. Run nodetool accord mark_stale {} on another node, " +
                        "or later decommissions will wait for it", left.id(), left.id(), t);
        }
    }

    private static ClusterMetadata commitStale(NodeId id)
    {
        return ClusterMetadataService.instance().commit(new AccordMarkStale(Collections.singleton(id)),
                                                        success -> success,
                                                        (code, message) -> { throw new IllegalStateException(message); },
                                                        nanoTime() + DatabaseDescriptor.getRpcTimeout(NANOSECONDS));
    }

    /**
     * To be called after the last step of the decommission. Until the other nodes know that enough replicas are ready for
     * the last epoch, their requests also need the epoch in which this node was a replica. If another node went down
     * meanwhile, some ranges would have no quorum in that epoch. In a large cluster it takes minutes until they have all
     * learned of it from each other, so this node asks and tells them. It has left by then, so this only warns.
     */
    public static void notifyReady()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (!isRequired(metadata))
            return;

        try
        {
            Topology topology = AccordTopology.createAccordTopology(metadata);
            logger.info("Waiting until enough replicas are ready for Accord epoch {} and all nodes know it", topology.epoch());
            Set<InetAddressAndPort> unconfirmed = notifyReady(metadata, topology, nanoTime() + DatabaseDescriptor.getAccordRangeSyncPointTimeoutNanos());
            if (!unconfirmed.isEmpty())
                logger.warn("{} aren't ready for Accord epoch {} yet, or don't know that enough replicas are. If another node goes down before they do, " +
                            "Accord transactions can time out", unconfirmed, topology.epoch());
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Could not tell the other nodes which replicas are ready for the last Accord epoch. If another node goes down " +
                        "in the next minutes, Accord transactions can time out", t);
        }
    }

    /**
     * @return the nodes that are up and are not ready or did not confirm in time
     */
    private static Set<InetAddressAndPort> notifyReady(ClusterMetadata metadata, Topology topology, long deadline)
    {
        Set<InetAddressAndPort> unconfirmed = new HashSet<>(metadata.directory.allJoinedEndpoints());
        unconfirmed.remove(self());
        // a node can confirm the notification before it uses the last epoch, so each has to be ready itself as well
        Set<InetAddressAndPort> notReady = new HashSet<>(unconfirmed);
        Set<Node.Id> ready = new HashSet<>();
        while (true)
        {
            Map<InetAddressAndPort, Future<Long2LongHashMap>> syncedByPeer = new HashMap<>();
            for (InetAddressAndPort peer : notReady)
            {
                if (FailureDetector.instance.isAlive(peer))
                    syncedByPeer.put(peer, MessagingService.instance().<NoPayload, WatermarkCollector.Snapshot>sendWithResult(Message.out(Verb.ACCORD_FETCH_WATERMARKS_REQ, NoPayload.noPayload), peer)
                                                              .map(response -> response.payload.synced));
            }
            for (Map.Entry<InetAddressAndPort, Future<Long2LongHashMap>> e : syncedByPeer.entrySet())
            {
                if (!e.getValue().awaitUntilThrowUncheckedOnInterrupt(deadline) || !e.getValue().isSuccess())
                    continue;
                Long2LongHashMap synced = e.getValue().getNow();
                for (Node.Id id : topology.nodes())
                {
                    if (synced.get(id.id) >= topology.epoch() && !topology.hardRemovedIds().contains(id))
                        ready.add(id);
                }
                if (synced.get(metadata.directory.peerId(e.getKey()).id()) >= topology.epoch())
                    notReady.remove(e.getKey());
            }

            if (isReady(topology, ready))
            {
                Map<InetAddressAndPort, Future<?>> notified = new HashMap<>();
                AccordSyncPropagator.Notification notification = new AccordSyncPropagator.Notification(topology.epoch(), ready, Ranges.EMPTY, Ranges.EMPTY);
                for (InetAddressAndPort peer : unconfirmed)
                {
                    if (!notReady.contains(peer) && FailureDetector.instance.isAlive(peer))
                        notified.put(peer, MessagingService.instance().sendWithResult(Message.out(Verb.ACCORD_SYNC_NOTIFY_REQ, notification), peer));
                }
                for (Map.Entry<InetAddressAndPort, Future<?>> e : notified.entrySet())
                {
                    if (e.getValue().awaitUntilThrowUncheckedOnInterrupt(deadline) && e.getValue().isSuccess())
                        unconfirmed.remove(e.getKey());
                }
            }

            Set<InetAddressAndPort> remaining = new HashSet<>(unconfirmed);
            remaining.removeIf(peer -> !FailureDetector.instance.isAlive(peer));
            if (remaining.isEmpty() || nanoTime() >= deadline)
                return remaining;
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        }
    }

    private static boolean isReady(Topology topology, Set<Node.Id> ready)
    {
        for (Shard shard : topology.shards())
        {
            int count = 0;
            for (Node.Id id : shard.nodes)
            {
                if (ready.contains(id))
                    ++count;
            }
            if (count < shard.slowQuorumSize)
                return false;
        }
        return true;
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
        return openShards(current, current.ranges());
    }

    private static List<Shard> openShards(Topology current, Ranges ranges)
    {
        List<Shard> shards = new ArrayList<>();
        for (Shard shard : current.shards())
        {
            if (ranges.intersects(shard.range))
                shards.add(shard);
        }
        for (ActiveEpoch epoch : AccordService.unsafeInstance().topology().active())
        {
            Ranges retired = epoch.retired();
            for (Shard shard : epoch.all().shards())
            {
                if (!retired.containsAll(ranges.slice(Ranges.of(shard.range), Minimal)))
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
        return unableToRespond(metadata, shards, ineligible(metadata));
    }

    private static SortedArrayList<Node.Id> unableToRespond(ClusterMetadata metadata, List<Shard> shards, SortedArrayList<Node.Id> ineligible)
    {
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
        return describe(metadata, shards, unable, ineligible(metadata), wayOut);
    }

    private static String describe(ClusterMetadata metadata, List<Shard> shards, SortedArrayList<Node.Id> unable, SortedArrayList<Node.Id> ineligible, String wayOut)
    {
        List<String> nodes = new ArrayList<>();
        for (Node.Id id : unable)
        {
            InetAddressAndPort endpoint = metadata.directory.endpoint(new NodeId(id.id));
            nodes.add(id.id + " (" + (endpoint == null ? "replaced or unregistered" : endpoint) + ')');
        }

        SortedArrayList<Node.Id> all = ineligible.with(unable);
        String remedy = "Restart those that are down, or run nodetool accord mark_stale with the ids of those that will not return";
        for (Shard shard : shards)
        {
            if (!tolerates(shard, all))
                remedy = "Restart those that are down. They can't be marked stale, as too few replicas would be left for range " + shard.range +
                         ". Mark those that have left and will never start again with nodetool accord mark_hard_removed, " +
                         "and try again once the newest epochs are ready in system_views.accord_epochs on every node. " +
                         "If a node has just restarted, try again after a minute";
        }
        return String.format("Accord needs a response from nodes %s, which are down, have left or are marked stale. %s. %s.", nodes, remedy, wayOut);
    }

    private static String wayOut(MultiStepOperation<?> operation)
    {
        switch (operation.kind())
        {
            case MOVE:
                return RESUME_MOVE;
            case REMOVE:
                return String.format("Abort with nodetool abortremovenode --node %d, then remove the node again", ((UnbootstrapAndLeave) operation).startLeave.nodeId().id());
            default:
                return SKIP;
        }
    }

    private static InetAddressAndPort self()
    {
        return FBUtilities.getBroadcastAddressAndPort();
    }
}
