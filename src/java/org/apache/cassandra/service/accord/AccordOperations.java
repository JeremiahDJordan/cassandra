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

package org.apache.cassandra.service.accord;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.Collections2;

import accord.local.Node;
import accord.topology.EpochReady;
import accord.topology.Shard;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.accord.topology.AccordDecommission;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.AccordNodeInfo;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.AccordNodeInfo.Delta;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.transformations.AccordChangeNodeInfo;
import org.apache.cassandra.tcm.transformations.AccordMarkHardRemoved;
import org.apache.cassandra.tcm.transformations.AccordMarkStale;
import org.apache.cassandra.tcm.transformations.AccordUnmarkStale;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.MBeanWrapper;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.service.accord.topology.AccordNodeInfos.Ready.UNABLE_TO_CALCULATE_DEPS;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

public class AccordOperations implements AccordOperationsMBean
{
    public static final String MBEAN_OBJECT_NAME = "org.apache.cassandra.service.accord:type=AccordOperations";
    public static final AccordOperations instance = new AccordOperations(ClusterMetadataService.instance());

    private final ClusterMetadataService cms;

    public static void initJmx()
    {
        MBeanWrapper.instance.registerMBean(instance, MBEAN_OBJECT_NAME);
    }

    private AccordOperations(ClusterMetadataService cms)
    {
        this.cms = cms;
    }

    @Override
    public Map<String, String> describe()
    {
        Map<String, String> info = new HashMap<>();
        ClusterMetadata metadata = ClusterMetadata.current();

        info.put("EPOCH", Long.toString(metadata.epoch.getEpoch()));
        String staleReplicas = metadata.accordNodeInfos.stale().stream().sorted().map(Object::toString).collect(Collectors.joining(","));
        info.put("STALE_REPLICAS", staleReplicas);
        AccordNodeInfo self = metadata.accordNodeInfos.getOrDefault(AccordTopology.tcmIdToAccord(metadata.myNodeId()));
        info.put("LOCAL_STATUS", DatabaseDescriptor.getAccordTransactionsEnabled() ? self.status() + ", " + self.ready() : "Accord is disabled");
        return info;
    }

    @Override
    public void accordMarkStale(List<String> nodeIdStrings)
    {
        accordMarkStale(parse(nodeIdStrings));
    }

    @Override
    public void accordMarkHardRemoved(List<String> nodeIdStrings)
    {
        accordMarkHardRemoved(nodeIdStrings, false);
    }

    @Override
    public void accordMarkHardRemoved(List<String> nodeIdStrings, boolean acceptDataLoss)
    {
        checkAndMarkHardRemoved(parse(nodeIdStrings), acceptDataLoss);
    }

    @Override
    public void accordForceMarkHardRemoved(List<String> nodeIdStrings)
    {
        accordMarkHardRemoved(parse(nodeIdStrings), true);
    }

    @Override
    public void accordMarkRejoining(List<String> nodeIdStrings)
    {
        accordMarkRejoining(parse(nodeIdStrings), false);
    }

    @Override
    public void accordForceMarkRejoining(List<String> nodeIdStrings)
    {
        accordMarkRejoining(parse(nodeIdStrings), true);
    }

    private static Set<NodeId> parse(List<String> nodeIdStrings)
    {
        return nodeIdStrings.stream().map(NodeId::fromString).collect(Collectors.toSet());
    }

    public void accordMarkStale(Set<NodeId> nodeIds)
    {
        cms.commit(new AccordMarkStale(nodeIds));
    }

    public void accordMarkHardRemoved(Set<NodeId> nodeIds, boolean force)
    {
        if (force)
            cms.commit(new AccordMarkHardRemoved(nodeIds, true));
        else
            checkAndMarkHardRemoved(nodeIds, false);
    }

    private void checkAndMarkHardRemoved(Set<NodeId> nodeIds, boolean acceptDataLoss)
    {
        // a forced mark is not checked when it is committed
        ClusterMetadata metadata = cms.processor().fetchLogAndWait();
        checkDown(metadata.directory, nodeIds);
        Set<NodeId> members = new HashSet<>();
        for (NodeId id : nodeIds)
        {
            if (metadata.directory.peerState(id) != NodeState.LEFT)
                members.add(id);
        }
        String rejected = AccordMarkHardRemoved.checkRemoving(metadata, members);
        if (rejected == null)
            rejected = checkReplicasRemain(metadata, nodeIds, acceptDataLoss);
        if (rejected != null)
            throw new IllegalStateException(rejected);

        // every node applies the transformation, also those of earlier versions, which refuse a node that has left without force
        boolean hasLeft = members.size() < nodeIds.size();
        cms.commit(new AccordMarkHardRemoved(nodeIds, acceptDataLoss || hasLeft));
    }

    private static void checkDown(Directory directory, Set<NodeId> nodeIds)
    {
        if (nodeIds.isEmpty())
            throw new IllegalArgumentException("No node given to mark hard removed.");

        for (NodeId id : nodeIds)
        {
            InetAddressAndPort endpoint = directory.endpoint(id);
            if (endpoint == null)
            {
                Directory.RemovedNode removed = removedNode(directory, id);
                if (removed == null)
                    throw new IllegalArgumentException(String.format("Cannot mark node %s hard removed as there is no such node.", id.id()));
                // another node can use its address
                if (directory.peerId(removed.endpoint) == null && Gossiper.instance.getEndpointStateForEndpoint(removed.endpoint) != null)
                    endpoint = removed.endpoint;
            }
            if (endpoint != null && FailureDetector.instance.isAlive(endpoint))
                throw new IllegalStateException(String.format("Cannot mark node %s (%s) hard removed as it is up.", id.id(), endpoint));
        }
    }

    /**
     * The nodes that are hard removed can only be left out if the other replicas know of each transaction that they can
     * have acknowledged. Accord also can't complete an epoch if too many of the others are stale or have left, even if
     * data loss is accepted.
     *
     * @return why the given nodes can't be marked, or null
     */
    @Nullable
    public static String checkReplicasRemain(ClusterMetadata metadata, Set<NodeId> nodeIds, boolean acceptDataLoss)
    {
        if (!isAccordUsed(metadata))
            return null;

        SortedArrayList<Node.Id> marked = SortedArrayList.copyUnsorted(Collections2.transform(nodeIds, AccordTopology::tcmIdToAccord), Node.Id[]::new);
        // only the epochs that are not retired matter, which this node has to know
        if (!AccordService.isStarted() || AccordService.instance().topology().epoch() < metadata.epoch.getEpoch())
            return String.format("Cannot tell whether nodes %s can be marked hard removed, as Accord is not up to date on %s. Try again, or on another node.",
                                 marked, FBUtilities.getBroadcastAddressAndPort());

        SortedArrayList<Node.Id> hardRemoved = metadata.accordNodeInfos.hardRemoved().with(marked);
        SortedArrayList<Node.Id> staleOrLeft = AccordDecommission.ineligible(metadata).without(hardRemoved);
        String quorumLost = null;
        for (Shard shard : AccordDecommission.openShards(AccordTopology.createAccordTopology(metadata)))
        {
            if (!shard.nodes.intersects(marked))
                continue;

            SortedArrayList<Node.Id> removed = hardRemoved.intersecting(shard.nodes);
            Shard after = Shard.SerializerSupport.create(shard.range, shard.nodes, shard.notInFastPath, removed, shard.flags());
            if (quorumLost == null && !acceptDataLoss && after.hasLostQuorum())
                quorumLost = String.format("Cannot mark nodes %s hard removed, as nodes %s would then be excluded for range %s, of its replicas %s. " +
                                     "They can have acknowledged transactions that the remaining replicas don't know. " +
                                     "Use nodetool accord mark_hard_removed --accept-data-loss to give up these transactions.",
                                     marked, removed, shard.range, shard.nodes);

            SortedArrayList<Node.Id> unavailable = staleOrLeft.intersecting(shard.nodes);
            if (removed.size() + unavailable.size() > after.maxFailures)
                return String.format("Cannot mark nodes %s hard removed, as nodes %s of the replicas %s of range %s are stale or have left the cluster. " +
                                     "Let them rejoin with nodetool accord mark_rejoining first, or mark all of these nodes together if they will never start again.",
                                     marked, unavailable, shard.nodes, shard.range);
        }
        return quorumLost;
    }

    /**
     * To be called once a node has been unregistered because its bootstrap was aborted. The epochs since the bootstrap
     * has started count it as a replica, and it can't respond any more.
     */
    public void markAborted(NodeId aborted)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Node.Id abortedId = AccordTopology.tcmIdToAccord(aborted);
        if (!isAccordUsed(metadata) || metadata.accordNodeInfos.hardRemoved().contains(abortedId))
            return;

        try
        {
            if (!AccordService.isStarted())
                throw new IllegalStateException("Accord is not started on this node, so use another one.");

            // the epochs that count the node have to be known here
            AccordService.instance().epochReadyFor(metadata, EpochReady::active).get(DatabaseDescriptor.getRpcTimeout(MILLISECONDS), MILLISECONDS);
            if (isReplica(metadata, abortedId))
                accordMarkHardRemoved(Collections.singleton(aborted), false);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            // it can be marked although this has failed here, or by another operator
            if (ClusterMetadata.current().accordNodeInfos.hardRemoved().contains(abortedId))
                return;

            String reason = t.getMessage() == null ? t.toString() : t.getMessage();
            if (t instanceof TimeoutException)
                reason = "Accord is not up to date on this node.";
            throw new IllegalStateException(String.format("The bootstrap of node %d has been aborted, but this node could not confirm that it is marked hard removed for Accord. " +
                                                          "The next replacement can wait for it. Run nodetool accord mark_hard_removed %d to try again. %s " +
                                                          "See the documentation for replacing a dead node.", aborted.id(), aborted.id(), reason), t);
        }
    }

    private static boolean isAccordUsed(ClusterMetadata metadata)
    {
        return metadata.schema.hasAccordKeyspaces() || (AccordService.isStarted() && !AccordService.instance().topology().active().isEmpty());
    }

    private static boolean isReplica(ClusterMetadata metadata, Node.Id id)
    {
        for (Shard shard : AccordDecommission.openShards(AccordTopology.createAccordTopology(metadata)))
        {
            if (shard.nodes.contains(id))
                return true;
        }
        return false;
    }

    @Nullable
    private static Directory.RemovedNode removedNode(Directory directory, NodeId id)
    {
        for (Directory.RemovedNode removed : directory.removedNodes())
        {
            if (removed.id.equals(id))
                return removed;
        }
        return null;
    }

    /**
     * The other replicas erase transactions without a stale node. It can't get those that it has missed any more, so it has to
     * rebuild its Accord state when it starts again.
     */
    public void accordMarkRejoining(Set<NodeId> nodeIds, boolean force)
    {
        // another node may have marked them just now
        ClusterMetadata metadata = force ? ClusterMetadata.current() : cms.processor().fetchLogAndWait();
        // if one of them isn't stale the transformation is rejected
        if (!force && metadata.accordNodeInfos.stale().containsAll(Collections2.transform(nodeIds, AccordTopology::tcmIdToAccord)))
        {
            for (NodeId nodeId : nodeIds)
            {
                InetAddressAndPort endpoint = metadata.directory.endpoint(nodeId);
                if (endpoint != null && FailureDetector.instance.isAlive(endpoint))
                    throw new IllegalStateException(String.format("Can not unmark node %s as it is up, and may have missed transactions that the other replicas have erased since. " +
                                                                  "Stop it, unmark it, empty its accord.journal_directory, and start it once with accord.journal.replay set to REBOOTSTRAP_INCOMPLETE. " +
                                                                  "Force it only if it was up and connected to the others all the time since it was marked.", nodeId));
            }

            // before we unmark them, so that a node is never without both
            if (AccordNodeInfos.supportsExtendedNodeInfo(metadata))
                nodeIds.forEach(nodeId -> requireRebuild(metadata, nodeId));
        }

        cms.commit(new AccordUnmarkStale(nodeIds));
    }

    /**
     * A node declares this itself while it rebuilds its state. If it finds it when it starts it refuses to start without a rebuild.
     */
    private void requireRebuild(ClusterMetadata metadata, NodeId nodeId)
    {
        Node.Id id = AccordTopology.tcmIdToAccord(nodeId);
        Delta delta = Delta.ready(UNABLE_TO_CALCULATE_DEPS);
        if (!delta.hasNoEffectUpon(metadata.accordNodeInfos.getOrDefault(id)))
            cms.commit(new AccordChangeNodeInfo(id, delta, currentTimeMillis()));
    }
}
