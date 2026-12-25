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

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.Collections2;

import accord.local.Node;
import accord.topology.Shard;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.accord.topology.AccordDecommission;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.transformations.AccordMarkHardRemoved;
import org.apache.cassandra.tcm.transformations.AccordMarkStale;
import org.apache.cassandra.tcm.transformations.AccordUnmarkStale;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MBeanWrapper;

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
        accordMarkRejoining(parse(nodeIdStrings));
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
        if (!metadata.schema.hasAccordKeyspaces() && (!AccordService.isStarted() || AccordService.instance().topology().active().isEmpty()))
            return null;

        SortedArrayList<Node.Id> marked = SortedArrayList.copyUnsorted(Collections2.transform(nodeIds, AccordTopology::tcmIdToAccord), Node.Id[]::new);
        // only the epochs that are not retired matter, which this node has to know
        if (!AccordService.isStarted() || AccordService.instance().topology().epoch() < metadata.epoch.getEpoch())
            return String.format("Cannot tell whether nodes %s can be marked hard removed, as Accord is not up to date on %s. Try again, or on another node.",
                                 marked, FBUtilities.getBroadcastAddressAndPort());

        SortedArrayList<Node.Id> hardRemoved = metadata.accordNodeInfos.hardRemoved().with(marked);
        SortedArrayList<Node.Id> staleOrLeft = AccordDecommission.ineligible(metadata).without(hardRemoved);
        for (Shard shard : AccordDecommission.openShards(AccordTopology.createAccordTopology(metadata)))
        {
            if (!shard.nodes.intersects(marked))
                continue;

            SortedArrayList<Node.Id> removed = hardRemoved.intersecting(shard.nodes);
            Shard after = Shard.SerializerSupport.create(shard.range, shard.nodes, shard.notInFastPath, removed, shard.flags());
            if (!acceptDataLoss && after.hasLostQuorum())
                return String.format("Cannot mark nodes %s hard removed, as nodes %s would then be excluded for range %s, of its replicas %s. " +
                                     "They can have acknowledged transactions that the remaining replicas don't know. " +
                                     "Restart one of them if possible. Use nodetool accord mark_hard_removed --accept-data-loss to give up these transactions.",
                                     marked, removed, shard.range, shard.nodes);

            SortedArrayList<Node.Id> unavailable = staleOrLeft.intersecting(shard.nodes);
            if (removed.size() + unavailable.size() > after.maxFailures)
                return String.format("Cannot mark nodes %s hard removed, as nodes %s of the replicas %s of range %s are stale or have left the cluster. " +
                                     "Let them rejoin with nodetool accord mark_rejoining first, or mark all of these nodes together if they will never start again.",
                                     marked, unavailable, shard.nodes, shard.range);
        }
        return null;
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

    public void accordMarkRejoining(Set<NodeId> nodeIds)
    {
        cms.commit(new AccordUnmarkStale(nodeIds));
    }
}
