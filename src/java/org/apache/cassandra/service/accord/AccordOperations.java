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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.Collections2;

import accord.local.Node;

import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.AccordNodeInfo.Delta;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AccordChangeNodeInfo;
import org.apache.cassandra.tcm.transformations.AccordMarkHardRemoved;
import org.apache.cassandra.tcm.transformations.AccordMarkStale;
import org.apache.cassandra.tcm.transformations.AccordUnmarkStale;
import org.apache.cassandra.utils.MBeanWrapper;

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
        accordMarkHardRemoved(parse(nodeIdStrings), false);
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
        cms.commit(new AccordMarkHardRemoved(nodeIds, force));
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
