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

package org.apache.cassandra.service.reads.range;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InOurDc;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.ProximitySorter;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.RingReplicas;
import org.apache.cassandra.locator.SimpleStrategy;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.tcm.ClusterMetadata;

/**
 * The nodes that a query contacts once each for all token ranges, and which of the ranges each of them replicates.
 */
final class FullRangeContacts
{
    private static final byte UNUSABLE = 0;
    /** An index of the node can be queried, but its build has another status than succeeded. */
    private static final byte LAST_CHOICE = 1;
    private static final byte USABLE = 2;

    final ConsistencyLevel consistencyLevel;
    final Set<InetAddressAndPort> endpoints;
    /** Of each node that has only a part of what the query reads. */
    final Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges;
    final int rangeCount;

    private FullRangeContacts(ConsistencyLevel consistencyLevel, Set<InetAddressAndPort> endpoints, Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges, int rangeCount)
    {
        this.consistencyLevel = consistencyLevel;
        this.endpoints = endpoints;
        this.replicatedRanges = replicatedRanges;
        this.rangeCount = rangeCount;
    }

    static FullRangeContacts create(Iterator<ReplicaPlan.ForRangeRead> replicaPlans, PartitionRangeReadCommand command, int rangeCount)
    {
        Set<InetAddressAndPort> endpoints = new HashSet<>();
        ConsistencyLevel consistencyLevel = null;
        Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = new HashMap<>();
        while (replicaPlans.hasNext())
        {
            ReplicaPlan.ForRangeRead replicaPlan = replicaPlans.next();
            consistencyLevel = replicaPlan.consistencyLevel();
            // There can be tens of thousands of ranges, so this avoids Endpoints#endpoints(), which builds a map
            EndpointsForRange contacts = replicaPlan.contacts();
            for (int i = 0; i < contacts.size(); i++)
                endpoints.add(contacts.endpoint(i));
            EndpointsForRange candidates = replicaPlan.readCandidates();
            for (int i = 0; i < candidates.size(); i++)
                replicatedRanges.computeIfAbsent(candidates.endpoint(i), e -> new ReplicatedRanges()).add(replicaPlan.range());
        }
        ReplicatedRanges allRanges = new ReplicatedRanges();
        allRanges.add(command.dataRange().keyRange());
        replicatedRanges.keySet().retainAll(endpoints);
        replicatedRanges.values().removeIf(allRanges::equals);
        return new FullRangeContacts(consistencyLevel, endpoints, replicatedRanges, rangeCount);
    }

    /**
     * Chooses the same nodes as {@link ReplicaPlans#forRangeRead} does range by range, without a plan for each range.
     *
     * @return null if the query has to plan range by range, because it doesn't read the whole ring, because of the
     * replication strategy or the node proximity, or because some range hasn't enough replicas, which that way reports
     */
    @Nullable
    static FullRangeContacts createForWholeRing(PartitionRangeReadCommand command, Keyspace keyspace, ConsistencyLevel consistencyLevel)
    {
        if (!command.dataRange().keyRange().left.isMinimum() || !command.dataRange().keyRange().right.isMinimum() || consistencyLevel == ConsistencyLevel.EACH_QUORUM)
            return null;

        ClusterMetadata metadata = ClusterMetadata.current();
        KeyspaceMetadata keyspaceMetadata = keyspace.getMetadata(metadata);
        ReplicationParams replication = keyspaceMetadata.params.replication;
        if (replication.klass != SimpleStrategy.class && replication.klass != NetworkTopologyStrategy.class)
            return null;

        RingReplicas ring = metadata.placement(replication).reads.ringReplicas();
        if (ring == null)
            return null;

        List<Replica> nodes = ring.nodes();
        ProximitySorter sorter = ProximitySorter.create(DatabaseDescriptor.getNodeProximity(), nodes);
        if (sorter == null)
            return null;

        byte[] states = new byte[nodes.size()];
        for (int node = 0; node < states.length; node++)
            states[node] = state(nodes.get(node), command.indexQueryPlan(), keyspace.getName(), consistencyLevel);

        int required = consistencyLevel.blockFor(keyspaceMetadata.replicationStrategy);
        boolean[] isContacted = new boolean[states.length];
        int[] replicas = new int[ring.maxReplicas()];
        for (int range = 0; range < ring.size(); range++)
        {
            int count = dropUnusable(replicas, ring.copyReplicas(range, replicas), states);
            sorter.sort(replicas, count);
            int found = contact(replicas, count, states, USABLE, required, isContacted);
            if (found < required)
                found += contact(replicas, count, states, LAST_CHOICE, required - found, isContacted);
            if (found == 0 || found < required)
                return null;
        }

        ReplicatedRanges[] rangesOfNodes = replicatedRanges(ring, isContacted);
        Set<InetAddressAndPort> endpoints = new HashSet<>();
        Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = new HashMap<>();
        for (int node = 0; node < isContacted.length; node++)
        {
            if (!isContacted[node])
                continue;
            endpoints.add(nodes.get(node).endpoint());
            if (!rangesOfNodes[node].isWholeRing())
                replicatedRanges.put(nodes.get(node).endpoint(), rangesOfNodes[node]);
        }
        return new FullRangeContacts(consistencyLevel, endpoints, replicatedRanges, ring.size());
    }

    private static ReplicatedRanges[] replicatedRanges(RingReplicas ring, boolean[] isContacted)
    {
        ReplicatedRanges[] rangesOfNodes = new ReplicatedRanges[isContacted.length];
        int[] replicas = new int[ring.maxReplicas()];
        for (int range = 0; range < ring.size(); range++)
        {
            Range<Token> tokens = ring.range(range);
            int count = ring.copyReplicas(range, replicas);
            for (int i = 0; i < count; i++)
            {
                int node = replicas[i];
                if (!isContacted[node])
                    continue;
                if (rangesOfNodes[node] == null)
                    rangesOfNodes[node] = new ReplicatedRanges();
                rangesOfNodes[node].add(tokens.left, tokens.right);
            }
        }
        return rangesOfNodes;
    }

    private static byte state(Replica node, Index.QueryPlan indexQueryPlan, String keyspace, ConsistencyLevel consistencyLevel)
    {
        if (!IFailureDetector.isReplicaAlive.test(node) || consistencyLevel.isDatacenterLocal() && !InOurDc.replicas().test(node))
            return UNUSABLE;

        byte state = USABLE;
        for (Index index : indexQueryPlan.getIndexes())
        {
            Index.Status status = IndexStatusManager.instance.getIndexStatus(node.endpoint(), keyspace, index.getIndexMetadata().name);
            if (!index.isQueryable(status))
                return UNUSABLE;
            if (status != Index.Status.BUILD_SUCCEEDED)
                state = LAST_CHOICE;
        }
        return state;
    }

    /**
     * Replicas that the read can't use would influence how the others are sorted.
     *
     * @return the number of replicas left
     */
    private static int dropUnusable(int[] replicas, int count, byte[] states)
    {
        int usable = 0;
        for (int i = 0; i < count; i++)
        {
            if (states[replicas[i]] != UNUSABLE)
                replicas[usable++] = replicas[i];
        }
        return usable;
    }

    private static int contact(int[] replicas, int count, byte[] states, byte state, int required, boolean[] isContacted)
    {
        int found = 0;
        for (int i = 0; i < count && found < required; i++)
        {
            if (states[replicas[i]] == state)
            {
                isContacted[replicas[i]] = true;
                found++;
            }
        }
        return found;
    }
}
