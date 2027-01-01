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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ProximitySorter;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.RingReplicas;
import org.apache.cassandra.service.reads.sorted.SearchScores;
import org.apache.cassandra.service.reads.sorted.SortedReadPlan;

/**
 * Chooses the replicas for a sorted read. To search all token ranges of a node costs hardly more than to
 * search some, so a few nodes are asked for as much as they have. For this all ranges take their replicas in one order of
 * the nodes: the nearest rack first, and then rack by rack. If each rack has a replica of every range, these are whole racks.
 */
final class SortedReadPlanner
{
    private static final class Rack
    {
        private final List<Integer> nodes = new ArrayList<>();
        private int proximity = Integer.MAX_VALUE;
        /** Of its slowest node, 0 if none is slow. */
        private double slowness;
    }

    private SortedReadPlanner()
    {
    }

    /**
     * @return {@code null} if the read has to plan range by range, for the reasons of {@link FullRangeContacts#createForWholeRing}
     */
    @Nullable
    static SortedReadPlan planWholeRing(PartitionRangeReadCommand command, Keyspace keyspace, ConsistencyLevel consistency, long ringVersion)
    {
        if (!FullRangeContacts.isForWholeRing(command, consistency))
            return null;
        AbstractReplicationStrategy strategy = keyspace.getReplicationStrategy();
        RingReplicas ring = strategy.getRingReplicas();
        if (ring == null)
            return null;
        List<Replica> nodes = ring.nodes();
        ProximitySorter proximity = ProximitySorter.create(DatabaseDescriptor.getEndpointSnitch(), nodes);
        if (proximity == null)
            return null;

        byte[] states = FullRangeContacts.states(nodes, command.indexQueryPlan(), keyspace, consistency);
        int contacts = consistency.blockFor(strategy);
        int[] places = places(nodes, states, proximity, contacts);

        Map<List<Integer>, SortedReadPlan.Replicas> shared = new HashMap<>();
        Set<InetAddressAndPort> candidates = new LinkedHashSet<>();
        List<SortedReadPlan.Range> ranges = new ArrayList<>();
        int[] replicas = new int[ring.maxReplicas()];
        Token minimum = ring.end(0).minValue();
        Token start = minimum;
        SortedReadPlan.Replicas last = null;
        // the range after the last token has the replicas of the first one
        for (int i = 0; i < ring.rangeCount(); i++)
        {
            int count = FullRangeContacts.dropUnusable(replicas, ring.copyReplicas(i % ring.size(), replicas), states);
            if (count == 0 || count < contacts)
                return null;
            List<Integer> sorted = sorted(replicas, count, places);
            SortedReadPlan.Replicas next = shared.get(sorted);
            if (next == null)
            {
                List<Replica> ofRange = new ArrayList<>(count);
                for (int node : sorted)
                {
                    ofRange.add(nodes.get(node));
                    candidates.add(nodes.get(node).endpoint());
                }
                next = new SortedReadPlan.Replicas(ofRange, contacts);
                shared.put(sorted, next);
            }
            if (last != null && last != next)
            {
                Token end = ring.end(i - 1);
                ranges.add(new SortedReadPlan.Range(Range.makeRowRange(start, end), last));
                start = end;
            }
            last = next;
        }
        ranges.add(new SortedReadPlan.Range(Range.makeRowRange(start, minimum), last));
        return new SortedReadPlan(keyspace, strategy, ringVersion, ranges, candidates);
    }

    /**
     * @return in which order the plans take their replicas, {@code null} if each datacenter has its own quorum
     */
    @Nullable
    static Comparator<Replica> order(List<ReplicaPlan.ForRangeRead> plans, Index.QueryPlan indexQueryPlan)
    {
        ReplicaPlan.ForRangeRead first = plans.get(0);
        if (first.consistencyLevel() == ConsistencyLevel.EACH_QUORUM)
            return null;
        Map<InetAddressAndPort, Replica> nodesByEndpoint = new LinkedHashMap<>();
        for (ReplicaPlan.ForRangeRead plan : plans)
        {
            for (Replica replica : plan.readCandidates())
                nodesByEndpoint.putIfAbsent(replica.endpoint(), replica);
        }
        List<Replica> nodes = new ArrayList<>(nodesByEndpoint.values());
        ProximitySorter proximity = ProximitySorter.create(DatabaseDescriptor.getEndpointSnitch(), nodes);
        if (proximity == null)
        {
            Map<InetAddressAndPort, Double> scores = new HashMap<>();
            return SearchScores.byScore(nodes, replica -> scores.computeIfAbsent(replica.endpoint(), SearchScores.instance::of));
        }

        byte[] states = FullRangeContacts.states(nodes, indexQueryPlan, first.keyspace(), first.consistencyLevel());
        int[] places = places(nodes, states, proximity, first.contacts().size());
        Map<InetAddressAndPort, Integer> placesByEndpoint = new HashMap<>();
        for (int node = 0; node < places.length; node++)
            placesByEndpoint.put(nodes.get(node).endpoint(), places[node]);
        return Comparator.comparingInt(replica -> placesByEndpoint.get(replica.endpoint()));
    }

    private static List<Integer> sorted(int[] replicas, int count, int[] places)
    {
        Integer[] sorted = new Integer[count];
        for (int i = 0; i < count; i++)
        {
            int node = replicas[i];
            int place = i;
            for (; place > 0 && places[sorted[place - 1]] > places[node]; place--)
                sorted[place] = sorted[place - 1];
            sorted[place] = node;
        }
        return Arrays.asList(sorted);
    }

    /**
     * @return 0 for a node that isn't slow, and the more the slower it was for the searches of this coordinator. 1 if it is only slow for the snitch
     */
    private static double[] slowness(List<Replica> nodes, byte[] states, ProximitySorter proximity)
    {
        boolean[] areSlow = proximity.slowNodes(node -> states[node] != FullRangeContacts.UNUSABLE);
        double[] scores = new double[states.length];
        double best = Double.MAX_VALUE;
        for (int node = 0; node < scores.length; node++)
        {
            if (states[node] == FullRangeContacts.UNUSABLE)
                continue;
            scores[node] = SearchScores.instance.of(nodes.get(node).endpoint());
            best = Math.min(best, scores[node]);
        }
        double[] slowness = new double[scores.length];
        for (int node = 0; node < scores.length; node++)
        {
            if (scores[node] > best * (1 + DatabaseDescriptor.getDynamicBadnessThreshold()))
                slowness[node] = scores[node];
            else if (areSlow[node])
                slowness[node] = 1;
        }
        return slowness;
    }

    /**
     * A rack with a slow node comes after the others. If too few racks are left then, only the slow nodes do.
     *
     * @return the place of each node in the order of all
     */
    private static int[] places(List<Replica> nodes, byte[] states, ProximitySorter proximity, int contacts)
    {
        // the racks that are equally near are first equally often, whatever the reads in between
        int turn = ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE);
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        double[] slowness = slowness(nodes, states, proximity);
        Map<String, Rack> racks = new TreeMap<>();
        for (int node = 0; node < states.length; node++)
        {
            if (states[node] == FullRangeContacts.UNUSABLE)
                continue;
            InetAddressAndPort endpoint = nodes.get(node).endpoint();
            Rack rack = racks.computeIfAbsent(snitch.getDatacenter(endpoint) + ':' + snitch.getRack(endpoint), name -> new Rack());
            rack.nodes.add(node);
            rack.proximity = Math.min(rack.proximity, proximity.rank(node));
            rack.slowness = Math.max(rack.slowness, slowness[node]);
        }

        int withoutSlowNode = 0;
        for (Rack rack : racks.values())
            withoutSlowNode += rack.slowness > 0 ? 0 : 1;
        boolean skipsRacks = withoutSlowNode >= contacts;
        Comparator<Rack> order = Comparator.comparingDouble((Rack rack) -> skipsRacks ? rack.slowness : 0).thenComparing(rack -> rack.proximity);
        List<Rack> ordered = new ArrayList<>(racks.values());
        ordered.sort(order);
        for (int first = 0; first < ordered.size();)
        {
            int end = first + 1;
            while (end < ordered.size() && order.compare(ordered.get(first), ordered.get(end)) == 0)
                end++;
            Collections.rotate(ordered.subList(first, end), turn);
            first = end;
        }

        List<Integer> sorted = new ArrayList<>(states.length);
        for (Rack rack : ordered)
        {
            // as the nodes are if there are no racks
            Collections.rotate(rack.nodes, turn);
            rack.nodes.sort(Comparator.comparingInt(proximity::rank));
            sorted.addAll(rack.nodes);
        }
        sorted.sort(Comparator.comparing((Integer node) -> states[node] == FullRangeContacts.LAST_CHOICE).thenComparing(node -> skipsRacks ? 0 : slowness[node]));

        int[] places = new int[states.length];
        for (int place = 0; place < sorted.size(); place++)
            places[sorted.get(place)] = place;
        return places;
    }
}
