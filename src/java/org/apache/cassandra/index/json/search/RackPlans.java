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
package org.apache.cassandra.index.json.search;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToDoubleFunction;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Lets a search over many token ranges read whole racks, if each of them has one replica of every range. These are fewer nodes than the nearest replicas of each
 * range, and to search all of its ranges costs a node hardly more than to search some.
 */
final class RackPlans
{
    /** Of the pages that this coordinator has read from whole racks. */
    private static final AtomicInteger pages = new AtomicInteger(ThreadLocalRandom.current().nextInt());

    /** A node has the same score throughout the choice of replicas. */
    private final Map<InetAddressAndPort, Double> scores = new HashMap<>();

    double score(InetAddressAndPort node)
    {
        return scores.computeIfAbsent(node, key -> SearchScores.instance.of(key));
    }

    private double worst(Collection<InetAddressAndPort> nodes)
    {
        double worst = 0;
        for (InetAddressAndPort node : nodes)
            worst = Math.max(worst, score(node));
        return worst;
    }

    /**
     * Keeps the given order among those close enough to the best.
     */
    static <T> Comparator<T> byScore(Iterable<T> choices, ToDoubleFunction<T> score)
    {
        double best = Double.MAX_VALUE;
        for (T choice : choices)
            best = Math.min(best, score.applyAsDouble(choice));
        double limit = best * (1 + DatabaseDescriptor.getDynamicBadnessThreshold());
        return Comparator.comparingDouble(choice -> Math.max(limit, score.applyAsDouble(choice)));
    }

    void prefer(List<Replica> replicas)
    {
        replicas.sort(byScore(replicas, replica -> score(replica.endpoint())));
    }

    Set<InetAddressAndPort> countingRack(Collection<Set<InetAddressAndPort>> racks, int hash)
    {
        List<Set<InetAddressAndPort>> ordered = new ArrayList<>(racks);
        Collections.rotate(ordered, -Math.floorMod(hash, ordered.size()));
        return Collections.min(ordered, byScore(ordered, this::worst));
    }

    /**
     * @param plans with the nearest replicas of each range
     * @return plans of the same ranges with whole racks if that takes fewer nodes or avoids a slow one
     */
    static List<ReplicaPlan.ForRangeRead> of(List<ReplicaPlan.ForRangeRead> plans, ConsistencyLevel consistency)
    {
        return of(plans, consistency, FBUtilities.getBroadcastAddressAndPort());
    }

    @VisibleForTesting
    static List<ReplicaPlan.ForRangeRead> of(List<ReplicaPlan.ForRangeRead> plans, ConsistencyLevel consistency, InetAddressAndPort coordinator)
    {
        if (plans.isEmpty() || !isPossible(consistency))
            return plans;
        int wanted = consistency.blockFor(plans.get(0).replicationStrategy());
        Set<InetAddressAndPort> nearest = new HashSet<>();
        for (ReplicaPlan.ForRangeRead plan : plans)
            nearest.addAll(plan.contacts().endpoints());
        RackPlans choice = new RackPlans();
        if (nearest.size() <= wanted)
            return choice.byRange(plans);

        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        String datacenter = snitch.getDatacenter(coordinator);
        List<RangeCover.Range<InetAddressAndPort>> ranges = new ArrayList<>(plans.size());
        for (ReplicaPlan.ForRangeRead plan : plans)
        {
            List<InetAddressAndPort> replicas = new ArrayList<>(plan.readCandidates().size());
            for (Replica replica : plan.readCandidates())
            {
                if (snitch.getDatacenter(replica).equals(datacenter))
                    replicas.add(replica.endpoint());
                else if (consistency == ConsistencyLevel.QUORUM)
                    return choice.byRange(plans);
            }
            ranges.add(new RangeCover.Range<>(replicas, wanted));
        }

        Range<Token> range = plans.get(0).readCandidates().range();
        EndpointsForRange ofNearest = endpoints(nearest, range);
        Map<String, Set<InetAddressAndPort>> racks = RangeCover.wholeGroups(ranges, RackPlans::rack);
        // the same question as whether one request to some nodes is better than two to others
        racks.values().removeIf(nodes -> !snitch.isWorthMergingForRangeQuery(endpoints(nodes, range), ofNearest, ofNearest));
        if (racks.size() < wanted)
            return choice.byRange(plans);

        Set<InetAddressAndPort> own = racks.remove(rack(coordinator));
        List<Set<InetAddressAndPort>> ordered = new ArrayList<>(racks.values());
        if (own != null)
            ordered.add(0, own);
        Comparator<Set<InetAddressAndPort>> order = byScore(ordered, choice::worst);
        ordered.sort(order);
        int first = ordered.get(0) == own ? 1 : 0;
        int end = 1;
        while (end < ordered.size() && order.compare(ordered.get(0), ordered.get(end)) == 0)
            end++;
        if (end - first > 1)
            Collections.rotate(ordered.subList(first, end), pages.getAndIncrement());
        Set<InetAddressAndPort> chosen = new HashSet<>();
        for (int i = 0; i < wanted; i++)
            chosen.addAll(ordered.get(i));
        if (chosen.size() >= nearest.size() && choice.worst(nearest) <= choice.worst(chosen) * (1 + DatabaseDescriptor.getDynamicBadnessThreshold()))
            return plans;

        List<ReplicaPlan.ForRangeRead> ofRacks = new ArrayList<>(plans.size());
        for (ReplicaPlan.ForRangeRead plan : plans)
            ofRacks.add(plan.withContacts(plan.readCandidates().keep(chosen)));
        return ofRacks;
    }

    private List<ReplicaPlan.ForRangeRead> byRange(List<ReplicaPlan.ForRangeRead> plans)
    {
        List<ReplicaPlan.ForRangeRead> result = plans;
        for (int i = 0; i < plans.size(); i++)
        {
            ReplicaPlan.ForRangeRead plan = plans.get(i);
            EndpointsForRange all = plan.readCandidates();
            EndpointsForRange contacts = all.sorted(byScore(all, replica -> score(replica.endpoint()))).subList(0, plan.contacts().size());
            if (contacts.endpoints().equals(plan.contacts().endpoints()))
                continue;
            if (result == plans)
                result = new ArrayList<>(plans);
            result.set(i, plan.withContacts(contacts));
        }
        return result;
    }

    private static boolean isPossible(ConsistencyLevel consistency)
    {
        return consistency == ConsistencyLevel.ONE || consistency == ConsistencyLevel.LOCAL_ONE
               || consistency == ConsistencyLevel.LOCAL_QUORUM || consistency == ConsistencyLevel.QUORUM;
    }

    /**
     * @return the name of the rack, with that of its datacenter
     */
    static String rack(InetAddressAndPort node)
    {
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        return snitch.getDatacenter(node) + ':' + snitch.getRack(node);
    }

    /**
     * @return the nodes in the form that the snitch wants, which doesn't look at the range
     */
    private static EndpointsForRange endpoints(Collection<InetAddressAndPort> nodes, Range<Token> range)
    {
        EndpointsForRange.Builder endpoints = EndpointsForRange.builder(range, nodes.size());
        for (InetAddressAndPort node : nodes)
            endpoints.add(Replica.fullReplica(node, range));
        return endpoints.build();
    }
}
