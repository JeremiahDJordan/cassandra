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

package org.apache.cassandra.locator;

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import javax.annotation.Nullable;

import org.apache.cassandra.utils.FBUtilities;

/**
 * Sorts the replicas of many ranges by proximity to this node as {@link NodeProximity#sortedByProximity} does, but asks
 * it only once for all of them, about the order of the nodes. Not thread-safe.
 */
public final class ProximitySorter
{
    /** Of each node, without the scores of the dynamic snitch. Equal ones keep their order. */
    private final int[] ranks;
    /** Of the dynamic snitch, or null if there is none. */
    @Nullable
    private final double[] scores;
    private final double badnessThreshold;
    /** Reused by {@link #isBad}. */
    private final double[] sortedScores;

    private ProximitySorter(int[] ranks, @Nullable double[] scores, double badnessThreshold)
    {
        this.ranks = ranks;
        this.scores = scores;
        this.badnessThreshold = badnessThreshold;
        this.sortedScores = scores == null ? null : new double[scores.length];
    }

    /**
     * @param nodes in the order of their numbers in {@link #sort}
     * @return null if the replicas are sorted or filtered in another way than by comparing nodes
     */
    @Nullable
    public static ProximitySorter create(NodeProximity proximity, List<Replica> nodes)
    {
        if (proximity.getClass() == DynamicEndpointSnitch.class)
        {
            DynamicEndpointSnitch dynamicSnitch = (DynamicEndpointSnitch) proximity;
            int[] ranks = ranks(dynamicSnitch.delegate, nodes);
            return ranks == null ? null : new ProximitySorter(ranks, dynamicSnitch.scores(nodes), dynamicSnitch.getBadnessThreshold());
        }
        int[] ranks = ranks(proximity, nodes);
        return ranks == null ? null : new ProximitySorter(ranks, null, 0);
    }

    @Nullable
    private static int[] ranks(NodeProximity proximity, List<Replica> nodes)
    {
        if (!hasOneOrder(proximity))
            return null;

        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Comparator<Integer> comparator = (a, b) -> proximity.compareEndpoints(self, nodes.get(a), nodes.get(b));
        Integer[] sorted = new Integer[nodes.size()];
        Arrays.setAll(sorted, i -> i);
        Arrays.sort(sorted, comparator);

        int[] ranks = new int[sorted.length];
        for (int i = 1; i < sorted.length; i++)
            ranks[sorted[i]] = ranks[sorted[i - 1]] + (comparator.compare(sorted[i - 1], sorted[i]) == 0 ? 0 : 1);
        return ranks;
    }

    /**
     * @return whether there is one order for all nodes, by which the replicas of a range are sorted, and no filter
     */
    private static boolean hasOneOrder(NodeProximity proximity)
    {
        if (proximity.getClass() == NetworkTopologyProximity.class || proximity.getClass() == NoOpProximity.class)
            return true;
        if (proximity.getClass() != SnitchAdapter.class)
            return false;

        IEndpointSnitch snitch = ((SnitchAdapter) proximity).snitch;
        return snitch.getClass() == SimpleSnitch.class
               || declaringClass(snitch, "filterByAffinityForReads", String.class).equals(IEndpointSnitch.class)
                  && declaringClass(snitch, "sortedByProximity", InetAddressAndPort.class, ReplicaCollection.class).equals(AbstractEndpointSnitch.class)
                  && declaringClass(snitch, "compareEndpoints", InetAddressAndPort.class, Replica.class, Replica.class).equals(AbstractNetworkTopologySnitch.class);
    }

    private static Class<?> declaringClass(IEndpointSnitch snitch, String method, Class<?>... parameters)
    {
        try
        {
            return snitch.getClass().getMethod(method, parameters).getDeclaringClass();
        }
        catch (NoSuchMethodException e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * Sorts the first nodes of an array of node numbers.
     */
    public void sort(int[] nodes, int count)
    {
        if (scores == null)
        {
            sort(nodes, count, false);
        }
        else if (badnessThreshold == 0)
        {
            sort(nodes, count, true);
        }
        else
        {
            sort(nodes, count, false);
            if (isBad(nodes, count))
                sort(nodes, count, true);
        }
    }

    /**
     * A stable sort, as equal nodes have to keep the order of the natural replicas.
     */
    private void sort(int[] nodes, int count, boolean byScore)
    {
        for (int i = 1; i < count; i++)
        {
            int node = nodes[i];
            int place = i;
            while (place > 0 && compare(nodes[place - 1], node, byScore) > 0)
            {
                nodes[place] = nodes[place - 1];
                place--;
            }
            nodes[place] = node;
        }
    }

    private int compare(int left, int right, boolean byScore)
    {
        int result = byScore ? Double.compare(scores[left], scores[right]) : 0;
        return result != 0 ? result : Integer.compare(ranks[left], ranks[right]);
    }

    /**
     * @see DynamicEndpointSnitch#sortedByProximity
     */
    private boolean isBad(int[] nodes, int count)
    {
        for (int i = 0; i < count; i++)
            sortedScores[i] = scores[nodes[i]];
        Arrays.sort(sortedScores, 0, count);
        for (int i = 0; i < count; i++)
        {
            if (scores[nodes[i]] > sortedScores[i] * (1.0 + badnessThreshold))
                return true;
        }
        return false;
    }
}
