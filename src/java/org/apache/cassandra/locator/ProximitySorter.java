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
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.utils.FBUtilities;

/**
 * Sorts the replicas of many ranges by proximity to this node as {@link IEndpointSnitch#sortedByProximity} does, but asks
 * the snitch only once for all of them, about the order of the nodes. Not thread-safe.
 */
public final class ProximitySorter
{
    /** Of each node, by the snitch or by the one below the dynamic snitch. Equal ones keep their order. */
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
     * @return null if the snitch sorts or filters replicas in a way of its own
     */
    @Nullable
    public static ProximitySorter create(IEndpointSnitch snitch, List<Replica> nodes)
    {
        if (snitch.getClass() == DynamicEndpointSnitch.class)
        {
            DynamicEndpointSnitch dynamicSnitch = (DynamicEndpointSnitch) snitch;
            int[] ranks = ranks(dynamicSnitch.subsnitch, nodes);
            return ranks == null ? null : new ProximitySorter(ranks, dynamicSnitch.scores(nodes), dynamicSnitch.getBadnessThreshold());
        }
        int[] ranks = ranks(snitch, nodes);
        return ranks == null ? null : new ProximitySorter(ranks, null, 0);
    }

    @Nullable
    private static int[] ranks(IEndpointSnitch snitch, List<Replica> nodes)
    {
        if (!hasOneOrder(snitch) || !declaringClass(snitch, "filterByAffinityForReads", String.class).equals(IEndpointSnitch.class))
            return null;

        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Comparator<Integer> comparator = (a, b) -> snitch.compareEndpoints(self, nodes.get(a), nodes.get(b));
        Integer[] sorted = new Integer[nodes.size()];
        Arrays.setAll(sorted, i -> i);
        Arrays.sort(sorted, comparator);

        int[] ranks = new int[sorted.length];
        for (int i = 1; i < sorted.length; i++)
            ranks[sorted[i]] = ranks[sorted[i - 1]] + (comparator.compare(sorted[i - 1], sorted[i]) == 0 ? 0 : 1);
        return ranks;
    }

    /**
     * @return whether the snitch has one order for all nodes, and sorts the replicas of a range by it
     */
    private static boolean hasOneOrder(IEndpointSnitch snitch)
    {
        // all nodes but this one are equal for it
        if (snitch.getClass() == SimpleSnitch.class)
            return true;
        return declaringClass(snitch, "sortedByProximity", InetAddressAndPort.class, ReplicaCollection.class).equals(AbstractEndpointSnitch.class)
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
     * @return lower for a nearer node, by the snitch or by the one below the dynamic snitch
     */
    public int rank(int node)
    {
        return ranks[node];
    }

    /**
     * @param isUsable whether the node with this number counts
     * @return the nodes whose score is worse than that of most others, by more than the dynamic snitch tolerates
     */
    public boolean[] slowNodes(IntPredicate isUsable)
    {
        boolean[] areSlow = new boolean[ranks.length];
        if (scores == null)
            return areSlow;
        int count = 0;
        for (int node = 0; node < scores.length; node++)
        {
            if (isUsable.test(node))
                sortedScores[count++] = scores[node];
        }
        if (count == 0)
            return areSlow;
        Arrays.sort(sortedScores, 0, count);
        double limit = sortedScores[(count - 1) / 2] * (1.0 + badnessThreshold);
        // most nodes have no score yet
        if (limit == 0)
            return areSlow;
        for (int node = 0; node < areSlow.length; node++)
            areSlow[node] = scores[node] > limit;
        return areSlow;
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
