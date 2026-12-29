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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;

import com.carrotsearch.hppc.ShortArrayList;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;

/**
 * The replicas of all token ranges of a placement, for queries that look at every range. The nodes have a number each,
 * so that there is no object for each range.
 */
public final class RingReplicas
{
    /** In the order of the ring, without gaps. */
    private final List<Range<Token>> ranges;
    private final List<Replica> nodes;
    /** The nodes of range i are those from offsets[i] to offsets[i + 1]. */
    private final int[] offsets;
    private final short[] replicas;
    private final int maxReplicas;

    private RingReplicas(List<Range<Token>> ranges, List<Replica> nodes, int[] offsets, short[] replicas, int maxReplicas)
    {
        this.ranges = ranges;
        this.nodes = nodes;
        this.offsets = offsets;
        this.replicas = replicas;
        this.maxReplicas = maxReplicas;
    }

    /**
     * @return null if there is no such form of the placement, because it doesn't have the whole ring, or has too many
     * nodes or transient replicas
     */
    @Nullable
    public static RingReplicas create(ReplicaGroups placement)
    {
        List<Range<Token>> ranges = placement.ranges;
        if (!isWholeRing(ranges))
            return null;

        Token minimum = ranges.get(0).left;
        Range<Token> fullRange = new Range<>(minimum, minimum);
        Map<InetAddressAndPort, Short> numbers = new HashMap<>();
        List<Replica> nodes = new ArrayList<>();
        int[] offsets = new int[ranges.size() + 1];
        ShortArrayList replicas = new ShortArrayList(ranges.size());
        int maxReplicas = 0;
        for (int i = 0; i < ranges.size(); i++)
        {
            EndpointsForRange endpoints = placement.endpoints.get(i).get();
            for (int j = 0; j < endpoints.size(); j++)
            {
                Replica replica = endpoints.get(j);
                if (replica.isTransient())
                    return null;

                Short number = numbers.get(replica.endpoint());
                if (number == null)
                {
                    if (nodes.size() > Short.MAX_VALUE)
                        return null;
                    number = (short) nodes.size();
                    numbers.put(replica.endpoint(), number);
                    nodes.add(Replica.fullReplica(replica.endpoint(), fullRange));
                }
                replicas.add(number);
            }
            maxReplicas = Math.max(maxReplicas, endpoints.size());
            offsets[i + 1] = replicas.size();
        }

        return new RingReplicas(ranges, nodes, offsets, replicas.toArray(), maxReplicas);
    }

    private static boolean isWholeRing(List<Range<Token>> ranges)
    {
        if (ranges.isEmpty() || !ranges.get(0).left.isMinimum() || !ranges.get(ranges.size() - 1).right.isMinimum())
            return false;

        for (int i = 1; i < ranges.size(); i++)
        {
            if (!ranges.get(i).left.equals(ranges.get(i - 1).right))
                return false;
        }
        return true;
    }

    /**
     * @return the nodes, whose places in the list are the numbers that the other methods use
     */
    public List<Replica> nodes()
    {
        return nodes;
    }

    /**
     * @return the number of ranges between the minimum token, the bounds of the placement and the minimum token again
     */
    public int size()
    {
        return ranges.size();
    }

    public int maxReplicas()
    {
        return maxReplicas;
    }

    /**
     * Copies the replicas of a range in their order.
     *
     * @return how many there are
     */
    public int copyReplicas(int range, int[] target)
    {
        int count = offsets[range + 1] - offsets[range];
        for (int i = 0; i < count; i++)
            target[i] = replicas[offsets[range] + i];
        return count;
    }

    public Range<Token> range(int range)
    {
        return ranges.get(range);
    }
}
