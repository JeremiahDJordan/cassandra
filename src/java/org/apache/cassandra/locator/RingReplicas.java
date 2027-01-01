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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.ShortArrayList;

import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * The natural replicas of all token ranges for one version of the ring, for queries that look at every range. The nodes
 * have a number each, so that there is no object for each range.
 */
public final class RingReplicas
{
    final long ringVersion;

    /** The end of each range. The replicas of the first one also have the range after the last token, unless that is the minimum token. */
    private final List<Token> tokens;
    private final List<Replica> nodes;
    /** The nodes of range i are those from offsets[i] to offsets[i + 1]. */
    private final int[] offsets;
    private final short[] replicas;
    private final int maxReplicas;

    private RingReplicas(long ringVersion, List<Token> tokens, List<Replica> nodes, int[] offsets, short[] replicas, int maxReplicas)
    {
        this.ringVersion = ringVersion;
        this.tokens = tokens;
        this.nodes = nodes;
        this.offsets = offsets;
        this.replicas = replicas;
        this.maxReplicas = maxReplicas;
    }

    /**
     * @return null if there is no such form of the ring, because it is empty or has too many nodes
     */
    @Nullable
    static RingReplicas create(AbstractReplicationStrategy strategy, TokenMetadata tokenMetadata)
    {
        List<Token> tokens = tokenMetadata.sortedTokens();
        if (tokens.isEmpty())
            return null;
        if (tokens.get(0).isMinimum())
        {
            // as the end of a range it is the end of the ring
            tokens = new ArrayList<>(tokens);
            Collections.rotate(tokens, -1);
        }

        long ringVersion = tokenMetadata.getRingVersion();
        Token minimum = tokenMetadata.partitioner.getMinimumToken();
        Range<Token> fullRange = new Range<>(minimum, minimum);
        Map<InetAddressAndPort, Short> numbers = new HashMap<>();
        List<Replica> nodes = new ArrayList<>();
        int[] offsets = new int[tokens.size() + 1];
        ShortArrayList replicas = new ShortArrayList(tokens.size());
        int maxReplicas = 0;
        for (int i = 0; i < tokens.size(); i++)
        {
            EndpointsForRange endpoints = strategy.getNaturalReplicas(tokens.get(i), tokenMetadata);
            for (int j = 0; j < endpoints.size(); j++)
            {
                InetAddressAndPort endpoint = endpoints.endpoint(j);
                Short number = numbers.get(endpoint);
                if (number == null)
                {
                    if (nodes.size() > Short.MAX_VALUE)
                        return null;
                    number = (short) nodes.size();
                    numbers.put(endpoint, number);
                    nodes.add(Replica.fullReplica(endpoint, fullRange));
                }
                replicas.add(number);
            }
            maxReplicas = Math.max(maxReplicas, endpoints.size());
            offsets[i + 1] = replicas.size();
        }

        return new RingReplicas(ringVersion, tokens, nodes, offsets, replicas.toArray(), maxReplicas);
    }

    /**
     * @return the nodes, whose places in the list are the numbers that the other methods use
     */
    public List<Replica> nodes()
    {
        return nodes;
    }

    /**
     * @return the number of ranges with a set of replicas each
     */
    public int size()
    {
        return tokens.size();
    }

    /**
     * @return the number of ranges between the minimum token, the tokens of the nodes and the minimum token again
     */
    public int rangeCount()
    {
        return tokens.get(tokens.size() - 1).isMinimum() ? tokens.size() : tokens.size() + 1;
    }

    public int maxReplicas()
    {
        return maxReplicas;
    }

    /**
     * Copies the natural replicas of a range in their order.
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

    /**
     * @param isWanted for each of {@link #nodes}
     * @return the ranges of each of these nodes, {@code null} for the others
     */
    public ReplicatedRanges[] replicatedRanges(boolean[] isWanted)
    {
        ReplicatedRanges[] rangesOfNodes = new ReplicatedRanges[isWanted.length];
        Token minimum = end(0).minValue();
        Token start = minimum;
        for (int range = 0; range < rangeCount(); range++)
        {
            Token end = range < size() ? end(range) : minimum;
            for (int i = offsets[range % size()]; i < offsets[range % size() + 1]; i++)
            {
                int node = replicas[i];
                if (!isWanted[node])
                    continue;
                if (rangesOfNodes[node] == null)
                    rangesOfNodes[node] = new ReplicatedRanges();
                rangesOfNodes[node].add(start, end);
            }
            start = end;
        }
        return rangesOfNodes;
    }

    /**
     * @return the end of a range, which is the start of the next one
     */
    public Token end(int range)
    {
        return tokens.get(range);
    }
}
