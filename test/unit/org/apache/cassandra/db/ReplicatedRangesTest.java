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

package org.apache.cassandra.db;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ReplicatedRangesTest
{
    private static final int NODES = 12;

    private final Random random = new Random(1);

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testManyTokens()
    {
        for (int replicaCount : new int[]{ 1, 3, 5 })
        {
            // a node has one separate range for each of its tokens at most, with two ends of 8 bytes
            assertThat(sizeOfRanges(Murmur3Partitioner.instance, 4, replicaCount)).isLessThan(100);
            assertThat(sizeOfRanges(Murmur3Partitioner.instance, 256, replicaCount)).isLessThan(16 * 258);
            assertThat(sizeOfRanges(Murmur3Partitioner.instance, 1536, replicaCount)).isLessThan(16 * 1538)
                                                                                     .isLessThan(OutboundConnections.LARGE_MESSAGE_THRESHOLD / 2);
        }
    }

    @Test
    public void testTokensOfDifferentSizes()
    {
        assertThat(sizeOfRanges(ByteOrderedPartitioner.instance, 16, 3)).isPositive();
    }

    @Test
    public void testOrderOfTheRing()
    {
        PartitionPosition minimum = Murmur3Partitioner.MINIMUM.minKeyBound();
        PartitionPosition low = new Murmur3Partitioner.LongToken(20).maxKeyBound();
        PartitionPosition high = new Murmur3Partitioner.LongToken(80).maxKeyBound();
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(new Range<>(high, minimum));
        assertThatThrownBy(() -> ranges.add(new Range<>(minimum, low))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReplicatedRanges().add(new Range<>(high, low))).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Checks what a node knows of its ranges, for a query of the whole ring and for others that start or end in
     * the middle of a range.
     *
     * @return the size of the ranges of a node when each has the given number of tokens
     */
    private int sizeOfRanges(IPartitioner partitioner, int tokensPerNode, int replicaCount)
    {
        TreeSet<Token> ring = new TreeSet<>();
        while (ring.size() < NODES * tokensPerNode)
            ring.add(partitioner.getRandomToken(random));
        List<Token> tokens = new ArrayList<>(ring);
        int[] owners = random.ints(tokens.size(), 0, NODES).toArray();
        PartitionPosition minimum = partitioner.getMinimumToken().minKeyBound();
        PartitionPosition first = new BufferDecoratedKey(partitioner.getRandomToken(random), ByteBufferUtil.bytes(1));
        PartitionPosition last = new BufferDecoratedKey(partitioner.getRandomToken(random), ByteBufferUtil.bytes(1));
        if (first.compareTo(last) > 0)
        {
            PartitionPosition other = first;
            first = last;
            last = other;
        }
        int size = 0;
        PartitionPosition[][] queries = { { minimum, minimum }, { first, minimum }, { minimum, last }, { first, last } };
        for (PartitionPosition[] query : queries)
        {
            PartitionPosition start = query[0];
            PartitionPosition end = query[1];
            ReplicatedRanges ranges = new ReplicatedRanges();
            List<AbstractBounds<PartitionPosition>> replicated = new ArrayList<>();
            PartitionPosition left = start;
            for (int i = 0; i <= tokens.size(); i++)
            {
                boolean isLast = i == tokens.size() || !end.isMinimum() && end.compareTo(tokens.get(i).maxKeyBound()) <= 0;
                PartitionPosition right = isLast ? end : tokens.get(i).maxKeyBound();
                if (!isLast && right.compareTo(left) <= 0)
                    continue;
                if (isReplica(owners, i % tokens.size(), replicaCount))
                {
                    Range<PartitionPosition> range = new Range<>(left, right);
                    ranges.add(range);
                    replicated.add(range);
                }
                if (isLast)
                    break;
                left = right;
            }

            byte[] bytes = ranges.serialize(partitioner);
            assertThat(bytes).hasSize(ranges.serializedSize(partitioner));
            size = Math.max(size, bytes.length);
            ReplicatedRanges received = ReplicatedRanges.deserialize(bytes, partitioner);
            assertThat(received).isEqualTo(ranges);
            for (int i = 0; i < 2000; i++)
            {
                Token token = i % 4 == 0 ? tokens.get(random.nextInt(tokens.size())) : partitioner.getRandomToken(random);
                DecoratedKey key = new BufferDecoratedKey(token, ByteBufferUtil.bytes(1));
                // the query doesn't read other keys
                if ((start.isMinimum() || key.compareTo(start) > 0) && (end.isMinimum() || key.compareTo(end) <= 0))
                    assertThat(received.contains(token)).as(token.toString()).isEqualTo(replicated.stream().anyMatch(range -> range.contains(key)));
            }
        }
        return size;
    }

    /**
     * @return whether the first node is one of the next different owners of tokens in the ring
     */
    private static boolean isReplica(int[] owners, int token, int replicaCount)
    {
        Set<Integer> replicas = new HashSet<>();
        for (int i = token; replicas.size() < replicaCount; i = (i + 1) % owners.length)
            replicas.add(owners[i]);
        return replicas.contains(0);
    }
}
