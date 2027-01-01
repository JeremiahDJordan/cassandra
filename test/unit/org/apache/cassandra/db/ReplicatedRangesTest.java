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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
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
                                                                                     .isLessThan(OutboundConnections.MAX_CUSTOM_PARAM_SIZE);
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

    @Test
    public void testIntersects()
    {
        // (20, 40] and the end of the ring from 80 on with its start up to 10
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(new Range<>(Murmur3Partitioner.MINIMUM.minKeyBound(), bound(10)));
        ranges.add(new Range<>(bound(20), bound(40)));
        ranges.add(new Range<>(bound(80), Murmur3Partitioner.MINIMUM.minKeyBound()));

        assertIntersects(ranges, true, new long[][]{ { 5, 5 }, { 10, 10 }, { 10, 15 }, { 15, 21 }, { 20, 21 }, { 40, 40 }, { 40, 50 }, { 15, 60 },
                                                     { 50, 81 }, { 81, 81 }, { Long.MIN_VALUE + 1, 5 }, { 90, Long.MAX_VALUE }, { Long.MIN_VALUE + 1, Long.MAX_VALUE } });
        // the start of a range isn't in it
        assertIntersects(ranges, false, new long[][]{ { 11, 11 }, { 11, 20 }, { 20, 20 }, { 41, 80 }, { 80, 80 } });

        ReplicatedRanges all = new ReplicatedRanges();
        all.add(new Range<>(Murmur3Partitioner.MINIMUM.minKeyBound(), Murmur3Partitioner.MINIMUM.minKeyBound()));
        assertIntersects(all, true, new long[][]{ { 5, 5 }, { Long.MIN_VALUE + 1, Long.MIN_VALUE + 1 }, { Long.MAX_VALUE, Long.MAX_VALUE }, { -100, 100 } });
        assertIntersects(new ReplicatedRanges(), false, new long[][]{ { 5, 5 }, { -100, 100 } });
    }

    @Test
    public void testContainsRange()
    {
        PartitionPosition minimum = Murmur3Partitioner.MINIMUM.minKeyBound();
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(new Range<>(minimum, bound(10)));
        ranges.add(new Range<>(bound(20), bound(40)));
        ranges.add(new Range<>(bound(80), minimum));
        for (Range<PartitionPosition> inside : List.of(new Range<>(minimum, bound(10)), new Range<>(minimum, bound(5)), new Range<>(bound(20), bound(40)),
                                                       new Range<>(bound(25), bound(30)), new Range<>(bound(80), minimum), new Range<>(bound(90), minimum)))
            assertThat(ranges.contains(inside)).as("%s", inside).isTrue();
        for (Range<PartitionPosition> outside : List.of(new Range<>(minimum, minimum), new Range<>(minimum, bound(11)), new Range<>(bound(10), bound(20)),
                                                        new Range<>(bound(15), bound(30)), new Range<>(bound(25), bound(41)), new Range<>(bound(5), bound(30)),
                                                        new Range<>(bound(70), minimum), new Range<>(bound(30), minimum), new Range<>(bound(40), bound(50))))
            assertThat(ranges.contains(outside)).as("%s", outside).isFalse();

        ReplicatedRanges all = ReplicatedRanges.ofWholeRing(Murmur3Partitioner.instance);
        for (Range<PartitionPosition> inside : List.of(new Range<>(minimum, minimum), new Range<>(minimum, bound(5)), new Range<>(bound(5), bound(6)), new Range<>(bound(5), minimum)))
            assertThat(all.contains(inside)).as("%s", inside).isTrue();
    }

    @Test
    public void testDamagedRanges()
    {
        assertDamaged(10, 20, 30);
        assertDamaged(20, 10);
        assertDamaged(10, 10);
        assertDamaged(10, 30, 20, 40);
        assertDamaged(10, 20, 20, 30);
        assertDamaged(10, 20, Long.MIN_VALUE, 40);
        assertDamaged();

        assertDamaged(ByteBuffer.allocate(10).put((byte) 2).put((byte) 8).putLong(10));
        assertDamaged(ByteBuffer.allocate(19).put((byte) 2).put((byte) 8).putLong(10).putLong(20));
        assertDamaged(ByteBuffer.allocate(34).put((byte) 2).put((byte) 16).putLong(10).putLong(0).putLong(20).putLong(0));
        assertDamaged(ByteBuffer.allocate(0));
    }

    private static void assertDamaged(long... bounds)
    {
        ByteBuffer bytes = ByteBuffer.allocate(2 + 8 * bounds.length);
        bytes.put((byte) bounds.length).put((byte) 8);
        for (long bound : bounds)
            bytes.putLong(bound);
        assertDamaged(bytes);
    }

    private static void assertDamaged(ByteBuffer bytes)
    {
        assertThatThrownBy(() -> ReplicatedRanges.deserialize(bytes.array(), Murmur3Partitioner.instance)).isInstanceOf(IllegalArgumentException.class);
    }

    private static PartitionPosition bound(long token)
    {
        return new Murmur3Partitioner.LongToken(token).maxKeyBound();
    }

    private static void assertIntersects(ReplicatedRanges ranges, boolean isExpected, long[][] tokens)
    {
        for (long[] pair : tokens)
            assertThat(ranges.intersects(new Murmur3Partitioner.LongToken(pair[0]), new Murmur3Partitioner.LongToken(pair[1]))).as(pair[0] + " to " + pair[1]).isEqualTo(isExpected);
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
        // each node has the same number of tokens
        List<Integer> nodes = new ArrayList<>();
        for (int i = 0; i < tokens.size(); i++)
            nodes.add(i % NODES);
        Collections.shuffle(nodes, random);
        int[] owners = nodes.stream().mapToInt(Integer::intValue).toArray();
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
            for (int i = 0; i < 2000; i++)
            {
                int from = random.nextInt(tokens.size());
                Token low = i % 2 == 0 ? tokens.get(from) : partitioner.getRandomToken(random);
                Token high = i % 3 == 0 ? low : tokens.get(Math.min(tokens.size() - 1, from + random.nextInt(3)));
                if (low.compareTo(high) > 0)
                    continue;
                boolean isExpected = replicated.stream().anyMatch(range -> (range.right.isMinimum() || tokenOrder(range.right, low) >= 0)
                                                                           && (range.left.isMinimum() || tokenOrder(range.left, high) < 0));
                // a query that starts or ends in a range is treated as if it had all of it
                if (start.isMinimum() && end.isMinimum())
                    assertThat(received.intersects(low, high)).as(low + " to " + high).isEqualTo(isExpected);
            }
        }
        return size;
    }

    private static int tokenOrder(PartitionPosition position, Token token)
    {
        return position.getToken().compareTo(token);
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
