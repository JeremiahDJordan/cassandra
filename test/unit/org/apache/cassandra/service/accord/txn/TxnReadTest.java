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

package org.apache.cassandra.service.accord.txn;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.PartitionKey;
import org.apache.cassandra.service.accord.serializers.TableMetadatas;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;

public class TxnReadTest
{
    static
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    private static final TableId TABLE = TableId.fromLong(1);

    @Test
    public void testMergeKeyReads()
    {
        TxnRead read = keyReads(1, 2, 3, 4);

        assertMerged(read, keyReads(1), keyReads(2, 3, 4));
        assertMerged(read, keyReads(1, 4), keyReads(2, 3));
        assertMerged(read, keyReads(1, 2, 3), keyReads(2, 3, 4));
        assertMerged(read, read, keyReads(3));
    }

    @Test
    public void testMergeReadsOfOneKey()
    {
        TxnNamedRead first = keyRead(1, 1), second = keyRead(2, 1), other = keyRead(3, 2);
        assertMerged(read(first, second, other), read(first, other), read(second));
    }

    @Test
    public void testMergeRangeReads()
    {
        assertMerged(rangeReads(0, 30), rangeReads(0, 10), rangeReads(10, 30));
        assertMerged(rangeReads(0, 30), rangeReads(0, 20), rangeReads(10, 30));
        assertMerged(rangeReads(0, 30), rangeReads(0, 30), rangeReads(10, 20));
        assertMerged(rangeReads(0, 40), rangeReads(0, 10, 20, 30), rangeReads(10, 20, 30, 40));
        assertMerged(rangeReads(0, 10, 20, 30), rangeReads(0, 10), rangeReads(20, 30));
        assertMerged(rangeReads(0, 10, 20, 30, 40, 50), rangeReads(0, 10), rangeReads(20, 30, 40, 50));
    }

    @Test
    public void testMergeWithEmptyRead()
    {
        assertMerged(keyReads(1, 2), keyReads(1, 2), TxnRead.empty(Domain.Key));
        assertMerged(rangeReads(0, 10), rangeReads(0, 10), TxnRead.empty(Domain.Range));
    }

    @Test
    public void testSliceRangeRead()
    {
        TxnRead read = rangeReads(0, 100);

        assertRead(rangeReads(10, 20, 30, 40, 90, 100), (TxnRead) read.slice(ranges(10, 20, 30, 40, 90, 110)));
        assertRead(rangeReads(10, 30), (TxnRead) read.slice(ranges(10, 20, 20, 30)));
        assertRead(rangeReads(10, 20, 60, 70), (TxnRead) rangeReads(0, 50, 60, 100).slice(ranges(10, 20, 55, 70)));
    }

    @Test
    public void testForEachWithRange()
    {
        TxnRead read = rangeReads(0, 10, 20, 30, 40, 50);

        for (TxnNamedRead expected : read)
        {
            assertEquals(List.of(expected), readsWithRange(read, (TokenRange) expected.key()));
            TokenRange range = (TokenRange) expected.key();
            long start = ((LongToken) range.start().token()).getLongValue();
            assertEquals(List.of(expected), readsWithRange(read, range(start + 2, start + 5)));
        }
        assertEquals(List.of(), readsWithRange(read, range(10, 20)));
        assertEquals(List.of(), readsWithRange(read, range(50, 60)));
        assertEquals(Arrays.asList(read.get(1), read.get(2)), readsWithRange(read, range(25, 45)));
    }

    private static void assertMerged(TxnRead expected, TxnRead left, TxnRead right)
    {
        assertRead(expected, (TxnRead) left.merge(right));
        assertRead(expected, (TxnRead) right.merge(left));
    }

    private static void assertRead(TxnRead expected, TxnRead actual)
    {
        assertEquals(expected, actual);
        assertEquals(expected.keys(), actual.keys());
        assertEquals(expected.cassandraConsistencyLevel(), actual.cassandraConsistencyLevel());
    }

    private static List<TxnNamedRead> readsWithRange(TxnRead read, TokenRange range)
    {
        List<TxnNamedRead> reads = new ArrayList<>();
        read.forEachWithKey(range, reads::add);
        return reads;
    }

    private static TxnRead read(TxnNamedRead... reads)
    {
        return TxnRead.createTxnRead(TableMetadatas.none(), Arrays.asList(reads), ConsistencyLevel.QUORUM, reads[0].key().domain());
    }

    private static TxnRead keyReads(int... keys)
    {
        return read(Arrays.stream(keys).mapToObj(key -> keyRead(key, key)).toArray(TxnNamedRead[]::new));
    }

    private static TxnNamedRead keyRead(int name, int key)
    {
        PartitionKey partitionKey = new PartitionKey(TABLE, new BufferDecoratedKey(new LongToken(key), ByteBufferUtil.bytes(key)));
        return new TxnNamedRead(name, partitionKey, ByteBufferUtil.bytes(name));
    }

    /**
     * @param bounds the start and the end of each range
     */
    private static TxnRead rangeReads(long... bounds)
    {
        List<TxnNamedRead> reads = new ArrayList<>();
        for (Range range : ranges(bounds))
            reads.add(new TxnNamedRead(0, range, ByteBufferUtil.bytes(0)));
        return read(reads.toArray(TxnNamedRead[]::new));
    }

    private static Ranges ranges(long... bounds)
    {
        Range[] ranges = new Range[bounds.length / 2];
        for (int i = 0; i < ranges.length; i++)
            ranges[i] = range(bounds[2 * i], bounds[2 * i + 1]);
        return Ranges.ofSortedAndDeoverlapped(ranges);
    }

    private static TokenRange range(long start, long end)
    {
        return TokenRange.create(TABLE, new LongToken(start), new LongToken(end));
    }
}
