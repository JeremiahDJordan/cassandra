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
package org.apache.cassandra.index.sai.memory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class FilteringKeyRangeIteratorTest
{
    private static final PrimaryKey.Factory FACTORY = new V2RowAwarePrimaryKeyFactory(new ClusteringComparator());

    // in token order
    private static final List<DecoratedKey> keys = new ArrayList<>();

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        for (int i = 0; i < 100; i++)
            keys.add(Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(i)));
        keys.sort(Comparator.naturalOrder());
    }

    @Test
    public void testReadsOnlyTheRange()
    {
        PartitionPosition minimum = Murmur3Partitioner.instance.getMinimumToken().minKeyBound();

        // the keys of the range, and the first one behind it
        assertKeys(new Bounds<>(keys.get(40), keys.get(49)), 40, 50, 11);
        assertKeys(new Bounds<>(keys.get(40), keys.get(40)), 40, 41, 2);
        assertKeys(new Range<>(endOf(39), endOf(49)), 40, 50, 12);
        assertKeys(new Range<>(minimum, endOf(4)), 0, 5, 6);
        assertKeys(new Range<>(endOf(94), minimum), 95, 100, 6);
        assertKeys(new Range<>(minimum, minimum), 0, 100, 100);

        // no key is in the range
        assertKeys(new Range<>(endOf(50), keys.get(51).getToken().minKeyBound()), 0, 0, 2);
        assertKeys(new Range<>(endOf(99), minimum), 0, 0, 1);
    }

    @Test
    public void testWrappingRange()
    {
        Source source = new Source();
        KeyRangeIterator iterator = new FilteringKeyRangeIterator(source, new Range<>(endOf(89), endOf(9)), FACTORY);
        List<DecoratedKey> expected = new ArrayList<>(keys.subList(0, 10));
        expected.addAll(keys.subList(90, 100));
        assertEquals(expected, read(iterator));
    }

    @Test
    public void testSkipBeforeTheFirstKey()
    {
        for (int key : new int[]{ 10, 40, 45 })
        {
            KeyRangeIterator iterator = new FilteringKeyRangeIterator(new Source(), new Bounds<>(keys.get(40), keys.get(49)), FACTORY);
            iterator.skipTo(FACTORY.createPartitionKeyOnly(keys.get(key)));
            assertEquals(keys.subList(Math.max(key, 40), 50), read(iterator));
        }
    }

    private static PartitionPosition endOf(int key)
    {
        return keys.get(key).getToken().maxKeyBound();
    }

    private static void assertKeys(AbstractBounds<PartitionPosition> range, int from, int to, int maxReads)
    {
        Source source = new Source();
        assertEquals(range.toString(), keys.subList(from, to), read(new FilteringKeyRangeIterator(source, range, FACTORY)));
        assertTrue(range + " read " + source.reads, source.reads <= maxReads);
    }

    private static List<DecoratedKey> read(KeyRangeIterator iterator)
    {
        List<DecoratedKey> read = new ArrayList<>();
        while (iterator.hasNext())
            read.add(iterator.next().partitionKey());
        return read;
    }

    private static class Source extends KeyRangeIterator
    {
        private int next;
        private int reads;
        private PrimaryKey lastSkip;

        Source()
        {
            super(FACTORY.createPartitionKeyOnly(keys.get(0)), FACTORY.createPartitionKeyOnly(keys.get(keys.size() - 1)), keys.size());
        }

        @Override
        protected PrimaryKey computeNext()
        {
            if (next == keys.size())
                return endOfData();
            reads++;
            return FACTORY.createPartitionKeyOnly(keys.get(next++));
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            // as the sets of a memtable index, which can't go back
            assertTrue(lastSkip == null || lastSkip.compareTo(nextKey) <= 0);
            lastSkip = nextKey;
            while (next < keys.size() && FACTORY.createPartitionKeyOnly(keys.get(next)).compareTo(nextKey) < 0)
                next++;
        }

        @Override
        public void close()
        {
        }
    }
}
