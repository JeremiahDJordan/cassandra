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
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeys;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests {@link TrieMemoryIndex.SortedSetKeyRangeIterator#skipTo} on the key sets of an index on a partition key
 * column, which holds both STATIC keys (from static row updates) and WIDE keys (from regular row updates).
 */
public class SortedSetKeyRangeIteratorTest
{
    // CLUSTERING ORDER BY (ck DESC), so the higher clustering value sorts first
    private static final ClusteringComparator COMPARATOR = new ClusteringComparator(ReversedType.getInstance(Int32Type.instance));
    private static final PrimaryKey.Factory FACTORY = new V2RowAwarePrimaryKeyFactory(COMPARATOR);

    // partition keys in token order
    private static DecoratedKey a, b, c;

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        List<DecoratedKey> keys = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            keys.add(Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(i)));
        keys.sort(Comparator.naturalOrder());
        a = keys.get(0);
        b = keys.get(1);
        c = keys.get(2);
    }

    /**
     * The first key of the set is a STATIC key of a lower partition, but the target partition has no STATIC key.
     * Skipping must not land on a WIDE key of the target partition that sorts before the target.
     */
    @Test
    public void testSkipToPartitionWithoutStaticKey()
    {
        PrimaryKey bHigh = wide(b, 2);
        PrimaryKey bLow = wide(b, 1);
        PrimaryKeys set = keys(staticKey(a), bHigh, bLow);

        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(set);
        iterator.skipTo(bLow);
        assertNextIs(iterator, bLow);
        assertFalse(iterator.hasNext());
    }

    /**
     * When the target partition has a STATIC key, skipping to a WIDE key of that partition must land on the STATIC key,
     * which matches the whole partition. This is what an index on a static column relies on.
     */
    @Test
    public void testSkipToPartitionWithStaticKey()
    {
        PrimaryKey bStatic = staticKey(b);
        PrimaryKeys set = keys(staticKey(a), bStatic, wide(b, 2), wide(b, 1), wide(c, 1));

        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(set);
        iterator.skipTo(wide(b, 1));
        assertNextIs(iterator, bStatic);
    }

    /**
     * A skip to a WIDE key, then, without reading a key in between, a skip to the STATIC key of the same partition,
     * which the set orders before the WIDE keys but which compares equal to the first target: the second skip is a
     * no-op.
     */
    @Test
    public void testSkipToWideKeyThenStaticKeyOfSamePartition()
    {
        PrimaryKey bMiddle = wide(b, 2);
        PrimaryKey bLow = wide(b, 1);

        // a regular column index: no STATIC keys
        PrimaryKeys regularKeys = keys(wide(b, 3), bMiddle, bLow, wide(c, 1));
        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(regularKeys, false);
        iterator.skipTo(bMiddle);
        iterator.skipTo(staticKey(b));
        assertNextIs(iterator, bMiddle);
        assertNextIs(iterator, bLow);

        // a partition key column index whose target partition has no STATIC key
        iterator = iterator(keys(staticKey(a), wide(b, 3), bMiddle, bLow, staticKey(c)));
        iterator.skipTo(bMiddle);
        iterator.skipTo(staticKey(b));
        assertNextIs(iterator, bMiddle);
        assertNextIs(iterator, bLow);

        // after returning the STATIC key of the target partition
        PrimaryKey bStatic = staticKey(b);
        iterator = iterator(keys(bStatic, wide(b, 3), bMiddle, bLow));
        assertNextIs(iterator, bStatic);
        iterator.skipTo(bMiddle);
        iterator.skipTo(bStatic);
        assertNextIs(iterator, bMiddle);
    }

    /**
     * After reading into a partition past its STATIC key, a skip within the partition must not go back to the STATIC
     * key.
     */
    @Test
    public void testSkipWithinPartitionDoesNotRewindToStaticKey()
    {
        PrimaryKey bStatic = staticKey(b);
        PrimaryKey bLow = wide(b, 1);
        PrimaryKeys set = keys(wide(a, 1), bStatic, wide(b, 3), wide(b, 2), bLow, wide(c, 1));

        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(set);
        assertNextIs(iterator, wide(a, 1));
        assertNextIs(iterator, bStatic);
        assertNextIs(iterator, wide(b, 3));
        iterator.skipTo(bLow);
        assertNextIs(iterator, bLow);
        assertNextIs(iterator, wide(c, 1));
        assertFalse(iterator.hasNext());
    }

    /**
     * A STATIC key added below a WIDE minimum after the iterator read its bounds is not returned.
     */
    @Test
    public void testStaticKeyAddedBelowMinimum()
    {
        PrimaryKey bLow = wide(b, 1);
        PrimaryKeys set = keys(bLow);

        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(set);
        set.addAndIncrementFrequency(staticKey(b));
        assertNextIs(iterator, bLow);
        assertFalse(iterator.hasNext());
    }

    /**
     * A key added below the minimum after a skip below it is not returned.
     */
    @Test
    public void testKeyAddedBelowMinimumAfterSkip()
    {
        PrimaryKey bLow = wide(b, 1);
        PrimaryKeys set = keys(bLow);

        TrieMemoryIndex.SortedSetKeyRangeIterator iterator = iterator(set);
        iterator.skipTo(FACTORY.createTokenOnly(a.getToken()));
        set.addAndIncrementFrequency(wide(a, 1));
        assertNextIs(iterator, bLow);
        assertFalse(iterator.hasNext());
    }

    private static TrieMemoryIndex.SortedSetKeyRangeIterator iterator(PrimaryKeys set)
    {
        return iterator(set, true);
    }

    private static TrieMemoryIndex.SortedSetKeyRangeIterator iterator(PrimaryKeys set, boolean mayHaveStaticKeys)
    {
        return TrieMemoryIndex.SortedSetKeyRangeIterator.create(set, mayHaveStaticKeys, FACTORY);
    }

    private static void assertNextIs(TrieMemoryIndex.SortedSetKeyRangeIterator iterator, PrimaryKey expected)
    {
        assertTrue(iterator.hasNext());
        PrimaryKey actual = iterator.next();
        assertEquals(expected.partitionKey(), actual.partitionKey());
        assertEquals(expected.clustering(), actual.clustering());
    }

    private static PrimaryKeys keys(PrimaryKey... keys)
    {
        PrimaryKeys set = new PrimaryKeys();
        for (PrimaryKey key : keys)
            set.addAndIncrementFrequency(key);
        return set;
    }

    private static PrimaryKey staticKey(DecoratedKey partitionKey)
    {
        return FACTORY.create(partitionKey, Clustering.STATIC_CLUSTERING);
    }

    private static PrimaryKey wide(DecoratedKey partitionKey, int clustering)
    {
        return FACTORY.create(partitionKey, Clustering.make(Int32Type.instance.decompose(clustering)));
    }
}
