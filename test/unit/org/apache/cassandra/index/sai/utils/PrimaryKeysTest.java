/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.utils;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.SortedSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.utils.ObjectSizes;
import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class PrimaryKeysTest
{
    private static final MemoryMeter METER = MemoryMeter.builder()
                                                        .withGuessing(Guess.INSTRUMENTATION_AND_SPECIFICATION,
                                                                      Guess.UNSAFE)
                                                        .build();
    private static final PrimaryKey.Factory KEY_FACTORY = new V2RowAwarePrimaryKeyFactory(new ClusteringComparator());
    private static final PrimaryKey.Factory CLUSTERED_KEY_FACTORY =
        new V2RowAwarePrimaryKeyFactory(new ClusteringComparator(Int32Type.instance));

    @BeforeClass
    public static void setup()
    {
        SchemaLoader.prepareServer();
    }

    @Test
    public void testEmptySetsReportedHeapMatchesMeasured()
    {
        int count = 5_000;
        PrimaryKeys[] sets = new PrimaryKeys[count];
        long reported = 0;
        for (int i = 0; i < count; i++)
        {
            sets[i] = new PrimaryKeys();
            reported += PrimaryKeys.unsharedHeapSize();
        }

        long measured = METER.measureDeep(sets) - ObjectSizes.sizeOfArray(sets);
        assertEquals(measured, reported);
    }

    @Test
    public void testSingleKeySetsReportedHeapMatchesMeasured()
    {
        int count = 5_000;
        PrimaryKeys[] sets = new PrimaryKeys[count];
        PrimaryKey sharedKey = makeKey(1);

        long reported = 0;
        for (int i = 0; i < count; i++)
        {
            PrimaryKeys pks = new PrimaryKeys();
            reported += PrimaryKeys.unsharedHeapSize();
            reported += pks.addAndIncrementFrequency(sharedKey);
            sets[i] = pks;
        }

        // Single-key frequency-1 sets store the PrimaryKey directly without allocating a map.
        long measured = METER.measureDeep(sets)
                        - ObjectSizes.sizeOfArray(sets)
                        - METER.measureDeep(sharedKey);

        assertEquals(measured, reported);
        assertEquals(1, sets[0].size());
        assertFalse(sets[0].isEmpty());
        assertSame(sharedKey, sets[0].keys().first());
        assertSame(sharedKey, sets[0].keys().last());
        MemoryIndex.PkWithFrequency pkf = sets[0].iterator().next();
        assertSame(sharedKey, pkf.pk);
        assertEquals(1, pkf.frequency);
    }

    @Test
    public void testSingleEntryHighFrequencyReportedHeapMatchesMeasured()
    {
        int count = 5_000;
        PrimaryKeys[] sets = new PrimaryKeys[count];
        PrimaryKey sharedKey = makeKey(1);

        long reported = 0;
        for (int i = 0; i < count; i++)
        {
            PrimaryKeys pks = new PrimaryKeys();
            reported += PrimaryKeys.unsharedHeapSize();
            for (int f = 0; f < 250; f++)
                reported += pks.addAndIncrementFrequency(sharedKey);
            sets[i] = pks;
        }

        // Single-key frequency > 1 stores a primitive int in SingleEntry without boxing an Integer.
        long measured = METER.measureDeep(sets)
                        - ObjectSizes.sizeOfArray(sets)
                        - METER.measureDeep(sharedKey);

        assertEquals(measured, reported);
        MemoryIndex.PkWithFrequency pkf = sets[0].iterator().next();
        assertSame(sharedKey, pkf.pk);
        assertEquals(250, pkf.frequency);

        // Resetting back to frequency 1 releases SingleEntry and returns to the PrimaryKey state.
        for (PrimaryKeys pks : sets)
            reported += pks.addAndResetFrequency(sharedKey);
        long measuredAfterReset = METER.measureDeep(sets)
                                  - ObjectSizes.sizeOfArray(sets)
                                  - METER.measureDeep(sharedKey);
        assertEquals(measuredAfterReset, reported);
        assertEquals(1, sets[0].iterator().next().frequency);

        // Removing the key from SingleEntry releases SingleEntry and returns to empty state.
        for (PrimaryKeys pks : sets)
        {
            reported += pks.addAndIncrementFrequency(sharedKey);
            reported += pks.remove(sharedKey);
            assertTrue(pks.isEmpty());
            assertEquals(0, pks.size());
        }
        long measuredAfterRemove = METER.measureDeep(sets) - ObjectSizes.sizeOfArray(sets);
        assertEquals(measuredAfterRemove, reported);
    }

    @Test
    public void testMultiKeySetReportedHeapMatchesMeasured()
    {
        int keyCount = 10_000;
        PrimaryKeys pks = new PrimaryKeys();
        List<PrimaryKey> keys = new ArrayList<>(keyCount);

        long reported = PrimaryKeys.unsharedHeapSize();
        for (int i = 0; i < keyCount; i++)
        {
            PrimaryKey pk = makeKey(i);
            keys.add(pk);
            reported += pks.addAndIncrementFrequency(pk);
        }

        long keysDeepSize = METER.measureDeep(keys.toArray(new PrimaryKey[0])) - ObjectSizes.sizeOfReferenceArray(keyCount);
        long measured = METER.measureDeep(pks)
                        - keysDeepSize
                        - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR)
                        - ObjectSizes.measure(Integer.valueOf(1));

        assertWithinTolerance("multi-key PrimaryKeys set", reported, measured, 0.15);
    }

    @Test
    public void testHighFrequencyBoxedIntegerAccounting()
    {
        int keyCount = 1_000;
        int highFrequency = 200;
        while (Integer.valueOf(highFrequency) == Integer.valueOf(highFrequency))
            highFrequency *= 2;
        PrimaryKeys pks = new PrimaryKeys();
        List<PrimaryKey> keys = new ArrayList<>(keyCount);

        long reported = PrimaryKeys.unsharedHeapSize();
        for (int i = 0; i < keyCount; i++)
        {
            PrimaryKey pk = makeKey(i);
            keys.add(pk);
            for (int f = 0; f < highFrequency; f++)
                reported += pks.addAndIncrementFrequency(pk);
        }

        long keysDeepSize = METER.measureDeep(keys.toArray(new PrimaryKey[0])) - ObjectSizes.sizeOfReferenceArray(keyCount);
        long measuredHighFreq = METER.measureDeep(pks)
                                - keysDeepSize
                                - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR);

        assertWithinTolerance("high-frequency PrimaryKeys set", reported, measuredHighFreq, 0.15);

        // Resetting frequencies releases the uncached Integer allocations and keeps reported heap aligned with measured.
        long resetDelta = 0;
        for (PrimaryKey pk : keys)
            resetDelta += pks.addAndResetFrequency(pk);
        assertTrue("Resetting frequencies above 127 must release boxed Integer bytes", resetDelta < 0);
        reported += resetDelta;

        long measuredAfterReset = METER.measureDeep(pks)
                                  - keysDeepSize
                                  - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR)
                                  - ObjectSizes.measure(Integer.valueOf(1));
        assertWithinTolerance("PrimaryKeys set after frequency reset", reported, measuredAfterReset, 0.15);

        // Removing all keys leaves the empty PrimaryKeys plus the retained empty ConcurrentSkipListMap.
        for (PrimaryKey pk : keys)
            reported += pks.remove(pk);
        assertTrue(pks.isEmpty());
        assertEquals(0, pks.size());
        assertTrue(reported > PrimaryKeys.unsharedHeapSize());

        // Measure a batch of promoted-and-emptied sets to average out per-map skip list head height variance.
        int emptiedCount = 500;
        PrimaryKeys[] emptied = new PrimaryKeys[emptiedCount];
        PrimaryKey k1 = keys.get(0);
        PrimaryKey k2 = keys.get(1);
        long batchReported = 0;
        for (int i = 0; i < emptiedCount; i++)
        {
            PrimaryKeys set = new PrimaryKeys();
            batchReported += PrimaryKeys.unsharedHeapSize();
            batchReported += set.addAndIncrementFrequency(k1);
            batchReported += set.addAndIncrementFrequency(k2);
            batchReported += set.remove(k1);
            batchReported += set.remove(k2);
            emptied[i] = set;
        }
        long batchMeasured = METER.measureDeep(emptied)
                             - ObjectSizes.sizeOfArray(emptied)
                             - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR);
        assertWithinTolerance("emptied promoted PrimaryKeys batch", batchReported, batchMeasured, 0.15);
    }

    @Test
    public void testSingleEntryHighFrequencyPromotionToMapMatchesMeasured()
    {
        int count = 1_000;
        PrimaryKeys[] sets = new PrimaryKeys[count];
        PrimaryKey k1 = makeKey(1);
        PrimaryKey k2 = makeKey(2);

        PrimaryKeys ordinary = new PrimaryKeys();
        long ordinaryEmptiedPerSet = PrimaryKeys.unsharedHeapSize();
        ordinaryEmptiedPerSet += ordinary.addAndIncrementFrequency(k1);
        ordinaryEmptiedPerSet += ordinary.addAndIncrementFrequency(k2);
        ordinaryEmptiedPerSet += ordinary.remove(k1);
        ordinaryEmptiedPerSet += ordinary.remove(k2);

        long reportedBeforePromotion = 0;
        long reported = 0;
        for (int i = 0; i < count; i++)
        {
            PrimaryKeys pks = new PrimaryKeys();
            long perSet = PrimaryKeys.unsharedHeapSize();
            for (int f = 0; f < 250; f++)
                perSet += pks.addAndIncrementFrequency(k1);
            reportedBeforePromotion += perSet;
            // Promote directly from SingleEntry(k1, 250) to ConcurrentSkipListMap.
            perSet += pks.addAndIncrementFrequency(k2);
            reported += perSet;
            sets[i] = pks;
        }
        assertTrue("SingleEntry(freq=250) must stay smaller than an empty ConcurrentSkipListMap",
                   reportedBeforePromotion < ordinaryEmptiedPerSet * count);

        long measured = METER.measureDeep(sets)
                        - ObjectSizes.sizeOfArray(sets)
                        - METER.measureDeep(k1)
                        - METER.measureDeep(k2)
                        - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR)
                        - ObjectSizes.measure(Integer.valueOf(1));
        assertWithinTolerance("promoted SingleEntry(freq=250) sets", reported, measured, 0.15);

        // Removing both keys must release both entries and the boxed Integer(250), matching an ordinary emptied map.
        for (PrimaryKeys pks : sets)
        {
            reported += pks.remove(k1);
            reported += pks.remove(k2);
        }
        assertEquals("Emptied high-frequency promoted sets must match ordinary promoted emptied heap",
                     ordinaryEmptiedPerSet * count, reported);
        long measuredEmptied = METER.measureDeep(sets)
                               - ObjectSizes.sizeOfArray(sets)
                               - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR);
        assertWithinTolerance("emptied promoted sets", reported, measuredEmptied, 0.15);
    }

    @Test
    public void testAddResetRemoveAccountingIsSymmetric()
    {
        PrimaryKeys pks = new PrimaryKeys();
        PrimaryKey k1 = makeKey(1);
        PrimaryKey k2 = makeKey(2);
        PrimaryKey k3 = makeKey(3);

        assertEquals(0L, pks.remove(k1));

        // Single-key cycle: null -> PrimaryKey -> SingleEntry -> PrimaryKey -> null
        assertEquals(0L, pks.addAndIncrementFrequency(k1));
        long singleEntryBytes = pks.addAndIncrementFrequency(k1);
        assertTrue(singleEntryBytes > 0);
        for (int i = 0; i < 200; i++)
            assertEquals(0L, pks.addAndIncrementFrequency(k1));

        assertEquals(-singleEntryBytes, pks.addAndResetFrequency(k1));
        assertEquals(0L, pks.addAndResetFrequency(k1));
        assertEquals(0L, pks.remove(k2)); // non-matching key
        assertEquals(0L, pks.remove(k1));
        assertTrue(pks.isEmpty());

        // Single-key removal directly from SingleEntry: null -> PrimaryKey -> SingleEntry -> null
        assertEquals(0L, pks.addAndResetFrequency(k1));
        assertEquals(singleEntryBytes, pks.addAndIncrementFrequency(k1));
        assertEquals(0L, pks.remove(k2)); // non-matching key
        assertEquals(-singleEntryBytes, pks.remove(k1));
        assertTrue(pks.isEmpty());

        // Promote to map and verify exact entry/boxed symmetry after removing all keys.
        assertEquals(0L, pks.addAndIncrementFrequency(k1));
        long promotionBytes = pks.addAndIncrementFrequency(k2);
        assertTrue(promotionBytes > 0);

        long postPromotionDelta = 0;
        for (int i = 1; i < 127; i++)
            assertEquals(0L, pks.addAndIncrementFrequency(k1));
        long boxedBytes = pks.addAndIncrementFrequency(k1);
        assertTrue(boxedBytes > 0);
        postPromotionDelta += boxedBytes;
        for (int i = 0; i < 50; i++)
            assertEquals(0L, pks.addAndIncrementFrequency(k1));

        long resetDelta = pks.addAndResetFrequency(k1);
        assertEquals(-boxedBytes, resetDelta);
        postPromotionDelta += resetDelta;
        assertEquals(0L, pks.addAndResetFrequency(k1));

        long k3EntryBytes = pks.addAndResetFrequency(k3);
        assertTrue(k3EntryBytes > 0);
        postPromotionDelta += k3EntryBytes;
        for (int i = 0; i < 200; i++)
            postPromotionDelta += pks.addAndIncrementFrequency(k3);

        // Removing k3 returns k3's entry overhead + boxed integer, restoring postPromotionDelta to 0.
        postPromotionDelta += pks.remove(k3);
        assertEquals(0L, postPromotionDelta);
        assertEquals(0L, pks.remove(k3));

        // Removing k1 and k2 releases 2 * entryOverhead, leaving exactly MAP_BASE_SIZE above EMPTY_SIZE.
        long removedK1 = pks.remove(k1);
        long removedK2 = pks.remove(k2);
        assertEquals(-k3EntryBytes, removedK1);
        assertEquals(-k3EntryBytes, removedK2);
        assertTrue(promotionBytes + removedK1 + removedK2 > 0);
        assertTrue(pks.isEmpty());
    }

    @Test
    public void testStaticAndWideKeysPromoteToMap()
    {
        DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(42));
        PrimaryKey staticKey = CLUSTERED_KEY_FACTORY.create(dk, Clustering.STATIC_CLUSTERING);
        PrimaryKey wideKey = CLUSTERED_KEY_FACTORY.create(dk, BufferClustering.make(Int32Type.instance.decompose(7)));

        // Natural compareTo treats them as equal, while KEY_COMPARATOR orders STATIC < WIDE.
        assertEquals(0, staticKey.compareTo(wideKey));
        assertTrue(PrimaryKeys.KEY_COMPARATOR.compare(staticKey, wideKey) < 0);

        // Starting from PrimaryKey(staticKey): removing wideKey must not match, adding wideKey must promote.
        PrimaryKeys pks1 = new PrimaryKeys();
        pks1.addAndIncrementFrequency(staticKey);
        SortedSet<PrimaryKey> snapshotBeforePromote = pks1.keys();
        assertFalse(snapshotBeforePromote.contains(wideKey));
        assertTrue(snapshotBeforePromote.contains(staticKey));
        assertEquals(0L, pks1.remove(wideKey));
        assertEquals(1, pks1.size());

        long promoted = pks1.addAndIncrementFrequency(wideKey);
        assertTrue(promoted > 0);
        assertEquals(2, pks1.size());
        List<PrimaryKey> ordered1 = new ArrayList<>(pks1.keys());
        assertEquals(List.of(staticKey, wideKey), ordered1);
        assertTrue(ordered1.get(0).isStaticRow());
        assertTrue(ordered1.get(1).hasClustering());
        // The single-key SortedSet view taken before promotion stays an immutable snapshot of staticKey.
        assertEquals(1, snapshotBeforePromote.size());
        assertSame(staticKey, snapshotBeforePromote.first());
        assertFalse(snapshotBeforePromote.contains(wideKey));

        // Starting from SingleEntry(wideKey, 3): removing staticKey must not match, adding staticKey must promote.
        PrimaryKeys pks2 = new PrimaryKeys();
        pks2.addAndIncrementFrequency(wideKey);
        pks2.addAndIncrementFrequency(wideKey);
        pks2.addAndIncrementFrequency(wideKey);
        assertFalse(pks2.keys().contains(staticKey));
        assertEquals(0L, pks2.remove(staticKey));
        assertEquals(1, pks2.size());

        pks2.addAndResetFrequency(staticKey);
        assertEquals(2, pks2.size());
        Iterator<MemoryIndex.PkWithFrequency> it = pks2.iterator();
        MemoryIndex.PkWithFrequency first = it.next();
        MemoryIndex.PkWithFrequency second = it.next();
        assertFalse(it.hasNext());
        assertSame(staticKey, first.pk);
        assertTrue(first.pk.isStaticRow());
        assertEquals(1, first.frequency);
        assertSame(wideKey, second.pk);
        assertTrue(second.pk.hasClustering());
        assertEquals(3, second.frequency);
    }

    @Test
    public void testSingletonSortedSetViews()
    {
        List<PrimaryKey> keys = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            keys.add(makeKey(i));
        keys.sort(PrimaryKeys.KEY_COMPARATOR);
        PrimaryKey k0 = keys.get(0);
        PrimaryKey k1 = keys.get(1);
        PrimaryKey k2 = keys.get(2);

        PrimaryKeys pks = new PrimaryKeys();
        assertTrue(pks.keys().isEmpty());
        assertEquals(0, pks.keys().size());
        assertFalse(pks.iterator().hasNext());

        pks.addAndIncrementFrequency(k1);
        SortedSet<PrimaryKey> primaryKeySnapshot = pks.keys();
        assertSingletonViews(primaryKeySnapshot, k0, k1, k2);

        // SingleEntry state produces the same SortedSet view.
        pks.addAndIncrementFrequency(k1);
        SortedSet<PrimaryKey> singleEntrySnapshot = pks.keys();
        assertSingletonViews(singleEntrySnapshot, k0, k1, k2);

        // Removing the key empties PrimaryKeys while previously captured single-key views stay intact.
        pks.remove(k1);
        assertTrue(pks.isEmpty());
        assertEquals(1, primaryKeySnapshot.size());
        assertSame(k1, primaryKeySnapshot.first());
        assertSame(k1, primaryKeySnapshot.last());
        assertEquals(1, singleEntrySnapshot.size());
        assertSame(k1, singleEntrySnapshot.first());
        assertSame(k1, singleEntrySnapshot.iterator().next());
    }

    private static void assertSingletonViews(SortedSet<PrimaryKey> set, PrimaryKey k0, PrimaryKey k1, PrimaryKey k2)
    {
        assertSame(PrimaryKeys.KEY_COMPARATOR, set.comparator());
        assertFalse(set.isEmpty());
        assertEquals(1, set.size());
        assertSame(k1, set.first());
        assertSame(k1, set.last());
        assertTrue(set.contains(k1));
        assertFalse(set.contains(k0));
        assertFalse(set.contains(k2));

        Iterator<PrimaryKey> it = set.iterator();
        assertTrue(it.hasNext());
        assertSame(k1, it.next());
        assertFalse(it.hasNext());

        assertEquals(1, set.tailSet(k0).size());
        assertSame(k1, set.tailSet(k0).first());
        assertEquals(1, set.tailSet(k1).size());
        assertSame(k1, set.tailSet(k1).first());
        assertTrue(set.tailSet(k2).isEmpty());

        // Token-only skip target for the same token must include k1.
        PrimaryKey tokenOnly = KEY_FACTORY.createTokenOnly(k1.token());
        assertEquals(1, set.tailSet(tokenOnly).size());
        assertSame(k1, set.tailSet(tokenOnly).first());
    }

    @Test
    public void testConcurrentReadsDuringStateTransitions() throws Exception
    {
        List<PrimaryKey> keys = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            keys.add(makeKey(i));
        keys.sort(PrimaryKeys.KEY_COMPARATOR);
        PrimaryKey k1 = keys.get(0);
        PrimaryKey k2 = keys.get(1);
        PrimaryKey k3 = keys.get(2);

        AtomicReference<PrimaryKeys> active = new AtomicReference<>(new PrimaryKeys());
        AtomicReference<PrimaryKeys> promotionTarget = new AtomicReference<>();
        PrimaryKeys initialPromo = new PrimaryKeys();
        initialPromo.addAndIncrementFrequency(k1);
        promotionTarget.set(initialPromo);

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        int readerCount = 4;
        CountDownLatch started = new CountDownLatch(readerCount);
        Thread[] readers = new Thread[readerCount];

        for (int r = 0; r < readerCount; r++)
        {
            readers[r] = new Thread(() -> {
                started.countDown();
                try
                {
                    while (!done.get())
                    {
                        PrimaryKeys pks = active.get();
                        int sz = pks.size();
                        assertTrue("size must be non-negative: " + sz, sz >= 0 && sz <= 3);
                        pks.isEmpty();

                        SortedSet<PrimaryKey> keySet = pks.keys();
                        if (!keySet.isEmpty())
                        {
                            try
                            {
                                PrimaryKey f = keySet.first();
                                PrimaryKey l = keySet.last();
                                assertTrue(f == k1 || f == k2 || f == k3);
                                assertTrue(l == k1 || l == k2 || l == k3);
                            }
                            catch (NoSuchElementException ignored)
                            {
                                // Live promoted map view can become empty concurrently.
                            }
                        }
                        for (PrimaryKey pk : keySet)
                            assertTrue(pk == k1 || pk == k2 || pk == k3);
                        for (PrimaryKey pk : keySet.tailSet(k1))
                            assertTrue(pk == k1 || pk == k2 || pk == k3);

                        Iterator<MemoryIndex.PkWithFrequency> it = pks.iterator();
                        while (it.hasNext())
                        {
                            MemoryIndex.PkWithFrequency pkf = it.next();
                            assertTrue(pkf.pk == k1 || pkf.pk == k2 || pkf.pk == k3);
                            assertTrue("frequency must be positive: " + pkf.frequency, pkf.frequency >= 1);
                        }

                        // Existing key k1 must remain visible across SingleEntry and promotion transitions.
                        PrimaryKeys promo = promotionTarget.get();
                        SortedSet<PrimaryKey> promoKeys = promo.keys();
                        assertFalse("k1 must never disappear during promotion", promoKeys.isEmpty());
                        assertSame("k1 must remain first across promotion", k1, promoKeys.first());
                        PrimaryKey promoLast = promoKeys.last();
                        assertTrue(promoLast == k1 || promoLast == k2 || promoLast == k3);
                        assertTrue("k1 must stay present during promotion", promoKeys.contains(k1));
                    }
                }
                catch (Throwable t)
                {
                    failure.compareAndSet(null, t);
                }
            }, "primarykeys-reader-" + r);
            readers[r].start();
        }

        try
        {
            started.await();
            for (int iter = 0; iter < 4_000 && failure.get() == null; iter++)
            {
                PrimaryKeys pks = new PrimaryKeys();
                active.set(pks);

                // Cycle 1: null -> PrimaryKey -> SingleEntry -> PrimaryKey -> null
                pks.addAndIncrementFrequency(k1);
                pks.addAndIncrementFrequency(k1);
                pks.addAndIncrementFrequency(k1);
                pks.addAndResetFrequency(k1);
                pks.remove(k1);

                // Cycle 2: null -> PrimaryKey -> SingleEntry -> null
                pks.addAndResetFrequency(k2);
                pks.addAndIncrementFrequency(k2);
                pks.remove(k2);

                // Cycle 3: promotion from PrimaryKey -> Map and removals
                pks.addAndIncrementFrequency(k1);
                pks.addAndIncrementFrequency(k2);
                pks.addAndIncrementFrequency(k3);
                pks.remove(k2);
                pks.remove(k1);
                pks.remove(k3);

                // Cycle 4: atomic promotion with k1 retained throughout (PrimaryKey -> SingleEntry -> Map)
                PrimaryKeys promo = new PrimaryKeys();
                promo.addAndIncrementFrequency(k1);
                SortedSet<PrimaryKey> prePromotionSnapshot = promo.keys();
                promotionTarget.set(promo);
                promo.addAndIncrementFrequency(k1);
                promo.addAndIncrementFrequency(k2);
                promo.addAndIncrementFrequency(k3);
                assertEquals(1, prePromotionSnapshot.size());
                assertEquals(k1, prePromotionSnapshot.first());
                promo.remove(k2);
                promo.remove(k3);
            }
        }
        finally
        {
            done.set(true);
            for (Thread reader : readers)
                reader.join(5_000);
        }

        for (Thread reader : readers)
            assertFalse("Reader thread did not terminate: " + reader.getName(), reader.isAlive());

        if (failure.get() != null)
            throw new AssertionError("Concurrent reader observed invalid state", failure.get());
    }

    private static PrimaryKey makeKey(int id)
    {
        DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(id));
        return KEY_FACTORY.create(dk, Clustering.EMPTY);
    }

    private static void assertWithinTolerance(String label, long reported, long measured, double maxRelativeError)
    {
        double ratio = (double) reported / measured;
        double error = Math.abs(ratio - 1.0);
        assertTrue(String.format("%s: reported=%d B, measured=%d B (ratio=%.3f, error=%.1f%% > %.1f%%)",
                                 label, reported, measured, ratio, error * 100.0, maxRelativeError * 100.0),
                   error <= maxRelativeError);
    }
}
