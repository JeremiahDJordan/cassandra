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
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.utils.ObjectSizes;
import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class PrimaryKeysTest
{
    private static final MemoryMeter METER = MemoryMeter.builder()
                                                        .withGuessing(Guess.INSTRUMENTATION_AND_SPECIFICATION,
                                                                      Guess.UNSAFE)
                                                        .build();
    private static final PrimaryKey.Factory KEY_FACTORY = new V2RowAwarePrimaryKeyFactory(new ClusteringComparator());

    @BeforeClass
    public static void setup()
    {
        SchemaLoader.prepareServer();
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

        // Measure all sets together so shared singletons (KEY_COMPARATOR, sharedKey, Integer.valueOf(1))
        // are counted once across the entire array.
        long measured = METER.measureDeep(sets)
                        - ObjectSizes.sizeOfArray(sets)
                        - METER.measureDeep(sharedKey)
                        - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR)
                        - ObjectSizes.measure(Integer.valueOf(1));

        assertWithinTolerance("single-key PrimaryKeys sets", reported, measured, 0.15);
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
        long entryBytesAdded = 0;
        for (int i = 0; i < keyCount; i++)
        {
            PrimaryKey pk = makeKey(i);
            keys.add(pk);
            for (int f = 0; f < highFrequency; f++)
            {
                long delta = pks.addAndIncrementFrequency(pk);
                reported += delta;
                entryBytesAdded += delta;
            }
        }

        long keysDeepSize = METER.measureDeep(keys.toArray(new PrimaryKey[0])) - ObjectSizes.sizeOfReferenceArray(keyCount);
        long measuredHighFreq = METER.measureDeep(pks)
                                - keysDeepSize
                                - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR);

        assertWithinTolerance("high-frequency PrimaryKeys set", reported, measuredHighFreq, 0.15);

        // Resetting frequencies releases the uncached Integer allocations and keeps reported heap aligned with measured
        long resetDelta = 0;
        for (PrimaryKey pk : keys)
            resetDelta += pks.addAndResetFrequency(pk);
        assertTrue("Resetting frequencies above 127 must release boxed Integer bytes", resetDelta < 0);
        reported += resetDelta;
        entryBytesAdded += resetDelta;

        long measuredAfterReset = METER.measureDeep(pks)
                                  - keysDeepSize
                                  - METER.measureDeep(PrimaryKeys.KEY_COMPARATOR)
                                  - ObjectSizes.measure(Integer.valueOf(1));
        assertWithinTolerance("PrimaryKeys set after frequency reset", reported, measuredAfterReset, 0.15);

        // Removing all keys returns the exact cumulative entry bytes added
        for (PrimaryKey pk : keys)
            entryBytesAdded += pks.remove(pk);
        assertEquals(0L, entryBytesAdded);
    }

    @Test
    public void testAddResetRemoveAccountingIsSymmetric()
    {
        PrimaryKeys pks = new PrimaryKeys();
        PrimaryKey k1 = makeKey(1);
        PrimaryKey k2 = makeKey(2);

        assertEquals(0L, pks.remove(k1));

        // First insert charges entry overhead; cached increments (2..127) charge 0
        long entryBytes = pks.addAndIncrementFrequency(k1);
        assertTrue(entryBytes > 0);
        for (int i = 1; i < 127; i++)
            assertEquals(0L, pks.addAndIncrementFrequency(k1));

        // Crossing above the Integer cache adds a boxed Integer once
        long boxedBytes = pks.addAndIncrementFrequency(k1);
        assertTrue(boxedBytes > 0);
        for (int i = 0; i < 50; i++)
            assertEquals(0L, pks.addAndIncrementFrequency(k1));

        // Resetting frequency to 1 releases the exact boxed Integer bytes added
        long resetDelta = pks.addAndResetFrequency(k1);
        assertEquals(-boxedBytes, resetDelta);
        assertEquals(0L, pks.addAndResetFrequency(k1));

        // Add k2 via addAndResetFrequency, push past cache, then remove both and confirm exact symmetry
        long totalDelta = entryBytes + boxedBytes + resetDelta;
        totalDelta += pks.addAndResetFrequency(k2);
        for (int i = 0; i < 200; i++)
            totalDelta += pks.addAndIncrementFrequency(k2);
        totalDelta += pks.remove(k1);
        totalDelta += pks.remove(k2);
        assertEquals(0L, totalDelta);
        assertEquals(0L, pks.remove(k2));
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
