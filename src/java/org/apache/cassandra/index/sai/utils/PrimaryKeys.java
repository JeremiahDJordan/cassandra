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
package org.apache.cassandra.index.sai.utils;

import java.util.Comparator;
import java.util.Iterator;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentSkipListMap;

import com.google.common.collect.Iterators;

import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * A sorted set of {@link PrimaryKey}s.
 *
 * The primary keys are sorted first by token, then by partition key value, and then by clustering.
 */
public class PrimaryKeys implements Iterable<MemoryIndex.PkWithFrequency>
{
    /**
     * Comparator for the internal map. It extends the natural {@link PrimaryKey} order with one extra rule:
     * when a STATIC key and a WIDE key (one with real clustering values) compare as equal via
     * {@code compareTo} — because {@code hasClustering()} is {@code false} for both — the STATIC key
     * sorts before the WIDE key. This prevents the two from being treated as duplicates in the map
     * while leaving the natural ordering used by iterators and {@code skipTo} completely unchanged.
     * <p>
     * Static row keys sort before all wide-row keys in the same partition.
     */
    static final Comparator<PrimaryKey> KEY_COMPARATOR = (a, b) -> {
        int cmp = a.compareTo(b);
        if (cmp != 0)
            return cmp;
        // Break the STATIC-vs-WIDE tie: STATIC < WIDE, STATIC == no-clustering, WIDE == WIDE.
        if (a.isStaticRow() && b.hasClustering())
            return -1;
        if (b.isStaticRow() && a.hasClustering())
            return 1;
        return 0;
    };

    // Matches the JVM's default Integer cache upper bound; under non-default -XX:AutoBoxCacheMax
    // values any over-estimate is at most one boxed Integer (16 B) per high-frequency entry.
    private static final int INTEGER_CACHE_HIGH = 127;
    private static final long BOXED_INTEGER_SIZE = ObjectSizes.measure(Integer.valueOf(INTEGER_CACHE_HIGH + 1));

    // Measured once on a populated-then-emptied ConcurrentSkipListMap with a null comparator so
    // lazily allocated head Index, sentinel Node, and LongAdder are counted without pulling in the
    // shared KEY_COMPARATOR.
    private static final long EMPTY_SIZE;
    private static final long MAP_ENTRY_OVERHEAD;

    static
    {
        long minPopulatedEmptyMap = Long.MAX_VALUE;
        long minSingleEntryMap = Long.MAX_VALUE;
        Integer probe = Integer.valueOf(1);
        long probeSize = ObjectSizes.measure(probe);
        // Take the minimum across trials to exclude random extra head index levels that
        // ConcurrentSkipListMap#tryReduceLevel does not collapse below height 3.
        for (int i = 0; i < 32; i++)
        {
            ConcurrentSkipListMap<Integer, Integer> map = new ConcurrentSkipListMap<>();
            map.put(probe, probe);
            minSingleEntryMap = Math.min(minSingleEntryMap, ObjectSizes.measureDeep(map));
            map.remove(probe);
            minPopulatedEmptyMap = Math.min(minPopulatedEmptyMap, ObjectSizes.measureDeep(map));
        }
        EMPTY_SIZE = ObjectSizes.measure(new PrimaryKeys()) + minPopulatedEmptyMap;
        // Node (key, val, next) and Index (node, down, right) each hold three references and share
        // the same shallow size. OpenJDK ConcurrentSkipListMap adds index levels with probabilities
        // 1/4, 1/8, ... for an expected 0.5 Index nodes per entry.
        long nodeSize = minSingleEntryMap - minPopulatedEmptyMap - probeSize;
        MAP_ENTRY_OVERHEAD = nodeSize + (nodeSize / 2);
    }

    private final ConcurrentSkipListMap<PrimaryKey, Integer> keys = new ConcurrentSkipListMap<>(KEY_COMPARATOR);

    private static long boxedFrequencySize(int frequency)
    {
        return frequency > INTEGER_CACHE_HIGH ? BOXED_INTEGER_SIZE : 0;
    }

    /**
     * Adds the specified {@link PrimaryKey} incrementing its frequency.
     *
     * @param key a primary key
     * @return the net bytes allocated for the key entry and any uncached boxed frequency
     */
    public long addAndIncrementFrequency(PrimaryKey key)
    {
        int frequency = keys.compute(key, (k, v) -> v == null ? 1 : v + 1);
        if (frequency == 1)
            return MAP_ENTRY_OVERHEAD;
        if (frequency == INTEGER_CACHE_HIGH + 1)
            return BOXED_INTEGER_SIZE;
        return 0;
    }

    /**
     * Adds the specified {@link PrimaryKey} resetting its frequency to 1.
     *
     * @param key a primary key
     * @return the net bytes allocated or released for the key entry and any uncached boxed frequency
     */
    public long addAndResetFrequency(PrimaryKey key)
    {
        Integer prev = keys.put(key, 1);
        if (prev == null)
            return MAP_ENTRY_OVERHEAD;
        return -boxedFrequencySize(prev.intValue());
    }

    /**
     * Removes the specified {@link PrimaryKey}.
     *
     * @param key the key to remove
     * @return the negative bytes released if the key was present, or 0 otherwise
     */
    public long remove(PrimaryKey key)
    {
        Integer prev = keys.remove(key);
        if (prev == null)
            return 0;
        return -MAP_ENTRY_OVERHEAD - boxedFrequencySize(prev.intValue());
    }

    public SortedSet<PrimaryKey> keys()
    {
        return keys.keySet();
    }

    public int size()
    {
        return keys.size();
    }

    public boolean isEmpty()
    {
        return keys.isEmpty();
    }

    public static long unsharedHeapSize()
    {
        return EMPTY_SIZE;
    }

    @Override
    public Iterator<MemoryIndex.PkWithFrequency> iterator()
    {
        return Iterators.transform(keys.entrySet().iterator(),
                                   entry -> new MemoryIndex.PkWithFrequency(entry.getKey(), entry.getValue()));
    }
}
