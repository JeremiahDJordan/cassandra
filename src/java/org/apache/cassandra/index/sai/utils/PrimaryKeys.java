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

import java.util.AbstractSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Objects;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentSkipListMap;

import com.google.common.collect.Iterators;

import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * A sorted set of {@link PrimaryKey}s with per-key term frequencies.
 *
 * The primary keys are sorted first by token, then by partition key value, and then by clustering.
 * Mutators require external single-writer synchronization; readers are lock-free and thread-safe.
 */
public class PrimaryKeys implements Iterable<MemoryIndex.PkWithFrequency>
{
    /**
     * Comparator for key equality and ordering. It extends the natural {@link PrimaryKey} order with one extra rule:
     * when a STATIC key and a WIDE key (one with real clustering values) compare as equal via
     * {@code compareTo} — because {@code hasClustering()} is {@code false} for both — the STATIC key
     * sorts before the WIDE key. This prevents the two from being treated as duplicates while leaving
     * the natural ordering used by iterators and {@code skipTo} completely unchanged.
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

    private static final long EMPTY_SIZE = ObjectSizes.measure(new PrimaryKeys());
    private static final long SINGLE_ENTRY_SIZE = ObjectSizes.measure(new SingleEntry(null, 2));

    // Measured once on a populated-then-emptied ConcurrentSkipListMap with a null comparator so
    // lazily allocated head Index, sentinel Node, and LongAdder are counted without pulling in the
    // shared KEY_COMPARATOR.
    private static final long MAP_BASE_SIZE;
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
        MAP_BASE_SIZE = minPopulatedEmptyMap;
        // Node (key, val, next) and Index (node, down, right) each hold three references and share
        // the same shallow size. OpenJDK ConcurrentSkipListMap adds index levels with probabilities
        // 1/4, 1/8, ... for an expected 0.5 Index nodes per entry.
        long nodeSize = minSingleEntryMap - minPopulatedEmptyMap - probeSize;
        MAP_ENTRY_OVERHEAD = nodeSize + (nodeSize / 2);
    }

    // Holds one of four states published by a single volatile write:
    //   null                                       -> empty
    //   PrimaryKey                                 -> single key with frequency 1
    //   SingleEntry                                -> single key with frequency != 1
    //   ConcurrentSkipListMap<PrimaryKey, Integer> -> two or more keys (stays a map once promoted)
    private volatile Object content;

    private static final class SingleEntry
    {
        final PrimaryKey key;
        final int frequency;

        SingleEntry(PrimaryKey key, int frequency)
        {
            this.key = key;
            this.frequency = frequency;
        }
    }

    private static final class SingletonSortedSet extends AbstractSet<PrimaryKey> implements SortedSet<PrimaryKey>
    {
        private final PrimaryKey key;

        SingletonSortedSet(PrimaryKey key)
        {
            this.key = key;
        }

        @Override
        public Comparator<? super PrimaryKey> comparator()
        {
            return KEY_COMPARATOR;
        }

        @Override
        public SortedSet<PrimaryKey> subSet(PrimaryKey fromElement, PrimaryKey toElement)
        {
            Objects.requireNonNull(fromElement);
            Objects.requireNonNull(toElement);
            if (KEY_COMPARATOR.compare(fromElement, toElement) > 0)
                throw new IllegalArgumentException("fromKey > toKey");
            if (KEY_COMPARATOR.compare(key, fromElement) >= 0 && KEY_COMPARATOR.compare(key, toElement) < 0)
                return this;
            return Collections.emptySortedSet();
        }

        @Override
        public SortedSet<PrimaryKey> headSet(PrimaryKey toElement)
        {
            Objects.requireNonNull(toElement);
            return KEY_COMPARATOR.compare(key, toElement) < 0 ? this : Collections.emptySortedSet();
        }

        @Override
        public SortedSet<PrimaryKey> tailSet(PrimaryKey fromElement)
        {
            Objects.requireNonNull(fromElement);
            return KEY_COMPARATOR.compare(key, fromElement) >= 0 ? this : Collections.emptySortedSet();
        }

        @Override
        public PrimaryKey first()
        {
            return key;
        }

        @Override
        public PrimaryKey last()
        {
            return key;
        }

        @Override
        public int size()
        {
            return 1;
        }

        @Override
        public boolean isEmpty()
        {
            return false;
        }

        @Override
        public boolean contains(Object o)
        {
            if (!(o instanceof PrimaryKey))
                return false;
            return KEY_COMPARATOR.compare(key, (PrimaryKey) o) == 0;
        }

        @Override
        public Iterator<PrimaryKey> iterator()
        {
            return Iterators.singletonIterator(key);
        }
    }

    private static long boxedFrequencySize(int frequency)
    {
        return frequency > INTEGER_CACHE_HIGH ? BOXED_INTEGER_SIZE : 0;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentSkipListMap<PrimaryKey, Integer> asMap(Object content)
    {
        return (ConcurrentSkipListMap<PrimaryKey, Integer>) content;
    }

    private long promoteToMap(PrimaryKey existingKey, int existingFrequency, PrimaryKey newKey)
    {
        ConcurrentSkipListMap<PrimaryKey, Integer> map = new ConcurrentSkipListMap<>(KEY_COMPARATOR);
        map.put(existingKey, existingFrequency);
        map.put(newKey, 1);
        this.content = map;
        return MAP_BASE_SIZE + 2 * MAP_ENTRY_OVERHEAD + boxedFrequencySize(existingFrequency);
    }

    private static long addAndIncrementInMap(ConcurrentSkipListMap<PrimaryKey, Integer> map, PrimaryKey key)
    {
        int frequency = map.compute(key, (k, v) -> v == null ? 1 : v + 1);
        if (frequency == 1)
            return MAP_ENTRY_OVERHEAD;
        if (frequency == INTEGER_CACHE_HIGH + 1)
            return BOXED_INTEGER_SIZE;
        return 0;
    }

    private static long addAndResetInMap(ConcurrentSkipListMap<PrimaryKey, Integer> map, PrimaryKey key)
    {
        Integer prev = map.put(key, 1);
        if (prev == null)
            return MAP_ENTRY_OVERHEAD;
        return -boxedFrequencySize(prev.intValue());
    }

    private static long removeFromMap(ConcurrentSkipListMap<PrimaryKey, Integer> map, PrimaryKey key)
    {
        Integer prev = map.remove(key);
        if (prev == null)
            return 0;
        return -MAP_ENTRY_OVERHEAD - boxedFrequencySize(prev.intValue());
    }

    /**
     * Adds the specified {@link PrimaryKey} incrementing its frequency.
     *
     * @param key a primary key
     * @return the net bytes allocated for the key entry and any uncached boxed frequency
     */
    public long addAndIncrementFrequency(PrimaryKey key)
    {
        Objects.requireNonNull(key);
        Object current = this.content;
        if (current == null)
        {
            this.content = key;
            return 0;
        }
        if (current instanceof PrimaryKey)
        {
            PrimaryKey existing = (PrimaryKey) current;
            if (KEY_COMPARATOR.compare(existing, key) == 0)
            {
                this.content = new SingleEntry(existing, 2);
                return SINGLE_ENTRY_SIZE;
            }
            return promoteToMap(existing, 1, key);
        }
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = new SingleEntry(entry.key, entry.frequency + 1);
                return 0;
            }
            return promoteToMap(entry.key, entry.frequency, key) - SINGLE_ENTRY_SIZE;
        }
        return addAndIncrementInMap(asMap(current), key);
    }

    /**
     * Adds the specified {@link PrimaryKey} resetting its frequency to 1.
     *
     * @param key a primary key
     * @return the net bytes allocated or released for the key entry and any uncached boxed frequency
     */
    public long addAndResetFrequency(PrimaryKey key)
    {
        Objects.requireNonNull(key);
        Object current = this.content;
        if (current == null)
        {
            this.content = key;
            return 0;
        }
        if (current instanceof PrimaryKey)
        {
            PrimaryKey existing = (PrimaryKey) current;
            if (KEY_COMPARATOR.compare(existing, key) == 0)
                return 0;
            return promoteToMap(existing, 1, key);
        }
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = entry.key;
                return -SINGLE_ENTRY_SIZE;
            }
            return promoteToMap(entry.key, entry.frequency, key) - SINGLE_ENTRY_SIZE;
        }
        return addAndResetInMap(asMap(current), key);
    }

    /**
     * Removes the specified {@link PrimaryKey}.
     *
     * @param key the key to remove
     * @return the negative bytes released if the key was present, or 0 otherwise
     */
    public long remove(PrimaryKey key)
    {
        Objects.requireNonNull(key);
        Object current = this.content;
        if (current == null)
            return 0;
        if (current instanceof PrimaryKey)
        {
            if (KEY_COMPARATOR.compare((PrimaryKey) current, key) == 0)
                this.content = null;
            return 0;
        }
        if (current instanceof SingleEntry)
        {
            if (KEY_COMPARATOR.compare(((SingleEntry) current).key, key) == 0)
            {
                this.content = null;
                return -SINGLE_ENTRY_SIZE;
            }
            return 0;
        }
        return removeFromMap(asMap(current), key);
    }

    public SortedSet<PrimaryKey> keys()
    {
        Object current = this.content;
        if (current == null)
            return Collections.emptySortedSet();
        if (current instanceof PrimaryKey)
            return new SingletonSortedSet((PrimaryKey) current);
        if (current instanceof SingleEntry)
            return new SingletonSortedSet(((SingleEntry) current).key);
        return asMap(current).keySet();
    }

    public int size()
    {
        Object current = this.content;
        if (current == null)
            return 0;
        if (current instanceof PrimaryKey || current instanceof SingleEntry)
            return 1;
        return asMap(current).size();
    }

    public boolean isEmpty()
    {
        Object current = this.content;
        if (current == null)
            return true;
        if (current instanceof PrimaryKey || current instanceof SingleEntry)
            return false;
        return asMap(current).isEmpty();
    }

    public static long unsharedHeapSize()
    {
        return EMPTY_SIZE;
    }

    @Override
    public Iterator<MemoryIndex.PkWithFrequency> iterator()
    {
        Object current = this.content;
        if (current == null)
            return Collections.emptyIterator();
        if (current instanceof PrimaryKey)
            return Iterators.singletonIterator(new MemoryIndex.PkWithFrequency((PrimaryKey) current, 1));
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            return Iterators.singletonIterator(new MemoryIndex.PkWithFrequency(entry.key, entry.frequency));
        }
        return Iterators.transform(asMap(current).entrySet().iterator(),
                                   entry -> new MemoryIndex.PkWithFrequency(entry.getKey(), entry.getValue()));
    }
}
