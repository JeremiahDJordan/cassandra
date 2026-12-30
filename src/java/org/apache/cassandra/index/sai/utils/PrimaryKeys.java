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
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListMap;
import javax.annotation.Nullable;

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
     * Comparator for key equality and ordering: the natural {@link PrimaryKey} order, with a STATIC key before the
     * WIDE keys (with real clustering values) of its partition, which it compares equal to via {@code compareTo}. This
     * prevents the two from being treated as duplicates while leaving the natural ordering used by iterators and
     * {@code skipTo} unchanged.
     */
    static final Comparator<PrimaryKey> KEY_COMPARATOR = PrimaryKey.STATIC_BEFORE_ROWS;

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

    public static long mapBaseSize()
    {
        return MAP_BASE_SIZE;
    }

    public static long mapEntryOverhead()
    {
        return MAP_ENTRY_OVERHEAD;
    }

    // Holds one of four states published by a single volatile write:
    //   null                                      -> empty
    //   PrimaryKey                                -> single key with frequency 1 (no positions)
    //   SingleEntry                               -> single key with frequency != 1 or positions array
    //   ConcurrentSkipListMap<PrimaryKey, Object> -> two or more keys (stays a map once promoted;
    //                                                values are Integer frequency or int[] positions)
    private volatile Object content;

    private static final class SingleEntry
    {
        final PrimaryKey key;
        final int frequency;
        @Nullable
        final int[] positions;

        SingleEntry(PrimaryKey key, int frequency)
        {
            this(key, frequency, null);
        }

        SingleEntry(PrimaryKey key, int[] positions)
        {
            this(key, positions.length, positions);
        }

        private SingleEntry(PrimaryKey key, int frequency, @Nullable int[] positions)
        {
            this.key = key;
            this.frequency = frequency;
            this.positions = positions;
        }

        Object mapValue()
        {
            return positions != null ? positions : Integer.valueOf(frequency);
        }

        long extraHeapSize()
        {
            return positions != null ? ObjectSizes.sizeOfArray(positions) : 0L;
        }
    }

    private static final class SingletonSortedSet extends AbstractSet<PrimaryKey> implements NavigableSet<PrimaryKey>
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
        public PrimaryKey lower(PrimaryKey e)
        {
            Objects.requireNonNull(e);
            return KEY_COMPARATOR.compare(key, e) < 0 ? key : null;
        }

        @Override
        public PrimaryKey floor(PrimaryKey e)
        {
            Objects.requireNonNull(e);
            return KEY_COMPARATOR.compare(key, e) <= 0 ? key : null;
        }

        @Override
        public PrimaryKey ceiling(PrimaryKey e)
        {
            Objects.requireNonNull(e);
            return KEY_COMPARATOR.compare(key, e) >= 0 ? key : null;
        }

        @Override
        public PrimaryKey higher(PrimaryKey e)
        {
            Objects.requireNonNull(e);
            return KEY_COMPARATOR.compare(key, e) > 0 ? key : null;
        }

        @Override
        public PrimaryKey pollFirst()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public PrimaryKey pollLast()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public NavigableSet<PrimaryKey> descendingSet()
        {
            TreeSet<PrimaryKey> set = new TreeSet<>(KEY_COMPARATOR);
            set.add(key);
            return Collections.unmodifiableNavigableSet(set.descendingSet());
        }

        @Override
        public Iterator<PrimaryKey> descendingIterator()
        {
            return Iterators.singletonIterator(key);
        }

        @Override
        public NavigableSet<PrimaryKey> subSet(PrimaryKey fromElement, boolean fromInclusive, PrimaryKey toElement, boolean toInclusive)
        {
            Objects.requireNonNull(fromElement);
            Objects.requireNonNull(toElement);
            if (KEY_COMPARATOR.compare(fromElement, toElement) > 0)
                throw new IllegalArgumentException("fromKey > toKey");
            int cmpFrom = KEY_COMPARATOR.compare(key, fromElement);
            int cmpTo = KEY_COMPARATOR.compare(key, toElement);
            boolean afterFrom = fromInclusive ? cmpFrom >= 0 : cmpFrom > 0;
            boolean beforeTo = toInclusive ? cmpTo <= 0 : cmpTo < 0;
            return afterFrom && beforeTo ? this : Collections.emptyNavigableSet();
        }

        @Override
        public NavigableSet<PrimaryKey> headSet(PrimaryKey toElement, boolean inclusive)
        {
            Objects.requireNonNull(toElement);
            int cmp = KEY_COMPARATOR.compare(key, toElement);
            return (inclusive ? cmp <= 0 : cmp < 0) ? this : Collections.emptyNavigableSet();
        }

        @Override
        public NavigableSet<PrimaryKey> tailSet(PrimaryKey fromElement, boolean inclusive)
        {
            Objects.requireNonNull(fromElement);
            int cmp = KEY_COMPARATOR.compare(key, fromElement);
            return (inclusive ? cmp >= 0 : cmp > 0) ? this : Collections.emptyNavigableSet();
        }

        @Override
        public SortedSet<PrimaryKey> subSet(PrimaryKey fromElement, PrimaryKey toElement)
        {
            return subSet(fromElement, true, toElement, false);
        }

        @Override
        public SortedSet<PrimaryKey> headSet(PrimaryKey toElement)
        {
            return headSet(toElement, false);
        }

        @Override
        public SortedSet<PrimaryKey> tailSet(PrimaryKey fromElement)
        {
            return tailSet(fromElement, true);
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
    private static ConcurrentSkipListMap<PrimaryKey, Object> asMap(Object content)
    {
        return (ConcurrentSkipListMap<PrimaryKey, Object>) content;
    }

    private long promoteToMap(PrimaryKey existingKey, Object existingValue, PrimaryKey newKey, Object newValue)
    {
        ConcurrentSkipListMap<PrimaryKey, Object> map = new ConcurrentSkipListMap<>(KEY_COMPARATOR);
        map.put(existingKey, existingValue);
        map.put(newKey, newValue);
        this.content = map;
        long existingExtra = existingValue instanceof Integer ? boxedFrequencySize(((Integer) existingValue).intValue()) : 0L;
        long newExtra = newValue instanceof int[] ? ObjectSizes.sizeOfArray((int[]) newValue) : 0L;
        return MAP_BASE_SIZE + 2 * MAP_ENTRY_OVERHEAD + existingExtra + newExtra;
    }

    private static long addAndIncrementInMap(ConcurrentSkipListMap<PrimaryKey, Object> map, PrimaryKey key)
    {
        int frequency = (Integer) map.compute(key, (k, v) -> v == null ? 1 : (Integer) v + 1);
        if (frequency == 1)
            return MAP_ENTRY_OVERHEAD;
        if (frequency == INTEGER_CACHE_HIGH + 1)
            return BOXED_INTEGER_SIZE;
        return 0;
    }

    private static long addAndResetInMap(ConcurrentSkipListMap<PrimaryKey, Object> map, PrimaryKey key)
    {
        Object prev = map.put(key, 1);
        if (prev == null)
            return MAP_ENTRY_OVERHEAD;
        if (prev instanceof int[])
            return -ObjectSizes.sizeOfArray((int[]) prev);
        return -boxedFrequencySize(((Integer) prev).intValue());
    }

    private static long removeFromMap(ConcurrentSkipListMap<PrimaryKey, Object> map, PrimaryKey key)
    {
        Object prev = map.remove(key);
        if (prev == null)
            return 0;
        if (prev instanceof int[])
            return -MAP_ENTRY_OVERHEAD - ObjectSizes.sizeOfArray((int[]) prev);
        return -MAP_ENTRY_OVERHEAD - boxedFrequencySize(((Integer) prev).intValue());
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
            return promoteToMap(existing, 1, key, 1);
        }
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = new SingleEntry(entry.key, entry.frequency + 1);
                return -entry.extraHeapSize();
            }
            return promoteToMap(entry.key, entry.mapValue(), key, 1) - SINGLE_ENTRY_SIZE;
        }
        return addAndIncrementInMap(asMap(current), key);
    }

    public long putPositions(PrimaryKey key, int[] positions)
    {
        Objects.requireNonNull(key);
        Objects.requireNonNull(positions);
        Object current = this.content;
        if (current == null)
        {
            this.content = new SingleEntry(key, positions);
            return SINGLE_ENTRY_SIZE + ObjectSizes.sizeOfArray(positions);
        }
        if (current instanceof PrimaryKey)
        {
            PrimaryKey existing = (PrimaryKey) current;
            if (KEY_COMPARATOR.compare(existing, key) == 0)
            {
                this.content = new SingleEntry(existing, positions);
                return SINGLE_ENTRY_SIZE + ObjectSizes.sizeOfArray(positions);
            }
            return promoteToMap(existing, 1, key, positions);
        }
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = new SingleEntry(entry.key, positions);
                return ObjectSizes.sizeOfArray(positions) - entry.extraHeapSize();
            }
            return promoteToMap(entry.key, entry.mapValue(), key, positions) - SINGLE_ENTRY_SIZE;
        }
        Object old = asMap(current).put(key, positions);
        if (old == null)
            return MAP_ENTRY_OVERHEAD + ObjectSizes.sizeOfArray(positions);
        if (old instanceof int[])
            return ObjectSizes.sizeOfArray(positions) - ObjectSizes.sizeOfArray((int[]) old);
        return ObjectSizes.sizeOfArray(positions) - boxedFrequencySize(((Integer) old).intValue());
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
            return promoteToMap(existing, 1, key, 1);
        }
        if (current instanceof SingleEntry)
        {
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = entry.key;
                return -SINGLE_ENTRY_SIZE - entry.extraHeapSize();
            }
            return promoteToMap(entry.key, entry.mapValue(), key, 1) - SINGLE_ENTRY_SIZE;
        }
        return addAndResetInMap(asMap(current), key);
    }

    /**
     * Removes the specified {@link PrimaryKey}, whatever its frequency.
     *
     * @param key a primary key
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
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) == 0)
            {
                this.content = null;
                return -SINGLE_ENTRY_SIZE - entry.extraHeapSize();
            }
            return 0;
        }
        return removeFromMap(asMap(current), key);
    }

    /**
     * Removes an occurrence of the specified {@link PrimaryKey}, decrementing its frequency, and removes the key with
     * its last occurrence.
     *
     * @param key a primary key
     * @return the (negative) bytes released if the key was removed, 0 otherwise
     */
    public long decrementFrequency(PrimaryKey key)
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
            SingleEntry entry = (SingleEntry) current;
            if (KEY_COMPARATOR.compare(entry.key, key) != 0)
                return 0;
            if (entry.frequency > 2)
            {
                this.content = new SingleEntry(entry.key, entry.frequency - 1);
                return -entry.extraHeapSize();
            }
            if (entry.frequency == 2)
            {
                this.content = entry.key;
                return -SINGLE_ENTRY_SIZE - entry.extraHeapSize();
            }
            this.content = null;
            return -SINGLE_ENTRY_SIZE - entry.extraHeapSize();
        }
        // Compare and set, rather than computeIfPresent, so as not to allocate a capturing lambda per removed term
        ConcurrentSkipListMap<PrimaryKey, Object> map = asMap(current);
        while (true)
        {
            Integer frequency = (Integer) map.get(key);
            if (frequency == null)
                return 0;
            if (frequency > 1)
            {
                if (map.replace(key, frequency, frequency - 1))
                    return frequency == INTEGER_CACHE_HIGH + 1 ? -BOXED_INTEGER_SIZE : 0;
            }
            else if (map.remove(key, frequency))
            {
                return -MAP_ENTRY_OVERHEAD;
            }
        }
    }

    public NavigableSet<PrimaryKey> keys()
    {
        Object current = this.content;
        if (current == null)
            return Collections.emptyNavigableSet();
        if (current instanceof PrimaryKey)
            return new SingletonSortedSet((PrimaryKey) current);
        if (current instanceof SingleEntry)
            return new SingletonSortedSet(((SingleEntry) current).key);
        return asMap(current).keySet();
    }

    public @Nullable PrimaryKey first()
    {
        Object current = this.content;
        if (current == null)
            return null;
        if (current instanceof PrimaryKey)
            return (PrimaryKey) current;
        if (current instanceof SingleEntry)
            return ((SingleEntry) current).key;
        Map.Entry<PrimaryKey, Object> entry = asMap(current).firstEntry();
        return entry == null ? null : entry.getKey();
    }

    public @Nullable PrimaryKey last()
    {
        Object current = this.content;
        if (current == null)
            return null;
        if (current instanceof PrimaryKey)
            return (PrimaryKey) current;
        if (current instanceof SingleEntry)
            return ((SingleEntry) current).key;
        Map.Entry<PrimaryKey, Object> entry = asMap(current).lastEntry();
        return entry == null ? null : entry.getKey();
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
            return Iterators.singletonIterator(entry.positions != null
                                               ? new MemoryIndex.PkWithFrequency(entry.key, entry.positions)
                                               : new MemoryIndex.PkWithFrequency(entry.key, entry.frequency));
        }
        return Iterators.transform(asMap(current).entrySet().iterator(),
                                   entry -> entry.getValue() instanceof int[]
                                            ? new MemoryIndex.PkWithFrequency(entry.getKey(), (int[]) entry.getValue())
                                            : new MemoryIndex.PkWithFrequency(entry.getKey(), (Integer) entry.getValue()));
    }
}
