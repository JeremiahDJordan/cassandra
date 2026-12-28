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
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentSkipListMap;
import javax.annotation.Nullable;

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
    private static final long EMPTY_SIZE = ObjectSizes.measure(new PrimaryKeys());

    // from https://github.com/gaul/java-collection-overhead
    private static final long MAP_ENTRY_OVERHEAD = 40 + Integer.BYTES;

    /**
     * Comparator for the internal map: the natural {@link PrimaryKey} order, with a STATIC key before the WIDE keys
     * (with real clustering values) of its partition, which it compares equal to via {@code compareTo}. This prevents
     * the two from being treated as duplicates in the map while leaving the natural ordering used by iterators and
     * {@code skipTo} unchanged.
     */
    static final Comparator<PrimaryKey> KEY_COMPARATOR = PrimaryKey.STATIC_BEFORE_ROWS;

    // A position array replaces the frequency on positional indexes. Its length is the frequency.
    private final ConcurrentSkipListMap<PrimaryKey, Object> keys = new ConcurrentSkipListMap<>(KEY_COMPARATOR);

    /**
     * Adds the specified {@link PrimaryKey} incrementing its frequency.
     *
     * @param key a primary key
     * @return the bytes allocated for the key (0 if it already existed in the set)
     */
    public long addAndIncrementFrequency(PrimaryKey key)
    {
        return (Integer) keys.compute(key, (k, v) -> v == null ? 1 : (Integer) v + 1) == 1 ? MAP_ENTRY_OVERHEAD : 0;
    }

    public long putPositions(PrimaryKey key, int[] positions)
    {
        int[] old = (int[]) keys.put(key, positions);
        return ObjectSizes.sizeOfArray(positions) + (old == null ? MAP_ENTRY_OVERHEAD : -ObjectSizes.sizeOfArray(old));
    }

    /**
     * Adds the specified {@link PrimaryKey} resetting its frequency to 1.
     *
     * @param key a primary key
     * @return the bytes allocated for the key (0 if it already existed in the set)
     */
    public long addAndResetFrequency(PrimaryKey key)
    {
        return keys.put(key, 1) == null ? MAP_ENTRY_OVERHEAD : 0;
    }

    /**
     * Removes the specified {@link PrimaryKey}, whatever its frequency.
     *
     * @param key a primary key
     * @return the (negative) bytes released if the key was removed, 0 otherwise
     */
    public long remove(PrimaryKey key)
    {
        Object old = keys.remove(key);
        if (old instanceof int[])
            return -MAP_ENTRY_OVERHEAD - ObjectSizes.sizeOfArray((int[]) old);
        return old != null ? -MAP_ENTRY_OVERHEAD : 0;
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
        // Compare and set, rather than computeIfPresent, so as not to allocate a capturing lambda per removed term
        while (true)
        {
            Integer frequency = (Integer) keys.get(key);
            if (frequency == null)
                return 0;
            if (frequency > 1)
            {
                if (keys.replace(key, frequency, frequency - 1))
                    return 0;
            }
            else if (keys.remove(key, frequency))
            {
                return -MAP_ENTRY_OVERHEAD;
            }
        }
    }

    public NavigableSet<PrimaryKey> keys()
    {
        return keys.keySet();
    }

    public @Nullable PrimaryKey first()
    {
        Map.Entry<PrimaryKey, Object> entry = keys.firstEntry();
        return entry == null ? null : entry.getKey();
    }

    public @Nullable PrimaryKey last()
    {
        Map.Entry<PrimaryKey, Object> entry = keys.lastEntry();
        return entry == null ? null : entry.getKey();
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
                                   entry -> entry.getValue() instanceof int[]
                                            ? new MemoryIndex.PkWithFrequency(entry.getKey(), (int[]) entry.getValue())
                                            : new MemoryIndex.PkWithFrequency(entry.getKey(), (Integer) entry.getValue()));
    }
}
