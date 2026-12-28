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

package org.apache.cassandra.index.sai.geo;

import java.util.Arrays;

import javax.annotation.concurrent.NotThreadSafe;

/**
 * The ranges of {@link GeoKeys} or {@link GeoBoxes} that can hold the rows matching a {@link GeoPredicate}, in key order
 * and without overlaps. Every key of a range that is {@link #isInside} is a candidate; those of the others have to be
 * tested with {@link GeoPredicate#mayMatch}, unless they are of boxes. A row with several can be in more than one range.
 */
@NotThreadSafe
public final class GeoKeyRanges
{
    private static final int INITIAL_CAPACITY = 16;

    private long[] first = new long[INITIAL_CAPACITY];
    private long[] last = new long[INITIAL_CAPACITY];
    private boolean[] inside = new boolean[INITIAL_CAPACITY];
    private int size;

    /**
     * Adds a range after all the others.
     */
    public void add(long firstKey, long lastKey, boolean isInside)
    {
        if (size > 0 && inside[size - 1] == isInside && last[size - 1] + 1 == firstKey)
        {
            last[size - 1] = lastKey;
            return;
        }
        if (size == first.length)
        {
            first = Arrays.copyOf(first, 2 * size);
            last = Arrays.copyOf(last, 2 * size);
            inside = Arrays.copyOf(inside, 2 * size);
        }
        first[size] = firstKey;
        last[size] = lastKey;
        inside[size++] = isInside;
    }

    public int size()
    {
        return size;
    }

    /**
     * The first keys of all ranges.
     */
    public long[] first()
    {
        return Arrays.copyOf(first, size);
    }

    /**
     * The last keys of all ranges.
     */
    public long[] last()
    {
        return Arrays.copyOf(last, size);
    }

    /**
     * The first key of a range, included.
     */
    public long first(int range)
    {
        return first[range];
    }

    /**
     * The last key of a range, included.
     */
    public long last(int range)
    {
        return last[range];
    }

    public boolean isInside(int range)
    {
        return inside[range];
    }
}
