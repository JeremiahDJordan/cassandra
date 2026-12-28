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

import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import javax.annotation.Nullable;

import org.apache.cassandra.utils.AbstractIterator;

import static org.apache.cassandra.index.sai.geo.GeoKeys.MAX_LEVEL;

/**
 * The places of a sorted set of keys, the nearest first. Keeps cells and places in a queue by their smallest possible
 * distance. The first cell is divided into four or, if it has few keys, replaced by its places, so nothing that isn't in
 * the queue yet can be nearer than a place that comes first.
 * <p>
 * Distances are those of the keys, which are exact to {@link GeoKeys#CELL_METERS}.
 */
public final class GeoNearest<T> extends AbstractIterator<GeoNearest.Place<T>>
{
    /**
     * A sorted set of keys, with something for each that tells its rows.
     */
    public interface Keys<T> extends GeoCover.Keys
    {
        /**
         * Passes on the keys in a range, bounds included.
         */
        void read(long first, long last, Visitor<T> places);
    }

    public interface Visitor<T>
    {
        void visit(long key, T rows);
    }

    /**
     * The rows at one distance. They are more than one element if several keys are equally far away.
     */
    public static final class Place<T>
    {
        public final double distance;
        public final List<T> rows = new ArrayList<>(1);

        private Place(double distance)
        {
            this.distance = distance;
        }
    }

    private final GeoOrder order;
    @Nullable
    private final GeoPredicate slice;
    private final Keys<T> keys;
    private final PriorityQueue<Entry<T>> queue = new PriorityQueue<>();

    /**
     * @param slice what the places must match too, as far as their keys tell
     */
    public GeoNearest(GeoOrder order, @Nullable GeoPredicate slice, Keys<T> keys)
    {
        this.order = order;
        this.slice = slice;
        this.keys = keys;
        queue.add(new Entry<>(0, 0, 0, 0, null));
    }

    @Override
    protected Place<T> computeNext()
    {
        while (!queue.isEmpty())
        {
            Entry<T> next = queue.poll();
            if (next.isCell())
            {
                if (next.isSmall)
                    keys.read(next.firstKey(), next.lastKey(), this::addPlace);
                else
                    divide(next);
                continue;
            }

            Place<T> place = new Place<>(next.distance);
            place.rows.add(next.rows);
            // cells come before places at the same distance, so all of these are in the queue
            while (!queue.isEmpty() && queue.peek().distance == next.distance)
                place.rows.add(queue.poll().rows);
            return place;
        }
        return endOfData();
    }

    private void addPlace(long key, T rows)
    {
        if (slice == null || slice.mayMatch(key))
            queue.add(new Entry<>(order.of(key), MAX_LEVEL, 0, 0, rows));
    }

    private void divide(Entry<T> cell)
    {
        keys.checkpoint();
        List<Entry<T>> children = new ArrayList<>(4);
        for (int i = 0; i < 4; i++)
        {
            int level = cell.level + 1;
            long x = cell.x << 1 | i >> 1;
            long y = cell.y << 1 | i & 1;
            long size = 1L << MAX_LEVEL - level;
            if (slice == null || slice.relate(x * size, y * size, (x + 1) * size, (y + 1) * size) != AreaRelation.OUTSIDE)
                children.add(new Entry<>(order.lowerBound(x * size, y * size, (x + 1) * size, (y + 1) * size), level, x, y, null));
        }

        long[] first = new long[children.size()];
        long[] last = new long[children.size()];
        for (int i = 0; i < first.length; i++)
        {
            first[i] = children.get(i).firstKey();
            last[i] = children.get(i).lastKey();
        }
        boolean[] small = keys.areSmall(first, last);
        for (int i = 0; i < first.length; i++)
        {
            Entry<T> child = children.get(i);
            child.isSmall = small[i] || child.level == MAX_LEVEL;
            queue.add(child);
        }
    }

    /**
     * A cell, or a place if it has rows.
     */
    private static final class Entry<T> implements Comparable<Entry<T>>
    {
        private final double distance;
        private final int level;
        private final long x;
        private final long y;
        @Nullable
        private final T rows;
        private boolean isSmall;

        private Entry(double distance, int level, long x, long y, @Nullable T rows)
        {
            this.distance = distance;
            this.level = level;
            this.x = x;
            this.y = y;
            this.rows = rows;
        }

        private boolean isCell()
        {
            return rows == null;
        }

        private long firstKey()
        {
            return GeoKeys.key(x << MAX_LEVEL - level, y << MAX_LEVEL - level);
        }

        private long lastKey()
        {
            long size = 1L << MAX_LEVEL - level;
            return GeoKeys.key((x + 1) * size - 1, (y + 1) * size - 1);
        }

        @Override
        public int compareTo(Entry<T> other)
        {
            int cmp = Double.compare(distance, other.distance);
            return cmp != 0 ? cmp : Boolean.compare(other.isCell(), isCell());
        }
    }
}
