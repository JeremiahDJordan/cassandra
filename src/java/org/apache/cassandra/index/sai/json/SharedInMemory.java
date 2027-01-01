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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * For merged documents: the rows of a shard of a memtable, or of a segment, of which the other one of the two has a part, too. One thread at a time adds them, in the order
 * of the rows of the shard, and searches read them without a lock.
 * <p>
 * Each entry has the row above that of the other one, one of which is the row of the shard, so a search leaves out what came after its view. Most of them are in a few sorted arrays, each at
 * least twice as long as the next one.
 */
public final class SharedInMemory
{
    private static final int MAX_LAST = 256;

    private static final class State
    {
        private final long[][] sorted;
        /** Those that came last, in the order in which they came. */
        private final long[] last;
        private volatile int size;

        private State(long[][] sorted, int maxLast)
        {
            this.sorted = sorted;
            this.last = new long[maxLast];
        }
    }

    /** Most pairs share no row. */
    private static final State EMPTY = new State(new long[0][], 0);

    private volatile State state = EMPTY;
    /** Whether the rows are those of the shard, and the others those of the source that it is compared with. */
    private final boolean isOfShard;

    public SharedInMemory()
    {
        this(false);
    }

    SharedInMemory(boolean isOfShard)
    {
        this.isOfShard = isOfShard;
    }

    /**
     * @return by how many bytes it has grown
     */
    public long add(int row, int by)
    {
        State current = state;
        boolean isFirst = current == EMPTY;
        if (isFirst)
            state = current = new State(new long[0][], MAX_LAST);
        current.last[current.size] = (long) row << 32 | by;
        current.size++;
        if (current.size < MAX_LAST)
            return isFirst ? (long) MAX_LAST * Long.BYTES : 0;

        long[] added = current.last.clone();
        Arrays.sort(added);
        int kept = current.sorted.length;
        while (kept > 0 && current.sorted[kept - 1].length < 2 * added.length)
            added = merge(current.sorted[--kept], added);
        long[][] sorted = Arrays.copyOf(current.sorted, kept + 1);
        sorted[kept] = added;
        state = new State(sorted, MAX_LAST);
        return (long) MAX_LAST * Long.BYTES;
    }

    private static long[] merge(long[] left, long[] right)
    {
        long[] merged = new long[left.length + right.length];
        for (int i = 0, l = 0, r = 0; i < merged.length; i++)
            merged[i] = r == right.length || l < left.length && left[l] <= right[r] ? left[l++] : right[r++];
        return merged;
    }

    /**
     * Adds the rows that are here for a view.
     *
     * @param end of the rows of the shard that the view has
     */
    public void addTo(List<Rows> all, int end)
    {
        State current = state;
        for (long[] sorted : current.sorted)
            all.add(new Rows(sorted, end, isOfShard));
        int size = current.size;
        if (size == 0)
            return;
        long[] last = Arrays.copyOf(current.last, size);
        Arrays.sort(last);
        all.add(new Rows(last, end, isOfShard));
    }

    /**
     * Some of the rows, for all threads of a search.
     */
    public static final class Rows
    {
        private final long[] entries;
        private final int end;
        private final boolean isOfShard;

        private Rows(long[] entries, int end, boolean isOfShard)
        {
            this.entries = entries;
            this.end = end;
            this.isOfShard = isOfShard;
        }

        private boolean isVisible(long entry)
        {
            return (int) (isOfShard ? entry >>> 32 : entry) < end;
        }

        public int count()
        {
            return entries.length;
        }

        public boolean isEmpty()
        {
            for (long entry : entries)
            {
                if (isVisible(entry))
                    return false;
            }
            return true;
        }

        /**
         * Marks the rows from one to before another.
         *
         * @param marks a bit for each row from the first one on
         */
        void mark(long[] marks, int from, int end)
        {
            for (int place = find(from, 0); place < entries.length; place++)
            {
                int row = (int) (entries[place] >>> 32);
                if (row >= end)
                    return;
                if (isVisible(entries[place]))
                    marks[row - from >> 6] |= 1L << row - from;
            }
        }

        /**
         * @param from where a row before this one was found
         * @return where the first entry of a row from this one on is, or the number of entries
         */
        private int find(int row, int from)
        {
            long first = (long) row << 32;
            // most look-ups are near the last one
            int step = 1;
            int high = from;
            while (high < entries.length && entries[high] < first)
            {
                from = high + 1;
                high += step;
                step *= 2;
            }
            int place = Arrays.binarySearch(entries, from, Math.min(high, entries.length), first);
            place = place < 0 ? -place - 1 : place;
            while (place < entries.length && !isVisible(entries[place]))
                place++;
            return place;
        }
    }

    /**
     * The rows that two sources share, of which at least one is a shard.
     */
    static final class Pairs extends PairedRows
    {
        private final List<Rows> all;
        private final int[] places;
        private final JsonIndexView.Source source;
        private final JsonIndexView.Source other;

        /**
         * @param isSourceFirst whether the source comes before the other one in the view, which has the newest memtable last
         */
        Pairs(List<Rows> all, JsonIndexView.Source source, JsonIndexView.Source other, boolean isSourceFirst)
        {
            super(isSourceFirst);
            this.all = all;
            this.places = new int[all.size()];
            this.source = source;
            this.other = other;
        }

        @Override
        long count()
        {
            long count = 0;
            for (Rows rows : all)
                count += rows.count();
            return count;
        }

        @Override
        boolean goToNext()
        {
            int next = DocIdSetIterator.NO_MORE_DOCS;
            // the last document of a row has all that the shard has of it
            int last = -1;
            for (int i = 0; i < places.length; i++)
            {
                Rows rows = all.get(i);
                places[i] = rows.find(first + 1, places[i]);
                int row = places[i] == rows.entries.length ? DocIdSetIterator.NO_MORE_DOCS : (int) (rows.entries[places[i]] >>> 32);
                if (row > next || row == DocIdSetIterator.NO_MORE_DOCS)
                    continue;
                if (row < next)
                    last = -1;
                next = row;
                for (int place = places[i]; place < rows.entries.length && (int) (rows.entries[place] >>> 32) == row; place++)
                {
                    if (rows.isVisible(rows.entries[place]))
                        last = Math.max(last, (int) rows.entries[place]);
                }
            }
            first = next;
            second = next == DocIdSetIterator.NO_MORE_DOCS ? next : last;
            return next != DocIdSetIterator.NO_MORE_DOCS;
        }

        @Override
        void goTo(int row)
        {
            if (row <= first)
                Arrays.fill(places, 0);
            first = row - 1;
            goToNext();
        }

        @Override
        boolean isFirstOlder() throws IOException
        {
            return KeyedRows.isCovered(source.timestamp(first), source.oldestTimestamp(first), source.hash(first), other.timestamp(second), other.oldestTimestamp(second), other.hash(second));
        }

        @Override
        boolean isSecondOlder() throws IOException
        {
            return KeyedRows.isCovered(other.timestamp(second), other.oldestTimestamp(second), other.hash(second), source.timestamp(first), source.oldestTimestamp(first), source.hash(first));
        }
    }

    /**
     * Goes through several of them at once. It is asked for ascending rows.
     */
    public static final class Walk
    {
        private final List<Rows> all;
        private final int[] places;

        public Walk(List<Rows> all)
        {
            this.all = all;
            this.places = new int[all.size()];
        }

        /**
         * @return the first row that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        public int firstFrom(int row)
        {
            int first = DocIdSetIterator.NO_MORE_DOCS;
            for (int i = 0; i < places.length; i++)
                first = Math.min(first, firstFrom(i, row));
            return first;
        }

        private int firstFrom(int i, int row)
        {
            Rows rows = all.get(i);
            places[i] = rows.find(row, places[i]);
            return places[i] == rows.entries.length ? DocIdSetIterator.NO_MORE_DOCS : (int) (rows.entries[places[i]] >>> 32);
        }
    }
}
