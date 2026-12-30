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

import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;

/**
 * For a sort, the parts of rows that have no value for the place of the row while another part has it for sure. A sort that begins with the missing values would look for the
 * other parts of each of them, which are all rows after an update of any other column.
 * <p>
 * They are found once for a set of sstables. For a memtable they are kept as far as it was gone through. What a memtable deletes has to be taken out for each search.
 */
final class PartsWithoutPlace
{
    /** The sorts that were used last, for one set of sstables. */
    static final class Cache
    {
        private static final int MAX_SORTS = 16;

        private final Map<Key, PartsWithoutPlace> parts = new LinkedHashMap<>(MAX_SORTS, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Key, PartsWithoutPlace> eldest)
            {
                return size() > MAX_SORTS;
            }
        };

        @Nullable
        synchronized PartsWithoutPlace get(Key key)
        {
            return parts.get(key);
        }

        /**
         * @return those of another search that was faster, or these
         */
        synchronized PartsWithoutPlace put(Key key, PartsWithoutPlace found)
        {
            PartsWithoutPlace before = parts.putIfAbsent(key, found);
            return before == null ? found : before;
        }
    }

    static final class Key
    {
        private final List<String> paths;
        private final boolean isDivisible;
        private final List<AbstractBounds<PartitionPosition>> ranges;
        private final List<SSTableSegment> segments;

        /**
         * @param paths of the values that give the place
         * @param isDivisible whether several parts can each have some of these values
         * @param segments of the view
         */
        Key(List<String> paths, boolean isDivisible, List<AbstractBounds<PartitionPosition>> ranges, List<SSTableSegment> segments)
        {
            this.paths = paths;
            this.isDivisible = isDivisible;
            this.ranges = ranges;
            this.segments = segments;
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Key))
                return false;
            Key key = (Key) other;
            return isDivisible == key.isDivisible && paths.equals(key.paths) && segments.equals(key.segments) && ranges.equals(key.ranges);
        }

        @Override
        public int hashCode()
        {
            return 31 * paths.hashCode() + segments.hashCode();
        }
    }

    /**
     * Those of a shard in memory, up to a row. A search can use what a later one has found, which can be by a value that the view of the first one doesn't have yet. The table
     * has that value then, so the read of the first one would reject the part as well.
     */
    static final class InMemory
    {
        /** Ascending, and not changed any more. */
        private volatile int[] rows = new int[0];
        private int end;

        int[] rows()
        {
            return rows;
        }

        int end()
        {
            return end;
        }

        /**
         * @param added all that were found from the last end to the new one, so that a search which is stopped before leaves nothing behind
         */
        void add(IntArrayList added, int end)
        {
            int[] all = Arrays.copyOf(rows, rows.length + added.size());
            for (int i = 0; i < added.size(); i++)
                all[rows.length + i] = added.get(i);
            rows = all;
            this.end = end;
        }
    }

    /** For each segment of the view the first row of each run of them and the one after its last, or {@code null} if there are too many runs to keep. */
    @Nullable
    final int[][] onDisk;
    private final Map<MemtableDocuments.Shard, InMemory> inMemory = new IdentityHashMap<>();

    PartsWithoutPlace(@Nullable int[][] onDisk)
    {
        this.onDisk = onDisk;
    }

    /**
     * @return how much memory they take
     */
    synchronized long bytes()
    {
        long count = 0;
        for (int i = 0; onDisk != null && i < onDisk.length; i++)
            count += onDisk[i].length;
        for (InMemory ofShard : inMemory.values())
            count += ofShard.rows.length;
        return Integer.BYTES * count;
    }

    synchronized InMemory inMemory(MemtableDocuments.Shard shard)
    {
        return inMemory.computeIfAbsent(shard, key -> new InMemory());
    }

    /**
     * @param runs the first row of each run and the one after its last, ascending
     * @param without other runs
     * @param except rows of these other runs that stay, ascending
     * @return the runs without the others
     */
    static int[] without(int[] runs, int[] without, int[] except)
    {
        IntArrayList left = new IntArrayList();
        int other = 0;
        int kept = 0;
        for (int i = 0; i < runs.length; i += 2)
        {
            int from = runs[i];
            int end = runs[i + 1];
            while (from < end)
            {
                while (other < without.length && without[other + 1] <= from)
                    other += 2;
                if (other == without.length || without[other] >= end)
                {
                    add(left, from, end);
                    break;
                }
                if (without[other] > from)
                    add(left, from, without[other]);
                from = Math.max(from, without[other]);
                int endOfOther = Math.min(end, without[other + 1]);
                while (kept < except.length && except[kept] < from)
                    kept++;
                for (; kept < except.length && except[kept] < endOfOther; kept++)
                    add(left, except[kept], except[kept] + 1);
                from = endOfOther;
            }
        }
        return left.toArray();
    }

    /**
     * Adds a run after the last one, or to it.
     */
    static void add(IntArrayList runs, int from, int end)
    {
        int last = runs.size() - 1;
        if (last >= 0 && runs.get(last) == from)
            runs.set(last, end);
        else
            runs.add(from, end);
    }
}
