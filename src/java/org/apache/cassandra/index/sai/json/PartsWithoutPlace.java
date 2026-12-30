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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * For a kind of sort, the parts of rows that have no value for the place of the row while another part has it for sure. A sort that begins with the missing values would look
 * for the other parts of each of them, which are all rows after an update of any other column.
 * <p>
 * That a row has a value stays true whatever is compacted, until a write takes it away. The part with that write has no value either, so a sort finds the row by it and can do
 * without the others, whenever the lists were made. A filter for a missing value may need the other parts for its other conditions, so it takes out what the sources take away
 * that the lists don't know yet.
 * <p>
 * The lists outlive the sstables that they were made with. They are only made in the background, and with a flush or a compaction. A search never waits for them.
 */
final class PartsWithoutPlace
{
    /**
     * The sorts that were used last.
     */
    static final class Cache
    {
        private static final int MAX_SORTS = 16;
        /** The lists of a sort that isn't used for so long aren't kept up any more. */
        private static final long MAX_UNUSED_NANOS = TimeUnit.HOURS.toNanos(1);

        private final Map<Sort, PartsWithoutPlace> bySort = new LinkedHashMap<>(MAX_SORTS, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Sort, PartsWithoutPlace> eldest)
            {
                return size() > MAX_SORTS;
            }
        };

        synchronized PartsWithoutPlace get(Sort sort)
        {
            PartsWithoutPlace parts = bySort.computeIfAbsent(sort, PartsWithoutPlace::new);
            parts.usedAt = nanoTime();
            return parts;
        }

        /**
         * @return those that have lists and were used lately
         */
        synchronized List<PartsWithoutPlace> used()
        {
            List<PartsWithoutPlace> used = new ArrayList<>();
            long now = nanoTime();
            bySort.values().removeIf(parts -> now - parts.usedAt > MAX_UNUSED_NANOS);
            for (PartsWithoutPlace parts : bySort.values())
            {
                if (parts.lists != null || parts.isWanted)
                    used.add(parts);
            }
            return used;
        }

        /**
         * To be called when sstables go whose rows aren't in others, as they can take values with them.
         */
        synchronized void clear()
        {
            bySort.clear();
        }

        synchronized long bytes()
        {
            long bytes = 0;
            for (PartsWithoutPlace parts : bySort.values())
                bytes += parts.lists == null ? 0 : parts.lists.bytes();
            return bytes;
        }
    }

    static final class Sort
    {
        final List<String> paths;
        final boolean isDivisible;
        /** Whether it is a filter for the missing value, which leaves out the parts with a value of these rows, too. */
        final boolean isFilter;

        /**
         * @param paths of the values that give the place
         * @param isDivisible whether several parts can each have some of these values
         */
        Sort(List<String> paths, boolean isDivisible)
        {
            this(paths, isDivisible, false);
        }

        private Sort(List<String> paths, boolean isDivisible, boolean isFilter)
        {
            this.paths = paths;
            this.isDivisible = isDivisible;
            this.isFilter = isFilter;
        }

        static Sort missing(String path)
        {
            return new Sort(List.of(path), false, true);
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Sort && isDivisible == ((Sort) other).isDivisible && isFilter == ((Sort) other).isFilter && paths.equals(((Sort) other).paths);
        }

        @Override
        public int hashCode()
        {
            return paths.hashCode();
        }
    }

    /**
     * Those of a shard in memory. A search can use what a later one has found, which can be by a value that the view of the first one doesn't have yet. The table has that value
     * then, so the read of the first one would reject the part as well.
     */
    static final class InMemory
    {
        /** Ascending. */
        private int[] rows = NONE;
        /** For the ranges of a search, up to where it has looked. */
        private final Map<List<AbstractBounds<PartitionPosition>>, Integer> ends = lastUsed();

        int end(List<AbstractBounds<PartitionPosition>> ranges)
        {
            return ends.getOrDefault(ranges, 0);
        }

        void add(int[] added, List<AbstractBounds<PartitionPosition>> ranges, int end)
        {
            rows = merge(rows, added);
            ends.put(ranges, end);
        }

        int[] rows()
        {
            return rows;
        }
    }

    /** Different coordinators ask a node for different ranges. */
    private static final int MAX_RANGES = 64;

    private static <K, V> Map<K, V> lastUsed()
    {
        return new LinkedHashMap<>(16, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<K, V> eldest)
            {
                return size() > MAX_RANGES;
            }
        };
    }

    /**
     * The rows of a source that can take a value away from others, up to a row, and their parts in the segments of the lists.
     */
    static final class Changes
    {
        final IntArrayList rows = new IntArrayList();
        int end;
        /** By {@link SSTableSegment#key}. */
        private final Map<String, int[]> parts = new HashMap<>();

        int[] of(SSTableSegment segment)
        {
            return parts.getOrDefault(segment.key(), NONE);
        }

        /**
         * @return whether the parts of the rows were looked for in the segment
         */
        boolean knows(SSTableSegment segment)
        {
            return parts.containsKey(segment.key());
        }

        /**
         * @param added ascending
         */
        void add(SSTableSegment segment, int[] added)
        {
            parts.merge(segment.key(), added, PartsWithoutPlace::merge);
        }

        private long count()
        {
            long count = rows.size();
            for (int[] ofSegment : parts.values())
                count += ofSegment.length;
            return count;
        }
    }

    /**
     * A shard or a segment, as a search in some ranges sees it.
     */
    private static final class SourceInRanges
    {
        private final Object source;
        private final List<AbstractBounds<PartitionPosition>> ranges;

        private SourceInRanges(Object source, List<AbstractBounds<PartitionPosition>> ranges)
        {
            this.source = source;
            this.ranges = ranges;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof SourceInRanges && source == ((SourceInRanges) other).source && ranges.equals(((SourceInRanges) other).ranges);
        }

        @Override
        public int hashCode()
        {
            return System.identityHashCode(source);
        }
    }

    /**
     * What is known with some sstables.
     */
    static final class Lists
    {
        /** For each segment, by its {@link SSTableSegment#key}, the first row of each run of the parts and the one after its last. */
        private final Map<String, int[]> onDisk;
        private final Map<MemtableDocuments.Shard, InMemory> inMemory;
        /** For a filter. */
        private final Map<SourceInRanges, Changes> changes;

        Lists(Map<String, int[]> onDisk)
        {
            this(onDisk, new WeakHashMap<>(), lastUsed());
        }

        private Lists(Map<String, int[]> onDisk, Map<MemtableDocuments.Shard, InMemory> inMemory, Map<SourceInRanges, Changes> changes)
        {
            this.onDisk = onDisk;
            this.inMemory = inMemory;
            this.changes = changes;
        }

        /**
         * @return {@code null} if the segment is newer than these
         */
        @Nullable
        int[] of(SSTableSegment segment)
        {
            return onDisk.get(segment.key());
        }

        /**
         * @return those of these segments that there is a list for
         */
        Map<String, int[]> of(Collection<SSTableSegment> segments)
        {
            Map<String, int[]> some = new HashMap<>();
            for (SSTableSegment segment : segments)
            {
                if (of(segment) != null)
                    some.put(segment.key(), of(segment));
            }
            return some;
        }

        int size()
        {
            return onDisk.size();
        }

        /**
         * @param onDisk of segments with the same data
         */
        synchronized Lists withSame(Map<String, int[]> onDisk)
        {
            return new Lists(onDisk, inMemory, changes);
        }

        /**
         * @param onDisk with those of other segments, which can have deleted what the memtables had a part of
         * @param kept the shards for which that doesn't matter, {@code null} for all
         */
        synchronized Lists with(Map<String, int[]> onDisk, @Nullable Collection<MemtableDocuments.Shard> kept)
        {
            Map<MemtableDocuments.Shard, InMemory> ofShards = new WeakHashMap<>(inMemory);
            if (kept != null)
                ofShards.keySet().retainAll(kept);
            return new Lists(onDisk, ofShards, lastUsed());
        }

        synchronized InMemory of(MemtableDocuments.Shard shard)
        {
            return inMemory.computeIfAbsent(shard, key -> new InMemory());
        }

        /**
         * @param source a shard, or a segment that is newer than these
         */
        synchronized Changes changes(Object source, List<AbstractBounds<PartitionPosition>> ranges)
        {
            return changes.computeIfAbsent(new SourceInRanges(source, ranges), key -> new Changes());
        }

        synchronized long bytes()
        {
            long count = 0;
            for (int[] runs : onDisk.values())
                count += runs.length;
            for (InMemory ofShard : inMemory.values())
                count += ofShard.rows.length;
            for (Changes ofSource : changes.values())
                count += ofSource.count();
            return Integer.BYTES * count;
        }
    }

    private static final int[] NONE = new int[0];

    final Sort sort;
    private volatile long usedAt;
    @Nullable
    private volatile Lists lists;
    private volatile boolean isTooLong;
    private volatile boolean isWanted;

    private PartsWithoutPlace(Sort sort)
    {
        this.sort = sort;
    }

    /**
     * @return {@code null} until there are some
     */
    @Nullable
    Lists lists()
    {
        return lists;
    }

    /**
     * Lets the lists be made in the background.
     */
    void want()
    {
        isWanted = !isTooLong;
    }

    void set(Lists lists)
    {
        this.lists = lists;
    }

    /**
     * @return whether there are too many runs to keep them
     */
    boolean isTooLong()
    {
        return isTooLong;
    }

    void setTooLong()
    {
        isTooLong = true;
        isWanted = false;
        lists = null;
    }

    /**
     * @param runs the first row of each run and the one after its last, ascending
     * @param without other runs
     * @return the runs without the others
     */
    static int[] without(int[] runs, int[] without)
    {
        IntArrayList left = new IntArrayList();
        int other = 0;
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
                from = Math.min(end, without[other + 1]);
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

    /**
     * @param runs the first row of each run and the one after its last, ascending
     * @param rows ascending
     * @return the runs with these rows
     */
    static int[] with(int[] runs, int[] rows)
    {
        if (rows.length == 0)
            return runs;
        IntArrayList all = new IntArrayList(runs.length + rows.length);
        int run = 0;
        for (int row : rows)
        {
            for (; run < runs.length && runs[run] <= row; run += 2)
                add(all, runs[run], runs[run + 1]);
            if (all.isEmpty() || all.get(all.size() - 1) <= row)
                add(all, row, row + 1);
        }
        for (; run < runs.length; run += 2)
            add(all, runs[run], runs[run + 1]);
        return all.toArray();
    }

    /**
     * @param rows ascending
     */
    static int[] runsOf(int[] rows)
    {
        IntArrayList runs = new IntArrayList();
        for (int row : rows)
            add(runs, row, row + 1);
        return runs.toArray();
    }

    /**
     * @param left ascending
     * @param right ascending
     * @return the rows of both, each once
     */
    static int[] merge(int[] left, int[] right)
    {
        if (left.length == 0 || right.length == 0)
            return left.length == 0 ? right : left;
        int[] merged = new int[left.length + right.length];
        int size = 0;
        for (int l = 0, r = 0; l < left.length || r < right.length; )
        {
            int next = r == right.length || l < left.length && left[l] <= right[r] ? left[l] : right[r];
            while (l < left.length && left[l] == next)
                l++;
            while (r < right.length && right[r] == next)
                r++;
            merged[size++] = next;
        }
        return size == merged.length ? merged : Arrays.copyOf(merged, size);
    }
}
