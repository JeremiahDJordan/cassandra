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
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * For a kind of sort, the parts of rows that have no value for the place of the row while another part has it for sure. A sort that begins with the missing values would look
 * for the other parts of each of them, which are all rows after an update of any other column.
 * <p>
 * That a row has a value stays true whatever is compacted, until a write takes it away. The part with that write has no value either, so a sort finds the row by it and can do
 * without the others. A filter for a missing value may need the other parts for its other conditions, so it takes out what the sources take away that the lists don't know yet.
 * A compaction can purge the part with such a write. So the lists have to know it before that, or they are dropped.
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
        /** Beside the lists themselves, for an index. */
        @VisibleForTesting
        static volatile long maxBytesFound = Runtime.getRuntime().maxMemory() / 64;
        /** The lists of a sort that isn't used for so long aren't kept up any more. */
        private static final long MAX_UNUSED_NANOS = TimeUnit.HOURS.toNanos(1);

        private final Map<Sort, PartsWithoutPlace> bySort = new LinkedHashMap<>(MAX_SORTS, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Sort, PartsWithoutPlace> eldest)
            {
                if (size() <= MAX_SORTS)
                    return false;
                eldest.getValue().lists = null;
                return true;
            }
        };

        private final List<Map<String, Set<String>>> goneMeanwhile = new ArrayList<>();

        /**
         * @return without a place among those that are kept up, unless it has one or gets it with {@link PartsWithoutPlace#want}
         */
        synchronized PartsWithoutPlace get(Sort sort)
        {
            forgetFoundIfFull();
            PartsWithoutPlace parts = bySort.get(sort);
            if (parts == null)
                return new PartsWithoutPlace(sort, this);
            parts.usedAt = nanoTime();
            return parts;
        }

        /**
         * The next searches look up again what they need.
         */
        private void forgetFoundIfFull()
        {
            long bytes = 0;
            for (PartsWithoutPlace parts : bySort.values())
                bytes += parts.lists == null ? 0 : parts.lists.found.bytes();
            if (bytes <= maxBytesFound)
                return;
            for (PartsWithoutPlace parts : bySort.values())
            {
                if (parts.lists != null)
                    parts.lists = new Lists(parts.lists.onDisk, new Found(), parts.lists.madeAt);
            }
        }

        private synchronized void want(PartsWithoutPlace parts)
        {
            // a search can still hold one that was taken out
            PartsWithoutPlace kept = bySort.computeIfAbsent(parts.sort, key -> new PartsWithoutPlace(key, this));
            kept.usedAt = nanoTime();
            kept.isWanted = !kept.isTooLong;
        }

        /**
         * @return those that have lists and were used lately
         */
        synchronized List<PartsWithoutPlace> used()
        {
            List<PartsWithoutPlace> used = new ArrayList<>();
            long now = nanoTime();
            bySort.values().removeIf(parts -> {
                if (now - parts.usedAt <= MAX_UNUSED_NANOS)
                    return false;
                parts.lists = null;
                return true;
            });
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
            for (PartsWithoutPlace parts : bySort.values())
                parts.lists = null;
            bySort.clear();
        }

        /**
         * Lets {@link #set} find out what goes from now on.
         */
        synchronized void begin()
        {
            goneMeanwhile.clear();
        }

        /**
         * Drops the lists that don't know one of these sstables, unless it has no rows of those that they know. To be called before the result of a compaction takes their place,
         * as it may have purged what they have deleted, and when they are gone.
         *
         * @param gone the segments of them, by their keys, each with the keys of those that it overlaps
         * @return how many kinds have lost their lists
         */
        synchronized int drop(Map<String, Set<String>> gone)
        {
            goneMeanwhile.add(gone);
            int dropped = 0;
            for (PartsWithoutPlace parts : bySort.values())
            {
                if (parts.lists == null || parts.lists.knows(gone.keySet()))
                    continue;
                if (!parts.lists.areChangedBy(gone, null))
                {
                    parts.lists = parts.lists.withoutFound();
                    continue;
                }
                parts.lists = null;
                parts.isWanted = true;
                dropped++;
            }
            return dropped;
        }

        /**
         * Sets lists that were made since {@link #begin}, unless an sstable that they don't know has gone since, or the kind was taken out.
         *
         * @param before what they were made from
         */
        synchronized void set(PartsWithoutPlace parts, @Nullable Lists before, Lists lists)
        {
            if (!bySort.containsValue(parts))
                return;
            boolean areAllKnown = true;
            for (Map<String, Set<String>> gone : goneMeanwhile)
            {
                if (lists.areChangedBy(gone, before))
                {
                    parts.lists = null;
                    return;
                }
                areAllKnown &= lists.knows(gone.keySet()) || before != null && before.knows(gone.keySet());
            }
            parts.lists = areAllKnown ? lists : lists.withoutFound();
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
        /** Not changed once it is here. */
        private static final class State
        {
            /** Ascending. */
            private final int[] rows;
            /** For the ranges of a search, up to where it has looked. */
            private final Map<List<AbstractBounds<PartitionPosition>>, Integer> ends;
            /** For a filter, as a row can have all else that it needs in one segment, whose list doesn't have it then. */
            private final PartsOnDisk onDisk;

            private State(int[] rows, Map<List<AbstractBounds<PartitionPosition>>, Integer> ends, PartsOnDisk onDisk)
            {
                this.rows = rows;
                this.ends = ends;
                this.onDisk = onDisk;
            }
        }

        private volatile State state;

        private InMemory(State state)
        {
            this.state = state;
        }

        int end(List<AbstractBounds<PartitionPosition>> ranges)
        {
            return state.ends.getOrDefault(ranges, 0);
        }

        /**
         * A search with the lists before can still add rows to this one, by what its older view has. A flush doesn't wait for it.
         */
        private InMemory copy()
        {
            return new InMemory(state);
        }

        /**
         * To be called with the lock of this one.
         *
         * @param onDisk the parts of all rows, not to be changed any more
         */
        void add(int[] added, PartsOnDisk onDisk, List<AbstractBounds<PartitionPosition>> ranges, int end)
        {
            Map<List<AbstractBounds<PartitionPosition>>, Integer> ends = lastUsed();
            ends.putAll(state.ends);
            ends.put(ranges, end);
            state = new State(merge(state.rows, added), ends, onDisk);
        }

        /**
         * To be called with the lock of this one.
         */
        void set(PartsOnDisk onDisk)
        {
            state = new State(state.rows, state.ends, onDisk);
        }

        int[] rows()
        {
            return state.rows;
        }

        /**
         * @return not to be changed
         */
        PartsOnDisk onDisk()
        {
            return state.onDisk;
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
     * The parts that some rows of a source have in the segments.
     */
    static final class PartsOnDisk
    {
        /** By {@link SSTableSegment#key}. */
        private final Map<String, int[]> parts = new HashMap<>();
        private long count;

        long count()
        {
            return count;
        }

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

        PartsOnDisk copy()
        {
            PartsOnDisk copy = new PartsOnDisk();
            copy.parts.putAll(parts);
            copy.count = count;
            return copy;
        }

        /**
         * @param added ascending
         */
        void add(SSTableSegment segment, int[] added)
        {
            int before = of(segment).length;
            parts.merge(segment.key(), added, PartsWithoutPlace::merge);
            count += of(segment).length - before;
        }
    }

    /**
     * The rows of a source that can take a value away from others, up to a row, and their parts in the segments of the lists.
     */
    static final class Changes
    {
        final IntArrayList rows = new IntArrayList();
        int end;
        final PartsOnDisk onDisk = new PartsOnDisk();
    }

    /**
     * What is known with some sstables.
     */
    static final class Lists
    {
        /** For each segment, by its {@link SSTableSegment#key}, the first row of each run of the parts and the one after its last. */
        private final Map<String, int[]> onDisk;
        private final Found found;
        /** A search whose view is older doesn't know all that the lists do. */
        final long madeAt;
        private final long countOnDisk;

        Lists(Map<String, int[]> onDisk)
        {
            this(onDisk, new Found(), nanoTime());
        }

        private Lists(Map<String, int[]> onDisk, Found found, long madeAt)
        {
            this.onDisk = onDisk;
            this.found = found;
            this.madeAt = madeAt;
            long count = 0;
            for (int[] runs : onDisk.values())
                count += runs.length;
            this.countOnDisk = count;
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

        boolean knows(Set<String> segments)
        {
            return onDisk.keySet().containsAll(segments);
        }

        /**
         * @param gone as for {@link Cache#drop}
         * @param before other lists that can know them
         * @return whether one of them that isn't known can have had a part of a row in these
         */
        private boolean areChangedBy(Map<String, Set<String>> gone, @Nullable Lists before)
        {
            for (Map.Entry<String, Set<String>> segment : gone.entrySet())
            {
                if (onDisk.containsKey(segment.getKey()) || before != null && before.onDisk.containsKey(segment.getKey()))
                    continue;
                if (!Collections.disjoint(segment.getValue(), onDisk.keySet()))
                    return true;
            }
            return false;
        }

        /**
         * What searches have found can rest on a part in an sstable that the lists don't know, so it is wrong once a compaction has purged that.
         *
         * @return these without it
         */
        Lists withoutFound()
        {
            return new Lists(onDisk, new Found(), nanoTime());
        }

        /**
         * @param onDisk of segments with the same data
         */
        Lists withSame(Map<String, int[]> onDisk)
        {
            return new Lists(onDisk, found, madeAt);
        }

        /**
         * @param onDisk with those of other segments, which can have deleted what the memtables had a part of
         * @param kept the shards for which that doesn't matter
         */
        Lists with(Map<String, int[]> onDisk, Collection<MemtableDocuments.Shard> kept)
        {
            return new Lists(onDisk, found.of(kept), nanoTime());
        }

        InMemory of(MemtableDocuments.Shard shard)
        {
            return found.inMemory(shard);
        }

        /**
         * @param source a shard, or a segment that is newer than these
         */
        Changes changes(Object source, List<AbstractBounds<PartitionPosition>> ranges)
        {
            return found.changes(source, ranges);
        }

        long bytes()
        {
            return Integer.BYTES * countOnDisk + found.bytes();
        }

        /**
         * @param count how many rows a search has added to what is kept for these
         */
        void addToFound(long count)
        {
            found.count.addAndGet(count);
        }
    }

    /**
     * What searches have found out beside the lists. Lists with the same data share it.
     */
    private static final class Found
    {
        private final Map<MemtableDocuments.Shard, InMemory> inMemory = new WeakHashMap<>();
        /** Of the rows that were added, also of those that have lost their place to others. */
        private final AtomicLong count = new AtomicLong();
        /** For a filter, by a shard, or a segment that is newer than the lists. */
        private final Map<Object, Map<List<AbstractBounds<PartitionPosition>>, Changes>> changes = new WeakHashMap<>();

        synchronized Found of(Collection<MemtableDocuments.Shard> shards)
        {
            Found some = new Found();
            for (MemtableDocuments.Shard shard : shards)
            {
                InMemory ofShard = inMemory.get(shard);
                if (ofShard == null)
                    continue;
                InMemory copy = ofShard.copy();
                some.inMemory.put(shard, copy);
                some.count.addAndGet(copy.rows().length + copy.onDisk().count());
            }
            return some;
        }

        long bytes()
        {
            return Integer.BYTES * count.get();
        }

        synchronized InMemory inMemory(MemtableDocuments.Shard shard)
        {
            return inMemory.computeIfAbsent(shard, key -> new InMemory(new InMemory.State(NONE, Collections.emptyMap(), new PartsOnDisk())));
        }

        synchronized Changes changes(Object source, List<AbstractBounds<PartitionPosition>> ranges)
        {
            return changes.computeIfAbsent(source, key -> lastUsed()).computeIfAbsent(ranges, key -> new Changes());
        }
    }

    private static final int[] NONE = new int[0];

    final Sort sort;
    private final Cache cache;
    private volatile long usedAt;
    @Nullable
    private volatile Lists lists;
    private volatile boolean isTooLong;
    private volatile boolean isWanted;

    private PartsWithoutPlace(Sort sort, Cache cache)
    {
        this.sort = sort;
        this.cache = cache;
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
        cache.want(this);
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
        if (without.length == 0)
            return runs;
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
