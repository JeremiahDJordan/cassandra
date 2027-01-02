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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;

import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.IntIntHashMap;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.json.JsonIndexView.Segment;
import org.apache.cassandra.index.sai.json.JsonIndexView.Shard;
import org.apache.cassandra.index.sai.json.JsonIndexView.Source;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * What is left of each row in one view, after every pair of sources has been compared.
 * No mark learned from a read is used here. The end published by MemorySegment.add includes the
 * key, version and postings, so that even a view taken before markReplaced sees one whole change.
 */
final class ComparedRows
{
    /** Of the memtables, that are looked up in the segments together. */
    private static final int LOOK_UPS_AT_ONCE = 4096;

    private static final int[] NONE = new int[0];
    private final JsonIndexView view;
    private final Map<Source, Part> parts = new IdentityHashMap<>();

    private ComparedRows(JsonIndexView view)
    {
        this.view = view;
    }

    boolean replaced(Source source, int row)
    {
        return parts.get(source).replaced(row);
    }

    /**
     * For merged documents.
     *
     * @param others which other sources count
     * @return the rows of which a memtable has another part, or one of a memtable of which another source has one, {@code null} if there are none
     */
    @Nullable
    List<SharedInMemory.Rows> sharedWithMemtables(Source source, Predicate<Source> others)
    {
        Part part = parts.get(source);
        List<SharedInMemory.Rows> shared = new ArrayList<>(part.shared.size());
        for (int i = 0; i < part.shared.size(); i++)
        {
            if (others.test(part.sharedWith.get(i)) && !part.shared.get(i).isEmpty())
                shared.add(part.shared.get(i));
        }
        return shared.isEmpty() ? null : shared;
    }

    int[] dividedRows(Source source)
    {
        return parts.get(source).withDivisions().rows;
    }

    /** Parallel to dividedRows. Numbers are local to this view. */
    int[] groups(Source source)
    {
        return parts.get(source).withDivisions().groups;
    }

    interface ExtraRows
    {
        int[] rows(Source source);
    }

    RowsToRead forCount(ExtraRows extra, SearchLimit work) throws IOException
    {
        return new RowsToRead(extra, work, true);
    }

    /** A document can win a tie only if it is one of the surviving versions. Look up tied keys as the scan finds them. */
    RowsToRead forMatches(ExtraRows extra, SearchLimit work) throws IOException
    {
        return new RowsToRead(extra, work, false);
    }

    final class RowsToRead
    {
        private final TreeSet<RowKey> keys = new TreeSet<>();
        private final Map<Source, SparseFixedBitSet> excluded = new IdentityHashMap<>();
        private long bytes;

        private RowsToRead(ExtraRows extra, SearchLimit work, boolean allDivisions) throws IOException
        {
            // A divided row can contribute cells even if its own version does not match. A replaced document cannot.
            for (Source source : parts.keySet())
            {
                for (int row : extra.rows(source))
                {
                    if (row < parts.get(source).end && (allDivisions || !replaced(source, row)))
                        add(source, row, work);
                }
            }
            if (!keys.isEmpty())
            {
                for (Segment segment : view.segments())
                {
                    for (RowKey key : keys)
                    {
                        work.spend(SearchSteps.LOOKUP_IN_ORDER);
                        int row = segment.find(key);
                        if (row >= 0)
                            exclude(segment, row, work);
                    }
                }
                for (Shard shard : view.shards())
                {
                    for (RowKey key : keys)
                    {
                        if (!shard.documents.bounds.contains(key.partitionKey))
                            continue;
                        work.spend(SearchSteps.LOOKUP_IN_MEMORY);
                        // Versions that were never the newest are already marked.
                        for (int row = shard.documents.lastRow(key); row >= 0; row = shard.documents.previousVersion(row))
                        {
                            work.spend(SearchSteps.ENTRY_OF_SEVERAL);
                            if (row < shard.end)
                                exclude(shard, row, work);
                        }
                    }
                }
            }
            if (!allDivisions)
                return;
            for (Source source : parts.keySet())
            {
                // The group numbers are not needed. Only check ties in the requested ranges.
                int[] rows = parts.get(source).rows;
                if (rows.length == 0)
                    continue;
                if (source instanceof Segment)
                {
                    int[] runs = ((Segment) source).rowsIn(work);
                    for (int i = 0; i < runs.length; i += 2)
                    {
                        int start = Arrays.binarySearch(rows, runs[i]);
                        for (int n = start >= 0 ? start : ~start; n < rows.length && rows[n] < runs[i + 1]; n++)
                            divide(source, rows[n], work);
                    }
                }
                else
                {
                    for (int row : rows)
                        divide(source, row, work);
                }
            }
        }

        boolean hasDivisions(Source source)
        {
            return parts.get(source).rows.length != 0;
        }

        boolean readIfDivided(Source source, int row, SearchLimit work) throws IOException
        {
            if (Arrays.binarySearch(parts.get(source).rows, row) < 0)
                return false;
            add(source, row, work);
            return true;
        }

        private void divide(Source source, int row, SearchLimit work) throws IOException
        {
            if (!replaced(source, row))
            {
                exclude(source, row, work);
                add(source, row, work);
            }
        }

        private void add(Source source, int row, SearchLimit work) throws IOException
        {
            work.spend(SearchSteps.LOOKUP_IN_ORDER);
            RowKey key = source instanceof Segment ? ((Segment) source).rowKey(row) : ((Shard) source).documents.rowKey(row);
            if (view.isInRanges(key.partitionKey) && !keys.contains(key))
            {
                bytes += 192L + key.partitionKey.getKey().remaining();
                work.hold(view, this, bytes);
                keys.add(key);
            }
        }

        private void exclude(Source source, int row, SearchLimit work)
        {
            SparseFixedBitSet rows = excluded.get(source);
            if (rows == null)
            {
                rows = mask(parts.get(source).end, work, this, source);
                excluded.put(source, rows);
            }
            rows.set(row);
        }

        boolean excludes(Source source, int row)
        {
            SparseFixedBitSet rows = excluded.get(source);
            return replaced(source, row) || rows != null && rows.get(row);
        }

        /** A mask takes a word for every 64 rows. Without one, each hit needs a lookup in each table of marks. */
        boolean useLookups(Source source, double hits)
        {
            Part part = parts.get(source);
            int probes = 0;
            for (Prefix prefix = part.prefixes; prefix != null; prefix = prefix.next)
                probes += 2; // A miss in a half-full linear probing table takes about two probes.
            if (part.base != null && part.base.replaced != null && excluded.containsKey(source))
                probes += 2;
            return probes > 0 && hits * probes * Long.SIZE <= part.end;
        }

        /** When the only marks are from one memtable, its shards have disjoint keys. */
        int countAll(Segment segment, SearchLimit work)
        {
            Part part = parts.get(segment);
            List<Shard> shards = view.shards();
            if (part.prefixes == null || part.base.replaced != null || excluded.containsKey(segment) ||
                shards.get(0).memtable != shards.get(shards.size() - 1).memtable)
                return -1;
            int count = part.end;
            for (Prefix prefix = part.prefixes; prefix != null; prefix = prefix.next)
                count -= prefix.marks.include(null, prefix.end, work);
            return count;
        }

        /** For a scan, combine all the marks once. A null result leaves a whole list to be counted from its header. */
        @Nullable
        BitSet maskFor(Source source, SearchLimit work) throws IOException
        {
            Part part = parts.get(source);
            SparseFixedBitSet disk = part.base == null ? null : part.base.replaced;
            SparseFixedBitSet extra = excluded.get(source);
            if (part.prefixes == null && (disk == null || extra == null))
                return disk == null ? extra : disk;
            work.hold(source, this, 128L + part.end / 8);
            FixedBitSet rows = new FixedBitSet(part.end);
            if (disk != null)
                rows.or(new BitSetIterator(disk, 0));
            if (extra != null)
                rows.or(new BitSetIterator(extra, 0));
            for (Prefix prefix = part.prefixes; prefix != null; prefix = prefix.next)
                prefix.marks.include(rows, prefix.end, work);
            return rows;
        }

        Iterator<RowKey> keys()
        {
            return keys.iterator();
        }
    }

    /** Only the first search of a new set of sstables takes this lock. A waiter has its own deadline. */
    static final class Comparisons
    {
        private final ReentrantLock lock = new ReentrantLock();
        /** For searches that compare the rows of memtables with segments, as several would look up the same ones. In turns, as one can need many rounds. The background doesn't take it. */
        private final ReentrantLock comparingMemtables = new ReentrantLock(true);
        private final VersionRule rule;

        Comparisons(VersionRule rule)
        {
            this.rule = rule;
        }

        @Nullable
        ComparedRows compare(JsonIndexView view, SSTableSegments.Snapshot snapshot, VersionPairs.Budget budget) throws IOException
        {
            SearchLimit work = budget.work;
            work.spend(0);
            List<Segment> segments = view.segments();
            OnDisk disk = snapshot.compared;
            if (disk == null)
            {
                disk = compare(snapshot, segments, budget);
                if (disk == null)
                    return null;
            }
            if (!disk.canUse(segments))
                return null;
            ComparedRows result = new ComparedRows(view);
            return result.compare(disk, rule, budget, comparingMemtables) ? result : null;
        }

        /**
         * For merged documents, whose segments {@link SharedRows} has compared.
         *
         * @return what the memtables of the view share with each other and with the segments, {@code null} if a row couldn't be added to the index
         */
        @Nullable
        ComparedRows compareMemtables(JsonIndexView view, boolean isOfSearch, SearchLimit work) throws IOException
        {
            ComparedRows result = new ComparedRows(view);
            return result.compare(OnDisk.EMPTY, rule, new VersionPairs.Budget(work, Long.MAX_VALUE), isOfSearch ? comparingMemtables : null) ? result : null;
        }

        @Nullable
        private OnDisk compare(SSTableSegments.Snapshot snapshot, List<Segment> segments, VersionPairs.Budget budget) throws IOException
        {
            SearchLimit work = budget.work;
            if (segments.isEmpty())
                return OnDisk.EMPTY;
            if (!budget.enter(lock))
                return null;
            try
            {
                OnDisk disk = snapshot.compared;
                if (disk != null)
                    return disk;
                disk = new OnDisk();
                if (!disk.compare(snapshot.all(), rule, budget))
                    return null;
                snapshot.compared = disk;
                return disk;
            }
            finally
            {
                lock.unlock();
            }
        }
    }

    /** All segments in the snapshot, shared by views of different ranges. */
    static final class OnDisk
    {
        static final OnDisk EMPTY = new OnDisk();
        private final Map<SSTableSegment, Part> parts = new IdentityHashMap<>();
        private final List<SSTableSegment> unsafe = new ArrayList<>();
        private int groupCount;

        boolean canUse(List<Segment> segments)
        {
            for (int i = 0; i < unsafe.size(); i += 2)
            {
                boolean first = false;
                boolean second = false;
                for (Segment segment : segments)
                {
                    first |= segment.segment == unsafe.get(i);
                    second |= segment.segment == unsafe.get(i + 1);
                }
                if (first && second)
                    return false;
            }
            return true;
        }

        boolean compare(List<SSTableSegment> segments, VersionRule rule, VersionPairs.Budget budget) throws IOException
        {
            SearchLimit work = budget.work;
            Groups groups = new Groups(work, 0);
            for (SSTableSegment segment : segments)
                parts.put(segment, new Part(groups, segment.keys.rowCount(), null));
            List<Runnable> replacements = new ArrayList<>();
            List<Runnable> divisions = new ArrayList<>();
            for (int i = 0; i < segments.size(); i++)
            {
                SSTableSegment a = segments.get(i);
                for (int j = i + 1; j < segments.size(); j++)
                {
                    work.spend(SearchSteps.ENTRY_OF_SEVERAL);
                    SSTableSegment b = segments.get(j);
                    if (!a.overlaps(b))
                        continue;
                    boolean smaller = a.keys.rowCount() < b.keys.rowCount() || a.keys.rowCount() == b.keys.rowCount() && a.id().compareTo(b.id()) < 0;
                    SSTableSegment first = smaller ? a : b;
                    SSTableSegment second = smaller ? b : a;
                    VersionPairs pair = first.versionsWith(second);
                    if (!pair.compare(first, second, rule, budget))
                        return false;
                    // An output opened early can have dropped a deletion before the losing document arrived.
                    if (pair.first.deleted && !first.canBeReplacedBy(second) || pair.second.deleted && !second.canBeReplacedBy(first))
                    {
                        unsafe.add(first);
                        unsafe.add(second);
                        continue;
                    }
                    Part left = parts.get(first);
                    Part right = parts.get(second);
                    if (pair.first.replaced != SSTableSegment.NO_ROWS)
                        replacements.add(() -> left.replace(pair.first.replaced));
                    if (pair.second.replaced != SSTableSegment.NO_ROWS)
                        replacements.add(() -> right.replace(pair.second.replaced));
                    if (!pair.first.divided.isEmpty())
                        divisions.add(() -> left.divide(pair.first.divided, right, pair.second.divided));
                }
            }
            // Combine the masks only when no pair has to wait for the next count.
            for (Runnable replacement : replacements)
                replacement.run();
            // A third segment can have replaced one or both sides of any division.
            for (Runnable division : divisions)
                division.run();
            for (Part part : parts.values())
                part.finish();
            groupCount = groups.count;
            return true;
        }
    }

    private boolean compare(OnDisk disk, VersionRule rule, VersionPairs.Budget budget, @Nullable ReentrantLock comparingMemtables) throws IOException
    {
        SearchLimit work = budget.work;
        Groups groups = new Groups(work, disk.groupCount);
        for (Segment segment : view.segments())
            parts.put(segment, new Part(groups, segment.rowCount(), disk.parts.get(segment.segment)));
        List<Runnable> divisions = new ArrayList<>();
        List<Shard> shards = view.shards();
        List<VersionPairs.RowsInSegment> compared = compareWithSegments(rule, budget, comparingMemtables);
        if (compared == null)
            return false;
        int number = 0;
        int earlier = 0;
        for (int i = 0; i < shards.size(); i++)
        {
            Shard shard = shards.get(i);
            if (shard.documents.position == 0)
                earlier = i;
            parts.put(shard, new Part(groups, shard.end, null));
            if (shard.end == 0)
                continue;
            for (; number < compared.size() && compared.get(number).shard == shard; number++)
            {
                VersionPairs.RowsInSegment ofSegment = compared.get(number);
                if (ofSegment.pair.deletedBefore(shard.end) && ofSegment.segment.mayHavePurgedDeletions())
                    return false;
                if (!apply(ofSegment.pair, shard, ofSegment.segment, divisions, work))
                    return false;
            }
            for (int j = 0; j < earlier; j++)
            {
                Shard old = shards.get(j);
                // what isn't kept is only for a search, and for the shards that it looks at
                if (!old.isFinal() && (comparingMemtables == null || !view.canHaveRowsIn(shard.documents.bounds)))
                    continue;
                if (old.end != 0 && shard.overlaps(old) && !compare(shard, old, old.documents, rule, budget, divisions))
                    return false;
            }
            // the last document of a key has all that the shard has of the row, and searches leave out the others
            if (!shard.documents.areMerged() && !compare(shard, shard, shard.documents, rule, budget, divisions))
                return false;
        }
        for (Runnable division : divisions)
            division.run();
        for (Part part : parts.values())
            if (part.added != null)
                part.finish();
        return true;
    }

    /**
     * Compares the rows of all shards with the segments that weren't yet.
     *
     * @return the pairs in the order of the shards, or {@code null} if that isn't possible now
     */
    @Nullable
    private List<VersionPairs.RowsInSegment> compareWithSegments(VersionRule rule, VersionPairs.Budget budget, @Nullable ReentrantLock comparing) throws IOException
    {
        List<VersionPairs.RowsInSegment> pairs = new ArrayList<>();
        for (Shard shard : view.shards())
        {
            for (Segment segment : view.segments())
            {
                if (shard.end > 0 && segment.segment.overlaps(shard.documents.bounds))
                    pairs.add(new VersionPairs.RowsInSegment(shard, segment, shard.comparison(segment, segment.segment.descriptor)));
            }
        }
        for (int i = 0; i < pairs.size(); )
        {
            if (pairs.get(i).isCompared())
            {
                i++;
                continue;
            }
            if (comparing != null && !budget.enter(comparing))
                return null;
            try
            {
                if (!compareNextRows(pairs.subList(i, pairs.size()), rule, budget))
                    return null;
            }
            finally
            {
                budget.work.release(this, view);
                if (comparing != null)
                    comparing.unlock();
            }
        }
        return pairs;
    }

    private boolean compareNextRows(List<VersionPairs.RowsInSegment> pairs, VersionRule rule, VersionPairs.Budget budget) throws IOException
    {
        int rowsLeft = budget.rows(Integer.MAX_VALUE, view.documents().areMerged() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP);
        List<VersionPairs.RowsInSegment> next = new ArrayList<>();
        int size = 0;
        for (int i = 0; i < pairs.size() && size < LOOK_UPS_AT_ONCE && rowsLeft > 0; i++)
        {
            VersionPairs.RowsInSegment pair = pairs.get(i);
            if (pair.isCompared())
                continue;
            budget.work.spend(0);
            VersionPairs.RowsInSegment rows = new VersionPairs.RowsInSegment(pair.shard, pair.segment, pair.pair);
            // what is done isn't lost with the search if each round is short
            rows.take(Math.min(rowsLeft, LOOK_UPS_AT_ONCE), LOOK_UPS_AT_ONCE - size);
            next.add(rows);
            rowsLeft -= rows.rows();
            size += rows.lookUps();
        }
        budget.work.hold(this, view, (long) (VersionPairs.RowsInSegment.BYTES_OF_A_ROW + 2 * Integer.BYTES) * size);
        int[] numbers = new int[size];
        int[] places = new int[size];
        for (int i = 0, place = 0; place < next.size(); place++)
        {
            next.get(place).allocate();
            for (int lookUp = 0; lookUp < next.get(place).lookUps(); lookUp++)
            {
                places[i] = place;
                numbers[i++] = lookUp;
            }
        }
        view.lookUp(size, i -> next.get(places[i]).find(numbers[i]), budget.work);
        for (VersionPairs.RowsInSegment rows : next)
        {
            if (!rows.pair.compare(rows.shard, rows.segment, rows, rule, budget))
                return false;
        }
        return true;
    }

    private boolean compare(Shard shard, Source source, Object key, VersionRule rule, VersionPairs.Budget budget, List<Runnable> divisions) throws IOException
    {
        SearchLimit work = budget.work;
        VersionPairs.InMemory pair = shard.comparison(source, key);
        if (!pair.compare(shard, source, null, rule, budget))
            return false;
        return apply(pair, shard, source, divisions, work);
    }

    private boolean apply(VersionPairs.InMemory pair, Shard shard, Source source, List<Runnable> divisions, SearchLimit work)
    {
        Part left = parts.get(shard);
        Part right = parts.get(source);
        if (!pair.apply(shard.end, left, right))
            return false;
        left.sharesWith(source);
        right.sharesWith(shard);
        if (pair.hasDivisions())
            divisions.add(() -> pair.divide(shard.end, left, right, work));
        return true;
    }

    private static final class Prefix
    {
        final VersionPairs.Marks marks;
        final int end;
        final Prefix next;

        Prefix(VersionPairs.Marks marks, int end, Prefix next)
        {
            this.marks = marks;
            this.end = end;
            this.next = next;
        }
    }

    private static SparseFixedBitSet mask(int end, SearchLimit work, Object owner, Object part)
    {
        work.hold(owner, part, 512L + end / 4);
        return new SparseFixedBitSet(end);
    }

    private static final class Groups
    {
        final SearchLimit work;
        int count;

        Groups(SearchLimit work, int count)
        {
            this.work = work;
            this.count = count;
        }
    }

    static final class Part
    {
        private Groups numbers;
        private final int end;
        private final Part base;
        private SparseFixedBitSet replaced;
        private Prefix prefixes;
        final List<SharedInMemory.Rows> shared = new ArrayList<>();
        /** The other source of each. */
        private final List<Source> sharedWith = new ArrayList<>();
        private IntIntHashMap added;
        private int[] rows = NONE;
        private int[] groups = NONE;

        Part(Groups numbers, int end, @Nullable Part base)
        {
            this.numbers = numbers;
            this.end = end;
            this.base = base;
            if (base != null)
            {
                rows = base.rows;
                groups = base.groups;
            }
        }

        private void sharesWith(Source other)
        {
            while (sharedWith.size() < shared.size())
                sharedWith.add(other);
        }

        boolean replaced(int row)
        {
            for (Prefix prefix = prefixes; prefix != null; prefix = prefix.next)
            {
                if (prefix.marks.contains(row, prefix.end))
                    return true;
            }
            return replaced != null && replaced.get(row) || base != null && base.replaced(row);
        }

        void include(VersionPairs.Marks marks, int end)
        {
            prefixes = new Prefix(marks, end, prefixes);
        }

        void replace(int row)
        {
            if (replaced == null)
                replaced = mask(end, numbers.work, this, this);
            replaced.set(row);
        }

        void replace(SparseFixedBitSet other)
        {
            BitSetIterator iterator = new BitSetIterator(other, 0);
            for (int row = iterator.nextDoc(); row != DocIdSetIterator.NO_MORE_DOCS; row = iterator.nextDoc())
            {
                numbers.work.spend(SearchSteps.ENTRY);
                replace(row);
            }
        }

        void divide(IntArrayList rows, Part other, IntArrayList others)
        {
            for (int i = 0; i < rows.size(); i++)
            {
                numbers.work.spend(SearchSteps.ENTRY_OF_SEVERAL);
                divide(rows.get(i), other, others.get(i));
            }
        }

        void divide(int row, Part other, int that)
        {
            if (replaced(row) || other.replaced(that))
                return;
            int first = group(row);
            int second = other.group(that);
            int group = first != 0 ? first : second != 0 ? second : ++numbers.count;
            if (first == 0)
                assign(row, group);
            if (second == 0)
                other.assign(that, group);
        }

        private int group(int row)
        {
            int i = Arrays.binarySearch(rows, row);
            return i >= 0 ? groups[i] : added == null ? 0 : added.get(row);
        }

        private void assign(int row, int group)
        {
            if (added == null)
                added = new IntIntHashMap();
            if ((added.size() & 255) == 0)
                numbers.work.hold(this, added, 48L * (added.size() + 256));
            added.put(row, group);
        }

        Part withDivisions()
        {
            if (numbers != null)
                finish();
            return this;
        }

        private boolean lostDivision()
        {
            if (prefixes == null)
                return false;
            for (int row : rows)
            {
                numbers.work.spend(SearchSteps.ENTRY);
                if (replaced(row))
                    return true;
            }
            return false;
        }

        void finish()
        {
            if (added != null || lostDivision())
            {
                int count = rows.length + (added == null ? 0 : added.size());
                numbers.work.hold(this, numbers, 12L * count);
                int[] all = added == null ? new int[0] : added.keys().toArray();
                int size = all.length;
                all = Arrays.copyOf(all, count);
                for (int row : rows)
                {
                    numbers.work.spend(SearchSteps.ENTRY);
                    if (!replaced(row))
                        all[size++] = row;
                }
                Arrays.sort(all, 0, size);
                int[] assigned = new int[size];
                for (int i = 0; i < size; i++)
                {
                    numbers.work.spend(SearchSteps.ENTRY_OF_SEVERAL);
                    assigned[i] = group(all[i]);
                }
                rows = size == all.length ? all : Arrays.copyOf(all, size);
                groups = assigned;
                if (added != null)
                    numbers.work.release(this, added);
                added = null;
            }
            numbers = null;
        }
    }
}
