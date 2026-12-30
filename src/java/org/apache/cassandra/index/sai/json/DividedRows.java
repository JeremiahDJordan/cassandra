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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.LongArrayList;
import com.carrotsearch.hppc.LongHashSet;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.primitives.Ints;

import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.TableRows;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tracing.Tracing;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * The rows that have documents in several sources of a view, each with a part of the row, for a search with some conditions. A row can match conditions that no
 * single part of it matches, so those that may match are found by the keys that match each condition in any source. The read of the row decides.
 */
final class DividedRows
{
    /** A condition that matches more than one row of so many in a source is left to the read, as finding its rows would take longer than the search. */
    private static final int ROWS_FOR_A_MATCH = 64;
    @VisibleForTesting
    static volatile int minMatches = 4096;
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    private static final int MAX_LOOKUPS_IN_MEMORY = 1000;
    /** Of the parts without a place, for each sort and set of sstables that a node keeps them for. */
    private static final int MAX_BOUNDS_WITHOUT_PLACE = 1 << 20;
    /** About what each match takes until its rows in all sources are found. */
    private static final int BYTES_OF_A_MATCH = 64;
    private static final int BYTES_OF_A_KEY = 200;

    /**
     * Parts of rows that match a condition, by the tokens of their keys. Two keys with the same token only make each other a candidate.
     */
    private static final class Matches
    {
        private final LongArrayList tokens = new LongArrayList();
        /** The position of the source above the row in it. */
        private final LongArrayList places = new LongArrayList();

        private void add(long token, long place)
        {
            tokens.add(token);
            places.add(place);
        }

        private void addAll(Matches others)
        {
            tokens.addAll(others.tokens);
            places.addAll(others.places);
        }

        private void retain(LongHashSet wanted)
        {
            int size = 0;
            for (int i = 0; i < tokens.size(); i++)
            {
                if (!wanted.contains(tokens.get(i)))
                    continue;
                tokens.set(size, tokens.get(i));
                places.set(size++, places.get(i));
            }
            tokens.resize(size);
            places.resize(size);
        }
    }

    private interface IOConsumer
    {
        void accept(int row) throws IOException;
    }

    interface RowConsumer
    {
        void accept(JsonIndexView.Source source, int row) throws IOException;
    }

    private final JsonIndexView view;
    private final ComparedRows compared;
    private final List<JsonIndexView.Source> sources;
    private final SearchLimit work;
    /** For each source the rows with a part in a memtable, {@code null} if there are none. */
    private final List<List<SharedInMemory.Rows>> inMemory;
    /** For each segment whether it shares rows with another one. */
    private final boolean[] isShared;
    private final boolean isEmpty;
    /** For each source the rows that may match, ascending, or {@code null} for all that are divided. */
    @Nullable
    private final int[][] candidates;
    /** The memory of what is held only until some rows are found is counted for it. */
    private final Object temporary = new Object();
    /** For paths the conditions that a part has a value there and that it can take one away. */
    private final Map<List<String>, List<SegmentCondition>> conditionsOfValues = new HashMap<>();
    /** The rows of each shard that match such a condition, which are asked for with a few keys at a time. */
    private final Map<SegmentCondition, RowSet[]> matchingInMemory = new IdentityHashMap<>();
    private long bytesInMemory;
    /** The rows that {@link #forEachWithoutPlace} has given, whose parts have no other place. */
    private final Set<RowKey> given = new HashSet<>();

    /**
     * @param view with {@link JsonIndexView#dividedRows}
     */
    DividedRows(JsonIndexView view, List<SegmentCondition> conditions, SearchLimit work) throws IOException
    {
        this.view = view;
        this.work = work;
        this.compared = view.dividedRows();
        this.sources = new ArrayList<>(view.segments());
        sources.addAll(view.shards());
        inMemory = new ArrayList<>(sources.size());
        isShared = new boolean[sources.size()];
        boolean hasRows = false;
        for (int i = 0; i < sources.size(); i++)
        {
            inMemory.add(compared.sharedWithMemtables(sources.get(i)));
            isShared[i] = i < view.segments().size() && !view.sharedRows().isEmpty(view.segments().get(i).segment);
            hasRows |= hasRows(i);
        }
        isEmpty = !hasRows;
        Matches matches = isEmpty ? null : matchAll(conditions);
        candidates = matches == null ? null : inAllSources(matches);
        work.release(temporary);
        long rows = 0;
        for (int i = 0; candidates != null && i < candidates.length; i++)
            rows += candidates[i].length;
        // with the bounds of their runs
        work.hold(this, temporary, 3L * Integer.BYTES * rows);
        if (!isEmpty)
            Tracing.trace("{} rows with columns in several SSTables or memtables can match", candidates == null ? "All" : rows);
    }

    /**
     * @return at least as many as there are
     */
    private long countInMemory(int source)
    {
        long count = 0;
        if (inMemory.get(source) != null)
        {
            for (SharedInMemory.Rows rows : inMemory.get(source))
                count += rows.count();
        }
        return count;
    }

    private boolean hasRows(int source)
    {
        return inMemory.get(source) != null || isShared[source];
    }

    /**
     * The divided rows of a source, for one walk from the first to the last.
     */
    private final class Walk implements Closeable
    {
        @Nullable
        private final SharedInMemory.Walk inMemory;
        @Nullable
        private SharedRows.Reader onDisk;

        private int asked;

        private Walk(int source) throws IOException
        {
            inMemory = DividedRows.this.inMemory.get(source) == null ? null : new SharedInMemory.Walk(DividedRows.this.inMemory.get(source));
            onDisk = isShared[source] ? view.sharedRows().open(view.segments().get(source).segment) : null;
        }

        private boolean contains(int row) throws IOException
        {
            return firstFrom(row) == row;
        }

        /**
         * @return the first one that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        private int firstFrom(int row) throws IOException
        {
            if ((++asked & ROWS_BETWEEN_CHECKS - 1) == 0)
                work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ENTRY);
            int first = inMemory == null ? DocIdSetIterator.NO_MORE_DOCS : inMemory.firstFrom(row);
            return onDisk == null ? first : Math.min(first, onDisk.firstFrom(row));
        }

        @Override
        public void close()
        {
            if (onDisk != null)
                onDisk.close();
            onDisk = null;
        }
    }

    /**
     * All divided rows of a segment, which are read while a search goes on.
     */
    private final class AllOfSegment implements ListedRows
    {
        private final int source;
        private final int count;
        private Walk walk;
        private int last = -1;
        private int next = -1;

        private AllOfSegment(int source)
        {
            this.source = source;
            JsonIndexView.Segment segment = view.segments().get(source);
            long rows = (isShared[source] ? view.sharedRows().count(segment.segment) : 0) + countInMemory(source);
            this.count = (int) Math.min(rows, segment.rowCount());
        }

        @Override
        public int count()
        {
            return count;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            if (row > last && row <= next)
                return next;
            if (walk == null || row <= last)
            {
                close();
                walk = new Walk(source);
                view.closeWithThis(this);
            }
            last = row - 1;
            next = walk.firstFrom(row);
            return next;
        }

        @Override
        public void close()
        {
            if (walk == null)
                return;
            walk.close();
            walk = null;
            last = next = -1;
            view.closeNoMore(this);
        }
    }

    boolean isEmpty()
    {
        return isEmpty;
    }

    /**
     * The rows of a segment that have a value at a path in one of their parts, as far as a look-up tells. They are looked for a few at a time while a search goes on.
     */
    private final class WithValue implements ListedRows
    {
        private static final int MAX_ROWS_AT_ONCE = 1024;

        private final JsonIndexView.Segment segment;
        private final String path;
        private final ListedRows divided;
        /** Those with a value from {@link #start} to {@link #end}. */
        private int[] found = new int[0];
        private int start;
        private int end;
        private int rowsAtOnce;

        private WithValue(int source, String path) throws IOException
        {
            this.segment = view.segments().get(source);
            this.path = path;
            this.divided = listed(source);
        }

        @Override
        public int count()
        {
            return divided.count();
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            int from = row;
            while (from != DocIdSetIterator.NO_MORE_DOCS)
            {
                if (from < start || from >= end)
                    search(from);
                int position = Arrays.binarySearch(found, from);
                position = position < 0 ? ~position : position;
                if (position < found.length)
                    return found[position];
                // otherwise it would look up all rows for a few that a search wants, and the read rejects them as well
                if (found.length == 0 && rowsAtOnce == MAX_ROWS_AT_ONCE)
                    break;
                from = end;
            }
            return DocIdSetIterator.NO_MORE_DOCS;
        }

        private void search(int from) throws IOException
        {
            rowsAtOnce = from == end ? Math.min(MAX_ROWS_AT_ONCE, 2 * rowsAtOnce + 1) : 8;
            IntArrayList rows = new IntArrayList();
            int next = divided.firstFrom(from);
            while (next != DocIdSetIterator.NO_MORE_DOCS && rows.size() < rowsAtOnce)
            {
                rows.add(next);
                next = divided.firstFrom(next + 1);
            }
            int[] listed = rows.toArray();
            // a search with a test for each row asks for those again that had none
            if (from != end || found.length > 0)
                start = from;
            found = Arrays.copyOf(listed, keepWithValue(listed, listed.length));
            end = next;
        }

        @Override
        public int filter(int[] rows, int size) throws IOException
        {
            return keepWithValue(rows, divided.filter(rows, size));
        }

        private int keepWithValue(int[] rows, int size) throws IOException
        {
            if (size == 0)
                return 0;
            List<RowKey> keys = new ArrayList<>(size);
            for (int i = 0; i < size; i++)
                keys.add(segment.rowKey(rows[i]));
            BitSet withValue = haveValue(keys, path);
            int kept = 0;
            for (int i = withValue.nextSetBit(0); i >= 0; i = withValue.nextSetBit(i + 1))
                rows[kept++] = rows[i];
            return kept;
        }

        @Override
        public void close()
        {
            divided.close();
        }
    }

    /**
     * @return the condition that no part has a value at the path. A part without one matches a filter for a missing value by itself, and the read would reject it
     */
    SegmentCondition withoutValue(String path) throws IOException
    {
        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, int[]> rows = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (sources.get(source) instanceof JsonIndexView.Segment)
            {
                lists.put(view.segments().get(source).reader, () -> {
                    try
                    {
                        return new WithValue(source, path);
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                });
                continue;
            }
            // all at once, so not too many
            if (countInMemory(source) > MAX_LOOKUPS_IN_MEMORY)
                continue;
            int[] ofShard = candidates == null ? allOfShard(source) : candidates[source];
            List<RowKey> keys = new ArrayList<>(ofShard.length);
            for (int row : ofShard)
                keys.add(sources.get(source).rowKey(row));
            BitSet withValue = haveValue(keys, path);
            IntArrayList found = new IntArrayList();
            for (int n = withValue.nextSetBit(0); n >= 0; n = withValue.nextSetBit(n + 1))
                found.add(ofShard[n]);
            rows.put(view.searchedShard(source - view.segments().size()), found.toArray());
        }
        return SegmentCondition.notRows(lists, rows);
    }

    /**
     * @return the parts of the rows that may match, {@code null} for all
     */
    @Nullable
    private Matches matchAll(List<SegmentCondition> conditions) throws IOException
    {
        Matches all = null;
        for (SegmentCondition condition : conditions)
        {
            Matches matches = matches(condition);
            if (all != null && matches != null)
                all.retain(LongHashSet.from(matches.tokens.toArray()));
            else if (matches != null)
                all = matches;
            if (all != null && all.tokens.isEmpty())
                break;
        }
        return all;
    }

    @Nullable
    private Matches matches(SegmentCondition condition) throws IOException
    {
        if (!condition.isKnownFromParts())
            return null;
        if (condition.isIntersection())
            return matchAll(condition.members());
        Matches any = new Matches();
        if (condition.isUnion())
        {
            for (SegmentCondition member : condition.members())
            {
                Matches matches = matches(member);
                if (matches == null)
                    return null;
                any.addAll(matches);
            }
            return any;
        }
        for (int i = 0; i < sources.size(); i++)
        {
            if (!addMatches(i, condition, any))
                return null;
        }
        return any;
    }

    /**
     * Adds the divided rows of a source that match.
     *
     * @return false if too many rows match
     */
    private boolean addMatches(int source, SegmentCondition condition, Matches matches) throws IOException
    {
        if (!hasRows(source))
            return true;
        if (sources.get(source) instanceof JsonIndexView.Shard)
        {
            RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, work).iterator();
            try (Walk divided = new Walk(source))
            {
                for (int row = found.next(); row != RowIterator.END; row = found.next())
                {
                    if (!divided.contains(row))
                        continue;
                    matches.add(token(source, row), place(source, row));
                    if ((matches.tokens.size() & ROWS_BETWEEN_CHECKS - 1) == 0 && !work.tryHold(temporary, condition, (long) BYTES_OF_A_MATCH * (matches.tokens.size() + ROWS_BETWEEN_CHECKS)))
                        return false;
                }
            }
            return true;
        }

        JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
        int[] ranges = segment.rowsIn(work);
        if (ranges.length == 0)
            return true;
        int limit = Math.max(minMatches, segment.rowCount() / ROWS_FOR_A_MATCH);
        int[] batch = new int[1024];
        IntArrayList rows = new IntArrayList();
        try (ListedRows divided = listed(source); RowSearch search = search(segment, divided, condition, ranges))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
            {
                if (rows.size() + size > limit || !work.tryHold(temporary, condition, (long) BYTES_OF_A_MATCH * (matches.tokens.size() + rows.size() + size)))
                    return false;
                rows.add(batch, 0, size);
            }
        }
        work.spend(SearchSteps.ROW_TESTED * rows.size());
        for (int i = 0; i < rows.size(); i++)
            matches.add(token(source, rows.get(i)), place(source, rows.get(i)));
        return true;
    }

    /**
     * @return the rows of a segment that are divided and can match, as far as that is known
     */
    private ListedRows listed(int source) throws IOException
    {
        return candidates == null ? new AllOfSegment(source) : ListedRows.ofRuns(runs(candidates[source]), view.segments().get(source).rowCount());
    }

    /**
     * Begins with what has fewer rows, as a few divided ones mustn't cost a walk through all that match, or the other way round.
     */
    private RowSearch search(JsonIndexView.Segment segment, ListedRows divided, SegmentCondition condition, int[] ranges) throws IOException
    {
        // a condition that is only such a list stands for the ranges themselves
        SegmentCondition isDivided = SegmentCondition.union(List.of(SegmentCondition.rows(Collections.singletonMap(segment.reader, () -> divided), Collections.emptyMap())));
        return RowSearch.open(segment.reader, segment, List.of(isDivided, condition), ranges, true, work);
    }

    private static long place(int source, int row)
    {
        return (long) source << 32 | row;
    }

    /**
     * @return the rows of each source with the keys of the parts
     */
    private int[][] inAllSources(Matches matches) throws IOException
    {
        // each key once, in the order of the segments
        long[][] byToken = new long[matches.tokens.size()][];
        for (int i = 0; i < byToken.length; i++)
            byToken[i] = new long[]{ matches.tokens.get(i), matches.places.get(i) };
        Arrays.sort(byToken, (left, right) -> Long.compare(left[0], right[0]));
        IntArrayList[] rows = new IntArrayList[sources.size()];
        List<RowKey> ofToken = new ArrayList<>();
        int size = 0;
        for (int i = 0; i < byToken.length; i++)
        {
            if (i == 0 || byToken[i][0] != byToken[i - 1][0])
                ofToken.clear();
            RowKey key = sources.get((int) (byToken[i][1] >>> 32)).rowKey((int) byToken[i][1]);
            if (ofToken.contains(key))
                continue;
            ofToken.add(key);
            for (int source = 0; source < sources.size(); source++)
            {
                if (!hasRows(source))
                    continue;
                work.spend(source < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
                int row = sources.get(source).find(key);
                if (row < 0)
                    continue;
                if (rows[source] == null)
                    rows[source] = new IntArrayList();
                rows[source].add(row);
                if ((++size & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.hold(temporary, matches, (long) Integer.BYTES * (size + ROWS_BETWEEN_CHECKS) * 2);
            }
        }
        int[][] sorted = new int[sources.size()][];
        for (int source = 0; source < sorted.length; source++)
        {
            sorted[source] = rows[source] == null ? new int[0] : rows[source].toArray();
            // a shard has them in the order of the writes
            Arrays.sort(sorted[source]);
        }
        return sorted;
    }

    /**
     * @return a condition that the rows that may match do in each source
     */
    SegmentCondition asCondition() throws IOException
    {
        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, int[]> rows = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (!(sources.get(source) instanceof JsonIndexView.Segment))
            {
                rows.put(view.searchedShard(source - view.segments().size()), candidates == null ? allOfShard(source) : candidates[source]);
                continue;
            }
            JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
            ListedRows known = candidates == null ? null : listed(source);
            lists.put(segment.reader, () -> known != null ? known : new AllOfSegment(source));
        }
        return SegmentCondition.rows(lists, rows);
    }

    private int[] allOfShard(int source) throws IOException
    {
        work.hold(this, sources.get(source), Integer.BYTES * countInMemory(source));
        IntArrayList rows = new IntArrayList();
        try (Walk divided = new Walk(source))
        {
            for (int row = divided.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = divided.firstFrom(row + 1))
                rows.add(row);
        }
        return rows.toArray();
    }

    /**
     * @param rows ascending
     * @return for each run of them the first one and the one after the last
     */
    private static int[] runs(int[] rows)
    {
        IntArrayList bounds = new IntArrayList();
        for (int row : rows)
            addToRuns(bounds, row);
        return bounds.toArray();
    }

    private static void addToRuns(IntArrayList bounds, int row)
    {
        int last = bounds.size() - 1;
        if (last >= 0 && bounds.get(last) == row)
            bounds.set(last, row + 1);
        else
            bounds.add(row, row + 1);
    }

    /**
     * Gives one document of each row that may match and whose place none of its documents has.
     *
     * @param columns those with the values that give the place, {@code null} if it is one value, which one part has
     * @param hasPlace a condition that one of the parts of each row with a place matches, or {@code null}
     */
    void forEachWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace, RowConsumer consumer) throws IOException
    {
        try
        {
            findWithoutPlace(columns, hasPlace, consumer);
        }
        finally
        {
            work.release(temporary);
        }
    }

    private void findWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace, RowConsumer consumer) throws IOException
    {
        Matches withPlace = hasPlace == null ? null : new Matches();
        for (int source = 0; source < sources.size() && withPlace != null; source++)
        {
            if (!addMatches(source, hasPlace, withPlace))
                withPlace = null;
        }
        Matches wanted = new Matches();
        if (columns != null && !addInSeveral(hasPart(columns), wanted))
        {
            if (withPlace == null)
            {
                forEachCandidate(consumer);
                return;
            }
            wanted = withPlace;
        }
        else
        {
            addDeleted(wanted);
            if (withPlace != null)
                wanted.retain(LongHashSet.from(withPlace.tokens.toArray()));
        }
        if (wanted.tokens.isEmpty())
            return;
        int[][] rows = inAllSources(wanted);
        for (int source = 0; source < sources.size(); source++)
        {
            for (int row : rows[source])
                acceptOnce(source, row, consumer);
        }
    }

    /**
     * What the parts of a row say about its values.
     */
    private static final class Values
    {
        private static final int NONE = -1;
        private static final int SEVERAL = -2;

        /** The only source of a part with a value, or {@link #NONE} or {@link #SEVERAL}. */
        private int source = NONE;
        /**
         * Whether the row has the value for sure. Two parts that delete something can each take away what the other one has, so only a read tells what is left. The same goes
         * for a path in a value that is written as a whole, if another part has something of the column.
         */
        private boolean isSure;
    }

    /**
     * Decides for parts without a value for the place whether their entries can be left out.
     *
     * @param sourceOfKey the source of each part
     * @param paths of the values that give the place
     * @param isDivisible whether several parts can each have some of these values
     * @return the parts of rows that {@link #forEachWithoutPlace} has given, and of those whose place another part has
     */
    BitSet havePlaceElsewhere(List<RowKey> keys, List<JsonIndexView.Source> sourceOfKey, List<String> paths, boolean isDivisible) throws IOException
    {
        BitSet elsewhere = new BitSet();
        Values[] values = values(keys, paths);
        for (int i = 0; i < values.length; i++)
        {
            boolean isGiven = given.contains(keys.get(i));
            boolean hasPlace = values[i].isSure;
            // Several parts of a divisible place would have to be read together. A part never tells of itself that it isn't at its place, as it can have a null there.
            if (hasPlace)
                hasPlace = values[i].source == Values.SEVERAL ? !isDivisible : sources.get(values[i].source) != sourceOfKey.get(i);
            elsewhere.set(i, isGiven || hasPlace);
        }
        return elsewhere;
    }

    /**
     * @return which of the rows have a value at the path for sure
     */
    private BitSet haveValue(List<RowKey> keys, String path) throws IOException
    {
        BitSet withValue = new BitSet();
        Values[] values = values(keys, List.of(path));
        for (int i = 0; i < values.length; i++)
            withValue.set(i, values[i].isSure);
        return withValue;
    }

    /**
     * @param paths columns, or a single path
     */
    private Values[] values(List<RowKey> keys, List<String> paths) throws IOException
    {
        BitSet deleted = new BitSet();
        BitSet[][] parts = matchingParts(keys, conditionsOfValues.computeIfAbsent(paths, key -> List.of(hasValue(key), canTakeAway(key))), deleted);
        Values[] values = new Values[keys.size()];
        for (int i = 0; i < values.length; i++)
        {
            values[i] = new Values();
            int deleting = Values.NONE;
            for (int source = 0; source < sources.size(); source++)
            {
                if (parts[0][source].get(i))
                    values[i].source = values[i].source == Values.NONE ? source : Values.SEVERAL;
                if (parts[1][source].get(i))
                    deleting = deleting == Values.NONE ? source : Values.SEVERAL;
            }
            boolean isLeft = deleting == Values.NONE || deleting != Values.SEVERAL && parts[0][deleting].get(i);
            values[i].isSure = values[i].source != Values.NONE && isLeft && !deleted.get(i);
        }
        return values;
    }

    /**
     * @param deleted gets the keys with a deletion of the row in a source
     * @return for each of the conditions and each source the keys with a part there that matches
     */
    private BitSet[][] matchingParts(List<RowKey> keys, List<SegmentCondition> conditions, BitSet deleted) throws IOException
    {
        Map<RowKey, IntArrayList> positions = new LinkedHashMap<>();
        for (int i = 0; i < keys.size(); i++)
            positions.computeIfAbsent(keys.get(i), key -> new IntArrayList()).add(i);
        BitSet[][] matching = new BitSet[conditions.size()][sources.size()];
        for (int source = 0; source < sources.size(); source++)
        {
            for (BitSet[] ofCondition : matching)
                ofCondition[source] = new BitSet();
            if (!hasRows(source))
                continue;
            Map<Integer, IntArrayList> byRow = new TreeMap<>();
            for (Map.Entry<RowKey, IntArrayList> key : positions.entrySet())
            {
                work.spend(source < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
                int row = sources.get(source).find(key.getKey());
                if (row < 0)
                    continue;
                byRow.put(row, key.getValue());
                if (sources.get(source).hash(row) == KeyedRows.DELETION)
                    set(deleted, key.getValue());
            }
            int[] rows = Ints.toArray(byRow.keySet());
            for (int i = 0; i < matching.length; i++)
            {
                IntArrayList found = matching(source, conditions.get(i), rows);
                for (int n = 0; n < found.size(); n++)
                    set(matching[i][source], byRow.get(found.get(n)));
            }
        }
        return matching;
    }

    private static void set(BitSet bits, IntArrayList positions)
    {
        for (int i = 0; i < positions.size(); i++)
            bits.set(positions.get(i));
    }

    /**
     * @param paths of the values that give the place
     * @param isDivisible whether several parts can each have some of these values
     * @param isWanted whether to look for them if that wasn't done for these sstables yet
     * @return the parts without a value for the place in rows that have it from another part, of all rows and not only of those that may match, {@code null} if they aren't known
     */
    @Nullable
    PartsWithoutPlace withoutPlace(List<String> paths, boolean isDivisible, boolean isWanted) throws IOException
    {
        List<SSTableSegment> segments = new ArrayList<>(view.segments().size());
        for (JsonIndexView.Segment segment : view.segments())
            segments.add(segment.segment);
        PartsWithoutPlace.Key key = new PartsWithoutPlace.Key(paths, isDivisible, view.ranges(), segments);
        PartsWithoutPlace found = view.withoutPlace().get(key);
        if (found == null && isWanted)
            found = view.withoutPlace().put(key, new PartsWithoutPlace(findWithoutPlaceOnDisk(paths, isDivisible)));
        return found == null || found.onDisk == null ? null : found;
    }

    /**
     * @return the condition that a part takes away what another one has at the paths
     */
    private SegmentCondition canTakeAway(List<String> paths)
    {
        boolean areWrittenAlone = true;
        Set<String> columns = new LinkedHashSet<>();
        for (String path : paths)
        {
            List<String> segments = EscapedPaths.split(path);
            areWrittenAlone &= view.documents().isWrittenAlone(segments);
            columns.add(EscapedPaths.join(segments.subList(0, 1)));
        }
        return areWrittenAlone ? SegmentCondition.hasDeletion(columns) : hasPart(columns);
    }

    /**
     * Goes through the rows of a segment that another one has a part of, with what each part says about the place.
     */
    private final class PartsOnDisk implements Closeable, Comparable<PartsOnDisk>
    {
        private final int source;
        private final JsonIndexView.Segment segment;
        private final int[] ranges;
        private final SharedRows.Reader shared;
        private final Matching withValue;
        private final Matching takingAway;
        /** {@code null} if each row has a document. */
        @Nullable
        private final Matching documents;
        private int range;
        private int row = -1;
        private long token;
        private boolean hasValue;
        private boolean takesAway;
        /** The last row whose place is in another part, if the token is only that of one key. */
        private int withoutPlace = -1;

        private PartsOnDisk(int source, SegmentCondition hasValue, SegmentCondition canTakeAway) throws IOException
        {
            this.source = source;
            segment = view.segments().get(source);
            ranges = segment.rowsIn(work);
            shared = view.sharedRows().open(segment.segment);
            withValue = new Matching(hasValue);
            takingAway = new Matching(canTakeAway);
            documents = segment.hasDeletions() ? new Matching(SegmentCondition.isDocument()) : null;
        }

        /**
         * The rows that match, in their order.
         */
        private final class Matching implements Closeable
        {
            private final RowSearch search;
            private final int[] batch = new int[1024];
            private int size;
            private int position;

            private Matching(SegmentCondition condition) throws IOException
            {
                search = RowSearch.open(segment.reader, segment, List.of(condition), ranges, true, work);
                size = search.next(batch);
            }

            private boolean contains(int row) throws IOException
            {
                while (size > 0 && batch[size - 1] < row)
                {
                    size = search.next(batch);
                    position = 0;
                }
                while (position < size && batch[position] < row)
                    position++;
                return position < size && batch[position] == row;
            }

            @Override
            public void close()
            {
                FileUtils.closeQuietly(search);
            }
        }

        private boolean advance() throws IOException
        {
            row = shared.firstFrom(row + 1);
            while (range < ranges.length && row >= ranges[range + 1])
                range += 2;
            if (range < ranges.length && row < ranges[range])
            {
                row = shared.firstFrom(ranges[range]);
                while (range < ranges.length && row >= ranges[range + 1])
                {
                    range += 2;
                    if (range < ranges.length && row < ranges[range])
                        row = shared.firstFrom(ranges[range]);
                }
            }
            if (range == ranges.length || row == DocIdSetIterator.NO_MORE_DOCS)
                return false;
            token = segment.token(row);
            hasValue = withValue.contains(row);
            // a deletion of the row and a document that isn't indexed whole can take away anything
            takesAway = takingAway.contains(row) || documents != null && !documents.contains(row) || Arrays.binarySearch(segment.segment.notWhole, row) >= 0;
            return true;
        }

        @Override
        public int compareTo(PartsOnDisk other)
        {
            return Long.compare(token, other.token);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(shared, withValue, takingAway, documents);
        }
    }

    /**
     * Goes through all segments at once in the order of the tokens, with the same rule as {@link #havePlaceElsewhere}.
     *
     * @return {@code null} if there are too many runs of them
     */
    @Nullable
    private int[][] findWithoutPlaceOnDisk(List<String> paths, boolean isDivisible) throws IOException
    {
        IntArrayList[] found = new IntArrayList[view.segments().size()];
        List<PartsOnDisk> all = new ArrayList<>();
        try
        {
            PriorityQueue<PartsOnDisk> queue = new PriorityQueue<>();
            for (int source = 0; source < found.length; source++)
            {
                found[source] = new IntArrayList();
                if (!isShared[source] || view.segments().get(source).rowsIn(work).length == 0)
                    continue;
                PartsOnDisk parts = new PartsOnDisk(source, hasValue(paths), canTakeAway(paths));
                all.add(parts);
                if (parts.advance())
                    queue.add(parts);
            }
            List<PartsOnDisk> ofToken = new ArrayList<>();
            long rows = 0;
            long bounds = 0;
            while (!queue.isEmpty())
            {
                long token = queue.peek().token;
                boolean hasOneKey = true;
                while (!queue.isEmpty() && queue.peek().token == token)
                {
                    ofToken.clear();
                    while (!queue.isEmpty() && queue.peek().token == token)
                        ofToken.add(queue.poll());
                    findWithoutPlace(ofToken, isDivisible);
                    for (PartsOnDisk parts : ofToken)
                    {
                        if ((++rows & ROWS_BETWEEN_CHECKS - 1) == 0)
                            work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                        if (!parts.advance())
                            continue;
                        // another key, whose parts can be mixed with those of this one
                        hasOneKey &= parts.token != token;
                        queue.add(parts);
                    }
                    for (PartsOnDisk parts : ofToken)
                    {
                        if (!hasOneKey || parts.withoutPlace < 0)
                            continue;
                        int before = found[parts.source].size();
                        PartsWithoutPlace.add(found[parts.source], parts.withoutPlace, parts.withoutPlace + 1);
                        bounds += found[parts.source].size() - before;
                    }
                }
                if (bounds > MAX_BOUNDS_WITHOUT_PLACE)
                    return null;
                if ((rows & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.hold(temporary, found, Integer.BYTES * bounds);
            }
            int[][] onDisk = new int[found.length][];
            for (int source = 0; source < found.length; source++)
                onDisk[source] = found[source].toArray();
            Tracing.trace("Found the rows whose place in the order is in another one of {} SSTables, among {} parts", all.size(), rows);
            return onDisk;
        }
        finally
        {
            work.release(temporary);
            FileUtils.closeQuietly(all);
        }
    }

    /**
     * @param ofToken the parts with a token, which can be those of several keys. It tells each of them whether its place is in another one
     */
    private static void findWithoutPlace(List<PartsOnDisk> ofToken, boolean isDivisible) throws IOException
    {
        PartsOnDisk withValue = null;
        boolean areSeveral = false;
        PartsOnDisk takingAway = null;
        boolean isSure = true;
        for (PartsOnDisk part : ofToken)
        {
            part.withoutPlace = -1;
            if (part.hasValue)
            {
                areSeveral |= withValue != null;
                withValue = part;
            }
            if (!part.takesAway)
                continue;
            isSure &= takingAway == null && part.hasValue;
            takingAway = part;
        }
        if (withValue == null || !isSure || areSeveral && isDivisible)
            return;
        for (PartsOnDisk part : ofToken)
        {
            if (!part.hasValue && TableRows.compareKeys(part.segment, part.row, withValue.segment, withValue.row) == 0)
                part.withoutPlace = part.row;
        }
    }

    /**
     * Leaves out the parts whose rows a part in a memtable can have changed.
     *
     * @return for each source the rows among its parts without a place that are to be searched all the same, ascending, or {@code null} if there are too many
     */
    @Nullable
    private int[][] changedInMemory(List<String> paths) throws IOException
    {
        List<TreeSet<Integer>> changed = new ArrayList<>(sources.size());
        for (int i = 0; i < sources.size(); i++)
            changed.add(new TreeSet<>());
        int count = 0;
        for (int shard = view.segments().size(); shard < sources.size(); shard++)
        {
            JsonIndexView.Shard changing = (JsonIndexView.Shard) sources.get(shard);
            IntArrayList rows = new IntArrayList();
            RowIterator found = view.searchedShard(shard - view.segments().size()).rows(List.of(canTakeAway(paths)), true, work).iterator();
            for (int row = found.next(); row != RowIterator.END && rows.size() <= MAX_LOOKUPS_IN_MEMORY; row = found.next())
                rows.add(row);
            if (changing.documents.needsRows())
            {
                for (int row : allOfShard(shard))
                {
                    if (changing.documents.isDeletion(row))
                        rows.add(row);
                }
            }
            count += rows.size();
            if (count > MAX_LOOKUPS_IN_MEMORY)
                return null;
            for (int i = 0; i < rows.size(); i++)
            {
                RowKey key = changing.rowKey(rows.get(i));
                for (int source = 0; source < sources.size(); source++)
                {
                    if (source == shard || !hasRows(source))
                        continue;
                    work.spend(source < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
                    int part = sources.get(source).find(key);
                    if (part >= 0)
                        changed.get(source).add(part);
                }
            }
        }
        int[][] ascending = new int[changed.size()][];
        for (int source = 0; source < ascending.length; source++)
            ascending[source] = Ints.toArray(changed.get(source));
        return ascending;
    }

    /**
     * Looks at the rows of a shard that were added since the last search.
     *
     * @return those of its parts without a value for the place in rows that have it from another part, ascending
     */
    private int[] withoutPlaceInMemory(int source, List<String> paths, boolean isDivisible, PartsWithoutPlace parts) throws IOException
    {
        JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
        PartsWithoutPlace.InMemory known = parts.inMemory(shard.documents);
        synchronized (known)
        {
            if (known.end() < shard.end)
            {
                IntArrayList added = new IntArrayList();
                try (Walk divided = new Walk(source))
                {
                    RowIterator lacking = view.searchedShard(source - view.segments().size()).rows(List.of(SegmentCondition.not(hasValue(paths))), true, work).iterator();
                    for (int row = lacking.advance(known.end()); row != RowIterator.END; row = lacking.next())
                    {
                        if (divided.contains(row))
                            added.add(row);
                    }
                }
                IntArrayList without = new IntArrayList();
                List<RowKey> keys = new ArrayList<>(1024);
                for (int from = 0; from < added.size(); from += keys.size())
                {
                    keys.clear();
                    for (int i = from; i < Math.min(added.size(), from + 1024); i++)
                        keys.add(shard.rowKey(added.get(i)));
                    Values[] values = values(keys, paths);
                    for (int i = 0; i < values.length; i++)
                    {
                        if (values[i].isSure && (values[i].source != Values.SEVERAL || !isDivisible))
                            without.add(added.get(from + i));
                    }
                }
                known.add(without, shard.end);
            }
            return known.rows();
        }
    }

    /**
     * What a sort needn't search, as the read would reject it.
     */
    static final class SkippedParts
    {
        /** For each segment the runs of its rows that are searched. */
        final int[][] searched;
        /** Which rows in memory are searched, {@code null} for all. */
        @Nullable
        final SegmentCondition inMemory;

        private SkippedParts(int[][] searched, @Nullable SegmentCondition inMemory)
        {
            this.searched = searched;
            this.inMemory = inMemory;
        }
    }

    /**
     * @param isWanted whether to look for them if that wasn't done yet
     * @return {@code null} if they aren't known, so that each entry has to be looked at
     */
    @Nullable
    SkippedParts skippedParts(List<String> paths, boolean isDivisible, boolean isWanted) throws IOException
    {
        PartsWithoutPlace parts = withoutPlace(paths, isDivisible, isWanted);
        int[][] changed = parts == null ? null : changedInMemory(paths);
        if (changed == null)
            return null;
        // a copy of them is made for the search
        work.hold(this, parts, 2 * parts.bytes());
        int[][] searched = new int[view.segments().size()][];
        for (int source = 0; source < searched.length; source++)
            searched[source] = PartsWithoutPlace.without(view.segments().get(source).rowsIn(work), parts.onDisk[source], changed[source]);
        Map<MemorySearch.Shard, int[]> inMemory = new IdentityHashMap<>();
        for (int source = searched.length; source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            int[] without = withoutPlaceInMemory(source, paths, isDivisible, parts);
            int[] left = without(without, changed[source]);
            if (left.length > 0)
                inMemory.put(view.searchedShard(source - searched.length), left);
        }
        return new SkippedParts(searched, inMemory.isEmpty() ? null : SegmentCondition.notRows(Collections.emptyMap(), inMemory));
    }

    private static int[] without(int[] rows, int[] others)
    {
        if (others.length == 0)
            return rows;
        IntArrayList left = new IntArrayList();
        for (int row : rows)
        {
            if (Arrays.binarySearch(others, row) < 0)
                left.add(row);
        }
        return left.toArray();
    }

    private void forEachCandidate(RowConsumer consumer) throws IOException
    {
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (candidates != null)
            {
                for (int row : candidates[source])
                    acceptOnce(source, row, consumer);
                continue;
            }
            if (sources.get(source) instanceof JsonIndexView.Segment)
            {
                forEachInRanges(source, row -> acceptOnce(source, row, consumer));
                continue;
            }
            for (int row : allOfShard(source))
            {
                if (view.isInRanges(sources.get(source).rowKey(row).partitionKey))
                    acceptOnce(source, row, consumer);
            }
        }
    }

    private void acceptOnce(int source, int row, RowConsumer consumer) throws IOException
    {
        if (!isCandidate(source, row) || !isFirst(source, row))
            return;
        // a shard can have several versions of a row
        if (!given.add(sources.get(source).rowKey(row)))
            return;
        if ((given.size() & ROWS_BETWEEN_CHECKS - 1) == 0)
            work.hold(this, given, (long) BYTES_OF_A_KEY * given.size());
        consumer.accept(sources.get(source), row);
    }

    private boolean isCandidate(int source, int row)
    {
        return candidates == null || Arrays.binarySearch(candidates[source], row) >= 0;
    }

    /**
     * @return whether no source before this one has a part of the row
     */
    private boolean isFirst(int source, int row) throws IOException
    {
        if (source == 0)
            return true;
        RowKey key = sources.get(source).rowKey(row);
        for (int before = 0; before < source; before++)
        {
            if (!hasRows(before))
                continue;
            work.spend(before < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
            if (sources.get(before).find(key) >= 0)
                return false;
        }
        return true;
    }

    /**
     * Adds the parts of rows that match in more than one source.
     *
     * @param condition that a part has a value of a column or deletes one. It can only change what another part gives if that matches, too
     * @return false if that takes too much memory
     */
    private boolean addInSeveral(SegmentCondition condition, Matches several) throws IOException
    {
        Matches all = new Matches();
        LongHashSet once = new LongHashSet();
        LongHashSet again = new LongHashSet();
        // the segments where too many rows match
        List<Integer> wide = new ArrayList<>();
        int withMatches = 0;
        for (int source = 0; source < sources.size(); source++)
        {
            Matches matches = new Matches();
            if (!addMatches(source, condition, matches))
            {
                if (source >= view.segments().size())
                    return false;
                wide.add(source);
                withMatches++;
                continue;
            }
            if (!matches.tokens.isEmpty())
                withMatches++;
            for (int i = 0; i < matches.tokens.size(); i++)
            {
                if (!once.add(matches.tokens.get(i)))
                    again.add(matches.tokens.get(i));
            }
            all.addAll(matches);
            if (!work.tryHold(temporary, several, (long) BYTES_OF_A_MATCH * all.tokens.size()))
                return false;
        }
        // most updates don't touch the columns of a search
        if (withMatches < 2)
            return true;
        if (!wide.isEmpty() && !all.tokens.isEmpty())
        {
            int[][] rows = inAllSources(all);
            for (int source : wide)
            {
                IntArrayList inWide = matching(source, condition, rows[source]);
                for (int i = 0; i < inWide.size(); i++)
                    again.add(token(source, inWide.get(i)));
            }
        }
        all.retain(again);
        several.addAll(all);
        return wide.size() < 2 || addInSeveral(wide, condition, several);
    }

    /**
     * The matches of a segment in the order of their tokens.
     */
    private final class TokensOfMatches implements Closeable
    {
        private final int source;
        private final ListedRows divided;
        private final RowSearch search;
        private final int[] batch = new int[1024];
        private int size;
        private int position = -1;
        private long token;

        private TokensOfMatches(int source, SegmentCondition condition) throws IOException
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            this.source = source;
            divided = listed(source);
            search = search(segment, divided, condition, segment.rowsIn(work));
            advance();
        }

        private void advance() throws IOException
        {
            if (++position >= size)
            {
                size = search.next(batch);
                position = 0;
                work.spend(SearchSteps.ROW_TESTED * size);
            }
            if (size > 0)
                token = view.segments().get(source).token(batch[position]);
        }

        private boolean isAtEnd()
        {
            return size == 0;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(search, divided);
        }
    }

    /**
     * Goes through all matches of some segments at the same time, as the keys have the same order in each of them.
     */
    private boolean addInSeveral(List<Integer> segments, SegmentCondition condition, Matches several) throws IOException
    {
        List<TokensOfMatches> walks = new ArrayList<>(segments.size());
        try
        {
            for (int source : segments)
                walks.add(new TokensOfMatches(source, condition));
            while (true)
            {
                long least = Long.MAX_VALUE;
                int count = 0;
                for (int i = 0; i < walks.size(); i++)
                {
                    TokensOfMatches walk = walks.get(i);
                    if (walk.isAtEnd() || walk.token > least)
                        continue;
                    count = walk.token == least ? count + 1 : 1;
                    least = walk.token;
                }
                if (count == 0)
                    return true;
                for (int i = 0; i < walks.size(); i++)
                {
                    TokensOfMatches walk = walks.get(i);
                    if (walk.isAtEnd() || walk.token != least)
                        continue;
                    if (count > 1)
                        several.add(least, place(walk.source, walk.batch[walk.position]));
                    walk.advance();
                }
                if ((several.tokens.size() & ROWS_BETWEEN_CHECKS - 1) == 0 && !work.tryHold(temporary, several, (long) BYTES_OF_A_MATCH * (several.tokens.size() + ROWS_BETWEEN_CHECKS)))
                    return false;
            }
        }
        finally
        {
            FileUtils.closeQuietly(walks);
        }
    }

    /**
     * @return the condition that a part has a value of one of the columns or deletes one
     */
    private static SegmentCondition hasPart(Collection<String> columns)
    {
        return SegmentCondition.union(List.of(hasValue(columns), SegmentCondition.hasDeletion(columns)));
    }

    private static SegmentCondition hasValue(Collection<String> paths)
    {
        List<SegmentCondition> any = new ArrayList<>(paths.size());
        for (String path : paths)
            any.add(SegmentCondition.exists(path));
        return SegmentCondition.union(any);
    }

    /**
     * @param rows ascending
     * @return those that match
     */
    private IntArrayList matching(int source, SegmentCondition condition, int[] rows) throws IOException
    {
        IntArrayList matching = new IntArrayList();
        if (rows.length == 0)
            return matching;
        if (sources.get(source) instanceof JsonIndexView.Shard)
        {
            RowSet[] ofShards = matchingInMemory.computeIfAbsent(condition, key -> new RowSet[view.shards().size()]);
            int shard = source - view.segments().size();
            if (ofShards[shard] == null)
            {
                ofShards[shard] = view.searchedShard(shard).rows(List.of(condition), true, work);
                bytesInMemory += ofShards[shard].bytes();
                work.hold(this, matchingInMemory, bytesInMemory);
            }
            for (int row : rows)
            {
                if (ofShards[shard].contains(row))
                    matching.add(row);
            }
            return matching;
        }
        JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
        int[] batch = new int[1024];
        try (RowSearch search = RowSearch.open(segment.reader, segment, List.of(condition), runs(rows), true, work))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
                matching.add(batch, 0, size);
        }
        return matching;
    }

    private long token(int source, int row) throws IOException
    {
        return source < view.segments().size() ? view.segments().get(source).token(row)
                                               : view.shards().get(source - view.segments().size()).documents.rowKey(row).partitionKey.getToken().getLongValue();
    }

    /**
     * Adds the deletions among the divided rows, unless they are newer than all other parts. One can take away a value that another part still has, and then no part tells
     * that the row doesn't have it.
     */
    private void addDeleted(Matches deleted) throws IOException
    {
        for (int source = 0; source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            if (sources.get(source) instanceof JsonIndexView.Shard)
            {
                JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
                if (!shard.documents.needsRows())
                    continue;
                for (int row : candidates == null ? allOfShard(source) : candidates[source])
                {
                    if (shard.documents.isDeletion(row))
                        addDeleted(source, row, deleted);
                }
                continue;
            }
            JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
            if (segment.hasDeletions())
                addDeleted(source, segment, deleted);
        }
    }

    private void addDeleted(int source, JsonIndexView.Segment segment, Matches deleted) throws IOException
    {
        if (candidates != null)
        {
            for (int row : candidates[source])
            {
                if (segment.hash(row) == KeyedRows.DELETION)
                    addDeleted(source, row, deleted);
            }
            return;
        }
        int[] deletions = segment.segment.deletions();
        if (deletions == null)
        {
            forEachInRanges(source, row -> {
                if (segment.hash(row) == KeyedRows.DELETION)
                    addDeleted(source, row, deleted);
            });
            return;
        }
        try (Walk divided = new Walk(source))
        {
            for (int row : deletions)
            {
                if (divided.contains(row) && view.isInRanges(segment.rowKey(row).partitionKey))
                    addDeleted(source, row, deleted);
            }
        }
    }

    /**
     * @param source a segment
     */
    private void forEachInRanges(int source, IOConsumer consumer) throws IOException
    {
        int[] ranges = view.segments().get(source).rowsIn(work);
        try (Walk divided = new Walk(source))
        {
            for (int i = 0; i < ranges.length; i += 2)
            {
                for (int row = divided.firstFrom(ranges[i]); row < ranges[i + 1]; row = divided.firstFrom(row + 1))
                    consumer.accept(row);
            }
        }
    }

    private void addDeleted(int source, int row, Matches deleted) throws IOException
    {
        RowKey key = sources.get(source).rowKey(row);
        long time = sources.get(source).timestamp(row);
        boolean hasNewer = false;
        for (int other = 0; other < sources.size(); other++)
        {
            if (other == source || !hasRows(other))
                continue;
            work.spend(other < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
            int part = sources.get(other).find(key);
            if (part < 0 || sources.get(other).timestamp(part) <= time)
                continue;
            // the newest deletion counts
            if (sources.get(other).hash(part) == KeyedRows.DELETION)
                return;
            hasNewer = true;
        }
        if (!hasNewer)
            return;
        deleted.add(key.partitionKey.getToken().getLongValue(), place(source, row));
        work.hold(temporary, deleted, (long) BYTES_OF_A_MATCH * deleted.tokens.size());
    }
}
