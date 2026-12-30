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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.IntIntHashMap;
import com.carrotsearch.hppc.LongArrayList;
import com.carrotsearch.hppc.LongHashSet;
import com.carrotsearch.hppc.LongIntHashMap;

import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * The rows that have documents in several sources of a view, each with a part of the row, for a search with some conditions. A row can match conditions that no
 * single part of it matches, so those that may match are found by the keys that match each condition in any source. The read of the row decides.
 */
final class DividedRows
{
    /** A condition that matches more than one row of so many in a source is left to the read, as finding its rows would take longer than the search. */
    private static final int ROWS_FOR_A_MATCH = 64;
    private static final int MIN_MATCHES = 4096;
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    private static final int SEVERAL = -1;
    /** About what each match takes until its rows in all sources are found. */
    private static final int BYTES_OF_A_MATCH = 64;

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
            return inMemory != null && inMemory.contains(row) || onDisk != null && onDisk.contains(row);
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
            SharedInMemory.Walk divided = new SharedInMemory.Walk(inMemory.get(source));
            for (int row = found.next(); row != RowIterator.END; row = found.next())
            {
                if (!divided.contains(row))
                    continue;
                matches.add(token(source, row), place(source, row));
                if ((matches.tokens.size() & ROWS_BETWEEN_CHECKS - 1) == 0 && !work.tryHold(temporary, condition, (long) BYTES_OF_A_MATCH * (matches.tokens.size() + ROWS_BETWEEN_CHECKS)))
                    return false;
            }
            return true;
        }

        JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
        int[] ranges = segment.rowsIn(work);
        if (ranges.length == 0)
            return true;
        int limit = Math.max(MIN_MATCHES, segment.rowCount() / ROWS_FOR_A_MATCH);
        int count = 0;
        int[] batch = new int[1024];
        IntArrayList rows = new IntArrayList();
        try (Walk divided = new Walk(source); RowSearch search = RowSearch.open(segment.reader, segment, List.of(condition), ranges, true, work))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
            {
                count += size;
                if (count > limit)
                    return false;
                for (int i = 0; i < size; i++)
                {
                    if (divided.contains(batch[i]))
                        rows.add(batch[i]);
                }
                if (!work.tryHold(temporary, condition, (long) BYTES_OF_A_MATCH * (matches.tokens.size() + rows.size())))
                    return false;
            }
        }
        work.spend(SearchSteps.ROW_TESTED * rows.size());
        for (int i = 0; i < rows.size(); i++)
            matches.add(token(source, rows.get(i)), place(source, rows.get(i)));
        return true;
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
            ListedRows known = candidates == null ? null : ListedRows.ofRuns(runs(candidates[source]), segment.rowCount());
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
        if (columns != null && (!addInSeveral(columns, wanted) || !addWithDeletions(columns, wanted)))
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
     * @param path of one value
     * @return which of the rows have the value in one of their parts and nothing that deletes it
     */
    java.util.BitSet haveValue(List<RowKey> keys, String path) throws IOException
    {
        java.util.BitSet withValue = new java.util.BitSet();
        java.util.BitSet withDeletion = new java.util.BitSet();
        SegmentCondition hasValue = SegmentCondition.exists(path);
        SegmentCondition hasDeletion = SegmentCondition.hasDeletion(List.of(EscapedPaths.join(EscapedPaths.split(path).subList(0, 1))));
        for (int source = 0; source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            IntIntHashMap keyOfRow = new IntIntHashMap();
            for (int i = 0; i < keys.size(); i++)
            {
                work.spend(source < view.segments().size() ? SearchSteps.LOOKUP_IN_ORDER : SearchSteps.LOOKUP_IN_MEMORY);
                int row = sources.get(source).find(keys.get(i));
                if (row < 0)
                    continue;
                keyOfRow.put(row, i);
                if (sources.get(source).hash(row) == KeyedRows.DELETION)
                    withDeletion.set(i);
            }
            int[] rows = keyOfRow.keys().toArray();
            Arrays.sort(rows);
            set(matching(source, hasValue, rows), keyOfRow, withValue);
            set(matching(source, hasDeletion, rows), keyOfRow, withDeletion);
        }
        withValue.andNot(withDeletion);
        return withValue;
    }

    private static void set(IntArrayList rows, IntIntHashMap keyOfRow, java.util.BitSet keys)
    {
        for (int i = 0; i < rows.size(); i++)
            keys.set(keyOfRow.get(rows.get(i)));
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
     * Adds the parts of rows that have values of the columns in more than one source.
     *
     * @return false if that takes too long to find out
     */
    private boolean addInSeveral(List<String> columns, Matches several) throws IOException
    {
        SegmentCondition condition = hasValue(columns);
        Matches all = new Matches();
        LongHashSet once = new LongHashSet();
        LongHashSet again = new LongHashSet();
        // the only source where too many rows match
        int wide = -1;
        int withMatches = 0;
        for (int source = 0; source < sources.size(); source++)
        {
            Matches matches = new Matches();
            boolean isKnownHere = addMatches(source, condition, matches);
            if (!isKnownHere && wide >= 0)
                return false;
            if (!isKnownHere)
            {
                wide = source;
                matches = new Matches();
            }
            if (!isKnownHere || !matches.tokens.isEmpty())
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
        if (wide >= 0)
        {
            IntArrayList inWide = matching(wide, condition, inAllSources(all)[wide]);
            for (int i = 0; i < inWide.size(); i++)
                again.add(token(wide, inWide.get(i)));
        }
        all.retain(again);
        several.addAll(all);
        return true;
    }

    private static SegmentCondition hasValue(List<String> columns)
    {
        List<SegmentCondition> any = new ArrayList<>(columns.size());
        for (String column : columns)
            any.add(SegmentCondition.exists(column));
        return SegmentCondition.union(any);
    }

    /**
     * Adds the parts of rows that delete something of the columns if another part has a value of them. That part can have a place that the row doesn't have any more.
     *
     * @return false if there are too many deletions
     */
    private boolean addWithDeletions(List<String> columns, Matches wanted) throws IOException
    {
        SegmentCondition isDeleting = SegmentCondition.hasDeletion(columns);
        Matches deleting = new Matches();
        for (int source = 0; source < sources.size(); source++)
        {
            if (!addMatches(source, isDeleting, deleting))
                return false;
        }
        if (deleting.tokens.isEmpty())
            return true;
        // the only source with a deletion of the row
        LongIntHashMap sourceByToken = new LongIntHashMap();
        for (int i = 0; i < deleting.tokens.size(); i++)
        {
            int source = (int) (deleting.places.get(i) >>> 32);
            int other = sourceByToken.getOrDefault(deleting.tokens.get(i), source);
            sourceByToken.put(deleting.tokens.get(i), other == source ? source : SEVERAL);
        }
        SegmentCondition hasValue = hasValue(columns);
        int[][] rows = inAllSources(deleting);
        for (int source = 0; source < sources.size(); source++)
        {
            IntArrayList withValue = matching(source, hasValue, rows[source]);
            for (int i = 0; i < withValue.size(); i++)
            {
                long token = token(source, withValue.get(i));
                if (sourceByToken.get(token) != source)
                    wanted.add(token, place(source, withValue.get(i)));
            }
        }
        return true;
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
            RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, work).iterator();
            for (int row = found.next(); row != RowIterator.END; row = found.next())
            {
                if (Arrays.binarySearch(rows, row) >= 0)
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
        forEachInRanges(source, row -> {
            if (segment.hash(row) == KeyedRows.DELETION)
                addDeleted(source, row, deleted);
        });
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
