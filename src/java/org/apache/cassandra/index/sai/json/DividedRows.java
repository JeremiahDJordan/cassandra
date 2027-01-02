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
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.base.Suppliers;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.RowTest;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.tracing.Tracing;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows that have documents in several sources of a view, each with a part of the row, for a search with some conditions. A row can match conditions that no single part of it
 * matches. {@link WholeRows} decides that.
 */
final class DividedRows
{
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    /** A search that asks for more of the rows that a segment shares with memtables marks all of them. */
    private static final int MAX_WALKED_IN_MEMORY = 1024;
    /** To find out how many of these match can take longer than to look at them. */
    private static final int MAX_WITHOUT_ESTIMATE = 2048;
    static final long NOTHING_EXPIRES = -1;

    interface RowConsumer
    {
        void accept(JsonIndexView.Source source, int row) throws IOException;
    }

    private final JsonIndexView view;
    private final List<JsonIndexView.Source> sources;
    private final SearchLimit work;
    /** For each source the rows with a part in a memtable, {@code null} if there are none. */
    private final List<List<SharedInMemory.Rows>> inMemory;
    /** For each segment whether it shares rows with another one. */
    private final boolean[] isShared;
    private final boolean isEmpty;
    private final List<SegmentCondition> conditions;
    @Nullable
    private final WholeRows.Place place;
    private final long nowInSec;
    /** What is known of the conditions, once a search asks for it. */
    @Nullable
    private WholeRows decided;
    /** The sources that have something of the columns of the search, {@code null} for all. */
    @Nullable
    private final Set<JsonIndexView.Source> saying;
    /** The keys of the segments among them. */
    @Nullable
    private final Set<String> others;
    /** See {@link #leftOut}. */
    @Nullable
    private HashCode keysOfOthers;
    /** Those of {@link #isDivided}. */
    private final AllOfSegment[] ofSegments;
    /** For some segments all divided rows. */
    private final FixedBitSet[] marked;

    /**
     * @param columnsOfPlace with the place of a row in the order of the search, without those of the key
     * @param place for a search in an order that isn't only that of the key
     * @param nowInSec the time of the query if something can have expired, or {@link #NOTHING_EXPIRES}
     */
    DividedRows(JsonIndexView view, List<SegmentCondition> conditions, Collection<String> columnsOfPlace, @Nullable WholeRows.Place place, long nowInSec, SearchLimit work) throws IOException
    {
        this.view = view;
        this.work = work;
        this.conditions = List.copyOf(conditions);
        this.place = place;
        this.nowInSec = nowInSec;
        ComparedRows compared = view.dividedRows();
        this.sources = new ArrayList<>(view.segments());
        sources.addAll(view.shards());
        inMemory = new ArrayList<>(sources.size());
        isShared = new boolean[sources.size()];
        marked = new FixedBitSet[view.segments().size()];
        ofSegments = new AllOfSegment[view.segments().size()];
        saying = sayingSomething(columnsOfPlace);
        others = saying != null ? keysOf(saying) : view.canShareWithOthers() ? keysOf(view.segments()) : null;
        boolean hasRows = false;
        for (int i = 0; i < sources.size(); i++)
        {
            boolean isOut = saying != null && !saying.contains(sources.get(i));
            inMemory.add(isOut ? null : compared.sharedWithMemtables(sources.get(i), other -> saying == null || saying.contains(other)));
            isShared[i] = !isOut && i < view.segments().size() && view.sharedRows().count(view.segments().get(i).segment, others) > 0;
            hasRows |= hasRows(i);
        }
        isEmpty = !hasRows;
        if (!isEmpty)
            Tracing.trace("Some rows have columns in several SSTables or memtables");
    }

    /**
     * A part without anything of the columns of a search doesn't match by itself if a value is asked for, and doesn't change what the others say. So after updates of other
     * columns the rows are found as if they had one part.
     *
     * @return the sources with something of the columns, {@code null} if the others can match, too
     */
    @Nullable
    private Set<JsonIndexView.Source> sayingSomething(Collection<String> columnsOfPlace) throws IOException
    {
        Set<String> columns = new LinkedHashSet<>(columnsOfPlace);
        boolean isValueAskedFor = false;
        List<SegmentCondition> needed = new ArrayList<>(conditions);
        // a part of a row with a score has one of the words
        if (place != null && place.hasPlace != null)
            needed.add(place.hasPlace);
        for (SegmentCondition condition : needed)
        {
            Set<String> ofCondition = condition.columns(view.textPaths());
            if (ofCondition == null)
                return null;
            // each part has the key, and can match by it
            boolean hasKey = ofCondition.removeIf(view::isKeyColumn);
            columns.addAll(ofCondition);
            isValueAskedFor |= !hasKey && !ofCondition.isEmpty() && condition.isKnownFromParts();
        }
        if (!isValueAskedFor)
            return null;
        Set<JsonIndexView.Source> saying = Collections.newSetFromMap(new IdentityHashMap<>());
        SegmentCondition part = hasPart(columns);
        for (int source = 0; source < sources.size(); source++)
        {
            if (saysSomething(source, columns, part))
                saying.add(sources.get(source));
        }
        return saying;
    }

    private boolean saysSomething(int source, Set<String> columns, SegmentCondition part) throws IOException
    {
        if (hasWholeDeletions(source) || notWhole(source).length > 0)
            return true;
        if (source < view.segments().size())
            return hasPart(view.segments().get(source).segment, columns);
        return expectedRows(source, part) != 0;
    }

    /**
     * @return whether the segment, which has no rows without a document, has a value or a deletion in one of the columns
     */
    private boolean hasPart(SSTableSegment segment, Collection<String> columns) throws IOException
    {
        if (segment.hasRowsWithDeletion(work))
            return true;
        for (String column : columns)
        {
            if (segment.rowsWithValue(column, work) != 0)
                return true;
        }
        return false;
    }

    /**
     * @return whether the source can have a deletion of a row
     */
    private boolean hasWholeDeletions(int source)
    {
        return source < view.segments().size() ? view.segments().get(source).hasDeletions() : view.shards().get(source - view.segments().size()).documents.needsRows();
    }

    private int rowCount(int source)
    {
        JsonIndexView.Source rows = sources.get(source);
        return rows instanceof JsonIndexView.Segment ? ((JsonIndexView.Segment) rows).rowCount() : ((JsonIndexView.Shard) rows).end;
    }

    private long countParts(int source)
    {
        // a row can be shared with several others
        return Math.min(rowCount(source), countInMemory(source) + (isShared[source] ? view.sharedRows().count(view.segments().get(source).segment, others) : 0));
    }

    /**
     * @return at least as many as there are
     */
    private long countInMemory(int source)
    {
        return countInMemory(inMemory.get(source));
    }

    private static long countInMemory(@Nullable List<SharedInMemory.Rows> inMemory)
    {
        long count = 0;
        if (inMemory != null)
        {
            for (SharedInMemory.Rows rows : inMemory)
                count += rows.count();
        }
        return count;
    }

    private boolean hasRows(int source)
    {
        return inMemory.get(source) != null || isShared[source];
    }

    /**
     * @return whether the row has another part, which can say something else of the columns of the search
     */
    boolean isDivided(JsonIndexView.Source source, int row) throws IOException
    {
        int i = sources.indexOf(source);
        if (!hasRows(i))
            return false;
        work.spend(SearchSteps.LOOKUP_IN_ORDER);
        if (i < view.segments().size())
        {
            if (ofSegments[i] == null)
                ofSegments[i] = new AllOfSegment(i);
            return ofSegments[i].contains(row);
        }
        try (Walk walk = new Walk(i))
        {
            return walk.contains(row);
        }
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
            List<SharedInMemory.Rows> rows = DividedRows.this.inMemory.get(source);
            this.inMemory = rows == null ? null : new SharedInMemory.Walk(rows);
            onDisk = isShared[source] ? view.sharedRows().open(view.segments().get(source).segment, others) : null;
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
        @Nullable
        private final List<SharedInMemory.Rows> inMemory;
        private final int count;
        /** Those that other segments have a part of, {@code null} if there are none or they aren't known. */
        @Nullable
        private final BitSet marks;
        private Walk walk;
        private int walked;
        private int last = -1;
        private int next = -1;

        private AllOfSegment(int source) throws IOException
        {
            this.source = source;
            this.inMemory = DividedRows.this.inMemory.get(source);
            this.marks = isShared[source] ? view.sharedRows().marks(view.segments().get(source).segment, others, work) : null;
            JsonIndexView.Segment segment = view.segments().get(source);
            long rows = (isShared[source] ? view.sharedRows().count(segment.segment, others) : 0) + countInMemory(inMemory);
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
            if (marks != null && inMemory == null)
                return row >= marks.length() ? DocIdSetIterator.NO_MORE_DOCS : marks.nextSetBit(row);
            if (row > last && row <= next)
                return next;
            if (inMemory != null && ++walked == MAX_WALKED_IN_MEMORY)
                markAll();
            FixedBitSet all = marked[source];
            if (all != null)
                return row >= all.length() ? DocIdSetIterator.NO_MORE_DOCS : all.nextSetBit(row);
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

        private void markAll() throws IOException
        {
            if (marked[source] != null || isShared[source] && marks == null)
                return;
            int length = Math.max(1, rowCount(source));
            // the walk does without them
            if (!work.tryHold(DividedRows.this, sources.get(source), length / Byte.SIZE))
                return;
            FixedBitSet all = new FixedBitSet(length);
            if (marks != null)
                all.or(new BitSetIterator(marks, 0));
            for (SharedInMemory.Rows ofOther : inMemory)
                ofOther.mark(all.getBits(), 0, length);
            work.spend((int) Math.min(Integer.MAX_VALUE, countInMemory(inMemory)) * SearchSteps.ENTRY);
            marked[source] = all;
            work.setClose(DividedRows.this, sources.get(source), () -> marked[source] = null);
            close();
        }

        @Override
        public boolean contains(int row) throws IOException
        {
            return marks != null && (inMemory == null || marks.get(row)) ? marks.get(row) : ListedRows.super.contains(row);
        }

        @Override
        public void mark(long[] marked, int from, int end) throws IOException
        {
            if (isShared[source] && !(marks instanceof FixedBitSet))
            {
                ListedRows.super.mark(marked, from, end);
                return;
            }
            if (marks != null)
                RowSet.addBits(((FixedBitSet) marks).getBits(), from, marked, 0, Math.min(end, marks.length()) - from);
            for (int i = 0; inMemory != null && i < inMemory.size(); i++)
                inMemory.get(i).mark(marked, from, end);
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
     * @return the condition that a row is divided and can match, with others that {@link #isNotRuledOut} leaves out
     */
    SegmentCondition canMatch() throws IOException
    {
        if (conditions.isEmpty())
            return condition(false, AllOfSegment::new, this::allOfShard);
        return condition(false, source -> decided().listed(sources.get(source), WholeRows.Which.CAN_MATCH, countCandidates(source)), this::allOfShard);
    }

    /**
     * @return about how many rows {@link #canMatch} gives for a source. They can be more than match, as it only looks at one of the conditions
     */
    private int countCandidates(int source) throws IOException
    {
        long parts = countParts(source);
        SegmentCondition rarest = parts <= MAX_WITHOUT_ESTIMATE && !isAnyDear() ? null : decided().rarest();
        double matches = rarest == null ? parts : decided().estimatedCandidates(sources.get(source), rarest);
        // an estimate can be too low, and none at all would mean that there is no such row
        return (int) Math.max(1, Math.min(matches, parts));
    }

    /**
     * @return whether a condition takes so long that it's left to the rows if the others leave few of them
     */
    private boolean isAnyDear()
    {
        for (SegmentCondition condition : conditions)
        {
            if (condition.isPattern() || condition.isLongWalk())
                return true;
        }
        return view.lookups(conditions) > KeyLookups.MAX_CHEAP_LOOKUPS;
    }

    /**
     * @return the condition that a row isn't a divided one that can't match, or that has its place in the order from another part
     */
    SegmentCondition isNotRuledOut() throws IOException
    {
        return isNot(WholeRows.Which.RULED_OUT);
    }

    /**
     * @return the conditions that a divided row can match and has the values that give its place in several parts
     */
    List<SegmentCondition> areReadByFirst() throws IOException
    {
        // a condition that is only a list of rows stands for the ranges themselves
        return List.of(SegmentCondition.union(List.of(canMatch())), isNot(WholeRows.Which.NOT_READ_BY_FIRST));
    }

    private SegmentCondition isNot(WholeRows.Which which) throws IOException
    {
        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, RowTest> tests = new IdentityHashMap<>();
        for (int source = 0; source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            JsonIndexView.Source rows = sources.get(source);
            int count = (int) Math.min(Integer.MAX_VALUE, countParts(source));
            if (source < view.segments().size())
                lists.put(view.segments().get(source).reader, unchecked(() -> decided().listed(rows, which, count)));
            else
                tests.put(view.searchedShard(source - view.segments().size()), decided().listed(rows, which, count));
        }
        return SegmentCondition.notRowsOf(lists, tests);
    }

    /**
     * @return whether {@link #isWhole} holds for all rows of a segment
     */
    boolean leavesOutNone(JsonIndexView.Segment segment)
    {
        return !hasRows(sources.indexOf(segment));
    }

    /**
     * @return what stands for the rows of a segment that {@link #isWhole} leaves out, {@code null} if a memtable has a part of some, as their number changes with each write
     */
    @Nullable
    HashCode leftOut(JsonIndexView.Segment segment)
    {
        int source = sources.indexOf(segment);
        if (inMemory.get(source) != null)
            return null;
        if (keysOfOthers == null)
            keysOfOthers = nameOf(others == null ? keysOf(view.segments()) : others);
        return keysOfOthers;
    }

    /**
     * @return the same for the same strings
     */
    static HashCode nameOf(Collection<String> strings)
    {
        Hasher hasher = Hashing.sha256().newHasher();
        for (String string : new TreeSet<>(strings))
            hasher.putInt(string.length()).putUnencodedChars(string);
        return hasher.hash();
    }

    /**
     * @return the condition that a row isn't divided
     */
    SegmentCondition isWhole()
    {
        return condition(true, AllOfSegment::new, this::allOfShard);
    }

    private interface RowsOfSource<T>
    {
        T of(int source) throws IOException;
    }

    private SegmentCondition condition(boolean isNegated, RowsOfSource<ListedRows> ofSegments, RowsOfSource<int[]> ofShards)
    {
        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, Supplier<int[]>> rows = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (source < view.segments().size())
                lists.put(view.segments().get(source).reader, unchecked(() -> ofSegments.of(source)));
            else
                // a page may not come to all shards
                rows.put(view.searchedShard(source - view.segments().size()), Suppliers.memoize(unchecked(() -> ofShards.of(source))::get)::get);
        }
        return isNegated ? SegmentCondition.notRows(lists, rows) : SegmentCondition.rows(lists, rows);
    }

    private interface IOSupplier<T>
    {
        T get() throws IOException;
    }

    private static <T> Supplier<T> unchecked(IOSupplier<T> supplier)
    {
        return () -> {
            try
            {
                return supplier.get();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        };
    }

    private WholeRows decided() throws IOException
    {
        if (decided == null)
        {
            decided = decided(conditions, allColumns(), place, nowInSec);
            view.closeWithThis(decided);
        }
        return decided;
    }

    private WholeRows decided(List<SegmentCondition> conditions, Collection<String> columns, @Nullable WholeRows.Place place, long nowInSec) throws IOException
    {
        List<JsonIndexView.Source> withColumns = new ArrayList<>(sources);
        withColumns.removeIf(source -> saying != null && !saying.contains(source));
        return new WholeRows(view, withColumns, conditions, columns, place, nowInSec, work);
    }

    private Set<String> allColumns()
    {
        Set<String> columns = new HashSet<>();
        for (String column : view.documents().types().keySet())
            columns.add(EscapedPaths.join(List.of(column)));
        columns.removeIf(view::isKeyColumn);
        return columns;
    }

    /**
     * @return false only if no rows have to be found by the first of the values that give the place
     */
    boolean canHaveRowsReadByFirst() throws IOException
    {
        return decided().canHaveRowsReadByFirst();
    }

    /**
     * Gives one part of each row that can match and has to be read for its place.
     */
    void forEachReadAtStart(RowConsumer consumer) throws IOException
    {
        if (place == null || !decided().canHaveRowsReadAtStart())
            return;
        if (place.needed == null)
        {
            decided().forEachReadAtStart(toTheEnd(consumer));
            return;
        }
        List<SegmentCondition> all = new ArrayList<>(conditions);
        all.add(nowInSec == NOTHING_EXPIRES ? place.needed : place.needed.orExpired(view.textPaths(), nowInSec, work));
        try (WholeRows rows = decided(all, allColumns(), place, nowInSec))
        {
            rows.forEachReadAtStart(toTheEnd(consumer));
        }
    }

    /**
     * Gives one part of each row that can match and has a part with an expired value, unless all of its parts have expired as a whole.
     *
     * @param columns with the values that give the place
     */
    void forEachExpired(Collection<String> columns, RowConsumer consumer) throws IOException
    {
        // other parts can be left of a row whose part with the value is gone
        SegmentCondition isGoneSoon = SegmentCondition.intersection(List.of(hasValue(columns), SegmentCondition.isGone(nowInSec, false, work)), work);
        List<SegmentCondition> expired = new ArrayList<>(conditions);
        expired.add(SegmentCondition.union(List.of(SegmentCondition.hasExpired(columns, nowInSec, work), isGoneSoon)));
        try (WholeRows rows = decided(expired, allColumns(), null, nowInSec))
        {
            rows.forEach(WholeRows.Which.CAN_MATCH, toTheEnd(consumer));
        }
    }

    private static WholeRows.RowConsumer toTheEnd(RowConsumer consumer)
    {
        return (source, row) -> {
            consumer.accept(source, row);
            return true;
        };
    }

    private int[] allOfShard(int source) throws IOException
    {
        work.hold(this, sources.get(source), Integer.BYTES * countInMemory(source));
        FixedBitSet marks = new FixedBitSet(Math.max(1, rowCount(source)));
        for (SharedInMemory.Rows ofOther : inMemory.get(source))
            ofOther.mark(marks.getBits(), 0, marks.length());
        work.spend((int) Math.min(Integer.MAX_VALUE, countInMemory(source)) * SearchSteps.ENTRY);
        int[] rows = new int[marks.cardinality()];
        int row = -1;
        for (int i = 0; i < rows.length; i++)
            rows[i] = row = marks.nextSetBit(row + 1);
        return rows;
    }

    /**
     * Counts the rows that match, as far as their parts tell it.
     *
     * @param conditions those of the constructor, all of them exact, but without the rows that only match if something has expired, which the constructor needs as well
     * @param columns the paths of all columns that can have values
     * @param most how many rows can be read
     * @param rest gets a part of each row that only a read can decide
     * @return how many rows match for sure, or -1 if too many would have to be read
     */
    long count(List<SegmentCondition> conditions, Collection<String> columns, long most, RowConsumer rest) throws IOException
    {
        // the number of all rows stays the same as long as the segments do
        boolean canBeKept = conditions.isEmpty() && isOfAllInSegments();
        Set<String> segments = canBeKept ? keysOf(view.segments()) : Collections.emptySet();
        long known = canBeKept ? view.sharedRows().countOfAll(segments) : -1;
        if (known >= 0)
            return known;
        long[] left = { most };
        long count;
        try (WholeRows rows = decided(conditions, columns, null, nowInSec))
        {
            count = rows.count((source, row) -> {
                if (--left[0] < 0)
                    return false;
                rest.accept(source, row);
                return true;
            });
        }
        if (canBeKept && left[0] == most)
            view.sharedRows().keepCountOfAll(segments, count);
        return count;
    }

    /**
     * @return whether these are all divided rows of the segments, of which nothing can expire, and no others
     */
    private boolean isOfAllInSegments() throws IOException
    {
        if (nowInSec != NOTHING_EXPIRES)
            return false;
        for (int source = 0; source < sources.size(); source++)
        {
            if (inMemory.get(source) != null)
                return false;
        }
        for (JsonIndexView.Segment segment : view.segments())
        {
            int[] runs = segment.rowsIn(work);
            if (segment.rowCount() > 0 && (runs.length != 2 || runs[0] != 0 || runs[1] != segment.rowCount()))
                return false;
        }
        return true;
    }

    /**
     * @param condition made of unions of others whose rows are counted
     */
    private double expectedRows(int source, SegmentCondition condition) throws IOException
    {
        double rows = 0;
        for (SegmentCondition member : condition.members())
        {
            double ofMember;
            if (!member.members().isEmpty())
                ofMember = expectedRows(source, member);
            else
                ofMember = ConditionEstimate.rows(view.searchedShard(source - view.segments().size()), member, 1, work);
            if (ofMember == ConditionEstimate.UNKNOWN_ROWS)
                return ofMember;
            rows += ofMember;
        }
        return rows;
    }

    private int[] notWhole(int source)
    {
        return source < view.segments().size() ? view.segments().get(source).segment.notWhole : view.shards().get(source - view.segments().size()).notWhole;
    }

    private static Set<String> keysOf(Collection<? extends JsonIndexView.Source> sources)
    {
        Set<String> keys = new HashSet<>();
        for (JsonIndexView.Source source : sources)
        {
            if (source instanceof JsonIndexView.Segment)
                keys.add(((JsonIndexView.Segment) source).segment.key());
        }
        return keys;
    }

    /**
     * @return the condition that a part has a value of one of the columns or deletes one
     */
    private static SegmentCondition hasPart(Collection<String> columns)
    {
        return SegmentCondition.union(List.of(hasValue(columns), SegmentCondition.hasDeletion(columns)));
    }

    static SegmentCondition hasValue(Collection<String> paths)
    {
        List<SegmentCondition> any = new ArrayList<>(paths.size());
        for (String path : paths)
            any.add(SegmentCondition.exists(path));
        return SegmentCondition.union(any);
    }
}
