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
import java.util.Comparator;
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
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.LongArrayList;
import com.carrotsearch.hppc.LongHashSet;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.primitives.Ints;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.KeyLookups;
import org.apache.cassandra.index.sai.disk.json.ListedRows;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowKeyLookUps;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.TableRows;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tracing.Tracing;
import org.apache.lucene.search.DocIdSetIterator;

/**
 * The rows that have documents in several sources of a view, each with a part of the row, for a search with some conditions. A row can match conditions that no
 * single part of it matches, so those that may match are found by the keys that match each condition in any source. The read of the row decides.
 */
final class DividedRows
{
    /** A condition that matches more than one row of so many is left to the read, as finding its rows would take longer than the search. */
    private static final int ROWS_FOR_A_MATCH = 64;
    @VisibleForTesting
    static volatile int minMatches = 4096;

    /** Whether a search in an order looks up the divided rows that match before its first row. */
    enum LookUpsOfOrder { BY_PRICE, ALWAYS, NEVER }

    @VisibleForTesting
    static volatile LookUpsOfOrder lookUps = LookUpsOfOrder.BY_PRICE;
    /** Tested against a condition at first, which tells how many of all will match. */
    @VisibleForTesting
    static volatile int rowsAtOnce = 1024;
    /** A search is ended before that limit if it will probably find so many times as many rows. */
    private static final int TIMES_OF_LIMIT = 2;
    /** To go through more of them for each row that is left costs more than to read it. */
    private static final long MATCHES_FOR_A_ROW = SearchSteps.ROW_READ / SearchSteps.ROW_TESTED;
    /** So few rows are read by their keys in any case. */
    private static final int MIN_ROWS_TO_COMPARE = 1000;
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    static final long NO_LIMIT = Long.MAX_VALUE;
    private static final int MAX_LOOKUPS_IN_MEMORY = 1000;
    private static final int LOOKUPS_AT_ONCE = 1024;
    /** Of new rows in a shard, for the lists. The next search goes on from there. */
    private static final int MAX_LOOKUPS_FOR_LISTS = 1 << 14;
    /** Of the parts without a place, for each kind of sort. */
    private static final int MAX_BOUNDS_WITHOUT_PLACE = 1 << 20;
    private static final int MAX_CHANGED_ROWS = 10_000;
    /** Of a memtable or a new sstable, for each kind of sort. */
    private static final int MAX_KEPT_CHANGES = 1 << 20;
    /** A search that looks up more rows than these to leave out parts of them wants lists for that. */
    @VisibleForTesting
    static volatile int minLookUps = 1000;
    /** How many rows a walk through all segments goes through in the time of a look-up of one row in them, about. */
    @VisibleForTesting
    static volatile int stepsOfWalkPerLookUp = 8;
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
    /** How many rows of all sources together can match a condition that is looked up, or {@link #NO_LIMIT} if each segment has its own limit. */
    private final long limitOfAll;
    /** For each source the rows that may match, ascending, or {@code null} for all that are divided. */
    @Nullable
    private int[][] candidates;
    /** The condition by which a search finds the divided rows when it gets to them, in place of {@link #candidates} that are looked up before. */
    @Nullable
    private SegmentCondition leading;
    private boolean isAnyLeftOut;
    @Nullable
    private LeadingCondition counts;
    private final int stepsOfARead;
    /** What the next step of {@link #lookUpLeftOut} costs, in rows that could be read instead. */
    private long costOfLookUps;
    private boolean isCostCounted;
    /** Conditions that a candidate may not match. */
    private final List<SegmentCondition> leftOut = new ArrayList<>();
    /** How many were left out so far, as too many rows match them. */
    private int leftOutCount;
    /** The memory of what is held only until some rows are found is counted for it. */
    private final Object temporary = new Object();
    /** For paths the conditions that a part has a value there and that it can take one away. */
    private final Map<List<String>, List<SegmentCondition>> conditionsOfValues = new HashMap<>();
    /** For columns the condition that a part has a value of one or deletes one. */
    private final Map<List<String>, List<SegmentCondition>> conditionsOfParts = new HashMap<>();
    /** The rows of each shard that match such a condition, which are asked for with a few keys at a time. */
    private final Map<SegmentCondition, RowSet[]> matchingInMemory = new IdentityHashMap<>();
    private long bytesInMemory;
    /** The rows that {@link #forEachWithoutPlace} has given, whose parts have no other place. */
    private final Set<RowKey> given = new HashSet<>();
    private long bytesOfGiven;
    private long bytesHeld;
    /** Of the rows that may match, until that changes. */
    @Nullable
    private SegmentCondition ofCandidates;

    /**
     * @param view with {@link JsonIndexView#dividedRows}
     */
    DividedRows(JsonIndexView view, List<SegmentCondition> conditions, SearchLimit work) throws IOException
    {
        this(view, conditions, null, 0, work);
    }

    /**
     * @param read how a search reads the rows of a page, or {@code null} if it needs all that match. Each row that a condition is left out for is read then
     * @param wanted the number of rows that a page of a search in an order needs
     */
    DividedRows(JsonIndexView view, List<SegmentCondition> conditions, @Nullable ConditionChoice.Read read, int wanted, SearchLimit work) throws IOException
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
            inMemory.add(compared.sharedWithMemtables(sources.get(i), other -> true));
            isShared[i] = i < view.segments().size() && !view.sharedRows().isEmpty(view.segments().get(i).segment);
            hasRows |= hasRows(i);
        }
        isEmpty = !hasRows;
        limitOfAll = read == null || read == ConditionChoice.Read.IN_NO_ORDER ? NO_LIMIT : isEmpty || conditions.isEmpty() ? 0 : limitOfOrder(wanted, read);
        // such a search can find them when it gets to them
        LeadingCondition choice = isEmpty || read != ConditionChoice.Read.IN_NO_ORDER ? null : counts();
        SegmentCondition first = choice == null ? null : choice.of(conditions);
        if (!isEmpty && (first == null || choice.areLookUpsBetter))
            findCandidatesIfPossible(conditions);
        // also if the look-ups found too many
        leading = candidates == null ? first : null;
        isAnyLeftOut = leading != null ? choice.isOneOfSeveral : limitOfAll != NO_LIMIT && !leftOut.isEmpty();
        stepsOfARead = read == null ? SearchSteps.ROW_READ : read.steps;
        // nobody knows before how many rows match all of the conditions
        costOfLookUps = isAnyLeftOut ? (long) (rowsToGoThrough(leading != null ? conditions : leftOut) * SearchSteps.ROW_TESTED / stepsOfARead) : 0;
        if (leading != null)
            Tracing.trace("Rows with columns in several SSTables or memtables are found by {} when the search gets to them", leading.paths());
        else if (!isEmpty)
            Tracing.trace("{} rows with columns in several SSTables or memtables can match", candidates == null ? "All" : count(candidates));
    }

    /**
     * A search in an order can go on without the look-ups if they don't fit its memory.
     */
    private void findCandidatesIfPossible(List<SegmentCondition> conditions) throws IOException
    {
        try
        {
            findCandidates(conditions, true);
        }
        catch (FilterTooLargeException e)
        {
            if (limitOfAll == NO_LIMIT)
                throw e;
            candidates = null;
            work.release(temporary);
            work.release(this, temporary);
            leftOut.clear();
            for (SegmentCondition condition : conditions)
            {
                if (condition.isKnownFromParts())
                    leftOut.add(condition);
            }
        }
    }

    /**
     * @return about how many rows it takes to find those that match all of the conditions. For each of them that is what is fewer, its matches or the rows that can match
     */
    private double rowsToGoThrough(List<SegmentCondition> conditions) throws IOException
    {
        long canMatch = candidates != null ? count(candidates) : countParts();
        double rows = 0;
        for (SegmentCondition condition : conditions)
            rows += condition.isKnownFromParts() ? Math.min(canMatch, counts().matches(condition)) : 0;
        return rows;
    }

    private void findCandidates(List<SegmentCondition> conditions, boolean hasLimit) throws IOException
    {
        findCandidates(matchAll(conditions, Long.MAX_VALUE, hasLimit, leftOut));
    }

    private void findCandidates(@Nullable Matches matches) throws IOException
    {
        candidates = matches == null ? null : inAllSources(matches);
        work.release(temporary);
        work.hold(this, temporary, bytesOfCandidates());
    }

    /**
     * With the bounds of their runs.
     */
    private long bytesOfCandidates()
    {
        return candidates == null ? 0 : 3L * Integer.BYTES * count(candidates);
    }

    private static long count(int[][] rows)
    {
        long count = 0;
        for (int[] ofSource : rows)
            count += ofSource.length;
        return count;
    }

    /**
     * @param place as {@link FilterConditions#addDividedRows}. A condition on it isn't left to the read
     * @return whether rows that some of the conditions rule out are read, and {@link #lookUpLeftOut} can find out which
     */
    boolean isAnyLeftOut(@Nullable String place)
    {
        if (!isAnyLeftOut || place == null)
            return isAnyLeftOut;
        for (SegmentCondition condition : leftOut)
        {
            if (!condition.isAt(place))
                return true;
        }
        return false;
    }

    /**
     * As many as the next step costs, so that a search never takes longer than about twice the better way.
     *
     * @return how many rows a search should read in vain before it calls {@link #lookUpLeftOut}, until that changes it
     */
    long readsBeforeLookUps()
    {
        return costOfLookUps;
    }

    /**
     * Finds the rows that match all of the conditions, however many match one of them. Only the memory of the search is a limit then. If to look up those that are left
     * costs more than to find them, it only notes that, and the search should read as many first.
     *
     * @param conditions those of the constructor
     * @return false if nothing has changed
     */
    boolean lookUpLeftOut(List<SegmentCondition> conditions) throws IOException
    {
        if (candidates == null)
        {
            List<SegmentCondition> stillLeftOut = new ArrayList<>();
            leftOutCount = 0;
            try
            {
                Matches matches = matchAll(conditions, Long.MAX_VALUE, false, stillLeftOut);
                // a read asks as many SSTables for the row, so it costs more with each of them as well
                long cost = matches == null ? 0 : (long) matches.places.size() * SearchSteps.LOOKUP_IN_ORDER / stepsOfARead;
                if (!isCostCounted && cost > costOfLookUps)
                {
                    isCostCounted = true;
                    costOfLookUps = cost;
                    work.release(temporary);
                    Tracing.trace("{} parts of rows match, which are looked up after {} reads in vain", matches.places.size(), cost);
                    return false;
                }
                leftOut.clear();
                leftOut.addAll(stillLeftOut);
                findCandidates(matches);
            }
            catch (FilterTooLargeException e)
            {
                // the search can go on as before
                candidates = null;
                work.release(temporary);
                work.release(this, temporary);
            }
        }
        isAnyLeftOut = false;
        testCandidates();
        Tracing.trace("After many were read, {} rows with columns in several SSTables or memtables can match", candidates == null ? "all" : count(candidates));
        if (candidates == null)
            return false;
        // the rows of the leading condition
        for (JsonIndexView.Source source : sources)
            work.release(this, source);
        leading = null;
        return true;
    }

    private LeadingCondition counts()
    {
        if (counts == null)
            counts = new LeadingCondition();
        return counts;
    }

    private long rowCount()
    {
        long rows = 0;
        for (int source = 0; source < sources.size(); source++)
            rows += rowCount(source);
        return rows;
    }

    private int rowCount(int source)
    {
        JsonIndexView.Source rows = sources.get(source);
        return rows instanceof JsonIndexView.Segment ? ((JsonIndexView.Segment) rows).rowCount() : ((JsonIndexView.Shard) rows).end;
    }

    /**
     * If a condition has a share of all rows, a walk in the order tests about wanted / share entries, and reads the divided ones among them that don't match in vain. The
     * look-ups are for that share of the divided rows. Both cost the same if share * share / (1 - share) = wanted * price of a read / (price of a look-up * all rows).
     *
     * @return how many divided rows can match a condition for the look-ups to cost less than the walk
     */
    private long limitOfOrder(int wanted, ConditionChoice.Read read) throws IOException
    {
        if (lookUps != LookUpsOfOrder.BY_PRICE)
            return lookUps == LookUpsOfOrder.ALWAYS ? NO_LIMIT / (2 * TIMES_OF_LIMIT) : 0;
        view.askForEdges(work);
        double ratio = (double) wanted * read.steps / ((double) SearchSteps.LOOKUP_IN_ORDER * countRows());
        double share = (Math.sqrt(ratio * ratio + 4 * ratio) - ratio) / 2;
        return (long) (share * countDivided());
    }

    /**
     * @return about how many rows in the ranges of the search are divided, as if each had two parts. If they have more, {@link #countRows} is too high by as much
     */
    private long countDivided() throws IOException
    {
        double parts = 0;
        for (int source = 0; source < sources.size(); source++)
            parts += countParts(source) * partInRanges(source);
        return (long) (parts / 2);
    }

    /**
     * @return about how many rows are in the ranges of the search
     */
    private long countRows() throws IOException
    {
        double undivided = 0;
        for (int source = 0; source < sources.size(); source++)
            undivided += (rowCount(source) - countParts(source)) * partInRanges(source);
        return Math.max(1, (long) undivided + countDivided());
    }

    /**
     * @return for a shard the part of the rows of all segments
     */
    private double partInRanges(int source) throws IOException
    {
        int segments = view.segments().size();
        long all = 0;
        long inRanges = 0;
        for (int segment = source < segments ? source : 0; segment < (source < segments ? source + 1 : segments); segment++)
        {
            all += rowCount(segment);
            int[] runs = view.segments().get(segment).rowsIn(work);
            for (int i = 0; i < runs.length; i += 2)
                inRanges += runs[i + 1] - runs[i];
        }
        return all == 0 ? 1 : (double) inRanges / all;
    }

    private long countParts()
    {
        long parts = 0;
        for (int source = 0; source < sources.size(); source++)
            parts += countParts(source);
        return parts;
    }

    private long countParts(int source)
    {
        // a row can be shared with several others
        return Math.min(rowCount(source), countInMemory(source) + (isShared[source] ? view.sharedRows().count(view.segments().get(source).segment) : 0));
    }

    @Nullable
    SegmentCondition leading()
    {
        return leading;
    }

    /**
     * @return how many of so many rows can match a condition that is looked up
     */
    private static long limit(long rows)
    {
        return Math.max(minMatches, rows / ROWS_FOR_A_MATCH);
    }

    /**
     * @param before how many match in the sources before
     */
    private long limitOfSource(int source, long before)
    {
        return sources.get(source) instanceof JsonIndexView.Segment ? before + limit(rowCount(source)) : NO_LIMIT;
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
     * Chooses the condition by which a search in no order finds the divided rows. If a row matches, one of its parts matches that condition by itself, whichever parts have
     * the rest. Conditions that all have to match lead by the one that the fewest rows match, as each can match in another part, and alternatives only all together.
     * <p>
     * Rows that match it and not the others are read for nothing. So the look-ups are better if at least two conditions match few rows. If a condition isn't known to match few,
     * the search finds out by the rows that it reads, see {@link #lookUpLeftOut}.
     */
    private final class LeadingCondition
    {
        /** To count more rows in the memtables takes too long. */
        private static final int MAX_COUNTED_IN_MEMORY = 10_000;
        /** In all sources together, for one condition. */
        private static final int MAX_LOOKUPS_TO_COUNT = 1000;

        /** With no more rows a condition matches few. */
        private final double few;
        private final long allRows;
        /** Whether the other conditions are left out. */
        private boolean isOneOfSeveral;
        /** Whether at least two conditions match few rows. */
        private boolean areLookUpsBetter;
        /** About how many rows match each condition that was counted. */
        private final Map<SegmentCondition, Double> counted = new IdentityHashMap<>();
        /** The sources with rows. The smaller ones say less about the others. */
        private final List<Integer> largestFirst = new ArrayList<>();

        private LeadingCondition()
        {
            for (int source = 0; source < sources.size(); source++)
            {
                if (rowCount(source) > 0)
                    largestFirst.add(source);
            }
            largestFirst.sort(Comparator.comparingInt(source -> -rowCount(source)));
            long largest = largestFirst.isEmpty() ? 0 : rowCount(largestFirst.get(0));
            allRows = rowCount();
            few = largest == 0 ? 0 : (double) limit(largest) * allRows / largest;
        }

        /**
         * @return {@code null} if no part can tell for any of the conditions
         */
        @Nullable
        private SegmentCondition of(List<SegmentCondition> conditions) throws IOException
        {
            SegmentCondition fewest = fewest(conditions);
            return fewest == null || conditions.contains(fewest) ? fewest : fewest.copy();
        }

        @Nullable
        private SegmentCondition fewest(List<SegmentCondition> conditions) throws IOException
        {
            List<SegmentCondition> all = new ArrayList<>(conditions.size());
            for (SegmentCondition condition : conditions)
            {
                if (condition.isKnownFromParts())
                    all.add(leading(condition));
            }
            if (all.size() <= 1)
                return all.isEmpty() ? null : all.get(0);

            isOneOfSeveral = true;
            askForLookups(all);
            SegmentCondition fewest = null;
            double matchesOfFewest = 0;
            int withFew = 0;
            for (SegmentCondition condition : all)
            {
                double matches = matches(condition);
                if (matches <= few)
                    withFew++;
                if (fewest == null || matches < matchesOfFewest)
                {
                    fewest = condition;
                    matchesOfFewest = matches;
                }
            }
            areLookUpsBetter |= withFew > 1;
            return fewest;
        }

        private SegmentCondition leading(SegmentCondition condition) throws IOException
        {
            if (condition.isIntersection())
                return fewest(condition.members());
            if (!condition.isUnion())
                return condition;
            List<SegmentCondition> all = new ArrayList<>(condition.members().size());
            for (SegmentCondition member : condition.members())
                all.add(leading(member));
            return all.equals(condition.members()) ? condition : SegmentCondition.union(all);
        }

        private void askForLookups(List<SegmentCondition> conditions)
        {
            List<SegmentReader> segments = new ArrayList<>();
            for (JsonIndexView.Segment segment : view.segments())
            {
                if (segment.rowCount() > 0)
                    segments.add(segment.reader);
            }
            List<SegmentCondition> asked = new ArrayList<>(conditions);
            asked.removeIf(condition -> !isCounted(condition));
            KeyLookups.askForConditions(segments, asked, work);
        }

        /**
         * @return whether to count the matches takes less than it is for
         */
        private boolean isCounted(SegmentCondition condition)
        {
            return (long) condition.lookups() * sources.size() <= MAX_LOOKUPS_TO_COUNT;
        }

        /**
         * Counts until it is clear that more than few rows match. Those seen stand for the others then.
         *
         * @return about how many rows of all segments and shards match, more than there are if nobody knows. A segment can have only some of the columns, so one of them isn't enough
         */
        private double matches(SegmentCondition condition) throws IOException
        {
            if (!condition.isKnownFromParts())
                return allRows + 1;
            if (condition.isIntersection())
            {
                double fewest = allRows + 1;
                for (SegmentCondition member : condition.members())
                    fewest = Math.min(fewest, matches(member));
                return fewest;
            }
            if (condition.isUnion())
            {
                double matches = 0;
                for (SegmentCondition member : condition.members())
                {
                    double ofMember = matches(member);
                    if (ofMember > allRows)
                        return ofMember;
                    matches += ofMember;
                }
                return Math.min(allRows, matches);
            }
            Double known = counted.get(condition);
            if (known != null)
                return known;
            double matches = isCounted(condition) ? count(condition) : ConditionEstimate.UNKNOWN_ROWS;
            if (matches == ConditionEstimate.UNKNOWN_ROWS)
                return allRows + 1;
            counted.put(condition, matches);
            return matches;
        }

        private double count(SegmentCondition condition) throws IOException
        {
            double matches = 0;
            double inMemory = 0;
            long rows = 0;
            for (int i = 0; i < largestFirst.size() && matches <= few; i++)
            {
                int source = largestFirst.get(i);
                rows += rowCount(source);
                double ofSource;
                if (source < view.segments().size())
                    ofSource = ConditionEstimate.rows(view.segments().get(source).reader, view.segments().get(source), condition, work);
                else
                    ofSource = ConditionEstimate.rows(view.searchedShard(source - view.segments().size()), condition,
                                                      (long) Math.max(0, Math.min(few - matches, MAX_COUNTED_IN_MEMORY - inMemory)), work);
                if (ofSource == ConditionEstimate.UNKNOWN_ROWS)
                    return ofSource;
                matches += ofSource;
                inMemory += source < view.segments().size() ? 0 : ofSource;
            }
            return matches <= few ? matches : Math.min(allRows, matches * allRows / rows);
        }
    }

    /**
     * The rows of a segment that have a value at a path in one of their parts, as far as a look-up tells. They are looked for a few at a time while a search goes on.
     */
    private final class WithValue implements ListedRows
    {
        private static final int MAX_ROWS_AT_ONCE = 1024;

        private final int source;
        private final JsonIndexView.Segment segment;
        private final String path;
        /** {@code null} if there are lists, which don't know this segment. */
        @Nullable
        private final LookUps lookUps;
        /** From the lists, once there are some. */
        @Nullable
        private ListedRows known;
        private final ListedRows divided;
        /** Those with a value from {@link #start} to {@link #end}. */
        private int[] found = new int[0];
        private int start;
        private int end;
        private int rowsAtOnce;

        private WithValue(int source, String path, @Nullable LookUps lookUps) throws IOException
        {
            this.source = source;
            this.lookUps = lookUps;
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
            while (known == null && from != DocIdSetIterator.NO_MORE_DOCS)
            {
                if (from < start || from >= end)
                    search(from);
                int position = Arrays.binarySearch(found, from);
                position = position < 0 ? ~position : position;
                if (position < found.length)
                    return found[position];
                // otherwise it would look up all rows for a few that a search wants, and the read rejects them as well
                if (known == null && found.length == 0 && rowsAtOnce == MAX_ROWS_AT_ONCE)
                    return DocIdSetIterator.NO_MORE_DOCS;
                from = end;
            }
            return known == null ? DocIdSetIterator.NO_MORE_DOCS : known.firstFrom(from);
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
            return known == null ? keepWithValue(rows, divided.filter(rows, size)) : known.filter(rows, size);
        }

        private int keepWithValue(int[] rows, int size) throws IOException
        {
            if (size == 0)
                return 0;
            RowKey[] keys = new RowKey[size];
            view.lookUp(size, i -> keys[i] = segment.rowKey(rows[i]), work);
            BitSet withValue = haveValue(Arrays.asList(keys), path);
            int kept = 0;
            for (int i = withValue.nextSetBit(0); i >= 0; i = withValue.nextSetBit(i + 1))
                rows[kept++] = rows[i];
            ListedRows runs = lookUps == null ? null : lookUps.add(size, source);
            if (runs != null)
                known = runs;
            return kept;
        }

        @Override
        public void close()
        {
            divided.close();
        }
    }

    /**
     * What a filter for a missing value looks up until there are lists.
     */
    private final class LookUps
    {
        private final PartsWithoutPlace parts;
        private long count;
        private boolean areListsWanted;
        private boolean areListsTried;
        @Nullable
        private ListedRows[] withValue;

        private LookUps(PartsWithoutPlace parts)
        {
            this.parts = parts;
        }

        /**
         * @param size how many rows were looked up
         * @return the rows with a value in the segment, {@code null} if there are no lists for it
         */
        @Nullable
        private ListedRows add(int size, int source) throws IOException
        {
            count += size;
            if (count > minLookUps && !areListsWanted)
            {
                areListsWanted = true;
                parts.want();
                view.findSkippedParts();
            }
            PartsWithoutPlace.Lists lists = areListsWanted && !areListsTried ? view.lists(view.withoutPlace().get(parts.sort)) : null;
            if (lists != null)
            {
                int[][] changed = changedSince(lists);
                if (changed != null)
                    withValue = withValue(lists, changed, listedInMemory(parts.sort, lists));
            }
            return withValue == null ? null : withValue[source];
        }

        /**
         * @return {@code null} if the lists can't be used
         */
        @Nullable
        private int[][] changedSince(PartsWithoutPlace.Lists lists) throws IOException
        {
            areListsTried = true;
            return work.tryHold(DividedRows.this, parts, lists.bytes()) ? DividedRows.this.changedSince(lists, parts.sort.paths) : null;
        }
    }

    /**
     * @return for each segment the rows with a value, {@code null} for one that is newer than the lists
     */
    private ListedRows[] withValue(PartsWithoutPlace.Lists lists, int[][] changed, ListedInMemory[] inMemory)
    {
        ListedRows[] withValue = new ListedRows[view.segments().size()];
        for (int source = 0; source < withValue.length; source++)
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            int[] runs = lists.of(segment.segment);
            if (runs == null)
                continue;
            int[] fromMemory = new int[0];
            // a row can have a value for sure by a part in memory, or share its part with it only
            for (ListedInMemory ofShard : inMemory)
            {
                if (ofShard != null)
                    fromMemory = PartsWithoutPlace.merge(fromMemory, ofShard.onDisk[source]);
            }
            withValue[source] = ListedRows.ofRuns(runs, segment.rowCount(), fromMemory, changed[source]);
        }
        return withValue;
    }

    /**
     * @return the condition that no part has a value at the path. A part without one matches a filter for a missing value by itself, and the read would reject it
     */
    SegmentCondition withoutValue(String path) throws IOException
    {
        PartsWithoutPlace parts = view.withoutPlace().get(PartsWithoutPlace.Sort.missing(path));
        PartsWithoutPlace.Lists known = view.lists(parts);
        LookUps lookUps = new LookUps(parts);
        int[][] changed = known == null ? null : lookUps.changedSince(known);
        if (changed != null)
            return withoutValue(parts, known, changed);

        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, Supplier<int[]>> rows = new IdentityHashMap<>();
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
                        return new WithValue(source, path, lookUps);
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
            int[] withAny = found.toArray();
            rows.put(view.searchedShard(source - view.segments().size()), () -> withAny);
        }
        return SegmentCondition.notRows(lists, rows);
    }

    private SegmentCondition withoutValue(PartsWithoutPlace parts, PartsWithoutPlace.Lists lists, int[][] changed) throws IOException
    {
        ListedInMemory[] listed = listedInMemory(parts.sort, lists);
        ListedRows[] withValue = withValue(lists, changed, listed);
        Map<SegmentReader, Supplier<ListedRows>> onDisk = new IdentityHashMap<>();
        Map<MemorySearch.Shard, Supplier<int[]>> inMemory = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (source >= view.segments().size())
            {
                int[] ofShard = without(listed[source - view.segments().size()].rows, changed[source]);
                inMemory.put(view.searchedShard(source - view.segments().size()), () -> ofShard);
                continue;
            }
            JsonIndexView.Segment segment = view.segments().get(source);
            ListedRows runs = withValue[source];
            if (runs == null)
            {
                onDisk.put(segment.reader, () -> {
                    try
                    {
                        return new WithValue(source, parts.sort.paths.get(0), null);
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                });
                continue;
            }
            onDisk.put(segment.reader, () -> runs);
        }
        return SegmentCondition.notRows(onDisk, inMemory);
    }

    /**
     * @param most how many matches it is worth to go through, a condition with more is left out
     * @param leftOut gets the conditions that a candidate may not match, {@code null} if nobody asks for them
     * @return the parts of the rows that may match, {@code null} for all
     */
    @Nullable
    private Matches matchAll(List<SegmentCondition> conditions, long most, boolean hasLimit, @Nullable List<SegmentCondition> leftOut) throws IOException
    {
        Matches all = null;
        for (SegmentCondition condition : fewestFirst(conditions))
        {
            int before = leftOutCount;
            boolean isFirst = all == null;
            Matches matches = matches(condition, all == null ? most : Math.min(most, MATCHES_FOR_A_ROW * all.tokens.size()), hasLimit);
            // the look-ups don't help with the others either
            if (matches == null && condition.isKnownFromParts())
                leftOutCount++;
            // the tokens of the first ones are kept
            if (matches == null || !isFirst)
                release(condition);
            if (leftOut != null && leftOutCount > before && condition.isKnownFromParts())
                leftOut.add(condition);
            if (all != null && matches != null)
                all.retain(LongHashSet.from(matches.tokens.toArray()));
            else if (matches != null)
                all = matches;
            if (all != null && all.tokens.isEmpty())
                break;
        }
        return all;
    }

    /**
     * Gives back what the matches of a condition took.
     */
    private void release(SegmentCondition condition)
    {
        work.release(temporary, condition);
        for (SegmentCondition member : condition.members())
            release(member);
    }

    private List<SegmentCondition> fewestFirst(List<SegmentCondition> conditions) throws IOException
    {
        if (conditions.size() <= 1)
            return conditions;
        Map<SegmentCondition, Double> matches = new IdentityHashMap<>();
        for (SegmentCondition condition : conditions)
            matches.put(condition, counts().matches(condition));
        List<SegmentCondition> sorted = new ArrayList<>(conditions);
        sorted.sort(Comparator.comparingDouble(matches::get));
        return sorted;
    }

    /**
     * @param hasLimit whether a condition is also left out that matches many rows of a segment, however many are worth it
     */
    @Nullable
    private Matches matches(SegmentCondition condition, long most, boolean hasLimit) throws IOException
    {
        if (!condition.isKnownFromParts())
            return null;
        if (condition.isIntersection())
            return matchAll(condition.members(), most, hasLimit, null);
        Matches any = new Matches();
        if (condition.isUnion())
        {
            for (SegmentCondition member : condition.members())
            {
                Matches matches = matches(member, most, hasLimit);
                if (matches == null || hasLimit && any.tokens.size() + matches.tokens.size() > limitOfAll)
                    return null;
                any.addAll(matches);
            }
            return any;
        }
        // the key pages are only read if there aren't too many in all of them
        IntArrayList[] rows = new IntArrayList[sources.size()];
        long found = 0;
        for (int i = 0; i < rows.length; i++)
        {
            rows[i] = matching(i, condition, found, most, !hasLimit ? NO_LIMIT : limitOfAll == NO_LIMIT ? limitOfSource(i, found) : limitOfAll);
            if (rows[i] == null)
                return null;
            found += rows[i].size();
        }
        for (int i = 0; i < rows.length; i++)
            addAll(i, rows[i], any);
        readTokens(any);
        return any;
    }

    /**
     * Reads the tokens of the matches that have only their places yet.
     */
    private void readTokens(Matches matches) throws IOException
    {
        int first = matches.tokens.size();
        long[] tokens = new long[matches.places.size() - first];
        view.lookUp(tokens.length, i -> tokens[i] = token((int) (matches.places.get(first + i) >>> 32), (int) matches.places.get(first + i)), work);
        for (long token : tokens)
            matches.tokens.add(token);
    }

    /**
     * Adds the places of the divided rows of a source that match.
     *
     * @return false if too many rows of a segment match
     */
    private boolean addMatches(int source, SegmentCondition condition, Matches matches) throws IOException
    {
        int found = matches.places.size();
        IntArrayList rows = matching(source, condition, found, Long.MAX_VALUE, limitOfSource(source, found));
        if (rows == null)
            return false;
        addAll(source, rows, matches);
        return true;
    }

    private void addAll(int source, IntArrayList rows, Matches matches)
    {
        for (int i = 0; i < rows.size(); i++)
            matches.places.add(place(source, rows.get(i)));
    }

    /**
     * @param before how many match in the sources before
     * @return the divided rows of a source that match, {@code null} if there are too many together with those before
     */
    @Nullable
    private IntArrayList matching(int source, SegmentCondition condition, long before, long most, long limit) throws IOException
    {
        IntArrayList rows = new IntArrayList();
        if (!hasRows(source))
            return rows;
        if (sources.get(source) instanceof JsonIndexView.Shard)
        {
            MemtableDocuments.Shard documents = ((JsonIndexView.Shard) sources.get(source)).documents;
            if (!view.canHaveRowsIn(documents.bounds))
                return rows;
            RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, work).iterator();
            long passed = before;
            try (Walk divided = new Walk(source))
            {
                for (int row = found.next(); row != RowIterator.END; row = found.next())
                {
                    if (++passed > most)
                        return null;
                    if (!divided.contains(row) || !view.isInRanges(documents.key(row)))
                        continue;
                    rows.add(row);
                    if (before + rows.size() > limit)
                        return null;
                    if ((rows.size() & ROWS_BETWEEN_CHECKS - 1) == 0 && !work.tryHold(temporary, condition, BYTES_OF_A_MATCH * (before + rows.size() + ROWS_BETWEEN_CHECKS)))
                        return null;
                }
            }
            return work.tryHold(temporary, condition, BYTES_OF_A_MATCH * (before + rows.size())) ? rows : null;
        }

        JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
        int[] ranges = segment.rowsIn(work);
        if (ranges.length == 0)
            return rows;
        long left = Math.min(most, limit) - before;
        int[] batch = new int[rowsAtOnce];
        try (ListedRows divided = listed(source); RowSearch search = search(segment, divided, condition, ranges))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
            {
                if (rows.size() + size > left || !work.tryHold(temporary, condition, BYTES_OF_A_MATCH * (before + rows.size() + size)))
                    return null;
                if (limit != NO_LIMIT && search.projectedRows() > TIMES_OF_LIMIT * left)
                    return null;
                rows.add(batch, 0, size);
            }
        }
        work.spend(SearchSteps.ROW_TESTED * rows.size());
        return rows;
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
     * The shards of a memtable with divided rows, which is asked for ascending keys. Only one of them can have a key.
     */
    private final class ShardOfKey
    {
        private final Memtable memtable;
        private final List<Integer> ascending = new ArrayList<>();
        private int place;

        private ShardOfKey(Memtable memtable)
        {
            this.memtable = memtable;
        }

        private AbstractBounds<PartitionPosition> bounds(int source)
        {
            return ((JsonIndexView.Shard) sources.get(source)).documents.bounds;
        }

        /**
         * @return -1 if none can have it
         */
        private int of(RowKey key)
        {
            while (place < ascending.size() && isBefore(bounds(ascending.get(place)).right, key.partitionKey))
                place++;
            return place < ascending.size() && bounds(ascending.get(place)).contains(key.partitionKey) ? ascending.get(place) : -1;
        }

        private boolean isBefore(PartitionPosition end, PartitionPosition key)
        {
            return !end.isMinimum() && end.compareTo(key) < 0;
        }
    }

    private List<ShardOfKey> shardsOfKeys()
    {
        List<ShardOfKey> all = new ArrayList<>();
        for (int source = view.segments().size(); source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            Memtable memtable = ((JsonIndexView.Shard) sources.get(source)).memtable;
            // those of a memtable follow each other
            if (all.isEmpty() || all.get(all.size() - 1).memtable != memtable)
                all.add(new ShardOfKey(memtable));
            all.get(all.size() - 1).ascending.add(source);
        }
        return all;
    }

    /**
     * @param byToken the tokens and places of parts, ascending
     * @return the key of each row once
     */
    private List<RowKey> keys(long[][] byToken, int start, int end) throws IOException
    {
        RowKey[] ofParts = new RowKey[end - start];
        view.lookUp(ofParts.length, i -> ofParts[i] = sources.get((int) (byToken[start + i][1] >>> 32)).rowKey((int) byToken[start + i][1]), work);
        List<RowKey> keys = new ArrayList<>(end - start);
        int firstOfToken = 0;
        for (int i = start; i < end; i++)
        {
            if (i == start || byToken[i][0] != byToken[i - 1][0])
                firstOfToken = keys.size();
            RowKey key = ofParts[i - start];
            if (!has(keys, firstOfToken, key))
                keys.add(key);
        }
        return keys;
    }

    private static boolean has(List<RowKey> keys, int first, RowKey key)
    {
        for (int i = first; i < keys.size(); i++)
        {
            if (keys.get(i).equals(key))
                return true;
        }
        return false;
    }

    /**
     * @return the rows of the keys in the segments with divided rows
     */
    private RowsOfKeys find(List<RowKey> keys, boolean findsDeletions) throws IOException
    {
        for (int source = 0; source < view.segments().size(); source++)
            work.spend(hasRows(source) ? SearchSteps.LOOKUP_IN_ORDER * keys.size() : 0);
        return RowsOfKeys.find(view, keys, this::hasRows, key -> true, findsDeletions, temporary, work);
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
        List<ShardOfKey> shards = shardsOfKeys();
        IntArrayList[] rows = new IntArrayList[sources.size()];
        int size = 0;
        for (int start = 0; start < byToken.length; )
        {
            int end = Math.min(byToken.length, start + RowKeyLookUps.AT_ONCE);
            // those with the same token stay together
            while (end < byToken.length && byToken[end][0] == byToken[end - 1][0])
                end++;
            List<RowKey> keys = keys(byToken, start, end);
            long bytesOfKeys = 0;
            for (RowKey key : keys)
                bytesOfKeys += JsonCount.BYTES_OF_A_KEY + key.partitionKey.getKey().remaining();
            work.hold(temporary, byToken, bytesOfKeys);
            RowsOfKeys found = find(keys, false);
            for (int i = 0; i < found.size(); i++)
            {
                int source = found.segment(i);
                if (found.row(i) < 0)
                    continue;
                if (rows[source] == null)
                    rows[source] = new IntArrayList();
                rows[source].add(found.row(i));
                if ((++size & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.hold(temporary, matches, (long) Integer.BYTES * (size + ROWS_BETWEEN_CHECKS) * 2);
            }
            for (RowKey key : keys)
            {
                for (ShardOfKey shard : shards)
                {
                    int source = shard.of(key);
                    if (source < 0)
                        continue;
                    work.spend(SearchSteps.LOOKUP_IN_MEMORY);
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
            start = end;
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
        if (ofCandidates == null)
            ofCandidates = asCondition(false);
        return ofCandidates;
    }

    /**
     * @return a condition that all other rows match
     */
    SegmentCondition notCandidates() throws IOException
    {
        return asCondition(true);
    }

    private SegmentCondition asCondition(boolean isNegated) throws IOException
    {
        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, Supplier<int[]>> rows = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (!(sources.get(source) instanceof JsonIndexView.Segment))
            {
                // a page may not come to all shards
                rows.put(view.searchedShard(source - view.segments().size()), candidates != null ? () -> candidates[source] : Suppliers.memoize(() -> ofShard(source))::get);
                continue;
            }
            JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
            ListedRows known = candidates == null ? null : listed(source);
            lists.put(segment.reader, () -> known != null ? known : new AllOfSegment(source));
        }
        return isNegated ? SegmentCondition.notRows(lists, rows) : SegmentCondition.rows(lists, rows);
    }

    /**
     * @return the divided rows of a shard, only those that match the leading condition if there is one
     */
    private int[] ofShard(int source)
    {
        try
        {
            return leading == null ? allOfShard(source) : ofShard(source, leading);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private int[] ofShard(int source, SegmentCondition condition) throws IOException
    {
        IntArrayList rows = new IntArrayList();
        // a search in the shard can ask for these rows, and goes on to hold what it has
        RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, new OwnMemory(work)).iterator();
        try (Walk divided = new Walk(source))
        {
            for (int row = found.next(); row != RowIterator.END; row = found.next())
            {
                if (!divided.contains(row))
                    continue;
                rows.add(row);
                if ((rows.size() & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.hold(this, sources.get(source), (long) Integer.BYTES * (rows.size() + ROWS_BETWEEN_CHECKS));
            }
        }
        work.hold(this, sources.get(source), (long) Integer.BYTES * rows.size());
        return rows.toArray();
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
     * @param most {@link #NO_LIMIT} for all, however many they are
     * @return false if they are more than that, or can be, and none was given
     */
    boolean forEachWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace, long most, RowConsumer consumer) throws IOException
    {
        try
        {
            int[][] rows;
            try
            {
                rows = findWithoutPlace(columns, hasPlace, most);
            }
            catch (FilterTooLargeException e)
            {
                if (most == NO_LIMIT)
                    throw e;
                return false;
            }
            if (rows == null)
            {
                forEachCandidate(consumer);
                return true;
            }
            for (int source = 0; source < sources.size(); source++)
            {
                for (int row : rows[source])
                    acceptOnce(source, row, consumer);
            }
            return true;
        }
        finally
        {
            work.release(temporary);
        }
    }

    /**
     * @return {@code null} for all candidates, if nobody knows which of them
     */
    @Nullable
    private int[][] findWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace, long most) throws IOException
    {
        Matches withPlace = hasPlace == null ? null : new Matches();
        for (int source = 0; source < sources.size() && withPlace != null; source++)
        {
            if (!addMatches(source, hasPlace, withPlace))
                withPlace = null;
        }
        if (withPlace != null)
            readTokens(withPlace);
        Matches wanted = new Matches();
        if (columns != null && !addInSeveral(hasPart(columns), wanted))
        {
            if (withPlace == null && most != NO_LIMIT)
                throw new FilterTooLargeException("Nobody knows how many rows have no place");
            if (withPlace == null)
                return null;
            wanted = withPlace;
        }
        else
        {
            addDeleted(wanted);
            if (withPlace != null)
                wanted.retain(LongHashSet.from(withPlace.tokens.toArray()));
        }
        // several can be of one row
        if (LongHashSet.from(wanted.tokens.toArray()).size() > most)
            throw new FilterTooLargeException("More than " + most + " rows have no place");
        return inAllSources(wanted);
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
         * for a path in a value that is written as a whole, if another part has a value without it.
         */
        private boolean isSure;
        /** Whether the part that is asked about has one itself. */
        private boolean isInPart;
    }

    /**
     * @return whether a row can have something of the columns in several parts, as far as that is known without a look at the rows
     */
    boolean canBeInSeveral(List<String> columns) throws IOException
    {
        SegmentCondition part = hasPart(columns);
        boolean[] hasPart = new boolean[sources.size()];
        for (int source = 0; source < hasPart.length; source++)
            hasPart[source] = hasRows(source) && hasAnyDivided(source, part);
        int segments = view.segments().size();
        for (int i = 0; i < hasPart.length; i++)
        {
            if (!hasPart[i])
                continue;
            for (int j = i + 1; j < hasPart.length; j++)
            {
                if (hasPart[j] && (j >= segments ? !areOfOneMemtable(i, j) : view.sharedRows().canShare(view.segments().get(i).segment, view.segments().get(j).segment)))
                    return true;
            }
        }
        return false;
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
            else if (source < view.segments().size())
                ofMember = ConditionEstimate.rows(view.segments().get(source).reader, view.segments().get(source), member, work);
            else
                ofMember = ConditionEstimate.rows(view.searchedShard(source - view.segments().size()), member, 1, work);
            if (ofMember == ConditionEstimate.UNKNOWN_ROWS)
                return ofMember;
            rows += ofMember;
        }
        return rows;
    }

    /**
     * Its shards never have the same row.
     */
    private boolean areOfOneMemtable(int source, int shard)
    {
        int segments = view.segments().size();
        return source >= segments && view.shards().get(source - segments).memtable == view.shards().get(shard - segments).memtable;
    }

    /**
     * @return whether a divided row of the source matches
     */
    private boolean hasAnyDivided(int source, SegmentCondition condition) throws IOException
    {
        // so an update of other columns needs no search
        if (expectedRows(source, condition) == 0)
            return false;
        if (source < view.segments().size())
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            int[] ranges = segment.rowsIn(work);
            if (ranges.length == 0)
                return false;
            try (ListedRows divided = listed(source); RowSearch search = search(segment, divided, condition, ranges))
            {
                return search.next(new int[1]) > 0;
            }
        }
        RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, work).iterator();
        try (Walk divided = new Walk(source))
        {
            for (int row = found.next(); row != RowIterator.END; row = found.next())
            {
                if (divided.contains(row))
                    return true;
            }
        }
        return false;
    }

    /**
     * @return the rows of which several parts have something of the columns, or can have
     */
    BitSet areInSeveral(List<RowKey> keys, List<String> columns) throws IOException
    {
        BitSet several = new BitSet();
        BitSet[] parts = matchingParts(keys, conditionsOfParts.computeIfAbsent(columns, key -> List.of(hasPart(key))), several)[0];
        BitSet before = new BitSet();
        for (BitSet ofSource : parts)
        {
            BitSet again = (BitSet) ofSource.clone();
            again.and(before);
            several.or(again);
            before.or(ofSource);
        }
        return several;
    }

    /**
     * @return whether the row was read at the start, so that its parts have no other place
     */
    boolean isGiven(RowKey key)
    {
        return given.contains(key);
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
        Values[] values = values(keys, paths, sourceOfKey);
        for (int i = 0; i < values.length; i++)
        {
            boolean isGiven = given.contains(keys.get(i));
            // Several parts of a divisible place would have to be read together. A part with null, an object or an array can itself give the row its missing place.
            boolean hasPlace = values[i].isSure && !values[i].isInPart && !(values[i].source == Values.SEVERAL && isDivisible);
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
        return values(keys, paths, null);
    }

    /**
     * @param sourceOfKey the source of a part of each row, {@code null} if it doesn't matter
     */
    private Values[] values(List<RowKey> keys, List<String> paths, @Nullable List<JsonIndexView.Source> sourceOfKey) throws IOException
    {
        BitSet deleted = new BitSet();
        BitSet[][] parts = matchingParts(keys, conditionsOfValues.computeIfAbsent(paths, key -> List.of(hasValue(key), canTakeAway(key))), deleted);
        return values(parts, deleted, keys.size(), sourceOfKey);
    }

    /**
     * @param parts for each source the rows with a part that has a value, and those with one that can take values away
     */
    private Values[] values(BitSet[][] parts, BitSet deleted, int count, @Nullable List<JsonIndexView.Source> sourceOfKey)
    {
        Values[] values = new Values[count];
        for (int i = 0; i < values.length; i++)
        {
            values[i] = new Values();
            int deleting = Values.NONE;
            for (int source = 0; source < sources.size(); source++)
            {
                if (parts[0][source].get(i))
                {
                    values[i].source = values[i].source == Values.NONE ? source : Values.SEVERAL;
                    values[i].isInPart |= sourceOfKey != null && sources.get(source) == sourceOfKey.get(i);
                }
                if (parts[1][source].get(i))
                    deleting = deleting == Values.NONE ? source : Values.SEVERAL;
            }
            boolean isLeft = deleting == Values.NONE || deleting != Values.SEVERAL && parts[0][deleting].get(i);
            values[i].isSure = values[i].source != Values.NONE && isLeft && !deleted.get(i);
        }
        return values;
    }

    /**
     * @param deleted gets the keys with a deletion of the row in a source, or a part that isn't indexed whole and can have one
     * @return for each of the conditions and each source the keys with a part there that matches
     */
    private BitSet[][] matchingParts(List<RowKey> keys, List<SegmentCondition> conditions, BitSet deleted) throws IOException
    {
        return matchingParts(keys, conditions, deleted, null);
    }

    /**
     * @param seen gets the row of each part by its source, {@code null} if nobody asks for them
     */
    private BitSet[][] matchingParts(List<RowKey> keys, List<SegmentCondition> conditions, BitSet deleted, @Nullable BitSet[] seen) throws IOException
    {
        Map<RowKey, IntArrayList> positions = new LinkedHashMap<>();
        for (int i = 0; i < keys.size(); i++)
            positions.computeIfAbsent(keys.get(i), key -> new IntArrayList()).add(i);
        RowsOfKeys onDisk = find(new ArrayList<>(positions.keySet()), true);
        List<IntArrayList> positionsOfKeys = new ArrayList<>(positions.values());
        int pair = 0;
        BitSet[][] matching = new BitSet[conditions.size()][sources.size()];
        for (int source = 0; source < sources.size(); source++)
        {
            for (BitSet[] ofCondition : matching)
                ofCondition[source] = new BitSet();
            if (!hasRows(source))
                continue;
            Map<Integer, IntArrayList> byRow = new TreeMap<>();
            for (; pair < onDisk.size() && onDisk.segment(pair) == source; pair++)
            {
                int row = onDisk.row(pair);
                if (row < 0)
                    continue;
                byRow.put(row, positionsOfKeys.get(onDisk.key(pair)));
                if (onDisk.isDeletion(pair) || isNotWhole(source, row))
                    set(deleted, positionsOfKeys.get(onDisk.key(pair)));
            }
            if (source >= view.segments().size())
            {
                for (Map.Entry<RowKey, IntArrayList> key : positions.entrySet())
                {
                    work.spend(SearchSteps.LOOKUP_IN_MEMORY);
                    int row = sources.get(source).find(key.getKey());
                    if (row < 0)
                        continue;
                    byRow.put(row, key.getValue());
                    if (sources.get(source).hash(row) == KeyedRows.DELETION || isNotWhole(source, row))
                        set(deleted, key.getValue());
                }
            }
            int[] rows = Ints.toArray(byRow.keySet());
            for (int i = 0; seen != null && i < rows.length; i++)
                seen[source].set(rows[i]);
            for (int i = 0; i < matching.length; i++)
            {
                IntArrayList found = matching(source, conditions.get(i), rows);
                for (int n = 0; n < found.size(); n++)
                    set(matching[i][source], byRow.get(found.get(n)));
            }
        }
        work.release(temporary, view);
        return matching;
    }

    private boolean isNotWhole(int source, int row)
    {
        return Arrays.binarySearch(notWhole(source), row) >= 0;
    }

    private int[] notWhole(int source)
    {
        return source < view.segments().size() ? view.segments().get(source).segment.notWhole : view.shards().get(source - view.segments().size()).notWhole;
    }

    private static void set(BitSet bits, IntArrayList positions)
    {
        for (int i = 0; i < positions.size(); i++)
            bits.set(positions.get(i));
    }

    /**
     * @return the condition that a part takes away what another one has at the paths
     */
    private SegmentCondition canTakeAway(List<String> paths)
    {
        Set<String> columns = new LinkedHashSet<>();
        List<SegmentCondition> any = new ArrayList<>();
        for (String path : paths)
        {
            List<String> segments = EscapedPaths.split(path);
            String column = EscapedPaths.join(segments.subList(0, 1));
            columns.add(column);
            List<String> whole = view.documents().writtenWhole(segments);
            if (whole == null)
                any.add(SegmentCondition.exists(column));
            else if (whole.size() < segments.size())
                any.add(SegmentCondition.intersection(List.of(SegmentCondition.exists(EscapedPaths.join(whole)), SegmentCondition.not(SegmentCondition.exists(path))), work));
        }
        any.add(SegmentCondition.hasDeletion(columns));
        return SegmentCondition.union(any);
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
    private int[][] findWithoutPlaceOnDisk(PartsWithoutPlace.Sort sort) throws IOException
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
                PartsOnDisk parts = new PartsOnDisk(source, hasValue(sort.paths), canTakeAway(sort.paths));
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
                    findWithoutPlace(ofToken, sort);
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
                    work.hold(found, found, Integer.BYTES * bounds);
            }
            int[][] onDisk = new int[found.length][];
            for (int source = 0; source < found.length; source++)
                onDisk[source] = found[source].toArray();
            Tracing.trace("Found the rows whose place in the order is in another one of {} SSTables, among {} parts", all.size(), rows);
            return onDisk;
        }
        finally
        {
            work.release(found);
            FileUtils.closeQuietly(all);
        }
    }

    /**
     * @param ofToken the parts with a token, which can be those of several keys. It tells each of them whether its place is in another one
     */
    private static void findWithoutPlace(List<PartsOnDisk> ofToken, PartsWithoutPlace.Sort sort) throws IOException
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
        if (withValue == null || !isSure || areSeveral && sort.isDivisible)
            return;
        for (PartsOnDisk part : ofToken)
        {
            if ((!part.hasValue || sort.isFilter) && TableRows.compareKeys(part.segment, part.row, withValue.segment, withValue.row) == 0)
                part.withoutPlace = part.row;
        }
    }

    /**
     * Finds the rows that the lists don't tell about any more, as a part in a memtable or in a newer sstable can have taken their value away. Those of a memtable are kept, so
     * that each search only looks up what was written since the last one.
     *
     * @return for each source its parts of these rows, ascending, or {@code null} if there are too many
     */
    @Nullable
    private int[][] changedSince(PartsWithoutPlace.Lists lists, List<String> paths) throws IOException
    {
        int segments = view.segments().size();
        int[][] changed = new int[sources.size()][];
        Arrays.fill(changed, new int[0]);
        for (int changing = 0; changing < sources.size(); changing++)
        {
            if (!hasRows(changing) || changing < segments && lists.of(view.segments().get(changing).segment) != null)
                continue;
            Object key = changing < segments ? view.segments().get(changing).segment : view.shards().get(changing - segments).documents;
            PartsWithoutPlace.Changes changes = lists.changes(key, view.ranges());
            synchronized (changes)
            {
                if (!addChanges(changes, changing, lists, paths))
                    return null;
                for (int source = 0; source < segments; source++)
                {
                    if (source != changing)
                        changed[source] = PartsWithoutPlace.merge(changed[source], changes.onDisk.of(view.segments().get(source).segment));
                }
                // only while a memtable is flushed there are parts of a row in two of them
                IntArrayList[] inShards = new IntArrayList[sources.size() - segments];
                for (int i = 0; i < changes.rows.size(); i++)
                {
                    for (int source = segments; source < sources.size(); source++)
                    {
                        if (source == changing || !hasRows(source) || changing >= segments && view.shards().get(source - segments).memtable == view.shards().get(changing - segments).memtable)
                            continue;
                        if (changes.rows.size() > MAX_CHANGED_ROWS)
                            return null;
                        work.spend(SearchSteps.LOOKUP_IN_MEMORY);
                        int part = sources.get(source).find(sources.get(changing).rowKey(changes.rows.get(i)));
                        if (part < 0)
                            continue;
                        if (inShards[source - segments] == null)
                            inShards[source - segments] = new IntArrayList();
                        inShards[source - segments].add(part);
                    }
                }
                for (int source = segments; source < sources.size(); source++)
                {
                    if (inShards[source - segments] != null)
                        changed[source] = PartsWithoutPlace.merge(changed[source], ascending(inShards[source - segments]));
                }
            }
        }
        return changed;
    }

    /**
     * @return false if there are too many
     */
    private boolean addChanges(PartsWithoutPlace.Changes changes, int changing, PartsWithoutPlace.Lists lists, List<String> paths) throws IOException
    {
        int segments = view.segments().size();
        int end = changing < segments ? view.segments().get(changing).rowCount() : view.shards().get(changing - segments).end;
        IntArrayList added = changes.end >= end ? new IntArrayList() : takingAway(changing, paths, changes.end, MAX_KEPT_CHANGES - changes.rows.size());
        if (added == null)
            return false;
        long before = changes.onDisk.count();
        addPartsOnDisk(changes.onDisk, changing, changes.rows.toArray(), added, lists);
        changes.rows.addAll(added);
        lists.addToFound(added.size() + changes.onDisk.count() - before);
        changes.end = end;
        return true;
    }

    /**
     * Looks up the parts of rows in the segments that the lists know.
     *
     * @param before the rows of the source whose parts were looked up in the segments that there were then
     * @param added others
     */
    private void addPartsOnDisk(PartsWithoutPlace.PartsOnDisk onDisk, int ofRows, int[] before, IntArrayList added, PartsWithoutPlace.Lists lists) throws IOException
    {
        IntArrayList all = null;
        for (int source = 0; source < view.segments().size(); source++)
        {
            SSTableSegment segment = view.segments().get(source).segment;
            if (source == ofRows || !hasRows(source) || lists.of(segment) == null)
                continue;
            // that of a compaction comes to lists that are there
            IntArrayList rows = added;
            if (!onDisk.knows(segment))
            {
                if (all == null)
                {
                    all = new IntArrayList();
                    all.add(before, 0, before.length);
                    all.addAll(added);
                }
                rows = all;
            }
            IntArrayList parts = new IntArrayList();
            for (int i = 0; i < rows.size(); i++)
            {
                work.spend(SearchSteps.LOOKUP_IN_ORDER);
                int part = sources.get(source).find(sources.get(ofRows).rowKey(rows.get(i)));
                if (part >= 0)
                    parts.add(part);
            }
            onDisk.add(segment, ascending(parts));
        }
    }

    /**
     * @param from a row
     * @return the rows of a source from this one on that can take away what another source has at the paths, or {@code null} if there are more than so many
     */
    @Nullable
    private IntArrayList takingAway(int source, List<String> paths, int from, int max) throws IOException
    {
        IntArrayList rows = new IntArrayList();
        if (source >= view.segments().size())
        {
            JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
            RowIterator found = view.searchedShard(source - view.segments().size()).rows(List.of(canTakeAway(paths)), true, work).iterator();
            for (int row = found.advance(from); row != RowIterator.END && rows.size() <= max; row = found.next())
                rows.add(row);
            if (shard.documents.needsRows())
            {
                for (int row : allOfShard(source))
                {
                    if (row >= from && shard.documents.isDeletion(row))
                        rows.add(row);
                }
            }
            for (int row : shard.notWhole)
            {
                if (row >= from)
                    rows.add(row);
            }
            return rows.size() > max ? null : rows;
        }

        JsonIndexView.Segment segment = view.segments().get(source);
        int[] deletions = segment.hasDeletions() ? segment.segment.deletions() : new int[0];
        if (deletions == null || deletions.length + segment.segment.notWhole.length > max)
            return null;
        rows.add(deletions, 0, deletions.length);
        rows.add(segment.segment.notWhole, 0, segment.segment.notWhole.length);
        int[] ranges = segment.rowsIn(work);
        if (ranges.length == 0)
            return new IntArrayList();
        int[] batch = new int[1024];
        try (ListedRows divided = new AllOfSegment(source); RowSearch search = search(segment, divided, canTakeAway(paths), ranges))
        {
            for (int size = search.next(batch); size > 0 && rows.size() <= max; size = search.next(batch))
                rows.add(batch, 0, size);
        }
        return rows.size() > max ? null : rows;
    }

    /**
     * Brings the lists up to the segments of this view, which has to have all rows of them, without conditions and memtables.
     *
     * @param open the segments of the table, also those of sstables that aren't in it yet
     * @param flushed the shards of the memtable that one of the segments is written from
     */
    void update(PartsWithoutPlace parts, Collection<SSTableSegment> open, Collection<MemtableDocuments.Shard> flushed) throws IOException
    {
        PartsWithoutPlace.Lists known = parts.lists();
        List<Integer> added = notIn(known);
        if (known != null && added.isEmpty())
        {
            Map<String, int[]> left = known.of(open);
            if (left.size() < known.size())
                view.withoutPlace().set(parts, known, known.withSame(left));
            return;
        }
        int[][] found = find(parts.sort, known, added);
        if (found == null)
        {
            parts.setTooLong();
            return;
        }
        // a new one can have deleted what one has that isn't in this view, if they overlap
        List<SSTableSegment> left = new ArrayList<>();
        for (SSTableSegment segment : open)
        {
            boolean overlaps = false;
            for (int source : added)
                overlaps |= view.segments().get(source).segment.overlaps(segment);
            if (known != null && !overlaps)
                left.add(segment);
        }
        Map<String, int[]> onDisk = known == null ? new HashMap<>() : known.of(left);
        for (int source = 0; source < found.length; source++)
            onDisk.put(view.segments().get(source).segment.key(), found[source]);
        view.withoutPlace().set(parts, known, known == null ? new PartsWithoutPlace.Lists(onDisk) : known.with(onDisk, added.size() == 1 ? flushed : Collections.emptyList()));
    }

    /**
     * Adds the list of a segment that is about to take the place of others with the same rows. The others keep theirs, as searches still use them.
     *
     * @param open as for {@link #update}
     * @param originals the sstables of these others
     */
    void add(PartsWithoutPlace parts, SSTableSegment merged, Collection<SSTableSegment> open, Set<Descriptor> originals) throws IOException
    {
        PartsWithoutPlace.Lists known = parts.lists();
        if (known == null || known.of(merged) != null)
            return;
        // one that is flushed at the same time can have deleted what this one has
        Set<SSTableSegment> others = Collections.newSetFromMap(new IdentityHashMap<>());
        others.addAll(open);
        for (JsonIndexView.Segment segment : view.segments())
            others.remove(segment.segment);
        for (SSTableSegment other : others)
        {
            if (known.of(other) != null && !originals.contains(other.descriptor) && other.overlaps(merged))
                return;
        }
        int source = 0;
        while (view.segments().get(source).segment != merged)
            source++;
        int[][] found = find(parts.sort, known, List.of(source));
        if (found == null)
            return;
        Map<String, int[]> onDisk = known.of(open);
        onDisk.put(merged.key(), found[source]);
        view.withoutPlace().set(parts, known, known.withSame(onDisk));
    }

    /**
     * @return the places of the segments that the lists don't know
     */
    private List<Integer> notIn(@Nullable PartsWithoutPlace.Lists known)
    {
        List<Integer> added = new ArrayList<>();
        for (int source = 0; source < view.segments().size(); source++)
        {
            if (known == null || known.of(view.segments().get(source).segment) == null)
                added.add(source);
        }
        return added;
    }

    /**
     * @return for each segment the runs of its parts without a place, {@code null} if there are too many
     */
    @Nullable
    private int[][] find(PartsWithoutPlace.Sort sort, @Nullable PartsWithoutPlace.Lists known, List<Integer> added) throws IOException
    {
        long rows = 0;
        for (JsonIndexView.Segment segment : view.segments())
            rows += view.sharedRows().count(segment.segment);
        long rowsOfAdded = 0;
        for (int source : added)
            rowsOfAdded += view.sharedRows().count(view.segments().get(source).segment);
        return known == null || rowsOfAdded * stepsOfWalkPerLookUp > rows ? findWithoutPlaceOnDisk(sort) : lookUpAdded(known, added, sort);
    }

    /**
     * Decides again about each row that one of the new segments has a part of.
     *
     * @return for each segment the runs of its parts without a place
     */
    private int[][] lookUpAdded(PartsWithoutPlace.Lists known, List<Integer> added, PartsWithoutPlace.Sort sort) throws IOException
    {
        int count = view.segments().size();
        IntArrayList[] without = new IntArrayList[count];
        IntArrayList[] others = new IntArrayList[count];
        for (int source = 0; source < count; source++)
        {
            without[source] = new IntArrayList();
            others[source] = new IntArrayList();
        }
        List<RowKey> keys = new ArrayList<>(1024);
        for (int source : added)
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            if (!isShared[source])
                continue;
            try (SharedRows.Reader shared = view.sharedRows().open(segment.segment))
            {
                int row = shared.firstFrom(0);
                while (row != DocIdSetIterator.NO_MORE_DOCS)
                {
                    keys.clear();
                    for (; row != DocIdSetIterator.NO_MORE_DOCS && keys.size() < 1024; row = shared.firstFrom(row + 1))
                        keys.add(segment.rowKey(row));
                    lookUp(keys, sort, without, others);
                }
            }
        }
        int[][] onDisk = new int[count][];
        long bounds = 0;
        for (int source = 0; source < count; source++)
        {
            int[] before = known.of(view.segments().get(source).segment);
            int[] left = before == null ? new int[0] : PartsWithoutPlace.without(before, PartsWithoutPlace.runsOf(ascending(others[source])));
            onDisk[source] = PartsWithoutPlace.with(left, ascending(without[source]));
            bounds += onDisk[source].length;
        }
        return bounds > MAX_BOUNDS_WITHOUT_PLACE ? null : onDisk;
    }

    /**
     * @param without gets for each segment the parts whose place is in another one
     * @param others gets the other parts of the rows
     */
    private void lookUp(List<RowKey> keys, PartsWithoutPlace.Sort sort, IntArrayList[] without, IntArrayList[] others) throws IOException
    {
        int[][] rows = new int[without.length][];
        BitSet[] deletions = new BitSet[without.length];
        for (int source = 0; source < rows.length; source++)
        {
            rows[source] = new int[keys.size()];
            Arrays.fill(rows[source], -1);
            deletions[source] = new BitSet();
        }
        RowsOfKeys all = find(keys, true);
        for (int i = 0; i < all.size(); i++)
        {
            rows[all.segment(i)][all.key(i)] = all.row(i);
            deletions[all.segment(i)].set(all.key(i), all.isDeletion(i));
        }
        BitSet[] withValue = new BitSet[without.length];
        BitSet[] takingAway = new BitSet[without.length];
        SegmentCondition hasValue = hasValue(sort.paths);
        SegmentCondition canTakeAway = canTakeAway(sort.paths);
        for (int source = 0; source < rows.length; source++)
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            withValue[source] = new BitSet();
            takingAway[source] = new BitSet();
            Map<Integer, Integer> byRow = new TreeMap<>();
            for (int i = 0; i < keys.size(); i++)
            {
                int row = rows[source][i];
                if (row < 0)
                    continue;
                byRow.put(row, i);
                if (deletions[source].get(i) || Arrays.binarySearch(segment.segment.notWhole, row) >= 0)
                    takingAway[source].set(i);
            }
            int[] found = Ints.toArray(byRow.keySet());
            IntArrayList matching = matching(source, hasValue, found);
            for (int i = 0; i < matching.size(); i++)
                withValue[source].set(byRow.get(matching.get(i)));
            matching = matching(source, canTakeAway, found);
            for (int i = 0; i < matching.size(); i++)
                takingAway[source].set(byRow.get(matching.get(i)));
        }
        for (int i = 0; i < keys.size(); i++)
        {
            int values = 0;
            int taking = 0;
            boolean isSure = true;
            for (int source = 0; source < rows.length; source++)
            {
                values += withValue[source].get(i) ? 1 : 0;
                taking += takingAway[source].get(i) ? 1 : 0;
                isSure &= !takingAway[source].get(i) || withValue[source].get(i);
            }
            isSure &= taking <= 1 && (sort.isDivisible ? values == 1 : values > 0);
            for (int source = 0; source < rows.length; source++)
            {
                if (rows[source][i] >= 0)
                    (isSure && (!withValue[source].get(i) || sort.isFilter) ? without : others)[source].add(rows[source][i]);
            }
        }
    }

    private static int[] ascending(IntArrayList rows)
    {
        int[] sorted = rows.toArray();
        Arrays.sort(sorted);
        int size = 0;
        for (int row : sorted)
        {
            if (size == 0 || sorted[size - 1] != row)
                sorted[size++] = row;
        }
        return Arrays.copyOf(sorted, size);
    }

    /**
     * The rows of a shard that the lists of a kind have.
     */
    private static final class ListedInMemory
    {
        /** Ascending. */
        private final int[] rows;
        /** For a filter their parts in each segment, ascending. */
        private final int[][] onDisk;

        private ListedInMemory(int[] rows, int[][] onDisk)
        {
            this.rows = rows;
            this.onDisk = onDisk;
        }
    }

    /**
     * @return for each shard, {@code null} for one without divided rows
     */
    private ListedInMemory[] listedInMemory(PartsWithoutPlace.Sort sort, PartsWithoutPlace.Lists lists) throws IOException
    {
        int segments = view.segments().size();
        ListedInMemory[] listed = new ListedInMemory[sources.size() - segments];
        for (int shard = 0; shard < listed.length; shard++)
        {
            if (hasRows(segments + shard))
                listed[shard] = listedInMemory(segments + shard, sort, lists);
        }
        return listed;
    }

    /**
     * Looks at the rows of a shard that were added since the last search.
     *
     * @return those of its parts without a value for the place in rows that have it from another part, or with a value from any for a filter
     */
    private ListedInMemory listedInMemory(int source, PartsWithoutPlace.Sort sort, PartsWithoutPlace.Lists lists) throws IOException
    {
        JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
        PartsWithoutPlace.InMemory known = lists.of(shard.documents);
        synchronized (known)
        {
            int from = known.end(view.ranges());
            // a search for a few rows doesn't look up all others for the next ones
            if (candidates != null && candidates[source].length <= Math.min(MAX_LOOKUPS_IN_MEMORY, shard.end - from))
            {
                IntArrayList rows = keepListed(source, sort, candidates[source]);
                PartsWithoutPlace.PartsOnDisk onDisk = new PartsWithoutPlace.PartsOnDisk();
                if (sort.isFilter)
                    addPartsOnDisk(onDisk, source, new int[0], rows, lists);
                return new ListedInMemory(rows.toArray(), sort.isFilter ? ofSegments(onDisk) : null);
            }
            if (from < shard.end && view.takenAt - lists.madeAt >= 0)
                addToLists(source, sort, lists, known, from);
            else if (sort.isFilter)
            {
                PartsWithoutPlace.PartsOnDisk onDisk = known.onDisk().copy();
                addPartsOnDisk(onDisk, source, known.rows(), new IntArrayList(), lists);
                lists.addToFound(onDisk.count() - known.onDisk().count());
                known.set(onDisk);
            }
            return new ListedInMemory(known.rows(), sort.isFilter ? ofSegments(known.onDisk()) : null);
        }
    }

    private int[][] ofSegments(PartsWithoutPlace.PartsOnDisk onDisk)
    {
        int[][] rows = new int[view.segments().size()][];
        for (int source = 0; source < rows.length; source++)
            rows[source] = onDisk.of(view.segments().get(source).segment);
        return rows;
    }

    /**
     * Some at a time, which stay if the search has to stop.
     */
    private void addToLists(int source, PartsWithoutPlace.Sort sort, PartsWithoutPlace.Lists lists, PartsWithoutPlace.InMemory known, int from) throws IOException
    {
        JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
        int[] rows = new int[LOOKUPS_AT_ONCE];
        int size = 0;
        int count = 0;
        try (Walk divided = new Walk(source))
        {
            SegmentCondition condition = sort.isFilter ? SegmentCondition.isDocument() : SegmentCondition.not(hasValue(sort.paths));
            RowIterator wanted = view.searchedShard(source - view.segments().size()).rows(List.of(condition), true, work).iterator();
            for (int row = wanted.advance(from); row != RowIterator.END && count < MAX_LOOKUPS_FOR_LISTS; row = wanted.next())
            {
                // the view doesn't have the sstables without a key in its ranges, which can have a part of another row
                if (!divided.contains(row) || !view.isInRanges(shard.documents.key(row)))
                    continue;
                rows[size++] = row;
                if (size < rows.length)
                    continue;
                add(source, sort, lists, known, rows, row + 1);
                count += size;
                size = 0;
            }
        }
        if (count < MAX_LOOKUPS_FOR_LISTS)
            add(source, sort, lists, known, Arrays.copyOf(rows, size), shard.end);
    }

    private void add(int source, PartsWithoutPlace.Sort sort, PartsWithoutPlace.Lists lists, PartsWithoutPlace.InMemory known, int[] rows, int end) throws IOException
    {
        IntArrayList listed = keepListed(source, sort, rows);
        PartsWithoutPlace.PartsOnDisk onDisk = known.onDisk();
        if (sort.isFilter)
        {
            onDisk = onDisk.copy();
            addPartsOnDisk(onDisk, source, known.rows(), listed, lists);
        }
        lists.addToFound(listed.size() + onDisk.count() - known.onDisk().count());
        known.add(listed.toArray(), onDisk, view.ranges(), end);
    }

    /**
     * @param rows of a shard, ascending
     * @return those that the lists of the kind have
     */
    private IntArrayList keepListed(int source, PartsWithoutPlace.Sort sort, int[] rows) throws IOException
    {
        JsonIndexView.Source shard = sources.get(source);
        IntArrayList listed = new IntArrayList();
        List<RowKey> keys = new ArrayList<>(LOOKUPS_AT_ONCE);
        for (int first = 0; first < rows.length; first += keys.size())
        {
            keys.clear();
            for (int i = first; i < Math.min(rows.length, first + LOOKUPS_AT_ONCE); i++)
                keys.add(shard.rowKey(rows[i]));
            Values[] values = values(keys, sort.paths, Collections.nCopies(keys.size(), shard));
            for (int i = 0; i < values.length; i++)
            {
                boolean hasPlace = values[i].isSure && (values[i].source != Values.SEVERAL || !sort.isDivisible);
                if (hasPlace && (sort.isFilter || !values[i].isInPart))
                    listed.add(rows[first + i]);
            }
        }
        return listed;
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
     * @param paths of the values that give the place
     * @param isDivisible whether several parts can each have some of these values
     * @return {@code null} if they aren't known, so that each entry has to be looked at
     */
    @Nullable
    SkippedParts skippedParts(List<String> paths, boolean isDivisible) throws IOException
    {
        PartsWithoutPlace parts = view.withoutPlace().get(new PartsWithoutPlace.Sort(paths, isDivisible));
        PartsWithoutPlace.Lists lists = view.lists(parts);
        // a copy of them is made for the search
        if (lists == null || !work.tryHold(this, parts, 2 * lists.bytes()))
            return null;
        int[][] searched = new int[view.segments().size()][];
        for (int source = 0; source < searched.length; source++)
        {
            int[] ranges = view.segments().get(source).rowsIn(work);
            int[] without = lists.of(view.segments().get(source).segment);
            searched[source] = without == null ? ranges : PartsWithoutPlace.without(ranges, without);
        }
        Map<MemorySearch.Shard, Supplier<int[]>> inMemory = new IdentityHashMap<>();
        for (int source = searched.length; source < sources.size(); source++)
        {
            int[] without = hasRows(source) ? listedInMemory(source, parts.sort, lists).rows : new int[0];
            if (without.length > 0)
                inMemory.put(view.searchedShard(source - searched.length), () -> without);
        }
        return new SkippedParts(searched, inMemory.isEmpty() ? null : SegmentCondition.notRows(Collections.emptyMap(), inMemory));
    }

    /**
     * Lets the lists for a sort be made in the background, and kept up from then on.
     */
    void wantSkippedParts(List<String> paths, boolean isDivisible)
    {
        view.withoutPlace().get(new PartsWithoutPlace.Sort(paths, isDivisible)).want();
        view.findSkippedParts();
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

    /**
     * For a search for all rows. A row is there if a part has a row marker or a value and no other part deletes something.
     *
     * @param columns the paths of all columns that can have values
     * @param most how many rows can be read
     * @param rest gets a part of each row that only a read can decide
     * @return how many rows are there for sure, or -1 if too many would have to be read
     */
    long countWithoutRead(Collection<String> columns, long most, RowConsumer rest) throws IOException
    {
        // a read asks the same sources for the row and costs more in each, so only the reads count
        long mostToRead = Math.min(most, mostToRead());
        List<SegmentCondition> conditions = List.of(SegmentCondition.not(SegmentCondition.hasNoValue()), SegmentCondition.hasDeletion(columns), SegmentCondition.hasNoValue());
        // of the rows that were looked up from a part in a source before
        BitSet[] seen = new BitSet[sources.size()];
        Arrays.setAll(seen, source -> new BitSet());
        work.hold(this, seen, rowCount() / Byte.SIZE);
        long found = 0;
        long left = 0;
        for (int source = 0; source < sources.size(); source++)
        {
            if (!hasRows(source))
                continue;
            int[] rows = allInRanges(source, seen[source]);
            for (int start = 0; start < rows.length; start += LOOKUPS_AT_ONCE)
            {
                int[] some = Arrays.copyOfRange(rows, start, Math.min(rows.length, start + LOOKUPS_AT_ONCE));
                RowKey[] keys = new RowKey[some.length];
                JsonIndexView.Source ofRows = sources.get(source);
                view.lookUp(keys.length, i -> keys[i] = ofRows.rowKey(some[i]), work);
                BitSet deleted = new BitSet();
                BitSet[][] parts = matchingParts(Arrays.asList(keys), conditions, deleted, seen);
                Values[] values = values(parts, deleted, keys.length, null);
                for (int i = 0; i < keys.length; i++)
                {
                    if (!hasDocument(parts, i))
                        continue;
                    if (values[i].isSure)
                    {
                        found++;
                        continue;
                    }
                    if (++left > mostToRead)
                        return -1;
                    rest.accept(ofRows, some[i]);
                }
            }
        }
        return found;
    }

    private static boolean hasDocument(BitSet[][] parts, int row)
    {
        for (int source = 0; source < parts[0].length; source++)
        {
            if (parts[0][source].get(row) || parts[2][source].get(row))
                return true;
        }
        return false;
    }

    private int[] allInRanges(int source, BitSet seen) throws IOException
    {
        IntArrayList rows = new IntArrayList();
        if (sources.get(source) instanceof JsonIndexView.Segment)
        {
            work.hold(this, sources.get(source), (long) Integer.BYTES * view.sharedRows().count(view.segments().get(source).segment));
            forEachInRanges(source, row -> {
                if (!seen.get(row))
                    rows.add(row);
            });
            return rows.toArray();
        }
        JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
        shard.documents.waitForMarks();
        for (int row : allOfShard(source))
        {
            if (!seen.get(row) && view.isInRanges(shard.documents.key(row)) && shard.isLast(row))
                rows.add(row);
        }
        return rows.toArray();
    }

    /**
     * @param most how many rows can be read
     * @return false if there can be more candidates than that, or so many that it takes less time to read all rows. If too many match or no part can tell, all divided rows are
     * candidates
     */
    boolean canBeRead(long most) throws IOException
    {
        long mostToRead = Math.min(most, mostToRead());
        return (candidates == null ? countDivided() : count(candidates) / 2) <= mostToRead;
    }

    /**
     * @return how many rows can be read by their keys in less time than all rows
     */
    private long mostToRead() throws IOException
    {
        view.askForEdges(work);
        return Math.max(MIN_ROWS_TO_COMPARE, countRows() * SearchSteps.ROW_READ_IN_ORDER / SearchSteps.ROW_READ);
    }

    /**
     * Leaves out the candidates that one of the conditions rules out. That is worth it if each of them is read.
     */
    void testCandidates() throws IOException
    {
        ofCandidates = null;
        if (candidates == null || leftOut.isEmpty())
            return;
        for (SegmentCondition condition : leftOut)
        {
            try
            {
                LongHashSet matching = tokensOfMatching(condition);
                if (matching != null)
                    keepCandidates(matching);
            }
            catch (FilterTooLargeException e)
            {
                // the read tests it
            }
            finally
            {
                matchingInMemory.clear();
                bytesInMemory = 0;
                work.release(this, matchingInMemory);
            }
        }
        work.releaseTo(this, temporary, bytesOfCandidates());
    }

    private void keepCandidates(LongHashSet tokens) throws IOException
    {
        for (int source = 0; source < candidates.length; source++)
        {
            IntArrayList rows = new IntArrayList();
            for (int row : candidates[source])
            {
                if (tokens.contains(token(source, row)))
                    rows.add(row);
            }
            candidates[source] = rows.toArray();
        }
    }

    /**
     * @return the tokens of the candidates of which one part matches, for an intersection one part for each member, or {@code null} if no part can tell
     */
    @Nullable
    private LongHashSet tokensOfMatching(SegmentCondition condition) throws IOException
    {
        if (!condition.isKnownFromParts())
            return null;
        LongHashSet matching = null;
        if (condition.isIntersection() || condition.isUnion())
        {
            for (SegmentCondition member : condition.members())
            {
                LongHashSet ofMember = tokensOfMatching(member);
                if (ofMember == null && condition.isUnion())
                    return null;
                if (matching == null)
                    matching = ofMember;
                else if (condition.isUnion())
                    matching.addAll(ofMember);
                else if (ofMember != null)
                    matching.retainAll(ofMember);
            }
            return matching;
        }
        matching = new LongHashSet();
        for (int source = 0; source < candidates.length; source++)
        {
            IntArrayList rows = matching(source, condition, candidates[source]);
            for (int i = 0; i < rows.size(); i++)
                matching.add(token(source, rows.get(i)));
        }
        return matching;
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
        if (!isCandidate(source, row))
            return;
        // other sources have parts of the row, and a shard can have several versions of it
        RowKey key = sources.get(source).rowKey(row);
        if (given.contains(key))
            return;
        long bytes = bytesOfGiven + JsonCount.BYTES_OF_A_KEY + key.partitionKey.getKey().remaining();
        if (bytes > bytesHeld)
        {
            long held = bytes + ROWS_BETWEEN_CHECKS * JsonCount.BYTES_OF_A_KEY;
            work.hold(this, given, held);
            bytesHeld = held;
        }
        given.add(key);
        bytesOfGiven = bytes;
        consumer.accept(sources.get(source), row);
    }

    private boolean isCandidate(int source, int row)
    {
        return candidates == null || Arrays.binarySearch(candidates[source], row) >= 0;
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
            readTokens(matches);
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
                RowSet matches = view.searchedShard(shard).rows(List.of(condition), true, work);
                work.hold(this, matchingInMemory, bytesInMemory + matches.bytes());
                bytesInMemory += matches.bytes();
                ofShards[shard] = matches;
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
