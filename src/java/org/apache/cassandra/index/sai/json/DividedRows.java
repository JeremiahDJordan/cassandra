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
import org.apache.cassandra.index.sai.disk.json.SegmentFilter;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.TableRows;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.tracing.Tracing;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * The rows that have documents in several sources of a view, each with a part of the row, for a search with some conditions. A row can match conditions that no
 * single part of it matches, so those that may match are found by the keys that match each condition in any source. The read of the row decides.
 */
final class DividedRows
{
    /** Whether a search in an order looks up the divided rows that match before its first row. */
    enum LookUpsOfOrder { BY_PRICE, ALWAYS, NEVER }

    @VisibleForTesting
    static volatile LookUpsOfOrder lookUps = LookUpsOfOrder.BY_PRICE;
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    static final long NOTHING_EXPIRES = -1;
    private static final int LOOKUPS_AT_ONCE = 1024;
    /** Of new rows in a shard, for the lists. The next search goes on from there. */
    private static final int MAX_LOOKUPS_FOR_LISTS = 1 << 14;
    /** For each kind of sort, of the parts without a place and of the rows that changed since. */
    private static final int MAX_KEPT = 1 << 20;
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
    /** The keys of the segments that have something of the columns of the search, {@code null} for all. */
    @Nullable
    private final Set<String> others;
    /** For each source the rows that may match, ascending, or {@code null} for all that are divided. */
    @Nullable
    private int[][] candidates;
    /** The condition by which a search finds the divided rows when it gets to them, in place of {@link #candidates} that are looked up before. */
    @Nullable
    private SegmentCondition leading;
    private boolean isAnyLeftOut;
    @Nullable
    private Counts counts;
    /** About how many keys {@link #lookUpLeftOut} looks up. */
    private long keysToLookUp;
    /** Those that each part of a row can tell about. */
    private final List<SegmentCondition> known = new ArrayList<>();
    /** The memory of what is held only until some rows are found is counted for it. */
    private final Object temporary = new Object();
    /** For paths the conditions that a part has a value there and that it can take one away. */
    private final Map<List<String>, List<SegmentCondition>> conditionsOfValues = new HashMap<>();
    /** For columns the condition that a part has a value of one or deletes one. */
    private final Map<List<String>, List<SegmentCondition>> conditionsOfParts = new HashMap<>();
    /** The rows of each shard that match such a condition, which are asked for with a few keys at a time. */
    private final Map<SegmentCondition, RowSet[]> matchingInMemory = new IdentityHashMap<>();
    private long bytesInMemory;
    /** For each segment the test of a row by a condition. */
    private final Map<SegmentCondition, SegmentFilter[]> testsOfRows = new IdentityHashMap<>();
    /** The rows that {@link #forEachWithoutPlace} has given, whose parts have no other place. */
    private final Set<RowKey> given = new HashSet<>();
    private long bytesOfGiven;
    private long bytesHeld;
    /** Of the rows that may match, until that changes. */
    @Nullable
    private SegmentCondition ofCandidates;

    /**
     * For lists of the rows of all segments.
     *
     * @param view with {@link JsonIndexView#dividedRows}
     */
    DividedRows(JsonIndexView view, SearchLimit work) throws IOException
    {
        this(view, Collections.emptyList(), Collections.emptyList(), null, 0, work);
    }

    /**
     * @param columns with the place of a row in the order of the search, without those of the key
     * @param read how a search reads the rows of a page, or {@code null} if it needs all that match. Each row that a condition is left out for is read then
     * @param wanted the number of rows that a page of a search in an order needs
     */
    DividedRows(JsonIndexView view, List<SegmentCondition> conditions, Collection<String> columns, @Nullable ConditionChoice.Read read, int wanted, SearchLimit work) throws IOException
    {
        this.view = view;
        this.work = work;
        this.compared = view.dividedRows();
        this.sources = new ArrayList<>(view.segments());
        sources.addAll(view.shards());
        inMemory = new ArrayList<>(sources.size());
        isShared = new boolean[sources.size()];
        Set<JsonIndexView.Source> saying = sayingSomething(conditions, columns);
        others = saying == null ? null : keysOf(saying);
        boolean hasRows = false;
        for (int i = 0; i < sources.size(); i++)
        {
            boolean isOut = saying != null && !saying.contains(sources.get(i));
            inMemory.add(isOut ? null : compared.sharedWithMemtables(sources.get(i), other -> saying == null || saying.contains(other)));
            isShared[i] = !isOut && i < view.segments().size() && view.sharedRows().count(view.segments().get(i).segment, others) > 0;
            hasRows |= hasRows(i);
        }
        isEmpty = !hasRows;
        for (SegmentCondition condition : conditions)
        {
            if (condition.isKnownFromParts())
                known.add(condition);
        }
        SegmentCondition rarest = isEmpty ? null : counts().rarest(conditions);
        if (rarest != null && (read == null || read != ConditionChoice.Read.IN_NO_ORDER && areLookUpsCheaper(conditions, wanted)))
            findCandidates(conditions);
        // a search in no order finds them by that one when it gets to them
        leading = candidates == null && read == ConditionChoice.Read.IN_NO_ORDER ? rarest : null;
        isAnyLeftOut = candidates == null && read != null && (leading == null ? rarest != null : !known.equals(List.of(leading)));
        if (leading != null)
            Tracing.trace("Rows with columns in several SSTables or memtables are found by {} when the search gets to them", leading.paths());
        else if (!isEmpty)
            Tracing.trace("{} rows with columns in several SSTables or memtables can match", candidates == null ? "All" : count(candidates));
    }

    /**
     * A part without anything of the columns of a search doesn't match by itself if a value is asked for, and doesn't change what the others say. So after updates of other
     * columns the rows are found as if they had one part.
     *
     * @return the sources with something of the columns, {@code null} if the others can match, too
     */
    @Nullable
    private Set<JsonIndexView.Source> sayingSomething(List<SegmentCondition> conditions, Collection<String> columnsOfPlace) throws IOException
    {
        Set<String> columns = new LinkedHashSet<>(columnsOfPlace);
        boolean isValueAskedFor = false;
        for (SegmentCondition condition : conditions)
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
            if (hasWholeDeletions(source) || notWhole(source).length > 0 || expectedRows(source, part) != 0)
                saying.add(sources.get(source));
        }
        return saying;
    }

    /**
     * @return whether the source can have a deletion of a row
     */
    private boolean hasWholeDeletions(int source)
    {
        return source < view.segments().size() ? view.segments().get(source).hasDeletions() : view.shards().get(source - view.segments().size()).documents.needsRows();
    }

    /**
     * A search in an order goes through its entries until the page is full and looks up the keys of the divided rows among them, or looks up first all divided rows that match the
     * rarest condition. Then it has only the entries that match.
     *
     * @return whether the second one costs less, about
     */
    private boolean areLookUpsCheaper(List<SegmentCondition> conditions, int wanted) throws IOException
    {
        if (lookUps != LookUpsOfOrder.BY_PRICE)
            return lookUps == LookUpsOfOrder.ALWAYS;
        view.askForEdges(work);
        double rows = countRows();
        double divided = countDivided();
        double share = 1;
        double shareOfRarest = 1;
        for (SegmentCondition condition : conditions)
        {
            double ofCondition = Math.min(1, counts().matches(condition) / Math.max(1, rowCount()));
            share *= ofCondition;
            shareOfRarest = Math.min(shareOfRarest, ofCondition);
        }
        double passed = Math.min(rows, wanted / Math.max(share, 1 / rows));
        double costOfWalk = passed * (SearchSteps.ROW_TESTED + divided / rows * SearchSteps.LOOKUP_IN_ORDER);
        keysToLookUp = (long) (shareOfRarest * divided);
        return keysToLookUp * SearchSteps.LOOKUP_IN_ORDER + Math.min(passed, share * rows) * SearchSteps.ROW_TESTED < costOfWalk;
    }

    /**
     * Finds the rows by the rarest condition and keeps those that can match the others. All can match if they don't fit in the memory of the search.
     */
    private void findCandidates(List<SegmentCondition> conditions) throws IOException
    {
        try
        {
            SegmentCondition rarest = counts().rarest(conditions);
            Matches matches = new Matches();
            addMatches(rarest, matches);
            readTokens(matches);
            findCandidates(matches);
            for (SegmentCondition condition : known)
            {
                if (condition != rarest)
                    keepMatching(condition);
            }
            work.releaseTo(this, temporary, bytesOfCandidates());
        }
        catch (FilterTooLargeException e)
        {
            candidates = null;
            work.release(temporary);
            work.release(this, temporary);
        }
    }

    private void addMatches(SegmentCondition condition, Matches matches) throws IOException
    {
        if (condition.isUnion())
        {
            for (SegmentCondition member : condition.members())
                addMatches(member, matches);
            return;
        }
        for (int source = 0; source < sources.size(); source++)
            addMatches(source, condition, matches);
    }

    private void addMatches(int source, SegmentCondition condition, Matches matches) throws IOException
    {
        IntArrayList rows = matching(source, condition, matches.places.size());
        if (rows == null)
            throw new FilterTooLargeException("The rows that match " + condition.paths() + " take too much memory");
        for (int i = 0; i < rows.size(); i++)
            matches.places.add(place(source, rows.get(i)));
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
        for (SegmentCondition condition : known)
        {
            if (!condition.isAt(place))
                return true;
        }
        return false;
    }

    /**
     * @return how many rows a search in an order should find in vain before it calls {@link #lookUpLeftOut}, so that it never takes longer than about twice the better way
     */
    long vainBeforeLookUps()
    {
        return keysToLookUp;
    }

    /**
     * Finds the rows that can match all of the conditions.
     *
     * @param conditions those of the constructor
     * @return false if nothing has changed
     */
    boolean lookUpLeftOut(List<SegmentCondition> conditions) throws IOException
    {
        keysToLookUp = Long.MAX_VALUE;
        findCandidates(conditions);
        if (candidates == null)
            return false;
        isAnyLeftOut = false;
        ofCandidates = null;
        Tracing.trace("After many didn't match, {} rows with columns in several SSTables or memtables can", count(candidates));
        return true;
    }

    private Counts counts()
    {
        if (counts == null)
            counts = new Counts();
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
        return Math.min(rowCount(source), countInMemory(source) + (isShared[source] ? view.sharedRows().count(view.segments().get(source).segment, others) : 0));
    }

    @Nullable
    SegmentCondition leading()
    {
        return leading;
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
            this(source, DividedRows.this.inMemory.get(source), others);
        }

        private Walk(int source, @Nullable List<SharedInMemory.Rows> inMemory, @Nullable Set<String> others) throws IOException
        {
            this.inMemory = inMemory == null ? null : new SharedInMemory.Walk(inMemory);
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
        /** The keys of the other segments, {@code null} for all. */
        @Nullable
        private final Set<String> others;
        private final int count;
        /** Most sorts ask for the rows in no order. {@code null} if a memtable has parts of some. */
        @Nullable
        private final SparseFixedBitSet marks;
        private Walk walk;
        private int last = -1;
        private int next = -1;

        private AllOfSegment(int source) throws IOException
        {
            this(source, DividedRows.this.inMemory.get(source), DividedRows.this.others);
        }

        private AllOfSegment(int source, @Nullable List<SharedInMemory.Rows> inMemory, @Nullable Set<String> others) throws IOException
        {
            this.source = source;
            this.inMemory = inMemory;
            this.others = others;
            this.marks = inMemory == null ? view.sharedRows().marks(view.segments().get(source).segment, others, work) : null;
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
            if (marks != null)
                return row >= marks.length() ? DocIdSetIterator.NO_MORE_DOCS : marks.nextSetBit(row);
            if (row > last && row <= next)
                return next;
            if (walk == null || row <= last)
            {
                close();
                walk = new Walk(source, inMemory, others);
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
     * Counts what matches the conditions. If a row matches, one of its parts matches the rarest condition by itself, whichever parts have the rest. Conditions that all have to match
     * lead by the one that the fewest rows match, as each can match in another part, and alternatives only all together.
     */
    private final class Counts
    {
        /** To count more rows in the memtables takes too long. */
        private static final int MAX_COUNTED_IN_MEMORY = 10_000;

        private final long allRows = rowCount();
        private final Map<SegmentCondition, Double> counted = new IdentityHashMap<>();

        /**
         * @return {@code null} if no part can tell for any of the conditions
         */
        @Nullable
        private SegmentCondition rarest(List<SegmentCondition> conditions) throws IOException
        {
            List<SegmentCondition> all = new ArrayList<>(conditions.size());
            for (SegmentCondition condition : conditions)
            {
                if (condition.isKnownFromParts())
                    all.add(leading(condition));
            }
            if (all.size() > 1)
                askForLookups(all);
            SegmentCondition rarest = null;
            for (SegmentCondition condition : all)
            {
                if (rarest == null || matches(condition) < matches(rarest))
                    rarest = condition;
            }
            return rarest;
        }

        private SegmentCondition leading(SegmentCondition condition) throws IOException
        {
            if (condition.isIntersection())
                return rarest(condition.members()).copy();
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
            KeyLookups.askForConditions(segments, conditions, work);
        }

        /**
         * @return about how many rows of all segments and shards match, more than there are if nobody knows
         */
        private double matches(SegmentCondition condition) throws IOException
        {
            if (!condition.isKnownFromParts())
                return allRows + 1;
            Double known = counted.get(condition);
            if (known != null)
                return known;
            double matches;
            if (condition.members().isEmpty())
                matches = count(condition);
            else
            {
                matches = condition.isIntersection() ? allRows + 1 : 0;
                for (SegmentCondition member : condition.members())
                    matches = condition.isIntersection() ? Math.min(matches, matches(member)) : Math.min(allRows + 1, matches + matches(member));
            }
            counted.put(condition, matches);
            return matches;
        }

        private double count(SegmentCondition condition) throws IOException
        {
            double matches = 0;
            double inMemory = 0;
            for (int source = 0; source < sources.size(); source++)
            {
                if (rowCount(source) == 0)
                    continue;
                boolean isOnDisk = source < view.segments().size();
                double ofSource = isOnDisk ? ConditionEstimate.rows(view.segments().get(source).reader, view.segments().get(source), condition, work)
                                           : ConditionEstimate.rows(view.searchedShard(source - view.segments().size()), condition, (long) Math.max(0, MAX_COUNTED_IN_MEMORY - inMemory), work);
                if (ofSource == ConditionEstimate.UNKNOWN_ROWS)
                    ofSource = rowCount(source);
                matches += ofSource;
                inMemory += isOnDisk ? 0 : ofSource;
            }
            return matches;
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
        ListedInMemory[] listed = changed == null ? null : listedInMemory(parts.sort, known);
        ListedRows[] withValue = changed == null ? new ListedRows[view.segments().size()] : withValue(known, changed, listed);

        Map<SegmentReader, Supplier<ListedRows>> lists = new IdentityHashMap<>();
        Map<MemorySearch.Shard, Supplier<int[]>> rows = new IdentityHashMap<>();
        for (int i = 0; i < sources.size(); i++)
        {
            int source = i;
            if (!hasRows(source))
                continue;
            if (source < view.segments().size())
            {
                ListedRows ofSegment = withValue[source];
                lists.put(view.segments().get(source).reader, unchecked(() -> ofSegment != null ? ofSegment : new WithValue(source, path, changed == null ? lookUps : null)));
                continue;
            }
            int[] ofShard;
            if (changed != null)
                ofShard = without(listed[source - view.segments().size()].rows, changed[source]);
            // all at once, so not too many
            else if (countInMemory(source) > LOOKUPS_AT_ONCE)
                continue;
            else
                ofShard = keepWithValue(source, path, candidates == null ? allOfShard(source) : candidates[source]);
            rows.put(view.searchedShard(source - view.segments().size()), () -> ofShard);
        }
        return SegmentCondition.notRows(lists, rows);
    }

    private int[] keepWithValue(int source, String path, int[] rows) throws IOException
    {
        List<RowKey> keys = new ArrayList<>(rows.length);
        for (int row : rows)
            keys.add(sources.get(source).rowKey(row));
        BitSet withValue = haveValue(keys, path);
        IntArrayList found = new IntArrayList();
        for (int n = withValue.nextSetBit(0); n >= 0; n = withValue.nextSetBit(n + 1))
            found.add(rows[n]);
        return found.toArray();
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
     * @param before how many match in the sources before
     * @return the divided rows of a source that match, {@code null} if they take too much memory together with those before
     */
    @Nullable
    private IntArrayList matching(int source, SegmentCondition condition, long before) throws IOException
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
            try (Walk divided = new Walk(source))
            {
                for (int row = found.next(); row != RowIterator.END; row = found.next())
                {
                    if (!divided.contains(row) || !view.isInRanges(documents.key(row)))
                        continue;
                    rows.add(row);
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
        int[] batch = new int[1024];
        try (ListedRows divided = listed(source); RowSearch search = search(segment, divided, condition, ranges))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
            {
                if (!work.tryHold(temporary, condition, BYTES_OF_A_MATCH * (before + rows.size() + size)))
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
                rows.put(view.searchedShard(source - view.segments().size()), candidates != null ? () -> candidates[source] : Suppliers.memoize(unchecked(() -> leading == null ? allOfShard(source) : ofShard(source, leading))::get)::get);
                continue;
            }
            JsonIndexView.Segment segment = (JsonIndexView.Segment) sources.get(source);
            ListedRows known = candidates == null ? null : listed(source);
            lists.put(segment.reader, unchecked(() -> known != null ? known : new AllOfSegment(source)));
        }
        return isNegated ? SegmentCondition.notRows(lists, rows) : SegmentCondition.rows(lists, rows);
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
     */
    void forEachWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace, RowConsumer consumer) throws IOException
    {
        try
        {
            int[][] rows = findWithoutPlace(columns, hasPlace);
            work.release(temporary);
            work.hold(temporary, this, rows == null ? 0 : (long) Integer.BYTES * count(rows));
            if (rows == null)
            {
                forEachCandidate(consumer);
                return;
            }
            for (int source = 0; source < sources.size(); source++)
            {
                for (int row : rows[source])
                    acceptOnce(source, row, consumer);
            }
        }
        finally
        {
            work.release(temporary);
        }
    }

    /**
     * Gives one document of each row that may match and has a part with an expired value, unless all of its parts have expired as a whole.
     *
     * @param columns with the values that give the place
     */
    void forEachExpired(Collection<String> columns, long nowInSec, RowConsumer consumer) throws IOException
    {
        // other parts can be left of a row whose part with the value is gone
        SegmentCondition isGoneSoon = SegmentCondition.intersection(List.of(hasValue(columns), SegmentCondition.isGone(nowInSec, false, work)), work);
        SegmentCondition expired = SegmentCondition.union(List.of(SegmentCondition.hasExpired(columns, nowInSec, work), isGoneSoon));
        List<SegmentCondition> gone = List.of(SegmentCondition.isGone(nowInSec, true, work));
        try
        {
            for (int source = 0; source < sources.size(); source++)
            {
                IntArrayList rows = candidates != null ? matching(source, expired, candidates[source]) : matching(source, expired, 0);
                if (rows == null)
                    throw new FilterTooLargeException("The rows with expired values take too much memory");
                int[] all = rows.toArray();
                for (int start = 0; start < all.length; start += LOOKUPS_AT_ONCE)
                    acceptUnlessGone(source, Arrays.copyOfRange(all, start, Math.min(all.length, start + LOOKUPS_AT_ONCE)), gone, consumer);
            }
        }
        finally
        {
            work.release(temporary);
        }
    }

    private void acceptUnlessGone(int source, int[] rows, List<SegmentCondition> gone, RowConsumer consumer) throws IOException
    {
        // a shard can have several versions of a row
        Map<RowKey, Integer> keys = new LinkedHashMap<>();
        for (int row : rows)
            keys.put(sources.get(source).rowKey(row), row);
        int[][] parts = locate(new ArrayList<>(keys.keySet()), new BitSet(), new BitSet());
        BitSet[] gonePart = matchingParts(parts, gone)[0];
        int key = 0;
        for (int row : keys.values())
        {
            boolean isLeft = false;
            for (int other = 0; other < parts.length; other++)
                isLeft |= parts[other][key] >= 0 && !gonePart[other].get(key);
            if (isLeft)
                acceptOnce(source, row, consumer);
            key++;
        }
    }

    /**
     * @return {@code null} for all candidates, if nobody knows which of them
     */
    @Nullable
    private int[][] findWithoutPlace(@Nullable List<String> columns, @Nullable SegmentCondition hasPlace) throws IOException
    {
        Matches wanted = new Matches();
        if (columns != null && !addInSeveral(hasPart(columns), wanted))
        {
            work.release(temporary);
            return hasPlace == null ? null : withPlace(hasPlace);
        }
        addDeleted(wanted);
        if (wanted.tokens.isEmpty())
            return new int[sources.size()][0];
        int[][] rows = hasPlace == null ? null : keepWithPlace(wanted, hasPlace);
        return rows == null ? inAllSources(wanted) : rows;
    }

    /**
     * Leaves out the matches of rows without a part that has a place. Looks for whichever are fewer. All stay if that takes too much memory, as the read decides.
     *
     * @return the rows of each source if they are known by then
     */
    @Nullable
    private int[][] keepWithPlace(Matches wanted, SegmentCondition hasPlace) throws IOException
    {
        try
        {
            LongHashSet tokens = new LongHashSet();
            if (counts().matches(hasPlace) < wanted.tokens.size())
            {
                Matches withPlace = new Matches();
                addMatches(hasPlace, withPlace);
                readTokens(withPlace);
                for (int i = 0; i < withPlace.tokens.size(); i++)
                    tokens.add(withPlace.tokens.get(i));
                wanted.retain(tokens);
                return null;
            }
            int[][] rows = inAllSources(wanted);
            for (int source = 0; source < rows.length; source++)
                addTokens(source, matching(source, hasPlace, rows[source]), tokens, null);
            keepRows(rows, tokens);
            return rows;
        }
        catch (FilterTooLargeException e)
        {
            work.release(temporary);
            return null;
        }
    }

    /**
     * @return {@code null} if they take too much memory
     */
    @Nullable
    private int[][] withPlace(SegmentCondition hasPlace) throws IOException
    {
        try
        {
            Matches matches = new Matches();
            addMatches(hasPlace, matches);
            readTokens(matches);
            return inAllSources(matches);
        }
        catch (FilterTooLargeException e)
        {
            work.release(temporary);
            return null;
        }
    }

    /**
     * @param again gets those that are there already, or {@code null}
     */
    private void addTokens(int source, IntArrayList rows, LongHashSet tokens, @Nullable LongHashSet again) throws IOException
    {
        for (int i = 0; i < rows.size(); i++)
        {
            long token = token(source, rows.get(i));
            if (!tokens.add(token) && again != null)
                again.add(token);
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
     * @param keys each once
     * @param deleted gets the keys with a deletion of the row in a source
     * @param notWhole gets those with a part that isn't indexed whole
     * @return for each source the row of each key, -1 if it has none
     */
    private int[][] locate(List<RowKey> keys, BitSet deleted, BitSet notWhole) throws IOException
    {
        RowsOfKeys onDisk = find(keys, true);
        int[][] parts = new int[sources.size()][keys.size()];
        for (int[] ofSource : parts)
            Arrays.fill(ofSource, -1);
        for (int pair = 0; pair < onDisk.size(); pair++)
        {
            int row = onDisk.row(pair);
            if (row < 0)
                continue;
            parts[onDisk.segment(pair)][onDisk.key(pair)] = row;
            if (onDisk.isDeletion(pair))
                deleted.set(onDisk.key(pair));
            if (isNotWhole(onDisk.segment(pair), row))
                notWhole.set(onDisk.key(pair));
        }
        for (int source = view.segments().size(); source < parts.length; source++)
        {
            if (!hasRows(source))
                continue;
            work.spend(SearchSteps.LOOKUP_IN_MEMORY * keys.size());
            for (int i = 0; i < keys.size(); i++)
            {
                int row = sources.get(source).find(keys.get(i));
                parts[source][i] = row;
                if (row >= 0 && sources.get(source).hash(row) == KeyedRows.DELETION)
                    deleted.set(i);
                if (row >= 0 && isNotWhole(source, row))
                    notWhole.set(i);
            }
        }
        work.release(temporary, view);
        return parts;
    }

    /**
     * @param deleted gets the keys with a deletion of the row in a source, or a part that isn't indexed whole and can have one
     * @return for each of the conditions and each source the keys with a part there that matches
     */
    private BitSet[][] matchingParts(List<RowKey> keys, List<SegmentCondition> conditions, BitSet deleted) throws IOException
    {
        // the same row can be asked for twice
        Map<RowKey, Integer> places = new LinkedHashMap<>();
        for (RowKey key : keys)
            places.putIfAbsent(key, places.size());
        BitSet deletedKeys = new BitSet();
        BitSet[][] ofKeys = matchingParts(locate(new ArrayList<>(places.keySet()), deletedKeys, deletedKeys), conditions);
        if (places.size() == keys.size())
        {
            deleted.or(deletedKeys);
            return ofKeys;
        }
        BitSet[][] matching = new BitSet[conditions.size()][sources.size()];
        for (int i = 0; i < matching.length; i++)
            Arrays.setAll(matching[i], source -> new BitSet());
        for (int position = 0; position < keys.size(); position++)
        {
            int place = places.get(keys.get(position));
            deleted.set(position, deleted.get(position) || deletedKeys.get(place));
            for (int i = 0; i < matching.length; i++)
            {
                for (int source = 0; source < matching[i].length; source++)
                    matching[i][source].set(position, ofKeys[i][source].get(place));
            }
        }
        return matching;
    }

    /**
     * @param parts for each source the row of each key, as {@link #locate} gives them
     */
    private BitSet[][] matchingParts(int[][] parts, List<SegmentCondition> conditions) throws IOException
    {
        BitSet[][] matching = new BitSet[conditions.size()][sources.size()];
        for (int source = 0; source < sources.size(); source++)
        {
            Map<Integer, Integer> keys = new TreeMap<>();
            for (int key = 0; key < parts[source].length; key++)
            {
                if (parts[source][key] >= 0)
                    keys.put(parts[source][key], key);
            }
            int[] rows = Ints.toArray(keys.keySet());
            for (int i = 0; i < matching.length; i++)
            {
                matching[i][source] = new BitSet();
                IntArrayList found = matching(source, conditions.get(i), rows);
                for (int n = 0; n < found.size(); n++)
                    matching[i][source].set(keys.get(found.get(n)));
            }
        }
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
                if (bounds > MAX_KEPT)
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
                        if (changes.rows.size() > MAX_LOOKUPS_FOR_LISTS)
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
        IntArrayList added = changes.end >= end ? new IntArrayList() : takingAway(changing, paths, changes.end, MAX_KEPT - changes.rows.size());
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
        return bounds > MAX_KEPT ? null : onDisk;
    }

    /**
     * @param without gets for each segment the parts whose place is in another one
     * @param others gets the other parts of the rows
     */
    private void lookUp(List<RowKey> keys, PartsWithoutPlace.Sort sort, IntArrayList[] without, IntArrayList[] others) throws IOException
    {
        BitSet deleted = new BitSet();
        int[][] parts = locate(keys, deleted, deleted);
        BitSet[][] matching = matchingParts(parts, List.of(hasValue(sort.paths), canTakeAway(sort.paths)));
        Values[] values = values(matching, deleted, keys.size(), null);
        for (int i = 0; i < values.length; i++)
        {
            boolean hasPlace = values[i].isSure && (values[i].source != Values.SEVERAL || !sort.isDivisible);
            for (int source = 0; source < parts.length; source++)
            {
                if (parts[source][i] >= 0)
                    (hasPlace && (sort.isFilter || !matching[0][source].get(i)) ? without : others)[source].add(parts[source][i]);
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
            if (candidates != null && candidates[source].length <= Math.min(LOOKUPS_AT_ONCE, shard.end - from))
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
     * Counts the rows that match, each from its parts if these tell it. A row is there if a part has a row marker or a value and no other part deletes something. A
     * condition on columns of which only one part has something is decided by that part.
     *
     * @param conditions those of the constructor, all of them exact, but without the rows that only match if something has expired, which the constructor needs as well
     * @param columns the paths of all columns that can have values
     * @param nowInSec the time of the query if something can have expired, or {@link #NOTHING_EXPIRES}
     * @param most how many rows can be read
     * @param rest gets a part of each row that only a read can decide
     * @return how many rows match for sure, or -1 if too many would have to be read
     */
    long count(List<SegmentCondition> conditions, Collection<String> columns, long nowInSec, long most, RowConsumer rest) throws IOException
    {
        List<SegmentCondition> asked = new ArrayList<>(List.of(SegmentCondition.hasNoValue(), SegmentCondition.hasDeletion(columns)));
        Map<SegmentCondition, Value> values = new IdentityHashMap<>();
        for (SegmentCondition condition : valuesOf(conditions))
        {
            Set<String> ofCondition = condition.columns(view.textPaths());
            // each part has the key
            boolean hasKey = ofCondition == null || ofCondition.removeIf(view::isKeyColumn);
            values.put(condition, new Value(asked.size(), !hasKey && !ofCondition.isEmpty(), ofCondition != null && ofCondition.size() == 1 ? ofCondition.iterator().next() : null));
            asked.add(condition);
            asked.add(hasValue(ofCondition == null ? columns : ofCondition));
            asked.add(SegmentCondition.hasDeletion(ofCondition == null ? columns : ofCondition));
        }
        int expired = asked.size();
        if (nowInSec != NOTHING_EXPIRES)
        {
            // the index doesn't know whether another part deletes what is left of a row after its marker has expired, if that column isn't indexed
            List<String> ofRow = new ArrayList<>(columns);
            ofRow.add(view.documents().pathOfMarker());
            asked.add(SegmentCondition.canHaveExpired(ofRow, nowInSec, work));
            asked.add(SegmentCondition.isGone(nowInSec, true, work));
        }
        // each condition is looked for once in a source, and has a bit for each of the divided rows there
        int[][] rows = new int[sources.size()][];
        BitSet[][] matching = new BitSet[asked.size()][sources.size()];
        long divided = 0;
        for (int source = 0; source < rows.length; source++)
        {
            rows[source] = hasRows(source) ? rowsInRanges(source) : new int[0];
            divided += rows[source].length;
            for (int c = 0; c < matching.length; c++)
            {
                work.hold(this, matching[c], divided / Byte.SIZE);
                matching[c][source] = new BitSet(rows[source].length);
                if (rows[source].length > 0)
                    addMatching(source, asked.get(c), rows[source], matching[c][source]);
            }
        }
        // the matches in a memtable are kept by the condition
        List<List<SegmentCondition>> ofColumns = new ArrayList<>(columns.size());
        for (String column : columns)
            ofColumns.add(List.of(SegmentCondition.exists(column), SegmentCondition.hasDeletion(List.of(column))));
        // the parts of the rows that were counted from a part in a source before
        BitSet[] seen = new BitSet[sources.size()];
        Arrays.setAll(seen, source -> new BitSet(rows[source].length));
        work.hold(this, seen, divided / Byte.SIZE);
        long found = 0;
        long left = 0;
        for (int source = 0; source < rows.length; source++)
        {
            BitSet before = seen[source];
            IntArrayList unseen = new IntArrayList();
            for (int place = before.nextClearBit(0); place < rows[source].length; place = before.nextClearBit(place + 1))
                unseen.add(rows[source][place]);
            int[] firstParts = unseen.toArray();
            for (int start = 0; start < firstParts.length; start += LOOKUPS_AT_ONCE)
            {
                int[] some = Arrays.copyOfRange(firstParts, start, Math.min(firstParts.length, start + LOOKUPS_AT_ONCE));
                RowKey[] keys = new RowKey[some.length];
                JsonIndexView.Source ofRows = sources.get(source);
                view.lookUp(keys.length, i -> keys[i] = ofRows.rowKey(some[i]), work);
                BitSet deleted = new BitSet();
                BitSet notWhole = new BitSet();
                int[][] parts = locate(Arrays.asList(keys), deleted, notWhole);
                int[][] places = new int[parts.length][keys.length];
                BitSet unread = new BitSet();
                // those that match, but perhaps aren't there
                BitSet unproven = new BitSet();
                for (int i = 0; i < keys.length; i++)
                {
                    for (int other = 0; other < parts.length; other++)
                    {
                        places[other][i] = parts[other][i] < 0 ? -1 : Arrays.binarySearch(rows[other], parts[other][i]);
                        if (places[other][i] >= 0)
                            seen[other].set(places[other][i]);
                        // nobody has looked what this part says
                        else if (parts[other][i] >= 0)
                            notWhole.set(i);
                    }
                    if (deleted.get(i) && leaveOutDeleted(parts, i))
                        continue;
                    for (int other = 0; other < parts.length; other++)
                    {
                        if (parts[other][i] < 0)
                            places[other][i] = -1;
                    }
                    if (nowInSec != NOTHING_EXPIRES && hasPart(matching[expired], places, i))
                    {
                        // an expired value still hides an older one of another part
                        if (notWhole.get(i) || !areAllIn(matching[expired + 1], places, i))
                            unread.set(i);
                        continue;
                    }
                    Boolean matches = notWhole.get(i) ? null : matches(conditions, values, matching, places, i, deleted.get(i));
                    // what is left of a deleted row can have older values, too
                    if (matches == null || matches && deleted.get(i))
                        unread.set(i);
                    else if (matches && isThere(values, matching, places, i))
                        found++;
                    else if (matches)
                        unproven.set(i);
                }
                // a part that is left out can delete something of another column
                int withoutProof = unproven.cardinality();
                if (others == null && withoutProof > 0)
                    leaveOutProven(unproven, parts, ofColumns);
                found += withoutProof - unproven.cardinality();
                unread.or(unproven);
                for (int i = unread.nextSetBit(0); i >= 0; i = unread.nextSetBit(i + 1))
                {
                    if (++left > most)
                        return -1;
                    rest.accept(ofRows, some[i]);
                }
            }
        }
        return found;
    }

    /**
     * @param rows ascending
     * @param found gets the places of those that match
     */
    private void addMatching(int source, SegmentCondition condition, int[] rows, BitSet found) throws IOException
    {
        if (source < view.segments().size())
        {
            IntArrayList matching = matching(source, condition, rows);
            for (int i = 0, place = 0; i < matching.size(); i++)
            {
                while (rows[place] != matching.get(i))
                    place++;
                found.set(place);
            }
            return;
        }
        // not all rows of a large memtable for a few
        MemorySearch.Shard shard = view.searchedShard(source - view.segments().size());
        SegmentCondition isOneOfThem = SegmentCondition.union(List.of(SegmentCondition.rows(Collections.emptyMap(), Collections.singletonMap(shard, () -> rows))));
        RowIterator matching = shard.rows(List.of(isOneOfThem, condition), true, work).iterator();
        for (int row = matching.next(), place = 0; row != RowIterator.END; row = matching.next())
        {
            while (rows[place] != row)
                place++;
            found.set(place);
        }
    }

    private static boolean hasPart(BitSet[] matching, int[][] parts, int row)
    {
        for (int source = 0; source < parts.length; source++)
        {
            if (isIn(matching, parts, source, row))
                return true;
        }
        return false;
    }

    private static boolean areAllIn(BitSet[] matching, int[][] parts, int row)
    {
        for (int source = 0; source < parts.length; source++)
        {
            if (parts[source][row] >= 0 && !isIn(matching, parts, source, row))
                return false;
        }
        return true;
    }

    private static boolean isIn(BitSet[] matching, int[][] parts, int source, int row)
    {
        return parts[source][row] >= 0 && matching[source].get(parts[source][row]);
    }

    /**
     * @return the conditions of which others are made, each of them on a value or some words
     */
    private static List<SegmentCondition> valuesOf(List<SegmentCondition> conditions)
    {
        List<SegmentCondition> values = new ArrayList<>();
        for (SegmentCondition condition : conditions)
        {
            if (condition.members().isEmpty())
                values.add(condition);
            else
                values.addAll(valuesOf(condition.members()));
        }
        return values;
    }

    /**
     * A condition on a value of {@link #count}.
     */
    private final class Value
    {
        /** Among the conditions that are asked for. Behind it are those that a part has something of its columns and that it deletes something of them. */
        private final int place;
        /** Whether a row that matches is there. */
        private final boolean provesRow;
        /** Whether another part only adds elements, if it deletes none. */
        private final boolean isOfSet;
        private final boolean isWrittenWhole;

        /**
         * @param column {@code null} if it isn't a single one
         */
        private Value(int place, boolean provesRow, @Nullable String column)
        {
            this.place = place;
            this.provesRow = provesRow;
            isOfSet = column != null && view.isSet(column);
            isWrittenWhole = column != null && view.isWrittenWhole(column);
        }
    }

    /**
     * Leaves out the parts of a row that were written before its deletion, which wins if it has the same time.
     *
     * @param parts of {@link #locate}
     * @return whether nothing is left of the row
     */
    private boolean leaveOutDeleted(int[][] parts, int row) throws IOException
    {
        long deletion = Long.MIN_VALUE;
        for (int source = 0; source < parts.length; source++)
        {
            if (parts[source][row] >= 0 && sources.get(source).hash(parts[source][row]) == KeyedRows.DELETION)
                deletion = Math.max(deletion, sources.get(source).timestamp(parts[source][row]));
        }
        boolean isGone = true;
        for (int source = 0; source < parts.length; source++)
        {
            if (parts[source][row] < 0)
                continue;
            // its newest time
            if (sources.get(source).timestamp(parts[source][row]) <= deletion)
                parts[source][row] = -1;
            else
                isGone = false;
        }
        return isGone;
    }

    /**
     * Leaves out the rows that are there, as one part has a value of a column of which no other part deletes something.
     *
     * @param ofColumns for each column that a part has a value, and that it deletes something
     */
    private void leaveOutProven(BitSet rows, int[][] parts, List<List<SegmentCondition>> ofColumns) throws IOException
    {
        int[][] ofRows = new int[parts.length][];
        for (int source = 0; source < parts.length; source++)
        {
            ofRows[source] = new int[parts[source].length];
            for (int row = 0; row < ofRows[source].length; row++)
                ofRows[source][row] = rows.get(row) ? parts[source][row] : -1;
        }
        // to go through many columns in vain mustn't cost more than to read the rows
        long left = (long) rows.cardinality() * SearchSteps.ROW_READ;
        for (List<SegmentCondition> ofColumn : ofColumns)
        {
            left -= (long) ofColumn.size() * view.segments().size() * SearchSteps.LOOKUP;
            if (left < 0)
                return;
            BitSet[][] matching = matchingParts(ofRows, ofColumn);
            for (int row = rows.nextSetBit(0); row >= 0; row = rows.nextSetBit(row + 1))
            {
                if (!isProven(matching, row))
                    continue;
                rows.clear(row);
                for (int[] ofSource : ofRows)
                    ofSource[row] = -1;
            }
            if (rows.isEmpty())
                return;
        }
    }

    /**
     * @param matching the rows with a part in each source that has a value of a column, and those with one that deletes something of it
     */
    private static boolean isProven(BitSet[][] matching, int row)
    {
        int withValue = -1;
        int deleting = -1;
        for (int source = 0; source < matching[0].length; source++)
        {
            if (matching[1][source].get(row))
            {
                if (deleting >= 0)
                    return false;
                deleting = source;
            }
            else if (matching[0][source].get(row))
                withValue = source;
        }
        // what a part deletes isn't in itself
        return deleting < 0 ? withValue >= 0 : matching[0][deleting].get(row);
    }

    /**
     * @param matching for each of the conditions of {@link #count} the places of those that match among the divided rows of each source
     * @param parts for each source such a place of each row, -1 if it has no part there
     * @param isDeleted whether a part deletes the row, which can have been written again
     * @return {@code null} if only a read tells
     */
    @Nullable
    private Boolean matches(List<SegmentCondition> conditions, Map<SegmentCondition, Value> values, BitSet[][] matching, int[][] parts, int row, boolean isDeleted)
    {
        boolean isSure = true;
        for (SegmentCondition condition : conditions)
        {
            Boolean matches = matches(condition, values, matching, parts, row, isDeleted);
            if (matches != null && !matches)
                return false;
            isSure &= matches != null;
        }
        return isSure ? true : null;
    }

    /**
     * @return whether a row that no part deletes as a whole is there for sure
     */
    private boolean isThere(Map<SegmentCondition, Value> values, BitSet[][] matching, int[][] parts, int row)
    {
        boolean hasValue = false;
        int deleting = 0;
        // what a part deletes isn't in itself
        boolean hasDeletingValue = false;
        for (int source = 0; source < parts.length; source++)
        {
            boolean hasValueHere = parts[source][row] >= 0 && !isIn(matching[0], parts, source, row);
            hasValue |= hasValueHere;
            if (!isIn(matching[1], parts, source, row))
                continue;
            deleting++;
            hasDeletingValue |= hasValueHere;
        }
        if (hasValue && (deleting == 0 || deleting == 1 && hasDeletingValue))
            return true;
        // a row with one of the values is there as well
        for (Map.Entry<SegmentCondition, Value> value : values.entrySet())
        {
            if (value.getValue().provesRow && Boolean.TRUE.equals(matches(value.getKey(), values, matching, parts, row, false)))
                return true;
        }
        return false;
    }

    @Nullable
    private Boolean matches(SegmentCondition condition, Map<SegmentCondition, Value> values, BitSet[][] matching, int[][] parts, int row, boolean isDeleted)
    {
        if (!condition.members().isEmpty())
        {
            if (condition.isNegation())
            {
                Boolean others = matches(condition.members().get(0), values, matching, parts, row, isDeleted);
                return others == null ? null : !others;
            }
            // one that matches is enough for a union, and one that doesn't for an intersection
            boolean isEnough = condition.isUnion();
            Boolean matches = !isEnough;
            for (SegmentCondition member : condition.members())
            {
                Boolean ofMember = matches(member, values, matching, parts, row, isDeleted);
                if (ofMember == null)
                    matches = null;
                else if (ofMember == isEnough)
                    return isEnough;
            }
            return matches;
        }
        Value value = values.get(condition);
        int place = value.place;
        int withColumns = 0;
        boolean matchesAny = false;
        int newest = -1;
        for (int source = 0; source < parts.length; source++)
        {
            matchesAny |= isIn(matching[place], parts, source, row);
            if (!isIn(matching[place + 1], parts, source, row) && !isIn(matching[place + 2], parts, source, row))
                continue;
            withColumns++;
            if (newest < 0 || isOlder(newest, source))
                newest = source;
        }
        // a deletion can leave some elements of a collection, and then it has another size
        if (isDeleted ? matchesAny || !condition.isKnownFromParts() : matchesAny && !condition.isExact())
            return null;
        if (withColumns <= 1 || !matchesAny && condition.isKnownFromParts())
            return matchesAny;
        boolean isSet = value.isOfSet;
        for (int source = 0; source < parts.length; source++)
        {
            boolean isDecidedHere = isSet ? condition.isKnownFromParts() && isIn(matching[place], parts, source, row) : source == newest && value.isWrittenWhole;
            for (int other = 0; other < parts.length && isDecidedHere; other++)
            {
                boolean canChangeIt = isIn(matching[place + 2], parts, other, row) || !isSet && isIn(matching[place + 1], parts, other, row);
                isDecidedHere = other == source || !canChangeIt || isOlder(other, source);
            }
            if (isDecidedHere)
                return isIn(matching[place], parts, source, row);
        }
        return null;
    }

    /**
     * @return whether everything in one source was written before everything in the other one for sure. The least time of a memtable is only a hint
     */
    private boolean isOlder(int source, int other)
    {
        int segments = view.segments().size();
        return source < segments && other < segments && view.segments().get(source).maxTimestamp() < view.segments().get(other).minTimestamp();
    }

    /**
     * Finds entries of a search whose rows needn't be read, as no part of them matches one of the conditions. That costs a look-up of the key instead of a read.
     *
     * @param conditions those of the constructor
     * @param entries each with its source and row
     * @return the places of the entries whose rows don't match for sure
     */
    BitSet withoutMatch(List<SegmentCondition> conditions, List<BatchedEntries.Found> entries) throws IOException
    {
        List<Integer> places = new ArrayList<>();
        // the same row can come twice in a batch
        Map<RowKey, Integer> keys = new LinkedHashMap<>();
        for (int i = 0; i < entries.size(); i++)
        {
            int[] part = new int[sources.size()];
            Arrays.fill(part, -1);
            part[sources.indexOf(entries.get(i).source)] = entries.get(i).row;
            if (canMatch(conditions, part))
                continue;
            places.add(i);
            keys.putIfAbsent(entries.get(i).place.key, keys.size());
        }
        BitSet without = new BitSet();
        if (places.isEmpty())
            return without;
        BitSet notWhole = new BitSet();
        int[][] parts = locate(new ArrayList<>(keys.keySet()), new BitSet(), notWhole);
        int[] ofRow = new int[parts.length];
        for (int place : places)
        {
            int key = keys.get(entries.get(place).place.key);
            for (int source = 0; source < ofRow.length; source++)
                ofRow[source] = parts[source][key];
            without.set(place, !notWhole.get(key) && !canMatch(conditions, ofRow));
        }
        return without;
    }

    /**
     * @param conditions those of the constructor
     * @return false if the parts of the row tell that it doesn't match
     */
    boolean canMatch(List<SegmentCondition> conditions, RowKey key) throws IOException
    {
        BitSet notWhole = new BitSet();
        int[][] parts = locate(List.of(key), new BitSet(), notWhole);
        int[] ofRow = new int[parts.length];
        boolean isDivided = false;
        for (int source = 0; source < parts.length; source++)
        {
            ofRow[source] = parts[source][0];
            isDivided |= ofRow[source] >= 0;
        }
        return !isDivided || !notWhole.isEmpty() || canMatch(conditions, ofRow);
    }

    /**
     * @param parts of a row, by their sources, -1 for none
     */
    private boolean canMatch(List<SegmentCondition> conditions, int[] parts) throws IOException
    {
        for (SegmentCondition condition : conditions)
        {
            if (!canMatch(condition, parts))
                return false;
        }
        return true;
    }

    private boolean canMatch(SegmentCondition condition, int[] parts) throws IOException
    {
        if (condition.isIntersection())
            return canMatch(condition.members(), parts);
        for (SegmentCondition member : condition.isUnion() ? condition.members() : Collections.<SegmentCondition>emptyList())
        {
            if (canMatch(member, parts))
                return true;
        }
        if (condition.isUnion())
            return false;
        if (!condition.isKnownFromParts())
            return true;
        for (int source = 0; source < parts.length; source++)
        {
            if (parts[source] >= 0 && matches(condition, source, parts[source]))
                return true;
        }
        return false;
    }

    /**
     * Tests single rows in any order.
     */
    private boolean matches(SegmentCondition condition, int source, int row) throws IOException
    {
        if (source >= view.segments().size())
            return !matching(source, condition, new int[]{ row }).isEmpty();
        SegmentFilter[] ofCondition = testsOfRows.computeIfAbsent(condition, key -> new SegmentFilter[view.segments().size()]);
        if (ofCondition[source] == null)
        {
            JsonIndexView.Segment segment = view.segments().get(source);
            ofCondition[source] = new SegmentFilter(segment.reader, segment, List.of(condition.copy()), new int[]{ 0, segment.rowCount() }, work);
            view.closeWithThis(ofCondition[source]);
        }
        return ofCondition[source].matches(row);
    }

    /**
     * @return the divided rows that can match, ascending
     */
    private int[] rowsInRanges(int source) throws IOException
    {
        if (candidates != null)
            return candidates[source];
        IntArrayList rows = new IntArrayList();
        if (sources.get(source) instanceof JsonIndexView.Segment)
        {
            work.hold(this, sources.get(source), (long) Integer.BYTES * view.sharedRows().count(view.segments().get(source).segment, others));
            forEachInRanges(source, rows::add);
            return rows.toArray();
        }
        JsonIndexView.Shard shard = (JsonIndexView.Shard) sources.get(source);
        shard.documents.waitForMarks();
        for (int row : allOfShard(source))
        {
            if (view.isInRanges(shard.documents.key(row)) && shard.isLast(row))
                rows.add(row);
        }
        return rows.toArray();
    }

    /**
     * Leaves out the candidates that the condition rules out.
     */
    private void keepMatching(SegmentCondition condition) throws IOException
    {
        try
        {
            LongHashSet matching = tokensOfMatching(condition);
            if (matching != null)
                keepRows(candidates, matching);
        }
        catch (FilterTooLargeException e)
        {
            // who reads the rows tests it
        }
        finally
        {
            matchingInMemory.clear();
            bytesInMemory = 0;
            work.release(this, matchingInMemory);
        }
    }

    private void keepRows(int[][] ofSources, LongHashSet tokens) throws IOException
    {
        for (int source = 0; source < ofSources.length; source++)
        {
            IntArrayList rows = new IntArrayList();
            for (int row : ofSources[source])
            {
                if (tokens.contains(token(source, row)))
                    rows.add(row);
            }
            ofSources[source] = rows.toArray();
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
     * The matches of a source in the order of their tokens.
     */
    private final class TokensOfMatches implements Closeable
    {
        private final int source;
        @Nullable
        private final ListedRows divided;
        /** {@code null} if all rows are there from the start. */
        @Nullable
        private final RowSearch search;
        private final int[] rows;
        private int size;
        private int position = -1;
        private long token;

        /**
         * @param others the sources with matches
         * @param before how many rows are held for the sources before
         */
        private TokensOfMatches(int source, SegmentCondition condition, Set<JsonIndexView.Source> others, long before) throws IOException
        {
            this.source = source;
            if (candidates != null || source >= view.segments().size())
            {
                divided = null;
                search = null;
                // a shard has them in no order
                IntArrayList matches = candidates != null ? matching(source, condition, candidates[source]) : matching(source, condition, before);
                if (matches == null)
                    throw new FilterTooLargeException("The rows with something of " + condition.paths() + " take too much memory");
                long[][] byToken = new long[matches.size()][];
                for (int i = 0; i < byToken.length; i++)
                    byToken[i] = new long[]{ token(source, matches.get(i)), matches.get(i) };
                Arrays.sort(byToken, (left, right) -> Long.compare(left[0], right[0]));
                rows = new int[byToken.length];
                for (int i = 0; i < rows.length; i++)
                    rows[i] = (int) byToken[i][1];
                size = rows.length;
            }
            else
            {
                JsonIndexView.Segment segment = view.segments().get(source);
                rows = new int[1024];
                divided = new AllOfSegment(source, compared.sharedWithMemtables(segment, others::contains), keysOf(others));
                search = search(segment, divided, condition, segment.rowsIn(work));
            }
        }

        private void advance() throws IOException
        {
            if (++position >= size && search != null)
            {
                size = search.next(rows);
                position = 0;
                work.spend(SearchSteps.ROW_TESTED * size);
            }
            if (!isAtEnd())
                token = token(source, rows[position]);
        }

        private boolean isAtEnd()
        {
            return position >= size;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(search, divided);
        }
    }

    /**
     * Adds the parts of rows that match in more than one source. If all but one of them have few matches, these are looked up in the others. Otherwise it goes through the
     * matches of all at the same time, as the keys have the same order in each of them.
     *
     * @param condition that a part has a value of a column or deletes one. It can only change what another part gives if that matches, too
     * @return false if that takes too much memory
     */
    private boolean addInSeveral(SegmentCondition condition, Matches several) throws IOException
    {
        // most updates don't touch the columns of a search
        Set<JsonIndexView.Source> withMatches = Collections.newSetFromMap(new IdentityHashMap<>());
        double all = 0;
        double most = 0;
        int largest = -1;
        int withRows = 0;
        for (int source = 0; source < sources.size(); source++)
        {
            withRows += hasRows(source) ? 1 : 0;
            boolean isInRanges = source >= view.segments().size() || view.segments().get(source).rowsIn(work).length > 0;
            double expected = hasRows(source) && isInRanges ? expectedRows(source, condition) : 0;
            if (expected == 0)
                continue;
            withMatches.add(sources.get(source));
            expected = expected == ConditionEstimate.UNKNOWN_ROWS ? countParts(source) : Math.min(expected, countParts(source));
            all += expected;
            if (largest < 0 || expected > most)
            {
                most = expected;
                largest = source;
            }
        }
        if (withMatches.size() < 2)
            return true;
        List<TokensOfMatches> walks = new ArrayList<>(withMatches.size());
        try
        {
            if ((all - most) * withRows * SearchSteps.LOOKUP_IN_ORDER < all * SearchSteps.ROW_TESTED && lookUpSeveral(condition, withMatches, largest, several))
                return true;
            long held = 0;
            for (int source = 0; source < sources.size(); source++)
            {
                if (!withMatches.contains(sources.get(source)))
                    continue;
                TokensOfMatches walk = new TokensOfMatches(source, condition, withMatches, held);
                walks.add(walk);
                held += walk.size;
                walk.advance();
            }
            while (true)
            {
                long least = Long.MAX_VALUE;
                int count = 0;
                for (TokensOfMatches walk : walks)
                {
                    if (walk.isAtEnd() || walk.token > least)
                        continue;
                    count = walk.token == least ? count + 1 : 1;
                    least = walk.token;
                }
                if (count == 0)
                    return true;
                for (TokensOfMatches walk : walks)
                {
                    if (walk.isAtEnd() || walk.token != least)
                        continue;
                    if (count > 1)
                        several.add(least, place(walk.source, walk.rows[walk.position]));
                    walk.advance();
                }
                if ((several.tokens.size() & ROWS_BETWEEN_CHECKS - 1) == 0 && !work.tryHold(temporary, several, (long) BYTES_OF_A_MATCH * (several.tokens.size() + ROWS_BETWEEN_CHECKS)))
                    return false;
            }
        }
        catch (FilterTooLargeException e)
        {
            return false;
        }
        finally
        {
            FileUtils.closeQuietly(walks);
        }
    }

    /**
     * @param largest the source whose matches are only found by those of the others
     * @return false if that takes too much memory
     */
    private boolean lookUpSeveral(SegmentCondition condition, Set<JsonIndexView.Source> withMatches, int largest, Matches several) throws IOException
    {
        try
        {
            Matches ofOthers = new Matches();
            for (int source = 0; source < sources.size(); source++)
            {
                if (source != largest && withMatches.contains(sources.get(source)))
                    addMatches(source, condition, ofOthers);
            }
            readTokens(ofOthers);
            int[][] rows = inAllSources(ofOthers);
            LongHashSet once = new LongHashSet();
            LongHashSet again = new LongHashSet();
            for (int source = 0; source < rows.length; source++)
                addTokens(source, matching(source, condition, rows[source]), once, again);
            ofOthers.retain(again);
            several.tokens.addAll(ofOthers.tokens);
            several.places.addAll(ofOthers.places);
            return true;
        }
        catch (FilterTooLargeException e)
        {
            work.release(temporary);
            return false;
        }
    }

    private static Set<String> keysOf(Set<JsonIndexView.Source> sources)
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
            if (!hasRows(source) || !hasWholeDeletions(source))
                continue;
            int ofRows = source;
            IOConsumer consumer = row -> {
                if (sources.get(ofRows).hash(row) == KeyedRows.DELETION)
                    addDeleted(ofRows, row, deleted);
            };
            int[] deletions = source < view.segments().size() ? view.segments().get(source).segment.deletions() : null;
            if (candidates != null || source >= view.segments().size())
            {
                for (int row : candidates != null ? candidates[source] : allOfShard(source))
                    consumer.accept(row);
            }
            else if (deletions == null)
                forEachInRanges(source, consumer);
            else
            {
                try (Walk divided = new Walk(source))
                {
                    for (int row : deletions)
                    {
                        if (divided.contains(row) && view.isInRanges(sources.get(source).rowKey(row).partitionKey))
                            consumer.accept(row);
                    }
                }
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
