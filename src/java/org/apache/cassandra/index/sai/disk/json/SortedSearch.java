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

package org.apache.cassandra.index.sai.disk.json;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.PriorityQueue;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Ints;

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.util.LSBRadixSorter;
import org.apache.lucene.util.LongHeap;

/**
 * A page of the rows of several segments that match a filter, in the order of a path, any path, and then of their tokens. Documents without
 * the path come before all others, or after them in descending order.
 * <p>
 * There are two ways. The walk goes through the values in their order, over all segments at once, and tests their rows. The other way
 * collects the rows that match in each segment and takes the best by their ranks. A search with a filter walks as long as what the walk probably still needs costs less than the
 * other way in the segments that it has got to, and no longer than that would have taken. If it isn't done by then, the other way goes on from its place.
 */
public final class SortedSearch
{
    public static final class Input
    {
        private final SegmentReader segment;
        private final TableRows tableRows;
        private final long firstToken;
        @Nullable
        private final RowRuns runs;

        /**
         * @param firstToken not greater than that of any row
         */
        public Input(SegmentReader segment, TableRows tableRows, long firstToken)
        {
            this(segment, tableRows, firstToken, null);
        }

        /**
         * @param runs for each run of rows that is searched the first one and the one after the last, ascending; {@code null} for all rows
         */
        public Input(SegmentReader segment, TableRows tableRows, long firstToken, @Nullable int[] runs)
        {
            this.runs = RowRuns.of(runs, segment.rowCount());
            this.segment = segment;
            this.tableRows = tableRows;
            this.firstToken = firstToken;
        }

        SegmentReader segment()
        {
            return segment;
        }

        TableRows tableRows()
        {
            return tableRows;
        }
    }

    public static final class Hit
    {
        /** The position of the segment among the inputs. */
        public final int input;
        public final int row;
        /** The typed value, {@code null} when the document lacks the path. */
        @Nullable
        public final byte[] value;

        /** For several fields only, in ascending byte order. */
        @Nullable
        public final byte[] sortKey;

        Hit(int input, int row, @Nullable byte[] value)
        {
            this(input, row, value, null);
        }

        Hit(int input, int row, @Nullable byte[] value, @Nullable byte[] sortKey)
        {
            this.sortKey = sortKey;
            this.input = input;
            this.row = row;
            this.value = value;
        }
    }

    /**
     * The place after which a page starts.
     */
    public static final class Start
    {
        @Nullable
        final byte[] value;
        private final boolean isBeforeValue;
        private final long token;
        @Nullable
        final ByteBuffer key;
        @Nullable
        private final ByteBuffer clustering;

        @Nullable
        final byte[][] fields;

        private Start(@Nullable byte[] value, boolean isBeforeValue, long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, @Nullable byte[][] fields)
        {
            this.fields = fields;
            this.value = value;
            this.isBeforeValue = isBeforeValue;
            this.token = token;
            this.key = key;
            this.clustering = clustering;
        }

        /**
         * @param value a typed value, {@code null} for the documents without the path
         * @param key {@code null} for a place after all rows with the token
         * @param clustering in its byte-comparable form, {@code null} for a place after all rows of the partition
         */
        public static Start after(@Nullable byte[] value, long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering)
        {
            return new Start(value, false, token, key, clustering, null);
        }

        public static Start afterFields(@Nullable byte[] value, byte[][] fields, long token, ByteBuffer key, ByteBuffer clustering)
        {
            return new Start(value, false, token, key, clustering, fields);
        }

        /**
         * The place before all rows with the value.
         */
        public static Start at(@Nullable byte[] value)
        {
            return new Start(value, true, Long.MIN_VALUE, null, null, null);
        }

        /**
         * @return whether the place is before that of a row with the same value
         */
        boolean isBefore(long otherToken, TableRows rows, int row) throws IOException
        {
            if (isBeforeValue || token != otherToken)
                return isBeforeValue || token < otherToken;
            if (key == null)
                return false;
            int order = ByteBufferUtil.compareUnsigned(key, rows.key(row));
            return order < 0 || order == 0 && clustering != null && ByteBufferUtil.compareUnsigned(clustering, rows.clustering(row)) < 0;
        }

        private int firstRow(TableRows rows) throws IOException
        {
            return isBeforeValue ? 0 : rows.firstRowAfter(token, key, clustering);
        }
    }

    /**
     * The rows of a frequent value that lack the path, which searches needn't look for any more after {@link #find}.
     */
    public static final class UnknownRows
    {
        /** The place of the segment among the inputs of the search. */
        public final int input;
        /** How many rows have the value. */
        public final long rowsOfValue;
        private final SegmentReader segment;
        private final byte[] value;
        private final byte[] path;

        private UnknownRows(int input, long rowsOfValue, SegmentReader segment, byte[] value, byte[] path)
        {
            this.input = input;
            this.rowsOfValue = rowsOfValue;
            this.segment = segment;
            this.value = value;
            this.path = path;
        }

        public void find() throws IOException
        {
            RowsWithoutPath.find(segment, value, path);
        }
    }

    enum Way { CHOOSE, WALK, COLUMN }

    private static final int MAX_BATCH = 4096;
    private static final int ROWS_COLLECTED_AT_ONCE = 1024;
    private static final int MAX_ROWS_ASKED = 16_384;
    /** The best rows can be spread unevenly over the segments. */
    private static final int EXTRA_BEST = 8;
    private static final int[] NO_ROWS = new int[0];
    private static final int MAX_TIMES_EXPECTED = 8;
    /** Of a page. If none of the first rows match, the walk takes at most this part of the time that it could save. */
    private static final double PART_EXPECTED = 0.25;
    /** Maximum rows scanned when checking for documents that lack the path. */
    @VisibleForTesting
    public static volatile long maxRowsWithUnknownPath = 200_000;

    /** If it isn't negative, a search with a filter always walks first, and gives up after so many tests. */
    @VisibleForTesting
    public static volatile long testsOfWalk = -1;

    @Nullable
    private SortedFields fields;
    @Nullable
    private SortOrder.Missing missing;
    private boolean missingFirst;
    private boolean needsPath;
    private final List<Input> inputs;
    private final byte[] prefix;
    private final boolean isDescending;
    private final List<SegmentCondition> conditions;
    /** Moves on when the walk is given up. */
    @Nullable
    private Start start;
    private final int limit;
    private final Way way;
    private final SearchLimit work;
    /** Whether not all documents of all segments are wanted. */
    private final boolean isFiltered;
    /** Of the segments whose conditions have been looked up. */
    private double walked;
    private double matchingWalked;
    private double mostMatching;
    /** How many of them can have a match. */
    private int lookedUp;

    private final List<Searched> searched = new ArrayList<>();
    private final List<Hit> hits = new ArrayList<>();
    private final List<UnknownRows> unknown = new ArrayList<>();
    /** Among so many rows are those that aren't known. */
    private long rowsWithUnknown;
    /** The tests that the walk needs at least, about, as if all rows of the condition that keeps the fewest matched the others. */
    private int expectedTests = 1;
    /** The most rows that are tested at once. */
    private int maxTestsAtOnce = MAX_BATCH;
    private int tested;
    private boolean gaveUp;
    /** After so many tests the walk is given up, if that doesn't depend on what the other way costs. */
    private long fixedBudget = Long.MAX_VALUE;
    /** Of the segments that the walk has got to, in tests of the walk. */
    private double costOfCollecting;
    /** The same of all segments, about. */
    private double costOfAll;
    private long collected;
    private final LSBRadixSorter sorter = new LSBRadixSorter();

    /**
     * @param start {@code null} for the first page
     */
    public SortedSearch(List<Input> inputs, String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable Start start, int limit, SearchLimit work)
    {
        this(inputs, path, isDescending, conditions, start, limit, Way.CHOOSE, work);
    }

    @VisibleForTesting
    public SortedSearch(List<Input> inputs, String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable Start start, int limit)
    {
        this(inputs, path, isDescending, conditions, start, limit, Way.CHOOSE);
    }

    @VisibleForTesting
    SortedSearch(List<Input> inputs, String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable Start start, int limit, Way way)
    {
        this(inputs, path, isDescending, conditions, start, limit, way, steps -> {});
    }

    SortedSearch(List<Input> inputs, String path, boolean isDescending, List<SegmentCondition> conditions, @Nullable Start start, int limit, Way way, SearchLimit work)
    {
        this.inputs = inputs;
        this.prefix = SegmentKeys.prefix(path, SegmentKeys.VALUE);
        this.isDescending = isDescending;
        this.conditions = conditions;
        this.start = start;
        this.limit = limit;
        this.way = way;
        this.work = work;
        boolean hasRuns = false;
        for (Input input : inputs)
            hasRuns |= input.runs != null;
        this.isFiltered = hasRuns || !conditions.isEmpty();
    }

    /** Whether the page starts among the documents that lack the path. */
    private boolean startsAtMissing()
    {
        return start != null && start.value == null;
    }

    /** The rows whose filter was tested, on the walk. */
    public int tested()
    {
        return tested;
    }

    /** The rows whose rank was read, on the other way. */
    public long collected()
    {
        return collected;
    }

    /**
     * @return what would have made the search much cheaper, if it had been known
     */
    public List<UnknownRows> unknownRows()
    {
        return rowsWithUnknown > maxRowsWithUnknownPath ? unknown : Collections.emptyList();
    }

    public List<Hit> search() throws IOException
    {
        return search(null);
    }

    public List<Hit> search(@Nullable SortedFields fields) throws IOException
    {
        this.fields = fields;
        missing = fields == null ? null : fields.missing();
        missingFirst = missing == null ? !isDescending : missing == SortOrder.Missing.FIRST;
        for (SegmentCondition condition : conditions)
            needsPath |= condition.needsPath(prefix);
        try
        {
            if (fields != null && fields.isKey(0))
                return byKey();
            askForLookups();
            for (int i = 0; i < inputs.size(); i++)
            {
                // one of deletions only has no keys
                if (inputs.get(i).segment.documents() == 0)
                    continue;
                searched.add(new Searched(i, inputs.get(i)));
            }
            if (searched.isEmpty())
                return hits;
            askForStart();

            boolean isWalk = way == Way.WALK || !isFiltered;
            if (!isWalk && testsOfWalk >= 0)
                fixedBudget = testsOfWalk;
            if (isWalk)
                gaveUp = !walk();
            else if (way == Way.COLUMN || !walkIfItFits())
                collect();
            return hits;
        }
        finally
        {
            FileUtils.closeQuietly(searched);
        }
    }

    /**
     * Asks for the keys of the order in all segments at once, and those of the conditions if they are few.
     */
    private void askForLookups()
    {
        List<SegmentReader> segments = new ArrayList<>(inputs.size());
        for (Input input : inputs)
            segments.add(input.segment);
        if (segments.isEmpty())
            return;
        List<byte[]> keys = new ArrayList<>();
        // a round more on slow storage takes longer than look-ups in segments that the page doesn't need
        if (segments.get(0).isAsking())
        {
            for (SegmentCondition condition : conditions)
                condition.addLookups(keys, segments);
        }
        keys.add(SegmentMatches.withKind(prefix, SegmentKeys.PATH));
        SortedKeys range = SortedKeys.of(prefix, conditions);
        keys.add(isDescending ? range.end : range.from);
        if (missing != null && (start == null ? missingFirst : startsAtMissing()))
            keys.addAll(range.unordered());
        if (start != null && start.value != null)
            keys.add(SegmentKeys.key(prefix, start.value));
        KeyLookups.askFor(segments, keys, work);
    }

    /**
     * @return whether any row can match
     */
    private boolean resolve(Searched segment) throws IOException
    {
        boolean canMatch = segment.resolve();
        // the next segment uses its arrays, and many aren't needed for a page
        segment.cursor.release();
        if (!canMatch)
            return false;
        walked += segment.walked;
        matchingWalked += segment.matchingWalked;
        mostMatching += segment.mostMatching;
        lookedUp++;
        return true;
    }

    /**
     * Looks up the conditions in those that weren't searched for them yet, and leaves out those without a match.
     */
    private void resolve(List<Searched> together) throws IOException
    {
        if (together.size() > 1)
        {
            List<SegmentReader> readers = new ArrayList<>(together.size());
            for (Searched segment : together)
            {
                if (segment.tests == null)
                    readers.add(segment.reader);
            }
            KeyLookups.askForConditions(readers, conditions, work);
        }
        for (Iterator<Searched> segments = together.iterator(); segments.hasNext(); )
        {
            Searched segment = segments.next();
            if (segment.tests != null || resolve(segment))
                continue;
            segments.remove();
            searched.remove(segment);
            segment.close();
        }
    }

    /**
     * Asks in all segments at once for the row after which the page starts.
     */
    private void askForStart() throws IOException
    {
        if (!isAsking() || start == null || start.isBeforeValue)
            return;
        List<TableRows> rows = tableRows(searched);
        RowKeyLookUps.load(rows, prefetches(), rows.size(), i -> rows.get(i).firstRowAfter(start.token, start.key, start.clustering), work);
    }

    private static List<TableRows> tableRows(List<Searched> segments)
    {
        List<TableRows> rows = new ArrayList<>(segments.size());
        for (Searched segment : segments)
            rows.add(segment.input.tableRows);
        return rows;
    }

    private boolean isAsking()
    {
        return prefetches() != null;
    }

    /**
     * @return what the segments share that aren't mapped, or {@code null} if there is none
     */
    @Nullable
    private Prefetches prefetches()
    {
        for (int i = 0; i < searched.size(); i++)
        {
            if (searched.get(i).reader.isAsking())
                return searched.get(i).reader.prefetches();
        }
        return null;
    }

    private void startAsked()
    {
        Prefetches prefetches = prefetches();
        if (prefetches != null)
            prefetches.start();
    }

    /**
     * Asks for the values of the best rows, which are read one after the other.
     */
    private void askForBest(List<Searched> collected) throws IOException
    {
        if (!isAsking())
            return;
        int count = limit / collected.size() + EXTRA_BEST;
        for (Searched segment : collected)
            segment.askForPlaces(count);
        startAsked();
        List<Searched> asked = new ArrayList<>(collected);
        asked.removeIf(segment -> segment.collectedCount == 0);
        List<int[]> rows = new ArrayList<>(asked.size());
        int[] counts = new int[asked.size()];
        for (int i = 0; i < counts.length; i++)
        {
            Searched segment = asked.get(i);
            segment.askForValues();
            rows.add(segment.collectedRows);
            counts[i] = segment.collectedCount;
        }
        startAsked();
        RowKeyLookUps.loadTokens(tableRows(asked), prefetches(), rows, counts, work);
    }

    /**
     * @return whether the page was done, neither if it takes too many tests nor if the filter can't hold what these need in all segments
     */
    private boolean walkIfItFits() throws IOException
    {
        Start from = start;
        try
        {
            return walk();
        }
        catch (FilterTooLargeException e)
        {
            hits.clear();
            start = from;
            openAgain();
            return false;
        }
    }

    /**
     * Gives up all that the walk has found and holds, so that the rows are collected as if there had been none.
     */
    private void openAgain()
    {
        for (int i = 0; i < searched.size(); i++)
        {
            Searched segment = searched.get(i);
            segment.close();
            searched.set(i, new Searched(segment.position, segment.input));
        }
    }

    /**
     * @return whether the page was done within the budget of tests
     */
    private boolean walk() throws IOException
    {
        if (missingFirst && (start == null || startsAtMissing()) && !walkMissing())
            return false;
        if (hits.size() < limit && (missingFirst || !startsAtMissing()) && !walkValues())
            return false;
        if (hits.size() >= limit || missingFirst || walkMissing())
            return true;
        if (!startsAtMissing())
            start = Start.at(null);
        return false;
    }

    /**
     * Looks up the conditions in segments that the walk gets to. What it costs to collect their rows tells how long the walk may go on.
     *
     * @return those that can have a match
     */
    private List<Searched> join(List<Searched> segments) throws IOException
    {
        List<Searched> joined = new ArrayList<>(segments.size());
        for (Searched segment : segments)
        {
            if (segment.tests == null)
            {
                if (!resolve(segment))
                {
                    searched.remove(segment);
                    segment.close();
                    continue;
                }
                costOfCollecting += segment.costOfCollecting();
            }
            joined.add(segment);
        }
        if (joined.isEmpty())
            return joined;
        long rows = 0;
        long rowsLookedUp = 0;
        for (Searched segment : searched)
        {
            rows += segment.reader.rowCount();
            if (segment.tests != null)
                rowsLookedUp += segment.reader.rowCount();
        }
        // the values of the others can begin soon, and the rows can have to be collected there too
        costOfAll = costOfCollecting * rows / rowsLookedUp;
        double expected = limit * walked / matchingWalked;
        maxTestsAtOnce = (int) Math.min(MAX_BATCH, 1.25 * expected);
        expectedTests = (int) Math.min(MAX_BATCH, 1.25 * limit * walked / mostMatching);
        for (Searched segment : joined)
            segment.expectTests(Math.min((long) expected / lookedUp, budgetOfWalk()));
        return joined;
    }

    /**
     * A filter and an order can have to do with each other in both ways, which only the walk shows. The matches found so far tell how many tests the rest of the page needs,
     * together with a part of a page as if they hadn't.
     *
     * @return after how many tests the walk is given up if there is no other match until then
     */
    private long budgetOfWalk()
    {
        if (way != Way.CHOOSE || !isFiltered || fixedBudget < Long.MAX_VALUE)
            return fixedBudget;
        double expected = PART_EXPECTED * limit;
        double budget = costOfAll * (hits.size() + expected) / (limit - hits.size()) - expected * walked / matchingWalked;
        return (long) Math.max(0, Math.min(costOfCollecting, budget));
    }

    private boolean walkMissing() throws IOException
    {
        if (needsPath && missing == null)
            return true;
        List<Searched> group = new ArrayList<>();
        for (Searched segment : searched)
        {
            if (segment.hasMissing())
                group.add(segment);
        }
        return walkGroup(join(group), null, startsAtMissing());
    }

    private boolean walkValues() throws IOException
    {
        List<Searched> waiting = new ArrayList<>(searched.size());
        for (Searched segment : searched)
        {
            if (segment.findFirstValue())
                waiting.add(segment);
        }
        waiting.sort((a, b) -> compare(a.bound, 0, a.bound.length, b));
        int next = 0;
        int batch = 0;
        List<Searched> walking = new ArrayList<>();
        while (hits.size() < limit)
        {
            walking.removeIf(segment -> !segment.isInWalk);
            Searched first = walking.isEmpty() ? null : Collections.min(walking, this::compareCurrentValues);
            int from = next;
            while (next < waiting.size() && isReached(waiting.get(next), first, waiting.get(from)))
                next++;
            if (next > from)
            {
                for (Searched segment : join(waiting.subList(from, next)))
                {
                    segment.isInWalk = segment.startWalk();
                    walking.add(segment);
                }
                if (batch == 0)
                    batch = expectedTests;
                continue;
            }
            if (first == null)
                break;
            if (tested >= budgetOfWalk())
            {
                goOnAfterWalk();
                return false;
            }

            // of many rows with one value the page may need only the first ones
            batch = (int) Math.min(batch, budgetOfWalk() - tested);
            boolean isStart = start != null && first.isAt(start.value);
            if (!isStart && takeRows(walking, next < waiting.size() ? waiting.get(next) : null, batch))
            {
                finishBatch(walking);
                batch = 2 * hits.size() < limit && batch < maxTestsAtOnce ? Math.min(maxTestsAtOnce, 2 * batch) : Math.max(Math.min(limit, batch), batch / 2);
                continue;
            }
            List<Searched> group = new ArrayList<>(walking);
            group.removeIf(segment -> compareCurrentValues(segment, first) != 0);
            if (!walkGroup(group, first.currentValue(), isStart))
            {
                goOnAfterWalk();
                return false;
            }
            for (Searched segment : group)
                segment.passValue();
        }
        return true;
    }

    /**
     * Takes about as many rows as the batch has, which are all that come before one place in the order.
     *
     * @param waiting the first segment that the walk hasn't got to, {@code null} if there is none
     * @return whether there are any. If not, the first value has too many rows
     */
    private boolean takeRows(List<Searched> walking, @Nullable Searched waiting, int batch) throws IOException
    {
        Searched largest = walking.get(0);
        long rows = 0;
        for (Searched segment : walking)
        {
            rows += segment.reader.rowCount();
            if (segment.reader.rowCount() > largest.reader.rowCount())
                largest = segment;
        }
        // all segments can have the same value
        int most = (int) Math.min(Math.min(MAX_BATCH, MAX_TIMES_EXPECTED * (long) batch), budgetOfWalk() - tested) / walking.size();
        // the largest one has the best idea of where the batch ends
        byte[] end = waiting == null ? null : before(SegmentKeys.key(prefix, waiting.bound));
        end = largest.takeRows(end, (int) Math.max(1, (long) batch * largest.reader.rowCount() / rows), most);
        for (Searched segment : walking)
        {
            if (segment != largest)
                end = segment.takeRows(end, batch, most);
        }
        boolean isAnyTaken = false;
        for (Searched segment : walking)
        {
            // each end that isn't the same array comes before the last one
            if (segment.batchSize > 0 && segment.endOfBatch != end)
                segment.takeRowsAgain(end, most);
            isAnyTaken |= segment.batchSize > 0;
        }
        return isAnyTaken;
    }

    /**
     * @return the place right before the key in the order, as a key that divides those before the place from the others
     */
    private byte[] before(byte[] key)
    {
        return isDescending ? Arrays.copyOf(key, key.length + 1) : key;
    }

    /**
     * @param current the segment where the walk is, {@code null} if it has nothing left of the others
     * @param next the first of the segments that the walk hasn't got to
     */
    private boolean isReached(Searched segment, @Nullable Searched current, Searched next)
    {
        // the others can begin after what the first ones have, which can fill the page
        if (!Arrays.equals(segment.bound, next.bound))
            return false;
        return current == null || compare(current.cursor.key(), prefix.length, current.cursor.length(), segment) >= 0;
    }

    /**
     * @return as a comparator, by the order of the walk, a value with the first one of a segment
     */
    private int compare(byte[] key, int from, int end, Searched segment)
    {
        int order = Arrays.compareUnsigned(key, from, end, segment.bound, 0, segment.bound.length);
        return isDescending ? -order : order;
    }

    private int compareCurrentValues(Searched left, Searched right)
    {
        SegmentCursor a = left.cursor;
        SegmentCursor b = right.cursor;
        int order = Arrays.compareUnsigned(a.key(), prefix.length, a.length(), b.key(), prefix.length, b.length());
        return isDescending ? -order : order;
    }

    /**
     * Lets the other way begin after the last value that was walked over. In ascending order the documents without the path were walked before.
     */
    private void goOnAfterWalk() throws IOException
    {
        byte[] last = null;
        for (Searched segment : searched)
        {
            byte[] value = segment.lastWalked();
            if (value != null && (last == null || SortedKeys.compareValues(value, last, isDescending) > 0))
                last = value;
        }
        if (last != null || missingFirst && (start == null || startsAtMissing()))
            start = Start.after(last, Long.MAX_VALUE, null, null);
    }

    /**
     * Tests the rows of the batch and adds those that match, in order.
     */
    private void finishBatch(List<Searched> walking) throws IOException
    {
        List<TestedRows> batches = new ArrayList<>(walking.size());
        for (Searched segment : walking)
        {
            if (segment.batchSize > 0)
                batches.add(segment.batch());
        }
        test(batches);
        PriorityQueue<Searched> queue = new PriorityQueue<>(batches.size(), this::compareMatches);
        for (TestedRows batch : batches)
        {
            batch.segment.takeTested(batch.size);
            if (batch.segment.nextMatch())
                queue.add(batch.segment);
        }
        while (!queue.isEmpty() && hits.size() < limit)
        {
            Searched first = queue.poll();
            hits.add(first.match());
            if (hits.size() < limit && first.nextMatch())
                queue.add(first);
        }
    }

    private int compareMatches(Searched left, Searched right)
    {
        int order = SortedKeys.compareValues(left.matchValue, right.matchValue, isDescending);
        if (order != 0)
            return order;
        try
        {
            return compareFields(left.match(), right.match());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Keeps the rows that match. Each condition is tested in all segments before the next one, so what they read for it is asked for at once.
     */
    private void test(List<TestedRows> all) throws IOException
    {
        int conditions = 0;
        for (TestedRows rows : all)
            conditions = Math.max(conditions, rows.tests.size());
        for (int i = 0; i < conditions; i++)
        {
            if (all.size() > 1 && isAsking())
            {
                for (TestedRows rows : all)
                {
                    if (i < rows.tests.size())
                        rows.tests.get(i).askForTests(rows.rows, rows.size, rows.candidates);
                }
                startAsked();
            }
            for (TestedRows rows : all)
            {
                if (i < rows.tests.size() && rows.size > 0)
                    rows.size = rows.tests.get(i).filter(rows.rows, rows.size, rows.candidates);
            }
        }
    }

    private static int compareKeys(Input a, int rowA, Input b, int rowB)
    {
        try
        {
            return TableRows.compareKeys(a.tableRows, rowA, b.tableRows, rowB);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Adds the rows that match of one value which has many, or of the documents that lack the path, in the order of tokens.
     */
    private boolean walkGroup(List<Searched> group, @Nullable byte[] value, boolean isStart) throws IOException
    {
        int before = hits.size();
        boolean byToken = fields == null || fields.byToken(value);
        List<GroupRows> streams = new ArrayList<>(group.size());
        try
        {
            for (Searched segment : group)
            {
                if (value == null && missing != null)
                    segment.findUnordered(streams, isStart && byToken, group.size());
                PostingList rows = value != null ? segment.cursor.postingList() : segment.hasPathInMatches() ? PostingList.EMPTY : segment.missingRows();
                if (value == null)
                    segment.cursor.release();
                if (rows != PostingList.EMPTY)
                    streams.add(new GroupRows(segment, rows, isStart && byToken, group.size()));
            }
            if (!byToken)
                return walkFields(streams, value, isStart);
            PriorityQueue<GroupRows> queue = new PriorityQueue<>(Math.max(1, streams.size()));
            queue.addAll(streams);
            while (!queue.isEmpty() && hits.size() < limit)
            {
                GroupRows stream = queue.poll();
                boolean isAtMatch = stream.isAtMatch;
                if (isAtMatch)
                {
                    int row = stream.matches[stream.next++];
                    hits.add(fields == null ? new Hit(stream.segment.position, row, value) : stream.segment.fields().hit(row, value));
                }
                if (hits.size() == limit)
                    break;
                if (stream.needsTests() && tested >= budgetOfWalk())
                {
                    // the other way finds them again
                    hits.subList(before, hits.size()).clear();
                    return false;
                }
                if (!isAtMatch && isAsking())
                    findFirstMatches(stream, queue);
                if (stream.findMatch())
                    queue.add(stream);
            }
            return true;
        }
        finally
        {
            FileUtils.closeQuietly(streams);
        }
    }

    /**
     * The last row with this value can be the first by the next field. Each segment keeps only as many
     * as are still wanted, and the best of those go to the page.
     */
    private boolean walkFields(List<GroupRows> streams, @Nullable byte[] value, boolean isStart) throws IOException
    {
        int wanted = limit - hits.size();
        if (walkSecond(streams, value, isStart, wanted))
            return true;
        PriorityQueue<Hit> best = new PriorityQueue<>((a, b) -> compareFields(b, a));
        for (GroupRows stream : streams)
        {
            SortedFields.Rows rows = stream.segment.fields();
            while (stream.testMore())
            {
                if (tested >= budgetOfWalk())
                {
                    rows.clear();
                    return false;
                }
                rows.tied(stream.matches, stream.found, null, value, isStart ? start : null, wanted);
            }
            for (Hit hit : rows.take())
            {
                best.add(hit);
                if (best.size() > wanted)
                    best.poll();
            }
        }
        int from = hits.size();
        while (!best.isEmpty())
            hits.add(best.poll());
        Collections.reverse(hits.subList(from, hits.size()));
        return true;
    }

    /**
     * A large tie without a filter can cost more to read than a walk through the next path.
     * A cut first value is only a prefix, so its rows still have to compare the whole first field.
     */
    private boolean walkSecond(List<GroupRows> streams, @Nullable byte[] value, boolean isStart, int wanted) throws IOException
    {
        if (!conditions.isEmpty() || fields.keyColumns != null || fields.order.fields().size() < 2 ||
            value != null && SegmentKeys.isCut(value) || isStart && start.fields == null)
            return false;

        long tied = 0;
        int segments = 0;
        Searched previous = null;
        for (GroupRows stream : streams)
        {
            tied += stream.rows.size();
            // Several lists in one segment can have the same place.
            if (previous != stream.segment)
                segments++;
            previous = stream.segment;
        }
        long scan = tied * (SearchSteps.ENTRY_OF_SEVERAL + SearchSteps.ENTRY);
        long lookups = (long) segments * (SearchSteps.LOOKUP + SearchSteps.lookedUp(1));
        if (scan <= lookups || tied <= wanted)
            return false;

        SortOrder.Field second = fields.order.fields().get(1);
        byte[] path = SegmentKeys.prefix(second.path, SegmentKeys.PATH);
        long documents = 0;
        long oneGroup = 0;
        List<Input> group = new ArrayList<>(segments);
        int[] positions = new int[segments];
        previous = null;
        for (GroupRows stream : streams)
        {
            if (previous == stream.segment)
                continue;
            previous = stream.segment;
            Input input = stream.segment.input;
            positions[group.size()] = stream.segment.position;
            group.add(input);
            documents += input.segment.documents();
            work.spend(SearchSteps.LOOKUP);
            try (SegmentCursor cursor = input.segment.cursor())
            {
                SegmentCursor.PathEntry entry = cursor.find(path, path.length) ? cursor.path() : null;
                // A walk still has to finish the last tie, and may have to visit the rows without the path.
                if (entry == null || entry.column < 0 || entry.values == 0)
                    oneGroup += input.segment.documents();
                else
                    oneGroup += Math.max(entry.rows / entry.values, input.segment.documents() - entry.rows);
            }
        }
        double tests = (double) wanted * documents / tied + oneGroup;
        long budget = (scan - lookups) / (SearchSteps.ENTRY_OF_SEVERAL + SearchSteps.ROW_TESTED);
        if (tests >= budget)
            return false;

        Start from = null;
        if (isStart)
        {
            byte[][] rest = Arrays.copyOfRange(start.fields, 1, start.fields.length);
            byte[] key = SortedFields.isMissing(rest[0]) ? null : SegmentKeys.cut(rest[0]);
            from = Start.afterFields(key, rest, start.token, start.key, start.clustering);
        }
        SegmentCondition rank = SegmentCondition.atRank(prefix, value, missing != null);
        SortedSearch search = new SortedSearch(group, second.path, second.isDescending, List.of(rank), from, wanted, Way.WALK, work);
        search.fixedBudget = budget;
        SortedFields rest = fields.afterFirst(positions);
        List<Hit> page = search.search(rest);
        rest.finish();
        tested += search.tested();
        if (search.gaveUp)
            return false;
        for (Hit hit : page)
            hits.add(new Hit(positions[hit.input], hit.row, value, fields.withFirst(value, rest.order.split(hit.sortKey))));
        return true;
    }

    private List<Hit> byKey() throws IOException
    {
        PriorityQueue<Hit> best = new PriorityQueue<>((a, b) -> compareFields(b, a));
        List<SegmentCondition> filter = conditions.isEmpty() ? List.of(SegmentCondition.isDocument()) : conditions;
        for (int i = 0; i < inputs.size(); i++)
        {
            Input input = inputs.get(i);
            TableRows table = input.tableRows;
            int[] runs = input.runs == null ? new int[]{ 0, input.segment.rowCount() } : input.runs.bounds;
            try (SegmentFilter matches = new SegmentFilter(input.segment, table, filter, runs, work);
                 SortedFields.Rows rows = fields.new Rows(i, table, input.segment, null))
            {
                int count = input.runs == null ? input.segment.rowCount() : input.runs.rows;
                double matching = matches.matchingRows();
                boolean ordered = fields.keyColumns.first().isClusteringColumn() && fields.keyColumns.first().position() == 0;
                if (ordered && limit * (double) count < matching * matching)
                {
                    // One run can include adjacent partitions.
                    for (int j = 0; j < runs.length; j += 2)
                    {
                        int first = runs[j];
                        while (first < runs[j + 1])
                        {
                            int end = Math.min(runs[j + 1], table.firstRowAfter(table.token(first), table.key(first)));
                            rows.partition(first, end, matches, start, limit);
                            first = end;
                        }
                    }
                }
                else
                {
                    RowIterator candidates = matches.rows();
                    for (int row = candidates.next(); row != RowIterator.END; row = candidates.next())
                        if (matches.matches(row))
                            rows.keep(rows.candidate(row, false, null), start, limit);
                }
                for (Hit hit : rows.take())
                {
                    best.add(hit);
                    if (best.size() > limit)
                        best.poll();
                }
            }
        }
        while (!best.isEmpty())
            hits.add(best.poll());
        Collections.reverse(hits);
        return hits;
    }

    private int compareFields(Hit a, Hit b)
    {
        int c = fields == null ? 0 : Arrays.compareUnsigned(a.sortKey, b.sortKey);
        if (c != 0)
            return c;
        Input left = inputs.get(a.input);
        Input right = inputs.get(b.input);
        try
        {
            c = Long.compare(left.tableRows.token(a.row), right.tableRows.token(b.row));
            return c != 0 ? c : compareKeys(left, a.row, right, b.row);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Tests the first rows of all segments that can have one before those that were found so far, at once.
     *
     * @param first the stream that is tested in any case, which was taken from the queue
     */
    private void findFirstMatches(GroupRows first, PriorityQueue<GroupRows> queue) throws IOException
    {
        if (first.isTested())
            return;
        // of segments with other tokens the page may need nothing
        long end = Long.MAX_VALUE;
        boolean isAnyTested = false;
        for (GroupRows stream : queue)
        {
            if (stream.isTested())
            {
                isAnyTested = true;
                end = Math.min(end, stream.token);
            }
        }
        if (!isAnyTested)
            return;
        List<GroupRows> together = new ArrayList<>();
        together.add(first);
        for (GroupRows stream : queue)
        {
            if (!stream.isTested() && stream.token < end)
                together.add(stream);
        }
        for (GroupRows stream : together)
            stream.askForFirst();
        startAsked();
        List<TestedRows> batches = new ArrayList<>(together.size());
        for (GroupRows stream : together)
            batches.add(stream.nextRows());
        test(batches);
        for (int i = 0; i < batches.size(); i++)
            together.get(i).takeFirst(batches.get(i).size);
        if (isAsking())
            loadTokens(together);
    }

    /**
     * For the tokens of the matches of each, by which they are merged.
     */
    private void loadTokens(List<GroupRows> streams) throws IOException
    {
        List<Searched> of = new ArrayList<>(streams.size());
        List<int[]> rows = new ArrayList<>(streams.size());
        int[] counts = new int[streams.size()];
        for (int i = 0; i < counts.length; i++)
        {
            GroupRows stream = streams.get(i);
            of.add(stream.segment);
            rows.add(stream.matches);
            counts[i] = Math.min(limit - hits.size(), stream.found);
        }
        RowKeyLookUps.loadTokens(tableRows(of), prefetches(), rows, counts, work);
    }

    private boolean hasWords()
    {
        for (SegmentCondition condition : conditions)
        {
            if (condition.hasWords())
                return true;
        }
        return false;
    }

    /**
     * Finds the best rows of segments, which take each step together.
     */
    private void collect(List<Searched> together) throws IOException
    {
        List<Searched> collecting = new ArrayList<>(together.size());
        for (Searched segment : together)
        {
            SegmentMatches.expectTests(segment.matches, segment.collectable);
            if (segment.startCollecting())
                collecting.add(segment);
            else
                segment.closeConditions();
        }
        if (isAsking())
        {
            for (Searched segment : collecting)
                SegmentMatches.askForCandidates(segment.matches);
            startAsked();
        }
        while (!collecting.isEmpty())
        {
            List<TestedRows> rows = new ArrayList<>(collecting.size());
            for (Searched segment : collecting)
                rows.add(segment.nextCandidates());
            test(rows);
            for (TestedRows ofSegment : rows)
                ofSegment.segment.confirm(ofSegment);
            if (isAsking())
            {
                for (Searched segment : collecting)
                    segment.askForRanks();
                startAsked();
            }
            for (Iterator<Searched> segments = collecting.iterator(); segments.hasNext(); )
            {
                Searched segment = segments.next();
                if (!segment.takeCollected())
                    continue;
                segment.takeBest();
                segment.closeConditions();
                segments.remove();
            }
        }
    }

    /**
     * Collects only in the segments that can have a row of the page, those with the best values first.
     */
    private void collect() throws IOException
    {
        List<Searched> waiting = inOrderOfBounds();
        Comparator<Searched> order = (a, b) -> {
            int result = fields == null ? compareValues(a.bestValue, b.bestValue) : Arrays.compareUnsigned(a.bestKey, b.bestKey);
            if (result != 0)
                return result;
            result = Long.compare(a.bestToken, b.bestToken);
            return result != 0 ? result : compareKeys(a.input, a.bestRow, b.input, b.bestRow);
        };
        PriorityQueue<Searched> queue = new PriorityQueue<>(Math.max(1, waiting.size()), order);
        int next = 0;
        long wanted = limit - hits.size();
        while (hits.size() < limit)
        {
            // a row with the same value can come first by its token
            if (next < waiting.size() && (queue.isEmpty() || compareValues(waiting.get(next).bound, queue.peek().bestValue) <= 0))
            {
                List<Searched> likely = waiting.subList(next, endOfNext(waiting, next, wanted, queue.peek()));
                resolve(likely);
                if (likely.isEmpty())
                    continue;
                // fewer can be enough by what each of them has itself
                int end = Math.min(next + likely.size(), endOfNext(waiting, next, wanted, queue.peek()));
                List<Searched> together = waiting.subList(next, end);
                next = end;
                wanted *= 2;
                collect(together);
                askForBest(together);
                for (Searched segment : together)
                {
                    if (segment.nextBest())
                        queue.add(segment);
                }
                continue;
            }
            if (queue.isEmpty())
                break;
            Searched segment = queue.poll();
            hits.add(new Hit(segment.position, segment.bestRow, segment.bestValue, segment.bestKey));
            if (segment.nextBest())
                queue.add(segment);
        }
    }

    private int compareValues(@Nullable byte[] left, @Nullable byte[] right)
    {
        return SortedKeys.compareValues(left, right, isDescending, missing);
    }

    /**
     * @return the segments that have a value where the page can be, those with the best one first
     */
    private List<Searched> inOrderOfBounds() throws IOException
    {
        List<Searched> inOrder = new ArrayList<>(searched.size());
        for (Searched segment : searched)
        {
            if (segment.findBound())
                inOrder.add(segment);
            // most of them aren't needed for a page
            segment.cursor.release();
        }
        // with the same bound the cheapest one shows which others are needed
        inOrder.sort(((Comparator<Searched>) (a, b) -> compareValues(a.bound, b.bound))
                     .thenComparingLong(segment -> segment.tests == null ? segment.reader.rowCount() : segment.collectable));
        return inOrder;
    }

    /**
     * What is read for segments that are collected together is asked for at once, so it's as many as probably have the wanted rows, and all that can have a better row than
     * the best one so far. Those with words are read one after the other. In memory one after the other is best.
     *
     * @param best the segment with that row, {@code null} if there is none
     * @return the end of the next ones
     */
    private int endOfNext(List<Searched> waiting, int first, long wanted, @Nullable Searched best)
    {
        int end = first + 1;
        // the words of a filter count as memory of the query as long as they are open
        if (!isAsking() || hasWords())
            return end;
        // one that wasn't searched for the conditions probably has as many as those that were
        double average = lookedUp == 0 ? wanted : matchingWalked / lookedUp;
        double expected = waiting.get(first).tests == null ? average : waiting.get(first).matchingWalked;
        while (end < waiting.size() && (expected < wanted || best != null && compareValues(waiting.get(end).bound, best.bestValue) <= 0))
        {
            Searched segment = waiting.get(end++);
            expected += segment.tests == null ? average : segment.matchingWalked;
        }
        return end;
    }

    /**
     * Rows of one segment that are tested together with those of others. Those that match are kept in their places from the first one on.
     */
    private static final class TestedRows
    {
        private final Searched segment;
        private final List<SegmentMatches> tests;
        private final int[] rows;
        private int size;
        /** How many rows will be tested in all, about. */
        private final long candidates;

        private TestedRows(Searched segment, List<SegmentMatches> tests, int[] rows, int size, long candidates)
        {
            this.segment = segment;
            this.tests = tests;
            this.rows = rows;
            this.size = size;
            this.candidates = candidates;
        }
    }

    /**
     * Rows of the batch that are next to each other in a block of keys, either of one value, or of values that have one row each.
     */
    private static final class WalkedRows
    {
        private final boolean isOneValue;
        /** Of the first value. */
        private final long block;
        private final int entry;
        private final int start;
        private final int end;

        private WalkedRows(boolean isOneValue, long block, int entry, int start, int end)
        {
            this.isOneValue = isOneValue;
            this.block = block;
            this.entry = entry;
            this.start = start;
            this.end = end;
        }
    }

    /**
     * The rows of a group in one segment.
     */
    private final class GroupRows implements Closeable, Comparable<GroupRows>
    {
        private final Searched segment;
        /** How many have rows of the group. */
        private final int segments;
        private final PostingList rows;
        /** Of the next match, or one before it. */
        private long token;
        private boolean isAtMatch;
        private final boolean isAfterStart;
        private int[] matches = NO_ROWS;
        /** How many rows to test next. */
        private int batch;
        private int found;
        private int next;
        /** The first row that wasn't tested, or -1 if none was. */
        private int following = -1;
        /** How many rows were read last. */
        private int read;
        /** Whether the first rows were tested and {@link #findMatch} hasn't seen them. */
        private boolean hasFirst;
        private int rowOfStart = -1;
        @Nullable
        private final RowList list;

        private GroupRows(Searched segment, PostingList rows, boolean isStart, int segments)
        {
            this.segment = segment;
            this.segments = segments;
            this.list = rows instanceof RowList ? (RowList) rows : null;
            this.rows = segment.inRuns(rows);
            this.token = isStart ? Math.max(start.token, segment.input.firstToken) : segment.input.firstToken;
            this.isAfterStart = isStart;
            this.batch = Math.max(1, expectedTests / segments);
        }

        @Override
        public int compareTo(GroupRows other)
        {
            if (token != other.token)
                return Long.compare(token, other.token);
            // one that isn't at a match yet can have one with this token
            if (!isAtMatch || !other.isAtMatch)
                return Boolean.compare(isAtMatch, other.isAtMatch);
            return compareKeys(segment.input, matches[next], other.segment.input, other.matches[other.next]);
        }

        /**
         * Goes to the next match if it is among the rows tested, or tests some more. If none of them match, other segments may have those that come next, so it only says how
         * far it is.
         *
         * @return whether there can be a match
         */
        private boolean findMatch() throws IOException
        {
            if (hasFirst)
                hasFirst = false;
            else if (next == found)
            {
                if (!testMore())
                    return false;
                if (found > 0 && isAsking())
                    loadTokens(List.of(this));
            }
            isAtMatch = next < found;
            if (isAtMatch)
                token = segment.input.tableRows.token(matches[next]);
            else if (following == PostingList.END_OF_STREAM)
                return false;
            else
                token = segment.input.tableRows.tokenBefore(following);
            return true;
        }

        /**
         * @return whether there were rows left
         */
        private boolean testMore() throws IOException
        {
            TestedRows more = nextRows();
            test(List.of(more));
            found = more.size;
            return read > 0;
        }

        private boolean isTested()
        {
            return following >= 0;
        }

        private boolean needsTests()
        {
            return !hasFirst && next == found && following != PostingList.END_OF_STREAM;
        }

        /**
         * Asks for the part of the list that has the first rows, as if they were spread evenly.
         */
        private void askForFirst() throws IOException
        {
            if (list == null)
                return;
            int first = isAfterStart ? rowOfStart() : segment.runs == null ? 0 : segment.runs.first();
            list.askForRows(new int[]{ first, segment.reader.rowCount() }, nextSize());
        }

        /**
         * Called when the first rows were tested together with those of other segments.
         */
        private void takeFirst(int kept)
        {
            found = kept;
            hasFirst = read > 0;
        }

        /**
         * @return the next rows, none at the end of the list
         */
        private TestedRows nextRows() throws IOException
        {
            if (following < 0)
                following = firstRow();
            int most = nextSize();
            if (matches.length < most)
                matches = new int[most];
            batch = Math.min(MAX_BATCH, 2 * batch);
            int size = 0;
            while (size < most && following != PostingList.END_OF_STREAM)
            {
                matches[size++] = following;
                following = rows.nextPosting();
            }
            next = 0;
            found = 0;
            read = size;
            segment.expectTestsForPage(size);
            return segment.toTest(matches, size, true);
        }

        /**
         * @return as many as the budget allows if all segments test so many
         */
        private int nextSize()
        {
            return (int) Math.max(1, Math.min(batch, (budgetOfWalk() - tested) / segments));
        }

        private int rowOfStart() throws IOException
        {
            if (rowOfStart < 0)
                rowOfStart = start.firstRow(segment.input.tableRows);
            return rowOfStart;
        }

        private int firstRow() throws IOException
        {
            if (!isAfterStart)
                return rows.nextPosting();
            int first = rowOfStart();
            return first >= segment.reader.rowCount() ? PostingList.END_OF_STREAM : rows.advance(first);
        }

        @Override
        public void close() throws IOException
        {
            rows.close();
        }
    }

    /**
     * What the search knows of one segment.
     */
    private final class Searched implements Closeable
    {
        private final int position;
        private final Input input;
        private final SegmentReader reader;
        private final SegmentCursor cursor;
        /** {@code null} for all rows. */
        @Nullable
        private final RowRuns runs;
        private final List<SegmentMatches> matches = new ArrayList<>();
        /** The same in the order in which rows are tested, {@code null} until the conditions are looked up. */
        @Nullable
        private List<SegmentMatches> tests;
        /** The rows that match at most, about. */
        private long matching;
        /** Those that the other way goes through, about. */
        private long collectable;
        /** The rows with the values that the walk goes through at most, and how many of them match, about. */
        private double walked;
        private double matchingWalked;
        /** The same if all rows of the condition that keeps the fewest match the others. */
        private double mostMatching;
        private final SortedKeys keys = SortedKeys.of(prefix, conditions);

        private boolean isInWalk;
        /** In the order of the walk. */
        private int[] batchRows = NO_ROWS;
        private int batchSize;
        private final List<WalkedRows> walkedRows = new ArrayList<>();
        /** All rows before this place are in the batch, {@code null} for all that the segment has. */
        @Nullable
        private byte[] endOfBatch;
        /** Where the batch begins. */
        private long firstBlock;
        private int firstEntry;
        /** The value that the walk went over last, -1 if there is none. */
        private long lastBlock = -1;
        private int lastEntry;
        /** The same before the batch. */
        private long lastBlockBefore;
        private int lastEntryBefore;
        /** The match that is merged next, by its place among the rows of the batch. */
        private int matchOfBatch;
        private int matchRows;
        private byte[] matchValue;
        @Nullable
        private Hit match;
        /** The same in ascending order, first those that match. */
        private int[] testedRows = NO_ROWS;
        private int matchingRows;
        /** A bit for the last bits of each row that matches, as most rows of a batch often don't. */
        private final long[] lastBits = new long[MAX_BATCH / Long.SIZE];
        /** For the values of matches in blocks that the walk has left. */
        @Nullable
        private SegmentCursor cursorOfValues;

        /** The rows that match, until the ranks of all of them were read. */
        @Nullable
        private PostingList candidates;
        private List<SegmentMatches> testsOfCandidates;
        private int[] collectedRows;
        private int collectedCount;
        private boolean isLastRead;
        private int ranksAsked;
        private int startRank = -1;
        private int sameRank = -1;
        private int firstSameRow;
        /** From the worst to the best, the first one goes when there are too many. */
        private LongHeap bestPlaces;
        /** The best rows and their ranks, from the last to the first. */
        private long[] best;
        private int bestCount;
        private SegmentReader.RankColumn column;
        private List<Hit> bestWithoutColumn;
        private List<SortedFields.Rows.Place> bestByFields;
        /** No row that matches has a better value, {@code null} for the documents without the path. */
        @Nullable
        private byte[] bound;
        private int bestRow;
        private byte[] bestValue;
        private byte[] bestKey;
        private SortedFields.Rows sortedRows;

        private SortedFields.Rows fields()
        {
            if (sortedRows == null)
                sortedRows = fields.new Rows(position, input.tableRows, reader, null);
            return sortedRows;
        }

        private long bestToken;

        private Searched(int position, Input input)
        {
            this.position = position;
            this.input = input;
            this.reader = input.segment;
            this.cursor = reader.cursor();
            // the rows of the runs are collected, so there have to be some in all segments
            this.runs = input.runs == null && isFiltered && conditions.isEmpty() ? RowRuns.ofAll(reader.rowCount()) : input.runs;
        }

        /**
         * @return whether any row can match
         */
        private boolean resolve() throws IOException
        {
            // the one that keeps the least is tested first
            matches.addAll(SegmentMatches.of(reader, conditions, cursor, runs, false, work));
            tests = SegmentMatches.inOrderOfTests(matches);
            // The walk stays within the sort bounds and visits missing rows only if no condition needs the path.
            tests.removeIf(match -> match.isRuns() || match.isOnlyAbout(keys));
            matching = matches.isEmpty() ? reader.documents() : Math.min(reader.documents(), (long) Math.ceil(SegmentMatches.countInRuns(matches)));
            collectable = matches.isEmpty() ? matching : Math.max(matching, (long) Math.ceil(matches.get(0).countInRuns()));
            for (SegmentMatches match : matches)
                match.narrow(keys);
            if (keys.isEmpty())
                matching = 0;
            estimate();
            return matching > 0;
        }

        /** A bound needs only the first such key. A walk merges all their lists. */
        private boolean findUnordered(@Nullable List<GroupRows> streams, boolean isStart, int segments) throws IOException
        {
            boolean found = false;
            List<byte[]> unordered = keys.unordered();
            for (int i = 0; i < unordered.size(); i++)
            {
                work.spend(i == 0 ? SearchSteps.LOOKUP : SearchSteps.LOOKUP_IN_ORDER);
                if (!cursor.findNext(unordered.get(i), i == 0))
                {
                    if (!cursor.hasPrefix(prefix))
                        break;
                    continue;
                }
                if (streams == null)
                    return true;
                streams.add(new GroupRows(this, cursor.postingList(), isStart, segments));
                found = true;
            }
            return found;
        }

        private boolean findFirstValue() throws IOException
        {
            boolean isThere = startWalk();
            bound = isThere ? currentValue() : null;
            // most of them aren't needed for a page
            cursor.release();
            return isThere;
        }

        /** Whether any row can be after the start. */
        private boolean findBound() throws IOException
        {
            if (missingFirst && (start == null || startsAtMissing()) && hasMissing())
                return true;
            if ((missingFirst || !startsAtMissing()) && startWalk())
            {
                bound = currentValue();
                return true;
            }
            return !missingFirst && hasMissing();
        }

        private boolean hasMissing() throws IOException
        {
            if (!needsPath)
            {
                work.spend(SearchSteps.LOOKUP);
                byte[] path = SegmentMatches.withKind(prefix, SegmentKeys.PATH);
                if (!cursor.find(path, path.length) || reader.documents() > cursor.count())
                    return true;
            }
            return missing != null && findUnordered(null, false, 1);
        }

        /**
         * As if the conditions had nothing to do with each other. All rows of the walk have the path and are in its ranges, so only the other conditions leave some of them out.
         */
        private void estimate()
        {
            double documents = Math.max(1, reader.documents());
            walked = reader.rowCount();
            matchingWalked = runs == null ? documents / reader.rowCount() : (double) runs.rows / reader.rowCount();
            double least = matchingWalked;
            for (SegmentMatches match : matches)
            {
                if (match.isOnlyAbout(keys))
                    walked = Math.min(walked, match.count());
                else if (!match.isRuns())
                {
                    matchingWalked *= match.matching() / documents;
                    least = Math.min(least, match.count() / documents);
                }
            }
            matchingWalked *= walked;
            mostMatching = least * walked;
        }

        /**
         * @return whether all rows that match are known to have the path. In one segment that can be so for a condition that doesn't need it elsewhere, where arrays match
         */
        private boolean hasPathInMatches()
        {
            return needsPath || keys.isNarrowed() || Iterables.any(matches, match -> match.condition().needsPath(prefix));
        }

        private PostingList inRuns(PostingList list)
        {
            return runs == null ? list : runs.of(list);
        }

        private TestedRows toTest(int[] rows, int size, boolean inRuns) throws IOException
        {
            tested += size;
            work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
            if (!inRuns && runs != null)
                size = runs.filter(rows, size);
            size = input.tableRows.withoutDead(rows, size);
            return new TestedRows(this, tests, rows, size, size);
        }

        private boolean startWalk() throws IOException
        {
            if (!isDescending)
            {
                byte[] from = start != null && start.value != null ? SortedKeys.greater(keys.from, SegmentKeys.key(prefix, start.value)) : keys.from;
                return cursor.seek(from, from.length) && atValue();
            }
            // after the values of the path or of the range
            byte[] startKey = start == null || startsAtMissing() ? null : SegmentKeys.key(prefix, start.value);
            boolean isStart = startKey != null && Arrays.compareUnsigned(startKey, keys.end) < 0;
            byte[] end = isStart ? startKey : keys.end;
            if (!cursor.seek(end, end.length))
            {
                cursor.moveToLast();
                return atValue();
            }
            if (isStart && Arrays.equals(cursor.key(), 0, cursor.length(), end, 0, end.length))
                return atValue();
            return cursor.previous() && atValue();
        }

        /**
         * @return whether the walk isn't over the end of the range that it goes to
         */
        private boolean isInRange()
        {
            if (!cursor.hasPrefix(prefix))
                return false;
            return isDescending ? Arrays.compareUnsigned(cursor.key(), 0, cursor.length(), keys.from, 0, keys.from.length) >= 0
                                : Arrays.compareUnsigned(cursor.key(), 0, cursor.length(), keys.end, 0, keys.end.length) < 0;
        }

        /**
         * @return the value of the current key
         */
        private byte[] currentValue()
        {
            return Arrays.copyOfRange(cursor.key(), prefix.length, cursor.length());
        }

        private boolean nextValue() throws IOException
        {
            return (isDescending ? cursor.previous() : cursor.advance()) && atValue();
        }

        private boolean atValue() throws IOException
        {
            while (isInRange())
            {
                if (missing == null || !Encodings.hasNoOrder(cursor.key()[prefix.length]))
                    return true;
                if (!(isDescending ? cursor.previous() : cursor.advance()))
                    break;
            }
            return false;
        }

        private void expectTests(double rows)
        {
            for (SegmentMatches match : tests)
            {
                match.expectTestsInAnyOrder((long) rows);
                rows *= Math.min(1, (double) match.count() / Math.max(1, reader.documents()));
            }
        }

        /**
         * @param size how many rows are tested next
         */
        private void expectTestsForPage(int size)
        {
            double rows = Math.max(size, (double) tested * (limit - hits.size()) / (hits.size() + 1) / lookedUp);
            for (SegmentMatches match : tests)
            {
                SegmentMatches.expectTests(List.of(match), (long) Math.ceil(rows));
                rows *= Math.min(1, (double) match.count() / Math.max(1, reader.documents()));
            }
        }

        private boolean isAt(@Nullable byte[] value)
        {
            return value != null && Arrays.equals(cursor.key(), prefix.length, cursor.length(), value, 0, value.length);
        }

        private byte[] valueAt(long block, int entry) throws IOException
        {
            if (cursor.block() == block)
                return cursor.keyAt(block, entry, prefix.length);
            if (cursorOfValues == null)
                cursorOfValues = reader.cursor();
            return cursorOfValues.keyAt(block, entry, prefix.length);
        }

        private void reserve(int rows)
        {
            if (batchSize + rows > batchRows.length)
                batchRows = Arrays.copyOf(batchRows, Math.max(batchSize + rows, Math.max(expectedTests / lookedUp, 2 * batchRows.length)));
        }

        /**
         * Adds the rows of the next values to the batch, and goes to the value after them.
         *
         * @param end {@code null} for the end of the segment
         * @param wanted about how many rows
         * @param most rows that one value can have
         * @return the place before the next value if that is before the end
         */
        @Nullable
        private byte[] takeRows(@Nullable byte[] end, int wanted, int most) throws IOException
        {
            firstBlock = cursor.block();
            firstEntry = cursor.entry();
            lastBlockBefore = lastBlock;
            lastEntryBefore = lastEntry;
            endOfBatch = end;
            long block = -1;
            int endOfRows = -1;
            while (isInWalk && isBefore(end))
            {
                int count = cursor.count();
                // the rows of one value aren't in the order of the other fields
                if (batchSize >= wanted || count > 1 && (fields != null || count > most))
                {
                    endOfBatch = before(Arrays.copyOf(cursor.key(), cursor.length()));
                    break;
                }
                int entry = cursor.entry();
                int size = count;
                if (count == 1)
                {
                    if (cursor.block() != block || (isDescending ? entry < endOfRows : entry >= endOfRows))
                    {
                        block = cursor.block();
                        endOfRows = cursor.entryOf(endOfWalk(end));
                    }
                    int values = Math.min(wanted - batchSize, isDescending ? entry - endOfRows + 1 : endOfRows - entry);
                    reserve(values);
                    size = cursor.singleRows(entry, isDescending, values, batchRows, batchSize);
                    if (size == 0)
                        throw reader.damagedKeys("The block at " + block + " has a key with one row that isn't beside it");
                    cursor.goTo(isDescending ? entry - size + 1 : entry + size - 1);
                }
                else
                {
                    reserve(count);
                    cursor.rows(batchRows, batchSize);
                }
                walkedRows.add(new WalkedRows(count > 1, cursor.block(), entry, batchSize, batchSize + size));
                batchSize += size;
                passValue();
            }
            return endOfBatch;
        }

        /**
         * Goes back to take fewer rows, as another segment has found an earlier end.
         */
        private void takeRowsAgain(@Nullable byte[] end, int most) throws IOException
        {
            clearBatch();
            lastBlock = lastBlockBefore;
            lastEntry = lastEntryBefore;
            cursor.goTo(firstBlock, firstEntry);
            isInWalk = true;
            takeRows(end, Integer.MAX_VALUE, most);
        }

        private boolean isBefore(@Nullable byte[] end)
        {
            return end == null || Arrays.compareUnsigned(cursor.key(), 0, cursor.length(), end, 0, end.length) < 0 != isDescending;
        }

        /**
         * @return the same place, or the end of the range or of the values of this type if that comes before it. Keys of the missing group can be between two types
         */
        private byte[] endOfWalk(@Nullable byte[] end)
        {
            byte[] last = isDescending ? keys.from : keys.end;
            if (end != null)
                last = isDescending ? SortedKeys.greater(last, end) : SortedKeys.lesser(last, end);
            if (missing == null)
                return last;
            byte[] ofType = Arrays.copyOf(prefix, prefix.length + 1);
            ofType[prefix.length] = (byte) (cursor.key()[prefix.length] + (isDescending ? 0 : 1));
            return isDescending ? SortedKeys.greater(last, ofType) : SortedKeys.lesser(last, ofType);
        }

        private void passValue() throws IOException
        {
            lastBlock = cursor.block();
            lastEntry = cursor.entry();
            isInWalk = nextValue();
        }

        @Nullable
        private byte[] lastWalked() throws IOException
        {
            return lastBlock < 0 ? null : valueAt(lastBlock, lastEntry);
        }

        private void clearBatch()
        {
            batchSize = 0;
            walkedRows.clear();
        }

        private TestedRows batch() throws IOException
        {
            if (testedRows.length < batchSize)
                testedRows = new int[batchRows.length];
            System.arraycopy(batchRows, 0, testedRows, 0, batchSize);
            // a row has one value, so it is in the batch once
            sorter.sort(Integer.SIZE - Integer.numberOfLeadingZeros(reader.rowCount()), testedRows, batchSize);
            expectTestsForPage(batchSize);
            return toTest(testedRows, batchSize, false);
        }

        private void takeTested(int matching)
        {
            matchOfBatch = -1;
            matchRows = 0;
            matchingRows = matching;
            Arrays.fill(lastBits, 0);
            for (int i = 0; i < matching; i++)
                lastBits[testedRows[i] % MAX_BATCH / Long.SIZE] |= 1L << testedRows[i];
        }

        private boolean isKept(int row)
        {
            return (lastBits[row % MAX_BATCH / Long.SIZE] & 1L << row) != 0 && Arrays.binarySearch(testedRows, 0, matchingRows, row) >= 0;
        }

        /**
         * @return whether there is one more, else the batch is over
         */
        private boolean nextMatch() throws IOException
        {
            int before = matchOfBatch;
            do
                matchOfBatch++;
            while (matchOfBatch < batchSize && !isKept(batchRows[matchOfBatch]));
            match = null;
            if (matchOfBatch == batchSize)
            {
                clearBatch();
                return false;
            }
            while (walkedRows.get(matchRows).end <= matchOfBatch)
                matchRows++;
            WalkedRows rows = walkedRows.get(matchRows);
            if (rows.isOneValue && before >= rows.start)
                return true;
            int distance = rows.isOneValue ? 0 : matchOfBatch - rows.start;
            matchValue = valueAt(rows.block, isDescending ? rows.entry - distance : rows.entry + distance);
            return true;
        }

        private Hit match() throws IOException
        {
            if (match == null)
                match = fields == null ? new Hit(position, batchRows[matchOfBatch], matchValue) : fields().hit(batchRows[matchOfBatch], matchValue);
            return match;
        }

        /**
         * @return {@code null} if the filter can't hold what gives them, as the rows of all segments are read together. Then each row is tested
         */
        @Nullable
        private PostingList rowsIfTheyFit(SegmentMatches match) throws IOException
        {
            try
            {
                return match.rows(false);
            }
            catch (FilterTooLargeException e)
            {
                return null;
            }
        }

        /**
         * @return the documents without the path, or those of them that the first condition keeps if fewer documents match it
         */
        private PostingList missingRows() throws IOException
        {
            byte[] path = SegmentMatches.withKind(prefix, SegmentKeys.PATH);
            boolean hasPath = cursor.find(path, path.length);
            int missing = reader.documents() - (hasPath ? cursor.count() : 0);
            if (missing == 0)
                return PostingList.EMPTY;
            KeyRows withPath = hasPath ? new KeyRows(cursor, reader.rowCount()) : null;
            try
            {
                for (int i = 0; i < matches.size() && hasPath; i++)
                {
                    if (matches.get(i).areWithin(withPath, cursor))
                        return PostingList.EMPTY;
                }
                int[] few = hasPath ? fewMissingRows(path, missing) : null;
                if (few != null)
                    return new IntArrayPostingList(few);
                PostingList matching = !matches.isEmpty() && matches.get(0).count() < missing ? rowsIfTheyFit(matches.get(0)) : null;
                if (!hasPath)
                    return matching == null ? reader.documentRows() : matching;
                if (matching != null)
                    return Difference.of(matching, withPath::postings);
                byte[] listed = SegmentMatches.withKind(prefix, SegmentKeys.MISSING);
                return cursor.find(listed, listed.length) ? cursor.postingList() : Difference.of(reader.documentRows(), withPath::postings);
            }
            finally
            {
                FileUtils.closeQuietly(withPath);
            }
        }

        /**
         * @return those of the documents without the path that have a frequent value of the filter, if they are few and known
         */
        @Nullable
        private int[] fewMissingRows(byte[] path, int missing)
        {
            long rowsToRead = matches.isEmpty() ? 0 : Math.min(missing, (long) matches.get(0).countInRuns());
            if (rowsToRead <= Math.min(RowsWithoutPath.MAX_ROWS, maxRowsWithUnknownPath))
                return null;
            SegmentMatches firstUnknown = null;
            for (SegmentMatches match : matches)
            {
                byte[] value = match.key();
                if (value == null)
                    continue;
                int[] rows = RowsWithoutPath.get(reader, value, path);
                if (rows != null && rows.length <= RowsWithoutPath.MAX_ROWS)
                    return rows;
                if (rows == null && firstUnknown == null)
                    firstUnknown = match;
            }
            if (firstUnknown != null && RowsWithoutPath.canBeKept())
            {
                unknown.add(new UnknownRows(position, firstUnknown.count(), reader, firstUnknown.key(), path));
                rowsWithUnknown += rowsToRead;
            }
            return null;
        }

        /**
         * @return whether there are rows to collect, or the best ones were found already
         */
        private boolean startCollecting() throws IOException
        {
            if (fields != null)
            {
                collectedRows = new int[ROWS_COLLECTED_AT_ONCE];
                testsOfCandidates = SegmentMatches.inOrderOfTests(matches.subList(1, matches.size()));
                return true;
            }
            column = reader.column(prefix, cursor);
            if (column == null)
            {
                collectWithoutColumn();
                return false;
            }
            // the ranks after the start; the rows with the rank of the start need a look at their tokens
            if (start != null)
            {
                startRank = startRank();
                sameRank = startRank >> 1;
                boolean isThere = (startRank & 1) == 0;
                startRank = isThere || isDescending ? sameRank : sameRank - 1;
                if (!isThere)
                    sameRank = -1;
                else
                    firstSameRow = start.firstRow(input.tableRows);
            }
            bestPlaces = new LongHeap(Math.min(limit, ROWS_COLLECTED_AT_ONCE));
            collectedRows = new int[ROWS_COLLECTED_AT_ONCE];
            testsOfCandidates = SegmentMatches.inOrderOfTests(matches.subList(1, matches.size()));
            return true;
        }

        private PostingList candidatesInRuns() throws IOException
        {
            PostingList list = SegmentMatches.candidates(matches, true);
            return matches.get(0).isRuns() ? list : inRuns(list);
        }

        private TestedRows nextCandidates() throws IOException
        {
            if (candidates == null)
                candidates = candidatesInRuns();
            // the ranks of all of them are asked for at once
            int max = reader.isAsking() ? MAX_ROWS_ASKED : ROWS_COLLECTED_AT_ONCE;
            int size = 0;
            int row;
            while (size < max && (row = candidates.nextPosting()) != PostingList.END_OF_STREAM)
            {
                if (size == collectedRows.length)
                    collectedRows = Arrays.copyOf(collectedRows, Math.min(max, 2 * size));
                collectedRows[size++] = row;
            }
            isLastRead = size < max;
            work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
            return new TestedRows(this, testsOfCandidates, collectedRows, input.tableRows.withoutDead(collectedRows, size), matches.get(0).count());
        }

        private void confirm(TestedRows rows) throws IOException
        {
            collectedCount = rows.size == 0 || matches.size() == 1 ? rows.size : matches.get(0).confirm(collectedRows, rows.size);
            collected += collectedCount;
        }

        private void askForRanks() throws IOException
        {
            ranksAsked = fields == null ? column.readOrAskForRanks(collectedRows, collectedCount)
                                        : fields().askForRanks(collectedRows, collectedCount);
        }

        /**
         * Keeps the best of the rows that were collected last.
         *
         * @return whether they were the last ones
         */
        private boolean takeCollected() throws IOException
        {
            if (fields != null)
            {
                fields().collect(collectedRows, collectedCount, ranksAsked, keys, start, limit - hits.size());
                return isLastRead;
            }
            int[] ranks = column.ranks(collectedRows, collectedCount, ranksAsked);
            for (int i = 0; i < collectedCount; i++)
            {
                int rank = ranks[i];
                if (start != null && (isDescending ? rank >= startRank : rank <= startRank) && (rank != sameRank || collectedRows[i] < firstSameRow))
                    continue;
                long place = (long) (isDescending ? Integer.MAX_VALUE - rank : rank) << 32 | collectedRows[i];
                if (bestPlaces.size() < limit)
                    bestPlaces.push(~place);
                else if (~place > bestPlaces.top())
                    bestPlaces.updateTop(~place);
            }
            return isLastRead;
        }

        private void takeBest() throws IOException
        {
            if (fields != null)
            {
                bestByFields = fields().takePlaces();
                bestCount = bestByFields.size();
                return;
            }
            if (bestPlaces == null)
                return;
            bestCount = bestPlaces.size();
            best = new long[bestCount];
            for (int i = 0; i < bestCount; i++)
                best[i] = ~bestPlaces.pop();
        }

        /**
         * @return twice the rank of the start, or of the next greater value and one
         */
        private int startRank() throws IOException
        {
            if (start.value == null)
                return 0;
            byte[] key = SegmentKeys.key(prefix, start.value);
            if (!cursor.seek(key, key.length) || !cursor.hasPrefix(prefix))
                return (column.values + 1) * 2 + 1;
            boolean isThere = Arrays.equals(cursor.key(), 0, cursor.length(), key, 0, key.length);
            return cursor.rank() * 2 + (isThere ? 0 : 1);
        }

        private void collectWithoutColumn() throws IOException
        {
            int[] rows = new int[1024];
            int count = 0;
            try (PostingList list = candidatesInRuns())
            {
                int row;
                while ((row = list.nextPosting()) != PostingList.END_OF_STREAM)
                {
                    if (count == rows.length)
                        rows = Arrays.copyOf(rows, count * 2);
                    rows[count++] = row;
                }
            }
            work.spend((int) Math.min(Integer.MAX_VALUE, (long) count * SearchSteps.ENTRY_OF_SEVERAL));
            count = input.tableRows.withoutDead(rows, count);
            count = SegmentMatches.filterCandidates(matches, rows, count);
            collected += count;
            int[] matching = Arrays.copyOf(rows, count);

            bestWithoutColumn = new ArrayList<>();
            if (!isDescending)
                addMissing(matching);
            if (!(isDescending && startsAtMissing()) && startWalk())
            {
                boolean hasNext = true;
                while (hasNext && bestWithoutColumn.size() < limit)
                {
                    byte[] value = currentValue();
                    work.spend(SearchSteps.KEY_WALKED + cursor.count() * SearchSteps.ENTRY);
                    int first = start != null && Arrays.equals(value, start.value) ? start.firstRow(input.tableRows) : 0;
                    try (PostingList list = cursor.postingList())
                    {
                        int row;
                        while ((row = list.nextPosting()) != PostingList.END_OF_STREAM)
                        {
                            if (row >= first && Arrays.binarySearch(matching, row) >= 0)
                                bestWithoutColumn.add(new Hit(position, row, value));
                        }
                    }
                    hasNext = nextValue();
                }
            }
            if (isDescending && bestWithoutColumn.size() < limit)
                addMissing(matching);
            bestCount = bestWithoutColumn.size();
        }

        private void addMissing(int[] matching) throws IOException
        {
            if (start != null && start.value != null && !isDescending)
                return;
            int first = startsAtMissing() ? start.firstRow(input.tableRows) : 0;
            byte[] path = SegmentMatches.withKind(prefix, SegmentKeys.PATH);
            PostingList with = cursor.find(path, path.length) ? cursor.postingList() : PostingList.EMPTY;
            try (PostingList rows = new Difference(new IntArrayPostingList(matching), with))
            {
                int row;
                while (bestWithoutColumn.size() < limit && (row = rows.nextPosting()) != PostingList.END_OF_STREAM)
                {
                    if (row >= first)
                        bestWithoutColumn.add(new Hit(position, row, null));
                }
            }
        }

        private int rankOfBest(int number)
        {
            int rank = (int) (best[number] >>> 32);
            return isDescending ? Integer.MAX_VALUE - rank : rank;
        }

        private void askForPlaces(int count)
        {
            collectedCount = best == null || !column.isSlow() ? 0 : Math.min(count, bestCount);
            if (collectedCount == 0)
                return;
            if (collectedRows.length < collectedCount)
                collectedRows = new int[collectedCount];
            int last = 0;
            for (int i = 0; i < collectedCount; i++)
            {
                int index = bestCount - 1 - i;
                collectedRows[i] = (int) best[index];
                int rank = rankOfBest(index);
                if (rank != 0 && rank != last)
                    column.askForPlace(rank);
                last = rank;
            }
        }

        private void askForValues() throws IOException
        {
            int last = 0;
            for (int i = 0; i < collectedCount; i++)
            {
                int rank = rankOfBest(bestCount - 1 - i);
                if (rank != 0 && rank != last)
                    column.askForValue(rank);
                last = rank;
            }
        }

        private boolean nextBest() throws IOException
        {
            if (bestCount == 0)
                return false;
            bestCount--;
            if (bestWithoutColumn != null || bestByFields != null)
            {
                // the page needs few of the rows that are the best of one segment
                Hit hit = bestByFields != null ? bestByFields.get(bestCount).hit() : bestWithoutColumn.get(bestWithoutColumn.size() - 1 - bestCount);
                bestRow = hit.row;
                bestValue = hit.value;
                bestKey = hit.sortKey;
            }
            else
            {
                bestRow = (int) best[bestCount];
                int rank = rankOfBest(bestCount);
                if (rank == 0)
                    bestValue = null;
                else if (bestCount + 1 == best.length || rankOfBest(bestCount + 1) != rank)
                {
                    column.seek(cursor, rank);
                    bestValue = currentValue();
                }
            }
            bestToken = input.tableRows.token(bestRow);
            return true;
        }

        /**
         * @return in tests of the walk, which read a page each if nothing is in memory: one for each page of the lists and ranks, and the steps
         */
        private double costOfCollecting() throws IOException
        {
            double rowsLeft = matches.isEmpty() ? collectable : Math.min(collectable, matches.get(0).matchingInRuns());
            double steps = (matches.isEmpty() ? collectable : matches.get(0).rowsGoneThrough()) * SearchSteps.ENTRY;
            double pages = 0;
            for (int i = 0; i < matches.size(); i++)
            {
                SegmentMatches match = matches.get(i);
                pages += Math.min(collectable, pages((long) match.costOfRowsInRuns()));
                if (i == 0)
                    continue;
                steps += (double) match.rowsCollectedForTests(collectable) * SearchSteps.ENTRY + rowsLeft * SearchSteps.ENTRY_OF_SEVERAL;
                rowsLeft *= Math.min(1, match.matching() / Math.max(1, reader.documents()));
            }
            pages += Math.min(rowsLeft, pages(reader.rowCount()));
            return pages + (steps + rowsLeft * SearchSteps.RANK_READ) / SearchSteps.ROW_TESTED;
        }

        private double pages(long rows)
        {
            return Math.ceil((double) rows * PackedNumbers.bits(reader.rowCount()) / (PageAware.PAGE_SIZE * Byte.SIZE));
        }

        private void closeConditions()
        {
            FileUtils.closeQuietly(candidates);
            FileUtils.closeQuietly(matches);
            candidates = null;
            testsOfCandidates = null;
            matches.clear();
            if (tests != null)
                tests.clear();
            reader.release(work);
        }

        @Override
        public void close()
        {
            closeConditions();
            FileUtils.closeQuietly(cursor, cursorOfValues, column, sortedRows);
        }
    }

    /**
     * The rows of one list that are not in another.
     */
    static final class Difference implements PostingList, RowsOnDisk
    {
        private final PostingList list;
        private final PostingList without;
        private final int size;
        private int next = -1;

        interface Postings
        {
            PostingList open() throws IOException;
        }

        Difference(PostingList list, PostingList without)
        {
            this(list, without, Ints.max(0, list.size() - without.size()));
        }

        private Difference(PostingList list, PostingList without, int size)
        {
            this.list = list;
            this.without = without;
            this.size = size;
        }

        /**
         * Closes the first list if the other one can't be opened.
         */
        static Difference of(PostingList list, Postings without) throws IOException
        {
            return of(list, without, -1);
        }

        /**
         * @param size about how many rows are left, or -1 if both lists know how many they have
         */
        static Difference of(PostingList list, Postings without, int size) throws IOException
        {
            try
            {
                PostingList others = without.open();
                return size < 0 ? new Difference(list, others) : new Difference(list, others, size);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(list);
                throw t;
            }
        }

        @Override
        public void askForRows(int[] runs, int count) throws IOException
        {
            if (without instanceof RowsOnDisk)
                ((RowsOnDisk) without).askForRows(runs, count);
        }

        @Override
        public int nextPosting() throws IOException
        {
            return firstFrom(list.nextPosting());
        }

        private int firstFrom(int row) throws IOException
        {
            while (row != END_OF_STREAM)
            {
                if (next < row)
                    next = without.advance(row);
                if (next != row)
                    return row;
                row = list.nextPosting();
            }
            return row;
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return firstFrom(list.advance(targetRowID));
        }

        @Override
        public void close() throws IOException
        {
            FileUtils.close(list, without);
        }
    }
}
