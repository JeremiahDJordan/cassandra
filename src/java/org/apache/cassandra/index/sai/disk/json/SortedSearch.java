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
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.util.LSBRadixSorter;
import org.apache.lucene.util.LongHeap;

/**
 * A page of the rows of several segments that match a filter, in the order of a path, any path, and then of their tokens. Documents without
 * the path come before all others, or after them in descending order.
 * <p>
 * There are two ways. The walk goes through the values in their order, over all segments at once, and tests their rows. The other way
 * collects the rows that match in each segment and takes the best by their ranks. How many rows match is estimated from the start, so the walk gets a multiple of the
 * tests that it should need, or a part of what the other way would cost. If it isn't done by then, the other way goes on from its place.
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
            segment.rowsWithoutPath().find(value, path);
        }
    }

    enum Way { CHOOSE, WALK, COLUMN }

    private static final int MAX_BATCH = 4096;
    private static final int ROWS_COLLECTED_AT_ONCE = 1024;
    private static final int MAX_ROWS_ASKED = 16_384;
    /** The best rows can be spread unevenly over the segments. */
    private static final int EXTRA_BEST = 8;
    private static final int[] NO_ROWS = new int[0];
    private static final int DENSE_SHARE = 64;
    private static final int DENSE_READS_PER_TEST = 16;
    /** So many rows are collected in memory in the time of one test of the walk, which has to find the row of the next value first. */
    private static final int COLLECTED_PER_TEST = 4;
    /** Of the number of values between two that the walk looks at. */
    private static final int STEP_GROWTH = 4;
    private static final int MAX_TIMES_EXPECTED = 8;
    private static final int MIN_TIMES_EXPECTED = 2;
    /** A walk that is off course has found at most one of so many hits that it should have. */
    private static final int OFF_COURSE = 4;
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
    /** Whether a segment is searched for the conditions only when it is needed. On slow storage all are asked at once, as a round more takes longer than the look-ups. */
    private final boolean areLookupsLate;
    /** Of the segments whose conditions have been looked up. */
    private double walked;
    private double matchingWalked;
    private double mostMatching;

    private final List<Searched> searched = new ArrayList<>();
    private final List<Hit> hits = new ArrayList<>();
    private final List<UnknownRows> unknown = new ArrayList<>();
    /** Among so many rows are those that aren't known. */
    private long rowsWithUnknown;
    /** The tests that the walk needs at least, about, as if all rows of the condition that keeps the fewest matched the others. */
    private int expectedTests = 1;
    /** The same for one segment, as if the conditions had nothing to do with each other. */
    private long testsOfSegment;
    /** The most rows that are tested at once. */
    private int maxTestsAtOnce = MAX_BATCH;
    /** What it costs to collect in the segments that are needed for the first row, in tests of the walk. */
    private double costOfCollecting;
    private int tested;
    private boolean gaveUp;
    /** After so many tests the walk is given up, unless {@link #isGivenUp} finds that collecting costs more. */
    private long budgetOfWalk = Long.MAX_VALUE;
    /** The tests that the walk needs, about, as if the conditions and the order had nothing to do with each other. */
    private double testsOfAll;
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
        this.areLookupsLate = way != Way.WALK && KeyLookups.count(conditions) > KeyLookups.MAX_CHEAP_LOOKUPS && !inputs.isEmpty() && !inputs.get(0).segment.isAsking();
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
                Searched segment = new Searched(i, inputs.get(i));
                searched.add(segment);
                if (!areLookupsLate && !resolve(segment))
                {
                    searched.remove(searched.size() - 1);
                    segment.close();
                }
            }
            if (searched.isEmpty())
                return hits;
            askForStart();

            boolean isWalk = way == Way.WALK || !isFiltered;
            boolean isLimited = way == Way.CHOOSE && isFiltered && testsOfWalk >= 0;
            if (!isWalk && !isLimited && collect(way == Way.CHOOSE))
                return hits;
            if (areLookupsLate)
                resolve(searched);
            if (searched.isEmpty())
                return hits;
            double expected = limit * walked / matchingWalked;
            testsOfAll = expected;
            maxTestsAtOnce = (int) Math.min(MAX_BATCH, 1.25 * expected);
            testsOfSegment = (long) expected / searched.size();
            expectedTests = (int) Math.min(MAX_BATCH, 1.25 * limit * walked / mostMatching);
            if (isWalk)
                gaveUp = !walk(expectedTests);
            else
            {
                openCollectedAgain();
                // when the walk needs many more tests than expected, the filter and the order are linked, as in a queue
                double budget = Math.max(MIN_TIMES_EXPECTED * expected, Math.min(MAX_TIMES_EXPECTED * expected, costOfCollecting));
                // when it is expected to cost more than collecting, it only gets the tests that show whether they are linked the other way, as the views and the score of a post
                if (expected >= costOfCollecting)
                    budget = 0;
                long tests = isLimited ? testsOfWalk : (long) Math.max(budget, costOfCollecting / MAX_TIMES_EXPECTED);
                // the first tests show whether the page is full sooner, before the ranks of all rows are read
                int batch = expectedTests > ROWS_COLLECTED_AT_ONCE && testsRanges() ? expectedTests / MAX_TIMES_EXPECTED : expectedTests;
                budgetOfWalk = tests;
                if (!walk(batch))
                    collect(false);
            }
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
        if (!areLookupsLate)
        {
            for (SegmentCondition condition : conditions)
                condition.addLookups(keys);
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
            if (together != searched)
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
        for (Searched segment : searched)
            segment.input.tableRows.askForPlace(start.token, start.key, start.clustering);
        boolean isComplete;
        do
        {
            startAsked();
            isComplete = true;
            for (Searched segment : searched)
                isComplete &= !segment.input.tableRows.askForRestOfPlaces(work);
        }
        while (!isComplete);
        for (Searched segment : searched)
        {
            work.spend(0);
            segment.input.tableRows.askForFirstRow(start.token, start.key, start.clustering);
        }
        startAsked();
    }

    private boolean isAsking()
    {
        return !searched.isEmpty() && searched.get(0).reader.isAsking();
    }

    private void startAsked()
    {
        searched.get(0).reader.startAsked();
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
        for (Searched segment : collected)
            segment.askForValues();
        startAsked();
    }

    private boolean testsRanges()
    {
        for (Searched segment : searched)
        {
            for (SegmentMatches match : segment.tests)
            {
                if (match.condition().hasRange())
                    return true;
            }
        }
        return false;
    }

    /**
     * @return whether the page was done within the budget of tests
     */
    private boolean walk(int batch) throws IOException
    {
        if (missingFirst && (start == null || startsAtMissing()) && !walkMissing())
            return false;
        if (hits.size() < limit && (missingFirst || !startsAtMissing()) && !walkValues(batch))
            return false;
        if (hits.size() >= limit || missingFirst || walkMissing())
            return true;
        if (!startsAtMissing())
            start = Start.at(null);
        return false;
    }

    /**
     * The price of collecting was that of the segments with the first row. If others have rows between those, the page needs them as well. With a range nearly each test reads a
     * page, and the walk doesn't get more of them.
     */
    private boolean isGivenUp()
    {
        if (tested < budgetOfWalk || way == Way.WALK || testsOfWalk >= 0 || testsRanges())
            return tested >= budgetOfWalk;
        double cost = 0;
        for (Searched segment : searched)
        {
            if (segment.isWalked)
                cost += segment.costOfCollecting();
        }
        budgetOfWalk = Math.max(budgetOfWalk, (long) (testsOfAll < cost ? Math.min(MAX_TIMES_EXPECTED * testsOfAll, cost) : cost / MAX_TIMES_EXPECTED));
        return tested >= budgetOfWalk;
    }

    /**
     * The rows of a list can come late in the order. The walk ends then when it has found far fewer than expected, and to collect costs less than what the walk may still do.
     */
    private boolean isOffCourse()
    {
        // else there is no other way to the rows
        if (way != Way.CHOOSE || !isFiltered || testsOfWalk >= 0 || limit * (double) tested / testsOfAll < OFF_COURSE * Math.max(1, hits.size()))
            return false;
        double left = Math.min(budgetOfWalk - tested, (limit - hits.size()) * (double) tested / Math.max(1, hits.size()));
        for (Searched segment : searched)
        {
            for (SegmentMatches match : segment.matches)
            {
                // the others are collected in another way, or from more than their own rows
                if (!match.isRuns() && !match.condition().hasOnlyKeys())
                    return false;
            }
            left -= segment.costByPages();
        }
        return left > 0;
    }

    private boolean walkMissing() throws IOException
    {
        return needsPath && missing == null || walkGroup(searched, null, startsAtMissing());
    }

    private boolean walkValues(int batch) throws IOException
    {
        PriorityQueue<Searched> queue = new PriorityQueue<>(searched.size(), this::compareCurrentValues);
        for (Searched segment : searched)
        {
            if (!segment.startWalk())
                continue;
            segment.expectTests(Math.min(testsOfSegment, budgetOfWalk));
            queue.add(segment);
        }

        List<Searched> group = new ArrayList<>();
        List<WalkedRows> walked = new ArrayList<>();
        int size = 0;
        WalkedRows last = null;
        while (!queue.isEmpty() && hits.size() < limit)
        {
            if (isGivenUp())
            {
                goOnAfter(last);
                return false;
            }

            group.clear();
            group.add(queue.poll());
            long groupSize = group.get(0).cursor.count();
            while (!queue.isEmpty() && compareCurrentValues(queue.peek(), group.get(0)) == 0)
            {
                group.add(queue.poll());
                groupSize += group.get(group.size() - 1).cursor.count();
            }

            // of many rows with one value the page may need only the first ones
            boolean isStart = start != null && group.get(0).isAt(start.value);
            batch = (int) Math.min(batch, budgetOfWalk - tested);
            if (isStart || fields != null && groupSize > 1 || groupSize > Math.min(Math.min(MAX_BATCH, MAX_TIMES_EXPECTED * (long) batch), budgetOfWalk - tested - size))
            {
                if (!walked.isEmpty())
                    last = finishBatch(walked);
                if (hits.size() >= limit)
                    return true;
                size = 0;
                if (!walkGroup(group, group.get(0).currentValue(), isStart))
                {
                    goOnAfter(last);
                    return false;
                }
                last = new WalkedRows(group.get(0), true, false);
                for (Searched segment : group)
                    segment.isInWalk = segment.nextValue();
            }
            else
            {
                if (groupSize == 1)
                {
                    WalkedRows rows = group.get(0).takeRows(queue.peek(), batch - size);
                    walked.add(rows);
                    size += rows.end - rows.start;
                }
                else
                {
                    for (int i = 0; i < group.size(); i++)
                        walked.add(group.get(i).takeRowsOfValue(i > 0));
                    size += groupSize;
                }
                if (size >= batch)
                {
                    last = finishBatch(walked);
                    size = 0;
                    if (hits.size() < limit && isOffCourse())
                    {
                        goOnAfter(last);
                        return false;
                    }
                    batch = 2 * hits.size() < limit && batch < maxTestsAtOnce ? Math.min(maxTestsAtOnce, 2 * batch) : Math.max(Math.min(limit, batch), batch / 2);
                }
            }
            for (Searched segment : group)
            {
                if (segment.isInWalk)
                    queue.add(segment);
            }
        }
        if (!walked.isEmpty())
            finishBatch(walked);
        return true;
    }

    private int compareCurrentValues(Searched left, Searched right)
    {
        SegmentCursor a = left.cursor;
        SegmentCursor b = right.cursor;
        int order = Arrays.compareUnsigned(a.key(), prefix.length, a.length(), b.key(), prefix.length, b.length());
        return isDescending ? -order : order;
    }

    /**
     * @param last the rows that were tested last, {@code null} if there are none. In ascending order the documents without the path were walked before
     */
    private void goOnAfter(@Nullable WalkedRows last) throws IOException
    {
        if (last != null || missingFirst && (start == null || startsAtMissing()))
            start = Start.after(last == null ? null : last.lastValue(), Long.MAX_VALUE, null, null);
    }

    /**
     * Tests the rows of the batch and adds those that match, in order.
     *
     * @param walked not empty, but it is afterwards
     * @return the last of them
     */
    private WalkedRows finishBatch(List<WalkedRows> walked) throws IOException
    {
        List<TestedRows> batches = new ArrayList<>(searched.size());
        for (Searched segment : searched)
        {
            if (segment.batchSize > 0)
                batches.add(segment.batch());
        }
        test(batches);
        for (TestedRows batch : batches)
            batch.segment.takeTested(batch.size);
        for (int from = 0; from < walked.size() && hits.size() < limit; )
        {
            int to = from + 1;
            while (to < walked.size() && walked.get(to).isOfSameValue)
                to++;
            if (to > from + 1)
                addInOrderOfTokens(walked.subList(from, to));
            else
            {
                WalkedRows rows = walked.get(from);
                while (hits.size() < limit && rows.findMatch())
                    rows.addMatch();
            }
            from = to;
        }
        WalkedRows last = walked.get(walked.size() - 1);
        walked.clear();
        return last;
    }

    /**
     * Adds the matches of one value, which are in the order of tokens and keys within each segment.
     */
    private void addInOrderOfTokens(List<WalkedRows> ofSegments) throws IOException
    {
        PriorityQueue<WalkedRows> queue = new PriorityQueue<>(ofSegments.size());
        for (WalkedRows rows : ofSegments)
        {
            if (rows.findMatchAndToken())
                queue.add(rows);
        }
        while (!queue.isEmpty() && hits.size() < limit)
        {
            WalkedRows first = queue.poll();
            first.addMatch();
            if (first.findMatchAndToken())
                queue.add(first);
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
                    segment.findUnordered(streams, isStart && byToken);
                PostingList rows = value != null ? segment.cursor.postingList() : needsPath ? PostingList.EMPTY : segment.missingRows();
                if (value == null)
                    segment.cursor.release();
                if (rows != PostingList.EMPTY)
                    streams.add(new GroupRows(segment, rows, isStart && byToken));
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
                if (stream.needsTests() && isGivenUp())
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
                if (isGivenUp())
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
        search.budgetOfWalk = budget;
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
        int c = Arrays.compareUnsigned(a.sortKey, b.sortKey);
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
        askForKeys(together);
    }

    /**
     * Asks for the tokens of the matches of each, by which they are merged.
     */
    private void askForKeys(List<GroupRows> streams) throws IOException
    {
        int wanted = limit - hits.size();
        for (GroupRows stream : streams)
            stream.segment.input.tableRows.askForPlaces(stream.matches, Math.min(wanted, stream.found));
        startAsked();
        for (GroupRows stream : streams)
            stream.segment.input.tableRows.askForKeys(stream.matches, Math.min(wanted, stream.found));
        startAsked();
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
            SegmentMatches.expectTests(segment.tests, 0);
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
     *
     * @param canWalk whether to change to the walk if it doesn't cost much more than collecting for the first row
     * @return whether the page was done
     */
    private boolean collect(boolean canWalk) throws IOException
    {
        List<Searched> waiting = inOrderOfBounds();
        Comparator<Searched> order = (a, b) -> {
            int result = fields == null ? compareValues(a.bestValue, b.bestValue) : Arrays.compareUnsigned(a.bestKey, b.bestKey);
            if (result != 0)
                return result;
            result = Long.compare(a.bestToken, b.bestToken);
            return result != 0 ? result : compareKeys(a.input, a.bestRow, b.input, b.bestRow);
        };
        PriorityQueue<Searched> queue = new PriorityQueue<>(searched.size(), order);
        int next = 0;
        long wanted = limit - hits.size();
        while (hits.size() < limit)
        {
            // a row with the same value can come first by its token
            if (next < waiting.size() && (queue.isEmpty() || compareValues(waiting.get(next).bound, queue.peek().bestValue) <= 0))
            {
                List<Searched> together = waiting.subList(next, endOfNext(waiting, next, wanted, queue.peek()));
                if (waiting.get(next).tests == null)
                {
                    resolve(together);
                    if (together.isEmpty())
                        continue;
                }
                if (canWalk && hits.isEmpty())
                {
                    costOfCollecting = costOfNeeded(waiting, next, queue.peek());
                    // the walk looks up the conditions in all segments, and to look for words in rows that come in no order takes long
                    if (limit * walked / matchingWalked < (areLookupsLate || hasWords() ? 1 : MAX_TIMES_EXPECTED) * costOfCollecting)
                        return false;
                }
                next += together.size();
                wanted *= 2;
                // the words of a filter count as memory of the query as long as they are open
                if (hasWords())
                {
                    for (Searched segment : together)
                        collect(List.of(segment));
                }
                else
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
        return true;
    }

    /**
     * @param first the best one of those that were collected, {@code null} if there is none
     * @return what it costs to collect in the segments that can have a better one, or in all that begin with the same value as the next one
     */
    private double costOfNeeded(List<Searched> waiting, int next, @Nullable Searched first)
    {
        double cost = 0;
        double rows = 0;
        double rowsNotSearched = 0;
        byte[] value = first == null ? waiting.get(next).bound : first.bestValue;
        for (int i = next; i < waiting.size() && (i == next || compareValues(waiting.get(i).bound, value) <= 0); i++)
        {
            Searched segment = waiting.get(i);
            if (segment.tests == null)
                rowsNotSearched += segment.reader.rowCount();
            else
            {
                cost += segment.costOfCollecting();
                rows += segment.reader.rowCount();
            }
        }
        // as if the others were like the ones that are known, at least the next one
        return cost * (1 + rowsNotSearched / rows);
    }

    /**
     * For the walk, which tests the rows of all segments.
     */
    private void openCollectedAgain() throws IOException
    {
        for (int i = 0; i < searched.size(); i++)
        {
            Searched segment = searched.get(i);
            if (!segment.isCollected)
                continue;
            Searched again = new Searched(segment.position, segment.input);
            searched.set(i, again);
            segment.close();
            again.resolve();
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
        if (searched.size() == 1 && !areLookupsLate)
            return searched;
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
        if (!isAsking())
            return end;
        boolean isTogether = !hasWords();
        // one that wasn't searched for the conditions probably has as many as those before it
        double average = first == 0 ? wanted : matchingWalked / first;
        double expected = waiting.get(first).tests == null ? average : waiting.get(first).matchingWalked;
        while (end < waiting.size() && (isTogether && expected < wanted || best != null && compareValues(waiting.get(end).bound, best.bestValue) <= 0))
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
     * Rows of the batch from one segment, either of one value, or of values next to each other in a block of keys that have one row each.
     */
    private final class WalkedRows implements Comparable<WalkedRows>
    {
        private final Searched segment;
        private final boolean isOneValue;
        /** Whether it's the value of the ones before it, which are from another segment. */
        private final boolean isOfSameValue;
        /** Of the first value. */
        private final long block;
        private final int entry;
        private final int start;
        private int next;
        private int end;
        private long token;
        @Nullable
        private byte[] value;

        private WalkedRows(Searched segment, boolean isOneValue, boolean isOfSameValue)
        {
            this.segment = segment;
            this.isOneValue = isOneValue;
            this.isOfSameValue = isOfSameValue;
            this.block = segment.cursor.block();
            this.entry = segment.cursor.entry();
            this.start = segment.batchSize;
            this.next = start;
            this.end = start;
        }

        @Override
        public int compareTo(WalkedRows other)
        {
            int order = Long.compare(token, other.token);
            return order != 0 ? order : compareKeys(segment.input, segment.batchRows[next], other.segment.input, other.segment.batchRows[other.next]);
        }

        private boolean findMatch()
        {
            while (next < end && !segment.isKept(segment.batchRows[next]))
                next++;
            return next < end;
        }

        private boolean findMatchAndToken() throws IOException
        {
            if (!findMatch())
                return false;
            token = segment.input.tableRows.token(segment.batchRows[next]);
            return true;
        }

        private void addMatch() throws IOException
        {
            if (value == null || !isOneValue)
                value = valueOf(next);
            int row = segment.batchRows[next++];
            hits.add(fields == null ? new Hit(segment.position, row, value) : segment.fields().hit(row, value));
        }

        private byte[] lastValue() throws IOException
        {
            return valueOf(end - 1);
        }

        private byte[] valueOf(int index) throws IOException
        {
            int distance = isOneValue ? 0 : index - start;
            return segment.valueAt(block, isDescending ? entry - distance : entry + distance);
        }
    }

    /**
     * The rows of a group in one segment.
     */
    private final class GroupRows implements Closeable, Comparable<GroupRows>
    {
        private final Searched segment;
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

        private GroupRows(Searched segment, PostingList rows, boolean isStart)
        {
            this.segment = segment;
            this.list = rows instanceof RowList ? (RowList) rows : null;
            this.rows = segment.inRuns(rows);
            this.token = isStart ? Math.max(start.token, segment.input.firstToken) : segment.input.firstToken;
            this.isAfterStart = isStart;
            this.batch = Math.max(1, expectedTests / searched.size());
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
            else if (next == found && !testMore())
                return false;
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
            return (int) Math.max(1, Math.min(batch, (budgetOfWalk - tested) / searched.size()));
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
        private final SortedKeys keys = areLookupsLate ? SortedKeys.of(prefix, conditions) : new SortedKeys(prefix);

        private boolean isInWalk;
        /** In the order of the walk. */
        private int[] batchRows = NO_ROWS;
        private int batchSize;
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
        private boolean isCollected;
        /** Whether rows of it were tested. */
        private boolean isWalked;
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
            tests.removeIf(match -> match.isRuns() || match.condition().isRangeAt(prefix) || match.condition().isExistsAt(prefix));
            matching = matches.isEmpty() ? reader.documents() : Math.min(reader.documents(), (long) Math.ceil(SegmentMatches.countInRuns(matches)));
            collectable = matches.isEmpty() ? matching : Math.max(matching, (long) Math.ceil(matches.get(0).countInRuns()));
            for (SegmentMatches match : matches)
                keys.narrow(match.condition());
            if (keys.isEmpty())
                matching = 0;
            estimate();
            return matching > 0;
        }

        /** A bound needs only the first such key. A walk merges all their lists. */
        private boolean findUnordered(@Nullable List<GroupRows> streams, boolean isStart) throws IOException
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
                streams.add(new GroupRows(this, cursor.postingList(), isStart));
                found = true;
            }
            return found;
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
            return missing != null && findUnordered(null, false);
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
                if (match.condition().isRangeAt(prefix) || match.condition().isExistsAt(prefix))
                    walked = Math.min(walked, match.count());
                else if (!match.isRuns())
                {
                    matchingWalked *= match.count() / documents;
                    least = Math.min(least, match.count() / documents);
                }
            }
            matchingWalked *= walked;
            mostMatching = least * walked;
        }

        private PostingList inRuns(PostingList list)
        {
            return runs == null ? list : runs.of(list);
        }

        private TestedRows toTest(int[] rows, int size, boolean inRuns) throws IOException
        {
            isWalked = true;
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
            double rows = Math.max(size, (double) tested * (limit - hits.size()) / (hits.size() + 1) / searched.size());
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
                batchRows = Arrays.copyOf(batchRows, Math.max(batchSize + rows, Math.max(expectedTests / searched.size(), 2 * batchRows.length)));
        }

        /**
         * Adds the rows of the current value to the batch and goes to the next one.
         */
        private WalkedRows takeRowsOfValue(boolean isOfSameValue) throws IOException
        {
            WalkedRows taken = new WalkedRows(this, true, isOfSameValue);
            reserve(cursor.count());
            cursor.rows(batchRows, batchSize);
            batchSize += cursor.count();
            taken.end = batchSize;
            isInWalk = nextValue();
            return taken;
        }

        /**
         * Adds the row of the current value to the batch, and those of the next ones in the block as long as each has one row and comes before the value of the other segment.
         * Then it goes to the value after them. Only a few of the values are looked at.
         *
         * @param other the segment with the next value, {@code null} if it's the last segment
         */
        private WalkedRows takeRows(@Nullable Searched other, int max) throws IOException
        {
            WalkedRows taken = new WalkedRows(this, false, false);
            int direction = isDescending ? -1 : 1;
            byte type = cursor.key()[prefix.length];
            int left = cursor.keysLeft(isDescending);
            int most = Math.min(max, left);
            reserve(most);
            int size = cursor.singleRows(taken.entry, isDescending, 1, batchRows, batchSize);
            if (size == 0)
                throw reader.damagedKeys("The block at " + taken.block + " has a key with one row that isn't beside it");
            for (int step = 1; size < most; step *= STEP_GROWTH)
            {
                int more = cursor.singleRows(taken.entry + direction * size, isDescending, Math.min(step, most - size), batchRows, batchSize + size);
                if (more == 0)
                    break;
                cursor.goTo(taken.entry + direction * (size + more - 1));
                // A batch that crosses types could jump over a key of the missing group.
                if (!isInRange() || missing != null && cursor.key()[prefix.length] != type || other != null && compareCurrentValues(this, other) >= 0)
                    break;
                size += more;
            }
            batchSize += size;
            taken.end = batchSize;
            cursor.goTo(taken.entry + direction * Math.min(size, left - 1));
            isInWalk = size < left ? atValue() : nextValue();
            return taken;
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
            batchSize = 0;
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
                int[] rows = reader.rowsWithoutPath().get(value, path);
                if (rows != null && rows.length <= RowsWithoutPath.MAX_ROWS)
                    return rows;
                if (rows == null && firstUnknown == null)
                    firstUnknown = match;
            }
            if (firstUnknown != null)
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
            isCollected = true;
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
            ranksAsked = fields == null ? column.askForRanks(collectedRows, 0, collectedCount)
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
                bestWithoutColumn = fields().take();
                bestCount = bestWithoutColumn.size();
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
                    work.spend(SearchSteps.MIN_WALKED + cursor.count() * SearchSteps.ENTRY);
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
            input.tableRows.askForPlaces(collectedRows, collectedCount);
        }

        private void askForValues() throws IOException
        {
            if (collectedCount == 0)
                return;
            int last = 0;
            for (int i = 0; i < collectedCount; i++)
            {
                int rank = rankOfBest(bestCount - 1 - i);
                if (rank != 0 && rank != last)
                    column.askForValue(rank);
                last = rank;
            }
            input.tableRows.askForKeys(collectedRows, collectedCount);
        }

        private boolean nextBest() throws IOException
        {
            if (bestCount == 0)
                return false;
            bestCount--;
            if (bestWithoutColumn != null)
            {
                Hit hit = bestWithoutColumn.get(bestWithoutColumn.size() - 1 - bestCount);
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

        private double costOfCollecting()
        {
            double cost = 0;
            for (SegmentMatches match : matches)
                cost += match.rowsCollectedForTests(collectable);
            cost /= DENSE_READS_PER_TEST;
            // many rows are read from the lists and the column one after the other
            if (collectable > reader.rowCount() / DENSE_SHARE)
                return cost + (double) collectable / DENSE_READS_PER_TEST;
            // few are read from places far apart, as on the walk
            return cost + (isAsking() ? collectable : (double) collectable / COLLECTED_PER_TEST);
        }

        /**
         * @return the price of the collection when each page of the lists and of the ranks is read once
         */
        private double costByPages()
        {
            double pages = Math.min(collectable, pages(reader.rowCount()));
            for (SegmentMatches match : matches)
                pages += match.condition().lookups() + pages(match.rowsOfLists());
            return pages + (double) collectable / COLLECTED_PER_TEST;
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
            matches.clear();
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
