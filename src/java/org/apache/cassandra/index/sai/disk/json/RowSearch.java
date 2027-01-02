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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.agrona.collections.IntArrayList;
import org.apache.lucene.util.BitSet;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.SegmentCounts;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of one segment that match a filter, in the order of their tokens.
 */
public final class RowSearch implements Closeable
{
    /** So few rows are read from the sstable without a test of the other conditions, because that would cost as much. */
    public static final int UNCHECKED = 16;

    private static final int MAX_BATCH = 1024;
    /** That are marked at once for a count. */
    @VisibleForTesting
    public static int rowsOfWindow = 1 << 20;
    /** The rows of a list are read so many times faster than those of a range are sorted and looked for in the list. */
    private static final int ROWS_OF_LIST_FOR_ONE_OF_RANGE = 32;

    private static final int[] NO_ROWS = new int[0];

    private final SegmentReader segment;
    private final TableRows tableRows;
    private final List<SegmentMatches> matches;
    private final PostingList rows;
    /** The same with the rows between the runs. */
    private final PostingList list;
    private final int[] runs;
    /** The first row wanted, until the list has got there. */
    private int first;
    private final int end;
    /** The rows tested last, those that are left of them, and how many to test next. */
    private int[] batch = NO_ROWS;
    private int next;
    private int kept;
    /** The rows of the batch that is tested next, or -1 if it has to be read. */
    private int untested = -1;
    private int batchSize;
    private final boolean isExact;
    /** The last row that was read, or the last one of all if there are no more. */
    private int lastRead = -1;
    /** How many rows were tested so far, and how many of them match. */
    private long tested;
    private long matching;
    private final SearchLimit work;

    /** Gets rows one by one. */
    public interface Rows
    {
        void add(int row) throws IOException;
    }

    private RowSearch(SegmentReader segment, TableRows tableRows, List<SegmentMatches> matches, PostingList rows, PostingList list, int[] runs, boolean isExact, SearchLimit work)
    {
        this.segment = segment;
        this.isExact = isExact;
        this.work = work;
        this.tableRows = tableRows;
        this.matches = matches;
        this.rows = rows;
        this.list = list;
        this.runs = runs;
        this.first = runs[0];
        this.end = runs[runs.length - 1];
    }

    public static RowSearch open(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int[] runs, boolean isExact, SearchLimit work)
    throws IOException
    {
        return open(segment, tableRows, conditions, runs, isExact, SegmentMatches.ROWS_FOR_A_PAGE, work);
    }

    /**
     * @param conditions at least one
     * @param runs for each run of wanted rows the first one and the one after the last, ascending and with rows between them
     * @param isExact whether every row has to match all conditions; otherwise others can be there, if it would cost less to read these
     * @param rowsForPage how many rows are wanted, about
     */
    public static RowSearch open(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int[] runs, boolean isExact, long rowsForPage, SearchLimit work)
    throws IOException
    {
        List<SegmentMatches> matches = Collections.emptyList();
        try (SegmentCursor cursor = segment.cursor())
        {
            RowRuns wanted = RowRuns.of(runs, segment.rowCount());
            matches = SegmentMatches.of(segment, conditions, cursor, wanted, isExact, work);
            if (matches.get(0).isEmpty())
                return new RowSearch(segment, tableRows, matches, PostingList.EMPTY, PostingList.EMPTY, runs, isExact, work);
            preferList(matches);
            SegmentMatches.expectRows(matches, Math.max(rowsForPage, SegmentMatches.ROWS_FOR_A_PAGE));
            PostingList list = SegmentMatches.candidates(matches, false);
            PostingList rows = runs.length == 2 || matches.get(0).isRuns() ? list : wanted.of(list);
            return new RowSearch(segment, tableRows, matches, rows, list, runs, isExact, work);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(matches);
            segment.release(work);
            throw t;
        }
    }

    /**
     * Gets the rows that a count finds.
     */
    public interface RowMarks
    {
        /**
         * @return whether they are to be marked even if their number is known without that
         */
        boolean areNeeded();

        /**
         * @return where a bit is set for each row of the segment that matches, {@code null} if nobody needs them any more
         */
        @Nullable
        long[] marksOf(SegmentReader segment);

        /**
         * The rows of a segment aren't marked.
         */
        void leaveOut();
    }

    /**
     * Counts the rows that match, from the lengths of the lists if one condition is left and all rows are wanted.
     *
     * @param conditions as for {@link #open}
     * @param leftOut stands for the rows that the last condition leaves out, if these are always the same, or {@code null}
     * @param without rows that aren't counted, ascending
     * @param doubtful gets the rows that aren't counted because only a read tells whether they match, or whether they are there as they have no value
     * @param marked gets the rows that match, also those that aren't counted, {@code null} if nobody needs them
     */
    public static long count(SegmentReader segment, List<SegmentCondition> conditions, @Nullable HashCode leftOut, int[] runs, int[] without, Rows doubtful, @Nullable RowMarks marked,
                             SearchLimit work) throws IOException
    {
        HashCode id = leftOut == null || without.length > 0 ? null : idOfCount(conditions, leftOut, runs);
        if (id == null)
            return count(segment, conditions, runs, without, doubtful, marked, work);
        long known = marked != null && marked.areNeeded() ? -1 : SegmentCounts.get(segment.id(), id);
        if (known >= 0)
        {
            if (marked != null)
                marked.leaveOut();
            return known;
        }
        boolean[] hasDoubts = new boolean[1];
        long count = count(segment, conditions, runs, without, row -> {
            hasDoubts[0] = true;
            doubtful.add(row);
        }, marked, work);
        boolean isExact = !hasDoubts[0];
        for (SegmentCondition condition : conditions)
            isExact &= condition.canBeCounted();
        if (isExact)
            SegmentCounts.put(segment.id(), id, count);
        return count;
    }

    /**
     * @return {@code null} if one of the conditions has no {@link SegmentCondition#id}
     */
    @Nullable
    private static HashCode idOfCount(List<SegmentCondition> conditions, HashCode leftOut, int[] runs)
    {
        Hasher hasher = Hashing.sha256().newHasher().putInt(conditions.size());
        for (int i = 0; i < conditions.size() - 1; i++)
        {
            HashCode id = conditions.get(i).id();
            if (id == null)
                return null;
            hasher.putBytes(id.asBytes());
        }
        hasher.putBytes(leftOut.asBytes());
        for (int row : runs)
            hasher.putInt(row);
        return hasher.hash();
    }

    private static long count(SegmentReader segment, List<SegmentCondition> conditions, int[] runs, int[] without, Rows doubtful, @Nullable RowMarks marked, SearchLimit work)
    throws IOException
    {
        List<SegmentMatches> matches = Collections.emptyList();
        KeyRows withoutValue = null;
        try (SegmentCursor cursor = segment.cursor())
        {
            byte[] key = SegmentKeys.prefix("", SegmentKeys.NO_VALUE);
            long block = segment.blockOf(key, key.length);
            segment.askForKeys(block, segment.endOfBlock(block));
            // together with that block
            KeyLookups.askForConditions(List.of(segment), conditions, work);
            withoutValue = cursor.find(key, key.length) ? new KeyRows(cursor, segment.rowCount()) : null;
            RowRuns wanted = RowRuns.of(runs, segment.rowCount());
            boolean canBeCounted = wanted == null && (marked == null || !marked.areNeeded());
            // rows that are left out are looked for among those that match, which takes long without all of them
            boolean isNumberEnough = canBeCounted && conditions.size() == 1 && without.length == 0 && withoutValue == null;
            matches = SegmentMatches.of(segment, conditions, cursor, wanted, true, false, isNumberEnough, work);
            if (matches.get(0).isEmpty())
                return 0;
            long known = canBeCounted ? countOfLists(segment, matches, without, withoutValue, doubtful, work) : -1;
            if (known >= 0)
            {
                if (marked != null)
                    marked.leaveOut();
                return known;
            }
            long[] all = marked == null ? null : marked.marksOf(segment);
            try (PostingList rowsWithoutValue = withoutValue == null ? PostingList.EMPTY : withoutValue.postings())
            {
                return countOfMarks(matches, runs, without, rowsWithoutValue, doubtful, all, work);
            }
        }
        finally
        {
            FileUtils.closeQuietly(withoutValue);
            FileUtils.closeQuietly(matches);
            segment.release(work);
        }
    }

    /**
     * @return a bit for each row of the segment that matches, with others if the condition isn't exact after that
     */
    public static FixedBitSet marks(SegmentReader segment, SegmentCondition condition, SearchLimit work) throws IOException
    {
        return marks(segment, condition, null, work);
    }

    private static void markWanted(List<SegmentMatches> matches, ListedRows wanted, FixedBitSet all, SearchLimit work) throws IOException
    {
        int[] rows = new int[MAX_BATCH];
        int count = wanted.count();
        int next = wanted.firstFrom(0);
        while (next < all.length())
        {
            int size = 0;
            for (; size < rows.length && next < all.length(); next = wanted.firstFrom(next + 1))
                rows[size++] = next;
            work.spend(size * SearchSteps.ROW_TESTED);
            size = SegmentMatches.filter(matches, 0, rows, size, count);
            for (int i = 0; i < size; i++)
                all.set(rows[i]);
        }
    }

    /**
     * @param wanted the rows that the marks are for, {@code null} for all. Others can be marked or not
     */
    public static FixedBitSet marks(SegmentReader segment, SegmentCondition condition, @Nullable ListedRows wanted, SearchLimit work) throws IOException
    {
        FixedBitSet all = new FixedBitSet(Math.max(1, segment.rowCount()));
        List<SegmentMatches> matches = Collections.emptyList();
        try (SegmentCursor cursor = segment.cursor())
        {
            matches = SegmentMatches.of(segment, List.of(condition), cursor, null, true, work);
            if (matches.get(0).isEmpty())
                return all;
            // each row of a range is tested as well when it is marked
            if (wanted != null && matches.size() == 1 && matches.get(0).isRange() && wanted.count() <= segment.rowCount() / 2)
            {
                markWanted(matches, wanted, all, work);
                return all;
            }
            SegmentMatches.askForMarks(matches);
            MatchingRows matching = new MatchingRows(matches);
            long[] marks = new long[0];
            int end;
            for (int from = matching.firstFrom(0); from < segment.rowCount(); from = matching.firstFrom(end))
            {
                end = (int) Math.min(segment.rowCount(), (long) from + rowsOfWindow);
                int words = MatchingRows.words(from, end);
                marks = MatchingRows.emptied(marks, words);
                matching.mark(marks, from, end);
                RowSet.addBits(marks, 0, all.getBits(), from, end - from);
                work.spend(words);
            }
            return all;
        }
        finally
        {
            FileUtils.closeQuietly(matches);
            segment.release(work);
        }
    }

    private static long countOfMarks(List<SegmentMatches> matches, int[] runs, int[] without, PostingList rowsWithoutValue, Rows doubtful, @Nullable long[] all, SearchLimit work)
    throws IOException
    {
        for (SegmentMatches match : matches)
            match.keepDoubtful();
        SegmentMatches.askForMarks(matches);
        int nextWithoutValue = rowsWithoutValue.nextPosting();
        MatchingRows matching = new MatchingRows(matches);
        long[] marks = new long[0];
        long count = 0;
        int nextWithout = 0;
        IntArrayList unknown = new IntArrayList();
        for (int run = 0; run < runs.length; run += 2)
        {
            int end;
            for (int from = matching.firstFrom(runs[run]); from < runs[run + 1]; from = matching.firstFrom(end))
            {
                end = (int) Math.min(runs[run + 1], (long) from + rowsOfWindow);
                int words = MatchingRows.words(from, end);
                marks = MatchingRows.emptied(marks, words);
                matching.mark(marks, from, end);
                if (all != null)
                    RowSet.addBits(marks, 0, all, from, end - from);
                while (nextWithout < without.length && without[nextWithout] < from)
                    nextWithout++;
                for (; nextWithout < without.length && without[nextWithout] < end; nextWithout++)
                    marks[without[nextWithout] - from >> 6] &= ~(1L << without[nextWithout] - from);
                unknown.clear();
                for (SegmentMatches match : matches)
                    match.addDoubtful(from, end, unknown);
                if (nextWithoutValue < from)
                    nextWithoutValue = rowsWithoutValue.advance(from);
                for (; nextWithoutValue < end; nextWithoutValue = rowsWithoutValue.nextPosting())
                    unknown.addInt(nextWithoutValue);
                for (int i = 0; i < unknown.size(); i++)
                {
                    int place = unknown.getInt(i) - from;
                    if ((marks[place >> 6] & 1L << place) == 0)
                        continue;
                    marks[place >> 6] &= ~(1L << place);
                    doubtful.add(from + place);
                }
                int found = 0;
                for (int i = 0; i < words; i++)
                    found += Long.bitCount(marks[i]);
                work.spend(words + found * SearchSteps.ENTRY);
                count += found;
            }
        }
        return count;
    }

    /**
     * @param without rows that aren't counted, ascending
     * @param doubtful gets the rows without a value that match, which aren't counted either
     * @return the number of the other rows that match, or -1 if only a look at the rows tells
     */
    private static long countOfLists(SegmentReader segment, List<SegmentMatches> matches, int[] without, @Nullable KeyRows withoutValue, Rows doubtful, SearchLimit work)
    throws IOException
    {
        if (withoutValue != null && !SegmentMatches.areFew(withoutValue.count, segment))
            return -1;
        SegmentMatches counted = null;
        List<SegmentMatches> others = new ArrayList<>();
        for (SegmentMatches match : matches)
        {
            if (matches.size() > 1 && (match.leavesOutFewRows() || matches.size() == 2 && match.leavesOutFewerRowsThan(matches.get(match == matches.get(0) ? 1 : 0))))
                others.add(match);
            else if (counted != null)
                return -1;
            else
                counted = match;
        }
        long count = counted == null ? segment.documents() : counted.exactCount();
        if (count <= 0)
            return count;
        RowSet.Builder leftOut = new RowSet.Builder(segment.rowCount(), work, segment);
        leftOut.add(without, 0, without.length);
        for (SegmentMatches match : others)
            match.addRowsLeftOut(leftOut);
        int[] rows = leftOut.build().toArray();
        if (withoutValue != null)
        {
            RowSet.Builder unknown = new RowSet.Builder(segment.rowCount(), work, segment);
            try (PostingList postings = withoutValue.postings())
            {
                unknown.add(postings);
            }
            int[] found = unknown.build().toArray();
            int size = matching(counted, found, RowSet.filter(found, found.length, rows, rows.length, false), work);
            for (int i = 0; i < size; i++)
                doubtful.add(found[i]);
            count -= size;
        }
        return count - matching(counted, rows, rows.length, work);
    }

    /**
     * Keeps the rows that match, in their places from the first one on.
     *
     * @param counted {@code null} if all rows do
     */
    private static int matching(@Nullable SegmentMatches counted, int[] rows, int size, SearchLimit work) throws IOException
    {
        work.spend(size * SearchSteps.ROW_TESTED);
        return counted == null || size == 0 ? size : counted.filter(rows, size, size);
    }

    /**
     * The rows of a range aren't in order. If there is a list that isn't much longer, its rows are tested by those of the range.
     */
    private static void preferList(List<SegmentMatches> matches)
    {
        if (!matches.get(0).isRange())
            return;
        for (int i = 1; i < matches.size() && matches.get(i).count() / ROWS_OF_LIST_FOR_ONE_OF_RANGE < matches.get(0).count(); i++)
        {
            if (matches.get(i).isList())
            {
                matches.add(0, matches.remove(i));
                return;
            }
        }
    }

    /**
     * Asks for the first rows, as many as a page may need, before those of several segments are read. They have to be started by the caller.
     */
    public void askForRows(int count) throws IOException
    {
        if (list instanceof RowsOnDisk)
            ((RowsOnDisk) list).askForRows(runs, count);
        else if (matches.size() > 1 && matches.get(0).isRuns() && isTested() && readBatch(count))
            SegmentMatches.inOrderOfTests(matches.subList(1, matches.size())).get(0).askForTests(batch, untested, matches.get(0).count());
    }

    /** Short lists can be left to the row filter when there are other conditions. */
    public boolean isTested()
    {
        return matches.size() == 1 || isExact || rows.size() > UNCHECKED;
    }

    /**
     * @param count how many rows are wanted
     * @return whether there are rows to test
     */
    private boolean readBatch(int count) throws IOException
    {
        // a page may need few
        batchSize = Math.min(MAX_BATCH, Math.max(count, 2 * batchSize));
        if (batch.length < batchSize)
            batch = new int[batchSize];
        int size = readRows();
        if (size == 0)
            return false;
        lastRead = size < batchSize ? end - 1 : batch[size - 1];
        // there can be many batches of which nothing is left
        work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
        untested = tableRows.withoutDead(batch, size);
        return true;
    }

    /**
     * @return the number of rows found, 0 at the end
     */
    public int next(int[] found) throws IOException
    {
        while (next == kept)
        {
            if (untested < 0 && !readBatch(found.length))
                return 0;
            next = 0;
            kept = untested;
            untested = -1;
            if (isTested())
            {
                if (!isExact)
                    SegmentMatches.expectTests(matches, tested * found.length / (matching + 1));
                else
                    // a caller can end the search after the first batch, so that isn't the time to collect a wide range
                    SegmentMatches.expectTests(matches, tested == 0 ? kept : 0);
                tested += kept;
                kept = SegmentMatches.filterCandidates(matches, batch, kept);
                matching += kept;
            }
        }
        int size = Math.min(found.length, kept - next);
        System.arraycopy(batch, next, found, 0, size);
        next += size;
        return size;
    }

    public double estimatedRows()
    {
        return SegmentMatches.countInRuns(matches);
    }

    /**
     * The rows come in the order of their tokens, so those up to the last one that was read are a sample of all in the runs. If they are close together there, the first condition
     * tells how many there can be at most.
     *
     * @return how many rows there will be in all, about
     */
    public double projectedRows()
    {
        long all = 0;
        long passed = 0;
        for (int i = 0; i < runs.length; i += 2)
        {
            all += runs[i + 1] - runs[i];
            passed += Math.max(0, Math.min(runs[i + 1], lastRead + 1) - runs[i]);
        }
        return passed == 0 ? 0 : Math.min((double) matching * all / passed, matches.get(0).countInRuns());
    }

    public boolean coversSegment()
    {
        return runs.length == 2 && first == 0 && end == segment.rowCount() &&
               matches.size() == 1 && matches.get(0).isList() && matches.get(0).count() == end;
    }

    /** A fresh exact search, before the caller removes the versions that lost the comparison. */
    public int nextMatches(int[] scratch) throws IOException
    {
        assert isExact && untested == -1 && tested == 0;
        batch = scratch;
        batchSize = scratch.length;
        for (int size = readRows(); size > 0; size = readRows())
        {
            work.spend(size * SearchSteps.ENTRY_OF_SEVERAL);
            int hits = SegmentMatches.filterCandidates(matches, batch, size);
            if (hits > 0)
                return hits;
        }
        return 0;
    }

    /** A fresh exact search. The caller has compared the whole view, including the rows it will read separately. */
    public long count(@Nullable BitSet excluded, int[] scratch) throws IOException
    {
        assert isExact && untested == -1 && tested == 0;
        if (excluded == null && runs.length == 2 && first == 0 && end == segment.rowCount() && matches.size() == 1 && matches.get(0).exactCount() >= 0)
            return matches.get(0).exactCount();

        long count = 0;
        for (int hits = nextMatches(scratch); hits > 0; hits = nextMatches(scratch))
        {
            if (excluded == null)
                count += hits;
            else
                for (int i = 0; i < hits; i++)
                    count += excluded.get(batch[i]) ? 0 : 1;
        }
        return count;
    }

    private int readRows() throws IOException
    {
        int size = 0;
        if (first > 0)
        {
            int row = rows.advance(first);
            first = 0;
            if (row >= end)
                return 0;
            batch[size++] = row;
        }
        if (rows instanceof RowList)
        {
            size += ((RowList) rows).next(batch, size, batchSize);
            while (size > 0 && batch[size - 1] >= end)
                size--;
            return size;
        }
        int row;
        while (size < batchSize && (row = rows.nextPosting()) < end)
            batch[size++] = row;
        return size;
    }

    @Override
    public void close() throws IOException
    {
        FileUtils.closeQuietly(matches);
        segment.release(work);
        rows.close();
    }
}
