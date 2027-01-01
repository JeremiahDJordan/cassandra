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
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.json.search.RefusedSearchException;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.FileUtils;

/**
 * The rows of a segment on disk that match some conditions, for a search in another index of the same rows. The list that costs the least can lead the search. All conditions are
 * tested for the rows that the search would take, and so is whether a document is known to be replaced.
 */
public final class SegmentFilter implements RowFilter, Closeable
{
    /** A value has two keys, as it can be an element of an array, too. Their blocks are in memory after the first look-up. */
    private static final int MAX_LOOKUPS_TO_START_AGAIN = 200;

    /** The rows of the runs lead a search without a condition if they are fewer, as they are looked up in the words then. */
    private static final int ROWS_FOR_ONE_OF_RUNS = 64;

    private final TableRows tableRows;
    /** Those that keep the fewest rows come first. */
    private final SegmentReader segment;
    private final List<SegmentMatches> matches;
    private final SearchLimit work;
    private final List<SegmentCondition> conditions;
    /** The first row of each run of rows and the one after its last, ascending. */
    private final int[] runs;
    private final StepCounter steps;
    /** The run where the last row was. */
    private int run;
    /** The one whose rows cost the least, or {@code null} without a condition if the runs aren't short. */
    @Nullable
    private SegmentMatches leading;
    private long cost = Long.MAX_VALUE;
    private final int[] tested = new int[1];
    @Nullable
    private PostingList list;
    /** The conditions whose rows are marked besides those of the leading one. */
    private final List<SegmentMatches> alsoMarked = new ArrayList<>();
    private long[] marksOfOne = new long[0];

    /**
     * @param conditions none to take all rows
     * @param runs for each run of rows that is searched the first one and the one after the last, ascending; at least one
     */
    public SegmentFilter(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int[] runs, SearchLimit work) throws IOException
    {
        this.segment = segment;
        this.tableRows = tableRows;
        this.work = work;
        this.runs = runs;
        this.steps = new StepCounter(work);
        this.matches = new ArrayList<>(conditions.size());
        this.conditions = conditions;
        open();
    }

    private void open() throws IOException
    {
        if (conditions.isEmpty() && !areRunsShort())
            return;
        try (SegmentCursor cursor = conditions.isEmpty() ? null : segment.cursor())
        {
            matches.addAll(SegmentMatches.of(segment, conditions, cursor, RowRuns.of(runs, segment.rowCount()), false, work));
            for (SegmentMatches match : matches)
            {
                long costOfMatch = (long) Math.ceil(match.costOfRowsInRuns());
                if (costOfMatch < cost)
                {
                    leading = match;
                    cost = costOfMatch;
                }
            }
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    /**
     * @return whether the runs have few of the rows from the first one to the last one, as those of some partitions. The token ranges of a node have many
     */
    private boolean areRunsShort()
    {
        long rows = 0;
        for (int i = 0; i < runs.length; i += 2)
            rows += runs[i + 1] - runs[i];
        return rows <= (endRow() - firstRow()) / ROWS_FOR_ONE_OF_RUNS;
    }

    /**
     * The rows of a range or of words would be collected again.
     */
    @Override
    public boolean isCheapToStartAgain()
    {
        for (SegmentCondition condition : conditions)
        {
            if (condition.kind != SegmentCondition.Kind.ANY_OF)
                return false;
        }
        return KeyLookups.count(conditions) <= MAX_LOOKUPS_TO_START_AGAIN;
    }

    @Override
    public void startAgain() throws IOException
    {
        FileUtils.closeQuietly(matches);
        FileUtils.closeQuietly(list);
        segment.release(work);
        matches.clear();
        alsoMarked.clear();
        list = null;
        leading = null;
        cost = Long.MAX_VALUE;
        run = 0;
        open();
    }

    @Override
    public int firstRow()
    {
        return runs[0];
    }

    @Override
    public int endRow()
    {
        return runs[runs.length - 1];
    }

    @Override
    public long costOfRows()
    {
        return cost;
    }

    double matchingRows()
    {
        return SegmentMatches.countInRuns(matches);
    }

    @Override
    public RowIterator rows() throws IOException
    {
        int firstRow = firstRow();
        int endRow = endRow();
        for (SegmentMatches match : matches)
        {
            if (match == leading || !match.isWorthMarkingWith(leading))
                continue;
            alsoMarked.add(match);
        }
        // the search tests each of them by all conditions
        list = leading.isEmpty() ? PostingList.EMPTY : leading.candidates(true);
        return new RowIterator()
        {
            private boolean isStarted;

            @Override
            public int next() throws IOException
            {
                if (isStarted || firstRow == 0)
                    return row(list.nextPosting());
                return advance(firstRow);
            }

            @Override
            public int advance(int row) throws IOException
            {
                isStarted = true;
                return row(list.advance(row));
            }

            @Override
            public int mark(long[] marks, int first, int end, int row) throws IOException
            {
                if (row >= end)
                    return row;
                int next = MarkedRows.mark(list, row, marks, first, end);
                int words = (end - first + Long.SIZE - 1) / Long.SIZE;
                count(marks, words);
                for (int i = 0; i < alsoMarked.size(); i++)
                {
                    if (marksOfOne.length < words)
                        marksOfOne = new long[words];
                    Arrays.fill(marksOfOne, 0, words, 0);
                    alsoMarked.get(i).mark(marksOfOne, first, end);
                    count(marksOfOne, words);
                    for (int word = 0; word < words; word++)
                        marks[word] &= marksOfOne[word];
                }
                return next < endRow ? next : END;
            }

            private int row(int row)
            {
                steps.add(SearchSteps.ENTRY);
                return row < endRow ? row : END;
            }
        };
    }

    private void count(long[] marks, int words)
    {
        int marked = 0;
        for (int i = 0; i < words; i++)
            marked += Long.bitCount(marks[i]);
        steps.add(marked * SearchSteps.ENTRY);
    }

    @Override
    public boolean matches(int row) throws IOException
    {
        while (runs[run + 1] <= row)
            run += 2;
        if (row < runs[run])
            return false;
        steps.add(matches.size() * SearchSteps.ROW_TESTED);
        tested[0] = row;
        if (tableRows.withoutDead(tested, 1) == 0)
            return false;
        // the strings of patterns are looked up for the rows that all others keep
        return matches(row, false) && matches(row, true);
    }

    private boolean matches(int row, boolean isOfPatterns) throws IOException
    {
        for (int i = 0; i < matches.size(); i++)
        {
            SegmentMatches match = matches.get(i);
            if (match.isPattern() == isOfPatterns && !match.matches(row))
                return false;
        }
        return true;
    }

    @Override
    public void close()
    {
        try
        {
            // a search can have many small segments
            steps.finish();
        }
        catch (RefusedSearchException | AbortedOperationException | QueryCancelledException e)
        {
            // the search ends at its next step, or has for this reason
        }
        finally
        {
            FileUtils.closeQuietly(matches);
            FileUtils.closeQuietly(list);
            segment.release(work);
        }
    }
}
