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

import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;

/**
 * The rows of a segment on disk that match some conditions, for a search in another index of the same rows. The list that costs the least can lead the search. All conditions are
 * tested for the rows that the search would take, and so is whether a document is known to be replaced.
 */
public final class SegmentFilter implements RowFilter, Closeable
{
    private final TableRows tableRows;
    /** Those that keep the fewest rows come first. */
    private final SegmentReader segment;
    private final List<SegmentMatches> matches;
    private final SearchLimit work;
    /** The first row of each run of rows and the one after its last, ascending. */
    private final int[] runs;
    private final StepCounter steps;
    /** The run where the last row was. */
    private int run;
    /** The one whose rows cost the least, or {@code null} without a condition. */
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
        if (conditions.isEmpty())
            return;
        try (SegmentCursor cursor = segment.cursor())
        {
            matches.addAll(SegmentMatches.of(segment, conditions, cursor, RowRuns.of(runs, segment.rowCount()), false, work));
            for (SegmentMatches match : matches)
            {
                steps.add(SearchSteps.lookedUp(match.lookups()));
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

    @Override
    public RowIterator rows() throws IOException
    {
        // those of a range are collected first, others are read as they are asked for
        boolean isCollected = leading.isCollected();
        if (isCollected)
            steps.add((int) Math.min(cost, Integer.MAX_VALUE / 2));
        int firstRow = firstRow();
        int endRow = endRow();
        for (SegmentMatches match : matches)
        {
            if (match == leading || !match.isWorthMarkingWith(leading))
                continue;
            alsoMarked.add(match);
            if (match.isCollected())
                steps.add((long) match.costOfRowsInRuns());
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
                if (!isCollected)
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
                if (!isCollected)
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
        finally
        {
            FileUtils.closeQuietly(matches);
            FileUtils.closeQuietly(list);
            segment.release(work);
        }
    }
}
