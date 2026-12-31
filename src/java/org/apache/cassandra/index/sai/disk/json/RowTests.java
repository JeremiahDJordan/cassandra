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
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Tests rows of a segment on disk that another index has found.
 */
public final class RowTests implements Closeable
{
    private final SegmentReader segment;
    private final TableRows tableRows;
    /** Those that keep the fewest rows come first. */
    private final List<SegmentMatches> matches;
    private final SearchLimit work;

    /**
     * @param conditions at least one
     * @param runs as {@link SortedSearch.Input}; no other rows are tested
     */
    public RowTests(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, @Nullable int[] runs, SearchLimit work) throws IOException
    {
        this(segment, tableRows, conditions, runs, false, work);
    }

    private RowTests(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, @Nullable int[] runs, boolean isEstimate, SearchLimit work) throws IOException
    {
        this.segment = segment;
        this.tableRows = tableRows;
        this.work = work;
        try (SegmentCursor cursor = segment.cursor())
        {
            this.matches = SegmentMatches.of(segment, conditions, cursor, RowRuns.of(runs, segment.rowCount()), false, isEstimate, work);
        }
        catch (Throwable t)
        {
            segment.release(work);
            throw t;
        }
    }

    /** For a single equality, the list headers suffice. A row may occur in more than one list. */
    public static double estimate(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, int[] runs, SearchLimit work) throws IOException
    {
        if (conditions.size() == 1 && conditions.get(0).kind == SegmentCondition.Kind.ANY_OF && runs.length == 2 &&
            runs[0] == 0 && runs[1] == segment.rowCount())
        {
            List<byte[]> keys = conditions.get(0).keys;
            work.spend(SearchSteps.lookedUp(keys.size()));
            long count = 0;
            try (SegmentCursor cursor = segment.cursor())
            {
                for (int i = 0; i < keys.size(); i++)
                    if (cursor.findNext(keys.get(i), i == 0))
                        count += cursor.count();
            }
            return Math.min(count, segment.documents());
        }
        try (RowTests tests = new RowTests(segment, tableRows, conditions, runs, true, work))
        {
            return tests.count();
        }
    }

    /**
     * @return the rows of the condition that keeps the fewest, which are at least as many as match all conditions. For a range, or in runs, it is an estimate
     */
    public double count()
    {
        return SegmentMatches.countInRuns(matches);
    }

    /**
     * Keeps the rows that match, in their places from the first one on. A condition with many keys for few rows isn't tested.
     *
     * @param rows ascending
     * @return how many are kept
     */
    public int filter(int[] rows, int size) throws IOException
    {
        int kept = tableRows.withoutDead(rows, size);
        return SegmentMatches.filter(matches, 0, rows, kept, kept);
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(matches);
        segment.release(work);
    }
}
