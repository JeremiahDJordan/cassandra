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
    private final int documents;
    private final SearchLimit work;

    /**
     * @param conditions at least one
     * @param runs as {@link SortedSearch.Input}; no other rows are tested
     */
    public RowTests(SegmentReader segment, TableRows tableRows, List<SegmentCondition> conditions, @Nullable int[] runs, SearchLimit work) throws IOException
    {
        this.segment = segment;
        this.tableRows = tableRows;
        this.work = work;
        this.documents = segment.documents();
        try (SegmentCursor cursor = segment.cursor())
        {
            this.matches = SegmentMatches.of(segment, conditions, cursor, RowRuns.of(runs, segment.rowCount()), false, work);
        }
        catch (Throwable t)
        {
            segment.release(work);
            throw t;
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
     * @return how many keys were looked up, about
     */
    public int lookups()
    {
        return SegmentMatches.lookups(matches);
    }

    public int documents()
    {
        return documents;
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
