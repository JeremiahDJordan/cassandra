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
 * The rows of a segment that match a condition, as bits for one piece of the segment after the other.
 */
public final class RowMarks implements Closeable
{
    private final SegmentReader segment;
    private final SegmentCondition condition;
    private final SearchLimit work;
    private List<SegmentMatches> matches = List.of();
    /** {@code null} before the first piece, and if no row matches. */
    @Nullable
    private MatchingRows matching;
    /** The first row that wasn't asked for, -1 before the first piece. */
    private int next = -1;

    public RowMarks(SegmentReader segment, SegmentCondition condition, SearchLimit work)
    {
        this.segment = segment;
        this.condition = condition;
        this.work = work;
    }

    /**
     * It costs the least to ask for ascending rows.
     *
     * @param marks empty, gets a bit for each row that matches, with others if the condition isn't exact after that
     * @param from the row of the first bit
     */
    public void mark(long[] marks, int from, int end) throws IOException
    {
        if (from < next || next < 0)
            open();
        next = end;
        if (matching == null)
            return;
        matching.mark(marks, from, end);
        work.spend(MatchingRows.words(from, end));
    }

    private void open() throws IOException
    {
        close();
        try (SegmentCursor cursor = segment.cursor())
        {
            matches = SegmentMatches.of(segment, List.of(condition), cursor, null, true, work);
        }
        if (matches.get(0).isEmpty())
            return;
        SegmentMatches.askForMarks(matches);
        matching = new MatchingRows(matches);
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(matches);
        matches = List.of();
        matching = null;
        next = -1;
        segment.release(work);
    }
}
