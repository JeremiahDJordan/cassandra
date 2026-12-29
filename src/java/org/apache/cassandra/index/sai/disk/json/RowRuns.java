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

import java.io.IOException;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.PostingList;

/**
 * The rows of a segment in the ranges of a search. The rows of a range follow each other.
 */
final class RowRuns
{
    /** For each run the first row and the one after the last, ascending. */
    private final int[] bounds;
    final int rows;

    private RowRuns(int[] bounds, int rows)
    {
        this.bounds = bounds;
        this.rows = rows;
    }

    /**
     * @param bounds {@code null} for all rows
     * @return {@code null} if these are all rows
     */
    @Nullable
    static RowRuns of(@Nullable int[] bounds, int rowCount)
    {
        if (bounds == null)
            return null;
        int rows = 0;
        for (int i = 0; i < bounds.length; i += 2)
        {
            assert i == 0 || bounds[i] > bounds[i - 1] : "These runs aren't ascending with rows between them: " + Arrays.toString(bounds);
            rows += bounds[i + 1] - bounds[i];
        }
        return rows == rowCount ? null : new RowRuns(bounds, rows);
    }

    /**
     * @return the first row of each run
     */
    static int[] starts(int[] bounds)
    {
        int[] starts = new int[bounds.length / 2];
        for (int i = 0; i < starts.length; i++)
            starts[i] = bounds[2 * i];
        return starts;
    }

    static RowRuns ofAll(int rowCount)
    {
        return new RowRuns(new int[]{ 0, rowCount }, rowCount);
    }

    int first()
    {
        return bounds[0];
    }

    int last()
    {
        return bounds[bounds.length - 1] - 1;
    }

    /**
     * @return the first row from this one on that is in a run, or {@link PostingList#END_OF_STREAM}
     */
    int firstFrom(int row)
    {
        int next = boundAfter(row);
        if (next % 2 == 1)
            return row;
        return next < bounds.length ? bounds[next] : PostingList.END_OF_STREAM;
    }

    private int boundAfter(int row)
    {
        int place = Arrays.binarySearch(bounds, row);
        return place < 0 ? -place - 1 : place + 1;
    }

    /**
     * Keeps those of the rows that are in a run, in their places from the first one on.
     *
     * @param rows ascending
     * @return how many are kept
     */
    int filter(int[] rows, int size)
    {
        int kept = 0;
        for (int i = 0, run = 0; i < size && run < bounds.length; )
        {
            if (rows[i] >= bounds[run + 1])
                run += 2;
            else if (rows[i++] >= bounds[run])
                rows[kept++] = rows[i - 1];
        }
        return kept;
    }

    /**
     * @param list closed with the rows
     */
    PostingList of(PostingList list)
    {
        return new Rows(list);
    }

    private final class Rows implements PostingList
    {
        private final PostingList list;
        /** Of the run of the last row. */
        private int end;

        private Rows(PostingList list)
        {
            this.list = list;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return end == 0 ? advance(0) : firstFrom(list.nextPosting());
        }

        @Override
        public int advance(int row) throws IOException
        {
            int first = row < end ? row : RowRuns.this.firstFrom(row);
            return first == END_OF_STREAM ? END_OF_STREAM : firstFrom(list.advance(first));
        }

        private int firstFrom(int found) throws IOException
        {
            int row = found;
            while (row >= end && row != END_OF_STREAM)
            {
                int next = boundAfter(row);
                if (next == bounds.length)
                    return END_OF_STREAM;
                if (next % 2 == 1)
                    end = bounds[next];
                else
                    row = list.advance(bounds[next]);
            }
            return row;
        }

        @Override
        public int size()
        {
            return Math.min(rows, list.size());
        }

        @Override
        public void close() throws IOException
        {
            list.close();
        }
    }
}
