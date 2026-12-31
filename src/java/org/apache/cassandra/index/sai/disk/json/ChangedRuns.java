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

import org.apache.cassandra.index.sai.disk.PostingList;

/**
 * Runs of rows that searches share, with a few other rows and without a few of them.
 */
final class ChangedRuns implements ListedRows
{
    private final ListedRows runs;
    private final int[] with;
    private final int[] without;

    ChangedRuns(ListedRows runs, int[] with, int[] without)
    {
        this.runs = runs;
        this.with = with;
        this.without = without;
    }

    @Override
    public int count()
    {
        return runs.count() + with.length;
    }

    @Override
    public int firstFrom(int row) throws IOException
    {
        int next = row;
        while (true)
        {
            next = Math.min(runs.firstFrom(next), firstFrom(with, next));
            if (next == PostingList.END_OF_STREAM || !contains(without, next))
                return next;
            next++;
        }
    }

    @Override
    public int endOfRun(int row)
    {
        return contains(with, row) ? row + 1 : Math.min(runs.endOfRun(row), firstFrom(without, row));
    }

    @Override
    public int filter(int[] rows, int size) throws IOException
    {
        int[] inRuns = Arrays.copyOf(rows, size);
        int count = runs.filter(inRuns, size);
        int kept = 0;
        for (int i = 0, run = 0; i < size; i++)
        {
            boolean isInRun = run < count && inRuns[run] == rows[i];
            if (isInRun)
                run++;
            if ((isInRun || contains(with, rows[i])) && !contains(without, rows[i]))
                rows[kept++] = rows[i];
        }
        return kept;
    }

    private static boolean contains(int[] rows, int row)
    {
        return Arrays.binarySearch(rows, row) >= 0;
    }

    private static int firstFrom(int[] rows, int row)
    {
        int place = Arrays.binarySearch(rows, row);
        place = place < 0 ? ~place : place;
        return place < rows.length ? rows[place] : PostingList.END_OF_STREAM;
    }
}
