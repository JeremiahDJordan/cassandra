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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.Arrays;

/**
 * The rows with a word at one of the paths of a query, in ascending order.
 */
final class RowsWithText implements RowIterator
{
    private static final int MAX_UNSPENT = 4096;
    /** Of the rows without a text. */
    private static final int ROWS_PASSED_IN_A_STEP = 8;

    interface Path
    {
        /**
         * @return the rows with a word at the path
         */
        RowIterator rows(int path) throws IOException;
    }

    private final RowIterator[] paths;
    /** By path, the next one that is at or after {@link #row}. */
    private final int[] rows;
    /** A number that all rows are below. */
    private final int end;
    private final SearchLimit work;
    private int unspent;
    private int row = -1;

    RowsWithText(TextQuery query, Path path, int end, SearchLimit work) throws IOException
    {
        this.end = end;
        this.work = work;
        paths = new RowIterator[query.pathCount()];
        rows = new int[paths.length];
        Arrays.fill(rows, -1);
        for (int i = 0; i < paths.length; i++)
            paths[i] = path.rows(query.path(i));
    }

    @Override
    public int next() throws IOException
    {
        return advance(row + 1);
    }

    @Override
    public int advance(int target) throws IOException
    {
        int first = END;
        for (int i = 0; i < paths.length; i++)
        {
            if (rows[i] < target)
            {
                rows[i] = paths[i].advance(target);
                unspent += SearchSteps.ENTRY + (Math.min(rows[i], end) - Math.min(target, end)) / ROWS_PASSED_IN_A_STEP;
            }
            first = Math.min(first, rows[i]);
        }
        if (unspent >= MAX_UNSPENT || first == END)
        {
            work.spend(unspent);
            unspent = 0;
        }
        row = first;
        return row;
    }
}
