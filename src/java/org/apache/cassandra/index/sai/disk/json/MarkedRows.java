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

import org.apache.cassandra.index.sai.disk.PostingList;

/**
 * Rows that can be marked in a set of bits for less than it takes to read one after the other.
 */
interface MarkedRows extends PostingList
{
    /**
     * Marks the rows from the current one to before the end.
     *
     * @param marked a bit for each row from the first one on
     * @return the first row at or after the end, which wasn't marked
     */
    int mark(long[] marked, int firstRow, int endRow) throws IOException;

    /**
     * The same for any list.
     *
     * @param row the current one
     */
    static int mark(PostingList list, int row, long[] marked, int firstRow, int endRow) throws IOException
    {
        if (row < endRow && list instanceof MarkedRows)
            return ((MarkedRows) list).mark(marked, firstRow, endRow);
        for (; row < endRow; row = list.nextPosting())
            marked[row - firstRow >> 6] |= 1L << row - firstRow;
        return row;
    }
}
