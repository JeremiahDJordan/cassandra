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

import org.apache.cassandra.index.sai.disk.PostingList;

/**
 * Some rows of a segment, for one thread. They are asked for in any order, but an ascending one costs the least.
 */
public interface ListedRows extends Closeable
{
    /**
     * @return how many there are at most
     */
    int count();

    /**
     * @return the first of them from this row on, or {@link PostingList#END_OF_STREAM}
     */
    int firstFrom(int row) throws IOException;

    /**
     * Keeps those of the rows that are among these, in their places from the first one on.
     *
     * @param rows ascending
     * @return how many are kept
     */
    default int filter(int[] rows, int size) throws IOException
    {
        int kept = 0;
        int next = -1;
        for (int i = 0; i < size; i++)
        {
            if (next < rows[i])
                next = firstFrom(rows[i]);
            if (next == rows[i])
                rows[kept++] = next;
        }
        return kept;
    }

    /**
     * @param list closed with the result
     * @return the rows of the list that are among these
     */
    default PostingList of(PostingList list)
    {
        return new PostingList()
        {
            @Override
            public int nextPosting() throws IOException
            {
                return firstOfBoth(list.nextPosting());
            }

            @Override
            public int advance(int row) throws IOException
            {
                return firstOfBoth(list.advance(row));
            }

            private int firstOfBoth(int found) throws IOException
            {
                int row = found;
                while (row != END_OF_STREAM)
                {
                    int listed = firstFrom(row);
                    if (listed == row || listed == END_OF_STREAM)
                        return listed;
                    row = list.advance(listed);
                    if (row == listed)
                        return row;
                }
                return END_OF_STREAM;
            }

            @Override
            public int size()
            {
                return Math.min(count(), list.size());
            }

            @Override
            public void close() throws IOException
            {
                list.close();
            }
        };
    }

    @Override
    default void close()
    {
    }

    /**
     * @param bounds for each run of rows the first one and the one after the last, ascending and with rows between them
     */
    static ListedRows ofRuns(int[] bounds, int rowCount)
    {
        RowRuns runs = RowRuns.of(bounds, rowCount);
        return runs == null ? RowRuns.ofAll(rowCount) : runs;
    }
}
