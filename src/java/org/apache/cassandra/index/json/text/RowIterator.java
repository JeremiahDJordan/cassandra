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

/**
 * Rows of one segment, ascending.
 */
public interface RowIterator
{
    int END = Integer.MAX_VALUE;

    /**
     * @return the next row, or {@link #END}
     */
    int next() throws IOException;

    /**
     * @param row after the last one that was returned
     * @return the first row from this one on, or {@link #END}
     */
    int advance(int row) throws IOException;

    /**
     * Marks the rows from the current one to before the end.
     *
     * @param marks a bit for each row from the first one on
     * @param row the current one
     * @return the first row at or after the end, which isn't marked
     */
    default int mark(long[] marks, int first, int end, int row) throws IOException
    {
        for (; row < end; row = next())
            marks[row - first >> 6] |= 1L << row - first;
        return row;
    }

    /**
     * Gives back what it holds before the end of the search. It isn't used any more then.
     */
    default void close()
    {
    }
}
