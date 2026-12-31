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
 * The rows that an answer may have, for one segment. All of them are from the first one to before the end, and a search
 * starts and stops there, as a request is often for a small part of the tokens of an sstable.
 * <p>
 * If reading {@link #rows} is cheap they lead the search. Otherwise the words do, often after the first few of these rows. In
 * both cases {@link #matches} decides, for the rows whose score is good enough. A filter spends the steps of its own reads.
 */
public interface RowFilter
{
    int firstRow();

    /**
     * @return a row that all its rows are before
     */
    int endRow();

    /**
     * @return about how many entries of one list take as long to read as the rows, estimated from the counts of the conditions.
     * {@link Long#MAX_VALUE} without any, unless the search is for few rows
     */
    long costOfRows() throws IOException;

    /**
     * @return all rows that match, and maybe others, as those of only the cheapest one of several conditions. Best read as they
     * are asked for, as a search may take only the first ones
     */
    RowIterator rows() throws IOException;

    /**
     * @param row after the one that was asked for last. {@link #rows} may not have given it
     * @return whether it matches all conditions
     */
    boolean matches(int row) throws IOException;

    /**
     * @return whether {@link #startAgain} takes little time beside a search
     */
    default boolean isCheapToStartAgain()
    {
        return false;
    }

    /**
     * Goes back to the first row, for a search that looks at the rows more than once. What {@link #rows} gave before isn't used any more.
     */
    default void startAgain() throws IOException
    {
        throw new UnsupportedOperationException();
    }
}
