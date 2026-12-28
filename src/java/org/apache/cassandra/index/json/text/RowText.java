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

import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.util.Prefetches;

/**
 * A segment that tells which rows it has counted.
 */
public interface RowText extends TextIndex
{
    /**
     * @return the rows that have the word at the path
     */
    RowIterator rowsWith(int path, byte[] word) throws IOException;

    /**
     * @return the lengths of the texts at the path, for rows in ascending order
     */
    RowLengths lengthsOf(int path) throws IOException;

    @Override
    RowWords wordList(int path) throws IOException;

    interface RowLengths
    {
        /**
         * @return the length of the text of the row, or 0 if it has none
         */
        int length(int row) throws IOException;
    }

    interface RowWords extends Words
    {
        /**
         * @return the rows with the current word, until the next move
         */
        RowIterator rows() throws IOException;

        /**
         * Asks for the list of rows of the current word, and for more and more of the lists after it when one word after the other is asked for, as these are beside each
         * other.
         *
         * @param first of the rows that are looked for
         */
        default void askForRows(Prefetches loads, int first, int last) throws IOException
        {
        }
    }
}
