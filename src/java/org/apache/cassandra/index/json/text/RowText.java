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
import java.util.function.IntPredicate;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.io.util.Prefetches;

/**
 * A segment that tells which rows it has counted.
 */
public interface RowText extends TextIndex
{
    long documents(int path);

    long length(int path);

    @Override
    default void addPath(TextStatistics statistics, int i, int path)
    {
        statistics.addPath(i, documents(path), length(path));
    }

    /**
     * @return the rows that have the word at the path
     */
    RowIterator rowsWith(int path, byte[] word) throws IOException;

    /**
     * @return the rows that have any word at the path
     */
    RowIterator rowsWithText(int path) throws IOException;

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
         * @return where the rows of the current word are, so that a search needn't look it up again
         */
        default V10SectionB.Entry entry() throws IOException
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Gives the rows with each word that matches, or the place of their list, in the order of the words. Only for a {@link #supportsPatternWalk pattern that can be walked}
         * and for the beginning of a word.
         *
         * @param canGoOn gets the steps of the walk after each block of words, and tells whether there is a next one
         */
        default void collectRows(StringPattern pattern, V10SectionB.RowCollector rows, IntPredicate canGoOn) throws IOException
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Gives the rows with the current word, or the place of their list.
         */
        default void collectRows(V10SectionB.RowCollector rows) throws IOException
        {
            throw new UnsupportedOperationException();
        }

        /**
         * @param start in UTF-8
         * @param most the characters are only counted up to one more than these
         * @return the characters of the current word after the start, or -1 if it doesn't begin so
         */
        default int charactersAfter(byte[] start, int most) throws IOException
        {
            throw new UnsupportedOperationException();
        }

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
