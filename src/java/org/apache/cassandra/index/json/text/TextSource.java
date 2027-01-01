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
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.util.BytesRef;

/**
 * Texts that can be written into a segment.
 */
public interface TextSource
{
    /**
     * @return a number that every row is below
     */
    int rows();

    /**
     * @param path its place in the {@link TextPaths}
     * @return the rows with a text at the path
     */
    Lengths lengths(int path) throws IOException;

    /**
     * @param path its place in the {@link TextPaths}
     * @return the words at the path
     */
    SourceWords words(int path) throws IOException;

    /**
     * @return whether pages are compared with their checksums while reading, so {@link #validate} is not needed before a merge
     */
    default boolean arePagesCompared()
    {
        return false;
    }

    /**
     * Compares the checksums of what is stored, if the source is. See {@link CheckedSources}.
     *
     * @param stop called while the files are read
     */
    default void validate(SearchLimit stop) throws IOException
    {
    }

    interface Lengths extends RowIterator
    {
        /**
         * @return the length of the text of the row, in the form of {@link TextDocument#encodedLength}
         */
        byte length() throws IOException;
    }

    interface SourceWords
    {
        /**
         * @return the next word in the order of the bytes, valid until the next call, or {@code null} after the last one
         */
        @Nullable
        BytesRef next() throws IOException;

        /**
         * @return the rows with the word, valid until the next word
         */
        WordRows rows() throws IOException;
    }

    interface WordRows extends RowIterator
    {
        /**
         * @return how often the row has the word
         */
        int frequency() throws IOException;

        /**
         * Gives the current row again and those after it, as far as they are decoded already and there is space. Doesn't move.
         *
         * @return the number of rows, 0 if the source can't tell
         */
        default int decodedRows(int[] to)
        {
            return 0;
        }

        /**
         * Adds the positions of the word in the text of the row, in the form of {@link WordPositions}. At most once for a row, and only for a path that keeps them.
         */
        default void writePositions(DataOutputBuffer out) throws IOException
        {
            throw new UnsupportedOperationException();
        }
    }
}
