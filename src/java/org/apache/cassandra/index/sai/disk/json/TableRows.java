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
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * What only the table knows of the rows of a segment, their keys and whether their documents are out of date.
 */
public interface TableRows
{
    long token(int row) throws IOException;

    /**
     * @return a token that isn't greater than that of the row, which can take less to read
     */
    default long tokenBefore(int row) throws IOException
    {
        return token(row);
    }

    ByteBuffer key(int row) throws IOException;

    /**
     * @param key {@code null} for the first row with a greater token
     * @return the first row after the place of the token and the key, or the number of rows
     */
    int firstRowAfter(long token, @Nullable ByteBuffer key) throws IOException;

    /**
     * @param clustering in its byte-comparable form, or {@code null} for a place after all rows of the partition
     */
    default int firstRowAfter(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
    {
        return firstRowAfter(token, key);
    }

    /**
     * @return the clustering of a row in its byte-comparable form, of no bytes in a table without clustering columns
     */
    default ByteBuffer clustering(int row) throws IOException
    {
        return ByteBufferUtil.EMPTY_BYTE_BUFFER;
    }

    /**
     * @return the order of two rows with the same token
     */
    static int compareKeys(TableRows rows, int row, TableRows others, int other) throws IOException
    {
        int order = ByteBufferUtil.compareUnsigned(rows.key(row), others.key(other));
        return order != 0 ? order : ByteBufferUtil.compareUnsigned(rows.clustering(row), others.clustering(other));
    }

    /**
     * Asks for what tells where the keys of rows are, before several of them are read.
     */
    default void askForPlaces(int[] rows, int size)
    {
    }

    /**
     * Asks for the keys and tokens of rows, after {@link #askForPlaces}. Can wait for the places.
     */
    default void askForKeys(int[] rows, int size) throws IOException
    {
    }

    /**
     * Asks for what tells where the rows of a token are.
     */
    default void askForPlace(long token) throws IOException
    {
    }

    /**
     * Asks for what {@link #firstRowAfter} reads, after {@link #askForPlace}. Can wait for the place.
     */
    default void askForFirstRow(long token) throws IOException
    {
    }

    /**
     * Asks for what tells where the rows of a place are, see {@link RowKeysReader.Cursor}.
     */
    default void askForPlace(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
    {
        askForPlace(token);
    }

    /**
     * Waits for what {@link #askForPlace} has asked for, and asks for what follows if that doesn't tell the place yet.
     *
     * @return whether it is to be called again when the other segments have asked, too
     */
    default boolean askForRestOfPlaces(SearchLimit work) throws IOException
    {
        return false;
    }

    /**
     * Asks for the first row from the place on. Can wait for what tells where it is.
     */
    default void askForFirstRow(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
    {
        askForFirstRow(token);
    }

    /**
     * @param rowCount of all rows that there are
     * @return about how many of them the search can want at all if these are few, 0 only if there are none, or -1 if they are many
     */
    default int fewWanted(int rowCount)
    {
        return -1;
    }

    /**
     * Looks at all rows. Only called if {@link #fewWanted} says that there are few.
     *
     * @return the rows that the search can want, ascending
     */
    default int[] wanted(int rowCount)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Leaves out the rows whose documents are known to be replaced by newer ones, and those of documents that the caller looks at itself.
     *
     * @return how many are left, in their order from the first place on
     */
    default int withoutDead(int[] rows, int size)
    {
        return size;
    }
}
