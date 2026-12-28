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

/**
 * The keys of a segment in ascending order, each with its rows.
 */
public interface KeySource extends Closeable
{
    /**
     * @return whether there is another key, which then is the current one
     */
    boolean advance() throws IOException;

    /**
     * @return the array of the current key, which the next call of {@link #advance} may change or replace
     */
    byte[] key();

    int length();

    /**
     * @return how many of the first bytes of the current key are the same as in the one before
     */
    int shared();

    /**
     * @return how many rows the current key has
     */
    int count();

    /**
     * Writes the rows of the current key, each once.
     */
    void rows(int[] rows, int offset) throws IOException;

    /**
     * @return whether the writer of a segment makes the current entry itself, so that a merge leaves it out
     */
    default boolean isDerived()
    {
        return false;
    }

    /**
     * Has to be called when there is no other key, before what was made of the keys is used.
     *
     * @throws org.apache.cassandra.io.sstable.CorruptSSTableException if the keys or rows aren't as they were written
     */
    default void finish() throws IOException
    {
    }

    @Override
    void close();
}
