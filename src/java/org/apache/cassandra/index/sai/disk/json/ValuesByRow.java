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

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import javax.annotation.Nullable;

/**
 * For each row of a {@link MemorySegment} the typed value at one path, for sorts whose filter leaves few of the first rows in the order. The writer
 * sets the values of the rows that come after it was made, and a reader those of the rows before.
 */
final class ValuesByRow
{
    private static final int CHUNK_SHIFT = 10;
    private static final int CHUNK_ROWS = 1 << CHUNK_SHIFT;
    /** Of an array on the heap without its elements. */
    private static final int ARRAY_BYTES = 16;

    private final byte[] prefix;
    private volatile byte[][][] chunks = new byte[4][][];
    private final AtomicLong usedBytes = new AtomicLong();
    /** Whether the rows from before are there. */
    volatile boolean isComplete;

    /**
     * @param prefix of the keys with the values of the path
     */
    ValuesByRow(byte[] prefix)
    {
        this.prefix = prefix;
    }

    boolean isOf(byte[] prefix)
    {
        return Arrays.equals(this.prefix, prefix);
    }

    /**
     * Sets the value of a row if the key is one of the path.
     */
    void add(byte[] key, int start, int end, int row)
    {
        if (end - start < prefix.length || !Arrays.equals(key, start, start + prefix.length, prefix, 0, prefix.length))
            return;
        byte[] value = Arrays.copyOfRange(key, start + prefix.length, end);
        countBytes(value);
        set(row, value);
    }

    /**
     * To be called once for a value that is set, as several rows can share it.
     */
    void countBytes(byte[] value)
    {
        usedBytes.addAndGet(ARRAY_BYTES + value.length);
    }

    void set(int row, byte[] value)
    {
        int index = row >>> CHUNK_SHIFT;
        byte[][][] current = chunks;
        byte[][] chunk = index < current.length ? current[index] : null;
        if (chunk == null)
            chunk = addChunk(index);
        chunk[row & CHUNK_ROWS - 1] = value;
    }

    private synchronized byte[][] addChunk(int index)
    {
        byte[][][] current = chunks;
        if (index >= current.length)
            current = Arrays.copyOf(current, Math.max(index + 1, 2 * current.length));
        if (current[index] == null)
        {
            current[index] = new byte[CHUNK_ROWS][];
            usedBytes.addAndGet(ARRAY_BYTES + (long) CHUNK_ROWS * Integer.BYTES);
        }
        chunks = current;
        return current[index];
    }

    /**
     * @return the value, or {@code null} if the document lacks the path
     */
    @Nullable
    byte[] get(int row)
    {
        byte[][][] current = chunks;
        int index = row >>> CHUNK_SHIFT;
        return index >= current.length || current[index] == null ? null : current[index][row & CHUNK_ROWS - 1];
    }

    long usedBytes()
    {
        return usedBytes.get();
    }
}
