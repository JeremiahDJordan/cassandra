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

/**
 * Lists of rows that grow while they are read. A list is a chain of slices, each twice as long as the one before up to a
 * limit; the last place of a slice has the address of the next one. One thread writes; a reader may read as many rows of a
 * list as a count says that it has read from memory written after the rows.
 */
final class RowSlices
{
    private static final int BLOCK_SHIFT = 13;
    private static final int BLOCK_SIZE = 1 << BLOCK_SHIFT;
    private static final int BLOCK_MASK = BLOCK_SIZE - 1;
    /** Rows of the first slice. */
    private static final int FIRST = 3;
    /** Rows of the longest slices. */
    static final int LONGEST = 1023;
    /** 3 + 7 + 15 + 31 + 63 + 127 + 255 + 511. */
    private static final int ROWS_BEFORE_THE_LONGEST = 1012;

    /** Within a short list, the place of each row in its slice, then the length of the slice. */
    private static final int[] PLACES = new int[ROWS_BEFORE_THE_LONGEST];
    static
    {
        int index = 0;
        for (int length = FIRST; length < LONGEST; length = longer(length))
        {
            for (int place = 0; place < length; place++)
                PLACES[index++] = place << 16 | length;
        }
        assert index == ROWS_BEFORE_THE_LONGEST;
    }

    private volatile int[][] blocks = new int[16][];
    private volatile int end;

    /**
     * Starts a list with two rows.
     *
     * @return its address
     */
    int first(int row, int second)
    {
        int slice = allocate(FIRST + 1);
        int[] block = blocks[slice >>> BLOCK_SHIFT];
        int place = slice & BLOCK_MASK;
        block[place] = row;
        block[place + 1] = second;
        return slice;
    }

    /**
     * @param last the address of the last slice of the list
     * @param count the rows of the list so far
     * @return the address of the slice that has the row, or -1 if it was already there
     */
    int append(int last, int count, int row)
    {
        int index = count - 1;
        int length = index < PLACES.length ? PLACES[index] & 0xffff : LONGEST;
        int place = index < PLACES.length ? PLACES[index] >>> 16 : (index - PLACES.length) % LONGEST;
        int[] block = blocks[last >>> BLOCK_SHIFT];
        if (block[(last & BLOCK_MASK) + place] == row)
            return -1;
        place++;
        if (place < length)
        {
            block[(last & BLOCK_MASK) + place] = row;
            return last;
        }
        int slice = allocate(longer(length) + 1);
        blocks[slice >>> BLOCK_SHIFT][slice & BLOCK_MASK] = row;
        block[(last & BLOCK_MASK) + length] = slice;
        return slice;
    }

    void read(int start, int count, int[] rows, int offset)
    {
        int length = FIRST;
        int slice = start;
        int left = count;
        while (left > 0)
        {
            int[] block = blocks[slice >>> BLOCK_SHIFT];
            int place = slice & BLOCK_MASK;
            int copied = Math.min(left, length);
            System.arraycopy(block, place, rows, offset, copied);
            offset += copied;
            left -= copied;
            if (left > 0)
                slice = block[place + length];
            length = longer(length);
        }
    }

    /**
     * As {@link #read(int, int, int[], int)}, without an array for all of them.
     */
    void read(int start, int count, RowSet.Builder rows)
    {
        int length = FIRST;
        int slice = start;
        for (int left = count; left > 0; left -= length, length = longer(length))
        {
            int[] block = blocks[slice >>> BLOCK_SHIFT];
            int place = slice & BLOCK_MASK;
            rows.add(block, place, place + Math.min(left, length));
            if (left > length)
                slice = block[place + length];
        }
    }

    /** One slice at a time, for a walk over a large group of equal values. */
    final class Reader
    {
        private int slice;
        private int left;
        private int length = FIRST;

        Reader(int start, int count)
        {
            slice = start;
            left = count;
        }

        boolean hasNext()
        {
            return left > 0;
        }

        int next(int[] rows)
        {
            int[] block = blocks[slice >>> BLOCK_SHIFT];
            int place = slice & BLOCK_MASK;
            int size = Math.min(left, length);
            System.arraycopy(block, place, rows, 0, size);
            left -= size;
            if (left > 0)
                slice = block[place + length];
            length = longer(length);
            return size;
        }
    }

    long size()
    {
        return (long) end * Integer.BYTES;
    }

    private static int longer(int length)
    {
        return Math.min(LONGEST, 2 * length + 1);
    }

    /**
     * @return whether there is so little space for more rows that a new memtable should take them
     */
    boolean isNearlyFull()
    {
        return end > Integer.MAX_VALUE / 4 * 3;
    }

    private int allocate(int length)
    {
        int slice = end;
        // the addresses are ints
        if (slice > Integer.MAX_VALUE - 2 * BLOCK_SIZE)
            throw new IllegalStateException("No space for more rows in a memtable of a JSON index");
        if ((slice & BLOCK_MASK) + length > BLOCK_SIZE)
            slice = (slice + BLOCK_MASK) & ~BLOCK_MASK;
        int index = slice >>> BLOCK_SHIFT;
        int[][] current = blocks;
        if (index == current.length)
            current = Arrays.copyOf(current, 2 * index);
        if (current[index] == null)
        {
            current[index] = new int[BLOCK_SIZE];
            blocks = current;
        }
        end = slice + length;
        return slice;
    }
}
