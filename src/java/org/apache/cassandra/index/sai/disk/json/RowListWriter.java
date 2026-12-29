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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;

/**
 * Writes lists of rows in blocks of the same number of bytes, each with its first row, the number of the others, and the gaps between them
 * in as many bits as the largest one needs. A list can have a number for each row, too, after the gaps of a block. Rows are in the order of tokens, so those of a value are spread evenly, and a reader finds the
 * block of a row by its share of all rows, without a table of the blocks. The longer the list, the farther such a guess can be from the block, so the first rows of a few
 * blocks of a long list are beside its place.
 */
final class RowListWriter implements Closeable
{
    static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    static final VarHandle SHORT = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

    static final int BLOCK_BYTES = 256;
    /** The first row, the number of gaps and the bits of one. */
    static final int HEADER_BYTES = Integer.BYTES + Short.BYTES + 1;
    /** Without a gap between any two rows there is nothing to store for them. */
    static final int MAX_GAPS = 0xFFFF;
    /** One block in so many has its first row beside the place of the list, but no more than the greatest number in all. */
    static final int BLOCKS_OF_MARK = 64;
    static final int MAX_MARKS = 64;
    private static final int GAP_BITS = (BLOCK_BYTES - HEADER_BYTES) * Byte.SIZE;

    private final IndexOutput output;
    private final int[] gaps = new int[GAP_BITS];
    private final int[] numbers = new int[GAP_BITS];
    private final IntArrayList firstRows = new IntArrayList();
    private final byte[] block = new byte[BLOCK_BYTES + Long.BYTES];
    private long start = -1;
    private int first;
    private int last;
    private int count;
    private int bits;
    private int numberBits;

    RowListWriter(IndexOutput output) throws IOException
    {
        this.output = output;
        SAICodecUtils.writeHeader(output);
    }

    /**
     * Has to be called before the first row of a list with numbers.
     */
    void setNumberBits(int bits)
    {
        numberBits = bits;
    }

    void add(int row) throws IOException
    {
        add(row, 0);
    }

    /**
     * @param row greater than the last one of the list
     * @param number has no more bits than the numbers of the list
     */
    void add(int row, int number) throws IOException
    {
        if (start < 0)
        {
            start = output.getFilePointer();
            firstRows.clear();
            startBlock(row, number);
            return;
        }
        assert row > last;
        int gap = row - last - 1;
        int needed = Math.max(bits, Integer.SIZE - Integer.numberOfLeadingZeros(gap));
        if ((count + 1) * needed + (count + 2) * numberBits > GAP_BITS || count == MAX_GAPS)
        {
            writeBlock(BLOCK_BYTES);
            startBlock(row, number);
            return;
        }
        if (count < GAP_BITS)
            gaps[count] = gap;
        count++;
        if (numberBits > 0)
            numbers[count] = number;
        bits = needed;
        last = row;
    }

    private void startBlock(int row, int number)
    {
        numbers[0] = number;
        firstRows.addInt(row);
        first = row;
        last = row;
        count = 0;
        bits = 0;
    }

    private void writeBlock(int length) throws IOException
    {
        Arrays.fill(block, (byte) 0);
        INT.set(block, 0, first);
        SHORT.set(block, Integer.BYTES, (short) count);
        block[HEADER_BYTES - 1] = (byte) bits;
        if (bits > 0)
            pack(gaps, count, HEADER_BYTES * Byte.SIZE, bits);
        if (numberBits > 0)
            pack(numbers, count + 1, HEADER_BYTES * Byte.SIZE + count * bits, numberBits);
        output.writeBytes(block, 0, length);
    }

    private void pack(int[] values, int size, int bit, int bitsOfValue)
    {
        for (int i = 0; i < size; i++, bit += bitsOfValue)
            LONG.set(block, bit >>> 3, (long) LONG.get(block, bit >>> 3) | (long) values[i] << (bit & 7));
    }

    /**
     * @return where the list starts
     */
    long finishList() throws IOException
    {
        writeBlock(HEADER_BYTES + (count * bits + (numberBits > 0 ? (count + 1) * numberBits : 0) + Byte.SIZE - 1) / Byte.SIZE);
        long place = start;
        start = -1;
        numberBits = 0;
        return place;
    }

    /**
     * @param bytes the length of the list that was finished last
     * @return the first rows of some of its blocks, if it is long
     */
    int[] marks(int bytes)
    {
        int count = markCount(bytes);
        if (count == 0)
            return SegmentCursor.NO_MARKS;
        int[] marks = new int[count];
        for (int i = 0; i < marks.length; i++)
            marks[i] = firstRows.getInt(blockOfMark(i, marks.length, firstRows.size()));
        return marks;
    }

    static int markCount(int bytes)
    {
        return Math.min(MAX_MARKS, bytes / (BLOCKS_OF_MARK * BLOCK_BYTES));
    }

    static int blockOfMark(int mark, int marks, int blocks)
    {
        return (int) ((mark + 1L) * blocks / (marks + 1));
    }

    long position()
    {
        return output.getFilePointer();
    }

    void finish() throws IOException
    {
        SAICodecUtils.writeFooter(output);
    }

    @Override
    public void close() throws IOException
    {
        output.close();
    }
}
