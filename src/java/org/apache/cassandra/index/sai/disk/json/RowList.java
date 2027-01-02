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
import java.util.Arrays;

import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.index.sai.disk.json.RowListWriter.BLOCK_BYTES;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.HEADER_BYTES;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.INT;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.LONG;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.MAX_GAPS;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.SHORT;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.blockOfMark;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Reads a list of {@link RowListWriter}, from its start to its end or at any row.
 */
final class RowList implements MarkedRows, RowsOnDisk
{
    private static final int FIRST_READ_BYTES = 1 << 14;
    private static final int MAX_READ_BYTES = 1 << 17;
    /** The rows aren't spread evenly, and a test looks at the start of the next block. */
    private static final int BLOCKS_BESIDE_GUESS = 2;

    private final SegmentReader segment;
    final RandomAccessReader input;
    private final boolean isInputShared;
    private long start;
    private int bytes;
    private int blocks;
    private int size;
    private int numberBits;
    /** The first rows of some blocks, see {@link RowListWriter#blockOfMark}. */
    private int[] marks;

    private byte[] data;
    private int block;
    private int first;
    /** The first row of the next block, or -1 if it wasn't read. */
    private int firstOfNext;
    private int firstRead;
    private int row;
    /** The one before it, or itself at the start of a block. */
    private int rowBefore;
    /** Of the current block, how many rows come after its first, how many after the last one returned, and where they are. */
    private int gaps;
    private int left;
    private int bits;
    private int bit;
    private long mask;
    /** How much was read ahead last, and up to where. */
    private int readBytes;
    private long endOfRead;
    /** Up to where the list was asked for before it was read, and how much of it. */
    private long endOfAsked;
    private int askedBytes;
    private long lastPage = -1;
    private boolean hasWaited;

    /**
     * @param isInputShared with other lists that the same thread reads, so that it stays open
     */
    RowList(SegmentReader segment, RandomAccessReader input, boolean isInputShared)
    {
        this.segment = segment;
        this.input = input;
        this.isInputShared = isInputShared;
        this.hasWaited = segment.isAsking();
    }

    /**
     * Called when several lists were asked for.
     */
    void startAsked()
    {
        segment.startAsked();
    }

    /**
     * @param bytes the length of the list
     * @param size the number of its rows
     * @param numberBits of the number of each row, or 0 if there are none
     * @param marks the first rows of some blocks
     */
    RowList open(long start, int bytes, int size, int numberBits, int[] marks)
    {
        this.start = start;
        this.bytes = bytes;
        this.blocks = (bytes + BLOCK_BYTES - 1) / BLOCK_BYTES;
        this.size = size;
        this.numberBits = numberBits;
        this.marks = marks;
        this.block = -1;
        this.first = -1;
        this.firstOfNext = -1;
        this.row = -1;
        this.left = 0;
        return this;
    }

    /**
     * @return the same list from its start on
     */
    RowList copy()
    {
        RowList copy = segment.rowList().open(start, bytes, size, numberBits, marks);
        copy.endOfAsked = endOfAsked;
        copy.askedBytes = askedBytes;
        return copy;
    }

    int pages()
    {
        return bytes / PageAware.PAGE_SIZE + 1;
    }

    /**
     * Asks for the list, or for the first part of a long one, before several lists are read by turns.
     */
    void readAhead()
    {
        endOfAsked = start + Math.min(bytes, MAX_READ_BYTES);
        askedBytes = MAX_READ_BYTES / 2;
        long from = PageAware.pageStart(start);
        long to = PageAware.pageLimit(endOfAsked - 1);
        if (segment.isAsking())
            endOfAsked = Math.min(endOfAsked, segment.askForRows(from, to));
        else
            segment.readRowsAhead(from, to);
    }

    /**
     * Asks for the pages that probably have the rows from the first to the last one, as if the rows of the list were spread evenly.
     *
     * @return how many bytes were asked for, or -1 if none of them can be asked for yet
     */
    int readAhead(int firstRow, int lastRow)
    {
        long from = Math.max(endOfRead, PageAware.pageStart(placeOf(firstRow)));
        long to = Math.min(from + SegmentReader.MAX_ASKED_BYTES, PageAware.pageLimit(placeOf(lastRow)));
        if (from >= to)
            return 0;
        long end = segment.askForRows(from, to);
        if (end <= from)
            return -1;
        endOfAsked = Math.min(start + bytes, end);
        askedBytes = (int) (end - from);
        return askedBytes;
    }

    /**
     * Asks for what {@link #advance} reads to get to the first row of each run, and for so many rows from the first one on.
     */
    @Override
    public void askForRows(int[] runs, int count)
    {
        int firstRow = runs[0];
        if (firstRow >= segment.rowCount())
            return;
        askForTests(RowRuns.starts(runs), 0, runs.length / 2);
        readAhead(firstRow, (int) Math.min(segment.rowCount() - 1, firstRow + (long) count * segment.rowCount() / size));
    }

    /**
     * Asks for the parts of the list that probably have the rows, which are tested next, without starting to load them.
     *
     * @return the index of the first row that couldn't be asked for, or size
     */
    int askForTests(int[] rows, int first, int size)
    {
        if (blocks == 1)
            return size;
        long startOfPages = 0;
        long endOfPages = 0;
        for (int i = first; i < size; i++)
        {
            int next = Arrays.binarySearch(marks, rows[i]);
            next = next < 0 ? -next - 1 : next + 1;
            int low = next > 0 ? blockOfMark(next - 1, marks.length, blocks) : 0;
            int lowRow = next > 0 ? marks[next - 1] : 0;
            int high = next < marks.length ? blockOfMark(next, marks.length, blocks) : blocks;
            int highRow = next < marks.length ? marks[next] : segment.rowCount();
            int guess = low + (int) ((long) (rows[i] - lowRow) * (high - low) / Math.max(1, highRow - lowRow));
            long from = PageAware.pageStart(start + (long) Math.max(0, guess - BLOCKS_BESIDE_GUESS) * BLOCK_BYTES);
            long to = start + Math.min(bytes, (long) (guess + BLOCKS_BESIDE_GUESS + 1) * BLOCK_BYTES);
            long end = PageAware.pageLimit(to - 1);
            // rows near to each other have the same pages
            if (from >= startOfPages && end <= endOfPages)
                continue;
            if (segment.askForRows(from, end) < end)
                return i;
            startOfPages = from;
            endOfPages = end;
        }
        return size;
    }

    private long placeOf(int row)
    {
        return start + Math.min(bytes - 1, (long) bytes * row / segment.rowCount());
    }

    private void load(int next, boolean readAhead) throws IOException
    {
        long offset = (long) next * BLOCK_BYTES;
        long place = start + offset;
        if (place < endOfAsked)
        {
            readBytes = askedBytes;
            endOfRead = PageAware.pageLimit(endOfAsked - 1);
        }
        else if (!readAhead || next <= block || next == 0 || place >= endOfRead + Math.max(FIRST_READ_BYTES, readBytes))
        {
            readBytes = 0;
            endOfRead = PageAware.pageLimit(place);
        }
        else if (place >= endOfRead)
        {
            // several pages near to each other, so more will follow
            readBytes = Math.min(MAX_READ_BYTES, Math.max(FIRST_READ_BYTES, 2 * readBytes));
            endOfRead = PageAware.pageLimit(start + Math.min(bytes, offset + readBytes) - 1);
            if (hasWaited)
                segment.readRowsAhead(PageAware.pageStart(place), endOfRead);
        }
        if (data == null)
            data = new byte[BLOCK_BYTES + Long.BYTES];
        long started = startRead(place);
        input.seek(place);
        input.readFully(data, 0, (int) Math.min(BLOCK_BYTES, bytes - offset));
        endRead(started);
        block = next;
        first = (int) INT.get(data, 0);
        firstOfNext = -1;
        gaps = (short) SHORT.get(data, Integer.BYTES) & MAX_GAPS;
        bits = data[HEADER_BYTES - 1];
        if (first < 0 || first >= segment.rowCount() || bits < 0 || bits >= Integer.SIZE
            || HEADER_BYTES * Byte.SIZE + (long) gaps * bits + (gaps + 1L) * numberBits > BLOCK_BYTES * Byte.SIZE)
            throw segment.damagedRows("The block " + next + " of the list at " + start + " has a wrong head");
        mask = (1L << bits) - 1;
        rewindBlock();
    }

    private void rewindBlock()
    {
        row = rowBefore = first;
        left = gaps;
        bit = HEADER_BYTES * Byte.SIZE;
    }

    @Override
    public int nextPosting() throws IOException
    {
        if (left == 0)
        {
            if (block + 1 == blocks)
                return END_OF_STREAM;
            load(block + 1, true);
            return row;
        }
        left--;
        rowBefore = row;
        row += 1 + (int) ((long) LONG.get(data, bit >>> 3) >>> (bit & 7) & mask);
        bit += bits;
        return row;
    }

    /**
     * Reads the next rows.
     *
     * @return how many there were
     */
    int next(int[] rows, int from, int to) throws IOException
    {
        int next = from;
        while (next < to)
        {
            if (left == 0)
            {
                if (block + 1 == blocks)
                    break;
                load(block + 1, true);
                rows[next++] = row;
            }
            int count = Math.min(left, to - next);
            int value = row;
            int position = bit;
            for (int i = 0; i < count; i++, position += bits)
            {
                value += 1 + (int) ((long) LONG.get(data, position >>> 3) >>> (position & 7) & mask);
                rows[next + i] = value;
            }
            row = value;
            rowBefore = value;
            bit = position;
            left -= count;
            next += count;
        }
        return next - from;
    }

    @Override
    public int mark(long[] marked, int firstRow, int endRow) throws IOException
    {
        int next = row;
        while (next < endRow)
        {
            int position = bit;
            int count = left;
            while (next < endRow)
            {
                marked[next - firstRow >> 6] |= 1L << next - firstRow;
                if (count == 0)
                    break;
                next += 1 + (int) ((long) LONG.get(data, position >>> 3) >>> (position & 7) & mask);
                position += bits;
                count--;
            }
            boolean isBlockOver = next < endRow;
            row = next;
            rowBefore = next;
            bit = position;
            left = count;
            if (isBlockOver)
                next = nextPosting();
        }
        return next;
    }

    @Override
    public int size()
    {
        return size;
    }

    @Override
    public int advance(int target) throws IOException
    {
        if (moveTo(target, true) && row >= target)
            return row;
        int next;
        do
        {
            next = nextPosting();
        }
        while (next < target);
        return next;
    }

    boolean contains(int target) throws IOException
    {
        return contains(target, true);
    }

    boolean contains(int target, boolean readAhead) throws IOException
    {
        goTo(target, readAhead);
        return row == target;
    }

    /**
     * @param target any row, also one before the current one
     * @return the row, or the first one after it if the list doesn't have it
     */
    int seek(int target) throws IOException
    {
        goTo(target, true);
        if (row >= target)
            return row;
        if (block + 1 == blocks)
            return END_OF_STREAM;
        if (firstOfNext < 0)
            firstOfNext = firstOf(block + 1);
        if (firstOfNext < target)
            throw segment.damagedRows("The block " + (block + 1) + " of the list at " + start + " starts with row " + firstOfNext);
        return firstOfNext;
    }

    /**
     * Goes to a row, or to the first one after it in its block, or to the last one of the block.
     */
    private void goTo(int target, boolean readAhead) throws IOException
    {
        if (block >= 0 && target < row)
        {
            if (target > rowBefore)
                return;
            if (target < first && block > 0)
                open(start, bytes, size, numberBits, marks);
            else
                rewindBlock();
        }
        moveTo(target, readAhead);
        while (row < target && left > 0)
            nextPosting();
    }

    /**
     * @return the number of the current row
     */
    int number()
    {
        int place = HEADER_BYTES * Byte.SIZE + gaps * bits + (gaps - left) * numberBits;
        return (int) ((long) LONG.get(data, place >>> 3) >>> (place & 7) & (1L << numberBits) - 1);
    }

    /**
     * Goes to the start of the last block that starts at the row or before it, if it is after the current one, or to the first.
     *
     * @return whether it is at the start of another block
     */
    private boolean moveTo(int target, boolean readAhead) throws IOException
    {
        if (block + 1 == blocks || target <= row || target < firstOfNext)
            return false;
        int next = block < 0 ? search(target, 0, 0) : search(target, block, first);
        if (next != block)
        {
            load(next, readAhead);
            return true;
        }
        if (firstOfNext < 0)
            firstOfNext = firstOf(block + 1);
        return false;
    }

    /**
     * @param low a block that isn't after the one of the row
     * @param lowRow its first row, or one before it
     */
    private int search(int target, int low, int lowRow) throws IOException
    {
        int high = blocks;
        int highRow = segment.rowCount();
        int next = Arrays.binarySearch(marks, target);
        next = next < 0 ? -next - 1 : next + 1;
        if (next < marks.length)
        {
            high = blockOfMark(next, marks.length, blocks);
            highRow = marks[next];
        }
        if (next > 0 && blockOfMark(next - 1, marks.length, blocks) > low)
        {
            low = blockOfMark(next - 1, marks.length, blocks);
            lowRow = marks[next - 1];
        }
        int guess = low + (int) ((long) (target - lowRow) * (high - low) / Math.max(1, highRow - lowRow));
        guess = Math.min(guess, high - 1);
        int step = 1;
        if (guess == low || firstOf(guess) <= target)
        {
            low = guess;
            while (low + step < high && firstOf(low + step) <= target)
            {
                low += step;
                step *= 2;
            }
            high = Math.min(high, low + step);
        }
        else
        {
            high = guess;
            while (high - step > low && firstOf(high - step) > target)
            {
                high -= step;
                step *= 2;
            }
            low = Math.max(low, high - step);
        }
        while (high - low > 1)
        {
            int middle = low + high >>> 1;
            if (firstOf(middle) <= target)
                low = middle;
            else
                high = middle;
        }
        return low;
    }

    private int firstOf(int index) throws IOException
    {
        long place = start + (long) index * BLOCK_BYTES;
        long started = startRead(place);
        input.seek(place);
        // stored, or the compiler could read it after the clock
        firstRead = input.readInt();
        endRead(started);
        return firstRead;
    }

    /**
     * @return the time, or 0 if it isn't needed, as the page was read before or another one was slow, or it is the first one, for which {@link RowsOfLists} has a clock
     */
    private long startRead(long place)
    {
        long page = PageAware.pageStart(place);
        if (hasWaited || page == lastPage)
            return 0;
        boolean isFirst = lastPage < 0;
        lastPage = page;
        return isFirst ? 0 : nanoTime();
    }

    private void endRead(long started)
    {
        hasWaited = hasWaited || started != 0 && SegmentReader.isSlow(started);
    }

    /**
     * @return whether a page of the list after the first one wasn't in memory
     */
    boolean hasWaited()
    {
        return hasWaited;
    }

    long maxAskedBytes()
    {
        return segment.maxAskedBytes();
    }

    @Override
    public void close()
    {
        if (!isInputShared)
            input.close();
    }
}
