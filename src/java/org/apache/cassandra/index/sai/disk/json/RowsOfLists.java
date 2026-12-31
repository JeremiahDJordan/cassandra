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
import java.util.List;
import java.util.function.LongPredicate;

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The rows that at least one of many lists has, in ascending order and each once. They are marked in a set of bits for one part of the segment after the other, which takes a
 * fraction of the time of a merge row by row.
 */
final class RowsOfLists implements MarkedRows, RowsOnDisk
{
    /** A part has about so many rows of each list at first, as the start of a page is there soon. It grows as long as the next ones follow soon. */
    private static final int ROWS_OF_A_LIST = 16;
    private static final int MAX_ROWS_OF_A_PART = 1 << 20;
    private static final int MAX_PLACES_ASKED = 1024;
    /** Of fewer marks nobody keeps count. */
    private static final int MIN_WORDS_HELD = 128;
    /** How many lists are timed together at first to avoid checking the clock on each one. More are timed at once when the first ones were fast. */
    private static final int LISTS_TIMED_FIRST = 4;
    private static final int MAX_LISTS_TIMED = 16;

    private final PostingList[] lists;
    /** The first row of each list that isn't marked yet. */
    private final int[] next;
    private final int rowCount;
    /** Of all lists. */
    private final long entries;
    private final int firstPart;
    @Nullable
    private final SearchLimit work;
    private final LongPredicate canHold;
    /** Whether a list had to be read from the disk. From then on the lists are asked for before they are read. */
    private boolean isSlow;
    private final long maxAskedBytes;

    private int part;
    private long[] bits = new long[0];
    /** What is known, from the first row to the one after the last. */
    private int start;
    private int end;
    /** The row of the first bit. */
    private int firstMarked;
    /** The one after the last row that was given out. */
    private int row;

    /**
     * @param lists not empty; closed with this
     * @param work of the search, {@code null} for none
     * @param canHold gets the bytes of all marks before the memory for them is taken. If it refuses them fewer rows are marked at once
     */
    RowsOfLists(List<PostingList> lists, int rowCount, @Nullable SearchLimit work, LongPredicate canHold)
    {
        this.canHold = canHold;
        this.lists = lists.toArray(new PostingList[0]);
        this.next = new int[this.lists.length];
        Arrays.fill(next, -1);
        this.rowCount = rowCount;
        this.work = work;
        long all = 0;
        for (PostingList list : lists)
            all += list.size();
        this.entries = all;
        this.firstPart = (int) Math.max(Long.SIZE, Math.min(MAX_ROWS_OF_A_PART, (double) ROWS_OF_A_LIST * lists.size() * rowCount / Math.max(1, entries)));
        this.part = firstPart;
        this.isSlow = hasWaited(this.lists[0]);
        this.maxAskedBytes = this.lists[0] instanceof RowList ? ((RowList) this.lists[0]).maxAskedBytes() : SegmentReader.MAX_ASKED_BYTES;
    }

    void reuseBits(RowsOfLists closed)
    {
        bits = closed.bits;
    }

    /**
     * Marks all rows of the segment, so that {@link #contains} can be asked in any order. Must be called before anything else, if there is memory for them.
     */
    void markAll() throws IOException
    {
        mark(0, rowCount);
    }

    /**
     * Asks for the first part of the rows of the first run and for where the others start.
     */
    @Override
    public void askForRows(int[] runs, int count)
    {
        int[] starts = RowRuns.starts(runs);
        boolean areFew = (long) lists.length * starts.length <= MAX_PLACES_ASKED;
        for (PostingList list : lists)
        {
            if (!(list instanceof RowList))
                continue;
            ((RowList) list).readAhead(starts[0], Math.min(rowCount - 1, starts[0] + firstPart));
            if (areFew && starts.length > 1)
                ((RowList) list).askForTests(starts, 0, starts.length);
        }
    }

    /**
     * Marks the rows of the next part, from the row on.
     */
    private void mark(int from) throws IOException
    {
        mark(from, end > 0 && from - end < part ? Math.min(MAX_ROWS_OF_A_PART, 2 * part) : firstPart);
    }

    private void mark(int from, int rows) throws IOException
    {
        part = fitting(rows);
        firstMarked = rowCount;
        int asked = 0;
        int timed = 0;
        int listsTimed = LISTS_TIMED_FIRST;
        long started = nanoTime();
        for (int i = 0; i < lists.length; i++)
        {
            if (next[i] < from)
            {
                asked = readAhead(i, asked, from, from);
                next[i] = lists[i].advance(from);
                if (!isSlow && ++timed == listsTimed)
                {
                    isSlow = SegmentReader.isSlow(started);
                    started = nanoTime();
                    timed = 0;
                    listsTimed = Math.min(MAX_LISTS_TIMED, 2 * listsTimed);
                }
                isSlow = isSlow || hasWaited(lists[i]);
            }
            firstMarked = Math.min(firstMarked, next[i]);
        }
        start = from;
        end = (int) Math.min(rowCount, (long) firstMarked + part);
        // as if the entries were spread evenly
        if (work != null)
            work.spend((int) Math.min(Integer.MAX_VALUE, SearchSteps.ENTRY * (lists.length + entries * (end - firstMarked) / rowCount)));

        int words = (end - firstMarked + Long.SIZE - 1) / Long.SIZE;
        if (bits.length < words)
            bits = new long[words];
        else
            Arrays.fill(bits, 0, words, 0);
        asked = 0;
        for (int i = 0; i < lists.length; i++)
        {
            if (next[i] >= end)
                continue;
            asked = readAhead(i, asked, firstMarked, end);
            next[i] = MarkedRows.mark(lists[i], next[i], bits, firstMarked, end);
            isSlow = isSlow || hasWaited(lists[i]);
        }
    }

    private int fitting(int rows)
    {
        long words = (rows + Long.SIZE - 1L) / Long.SIZE;
        int held = Math.max(bits.length, MIN_WORDS_HELD);
        return words <= held || canHold.test(words * Long.BYTES) ? rows : held * Long.SIZE;
    }

    private static boolean hasWaited(PostingList list)
    {
        return list instanceof RowList && ((RowList) list).hasWaited();
    }

    /**
     * Asks for the rows of the next lists, if these have to be read from the disk and weren't asked for.
     *
     * @param asked the first list that wasn't
     * @return the same after it
     */
    private int readAhead(int list, int asked, int firstRow, int lastRow)
    {
        if (!isSlow || list < asked)
            return asked;
        long bytes = 0;
        RowList last = null;
        for (asked = list; asked < lists.length && bytes < maxAskedBytes; asked++)
        {
            if (lists[asked] instanceof RowList && next[asked] < lastRow)
            {
                last = (RowList) lists[asked];
                int bytesOfList = last.readAhead(Math.max(firstRow, next[asked]), lastRow);
                if (bytesOfList < 0 && asked > list)
                    break;
                bytes += Math.max(0, bytesOfList);
            }
        }
        if (last != null)
            last.startAsked();
        return asked;
    }

    @Override
    public int mark(long[] marked, int firstRow, int endRow) throws IOException
    {
        int limit = Math.min(endRow, rowCount);
        for (int from = row - 1; from < limit; from = end)
        {
            if (from >= end)
                mark(from);
            int first = Math.max(from, firstMarked);
            RowSet.addBits(bits, first - firstMarked, marked, first - firstRow, Math.min(limit, end) - first);
        }
        return advance(endRow);
    }

    @Override
    public int nextPosting() throws IOException
    {
        while (row < rowCount)
        {
            if (row >= end)
                mark(row);
            int found = nextMarked(Math.max(row, firstMarked));
            row = found + 1;
            if (found < end)
                return found;
            row = end;
        }
        return END_OF_STREAM;
    }

    private int nextMarked(int from)
    {
        int bit = from - firstMarked;
        int words = (end - firstMarked + Long.SIZE - 1) / Long.SIZE;
        for (int word = bit >> 6; word < words; word++)
        {
            long marked = bits[word];
            if (word == bit >> 6)
                marked &= -1L << bit;
            if (marked != 0)
                return firstMarked + word * Long.SIZE + Long.numberOfTrailingZeros(marked);
        }
        return end;
    }

    /**
     * @param target after the last row that was given out
     */
    @Override
    public int advance(int target) throws IOException
    {
        row = Math.max(row, target);
        return nextPosting();
    }

    /**
     * @return whether {@link #contains} can still tell for the row, as it doesn't go back
     */
    boolean knows(int target)
    {
        return target >= start;
    }

    boolean contains(int target) throws IOException
    {
        if (target >= end)
            mark(target);
        int bit = target - firstMarked;
        return bit >= 0 && (bits[bit >> 6] & 1L << bit) != 0;
    }

    @Override
    public int size()
    {
        return (int) Math.min(rowCount, entries);
    }

    @Override
    public void close()
    {
        for (PostingList list : lists)
            FileUtils.closeQuietly(list);
    }
}
