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

package org.apache.cassandra.index.sai.disk.v1.postings;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * A {@link PostingList} that merges more sorted posting lists than it keeps open into their union, which returns each
 * posting once. See {@link #merge}.
 * <p>
 * The merge reads the postings of all the lists in a window of rows into a bit set, one list after the other, and
 * returns the rows of the bit set. The walk of the source reads the first window, and closes each list after it
 * records its next posting, its last posting and its id. A read past the window reads the next one, which is larger. It
 * opens the recorded lists that have postings in the window again, except for a last posting, which is in the record.
 * It opens a list that takes up a small part of the window only when it is past the next posting of the list, so a read
 * that skips rows doesn't open the lists that it skips.
 * <p>
 * The number of records is bounded. Above the bound the merge drops them, and walks the source again for a window.
 */
@NotThreadSafe
public final class LazyMergePostingList implements PostingList
{
    /**
     * The number of postings that the lists should have on average in the first window. To read them takes about as long
     * as to open the list, so neither a short read nor one that opens the lists again pays much more than it has to.
     */
    private static final int POSTINGS_PER_LIST = 16;
    /** With a row limit, at least one of this many lists should have a posting in the first window. */
    private static final int LISTS_PER_POSTING = 4;
    /** The walk cuts the first window once it has this many times the postings that it should have. */
    private static final int MAX_WINDOW_EXCESS = 4;
    /** How many times larger each window is than the one before it, unless the read skipped more than a window. */
    private static final int WINDOW_GROWTH = 16;
    /** A list is narrow if a window has more than this many times the rows from its next to its last posting. */
    private static final int NARROW_LIST_FACTOR = 16;
    /** With more rows per posting than this, a bit set with a bit for each row takes more memory than a sparse one. */
    private static final int SPARSE_ROWS_PER_POSTING = 64;
    /** The largest length of a {@link SparseFixedBitSet}, which rounds it up to a multiple of 4096. */
    private static final int MAX_WINDOW_ROWS = Integer.MAX_VALUE - 4095;
    /** The largest number of closed lists to record (16 bytes each), per list that can be open. */
    private static final int RECORDS_PER_OPEN_LIST = 32;

    private final Source source;
    private final int maxCapacity;
    /** The number of postings that the first {@link #maxCapacity} lists should have in the first window. */
    private final long firstWindowPostings;
    /** The lists that were closed before their end. */
    private ClosedLists closedLists;
    /** The total number of postings in all matching posting lists, including duplicate postings. */
    private long size;
    /** The largest last posting of the lists. */
    private int lastPosting;
    /** The smallest row that the next read can return. */
    private int nextRow;
    /** The last row that a read can return. */
    private int lastRow;
    /** The postings of all lists from {@link #windowStart} to {@link #windowEnd}. */
    private BitSet window;
    private int windowStart;
    private int windowEnd;
    /**
     * The narrow lists of the window in the order of their next postings, which are in the window already: the next
     * posting in the upper half, and the index of the record in the lower one.
     */
    private long[] narrowLists = new long[0];
    /** The index of the first of {@link #narrowLists} that the merge did not get to. */
    private int nextNarrowList;
    /** The number of rows that the window should have. */
    private double windowRows;
    /** The number of postings that can be read before the window is cut. */
    private long postingsAllowed;
    private boolean closed;

    /**
     * Merges the posting lists of the source for a read without a row limit, see {@link #merge(Source, int, int)}.
     */
    public static PostingList merge(Source source, int maxCapacity) throws IOException
    {
        return merge(source, Integer.MAX_VALUE, maxCapacity);
    }

    /**
     * Merges the posting lists of the source, of which it takes ownership: the returned posting list closes it, and
     * so does this method if it fails. If there are no more than {@code maxCapacity} non-empty lists, they are all
     * kept open and merged by a {@link MergePostingList}.
     *
     * @param expectedRows the number of rows that the read is expected to need. A value less than 1 counts as 1.
     * @param maxCapacity the largest number of open posting lists. A value less than 1 counts as 1.
     */
    public static PostingList merge(Source source, int expectedRows, int maxCapacity) throws IOException
    {
        maxCapacity = Math.max(1, maxCapacity);
        List<OrdinalPostingList> lists = new ArrayList<>();
        long[] ids = new long[Math.min(16, maxCapacity)];
        PostingList merged;
        try
        {
            for (long id = source.nextPostingListId(); id >= 0; id = source.nextPostingListId())
            {
                if (lists.size() == maxCapacity)
                {
                    List<OrdinalPostingList> open = lists;
                    lists = null;
                    LazyMergePostingList lazy = new LazyMergePostingList(source, open, ids, id, Math.max(1, expectedRows), maxCapacity);
                    if (lazy.hasRows())
                        return lazy;
                    lazy.close();
                    return PostingList.EMPTY;
                }

                OrdinalPostingList postings = source.open(id);
                if (postings.isEmpty())
                {
                    postings.close();
                    continue;
                }
                if (lists.size() == ids.length)
                    ids = Arrays.copyOf(ids, Math.min(2 * ids.length, maxCapacity));
                ids[lists.size()] = id;
                lists.add(postings);
            }
            merged = MergePostingList.merge(lists);
        }
        catch (Throwable t)
        {
            try
            {
                if (lists != null)
                    FileUtils.closeQuietly(lists);
            }
            finally
            {
                FileUtils.closeQuietly(source);
            }
            throw t;
        }
        return merged.onClose(source);
    }

    /**
     * Takes over the open lists, with their ids, and walks the rest of the source from the given id. It closes all the
     * lists, but not the source.
     */
    private LazyMergePostingList(Source source, List<OrdinalPostingList> lists, long[] ids, long nextId, int expectedRows, int maxCapacity) throws IOException
    {
        this.source = source;
        this.maxCapacity = maxCapacity;
        this.firstWindowPostings = Math.min((long) POSTINGS_PER_LIST * maxCapacity, Math.max(maxCapacity / LISTS_PER_POSTING, expectedRows));
        this.closedLists = new ClosedLists(Math.min(maxCapacity, expectedRows));
        int taken = 0;
        try
        {
            nextRow = source.firstRow();
            lastRow = Math.min(source.lastRow(), END_OF_STREAM - 1);
            if (nextRow > lastRow)
                return;

            for (OrdinalPostingList postings : lists)
                count(postings);
            windowRows = firstWindowPostings * (lastPosting + 1.0) / size;
            startWindow(nextRow);
            while (taken < lists.size())
            {
                source.checkpoint();
                try (OrdinalPostingList postings = lists.get(taken))
                {
                    read(postings, ids[taken++], postings.lastPosting(), nextRow);
                }
            }
            for (long id = nextId; id >= 0; id = source.nextPostingListId())
            {
                try (OrdinalPostingList postings = source.open(id))
                {
                    read(postings, id, count(postings), nextRow);
                }
            }
            lastRow = Math.min(lastRow, lastPosting);
            postingsAllowed = Long.MAX_VALUE;
        }
        finally
        {
            FileUtils.closeQuietly(lists.subList(taken, lists.size()));
        }
    }

    /** Whether the walk found a posting that the read selects. */
    private boolean hasRows()
    {
        return window != null
               && (window.nextSetBit(0) != DocIdSetIterator.NO_MORE_DOCS || closedLists.firstPosting() != END_OF_STREAM);
    }

    /**
     * Counts a list of the walk.
     *
     * @return the last posting of the list
     */
    private int count(OrdinalPostingList postings)
    {
        int last = postings.lastPosting();
        lastPosting = Math.max(lastPosting, last);
        size += postings.size();
        postingsAllowed += MAX_WINDOW_EXCESS * firstWindowPostings / maxCapacity + 1;
        return last;
    }

    @Override
    public int nextPosting() throws IOException
    {
        while (nextRow <= lastRow)
        {
            if (nextRow <= windowEnd)
            {
                source.checkpoint();
                while (nextNarrowList < narrowLists.length && (int) (narrowLists[nextNarrowList] >>> 32) < nextRow)
                    readNarrowList((int) narrowLists[nextNarrowList++]);
                int row = window.nextSetBit(nextRow - windowStart);
                // a window that was cut has some postings after its end
                if (row <= windowEnd - windowStart)
                {
                    nextRow = windowStart + row + 1;
                    return windowStart + row;
                }
            }
            nextRow = Math.max(nextRow, closedLists.firstPosting());
            if (nextRow <= lastRow)
                readWindow(nextRow);
        }
        nextRow = END_OF_STREAM;
        return END_OF_STREAM;
    }

    @Override
    public int advance(int targetPosting) throws IOException
    {
        nextRow = Math.max(nextRow, targetPosting);
        return nextPosting();
    }

    /**
     * @return the total number of postings in the lists of the range. A posting that is in several lists counts
     * several times, as in {@link MergePostingList}.
     */
    @Override
    public int size()
    {
        // as in MergePostingList
        return (int) Math.min(size, Integer.MAX_VALUE);
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        FileUtils.closeQuietly(source);
    }

    /** Adds the postings of a narrow list to the window, unless the read skipped the list. */
    private void readNarrowList(int index) throws IOException
    {
        source.checkpoint();
        int last = closedLists.lastPostings[index];
        long id = closedLists.ids[index];
        if (last < nextRow)
            return;
        try (OrdinalPostingList postings = source.open(id))
        {
            read(postings, id, last, nextRow);
        }
    }

    /** Reads the postings of all lists in the next window, which starts at the given row. */
    private void readWindow(int from) throws IOException
    {
        // a read that skipped more rows than the window has can stop soon again
        int skipped = from - windowEnd - 1;
        windowRows = Math.min(WINDOW_GROWTH * windowRows, skipped > windowRows ? 2.0 * skipped : Integer.MAX_VALUE);
        startWindow(from);

        if (closedLists.dropped)
        {
            closedLists = new ClosedLists(maxCapacity);
            source.resetWalk();
            for (long id = source.nextPostingListId(); id >= 0; id = source.nextPostingListId())
            {
                try (OrdinalPostingList postings = source.open(id))
                {
                    read(postings, id, postings.lastPosting(), from);
                }
            }
            return;
        }

        // At most one list is added for each one read, so the additions don't overwrite the ones to read.
        int count = closedLists.restart();
        long[] narrow = new long[count];
        int narrowCount = 0;
        for (int i = 0; i < count; i++)
        {
            source.checkpoint();
            int posting = closedLists.postings[i];
            int last = closedLists.lastPostings[i];
            long id = closedLists.ids[i];
            if (last < from)
                continue;
            if (posting > windowEnd)
                closedLists.add(posting, last, id);
            else if (posting == last)
                window.set(posting - windowStart);
            else if (posting >= from && last <= windowEnd && last - posting < (windowEnd - from) / NARROW_LIST_FACTOR)
            {
                window.set(posting - windowStart);
                narrow[narrowCount++] = (long) posting << 32 | closedLists.record(posting, last, id);
            }
            else
            {
                try (OrdinalPostingList postings = source.open(id))
                {
                    read(postings, id, last, Math.max(posting, from));
                }
            }
        }
        narrowLists = Arrays.copyOf(narrow, narrowCount);
        Arrays.sort(narrowLists);
        nextNarrowList = 0;
        if (windowEnd == lastRow && narrowCount == 0)
            closedLists = new ClosedLists(0);
    }

    /** Creates the bit set of a window that starts at the given row. */
    private void startWindow(int from)
    {
        // a remainder smaller than the window is not worth another pass over the lists
        int rows = Math.min(lastRow - from + 1, MAX_WINDOW_ROWS);
        if (2 * windowRows < rows)
            rows = (int) windowRows + 1;
        windowStart = from;
        windowEnd = from + rows - 1;
        double postings = Math.max(firstWindowPostings, rows * (size / (lastPosting + 1.0)));
        window = rows > SPARSE_ROWS_PER_POSTING * postings ? new SparseFixedBitSet(rows) : new FixedBitSet(rows);
    }

    /**
     * Adds the postings of a new list from the given row on to the window, and records the list if it has more after
     * the window.
     */
    private void read(OrdinalPostingList postings, long id, int last, int from) throws IOException
    {
        if (last < from)
            return;
        int posting = from > 0 ? postings.advance(from) : postings.nextPosting();
        for (; posting <= windowEnd; posting = postings.nextPosting())
        {
            source.checkpoint();
            window.set(posting - windowStart);
            if (--postingsAllowed < 0)
                cutWindow(posting);
        }
        if (posting <= lastRow)
            closedLists.add(posting, last, id);
    }

    /**
     * Ends the window halfway to the given posting: its rows have more postings than the average of the first lists,
     * from which it was sized. The lists read so far can have postings after the new end, so the next window reads all
     * of them again.
     */
    private void cutWindow(int posting)
    {
        windowEnd = windowStart + (posting - windowStart) / 2;
        windowRows = Math.max(1, windowEnd - windowStart);
        // about half of the postings read are in the shorter window
        postingsAllowed = MAX_WINDOW_EXCESS * firstWindowPostings / 2;
        closedLists.drop(windowEnd + 1);
    }

    /**
     * The next posting, last posting and id of the lists that were closed before their end, in the order they were
     * closed. Above the maximum size it drops them, and keeps only the smallest posting.
     */
    private static final class ClosedLists
    {
        private final int maxSize;
        private int[] postings = new int[0];
        private int[] lastPostings = new int[0];
        private long[] ids = new long[0];
        private int size;
        private int firstPosting = END_OF_STREAM;
        private boolean dropped;

        ClosedLists(int openLists)
        {
            maxSize = (int) Math.min(Integer.MAX_VALUE, (long) RECORDS_PER_OPEN_LIST * openLists);
        }

        /** @return the smallest next posting, or {@link PostingList#END_OF_STREAM} if there is none. */
        int firstPosting()
        {
            return firstPosting;
        }

        void add(int posting, int lastPosting, long id)
        {
            firstPosting = Math.min(firstPosting, posting);
            if (dropped)
                return;
            if (size == maxSize)
            {
                drop(posting);
                return;
            }
            record(posting, lastPosting, id);
        }

        /**
         * Records a list without regard to {@link #firstPosting()} and the maximum size.
         *
         * @return the index of the record
         */
        int record(int posting, int lastPosting, long id)
        {
            if (size == postings.length)
            {
                int length = (int) Math.min(Math.max(16L, size * 2L), maxSize);
                postings = Arrays.copyOf(postings, length);
                lastPostings = Arrays.copyOf(lastPostings, length);
                ids = Arrays.copyOf(ids, length);
            }
            postings[size] = posting;
            lastPostings[size] = lastPosting;
            ids[size] = id;
            return size++;
        }

        /** Drops the records. No list has a posting before the given one that is not read. */
        void drop(int posting)
        {
            firstPosting = Math.min(firstPosting, posting);
            dropped = true;
            postings = null;
            lastPostings = null;
            ids = null;
        }

        /**
         * Starts over, but leaves the records in place until additions overwrite them.
         *
         * @return the number of records
         */
        int restart()
        {
            int count = size;
            size = 0;
            firstPosting = END_OF_STREAM;
            return count;
        }
    }

    /**
     * The rows of a segment that a read can select. The merge asks for them once, if the walk finds more lists than it
     * keeps open.
     */
    public interface Rows
    {
        /**
         * @return a lower bound of the rows that the read selects: a merge of more than {@code maxCapacity}
         * non-empty lists returns no row before it
         */
        int firstRow();

        /**
         * @return an upper bound of the rows that the read selects: the merge returns every row up to it, and may
         * return rows after it.
         */
        int lastRow();
    }

    /**
     * The posting lists of a range of terms, each identified by an id, as {@link LazyMergePostingList} reads them.
     * <p>
     * The ids are opaque to the reader of the source. The posting lists that a source opens can share resources.
     * Close them before you close the source.
     */
    public interface Source extends Rows, Closeable
    {
        /**
         * @return the id, not negative, of the next posting list of the range, or a negative value after the last one.
         * To check for query cancellation or timeout, throw an exception.
         */
        long nextPostingListId() throws IOException;

        /** Restarts the walk of {@link #nextPostingListId()} from the first posting list of the range. */
        void resetWalk() throws IOException;

        /**
         * @return a new posting list that is independent of the other posting lists that this source opened. It is
         * positioned before its first posting. The caller closes it.
         */
        OrdinalPostingList open(long postingListId) throws IOException;

        /**
         * Called for each step of the merge apart from {@link #nextPostingListId()}: each posting read, each list skipped
         * or read again, and each row returned. To check for query cancellation or timeout, throw an exception.
         */
        void checkpoint();

        /**
         * Releases the resources that the posting lists share. The caller calls this method after it closes all the
         * posting lists.
         */
        @Override
        void close() throws IOException;
    }
}
