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
import java.util.BitSet;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;

import static com.google.common.base.Preconditions.checkState;

/**
 * A {@link PostingList} that merges more sorted posting lists than it keeps open into their union, which returns each
 * posting once. See {@link #merge}.
 * <p>
 * The walk reads each list from the source's first row on, keeps open the {@code initCapacity} lists with the smallest
 * postings (plus the one it is opening), and closes the others. When {@code initCapacity == maxCapacity} and displaced
 * lists stay within the record cap ({@link #MAX_RECORDED_PER_CAPACITY} times {@code maxCapacity}), their next posting,
 * last posting, and id are recorded; otherwise only the smallest displaced posting is tracked and the source is
 * re-walked if reads reach that bound. All postings below that bound are in the open lists. When a read reaches or
 * skips past it, the merge reads the remaining lists in geometrically growing row windows into a {@link BitSet} (or a
 * sorted {@code int[]} when sparse), keeping open lists across partial windows and skipping closed lists whose last
 * posting is before the read position. A recorded list of one remaining row is not reopened.
 */
@NotThreadSafe
public final class LazyMergePostingList implements PostingList
{
    /** Minimum estimated postings covered by the first bit-set window. */
    private static final int MIN_WINDOW_POSTINGS = 65_536;
    /** Multiplier on {@code maxCapacity} for the first bit-set window. */
    private static final int WINDOW_CAPACITY_MULTIPLE = 12;
    /** Factor by which successive bit-set windows grow until reaching {@link #lastRow}. */
    private static final int WINDOW_GROWTH = 16;
    /** Minimum span in rows per posting above which a sparse sorted array is used instead of a bit set. */
    private static final int SPARSE_BITS_PER_POSTING = 64;
    /** Minimum span in rows before considering the sparse array over a bit set. */
    private static final int MIN_SPARSE_SPAN = 65_536;
    /** Maximum displaced list records retained per unit of {@code maxCapacity} (262,144 records / 4 MiB at 8,192). */
    private static final int MAX_RECORDED_PER_CAPACITY = 32;

    private final Source source;
    /** The largest number of open posting lists allowed for this merge (used to size windows and record cap). */
    private final int maxCapacity;
    /** Maximum number of closed-list records retained in memory before falling back to re-walking the source. */
    private final int maxRecorded;
    /** The total number of postings in all matching posting lists, including duplicate postings. */
    private final int size;
    /** The first row that the read selects, see {@link Rows#firstRow()}. */
    private final int firstRow;
    /** The last row that the read selects, see {@link Rows#lastRow()}. */
    private final int lastRow;
    /** Estimated postings in {@code [firstRow, lastRow]}. */
    private final long postingsLeft;
    /** The open posting lists. */
    private final CandidateQueue queue;
    /** Posting lists closed before their end, kept in displacement order. */
    private final ClosedLists closedLists = new ClosedLists();
    /** True when displaced lists were not recorded and reading past the open lists must reset and re-walk the source. */
    private boolean recordsDropped;
    /** True once surviving lists exceeded {@link #maxRecorded}, preventing repeated record allocation on later windows. */
    private boolean recordCapExceeded;
    /** Smallest next posting among displaced lists that were not recorded, or {@link Long#MAX_VALUE}. */
    private long minUnrecorded = Long.MAX_VALUE;
    /** The last posting returned or skipped past while serving from the open lists, or -1. */
    private int lastReturned = -1;
    /** The postings of all lists in the current window {@code [restStart, restEnd]}, or null. */
    private BitSet rest;
    /** The posting of the first bit of {@link #rest}. */
    private int restStart;
    /** The next posting of {@link #rest}. */
    private int restHead;
    /** Sorted unique postings in the current window {@code [restStart, restEnd]} when sparse, or null. */
    private int[] restArray;
    private int restArrayPos;
    private int restArrayLen;
    /** Inclusive end row of the current bit-set / sparse-array window. */
    private int restEnd;
    /** Smallest next posting among remaining open and closed lists after {@link #restEnd}. */
    private int nextWindowStart;
    /** Target postings for the current bit-set window, grown geometrically across windows. */
    private long windowPostings;
    private boolean closed;

    /**
     * Merges the posting lists of the source, of which it takes ownership: the returned posting list closes it, and
     * so does this method if it fails. As long as the initial walk finds no more than {@code maxCapacity} non-empty
     * lists, it keeps them open, and if the walk ends there they are merged by a {@link MergePostingList}.
     *
     * @param maxCapacity the largest number of open posting lists. A value less than 1 counts as 1.
     */
    public static PostingList merge(Source source, int maxCapacity) throws IOException
    {
        return merge(source, maxCapacity, maxCapacity);
    }

    /**
     * Merges the posting lists of the source, keeping at most {@code initCapacity} lists open during the initial walk
     * while sizing subsequent windows and the retained-record cap from {@code maxCapacity}. When
     * {@code initCapacity < maxCapacity}, displaced lists are not retained during the initial walk, keeping open
     * readers and retained memory proportional to {@code initCapacity} for small-limit queries.
     *
     * @param initCapacity the number of open posting lists kept during the initial walk (clamped to {@code [1, maxCapacity]})
     * @param maxCapacity the largest number of open posting lists. A value less than 1 counts as 1.
     */
    public static PostingList merge(Source source, int initCapacity, int maxCapacity) throws IOException
    {
        maxCapacity = Math.max(1, maxCapacity);
        initCapacity = Math.max(1, Math.min(initCapacity, maxCapacity));
        List<PostingList> lists = new ArrayList<>();
        long[] ids = new long[Math.min(16, initCapacity)];
        LazyMergePostingList lazy = null;
        PostingList merged = null;
        try
        {
            for (long id = source.nextPostingListId(); id >= 0; id = source.nextPostingListId())
            {
                if (lists.size() == initCapacity)
                {
                    List<PostingList> open = lists;
                    lists = null;
                    lazy = new LazyMergePostingList(source, open, ids, id, initCapacity, maxCapacity);
                    break;
                }

                PostingList postings = source.open(id);
                if (postings.isEmpty())
                {
                    postings.close();
                    continue;
                }
                if (lists.size() == ids.length)
                    ids = Arrays.copyOf(ids, Math.min(2 * ids.length, initCapacity));
                ids[lists.size()] = id;
                lists.add(postings);
            }
            if (lazy == null)
                merged = MergePostingList.merge(lists);
        }
        catch (Throwable t)
        {
            if (lists != null)
                FileUtils.closeQuietly(lists);
            FileUtils.closeQuietly(source);
            throw t;
        }
        if (lazy == null)
            return merged.onClose(source);
        if (lazy.queue.head() != END_OF_STREAM)
            return lazy;
        // no list has a posting at or after the first row
        lazy.close();
        return PostingList.EMPTY;
    }

    /**
     * Takes over the open lists, with their ids, and walks the rest of the source from the given id. On failure, it
     * closes all the lists, but not the source.
     */
    private LazyMergePostingList(Source source, List<PostingList> lists, long[] ids, long nextId, int initCapacity, int maxCapacity) throws IOException
    {
        this.source = source;
        this.maxCapacity = maxCapacity;
        this.maxRecorded = (int) Math.min(Integer.MAX_VALUE, (long) MAX_RECORDED_PER_CAPACITY * maxCapacity);
        this.recordsDropped = initCapacity < maxCapacity;
        this.queue = new CandidateQueue(initCapacity);
        long size = 0;
        long left = 0;
        int from = 0;
        int last = 0;
        long segmentRows = 0;
        int taken = 0;
        int maxEndRow = -1;
        try
        {
            from = source.firstRow();
            last = Math.min(source.lastRow(), END_OF_STREAM - 1);
            segmentRows = source.lastSegmentRow() - (long) from + 1;
            if (from > last)
            {
                // the read selects no row
                taken = lists.size();
                FileUtils.close(lists);
            }
            while (taken < lists.size())
            {
                source.checkpoint();
                Candidate candidate = candidate(lists.get(taken), ids[taken++], from);
                if (candidate.head <= last)
                {
                    left += candidate.remaining();
                    maxEndRow = Math.max(maxEndRow, Math.min(last, candidate.lastPosting));
                }
                size += offer(candidate, last);
            }
            for (long id = from > last ? -1 : nextId; id >= 0; id = source.nextPostingListId())
            {
                Candidate candidate = candidate(source.open(id), id, from);
                if (candidate.head <= last)
                {
                    left += candidate.remaining();
                    maxEndRow = Math.max(maxEndRow, Math.min(last, candidate.lastPosting));
                }
                size += offer(candidate, last);
            }
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(lists.subList(taken, lists.size()));
            FileUtils.closeQuietly(queue.candidates());
            throw t;
        }
        // as in MergePostingList
        this.size = (int) Math.min(size, Integer.MAX_VALUE);
        this.firstRow = from;
        this.lastRow = maxEndRow >= 0 ? maxEndRow : last;
        long rangeRows = Math.max(0, last - (long) from + 1);
        this.postingsLeft = segmentRows <= rangeRows
                            ? left
                            : left / segmentRows * rangeRows + left % segmentRows * rangeRows / segmentRows;
        queue.startServing();
    }

    private long effectiveClosedBound()
    {
        long bound = Math.min(minUnrecorded, closedLists.bound());
        return bound == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(bound, (long) lastReturned + 1);
    }

    private boolean readNextWindow(int from) throws IOException
    {
        if (from > lastRow)
        {
            exhaustRest();
            return false;
        }
        readWindow(from);
        return true;
    }

    @Override
    public int nextPosting() throws IOException
    {
        if (rest == null && restArray == null)
        {
            long bound = effectiveClosedBound();
            if (queue.head() > bound)
            {
                if (bound > lastRow || !readNextWindow((int) bound))
                    return END_OF_STREAM;
            }
            else
            {
                int posting = queue.nextPosting();
                if (posting != END_OF_STREAM)
                    lastReturned = posting;
                return posting;
            }
        }
        while (true)
        {
            if (restArray != null)
            {
                if (restArrayPos < restArrayLen)
                {
                    source.checkpoint();
                    return restArray[restArrayPos++];
                }
            }
            else
            {
                int posting = restHead;
                if (posting != END_OF_STREAM)
                {
                    source.checkpoint();
                    restHead = restHead(posting + 1);
                    return posting;
                }
            }
            if (restEnd >= lastRow || !readNextWindow(Math.max(restEnd + 1, nextWindowStart)))
                return END_OF_STREAM;
        }
    }

    @Override
    public int advance(int targetPosting) throws IOException
    {
        if (targetPosting > lastRow)
        {
            exhaustRest();
            return END_OF_STREAM;
        }
        if (rest == null && restArray == null)
        {
            queue.skipTo(targetPosting);
            if (targetPosting > (long) lastReturned + 1)
                lastReturned = targetPosting - 1;
            return nextPosting();
        }
        if (targetPosting > restEnd)
        {
            if (!readNextWindow(Math.max(targetPosting, nextWindowStart)))
                return END_OF_STREAM;
        }
        if (restArray != null)
        {
            if (restArrayPos < restArrayLen && restArray[restArrayPos] < targetPosting)
            {
                int idx = Arrays.binarySearch(restArray, restArrayPos, restArrayLen, targetPosting);
                restArrayPos = idx >= 0 ? idx : -idx - 1;
            }
            return nextPosting();
        }
        if (restHead < targetPosting)
            restHead = restHead(targetPosting);
        return nextPosting();
    }

    private void exhaustRest()
    {
        rest = null;
        restArray = null;
        restArrayPos = 0;
        restArrayLen = 0;
        restHead = END_OF_STREAM;
        restEnd = lastRow;
        nextWindowStart = END_OF_STREAM;
        FileUtils.closeQuietly(queue.candidates());
        queue.clear();
        closedLists.clear();
        minUnrecorded = Long.MAX_VALUE;
        recordsDropped = false;
    }

    /**
     * @return the total number of postings in the lists of the range. A posting that is in several lists counts
     * several times, as in {@link MergePostingList}.
     */
    @Override
    public int size()
    {
        return size;
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        FileUtils.closeQuietly(queue.candidates());
        FileUtils.closeQuietly(source);
    }

    private long estimatedRemainingPostings(int from)
    {
        long totalRows = Math.max(1, lastRow - (long) firstRow + 1);
        long remRows = Math.max(0, lastRow - (long) from + 1);
        if (remRows >= totalRows)
            return postingsLeft;
        return Math.max(1, postingsLeft / totalRows * remRows + postingsLeft % totalRows * remRows / totalRows);
    }

    private int nextWindowEnd(int from, long estRem)
    {
        long remRows = Math.max(1, lastRow - (long) from + 1);
        if (windowPostings == 0)
            windowPostings = Math.max(MIN_WINDOW_POSTINGS, (long) maxCapacity * WINDOW_CAPACITY_MULTIPLE);
        else
            windowPostings = Math.min(Long.MAX_VALUE / WINDOW_GROWTH, windowPostings * WINDOW_GROWTH);

        if (windowPostings >= estRem / 2)
            return lastRow;
        long winRows = Math.max(1, (long) (remRows * ((double) windowPostings / estRem)));
        return (int) Math.min(lastRow, (long) from + winRows - 1);
    }

    /**
     * Reads the postings of all lists overlapping {@code [from, windowEnd]} into a {@link BitSet} or sparse sorted
     * {@code int[]}, keeping open lists in {@link #queue} and compacting {@link #closedLists} across partial windows
     * until {@link #lastRow} is reached.
     */
    private void readWindow(int from) throws IOException
    {
        long estRem = estimatedRemainingPostings(from);
        int windowEnd = nextWindowEnd(from, estRem);
        boolean finalWindow = windowEnd >= lastRow;
        rest = null;
        restArray = null;
        restStart = from;
        restEnd = windowEnd;
        long rows = Math.max(0, windowEnd - (long) from + 1);
        long estPostings = finalWindow ? estRem : Math.min(estRem, windowPostings);
        RestCollector collector = new RestCollector(rows, estPostings);

        if (recordsDropped)
        {
            readWindowByRewalk(from, windowEnd, finalWindow, collector);
            collector.finish(from);
            return;
        }

        int minNext = END_OF_STREAM;
        int keptQueue = 0;
        for (int i = 0; i < queue.size; i++)
        {
            source.checkpoint();
            Candidate candidate = queue.heap[i];
            candidate.skipTo(from);
            int posting = candidate.head;
            for (; posting <= windowEnd; posting = candidate.next())
                collector.add(posting);
            candidate.head = posting;
            if (finalWindow || posting > lastRow)
            {
                queue.heap[i] = null;
                candidate.close();
            }
            else
            {
                if (keptQueue != i)
                {
                    queue.heap[keptQueue] = candidate;
                    queue.heap[i] = null;
                }
                keptQueue++;
                if (posting < minNext)
                    minNext = posting;
            }
        }
        queue.size = keptQueue;
        int kept = 0;
        int minClosed = Integer.MAX_VALUE;
        for (int i = 0; i < closedLists.size; i++)
        {
            source.checkpoint();
            int posting = closedLists.postings[i];
            int endPosting = closedLists.endPostings[i];
            long id = closedLists.ids[i];
            if (posting > lastRow || endPosting < from)
                continue;
            if (posting > windowEnd)
            {
                closedLists.set(kept++, posting, endPosting, id);
                if (posting < minClosed)
                    minClosed = posting;
                continue;
            }
            if (id < 0)
            {
                if (posting >= from)
                    collector.add(posting);
                continue;
            }
            try (PostingList list = source.open(id))
            {
                posting = first(list, Math.max(posting, from));
                for (; posting <= windowEnd; posting = list.nextPosting())
                    collector.add(posting);
                if (!finalWindow && posting <= lastRow)
                {
                    closedLists.set(kept++, posting, endPosting, posting == endPosting ? ~id : id);
                    if (posting < minClosed)
                        minClosed = posting;
                }
            }
        }
        if (finalWindow)
        {
            closedLists.clear();
            nextWindowStart = END_OF_STREAM;
        }
        else
        {
            closedLists.finishCompact(kept, minClosed);
            nextWindowStart = Math.min(minNext, minClosed);
        }
        collector.finish(from);
    }

    private void readWindowByRewalk(int from, int windowEnd, boolean finalWindow, RestCollector collector) throws IOException
    {
        FileUtils.closeQuietly(queue.candidates());
        queue.clear();
        closedLists.clear();
        recordsDropped = recordCapExceeded;
        minUnrecorded = Long.MAX_VALUE;
        source.resetWalk();

        for (long id = source.nextPostingListId(); id >= 0; id = source.nextPostingListId())
        {
            source.checkpoint();
            try (PostingList list = source.open(id))
            {
                if (list.isEmpty())
                    continue;
                int last = list.lastPosting();
                if (last < from)
                    continue;
                int posting = first(list, from);
                if (posting > lastRow)
                    continue;
                if (posting <= windowEnd)
                {
                    for (; posting <= windowEnd; posting = list.nextPosting())
                        collector.add(posting);
                }
                if (!finalWindow && posting <= lastRow)
                    recordClosed(posting, last, list.size() == 1 || posting == last ? ~id : id);
            }
        }
        if (finalWindow)
        {
            nextWindowStart = END_OF_STREAM;
        }
        else
        {
            long minPending = Math.min(minUnrecorded, closedLists.bound());
            nextWindowStart = minPending > lastRow ? END_OF_STREAM : (int) minPending;
        }
    }

    private void recordClosed(int posting, int endPosting, long id)
    {
        if (recordsDropped)
        {
            if (posting < minUnrecorded)
                minUnrecorded = posting;
            return;
        }
        if (closedLists.size >= maxRecorded)
        {
            minUnrecorded = Math.min(posting, Math.min(minUnrecorded, closedLists.bound()));
            closedLists.clear();
            recordsDropped = true;
            recordCapExceeded = true;
            return;
        }
        closedLists.add(posting, endPosting, id);
    }

    /**
     * Collects postings in {@code [restStart, restEnd]} into either a {@link BitSet} or, when the span is sparse
     * relative to the estimated posting count, a sorted deduplicated {@code int[]}.
     */
    private final class RestCollector
    {
        private final long rows;
        private BitSet bits;
        private int[] array;
        private int arrayLen;

        RestCollector(long rows, long estPostings)
        {
            this.rows = rows;
            if (rows >= MIN_SPARSE_SPAN && rows > (long) SPARSE_BITS_PER_POSTING * estPostings)
                array = new int[(int) Math.max(64, Math.min(estPostings, 1 << 20))];
            else
                bits = new BitSet((int) Math.min(rows, Math.max(64, 8 * estPostings)));
        }

        void add(int posting)
        {
            source.checkpoint();
            if (array != null)
            {
                if ((long) arrayLen * SPARSE_BITS_PER_POSTING >= rows)
                {
                    bits = new BitSet((int) rows);
                    for (int i = 0; i < arrayLen; i++)
                    {
                        source.checkpoint();
                        bits.set(array[i] - restStart);
                    }
                    array = null;
                    bits.set(posting - restStart);
                }
                else
                {
                    if (arrayLen == array.length)
                        array = Arrays.copyOf(array, array.length * 2);
                    array[arrayLen++] = posting;
                }
            }
            else
            {
                bits.set(posting - restStart);
            }
        }

        void finish(int from)
        {
            if (array != null)
            {
                Arrays.sort(array, 0, arrayLen);
                int unique = 0;
                for (int i = 0; i < arrayLen; i++)
                {
                    source.checkpoint();
                    int v = array[i];
                    if (unique == 0 || v != array[unique - 1])
                        array[unique++] = v;
                }
                restArray = array;
                restArrayPos = 0;
                restArrayLen = unique;
            }
            else
            {
                rest = bits;
                restHead = restHead(from);
            }
        }
    }

    private int restHead(int from)
    {
        int bit = rest.nextSetBit(from - restStart);
        return bit < 0 ? END_OF_STREAM : restStart + bit;
    }

    /**
     * @return the first posting at or after {@code from} of the given list, which is positioned before its first
     * posting
     */
    private static int first(PostingList postings, int from) throws IOException
    {
        return from > 0 ? postings.advance(from) : postings.nextPosting();
    }

    /**
     * @return the given posting list, advanced to its first posting at or after {@code from}. It closes the list if
     * that fails.
     */
    private static Candidate candidate(PostingList postings, long id, int from) throws IOException
    {
        try
        {
            return new Candidate(postings, id, from);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(postings);
            throw t;
        }
    }

    /**
     * Offers a candidate to the queue in selection mode. The method closes the candidate that is not kept, and
     * records it if it is not exhausted.
     *
     * @return the number of postings of the candidate
     */
    private int offer(Candidate candidate, int upperRow) throws IOException
    {
        int size = candidate.size();
        Candidate displaced = candidate.head > upperRow ? candidate : queue.select(candidate);
        if (displaced != null)
        {
            if (displaced.head <= upperRow)
                recordClosed(displaced.head, displaced.lastPosting, displaced.singleRemaining ? ~displaced.id : displaced.id);
            displaced.close();
        }
        return size;
    }

    /**
     * A posting list with its next posting already read. This is the look-ahead that {@link PostingList} does not
     * offer.
     */
    private static final class Candidate implements Closeable
    {
        /** The underlying open posting list. */
        final PostingList postings;
        /** The source id of the list. */
        final long id;
        /** True when {@link #head} is the only remaining posting of this list. */
        final boolean singleRemaining;
        /** An upper bound on the last posting of this list. */
        final int lastPosting;
        /** The next posting of the list, or {@link PostingList#END_OF_STREAM} if the list has no more postings. */
        int head;

        Candidate(PostingList postings, long postingListId, int from) throws IOException
        {
            this.postings = postings;
            this.id = postingListId;
            int last = postings.lastPosting();
            this.lastPosting = last;
            this.head = last < from ? END_OF_STREAM : first(postings, from);
            this.singleRemaining = postings.size() == 1 || head == last;
        }

        int size()
        {
            return postings.size();
        }

        /** @return the number of postings from the head on. */
        int remaining()
        {
            if (head == END_OF_STREAM)
                return 0;
            if (postings instanceof OrdinalPostingList)
                return size() - ((OrdinalPostingList) postings).getOrdinal() + 1;
            return size();
        }

        int next() throws IOException
        {
            return postings.nextPosting();
        }

        void skipTo(int from) throws IOException
        {
            if (head < from)
                head = lastPosting < from ? END_OF_STREAM : postings.advance(from);
        }

        @Override
        public void close() throws IOException
        {
            postings.close();
        }
    }

    /**
     * A binary heap of the open candidates by head. It owns its candidates. In selection mode during the walk, the
     * largest head is on top, and a candidate with a smaller head replaces it in a full queue. In serving mode, the
     * smallest head is on top, and a candidate is closed and removed when it is exhausted.
     */
    private final class CandidateQueue
    {
        private final Candidate[] heap;
        private int size;
        private boolean serving;

        CandidateQueue(int length)
        {
            heap = new Candidate[length];
        }

        List<Candidate> candidates()
        {
            return Arrays.asList(heap).subList(0, size);
        }

        void clear()
        {
            Arrays.fill(heap, 0, size, null);
            size = 0;
        }

        void startServing()
        {
            this.serving = true;
            for (int i = size / 2 - 1; i >= 0; i--)
                siftDown(heap[i], i);
        }

        /**
         * Adds a candidate to a queue in selection mode, or, if the queue is full, keeps the one of the candidate and
         * the top that has the smaller head.
         *
         * @return the candidate that is not in the queue, or null if there was room
         */
        Candidate select(Candidate candidate)
        {
            checkState(!serving);
            if (size < heap.length)
            {
                siftUp(candidate, size++);
                return null;
            }
            if (candidate.head >= heap[0].head)
                return candidate;
            Candidate top = heap[0];
            siftDown(candidate, 0);
            return top;
        }

        /**
         * @return the head of the top candidate: the smallest head in serving mode, the largest in selection mode, or
         * {@link PostingList#END_OF_STREAM} if the queue is empty.
         */
        int head()
        {
            return size == 0 ? END_OF_STREAM : heap[0].head;
        }

        /** @return the smallest head. The method also consumes the equal heads of the other candidates. */
        int nextPosting() throws IOException
        {
            int posting = head();
            if (posting == END_OF_STREAM)
                return posting;
            do
            {
                Candidate top = heap[0];
                top.head = top.next();
                topChanged(top);
                source.checkpoint();
            }
            while (head() == posting);
            return posting;
        }

        /** Advances each candidate whose head is less than the target. */
        void skipTo(int target) throws IOException
        {
            while (head() < target)
            {
                Candidate top = heap[0];
                top.skipTo(target);
                topChanged(top);
                source.checkpoint();
            }
        }

        /** Restores the order after the head of the top candidate changed, and removes it if it is exhausted. */
        private void topChanged(Candidate top) throws IOException
        {
            if (top.head != END_OF_STREAM)
            {
                siftDown(top, 0);
                return;
            }
            Candidate last = heap[--size];
            heap[size] = null;
            if (size > 0)
                siftDown(last, 0);
            top.close();
        }

        /** Whether the first candidate belongs above the second one in the heap. */
        private boolean above(Candidate a, Candidate b)
        {
            return serving ? a.head < b.head : a.head > b.head;
        }

        private void siftUp(Candidate candidate, int index)
        {
            while (index > 0)
            {
                int parent = (index - 1) >>> 1;
                if (!above(candidate, heap[parent]))
                    break;
                heap[index] = heap[parent];
                index = parent;
            }
            heap[index] = candidate;
        }

        private void siftDown(Candidate candidate, int index)
        {
            while (true)
            {
                int child = 2 * index + 1;
                if (child >= size)
                    break;
                if (child + 1 < size && above(heap[child + 1], heap[child]))
                    child++;
                if (!above(heap[child], candidate))
                    break;
                heap[index] = heap[child];
                index = child;
            }
            heap[index] = candidate;
        }
    }

    /**
     * Posting lists that are closed before their end, kept in displacement order with their next posting, last
     * posting, and id. The id is inverted ({@code ~id}) when the recorded posting is the list's only remaining
     * posting.
     */
    private static final class ClosedLists
    {
        private int[] postings = new int[0];
        private int[] endPostings = new int[0];
        private long[] ids = new long[0];
        private int size;
        private int minPosting = Integer.MAX_VALUE;

        /** @return the smallest recorded posting, or {@link Long#MAX_VALUE} if there is none. */
        long bound()
        {
            return size == 0 ? Long.MAX_VALUE : minPosting;
        }

        void add(int posting, int endPosting, long id)
        {
            if (size == postings.length)
            {
                int length = Math.max(16, postings.length * 2);
                postings = Arrays.copyOf(postings, length);
                endPostings = Arrays.copyOf(endPostings, length);
                ids = Arrays.copyOf(ids, length);
            }
            postings[size] = posting;
            endPostings[size] = endPosting;
            ids[size] = id;
            size++;
            if (posting < minPosting)
                minPosting = posting;
        }

        void set(int index, int posting, int endPosting, long id)
        {
            postings[index] = posting;
            endPostings[index] = endPosting;
            ids[index] = id;
        }

        void finishCompact(int newSize, int min)
        {
            size = newSize;
            minPosting = min;
        }

        void clear()
        {
            postings = new int[0];
            endPostings = new int[0];
            ids = new long[0];
            size = 0;
            minPosting = Integer.MAX_VALUE;
        }
    }

    /**
     * The rows of a segment that a read can select. The merge asks for them once, if the walk finds more than
     * {@code initCapacity} lists.
     */
    public interface Rows
    {
        /** @return a lower bound of the rows that the read selects: the merge returns no row before it. */
        int firstRow();

        /**
         * @return an upper bound of the rows that the read selects, at most {@link #lastSegmentRow()}: the merge
         * returns every row up to it, and may return rows after it.
         */
        int lastRow();

        /** @return the last row of the segment */
        int lastSegmentRow();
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

        /**
         * Resets {@link #nextPostingListId()} to the start of the range. Called when closed-list records were omitted
         * (for small-limit walks) or dropped (above the record cap) and reads go past the open lists; may be called
         * again on later windows if surviving lists also exceed the record cap.
         */
        void resetWalk() throws IOException;

        /**
         * @return a new posting list that is independent of the other posting lists that this source opened. It is
         * positioned before its first posting. The caller closes it.
         */
        PostingList open(long postingListId) throws IOException;

        /**
         * Called for each posting list that the merge reopens or reads after the walk, for each open-list skip, and
         * for each posting read after the walk. To check for query cancellation or timeout, as the walk does, throw an
         * exception.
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
