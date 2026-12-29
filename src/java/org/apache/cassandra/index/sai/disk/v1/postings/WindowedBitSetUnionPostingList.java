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

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * Unions multiple segment {@link PostingList}s by marking their row IDs into a sliding bitset window.
 * Window size starts adaptively small for low-limit queries and doubles up to {@link #MAX_WINDOW_ROWS}
 * (128 KiB per segment).
 */
@NotThreadSafe
public final class WindowedBitSetUnionPostingList implements PostingList
{
    public static final int BITSET_UNION_THRESHOLD = 4;
    static final int MAX_WINDOW_ROWS = 1 << 20;
    private static final int INITIAL_ROWS_PER_LIST = 16;

    private final PostingList[] lists;
    private final int[] next;
    private final int rowCount;
    private final int size;
    private final int firstWindow;
    @Nullable
    private final QueryContext queryContext;

    private int windowSize;
    private long[] bits = new long[0];
    private int end;
    private int firstMarked;
    private int cursor;
    private boolean closed;

    public WindowedBitSetUnionPostingList(List<? extends PostingList> lists,
                                          int rowCount,
                                          @Nullable QueryContext queryContext)
    {
        checkArgument(!lists.isEmpty(), "lists must not be empty");
        checkArgument(rowCount >= 0, "rowCount must not be negative: %s", rowCount);

        this.lists = lists.toArray(new PostingList[0]);
        this.next = new int[this.lists.length];
        Arrays.fill(this.next, -1);
        this.rowCount = rowCount;
        this.queryContext = queryContext;

        long totalEntries = 0L;
        for (int i = 0; i < this.lists.length; i++)
            totalEntries += this.lists[i].size();

        this.size = (int) Math.min(rowCount, totalEntries);
        long adaptive = (long) Math.ceil((double) INITIAL_ROWS_PER_LIST * this.lists.length * rowCount / Math.max(1L, totalEntries));
        int clamped = (int) Math.max(Long.SIZE, Math.min(MAX_WINDOW_ROWS, adaptive));
        this.firstWindow = rowCount == 0 ? 0 : Math.min(Math.max(Long.SIZE, rowCount), clamped);
        this.windowSize = this.firstWindow;
    }

    /**
     * Combines non-empty posting lists of one segment into a single {@link PostingList}, choosing between
     * {@link MergePostingList} for small counts and {@link WindowedBitSetUnionPostingList} above
     * {@link #BITSET_UNION_THRESHOLD}.
     */
    public static PostingList combine(List<PostingList> lists, int rowCount, @Nullable QueryContext queryContext)
    {
        int count = lists.size();
        if (count == 0)
            return PostingList.EMPTY;
        if (count == 1)
            return lists.get(0);
        if (count <= BITSET_UNION_THRESHOLD)
            return MergePostingList.merge(lists);
        return new WindowedBitSetUnionPostingList(lists, rowCount, queryContext);
    }

    @Override
    public int nextPosting() throws IOException
    {
        while (cursor < rowCount)
        {
            if (cursor >= end)
                mark(cursor);
            if (firstMarked >= rowCount)
            {
                cursor = rowCount;
                return END_OF_STREAM;
            }
            int from = Math.max(cursor, firstMarked);
            if (from < end)
            {
                int found = nextMarked(from);
                if (found < end)
                {
                    cursor = found + 1;
                    return found;
                }
            }
            cursor = end;
        }
        return END_OF_STREAM;
    }

    @Override
    public int advance(int targetRowID) throws IOException
    {
        if (targetRowID > cursor)
            cursor = targetRowID;
        return nextPosting();
    }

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
        for (int i = 0; i < lists.length; i++)
            FileUtils.closeQuietly(lists[i]);
    }

    private void mark(int from) throws IOException
    {
        if (from >= rowCount)
        {
            firstMarked = rowCount;
            end = rowCount;
            return;
        }

        int targetWindow = (end > 0 && from - end < windowSize)
                           ? Math.min(MAX_WINDOW_ROWS, windowSize * 2)
                           : firstWindow;
        windowSize = Math.max(Long.SIZE, Math.min(MAX_WINDOW_ROWS, targetWindow));

        firstMarked = rowCount;
        for (int i = 0; i < lists.length; i++)
        {
            if (queryContext != null)
                queryContext.checkpoint();
            if (next[i] < from)
                next[i] = lists[i].advance(from);
            if (next[i] < firstMarked)
                firstMarked = next[i];
        }

        if (firstMarked >= rowCount)
        {
            end = rowCount;
            return;
        }

        end = (int) Math.min(rowCount, (long) firstMarked + windowSize);
        int words = (end - firstMarked + Long.SIZE - 1) >>> 6;
        if (bits.length < words)
            bits = new long[words];
        else
            Arrays.fill(bits, 0, words, 0L);

        for (int i = 0; i < lists.length; i++)
        {
            if (queryContext != null)
                queryContext.checkpoint();
            if (next[i] < end)
                next[i] = lists[i].markInto(next[i], end, bits, firstMarked, queryContext);
        }
    }

    private int nextMarked(int from)
    {
        int bit = from - firstMarked;
        int words = (end - firstMarked + Long.SIZE - 1) >>> 6;
        int word = bit >>> 6;
        long marked = bits[word] & (-1L << bit);
        if (marked != 0L)
        {
            int found = firstMarked + (word << 6) + Long.numberOfTrailingZeros(marked);
            return Math.min(found, end);
        }
        for (word++; word < words; word++)
        {
            marked = bits[word];
            if (marked != 0L)
            {
                int found = firstMarked + (word << 6) + Long.numberOfTrailingZeros(marked);
                return Math.min(found, end);
            }
        }
        return end;
    }
}
