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

package org.apache.cassandra.index.sai.utils;

import java.util.Comparator;
import java.util.PriorityQueue;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.plan.Orderer;

/**
 * Sorts the rows of one group of terms with the same truncated prefix by their full values. It keeps the first rows of
 * the order up to a number and a size. If a group has more, the caller offers its rows again when these are returned.
 */
public final class TruncatedTermWindow
{
    private static final int MIN_ROWS = 64;
    private static final int MAX_ROWS = 4096;
    private static final long MAX_BYTES = 4L * 1024 * 1024;

    private final Orderer orderer;
    private final Comparator<PrimaryKeyWithByteComparable> comparator;
    private final PriorityQueue<SizedEntry> heap;
    private int maxRows;
    private long heapBytes;

    private byte[] prefix;
    private boolean hasMore;
    /** the first row in the order that was left out of the heap */
    @Nullable
    private PrimaryKeyWithByteComparable cutoff;
    /** the last row that was returned from the group */
    @Nullable
    private PrimaryKeyWithByteComparable last;

    private PrimaryKeyWithByteComparable[] batch = new PrimaryKeyWithByteComparable[0];
    private int batchIdx;

    private static final class SizedEntry
    {
        final PrimaryKeyWithByteComparable entry;
        final int bytes;

        SizedEntry(PrimaryKeyWithByteComparable entry, int bytes)
        {
            this.entry = entry;
            this.bytes = bytes;
        }
    }

    public TruncatedTermWindow(Orderer orderer, int limit)
    {
        this.orderer = orderer;
        this.comparator = (a, b) -> {
            int cmp = orderer.compareTerms(a.term(), b.term());
            if (cmp != 0)
                return orderer.isAscending() ? cmp : -cmp;
            return PrimaryKey.STATIC_BEFORE_ROWS.compare(a.primaryKey(), b.primaryKey());
        };
        this.heap = new PriorityQueue<>(MIN_ROWS, (a, b) -> comparator.compare(b.entry, a.entry));
        this.maxRows = Math.max(MIN_ROWS, Math.min(limit <= 0 ? 1024 : limit, MAX_ROWS));
    }

    /**
     * @return the next sorted row, or null if all rows of the last {@link #sort} are returned
     */
    @Nullable
    public PrimaryKeyWithByteComparable next()
    {
        if (batchIdx == batch.length)
            return null;
        last = batch[batchIdx];
        batch[batchIdx++] = null;
        return last;
    }

    /**
     * @return whether the group has more rows than were sorted
     */
    public boolean hasMore()
    {
        return hasMore;
    }

    public byte[] prefix()
    {
        return prefix;
    }

    public void startGroup(byte[] prefix)
    {
        this.prefix = prefix;
        last = null;
        cutoff = null;
    }

    /**
     * Starts again with the same group, for the rows after the returned ones.
     */
    public void continueGroup()
    {
        maxRows = Math.min(maxRows * 2, MAX_ROWS);
        cutoff = null;
    }

    public void offer(PrimaryKeyWithByteComparable entry, int bytes)
    {
        if (!orderer.isAfterCursor(entry))
            return;
        if (last != null && comparator.compare(entry, last) <= 0)
            return;
        if (cutoff != null && comparator.compare(entry, cutoff) >= 0)
            return;

        if (!heap.isEmpty()
            && (heap.size() >= maxRows || heapBytes + bytes > MAX_BYTES)
            && comparator.compare(entry, heap.peek().entry) >= 0)
        {
            cutoff = entry;
            return;
        }
        heap.add(new SizedEntry(entry, bytes));
        heapBytes += bytes;
        while (heap.size() > 1 && (heap.size() > maxRows || heapBytes > MAX_BYTES))
        {
            SizedEntry evicted = heap.poll();
            heapBytes -= evicted.bytes;
            cutoff = evicted.entry;
        }
    }

    /**
     * Sorts the offered rows for {@link #next}.
     */
    public void sort()
    {
        batch = new PrimaryKeyWithByteComparable[heap.size()];
        for (int i = batch.length - 1; i >= 0; i--)
            batch[i] = heap.poll().entry;
        batchIdx = 0;
        heapBytes = 0L;
        hasMore = batch.length > 0 && cutoff != null;
    }
}
