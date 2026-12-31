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

package org.apache.cassandra.index.sai.json;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The rows of a segment whose documents were replaced by writes to one memtable, or by an sstable that a segment in memory wasn't
 * compared with, as far as searches have found that out.
 * <p>
 * A search only leaves out rows that were marked before it took its view of the index. The newer document that was the reason for a
 * later mark may not be in that view.
 */
final class DeadRows
{
    private static final int PAGE_SHIFT = 10;
    private static final int PAGE_ROWS = 1 << PAGE_SHIFT;

    /** The marks of one index are numbered from 1 on. */
    private final AtomicLong clock;
    private volatile Page[] pages = new Page[0];

    DeadRows(AtomicLong clock)
    {
        this.clock = clock;
    }

    synchronized void mark(int row)
    {
        int index = row >>> PAGE_SHIFT;
        Page[] current = pages;
        if (index >= current.length)
            current = Arrays.copyOf(current, Math.max(index + 1, 2 * current.length));
        if (current[index] == null)
            current[index] = new Page(clock.get());
        Page page = current[index];
        int place = row & PAGE_ROWS - 1;
        if (page.marks[place] == 0 && clock.get() - page.start < Integer.MAX_VALUE / 2)
            page.marks[place] = (int) (clock.incrementAndGet() - page.start);
        pages = current;
    }

    /**
     * @param time the clock when the view was taken
     */
    boolean contains(int row, long time)
    {
        Page[] current = pages;
        int index = row >>> PAGE_SHIFT;
        if (index >= current.length || current[index] == null)
            return false;
        int mark = current[index].marks[row & PAGE_ROWS - 1];
        return mark != 0 && current[index].start + mark <= time;
    }

    private static final class Page
    {
        /** Marks are kept as the difference to this one. */
        private final long start;
        private final int[] marks = new int[PAGE_ROWS];

        private Page(long start)
        {
            this.start = start;
        }
    }
}
