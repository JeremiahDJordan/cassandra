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

package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.Arrays;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.IntroSorter;

/**
 * The rows of a segment that have any of very many words. Most of them are in a few rows only, which the dictionary has beside the word. These rows are put into a set while the
 * words are gone through, and of the other words only the places of their lists are kept. So nothing is held for each word, and the rows can be read more than once.
 */
final class RowsOfWords implements V10SectionB.RowCollector
{
    /** The longest lists, which most rows are found in, are read side by side. */
    private static final int MAX_OPEN_LISTS = 16;
    private static final int FIRST_WINDOW = 1 << 12;
    private static final int LAST_WINDOW = 1 << 20;
    /** Marks the directory of a list with positions. */
    private static final int HAS_POSITIONS = 1 << 31;
    /** Two places and two numbers, and as much again while the arrays grow. */
    private static final int BYTES_OF_LIST = 48;
    private static final int FIRST_LISTS = 16;

    private final HeldTerms held;
    private final int rowCount;
    @Nullable
    private RowSet.Builder rare;
    /** {@code null} if no word is in so few rows. */
    @Nullable
    private RowSet rareRows;
    private int lists;
    private long[] starts = new long[FIRST_LISTS];
    private long[] footers = new long[FIRST_LISTS];
    private int[] sizes = new int[FIRST_LISTS];
    private int[] directories = new int[FIRST_LISTS];
    private long rows;

    /**
     * @param held counts what this takes
     */
    RowsOfWords(int rowCount, HeldTerms held)
    {
        this.rowCount = rowCount;
        this.held = held;
    }

    @Override
    public void addRowId(int row) throws CorruptIndexException
    {
        if (row < 0 || row >= rowCount)
            throw new CorruptIndexException("Row " + row + " of " + rowCount, "words");
        rows++;
        if (rare == null)
            rare = new RowSet.Builder(rowCount, held.ofRows(), 0);
        rare.add(row);
    }

    @Override
    public void addExternalList(long start, long footer, int size, int directory, boolean hasFrequencies, boolean hasPositions)
    {
        if (lists == starts.length)
        {
            held.add((long) lists * BYTES_OF_LIST);
            starts = Arrays.copyOf(starts, 2 * lists);
            footers = Arrays.copyOf(footers, 2 * lists);
            sizes = Arrays.copyOf(sizes, 2 * lists);
            directories = Arrays.copyOf(directories, 2 * lists);
        }
        starts[lists] = start;
        footers[lists] = footer;
        sizes[lists] = size;
        directories[lists] = hasPositions ? directory | HAS_POSITIONS : directory;
        lists++;
        rows += size;
    }

    /**
     * @return the rows of all words together, more than once for a row that has several
     */
    long rows()
    {
        return rows;
    }

    /**
     * @param reader of the segment that has the word
     */
    void add(TextReader reader, V10SectionB.Entry entry) throws IOException
    {
        if (entry.isExternal())
        {
            addExternalList(entry.blocksStart, entry.footerOffset, entry.docFreq, entry.dirLen, entry.hasFrequencies, entry.hasPositions);
            return;
        }
        TextReader.Rows found = reader.countedRows(entry, false);
        for (int row = found.next(); row != RowIterator.END; row = found.next())
            addRowId(row);
    }

    /**
     * To be called before {@link #finish}.
     *
     * @param segment is asked for the lists, which are beside each other in the order of the words
     */
    void askForLists(TextSegment segment) throws IOException
    {
        TextAhead.Search ahead = segment.ahead().new Search();
        for (int i = 0; i < lists; i++)
        {
            V10SectionB.Entry entry = entry(i);
            if (!segment.hasBits(entry))
                ahead.addList(entry);
        }
        ahead.askForLists();
    }

    /**
     * To be called after the last word.
     */
    void finish()
    {
        if (rare != null)
            rareRows = rare.build();
        rare = null;
        new IntroSorter()
        {
            private int pivot;

            @Override
            protected void setPivot(int i)
            {
                pivot = sizes[i];
            }

            @Override
            protected int comparePivot(int j)
            {
                return Integer.compare(sizes[j], pivot);
            }

            @Override
            protected int compare(int i, int j)
            {
                return Integer.compare(sizes[j], sizes[i]);
            }

            @Override
            protected void swap(int i, int j)
            {
                swapPlaces(starts, i, j);
                swapPlaces(footers, i, j);
                swapNumbers(sizes, i, j);
                swapNumbers(directories, i, j);
            }
        }.sort(0, lists);
    }

    private static void swapPlaces(long[] places, int i, int j)
    {
        long place = places[i];
        places[i] = places[j];
        places[j] = place;
    }

    private static void swapNumbers(int[] numbers, int i, int j)
    {
        int number = numbers[i];
        numbers[i] = numbers[j];
        numbers[j] = number;
    }

    private V10SectionB.Entry entry(int list)
    {
        return V10SectionB.Entry.external(sizes[list], starts[list], footers[list], directories[list] & ~HAS_POSITIONS, true, directories[list] < 0);
    }

    /**
     * @param held counts what the lists take while they are read
     * @return {@code null} without any rows
     */
    @Nullable
    RowIterator open(TextReader reader, HeldTerms held) throws IOException
    {
        return open(reader, held, FIRST_WINDOW);
    }

    @VisibleForTesting
    RowIterator open(TextReader reader, HeldTerms held, int firstWindow) throws IOException
    {
        return rows == 0 ? null : new Rows(reader, held, firstWindow);
    }

    /**
     * @return at least one if there is any, and fewer than usual if they would take too much of what the filter can hold in all segments
     */
    private int listsToOpen(HeldTerms held)
    {
        long left = held.work.maxBytesOfOpenLists();
        int open = 0;
        for (; open < Math.min(lists, MAX_OPEN_LISTS); open++)
        {
            left -= held.bytesOfRows(entry(open), true);
            if (open > 0 && left < 0)
                break;
        }
        return open;
    }

    private final class Rows implements RowIterator
    {
        private final TextReader reader;
        private final HeldTerms held;
        private final RowIterator nextRare;
        /** The longest ones. */
        private final TextReader.Rows[] open;
        /** Those that are read for one window of rows after the other, with the first row of each that wasn't read. */
        private final int[] next;
        /** The first of these, {@link #END} if all were read. */
        private int firstUnread;
        @Nullable
        private V10PageCursor cursor;
        private long[] window = new long[0];
        private int nextWindowSize;
        private int start;
        private int end;
        private int rareRow = -1;
        private int row = -1;

        private Rows(TextReader reader, HeldTerms held, int firstWindow) throws IOException
        {
            nextWindowSize = firstWindow;
            this.reader = reader;
            this.held = held;
            nextRare = rareRows == null ? null : rareRows.iterator();
            open = new TextReader.Rows[listsToOpen(held)];
            for (int i = 0; i < open.length; i++)
            {
                V10SectionB.Entry entry = reader.validated(entry(i));
                held.addRows(entry);
                open[i] = reader.countedRows(entry, false);
            }
            held.add((long) Integer.BYTES * (lists - open.length));
            next = new int[lists - open.length];
            firstUnread = next.length == 0 ? END : 0;
            // one is open at a time, with the same cursor, or the same reader of bits
            long largestList = 0;
            long largestWithBits = 0;
            for (int i = open.length; i < lists; i++)
            {
                V10SectionB.Entry entry = entry(i);
                long bytes = held.bytesOfRows(entry, false);
                if (held.hasBits(entry))
                    largestWithBits = Math.max(largestWithBits, bytes);
                else
                    largestList = Math.max(largestList, bytes);
            }
            held.add(largestList + largestWithBits);
        }

        @Override
        public int next() throws IOException
        {
            return row == END ? END : advance(row + 1);
        }

        @Override
        public int advance(int target) throws IOException
        {
            row = first(target);
            return row;
        }

        private int first(int target) throws IOException
        {
            if (target >= rowCount)
                return END;
            if (nextRare != null && rareRow < target)
            {
                rareRow = nextRare.advance(target);
                reader.step(SearchSteps.ENTRY_OF_SEVERAL);
            }
            int nearest = nextRare == null ? END : rareRow;
            for (int i = 0; i < open.length && nearest > target; i++)
                nearest = Math.min(nearest, open[i].row() < target ? open[i].advance(target) : open[i].row());
            // only one of the others can have an earlier row
            for (int from = target; from < nearest; from = end)
            {
                if (from >= end)
                {
                    from = Math.max(from, firstUnread);
                    if (from >= nearest)
                        break;
                    readWindow(from);
                }
                int found = firstOfWindow(from);
                reader.step(SearchSteps.ENTRY_OF_SEVERAL);
                if (found != END)
                    return Math.min(found, nearest);
            }
            return nearest;
        }

        private int firstOfWindow(int from)
        {
            int bit = from - start;
            int words = wordsOfWindow();
            long marks = window[bit >> 6] & -1L << bit;
            for (int i = bit >> 6; ; marks = window[i])
            {
                if (marks != 0)
                    return start + (i << 6) + Long.numberOfTrailingZeros(marks);
                if (++i == words)
                    return END;
            }
        }

        private int wordsOfWindow()
        {
            return end - start + Long.SIZE - 1 >> 6;
        }

        /**
         * A search for a few rows needs only a small window. One that goes on gets larger and larger ones, as each of them begins with a look at all lists.
         */
        private void readWindow(int from) throws IOException
        {
            start = from;
            end = (int) Math.min(rowCount, (long) from + nextWindowSize);
            nextWindowSize = Math.min(LAST_WINDOW, 4 * nextWindowSize);
            int words = wordsOfWindow();
            if (window.length < words)
            {
                held.add((long) Long.BYTES * (words - window.length));
                window = new long[words];
            }
            else
            {
                Arrays.fill(window, 0, words, 0);
            }
            markUnread(window, start, start, end);
        }

        /**
         * Nothing else has to be read for these rows before the end if they were marked up to there.
         */
        @Override
        public int mark(long[] marks, int first, int endOfMarks, int current) throws IOException
        {
            int last = Math.min(endOfMarks, rowCount);
            if (current >= last)
                return current;
            if (nextRare != null)
                rareRow = nextRare.mark(marks, first, last, rareRow < current ? nextRare.advance(current) : rareRow);
            for (TextReader.Rows list : open)
                list.mark(marks, first, last, list.row() < current ? list.advance(current) : list.row());
            if (current < end)
                RowSet.addBits(window, current - start, marks, current - first, Math.min(last, end) - current);
            if (last > end)
            {
                markUnread(marks, first, Math.max(current, end), last);
                start = last;
                end = last;
            }
            return advance(last);
        }

        private void markUnread(long[] marks, int first, int from, int end) throws IOException
        {
            if (firstUnread >= end)
                return;
            if (cursor == null)
                cursor = reader.newRowsCursor();
            reader.step(next.length);
            firstUnread = END;
            for (int i = 0; i < next.length; i++)
            {
                if (next[i] >= end)
                {
                    firstUnread = Math.min(firstUnread, next[i]);
                    continue;
                }
                // to find the place in the list again
                reader.step(SearchSteps.BLOCK);
                TextReader.Rows list = reader.countedRows(reader.validated(entry(open.length + i)), cursor, false);
                next[i] = list.mark(marks, first, end, list.advance(Math.max(next[i], from)));
                firstUnread = Math.min(firstUnread, next[i]);
            }
        }
    }
}
