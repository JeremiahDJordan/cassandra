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
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.Bits;

/**
 * Per-search reader over a {@link TextSegment} that shares one dictionary lookup cursor, tracks work steps,
 * and caps counted row lists at the search's end row.
 */
final class TextReader
{
    private static final int STEPS_BETWEEN_CHECKS = 4096;
    /** That are passed over, 8 at a time. */
    private static final int POSITION_BYTES_OF_A_STEP = 8;
    private static final int MAX_STEPS_AT_ONCE = 1 << 30;
    private static final int ENTRIES_OF_BLOCK = Bp128.BLOCK_SIZE;
    private static final int BLOCKS_MARKED_AT_ONCE = 32;

    private final TextWordsReader words;
    private final TextLengths lengths;
    private final RowBits bits;
    private final int rows;
    private final int end;
    private final SearchLimit work;
    private final int stepsOfEntry;
    @Nullable
    private final HeldTerms held;
    @Nullable
    private TextWordsReader.Lookup lookup;
    /** As the cursor that several lists use one after the other. */
    @Nullable
    private RowBits.Reader reusableBits;
    private int unspent;

    /**
     * @param stepsOfEntry when a list of rows moves to one of its entries
     * @param held by a filter, {@code null} for a ranked search
     */
    TextReader(TextWordsReader words, TextLengths lengths, RowBits bits, int rows, int end, SearchLimit work, int stepsOfEntry,
               @Nullable HeldTerms held)
    {
        this.words = words;
        this.lengths = lengths;
        this.bits = bits;
        this.rows = rows;
        this.end = end;
        this.work = work;
        this.stepsOfEntry = stepsOfEntry;
        this.held = held;
    }

    int maxDoc()
    {
        return rows;
    }

    void step(long steps)
    {
        for (; steps > MAX_STEPS_AT_ONCE; steps -= MAX_STEPS_AT_ONCE)
            step(MAX_STEPS_AT_ONCE);
        step((int) steps);
    }

    void step(int steps)
    {
        unspent += steps;
        if (unspent >= STEPS_BETWEEN_CHECKS)
            spend();
    }

    void spend()
    {
        int steps = unspent;
        unspent = 0;
        work.spend(steps);
    }

    V10SectionB.Entry validated(V10SectionB.Entry entry) throws IOException
    {
        return words.validateEntry(entry);
    }

    boolean mayMatch(V10SectionB.Entry entry, Bits rows) throws IOException
    {
        return words.mayMatch(entry, rows);
    }

    @Nullable
    V10SectionB.Entry find(int path, byte[] word) throws IOException
    {
        return find(path, word, false);
    }

    /**
     * @param readPositions whether the entry is for {@link #countedPositions}
     */
    @Nullable
    V10SectionB.Entry find(int path, byte[] word, boolean readPositions) throws IOException
    {
        if (lookup == null)
        {
            if (held != null)
                held.addWordReader(words.wordReaderCount());
            lookup = words.newLookup();
        }
        return lookup.find(path, word, readPositions);
    }

    /**
     * @return an uncounted posting list with frequencies for {@link WindowScorer}
     */
    V10PostingList entries(V10SectionB.Entry entry) throws IOException
    {
        return words.openList(entry, true);
    }

    V10PageCursor newRowsCursor()
    {
        return words.newRowsCursor();
    }

    /**
     * @return a step-counted row cursor capped at {@link #end}
     */
    Rows countedRows(V10SectionB.Entry entry, boolean readFrequencies) throws IOException
    {
        int frequent = readFrequencies ? -1 : bits.find(entry);
        return frequent < 0 ? new Rows(words.openList(entry, readFrequencies)) : new Rows(bits.reader().moveTo(frequent, entry), entry.docFreq);
    }

    /**
     * @return a step-counted row cursor with the positions, capped at {@link #end}
     */
    Rows countedPositions(V10SectionB.Entry entry) throws IOException
    {
        Rows list = new Rows(words.openPositions(entry));
        // the texts before a row can have the word millions of times
        list.in.setPositionCheck(list::addPassedPositions, Long.MAX_VALUE);
        return list;
    }

    /**
     * @return a step-counted row cursor sharing a reusable rows cursor, capped at {@link #end}
     */
    Rows countedRows(V10SectionB.Entry entry, V10PageCursor reusableCursor, boolean readFrequencies) throws IOException
    {
        int frequent = readFrequencies ? -1 : bits.find(entry);
        if (frequent >= 0)
        {
            if (reusableBits == null)
                reusableBits = bits.reader();
            return new Rows(reusableBits.moveTo(frequent, entry), entry.docFreq);
        }
        return new Rows(words.openList(entry, reusableCursor, readFrequencies));
    }

    TextLengths.Reader lengths(int path)
    {
        return lengths.reader(path);
    }

    @Nullable
    TextLengths.PathLengths pathLengths(int path)
    {
        return lengths.pathLengths(path);
    }

    final class Rows implements TextSource.WordRows, TextPhrase.RowsOfWord
    {
        /** {@code null} if there are bits. */
        @Nullable
        private final V10PostingList in;
        /** Of a very frequent word, if nobody asks for more than its rows. */
        @Nullable
        private final RowBits.Reader bits;
        private final int size;
        private final int rowsOfBlock;
        private int row = -1;
        /** Bytes of positions that steps were counted for. */
        private long passed;
        /** For {@link #askForPositions} and the check of a frequency. */
        private final long[] range = new long[2];

        private Rows(V10PostingList in)
        {
            this(in, null, in.size());
        }

        private Rows(RowBits.Reader bits, int size)
        {
            this(null, bits, size);
        }

        private Rows(@Nullable V10PostingList in, @Nullable RowBits.Reader bits, int size)
        {
            this.in = in;
            this.bits = bits;
            this.size = size;
            this.rowsOfBlock = (int) Math.min(rows, ENTRIES_OF_BLOCK * (long) rows / Math.max(1, size));
        }

        private int moved(int target, int steps)
        {
            step(steps);
            row = target < end ? target : END;
            return row;
        }

        private int movedInBits(int target, int steps) throws IOException
        {
            int found = target < end ? bits.firstFrom(target) : END;
            return moved(found, steps + bits.takePagesRead() * SearchSteps.BLOCK);
        }

        @Override
        public int row()
        {
            return row;
        }

        long cost()
        {
            return size;
        }

        @Override
        public int next() throws IOException
        {
            return bits != null ? movedInBits(row + 1, stepsOfEntry) : moved(in.nextPosting(), stepsOfEntry);
        }

        @Override
        public int advance(int target) throws IOException
        {
            if (bits != null)
                return movedInBits(target, stepsOfEntry);
            int steps = target - row > rowsOfBlock ? SearchSteps.BLOCK : stepsOfEntry;
            return moved(target < end ? in.advance(target) : END, steps);
        }

        /**
         * The rows of a block are decoded and marked together.
         */
        @Override
        public int mark(long[] marks, int first, int endOfMarks, int current) throws IOException
        {
            int last = Math.min(endOfMarks, end);
            if (bits != null && row < last)
            {
                bits.mark(marks, first, row, last);
                return movedInBits(last, 1);
            }
            while (row < last)
            {
                int next = (int) Math.min(last, row + BLOCKS_MARKED_AT_ONCE * Math.max(1L, rowsOfBlock));
                int steps = 1 + (int) ((long) (next - row) * size / rows);
                moved(in.markInto(row, next, marks, first, null), steps * SearchSteps.ENTRY);
            }
            return row;
        }

        @Override
        public int frequency() throws IOException
        {
            return in.frequencyChecked();
        }

        @Override
        public void readPositions(int[] to, int from) throws IOException
        {
            if (in.readPositions(to, from, in.frequencyChecked()) == 0)
                throw new IllegalStateException("The positions of the row were read before");
            addPassedPositions();
        }

        private void addPassedPositions()
        {
            long parts = (in.positionBytesSkipped() - passed) / POSITION_BYTES_OF_A_STEP;
            passed += parts * POSITION_BYTES_OF_A_STEP;
            step(parts);
        }

        /**
         * Asks for the positions of the current row and of some after it.
         */
        void askForPositions(TextAhead.Search.Positions ahead) throws IOException
        {
            if (!in.positionBlockRange(range))
                return;
            // before there is space for so many
            if (in.frequencyChecked() > range[1] - range[0])
                throw new CorruptIndexException("More positions than bytes", words.positionsPath());
            ahead.ask(range[0], range[1]);
        }

        void release()
        {
            if (in != null)
                in.release();
        }
    }
}
