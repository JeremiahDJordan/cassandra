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
import org.apache.lucene.util.Bits;

/**
 * Per-search reader over a {@link TextSegment} that shares one dictionary lookup cursor, tracks work steps,
 * and caps counted row lists at the search's end row.
 */
final class TextReader
{
    private static final int STEPS_BETWEEN_CHECKS = 4096;
    private static final int ENTRIES_OF_BLOCK = Bp128.BLOCK_SIZE;

    private final TextWordsReader words;
    private final TextLengths lengths;
    private final int rows;
    private final int end;
    private final SearchLimit work;
    private final int stepsOfEntry;
    @Nullable
    private final HeldTerms held;
    @Nullable
    private TextWordsReader.Lookup lookup;
    private int unspent;

    /**
     * @param stepsOfEntry when a list of rows moves to one of its entries
     * @param held by a filter, {@code null} for a ranked search
     */
    TextReader(TextWordsReader words, TextLengths lengths, int rows, int end, SearchLimit work, int stepsOfEntry,
               @Nullable HeldTerms held)
    {
        this.words = words;
        this.lengths = lengths;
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

    boolean mayMatch(V10SectionB.Entry entry, Bits rows) throws IOException
    {
        return words.mayMatch(entry, rows);
    }

    @Nullable
    V10SectionB.Entry find(int path, byte[] word) throws IOException
    {
        if (lookup == null)
        {
            if (held != null)
                held.addWordReader(words.wordReaderCount());
            lookup = words.newLookup();
        }
        return lookup.find(path, word);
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
        return new Rows(words.openList(entry, readFrequencies));
    }

    /**
     * @return a step-counted row cursor sharing a reusable rows cursor, capped at {@link #end}
     */
    Rows countedRows(V10SectionB.Entry entry, V10PageCursor reusableCursor, boolean readFrequencies) throws IOException
    {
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

    final class Rows implements TextSource.WordRows
    {
        private final V10PostingList in;
        private final int rowsOfBlock;
        private int row = -1;

        private Rows(V10PostingList in)
        {
            this.in = in;
            this.rowsOfBlock = (int) Math.min(rows, ENTRIES_OF_BLOCK * (long) rows / Math.max(1, in.size()));
        }

        private int moved(int target, int steps)
        {
            step(steps);
            row = target < end ? target : END;
            return row;
        }

        int row()
        {
            return row;
        }

        long cost()
        {
            return in.size();
        }

        @Override
        public int next() throws IOException
        {
            return moved(in.nextPosting(), stepsOfEntry);
        }

        @Override
        public int advance(int target) throws IOException
        {
            int steps = target - row > rowsOfBlock ? SearchSteps.BLOCK : stepsOfEntry;
            return moved(target < end ? in.advance(target) : END, steps);
        }

        @Override
        public int frequency() throws IOException
        {
            return in.frequencyChecked();
        }

        void release()
        {
            in.release();
        }
    }
}
