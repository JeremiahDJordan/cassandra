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
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.json.words.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.lucene.util.FixedBitSet;

/**
 * The rows of a segment that have any of many terms. The lists of the terms are read one after the other, for a window of rows at a time.
 */
final class RowsOfTerms implements RowIterator
{
    private static final int WINDOW = 1 << 18;

    private final TextReader reader;
    private final List<V10SectionB.Entry> terms;
    @Nullable
    private V10PageCursor rowsCursor;
    /** By term, the first row of its list that is not before the end of the window, or not before a lower one. */
    private final int[] next;
    /** The first of these. */
    private int nearest;
    /** By row from the start of the window. */
    private final FixedBitSet found;
    private final long cost;
    private int start;
    private int end;
    private int row = -1;

    RowsOfTerms(TextReader reader, List<V10SectionB.Entry> terms, HeldTerms held)
    {
        this(reader, terms, held, WINDOW);
    }

    @VisibleForTesting
    RowsOfTerms(TextReader reader, List<V10SectionB.Entry> terms, HeldTerms held, int window)
    {
        window = Math.min(window, reader.maxDoc());
        held.add(window / Byte.SIZE);
        this.reader = reader;
        this.terms = terms;
        this.next = new int[terms.size()];
        this.found = new FixedBitSet(Math.max(1, window));
        long rows = 0;
        long largestListBytes = 0;
        for (int i = 0; i < terms.size(); i++)
        {
            V10SectionB.Entry entry = terms.get(i);
            rows += entry.docFreq;
            largestListBytes = Math.max(largestListBytes, held.bytesOfList(entry, false));
        }
        // one is open at a time, with the same cursor
        if (largestListBytes > 0)
            held.add(largestListBytes);
        this.cost = Math.min(rows, reader.maxDoc());
    }

    int row()
    {
        return row;
    }

    long cost()
    {
        return cost;
    }

    @Override
    public int next() throws IOException
    {
        return row == END ? END : advance(row + 1);
    }

    @Override
    public int advance(int target) throws IOException
    {
        int from = target;
        while (true)
        {
            if (from >= end)
            {
                from = Math.max(from, nearest);
                if (from >= reader.maxDoc())
                {
                    row = END;
                    return row;
                }
                readWindow(from);
            }
            int offset = from - start;
            int foundBit = offset < found.length() ? found.nextSetBit(offset) : END;
            if (foundBit != END && start + foundBit < end)
            {
                row = start + foundBit;
                return row;
            }
            from = end;
        }
    }

    private void readWindow(int from) throws IOException
    {
        found.clear(0, found.length());
        start = from;
        end = Math.min(reader.maxDoc() - from, found.length()) + from;
        nearest = END;
        reader.step(next.length);
        for (int i = 0; i < next.length; i++)
        {
            if (next[i] < end)
                next[i] = readList(i, Math.max(next[i], from));
            nearest = Math.min(nearest, next[i]);
        }
    }

    /**
     * @return the first row of the list after the window
     */
    private int readList(int term, int from) throws IOException
    {
        // to find the place in the list again
        reader.step(SearchSteps.BLOCK);
        V10SectionB.Entry entry = terms.get(term);
        TextReader.Rows list;
        if (entry.isExternal())
        {
            if (rowsCursor == null)
                rowsCursor = reader.newRowsCursor();
            list = reader.countedRows(entry, rowsCursor, false);
        }
        else
        {
            list = reader.countedRows(entry, false);
        }
        int current = list.advance(from);
        while (current < end)
        {
            found.set(current - start);
            current = list.next();
        }
        return current;
    }
}
