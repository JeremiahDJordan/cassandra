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
import java.nio.ByteBuffer;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.util.Prefetches;

/**
 * Some rows of a segment, which count alone. The rows of a partition are beside each other on disk, so most of a long list of rows is passed over.
 */
public final class PartialText implements TextIndex
{
    /** Up to one of so many rows of a segment, the words that match a pattern are only looked for in the rows that are searched. */
    private static final int ROWS_FOR_ONE_OF_FEW = 8;

    private final RowText text;
    /** Ascending. */
    private final int[] rows;
    private final SearchLimit work;
    @Nullable
    private final Prefetches loads;

    /**
     * @param work gets the steps, but not those to count the rows of the words of {@link #wordList}
     */
    public PartialText(RowText text, int[] rows, SearchLimit work)
    {
        this(text, rows, work, null);
    }

    /**
     * @param loads for the rows of the words of {@link #wordList}, {@code null} if the files aren't read through the chunk cache
     */
    public PartialText(RowText text, int[] rows, SearchLimit work, @Nullable Prefetches loads)
    {
        this.text = text;
        this.rows = rows;
        this.work = work;
        this.loads = loads;
    }

    /**
     * @param runs the first row of each run and the one after its last, ascending
     * @return the rows of the runs, or {@code null} if they are a large part of all
     */
    @Nullable
    public static int[] fewRows(int[] runs, int rowCount)
    {
        long count = 0;
        for (int i = 0; i < runs.length; i += 2)
            count += runs[i + 1] - runs[i];
        if (count > rowCount / ROWS_FOR_ONE_OF_FEW)
            return null;
        int[] rows = new int[(int) count];
        int size = 0;
        for (int i = 0; i < runs.length; i += 2)
        {
            for (int row = runs[i]; row < runs[i + 1]; row++)
                rows[size++] = row;
        }
        return rows;
    }

    @Override
    public void addPath(TextStatistics statistics, int i, int path) throws IOException
    {
        RowText.RowLengths lengths = text.lengthsOf(path);
        long documents = 0;
        long sum = 0;
        for (int row : rows)
        {
            int length = lengths.length(row);
            documents += length > 0 ? 1 : 0;
            sum += length;
        }
        work.spend(rows.length);
        statistics.addPath(i, documents, sum);
    }

    @Override
    public long documents(int path, byte[] word) throws IOException
    {
        return count(text.rowsWith(path, word));
    }

    @Override
    public WordCounts wordCounts()
    {
        if (!(text instanceof TextSegment))
            return TextIndex.super.wordCounts();
        TextSegment segment = (TextSegment) text;
        TextWordsReader.Lookup lookup = segment.words().newLookup();
        return (path, word) -> count(segment.rowsWith(lookup.find(path, word)));
    }

    @Override
    public WordCounts wordCounts(LimitedWords.Steps steps)
    {
        TextWordsReader.Lookup lookup = text instanceof TextSegment ? ((TextSegment) text).words().newLookup() : null;
        return (path, word) -> {
            Count count = new Count(lookup == null ? text.rowsWith(path, word) : ((TextSegment) text).rowsWith(lookup.find(path, word)));
            steps.addCount(count.steps);
            return count.found;
        };
    }

    private long count(RowIterator rows) throws IOException
    {
        Count count = new Count(rows);
        work.spend(count.steps);
        return count.found;
    }

    /**
     * How many of the rows are in a list.
     */
    private final class Count
    {
        private long found;
        private int steps;

        private Count(RowIterator list) throws IOException
        {
            try
            {
                for (int place = 0; place < rows.length; )
                {
                    int before = place == 0 ? 0 : rows[place - 1] + 1;
                    int row = list.advance(rows[place]);
                    steps += row - before > SearchSteps.BLOCK ? SearchSteps.BLOCK : SearchSteps.ENTRY_OF_SEVERAL;
                    if (row == RowIterator.END)
                        break;
                    place = TextSearch.firstFrom(row, rows, place, rows.length);
                    if (place < rows.length && rows[place] == row)
                    {
                        found++;
                        place++;
                    }
                }
            }
            finally
            {
                list.close();
            }
        }
    }

    @Override
    public Words wordList(int path) throws IOException
    {
        RowText.RowWords words = text.wordList(path);
        return new Words()
        {
            private int stepsOfCount;

            @Override
            public boolean seek(ByteBuffer from) throws IOException
            {
                return words.seek(from);
            }

            @Override
            public boolean next() throws IOException
            {
                return words.next();
            }

            @Override
            public ByteBuffer word() throws IOException
            {
                return words.word();
            }

            /** Of the whole segment, as that is known without a look at the rows. */
            @Override
            public long documents() throws IOException
            {
                return words.documents();
            }

            @Override
            public boolean areAllRowsRead()
            {
                return words.areAllRowsRead();
            }

            @Override
            public void askForCount() throws IOException
            {
                if (loads != null && rows.length > 0)
                    words.askForRows(loads, rows[0], rows[rows.length - 1]);
            }

            @Override
            public long documentsCounted() throws IOException
            {
                Count count = new Count(words.rows());
                stepsOfCount = count.steps;
                return count.found;
            }

            @Override
            public int stepsOfCount()
            {
                return stepsOfCount;
            }

            @Override
            public boolean supportsPatternWalk(StringPattern pattern)
            {
                return words.supportsPatternWalk(pattern);
            }

            @Override
            public boolean startMatching(StringPattern pattern, IntPredicate spendSteps) throws IOException
            {
                return words.startMatching(pattern, spendSteps);
            }

            @Override
            public boolean nextMatch(IntPredicate spendSteps) throws IOException
            {
                return words.nextMatch(spendSteps);
            }
        };
    }
}
