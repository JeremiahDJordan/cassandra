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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The rows of a segment that match all of some conditions, as bits for one window of rows after the other. The rows of a condition are marked too, or the rows that the others
 * leave are tested if there are far fewer of these.
 */
final class MatchingRows
{
    /** So many rows of a list are marked in the time that it takes to test one. */
    private static final int ROWS_MARKED_FOR_ONE_TESTED = 16;
    /** The same for the rows with words, which are looked for in several lists. */
    private static final int ROWS_WITH_WORDS_MARKED_FOR_ONE_TESTED = 64;
    private static final int ROWS_TESTED_AT_ONCE = 1024;

    private final SegmentMatches leading;
    private final List<SegmentMatches> marked = new ArrayList<>();
    private final List<SegmentMatches> tested = new ArrayList<>();
    private long[] marksOfOne = new long[0];
    private int[] rows;

    /**
     * @param matches at least one, that with the fewest rows first
     */
    MatchingRows(List<SegmentMatches> matches)
    {
        leading = matches.get(0);
        for (SegmentMatches match : matches.subList(1, matches.size()))
        {
            int rowsForOneTested = match.condition().hasWords() ? ROWS_WITH_WORDS_MARKED_FOR_ONE_TESTED : ROWS_MARKED_FOR_ONE_TESTED;
            (match.costOfMarks() <= (double) rowsForOneTested * leading.count() ? marked : tested).add(match);
        }
    }

    /**
     * @return a row that no matching one from the given one on is before
     */
    int firstFrom(int row) throws IOException
    {
        return leading.firstMarkedFrom(row);
    }

    /**
     * Marks the rows from one to before another. They can't go back.
     *
     * @param marks empty, a bit for each row from the first one on
     */
    void mark(long[] marks, int from, int end) throws IOException
    {
        int words = words(from, end);
        leading.markCandidates(marks, from, end);
        for (SegmentMatches match : marked)
        {
            marksOfOne = emptied(marksOfOne, words);
            match.mark(marksOfOne, from, end);
            for (int i = 0; i < words; i++)
                marks[i] &= marksOfOne[i];
        }
        if (tested.isEmpty() && !leading.needsConfirm())
            return;
        if (rows == null)
            rows = new int[ROWS_TESTED_AT_ONCE + Long.SIZE];
        int size = 0;
        for (int i = 0; i < words; i++)
        {
            for (long word = marks[i]; word != 0; word &= word - 1)
                rows[size++] = from + (i << 6) + Long.numberOfTrailingZeros(word);
            marks[i] = 0;
            if (size < ROWS_TESTED_AT_ONCE && i < words - 1)
                continue;
            size = SegmentMatches.filter(tested, 0, rows, size, leading.count());
            size = size == 0 ? 0 : leading.confirm(rows, size);
            for (int j = 0; j < size; j++)
                marks[rows[j] - from >> 6] |= 1L << rows[j] - from;
            size = 0;
        }
    }

    static int words(int from, int end)
    {
        return end - from + Long.SIZE - 1 >> 6;
    }

    /**
     * @return so many words without a bit, in the same array if it is long enough
     */
    static long[] emptied(long[] marks, int words)
    {
        if (marks.length < words)
            return new long[words];
        Arrays.fill(marks, 0, words, 0);
        return marks;
    }

    /**
     * Marks all rows from one to before another.
     *
     * @param from from the row of the first bit on, as the end
     */
    static void markAll(long[] marks, int from, int end)
    {
        if (from >= end)
            return;
        int first = from >> 6;
        int last = end - 1 >> 6;
        long bitsOfFirst = -1L << from;
        long bitsOfLast = -1L >>> -end;
        if (first == last)
        {
            marks[first] |= bitsOfFirst & bitsOfLast;
            return;
        }
        marks[first] |= bitsOfFirst;
        Arrays.fill(marks, first + 1, last, -1L);
        marks[last] |= bitsOfLast;
    }
}
