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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import javax.annotation.Nullable;

/**
 * The rows in memory that match a query, without a score.
 */
final class MemoryMatches implements RowIterator
{
    private final List<MemoryWord> words;
    private final boolean isAll;
    private final int minWords;
    private final MemoryWord.Steps steps;
    /** {@code null} if the rows need only the words. */
    @Nullable
    private final TextPhrase.Positions positions;
    /** Those of the phrase in its order, {@code null} without one. */
    @Nullable
    private final List<MemoryWord> places;
    private int row = -1;

    MemoryMatches(MemoryText text, TextQuery query, SearchLimit work) throws IOException
    {
        this.steps = new MemoryWord.Steps(work);
        this.isAll = query.isAll();
        this.minWords = query.minWords();
        int rows = text.rows();
        this.words = new ArrayList<>(query.words().size());
        HeldTerms held = new HeldTerms(text, query, work);
        for (int next = 0; next < query.words().size(); )
        {
            MemoryWord rowsOfWord = new MemoryWord(text, rows, null, false, SearchSteps.ENTRY_OF_SEVERAL, steps);
            if (query.phrase() != null)
                rowsOfWord.readByRow();
            do
                addTerms(text, query, query.words().get(next++), rowsOfWord, held);
            while (next < query.words().size() && query.words().get(next).isAlternative());
            words.add(rowsOfWord);
        }
        positions = query.phrase() == null ? null : query.phrase().new Positions(held);
        places = positions == null ? null : new ArrayList<>(words);
        words.sort(Comparator.comparingLong(MemoryWord::expectedRows));
    }

    private static void addTerms(MemoryText text, TextQuery query, TextQuery.Word word, MemoryWord rowsOfWord, HeldTerms held) throws IOException
    {
        List<byte[]> terms = query.termsIn(text, word, held);
        for (int i = 0; i < query.pathCount(); i++)
        {
            for (int j = 0; word.isAt(i) && j < terms.size(); j++)
                rowsOfWord.add(query.path(i), terms.get(j), 0);
        }
    }

    @Override
    public int next() throws IOException
    {
        return advance(row + 1);
    }

    @Override
    public int advance(int target) throws IOException
    {
        if (row != END)
            row = MemoryWord.advance(words, isAll, minWords, target);
        while (positions != null && row != END && !hasPhrase())
            row = MemoryWord.advance(words, isAll, minWords, row + 1);
        if (row == END)
            steps.spend();
        return row;
    }

    private boolean hasPhrase() throws IOException
    {
        positions.startRow();
        for (int i = 0; i < places.size(); i++)
            places.get(i).addPositions(positions, i);
        return positions.havePhrase();
    }
}
