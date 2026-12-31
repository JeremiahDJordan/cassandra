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

import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.index.sai.disk.json.RowSet;

/**
 * The rows in memory that match a query.
 */
final class MemoryMatches implements RowIterator
{
    /** Of a word with more rows the list is read, and not the rows at once. */
    private static final int MAX_ROWS_OF_RARE = 64;

    final List<MemoryWord> words;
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
        this(text, query, work, new MemoryWord.Steps(work));
    }

    MemoryMatches(MemoryText text, TextQuery query, SearchLimit work, MemoryWord.Steps steps) throws IOException
    {
        this.steps = steps;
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
            // the words with few rows are so many for some patterns that only their rows are held
            RowSet.Builder rare = null;
            do
            {
                TextQuery.Word word = query.words().get(next++);
                if (word.pattern() == null || query.phrase() != null)
                {
                    addTerms(text, query, word, rowsOfWord, held);
                    continue;
                }
                if (rare == null)
                    rare = new RowSet.Builder(rows, held.ofRows(), 0);
                addMatches(text, query, word, rows, rowsOfWord, rare, held);
            }
            while (next < query.words().size() && query.words().get(next).isAlternative());
            if (rare != null)
                rowsOfWord.add(rare.build());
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

    private static void addMatches(MemoryText text, TextQuery query, TextQuery.Word word, int rows, MemoryWord rowsOfWord, RowSet.Builder rare, HeldTerms held) throws IOException
    {
        LimitedWords.Steps steps = new LimitedWords.Steps(held.work, false);
        for (int i = 0; i < query.pathCount(); i++)
        {
            if (!word.isAt(i))
                continue;
            int path = query.path(i);
            RowText.RowWords words = text.wordList(path, rows);
            Expansions.forEach(word.pattern(), new LimitedWords(words, steps), () -> {
                steps.add(SearchSteps.MATCH);
                MemoryText.Rows ofTerm = (MemoryText.Rows) words.rows();
                if (ofTerm.expectedRows() > MAX_ROWS_OF_RARE)
                {
                    held.addTerms(1);
                    rowsOfWord.add(path, ofTerm, 0);
                    return true;
                }
                for (int row = ofTerm.next(); row != END; row = ofTerm.next())
                {
                    rare.add(row);
                    steps.add(SearchSteps.ENTRY_OF_SEVERAL);
                }
                return true;
            });
        }
        steps.spend();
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
        while (positions != null && row != END && frequency(true) == 0)
            row = MemoryWord.advance(words, isAll, minWords, row + 1);
        if (row == END)
            steps.spend();
        return row;
    }

    float score(RankedText ranked, int path, byte length, float needed) throws IOException
    {
        positions.startRow();
        for (int i = 0; i < places.size(); i++)
            places.get(i).count(positions, i);
        float bound = ranked.phraseScore(path, positions.bound(), length);
        if (bound < needed)
            return 0;
        if (ranked.phrases.get(path).isSingleTerm())
            return bound;
        return ranked.phraseScore(path, frequency(false), length);
    }

    private float frequency(boolean firstOnly) throws IOException
    {
        positions.startRow();
        for (int i = 0; i < places.size(); i++)
            places.get(i).addPositions(positions, i, firstOnly);
        return positions.frequency(firstOnly);
    }
}
