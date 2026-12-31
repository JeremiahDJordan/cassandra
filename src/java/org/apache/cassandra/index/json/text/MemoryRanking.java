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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.TreeSet;
import java.util.function.IntBinaryOperator;
import javax.annotation.Nullable;

/**
 * Ranks the rows of a {@link MemoryText} with a look at every one that has a word.
 */
final class MemoryRanking implements RankedSegment
{
    private static final class Hit
    {
        private final int row;
        private final float score;

        private Hit(int row, float score)
        {
            this.row = row;
            this.score = score;
        }
    }

    private static final class MemoryField
    {
        private final List<MemoryWord> words;
        private final boolean isAll;
        private final int minWords;

        private MemoryField(List<MemoryWord> words, boolean isAll, int minWords)
        {
            this.words = words;
            this.isAll = isAll;
            this.minWords = minWords;
        }
    }

    private final MemoryText text;
    private final RankedText ranked;
    /** The best one first. */
    private final Comparator<Hit> order;

    /**
     * @param order of the keys of two rows
     */
    MemoryRanking(MemoryText text, RankedText ranked, IntBinaryOperator order)
    {
        this.text = text;
        this.ranked = ranked;
        this.order = (left, right) -> {
            int byScore = Float.compare(right.score, left.score);
            return byScore != 0 ? byScore : order.applyAsInt(left.row, right.row);
        };
    }

    @Override
    public ScoredRows best(int limit, @Nullable RowFilter filter, @Nullable After after, WorstScore worst, SearchLimit work) throws IOException
    {
        try
        {
            return best(limit, filter, after, worst, work, new ArrayList<>(ranked.phrases.size()));
        }
        finally
        {
            for (TextPhrase phrase : ranked.phrases)
                work.release(text, phrase.exact());
        }
    }

    private ScoredRows best(int limit, @Nullable RowFilter filter, @Nullable After after, WorstScore worst, SearchLimit work, List<MemoryMatches> phrases) throws IOException
    {
        int rows = text.rows();
        MemoryWord.Steps steps = new MemoryWord.Steps(work);
        // more than one if each path needs its own words
        List<MemoryField> searches = new ArrayList<>(1);
        if (!ranked.phrases.isEmpty())
        {
            for (TextPhrase phrase : ranked.phrases)
            {
                MemoryMatches matches = new MemoryMatches(text, phrase.exact(), work, steps);
                phrases.add(matches);
                searches.add(new MemoryField(matches.words, true, 1));
            }
        }
        else if (ranked.isOfAllStartedWords())
        {
            MemoryWord word = new MemoryWord(text, rows, ranked, false, SearchSteps.RANKED_ENTRY, steps);
            text.addStartedWords(ranked, rows, worst.get(), word, work);
            searches.add(new MemoryField(Collections.singletonList(word), ranked.isAll(), ranked.minWords()));
        }
        else
        {
            for (RankedText.PathSearch search : ranked.ofEachPath(ranked.termsIn(text, work)))
            {
                List<MemoryWord> words = new ArrayList<>(search.words.size());
                for (List<RankedText.Term> all : search.words)
                {
                    ranked.visitParts(all, RankedText.Term::field, (terms, factor, isShare) -> {
                        MemoryWord word = new MemoryWord(text, rows, ranked, isShare, SearchSteps.RANKED_ENTRY, steps);
                        for (RankedText.Term term : terms)
                            word.add(term.path(), term.bytes(), term.weight() * factor);
                        words.add(word);
                    });
                }
                words.sort(Comparator.comparingLong(MemoryWord::expectedRows));
                searches.add(new MemoryField(words, search.isAll, search.minWords));
            }
        }

        long matching = 0;
        for (MemoryField field : searches)
        {
            long ofSearch = field.isAll ? rows : 0;
            for (MemoryWord word : field.words)
            {
                if (!word.isShare())
                    ofSearch = field.isAll ? Math.min(ofSearch, word.expectedRows()) : ofSearch + word.expectedRows();
            }
            matching += ofSearch / field.minWords;
        }
        RowIterator filtered = matching > 1 && filter != null && filter.costOfRows() <= matching / 2 ? filter.rows() : null;
        // versions of a row with the same score are there once, as they would take the places of other rows
        TreeSet<Hit> best = new TreeSet<>(order);
        int next = filter == null ? 0 : filter.firstRow();
        int end = filter == null ? rows : filter.endRow();
        int accepted = -1;
        while (limit > 0)
        {
            if (phrases.isEmpty() && searches.size() == 1 && searches.get(0).words.size() == 1)
                searches.get(0).words.get(0).needsPart(best.size() < limit ? worst.get() : Math.max(worst.get(), best.last().score));
            int row = RowIterator.END;
            for (int i = 0; i < searches.size(); i++)
            {
                MemoryField field = searches.get(i);
                row = Math.min(row, MemoryWord.advance(field.words, field.isAll, field.minWords, next));
            }
            if (row >= end)
                break;
            next = row + 1;
            if (filtered != null)
            {
                if (accepted < row)
                    accepted = filtered.advance(row);
                if (accepted != row)
                {
                    next = accepted;
                    continue;
                }
            }
            float score = (float) score(searches, phrases, row, worst.get());
            if (score == 0 || score < worst.get() || after != null && (score > after.score() || score == after.score() && !after.isAfter(row)))
                continue;
            Hit hit = new Hit(row, score);
            boolean isFull = best.size() == limit;
            if (isFull && order.compare(hit, best.last()) > 0 || filter != null && !filter.matches(row))
                continue;
            // the newest version stays
            if (!best.remove(hit) && isFull)
                best.pollLast();
            best.add(hit);
            if (best.size() == limit)
                worst.raise(best.last().score);
        }

        steps.spend();

        return new Hits(new ArrayList<>(best));
    }

    /**
     * @return the exact sum, see {@link RankedText}
     */
    private double score(List<MemoryField> searches, List<MemoryMatches> phrases, int row, float needed) throws IOException
    {
        double best = 0;
        double total = 0;
        for (int i = 0; i < searches.size(); i++)
        {
            MemoryField field = searches.get(i);
            List<MemoryWord> words = field.words;
            double sum = 0;
            boolean hasAll = !words.isEmpty();
            int found = 0;
            for (int j = 0; j < words.size(); j++)
            {
                if (words.get(j).row() == row)
                {
                    if (phrases.isEmpty())
                        sum += words.get(j).part();
                    found += words.get(j).isShare() ? 0 : 1;
                }
                else
                    hasAll &= words.get(j).isShare();
            }
            if (field.isAll ? hasAll : found >= field.minWords)
            {
                if (!phrases.isEmpty())
                    sum = phrases.get(i).score(ranked, i, text.encodedLength(ranked.phrases.get(i).path(), row), Math.max(needed, (float) best));
                best = Math.max(best, sum);
                total += sum;
            }
        }
        return ranked.scoreOfPaths(best, total);
    }

    private static final class Hits implements ScoredRows
    {
        private final List<Hit> hits;
        private int next;

        private Hits(List<Hit> hits)
        {
            this.hits = hits;
        }

        @Override
        public boolean next()
        {
            return next++ < hits.size();
        }

        @Override
        public int row()
        {
            return hits.get(next - 1).row;
        }

        @Override
        public float score()
        {
            return hits.get(next - 1).score;
        }

        @Override
        public void close()
        {
        }
    }
}
