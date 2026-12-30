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
        int rows = text.rows();
        MemoryWord.Steps steps = new MemoryWord.Steps(work);
        List<MemoryWord> words = new ArrayList<>(ranked.wordCount());
        if (ranked.isOfAllStartedWords())
        {
            MemoryWord word = new MemoryWord(text, rows, ranked, false, SearchSteps.RANKED_ENTRY, steps);
            text.addStartedWords(ranked, rows, worst.get(), word, work);
            words.add(word);
        }
        else
        {
            for (List<RankedText.Term> all : ranked.termsIn(text, work))
            {
                ranked.visitParts(all, RankedText.Term::field, (terms, factor, isShare) -> {
                    MemoryWord word = new MemoryWord(text, rows, ranked, isShare, SearchSteps.RANKED_ENTRY, steps);
                    for (RankedText.Term term : terms)
                        word.add(term.path(), term.bytes(), term.weight() * factor);
                    words.add(word);
                });
            }
        }
        words.sort(Comparator.comparingLong(MemoryWord::expectedRows));

        long matching = ranked.isAll() ? rows : 0;
        for (MemoryWord word : words)
        {
            if (!word.isShare())
                matching = ranked.isAll() ? Math.min(matching, word.expectedRows()) : matching + word.expectedRows();
        }
        RowIterator filtered = matching > 1 && filter != null && filter.costOfRows() <= matching / 2 ? filter.rows() : null;
        // versions of a row with the same score are there once, as they would take the places of other rows
        TreeSet<Hit> best = new TreeSet<>(order);
        int next = filter == null ? 0 : filter.firstRow();
        int end = filter == null ? rows : filter.endRow();
        int accepted = -1;
        while (limit > 0)
        {
            if (words.size() == 1)
                words.get(0).needsPart(best.size() < limit ? worst.get() : Math.max(worst.get(), best.last().score));
            int row = MemoryWord.advance(words, ranked.isAll(), next);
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
            float score = (float) score(words, row);
            if (score < worst.get() || after != null && (score > after.score() || score == after.score() && !after.isAfter(row)))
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
    private static double score(List<MemoryWord> words, int row)
    {
        double sum = 0;
        for (int i = 0; i < words.size(); i++)
        {
            if (words.get(i).row() == row)
                sum += words.get(i).part();
        }
        return sum;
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
