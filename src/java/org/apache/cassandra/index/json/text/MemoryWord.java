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
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.json.RowSet;

/**
 * The rows in memory that have any of the terms which stand for one word of a query.
 * <p>
 * A few terms are moved from row to row together. With many of them, most don't have a given row, so each term is read by
 * itself for a block of rows.
 */
final class MemoryWord
{
    private static final int MIN_TERMS_FOR_BLOCKS = 4;
    private static final int MIN_BLOCK = 128;
    private static final int MAX_BLOCK = 4096;

    /**
     * Of all words of a search. They are spent while the words are moved, as many rows can go by before one is found.
     */
    static final class Steps
    {
        private static final int MAX_UNSPENT = 4096;

        private final SearchLimit work;
        private long unspent;

        Steps(SearchLimit work)
        {
            this.work = work;
        }

        private void add(long steps)
        {
            unspent += steps;
            if (unspent >= MAX_UNSPENT)
                spend();
        }

        void spend()
        {
            for (; unspent > Integer.MAX_VALUE; unspent -= Integer.MAX_VALUE)
                work.spend(Integer.MAX_VALUE);
            int spent = (int) unspent;
            unspent = 0;
            work.spend(spent);
        }
    }

    private static final class Term
    {
        private final MemoryText.Rows rows;
        private final int path;
        private final float weight;

        private Term(MemoryText.Rows rows, int path, float weight)
        {
            this.rows = rows;
            this.path = path;
            this.weight = weight;
        }
    }

    private final MemoryText text;
    /** Those that have rows left. */
    private final List<Term> terms = new ArrayList<>();
    /** With many terms of few rows each, those rows. */
    @Nullable
    private RowSet rare;
    @Nullable
    private RowIterator nextRare;
    private int rareRow = -1;
    private final int rows;
    @Nullable
    private final RankedText ranked;
    private final boolean isShare;
    private final int stepsOfEntry;
    private final Steps steps;
    private int row = -1;
    /** No row with a lower part is wanted. */
    private float needed;
    private boolean hasWeakTerms;
    private boolean isReadByRow;
    /** By row from the first one of the block, what the word adds to its score, or 0 if it doesn't have the word. */
    @Nullable
    private float[] parts;
    private int firstOfBlock;
    private int endOfBlock;

    /**
     * @param rows the number of rows that the search sees
     * @param ranked {@code null} for a search without a score
     * @param isShare whether it only adds the share of a path to a word that is there too, so that no row needs it
     * @param stepsOfEntry when a list of rows moves to one of its entries
     * @param steps of the search
     */
    MemoryWord(MemoryText text, int rows, @Nullable RankedText ranked, boolean isShare, int stepsOfEntry, Steps steps)
    {
        this.text = text;
        this.rows = rows;
        this.ranked = ranked;
        this.isShare = isShare;
        this.stepsOfEntry = stepsOfEntry;
        this.steps = steps;
    }

    void add(int path, byte[] term, float weight)
    {
        MemoryText.Rows found = text.rowsOf(path, term, rows);
        if (found != null)
            terms.add(new Term(found, path, weight));
    }

    void add(int path, MemoryText.Rows ofTerm, float weight)
    {
        terms.add(new Term(ofTerm, path, weight));
    }

    /**
     * @param rows of other terms, for a search without a score
     */
    void add(RowSet rows)
    {
        rare = rows;
        nextRare = rows.iterator();
    }

    /**
     * @return about how many rows have the word, not less
     */
    long expectedRows()
    {
        long expected = rare == null ? 0 : rare.size();
        for (Term term : terms)
            expected += term.rows.expectedRows();
        return Math.min(rows, expected);
    }

    boolean isShare()
    {
        return isShare;
    }

    int row()
    {
        return row;
    }

    /**
     * For a word that is alone. The terms that can't reach the part are left out from the next block of rows on.
     */
    void needsPart(float part)
    {
        hasWeakTerms |= part > needed;
        needed = Math.max(needed, part);
    }

    private void dropWeakTerms()
    {
        if (!hasWeakTerms)
            return;
        hasWeakTerms = false;
        terms.removeIf(term -> term.weight + TextSearch.ROUNDING < needed);
    }

    /**
     * For {@link #addPositions}.
     */
    void readByRow()
    {
        isReadByRow = true;
    }

    void count(TextPhrase.Positions positions, int word) throws IOException
    {
        for (Term term : terms)
            if (term.rows.row() == row)
                positions.count(word, term.rows);
    }

    /**
     * @param word the place of this one in the phrase, of which the current row has a term
     */
    void addPositions(TextPhrase.Positions positions, int word, boolean firstOnly) throws IOException
    {
        for (Term term : terms)
        {
            if (term.rows.row() != row)
                continue;
            steps.add(positions.steps(word, term.rows, firstOnly));
            positions.add(word, term.rows);
        }
    }

    /**
     * @return the first row from the target on, the current one if that is not before it
     */
    int advance(int target) throws IOException
    {
        if (row >= target)
            return row;
        if (!isReadByRow && (parts != null || terms.size() >= MIN_TERMS_FOR_BLOCKS))
            return row = advanceInBlocks(target);
        return row = moveTerms(target);
    }

    /**
     * @return the first row from the target on that one of the terms has
     */
    private int moveTerms(int target) throws IOException
    {
        if (nextRare != null && rareRow < target)
        {
            rareRow = nextRare.advance(target);
            steps.add(stepsOfEntry);
        }
        int first = nextRare == null ? RowIterator.END : rareRow;
        int left = 0;
        int count = terms.size();
        for (int i = 0; i < count; i++)
        {
            Term term = terms.get(i);
            MemoryText.Rows ofTerm = term.rows;
            int next = ofTerm.row();
            if (next < target)
            {
                next = ofTerm.advance(target);
                steps.add(stepsOfEntry + ofTerm.takeSteps());
            }
            if (next == RowIterator.END)
                continue;
            terms.set(left++, term);
            first = Math.min(first, next);
        }
        terms.subList(left, count).clear();
        return first;
    }

    private int advanceInBlocks(int target) throws IOException
    {
        for (int next = target; next < endOfBlock; next++)
        {
            if (parts[next - firstOfBlock] != 0)
                return next;
        }
        dropWeakTerms();
        int first = moveTerms(Math.max(target, endOfBlock));
        if (first != RowIterator.END)
            readBlock(first);
        return first;
    }

    /**
     * Blocks get longer while the search asks for rows near each other, and shorter when a filter passes over many.
     */
    private void readBlock(int first) throws IOException
    {
        int length = MIN_BLOCK;
        if (parts != null)
            length = first - endOfBlock < parts.length ? Math.min(MAX_BLOCK, 2 * parts.length) : Math.max(MIN_BLOCK, parts.length / 2);
        if (parts != null && length == parts.length)
            Arrays.fill(parts, 0);
        else
            parts = new float[length];
        firstOfBlock = first;
        endOfBlock = Math.min(rows, first + length);
        for (; nextRare != null && rareRow < endOfBlock; rareRow = nextRare.next())
        {
            parts[rareRow - first] = 1;
            steps.add(stepsOfEntry);
        }
        for (int i = 0; i < terms.size(); i++)
        {
            Term term = terms.get(i);
            int entries = 0;
            for (int next = term.rows.row(); next < endOfBlock; next = term.rows.next())
            {
                parts[next - first] = Math.max(parts[next - first], part(term, next));
                entries++;
            }
            steps.add(SearchSteps.ENTRY + (long) entries * stepsOfEntry);
        }
    }

    private float part(Term term, int row)
    {
        return ranked == null ? 1 : ranked.part(term.path, term.weight, term.rows.frequency(), text.encodedLength(term.path, row));
    }

    /**
     * @return what the word adds to the score of the current row
     */
    float part()
    {
        if (parts != null)
            return parts[row - firstOfBlock];
        float best = 0;
        for (int i = 0; i < terms.size(); i++)
        {
            Term term = terms.get(i);
            if (term.rows.row() == row)
                best = Math.max(best, part(term, row));
        }
        return best;
    }

    /**
     * @param words the one with the fewest rows first
     * @param isAll whether a row needs every word
     * @param minWords that a row needs otherwise
     * @return the first row from the target on that has the words, to which those that have it are moved
     */
    static int advance(List<MemoryWord> words, boolean isAll, int minWords, int target) throws IOException
    {
        if (!isAll && minWords > 1)
            return advanceToSeveral(words, minWords, target);
        if (!isAll)
        {
            int first = RowIterator.END;
            for (int i = 0; i < words.size(); i++)
                first = Math.min(first, words.get(i).advance(target));
            return first;
        }
        int row = target;
        boolean hasShares = false;
        for (int i = 0; i < words.size(); i++)
        {
            if (words.get(i).isShare)
            {
                hasShares = true;
                continue;
            }
            int next = words.get(i).advance(row);
            if (next == RowIterator.END)
                return next;
            if (next > row && i > 0)
                i = -1;
            row = next;
        }
        for (int i = 0; hasShares && i < words.size(); i++)
        {
            if (words.get(i).isShare)
                words.get(i).advance(row);
        }
        return words.isEmpty() ? RowIterator.END : row;
    }

    /**
     * A row that has so many of the words has one of the rarest, those that are left without one less than so many of the others.
     */
    private static int advanceToSeveral(List<MemoryWord> words, int minWords, int target) throws IOException
    {
        int count = 0;
        for (int i = 0; i < words.size(); i++)
            count += words.get(i).isShare ? 0 : 1;
        if (count < minWords)
            return RowIterator.END;
        for (int from = target; ; from++)
        {
            int row = RowIterator.END;
            int leading = 0;
            int next = 0;
            for (; leading <= count - minWords; next++)
            {
                if (words.get(next).isShare)
                    continue;
                row = Math.min(row, words.get(next).advance(from));
                leading++;
            }
            if (row == RowIterator.END)
                return row;
            int found = 0;
            int left = count - leading;
            for (int i = 0; i < next; i++)
                found += !words.get(i).isShare && words.get(i).row == row ? 1 : 0;
            for (; next < words.size() && found + left >= minWords; next++)
            {
                if (words.get(next).isShare)
                    continue;
                left--;
                found += words.get(next).advance(row) == row ? 1 : 0;
            }
            if (found >= minWords)
            {
                // the score has the shares and every word
                for (int i = 0; i < words.size(); i++)
                    words.get(i).advance(row);
                return row;
            }
            from = row;
        }
    }
}
