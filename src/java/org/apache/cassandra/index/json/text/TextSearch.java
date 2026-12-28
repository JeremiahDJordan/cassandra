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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;

/**
 * Searches one segment: the score is a sum over the words, of each the best term.
 * <p>
 * A filter with few rows leads the search: the score of each of them is computed as far as it can be good enough.
 * Otherwise {@link WindowScorer} skips blocks that have no row with a score that is good enough. In both cases
 * the filter is asked last whether a row matches.
 */
final class TextSearch implements RankedSegment
{
    /** Of these rows so many are looked at together. The first ones are fewer, so that a score that is good enough is soon known. */
    static final int CHUNK = 1 << 16;
    private static final int FIRST_CHUNK = 1 << 10;
    /** For a term in more rows the lengths of rows beside each other are read together. */
    private static final int ROWS_FOR_ONE_OF_FREQUENT_TERM = 32;
    /** A longer list has blocks with their best scores. */
    private static final int ENTRIES_OF_SHORT_LIST = Bp128.BLOCK_SIZE;
    private static final int MAX_ENTRIES_OF_SHORT_LISTS = 1 << 16;
    /** A filter that keeps fewer leads the search, with a look-up of all words for each of its rows. */
    private static final int ROWS_FOR_ONE_OF_LIST = 64;
    /** A filter that keeps more is only asked for the rows with a good score. */
    private static final int ROWS_FOR_ONE_OF_FILTER = 3;
    /**
     * The lists of rows that are read side by side, each with {@link SearchLimit#BYTES_OF_AN_OPEN_LIST}. With more terms they are read one after the
     * other, for the rows of the filter or for all.
     */
    static final int MAX_OPEN_TERMS = 8192;
    /** For a word of a filter. The lists of more terms are read for a window of rows at a time. */
    private static final int MAX_OPEN_TERMS_OF_WORD = 6;

    /** More than what the part of a term is rounded up by, and an error of a sum of doubles. */
    private static final double ROUNDING = 0x1p-30;

    private final TextSegment segment;
    private final RankedText ranked;
    /** That the filter can keep, ascending, or {@code null} for all. */
    @Nullable
    private final int[] rows;
    private final SearchArrays arrays;

    TextSearch(TextSegment segment, RankedText ranked, @Nullable int[] rows, SearchArrays arrays)
    {
        this.segment = segment;
        this.ranked = ranked;
        this.rows = rows;
        this.arrays = arrays;
    }

    @Override
    public ScoredRows best(int limit, @Nullable RowFilter filter, @Nullable After after, WorstScore worst, SearchLimit work)
    throws IOException
    {
        int first = filter == null ? 0 : filter.firstRow();
        int end = filter == null ? segment.rows() : Math.min(filter.endRow(), segment.rows());
        BestRows best = new BestRows(limit, after, worst);
        if (first < end)
        {
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                segment.checked(() -> {
                    search(first, end, filter, best, work);
                    return end;
                });
            }
        }
        return best.rows();
    }

    /**
     * A term that the segment has.
     */
    private static final class FoundTerm
    {
        private final RankedText.Term term;
        private final V10SectionB.Entry entry;

        private FoundTerm(RankedText.Term term, V10SectionB.Entry entry)
        {
            this.term = term;
            this.entry = entry;
        }
    }

    private void search(int first, int end, @Nullable RowFilter filter, BestRows best, SearchLimit work) throws IOException
    {
        TextReader reader = segment.reader(end, work, SearchSteps.RANKED_ENTRY);
        List<List<FoundTerm>> words = new ArrayList<>();
        int terms = 0;
        long matching = ranked.isAll() ? segment.rows() : 0;
        List<List<RankedText.Term>> all = ranked.termsIn(segment, rows, work, null);
        double limit = 0;
        for (List<RankedText.Term> word : all)
            limit += limitOf(word);
        double needed = Math.nextDown(best.needed());
        for (List<RankedText.Term> word : all)
        {
            List<FoundTerm> found = new ArrayList<>();
            long ofWord = 0;
            double ofOthers = limit - limitOf(word);
            for (RankedText.Term term : word)
            {
                // the best rows of other segments are better than any that has this term as the best one of the word
                if (ofOthers + term.weight() + ROUNDING < needed)
                    continue;
                reader.step(word.size() == 1 ? SearchSteps.LOOKUP : SearchSteps.JUMP);
                V10SectionB.Entry entry = reader.find(term.path(), term.bytes());
                if (entry == null)
                    continue;
                found.add(new FoundTerm(term, entry));
                ofWord += entry.docFreq;
            }
            if (!found.isEmpty())
                words.add(found);
            else if (ranked.isAll())
                return;
            terms += found.size();
            matching = ranked.isAll() ? Math.min(matching, ofWord) : Math.min(segment.rows(), matching + ofWord);
        }
        if (words.isEmpty())
            return;

        long matchingInRange = matching * (end - first) / segment.rows();
        long cost = filter == null ? Long.MAX_VALUE : filter.costOfRows();
        // through the chunk cache the caller asks, in all segments at once
        if (!segment.ahead().isCached())
            askFor(words, first, end, Math.min(cost, matchingInRange));
        // each row of the list is looked up in all terms
        boolean isListCheap = cost <= Math.min((end - first) / ROWS_FOR_ONE_OF_LIST, (end - first) / terms);
        boolean areTooMany = terms > work.maxOpenLists();
        arrays.start();
        if (isListCheap || areTooMany && cost <= end - first)
            searchRows(filter.rows(), end, filter, words, reader, best);
        else if (areTooMany)
            searchRows(allRows(first, end), end, filter, words, reader, best);
        else
            searchWindows(first, end, filter, cost <= Math.min(matchingInRange, (end - first) / ROWS_FOR_ONE_OF_FILTER), words, reader, best);
        arrays.finish();
        reader.spend();
    }

    private void askFor(List<List<FoundTerm>> words, int first, int end, long matching) throws IOException
    {
        TextAhead.Search ahead = segment.ahead().new Search();
        long[] entries = new long[segment.pathCount()];
        for (List<FoundTerm> word : words)
        {
            for (FoundTerm found : word)
            {
                ahead.addList(found.entry);
                entries[found.term.path()] += found.entry.docFreq;
            }
        }
        ahead.askForLists();
        for (int path = 0; path < entries.length; path++)
        {
            if (entries[path] > 0)
                ahead.askForLengths(path, first, end, segment.rows(), Math.min(entries[path], matching));
        }
    }

    /**
     * @return more than what the word can add to a score
     */
    private static double limitOf(List<RankedText.Term> word)
    {
        double limit = 0;
        for (RankedText.Term term : word)
            limit = Math.max(limit, term.weight() + ROUNDING);
        return limit;
    }

    private void searchWindows(int first, int end, @Nullable RowFilter filter, boolean asksFirst, List<List<FoundTerm>> words, TextReader reader, BestRows best) throws IOException
    {
        List<WindowScorer.OpenWord> open = new ArrayList<>(words.size());
        TextLengths.PathLengths[] lengths = new TextLengths.PathLengths[segment.pathCount()];
        Map<Long, float[]> computed = new HashMap<>();
        for (List<FoundTerm> word : words)
        {
            List<WindowScorer.OpenTerm> terms = new ArrayList<>(word.size());
            // a row of the filter has to be found in all lists, whatever they add
            WindowScorer.ShortLists shortLists = word.size() > 1 && !asksFirst ? new WindowScorer.ShortLists() : null;
            for (FoundTerm found : word)
            {
                int path = found.term.path();
                if (shortLists != null && found.entry.docFreq <= ENTRIES_OF_SHORT_LIST && shortLists.size() < MAX_ENTRIES_OF_SHORT_LISTS)
                {
                    addEntries(found, first, end, shortLists, reader);
                    continue;
                }
                boolean isFrequent = found.entry.docFreq >= segment.rows() / ROWS_FOR_ONE_OF_FREQUENT_TERM;
                if (isFrequent && lengths[path] == null)
                    lengths[path] = reader.pathLengths(path);
                TextLengths.PathLengths ofPath = isFrequent ? lengths[path] : null;
                terms.add(new WindowScorer.OpenTerm(ranked, path, found.term.weight(),
                                                    reader.entries(found.entry),
                                                    ofPath != null ? null : reader.lengths(path),
                                                    ofPath, found.entry.docFreq,
                                                    computed, reader));
            }
            if (shortLists != null && shortLists.size() > 0)
                shortLists.order(segment.rows());
            else
                shortLists = null;
            open.add(new WindowScorer.OpenWord(terms, shortLists));
        }
        new WindowScorer(open, ranked.isAll(), filter, asksFirst, best, reader, arrays, end - first).search(first, end);
    }

    private void addEntries(FoundTerm found, int first, int end, WindowScorer.ShortLists lists, TextReader reader) throws IOException
    {
        int path = found.term.path();
        TextReader.Rows entries = reader.countedRows(found.entry, true);
        TextLengths.Reader lengths = reader.lengths(path);
        try
        {
            for (int row = first == 0 ? entries.next() : entries.advance(first); row < end; row = entries.next())
                lists.add(row, ranked.part(path, found.term.weight(), entries.frequency(), lengths.length(row)));
        }
        finally
        {
            entries.release();
            lengths.release();
        }
    }

    /**
     * Computes the scores of some rows, for one term after the other. The words that can add the most come first, and a row
     * is dropped when all others can't make its score good enough. So most rows need no look at the frequent words.
     */
    private void searchRows(RowIterator all, int end, @Nullable RowFilter filter, List<List<FoundTerm>> words,
                            TextReader reader, BestRows best) throws IOException
    {
        words.sort((left, right) -> Float.compare(largestWeight(right), largestWeight(left)));
        // what a word and the ones after it can add at most
        double[] limits = new double[words.size() + 1];
        for (int i = words.size() - 1; i >= 0; i--)
            limits[i] = limits[i + 1] + largestWeight(words.get(i)) + 0x1p-31;

        int chunk = FIRST_CHUNK;
        int next = all.next();
        while (next < end)
        {
            arrays.makeRoomForRows(chunk);
            int[] rows = arrays.rows;
            double[] scores = arrays.sums;
            float[] parts = arrays.parts;
            int size = 0;
            for (; next < end && size < chunk; next = all.next())
            {
                rows[size++] = next;
                reader.step(SearchSteps.ENTRY);
            }
            boolean isFull = size == chunk;
            // a row has no score until it has a word
            Arrays.fill(scores, 0, size, 0);
            double needed = Math.nextDown(best.needed());
            for (int word = 0; word < words.size(); word++)
            {
                for (FoundTerm term : words.get(word))
                    addParts(term, rows, size, parts, reader);
                int kept = 0;
                for (int i = 0; i < size; i++)
                {
                    double score = scores[i] + parts[i];
                    boolean hasWord = parts[i] != 0;
                    parts[i] = 0;
                    if (!hasWord && ranked.isAll() || score + limits[word + 1] <= needed)
                        continue;
                    rows[kept] = rows[i];
                    scores[kept++] = score;
                }
                size = kept;
            }
            for (int i = 0; i < size; i++)
            {
                if (scores[i] > 0 && best.canHave(rows[i], (float) scores[i]) && (filter == null || filter.matches(rows[i])))
                    best.add(rows[i], (float) scores[i]);
            }
            if (isFull && chunk < CHUNK)
                chunk *= 2;
        }
    }

    private static float largestWeight(List<FoundTerm> word)
    {
        float largest = 0;
        for (FoundTerm found : word)
            largest = Math.max(largest, found.term.weight());
        return largest;
    }

    /**
     * @param parts of the rows, 0 for one that has no term of the word so far
     */
    private void addParts(FoundTerm found, int[] rows, int size, float[] parts, TextReader reader) throws IOException
    {
        int path = found.term.path();
        TextReader.Rows matches = reader.countedRows(found.entry, true);
        TextLengths.Reader lengths = reader.lengths(path);
        try
        {
            for (int i = 0; i < size; )
            {
                int match = matches.row() < rows[i] ? matches.advance(rows[i]) : matches.row();
                if (match == rows[i])
                {
                    parts[i] = Math.max(parts[i], ranked.part(path, found.term.weight(), matches.frequency(), lengths.length(match)));
                    i++;
                }
                else
                {
                    i = firstFrom(match, rows, i + 1, size);
                }
            }
        }
        finally
        {
            matches.release();
            lengths.release();
        }
    }

    /**
     * Looks near the start first, as the rows of both lists are often close.
     *
     * @return the first place from the given one on whose row is not before this one, or the size
     */
    static int firstFrom(int row, int[] rows, int from, int size)
    {
        int low = from;
        int step = 1;
        int high = from;
        while (high < size && rows[high] < row)
        {
            low = high + 1;
            high += step;
            step <<= 1;
        }
        high = Math.min(high, size);
        while (low < high)
        {
            int middle = (low + high) >>> 1;
            if (rows[middle] < row)
                low = middle + 1;
            else
                high = middle;
        }
        return low;
    }

    private static RowIterator allRows(int first, int end)
    {
        return new RowIterator()
        {
            private int row = first - 1;

            @Override
            public int next()
            {
                return advance(row + 1);
            }

            @Override
            public int advance(int target)
            {
                row = target;
                return row < end ? row : END;
            }
        };
    }

    /**
     * @return the rows of a filter, which can be closed before the end of a search
     */
    static RowIterator rows(TextSegment segment, TextQuery query, SearchLimit work) throws IOException
    {
        // of a mapped file it has only a place
        if (segment.bytesOfReader() == 0)
            return openRows(segment, query, work);
        TextInput.ListChunks chunks = new TextInput.ListChunks();
        RowIterator rows;
        chunks.startRead();
        try
        {
            rows = openRows(segment, query, work);
        }
        catch (Throwable t)
        {
            chunks.endRead();
            chunks.close();
            throw t;
        }
        chunks.endRead();
        return new RowIterator()
        {
            @Override
            public int next() throws IOException
            {
                chunks.startRead();
                try
                {
                    return rows.next();
                }
                finally
                {
                    chunks.endRead();
                }
            }

            @Override
            public int advance(int row) throws IOException
            {
                chunks.startRead();
                try
                {
                    return rows.advance(row);
                }
                finally
                {
                    chunks.endRead();
                }
            }

            @Override
            public void close()
            {
                chunks.close();
            }
        };
    }

    private static RowIterator openRows(TextSegment segment, TextQuery query, SearchLimit work) throws IOException
    {
        boolean isOneList = query.words().size() == 1 && query.words().get(0).pattern() == null && query.words().get(0).terms().size() == 1
                            && query.pathCount() == 1;
        HeldTerms held = new HeldTerms(segment, query, work);
        TextReader reader = segment.reader(held, isOneList ? SearchSteps.ENTRY : SearchSteps.ENTRY_OF_SEVERAL);
        TextAhead.Search ahead = segment.ahead().new Search();
        List<CostedRows> words = new ArrayList<>();
        for (int next = 0; next < query.words().size(); )
        {
            List<V10SectionB.Entry> terms = new ArrayList<>();
            do
                addTerms(segment, query, query.words().get(next++), reader, held, terms, ahead);
            while (next < query.words().size() && (!query.isAll() || query.words().get(next).isAlternative()));
            ahead.askForLists();
            if (terms.isEmpty())
                return NO_ROWS;
            if (terms.size() > MAX_OPEN_TERMS_OF_WORD)
            {
                RowsOfTerms windowed = new RowsOfTerms(reader, terms, held);
                words.add(new CostedRows(windowed, windowed.cost()));
            }
            else
            {
                words.add(openLists(reader, terms, held));
            }
        }
        if (words.isEmpty())
            return NO_ROWS;

        RowIterator matches = words.size() == 1 ? words.get(0).iterator : new AllRows(words);
        return new RowIterator()
        {
            @Override
            public int next() throws IOException
            {
                return segment.checked(matches::next);
            }

            @Override
            public int advance(int row) throws IOException
            {
                return segment.checked(() -> matches.advance(row));
            }
        };
    }

    private static void addTerms(TextSegment segment, TextQuery query, TextQuery.Word word, TextReader reader,
                                 HeldTerms held, List<V10SectionB.Entry> terms, TextAhead.Search ahead) throws IOException
    {
        for (byte[] bytes : query.termsIn(segment, word, held))
        {
            for (int i = 0; i < query.pathCount(); i++)
            {
                if (!word.isAt(i))
                    continue;
                reader.step(SearchSteps.LOOKUP);
                V10SectionB.Entry entry = reader.find(query.path(i), bytes);
                if (entry == null)
                    continue;
                terms.add(entry);
                ahead.addList(entry);
            }
        }
    }

    private static CostedRows openLists(TextReader reader, List<V10SectionB.Entry> terms, HeldTerms held) throws IOException
    {
        if (terms.size() == 1)
        {
            V10SectionB.Entry only = terms.get(0);
            held.addList(only);
            TextReader.Rows list = reader.countedRows(only, false);
            return new CostedRows(list, list.cost());
        }
        TextReader.Rows[] lists = new TextReader.Rows[terms.size()];
        long cost = 0;
        for (int i = 0; i < terms.size(); i++)
        {
            V10SectionB.Entry entry = terms.get(i);
            held.addList(entry);
            lists[i] = reader.countedRows(entry, false);
            cost += entry.docFreq;
        }
        return new CostedRows(new AnyRows(lists), Math.min(cost, reader.maxDoc()));
    }

    private static final class CostedRows
    {
        private final RowIterator iterator;
        private final long cost;

        private CostedRows(RowIterator iterator, long cost)
        {
            this.iterator = iterator;
            this.cost = cost;
        }
    }

    /**
     * Disjunction of a small number of ascending row iterators.
     */
    static final class AnyRows implements RowIterator
    {
        private final TextReader.Rows[] lists;
        private int row = -1;

        AnyRows(TextReader.Rows[] lists)
        {
            this.lists = lists;
        }

        int row()
        {
            return row;
        }

        @Override
        public int next() throws IOException
        {
            return row == END ? END : advance(row + 1);
        }

        @Override
        public int advance(int target) throws IOException
        {
            int min = END;
            for (int i = 0; i < lists.length; i++)
            {
                TextReader.Rows list = lists[i];
                int r = list.row();
                if (r < target)
                    r = target == r + 1 ? list.next() : list.advance(target);
                if (r < min)
                    min = r;
            }
            row = min;
            return min;
        }
    }

    /**
     * Leapfrog conjunction of ascending row iterators, led by the lowest-cost child.
     */
    private static final class AllRows implements RowIterator
    {
        private final RowIterator[] lists;
        private final int[] current;
        private int row = -1;

        private AllRows(List<CostedRows> children)
        {
            children.sort(Comparator.comparingLong(c -> c.cost));
            this.lists = new RowIterator[children.size()];
            this.current = new int[children.size()];
            Arrays.fill(this.current, -1);
            for (int i = 0; i < children.size(); i++)
                this.lists[i] = children.get(i).iterator;
        }

        @Override
        public int next() throws IOException
        {
            return row == END ? END : advance(row + 1);
        }

        @Override
        public int advance(int target) throws IOException
        {
            int candidate = current[0] < target ? (target == current[0] + 1 ? lists[0].next() : lists[0].advance(target)) : current[0];
            current[0] = candidate;
            while (candidate != END)
            {
                boolean matched = true;
                for (int i = 1; i < lists.length; i++)
                {
                    int found = current[i];
                    if (found < candidate)
                    {
                        found = candidate == found + 1 ? lists[i].next() : lists[i].advance(candidate);
                        current[i] = found;
                    }
                    if (found != candidate)
                    {
                        if (found == END)
                        {
                            row = END;
                            return END;
                        }
                        candidate = lists[0].advance(found);
                        current[0] = candidate;
                        matched = false;
                        break;
                    }
                }
                if (matched)
                {
                    row = candidate;
                    return candidate;
                }
            }
            row = END;
            return END;
        }
    }

    static final RowIterator NO_ROWS = new RowIterator()
    {
        @Override
        public int next()
        {
            return END;
        }

        @Override
        public int advance(int row)
        {
            return END;
        }
    };

    /**
     * The best rows so far. Rows come in their order, so of two with one score the first is the better one.
     */
    static final class BestRows
    {
        private final int limit;
        @Nullable
        private final After after;
        private final WorstScore worst;
        /** A heap with the worst row first. */
        private float[] scores;
        private int[] rows;
        private int size;

        private BestRows(int limit, @Nullable After after, WorstScore worst)
        {
            this.limit = limit;
            this.after = after;
            this.worst = worst;
            this.scores = new float[Math.min(limit, 64)];
            this.rows = new int[scores.length];
        }

        /**
         * @return the lowest score that a row still needs
         */
        float needed()
        {
            return Math.max(worst.get(), size < limit ? 0 : Math.nextUp(scores[0]));
        }

        boolean canHave(int row, float score)
        {
            return score >= needed() && (after == null || score < after.score() || score == after.score() && after.isAfter(row));
        }

        void add(int row, float score)
        {
            if (!canHave(row, score))
                return;
            if (size < limit)
            {
                if (size == scores.length)
                {
                    int capacity = (int) Math.min(limit, 2L * size);
                    scores = Arrays.copyOf(scores, capacity);
                    rows = Arrays.copyOf(rows, capacity);
                }
                int place = size++;
                while (place > 0 && isWorse(score, row, (place - 1) >>> 1))
                {
                    scores[place] = scores[(place - 1) >>> 1];
                    rows[place] = rows[(place - 1) >>> 1];
                    place = (place - 1) >>> 1;
                }
                scores[place] = score;
                rows[place] = row;
            }
            else
            {
                replaceWorst(row, score);
            }
            if (size == limit)
                worst.raise(scores[0]);
        }

        private void replaceWorst(int row, float score)
        {
            int place = 0;
            for (int child = 1; child < size; child = 2 * place + 1)
            {
                if (child + 1 < size && isWorse(scores[child + 1], rows[child + 1], child))
                    child++;
                if (isWorse(score, row, child))
                    break;
                scores[place] = scores[child];
                rows[place] = rows[child];
                place = child;
            }
            scores[place] = score;
            rows[place] = row;
        }

        private boolean isWorse(float score, int row, int place)
        {
            return score < scores[place] || score == scores[place] && row > rows[place];
        }

        private ScoredRows rows()
        {
            // the worst one goes to the end each time
            float lowest = worst.get();
            int all = size;
            while (size > 0)
            {
                float score = scores[0];
                int row = rows[0];
                size--;
                replaceWorst(rows[size], scores[size]);
                scores[size] = score;
                rows[size] = row;
            }
            int count = all;
            while (count > 0 && scores[count - 1] < lowest)
                count--;
            int end = count;
            return new ScoredRows()
            {
                private int current = -1;

                @Override
                public boolean next()
                {
                    return ++current < end;
                }

                @Override
                public int row()
                {
                    return rows[current];
                }

                @Override
                public float score()
                {
                    return scores[current];
                }

                @Override
                public void close()
                {
                }
            };
        }
    }
}
