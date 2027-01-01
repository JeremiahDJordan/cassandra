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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntToDoubleFunction;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;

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
    /** Of a word whose rows are looked up for those of a filter. */
    private static final int MAX_SHORT_LISTS_OF_FILTER = 8;
    /** A filter that keeps fewer leads the search, with a look-up of all words for each of its rows. */
    private static final int ROWS_FOR_ONE_OF_LIST = 64;
    /** The part of the rows for which a filter is read before the words. When it costs more, it is only asked for the rows with a good score. */
    private static final double PART_FOR_FILTER = 2.0 / 3;
    /**
     * The lists of rows that are read side by side, each with {@link SearchLimit#BYTES_OF_AN_OPEN_LIST}. With more terms they are read one after the
     * other, for the rows of the filter or for all.
     */
    static final int MAX_OPEN_TERMS = 8192;
    /** For a word of a filter. The lists of more terms are read for a window of rows at a time. */
    private static final int MAX_OPEN_TERMS_OF_WORD = 6;

    /** That begin with some letters, before the rows of a narrow filter are marked for the others. */
    private static final int WORDS_BEFORE_MARKS = 32;
    /** That a search holds at a time of those that begin with some letters. */
    private static final int MAX_WAITING_WORDS = MAX_ENTRIES_OF_SHORT_LISTS - ENTRIES_OF_SHORT_LIST;

    /** More than any word has. */
    static final int MAX_LETTERS = TextPaths.MAX_WORD_BYTES;
    /** By so many letters at most the words are longer that are searched together. */
    static final int[] LETTERS_AFTER_START = { 2, 6, MAX_LETTERS };

    /** More than what the part of a term is rounded up by, and an error of a sum of doubles. */
    static final double ROUNDING = 0x1p-26;

    private final TextSegment segment;
    private final RankedText ranked;
    /** That the filter can keep, ascending, or {@code null} for all. */
    @Nullable
    private final int[] rows;
    private final SearchArrays arrays;
    /** The candidates of a narrow filter, also for the walk over the rows before a page. */
    @Nullable
    private FixedBitSet candidates;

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
            finally
            {
                candidates = null;
                work.release(this);
            }
        }
        return best.rows();
    }

    /**
     * A term that the segment has.
     */
    private static final class FoundTerm
    {
        private final int path;
        /** See {@link RankedText.Term#field}. */
        private final int field;
        private final float weight;
        /** Whether it only adds the share of a path to a word that is there too. All terms of a list are the same in this. */
        private final boolean isShare;
        private final V10SectionB.Entry entry;

        private FoundTerm(int path, float weight, V10SectionB.Entry entry)
        {
            this(path, 0, weight, false, entry);
        }

        private FoundTerm(int path, int field, float weight, boolean isShare, V10SectionB.Entry entry)
        {
            this.path = path;
            this.field = field;
            this.weight = weight;
            this.isShare = isShare;
            this.entry = entry;
        }
    }

    private void search(int first, int end, @Nullable RowFilter filter, BestRows best, SearchLimit work) throws IOException
    {
        boolean byWords = ranked.phrases.isEmpty();
        TextReader reader = byWords ? segment.reader(end, work, SearchSteps.RANKED_ENTRY) : null;
        Map<Long, float[]> computed = byWords ? new HashMap<>() : null;
        // each row is in the answer with the best of the scores that it is found with
        Pass pass;
        boolean isInPasses = true;
        if (!byWords)
        {
            pass = (allowed, found) -> searchEach(List.of(), first, end, allowed, found, reader, computed, work);
            isInPasses = ranked.phrases.size() > 1;
        }
        else if (ranked.isOfAllStartedWords())
            pass = (allowed, found) -> searchStartedWords(first, end, allowed, found, reader, computed, work);
        else
        {
            List<RankedText.PathSearch> searches = ranked.ofEachPath(ranked.termsIn(segment, rows, work, null));
            if (ranked.isSumOfPaths() && searches.size() > 1)
            {
                pass = (allowed, found) -> searchSumOfPaths(searches, first, end, allowed, found, reader, computed, work);
                isInPasses = false;
            }
            else
            {
                pass = (allowed, found) -> searchEach(searches, first, end, allowed, found, reader, computed, work);
                isInPasses = searches.size() > 1;
            }
        }
        if (isInPasses && best.after != null)
        {
            // a row can have a better score that puts it before the page, and a worse one that is found first
            RowsBefore before = new RowsBefore(best.after, first, end);
            boolean isNarrow = filter != null && filter.costOfRows() <= (end - first) / ROWS_FOR_ONE_OF_LIST;
            boolean isSearched = pass.search(isNarrow ? filter : null, before);
            if (isNarrow && isSearched)
                filter.startAgain();
            best.before = before;
        }
        pass.search(filter, best);
    }

    /**
     * Goes through the rows once or more.
     */
    private interface Pass
    {
        /**
         * @return whether the filter was used
         */
        boolean search(@Nullable RowFilter filter, BestRows best) throws IOException;
    }

    private boolean searchEach(List<RankedText.PathSearch> searches, int first, int end, @Nullable RowFilter filter, BestRows best, TextReader reader,
                               Map<Long, float[]> computed, SearchLimit work) throws IOException
    {
        boolean isSearched = false;
        int paths = ranked.phrases.isEmpty() ? searches.size() : ranked.phrases.size();
        for (int i = 0; i < paths; i++)
        {
            if (isSearched)
            {
                best.startAgain();
                if (filter != null)
                    filter.startAgain();
            }
            RankedText.PathSearch path = ranked.phrases.isEmpty() ? searches.get(i) : null;
            List<List<FoundTerm>> found = path == null ? null : lookedUpTerms(path.words, path.isAll, limitOf(path.words), Math.nextDown(best.needed()), reader);
            if (searches.size() == 1)
                return search(found, path.isAll, path.minWords, first, end, filter, best, reader, computed, work);
            // what is read of these lists isn't needed for the next path
            TextInput.ListChunks chunks = new TextInput.ListChunks();
            chunks.startRead();
            try
            {
                isSearched = path == null ? searchPhrase(i, first, end, filter, best, work)
                                          : search(found, path.isAll, path.minWords, first, end, filter, best, reader, computed, work);
            }
            finally
            {
                chunks.endRead();
                chunks.close();
            }
        }
        return isSearched;
    }

    private boolean searchPhrase(int path, int first, int end, @Nullable RowFilter filter, BestRows best, SearchLimit work) throws IOException
    {
        if (ranked.phraseLimit(path) < best.needed())
            return false;
        TextQuery query = ranked.phrases.get(path).exact();
        TextMatches matches = new TextMatches(segment, query, work);
        try
        {
            RowIterator opened = openRows(segment, query, matches, work);
            if (opened == NO_ROWS)
                return false;
            RowsOfPhrase phrase = (RowsOfPhrase) opened;
            TextLengths.Reader lengths = phrase.reader.lengths(query.path(0));
            RowIterator allowed = filter != null && filter.costOfRows() <= (end - first) / ROWS_FOR_ONE_OF_LIST ? filter.rows() : null;
            int accepted = -1;
            for (int row = phrase.rows.advance(first); row < end; row = phrase.rows.advance(row + 1))
            {
                if (allowed != null && accepted < row)
                    accepted = allowed.advance(row);
                if (accepted >= end)
                    break;
                if (accepted > row)
                {
                    row = accepted - 1;
                    continue;
                }
                byte length = lengths.length(row);
                float score = ranked.phraseScore(path, phrase.bound(row), length);
                if (score < best.needed())
                    continue;
                if (!query.phrase().isSingleTerm())
                    score = ranked.phraseScore(path, phrase.frequency(row, false), length);
                if (score > 0 && best.canHave(row, score) && (filter == null || filter.matches(row)))
                    best.add(row, score);
            }
            phrase.reader.spend();
            return true;
        }
        finally
        {
            matches.forget();
        }
    }

    private static final class FoundField
    {
        private final List<List<FoundTerm>> words;
        private final boolean isAll;
        private final int minWords;
        private final int terms;
        private final long entries;
        private final long matching;
        private final int openLists;

        private FoundField(List<List<FoundTerm>> words, boolean isAll, int minWords, int terms, long entries, long matching, int openLists)
        {
            this.words = words;
            this.isAll = isAll;
            this.minWords = minWords;
            this.terms = terms;
            this.entries = entries;
            this.matching = matching;
            this.openLists = openLists;
        }
    }

    @Nullable
    private FoundField foundField(List<List<FoundTerm>> all, boolean isAll, int minWords)
    {
        List<List<FoundTerm>> words = new ArrayList<>(all.size());
        int terms = 0;
        long entries = 0;
        long matching = isAll ? segment.rows() : 0;
        int foundWords = 0;
        int openLists = 0;
        for (List<FoundTerm> found : all)
        {
            long ofWord = 0;
            for (FoundTerm term : found)
                ofWord += term.entry.docFreq;
            boolean isShare = isShare(found);
            entries += ofWord;
            terms += found.size();
            foundWords += found.isEmpty() || isShare ? 0 : 1;
            if (!found.isEmpty())
            {
                words.add(found);
                openLists += openLists(found);
            }
            else if (isAll)
                return null;
            if (!isShare)
                matching = isAll ? Math.min(matching, ofWord) : Math.min(segment.rows(), matching + ofWord);
        }
        if (words.isEmpty() || foundWords < minWords && !isAll)
            return null;
        return new FoundField(words, isAll, minWords, terms, entries, matching / minWords, openLists);
    }

    private boolean searchSumOfPaths(List<RankedText.PathSearch> searches, int first, int end, @Nullable RowFilter filter, BestRows best, TextReader reader,
                                     Map<Long, float[]> computed, SearchLimit work) throws IOException
    {
        double totalLimit = 0;
        for (RankedText.PathSearch path : searches)
            totalLimit += limitOf(path.words);
        double needed = Math.nextDown(best.needed());
        List<FoundField> fields = new ArrayList<>(searches.size());
        for (RankedText.PathSearch path : searches)
        {
            FoundField field = foundField(lookedUpTerms(path.words, path.isAll, totalLimit, needed, reader), path.isAll, path.minWords);
            if (field != null)
                fields.add(field);
        }
        return !fields.isEmpty() && searchFields(fields, first, end, filter, best, reader, computed, work);
    }

    /**
     * @return whether the segment has a word that can make a row good enough
     */
    private boolean searchStartedWords(int first, int end, @Nullable RowFilter filter, BestRows best, TextReader reader, Map<Long, float[]> computed, SearchLimit work) throws IOException
    {
        // Most of the best rows have one of the shortest words, and then few of the longer ones can still be good enough. After other segments that is known before.
        boolean isInParts = best.needed() == 0;
        // the shortest words often fill the page, so that a filter that collects its rows again does that once at most for the others
        boolean isCheapToStartAgain = filter == null || filter.isCheapToStartAgain();
        boolean isSearched = false;
        StartedTerms started = new StartedTerms(reader, first, end, filter, work);
        for (int longer : LETTERS_AFTER_START)
        {
            if (longer < MAX_LETTERS && (!isInParts || longer > LETTERS_AFTER_START[0] && !isCheapToStartAgain))
                continue;
            for (List<FoundTerm> found = started.next(longer, best); !found.isEmpty(); found = started.next(longer, best))
            {
                if (isSearched)
                {
                    best.startAgain();
                    if (filter != null)
                        filter.startAgain();
                }
                isSearched = true;
                // what is read of these lists isn't needed for the next words
                TextInput.ListChunks chunks = new TextInput.ListChunks();
                chunks.startRead();
                try
                {
                    long[] hits = filter != null && isCheapToStartAgain && first == 0 && end == segment.rows() && best.after == null && best.limit > 0
                                  ? started.hits(found) : null;
                    if (hits == null)
                        search(List.of(found), ranked.isAll(), ranked.minWords(), first, end, filter, best, reader, computed, work);
                    else
                        intersect(found, filter, best, reader, hits);
                }
                finally
                {
                    chunks.endRead();
                    chunks.close();
                }
            }
            if (!started.hasLonger())
                break;
        }
        return isSearched;
    }

    /**
     * The words are of one path.
     */
    private void intersect(List<FoundTerm> terms, RowFilter filter, BestRows best, TextReader reader, long[] hits) throws IOException
    {
        if (!segment.ahead().isCached())
            askFor(List.of(terms), 0, segment.rows(), filter.costOfRows());
        int size = 0;
        TextLengths.Reader lengths = reader.lengths(terms.get(0).path);
        try
        {
            for (FoundTerm term : terms)
            {
                if (term.weight + ROUNDING < best.needed())
                    break;
                V10PostingList entries = reader.entries(term.entry);
                try
                {
                    for (int row = entries.nextPosting(); row < candidates.length(); row = entries.nextPosting())
                    {
                        if (!candidates.get(row))
                        {
                            reader.step(SearchSteps.ENTRY);
                            continue;
                        }
                        reader.step(SearchSteps.RANKED_ENTRY);
                        float part = ranked.part(term.path, term.weight, entries.frequencyChecked(), lengths.length(row));
                        if (part < best.needed())
                            continue;
                        if (size == hits.length)
                            size = addHits(hits, size, filter, best, true);
                        hits[size++] = (long) row << Integer.SIZE | Float.floatToIntBits(part);
                    }
                }
                finally
                {
                    entries.release();
                }
            }
        }
        finally
        {
            lengths.release();
        }
        reader.spend();
        addHits(hits, size, filter, best, false);
    }

    /**
     * The largest part of each row comes last, as the scores are positive.
     */
    private static int addHits(long[] hits, int size, RowFilter filter, BestRows best, boolean more) throws IOException
    {
        Arrays.sort(hits, 0, size);
        int kept = 0;
        for (int i = 0; i < size; i++)
        {
            if (i + 1 == size || hits[i] >>> Integer.SIZE != hits[i + 1] >>> Integer.SIZE)
                hits[kept++] = hits[i];
        }
        if (more && kept <= size / 2)
            return kept;
        for (int i = 0; i < kept; i++)
        {
            int row = (int) (hits[i] >>> Integer.SIZE);
            float score = Float.intBitsToFloat((int) hits[i]);
            if (best.canHave(row, score) && filter.matches(row))
                best.add(row, score);
        }
        if (more)
        {
            filter.startAgain();
            best.startAgain();
        }
        return 0;
    }

    /**
     * @return whether the segment has the words
     */
    private boolean search(List<List<FoundTerm>> all, boolean isAll, int minWords, int first, int end, @Nullable RowFilter filter, BestRows best, TextReader reader, Map<Long, float[]> computed, SearchLimit work)
    throws IOException
    {
        FoundField field = foundField(all, isAll, minWords);
        return field != null && searchFields(List.of(field), first, end, filter, best, reader, computed, work);
    }

    private boolean searchFields(List<FoundField> fields, int first, int end, @Nullable RowFilter filter, BestRows best, TextReader reader, Map<Long, float[]> computed, SearchLimit work)
    throws IOException
    {
        int terms = 0;
        long entries = 0;
        long matching = 0;
        int openLists = 0;
        List<List<FoundTerm>> allWords = fields.size() == 1 ? fields.get(0).words : new ArrayList<>();
        for (FoundField field : fields)
        {
            terms += field.terms;
            entries += field.entries;
            matching = Math.min(segment.rows(), matching + field.matching);
            openLists += field.openLists;
            if (fields.size() > 1)
                allWords.addAll(field.words);
        }
        // the terms after one that isn't good enough aren't either
        if (fields.size() == 1 && fields.get(0).words.size() == 1)
            fields.get(0).words.get(0).sort((left, right) -> Float.compare(right.weight, left.weight));

        long matchingInRange = matching * (end - first) / segment.rows();
        long cost = filter == null ? Long.MAX_VALUE : filter.costOfRows();
        // through the chunk cache the caller asks, in all segments at once
        if (!segment.ahead().isCached())
            askFor(allWords, first, end, Math.min(cost, matchingInRange));
        // each row of the list is looked up in all terms
        boolean isListCheap = cost <= Math.min((end - first) / ROWS_FOR_ONE_OF_LIST, (end - first) / terms);
        // or else all entries of the terms of a word cost less
        if (fields.size() == 1 && fields.get(0).words.size() == 1 && terms > 1)
            isListCheap &= cost * terms <= entries;
        boolean areTooMany = openLists > work.maxOpenLists();
        arrays.start();
        if (isListCheap || areTooMany)
        {
            RowIterator candidates = cost <= end - first ? filter.rows() : allRows(first, end);
            searchRows(candidates, end, filter, fields, new OpenLists(reader, terms <= work.maxOpenLists()), reader, best);
        }
        else
            searchWindows(first, end, filter, cost <= Math.min(matchingInRange, (end - first) * PART_FOR_FILTER), fields, reader, computed, best);
        arrays.finish();
        reader.spend();
        return true;
    }

    /**
     * @return how many lists of a word stay open. The short ones of many are read at once
     */
    private static int openLists(List<FoundTerm> word)
    {
        int open = 0;
        int entries = 0;
        for (FoundTerm found : word)
        {
            boolean isRead = word.size() > MAX_SHORT_LISTS_OF_FILTER && found.entry.docFreq <= ENTRIES_OF_SHORT_LIST && entries <= MAX_ENTRIES_OF_SHORT_LISTS - ENTRIES_OF_SHORT_LIST;
            entries += isRead ? found.entry.docFreq : 0;
            open += isRead ? 0 : 1;
        }
        return open;
    }

    private double limitOf(List<List<RankedText.Term>> all)
    {
        double limit = 0;
        for (List<RankedText.Term> word : all)
            limit += ranked.limit(ranked.largestWeights(word), null);
        return limit;
    }

    /**
     * @return by word of the query, the terms that the segment has and that can make a row good enough
     */
    private List<List<FoundTerm>> lookedUpTerms(List<List<RankedText.Term>> all, boolean isAll, double limit, double needed, TextReader reader) throws IOException
    {
        List<List<FoundTerm>> foundOfAll = new ArrayList<>(all.size());
        for (List<RankedText.Term> word : all)
        {
            List<FoundTerm> found = new ArrayList<>();
            float[] largest = ranked.largestWeights(word);
            double ofOthers = limit - ranked.limit(largest, null);
            for (RankedText.Term term : word)
            {
                // the best rows of other segments are better than any that has this term as the best one of the word
                if (ofOthers + ranked.limit(largest, term) < needed)
                    continue;
                reader.step(word.size() == 1 ? SearchSteps.LOOKUP : SearchSteps.JUMP);
                V10SectionB.Entry entry = reader.find(term.path(), term.bytes());
                if (entry != null)
                    found.add(new FoundTerm(term.path(), term.field(), term.weight(), false, entry));
            }
            ranked.visitParts(found, term -> term.field, (terms, factor, isShare) -> foundOfAll.add(weighted(terms, factor, isShare)));
            if (found.isEmpty() && isAll)
                break;
        }
        return foundOfAll;
    }

    private static List<FoundTerm> weighted(List<FoundTerm> terms, float factor, boolean isShare)
    {
        if (factor == 1 && !isShare)
            return terms;
        List<FoundTerm> weighted = new ArrayList<>(terms.size());
        for (FoundTerm term : terms)
            weighted.add(new FoundTerm(term.path, term.field, term.weight * factor, isShare, term.entry));
        return weighted;
    }

    private static boolean isShare(List<FoundTerm> word)
    {
        return !word.isEmpty() && word.get(0).isShare;
    }

    /**
     * What somebody types, at one path.
     */
    private static final class TypedStart
    {
        private final int path;
        private final byte[] bytes;
        private final int characters;
        /** By characters of the word, 0 for the start itself. */
        private final IntToDoubleFunction weights;

        private TypedStart(int path, byte[] bytes, IntToDoubleFunction weights)
        {
            this.path = path;
            this.bytes = bytes;
            this.characters = RankedText.characters(ByteBuffer.wrap(bytes));
            this.weights = weights;
        }

        /**
         * @param longer by so many characters than the start
         */
        private float weight(int longer)
        {
            return (float) weights.applyAsDouble(longer == 0 ? 0 : characters + longer);
        }
    }

    /**
     * The same for a single word that somebody is typing. The words that begin with it lie side by side, with the places of their rows. A longer one weighs less.
     */
    private final class StartedTerms
    {
        private final TextReader reader;
        private final int end;
        @Nullable
        private final RowFilter filter;
        private final long costOfRows;
        private final SearchLimit work;
        /** After so many more words the rows of the filter are marked. */
        private int wordsBeforeMarks = Integer.MAX_VALUE;
        private final List<TypedStart> starts = new ArrayList<>();
        /** Those that were found and not given. The last one weighs the most. */
        private final List<FoundTerm> waiting = new ArrayList<>();
        /** The words with more characters after the start than the first number, and at most the second one, are looked for. */
        private int given = -1;
        private int longest = -1;
        /** The start that the walk is at, and the last word that it has found there. */
        private int current;
        @Nullable
        private ByteBuffer last;
        private boolean hasOthers = true;
        /** Whether the filter keeps so few rows that these are looked up in all lists. */
        private boolean areRowsLookedUp;
        @Nullable
        private long[] hits;

        private StartedTerms(TextReader reader, int first, int end, @Nullable RowFilter filter, SearchLimit work) throws IOException
        {
            this.work = work;
            this.end = end;
            this.filter = filter;
            this.costOfRows = filter == null ? Long.MAX_VALUE : filter.costOfRows();
            this.reader = reader;
            // a short list has less than one of these rows on average
            if (filter != null && costOfRows <= (end - first) / ENTRIES_OF_SHORT_LIST && filter.isCheapToStartAgain())
                wordsBeforeMarks = WORDS_BEFORE_MARKS;
            ranked.visitStarts((path, start, weights) -> starts.add(new TypedStart(path, start, weights)));
        }

        /**
         * A walk can cost less than moving to the rows of the filter in each list. Read at most as many entries in full as for short lists.
         */
        @Nullable
        private long[] hits(List<FoundTerm> terms) throws IOException
        {
            if (starts.size() != 1 || costOfRows > end / ROWS_FOR_ONE_OF_LIST || terms.size() > work.maxOpenLists())
                return null;
            long entries = 0;
            // the first walk also reads the rows of the filter
            long marks = candidates == null ? costOfRows + FixedBitSet.bits2words(end) : 0;
            long jumps = 0;
            for (FoundTerm term : terms)
            {
                entries += term.entry.docFreq;
                jumps += Math.min(costOfRows, term.entry.docFreq) * SearchSteps.RANKED_ENTRY;
            }
            if (entries > MAX_ENTRIES_OF_SHORT_LISTS || (entries + marks) * SearchSteps.ENTRY >= jumps)
                return null;
            if (hits == null)
            {
                int capacity = (int) Math.min(MAX_ENTRIES_OF_SHORT_LISTS, Math.max(FIRST_CHUNK, 2 * costOfRows));
                // Sorting can take a second array.
                long bytes = ((long) FixedBitSet.bits2words(end) + 2L * capacity) * Long.BYTES;
                if (!work.tryHold(TextSearch.this, TextSearch.this, bytes))
                    return null;
                if (candidates == null)
                    markRows();
                hits = new long[capacity];
            }
            return hits;
        }

        private boolean keep(@Nullable V10SectionB.Entry entry, LimitedWords.Steps steps, int cost) throws IOException
        {
            if (candidates == null && wordsBeforeMarks-- == 0)
                markCandidates();
            if (entry == null || candidates != null && !reader.mayMatch(entry, candidates))
            {
                steps.add(cost);
                return false;
            }
            steps.addMatch(cost);
            return true;
        }

        /**
         * The filter still tests the rows that can get into the page.
         */
        private void markCandidates() throws IOException
        {
            // not with what is held for the segment, which the filter releases when it starts again
            if (!work.tryHold(TextSearch.this, TextSearch.this, (long) FixedBitSet.bits2words(end) * Long.BYTES))
                return;
            filter.startAgain();
            markRows();
            filter.startAgain();
        }

        private void markRows() throws IOException
        {
            FixedBitSet marked = new FixedBitSet(end);
            RowIterator rows = filter.rows();
            for (int row = rows.next(); row < end; row = rows.next())
                marked.set(row);
            candidates = marked;
        }

        private boolean hasLonger()
        {
            return hasOthers;
        }

        /**
         * @param longer by so many characters than the start the words are at most
         * @return those that can make a row good enough and weren't given before, or none if there are no more
         */
        private List<FoundTerm> next(int longer, BestRows best) throws IOException
        {
            double needed = Math.nextDown(best.needed());
            if (longer > longest)
            {
                given = longest;
                longest = longer;
                current = 0;
                hasOthers = false;
            }
            if (waiting.isEmpty())
                walk(needed);
            // the lists of all these words together would be too many
            int maxLists = areRowsLookedUp ? Integer.MAX_VALUE : work.maxOpenLists();
            int maxEntries = areRowsLookedUp ? Integer.MAX_VALUE : MAX_ENTRIES_OF_SHORT_LISTS - ENTRIES_OF_SHORT_LIST;
            int lists = 0;
            int entriesOfShortLists = 0;
            List<FoundTerm> found = new ArrayList<>();
            while (!waiting.isEmpty() && lists < maxLists && entriesOfShortLists < maxEntries)
            {
                FoundTerm heaviest = waiting.remove(waiting.size() - 1);
                if (heaviest.weight + ROUNDING < needed)
                {
                    waiting.clear();
                    // there can be others after these
                    return found.isEmpty() && current < starts.size() ? next(longer, best) : found;
                }
                found.add(heaviest);
                if (heaviest.entry.docFreq > ENTRIES_OF_SHORT_LIST)
                    lists++;
                else
                    entriesOfShortLists += heaviest.entry.docFreq;
            }
            return found;
        }

        /**
         * Goes on until there are no more words or enough of them.
         */
        private void walk(double needed) throws IOException
        {
            LimitedWords.Steps steps = LimitedWords.Steps.ofStartedWords(work);
            long entries = 0;
            for (; current < starts.size() && waiting.size() < MAX_WAITING_WORDS; current++)
            {
                TypedStart start = starts.get(current);
                ByteBuffer after = last;
                last = null;
                int most = longest;
                while (most >= 0 && start.weight(most) + ROUNDING < needed)
                    most--;
                if (most <= given)
                    continue;
                // the word itself weighs the most, so it is often the only one after a few segments
                if (most == 0)
                {
                    // it was the first one
                    if (after != null)
                        continue;
                    V10SectionB.Entry itself = reader.find(start.path, start.bytes);
                    if (keep(itself, steps, SearchSteps.LOOKUP))
                        waiting.add(new FoundTerm(start.path, start.weight(0), itself));
                    continue;
                }
                WordsOfStart words = new WordsOfStart(segment.wordList(start.path), start.bytes, most, steps);
                for (int longer = words.next(after); longer >= 0; longer = words.next(null))
                {
                    if (longer <= given)
                        continue;
                    V10SectionB.Entry entry = words.entry();
                    if (!keep(entry, steps, SearchSteps.MATCH))
                        continue;
                    waiting.add(new FoundTerm(start.path, start.weight(longer), entry));
                    entries += entry.docFreq;
                    if (waiting.size() < MAX_WAITING_WORDS)
                        continue;
                    last = words.word();
                    break;
                }
                // those that are too long now are so later as well
                hasOthers |= most == longest && words.hasLonger();
                if (last != null)
                    break;
            }
            steps.spend();
            steps.checkIsNotStopped();
            waiting.sort((left, right) -> Float.compare(left.weight, right.weight));
            areRowsLookedUp = costOfRows <= entries / Math.max(1, waiting.size());
        }
    }

    private void askFor(List<List<FoundTerm>> words, int first, int end, long matching) throws IOException
    {
        TextAhead.Search ahead = segment.ahead().new Search();
        long[] entries = new long[segment.pathCount()];
        for (List<FoundTerm> word : words)
        {
            // the lists of the word were asked for before
            if (isShare(word))
                continue;
            for (FoundTerm found : word)
            {
                ahead.addList(found.entry);
                entries[found.path] += found.entry.docFreq;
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
     * What a search by rows goes through for one group of rows after the other. With too many terms it is opened again for each group, and else the end of the search
     * gives it back.
     */
    private final class OpenLists
    {
        private final TextReader reader;
        private final boolean staysOpen;
        private final Map<FoundTerm, TextReader.Rows> entries = new IdentityHashMap<>();
        private final TextLengths.Reader[] lengths = new TextLengths.Reader[segment.pathCount()];

        private OpenLists(TextReader reader, boolean staysOpen)
        {
            this.reader = reader;
            this.staysOpen = staysOpen;
        }

        private TextReader.Rows entries(FoundTerm term) throws IOException
        {
            TextReader.Rows open = entries.get(term);
            if (open == null)
            {
                open = reader.countedRows(term.entry, true);
                if (staysOpen)
                    entries.put(term, open);
            }
            return open;
        }

        private TextLengths.Reader lengths(int path)
        {
            if (!staysOpen)
                return reader.lengths(path);
            if (lengths[path] == null)
                lengths[path] = reader.lengths(path);
            return lengths[path];
        }

        private void release(TextReader.Rows ofTerm, TextLengths.Reader ofPath)
        {
            if (staysOpen)
                return;
            ofTerm.release();
            ofPath.release();
        }
    }

    private void searchWindows(int first, int end, @Nullable RowFilter filter, boolean asksFirst, List<FoundField> fields,
                               TextReader reader, Map<Long, float[]> computed, BestRows best) throws IOException
    {
        TextLengths.PathLengths[] lengths = new TextLengths.PathLengths[segment.pathCount()];
        List<WindowScorer.Field> open = new ArrayList<>(fields.size());
        for (FoundField field : fields)
            open.add(new WindowScorer.Field(openWords(first, end, asksFirst, field.words, lengths, reader, computed), field.isAll, field.minWords));
        new WindowScorer(open, ranked.shareOfOtherPaths(), filter, asksFirst, best, reader, arrays, end - first).search(first, end);
    }

    private List<WindowScorer.OpenWord> openWords(int first, int end, boolean asksFirst, List<List<FoundTerm>> words,
                                                  TextLengths.PathLengths[] lengths, TextReader reader, Map<Long, float[]> computed) throws IOException
    {
        List<WindowScorer.OpenWord> open = new ArrayList<>(words.size());
        for (List<FoundTerm> word : words)
        {
            List<WindowScorer.OpenTerm> terms = new ArrayList<>(word.size());
            // a row of the filter has to be found in all lists, whatever they add, but not in one after the other if there are many
            WindowScorer.ShortLists shortLists = word.size() > (asksFirst ? MAX_SHORT_LISTS_OF_FILTER : 1) ? new WindowScorer.ShortLists() : null;
            TextLengths.Reader[] lengthsOfShort = new TextLengths.Reader[shortLists == null ? 0 : segment.pathCount()];
            for (FoundTerm found : word)
            {
                int path = found.path;
                if (shortLists != null && found.entry.docFreq <= ENTRIES_OF_SHORT_LIST && shortLists.size() <= MAX_ENTRIES_OF_SHORT_LISTS - ENTRIES_OF_SHORT_LIST)
                {
                    if (lengthsOfShort[path] == null)
                        lengthsOfShort[path] = reader.lengths(path);
                    addEntries(found, first, end, shortLists, lengthsOfShort[path], reader);
                    continue;
                }
                boolean isFrequent = found.entry.docFreq >= segment.rows() / ROWS_FOR_ONE_OF_FREQUENT_TERM;
                if (isFrequent && lengths[path] == null)
                    lengths[path] = reader.pathLengths(path);
                TextLengths.PathLengths ofPath = isFrequent ? lengths[path] : null;
                terms.add(new WindowScorer.OpenTerm(ranked, path, found.weight,
                                                    reader.entries(found.entry),
                                                    ofPath != null ? null : reader.lengths(path),
                                                    ofPath, found.entry.docFreq,
                                                    computed, reader));
            }
            for (TextLengths.Reader ofPath : lengthsOfShort)
                release(ofPath);
            if (shortLists != null && shortLists.size() > 0)
                shortLists.order(segment.rows());
            else
                shortLists = null;
            open.add(new WindowScorer.OpenWord(terms, shortLists, isShare(word)));
        }
        return open;
    }

    private static void release(@Nullable TextLengths.Reader lengths)
    {
        if (lengths != null)
            lengths.release();
    }

    private void addEntries(FoundTerm found, int first, int end, WindowScorer.ShortLists lists, TextLengths.Reader lengths, TextReader reader) throws IOException
    {
        // most words of a long list of words are in one row
        if (found.entry.kind == V10SectionB.Entry.KIND_SINGLETON)
        {
            int row = found.entry.singletonRow;
            reader.step(SearchSteps.RANKED_ENTRY);
            if (row >= first && row < end)
                lists.add(row, ranked.part(found.path, found.weight, 1, lengths.length(row)));
            return;
        }
        TextReader.Rows entries = reader.countedRows(found.entry, true);
        try
        {
            for (int row = first == 0 ? entries.next() : entries.advance(first); row < end; row = entries.next())
                lists.add(row, ranked.part(found.path, found.weight, entries.frequency(), lengths.length(row)));
        }
        finally
        {
            entries.release();
        }
    }

    /**
     * Computes the scores of some rows, for one term after the other. The words that can add the most come first, and a row
     * is dropped when all others can't make its score good enough. So most rows need no look at the frequent words.
     */
    private void searchRows(RowIterator all, int end, @Nullable RowFilter filter, List<FoundField> fields, OpenLists lists,
                            TextReader reader, BestRows best) throws IOException
    {
        double[][] wordLimits = new double[fields.size()][];
        double[] fieldLimits = new double[fields.size() + 1];
        int[] wordCounts = new int[fields.size()];
        for (int f = fields.size() - 1; f >= 0; f--)
        {
            List<List<FoundTerm>> words = fields.get(f).words;
            words.sort((left, right) -> Float.compare(largestWeight(right), largestWeight(left)));
            wordLimits[f] = new double[words.size() + 1];
            wordLimits[f][words.size()] = fieldLimits[f + 1];
            for (int i = words.size() - 1; i >= 0; i--)
            {
                wordLimits[f][i] = wordLimits[f][i + 1] + largestWeight(words.get(i)) + ROUNDING;
                wordCounts[f] += isShare(words.get(i)) ? 0 : 1;
            }
            fieldLimits[f] = wordLimits[f][0];
        }

        boolean isMulti = fields.size() > 1;
        int chunk = FIRST_CHUNK;
        int next = all.next();
        while (next < end)
        {
            if (isMulti)
                arrays.makeRoomForMultiFieldRows(chunk);
            else
                arrays.makeRoomForRows(chunk);
            int[] chunkRows = isMulti ? arrays.totalRows : arrays.rows;
            double[] totals = isMulti ? arrays.totalSums : arrays.sums;
            double[] bests = isMulti ? arrays.bestSums : null;
            int chunkSize = 0;
            for (; next < end && chunkSize < chunk; next = all.next())
            {
                chunkRows[chunkSize++] = next;
                reader.step(SearchSteps.ENTRY);
            }
            boolean isFull = chunkSize == chunk;
            Arrays.fill(totals, 0, chunkSize, 0);
            if (isMulti)
                Arrays.fill(bests, 0, chunkSize, 0);
            double needed = Math.nextDown(best.needed());
            for (int f = 0; f < fields.size() && chunkSize > 0; f++)
            {
                FoundField field = fields.get(f);
                int[] rows = arrays.rows;
                double[] scores = arrays.sums;
                int[] indices = isMulti ? arrays.rowIndices : null;
                int size = chunkSize;
                if (isMulti)
                {
                    for (int i = 0; i < size; i++)
                    {
                        rows[i] = chunkRows[i];
                        indices[i] = i;
                        scores[i] = 0;
                    }
                }
                size = scoreField(field, wordLimits[f], wordCounts[f], needed, rows, scores, indices, totals, size, lists);
                if (!isMulti)
                {
                    chunkSize = size;
                    continue;
                }
                for (int i = 0; i < size; i++)
                {
                    if (scores[i] > 0)
                    {
                        int place = indices[i];
                        totals[place] += scores[i];
                        bests[place] = Math.max(bests[place], scores[i]);
                    }
                }
                int keptChunk = 0;
                for (int i = 0; i < chunkSize; i++)
                {
                    if (totals[i] + fieldLimits[f + 1] > needed)
                    {
                        chunkRows[keptChunk] = chunkRows[i];
                        bests[keptChunk] = bests[i];
                        totals[keptChunk++] = totals[i];
                    }
                }
                chunkSize = keptChunk;
            }
            for (int i = 0; i < chunkSize; i++)
            {
                float score = (float) (isMulti ? ranked.scoreOfPaths(bests[i], totals[i]) : totals[i]);
                if (totals[i] > 0 && best.canHave(chunkRows[i], score) && (filter == null || filter.matches(chunkRows[i])))
                    best.add(chunkRows[i], score);
            }
            if (isFull && chunk < CHUNK)
                chunk *= 2;
        }
    }

    private int scoreField(FoundField field, double[] limits, int wordCount, double needed, int[] rows, double[] scores,
                           @Nullable int[] indices, double[] totals, int size, OpenLists lists) throws IOException
    {
        float[] parts = arrays.parts;
        int[] counts = arrays.countsOfRows;
        if (field.minWords > 1)
            Arrays.fill(counts, 0, size, 0);
        int left = wordCount;
        List<List<FoundTerm>> words = field.words;
        for (int word = 0; word < words.size() && size > 0; word++)
        {
            boolean isShare = isShare(words.get(word));
            boolean isNeeded = field.isAll && !isShare;
            left -= isShare ? 0 : 1;
            for (FoundTerm term : words.get(word))
            {
                // the terms of a word that is alone are in the order of their weights
                if (indices == null && words.size() == 1 && term.weight + ROUNDING <= needed)
                    break;
                addParts(term, rows, size, parts, lists);
            }
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                double score = scores[i] + parts[i];
                boolean hasWord = parts[i] != 0;
                parts[i] = 0;
                double total = indices == null ? score : totals[indices[i]] + score;
                if (!hasWord && isNeeded || total + limits[word + 1] <= needed)
                    continue;
                if (field.minWords > 1)
                {
                    int count = counts[i] + (hasWord && !isShare ? 1 : 0);
                    if (count + left < field.minWords)
                        continue;
                    counts[kept] = count;
                }
                rows[kept] = rows[i];
                if (indices != null)
                    indices[kept] = indices[i];
                scores[kept++] = score;
            }
            size = kept;
        }
        return size;
    }

    private static float largestWeight(List<FoundTerm> word)
    {
        float largest = 0;
        for (FoundTerm found : word)
            largest = Math.max(largest, found.weight);
        return largest;
    }

    /**
     * @param parts of the rows, 0 for one that has no term of the word so far
     */
    private void addParts(FoundTerm found, int[] rows, int size, float[] parts, OpenLists lists) throws IOException
    {
        int path = found.path;
        TextReader.Rows matches = lists.entries(found);
        TextLengths.Reader lengths = lists.lengths(path);
        try
        {
            for (int i = 0; i < size; )
            {
                int match = matches.row() < rows[i] ? matches.advance(rows[i]) : matches.row();
                if (match == rows[i])
                {
                    parts[i] = Math.max(parts[i], ranked.part(path, found.weight, matches.frequency(), lengths.length(match)));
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
            lists.release(matches, lengths);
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
    static RowIterator rows(TextSegment segment, TextQuery query, TextMatches found, SearchLimit work) throws IOException
    {
        // of a mapped file it has only a place
        if (segment.bytesOfReader() == 0)
            return segment.checked(openRows(segment, query, found, work));
        TextInput.ListChunks chunks = new TextInput.ListChunks();
        RowIterator rows;
        chunks.startRead();
        try
        {
            rows = segment.checked(openRows(segment, query, found, work));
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
            public int mark(long[] marks, int first, int end, int row) throws IOException
            {
                chunks.startRead();
                try
                {
                    return rows.mark(marks, first, end, row);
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

    private static RowIterator openRows(TextSegment segment, TextQuery query, TextMatches found, SearchLimit work) throws IOException
    {
        if (query.isAnyWord())
        {
            // one reader for the rows and one for the lengths, or two for the word and two for its list
            new HeldTerms(segment, query, work).add(4L * segment.bytesOfReader() * query.pathCount());
            return new RowsWithText(query, segment, segment.rows(), work);
        }
        boolean isOneList = query.words().size() == 1 && query.words().get(0).pattern() == null && query.words().get(0).terms().size() == 1
                            && query.pathCount() == 1;
        TextPhrase phrase = query.phrase();
        if (phrase == null)
            found.findPatterns();
        HeldTerms held = found.held().onTop();
        TextReader reader = segment.reader(held, isOneList ? SearchSteps.ENTRY : SearchSteps.ENTRY_OF_SEVERAL);
        TextAhead.Search ahead = segment.ahead().new Search();
        List<CostedRows> words = new ArrayList<>();
        for (int next = 0; next < query.words().size(); )
        {
            int first = next;
            next = query.afterAlternatives(first);
            if (phrase == null && found.hasPattern(first, next))
            {
                RowsOfWords ofPatterns = found.rowsOfWords(first, next, Long.MAX_VALUE);
                RowIterator rows = ofPatterns.open(reader, held);
                if (rows != null)
                    words.add(new CostedRows(rows, Math.min(ofPatterns.rows(), reader.maxDoc())));
                else if (query.minWords() == 1)
                    return NO_ROWS;
                continue;
            }
            List<V10SectionB.Entry> terms = new ArrayList<>();
            for (int i = first; i < next; i++)
                addTerms(segment, query, query.words().get(i), reader, held, terms, ahead);
            ahead.askForLists();
            if (terms.isEmpty() && query.minWords() > 1)
                continue;
            if (terms.isEmpty())
                return NO_ROWS;
            if (terms.size() > MAX_OPEN_TERMS_OF_WORD && phrase == null)
            {
                RowsOfWords ofTerms = new RowsOfWords(reader.maxDoc(), held);
                for (V10SectionB.Entry term : terms)
                    ofTerms.add(reader, term);
                ofTerms.finish();
                words.add(new CostedRows(ofTerms.open(reader, held), Math.min(ofTerms.rows(), reader.maxDoc())));
            }
            else
            {
                words.add(openLists(reader, terms, held, phrase));
            }
        }
        if (words.isEmpty() || words.size() < query.minWords())
            return NO_ROWS;

        List<CostedRows> places = phrase == null ? null : new ArrayList<>(words);
        RowIterator ofWords = words.size() == 1 ? words.get(0).iterator : query.isAll() || words.size() == query.minWords() ? new AllRows(words, held) : new RowsOfSeveral(words, query.minWords());
        return phrase == null ? ofWords : new RowsOfPhrase(ofWords, places, phrase, reader, held, ahead);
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
                V10SectionB.Entry entry = reader.find(query.path(i), bytes, query.phrase() != null && !query.phrase().isSingleTerm());
                if (entry == null)
                    continue;
                terms.add(entry);
                if (query.phrase() != null || !segment.hasBits(entry))
                    ahead.addList(entry);
            }
        }
    }

    private static CostedRows openLists(TextReader reader, List<V10SectionB.Entry> terms, HeldTerms held, @Nullable TextPhrase phrase) throws IOException
    {
        if (terms.size() == 1)
        {
            V10SectionB.Entry only = terms.get(0);
            TextReader.Rows list = openList(reader, only, held, phrase);
            return new CostedRows(list, list.cost(), list);
        }
        TextReader.Rows[] lists = new TextReader.Rows[terms.size()];
        long cost = 0;
        for (int i = 0; i < terms.size(); i++)
        {
            V10SectionB.Entry entry = terms.get(i);
            lists[i] = openList(reader, entry, held, phrase);
            cost += entry.docFreq;
        }
        return new CostedRows(new AnyRows(lists), Math.min(cost, reader.maxDoc()), lists);
    }

    private static TextReader.Rows openList(TextReader reader, V10SectionB.Entry entry, HeldTerms held, @Nullable TextPhrase phrase) throws IOException
    {
        if (phrase == null)
        {
            held.addRows(entry);
            return reader.countedRows(entry, false);
        }
        held.addList(entry);
        if (phrase.isSingleTerm())
            return reader.countedRows(entry, true);
        held.addPositions(entry);
        return reader.countedPositions(entry);
    }

    private static final class CostedRows
    {
        private final RowIterator iterator;
        private final long cost;
        /** That the rows are of, none for the lists of many terms. */
        private final TextReader.Rows[] lists;

        private CostedRows(RowIterator iterator, long cost, TextReader.Rows... lists)
        {
            this.iterator = iterator;
            this.cost = cost;
            this.lists = lists;
        }
    }

    /**
     * Of the rows with all words of a phrase those that have them in its order.
     */
    private static final class RowsOfPhrase implements RowIterator
    {
        private final RowIterator rows;
        private final List<CostedRows> places;
        private final TextReader reader;
        /** By place that of each of its lists. */
        private final List<TextAhead.Search.Positions[]> ahead = new ArrayList<>();
        private final TextPhrase.Positions positions;

        /**
         * @param rows with a row of each place
         */
        private RowsOfPhrase(RowIterator rows, List<CostedRows> places, TextPhrase phrase, TextReader reader, HeldTerms held, TextAhead.Search ahead)
        {
            this.reader = reader;
            this.rows = rows;
            this.places = places;
            this.positions = phrase.new Positions(held);
            if (phrase.isSingleTerm())
                return;
            for (CostedRows place : places)
            {
                TextAhead.Search.Positions[] ofLists = new TextAhead.Search.Positions[place.lists.length];
                for (int i = 0; i < ofLists.length; i++)
                    ofLists[i] = ahead.new Positions();
                this.ahead.add(ofLists);
            }
        }

        @Override
        public int next() throws IOException
        {
            return firstWithPhrase(rows.next());
        }

        @Override
        public int advance(int target) throws IOException
        {
            return firstWithPhrase(rows.advance(target));
        }

        private int firstWithPhrase(int row) throws IOException
        {
            while (row != END && !ahead.isEmpty() && frequency(row, true) == 0)
                row = rows.next();
            if (row == END)
                reader.spend();
            return row;
        }

        private float bound(int row) throws IOException
        {
            positions.startRow();
            for (int i = 0; i < places.size(); i++)
                for (TextReader.Rows list : places.get(i).lists)
                    if (list.row() == row)
                        positions.count(i, list);
            return positions.bound();
        }

        private float frequency(int row, boolean firstOnly) throws IOException
        {
            for (int i = 0; i < places.size(); i++)
            {
                TextReader.Rows[] lists = places.get(i).lists;
                for (int j = 0; j < lists.length; j++)
                {
                    if (lists[j].row() == row)
                        lists[j].askForPositions(ahead.get(i)[j]);
                }
            }
            positions.startRow();
            for (int i = 0; i < places.size(); i++)
            {
                for (TextReader.Rows list : places.get(i).lists)
                {
                    if (list.row() != row)
                        continue;
                    reader.step(positions.steps(i, list, firstOnly));
                    positions.add(i, list);
                }
            }
            return positions.frequency(firstOnly);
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

        @Override
        public int mark(long[] marks, int first, int end, int current) throws IOException
        {
            row = END;
            for (TextReader.Rows list : lists)
                row = Math.min(row, list.mark(marks, first, end, list.row()));
            return row;
        }
    }

    /**
     * Leapfrog conjunction of ascending row iterators, led by the lowest-cost child.
     */
    private static final class AllRows implements RowIterator
    {
        /** So many rows of a list are marked in the time that it takes to look for one. */
        private static final int ROWS_MARKED_FOR_ONE_FOUND = 32;

        private final RowIterator[] lists;
        private final int[] current;
        private final HeldTerms held;
        /** Whether to mark the rows of each list takes less than to look for those of the first one in the others. */
        private final boolean areMarkedFaster;
        private long[] marksOfAll = new long[0];
        private long[] marksOfOne = new long[0];
        private int row = -1;

        private AllRows(List<CostedRows> children, HeldTerms held)
        {
            children.sort(Comparator.comparingLong(c -> c.cost));
            this.held = held;
            long cost = 0;
            for (CostedRows child : children)
                cost += child.cost;
            this.areMarkedFaster = cost <= ROWS_MARKED_FOR_ONE_FOUND * children.get(0).cost;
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

        @Override
        public int mark(long[] marks, int first, int end, int currentRow) throws IOException
        {
            if (!areMarkedFaster || currentRow >= end)
                return RowIterator.super.mark(marks, first, end, currentRow);
            int words = end - currentRow + Long.SIZE - 1 >> 6;
            if (marksOfAll.length < words)
            {
                held.add(2L * Long.BYTES * (words - marksOfAll.length));
                marksOfAll = new long[words];
                marksOfOne = new long[words];
            }
            Arrays.fill(marksOfAll, 0, words, 0);
            current[0] = lists[0].mark(marksOfAll, currentRow, end, current[0]);
            for (int i = 1; i < lists.length; i++)
            {
                Arrays.fill(marksOfOne, 0, words, 0);
                current[i] = lists[i].mark(marksOfOne, currentRow, end, current[i]);
                for (int word = 0; word < words; word++)
                    marksOfAll[word] &= marksOfOne[word];
            }
            RowSet.addBits(marksOfAll, 0, marks, currentRow - first, end - currentRow);
            return advance(end);
        }
    }

    /**
     * The rows that at least so many of the lists have. Each has one of the shortest lists, those that are left without one less than so many of the others, so these lead.
     */
    private static final class RowsOfSeveral implements RowIterator
    {
        private final int minLists;
        private final int leading;
        private final RowIterator[] lists;
        private final int[] current;
        private int row = -1;

        private RowsOfSeveral(List<CostedRows> children, int minLists)
        {
            children.sort(Comparator.comparingLong(c -> c.cost));
            this.minLists = minLists;
            this.leading = children.size() - minLists + 1;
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
            for (int from = target; ; from = row + 1)
            {
                row = END;
                for (int i = 0; i < leading; i++)
                    row = Math.min(row, advance(i, from));
                if (row == END)
                    return END;
                int found = 0;
                for (int i = 0; i < lists.length && found < minLists && found + lists.length - i >= minLists; i++)
                    found += advance(i, row) == row ? 1 : 0;
                if (found == minLists)
                    return row;
            }
        }

        @Override
        public int mark(long[] marks, int first, int end, int currentRow) throws IOException
        {
            if (minLists > 1)
                return RowIterator.super.mark(marks, first, end, currentRow);
            row = END;
            for (int i = 0; i < lists.length; i++)
            {
                current[i] = lists[i].mark(marks, first, end, current[i]);
                row = Math.min(row, current[i]);
            }
            return row;
        }

        private int advance(int i, int target) throws IOException
        {
            if (current[i] < target)
                current[i] = target == current[i] + 1 ? lists[i].next() : lists[i].advance(target);
            return current[i];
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
    static class BestRows
    {
        private final int limit;
        @Nullable
        private final After after;
        private final WorstScore worst;
        /** Those that come before the page, if a row can be found again with a better score. */
        @Nullable
        private RowsBefore before;
        /** How often the rows were gone through before. A row that is there can be found again with a better score. */
        private int passes;
        /** The last row of this pass that was looked at. */
        private int passed;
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

        void startAgain()
        {
            passes++;
            passed = -1;
        }

        /**
         * @return the lowest score that a row still needs
         */
        float needed()
        {
            // of two with one score the first is the better one
            return Math.max(worst.get(), size < limit ? 0 : passes == 0 || passed > rows[0] ? Math.nextUp(scores[0]) : scores[0]);
        }

        boolean canHave(int row, float score)
        {
            passed = row;
            if (before != null)
                return score >= needed() && !before.has(row);
            return score >= needed() && (after == null || score < after.score() || score == after.score() && after.isAfter(row));
        }

        void add(int row, float score)
        {
            if (!canHave(row, score) || passes > 0 && isKnown(row, score))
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
                replace(0, row, score);
            }
            if (size == limit)
                worst.raise(scores[0]);
        }

        /**
         * @return whether the row needn't be added, as it is there, now with the better score
         */
        private boolean isKnown(int row, float score)
        {
            for (int i = 0; i < size; i++)
            {
                if (rows[i] != row)
                    continue;
                if (score > scores[i])
                    replace(i, row, score);
                if (size == limit)
                    worst.raise(scores[0]);
                return true;
            }
            return false;
        }

        /**
         * @param place of a row that is worse than this one
         */
        private void replace(int place, int row, float score)
        {
            for (int child = 2 * place + 1; child < size; child = 2 * place + 1)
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
            return isWorse(score, row, scores[place], rows[place]);
        }

        private static boolean isWorse(float score, int row, float other, int rowOfOther)
        {
            return score < other || score == other && row > rowOfOther;
        }

        private ScoredRows rows()
        {
            float lowest = worst.get();
            // the worst one goes to the end each time
            int all = size;
            while (size > 0)
            {
                float score = scores[0];
                int row = rows[0];
                size--;
                replace(0, rows[size], scores[size]);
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

    /**
     * Marks the rows that come before a page, as each of them has its best word then. Whether the filter lets them through doesn't matter.
     */
    private static final class RowsBefore extends BestRows
    {
        private final After page;
        private final int first;
        private final int size;
        /** Often a few, so not a bit for each row. */
        @Nullable
        private SparseFixedBitSet marks;
        /** Whether the rows from here on with the score of the page are on it. */
        private boolean isAtPage;

        private RowsBefore(After page, int first, int end)
        {
            super(0, null, new WorstScore());
            this.isAtPage = page.isAfter(first);
            this.page = page;
            this.first = first;
            this.size = end - first;
        }

        @Override
        void startAgain()
        {
            isAtPage = page.isAfter(first);
        }

        @Override
        float needed()
        {
            return isAtPage ? Math.nextUp(page.score()) : page.score();
        }

        @Override
        boolean canHave(int row, float score)
        {
            isAtPage = isAtPage || page.isAfter(row);
            return score > page.score() || score == page.score() && !page.isAfter(row);
        }

        @Override
        void add(int row, float score)
        {
            if (!canHave(row, score))
                return;
            if (marks == null)
                marks = new SparseFixedBitSet(size);
            marks.set(row - first);
        }

        private boolean has(int row)
        {
            return marks != null && marks.get(row - first);
        }
    }
}
