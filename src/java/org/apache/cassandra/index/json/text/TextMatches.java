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
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * What a search of a filter for words finds in one segment. The words that match a pattern are gone through once, for the estimate and for the rows. Not thread-safe.
 */
public final class TextMatches
{
    /** A walk through words doesn't end early for an estimate if other conditions leave more than one of so many rows, as the rows are then likely to need it. */
    private static final int ROWS_FOR_ONE_LEFT = 16;

    /** Of a pattern in a segment, for the other parts of the same search. Their memory isn't counted. */
    private static final int MAX_KEPT_WORDS = 10_000;

    private final TextSegment segment;
    private final TextQuery query;
    private final SearchLimit work;
    /** By the first of the words that stand for each other, the rows of those with a pattern as far as they are known. */
    private final RowsOfWords[] rowsOfPatterns;
    private final HeldTerms held;
    /** Whether the number of rows that match was found beside their words. */
    private boolean isCountStored;
    /** Of the words in the estimate, if it is known for all of them. */
    private long costOfMarks = Long.MAX_VALUE;
    /** From {@link #expectedRows}. */
    private long rowsExpected;

    TextMatches(TextSegment segment, TextQuery query, SearchLimit work)
    {
        this.segment = segment;
        this.query = query;
        this.work = work;
        this.rowsOfPatterns = new RowsOfWords[query.words().size()];
        this.held = new HeldTerms(segment, query, work);
    }

    /**
     * @param rowsLeft by the other conditions, at most. If these are few it isn't found out how many more there are here
     * @return at least the number of rows that match, from the counts of the words
     */
    public long expectedRows(long rowsLeft) throws IOException
    {
        long[] expected = new long[1];
        try
        {
            segment.checked(() -> {
                expected[0] = expected(rowsLeft);
                return 0;
            });
        }
        catch (Throwable t)
        {
            // the rows of the words before the one that didn't fit
            forget();
            throw t;
        }
        rowsExpected = expected[0];
        return rowsExpected;
    }

    private long expected(long rowsLeft) throws IOException
    {
        byte[] start = query.onlyStart();
        if (start != null)
        {
            work.spend(SearchSteps.LOOKUP);
            int rowsOfStart = segment.rowsOfStart(query.path(0), start);
            isCountStored = rowsOfStart >= 0;
            if (isCountStored)
                return rowsOfStart;
        }
        // the rows with several of the words are looked for one after the other
        if (query.isAnyWord() || query.phrase() != null || !query.hasPatterns() && query.minWords() > 1)
            return segment.expectedRows(query, work);
        if (!query.hasPatterns())
        {
            costOfMarks = 0;
            TextIndex.WordCounts counts = segment.wordCounts();
            return segment.expectedRows(query, (path, word) -> {
                long documents = counts.documents(path, word);
                costOfMarks += segment.costOfMarks(documents);
                return documents;
            }, work);
        }
        long all = segment.rows();
        long most = rowsLeft < all / ROWS_FOR_ONE_LEFT ? rowsLeft : Long.MAX_VALUE;
        long expected = query.isAll() ? all : 0;
        // the walks come last, as other words can tell that they needn't go on
        for (boolean ofPatterns : new boolean[]{ false, true })
        {
            for (int first = 0, next; first < query.words().size(); first = next)
            {
                next = query.afterAlternatives(first);
                if (hasPattern(first, next) != ofPatterns)
                    continue;
                long rows = ofPatterns ? rowsOfPatterns(first, next, query.isAll() && expected < all / ROWS_FOR_ONE_LEFT ? Math.min(most, expected) : most)
                                       : rowsOfTerms(first, next);
                expected = query.isAll() ? Math.min(expected, rows) : Math.min(all * query.words().size(), expected + rows);
            }
        }
        return Math.min(all, expected / query.minWords());
    }

    /**
     * @param expected from {@link #expectedRows}
     * @return how many entries of a list take the same time to mark as the rows that match, about
     */
    public long costOfMarks(long expected)
    {
        return Math.min(expected, costOfMarks);
    }

    /**
     * To be called after {@link #expectedRows}.
     *
     * @return how many entries the lists of the words have at most in the rows that match, as each row can have all of them
     */
    public long mostEntries()
    {
        // if one of the words is enough the expected rows are the sum of theirs, unless there are fewer rows than that
        if (!query.isAll() && query.minWords() == 1 && rowsExpected < segment.rows())
            return rowsExpected;
        long lists = 0;
        for (TextQuery.Word word : query.words())
            lists += (long) word.terms().size() * Long.bitCount(word.places());
        return rowsExpected * Math.max(1, lists);
    }

    /**
     * @return whether {@link #expectedRows} is the number of rows that match, as it is stored or these are in one list
     */
    public boolean isCountExact()
    {
        if (isCountStored)
            return true;
        if (query.isAnyWord() || query.phrase() != null || query.pathCount() != 1 || query.words().size() != 1)
            return false;
        TextQuery.Word word = query.words().get(0);
        return word.pattern() == null && word.terms().size() == 1;
    }

    /**
     * @return all rows that match. Closing them leaves what is known of the patterns
     */
    public RowIterator rows() throws IOException
    {
        try
        {
            return segment.rows(query, this, work);
        }
        catch (Throwable t)
        {
            // what some lists have taken before the others didn't fit
            held.giveBackTo(held.bytes());
            throw t;
        }
    }

    /**
     * The rows aren't given up any more when another part of the filter needs the memory, see {@link SearchLimit#setClose}.
     */
    public void keep()
    {
        held.keep();
    }

    /**
     * Forgets what is known of the patterns, which is found again when it is needed.
     */
    public void forget()
    {
        for (int i = 0; i < rowsOfPatterns.length; i++)
            rowsOfPatterns[i] = null;
        held.giveBackTo(0);
    }

    /**
     * Finds the rows of all patterns, unless they are known.
     */
    void findPatterns() throws IOException
    {
        for (int first = 0, next; first < query.words().size(); first = next)
        {
            next = query.afterAlternatives(first);
            if (hasPattern(first, next))
                rowsOfWords(first, next, Long.MAX_VALUE);
        }
    }

    HeldTerms held()
    {
        return held;
    }

    private long rowsOfTerms(int first, int next) throws IOException
    {
        long rows = 0;
        TextIndex.WordCounts counts = segment.wordCounts();
        for (int i = first; i < next; i++)
            rows += query.documentsIn(segment, counts, query.words().get(i), work);
        return rows;
    }

    private long rowsOfPatterns(int first, int next, long most) throws IOException
    {
        RowsOfWords rows = rowsOfWords(first, next, most);
        return rows == null ? segment.rows() : rows.rows();
    }

    boolean hasPattern(int first, int next)
    {
        for (int i = first; i < next; i++)
        {
            if (query.words().get(i).pattern() != null)
                return true;
        }
        return false;
    }

    /**
     * @param first of the words of the query that stand for each other, of which one has a pattern
     * @param next the one after them
     * @param most the search for them ends as soon as they have so many rows
     * @return {@code null} if it ended before the last word
     */
    @Nullable
    RowsOfWords rowsOfWords(int first, int next, long most) throws IOException
    {
        if (rowsOfPatterns[first] != null)
            return rowsOfPatterns[first];
        long heldBefore = held.bytes();
        RowsOfWords rows = new RowsOfWords(segment.rows(), held);
        TextInput.ListChunks chunks = new TextInput.ListChunks();
        chunks.startRead();
        try
        {
            LimitedWords.Steps steps = new LimitedWords.Steps(work, false);
            for (int i = first; i < next; i++)
            {
                for (int path = 0; path < query.pathCount(); path++)
                {
                    if (query.words().get(i).isAt(path) && !collect(query.words().get(i), query.path(path), rows, steps, most))
                    {
                        held.giveBackTo(heldBefore);
                        return null;
                    }
                }
            }
            steps.spend();
        }
        catch (Throwable t)
        {
            held.giveBackTo(heldBefore);
            throw t;
        }
        finally
        {
            chunks.endRead();
            chunks.close();
        }
        rows.askForLists(segment);
        rows.finish();
        rowsOfPatterns[first] = rows;
        return rows;
    }

    /**
     * @return whether there can be more words
     */
    private boolean collect(TextQuery.Word word, int path, RowsOfWords rows, LimitedWords.Steps steps, long most) throws IOException
    {
        RowText.RowWords words = segment.wordList(path);
        List<byte[]> terms = word.pattern() == null ? word.terms() : query.knownTerms(segment, path, word);
        if (terms != null)
        {
            for (byte[] term : terms)
            {
                ByteBuffer wanted = ByteBuffer.wrap(term);
                steps.add(SearchSteps.LOOKUP);
                if (words.seek(wanted) && words.word().equals(wanted))
                    words.collectRows(rows);
            }
        }
        else if (word.pattern().isPrefix() || words.supportsPatternWalk(word.pattern()))
        {
            words.collectRows(word.pattern(), rows, more -> {
                steps.add(more);
                return rows.rows() < most;
            });
        }
        else
        {
            List<byte[]> found = new ArrayList<>();
            Expansions.forEach(word.pattern(), new LimitedWords(words, steps), () -> {
                steps.add(SearchSteps.MATCH);
                words.collectRows(rows);
                if (found.size() <= MAX_KEPT_WORDS)
                    found.add(ByteBufferUtil.getArray(words.word()));
                return rows.rows() < most;
            });
            if (rows.rows() < most && found.size() <= MAX_KEPT_WORDS)
                query.keepTerms(segment, path, word, found);
        }
        return rows.rows() < most;
    }
}
