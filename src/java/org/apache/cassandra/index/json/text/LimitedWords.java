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
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.pattern.Words;

/**
 * Words that a search looks at, with their steps.
 */
final class LimitedWords implements Words
{
    /**
     * Those of several lists that are walked together.
     */
    static final class Steps
    {
        private static final int MAX_UNSPENT = 4096;

        private final SearchLimit work;
        private final boolean isRanked;
        /** Gets the words that match, or {@code null}. */
        @Nullable
        private final HeldTerms held;
        private int unspent;
        /** To count the rows of the words. */
        private int unspentOnCounts;
        private int matching;
        /** Each once for a segment that has it. */
        private long found;
        /** Of these, as far as their rows were counted, the ones with a row that counts. */
        private long counted;
        private boolean isStopped;

        /**
         * @param isRanked whether the walk ends at the limit that it has in a ranked search, and not at that of the page
         */
        Steps(SearchLimit work, boolean isRanked)
        {
            this(work, isRanked, null);
        }

        /**
         * For a filter that holds the words.
         */
        Steps(HeldTerms held)
        {
            this(held.work, false, held);
        }

        private Steps(SearchLimit work, boolean isRanked, @Nullable HeldTerms held)
        {
            this.work = work;
            this.isRanked = isRanked;
            this.held = held;
        }

        /**
         * @return whether the walk has ended before the last word
         */
        boolean isStopped()
        {
            return isStopped;
        }

        long found()
        {
            return found;
        }

        long counted()
        {
            return counted;
        }

        private void add(int steps)
        {
            unspent += steps;
            if (unspent >= MAX_UNSPENT)
                spend();
        }

        private void addCount(int steps)
        {
            unspentOnCounts += steps;
            if (unspentOnCounts >= MAX_UNSPENT)
                spend();
        }

        void spend()
        {
            int steps = unspent;
            int stepsOnCounts = unspentOnCounts;
            unspent = 0;
            unspentOnCounts = 0;
            if (isRanked)
                isStopped |= !work.spendOnWords(steps, matching) | !work.spendOnCounts(stepsOnCounts);
            else
                work.spend(steps + stepsOnCounts);
            if (held != null)
                held.addTerms(matching);
            matching = 0;
        }
    }

    private final Words words;
    private final Steps steps;

    LimitedWords(Words words, Steps steps)
    {
        this.words = words;
        this.steps = steps;
    }

    @Override
    public boolean seek(ByteBuffer from) throws IOException
    {
        steps.add(SearchSteps.JUMP);
        return !steps.isStopped && words.seek(from);
    }

    @Override
    public boolean next() throws IOException
    {
        boolean hasNext = words.next();
        steps.add(hasNext ? SearchSteps.walked(words.word().remaining()) : SearchSteps.MIN_WALKED);
        return hasNext && !steps.isStopped;
    }

    @Override
    public ByteBuffer word() throws IOException
    {
        return words.word();
    }

    @Override
    public long documents() throws IOException
    {
        steps.found++;
        steps.add(SearchSteps.MATCH);
        return words.documents();
    }

    @Override
    public void askForCount() throws IOException
    {
        words.askForCount();
    }

    @Override
    public long documentsCounted() throws IOException
    {
        long documents = words.documentsCounted();
        // the rows of one that only others have aren't looked up
        if (documents > 0)
        {
            steps.matching++;
            steps.counted++;
        }
        steps.addCount(words.stepsOfCount());
        return documents;
    }
}
