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

/**
 * The time, the work and the memory that a query may use.
 */
public interface SearchLimit
{
    /** About what an open list of rows takes, without what is read of its file. */
    int BYTES_OF_AN_OPEN_LIST = 2400;
    /** The same of the reader of the words in a segment, which all lists of a query there share. */
    int BYTES_OF_A_WORD_READER = 5200;

    /**
     * To be called at least once for every 65,536 steps, and between reads that each wait for the disk. Throws when the query has to stop.
     *
     * @param steps since the last call, see {@link SearchSteps}
     */
    void spend(int steps);

    /**
     * For a walk through the words of an index, which can have so many that the walk has a smaller limit of its own.
     *
     * @param matching the words that were found since the last call, each once for a segment that has it in a row that counts
     * @return whether the walk can go on
     */
    default boolean spendOnWords(int steps, int matching)
    {
        spend(steps);
        return true;
    }

    /**
     * For the rows of the words that such a walk finds, which are counted if only some rows of a segment are searched. They have a limit of their own, too.
     *
     * @return whether the walk can go on
     */
    default boolean spendOnCounts(int steps)
    {
        spend(steps);
        return true;
    }

    /**
     * For a read that begins again and spends the same once more.
     *
     * @param steps that it has spent, with those on words and on counts
     * @param matching the words that it has found
     */
    default void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
    {
    }

    /**
     * @return how many lists of rows a ranked search can have open in a segment. The lists of more are read one after the other
     */
    default int maxOpenLists()
    {
        return TextSearch.MAX_OPEN_TERMS;
    }

    /**
     * To be called before a part of the filter takes memory for its rows. Throws when the filter would hold more than one query may.
     * A part that is open twice in a segment counts once.
     *
     * @param segment that the rows are of
     * @param part of the filter, which counts once for a segment, with the most that it was called with since the last {@link #release}
     * @param bytes that the part holds in the segment in all
     */
    default void hold(Object segment, Object part, long bytes)
    {
    }

    /**
     * To be called after {@link #hold} for a part that can begin again. When another part of the same thread needs the memory it is closed and doesn't count any more, until
     * it is held again.
     */
    default void setClose(Object segment, Object part, Runnable close)
    {
    }

    /**
     * As {@link #hold}, for a part that can do without the memory.
     *
     * @return whether it can take the memory, else nothing is counted
     */
    default boolean tryHold(Object segment, Object part, long bytes)
    {
        return true;
    }

    /**
     * To be called when the filter reads no rows of a segment any more, or none until it begins with the segment again.
     */
    default void release(Object segment)
    {
    }

    /**
     * To be called when a part of the filter doesn't need its memory any more.
     */
    default void release(Object segment, Object part)
    {
    }

    /**
     * @param check is called before steps are spent, and throws when the query has to stop for another reason
     */
    default SearchLimit withCheck(Runnable check)
    {
        return new Forwarding(this)
        {
            @Override
            public void spend(int steps)
            {
                check.run();
                limit.spend(steps);
            }

            @Override
            public boolean spendOnWords(int steps, int matching)
            {
                check.run();
                return limit.spendOnWords(steps, matching);
            }

            @Override
            public boolean spendOnCounts(int steps)
            {
                check.run();
                return limit.spendOnCounts(steps);
            }
        };
    }

    /** Shares the limits on open lists and filter memory with the search. */
    abstract class Forwarding implements SearchLimit
    {
        protected final SearchLimit limit;

        protected Forwarding(SearchLimit limit)
        {
            this.limit = limit;
        }

        @Override
        public void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
        {
            limit.giveBack(steps, stepsOnWords, stepsOnCounts, matching);
        }
        @Override
        public int maxOpenLists()
        {
            return limit.maxOpenLists();
        }
        @Override
        public void hold(Object segment, Object part, long bytes)
        {
            limit.hold(segment, part, bytes);
        }
        @Override
        public void setClose(Object segment, Object part, Runnable close)
        {
            limit.setClose(segment, part, close);
        }
        @Override
        public boolean tryHold(Object segment, Object part, long bytes)
        {
            return limit.tryHold(segment, part, bytes);
        }
        @Override
        public void release(Object segment)
        {
            limit.release(segment);
        }
        @Override
        public void release(Object segment, Object part)
        {
            limit.release(segment, part);
        }
    }
}
