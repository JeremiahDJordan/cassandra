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

import java.util.function.BooleanSupplier;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;

/**
 * The time, the work and the memory that a query may use.
 */
public interface SearchLimit
{
    /**
     * About what an open list of rows takes, without what is read of its file. A long one of a file that is read in parts keeps up to 4,000 more of its skip directory, but
     * only few lists of a segment can be so long.
     */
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
     * To find the partitions of a query in the index and the keys of the rows that it has found. That isn't a part of the search in the words, which can have a smaller limit of
     * its own, and isn't done again when the search is.
     */
    default void spendOnKeys(int steps)
    {
        spend(steps);
    }

    /**
     * To be called for rows that were read from the table in another way than by {@link #read}.
     */
    default void countRowsRead(int rows)
    {
    }

    /**
     * Reads a row from the table, for which the caller spends the {@link SearchSteps#ROW_READ steps}. The search counts it whether or not it matches.
     */
    default ImmutableBTreePartition read(SinglePartitionReadCommand read)
    {
        try (ReadExecutionController controller = read.executionController())
        {
            return read.readMerged(Keyspace.openAndGetStore(read.metadata()), controller);
        }
    }

    /**
     * @param sstables of a view of the index that is taken for the query
     */
    default void countSSTables(int sstables)
    {
    }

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
     * For the words that begin with what somebody types. The statistics have shown that they aren't too many, so only a search that can do without them has a limit.
     *
     * @return whether the search can go on with them
     */
    default boolean spendOnStartedWords(int steps, int matching)
    {
        spendOnWords(steps, matching);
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
     * For all rows of a condition, which are kept in the {@link FilterCache} for other searches, where this one may need few of them.
     *
     * @return false if that is too much beside the rest of the search, which hasn't spent it then
     */
    default boolean spendOnKeptRows(long steps)
    {
        for (long left = steps; left > 0; left -= Integer.MAX_VALUE)
            spend((int) Math.min(Integer.MAX_VALUE, left));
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
     * A part of the work of a search, which several threads can do at the same time.
     */
    interface SharedWork
    {
        /**
         * @param isWanted whether a search waits for the thread, so that the part should be left
         * @return false if there is no other part
         */
        boolean next(BooleanSupplier isWanted);
    }

    /**
     * Lets threads that no search of the node needs take part in some work. They can begin later, or not at all.
     */
    default void shareWork(SharedWork work)
    {
    }

    /**
     * @return the same for the threads of {@link #shareWork}, which only look at what they can see
     */
    default SearchLimit ofHelpers()
    {
        return this;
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
     * @return how much a part of the filter can take in one segment for lists that it only has open to be faster
     */
    default long maxBytesOfOpenLists()
    {
        return Long.MAX_VALUE;
    }

    /**
     * To be called for a part that isn't closed for others any more, after {@link #setClose}.
     */
    default void keep(Object segment, Object part)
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
        releaseTo(segment, part, 0);
    }

    /**
     * To be called when a part of the filter needs less than it holds. It can still be closed for others if anything is left.
     *
     * @param bytes that the part goes on to hold in the segment in all
     */
    default void releaseTo(Object segment, Object part, long bytes)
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
            public void spendOnKeys(int steps)
            {
                check.run();
                limit.spendOnKeys(steps);
            }

            @Override
            public boolean spendOnWords(int steps, int matching)
            {
                check.run();
                return limit.spendOnWords(steps, matching);
            }

            @Override
            public boolean spendOnStartedWords(int steps, int matching)
            {
                check.run();
                return limit.spendOnStartedWords(steps, matching);
            }

            @Override
            public boolean spendOnCounts(int steps)
            {
                check.run();
                return limit.spendOnCounts(steps);
            }

            @Override
            public void shareWork(SharedWork work)
            {
                limit.shareWork(work);
            }

            /** The check is made by the thread of the search, which tells the others. */
            @Override
            public SearchLimit ofHelpers()
            {
                return limit.ofHelpers();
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
        public abstract boolean spendOnStartedWords(int steps, int matching);

        @Override
        public boolean spendOnKeptRows(long steps)
        {
            return limit.spendOnKeptRows(steps);
        }

        @Override
        public void spendOnKeys(int steps)
        {
            limit.spendOnKeys(steps);
        }

        @Override
        public void countRowsRead(int rows)
        {
            limit.countRowsRead(rows);
        }

        @Override
        public ImmutableBTreePartition read(SinglePartitionReadCommand read)
        {
            return limit.read(read);
        }

        @Override
        public void countSSTables(int sstables)
        {
            limit.countSSTables(sstables);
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
        public long maxBytesOfOpenLists()
        {
            return limit.maxBytesOfOpenLists();
        }
        @Override
        public void keep(Object segment, Object part)
        {
            limit.keep(segment, part);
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
        public void releaseTo(Object segment, Object part, long bytes)
        {
            limit.releaseTo(segment, part, bytes);
        }
    }
}
