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

package org.apache.cassandra.index.json.search;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.service.reads.CountedRows;
import org.apache.cassandra.service.reads.sorted.RankedReads;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The time, the steps and the memory that one page of a query can use on this node. Safe to share between the threads of a search.
 */
public final class PageLimit implements SearchLimit, RankedReads.Work
{
    /** See {@link SearchSteps}. */
    private static final int NANOS_OF_A_STEP = 3;
    /**
     * A search that has used one of so many of its steps when 80% of its time are over is too expensive. One that has used
     * less is late because of the node, and so is one that has waited so long that it hasn't run for half of the timeout itself.
     */
    private static final int PART_OF_A_LATE_SEARCH = 50;
    /** What a search can spend on rows that are kept for others, so that it doesn't fail by that. */
    private static final int PART_OF_KEPT_ROWS = 16;

    /**
     * A question for the statistics ends its counts after one of so many of the steps, as few rows of a filter can be read without them. A node can have two of these
     * questions at once for a page, one for the partitions that it counts and one for those of which it only gives the words, and both leave steps for the rows.
     */
    private static final int PART_OF_COUNTS = 3;
    /**
     * One of so many of the steps in the index are for a search for the words that aren't among the best ones, which can come with each letter that somebody types.
     */
    private static final int PART_OF_OTHER_WORDS = 100;
    /** One of so many of the steps are for all words that begin with what somebody types. */
    private static final int PART_OF_STARTED_WORDS = 2;

    /** So many can have more than one list open for a part of a filter. */
    private static final int SEGMENTS_WITH_OPEN_LISTS = 128;

    /** For the filters of all queries together. */
    private static final int PART_OF_THE_HEAP = 8;

    final long expiresAtNanos;
    /** When the search is late, or {@link Long#MAX_VALUE} if it has no deadline. */
    private long lateAtNanos;
    private boolean isCount;
    private final long maxSteps;
    private final long maxStepsOnCounts;
    /** Without those to read and judge the rows, which are of all words together. */
    private final long maxStepsInIndex;
    private final int maxOpenLists;
    private final String advice;
    private final AtomicLong usedSteps;
    private final long stepsBefore;
    /** Of these, for walks through the words of the index. */
    private final AtomicLong stepsOnWords = new AtomicLong();
    /** To count the rows of the words that were found. */
    private final AtomicLong stepsOnCounts = new AtomicLong();
    private final AtomicLong stepsOnKeptRows = new AtomicLong();
    private final AtomicLong stepsInIndex = new AtomicLong();
    private final AtomicLong rowsRead = new AtomicLong();
    /** Set before other threads read rows for the search. */
    @Nullable
    private CountedRows countedRows;
    private volatile long rowsFound;
    /** The most that a view for the request has. */
    private final AtomicInteger sstables = new AtomicInteger();
    /** By segment and part of the filter, the bytes. */
    private final Map<Object, Map<Object, Long>> held = new IdentityHashMap<>();
    private long heldBytes;
    private final List<Closeable> closeable = new ArrayList<>();
    private volatile boolean isStopped;
    private BooleanSupplier isStoppedElsewhere = () -> false;

    /**
     * @param expiresAtNanos in the time of {@link org.apache.cassandra.utils.MonotonicClock.Global#approxTime}
     * @param usedSteps what the page has used on this node before
     */
    public PageLimit(long expiresAtNanos, long usedSteps)
    {
        this(expiresAtNanos, approxTime.now(), usedSteps);
    }

    @VisibleForTesting
    PageLimit(long expiresAtNanos, long startedAtNanos, long usedSteps)
    {
        this(expiresAtNanos, startedAtNanos, usedSteps, 1, 1, Integer.MAX_VALUE);
    }

    private PageLimit(long expiresAtNanos, long startedAtNanos, long usedSteps, int partOfCounts, int partInIndex, int maxOpenLists)
    {
        this(expiresAtNanos, expiresAtNanos == Long.MAX_VALUE ? Long.MAX_VALUE : lateAtNanos(expiresAtNanos, startedAtNanos, DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS)),
             usedSteps, maxSteps(), partOfCounts, partInIndex, maxOpenLists, "");
    }

    private PageLimit(long expiresAtNanos, long lateAtNanos, long usedSteps, long maxSteps, int partOfCounts, int partInIndex, int maxOpenLists, String advice)
    {
        this.expiresAtNanos = expiresAtNanos;
        this.lateAtNanos = lateAtNanos;
        this.usedSteps = new AtomicLong(usedSteps);
        this.stepsBefore = usedSteps;
        this.maxSteps = maxSteps;
        this.maxStepsOnCounts = maxSteps / partOfCounts;
        this.maxStepsInIndex = maxSteps / partInIndex;
        this.maxOpenLists = maxOpenLists;
        this.advice = advice;
    }

    /**
     * For a question before the page.
     */
    static PageLimit ofStatistics(long expiresAtNanos, long usedSteps)
    {
        return new PageLimit(expiresAtNanos, approxTime.now(), usedSteps, PART_OF_COUNTS, 1, Integer.MAX_VALUE);
    }

    /** Leave half the remaining time for reading rows if the replica cannot finish the count. */
    static PageLimit ofCount(long expiresAtNanos, long usedSteps)
    {
        long start = approxTime.now();
        PageLimit work = new PageLimit(expiresAtNanos, start, usedSteps);
        work.lateAtNanos = expiresAtNanos == Long.MAX_VALUE ? Long.MAX_VALUE : start + (expiresAtNanos - start) / 2;
        work.isCount = true;
        return work;
    }

    /**
     * For a search that reads all rows that match, however many they are. Only its time ends it.
     */
    static PageLimit ofAllRows(long expiresAtNanos)
    {
        return new PageLimit(expiresAtNanos, Long.MAX_VALUE, 0, Long.MAX_VALUE, 1, 1, Integer.MAX_VALUE, "");
    }

    static PageLimit ofOtherWords(long expiresAtNanos, long usedSteps, int maxOpenLists)
    {
        return new PageLimit(expiresAtNanos, approxTime.now(), usedSteps, 1, PART_OF_OTHER_WORDS, maxOpenLists);
    }

    static PageLimit ofStartedWords(long expiresAtNanos, long usedSteps, int maxOpenLists)
    {
        return new PageLimit(expiresAtNanos, approxTime.now(), usedSteps, 1, 1, maxOpenLists);
    }

    /**
     * @return the steps that a page can take to look at all words that begin with what was typed. They leave enough for all else
     */
    static long maxStepsOnStartedWords()
    {
        return maxSteps() / PART_OF_STARTED_WORDS;
    }

    /**
     * @return the words that a search for the others can look up, each once for a segment that has it
     */
    static long maxOtherWords()
    {
        return maxSteps() / PART_OF_OTHER_WORDS / SearchSteps.WORD_SEARCHED;
    }

    /**
     * For a filter of a search that also does other work, so the time that has passed says nothing about the filter.
     */
    public static PageLimit ofFilter()
    {
        return ofSteps(-1, approxTime.now(), 0);
    }

    /**
     * For a read that ends by itself when its time is over. A coordinator gives one of its own rows the time of a single
     * read, whatever it reads.
     */
    public static PageLimit ofSteps(ReadCommand command)
    {
        return ofSteps(command.creationTimeNanos(), approxTime.now(), command.timeoutNanos());
    }

    /**
     * @param createdAtNanos negative for a read that nobody ends
     */
    @VisibleForTesting
    static PageLimit ofSteps(long createdAtNanos, long startedAtNanos, long timeoutNanos)
    {
        long timeout = Math.min(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS), DatabaseDescriptor.getReadRpcTimeout(NANOSECONDS));
        return new PageLimit(Long.MAX_VALUE, createdAtNanos < 0 ? Long.MAX_VALUE : lateAtNanos(createdAtNanos + timeoutNanos, startedAtNanos, timeoutNanos), 0, maxSteps(timeout), 1, 1, Integer.MAX_VALUE,
                             ". A path with patterns can be added to pattern_paths, and more conditions help. The steps are those of the shorter one of read_request_timeout and range_request_timeout");
    }

    @Override
    public long expiresAtNanos()
    {
        return expiresAtNanos;
    }

    /** The time for which a ranked search waited for a place says nothing about its cost. */
    @Override
    public void start()
    {
        if (remainingNanos() <= 0)
            throw new AbortedOperationException();
        if (expiresAtNanos != Long.MAX_VALUE)
            lateAtNanos = lateAtNanos(expiresAtNanos, nanoTime(), DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
        spend(0);
    }

    private static long lateAtNanos(long expiresAtNanos, long startedAtNanos, long timeoutNanos)
    {
        return Math.max(expiresAtNanos - timeoutNanos / 10 * 2, startedAtNanos + timeoutNanos / 2);
    }

    /**
     * By default what one thread does in 80% of the time of a request, as a node searches with one. So a search that is too
     * expensive ends with its own error and not by the timeout.
     */
    static long maxSteps()
    {
        return maxSteps(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
    }

    private static long maxSteps(long timeoutNanos)
    {
        return CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT.getLong(timeoutNanos / 10 * 8 / NANOS_OF_A_STEP);
    }

    @Override
    public void spend(int steps)
    {
        spendOnRows(steps);
        if (maxStepsInIndex < maxSteps && stepsInIndex.addAndGet(steps) > maxStepsInIndex)
            throw new SearchTooExpensiveException("The search for all words took more than " + maxStepsInIndex + " steps on this node");
    }

    @Override
    public void spendOnKeys(int steps)
    {
        spendOnRows(steps);
    }

    void spendOnRows(int steps)
    {
        if (isOver())
            throw new AbortedOperationException();
        long used = usedSteps.addAndGet(steps);
        if (used > maxSteps)
            throw new SearchTooExpensiveException("The search took more than " + maxSteps + " steps on this node" + advice);
        if ((isCount || used > maxSteps / PART_OF_A_LATE_SEARCH) && lateAtNanos != Long.MAX_VALUE && approxTime.isAfter(lateAtNanos))
            throw new SearchTooExpensiveException("The search took " + used + " steps on this node and most of its time" + advice, true);
    }

    @Override
    public void countRowsRead(int rows)
    {
        rowsRead.addAndGet(rows);
    }

    /**
     * @param rows reads all that the search asks for from now on
     */
    CountedRows countIn(CountedRows rows)
    {
        countedRows = rows;
        return rows;
    }

    @Override
    public ImmutableBTreePartition read(SinglePartitionReadCommand read)
    {
        return countedRows == null ? SearchLimit.super.read(read) : countedRows.read(read);
    }

    void countRowsFound(int rows)
    {
        rowsFound = rows;
    }

    @Override
    public void countSSTables(int count)
    {
        sstables.accumulateAndGet(count, Math::max);
    }

    long rowsRead()
    {
        return rowsRead.get();
    }

    long rowsFound()
    {
        return rowsFound;
    }

    /**
     * @param startedAtNanos when the search began, without the time for which it has waited for a place
     */
    SearchCounts counts(long startedAtNanos)
    {
        return new SearchCounts(nanoTime() - startedAtNanos, sstables.get(), rowsRead.get(), rowsFound, stepsOfSearch(), isExpired());
    }

    /**
     * A few letters that somebody has typed can match a large part of all words. A tenth of the limit leaves enough for the
     * search with the words that were found.
     */
    @Override
    public boolean spendOnWords(int steps, int matching)
    {
        spend(steps);
        return stepsOnWords.addAndGet(steps) <= maxSteps / 10;
    }

    @Override
    public boolean spendOnCounts(int steps)
    {
        spend(steps);
        return stepsOnCounts.addAndGet(steps) <= maxStepsOnCounts;
    }

    @Override
    public boolean spendOnKeptRows(long steps)
    {
        long left = remainingSteps();
        if (maxStepsInIndex < maxSteps)
            left = Math.min(left, maxStepsInIndex - stepsInIndex.get());
        // the other half is for the search itself
        if (steps > left / 2)
            return false;
        if (stepsOnKeptRows.addAndGet(steps) > maxSteps / PART_OF_KEPT_ROWS)
        {
            stepsOnKeptRows.addAndGet(-steps);
            return false;
        }
        return SearchLimit.super.spendOnKeptRows(steps);
    }

    @Override
    public void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
    {
        usedSteps.addAndGet(-steps);
        stepsInIndex.addAndGet(-steps);
        this.stepsOnWords.addAndGet(-stepsOnWords);
        this.stepsOnCounts.addAndGet(-stepsOnCounts);
    }

    @Override
    public void shareWork(SharedWork work)
    {
        RankedReads.instance.shareWork(work);
    }

    @Override
    public int maxOpenLists()
    {
        return Math.min(maxOpenLists, SearchLimit.super.maxOpenLists());
    }

    /**
     * A part that can be closed.
     */
    private static final class Closeable
    {
        private final Object segment;
        private final Object part;
        private final Runnable close;
        private final Thread thread = Thread.currentThread();

        private Closeable(Object segment, Object part, Runnable close)
        {
            this.segment = segment;
            this.part = part;
            this.close = close;
        }
    }

    @Override
    public void hold(Object segment, Object part, long bytes)
    {
        hold(segment, part, bytes, false);
    }

    @Override
    public boolean tryHold(Object segment, Object part, long bytes)
    {
        return hold(segment, part, bytes, true);
    }

    private synchronized boolean hold(Object segment, Object part, long bytes, boolean optional)
    {
        Map<Object, Long> byPart = held.get(segment);
        long before = byPart == null ? 0 : byPart.getOrDefault(part, 0L);
        if (bytes <= before)
            return true;
        long most = maxHeldBytes();
        if (optional && heldBytes + bytes - before > most)
            return false;
        if (byPart == null)
        {
            byPart = new IdentityHashMap<>();
            held.put(segment, byPart);
        }
        byPart.put(part, bytes);
        heldBytes += bytes - before;
        if (heldBytes > most)
            closeOthers(segment, part);
        if (heldBytes <= most)
            return true;
        // the caller can have a way without it
        byPart.put(part, before);
        heldBytes -= bytes - before;
        throw new FilterTooLargeException("The filter held more than " + most + " bytes on this node, the part of one query in " +
                                          CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS.getKey());
    }

    @Override
    public synchronized void setClose(Object segment, Object part, Runnable close)
    {
        closeable.add(new Closeable(segment, part, close));
    }

    @Override
    public long maxBytesOfOpenLists()
    {
        return maxHeldBytes() / SEGMENTS_WITH_OPEN_LISTS;
    }

    @Override
    public synchronized void keep(Object segment, Object part)
    {
        closeable.removeIf(other -> other.segment == segment && other.part == part);
    }

    private void closeOthers(Object segment, Object part)
    {
        for (Iterator<Closeable> all = closeable.iterator(); all.hasNext(); )
        {
            Closeable other = all.next();
            // another thread may be reading it
            if (other.thread != Thread.currentThread() || other.segment == segment && other.part == part)
                continue;
            all.remove();
            Map<Object, Long> byPart = held.get(other.segment);
            Long bytes = byPart == null ? null : byPart.remove(other.part);
            if (bytes == null)
                continue;
            other.close.run();
            heldBytes -= bytes;
        }
    }

    @Override
    public synchronized void release(Object segment)
    {
        Map<Object, Long> byPart = held.remove(segment);
        if (byPart == null)
            return;
        closeable.removeIf(other -> other.segment == segment);
        for (long bytes : byPart.values())
            heldBytes -= bytes;
    }

    @Override
    public synchronized void releaseTo(Object segment, Object part, long bytes)
    {
        Map<Object, Long> byPart = held.get(segment);
        Long before = byPart == null ? null : byPart.get(part);
        if (before == null || bytes >= before)
            return;
        heldBytes -= before - bytes;
        if (bytes > 0)
        {
            byPart.put(part, bytes);
            return;
        }
        byPart.remove(part);
        closeable.removeIf(other -> other.segment == segment && other.part == part);
    }

    /**
     * @return an equal part for each query that can have a filter open at the same time
     */
    static long maxHeldBytes()
    {
        long all = CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS.getSizeInBytes(Runtime.getRuntime().maxMemory() / PART_OF_THE_HEAP);
        return all / (Stage.READ.getMaximumPoolSize() + RankedReads.instance.places());
    }

    /**
     * Ends the search the next time that it spends steps.
     */
    void stop()
    {
        isStopped = true;
    }

    /**
     * @param isStopped whether the coordinator has ended the search
     */
    PageLimit stoppedBy(BooleanSupplier isStopped)
    {
        this.isStoppedElsewhere = isStopped;
        return this;
    }

    @Override
    public boolean isOver()
    {
        return isStopped || isStoppedElsewhere.getAsBoolean() || isExpired();
    }

    private boolean isExpired()
    {
        return expiresAtNanos != Long.MAX_VALUE && approxTime.isAfter(expiresAtNanos);
    }

    public long remainingSteps()
    {
        return Math.max(0, maxSteps - usedSteps.get());
    }

    /**
     * @return without those that the page has used before
     */
    public long stepsOfSearch()
    {
        return usedSteps.get() - stepsBefore;
    }

    /**
     * @return with those that the page has used before
     */
    long usedSteps()
    {
        return usedSteps.get();
    }
}
