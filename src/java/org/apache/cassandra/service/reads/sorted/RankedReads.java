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
package org.apache.cassandra.service.reads.sorted;

import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.search.RefusedSearchException;
import org.apache.cassandra.index.json.search.TooManySearchesException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The searches of this node by a score, for its own queries and for those of other coordinators. Only so many run at the
 * same time, as a few of them can use all cores. They have threads of their own, so those that wait don't keep other reads
 * from running, and none of them waits for another search.
 */
public final class RankedReads
{
    private static final Logger logger = LoggerFactory.getLogger(RankedReads.class);

    public static final RankedReads instance = new RankedReads(SharedExecutorPool.SHARED.newExecutor(maxSearches(), "request", "JsonRankedSearch"));

    public static final long MAX_WAIT_MILLIS = 250;

    /**
     * What a search does, as far as it matters for its wait.
     */
    public interface Work
    {
        /**
         * @return {@link Long#MAX_VALUE} if it has all the time
         */
        long expiresAtNanos();

        /**
         * @return whether nobody waits for the search any more
         */
        boolean isOver();

        /**
         * Called when the wait is over.
         *
         * @throws AbortedOperationException if it is too late
         */
        void start();

        default long remainingNanos()
        {
            return expiresAtNanos() == Long.MAX_VALUE ? Long.MAX_VALUE : expiresAtNanos() - nanoTime();
        }
    }

    private static final class Waiting
    {
        private long deadline;
        private long arrival;
        private final int places;
        /** Gets the number of places that the search has taken. */
        private final IntConsumer start;

        private Waiting(int places, IntConsumer start)
        {
            this.places = places;
            this.start = start;
        }
    }

    /** There are as many places as it can have threads, which can be changed while the node runs. */
    private final ExecutorPlus ranked;
    /** By ranked searches. One keeps its places until it ends, whether it has a thread already or not. */
    private int takenPlaces;
    private long nextArrival;
    /** The hits of an earlier read go before the statistics of a later one, even if those came first. */
    private final Set<Waiting> waiting = new TreeSet<>((a, b) -> a.deadline == b.deadline
                                                                 ? Long.compare(a.arrival, b.arrival)
                                                                 : Long.signum(a.deadline - b.deadline));

    @VisibleForTesting
    public RankedReads(ExecutorPlus ranked)
    {
        this.ranked = ranked;
    }

    private static int maxSearches()
    {
        return CassandraRelevantProperties.JSON_INDEX_MAX_RANKED_SEARCHES.getInt(FBUtilities.getAvailableProcessors());
    }

    public int places()
    {
        return ranked.getMaximumPoolSize();
    }

    /**
     * Runs a search when there are places for it.
     *
     * @param work that the search does
     * @param places that it takes, or all if there are fewer
     * @param mayRefuse whether the coordinator can ask another replica if this node is busy
     */
    public <T> Future<T> submit(Work work, int places, boolean mayRefuse, Supplier<T> search)
    {
        return submit(work, places, mayRefuse, search, endWait -> {});
    }

    /**
     * @param onWait gets what ends the wait of a search that has to wait. It can be run at any time
     */
    public <T> Future<T> submit(Work work, int places, boolean mayRefuse, Supplier<T> search, Consumer<Runnable> onWait)
    {
        AsyncPromise<T> promise = new AsyncPromise<>();
        // another search can start it, whose locals it would get if it had none
        ExecutorLocals locals = ExecutorLocals.current();
        Waiting start = new Waiting(places, taken -> ranked.execute(locals, () -> {
            try
            {
                complete(promise, () -> {
                    work.start();
                    return search.get();
                });
            }
            finally
            {
                leavePlaces(taken);
            }
        }));
        int taken;
        synchronized (this)
        {
            taken = waiting.isEmpty() ? reserve(start) : 0;
            if (taken == 0)
            {
                start.deadline = work.expiresAtNanos() == Long.MAX_VALUE ? approxTime.now() + DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS)
                                                                         : work.expiresAtNanos();
                start.arrival = nextArrival++;
                waiting.add(start);
            }
        }
        if (taken > 0)
        {
            start.start.accept(taken);
            return promise;
        }
        startWaiting();

        long remaining = work.remainingNanos();
        long delay = MILLISECONDS.toNanos(MAX_WAIT_MILLIS);
        if (!mayRefuse)
        {
            // Leave half the read timeout for the search, but allow the short wait even after slow statistics.
            long timeout = Math.min(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS), DatabaseDescriptor.getNativeTransportTimeout(NANOSECONDS));
            delay = Math.max(delay, remaining - timeout / 2);
        }
        delay = Math.min(delay, remaining);
        Runnable endWait = () -> {
            if (!stopWaiting(start))
                return;
            if (work.isOver() || work.remainingNanos() <= 0)
            {
                promise.tryFailure(new AbortedOperationException());
            }
            else
            {
                TooManySearchesException refusal = new TooManySearchesException();
                refusal.report();
                promise.tryFailure(refusal);
            }
            // there can be enough places for the next one
            startWaiting();
        };
        onWait.accept(endWait);
        if (delay <= 0 || work.isOver())
            endWait.run();
        else if (mayRefuse || remaining != Long.MAX_VALUE)
        {
            ScheduledFuture<?> timer = ScheduledExecutors.scheduledTasks.schedule(endWait, delay, NANOSECONDS);
            promise.addListener(() -> timer.cancel(false));
        }
        return promise;
    }

    /**
     * Starts those that wait, as long as there are places for the first one.
     */
    private void startWaiting()
    {
        while (true)
        {
            Waiting next;
            int places;
            synchronized (this)
            {
                Iterator<Waiting> all = waiting.iterator();
                if (!all.hasNext())
                    return;
                next = all.next();
                places = reserve(next);
                if (places == 0)
                    return;
                all.remove();
            }
            next.start.accept(places);
        }
    }

    private int reserve(Waiting search)
    {
        int all = places();
        int wanted = Math.max(1, Math.min(search.places, all));
        if (takenPlaces + wanted > all)
            return 0;
        takenPlaces += wanted;
        return wanted;
    }

    /**
     * Gives some work of a search to half of the free threads, so that the others are there for the next search. They stop when one waits.
     */
    public void shareWork(SearchLimit.SharedWork work)
    {
        int helpers;
        synchronized (this)
        {
            helpers = waiting.isEmpty() ? Math.max(0, (places() - takenPlaces) / 2) : 0;
            takenPlaces += helpers;
        }
        for (; helpers > 0; helpers--)
        {
            try
            {
                ranked.execute(() -> {
                    try
                    {
                        while (!hasWaiting() && work.next(this::hasWaiting));
                    }
                    finally
                    {
                        leavePlaces(1);
                    }
                });
            }
            catch (RejectedExecutionException e)
            {
                // the search goes on alone
                leavePlaces(helpers);
                return;
            }
        }
    }

    private synchronized boolean hasWaiting()
    {
        return !waiting.isEmpty();
    }

    private synchronized boolean stopWaiting(Waiting search)
    {
        return waiting.remove(search);
    }

    private void leavePlaces(int places)
    {
        synchronized (this)
        {
            takenPlaces -= places;
        }
        startWaiting();
    }

    public static <T> void complete(AsyncPromise<T> promise, Supplier<T> answer)
    {
        try
        {
            promise.trySuccess(answer.get());
        }
        catch (Throwable t)
        {
            if (t instanceof RefusedSearchException)
                ((RefusedSearchException) t).report();
            promise.tryFailure(t);
            if (t instanceof IndexNotAvailableException || t instanceof IndexBuildInProgressException)
                NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, SECONDS, t.getMessage());
            else if (t instanceof RejectException)
                logger.error(t.getMessage());
            else if (!(t instanceof AbortedOperationException || t instanceof RefusedSearchException))
                throw t;
        }
    }
}
