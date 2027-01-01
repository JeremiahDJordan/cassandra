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

import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The searches of this node, for its own queries and for those of other coordinators. Only so many ranked ones run at the
 * same time, as a few of them can use all cores. They have threads of their own, so those that wait don't keep other reads
 * from running, and none of them waits for another search.
 */
final class NodeSearches
{
    private static final Logger logger = LoggerFactory.getLogger(NodeSearches.class);

    static final NodeSearches instance = new NodeSearches(SharedExecutorPool.SHARED.newExecutor(maxRankedSearches(), "request", "JsonRankedSearch"));

    static final long MAX_WAIT_MILLIS = 250;

    private static final class Search
    {
        private final Pair<InetAddressAndPort, Long> page;
        private final PageLimit work;
        private volatile Runnable stopWaiting = () -> {};

        private Search(Pair<InetAddressAndPort, Long> page, PageLimit work)
        {
            this.page = page;
            this.work = work;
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

    /** Those that wait are in it as well. */
    private final Set<Search> searches = ConcurrentHashMap.newKeySet();
    /** The message that stops a search can come before the one that starts it. */
    private final Cache<Pair<InetAddressAndPort, Long>, Boolean> stopped = Caffeine.newBuilder()
                                                                                   .expireAfterWrite(10, SECONDS)
                                                                                   .maximumSize(10_000)
                                                                                   .executor(ImmediateExecutor.INSTANCE)
                                                                                   .build();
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
    NodeSearches(ExecutorPlus ranked)
    {
        this.ranked = ranked;
    }

    private static int maxRankedSearches()
    {
        return CassandraRelevantProperties.JSON_INDEX_MAX_RANKED_SEARCHES.getInt(FBUtilities.getAvailableProcessors());
    }

    int places()
    {
        return ranked.getMaximumPoolSize();
    }

    private Search add(InetAddressAndPort coordinator, long page, PageLimit work)
    {
        Search added = new Search(Pair.create(coordinator, page), work);
        searches.add(added);
        if (stopped.getIfPresent(added.page) != null)
            work.stop();
        return added;
    }

    /**
     * @param page that the coordinator can name to {@link #stop} the search
     */
    <T> T run(InetAddressAndPort coordinator, long page, PageLimit work, Supplier<T> search)
    {
        Search added = add(coordinator, page, work);
        try
        {
            return search.get();
        }
        finally
        {
            searches.remove(added);
        }
    }

    /**
     * Runs a search when there are places for it.
     *
     * @param places that it takes, or all if there are fewer
     * @param mayRefuse whether the coordinator can ask another replica if this node is busy
     */
    <T> Future<T> submitRanked(InetAddressAndPort coordinator, long page, PageLimit work, int places, boolean mayRefuse, Supplier<T> search)
    {
        Search added = add(coordinator, page, work);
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
                searches.remove(added);
                leavePlaces(taken);
            }
        }));
        int taken;
        synchronized (this)
        {
            taken = waiting.isEmpty() ? reserve(start) : 0;
            if (taken == 0)
            {
                start.deadline = work.expiresAtNanos == Long.MAX_VALUE ? approxTime.now() + DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS)
                                                                       : work.expiresAtNanos;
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
            searches.remove(added);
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
        added.stopWaiting = endWait;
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
    void shareWork(SearchLimit.SharedWork work)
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

    static <T> Future<T> read(Supplier<T> local)
    {
        AsyncPromise<T> promise = new AsyncPromise<>();
        Stage.READ.execute(() -> complete(promise, local));
        return promise;
    }

    static <T> void complete(AsyncPromise<T> promise, Supplier<T> answer)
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

    /**
     * Answers a request when its search ends.
     */
    static <T> void respond(Message<?> request, ReplicaRead read, Future<ReplicaAnswer<T>> search)
    {
        search.addCallback(answer -> read.respond(answer.answer, answer.params, answer.elapsedNanos),
                           failure -> MessagingService.instance().respondWithFailure(RequestFailureReason.forException(failure), request));
    }

    void stop(InetAddressAndPort coordinator, long page)
    {
        Pair<InetAddressAndPort, Long> ended = Pair.create(coordinator, page);
        stopped.put(ended, true);
        for (Search search : searches)
        {
            if (search.page.equals(ended))
            {
                search.work.stop();
                search.stopWaiting.run();
            }
        }
    }
}
