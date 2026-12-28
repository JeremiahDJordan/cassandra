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
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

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

        private Search(Pair<InetAddressAndPort, Long> page, PageLimit work)
        {
            this.page = page;
            this.work = work;
        }
    }

    private static final class Waiting
    {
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
    /** The ranked searches that wait for their places, which they get in this order. */
    private final Set<Waiting> waiting = new LinkedHashSet<>();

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
     * Runs a search when there are places for it, which it doesn't wait for long.
     *
     * @param places that it takes, or all if there are fewer
     */
    <T> Future<T> submitRanked(InetAddressAndPort coordinator, long page, PageLimit work, int places, Supplier<T> search)
    {
        Search added = add(coordinator, page, work);
        AsyncPromise<T> promise = new AsyncPromise<>();
        // another search can start it, whose locals it would get if it had none
        ExecutorLocals locals = ExecutorLocals.current();
        Waiting start = new Waiting(places, taken -> ranked.execute(locals, () -> {
            try
            {
                complete(promise, () -> {
                    // it can have been stopped, or have no steps left
                    work.spend(0);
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
                waiting.add(start);
        }
        if (taken > 0)
        {
            start.start.accept(taken);
            return promise;
        }
        startWaiting();

        ScheduledExecutors.scheduledTasks.schedule(() -> {
            if (!stopWaiting(start))
                return;
            searches.remove(added);
            if (work.isOver())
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
        }, MAX_WAIT_MILLIS, MILLISECONDS);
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

    private synchronized boolean stopWaiting(Waiting search)
    {
        return waiting.remove(search);
    }

    /**
     * Runs the work of a search that has a place in its thread, and at the same time in some others, for which it takes places if they are free and nobody waits for one. A
     * search gets half of all places at most, and no more threads than {@link CassandraRelevantProperties#JSON_INDEX_MAX_THREADS_OF_A_SEARCH}. Each place is free again when
     * its thread has nothing left to do.
     *
     * @param helpers how many threads can help
     * @param work ends when nothing is left to begin
     * @param awaitHelpers returns when what the others have begun is done. It is always called, also if the work fails in the thread of the search, so it can't wait for what
     * nobody has begun
     */
    void runWithHelp(int helpers, Runnable work, Runnable awaitHelpers)
    {
        int maxThreads = CassandraRelevantProperties.JSON_INDEX_MAX_THREADS_OF_A_SEARCH.getInt(Math.max(2, places() / 4));
        int taken = takeFreePlaces(Math.min(helpers, maxThreads - 1));
        for (int i = 0; i < taken; i++)
        {
            ranked.execute(ExecutorLocals.current(), () -> {
                try
                {
                    work.run();
                }
                finally
                {
                    leavePlaces(1);
                }
            });
        }
        try
        {
            work.run();
        }
        finally
        {
            awaitHelpers.run();
        }
    }

    private synchronized int takeFreePlaces(int wanted)
    {
        if (!waiting.isEmpty())
            return 0;
        int taken = Math.max(0, Math.min(wanted, Math.min(places() / 2, places() - takenPlaces)));
        takenPlaces += taken;
        return taken;
    }

    private void leavePlaces(int places)
    {
        synchronized (this)
        {
            takenPlaces -= places;
        }
        startWaiting();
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
            if (t instanceof RejectException)
                logger.error(t.getMessage());
            // the client gets the error
            if (!(t instanceof AbortedOperationException || t instanceof RefusedSearchException || t instanceof RejectException))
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
                search.work.stop();
        }
    }
}
