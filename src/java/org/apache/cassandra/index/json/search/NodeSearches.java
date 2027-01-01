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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.reads.sorted.RankedReads;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The searches of this node, for its own queries and for those of other coordinators. Only so many ranked ones run at the
 * same time, as a few of them can use all cores. They have threads of their own, so those that wait don't keep other reads
 * from running, and none of them waits for another search.
 */
final class NodeSearches
{
    private static final Logger logger = LoggerFactory.getLogger(NodeSearches.class);

    static final NodeSearches instance = new NodeSearches(RankedReads.instance);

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

    /** Those that wait are in it as well. */
    private final Set<Search> searches = ConcurrentHashMap.newKeySet();
    /** The message that stops a search can come before the one that starts it. */
    private final Cache<Pair<InetAddressAndPort, Long>, Boolean> stopped = Caffeine.newBuilder()
                                                                                   .expireAfterWrite(10, SECONDS)
                                                                                   .maximumSize(10_000)
                                                                                   .executor(ImmediateExecutor.INSTANCE)
                                                                                   .build();
    private final RankedReads ranked;

    @VisibleForTesting
    NodeSearches(RankedReads ranked)
    {
        this.ranked = ranked;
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
        Future<T> result = ranked.submit(work, places, mayRefuse, search, endWait -> added.stopWaiting = endWait);
        result.addListener(() -> searches.remove(added));
        return result;
    }

    static <T> Future<T> read(Supplier<T> local)
    {
        AsyncPromise<T> promise = new AsyncPromise<>();
        Stage.READ.execute(() -> RankedReads.complete(promise, local));
        return promise;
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
