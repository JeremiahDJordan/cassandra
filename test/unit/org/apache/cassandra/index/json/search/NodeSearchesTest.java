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
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.reads.sorted.RankedReads;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;

public class NodeSearchesTest extends JsonCQLTester
{
    private String index;

    private static Throwable failure(long page, PageLimit work)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Future<String> search = NodeSearches.instance.submitRanked(self, page, work, 1, true, () -> {
            work.spend(1);
            return "found";
        });
        assertThat(search.awaitUninterruptibly(10, TimeUnit.SECONDS)).isTrue();
        return search.cause();
    }

    /**
     * Whatever keeps a search from beginning is its answer, so that nobody waits for it until the end of the request.
     */
    @Test
    public void testSearchesThatCannotBegin()
    {
        assertThat(failure(-1, new PageLimit(Long.MAX_VALUE, 0))).isNull();
        // other requests of the page have used all that it may
        assertThat(failure(-2, new PageLimit(Long.MAX_VALUE, PageLimit.maxSteps() + 1))).isInstanceOf(SearchTooExpensiveException.class);
        NodeSearches.instance.stop(FBUtilities.getBroadcastAddressAndPort(), -3);
        assertThat(failure(-3, new PageLimit(Long.MAX_VALUE, 0))).isInstanceOf(AbortedOperationException.class);
    }

    private static <T> Future<T> submit(NodeSearches searches, long page, Supplier<T> search)
    {
        return submit(searches, page, 1, search);
    }

    private static <T> Future<T> submit(NodeSearches searches, long page, int places, Supplier<T> search)
    {
        return searches.submitRanked(FBUtilities.getBroadcastAddressAndPort(), page, new PageLimit(Long.MAX_VALUE, 0), places, true, search);
    }

    private static String await(CountDownLatch latch)
    {
        try
        {
            assertThat(latch.await(1, TimeUnit.MINUTES)).isTrue();
            return "found";
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    /**
     * It has a place, so there aren't too many searches, however long the processor has no time for it.
     */
    @Test
    public void testSearchThatWaitsForItsThread() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 1);
        try
        {
            CountDownLatch hasThread = new CountDownLatch(1);
            executor.execute(() -> await(hasThread));
            Future<String> search = submit(new NodeSearches(new RankedReads(executor)), 1, () -> "found");
            assertThat(search.awaitUninterruptibly(1, TimeUnit.SECONDS)).isFalse();
            hasThread.countDown();
            assertThat(search.get(1, TimeUnit.MINUTES)).isEqualTo("found");
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testSearchThatWaitsForAPlace() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 2);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            Future<String> second = submit(searches, 2, () -> await(isEnded));
            long start = System.nanoTime();
            Future<String> refused = submit(searches, 3, () -> "found");
            assertThat(refused.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
            assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(240));
            assertThat(refused.cause()).isInstanceOf(TooManySearchesException.class);
            assertThat(first.isDone() || second.isDone()).isFalse();

            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(second.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            // the refused one has taken no place, and those that failed have left theirs
            for (int i = 0; i < 5; i++)
            {
                Future<String> failed = submit(searches, 4 + i, () -> { throw new SearchTooExpensiveException("for the test"); });
                assertThat(failed.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
                assertThat(failed.cause()).isInstanceOf(SearchTooExpensiveException.class);
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * Work of a search is only done on places that are free, and no longer when another search waits for one.
     */
    @Test
    public void testSharedWork() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 3);
        CountDownLatch isEnded = new CountDownLatch(1);
        CountDownLatch isHelped = new CountDownLatch(1);
        CountDownLatch goesOn = new CountDownLatch(1);
        try
        {
            RankedReads ranked = new RankedReads(executor);
            NodeSearches searches = new NodeSearches(ranked);
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            AtomicInteger parts = new AtomicInteger();
            ranked.shareWork(isWanted -> {
                parts.incrementAndGet();
                isHelped.countDown();
                await(goesOn);
                return true;
            });
            await(isHelped);
            Future<String> second = submit(searches, 2, () -> await(isEnded));
            Future<String> third = submit(searches, 3, () -> "found");
            ranked.shareWork(isWanted -> {
                throw new AssertionError("no place is free");
            });
            goesOn.countDown();
            assertThat(third.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(parts).hasValue(1);
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(second.get(1, TimeUnit.MINUTES)).isEqualTo("found");
        }
        finally
        {
            isEnded.countDown();
            goesOn.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * The hits of an earlier read get a place before the counts of a later read that already waits.
     * A read without a deadline also gets its turn ahead of reads with time to spare.
     */
    @Test
    public void testOrderOfWaitingReads() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 1);
        CountDownLatch isEnded = new CountDownLatch(1);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            List<String> order = new ArrayList<>();
            long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS);
            long now = approxTime.now();
            long later = now + 2 * timeout;
            Future<Boolean> counts = searches.submitRanked(self, 2, PageLimit.ofStatistics(later, 0), 1, false, () -> order.add("counts"));
            Future<Boolean> unlimited = searches.submitRanked(self, 3, new PageLimit(Long.MAX_VALUE, 0), 1, false, () -> order.add("unlimited"));
            Future<Boolean> hits = searches.submitRanked(self, 5, new PageLimit(now + timeout * 3 / 4, 0), 1, false, () -> order.add("hits"));
            Future<Boolean> tied = searches.submitRanked(self, 4, PageLimit.ofStatistics(later, 0), 1, false, () -> order.add("tied"));
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            for (Future<Boolean> search : List.of(counts, unlimited, hits, tied))
                assertThat(search.get(1, TimeUnit.MINUTES)).isTrue();
            assertThat(order).containsExactly("hits", "unlimited", "counts", "tied");
        }
        finally
        {
            isEnded.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Stopping the first search in the queue lets the next search use the free place.
     */
    @Test
    public void testStopWhileWaitingForTheOnlyReplica() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 2);
        CountDownLatch isEnded = new CountDownLatch(1);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            Future<String> stopped = searches.submitRanked(self, 2, new PageLimit(Long.MAX_VALUE, 0), 2, false, () -> "stopped");
            Future<String> next = searches.submitRanked(self, 3, new PageLimit(Long.MAX_VALUE, 0), 1, false, () -> "next");
            assertThat(next.awaitUninterruptibly(2 * RankedReads.MAX_WAIT_MILLIS, TimeUnit.MILLISECONDS)).isFalse();
            searches.stop(self, 2);
            assertThat(next.get(1, TimeUnit.MINUTES)).isEqualTo("next");
            assertThat(stopped.cause()).isInstanceOf(AbortedOperationException.class);
            assertThat(first.isDone()).isFalse();
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
        }
        finally
        {
            isEnded.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * A search that ends starts the next one, whose warnings go to the client that waits for it.
     */
    @Test
    public void testSearchThatGetsThePlaceOfAnother() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 1);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            ClientWarn.instance.captureWarnings();
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            ClientWarn.State warnings = new ClientWarn.State();
            ClientWarn.instance.set(warnings);
            Future<ClientWarn.State> second = submit(searches, 2, ClientWarn.instance::get);
            ClientWarn.instance.resetWarnings();
            Future<Boolean> third = submit(searches, 3, () -> ClientWarn.instance.get() == null);
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(second.get(1, TimeUnit.MINUTES)).isSameAs(warnings);
            assertThat(third.get(1, TimeUnit.MINUTES)).isTrue();
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * Only a search that somebody still waits for is turned away.
     */
    @Test
    public void testSearchesThatEndWhileTheyWait() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 1);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            long turnedAway = JsonSearchMetrics.turnedAway.getCount();
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            Future<String> stopped = submit(searches, 2, () -> "found");
            searches.stop(self, 2);
            long deadline = approxTime.now() + TimeUnit.MILLISECONDS.toNanos(100);
            Future<String> late = searches.submitRanked(self, 3, new PageLimit(approxTime.now(), 0), 1, false, () -> "found");
            Future<String> withSpare = searches.submitRanked(self, 5, new PageLimit(deadline, 0), 1, true, () -> "found");
            for (Future<String> search : List.of(stopped, late, withSpare))
            {
                assertThat(search.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
                assertThat(search.cause()).isInstanceOf(AbortedOperationException.class);
            }
            assertThat(JsonSearchMetrics.turnedAway.getCount()).isEqualTo(turnedAway);

            long left = Math.min(DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS), DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.NANOSECONDS)) / 4;
            assertTurnedAway(searches.submitRanked(self, 6, new PageLimit(approxTime.now() + left, 0), 1, false, () -> "found"));
            assertTurnedAway(submit(searches, 4, () -> "found"));
            assertThat(JsonSearchMetrics.turnedAway.getCount()).isEqualTo(turnedAway + 2);

            // The statistics have taken more than half the time, but a place becomes free shortly after.
            Future<String> hits = searches.submitRanked(self, 7, new PageLimit(approxTime.now() + left, 0), 1, false, () -> "hits");
            isEnded.countDown();
            assertThat(hits.get(1, TimeUnit.MINUTES)).isEqualTo("hits");
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * A search that has used its steps counts apart from one whose time was nearly over.
     */
    @Test
    public void testCountsOfEndedSearches()
    {
        long byLimit = JsonSearchMetrics.endedByLimit.getCount();
        long late = JsonSearchMetrics.endedLate.getCount();
        assertThat(failure(-4, new PageLimit(Long.MAX_VALUE, PageLimit.maxSteps()))).isInstanceOf(SearchTooExpensiveException.class);
        assertThat(JsonSearchMetrics.endedByLimit.getCount()).isEqualTo(byLimit + 1);
        assertThat(JsonSearchMetrics.endedLate.getCount()).isEqualTo(late);

        long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS);
        long now = approxTime.now();
        PageLimit nearlyOver = new PageLimit(now + timeout / 100 * 18, now - timeout / 100 * 82, PageLimit.maxSteps() / 2);
        // It has spent most of its time waiting for a place.
        assertThat(failure(-5, nearlyOver)).isNull();
        assertThat(JsonSearchMetrics.endedLate.getCount()).isEqualTo(late);

        // Another search has actually run that long.
        PageLimit running = new PageLimit(now + timeout / 100 * 18, now - timeout / 100 * 82, PageLimit.maxSteps() / 2);
        AsyncPromise<String> answer = new AsyncPromise<>();
        RankedReads.complete(answer, () -> {
            running.spend(1);
            return "found";
        });
        assertThat(answer.cause()).isInstanceOf(SearchTooExpensiveException.class);
        assertThat(JsonSearchMetrics.endedByLimit.getCount()).isEqualTo(byLimit + 1);
        assertThat(JsonSearchMetrics.endedLate.getCount()).isEqualTo(late + 1);
    }

    @Test
    public void testWaitWithDifferentTimeouts()
    {
        long range = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        long transport = DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.MILLISECONDS);
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 1);
        CountDownLatch isEnded = new CountDownLatch(1);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            submit(searches, 1, () -> await(isEnded));
            for (boolean shorterRange : new boolean[]{ true, false })
            {
                DatabaseDescriptor.setRangeRpcTimeout(shorterRange ? 4000 : 10000);
                DatabaseDescriptor.setNativeTransportTimeout(shorterRange ? 10000 : 4000, TimeUnit.MILLISECONDS);
                long start = System.nanoTime();
                PageLimit work = new PageLimit(approxTime.now() + TimeUnit.SECONDS.toNanos(3), 0);
                Future<String> search = searches.submitRanked(FBUtilities.getBroadcastAddressAndPort(), shorterRange ? 2 : 3, work, 1, false, () -> "found");
                assertTurnedAway(search);
                assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(900));
            }
        }
        finally
        {
            isEnded.countDown();
            executor.shutdownNow();
            DatabaseDescriptor.setRangeRpcTimeout(range);
            DatabaseDescriptor.setNativeTransportTimeout(transport, TimeUnit.MILLISECONDS);
        }
    }

    @Test
    public void testEndAtTheDeadline()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        long now = approxTime.now();
        MonitoredSearch late = new MonitoredSearch(() -> "late", "hits", true, new PageLimit(now, 0), self, now);
        late.end();
        assertThat(late.isAborted()).isEqualTo(!QueryContext.DISABLE_TIMEOUT);
        for (long deadline : new long[]{ Long.MAX_VALUE, now + Long.MAX_VALUE })
        {
            MonitoredSearch search = new MonitoredSearch(() -> "search", "hits", true, new PageLimit(deadline, 0), self, now);
            search.end();
            assertThat(search.isCompleted()).isTrue();
        }
    }

    private static void assertTurnedAway(Future<String> search)
    {
        assertThat(search.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
        assertThat(search.cause()).isInstanceOf(TooManySearchesException.class);
    }

    /**
     * Runs as many searches at the same time as there are places, and no more.
     */
    private static void assertFreePlaces(NodeSearches searches, int places) throws Exception
    {
        CountDownLatch areStarted = new CountDownLatch(places);
        CountDownLatch isEnded = new CountDownLatch(1);
        List<Future<String>> all = new ArrayList<>();
        for (int i = 0; i < places; i++)
        {
            all.add(submit(searches, 100 + i, () -> {
                areStarted.countDown();
                return await(isEnded);
            }));
        }
        await(areStarted);
        assertTurnedAway(submit(searches, 200, () -> "found"));
        isEnded.countDown();
        for (Future<String> search : all)
            assertThat(search.get(1, TimeUnit.MINUTES)).isEqualTo("found");
    }

    @Test
    public void testSearchWithSeveralPlaces() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 4);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> large = submit(searches, 1, 3, () -> await(isEnded));
            // one place is left
            assertThat(submit(searches, 2, () -> "found").get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertTurnedAway(submit(searches, 3, 2, () -> "found"));
            assertThat(large.isDone()).isFalse();
            isEnded.countDown();
            assertThat(large.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertFreePlaces(searches, 4);

            Future<String> failed = submit(searches, 4, 3, () -> { throw new SearchTooExpensiveException("for the test"); });
            assertThat(failed.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
            assertThat(failed.cause()).isInstanceOf(SearchTooExpensiveException.class);
            assertFreePlaces(searches, 4);

            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            PageLimit work = new PageLimit(Long.MAX_VALUE, 0);
            Future<String> stopped = searches.submitRanked(self, 5, work, 3, true, () -> {
                while (true)
                    work.spend(0);
            });
            searches.stop(self, 5);
            assertThat(stopped.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
            assertThat(stopped.cause()).isInstanceOf(AbortedOperationException.class);
            assertFreePlaces(searches, 4);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * It begins when it can have all places, and leaves as many as it had when the pool has another size by then.
     */
    @Test
    public void testSearchWithMorePlacesThanThePool() throws Exception
    {
        ExecutorPlus executor = SharedExecutorPool.SHARED.newExecutor(2, "request", "NodeSearchesTest");
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> large = submit(searches, 1, 9, () -> await(isEnded));
            assertTurnedAway(submit(searches, 2, () -> "found"));
            executor.setMaximumPoolSize(3);
            assertThat(submit(searches, 3, () -> "found").get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(large.isDone()).isFalse();
            isEnded.countDown();
            assertThat(large.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertFreePlaces(searches, 3);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * Nobody overtakes the first one that waits, and the next one begins when that is turned away.
     */
    @Test
    public void testSmallSearchBehindALargeOne() throws Exception
    {
        ExecutorPlus executor = executorFactory().localAware().pooled("NodeSearchesTest", 3);
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            Future<String> large = submit(searches, 2, 3, () -> "found");
            Thread.sleep(100);
            Future<String> small = submit(searches, 3, () -> large.isDone() ? "after" : "before");
            assertTurnedAway(large);
            assertThat(small.get(1, TimeUnit.MINUTES)).isEqualTo("after");

            CountDownLatch isLargeEnded = new CountDownLatch(1);
            Future<String> second = submit(searches, 4, 3, () -> await(isLargeEnded));
            Future<String> last = submit(searches, 5, () -> second.isDone() ? "after" : "before");
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            isLargeEnded.countDown();
            assertThat(second.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(last.get(1, TimeUnit.MINUTES)).isEqualTo("after");
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private int places(String search, boolean isNarrow, int rows) throws Exception
    {
        return places(search, isNarrow, rows, JsonOrder.UNKNOWN_WORDS, false);
    }

    private int placesOfOtherWords(String search, long foundWords) throws Exception
    {
        return places(search, false, NarrowSearch.NOT_FEW, foundWords, true);
    }

    private int places(String search, boolean isNarrow, int rows, long foundWords, boolean hasOtherWords) throws Exception
    {
        String expression = "{\"filter\": {\"n\": 1}, \"sort\": {\"$search\": {" + search + "}}}";
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT * FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 10");
        TextQuery query = AbstractJsonIndex.expression(command).query().sort().search();
        AbstractJsonIndex json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        RankedText ranked = RankedText.of(query, json.statistics(query, null, null, steps -> {}), isNarrow);
        return new JsonOrder(AbstractJsonIndex.expression(command).withRankedText(hasOtherWords ? ranked.withOtherWords() : ranked), rows, foundWords).slots();
    }

    /**
     * One for each 1,000 lists that it opens.
     */
    @Test
    public void testPlacesOfASearch() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'a, b, many'}");
        String words = IntStream.range(1000, 2200).mapToObj(i -> "zor" + (char) ('a' + i / 676) + (char) ('a' + i / 26 % 26) + (char) ('a' + i % 26)).collect(Collectors.joining(" "));
        execute("INSERT INTO %s (id, doc) VALUES ('k', ?)", "{\"n\": 1, \"a\": \"red shoes\", \"many\": \"" + words + "\"}");

        assertThat(places("\"query\": \"red shoes\", \"path\": [\"a\", \"b\"]", false, NarrowSearch.NOT_FEW)).isEqualTo(1);
        // as many words as the query allows, at each path
        String prefix = "\"query\": \"sho\", \"prefix\": true, \"maxExpansions\": ";
        assertThat(places(prefix + "501, \"path\": [\"a\", \"b\"]", false, NarrowSearch.NOT_FEW)).isEqualTo(2);
        // the lists of all words that match are read in turn if the filter keeps few rows
        assertThat(places("\"query\": \"zor\", \"prefix\": true, \"maxExpansions\": 2, \"path\": \"a\"", true, 1000)).isEqualTo(1);
        assertThat(places("\"query\": \"red zor\", \"prefix\": true, \"maxExpansions\": 2, \"path\": \"a\"", true, 1000)).isEqualTo(1);

        // twice as many as the nodes have counted, or if that isn't known all that the search can look up
        String chosen = "\"query\": \"zor\", \"prefix\": true, \"maxExpansions\": 2, \"path\": \"many\"";
        assertThat(placesOfOtherWords(chosen, 1200)).isEqualTo(3);
    }

    @Test
    public void testPlacesOfAPoolThatIsResized() throws Exception
    {
        ExecutorPlus executor = SharedExecutorPool.SHARED.newExecutor(1, "request", "NodeSearchesTest");
        try
        {
            NodeSearches searches = new NodeSearches(new RankedReads(executor));
            CountDownLatch isEnded = new CountDownLatch(1);
            Future<String> first = submit(searches, 1, () -> await(isEnded));
            executor.setMaximumPoolSize(2);
            Future<String> second = submit(searches, 2, () -> "found");
            assertThat(second.get(1, TimeUnit.MINUTES)).isEqualTo("found");

            // no thread would come for this one
            executor.setMaximumPoolSize(1);
            Future<String> refused = submit(searches, 3, () -> "found");
            assertThat(refused.awaitUninterruptibly(1, TimeUnit.MINUTES)).isTrue();
            assertThat(refused.cause()).isInstanceOf(TooManySearchesException.class);
            isEnded.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo("found");
            assertThat(submit(searches, 4, () -> "found").get(1, TimeUnit.MINUTES)).isEqualTo("found");
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
