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

package org.apache.cassandra.service.reads;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.ThreadWaits;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Future;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class RowReadsTest extends CQLTester
{
    private static final int ROWS = 100;
    /** Read before the others, so that the table is known as a slow one. */
    private static final int SLOW_ROW = ROWS;

    private final List<ExecutorPlus> executors = new ArrayList<>();
    private ExecutorPlus searches;

    @Before
    public void createRows()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
        for (int i = 0; i <= SLOW_ROW; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", i, "text");
        searches = executorFactory().pooled("RowReadsTestSearch", 40);
        executors.add(searches);
    }

    @After
    public void stopThreads()
    {
        executors.forEach(ExecutorPlus::shutdownNow);
    }

    private ExecutorPlus threads(int count)
    {
        ExecutorPlus executor = SharedExecutorPool.SHARED.newExecutor(count, "request", "RowReadsTest" + executors.size());
        executors.add(executor);
        return executor;
    }

    private static class TestedReads extends RowReads
    {
        private final Function<Integer, Integer> read;

        private TestedReads(ExecutorPlus executor, Function<Integer, Integer> read)
        {
            super(executor);
            this.read = read;
        }

        private Rows rows(TableId table, Source source, long maxBytes, BooleanSupplier isOver)
        {
            return rows(table, source, command -> read(command, read), maxBytes, isOver);
        }
    }

    /**
     * What is slow is said by the test, whatever the machine does meanwhile.
     */
    private static TestedReads reads(ExecutorPlus executor, AtomicBoolean isSlow, Function<Integer, Integer> read)
    {
        return new TestedReads(executor, read)
        {
            @Override
            boolean isSlow(long nanos)
            {
                return isSlow.get();
            }

            @Override
            boolean mayHaveWaited(ThreadWaits waits)
            {
                return true;
            }
        };
    }

    private static ImmutableBTreePartition read(SinglePartitionReadCommand command, Function<Integer, Integer> read)
    {
        read.apply(id(command));
        try (ReadExecutionController controller = command.executionController())
        {
            return command.readMerged(Keyspace.openAndGetStore(command.metadata()), controller);
        }
    }

    private static int id(SinglePartitionReadCommand command)
    {
        return Int32Type.instance.compose(command.partitionKey().getKey());
    }

    private RowReads.Source source(int from, int to)
    {
        int[] next = { from };
        return () -> next[0] == to ? null : command(next[0]++);
    }

    private SinglePartitionReadCommand command(int id)
    {
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id));
        return SinglePartitionReadCommand.fullPartitionRead(currentTableMetadata(), 0, key);
    }

    private RowReads.Rows rows(TestedReads reads, RowReads.Source source)
    {
        return reads.rows(currentTableMetadata().id, source, Long.MAX_VALUE, () -> false);
    }

    private void readSlowRow(TestedReads reads) throws IOException
    {
        int[] left = { 3 };
        try (RowReads.Rows rows = rows(reads, () -> left[0]-- == 0 ? null : command(SLOW_ROW)))
        {
            assertThat(takeAll(rows, 1)).hasSize(3);
        }
    }

    private static int take(RowReads.Rows rows, int wanted) throws IOException
    {
        ImmutableBTreePartition partition = rows.next(wanted);
        return partition == null ? -1 : Int32Type.instance.compose(partition.partitionKey().getKey());
    }

    private static List<Integer> takeAll(RowReads.Rows rows, int wanted) throws IOException
    {
        List<Integer> ids = new ArrayList<>();
        for (int id = take(rows, wanted); id >= 0; id = take(rows, wanted - ids.size()))
            ids.add(id);
        return ids;
    }

    private static List<Integer> ids(int from, int to)
    {
        return IntStream.range(from, to).boxed().collect(Collectors.toList());
    }

    private static void await(CountDownLatch latch)
    {
        assertThat(latch.awaitThrowUncheckedOnInterrupt(1, TimeUnit.MINUTES)).isTrue();
    }

    private static void awaitIdle(ExecutorPlus executor)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> executor.getActiveTaskCount() + executor.getPendingTaskCount() == 0);
    }

    @Test
    public void testSlowReadsAtTheSameTime() throws Exception
    {
        // it finds out by itself that they are slow
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        TestedReads reads = new TestedReads(threads(32), id -> {
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            active.decrementAndGet();
            return id;
        });
        for (int search = 0; search < 2; search++)
        {
            peak.set(0);
            try (RowReads.Rows rows = rows(reads, source(0, 25)))
            {
                assertThat(takeAll(rows, 25)).isEqualTo(ids(0, 25));
            }
            assertThat(peak.get()).isGreaterThan(1);
        }
    }

    /**
     * What a read tells the coordinator comes with its row, whichever thread reads it and whatever is read before that.
     */
    @Test
    public void testParamsOfReads() throws Exception
    {
        TestedReads reads = reads(threads(4), new AtomicBoolean(true), id -> {
            if (id == 7)
            {
                MessageParams.add(ParamType.ROW_INDEX_READ_SIZE_FAIL, 1000L);
                throw new IllegalStateException("too large");
            }
            MessageParams.add(ParamType.ROW_INDEX_READ_SIZE_WARN, id == SLOW_ROW ? 0L : 100L + id);
            return id;
        });
        readSlowRow(reads);
        MessageParams.reset();
        try (RowReads.Rows rows = rows(reads, source(0, 20)))
        {
            for (int i = 0; i < 7; i++)
            {
                assertThat(take(rows, 20)).isEqualTo(i);
                assertThat(MessageParams.<Long>get(ParamType.ROW_INDEX_READ_SIZE_WARN)).isEqualTo(100L + i);
                assertThat(MessageParams.<Long>get(ParamType.ROW_INDEX_READ_SIZE_FAIL)).isNull();
            }
            assertThatThrownBy(() -> take(rows, 20)).hasMessage("too large");
            assertThat(MessageParams.<Long>get(ParamType.ROW_INDEX_READ_SIZE_FAIL)).isEqualTo(1000L);
        }
        finally
        {
            MessageParams.reset();
        }
    }

    @Test
    public void testFastReadsStayInTheThreadOfTheSearch() throws Exception
    {
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        TestedReads reads = reads(threads(4), new AtomicBoolean(false), id -> {
            threads.add(Thread.currentThread());
            return id;
        });
        AtomicInteger asked = new AtomicInteger();
        RowReads.Source source = source(0, ROWS);
        try (RowReads.Rows rows = rows(reads, () -> {
            asked.incrementAndGet();
            return source.next();
        }))
        {
            for (int i = 0; i < ROWS; i++)
            {
                assertThat(take(rows, ROWS - i)).isEqualTo(i);
                assertThat(asked.get()).isEqualTo(i + 1);
            }
            assertThat(take(rows, 1)).isEqualTo(-1);
        }
        assertThat(threads).containsExactly(Thread.currentThread());
    }

    @Test
    public void testTableThatIsFastAgain() throws Exception
    {
        AtomicBoolean isSlow = new AtomicBoolean(true);
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        TestedReads reads = reads(threads(4), isSlow, id -> {
            threads.add(Thread.currentThread());
            return id;
        });
        readSlowRow(reads);
        isSlow.set(false);
        try (RowReads.Rows rows = rows(reads, source(0, ROWS)))
        {
            assertThat(takeAll(rows, ROWS)).isEqualTo(ids(0, ROWS));
        }
        threads.clear();
        try (RowReads.Rows rows = rows(reads, source(0, ROWS)))
        {
            assertThat(takeAll(rows, ROWS)).isEqualTo(ids(0, ROWS));
        }
        assertThat(threads).containsExactly(Thread.currentThread());
    }

    /**
     * One slow read among fast ones can have waited for a core.
     */
    @Test
    public void testSingleSlowReads() throws Exception
    {
        assertThat(threadsWithSlowReads(10)).containsExactly(Thread.currentThread());
    }

    @Test
    public void testSomeSlowReads() throws Exception
    {
        assertThat(threadsWithSlowReads(5)).hasSizeGreaterThan(1);
    }

    /**
     * @param distance from one slow read to the next
     * @return the threads that have read the rows of a search
     */
    private Set<Thread> threadsWithSlowReads(int distance) throws Exception
    {
        AtomicBoolean isSlow = new AtomicBoolean();
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        TestedReads reads = reads(threads(4), isSlow, id -> {
            isSlow.set(id % distance == 0);
            if (id % distance == 0)
                sleepUninterruptibly(5, TimeUnit.MILLISECONDS);
            threads.add(Thread.currentThread());
            return id;
        });
        try (RowReads.Rows rows = rows(reads, source(0, ROWS)))
        {
            assertThat(takeAll(rows, ROWS)).isEqualTo(ids(0, ROWS));
        }
        return threads;
    }

    /**
     * Another thread would wait for a core as well.
     */
    @Test
    public void testReadsThatWaitForACore() throws Exception
    {
        for (boolean isBusy : new boolean[]{ true, false })
        {
            Set<Thread> threads = ConcurrentHashMap.newKeySet();
            CountDownLatch hasHelp = CountDownLatch.newCountDownLatch(1);
            TestedReads reads = new TestedReads(threads(4), id -> {
                threads.add(Thread.currentThread());
                if (threads.size() > 1)
                    hasHelp.decrement();
                // the first reads have asked for another thread
                if (!isBusy && id >= 10)
                    await(hasHelp);
                return id;
            })
            {
                @Override
                boolean isSlow(long nanos)
                {
                    return true;
                }

                @Override
                boolean mayHaveWaited(ThreadWaits waits)
                {
                    return !isBusy;
                }
            };
            try (RowReads.Rows rows = rows(reads, source(0, 25)))
            {
                assertThat(takeAll(rows, 25)).isEqualTo(ids(0, 25));
            }
            assertThat(threads.size() > 1).isEqualTo(!isBusy);
        }
    }

    /**
     * The search waits for each key, and the rows are in memory. Any thread can have to wait on a busy host, but not in all rounds.
     */
    @Test
    public void testWaitsBetweenTheReads() throws Exception
    {
        Assume.assumeTrue(FBUtilities.isLinux);
        ExecutorPlus executor = threads(4);
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        int rounds = 0;
        do
        {
            threads.clear();
            AtomicReference<RowReads> tested = new AtomicReference<>();
            TestedReads reads = new TestedReads(executor, id -> {
                threads.add(Thread.currentThread());
                // so long that it counts as slow if it has waited
                long start = System.nanoTime();
                long nanos = 0;
                while (nanos < TimeUnit.MILLISECONDS.toNanos(100) && !tested.get().isSlow(nanos / 2))
                {
                    Thread.onSpinWait();
                    nanos = System.nanoTime() - start;
                }
                return id;
            });
            tested.set(reads);
            RowReads.Source source = source(0, 25);
            try (RowReads.Rows rows = rows(reads, () -> {
                sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                return source.next();
            }))
            {
                assertThat(takeAll(rows, 25)).isEqualTo(ids(0, 25));
            }
        }
        while (threads.size() > 1 && ++rounds < 20);
        assertThat(threads).containsExactly(Thread.currentThread());
    }

    @Test
    public void testWithoutThreads() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_CONCURRENT_ROW_READS, 0))
        {
            assertThat(RowReads.newExecutor()).isNull();
        }
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        TestedReads reads = reads(null, new AtomicBoolean(true), id -> {
            threads.add(Thread.currentThread());
            return id;
        });
        try (RowReads.Rows rows = rows(reads, source(0, ROWS)))
        {
            assertThat(takeAll(rows, ROWS)).isEqualTo(ids(0, ROWS));
        }
        assertThat(threads).containsExactly(Thread.currentThread());
    }

    /**
     * No more are asked for than the search can use.
     */
    @Test
    public void testRowsWanted() throws Exception
    {
        TestedReads reads = reads(threads(4), new AtomicBoolean(true), id -> id);
        readSlowRow(reads);
        AtomicInteger asked = new AtomicInteger();
        RowReads.Source source = source(0, ROWS);
        try (RowReads.Rows rows = rows(reads, () -> {
            asked.incrementAndGet();
            return source.next();
        }))
        {
            assertThat(take(rows, 3)).isEqualTo(0);
            assertThat(asked.get()).isEqualTo(3);
            // the first one was refused
            assertThat(take(rows, 3)).isEqualTo(1);
            assertThat(asked.get()).isEqualTo(4);
            assertThat(take(rows, 1)).isEqualTo(2);
            assertThat(asked.get()).isEqualTo(4);
        }
    }

    @Test
    public void testManySearchesOnFewThreads() throws Exception
    {
        for (int threads = 1; threads <= 2; threads++)
        {
            TestedReads reads = reads(threads(threads), new AtomicBoolean(true), id -> {
                sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                return id;
            });
            List<Future<List<Integer>>> found = new ArrayList<>();
            for (int search = 0; search < 40; search++)
            {
                int from = search;
                found.add(searches.submit(() -> {
                    try (RowReads.Rows rows = rows(reads, source(from, from + 50)))
                    {
                        return takeAll(rows, 50);
                    }
                }));
            }
            for (int search = 0; search < found.size(); search++)
                assertThat(found.get(search).get(1, TimeUnit.MINUTES)).isEqualTo(ids(search, search + 50));
        }
    }

    /**
     * The only thread is in a read while other searches read all their rows themselves. It doesn't come back to them.
     */
    @Test
    public void testSearchesThatEndWhileTheyWaitForAThread() throws Exception
    {
        CountDownLatch isHeld = CountDownLatch.newCountDownLatch(1);
        CountDownLatch isReleased = CountDownLatch.newCountDownLatch(1);
        Set<Thread> waiting = ConcurrentHashMap.newKeySet();
        ExecutorPlus executor = threads(1);
        TestedReads reads = reads(executor, new AtomicBoolean(true), id -> {
            if (id >= 10)
                return id;
            if (waiting.contains(Thread.currentThread()))
            {
                await(isHeld);
                return id;
            }
            isHeld.decrement();
            await(isReleased);
            return id;
        });
        readSlowRow(reads);
        Future<List<Integer>> held = searches.submit(() -> {
            waiting.add(Thread.currentThread());
            try (RowReads.Rows rows = rows(reads, source(0, 2)))
            {
                return takeAll(rows, 2);
            }
        });
        await(isHeld);

        AtomicInteger askedAfterTheEnd = new AtomicInteger();
        for (int search = 0; search < 5; search++)
        {
            AtomicBoolean isEnded = new AtomicBoolean();
            BooleanSupplier isOver = () -> {
                if (isEnded.get())
                    askedAfterTheEnd.incrementAndGet();
                return false;
            };
            try (RowReads.Rows rows = reads.rows(currentTableMetadata().id, source(10, 60), Long.MAX_VALUE, isOver))
            {
                assertThat(takeAll(rows, 50)).isEqualTo(ids(10, 60));
            }
            isEnded.set(true);
        }
        assertThat(held.isDone()).isFalse();
        isReleased.decrement();
        assertThat(held.get(1, TimeUnit.MINUTES)).isEqualTo(ids(0, 2));
        awaitIdle(executor);
        assertThat(askedAfterTheEnd.get()).isZero();
    }

    /**
     * The only thread takes one read of each search after the other, while the searches are in reads of their own.
     */
    @Test
    public void testSearchesInTurn() throws Exception
    {
        CountDownLatch areAsked = CountDownLatch.newCountDownLatch(1);
        CountDownLatch areRead = CountDownLatch.newCountDownLatch(10);
        Set<Thread> ofSearches = ConcurrentHashMap.newKeySet();
        List<Integer> read = Collections.synchronizedList(new ArrayList<>());
        // for as many rows ahead as each search has
        ExecutorPlus executor = threads(3);
        CountDownLatch areHeld = CountDownLatch.newCountDownLatch(2);
        for (int i = 0; i < 2; i++)
        {
            executor.execute(() -> {
                areHeld.decrement();
                await(areRead);
            });
        }
        await(areHeld);
        TestedReads reads = reads(executor, new AtomicBoolean(true), id -> {
            if (id >= SLOW_ROW)
                return id;
            if (ofSearches.contains(Thread.currentThread()))
            {
                await(areRead);
                return id;
            }
            await(areAsked);
            read.add(id / 10);
            areRead.decrement();
            return id;
        });
        readSlowRow(reads);
        List<Future<List<Integer>>> found = new ArrayList<>();
        for (int from : new int[]{ 0, 10, 20 })
        {
            CountDownLatch isAsked = CountDownLatch.newCountDownLatch(1);
            RowReads.Source source = source(from, from + 5);
            found.add(searches.submit(() -> {
                ofSearches.add(Thread.currentThread());
                try (RowReads.Rows rows = rows(reads, () -> {
                    SinglePartitionReadCommand next = source.next();
                    if (next == null)
                        isAsked.decrement();
                    return next;
                }))
                {
                    return takeAll(rows, 6);
                }
            }));
            await(isAsked);
        }
        areAsked.decrement();
        for (int i = 0; i < 3; i++)
            assertThat(found.get(i).get(1, TimeUnit.MINUTES)).isEqualTo(ids(10 * i, 10 * i + 5));
        // the first one was taken when there was no other search
        for (int i = 1; i < 10; i += 3)
            assertThat(new HashSet<>(read.subList(i, i + 3))).hasSize(3);
    }

    /**
     * No read begins while bytes wait for the search, and the threads go on when it has taken them.
     */
    @Test
    public void testBytes() throws Exception
    {
        ExecutorPlus executor = threads(4);
        AtomicInteger begun = new AtomicInteger();
        AtomicInteger bySearch = new AtomicInteger();
        Thread search = Thread.currentThread();
        TestedReads reads = reads(executor, new AtomicBoolean(true), id -> {
            begun.incrementAndGet();
            if (Thread.currentThread() == search)
                bySearch.incrementAndGet();
            return id;
        });
        readSlowRow(reads);
        begun.set(0);
        bySearch.set(0);
        try (RowReads.Rows rows = reads.rows(currentTableMetadata().id, source(0, 50), 0, () -> false))
        {
            for (int id = 0; id < 50; id++)
            {
                assertThat(take(rows, 50 - id)).isEqualTo(id);
                awaitIdle(executor);
                // each thread can have begun one before the first of them ended. Eight are asked for
                assertThat(begun.get() - id - 1).isLessThanOrEqualTo(4);
            }
        }
        assertThat(begun.get()).isEqualTo(50);
        // after its first row there is always one that was read while it did something else
        assertThat(bySearch.get()).isLessThanOrEqualTo(5);
    }

    @Test
    public void testErrorsInTheirPlace() throws Exception
    {
        AtomicBoolean isSlow = new AtomicBoolean();
        TestedReads reads = reads(threads(4), isSlow, id -> {
            if (id == 3)
                throw new IllegalStateException("for the test");
            return id;
        });
        for (boolean isAhead : new boolean[]{ false, true })
        {
            isSlow.set(isAhead);
            readSlowRow(reads);
            try (RowReads.Rows rows = rows(reads, source(0, 10)))
            {
                for (int id = 0; id < 3; id++)
                    assertThat(take(rows, 10 - id)).isEqualTo(id);
                assertThatThrownBy(() -> rows.next(7)).isInstanceOf(IllegalStateException.class).hasMessage("for the test");
            }

            // the search is refused, or its index can't be read
            for (Exception refused : new Exception[]{ new SearchTooExpensiveException("for the test"), new IOException("for the test") })
            {
                int[] next = { 10 };
                try (RowReads.Rows rows = rows(reads, () -> {
                    if (next[0] == 13 && refused instanceof IOException)
                        throw (IOException) refused;
                    if (next[0] == 13)
                        throw (SearchTooExpensiveException) refused;
                    return command(next[0]++);
                }))
                {
                    for (int id = 10; id < 13; id++)
                        assertThat(take(rows, 20 - id)).isEqualTo(id);
                    assertThatThrownBy(() -> rows.next(7)).isSameAs(refused);
                }
            }
        }
    }

    /**
     * @param isStopped whether the search is stopped, or else ends because it has enough rows
     */
    private void assertNoFurtherRead(boolean isStopped) throws Exception
    {
        ExecutorPlus executor = threads(4);
        AtomicInteger begun = new AtomicInteger();
        CountDownLatch areHeld = CountDownLatch.newCountDownLatch(4);
        CountDownLatch isReleased = CountDownLatch.newCountDownLatch(1);
        Thread search = Thread.currentThread();
        TestedReads reads = reads(executor, new AtomicBoolean(true), id -> {
            begun.incrementAndGet();
            if (id == 0 || id >= SLOW_ROW)
                return id;
            if (Thread.currentThread() != search)
            {
                areHeld.decrement();
                await(isReleased);
            }
            else
                await(areHeld);
            return id;
        });
        readSlowRow(reads);
        begun.set(0);
        AtomicBoolean isOver = new AtomicBoolean();
        long unused = JsonSearchMetrics.unusedRows.getCount();
        RowReads.Rows rows = reads.rows(currentTableMetadata().id, source(0, ROWS), Long.MAX_VALUE, isOver::get);
        // eight are asked for
        assertThat(take(rows, ROWS)).isEqualTo(0);
        await(areHeld);
        int before = begun.get();
        if (isStopped)
        {
            isOver.set(true);
            isReleased.decrement();
            awaitIdle(executor);
            assertThatThrownBy(() -> rows.next(ROWS)).isInstanceOf(AbortedOperationException.class);
            rows.close();
        }
        else
        {
            rows.close();
            isReleased.decrement();
            awaitIdle(executor);
        }
        assertThat(before).isLessThan(8);
        assertThat(begun.get()).isEqualTo(before);
        assertThat(JsonSearchMetrics.unusedRows.getCount() - unused).isEqualTo(before - 1);
    }

    @Test
    public void testSearchThatIsStopped() throws Exception
    {
        assertNoFurtherRead(true);
    }

    @Test
    public void testSearchThatHasEnough() throws Exception
    {
        assertNoFurtherRead(false);
    }

    /**
     * A search without warnings doesn't get those of the one for which the thread has begun.
     */
    @Test
    public void testStateOfTheClient() throws Exception
    {
        CountDownLatch isBegun = CountDownLatch.newCountDownLatch(1);
        CountDownLatch isReleased = CountDownLatch.newCountDownLatch(1);
        CountDownLatch isHelped = CountDownLatch.newCountDownLatch(1);
        ClientWarn.State warnings = new ClientWarn.State();
        Set<Thread> ofSearches = ConcurrentHashMap.newKeySet();
        ConcurrentHashMap<Integer, Boolean> isRight = new ConcurrentHashMap<>();
        TestedReads reads = reads(threads(1), new AtomicBoolean(true), id -> {
            if (id >= SLOW_ROW)
                return id;
            isRight.put(id, ClientWarn.instance.get() == (id < 10 ? warnings : null));
            boolean isSearch = ofSearches.contains(Thread.currentThread());
            if (!isSearch)
                (id < 10 ? isBegun : isHelped).decrement();
            if (id < 10)
                await(isReleased);
            else if (isSearch)
                await(isHelped);
            return id;
        });
        readSlowRow(reads);
        Future<List<Integer>> first = searches.submit(() -> {
            ofSearches.add(Thread.currentThread());
            ClientWarn.instance.set(warnings);
            try (RowReads.Rows rows = rows(reads, source(0, 5)))
            {
                return takeAll(rows, 5);
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }
        });
        await(isBegun);
        Future<List<Integer>> second = searches.submit(() -> {
            ofSearches.add(Thread.currentThread());
            try (RowReads.Rows rows = rows(reads, source(10, 20)))
            {
                return takeAll(rows, 10);
            }
        });
        isReleased.decrement();
        assertThat(first.get(1, TimeUnit.MINUTES)).isEqualTo(ids(0, 5));
        assertThat(second.get(1, TimeUnit.MINUTES)).isEqualTo(ids(10, 20));
        assertThat(isRight.values()).hasSize(15).containsOnly(true);
    }
}
