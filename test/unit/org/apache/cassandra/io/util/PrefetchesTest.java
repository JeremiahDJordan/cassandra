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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.base.Throwables;
import com.google.common.util.concurrent.RateLimiter;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.filesystem.ForwardingFileChannel;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.memory.BufferPools;
import org.awaitility.Awaitility;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class PrefetchesTest
{
    private static final int CHUNK = RandomAccessReader.DEFAULT_BUFFER_SIZE;
    private static final long NO_LIMIT = Long.MAX_VALUE;

    private ChunkCache cache;
    private ExecutorService threads;
    /** Of the request made last. */
    private PrefetchPool pool;

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CHUNKCACHE_ASYNC_CLEANUP.setBoolean(false);
    }

    @Before
    public void setup()
    {
        // one MiB for the chunks
        cache = new ChunkCache(BufferPools.forChunkCache(), ChunkCache.RESERVED_POOL_SPACE_IN_MiB + 1, ChunkCacheMetrics::create);
        threads = Executors.newFixedThreadPool(4);
    }

    @After
    public void tearDown() throws InterruptedException
    {
        threads.shutdown();
        assertTrue(threads.awaitTermination(1, TimeUnit.MINUTES));
        cache.close();
    }

    @Test
    public void testVectorsAndFilterShareTheBudget() throws IOException
    {
        QueryContext context = new QueryContext();
        try (TestFile file = new TestFile(2);
             Prefetches filter = context.prefetches();
             Prefetches vectors = context.vectorPrefetches())
        {
            long available = filter.available();
            assertEquals(CHUNK, filter.ask(file.handle, 0, CHUNK));
            assertEquals(available - CHUNK, vectors.available());
            assertEquals(2 * CHUNK, vectors.ask(file.handle, CHUNK, 2 * CHUNK));
            assertEquals(available - 2 * CHUNK, filter.available());
        }
    }

    @Test
    public void testChunksAreReadOnce() throws IOException
    {
        try (TestFile file = new TestFile(5);
             Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
        {
            // parts of the second and the fourth chunk, and all of the third
            ask(prefetches, file.handle, 2 * CHUNK - 1, 3 * CHUNK + 1);
            assertEquals(1, file.reads.get());
            for (int i = 0; i < 5; i++)
                assertEquals(i >= 1 && i <= 3, file.handle.rebuffererFactory().isLoaded((i + 1) * CHUNK - 1));

            ask(prefetches, file.handle, 0, 100 * CHUNK);
            for (int i = 0; i < 5; i++)
                file.checkChunk(i);
            assertEquals(0, prefetches.inFlight());
            assertEquals(2, file.reads.get());
        }
    }

    @Test
    public void testOneReadForChunksNearEachOther() throws IOException
    {
        int chunksInGap = (32 << 10) / CHUNK;
        try (TestFile file = new TestFile(200);
             Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
        {
            // one of them is there already
            file.checkChunk(5);
            prefetches.ask(file.handle, 7 * CHUNK, 9 * CHUNK);
            prefetches.ask(file.handle, 3 * CHUNK, 7 * CHUNK);
            prefetches.ask(file.handle, 8 * CHUNK, 10 * CHUNK);
            assertEquals(1, file.reads.get());
            prefetches.start();
            assertEquals(2, file.reads.get());

            // what lies between them isn't kept
            int second = 20 + 1 + chunksInGap;
            prefetches.ask(file.handle, 20 * CHUNK, 21 * CHUNK);
            prefetches.ask(file.handle, second * CHUNK, (second + 1) * CHUNK);
            prefetches.start();
            assertEquals(3, file.reads.get());
            assertFalse(file.handle.rebuffererFactory().isLoaded(21 * CHUNK));

            // a larger gap
            int third = second + 2 + chunksInGap;
            ask(prefetches, file.handle, third * CHUNK, (third + 1) * CHUNK);
            int fourth = third + 2 + chunksInGap;
            prefetches.ask(file.handle, (third + 1) * CHUNK, (third + 2) * CHUNK);
            prefetches.ask(file.handle, (fourth + 1) * CHUNK, (fourth + 2) * CHUNK);
            prefetches.start();
            assertEquals(6, file.reads.get());

            // a read ends at a multiple of 512 KiB
            ask(prefetches, file.handle, 100 * CHUNK, 200 * CHUNK);
            assertEquals(8, file.reads.get());
            for (int i = 100; i < 200; i++)
                file.checkChunk(i);
            assertEquals(8, file.reads.get());
        }
    }

    @Test
    public void testTwoRequestsForOneChunk() throws IOException
    {
        Queue<Runnable> tasks = new ArrayDeque<>();
        PrefetchPool shared = new PrefetchPool(tasks::add, 2, NO_LIMIT);
        try (TestFile file = new TestFile(3);
             Prefetches first = new Prefetches(shared, 1, NO_LIMIT);
             Prefetches second = new Prefetches(shared, 1, NO_LIMIT))
        {
            ask(first, file.handle, CHUNK, 2 * CHUNK);
            ask(second, file.handle, 0, 3 * CHUNK);
            assertEquals(4 * CHUNK, shared.inFlight());
            while (!tasks.isEmpty())
                tasks.remove().run();
            assertEquals(0, shared.inFlight());
            for (int i = 0; i < 3; i++)
                file.checkChunk(i);
            assertEquals(0, first.inFlight());
            assertEquals(0, second.inFlight());
            assertEquals(2, file.reads.get());
        }
    }

    @Test
    public void testReaderWaitsForRunningLoad() throws IOException
    {
        try (TestFile file = new TestFile(1);
             Prefetches prefetches = prefetches(threads, 1, NO_LIMIT);
             Prefetches others = prefetches(threads, 1, NO_LIMIT))
        {
            file.hold();
            ask(prefetches, file.handle, 0, CHUNK);
            file.awaitReads(1);
            assertFalse(file.handle.rebuffererFactory().isLoaded(0));

            ask(others, file.handle, 0, CHUNK);
            assertEquals(0, others.inFlight());

            CompletableFuture<Void> reader = waitingReader(file, 0);
            file.release();
            reader.join();
            assertEquals(1, file.reads.get());
        }
    }

    @Test
    public void testReaderDoesNotWaitForQueuedLoad() throws IOException
    {
        try (TestFile held = new TestFile(1);
             TestFile file = new TestFile(1);
             Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
        {
            held.hold();
            ask(prefetches, held.handle, 0, CHUNK);
            held.awaitReads(1);
            ask(prefetches, file.handle, 0, CHUNK);
            assertEquals(2 * CHUNK, prefetches.inFlight());

            file.checkChunk(0);
            held.release();
            held.checkChunk(0);
            Awaitility.await().until(() -> prefetches.inFlight() == 0);
            assertEquals(1, file.reads.get());
        }
    }

    @Test
    public void testCloseDropsQueuedLoads() throws IOException
    {
        TestFile file = new TestFile(160);
        try (Prefetches prefetches = prefetches(threads, 2, NO_LIMIT))
        {
            file.hold();
            for (int i = 0; i < 160; i += 16)
                prefetches.ask(file.handle, i * CHUNK, (i + 1) * CHUNK);
            prefetches.start();
            assertEquals(10 * CHUNK, prefetches.inFlight());
            file.awaitReads(2);
        }
        file.close();
        assertTrue(file.channel.isOpen());

        file.release();
        Awaitility.await().until(() -> !file.channel.isOpen());
        assertEquals(2, file.reads.get());
    }

    @Test
    public void testFailedCloseKeepsNothingElse() throws IOException
    {
        TestFile running = new TestFile(1);
        TestFile queued = new TestFile(1);
        TestFile asked = new TestFile(1);
        queued.failsToClose = true;
        try (Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
        {
            running.hold();
            ask(prefetches, running.handle, 0, CHUNK);
            running.awaitReads(1);
            ask(prefetches, queued.handle, 0, CHUNK);
            prefetches.ask(asked.handle, 0, CHUNK);
            // only the request keeps them open
            queued.close();
            asked.close();
        }
        assertFalse(queued.channel.isOpen());
        assertFalse(asked.channel.isOpen());
        assertEquals(CHUNK, pool.inFlight());

        running.release();
        running.close();
        Awaitility.await().until(() -> pool.inFlight() == 0);
        assertEquals(0, queued.reads.get());
    }

    /**
     * Both load at the same time, and what the one that ends hasn't loaded yet doesn't count any more.
     */
    @Test
    public void testPartEndsBeforeAnother() throws IOException
    {
        try (TestFile file = new TestFile(6);
             Prefetches request = prefetches(threads, 2, 4 * CHUNK);
             Prefetches other = request.part())
        {
            file.hold();
            try (Prefetches ending = request.part())
            {
                ask(ending, file.handle, 0, CHUNK);
                ask(other, file.handle, 2 * CHUNK, 3 * CHUNK);
                file.awaitReads(2);
                ask(ending, file.handle, CHUNK, 2 * CHUNK);
                ask(other, file.handle, 3 * CHUNK, 4 * CHUNK);
                assertEquals(0, request.available());
                assertEquals(4 * CHUNK, other.ask(file.handle, 4 * CHUNK, 5 * CHUNK));
            }
            assertEquals(CHUNK, other.available());
            ask(other, file.handle, 4 * CHUNK, 5 * CHUNK);

            file.release();
            Awaitility.await().until(() -> request.inFlight() == 0);
            for (int i = 0; i < 6; i++)
                assertEquals("chunk " + i, i != 1 && i != 5, file.handle.rebuffererFactory().isLoaded(i * CHUNK));
        }
    }

    /**
     * Another part has its turn when a load has ended, also one of a part that is closed.
     */
    @Test
    public void testPartsRunAsManyLoadsAsOneRequest() throws IOException
    {
        List<Runnable> workers = new ArrayList<>();
        AtomicInteger readsMeanwhile = new AtomicInteger();
        try (TestFile file = new TestFile(5); Prefetches request = prefetches(workers::add, 1, NO_LIMIT))
        {
            Prefetches first = request.part();
            Prefetches second = request.part();
            ask(first, file.handle, 0, CHUNK);
            ask(second, file.handle, 2 * CHUNK, 3 * CHUNK);
            file.onRead = () -> {
                file.onRead = () -> {};
                first.close();
                ask(request.part(), file.handle, 4 * CHUNK, 5 * CHUNK);
                // the other threads find nothing that they may load while this read runs
                for (int i = 1; i < workers.size(); i++)
                    workers.get(i).run();
                readsMeanwhile.set(file.reads.get());
            };
            workers.get(0).run();
            assertEquals(1, readsMeanwhile.get());
            for (int i = 0; i < 5; i++)
                assertEquals("chunk " + i, i % 2 == 0, file.handle.rebuffererFactory().isLoaded(i * CHUNK));
        }
    }

    @Test
    public void testRequestEndsWithItsParts() throws IOException
    {
        for (boolean isRequestFirst : new boolean[]{ true, false })
        {
            TestFile running = new TestFile(3);
            TestFile queued = new TestFile(1);
            TestFile asked = new TestFile(1);
            Prefetches request = prefetches(threads, 1, NO_LIMIT);
            Prefetches part = request.part();
            running.hold();
            ask(part, running.handle, 0, CHUNK);
            running.awaitReads(1);
            ask(part, queued.handle, 0, CHUNK);
            part.ask(asked.handle, 0, CHUNK);
            queued.close();
            asked.close();
            assertTrue(queued.channel.isOpen() && asked.channel.isOpen());

            (isRequestFirst ? request : part).close();
            assertFalse(queued.channel.isOpen() || asked.channel.isOpen());
            assertEquals(CHUNK, pool.inFlight());
            for (Prefetches closed : isRequestFirst ? List.of(part, request.part()) : List.of(part))
            {
                assertEquals(0, closed.available());
                ask(closed, running.handle, CHUNK, 3 * CHUNK);
            }
            (isRequestFirst ? part : request).close();
            assertEquals(CHUNK, pool.inFlight());

            running.release();
            running.close();
            Awaitility.await().until(() -> pool.inFlight() == 0);
            assertEquals(1, running.reads.get());
            assertEquals(0, queued.reads.get() + asked.reads.get());
        }
    }

    @Test
    public void testTwoHandlesOfOneFile() throws IOException
    {
        try (TestFile file = new TestFile(2);
             FileHandle other = file.handle.sharedCopy();
             Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
        {
            prefetches.ask(file.handle, 0, CHUNK);
            prefetches.ask(other, 0, 2 * CHUNK);
            assertEquals(2 * CHUNK, prefetches.inFlight());
            prefetches.start();
            assertEquals(1, file.reads.get());
            assertEquals(0, prefetches.inFlight());
        }
    }

    /**
     * Also if the chunk was there when it was asked for, and by readers that change what they get.
     */
    @Test
    public void testReadersThatDoNotWait() throws IOException
    {
        long cutoff = CHUNK + 10;
        ByteBuffer tail = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        try (TestFile file = new TestFile(2);
             Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
        {
            RateLimiter limiter = RateLimiter.create(1);
            Rebufferer cut = new TailOverridingRebufferer(file.handle.instantiateRebufferer(null, ReadPattern.RANDOM), cutoff, tail);
            Rebufferer limited = new LimitingRebufferer(file.handle.instantiateRebufferer(null, ReadPattern.RANDOM), limiter, 100);
            Rebufferer[] readers = { file.handle.instantiateRebufferer(null, ReadPattern.RANDOM), cut, limited };
            for (Rebufferer reader : readers)
                assertNull(reader.rebufferIfLoaded(CHUNK));
            assertEquals(3, limitOf(cut.rebufferIfLoaded(cutoff)));

            file.hold();
            ask(prefetches, file.handle, CHUNK, 2 * CHUNK);
            file.awaitReads(1);
            for (Rebufferer reader : readers)
                assertNull(reader.rebufferIfLoaded(CHUNK));
            file.release();
            Awaitility.await().until(() -> file.handle.rebuffererFactory().isLoaded(CHUNK));
            assertEquals(CHUNK, limitOf(readers[0].rebufferIfLoaded(CHUNK)));
            assertEquals(10, limitOf(cut.rebufferIfLoaded(CHUNK)));
            assertEquals(100, limitOf(limited.rebufferIfLoaded(CHUNK)));
            // the next one has to wait for what this one took
            assertFalse(limiter.tryAcquire());

            file.handle.rebuffererFactory().invalidateIfCached(CHUNK);
            for (Rebufferer reader : readers)
                assertNull(reader.rebufferIfLoaded(CHUNK));
            assertEquals(1, file.reads.get());
        }
    }

    @Test
    public void testLoadedPages() throws IOException
    {
        try (TestFile file = new TestFile(2))
        {
            LoadedPages pages = new LoadedPages(file.handle);
            for (int i = 0; i < 2; i++)
            {
                assertEquals(CHUNK + 1, assertThrows(LoadedPages.NotLoadedException.class, () -> pages.rebuffer(CHUNK + 1)).position);
                assertEquals(i, file.reads.get());

                pages.setWaiting(true);
                pages.rebuffer(CHUNK + 1).release();
                pages.setWaiting(false);
                Rebufferer.BufferHolder page = pages.rebuffer(CHUNK + 1);
                assertEquals(valueOf(1), page.buffer().get((int) (CHUNK + 1 - page.offset())));
                page.release();
                assertEquals(i + 1, file.reads.get());
                file.handle.rebuffererFactory().invalidateIfCached(CHUNK);
            }
        }
    }

    @Test
    public void testLoadedPagesOfMappedFile() throws IOException
    {
        try (FileHandle file = new FileHandle.Builder(createFile(2)).mmapped(true).complete())
        {
            for (int i = 0; i < 2; i++)
            {
                try (LoadedPages pages = new LoadedPages(file))
                {
                    assertEquals(valueOf(0), pages.rebuffer(0).buffer().get(0));
                    pages.release();
                }
            }
        }
    }

    /**
     * The one that made the look-up closes the reader, too, and a page can still be there after an error.
     */
    @Test
    public void testLoadedPagesAreClosedTwiceWithAPage() throws IOException
    {
        try (TestFile cached = new TestFile(1); FileHandle uncached = new FileHandle.Builder(createFile(1)).complete())
        {
            for (FileHandle file : List.of(cached.handle, uncached))
            {
                long inCache = BufferPools.forChunkCache().usedSizeInBytes();
                long ofReaders = BufferPools.forNetworking().usedSizeInBytes();
                LoadedPages pages = new LoadedPages(file);
                pages.setWaiting(true);
                assertEquals(valueOf(0), pages.rebuffer(0).buffer().get(0));
                pages.closeReader();
                // gets the buffer that was given back
                Rebufferer next = file.instantiateRebufferer(null, ReadPattern.RANDOM);
                long ofNext = BufferPools.forNetworking().usedSizeInBytes();
                pages.close();
                assertEquals(ofNext, BufferPools.forNetworking().usedSizeInBytes());
                next.closeReader();
                file.rebuffererFactory().invalidateIfCached(0);
                Awaitility.await().untilAsserted(() -> assertEquals(inCache, BufferPools.forChunkCache().usedSizeInBytes()));
                assertEquals(ofReaders, BufferPools.forNetworking().usedSizeInBytes());
            }
        }
    }

    private static long limitOf(Rebufferer.BufferHolder holder)
    {
        int limit = holder.buffer().limit();
        holder.release();
        return limit;
    }

    @Test
    public void testFileIsClosedDuringLoad() throws IOException
    {
        TestFile file = new TestFile(17);
        Prefetches prefetches = prefetches(threads, 1, NO_LIMIT);
        file.hold();
        prefetches.ask(file.handle, 0, CHUNK);
        prefetches.ask(file.handle, 16 * CHUNK, 17 * CHUNK);
        prefetches.start();
        file.awaitReads(1);
        file.close();
        file.release();

        // the request goes on, and so do its loads
        Awaitility.await().until(() -> file.reads.get() == 2 && !file.channel.isOpen());
        prefetches.close();
    }

    @Test
    public void testFailedLoad() throws IOException
    {
        // whether the reader can load the chunk itself
        for (boolean onlyTogether : new boolean[]{ true, false })
        {
            try (TestFile file = new TestFile(2);
                 Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
            {
                file.hold();
                RuntimeException error = new RuntimeException("failed read");
                file.error = error;
                file.failsOnlyTogether = onlyTogether;
                ask(prefetches, file.handle, 0, 2 * CHUNK);
                file.awaitReads(1);
                CompletableFuture<Void> reader = waitingReader(file, 0);
                file.release();

                if (onlyTogether)
                    reader.join();
                else
                    assertSame(error, Throwables.getRootCause(assertThrows(CompletionException.class, reader::join)));
                assertEquals(2, file.reads.get());
                assertFalse(file.handle.rebuffererFactory().isLoaded(CHUNK));
                Awaitility.await().until(() -> prefetches.inFlight() == 0);

                file.error = null;
                file.checkChunk(0);
                file.checkChunk(1);
            }
        }
    }

    @Test
    public void testLimit() throws IOException
    {
        try (TestFile file = new TestFile(20);
             Prefetches prefetches = prefetches(Runnable::run, 1, 4 * CHUNK))
        {
            assertEquals(4 * CHUNK, prefetches.available());
            assertEquals(4 * CHUNK, prefetches.ask(file.handle, 0, 10 * CHUNK));
            assertEquals(4 * CHUNK, prefetches.ask(file.handle, CHUNK, 10 * CHUNK));
            assertEquals(5 * CHUNK + 7, prefetches.ask(file.handle, 5 * CHUNK + 7, 10 * CHUNK));
            assertEquals(3 * CHUNK, prefetches.ask(file.handle, CHUNK, 3 * CHUNK));
            assertEquals(0, prefetches.available());
            prefetches.start();
            assertEquals(1, file.reads.get());
            assertEquals(4 * CHUNK, prefetches.available());
            assertEquals(8 * CHUNK, prefetches.ask(file.handle, 4 * CHUNK, 10 * CHUNK));
            prefetches.start();
            for (int i = 0; i < 20; i++)
                file.checkChunk(i);
            assertEquals(2 + 12, file.reads.get());
            assertEquals(4 * CHUNK, prefetches.available());
        }
    }

    @Test
    public void testFullCache() throws IOException
    {
        int chunks = (int) (cache.capacity() / CHUNK);
        try (TestFile used = new TestFile(chunks);
             TestFile file = new TestFile(2 * chunks);
             Prefetches prefetches = prefetches(threads, 4, NO_LIMIT))
        {
            for (int round = 0; round < 3; round++)
            {
                for (int i = 0; i < chunks; i++)
                    used.checkChunk(i);
            }

            // more than the cache takes, so that chunks leave it before they are read
            ask(prefetches, file.handle, 0, 2L * chunks * CHUNK);
            for (int i = 0; i < 2 * chunks; i++)
                file.checkChunk(i);
            for (int i = 0; i < chunks; i++)
                used.checkChunk(i);
            assertTrue(cache.weightedSize() <= cache.capacity());
            // chunks can still be loaded after they were read
            Awaitility.await().until(() -> {
                cache.clear();
                return prefetches.inFlight() == 0;
            });
        }
    }

    @Test
    public void testExecutorWithoutThreads() throws IOException
    {
        TestFile file = new TestFile(40);
        Prefetches prefetches = prefetches(task -> { throw new RejectedExecutionException(); }, 1, NO_LIMIT);
        prefetches.ask(file.handle, 0, 3 * CHUNK);
        prefetches.ask(file.handle, 30 * CHUNK, 31 * CHUNK);
        prefetches.start();
        assertEquals(0, prefetches.inFlight());
        assertEquals(0, pool.inFlight());
        file.checkChunk(0);
        file.close();
        assertFalse(file.channel.isOpen());
        prefetches.close();

        TestFile other = new TestFile(3);
        prefetches = prefetches(task -> { throw new OutOfMemoryError("no thread"); }, 1, NO_LIMIT);
        prefetches.ask(other.handle, 0, 3 * CHUNK);
        assertThrows(OutOfMemoryError.class, prefetches::start);
        assertEquals(0, pool.inFlight());
        other.close();
        assertFalse(other.channel.isOpen());
        prefetches.close();
    }

    /**
     * The request asks and ends while the threads are busy with others.
     */
    @Test
    public void testClosedRequestKeepsNoFileOpen() throws IOException
    {
        Queue<Runnable> tasks = new ArrayDeque<>();
        for (boolean isStarted : new boolean[]{ false, true })
        {
            TestFile file = new TestFile(100);
            Prefetches prefetches = prefetches(tasks::add, 2, NO_LIMIT);
            prefetches.ask(file.handle, 0, CHUNK);
            prefetches.ask(file.handle, 60 * CHUNK, 61 * CHUNK);
            if (isStarted)
                prefetches.start();
            assertEquals(2 * CHUNK, pool.inFlight());
            file.close();
            assertTrue(file.channel.isOpen());

            prefetches.close();
            prefetches.close();
            assertEquals(0, prefetches.available());
            assertEquals(CHUNK, prefetches.ask(file.handle, 0, CHUNK));
            prefetches.start();
            assertFalse(file.channel.isOpen());
            assertEquals(0, prefetches.inFlight());
            assertEquals(0, pool.inFlight());
            while (!tasks.isEmpty())
                tasks.remove().run();
            assertEquals(0, file.reads.get());
        }
    }

    @Test
    public void testFileIsClosedBeforeStart() throws IOException
    {
        TestFile file = new TestFile(3);
        try (Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
        {
            prefetches.ask(file.handle, 0, 3 * CHUNK);
            file.close();
            assertTrue(file.channel.isOpen());
            prefetches.start();
            assertEquals(1, file.reads.get());
            assertEquals(0, pool.inFlight());
            // nothing else needs it
            assertFalse(file.channel.isOpen());
        }
    }

    @Test
    public void testRanges() throws IOException
    {
        try (TestFile file = new TestFile(4);
             Prefetches prefetches = prefetches(Runnable::run, 1, 0))
        {
            // empty, turned round, and past the end
            assertEquals(100, prefetches.ask(file.handle, 100, 100));
            assertEquals(100, prefetches.ask(file.handle, 2 * CHUNK, 100));
            assertEquals(6 * CHUNK, prefetches.ask(file.handle, 4 * CHUNK + 1, 6 * CHUNK));
            // nothing can be asked for
            assertEquals(CHUNK + 1, prefetches.ask(file.handle, CHUNK + 1, 6 * CHUNK));
            assertEquals(0, prefetches.ask(file.handle, -5, 6 * CHUNK));
            prefetches.start();
            assertEquals(0, prefetches.inFlight());
            assertEquals(0, file.reads.get());
        }
    }

    @Test
    public void testChunkSizes() throws IOException
    {
        byte[] bytes = randomBytes(400_000);
        for (int chunkSize = CHUNK; chunkSize <= 65536; chunkSize *= 4)
        {
            int start = 2 * chunkSize + 100;
            for (SliceDescriptor slice : List.of(SliceDescriptor.NONE, new SliceDescriptor(start, start + 200_001, chunkSize)))
            {
                cache.clear();
                int end = (int) slice.dataEndOr(bytes.length);
                File path = createFile(Arrays.copyOfRange(bytes, (int) slice.sliceStart, end));
                try (FileHandle handle = new FileHandle.Builder(path).withChunkCache(cache).bufferSize(chunkSize).slice(slice).complete();
                     RandomAccessReader reader = handle.createReader();
                     Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
                {
                    assertEquals(bytes.length, prefetches.ask(handle, 0, bytes.length));
                    prefetches.start();
                    assertEquals(end, handle.rebuffererFactory().firstMissingChunk(slice.sliceStart, end));
                    byte[] read = new byte[end - (int) slice.dataStart];
                    reader.readFully(read);
                    assertArrayEquals(Arrays.copyOfRange(bytes, (int) slice.dataStart, end), read);
                    assertTrue(reader.isEOF());
                }
            }
        }
    }

    @Test
    public void testCompressedFile() throws IOException
    {
        byte[] bytes = randomBytes(100_000);
        // chunks that can be compressed, and others
        Arrays.fill(bytes, 0, 30_000, (byte) 7);
        for (int chunkSize = 1024; chunkSize <= 65536; chunkSize *= 4)
        {
            File path = FileUtils.createTempFile("prefetches", ".tmp");
            path.deleteOnExit();
            CompressionMetadata metadata;
            try (CompressedSequentialWriter writer = new CompressedSequentialWriter(path, new File(path.path() + ".metadata"), null, ChecksumType.CRC32,
                                                                                    SequentialWriterOption.DEFAULT, CompressionParams.lz4(chunkSize, chunkSize),
                                                                                    new MetadataCollector(new ClusteringComparator(BytesType.instance))))
            {
                writer.write(bytes);
                writer.sync();
                metadata = writer.open(0);
            }
            for (boolean mmapped : new boolean[]{ false, true })
            {
                cache.clear();
                try (FileHandle handle = new FileHandle.Builder(path).withChunkCache(cache).mmapped(mmapped).withCompressionMetadata(metadata).complete();
                     RandomAccessReader reader = handle.createReader();
                     Prefetches prefetches = prefetches(Runnable::run, 1, NO_LIMIT))
                {
                    ask(prefetches, handle, 0, bytes.length);
                    assertEquals(bytes.length, handle.rebuffererFactory().firstMissingChunk(0, bytes.length));
                    byte[] read = new byte[bytes.length];
                    reader.readFully(read);
                    assertArrayEquals(bytes, read);
                    assertEquals(0, prefetches.inFlight());
                }
            }
            metadata.close();
        }
    }

    @Test
    public void testFileIsForgottenDuringLoad() throws IOException
    {
        for (boolean isCleared : new boolean[]{ false, true })
        {
            TestFile file = new TestFile(3);
            Prefetches prefetches = prefetches(threads, 1, NO_LIMIT);
            file.hold();
            ask(prefetches, file.handle, 0, 3 * CHUNK);
            file.awaitReads(1);
            if (isCleared)
                cache.clear();
            else
                cache.invalidateFile(file.handle.file());
            file.close();
            prefetches.close();
            file.release();
            Awaitility.await().until(() -> !file.channel.isOpen());
            cache.clear();
            assertEquals(0, cache.size());
            assertEquals(0, pool.inFlight());
        }
        assertEquals(0, BufferPools.forChunkCache().usedSizeInBytes());
    }

    /**
     * What a load for the file before gives late isn't taken for a part of the new one.
     */
    @Test
    public void testNameIsGivenToAnotherFileDuringLoad() throws IOException
    {
        try (TestFile before = new TestFile(3);
             Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
        {
            before.hold();
            ask(prefetches, before.handle, 0, 3 * CHUNK);
            before.awaitReads(1);

            File name = before.handle.file();
            byte[] bytes = randomBytes(3 * CHUNK);
            Files.delete(name.toPath());
            Files.write(name.toPath(), bytes);
            cache.invalidateFile(name);
            try (FileHandle after = new FileHandle.Builder(name).withChunkCache(cache).complete();
                 RandomAccessReader reader = after.createReader())
            {
                byte[] read = new byte[CHUNK];
                reader.readFully(read);
                assertArrayEquals(Arrays.copyOf(bytes, CHUNK), read);

                before.release();
                Awaitility.await().until(() -> before.handle.rebuffererFactory().isLoaded(2 * CHUNK));
                assertFalse(after.rebuffererFactory().isLoaded(2 * CHUNK));
                read = new byte[bytes.length];
                reader.seek(0);
                reader.readFully(read);
                assertArrayEquals(bytes, read);
            }
            for (int i = 0; i < 3; i++)
                before.checkChunk(i);
            assertEquals(1, before.reads.get());
        }
    }

    @Test
    public void testManyRequestsInSmallCache() throws Exception
    {
        long share = cache.capacity() / 8;
        PrefetchPool shared = new PrefetchPool(threads, 4, share);
        List<Future<?>> requests = new ArrayList<>();
        ExecutorService requestThreads = Executors.newFixedThreadPool(16);
        try (TestFile file = new TestFile(16 * 16))
        {
            for (int i = 0; i < 16; i++)
            {
                int first = 16 * i;
                requests.add(requestThreads.submit(() -> {
                    try (Prefetches prefetches = new Prefetches(shared, 2, cache.capacity() / 64))
                    {
                        long to = (first + 16) * CHUNK;
                        for (int chunk = first; chunk < first + 16; chunk++)
                        {
                            prefetches.ask(file.handle, chunk * CHUNK, to);
                            prefetches.start();
                            assertTrue(shared.inFlight() <= share + 16 * CHUNK);
                            file.checkChunk(chunk);
                        }
                    }
                }));
            }
            for (Future<?> request : requests)
                request.get();
            Awaitility.await().until(() -> shared.inFlight() == 0);

            // one request has it all, so another one reads without asking
            try (Prefetches all = new Prefetches(shared, 1, NO_LIMIT);
                 Prefetches other = new Prefetches(shared, 1, NO_LIMIT);
                 TestFile large = new TestFile(200))
            {
                assertEquals(share, all.ask(large.handle, 0, 200 * CHUNK));
                assertEquals(100 * CHUNK, other.ask(large.handle, 100 * CHUNK, 200 * CHUNK));
                other.start();
                assertEquals(0, large.reads.get());
                large.checkChunk(100);
            }
            assertEquals(0, shared.inFlight());
        }
        finally
        {
            requestThreads.shutdown();
        }
    }

    @Test
    public void testFilesWithoutTheCache() throws IOException
    {
        File path = createFile(3);
        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (FileHandle handle = new FileHandle.Builder(path).mmapped(mmapped).complete();
                 RandomAccessReader reader = handle.createReader();
                 Prefetches prefetches = prefetches(Runnable::run, 1, 0))
            {
                assertEquals(100 * CHUNK, prefetches.ask(handle, 10, 100 * CHUNK));
                prefetches.start();
                assertEquals(0, prefetches.inFlight());
                assertTrue(handle.rebuffererFactory().isLoaded(2 * CHUNK));
                reader.seek(2 * CHUNK);
                assertEquals(valueOf(2), reader.readByte());
            }
        }
    }

    @Test
    public void testRequestsTakeTurns() throws IOException
    {
        Queue<Runnable> tasks = new ArrayDeque<>();
        PrefetchPool shared = new PrefetchPool(tasks::add, 1, NO_LIMIT);
        try (TestFile large = new TestFile(160);
             TestFile small = new TestFile(1);
             Prefetches first = new Prefetches(shared, 1, NO_LIMIT);
             Prefetches second = new Prefetches(shared, 1, NO_LIMIT))
        {
            for (int i = 0; i < 160; i += 16)
                first.ask(large.handle, i * CHUNK, (i + 1) * CHUNK);
            first.start();
            ask(second, small.handle, 0, CHUNK);
            large.onRead = () -> assertTrue(large.reads.get() < 3 || small.reads.get() == 1);
            tasks.remove().run();
            assertEquals(10, large.reads.get());
            assertEquals(1, small.reads.get());
        }
    }

    @Test
    public void testErrorInTheOnlyThread() throws IOException
    {
        Queue<Runnable> tasks = new ArrayDeque<>();
        PrefetchPool shared = new PrefetchPool(tasks::add, 1, NO_LIMIT);
        try (TestFile other = new TestFile(1);
             Prefetches others = new Prefetches(shared, 1, NO_LIMIT))
        {
            // ChannelProxy wraps errors from the channel in FSReadError.
            cache.intercept(factory -> cache.wrap(new SimpleChunkReader(factory.channel(), CHUNK, BufferType.OFF_HEAP, CHUNK)
            {
                @Override
                public boolean readChunk(long position, ByteBuffer buffer)
                {
                    throw new InternalError("failed read");
                }
            }));
            try (TestFile file = new TestFile(1);
                 Prefetches prefetches = new Prefetches(shared, 1, NO_LIMIT))
            {
                ask(prefetches, file.handle, 0, CHUNK);
                ask(others, other.handle, 0, CHUNK);
                assertThrows(InternalError.class, tasks.remove()::run);
                assertEquals(0, shared.inFlight());
                assertFalse(file.handle.rebuffererFactory().isLoaded(0));
            }

            ask(others, other.handle, 0, CHUNK);
            tasks.remove().run();
            assertEquals(1, other.reads.get());
        }
    }

    @Test
    public void testShutdownDropsQueuedLoads() throws IOException
    {
        TestFile file = new TestFile(160);
        try (Prefetches prefetches = prefetches(threads, 1, NO_LIMIT))
        {
            file.hold();
            for (int i = 0; i < 160; i += 16)
                prefetches.ask(file.handle, i * CHUNK, (i + 1) * CHUNK);
            prefetches.start();
            file.awaitReads(1);
            pool.shutdown();
            file.release();
            file.close();
            Awaitility.await().until(() -> !file.channel.isOpen());
            assertEquals(1, file.reads.get());
        }

        try (TestFile other = new TestFile(1);
             Prefetches prefetches = new Prefetches(pool, 1, NO_LIMIT))
        {
            ask(prefetches, other.handle, 0, CHUNK);
            assertEquals(0, prefetches.inFlight());
        }
    }

    /**
     * @return a reader that waits for a load that runs
     */
    private static CompletableFuture<Void> waitingReader(TestFile file, int chunk)
    {
        CompletableFuture<Void> result = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try
            {
                file.checkChunk(chunk);
                result.complete(null);
            }
            catch (Throwable t)
            {
                result.completeExceptionally(t);
            }
        });
        thread.start();
        Awaitility.await().until(() -> thread.getState() == Thread.State.TIMED_WAITING);
        return result;
    }

    /**
     * @return a request that can load so many bytes at once, and loads them in the thread that starts it
     */
    public static Prefetches limitedTo(long maxInFlight)
    {
        return new Prefetches(new PrefetchPool(Runnable::run, 1, NO_LIMIT), 1, maxInFlight);
    }

    private Prefetches prefetches(Executor executor, int maxRunning, long maxInFlight)
    {
        pool = new PrefetchPool(executor, 4, NO_LIMIT);
        return new Prefetches(pool, maxRunning, maxInFlight);
    }

    private static void ask(Prefetches prefetches, FileHandle file, long from, long to)
    {
        prefetches.ask(file, from, to);
        prefetches.start();
    }

    private static byte valueOf(int chunk)
    {
        return (byte) (chunk * 31 + 1);
    }

    private static byte[] randomBytes(int length)
    {
        byte[] bytes = new byte[length];
        new Random(length).nextBytes(bytes);
        return bytes;
    }

    private static File createFile(byte[] bytes) throws IOException
    {
        File path = FileUtils.createTempFile("prefetches", ".tmp");
        path.deleteOnExit();
        Files.write(path.toPath(), bytes);
        return path;
    }

    private static File createFile(int chunks) throws IOException
    {
        File file = FileUtils.createTempFile("prefetches", ".tmp");
        file.deleteOnExit();
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            byte[] bytes = new byte[CHUNK];
            for (int i = 0; i < chunks; i++)
            {
                Arrays.fill(bytes, valueOf(i));
                writer.write(bytes);
            }
            writer.sync();
        }
        return file;
    }

    /**
     * A cached file whose reads are counted, and can be held or fail.
     */
    private class TestFile implements AutoCloseable
    {
        final FileChannel channel;
        final FileHandle handle;
        final AtomicInteger reads = new AtomicInteger();
        volatile RuntimeException error;
        volatile boolean failsOnlyTogether;
        volatile boolean failsToClose;
        volatile Runnable onRead = () -> {};
        private volatile CountDownLatch gate = new CountDownLatch(0);

        TestFile(int chunks) throws IOException
        {
            File file = createFile(chunks);
            channel = new ForwardingFileChannel(FileChannel.open(file.toPath()))
            {
                @Override
                public int read(ByteBuffer buffer, long position) throws IOException
                {
                    reads.incrementAndGet();
                    onRead.run();
                    try
                    {
                        assertTrue(gate.await(1, TimeUnit.MINUTES));
                    }
                    catch (InterruptedException e)
                    {
                        throw new AssertionError(e);
                    }
                    if (error != null && (!failsOnlyTogether || buffer.remaining() > CHUNK))
                        throw error;
                    return super.read(buffer, position);
                }

                @Override
                protected void implCloseChannel() throws IOException
                {
                    super.implCloseChannel();
                    if (failsToClose)
                        throw new IOException("Failed to close");
                }
            };
            handle = new FileHandle.Builder(file).withChunkCache(cache).complete(f -> new ChannelProxy(f, channel));
        }

        void hold()
        {
            gate = new CountDownLatch(1);
        }

        void release()
        {
            gate.countDown();
        }

        void awaitReads(int count)
        {
            Awaitility.await().until(() -> reads.get() == count);
        }

        void checkChunk(int chunk)
        {
            try (RandomAccessReader reader = handle.createReader((long) chunk * CHUNK))
            {
                for (int i = 0; i < CHUNK; i++)
                    assertEquals(valueOf(chunk), reader.readByte());
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void close()
        {
            handle.close();
        }
    }
}
