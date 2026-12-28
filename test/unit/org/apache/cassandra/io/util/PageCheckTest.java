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
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_STORAGE_PROVIDER;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

@RunWith(Parameterized.class)
public class PageCheckTest
{
    private static final int PAGE = PageAware.PAGE_SIZE;
    private static final int LENGTH = 300 * PAGE + 1234;

    @Parameterized.Parameter
    public boolean isMapped;

    @Parameterized.Parameter(1)
    public boolean isCached;

    @Parameterized.Parameter(2)
    public int chunkSize;

    @Parameterized.Parameters(name = "mapped: {0}, cached: {1}, chunk: {2}")
    public static Object[][] modes()
    {
        return new Object[][]{ { true, false, PAGE }, { false, true, PAGE }, { false, true, 16 * PAGE }, { false, false, PAGE }, { false, false, 16 * PAGE } };
    }

    private final Random random = new Random(7);
    private final byte[] data = new byte[LENGTH];
    private final AtomicInteger compared = new AtomicInteger();
    private File path;
    private ChunkCache cache;

    /**
     * Counts how often the local copies of a file were dropped.
     */
    public static class CountingStorageProvider extends StorageProvider.DefaultProvider
    {
        private static final AtomicInteger invalidations = new AtomicInteger();

        @Override
        public void invalidateFileSystemCache(File file)
        {
            invalidations.incrementAndGet();
            super.invalidateFileSystemCache(file);
        }
    }

    @BeforeClass
    public static void setUpClass()
    {
        CUSTOM_STORAGE_PROVIDER.setString(CountingStorageProvider.class.getName());
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void write() throws IOException
    {
        random.nextBytes(data);
        path = FileUtils.createTempFile("pages", "db");
        Files.write(path.toPath(), data);
        cache = isCached ? new ChunkCache(BufferPools.forChunkCache(), ChunkCache.RESERVED_POOL_SPACE_IN_MiB + 1, ChunkCacheMetrics::create) : null;
    }

    @After
    public void closeCache()
    {
        if (cache != null)
            cache.close();
    }

    private static int checksum(ByteBuffer bytes)
    {
        CRC32 checksum = new CRC32();
        checksum.update(bytes);
        return (int) checksum.getValue();
    }

    private final class Check implements PageCheck
    {
        private final int[] checksums = new int[LENGTH / PAGE + 1];
        /** The parts whose checksums were asked for. */
        private final List<String> asked = new ArrayList<>();

        private Check()
        {
            for (int page = 0; page < checksums.length; page++)
                checksums[page] = checksum(ByteBuffer.wrap(data, page * PAGE, Math.min(PAGE, LENGTH - page * PAGE)));
        }

        @Override
        public boolean fits(long position, ByteBuffer pages)
        {
            assertEquals(0, position % PAGE);
            for (int from = 0; from < pages.limit(); from += PAGE)
            {
                ByteBuffer page = pages.duplicate();
                page.limit(Math.min(from + PAGE, pages.limit())).position(from);
                compared.incrementAndGet();
                if (checksum(page) != checksums[(int) (position + from) / PAGE])
                    return false;
            }
            return true;
        }

        @Override
        public CorruptSSTableException damaged(long position)
        {
            return new CorruptSSTableException(new IOException("at " + position), path);
        }

        @Override
        public void ask(Prefetches prefetches, FileHandle file, long from, long to)
        {
            assertEquals(isMapped, prefetches == null && file == null);
            asked.add(from + "-" + to);
        }
    }

    private FileHandle.Builder builder()
    {
        return new FileHandle.Builder(path).mmapped(isMapped).withChunkCache(cache).bufferSize(chunkSize).comparePages(new Check());
    }

    private void assertRead(RandomAccessReader reader, int from, int bytes) throws IOException
    {
        byte[] read = new byte[bytes];
        reader.seek(from);
        reader.readFully(read);
        assertArrayEquals("" + from, Arrays.copyOfRange(data, from, from + bytes), read);
    }

    private static byte readByteAt(RandomAccessReader reader, int position) throws IOException
    {
        reader.seek(position);
        return reader.readByte();
    }

    @Test
    public void testReads() throws Exception
    {
        ExecutorService threads = Executors.newFixedThreadPool(8);
        try (FileHandle file = builder().complete())
        {
            List<Future<?>> reads = new ArrayList<>();
            for (int i = 0; i < 8; i++)
            {
                Random ofThread = new Random(i);
                reads.add(threads.submit(() -> {
                    try (RandomAccessReader reader = file.createReader())
                    {
                        for (int j = 0; j < 2000; j++)
                        {
                            int from = ofThread.nextInt(LENGTH);
                            assertRead(reader, from, 1 + ofThread.nextInt(Math.min(3 * PAGE, LENGTH - from)));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> read : reads)
                read.get();
            try (RandomAccessReader reader = file.createReaderForScan())
            {
                assertRead(reader, 0, LENGTH);
            }
        }
        finally
        {
            threads.shutdown();
        }
    }

    @Test
    public void testDamagedPages() throws Exception
    {
        for (int i = 0; i < 50; i++)
        {
            int bit = random.nextInt(LENGTH * Byte.SIZE);
            int at = bit / Byte.SIZE;
            byte[] damaged = data.clone();
            damaged[at] ^= 1 << bit % Byte.SIZE;
            Files.write(path.toPath(), damaged);
            if (isCached)
                cache.invalidateFile(path);
            try (FileHandle file = builder().complete(); RandomAccessReader reader = file.createReader(); RandomAccessReader scan = file.createReaderForScan())
            {
                for (RandomAccessReader of : List.of(reader, scan, reader))
                {
                    assertThatThrownBy(() -> assertRead(of, at / PAGE * PAGE, 1)).as("byte %d", at).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(path.name());
                    int other = (at + LENGTH / 2) % LENGTH;
                    assertRead(of, other, 1);
                    int start = at / chunkSize * chunkSize;
                    if (start > 0)
                        assertRead(of, start - 1, 1);
                    if (start + chunkSize < LENGTH)
                        assertRead(of, start + chunkSize, 1);
                }
            }
        }
    }

    @Test
    public void testChunksLoadedAhead() throws Exception
    {
        assumeTrue(isCached);
        try (FileHandle file = builder().complete();
             RandomAccessReader reader = file.createReader();
             Prefetches prefetches = new Prefetches(new PrefetchPool(Runnable::run, 1, Long.MAX_VALUE), 1, Long.MAX_VALUE))
        {
            // as much as fits into the cache, and the incomplete last chunk
            int end = 128 * PAGE;
            int last = LENGTH / chunkSize * chunkSize;
            prefetches.ask(file, 0, end);
            prefetches.ask(file, last, LENGTH);
            prefetches.start();
            int pages = compared.get();
            assertEquals((end + LENGTH - last) / PAGE + 1, pages);
            Rebufferer chunks = file.instantiateRebufferer(null, ReadPattern.RANDOM);
            for (int from = 0; from < LENGTH; from = from + chunkSize == end ? last : from + chunkSize)
            {
                Rebufferer.BufferHolder chunk = chunks.rebufferIfLoaded(from);
                assertTrue(chunk.isCrcVerified());
                chunk.release();
            }
            chunks.closeReader();
            assertRead(reader, 0, end);
            assertRead(reader, last, LENGTH - last);
            assertEquals(pages, compared.get());
        }
    }

    /**
     * The checksums of all that a reader needs next can be loaded together with it, unless it's there already.
     */
    @Test
    public void testChecksumsAreAskedFor() throws Exception
    {
        Check check = new Check();
        try (FileHandle file = builder().comparePages(check).complete(); RandomAccessReader reader = file.createReader())
        {
            if (isMapped)
            {
                file.rebuffererFactory().willNeed(PAGE + 1, LENGTH + PAGE);
                file.rebuffererFactory().willNeed(LENGTH, LENGTH + PAGE);
                file.rebuffererFactory().willNeed(PAGE, PAGE);
                assertEquals(List.of(PAGE + 1 + "-" + LENGTH), check.asked);
                assertEquals(0, compared.get());
            }
            else if (isCached)
            {
                // not if the request can't load the pages themselves
                try (Prefetches prefetches = new Prefetches(new PrefetchPool(Runnable::run, 1, Long.MAX_VALUE), 1, chunkSize - 1))
                {
                    prefetches.ask(file, 0, chunkSize);
                    assertEquals(List.of(), check.asked);
                }
                try (Prefetches prefetches = new Prefetches(new PrefetchPool(Runnable::run, 1, Long.MAX_VALUE), 1, Long.MAX_VALUE))
                {
                    assertRead(reader, 0, 1);
                    prefetches.ask(file, 0, 3 * chunkSize);
                    prefetches.start();
                    prefetches.ask(file, 0, 3 * chunkSize);
                    assertEquals(List.of(chunkSize + "-" + 3 * chunkSize), check.asked);
                }
            }
            assertSame(check, file.rebuffererFactory().pageCheck());
            assertRead(reader, 0, 4 * PAGE);
        }
    }

    @Test
    public void testDamagedPageBetweenChunksLoadedAhead() throws Exception
    {
        // larger chunks aren't read together with one between them
        assumeTrue(isCached && chunkSize == PAGE);
        data[chunkSize + 1] ^= 1;
        Files.write(path.toPath(), data);
        data[chunkSize + 1] ^= 1;
        try (FileHandle file = builder().complete();
             RandomAccessReader reader = file.createReader();
             Prefetches prefetches = new Prefetches(new PrefetchPool(Runnable::run, 1, Long.MAX_VALUE), 1, Long.MAX_VALUE))
        {
            prefetches.ask(file, 0, 1);
            prefetches.ask(file, 2 * chunkSize, 2 * chunkSize + 1);
            prefetches.start();
            assertFalse(file.rebuffererFactory().isLoaded(0));
            assertFalse(file.rebuffererFactory().isLoaded(2 * chunkSize));
            assertRead(reader, 0, chunkSize);
            assertRead(reader, 2 * chunkSize, chunkSize);
            assertThatThrownBy(() -> assertRead(reader, chunkSize, 1)).isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testDamagedTransferIsReadAgain() throws Exception
    {
        assumeFalse(isMapped);
        AtomicInteger reads = new AtomicInteger();
        FileChannel channel = spy(FileChannel.open(path.toPath()));
        doAnswer(read -> {
            ByteBuffer buffer = read.getArgument(0);
            int start = buffer.position();
            Object bytes = read.callRealMethod();
            if (reads.incrementAndGet() == 1)
                buffer.put(start, (byte) ~buffer.get(start));
            return bytes;
        }).when(channel).read(any(ByteBuffer.class), anyLong());
        try (FileHandle file = builder().complete(of -> new ChannelProxy(of, channel)); RandomAccessReader reader = file.createReader())
        {
            assertRead(reader, 0, 100);
            assertTrue(reads.get() > 1);
        }
    }

    /**
     * A local copy of the file stays damaged until it is dropped.
     */
    @Test
    public void testDamagedLocalCopyIsDroppedBeforeReadingAgain() throws Exception
    {
        assumeFalse(isMapped);
        int invalidations = CountingStorageProvider.invalidations.get();
        FileChannel channel = spy(FileChannel.open(path.toPath()));
        doAnswer(read -> {
            ByteBuffer buffer = read.getArgument(0);
            int start = buffer.position();
            Object bytes = read.callRealMethod();
            if (CountingStorageProvider.invalidations.get() == invalidations)
                buffer.put(start, (byte) ~buffer.get(start));
            return bytes;
        }).when(channel).read(any(ByteBuffer.class), anyLong());
        try (FileHandle file = builder().complete(of -> new ChannelProxy(of, channel)); RandomAccessReader reader = file.createReader())
        {
            assertRead(reader, 0, 100);
        }
    }

    @Test
    public void testPagesCachedWithoutCheckAreCompared() throws Exception
    {
        assumeTrue(isCached);
        byte[] damaged = data.clone();
        damaged[10] ^= 1;
        Files.write(path.toPath(), damaged);
        try (FileHandle unchecked = new FileHandle.Builder(path).withChunkCache(cache).bufferSize(chunkSize).complete();
             RandomAccessReader reader = unchecked.createReader())
        {
            assertEquals(damaged[10], readByteAt(reader, 10));
            try (FileHandle file = builder().complete(); RandomAccessReader checked = file.createReader())
            {
                assertThatThrownBy(() -> readByteAt(checked, 10)).isInstanceOf(CorruptSSTableException.class);
            }
        }
    }

    /**
     * Asking for the length or opening the file at the first read fails as on a remote storage.
     */
    @Test
    public void testFileThatIsOpenedAtTheFirstRead() throws Exception
    {
        assumeFalse(isMapped);
        FileChannel channel = spy(FileChannel.open(path.toPath()));
        doThrow(new NoSuchFileException(path.path())).when(channel).size();
        try (FileHandle file = builder().withLengthOverride(LENGTH).complete(of -> new ChannelProxy(of, channel)); RandomAccessReader reader = file.createReader())
        {
            assertEquals(LENGTH, file.dataLength());
            assertRead(reader, LENGTH - 100, 100);
            doThrow(new NoSuchFileException(path.path())).when(channel).read(any(ByteBuffer.class), anyLong());
            assertThatThrownBy(() -> assertRead(reader, 0, 100)).isInstanceOf(CorruptSSTableException.class);
            doThrow(new IOException("no answer")).when(channel).read(any(ByteBuffer.class), anyLong());
            assertThatThrownBy(() -> assertRead(reader, 0, 100)).isInstanceOf(FSReadError.class);
        }
    }

    @Test
    public void testShortFile() throws Exception
    {
        assumeFalse(isMapped);
        try (FileHandle file = builder().complete(); RandomAccessReader reader = file.createReader())
        {
            assertRead(reader, 0, 100);
            Files.write(path.toPath(), Arrays.copyOf(data, LENGTH - 10));
            assertThatThrownBy(() -> assertRead(reader, LENGTH - 100, 10)).isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testMappedPagesAreComparedOnce() throws Exception
    {
        assumeTrue(isMapped);
        try (FileHandle file = builder().complete())
        {
            Rebufferer.BufferHolder page = file.instantiateRebufferer(null, ReadPattern.RANDOM).rebufferIfLoaded(0);
            assertTrue(page.isCrcVerified());
            page.release();
            assertEquals(1, compared.get());
            for (int i = 0; i < 3; i++)
            {
                try (RandomAccessReader reader = file.createReader())
                {
                    assertRead(reader, 70 * PAGE, 10 * PAGE);
                    // not from the page before, which nobody has compared
                    reader.seek(69 * PAGE);
                    assertEquals(data[69 * PAGE], reader.readByte());
                    assertRead(reader, 0, 1);
                }
            }
            assertEquals(12, compared.get());
        }
    }

    @Test
    public void testMappedRunOfPagesIsComparedOnce() throws Exception
    {
        assumeTrue(isMapped);
        try (FileHandle file = builder().complete())
        {
            for (int i = 0; i < 2; i++)
            {
                try (RandomAccessReader reader = file.createReader())
                {
                    assertRead(reader, 64 * PAGE, 64 * PAGE);
                    assertRead(reader, 100 * PAGE + 17, 28 * PAGE - 17);
                }
                assertEquals(64, compared.get());
            }
        }
    }
}
