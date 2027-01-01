/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.hints;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.zip.CRC32;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.HintsServiceMetrics;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(BMUnitRunner.class)
public class HintsWriteExecutorTest
{
    private static final long BASE_TIMESTAMP = System.currentTimeMillis();

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
        HintsBufferTest.defineSchema();
    }

    /**
     * The write buffer is direct memory, and the hints service is shut down and started again within one process by
     * the in-JVM test framework, so every shutdown that keeps the buffer costs another {@code WRITE_BUFFER_SIZE}.
     */
    @Test
    public void testShutdownReleasesTheWriteBuffer() throws IOException
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());

        long before = directMemoryUsed();
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        long allocated = directMemoryUsed() - before;
        assertTrue("Expected at least " + HintsWriteExecutor.WRITE_BUFFER_SIZE + " bytes of direct memory, got " + allocated,
                   allocated >= HintsWriteExecutor.WRITE_BUFFER_SIZE);

        executor.shutdownBlocking();
        long retained = directMemoryUsed() - before;
        assertTrue("Expected the write buffer to be released, " + retained + " bytes of direct memory are still held",
                   retained < HintsWriteExecutor.WRITE_BUFFER_SIZE);
    }

    @Test
    public void testFlushAfterFailedClose() throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(1024, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());
        writeAndFlush(executor, pool, store, 0);

        assertTrue(directory.toJavaIOFile().setWritable(false));
        try
        {
            Assume.assumeFalse(directory.toJavaIOFile().canWrite());
            assertThatThrownBy(() -> executor.closeWriter(store).get()).hasCauseInstanceOf(FSWriteError.class);
        }
        finally
        {
            assertTrue(directory.toJavaIOFile().setWritable(true));
        }

        writeAndFlush(executor, pool, store, 1);
        executor.closeWriter(store).get();
        executor.shutdownBlocking();
        assertHints(directory, store.poll(), 0);
        assertHints(directory, store.poll(), 1);
    }

    @Test
    @BMRule(name = "Write half of the second and third buffer",
            targetClass = "HintsWriter",
            targetMethod = "writeBuffer(ByteBuffer)",
            condition = "incrementCounter(\"plain writes\") > 1 AND readCounter(\"plain writes\") < 4",
            action = "org.apache.cassandra.hints.HintsWriteExecutorTest.writeHalf($0.channel, $1); throw new java.io.IOException(\"No space left on device\")")
    public void testFlushAfterPartialWrite() throws Exception
    {
        testFlushAfterPartialWrite(ImmutableMap.of());
    }

    @Test
    @BMRule(name = "Write half of the second and third buffer of compressed hints",
            targetClass = "HintsWriter",
            targetMethod = "writeBuffer(ByteBuffer)",
            condition = "incrementCounter(\"compressed writes\") > 1 AND readCounter(\"compressed writes\") < 4",
            action = "org.apache.cassandra.hints.HintsWriteExecutorTest.writeHalf($0.channel, $1); throw new java.io.IOException(\"No space left on device\")")
    public void testFlushAfterPartialCompressedWrite() throws Exception
    {
        testFlushAfterPartialWrite(ImmutableMap.of(HintsDescriptor.COMPRESSION, ImmutableMap.of(ParameterizedClass.CLASS_NAME, LZ4Compressor.class.getSimpleName())));
    }

    private void testFlushAfterPartialWrite(ImmutableMap<String, Object> writerParams) throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, writerParams);
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(1024, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());

        writeAndFlush(executor, pool, store, 0);
        assertThatThrownBy(() -> writeAndFlush(executor, pool, store, 1)).hasCauseInstanceOf(FSWriteError.class);
        assertThatThrownBy(() -> writeAndFlush(executor, pool, store, 2)).hasCauseInstanceOf(FSWriteError.class);
        writeAndFlush(executor, pool, store, 3);
        executor.closeWriter(store).get();
        executor.shutdownBlocking();

        assertHints(directory, store.poll(), 0);
        assertHints(directory, store.poll());
        assertHints(directory, store.poll(), 3);
    }

    @Test
    @BMRule(name = "Write half of the first buffer",
            targetClass = "HintsWriter",
            targetMethod = "writeBuffer(ByteBuffer)",
            condition = "incrementCounter(\"session writes\") == 1",
            action = "org.apache.cassandra.hints.HintsWriteExecutorTest.writeHalf($0.channel, $1); throw new java.io.IOException(\"No space left on device\")")
    public void testNothingIsWrittenAfterFailedAppend() throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsDescriptor descriptor = new HintsDescriptor(UUID.randomUUID(), BASE_TIMESTAMP);
        Hint hint = HintsBufferTest.createHint(0, BASE_TIMESTAMP);
        int size = (int) Hint.serializer.serializedSize(hint, descriptor.messagingVersion()) + HintsBuffer.ENTRY_OVERHEAD_SIZE;
        try (HintsWriter writer = HintsWriter.create(directory, descriptor))
        {
            long start = writer.getFile().length();
            assertThatThrownBy(() -> {
                try (HintsWriter.Session session = writer.newSession(ByteBuffer.allocate(size)))
                {
                    session.append(hint);
                    session.append(hint);
                }
            }).isInstanceOf(IOException.class);
            assertEquals(start + size / 2, writer.getFile().length());
            assertEquals(start, descriptor.hintsFileSize(directory));
        }
    }

    @Test
    @BMRule(name = "Fail the first sync",
            targetClass = "HintsWriter",
            targetMethod = "fsync()",
            condition = "NOT flagged(\"failed\")",
            action = "flag(\"failed\"); throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"Input/output error\"))")
    public void testFlushAfterFailedSync() throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(1024, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());
        writeAndFlush(executor, pool, store, 0);
        assertThatThrownBy(() -> executor.fsyncWritersBlockingly(ImmutableList.of(store))).isInstanceOf(RuntimeException.class);

        writeAndFlush(executor, pool, store, 1);
        executor.closeWriter(store).get();
        executor.shutdownBlocking();
        assertHints(directory, store.poll(), 0);
        assertHints(directory, store.poll(), 1);
    }

    @Test
    @BMRule(name = "Fail to write the descriptor",
            targetClass = "HintsDescriptor",
            targetMethod = "serialize",
            action = "throw new java.io.IOException(\"No space left on device\")")
    public void testFailedOpenLeavesNoFile() throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(1024, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());

        assertThatThrownBy(() -> writeAndFlush(executor, pool, store, 0)).hasCauseInstanceOf(FSWriteError.class);
        executor.shutdownBlocking();
        assertEquals(0, directory.toJavaIOFile().list().length);
    }

    @Test
    public void testShortWrite() throws IOException
    {
        ByteArrayOutputStream written = new ByteArrayOutputStream();
        FileChannel channel = mock(FileChannel.class);
        when(channel.write(any(ByteBuffer.class))).thenAnswer(invocation -> {
            written.write(invocation.<ByteBuffer>getArgument(0).get());
            return 1;
        });
        byte[] bytes = { 1, 2, 3, 4, 5 };
        new HintsWriter(null, null, null, channel, -1, new CRC32()).writeBuffer(ByteBuffer.wrap(bytes));
        assertArrayEquals(bytes, written.toByteArray());
    }

    @Test
    public void testHintsOnDiskAfterFailedStatisticsWrite() throws Exception
    {
        File directory = new File(temporaryFolder.newFolder().toPath());
        HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(1024, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());
        long hintsOnDisk = HintsServiceMetrics.hintsOnDisk.getCount();
        // the statistics can't be written to a directory
        assertTrue(new File(directory, store.getOrOpenWriter().descriptor().statisticsFileName()).tryCreateDirectory());

        assertThatThrownBy(() -> writeAndFlush(executor, pool, store, 0)).hasCauseInstanceOf(FSWriteError.class);
        executor.shutdownBlocking();

        assertEquals(hintsOnDisk + 1, HintsServiceMetrics.hintsOnDisk.getCount());
        store.delete(store.poll());
        assertEquals(hintsOnDisk, HintsServiceMetrics.hintsOnDisk.getCount());
    }

    @SuppressWarnings("unused") // called by Byteman
    public static void writeHalf(FileChannel channel, ByteBuffer buffer) throws IOException
    {
        ByteBuffer half = buffer.duplicate();
        half.limit(half.position() + half.remaining() / 2);
        channel.write(half);
        buffer.position(half.position());
    }

    private static void writeAndFlush(HintsWriteExecutor executor, HintsBufferPool pool, HintsStore store, int idx) throws Exception
    {
        pool.write(ImmutableList.of(store.hostId), HintsBufferTest.createHint(idx, BASE_TIMESTAMP));
        executor.flushBufferPool(pool, ImmutableList.of(store)).get();
    }

    private static void assertHints(File directory, HintsDescriptor descriptor, int... expected)
    {
        List<Hint> hints = new ArrayList<>();
        try (HintsReader reader = HintsReader.open(descriptor.file(directory)))
        {
            reader.forEach(page -> page.hintsIterator().forEachRemaining(hints::add));
        }
        assertEquals(expected.length, hints.size());
        for (int i = 0; i < expected.length; i++)
            HintsTestUtil.assertHintsEqual(HintsBufferTest.createHint(expected[i], BASE_TIMESTAMP), hints.get(i));
    }

    @Test
    public void testFlushOfStoresWritesHintsOfTheReplacedBuffer() throws Exception
    {
        HintsCatalog catalog = HintsCatalog.load(new File(temporaryFolder.newFolder().toPath()), ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(256, executor::flushBuffer);
        HintsBufferPool otherPool = new HintsBufferPool(256, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());
        HintsBuffer first = pool.currentBuffer();
        pool.write(ImmutableList.of(store.hostId), HintsBufferTest.createHint(0, 0));

        // buffers with a pending write hold up the tasks behind them
        HintsBuffer blockedBefore = HintsBuffer.create(256);
        HintsBuffer blockedAfter = HintsBuffer.create(256);
        HintsBuffer.Allocation pendingBefore = blockedBefore.allocate(1);
        HintsBuffer.Allocation pendingAfter = blockedAfter.allocate(1);
        executor.flushBuffer(blockedBefore, otherPool);
        Future<?> flush = executor.flushBufferPool(pool, ImmutableList.of(store));
        executor.flushBuffer(blockedAfter, otherPool);
        while (pool.currentBuffer() == first)
            pool.write(ImmutableList.of(UUID.randomUUID()), HintsBufferTest.createHint(0, 0));

        pendingBefore.close();
        flush.get();
        boolean written = store.isWriting();
        pendingAfter.close();
        executor.shutdownBlocking();

        assertTrue(written);
    }

    private static long directMemoryUsed()
    {
        for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class))
            if (pool.getName().equals("direct"))
                return pool.getMemoryUsed();

        throw new AssertionError("The JVM reports no direct buffer pool");
    }
}
