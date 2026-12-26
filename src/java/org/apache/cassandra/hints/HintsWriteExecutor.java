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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;
import org.apache.cassandra.utils.memory.MemoryUtil;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * A single threaded executor that exclusively writes all the hints and otherwise manipulate the writers.
 *
 * Flushing demultiplexes the provided {@link HintsBuffer} and sequentially writes to each {@link HintsWriter},
 * using the same shared write buffer. In the near future, when CASSANDRA-9428 (compression) is implemented,
 * will also share a compression buffer.
 */
final class HintsWriteExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(HintsWriteExecutor.class);

    static final int WRITE_BUFFER_SIZE = 256 << 10;

    private final HintsCatalog catalog;
    private final ByteBuffer writeBuffer;
    private final ExecutorPlus executor;
    private final AtomicLong failedTasks = new AtomicLong();

    HintsWriteExecutor(HintsCatalog catalog)
    {
        this.catalog = catalog;

        writeBuffer = ByteBuffer.allocateDirect(WRITE_BUFFER_SIZE);
        executor = executorFactory().sequential("HintsWriteExecutor");
    }

    /*
     * Should be very fast (worst case scenario - write a few 10s of mebibytes to disk).
     */
    void shutdownBlocking()
    {
        executor.shutdown();
        boolean terminated;
        try
        {
            terminated = executor.awaitTermination(1, TimeUnit.MINUTES);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }

        // every write task shares this buffer, so release it only once no task can be holding it
        if (terminated)
            MemoryUtil.clean(writeBuffer);
        else
            logger.warn("Hints write executor did not terminate in one minute, keeping its {} write buffer",
                        FBUtilities.prettyPrintMemory(WRITE_BUFFER_SIZE));
    }

    private Future<?> submit(Runnable task)
    {
        return executor.submit(() -> {
            try
            {
                task.run();
            }
            catch (Throwable t)
            {
                failedTasks.incrementAndGet();
                throw t;
            }
        });
    }

    /**
     * @return how many flushes, syncs and closes of files have failed so far, each of which may have lost hints
     */
    long failedTasks()
    {
        return failedTasks.get();
    }

    /**
     * Flush the provided buffer, recycle it and offer it back to the pool.
     */
    Future<?> flushBuffer(HintsBuffer buffer, HintsBufferPool bufferPool)
    {
        return submit(new FlushBufferTask(buffer, bufferPool));
    }

    /**
     * Flush the current buffer, but without clearing/recycling it.
     */
    Future<?> flushBufferPool(HintsBufferPool bufferPool)
    {
        // the pool replaces its buffer and submits the flush of the replaced one under the same lock
        synchronized (bufferPool)
        {
            return submit(new FlushBufferPoolTask(bufferPool.currentBuffer()));
        }
    }

    /**
     * Flush the current buffer just for the specified hints stores. Without clearing/recycling it.
     */
    Future<?> flushBufferPool(HintsBufferPool bufferPool, Iterable<HintsStore> stores)
    {
        synchronized (bufferPool)
        {
            return submit(new PartiallyFlushBufferPoolTask(bufferPool.currentBuffer(), stores));
        }
    }

    void fsyncWritersBlockingly(Iterable<HintsStore> stores)
    {
        try
        {
            submit(new FsyncWritersTask(stores)).get();
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        catch (ExecutionException e)
        {
            throw new RuntimeException(e);
        }
    }

    Future<?> closeWriter(HintsStore store)
    {
        return submit(store::closeWriter);
    }

    Future<?> closeAllWriters()
    {
        return submit(() -> catalog.stores().forEach(HintsStore::closeWriter));
    }

    private final class FlushBufferTask implements Runnable
    {
        private final HintsBuffer buffer;
        private final HintsBufferPool bufferPool;

        FlushBufferTask(HintsBuffer buffer, HintsBufferPool bufferPool)
        {
            this.buffer = buffer;
            this.bufferPool = bufferPool;
        }

        public void run()
        {
            buffer.waitForModifications();

            try
            {
                flush(buffer);
            }
            finally
            {
                HintsBuffer recycledBuffer = buffer.recycle();
                bufferPool.offer(recycledBuffer);
            }
        }
    }

    private final class FlushBufferPoolTask implements Runnable
    {
        private final HintsBuffer buffer;

        FlushBufferPoolTask(HintsBuffer buffer)
        {
            this.buffer = buffer;
        }

        public void run()
        {
            buffer.waitForModifications();
            try
            {
                flush(buffer);
            }
            catch(FSError e)
            {
                logger.error("Unable to flush hint buffer: {}", e.getLocalizedMessage(), e);
                FileUtils.handleFSErrorAndPropagate(e);
            }
        }
    }

    private final class PartiallyFlushBufferPoolTask implements Runnable
    {
        private final HintsBuffer buffer;
        private final Iterable<HintsStore> stores;

        PartiallyFlushBufferPoolTask(HintsBuffer buffer, Iterable<HintsStore> stores)
        {
            this.buffer = buffer;
            this.stores = stores;
        }

        public void run()
        {
            buffer.waitForModifications();
            stores.forEach(store -> flush(buffer.consumingHintsIterator(store.hostId), store));
        }
    }

    private final class FsyncWritersTask implements Runnable
    {
        private final Iterable<HintsStore> stores;

        FsyncWritersTask(Iterable<HintsStore> stores)
        {
            this.stores = stores;
        }

        public void run()
        {
            stores.forEach(HintsStore::fsyncWriter);
            catalog.fsyncDirectory();
        }
    }

    private void flush(HintsBuffer buffer)
    {
        buffer.hostIds().forEach(hostId -> flush(buffer.consumingHintsIterator(hostId), catalog.get(hostId)));
    }

    private void flush(Iterator<ByteBuffer> iterator, HintsStore store)
    {
        while (iterator.hasNext())
        {
            // If we exceed the size limit for a hints file then close the current writer,
            // if we still have more to write, we'll open a new file in the next iteration.
            try
            {
                if (!flushInternal(iterator, store.getOrOpenWriter()))
                    store.closeWriter();
            }
            catch (Throwable t)
            {
                // hints that follow a partly written one can't be read
                store.abandonWriter(t);
                throw t;
            }
        }
    }

    /**
     * @return {@code true} if we can keep writing to the file,
     *      or {@code false} if we've exceeded max file size limit during writing
     */
    private boolean flushInternal(Iterator<ByteBuffer> iterator, HintsWriter writer)
    {
        long maxHintsFileSize = DatabaseDescriptor.getMaxHintsFileSize();

        try (HintsWriter.Session session = writer.newSession(writeBuffer))
        {
            while (iterator.hasNext())
            {
                session.append(iterator.next());

                if (session.position() >= maxHintsFileSize)
                    return false;
            }

            return true;
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, writer.descriptor().fileName());
        }
    }
}
