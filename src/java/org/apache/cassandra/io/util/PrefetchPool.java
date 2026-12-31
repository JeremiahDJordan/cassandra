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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The threads that load chunks for all {@link Prefetches}. The requests take turns, and one that ends leaves nothing here
 * but its loads that run.
 */
final class PrefetchPool
{
    private static final Logger logger = LoggerFactory.getLogger(PrefetchPool.class);

    /** What all requests are loading can take one part in so many of the chunk cache. */
    private static final int SHARE_OF_CACHE = 8;

    private static volatile PrefetchPool shared;

    private final Executor executor;
    private final int threads;
    private final long maxInFlight;
    private final AtomicLong inFlight = new AtomicLong();

    /** The requests that have a load that can begin. Guarded by this, as the below. */
    private final Queue<Prefetches> ready = new ArrayDeque<>();
    private int workers;
    private boolean isShutdown;

    /**
     * @param threads how many loads run at the same time
     * @param maxInFlight how many bytes all requests can load at once
     */
    @VisibleForTesting
    PrefetchPool(Executor executor, int threads, long maxInFlight)
    {
        this.executor = executor;
        this.threads = threads;
        this.maxInFlight = maxInFlight;
    }

    static PrefetchPool shared()
    {
        PrefetchPool pool = shared;
        return pool != null ? pool : createShared();
    }

    private static synchronized PrefetchPool createShared()
    {
        if (shared == null)
        {
            int threads = Math.max(1, CassandraRelevantProperties.READ_PREFETCHING_THREADS.getInt(DatabaseDescriptor.getConcurrentReaders()));
            shared = new PrefetchPool(executorFactory().withJmxInternal().pooled("ChunkPrefetching", threads),
                                      threads,
                                      ChunkCache.instance == null ? 0 : ChunkCache.instance.capacity() / SHARE_OF_CACHE);
        }
        return shared;
    }

    static synchronized void shutdownSharedAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        if (shared == null)
            return;
        shared.shutdown();
        ExecutorUtils.shutdownAndWait(timeout, unit, (ExecutorPlus) shared.executor);
    }

    /**
     * Drops what hasn't begun, now and from now on.
     */
    @VisibleForTesting
    void shutdown()
    {
        synchronized (this)
        {
            isShutdown = true;
        }
        dropReady();
    }

    int threads()
    {
        return threads;
    }

    /**
     * @return false if it would be too much
     */
    boolean reserve(long bytes)
    {
        if (inFlight.addAndGet(bytes) <= maxInFlight)
            return true;
        inFlight.addAndGet(-bytes);
        return false;
    }

    void release(long bytes)
    {
        inFlight.addAndGet(-bytes);
    }

    @VisibleForTesting
    long inFlight()
    {
        return inFlight.get();
    }

    /**
     * @param part a request or a part of one, whose loads wait together
     */
    void start(Prefetches part, List<Prefetches.Load> loads)
    {
        Prefetches request = part.whole;
        int more;
        synchronized (this)
        {
            request.waiting.addAll(loads);
            addIfReady(request);
            more = isShutdown ? 0 : Math.min(threads - workers, Math.min(loads.size(), request.maxRunning - request.running));
            workers += more;
        }
        stopAfterShutdown(request);
        for (int i = 0; i < more; i++)
        {
            try
            {
                executor.execute(this::work);
            }
            catch (Throwable t)
            {
                removeWorkers(more - i);
                if (t instanceof RejectedExecutionException)
                    return;
                throw t;
            }
        }
    }

    /**
     * Drops all that waits if no thread is left for it. Whoever needs the chunks reads them.
     */
    private void removeWorkers(int count)
    {
        boolean isAnyLeft;
        synchronized (this)
        {
            workers -= count;
            isAnyLeft = workers > 0;
        }
        if (!isAnyLeft)
            dropReady();
    }

    private void dropReady()
    {
        List<Prefetches> dropped;
        synchronized (this)
        {
            dropped = new ArrayList<>(ready);
        }
        for (Prefetches request : dropped)
            stop(request);
    }

    private void stopAfterShutdown(Prefetches request)
    {
        boolean isStopped;
        synchronized (this)
        {
            isStopped = isShutdown;
        }
        if (isStopped)
            stop(request);
    }

    /**
     * Drops the loads of a request or of a part of it that haven't begun.
     */
    void stop(Prefetches part)
    {
        Prefetches request = part.whole;
        List<FileHandle> unneeded;
        synchronized (this)
        {
            if (request.waiting.isEmpty())
                return;
            unneeded = new ArrayList<>();
            for (int i = request.waiting.size(); i > 0; i--)
            {
                Prefetches.Load load = request.waiting.poll();
                if (part == request || load.part() == part)
                    addIfNotNull(unneeded, load.end());
                else
                    request.waiting.add(load);
            }
            if (request.isReady && request.waiting.isEmpty())
            {
                ready.remove(request);
                request.isReady = false;
            }
        }
        closeFiles(unneeded);
    }

    /**
     * Closes all of them. A failure is only logged, as the request doesn't need them any more.
     */
    static void closeFiles(List<FileHandle> files)
    {
        Throwable failure = Throwables.close(null, files);
        if (failure != null)
            logger.warn("Failed to close files whose chunks were loaded before they are needed", failure);
    }

    private static void addIfNotNull(List<FileHandle> files, @Nullable FileHandle file)
    {
        if (file != null)
            files.add(file);
    }

    private void addIfReady(Prefetches request)
    {
        if (isShutdown || request.isReady || !request.canRun())
            return;
        request.isReady = true;
        ready.add(request);
    }

    private void work()
    {
        Prefetches.Load load = null;
        try
        {
            while (true)
            {
                Prefetches.Load ended = load;
                load = null;
                load = next(ended);
                if (load == null)
                    return;
                load.run();
            }
        }
        catch (Throwable t)
        {
            // an error of the virtual machine, as a failed read doesn't come here
            if (load != null)
                end(load);
            removeWorkers(1);
            throw t;
        }
    }

    /**
     * @param ended the load that the thread has run before
     * @return the next one, or {@code null} if the thread isn't needed any more
     */
    @Nullable
    private Prefetches.Load next(@Nullable Prefetches.Load ended)
    {
        if (ended != null)
            end(ended);
        synchronized (this)
        {
            Prefetches request = isShutdown ? null : ready.poll();
            if (request == null)
            {
                workers--;
                return null;
            }
            request.isReady = false;
            request.running++;
            Prefetches.Load load = request.waiting.poll();
            addIfReady(request);
            return load;
        }
    }

    private void end(Prefetches.Load load)
    {
        FileHandle unneeded;
        synchronized (this)
        {
            load.part().whole.running--;
            unneeded = load.end();
            addIfReady(load.part().whole);
        }
        if (unneeded != null)
            closeFiles(List.of(unneeded));
        stopAfterShutdown(load.part().whole);
    }
}
