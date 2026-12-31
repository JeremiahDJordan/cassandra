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

import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.agrona.collections.LongHashSet;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.io.storage.StorageProvider;

/**
 * The chunks that a request loads before it needs them. The request asks for the parts of its files that it reads next,
 * calls {@link #start}, and then reads them. It closes this when it ends. No method waits for a load.
 * <p>
 * The chunks are loaded by the threads of a {@link PrefetchPool} that all requests share. A reader never waits for a load
 * that hasn't begun, because the chunk isn't in the cache until then and is read as any other. Closing drops the loads
 * that haven't begun. Those that run go on, and keep their file open until they end.
 * <p>
 * For one thread, which also uses all parts of the request.
 */
public final class Prefetches implements Closeable
{
    /** What a request is loading can take one part in so many of the chunk cache. */
    private static final int SHARE_OF_CACHE = 64;

    /** Chunks that are no further apart are loaded with one read. */
    private static final int MAX_GAP = 32 << 10;

    private final PrefetchPool pool;
    final int maxRunning;
    private final long maxInFlight;
    /** The same one for a request and its parts. */
    private final AtomicLong inFlight;
    /** What was asked for since the last start, by what the handles of a file have in common. */
    private final Map<RebuffererFactory, Asked> asked = new IdentityHashMap<>();
    private boolean isClosed;
    /** The request that this is a part of, or this. */
    final Prefetches whole;
    /** Of a request, those that aren't closed. */
    private final List<Prefetches> parts = new ArrayList<>(0);

    /** Those that haven't begun, also of the parts of this request. Guarded by the pool, as all below. */
    final Queue<Load> waiting = new ArrayDeque<>();
    int running;
    boolean isReady;

    public Prefetches()
    {
        this(PrefetchPool.shared(),
             StorageProvider.instance.prefetchesPerRequest(PrefetchPool.shared().threads()),
             ChunkCache.instance == null ? 0 : ChunkCache.instance.capacity() / SHARE_OF_CACHE);
    }

    /**
     * @param maxRunning how many loads run at the same time
     * @param maxInFlight how many bytes can be loaded at once
     */
    @VisibleForTesting
    Prefetches(PrefetchPool pool, int maxRunning, long maxInFlight)
    {
        this(pool, Math.max(1, maxRunning), maxInFlight, new AtomicLong(), null);
    }

    private Prefetches(PrefetchPool pool, int maxRunning, long maxInFlight, AtomicLong inFlight, @Nullable Prefetches whole)
    {
        this.pool = pool;
        this.maxRunning = maxRunning;
        this.maxInFlight = maxInFlight;
        this.inFlight = inFlight;
        this.whole = whole == null ? this : whole;
    }

    /**
     * For a search of a request that can end before the others. A request and its parts can together load as much at once
     * as a request without parts, and take turns with other requests as one. A part is closed with the request at the
     * latest. A part of a part is another part of the request, so it doesn't end with the part that it comes from.
     */
    public Prefetches part()
    {
        Prefetches part = new Prefetches(pool, maxRunning, maxInFlight, inFlight, whole);
        if (isClosed || whole.isClosed)
            part.isClosed = true;
        else
            whole.parts.add(part);
        return part;
    }

    private void release(FileHandle file, int chunks)
    {
        long bytes = (long) chunks * bytesOfChunk(file);
        pool.release(bytes);
        inFlight.addAndGet(-bytes);
    }

    private static final class Asked
    {
        private final FileHandle file;
        private final LongHashSet positions = new LongHashSet();

        private Asked(FileHandle file)
        {
            this.file = file;
        }
    }

    /**
     * A file with a reference of our own, for the loads of one step.
     */
    private static final class LoadedFile
    {
        private final FileHandle file;
        /** Those that haven't ended. Guarded by the pool. */
        private int loads;

        private LoadedFile(FileHandle file)
        {
            this.file = file;
        }
    }

    /**
     * One read.
     */
    final class Load
    {
        private final LoadedFile file;
        private final long[] positions;

        private Load(LoadedFile file, long[] positions)
        {
            this.file = file;
            this.positions = positions;
            file.loads++;
        }

        Prefetches part()
        {
            return Prefetches.this;
        }

        void run()
        {
            file.file.rebuffererFactory().prefetch(positions);
        }

        /**
         * Called with the lock of the pool when it has run, or won't.
         *
         * @return the file, if the caller has to close it after the lock
         */
        @Nullable
        FileHandle end()
        {
            release(file.file, positions.length);
            return --file.loads == 0 ? file.file : null;
        }
    }

    /**
     * Asks for the chunks of a part of a file that aren't in the cache. A file that doesn't use the cache has none.
     *
     * @return {@code to} if nothing is left to ask for, otherwise the position from which it is. It is the start of the
     * part if nothing could be asked for, because this request or all of them together have asked for as much as they may.
     * The rest can be asked for when some of the loads finish, or is read without that.
     */
    public long ask(FileHandle file, long from, long to)
    {
        RebuffererFactory factory = file.rebuffererFactory();
        long start = Math.max(from, file.sliceDescriptor.sliceStart);
        long end = Math.min(to, factory.fileLength());
        if (isClosed || start >= end)
            return to;

        int chunkSize = factory.chunkSize();
        int size = bytesOfChunk(file);
        long missing = factory.firstMissingChunk(start, end);
        PageCheck check = factory.pageCheck();
        if (missing < end && check != null && size <= available())
            check.ask(this, file, missing, end);
        Asked ofFile = asked.get(factory);
        for (long position = missing; position < end; position = factory.firstMissingChunk(position + chunkSize, end))
        {
            if (ofFile != null && ofFile.positions.contains(position))
                continue;
            if (size > available())
                return Math.max(start, position);
            if (ofFile == null)
                ofFile = new Asked(file.sharedCopy());
            if (!pool.reserve(size))
            {
                if (ofFile.positions.isEmpty())
                    ofFile.file.close();
                return Math.max(start, position);
            }
            inFlight.addAndGet(size);
            ofFile.positions.add(position);
            asked.putIfAbsent(factory, ofFile);
        }
        return to;
    }

    /**
     * Smaller chunks take a page of the cache, too.
     */
    private static int bytesOfChunk(FileHandle file)
    {
        return Math.max(PageAware.PAGE_SIZE, file.rebuffererFactory().chunkSize());
    }

    /**
     * @return how many bytes this request can ask for now, if the others leave as much, 0 when this is closed
     */
    public long available()
    {
        return isClosed ? 0 : maxInFlight - inFlight.get();
    }

    @VisibleForTesting
    long inFlight()
    {
        return inFlight.get();
    }

    /**
     * Starts to load what was asked for.
     */
    public void start()
    {
        if (asked.isEmpty())
            return;
        List<Load> loads = new ArrayList<>();
        for (Asked ofFile : asked.values())
            addLoads(ofFile, loads);
        asked.clear();
        pool.start(this, loads);
    }

    private void addLoads(Asked ofFile, List<Load> loads)
    {
        LoadedFile file = new LoadedFile(ofFile.file);
        int chunkSize = file.file.rebuffererFactory().chunkSize();
        long pageMask = -file.file.rebuffererFactory().prefetchSize();
        long[] positions = new long[ofFile.positions.size()];
        LongHashSet.LongIterator iterator = ofFile.positions.iterator();
        for (int i = 0; i < positions.length; i++)
            positions[i] = iterator.nextValue();
        Arrays.sort(positions);

        int start = 0;
        for (int i = 1; i < positions.length; i++)
        {
            long last = positions[i - 1];
            if ((positions[i] & pageMask) != (last & pageMask) || positions[i] - last - chunkSize > MAX_GAP)
            {
                loads.add(new Load(file, Arrays.copyOfRange(positions, start, i)));
                start = i;
            }
        }
        loads.add(new Load(file, start == 0 ? positions : Arrays.copyOfRange(positions, start, positions.length)));
    }

    /**
     * @return whether one more load can begin
     */
    boolean canRun()
    {
        return running < maxRunning && !waiting.isEmpty();
    }

    /**
     * Stops the threads that all requests share.
     */
    @VisibleForTesting
    public static void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        PrefetchPool.shutdownSharedAndWait(timeout, unit);
    }

    @Override
    public void close()
    {
        if (isClosed)
            return;
        isClosed = true;
        whole.parts.remove(this);
        // of a request with those of its parts, so that none begins meanwhile
        pool.stop(this);
        while (!parts.isEmpty())
            parts.get(parts.size() - 1).close();
        List<FileHandle> unneeded = new ArrayList<>(asked.size());
        for (Asked ofFile : asked.values())
        {
            release(ofFile.file, ofFile.positions.size());
            unneeded.add(ofFile.file);
        }
        asked.clear();
        PrefetchPool.closeFiles(unneeded);
    }
}
