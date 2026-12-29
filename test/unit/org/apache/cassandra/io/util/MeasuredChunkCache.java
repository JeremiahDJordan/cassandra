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

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.utils.memory.BufferPools;

/**
 * Tells {@link StorageReads} which chunks {@link ChunkCache#instance} loads and which of them somebody reads. It has no chunks itself.
 */
public final class MeasuredChunkCache extends ChunkCache
{
    private static MeasuredChunkCache instance;

    private final StorageReads reads;

    private MeasuredChunkCache(StorageReads reads)
    {
        super(BufferPools.forChunkCache(), 0, cache -> ChunkCache.instance.metrics);
        this.reads = reads;
    }

    /**
     * @return {@code null} if there is no chunk cache
     */
    @Nullable
    public static synchronized MeasuredChunkCache of(StorageReads reads)
    {
        if (instance == null && ChunkCache.instance != null)
            instance = new MeasuredChunkCache(reads);
        return instance;
    }

    @Override
    public long capacity()
    {
        return ChunkCache.instance.capacity();
    }

    @Override
    public RebuffererFactory maybeWrap(ChunkReader file)
    {
        if (!ChunkCache.instance.isEnabled())
            return file;
        return new Factory(ChunkCache.instance.maybeWrap(new Source(file)));
    }

    private class Source extends Proxy<ChunkReader> implements ChunkReader
    {
        Source(ChunkReader wrapped)
        {
            super(wrapped);
        }

        @Override
        public boolean readChunk(long position, ByteBuffer buffer)
        {
            boolean verified = wrapped.readChunk(position, buffer);
            for (int from = 0; from < buffer.limit(); from += chunkSize())
                reads.addLoaded(channel().filePath(), position + from, Math.min(chunkSize(), buffer.limit() - from));
            return verified;
        }

        @Override
        public BufferType preferredBufferType()
        {
            return wrapped.preferredBufferType();
        }

        @Override
        public void releaseUnderlyingResources()
        {
            wrapped.releaseUnderlyingResources();
        }

        @Override
        public ReaderType type()
        {
            return wrapped.type();
        }
    }

    private class Factory extends Proxy<RebuffererFactory>
    {
        Factory(RebuffererFactory wrapped)
        {
            super(wrapped);
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return new WrappingRebufferer(super.instantiateRebufferer(isScan))
            {
                @Override
                public BufferHolder rebuffer(long position)
                {
                    BufferHolder chunk = super.rebuffer(position);
                    reads.addUsed(channel().filePath(), position & -chunkSize());
                    return chunk;
                }

                @Override
                public BufferHolder rebufferIfLoaded(long position)
                {
                    BufferHolder chunk = wrapped.rebufferIfLoaded(position);
                    if (chunk != null)
                        reads.addUsed(channel().filePath(), position & -chunkSize());
                    return chunk;
                }
            };
        }
    }

    private static class Proxy<T extends RebuffererFactory> implements RebuffererFactory
    {
        final T wrapped;

        Proxy(T wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            return wrapped.instantiateRebufferer(isScan);
        }

        @Override
        public Rebufferer instantiateUncachedRebufferer()
        {
            return wrapped.instantiateUncachedRebufferer();
        }

        @Override
        public RebuffererFactory verifying()
        {
            return wrapped.verifying();
        }

        @Override
        public RebuffererFactory verifyingSmallestChunks()
        {
            return wrapped.verifyingSmallestChunks();
        }

        @Override
        public RebuffererFactory withoutChecksums()
        {
            return wrapped.withoutChecksums();
        }

        @Override
        public int chunkSize()
        {
            return wrapped.chunkSize();
        }

        @Override
        public void invalidateIfCached(long position)
        {
            wrapped.invalidateIfCached(position);
        }

        @Override
        public boolean usesChunkCache()
        {
            return wrapped.usesChunkCache();
        }

        @Override
        public boolean isLoaded(long position)
        {
            return wrapped.isLoaded(position);
        }

        @Override
        public long firstMissingChunk(long from, long to)
        {
            return wrapped.firstMissingChunk(from, to);
        }

        @Override
        public void prefetch(long[] positions)
        {
            wrapped.prefetch(positions);
        }

        @Override
        public int prefetchSize()
        {
            return wrapped.prefetchSize();
        }

        @Override
        public void close()
        {
            wrapped.close();
        }

        @Override
        public ChannelProxy channel()
        {
            return wrapped.channel();
        }

        @Override
        public long fileLength()
        {
            return wrapped.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return wrapped.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return wrapped.adjustPosition(position);
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return wrapped.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return wrapped.remainingBytes(position);
        }

        @Override
        public PageCheck pageCheck()
        {
            return wrapped.pageCheck();
        }
    }
}
