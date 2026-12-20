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

package org.apache.cassandra.io.sstable.format.trie;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.ChunkReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;

/// Bounded lock-free cache of internal partition-index chunks for compressed [TrieTableFormat] SSTables when
/// [ChunkCache] is disabled (`file_cache_enabled = false`).
///
/// Unlike BTI SSTables (whose `Partitions.db` index is an uncompressed mmapped file), `TrieTableFormat` stores its
/// upper partition-index trie nodes inside compressed `Data.db`. Without [ChunkCache], every partition lookup would
/// otherwise decompress and lock-contend on the root and internal index chunks on every read. This cache records only
/// chunks that a partition-key descent jumps *out of* on its way to a partition boundary, never leaf/data chunks and
/// never full-table scans.
final class TrieIndexChunkCache
{
    private static final long MAX_CAP_BYTES = 32L * 1024L * 1024L;
    private static final long MIN_POSITIVE_BYTES = 1024L * 1024L;

    private static final AtomicLong NEXT_FILE_ID = new AtomicLong(1L);
    private static final FastThreadLocal<Boolean> RECORDING_DESCENT = new FastThreadLocal<Boolean>()
    {
        @Override
        protected Boolean initialValue()
        {
            return Boolean.FALSE;
        }
    };

    private static volatile boolean cacheInitialized;
    @Nullable
    private static volatile Cache<ChunkKey, byte[]> cache;

    private TrieIndexChunkCache()
    {
    }

    /// Derives the index-chunk cache weight budget from `file_cache_size` and JVM max heap, capped at 32 MiB.
    /// Returns 0 (disabled) in non-daemon modes or when `file_cache_size` is 0.
    private static long derivedMaxBytes()
    {
        if (!DatabaseDescriptor.isDaemonInitialized())
            return 0L;
        int fileCacheMiB = DatabaseDescriptor.getFileCacheSizeInMiB();
        if (fileCacheMiB <= 0)
            return 0L;
        long fromFileCache = ((long) fileCacheMiB * 1024L * 1024L) / 16L;
        long fromHeap = Runtime.getRuntime().maxMemory() / 64L;
        long derived = Math.min(MAX_CAP_BYTES, Math.min(fromFileCache, fromHeap));
        return Math.max(MIN_POSITIVE_BYTES, derived);
    }

    @Nullable
    private static Cache<ChunkKey, byte[]> getOrInitCache()
    {
        if (!cacheInitialized)
        {
            synchronized (TrieIndexChunkCache.class)
            {
                if (!cacheInitialized)
                {
                    long maxBytes = derivedMaxBytes();
                    if (maxBytes > 0L)
                    {
                        cache = Caffeine.newBuilder()
                                        .maximumWeight(maxBytes)
                                        .weigher((ChunkKey k, byte[] v) -> v.length + 64)
                                        .build();
                    }
                    cacheInitialized = true;
                }
            }
        }
        return cache;
    }

    /// Returns a [RebuffererFactory] wrapping `dataFile`'s rebufferer when `ChunkCache` is not active and the file is
    /// compressed, or `dataFile.rebuffererFactory()` unchanged otherwise.
    static RebuffererFactory maybeWrap(FileHandle dataFile)
    {
        RebuffererFactory base = dataFile.rebuffererFactory();
        if (!(base instanceof ChunkReader) || !dataFile.compressionMetadata().isPresent())
            return base;
        Cache<ChunkKey, byte[]> activeCache = getOrInitCache();
        if (activeCache == null)
            return base;
        int chunkLength = dataFile.compressionMetadata().get().chunkLength();
        if (chunkLength <= 0 || Integer.bitCount(chunkLength) != 1)
            return base;
        return new IndexCachingRebuffererFactory(activeCache, base, NEXT_FILE_ID.getAndIncrement(), chunkLength);
    }

    /// Marks the current thread as starting a partition-key descent so the newly instantiated cursor rebufferer
    /// records hopped-out internal index chunks. Always pair with [#endIndexDescent] in a `finally` block.
    static boolean beginIndexDescent()
    {
        boolean prev = Boolean.TRUE.equals(RECORDING_DESCENT.get());
        if (!prev)
            RECORDING_DESCENT.set(Boolean.TRUE);
        return prev;
    }

    /// Ends a partition-key descent and stops recording on `rebufferer` (if it is an index-caching rebufferer).
    static void endIndexDescent(boolean prevState, @Nullable Rebufferer rebufferer)
    {
        if (!prevState)
            RECORDING_DESCENT.set(Boolean.FALSE);
        if (rebufferer instanceof IndexCachingRebufferer)
            ((IndexCachingRebufferer) rebufferer).setRecordingIndexChunks(prevState);
    }

    /// Returns an eviction-only [AutoCloseable] that removes cached index chunks for `factory` when the owning
    /// [TrieTableReader] closes, without closing the underlying delegate owned by `FileHandle`.
    @Nullable
    static AutoCloseable evictionCloseable(RebuffererFactory factory)
    {
        if (factory instanceof IndexCachingRebuffererFactory)
        {
            IndexCachingRebuffererFactory icf = (IndexCachingRebuffererFactory) factory;
            return icf::evictAll;
        }
        return null;
    }

    private static final class ChunkKey
    {
        final long fileId;
        final long chunkOffset;

        ChunkKey(long fileId, long chunkOffset)
        {
            this.fileId = fileId;
            this.chunkOffset = chunkOffset;
        }

        @Override
        public int hashCode()
        {
            long h = fileId * 0x9E3779B97F4A7C15L ^ chunkOffset;
            return (int) (h ^ (h >>> 32));
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ChunkKey))
                return false;
            ChunkKey other = (ChunkKey) o;
            return fileId == other.fileId && chunkOffset == other.chunkOffset;
        }
    }

    private static final class CachedBufferHolder implements Rebufferer.BufferHolder
    {
        private final ByteBuffer buffer;
        private final long offset;

        CachedBufferHolder(byte[] bytes, long offset)
        {
            this.buffer = ByteBuffer.wrap(bytes);
            this.offset = offset;
        }

        @Override
        public ByteBuffer buffer()
        {
            return buffer;
        }

        @Override
        public long offset()
        {
            return offset;
        }

        @Override
        public void release()
        {
            // Managed by Caffeine/GC.
        }
    }

    private static final class IndexCachingRebuffererFactory implements RebuffererFactory
    {
        private final Cache<ChunkKey, byte[]> cache;
        private final RebuffererFactory delegate;
        private final long fileId;
        private final int chunkLength;
        private final long chunkMask;

        IndexCachingRebuffererFactory(Cache<ChunkKey, byte[]> cache, RebuffererFactory delegate, long fileId, int chunkLength)
        {
            this.cache = cache;
            this.delegate = delegate;
            this.fileId = fileId;
            this.chunkLength = chunkLength;
            this.chunkMask = ~((long) chunkLength - 1L);
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            if (isScan)
                return delegate.instantiateRebufferer(true);
            return new IndexCachingRebufferer(cache, delegate, fileId, chunkLength, chunkMask, Boolean.TRUE.equals(RECORDING_DESCENT.get()));
        }

        @Override
        public ChannelProxy channel()
        {
            return delegate.channel();
        }

        @Override
        public long fileLength()
        {
            return delegate.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return delegate.getCrcCheckChance();
        }

        @Override
        public int chunkSize()
        {
            return delegate.chunkSize();
        }

        @Override
        public void invalidateIfCached(long position)
        {
            cache.invalidate(new ChunkKey(fileId, position & chunkMask));
            delegate.invalidateIfCached(position);
        }

        @Override
        public long adjustPosition(long position)
        {
            return delegate.adjustPosition(position);
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return delegate.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return delegate.remainingBytes(position);
        }

        void evictAll()
        {
            cache.asMap().keySet().removeIf(k -> k.fileId == fileId);
        }

        @Override
        public void close()
        {
            evictAll();
            delegate.close();
        }
    }

    private static final class IndexCachingRebufferer implements Rebufferer
    {
        private final Cache<ChunkKey, byte[]> cache;
        private final RebuffererFactory delegateFactory;
        private final long fileId;
        private final int chunkLength;
        private final long chunkMask;
        @Nullable
        private Rebufferer delegate;
        private boolean recordingIndexChunks;
        @Nullable
        private RecordingBufferHolder pendingHolder;

        IndexCachingRebufferer(Cache<ChunkKey, byte[]> cache, RebuffererFactory delegateFactory, long fileId, int chunkLength, long chunkMask, boolean recordingIndexChunks)
        {
            this.cache = cache;
            this.delegateFactory = delegateFactory;
            this.fileId = fileId;
            this.chunkLength = chunkLength;
            this.chunkMask = chunkMask;
            this.recordingIndexChunks = recordingIndexChunks;
        }

        void setRecordingIndexChunks(boolean recording)
        {
            this.recordingIndexChunks = recording;
            if (!recording && pendingHolder != null)
            {
                if (pendingHolder.callerReleased)
                    pendingHolder.releaseInner();
                pendingHolder = null;
            }
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            long chunkOffset = position & chunkMask;
            if (pendingHolder != null)
            {
                RecordingBufferHolder prev = pendingHolder;
                pendingHolder = null;
                if (recordingIndexChunks && prev.offset() == prev.alignedOffset && prev.alignedOffset != chunkOffset)
                {
                    ByteBuffer buf = prev.buffer();
                    int len = buf.limit();
                    if (len > 0 && len <= chunkLength)
                    {
                        byte[] copy = new byte[len];
                        ByteBuffer dup = buf.duplicate();
                        dup.position(0);
                        dup.get(copy, 0, len);
                        cache.put(new ChunkKey(fileId, prev.alignedOffset), copy);
                    }
                }
                if (prev.callerReleased)
                    prev.releaseInner();
            }

            byte[] cached = cache.getIfPresent(new ChunkKey(fileId, chunkOffset));
            if (cached != null)
                return new CachedBufferHolder(cached, chunkOffset);

            if (delegate == null)
                delegate = delegateFactory.instantiateRebufferer(false);

            BufferHolder bh = delegate.rebuffer(position);
            if (recordingIndexChunks && bh.offset() == chunkOffset)
            {
                RecordingBufferHolder wrapper = new RecordingBufferHolder(bh, chunkOffset);
                pendingHolder = wrapper;
                return wrapper;
            }
            return bh;
        }

        @Override
        public void closeReader()
        {
            if (pendingHolder != null)
            {
                pendingHolder.releaseInner();
                pendingHolder = null;
            }
            if (delegate != null)
            {
                delegate.closeReader();
                delegate = null;
            }
        }

        @Override
        public ChannelProxy channel()
        {
            return delegateFactory.channel();
        }

        @Override
        public long fileLength()
        {
            return delegateFactory.fileLength();
        }

        @Override
        public double getCrcCheckChance()
        {
            return delegateFactory.getCrcCheckChance();
        }

        @Override
        public long adjustPosition(long position)
        {
            return delegateFactory.adjustPosition(position);
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return delegateFactory.positionForSkip(currentPosition, bytesToSkip);
        }

        @Override
        public long remainingBytes(long position)
        {
            return delegateFactory.remainingBytes(position);
        }

        @Override
        public void close()
        {
            closeReader();
        }

        private final class RecordingBufferHolder implements BufferHolder
        {
            private final BufferHolder inner;
            final long alignedOffset;
            boolean callerReleased;
            private boolean innerReleased;

            RecordingBufferHolder(BufferHolder inner, long alignedOffset)
            {
                this.inner = inner;
                this.alignedOffset = alignedOffset;
            }

            @Override
            public ByteBuffer buffer()
            {
                return inner.buffer();
            }

            @Override
            public long offset()
            {
                return inner.offset();
            }

            @Override
            public void release()
            {
                callerReleased = true;
                if (pendingHolder != this)
                    releaseInner();
            }

            void releaseInner()
            {
                if (!innerReleased)
                {
                    innerReleased = true;
                    inner.release();
                }
            }
        }
    }
}
