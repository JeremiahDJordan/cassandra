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

package org.apache.cassandra.io.util;

import java.nio.ByteBuffer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.storage.StorageProvider;

public class SimpleChunkReader extends AbstractReaderFileProxy implements ChunkReader
{
    private static final class PrefetchSize
    {
        private static final int VALUE = StorageProvider.instance.prefetchSize();

        static
        {
            Preconditions.checkState(VALUE > 0 && Integer.bitCount(VALUE) == 1, "The size of the reads of the storage provider isn't a power of 2: %s", VALUE);
        }
    }

    private final int bufferSize;
    private final BufferType bufferType;
    private final long startOffset;
    @Nullable
    private final ChunkChecksums checksums;
    private final Supplier<Double> crcCheckChanceSupplier;

    public SimpleChunkReader(ChannelProxy channel, long fileLength, BufferType bufferType, int bufferSize)
    {
        this(channel, fileLength, bufferType, bufferSize, 0);
    }

    SimpleChunkReader(ChannelProxy channel, long fileLength, BufferType bufferType, int bufferSize, long startOffset)
    {
        this(channel, fileLength, bufferType, bufferSize, startOffset, null, () -> 0.0);
    }

    /**
     * @param checksums what to check the data with by the given chance, or null. They are closed with this reader.
     */
    SimpleChunkReader(ChannelProxy channel,
                      long fileLength,
                      BufferType bufferType,
                      int bufferSize,
                      long startOffset,
                      @Nullable ChunkChecksums checksums,
                      Supplier<Double> crcCheckChanceSupplier)
    {
        super(channel, fileLength);
        this.bufferSize = bufferSize;
        this.bufferType = bufferType;
        this.startOffset = startOffset;
        this.checksums = checksums;
        this.crcCheckChanceSupplier = crcCheckChanceSupplier;
    }

    @Override
    public double getCrcCheckChance()
    {
        return checksums != null ? crcCheckChanceSupplier.get() : 0;
    }

    @Override
    public RebuffererFactory verifying()
    {
        return withChecksums(checksums, bufferSize);
    }

    @Override
    public RebuffererFactory verifyingSmallestChunks()
    {
        return withChecksums(checksums, checksums != null ? checksums.chunkSize() : bufferSize);
    }

    @Override
    public RebuffererFactory withoutChecksums()
    {
        return withChecksums(null, bufferSize);
    }

    private SimpleChunkReader withChecksums(@Nullable ChunkChecksums checksums, int bufferSize)
    {
        return new SimpleChunkReader(channel, fileLength, bufferType, bufferSize, startOffset, checksums, () -> 1.0);
    }

    @Override
    public boolean readChunk(long position, ByteBuffer buffer)
    {
        long readPosition = position - startOffset;
        if (readPosition < 0)
            throw new IllegalArgumentException("Trying to read from a negative read position: " + readPosition + " startOffset " + startOffset + " position " + position);

        buffer.clear();
        channel.read(buffer, readPosition);
        buffer.flip();

        if (!shouldCheckCrc(getCrcCheckChance()))
            return false;
        try
        {
            checksums.check(channel.getFile(), position, buffer);
            return true;
        }
        catch (CorruptBlockException e)
        {
            StorageProvider.instance.invalidateFileSystemCache(channel.getFile());

            // Make sure reader does not see stale data.
            buffer.position(0).limit(0);
            throw new CorruptSSTableException(e, channel.filePath());
        }
    }

    @Override
    public int chunkSize()
    {
        return bufferSize;
    }

    /**
     * {@link #readChunk} fills a buffer of any size.
     */
    @Override
    public int prefetchSize()
    {
        return Math.max(bufferSize, PrefetchSize.VALUE);
    }

    @Override
    public BufferType preferredBufferType()
    {
        return bufferType;
    }

    @Override
    public Rebufferer instantiateRebufferer(boolean isScan)
    {
        if (Integer.bitCount(bufferSize) == 1)
        {
            assert startOffset == (startOffset & -bufferSize) : "startOffset must be aligned to buffer size";
            return new BufferManagingRebufferer.Aligned(this);
        }
        else
            return new BufferManagingRebufferer.Unaligned(this);
    }

    @Override
    public void invalidateIfCached(long position)
    {
    }

    @Override
    public void close()
    {
        if (checksums != null)
            checksums.close();
        super.close();
    }

    public ReaderType type()
    {
        return ReaderType.SIMPLE;
    }

    @Override
    public String toString()
    {
        return String.format("%s(%s - chunk length %d, data length %d)",
                             getClass().getSimpleName(),
                             channel.filePath(),
                             bufferSize,
                             fileLength());
    }
}
