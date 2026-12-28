/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.io.util;

import javax.annotation.Nullable;

import org.apache.cassandra.utils.INativeLibrary;

/**
 * Rebufferer for memory-mapped files. Thread-safe and shared among reader instances.
 * This is simply a thin wrapper around MmappedRegions as the buffers there can be used directly after duplication.
 */
class MmapRebufferer extends AbstractReaderFileProxy implements Rebufferer, RebuffererFactory
{
    /** Linux reads no more for one call than the device can at once, or than it reads ahead by itself. */
    private static final int BYTES_OF_ADVICE = 1 << 17;

    protected final MmappedRegions regions;
    /** Reads the file with its checksums, or null if it has none. */
    @Nullable
    private final SimpleChunkReader verifyingReader;

    MmapRebufferer(ChannelProxy channel, long fileLength, MmappedRegions regions, @Nullable SimpleChunkReader verifyingReader)
    {
        super(channel, fileLength);
        this.regions = regions;
        this.verifyingReader = verifyingReader;
    }

    @Override
    public RebuffererFactory verifying()
    {
        return verifyingReader != null ? verifyingReader.verifying() : this;
    }

    @Override
    public RebuffererFactory verifyingSmallestChunks()
    {
        return verifyingReader != null ? verifyingReader.verifyingSmallestChunks() : this;
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        return regions.floor(position);
    }

    @Override
    public Rebufferer instantiateRebufferer(boolean isScan)
    {
        return this;
    }

    @Override
    public boolean supportsConcurrentHolders()
    {
        return true;
    }

    @Override
    public boolean supportsConcurrentHolders(boolean isScan)
    {
        return true;
    }

    @Override
    public int chunkSize()
    {
        // We're not producing chunks
        return -1;
    }

    @Override
    public void invalidateIfCached(long position)
    {
    }

    @Override
    public void willNeed(long from, long to)
    {
        long end = Math.min(to, fileLength);
        for (long position = Math.max(from, regions.start()); position < end; )
        {
            MmappedRegions.Region region = regions.floor(position);
            long limit = Math.min(Math.min(end, region.end()), position + BYTES_OF_ADVICE);
            INativeLibrary.instance.adviseWillNeed(region.buffer, position - region.offset, limit - position, channel.filePath());
            position = limit;
        }
    }

    @Override
    public void close()
    {
        regions.closeQuietly();
        if (verifyingReader != null)
            verifyingReader.close();
    }

    @Override
    public void closeReader()
    {
        // Instance is shared among readers. Nothing to release.
    }

    @Override
    public String toString()
    {
        return String.format("%s(%s - data length %d)",
                             getClass().getSimpleName(),
                             channel.filePath(),
                             fileLength());
    }
}
