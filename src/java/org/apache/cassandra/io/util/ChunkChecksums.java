/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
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
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.utils.ChecksumType;

/**
 * The checksums of an uncompressed data file, mapped from its CRC file. That starts with the size of the chunks which
 * have a checksum each, the last of which can be shorter. A slice of a data file has the CRC file of the original.
 */
class ChunkChecksums implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(ChunkChecksums.class);

    private final MmappedRegions regions;
    private final int chunkSize;

    private ChunkChecksums(MmappedRegions regions, int chunkSize)
    {
        this.regions = regions;
        this.chunkSize = chunkSize;
    }

    /**
     * Returns null if {@code crcFile} does not exist or is not of the data file, or if reads of {@code readSize} bytes, or
     * the slice, would have only a part of a chunk, which can't be checked.
     */
    @Nullable
    static ChunkChecksums open(File crcFile, ChannelProxy dataFile, SliceDescriptor slice, int readSize)
    {
        if (!crcFile.exists())
            return null;

        try (ChannelProxy channel = new ChannelProxy(crcFile))
        {
            ByteBuffer header = ByteBuffer.allocate(Integer.BYTES);
            int chunkSize = channel.read(header, 0) == Integer.BYTES ? header.getInt(0) : 0;
            if (chunkSize > 0 && (readSize % chunkSize != 0 || slice.exists() && (slice.chunkSize == 0 || slice.chunkSize % chunkSize != 0)))
                return null;

            long length = channel.size();
            long dataLength = slice.sliceStart + dataFile.size();
            long expectedLength = chunkSize > 0 ? Integer.BYTES + (dataLength + chunkSize - 1) / chunkSize * Integer.BYTES : -1;
            if (expectedLength < 0 || (slice.exists() ? length < expectedLength : length != expectedLength))
            {
                logger.warn("Not checking the checksums of {}: {} has {} bytes with a chunk size of {}, which does not fit its length {}",
                            dataFile.filePath(), crcFile, length, chunkSize, dataLength);
                return null;
            }
            return new ChunkChecksums(MmappedRegions.map(channel, length, Integer.BYTES, 0, false), chunkSize);
        }
    }

    /**
     * Checks all of {@code data}, which was read from {@code position} in the original file and starts at 0.
     */
    void check(File dataFile, long position, ByteBuffer data) throws CorruptBlockException
    {
        assert position % chunkSize == 0 : position + " is not at the start of a chunk of " + chunkSize;
        int end = data.limit();
        for (int start = 0; start < end; start += chunkSize)
        {
            data.limit(Math.min(end, start + chunkSize)).position(start);
            int length = data.remaining();
            int calculated = (int) ChecksumType.CRC32.of(data);
            int stored = checksumAt(position + start);
            if (stored != calculated)
                throw new CorruptBlockException(dataFile, position + start, length, stored, calculated);
        }
        data.position(0);
    }

    private int checksumAt(long position)
    {
        long checksumPosition = Integer.BYTES + position / chunkSize * Integer.BYTES;
        MmappedRegions.Region region = regions.floor(checksumPosition);
        return region.buffer.getInt((int) (checksumPosition - region.offset));
    }

    @Override
    public void close()
    {
        regions.closeQuietly();
    }
}
