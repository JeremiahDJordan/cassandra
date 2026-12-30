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

import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.utils.ChecksumType;

/**
 * The checksums of an uncompressed data file, read from its CRC file. That starts with the size of the chunks which
 * have a checksum each, the last of which can be shorter. A slice of a data file has the CRC file of the original. A data file
 * that was truncated has more checksums than chunks, and its last chunk is damaged if it is not a whole one.
 */
class ChunkChecksums implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(ChunkChecksums.class);

    private final FileHandle crcFile;
    private final int chunkSize;
    private final boolean isOfLongerFile;

    private ChunkChecksums(FileHandle crcFile, int chunkSize, boolean isOfLongerFile)
    {
        this.crcFile = crcFile;
        this.chunkSize = chunkSize;
        this.isOfLongerFile = isOfLongerFile;
    }

    /** The size of the chunks that have a checksum each. */
    int chunkSize()
    {
        return chunkSize;
    }

    /** Whether there are checksums for more than the data file has, which is not a slice. */
    boolean isOfLongerFile()
    {
        return isOfLongerFile;
    }

    /**
     * Returns null if {@code crcFile} does not exist or does not have the checksums of all the data, or if reads of
     * {@code readSize} bytes, or the slice, would have only a part of a chunk, which can't be checked.
     */
    @Nullable
    static ChunkChecksums open(FileHandle.Builder crcFile, ChannelProxy dataFile, SliceDescriptor slice, int readSize)
    {
        if (!crcFile.file.exists())
            return null;

        FileHandle handle = crcFile.complete();
        ChunkChecksums checksums = null;
        try
        {
            int chunkSize = 0;
            long length = handle.dataLength();
            if (length >= Integer.BYTES)
            {
                try (RandomAccessReader reader = handle.createReader())
                {
                    chunkSize = reader.readInt();
                }
            }
            if (chunkSize > 0 && (readSize % chunkSize != 0 || slice.exists() && (slice.chunkSize == 0 || slice.chunkSize % chunkSize != 0)))
                return null;

            long dataLength = slice.sliceStart + dataFile.size();
            long expectedLength = chunkSize > 0 ? Integer.BYTES + (dataLength + chunkSize - 1) / chunkSize * Integer.BYTES : -1;
            if (expectedLength < 0 || length < expectedLength)
            {
                logger.warn("Not checking the checksums of {}: {} has {} bytes with a chunk size of {}, which does not fit its length {}",
                            dataFile.filePath(), crcFile.file, length, chunkSize, dataLength);
                return null;
            }
            boolean isOfLongerFile = !slice.exists() && length > expectedLength;
            if (isOfLongerFile)
                logger.warn("{} is shorter than the data that {} has checksums of. Reads don't use them, and scans that verify a trie sstable, such as those of a scrub, check the chunks they read",
                            dataFile.filePath(), crcFile.file);
            checksums = new ChunkChecksums(handle, chunkSize, isOfLongerFile);
            return checksums;
        }
        catch (IOException e)
        {
            throw new FSReadError(e, crcFile.file);
        }
        finally
        {
            if (checksums == null)
                handle.close();
        }
    }

    /**
     * Checks all of {@code data}, which was read from {@code position} in the original file and starts at 0.
     */
    void check(File dataFile, long position, ByteBuffer data) throws CorruptBlockException
    {
        assert position % chunkSize == 0 : position + " is not at the start of a chunk of " + chunkSize;
        int end = data.limit();
        try (RandomAccessReader checksums = crcFile.createReader(Integer.BYTES + position / chunkSize * Integer.BYTES))
        {
            for (int start = 0; start < end; start += chunkSize)
            {
                data.limit(Math.min(end, start + chunkSize)).position(start);
                int length = data.remaining();
                int calculated = (int) ChecksumType.CRC32.of(data);
                int stored = checksums.readInt();
                if (stored != calculated)
                    throw new CorruptBlockException(dataFile, position + start, length, stored, calculated);
            }
        }
        catch (CorruptBlockException e)
        {
            throw e;
        }
        catch (IOException e)
        {
            throw new FSReadError(e, crcFile.file());
        }
        data.position(0);
    }

    @Override
    public void close()
    {
        crcFile.close();
    }
}
