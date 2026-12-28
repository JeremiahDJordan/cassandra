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
import java.nio.file.NoSuchFileException;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.storage.StorageProvider;

/**
 * Compares each page that is read. The chunk cache holds only pages that were compared when loaded, and readers that
 * bypass the cache compare each chunk as well. A missing or truncated file is treated as damaged.
 */
class CheckedChunkReader extends SimpleChunkReader
{
    private final PageCheck check;

    CheckedChunkReader(ChannelProxy channel, long fileLength, BufferType bufferType, int bufferSize, PageCheck check)
    {
        super(channel, fileLength, bufferType, bufferSize);
        this.check = check;
    }

    @Override
    public boolean readChunk(long position, ByteBuffer buffer)
    {
        // On remote storage a damaged transfer is more likely than a damaged file, so retry once.
        if (read(position, buffer) || read(position, buffer))
            return true;
        throw check.damaged(position);
    }

    private boolean read(long position, ByteBuffer buffer)
    {
        if (readAndCompare(position, buffer))
            return true;

        StorageProvider.instance.invalidateFileSystemCache(channel.getFile());

        // Make sure reader does not see stale data.
        buffer.position(0).limit(0);
        return false;
    }

    private boolean readAndCompare(long position, ByteBuffer buffer)
    {
        try
        {
            super.readChunk(position, buffer);
        }
        catch (FSReadError e)
        {
            // A storage layer can open the file on the first read.
            if (e.getCause() instanceof NoSuchFileException)
                return false;
            throw e;
        }
        return buffer.limit() >= Math.min(buffer.capacity(), fileLength - position) && check.fits(position, buffer);
    }

    @Override
    public PageCheck pageCheck()
    {
        return check;
    }

    @Override
    public ReaderType type()
    {
        return ReaderType.CHECKED;
    }

    @Override
    public RebuffererFactory verifying()
    {
        return this;
    }

    @Override
    public RebuffererFactory verifyingSmallestChunks()
    {
        return this;
    }
}
