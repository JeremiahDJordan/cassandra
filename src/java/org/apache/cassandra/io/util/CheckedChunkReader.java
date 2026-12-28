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

/**
 * Compares each page that is read. The chunk cache has only pages that were compared then, and those that are read past it are compared, too. A file that is gone or too short counts
 * as one that isn't as it was written.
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
    public void readChunk(long position, ByteBuffer buffer)
    {
        // on a remote storage a damaged transfer is more likely than a damaged file
        if (!read(position, buffer) && !read(position, buffer))
            throw check.damaged(position);
    }

    private boolean read(long position, ByteBuffer buffer)
    {
        try
        {
            super.readChunk(position, buffer);
        }
        catch (FSReadError e)
        {
            // a storage can open the file at the first read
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
}
