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
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;

/**
 * A file channel that writes at most {@link #maxWrite} bytes at a time and, once {@link #spaceLeft} bytes have been
 * written, fails writes as on a full disk.
 */
public class ShortWriteChannel extends FileChannel
{
    private final FileChannel channel;
    public int maxWrite = Integer.MAX_VALUE;
    public long spaceLeft = Long.MAX_VALUE;

    public ShortWriteChannel(FileChannel channel)
    {
        this.channel = channel;
    }

    @Override
    public int write(ByteBuffer src, long position) throws IOException
    {
        return write(src, position, maxWrite);
    }

    private int write(ByteBuffer src, long position, long max) throws IOException
    {
        if (spaceLeft == 0 && src.hasRemaining())
            throw new IOException("No space left on device");
        ByteBuffer part = src.duplicate();
        part.limit(part.position() + (int) Math.min(part.remaining(), Math.min(max, spaceLeft)));
        int written = channel.write(part, position);
        src.position(part.position());
        spaceLeft -= written;
        return written;
    }

    @Override
    public int write(ByteBuffer src) throws IOException
    {
        int written = write(src, channel.position());
        channel.position(channel.position() + written);
        return written;
    }

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) throws IOException
    {
        long written = 0;
        for (int i = offset; i < offset + length && written < maxWrite && (written == 0 || spaceLeft > 0); i++)
        {
            int count = write(srcs[i], channel.position(), maxWrite - written);
            channel.position(channel.position() + count);
            written += count;
            if (srcs[i].hasRemaining())
                break;
        }
        return written;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException
    {
        return channel.read(dst);
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) throws IOException
    {
        return channel.read(dsts, offset, length);
    }

    @Override
    public int read(ByteBuffer dst, long position) throws IOException
    {
        return channel.read(dst, position);
    }

    @Override
    public long position() throws IOException
    {
        return channel.position();
    }

    @Override
    public FileChannel position(long newPosition) throws IOException
    {
        channel.position(newPosition);
        return this;
    }

    @Override
    public long size() throws IOException
    {
        return channel.size();
    }

    @Override
    public FileChannel truncate(long size) throws IOException
    {
        channel.truncate(size);
        return this;
    }

    @Override
    public void force(boolean metaData) throws IOException
    {
        channel.force(metaData);
    }

    @Override
    public long transferTo(long position, long count, WritableByteChannel target) throws IOException
    {
        return channel.transferTo(position, count, target);
    }

    @Override
    public long transferFrom(ReadableByteChannel src, long position, long count)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException
    {
        return channel.map(mode, position, size);
    }

    @Override
    public FileLock lock(long position, long size, boolean shared) throws IOException
    {
        return channel.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(long position, long size, boolean shared) throws IOException
    {
        return channel.tryLock(position, size, shared);
    }

    @Override
    protected void implCloseChannel() throws IOException
    {
        channel.close();
    }
}
