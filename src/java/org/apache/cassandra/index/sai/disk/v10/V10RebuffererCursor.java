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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Rebufferer;

/**
 * Lightweight retained-chunk cursor over a {@link Rebufferer} with little-endian primitive reads
 * and zero-copy direct slice checks for SAI format JA hot paths.
 */
public final class V10RebuffererCursor implements Closeable
{
    private final Rebufferer rebufferer;
    private final boolean ownsRebufferer;
    private final long fileLength;

    private Rebufferer.BufferHolder holder = Rebufferer.EMPTY;
    private ByteBuffer buffer = Rebufferer.EMPTY.buffer();
    private long bufferOffset = 0L;
    private int bufferLimit = 0;
    private long position = 0L;
    private boolean closed = false;

    public V10RebuffererCursor(FileHandle fileHandle)
    {
        this(fileHandle.rebuffererFactory().instantiateRebufferer(false), true);
    }

    public V10RebuffererCursor(Rebufferer rebufferer, boolean ownsRebufferer)
    {
        this.rebufferer = rebufferer;
        this.ownsRebufferer = ownsRebufferer;
        this.fileLength = rebufferer.fileLength();
    }

    public long fileLength()
    {
        return fileLength;
    }

    public long position()
    {
        return position;
    }

    public void seek(long pos)
    {
        this.position = pos;
    }

    public void skip(long bytes)
    {
        this.position += bytes;
    }

    /**
     * Positions the retained buffer so {@code pos} lies within it and returns its index in {@link #currentBuffer()}.
     */
    public int ensureAt(long pos) throws IOException
    {
        if (pos < 0 || pos >= fileLength)
            throw new EOFException("Attempted to read past end of file at " + pos + " (length " + fileLength + ')');

        long rel = pos - bufferOffset;
        if (rel < 0 || rel >= bufferLimit)
        {
            rebuffer(pos);
            rel = pos - bufferOffset;
            if (rel < 0 || rel >= bufferLimit)
                throw new EOFException("Rebuffer at " + pos + " yielded range [" + bufferOffset + ", " + (bufferOffset + bufferLimit) + ')');
        }
        return (int) rel;
    }

    /**
     * If {@code [pos, pos + len)} fits entirely in the current (or newly rebuffered) chunk, returns
     * the starting offset within {@link #currentBuffer()}, otherwise returns {@code -1}.
     */
    public int contiguousOffset(long pos, int len) throws IOException
    {
        if (len == 0)
            return 0;
        if (pos < 0 || pos + len > fileLength)
            throw new EOFException("Read [" + pos + ", " + (pos + len) + ") exceeds file length " + fileLength);

        long rel = pos - bufferOffset;
        if (rel < 0 || rel + len > bufferLimit)
        {
            rebuffer(pos);
            rel = pos - bufferOffset;
            if (rel < 0 || rel + len > bufferLimit)
                return -1;
        }
        return (int) rel;
    }

    public ByteBuffer currentBuffer()
    {
        return buffer;
    }

    private void rebuffer(long pos)
    {
        holder.release();
        holder = Rebufferer.EMPTY;
        buffer = Rebufferer.EMPTY.buffer();
        bufferLimit = 0;

        Rebufferer.BufferHolder next = rebufferer.rebuffer(pos);
        holder = next;
        buffer = next.buffer().duplicate().order(ByteOrder.LITTLE_ENDIAN);
        bufferOffset = next.offset();
        bufferLimit = buffer.limit();
    }

    public byte readByte() throws IOException
    {
        int off = ensureAt(position);
        position++;
        return buffer.get(off);
    }

    public int readUnsignedByte() throws IOException
    {
        return readByte() & 0xFF;
    }

    public short readShortLE() throws IOException
    {
        int off = contiguousOffset(position, Short.BYTES);
        if (off >= 0)
        {
            position += Short.BYTES;
            return buffer.getShort(off);
        }
        int b0 = readUnsignedByte();
        int b1 = readUnsignedByte();
        return (short) (b0 | (b1 << 8));
    }

    public int readUnsignedShortLE() throws IOException
    {
        return readShortLE() & 0xFFFF;
    }

    public int readIntLE() throws IOException
    {
        int off = contiguousOffset(position, Integer.BYTES);
        if (off >= 0)
        {
            position += Integer.BYTES;
            return buffer.getInt(off);
        }
        int b0 = readUnsignedByte();
        int b1 = readUnsignedByte();
        int b2 = readUnsignedByte();
        int b3 = readUnsignedByte();
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    public int readIntLEAt(long pos) throws IOException
    {
        int off = contiguousOffset(pos, Integer.BYTES);
        if (off >= 0)
            return buffer.getInt(off);
        long saved = position;
        position = pos;
        try
        {
            return readIntLE();
        }
        finally
        {
            position = saved;
        }
    }

    public long readLongLE() throws IOException
    {
        int off = contiguousOffset(position, Long.BYTES);
        if (off >= 0)
        {
            position += Long.BYTES;
            return buffer.getLong(off);
        }
        long lo = readIntLE() & 0xFFFFFFFFL;
        long hi = readIntLE() & 0xFFFFFFFFL;
        return lo | (hi << 32);
    }

    public long readLongLEAt(long pos) throws IOException
    {
        int off = contiguousOffset(pos, Long.BYTES);
        if (off >= 0)
            return buffer.getLong(off);
        long saved = position;
        position = pos;
        try
        {
            return readLongLE();
        }
        finally
        {
            position = saved;
        }
    }

    /**
     * Reads a standard 7-bit little-endian unsigned varint (LEB128).
     */
    public int readVInt() throws IOException
    {
        int b = readByte();
        if (b >= 0)
            return b;
        int value = b & 0x7F;
        int shift = 7;
        while (shift <= 28)
        {
            b = readByte();
            value |= (b & 0x7F) << shift;
            if (b >= 0)
                return value;
            shift += 7;
        }
        throw new IOException("Malformed VInt at position " + position);
    }

    public void readBytes(byte[] dst, int dstOff, int len) throws IOException
    {
        readBytesAt(position, dst, dstOff, len);
        position += len;
    }

    public void readBytesAt(long pos, byte[] dst, int dstOff, int len) throws IOException
    {
        if (len == 0)
            return;
        int remaining = len;
        long curPos = pos;
        int curDst = dstOff;
        while (remaining > 0)
        {
            int off = ensureAt(curPos);
            int available = bufferLimit - off;
            int toCopy = Math.min(remaining, available);
            ByteBuffer dup = buffer.duplicate();
            dup.position(off).limit(off + toCopy);
            dup.get(dst, curDst, toCopy);
            curPos += toCopy;
            curDst += toCopy;
            remaining -= toCopy;
        }
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        try
        {
            holder.release();
        }
        finally
        {
            holder = Rebufferer.EMPTY;
            buffer = Rebufferer.EMPTY.buffer();
            bufferLimit = 0;
            if (ownsRebufferer)
                rebufferer.closeReader();
        }
    }
}
