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
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Lightweight reusable big-endian cursor over a page-checked {@link FileHandle} (mmap via
 * {@link org.apache.cassandra.io.util.CheckedMmapRebufferer} or chunk-cached via
 * {@link org.apache.cassandra.io.util.CheckedChunkReader}). Transparently skips the 4-byte inline
 * CRC32C trailer at bytes {@code 4092..4095} of every 4 KiB page while exposing zero-copy
 * {@link ByteBuffer} access when bytes fit inside one usable page.
 */
@NotThreadSafe
public final class V10RebuffererCursor implements Closeable
{
    private Rebufferer rebufferer;
    private long fileLength;
    private String filePath;

    private Rebufferer.BufferHolder holder = Rebufferer.EMPTY;
    private ByteBuffer buffer = Rebufferer.EMPTY.buffer();
    private long bufferStart = 0L;
    private long bufferEnd = 0L;
    private long position = 0L;

    /** Creates an unattached reusable cursor; call {@link #attach(FileHandle)} before reading. */
    public V10RebuffererCursor()
    {
    }

    public V10RebuffererCursor(FileHandle fileHandle)
    {
        attach(fileHandle);
    }

    /**
     * @param rebufferer reads the file, closed with this cursor
     */
    public V10RebuffererCursor(FileHandle fileHandle, Rebufferer rebufferer)
    {
        attach(fileHandle, rebufferer);
    }

    public void attach(FileHandle fileHandle)
    {
        attach(fileHandle, fileHandle.instantiateRebufferer(null, ReadPattern.RANDOM));
    }

    private void attach(FileHandle fileHandle, Rebufferer rebufferer)
    {
        detach();
        this.rebufferer = rebufferer;
        this.fileLength = fileHandle.dataLength();
        this.filePath = fileHandle.path();
        this.position = 0L;
    }

    public void releaseBuffer()
    {
        if (holder != Rebufferer.EMPTY)
        {
            holder.release();
            holder = Rebufferer.EMPTY;
            buffer = Rebufferer.EMPTY.buffer();
            bufferStart = 0L;
            bufferEnd = 0L;
        }
    }

    public void detach()
    {
        try
        {
            releaseBuffer();
        }
        finally
        {
            if (rebufferer != null)
            {
                rebufferer.closeReader();
                rebufferer = null;
            }
        }
    }

    @Override
    public void close()
    {
        detach();
    }

    public long fileLength()
    {
        return fileLength;
    }

    public String filePath()
    {
        return filePath;
    }

    public long position()
    {
        return position;
    }

    public void seek(long pos) throws IOException
    {
        if (pos < 0L || pos > fileLength)
            throw new EOFException("Seek out of bounds: " + pos + " (fileLength=" + fileLength + ") in " + filePath);
        this.position = pos;
    }

    public void skip(long payloadBytes) throws IOException
    {
        if (payloadBytes < 0L)
            throw new IllegalArgumentException("Negative skip: " + payloadBytes);
        if (payloadBytes == 0L)
            return;
        long target = V10PageChecksums.advancePayloadPos(position, payloadBytes);
        if (target > fileLength)
            throw new EOFException("Skip out of bounds: " + target + " (fileLength=" + fileLength + ") in " + filePath);
        this.position = target;
    }

    public void alignInPage(int align) throws IOException
    {
        long target = V10PageChecksums.alignInPage(position, align);
        if (target > fileLength)
            throw new EOFException("Align out of bounds: " + target + " (fileLength=" + fileLength + ") in " + filePath);
        this.position = target;
    }

    public void alignForEntryInPage(int entryBytes) throws IOException
    {
        if (V10PageChecksums.usableBytesLeftInPage(position) < entryBytes)
        {
            long nextPage = PageAware.padded(position);
            if (nextPage > fileLength)
                throw new EOFException("Page align out of bounds: " + nextPage + " in " + filePath);
            this.position = nextPage;
        }
    }

    public void ensureLoaded(long targetPos) throws IOException
    {
        if (targetPos < 0L || targetPos >= fileLength)
            throw new EOFException("Read past EOF at " + targetPos + " (fileLength=" + fileLength + ") in " + filePath);

        if (targetPos < bufferStart || targetPos >= bufferEnd)
        {
            if (holder != Rebufferer.EMPTY)
            {
                holder.release();
                holder = Rebufferer.EMPTY;
                buffer = Rebufferer.EMPTY.buffer();
                bufferStart = 0L;
                bufferEnd = 0L;
            }
            Rebufferer.BufferHolder next = rebufferer.rebuffer(targetPos);
            ByteBuffer buf = next.buffer();
            long start = next.offset();
            long end = start + buf.limit();
            if (targetPos < start || targetPos >= end)
            {
                next.release();
                throw new EOFException("Rebufferer returned invalid range [" + start + ", " + end + ") for " + targetPos + " in " + filePath);
            }
            holder = next;
            buffer = buf;
            bufferStart = start;
            bufferEnd = end;
        }
    }

    private void advanceAfterUsable(int consumed)
    {
        position += consumed;
        if ((position & V10PageChecksums.PAGE_MASK) == V10PageChecksums.USABLE_PAGE_BYTES)
            position += V10PageChecksums.CRC_BYTES;
    }

    /**
     * Buffers {@code targetPos} and returns the relative offset into {@link #currentBuffer()}
     * when {@code len} payload bytes lie contiguously inside a single usable page ({@code < 4092}),
     * or {@code -1} if they cross a page or buffer boundary.
     */
    public int contiguousOffset(long targetPos, int len) throws IOException
    {
        ensureLoaded(targetPos);
        if (len <= 0)
            return (int) (targetPos - bufferStart);
        int offInPage = (int) (targetPos & V10PageChecksums.PAGE_MASK);
        if (offInPage + len > V10PageChecksums.USABLE_PAGE_BYTES)
            return -1;
        long end = targetPos + len;
        if (end <= bufferEnd)
            return (int) (targetPos - bufferStart);
        return -1;
    }

    public ByteBuffer currentBuffer()
    {
        return buffer;
    }

    public long currentBufferStart()
    {
        return bufferStart;
    }

    public long currentBufferEnd()
    {
        return bufferEnd;
    }

    public byte readByte() throws IOException
    {
        if ((position & V10PageChecksums.PAGE_MASK) >= V10PageChecksums.USABLE_PAGE_BYTES)
            position = PageAware.padded(position);
        ensureLoaded(position);
        byte v = buffer.get((int) (position - bufferStart));
        advanceAfterUsable(1);
        return v;
    }

    public int readUnsignedByte() throws IOException
    {
        return readByte() & 0xFF;
    }

    public int readUnsignedShort() throws IOException
    {
        int rel = contiguousOffset(position, Short.BYTES);
        if (rel >= 0)
        {
            int v = buffer.getShort(rel) & 0xFFFF;
            advanceAfterUsable(Short.BYTES);
            return v;
        }
        int b0 = readUnsignedByte();
        int b1 = readUnsignedByte();
        return (b0 << 8) | b1;
    }

    public int readInt() throws IOException
    {
        int rel = contiguousOffset(position, Integer.BYTES);
        if (rel >= 0)
        {
            int v = buffer.getInt(rel);
            advanceAfterUsable(Integer.BYTES);
            return v;
        }
        int b0 = readUnsignedByte();
        int b1 = readUnsignedByte();
        int b2 = readUnsignedByte();
        int b3 = readUnsignedByte();
        return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
    }

    public long readLong() throws IOException
    {
        int rel = contiguousOffset(position, Long.BYTES);
        if (rel >= 0)
        {
            long v = buffer.getLong(rel);
            advanceAfterUsable(Long.BYTES);
            return v;
        }
        long hi = readInt() & 0xFFFFFFFFL;
        long lo = readInt() & 0xFFFFFFFFL;
        return (hi << 32) | lo;
    }

    public int readIntAt(long targetPos) throws IOException
    {
        int rel = contiguousOffset(targetPos, Integer.BYTES);
        if (rel >= 0)
            return buffer.getInt(rel);
        long saved = position;
        try
        {
            seek(targetPos);
            return readInt();
        }
        finally
        {
            position = saved;
        }
    }

    public long readLongAt(long targetPos) throws IOException
    {
        int rel = contiguousOffset(targetPos, Long.BYTES);
        if (rel >= 0)
            return buffer.getLong(rel);
        long saved = position;
        try
        {
            seek(targetPos);
            return readLong();
        }
        finally
        {
            position = saved;
        }
    }

    public void readBytes(byte[] dst, int dstOff, int len) throws IOException
    {
        int rem = len;
        int out = dstOff;
        while (rem > 0)
        {
            if ((position & V10PageChecksums.PAGE_MASK) >= V10PageChecksums.USABLE_PAGE_BYTES)
                position = PageAware.padded(position);
            ensureLoaded(position);
            int rel = (int) (position - bufferStart);
            int availInBuf = (int) Math.min(rem, bufferEnd - position);
            int availInPage = V10PageChecksums.usableBytesLeftInPage(position);
            int take = Math.min(availInBuf, availInPage);
            FastByteOperations.copy(buffer, rel, dst, out, take);
            out += take;
            rem -= take;
            advanceAfterUsable(take);
        }
    }

    public void readBytesAt(long targetPos, byte[] dst, int dstOff, int len) throws IOException
    {
        int rel = contiguousOffset(targetPos, len);
        if (rel >= 0)
        {
            FastByteOperations.copy(buffer, rel, dst, dstOff, len);
            return;
        }
        long saved = position;
        try
        {
            seek(targetPos);
            readBytes(dst, dstOff, len);
        }
        finally
        {
            position = saved;
        }
    }

    public long readUnsignedVInt() throws IOException
    {
        int rel = contiguousOffset(position, 9);
        if (rel >= 0)
        {
            ByteBuffer buf = buffer;
            byte firstByte = buf.get(rel);
            if (firstByte >= 0)
            {
                advanceAfterUsable(1);
                return firstByte;
            }
            int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
            if (extra > 8)
                throw new CorruptIndexException("Overflowed unsigned VLong at position " + position, filePath);
            long retval = firstByte & (0xFFL >>> (extra + 1));
            for (int i = 1; i <= extra; i++)
                retval = (retval << 8) | (buf.get(rel + i) & 0xFFL);
            advanceAfterUsable(extra + 1);
            return retval;
        }
        int firstByte = readByte();
        if (firstByte >= 0)
            return firstByte;
        int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
        if (extra > 8)
            throw new CorruptIndexException("Overflowed unsigned VLong at position " + position, filePath);
        long retval = firstByte & (0xFFL >>> (extra + 1));
        for (int i = 0; i < extra; i++)
            retval = (retval << 8) | readUnsignedByte();
        return retval;
    }

    public int readUnsignedVInt32() throws IOException
    {
        long v = readUnsignedVInt();
        if (v < 0L || v > Integer.MAX_VALUE)
            throw new CorruptIndexException("Unsigned VInt out of 32-bit range: " + v, filePath);
        return (int) v;
    }

    /**
     * Reads a Cassandra big-endian unsigned VInt from {@code buf} at {@code off}, validating bounds
     * against {@code limit}.
     */
    public static int readVInt(ByteBuffer buf, int off, int limit, String filePath) throws CorruptIndexException
    {
        if (off < 0 || off >= limit)
            throw new CorruptIndexException("Truncated VInt at offset " + off, filePath);
        byte firstByte = buf.get(off);
        if (firstByte >= 0)
            return firstByte;
        int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
        if (extra > 4 || off + extra >= limit)
            throw new CorruptIndexException("Truncated or out-of-range VInt at offset " + off, filePath);
        long retval = firstByte & (0xFFL >>> (extra + 1));
        for (int i = 1; i <= extra; i++)
            retval = (retval << 8) | (buf.get(off + i) & 0xFFL);
        if (retval > Integer.MAX_VALUE)
            throw new CorruptIndexException("VInt exceeds 32-bit range: " + retval, filePath);
        return (int) retval;
    }

    /** Returns the encoded byte length (1..9) of the unsigned VInt starting at {@code buf[off]}. */
    public static int unsignedVIntSize(ByteBuffer buf, int off)
    {
        byte firstByte = buf.get(off);
        return firstByte >= 0 ? 1 : Integer.numberOfLeadingZeros(~(firstByte << 24)) + 1;
    }
}
