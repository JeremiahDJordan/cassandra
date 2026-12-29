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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.UnbufferedDataOutputStreamPlus;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexOutput;

/**
 * Big-endian reader cursor over a {@link V10PageSource} with zero-copy {@link ByteBuffer} access.
 * Page lifetime and invalidation stay owned by the underlying {@link V10PageSource}.
 */
@NotThreadSafe
public final class V10PageCursor
{
    private final V10PageSource source;
    private final long fileLength;
    private final String filePath;
    private long position;

    public V10PageCursor(V10PageSource source)
    {
        this.source = source;
        this.fileLength = source.length();
        this.filePath = source.filePath();
        this.position = 0L;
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

    public void skip(long bytes) throws IOException
    {
        if (bytes < 0L)
            throw new IllegalArgumentException("Negative skip: " + bytes);
        long target = position + bytes;
        if (target < 0L || target > fileLength)
            throw new EOFException("Skip out of bounds: " + target + " (fileLength=" + fileLength + ") in " + filePath);
        this.position = target;
    }

    /**
     * @return the byte offset in {@link #currentBuffer()} when {@code len} bytes at {@code targetPos} are
     *         already in the currently loaded page without switching pages, or {@code -1} otherwise
     */
    public int loadedOffset(long targetPos, int len)
    {
        if (targetPos < 0L || len <= 0 || targetPos > fileLength - len)
            return -1;
        return source.loadedOffset(targetPos, len);
    }

    /**
     * Loads the page of {@code targetPos} and returns its byte offset in {@link #currentBuffer()} if {@code len}
     * bytes fit inside that page, or {@code -1} otherwise.
     */
    public int contiguousOffset(long targetPos, int len) throws IOException
    {
        if (targetPos < 0L || len < 0 || targetPos + len > fileLength)
            throw new EOFException("Read past EOF at " + targetPos + " (len=" + len + ", fileLength=" + fileLength + ") in " + filePath);
        return source.contiguousOffset(targetPos, len);
    }

    public void release()
    {
        source.release();
    }

    public ByteBuffer currentBuffer()
    {
        return source.bigEndianPage();
    }

    public int currentPageRemaining(long targetPos)
    {
        return source.pageRemaining(targetPos);
    }

    public byte readByte() throws IOException
    {
        int rel = source.contiguousOffset(position, 1);
        byte v = source.bigEndianPage().get(rel);
        position++;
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
            int v = currentBuffer().getShort(rel) & 0xFFFF;
            position += Short.BYTES;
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
            int v = currentBuffer().getInt(rel);
            position += Integer.BYTES;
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
            long v = currentBuffer().getLong(rel);
            position += Long.BYTES;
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
            return currentBuffer().getInt(rel);
        long saved = position;
        try
        {
            seek(targetPos);
            return readInt();
        }
        finally
        {
            seek(saved);
        }
    }

    public long readLongAt(long targetPos) throws IOException
    {
        int rel = contiguousOffset(targetPos, Long.BYTES);
        if (rel >= 0)
            return currentBuffer().getLong(rel);
        long saved = position;
        try
        {
            seek(targetPos);
            return readLong();
        }
        finally
        {
            seek(saved);
        }
    }

    public void readBytes(byte[] dst, int dstOff, int len) throws IOException
    {
        if (len == 0)
            return;
        if (position + len > fileLength)
            throw new EOFException("Read past EOF at " + position + " (len=" + len + ", fileLength=" + fileLength + ") in " + filePath);
        int rel = source.contiguousOffset(position, len);
        if (rel >= 0)
        {
            FastByteOperations.copy(source.bigEndianPage(), rel, dst, dstOff, len);
            position += len;
            return;
        }
        source.readBytes(position, dst, dstOff, len);
        position += len;
    }

    public void readBytesAt(long targetPos, byte[] dst, int dstOff, int len) throws IOException
    {
        if (len == 0)
            return;
        int rel = contiguousOffset(targetPos, len);
        if (rel >= 0)
        {
            FastByteOperations.copy(currentBuffer(), rel, dst, dstOff, len);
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
            seek(saved);
        }
    }

    public long readUnsignedVInt() throws IOException
    {
        if (position + 9 <= fileLength)
        {
            int rel = source.contiguousOffset(position, 9);
            if (rel >= 0)
            {
                ByteBuffer buf = source.bigEndianPage();
                byte firstByte = buf.get(rel);
                if (firstByte >= 0)
                {
                    position++;
                    return firstByte;
                }
                int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
                if (extra > 8)
                    throw new CorruptIndexException("Overflowed unsigned VLong at position " + position, filePath);
                long retval = firstByte & (0xFFL >>> (extra + 1));
                for (int i = 1; i <= extra; i++)
                    retval = (retval << 8) | (buf.get(rel + i) & 0xFFL);
                position += extra + 1;
                return retval;
            }
        }
        byte firstByte = readByte();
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

    public static long readVLong(ByteBuffer buf, int off, int limit, String filePath) throws CorruptIndexException
    {
        if (off < 0 || off >= limit)
            throw new CorruptIndexException("Truncated VLong at offset " + off, filePath);
        byte firstByte = buf.get(off);
        if (firstByte >= 0)
            return firstByte;
        int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
        if (extra > 8 || off + extra >= limit)
            throw new CorruptIndexException("Truncated or overflowed VLong at offset " + off, filePath);
        long retval = firstByte & (0xFFL >>> (extra + 1));
        for (int i = 1; i <= extra; i++)
            retval = (retval << 8) | (buf.get(off + i) & 0xFFL);
        return retval;
    }

    public static int unsignedVIntSize(ByteBuffer buf, int off)
    {
        byte firstByte = buf.get(off);
        return firstByte >= 0 ? 1 : Integer.numberOfLeadingZeros(~(firstByte << 24)) + 1;
    }

    /**
     * Page-aligned big-endian {@link org.apache.cassandra.io.util.DataOutputPlus} writing to an {@link IndexOutput}.
     */
    public static final class PageAwareOutput extends UnbufferedDataOutputStreamPlus
    {
        private static final byte[] ZERO_PAGE = new byte[PageAware.PAGE_SIZE];

        private final IndexOutput delegate;
        private final byte[] small = new byte[Long.BYTES];

        public PageAwareOutput(IndexOutput delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public long position()
        {
            return delegate.getFilePointer();
        }

        @Override
        public boolean hasPosition()
        {
            return true;
        }

        @Override
        public int maxBytesInPage()
        {
            return PageAware.PAGE_SIZE;
        }

        @Override
        public long paddedPosition()
        {
            return PageAware.padded(position());
        }

        @Override
        public int bytesLeftInPage()
        {
            return PageAware.bytesLeftInPage(position());
        }

        @Override
        public void padToPageBoundary() throws IOException
        {
            int left = bytesLeftInPage();
            if (left < PageAware.PAGE_SIZE)
                delegate.writeBytes(ZERO_PAGE, 0, left);
        }

        public void alignInPage(int align) throws IOException
        {
            int offInPage = PageAware.PAGE_SIZE - bytesLeftInPage();
            int pad = (-offInPage) & (align - 1);
            if (offInPage + pad + align > PageAware.PAGE_SIZE)
                padToPageBoundary();
            else if (pad > 0)
                delegate.writeBytes(ZERO_PAGE, 0, pad);
        }

        @Override
        public void write(int b) throws IOException
        {
            delegate.writeByte((byte) b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException
        {
            if (len > 0)
                delegate.writeBytes(b, off, len);
        }

        @Override
        public void writeShort(int v) throws IOException
        {
            small[0] = (byte) (v >>> 8);
            small[1] = (byte) v;
            delegate.writeBytes(small, 0, Short.BYTES);
        }

        @Override
        public void writeInt(int v) throws IOException
        {
            small[0] = (byte) (v >>> 24);
            small[1] = (byte) (v >>> 16);
            small[2] = (byte) (v >>> 8);
            small[3] = (byte) v;
            delegate.writeBytes(small, 0, Integer.BYTES);
        }

        @Override
        public void writeLong(long v) throws IOException
        {
            small[0] = (byte) (v >>> 56);
            small[1] = (byte) (v >>> 48);
            small[2] = (byte) (v >>> 40);
            small[3] = (byte) (v >>> 32);
            small[4] = (byte) (v >>> 24);
            small[5] = (byte) (v >>> 16);
            small[6] = (byte) (v >>> 8);
            small[7] = (byte) v;
            delegate.writeBytes(small, 0, Long.BYTES);
        }

        @Override
        public void write(ByteBuffer buffer) throws IOException
        {
            int len = buffer.remaining();
            if (len == 0)
                return;
            if (buffer.hasArray())
            {
                delegate.writeBytes(buffer.array(), buffer.arrayOffset() + buffer.position(), len);
                return;
            }
            ByteBuffer dup = buffer.duplicate();
            byte[] copy = new byte[Math.min(len, PageAware.PAGE_SIZE)];
            while (dup.hasRemaining())
            {
                int take = Math.min(dup.remaining(), copy.length);
                dup.get(copy, 0, take);
                delegate.writeBytes(copy, 0, take);
            }
        }
    }

    /**
     * {@link Rebufferer} reading 4 KiB pages through a {@link V10PageSource}.
     */
    public static final class InputRebufferer implements Rebufferer, Rebufferer.BufferHolder
    {
        private final V10PageSource source;
        private final long fileLength;
        private ByteBuffer current = Rebufferer.EMPTY.buffer();
        private long currentOffset;

        public InputRebufferer(V10PageSource source)
        {
            this.source = source;
            this.fileLength = source.length();
        }

        @Override
        public BufferHolder rebuffer(long position)
        {
            long pageStart = PageAware.pageStart(position);
            int pageLen = (int) Math.min(PageAware.PAGE_SIZE, fileLength - pageStart);
            try
            {
                if (pageStart < 0L || pageLen <= 0)
                    throw new EOFException("Read past EOF at " + position + " (length=" + fileLength + ") in " + source.filePath());
                int rel = source.contiguousOffset(pageStart, pageLen);
                if (rel >= 0)
                {
                    ByteBuffer slice = source.bigEndianPage().duplicate().order(ByteOrder.BIG_ENDIAN);
                    slice.position(rel).limit(rel + pageLen);
                    current = slice.slice().order(ByteOrder.BIG_ENDIAN);
                    currentOffset = pageStart;
                    return this;
                }
                byte[] tmp = new byte[pageLen];
                source.readBytes(pageStart, tmp, 0, pageLen);
                current = ByteBuffer.wrap(tmp).order(ByteOrder.BIG_ENDIAN);
                currentOffset = pageStart;
                return this;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public ByteBuffer buffer()
        {
            return current;
        }

        @Override
        public long offset()
        {
            return currentOffset;
        }

        @Override
        public void release()
        {
            current = Rebufferer.EMPTY.buffer();
        }

        @Override
        public void closeReader()
        {
            current = Rebufferer.EMPTY.buffer();
        }

        @Override
        public void close()
        {
            current = Rebufferer.EMPTY.buffer();
        }

        @Override
        public ChannelProxy channel()
        {
            return null;
        }

        @Override
        public long fileLength()
        {
            return fileLength;
        }

        @Override
        public double getCrcCheckChance()
        {
            return 0;
        }

        @Override
        public long adjustPosition(long position)
        {
            return position;
        }

        @Override
        public long positionForSkip(long currentPosition, int bytesToSkip)
        {
            return currentPosition + bytesToSkip;
        }

        @Override
        public long remainingBytes(long position)
        {
            return Math.max(0L, fileLength - position);
        }
    }
}
