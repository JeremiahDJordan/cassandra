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

package org.apache.cassandra.index.sai.disk.v10.postings;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.lucene.index.CorruptIndexException;

/**
 * LEB128 unsigned VInt codec (7-bit LSB-first, MSB continuation bit) for format JA token positions,
 * with SWAR 8-byte-at-a-time value counting and interruptible intra-block skipping.
 */
public final class V10PositionsCodec
{
    public static final int MAX_VINT_BYTES = 5;
    private static final long MSB_MASK = 0x8080808080808080L;
    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private V10PositionsCodec()
    {
    }

    public static int leb128Size(int value)
    {
        if (value < 0)
            throw new IllegalArgumentException("Negative LEB128 value: " + value);
        if (value < (1 << 7))
            return 1;
        if (value < (1 << 14))
            return 2;
        if (value < (1 << 21))
            return 3;
        if (value < (1 << 28))
            return 4;
        return 5;
    }

    public static void writeLeb128(int value, DataOutputBuffer out) throws IOException
    {
        if (value < 0)
            throw new IllegalArgumentException("Negative LEB128 value: " + value);
        int v = value;
        while ((v & ~0x7F) != 0)
        {
            out.writeByte((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out.writeByte(v);
    }

    public static int writeLeb128(int value, byte[] dst, int off)
    {
        if (value < 0)
            throw new IllegalArgumentException("Negative LEB128 value: " + value);
        int v = value;
        int p = off;
        while ((v & ~0x7F) != 0)
        {
            dst[p++] = (byte) ((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        dst[p++] = (byte) v;
        return p;
    }

    /**
     * Decodes one non-negative 31-bit LEB128 unsigned VInt consuming all {@code len} bytes.
     */
    public static int decodeSingleLeb128(byte[] data, int off, int len)
    {
        if (data == null || off < 0 || len <= 0 || len > MAX_VINT_BYTES || off > data.length - len)
            throw new IllegalArgumentException("Invalid single LEB128 position slice [" + off + ", " + len + ")");
        int val = 0;
        int shift = 0;
        for (int i = 0; i < len; i++)
        {
            int b = data[off + i] & 0xFF;
            if (i == MAX_VINT_BYTES - 1 && (b & 0xF8) != 0)
                throw new IllegalArgumentException("LEB128 position exceeds 31-bit int range");
            val |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                if (i != len - 1)
                    throw new IllegalArgumentException("Expected single LEB128 position in " + len + " bytes, ended at " + (i + 1));
                return val;
            }
            shift += 7;
        }
        throw new IllegalArgumentException("Unterminated LEB128 position slice");
    }

    /**
     * Delta-encodes {@code count} non-decreasing non-negative positions from {@code positions[from .. from + count)}
     * as LEB128 unsigned VInts into {@code out} and returns the number of bytes written.
     */
    public static int encodePositions(int[] positions, int from, int count, DataOutputBuffer out) throws IOException
    {
        if (count <= 0)
            throw new IllegalArgumentException("Expected at least one position, got " + count);
        if (from < 0 || from > positions.length - count)
            throw new IllegalArgumentException("Invalid positions slice [" + from + ", " + count + ") for length " + positions.length);
        int startLen = out.getLength();
        int prev = 0;
        int end = from + count;
        for (int i = from; i < end; i++)
        {
            int pos = positions[i];
            if (pos < prev)
                throw new IllegalArgumentException("Positions must be non-negative and non-decreasing: prev=" + prev + ", cur=" + pos);
            writeLeb128(pos - prev, out);
            prev = pos;
        }
        return out.getLength() - startLen;
    }

    /**
     * Delta-encodes {@code count} non-decreasing non-negative positions directly into {@code out}
     * via a caller-supplied scratch buffer without allocating per row.
     */
    public static long encodePositions(int[] positions, int from, int count, byte[] scratch, DataOutputPlus out) throws IOException
    {
        if (count <= 0)
            throw new IllegalArgumentException("Expected at least one position, got " + count);
        if (from < 0 || from > positions.length - count)
            throw new IllegalArgumentException("Invalid positions slice [" + from + ", " + count + ") for length " + positions.length);
        long totalBytes = 0L;
        int p = 0;
        int limit = scratch.length - MAX_VINT_BYTES;
        int prev = 0;
        int end = from + count;
        for (int i = from; i < end; i++)
        {
            int pos = positions[i];
            if (pos < prev)
                throw new IllegalArgumentException("Positions must be non-negative and non-decreasing: prev=" + prev + ", cur=" + pos);
            p = writeLeb128(pos - prev, scratch, p);
            prev = pos;
            if (p > limit)
            {
                out.write(scratch, 0, p);
                totalBytes += p;
                p = 0;
            }
        }
        if (p > 0)
        {
            out.write(scratch, 0, p);
            totalBytes += p;
        }
        return totalBytes;
    }

    /**
     * Counts bytes with MSB clear (LEB128 value terminators) in {@code buf[off .. off + len)}
     * using SWAR 8-byte words.
     */
    public static int countTerminators(byte[] buf, int off, int len)
    {
        int p = off;
        int end = off + len;
        int count = 0;
        while (p + Long.BYTES <= end)
        {
            long word = (long) LONG_LE.get(buf, p);
            count += Long.bitCount(~word & MSB_MASK);
            p += Long.BYTES;
        }
        while (p < end)
        {
            if ((buf[p++] & 0x80) == 0)
                count++;
        }
        return count;
    }

    /**
     * Validates that {@code buf[off .. off + len)} holds valid LEB128 unsigned 31-bit values (at most
     * 5 bytes per value, fitting in {@code [0, Integer.MAX_VALUE]}), carrying {@code initialVarintBytes}
     * from a preceding chunk. Returns {@code ((long) completedCount << 32) | trailingVarintBytes}.
     */
    public static long validateChunk(byte[] buf, int off, int len, int initialVarintBytes)
    {
        if (buf == null || off < 0 || len < 0 || off > buf.length - len)
            throw new IllegalArgumentException("Invalid position slice [" + off + ", " + len + ") for length " + (buf == null ? -1 : buf.length));
        int p = off;
        int end = off + len;
        int count = 0;
        int varintBytes = initialVarintBytes;
        while (p + Long.BYTES <= end)
        {
            long word = (long) LONG_LE.get(buf, p);
            if ((word & MSB_MASK) == 0L)
            {
                if (varintBytes > 0)
                {
                    if (varintBytes == MAX_VINT_BYTES - 1 && (buf[p] & 0xF8) != 0)
                        throw new IllegalArgumentException("Overflowing LEB128 position value");
                    varintBytes = 0;
                }
                count += Long.BYTES;
                p += Long.BYTES;
                continue;
            }
            for (int k = 0; k < Long.BYTES; k++)
            {
                int b = buf[p++] & 0xFF;
                varintBytes++;
                if ((b & 0x80) == 0)
                {
                    if (varintBytes == MAX_VINT_BYTES && (b & 0xF8) != 0)
                        throw new IllegalArgumentException("Overflowing LEB128 position value");
                    varintBytes = 0;
                    count++;
                }
                else if (varintBytes >= MAX_VINT_BYTES)
                {
                    throw new IllegalArgumentException("LEB128 position value exceeds " + MAX_VINT_BYTES + " bytes");
                }
            }
        }
        while (p < end)
        {
            int b = buf[p++] & 0xFF;
            varintBytes++;
            if ((b & 0x80) == 0)
            {
                if (varintBytes == MAX_VINT_BYTES && (b & 0xF8) != 0)
                    throw new IllegalArgumentException("Overflowing LEB128 position value");
                varintBytes = 0;
                count++;
            }
            else if (varintBytes >= MAX_VINT_BYTES)
            {
                throw new IllegalArgumentException("LEB128 position value exceeds " + MAX_VINT_BYTES + " bytes");
            }
        }
        return ((long) count << 32) | (varintBytes & 0xFFFFFFFFL);
    }

    /**
     * Validates that {@code buf[off .. off + len)} holds exactly {@code expectedFreq} complete LEB128
     * unsigned 31-bit values (at most 5 bytes per value, fitting in {@code [0, Integer.MAX_VALUE]}),
     * throwing {@link IllegalArgumentException} on any mismatch or overflow.
     */
    public static void validateSlice(byte[] buf, int off, int len, int expectedFreq)
    {
        // most words occur once in a text, and not far from its start
        if (expectedFreq == 1 && buf != null && off >= 0 && off < buf.length && (len == 1 && buf[off] >= 0
                                                                  || len == 2 && off + 1 < buf.length && buf[off] < 0 && buf[off + 1] >= 0))
            return;
        validateLongSlice(buf, off, len, expectedFreq);
    }

    private static void validateLongSlice(byte[] buf, int off, int len, int expectedFreq)
    {
        if (expectedFreq <= 0)
            throw new IllegalArgumentException("Frequency must be positive, got " + expectedFreq);
        if (buf == null || off < 0 || len <= 0 || off > buf.length - len)
            throw new IllegalArgumentException("Invalid position slice [" + off + ", " + len + ") for length " + (buf == null ? -1 : buf.length));
        if ((buf[off + len - 1] & 0x80) != 0)
            throw new IllegalArgumentException("Truncated LEB128 position slice of length " + len);
        int count = (int) (validateChunk(buf, off, len, 0) >>> 32);
        if (count != expectedFreq)
            throw new IllegalArgumentException("Position count mismatch: expected " + expectedFreq + ", got " + count);
    }

    /**
     * Skips {@code valuesToSkip} LEB128 values inside {@code buf[off .. limit)} using SWAR 8-byte words.
     *
     * @return the byte offset immediately after the last skipped value
     */
    public static int skipLeb128Array(byte[] buf, int off, int limit, long valuesToSkip, String filePath) throws CorruptIndexException
    {
        int p = off;
        long remaining = valuesToSkip;
        while (remaining >= Long.BYTES && p + Long.BYTES <= limit)
        {
            long word = (long) LONG_LE.get(buf, p);
            remaining -= Long.bitCount(~word & MSB_MASK);
            p += Long.BYTES;
        }
        while (remaining > 0L && p < limit)
        {
            if ((buf[p++] & 0x80) == 0)
                remaining--;
        }
        if (remaining != 0L)
            throw new CorruptIndexException("Truncated inline position stream: expected " + remaining + " more positions", filePath);
        return p;
    }

    /**
     * Decodes {@code count} LEB128 delta-encoded positions from {@code buf[off .. limit)} into
     * {@code dst[dstOff .. dstOff + count)}, updating {@code state[0]} with the next byte offset
     * and {@code state[1]} with the running cumulative position.
     */
    public static void readPositionsArray(byte[] buf,
                                          int off,
                                          int limit,
                                          int count,
                                          int[] dst,
                                          int dstOff,
                                          int[] state,
                                          String filePath) throws CorruptIndexException
    {
        int p = off;
        int accum = state[1];
        for (int i = 0; i < count; i++)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated inline token positions at index " + i, filePath);
            byte b = buf[p++];
            int delta;
            if (b >= 0)
            {
                delta = b;
            }
            else
            {
                delta = b & 0x7F;
                if (p >= limit)
                    throw new CorruptIndexException("Truncated LEB128 token position", filePath);
                b = buf[p++];
                delta |= (b & 0x7F) << 7;
                if (b < 0)
                {
                    if (p >= limit)
                        throw new CorruptIndexException("Truncated LEB128 token position", filePath);
                    b = buf[p++];
                    delta |= (b & 0x7F) << 14;
                    if (b < 0)
                    {
                        if (p >= limit)
                            throw new CorruptIndexException("Truncated LEB128 token position", filePath);
                        b = buf[p++];
                        delta |= (b & 0x7F) << 21;
                        if (b < 0)
                        {
                            if (p >= limit)
                                throw new CorruptIndexException("Truncated LEB128 token position", filePath);
                            b = buf[p++];
                            if ((b & 0xF8) != 0)
                                throw new CorruptIndexException("Overflowed LEB128 token position", filePath);
                            delta |= (b & 0x07) << 28;
                        }
                    }
                }
            }
            accum += delta;
            if (accum < 0)
                throw new CorruptIndexException("Overflowed cumulative token position", filePath);
            dst[dstOff + i] = accum;
        }
        state[0] = p;
        state[1] = accum;
    }

    /**
     * Skips {@code valuesToSkip} LEB128 values starting at {@code startOffset} up to {@code blockEnd},
     * counting skipped bytes and checking both {@code checkAborted} and {@code remainingByteBudget}
     * inside the SWAR skip loop so multi-megabyte rows abort cleanly mid-skip.
     */
    public static long skipLeb128Cursor(V10PageCursor cursor,
                                        long startOffset,
                                        long blockEnd,
                                        long valuesToSkip,
                                        long remainingByteBudget,
                                        @Nullable Runnable checkAborted,
                                        @Nullable long[] bytesSkippedOut) throws IOException
    {
        if (valuesToSkip <= 0L)
            return startOffset;
        String path = cursor.filePath();
        long pos = startOffset;
        long remaining = valuesToSkip;
        long skippedBytes = 0L;
        int checkCounter = 0;

        while (remaining > 0L)
        {
            if (pos >= blockEnd)
                throw new CorruptIndexException("Truncated position block: expected " + remaining + " more positions before " + blockEnd, path);
            if (checkAborted != null)
                checkAborted.run();

            long availInBlock = blockEnd - pos;
            long maxAdvance = remainingByteBudget == Long.MAX_VALUE
                              ? availInBlock
                              : Math.min(availInBlock, remainingByteBudget - skippedBytes);
            if (maxAdvance <= 0L)
                throw new AbortedOperationException();

            int rel = cursor.contiguousOffset(pos, 1);
            ByteBuffer buf = cursor.currentBuffer();
            int pageAvail = Math.min(buf.limit() - rel, cursor.currentPageRemaining(pos));
            int chunkLen = (int) Math.min(pageAvail, maxAdvance);
            int p = rel;
            int lim = rel + chunkLen;

            while (remaining >= Long.BYTES && p + Long.BYTES <= lim)
            {
                long word = buf.getLong(p);
                remaining -= Long.bitCount(~word & MSB_MASK);
                p += Long.BYTES;
                if ((++checkCounter & 127) == 0 && checkAborted != null)
                {
                    int stepBytes = p - rel;
                    if (bytesSkippedOut != null)
                        bytesSkippedOut[0] += stepBytes;
                    pos += stepBytes;
                    skippedBytes += stepBytes;
                    rel = p;
                    checkAborted.run();
                }
            }
            while (remaining > 0L && p < lim)
            {
                if ((buf.get(p++) & 0x80) == 0)
                    remaining--;
            }

            int advanced = p - rel;
            pos += advanced;
            skippedBytes += advanced;
            if (bytesSkippedOut != null)
                bytesSkippedOut[0] += advanced;

            if (remaining > 0L && remainingByteBudget != Long.MAX_VALUE && skippedBytes >= remainingByteBudget)
                throw new AbortedOperationException();
        }
        return pos;
    }

    /**
     * Decodes {@code count} LEB128 delta-encoded positions starting at {@code startOffset} up to
     * {@code blockEnd} into {@code dst[dstOff .. dstOff + count)}, updating {@code accumInOut[0]}
     * with the cumulative position and returning the new file offset.
     */
    public static long readPositionsCursor(V10PageCursor cursor,
                                           long startOffset,
                                           long blockEnd,
                                           int count,
                                           int[] dst,
                                           int dstOff,
                                           int[] accumInOut,
                                           @Nullable Runnable checkAborted) throws IOException
    {
        if (count <= 0)
            return startOffset;
        String path = cursor.filePath();
        long pos = startOffset;
        int accum = accumInOut[0];
        int i = 0;

        while (i < count)
        {
            if (pos >= blockEnd)
                throw new CorruptIndexException("Truncated position block at offset " + pos + " (blockEnd=" + blockEnd + ')', path);
            if (checkAborted != null && (i & 1023) == 0)
                checkAborted.run();

            int rel = cursor.contiguousOffset(pos, 1);
            ByteBuffer buf = cursor.currentBuffer();
            int pageAvail = Math.min(buf.limit() - rel, cursor.currentPageRemaining(pos));
            int avail = (int) Math.min(pageAvail, blockEnd - pos);
            int p = rel;
            int lim = rel + avail;
            int safeMultiLim = lim - MAX_VINT_BYTES;

            while (i < count && p < lim)
            {
                byte b = buf.get(p);
                int delta;
                if (b >= 0)
                {
                    p++;
                    delta = b;
                }
                else
                {
                    if (p > safeMultiLim)
                        break;
                    p++;
                    delta = b & 0x7F;
                    b = buf.get(p++);
                    delta |= (b & 0x7F) << 7;
                    if (b < 0)
                    {
                        b = buf.get(p++);
                        delta |= (b & 0x7F) << 14;
                        if (b < 0)
                        {
                            b = buf.get(p++);
                            delta |= (b & 0x7F) << 21;
                            if (b < 0)
                            {
                                b = buf.get(p++);
                                if ((b & 0xF8) != 0)
                                    throw new CorruptIndexException("Overflowed LEB128 token position at offset " + (pos + (p - rel)), path);
                                delta |= (b & 0x07) << 28;
                            }
                        }
                    }
                }
                accum += delta;
                if (accum < 0)
                    throw new CorruptIndexException("Overflowed cumulative token position at offset " + (pos + (p - rel)), path);
                dst[dstOff + i] = accum;
                i++;
                if (checkAborted != null && (i & 1023) == 0)
                    checkAborted.run();
            }
            pos += p - rel;

            if (i < count)
            {
                // Decode one value at a time across the page or block boundary.
                if (cursor.position() != pos)
                    cursor.seek(pos);
                int delta = readLeb128FromCursor(cursor, blockEnd, path);
                pos = cursor.position();
                accum += delta;
                if (accum < 0)
                    throw new CorruptIndexException("Overflowed cumulative token position at offset " + pos, path);
                dst[dstOff + i] = accum;
                i++;
            }
        }
        accumInOut[0] = accum;
        return pos;
    }

    /**
     * Copies {@code count} LEB128 values starting at {@code startOffset} up to {@code blockEnd} to {@code out}
     * without decoding them, returning the new file offset.
     */
    public static long copyPositionsCursor(V10PageCursor cursor,
                                           long startOffset,
                                           long blockEnd,
                                           int count,
                                           DataOutputBuffer out) throws IOException
    {
        long pos = startOffset;
        int remaining = count;
        int varintBytes = 0;
        while (remaining > 0)
        {
            if (pos >= blockEnd)
                throw new CorruptIndexException("Truncated position block at offset " + pos + " (blockEnd=" + blockEnd + ')', cursor.filePath());
            int rel = cursor.contiguousOffset(pos, 1);
            ByteBuffer buf = cursor.currentBuffer();
            int pageAvail = Math.min(buf.limit() - rel, cursor.currentPageRemaining(pos));
            int p = rel;
            int lim = rel + (int) Math.min(pageAvail, blockEnd - pos);
            while (remaining > 0 && p < lim)
            {
                byte b = buf.get(p++);
                if (++varintBytes == MAX_VINT_BYTES && (b & 0xF8) != 0)
                    throw new CorruptIndexException("Overflowed LEB128 token position at offset " + (pos + (p - rel)), cursor.filePath());
                out.writeByte(b);
                if (b >= 0)
                {
                    remaining--;
                    varintBytes = 0;
                }
            }
            pos += p - rel;
        }
        return pos;
    }

    /**
     * Reads one LEB128 unsigned 31-bit integer from {@code cursor} without crossing {@code blockEnd}.
     */
    public static int readLeb128FromCursor(V10PageCursor cursor, long blockEnd, String path) throws IOException
    {
        if (cursor.position() >= blockEnd)
            throw new CorruptIndexException("Truncated LEB128 token position at offset " + cursor.position(), path);
        byte b = cursor.readByte();
        if (b >= 0)
            return b;
        int val = b & 0x7F;
        for (int shift = 7; shift <= 28; shift += 7)
        {
            if (cursor.position() >= blockEnd)
                throw new CorruptIndexException("Truncated LEB128 token position at offset " + cursor.position(), path);
            b = cursor.readByte();
            if (shift == 28 && (b & 0xF8) != 0)
                throw new CorruptIndexException("Overflowed LEB128 token position at offset " + cursor.position(), path);
            val |= (b & 0x7F) << shift;
            if (b >= 0)
                return val;
        }
        throw new CorruptIndexException("Overflowed LEB128 token position at offset " + cursor.position(), path);
    }
}
