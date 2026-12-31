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
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Four-lane striped BP128 and PFOR-128 (up to 31 patched exceptions) packer and bit-width-specialized
 * unpacker over big-endian buffers for unsigned 0..31-bit integers.
 */
public final class Bp128
{
    public static final int BLOCK_SIZE = 128;
    public static final int MAX_BIT_WIDTH = 31;
    public static final int MAX_PFOR_EXCEPTIONS = 31;

    public static final int PFOR_FLAG_MIN_DELTA_1 = 0x20;
    public static final int PFOR_FLAG_HAS_EXCEPTIONS = 0x40;
    public static final int PFOR_FLAG_WIDE_EXCEPTIONS = 0x80;
    public static final int PFOR_BW_MASK = 0x1F;

    private Bp128()
    {
    }

    public static void pack(int[] in128, int bitWidth, byte[] dst, int dstOff)
    {
        if (bitWidth == 0)
            return;
        if (bitWidth < 0 || bitWidth > MAX_BIT_WIDTH)
            throw new IllegalArgumentException("Invalid BP128 bitWidth: " + bitWidth);

        long mask = (1L << bitWidth) - 1L;
        long a0 = 0L;
        long a1 = 0L;
        long a2 = 0L;
        long a3 = 0L;
        int bits = 0;
        int outOff = dstOff;
        for (int g = 0; g < BLOCK_SIZE; g += 4)
        {
            a0 |= (in128[g] & mask) << bits;
            a1 |= (in128[g + 1] & mask) << bits;
            a2 |= (in128[g + 2] & mask) << bits;
            a3 |= (in128[g + 3] & mask) << bits;
            bits += bitWidth;
            if (bits >= 32)
            {
                ByteArrayUtil.putInt(dst, outOff, (int) a0);
                ByteArrayUtil.putInt(dst, outOff + 4, (int) a1);
                ByteArrayUtil.putInt(dst, outOff + 8, (int) a2);
                ByteArrayUtil.putInt(dst, outOff + 12, (int) a3);
                a0 >>>= 32;
                a1 >>>= 32;
                a2 >>>= 32;
                a3 >>>= 32;
                bits -= 32;
                outOff += 16;
            }
        }
        assert bits == 0 && outOff == dstOff + (bitWidth << 4) : "bits=" + bits + ", outOff=" + outOff;
    }

    public static int packPfor(int[] vals, int[] histScratch, int[] lowScratch, byte[] dst, int dstOff)
    {
        Arrays.fill(histScratch, 0, 32, 0);
        int maxBw = 0;
        for (int i = 0; i < BLOCK_SIZE; i++)
        {
            int v = vals[i];
            int bw = v == 0 ? 0 : 32 - Integer.numberOfLeadingZeros(v);
            histScratch[bw]++;
            if (bw > maxBw)
                maxBw = bw;
        }

        int bestBw = maxBw;
        int bestExc = 0;
        if (maxBw > 0)
        {
            int bestCost = maxBw << 4;
            int exc = 0;
            for (int bw = maxBw - 1; bw >= 0; bw--)
            {
                exc += histScratch[bw + 1];
                if (exc > MAX_PFOR_EXCEPTIONS)
                    break;
                int excBytes = (maxBw - bw) <= 8 ? 2 : 5;
                int cost = (bw << 4) + 1 + exc * excBytes;
                if (cost < bestCost)
                {
                    bestCost = cost;
                    bestBw = bw;
                    bestExc = exc;
                }
            }
        }

        int p = dstOff;
        if (bestExc == 0)
        {
            dst[p++] = (byte) bestBw;
            if (bestBw > 0)
            {
                pack(vals, bestBw, dst, p);
                p += bestBw << 4;
            }
            return p - dstOff;
        }

        int mask = bestBw == 0 ? 0 : (1 << bestBw) - 1;
        int maxHigh = 0;
        int excFound = 0;
        for (int i = 0; i < BLOCK_SIZE; i++)
        {
            int v = vals[i];
            int h = v >>> bestBw;
            lowScratch[i] = v & mask;
            if (h != 0)
            {
                if (h > maxHigh)
                    maxHigh = h;
                excFound++;
            }
        }
        assert excFound == bestExc : "Expected " + bestExc + " exceptions, found " + excFound;

        boolean wideExc = maxHigh > 0xFF;
        dst[p++] = (byte) (bestBw | PFOR_FLAG_HAS_EXCEPTIONS | (wideExc ? PFOR_FLAG_WIDE_EXCEPTIONS : 0));
        dst[p++] = (byte) excFound;
        if (bestBw > 0)
        {
            pack(lowScratch, bestBw, dst, p);
            p += bestBw << 4;
        }
        for (int i = 0; i < BLOCK_SIZE; i++)
        {
            int h = vals[i] >>> bestBw;
            if (h != 0)
            {
                dst[p++] = (byte) i;
                if (wideExc)
                {
                    ByteArrayUtil.putInt(dst, p, h);
                    p += Integer.BYTES;
                }
                else
                {
                    dst[p++] = (byte) h;
                }
            }
        }
        return p - dstOff;
    }

    public static void unpackPfor(V10PageCursor cursor,
                                  int baseVal,
                                  int[] out128,
                                  byte[] scratch,
                                  int[] wordScratch) throws IOException
    {
        unpackPforCoreWithHeader(cursor.readUnsignedByte(), cursor, out128, scratch, wordScratch);
        if (baseVal != 0)
        {
            for (int i = 0; i < BLOCK_SIZE; i++)
                out128[i] += baseVal;
        }
    }

    /**
     * Unpacks a PFOR-128 block adding {@code baseVal} and verifying every resulting value is strictly positive.
     */
    public static void unpackPforPositive(V10PageCursor cursor,
                                          int baseVal,
                                          int[] out128,
                                          byte[] scratch,
                                          int[] wordScratch) throws IOException
    {
        if (baseVal <= 0)
            throw new CorruptIndexException("Invalid PFOR-128 base frequency " + baseVal, cursor.filePath());
        unpackPforCoreWithHeader(cursor.readUnsignedByte(), cursor, out128, scratch, wordScratch);
        int invalid = 0;
        for (int i = 0; i < BLOCK_SIZE; i++)
        {
            int v = out128[i] + baseVal;
            out128[i] = v;
            invalid |= v | (v - 1);
        }
        if (invalid < 0)
            throwInvalidPositiveValue(out128, cursor.filePath());
    }

    private static void throwInvalidPositiveValue(int[] out128, String filePath) throws CorruptIndexException
    {
        for (int i = 0; i < BLOCK_SIZE; i++)
        {
            if (out128[i] <= 0)
                throw new CorruptIndexException("Invalid posting frequency " + out128[i], filePath);
        }
        throw new CorruptIndexException("Invalid posting frequency", filePath);
    }

    private static int decodeOne(ByteBuffer buf, int packedOff, int bitWidth, int idx)
    {
        int bitPos = (idx >>> 2) * bitWidth;
        int off = packedOff + ((bitPos >>> 5) << 4) + ((idx & 3) << 2);
        int shift = bitPos & 31;
        int mask = -1 >>> (32 - bitWidth);
        int w0 = buf.getInt(off);
        if (shift + bitWidth <= 32)
            return (w0 >>> shift) & mask;
        return ((w0 >>> shift) | (buf.getInt(off + 16) << (32 - shift))) & mask;
    }

    public static int decodeOnePfor(ByteBuffer buf, int pforOff, int limit, int baseVal, int idx, String filePath) throws CorruptIndexException
    {
        if (idx < 0 || idx >= BLOCK_SIZE)
            throw new CorruptIndexException("Invalid PFOR-128 slot index " + idx, filePath);
        if (pforOff < 0 || pforOff >= limit || limit > buf.limit())
            throw new CorruptIndexException("Truncated PFOR-128 header", filePath);
        int p = pforOff;
        int hdr = buf.get(p++) & 0xFF;
        int bw = hdr & PFOR_BW_MASK;
        if (bw > MAX_BIT_WIDTH)
            throw new CorruptIndexException("Invalid PFOR-128 bitWidth " + bw, filePath);
        boolean wideExc = (hdr & PFOR_FLAG_WIDE_EXCEPTIONS) != 0;
        int excCount = 0;
        if ((hdr & PFOR_FLAG_HAS_EXCEPTIONS) != 0)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated PFOR-128 exception count", filePath);
            excCount = buf.get(p++) & 0xFF;
            if (excCount < 1 || excCount > MAX_PFOR_EXCEPTIONS)
                throw new CorruptIndexException("Invalid PFOR-128 exception count " + excCount, filePath);
        }
        int packedBytes = bw << 4;
        int excStride = wideExc ? 5 : 2;
        if (limit - p < packedBytes + excCount * excStride)
            throw new CorruptIndexException("Truncated PFOR-128 payload", filePath);
        int val = bw == 0 ? 0 : decodeOne(buf, p, bw, idx);
        int excOff = p + packedBytes;
        for (int i = 0; i < excCount; i++, excOff += excStride)
        {
            int pos = buf.get(excOff) & 0xFF;
            if (pos >= BLOCK_SIZE)
                throw new CorruptIndexException("Invalid PFOR-128 exception index " + pos, filePath);
            if (pos == idx)
                val |= (wideExc ? buf.getInt(excOff + 1) : (buf.get(excOff + 1) & 0xFF)) << bw;
        }
        return val + baseVal;
    }

    public static void unpackPforDeltaWithHeader(int hdr,
                                                 V10PageCursor cursor,
                                                 int firstRowId,
                                                 int baseDelta,
                                                 int[] out128,
                                                 byte[] scratch,
                                                 int[] wordScratch) throws IOException
    {
        unpackPforCoreWithHeader(hdr, cursor, out128, scratch, wordScratch);
        prefixSumDeltas(firstRowId, baseDelta, out128, cursor.filePath());
    }

    public static int unpackPforDeltaFromBuffer(ByteBuffer buf,
                                                int payloadOff,
                                                int bw,
                                                int excCount,
                                                boolean wideExc,
                                                int firstRowId,
                                                int baseDelta,
                                                int[] out128,
                                                int[] wordScratch,
                                                String filePath) throws CorruptIndexException
    {
        int p = unpackPforPayloadFromBuffer(buf, payloadOff, bw, excCount, wideExc, out128, wordScratch, filePath);
        prefixSumDeltas(firstRowId, baseDelta, out128, filePath);
        return p;
    }

    private static void prefixSumDeltas(int firstRowId, int baseDelta, int[] out128, String filePath) throws CorruptIndexException
    {
        if (firstRowId < 0 || baseDelta <= 0)
            throw new CorruptIndexException("Invalid PFOR-128 row delta base: first=" + firstRowId + ", baseDelta=" + baseDelta, filePath);
        int cur = firstRowId;
        out128[0] = cur;
        for (int i = 1; i < BLOCK_SIZE; i++)
        {
            int next = cur + baseDelta + out128[i];
            if (next <= cur)
                throw new CorruptIndexException("Non-monotonic PFOR-128 row ID at index " + i, filePath);
            cur = next;
            out128[i] = cur;
        }
    }

    private static int unpackPforPayloadFromBuffer(ByteBuffer buf,
                                                   int p,
                                                   int bw,
                                                   int excCount,
                                                   boolean wideExc,
                                                   int[] out128,
                                                   int[] wordScratch,
                                                   String filePath) throws CorruptIndexException
    {
        if (bw == 0)
        {
            Arrays.fill(out128, 0, BLOCK_SIZE, 0);
        }
        else
        {
            readBigEndianInts(buf, p, wordScratch, bw << 2);
            unpackWords(wordScratch, bw, 0, out128);
            p += bw << 4;
        }
        if (excCount > 0)
        {
            for (int i = 0; i < excCount; i++)
            {
                int pos = buf.get(p++) & 0xFF;
                if (pos >= BLOCK_SIZE)
                    throw new CorruptIndexException("Invalid PFOR-128 exception index " + pos, filePath);
                int high = wideExc ? buf.getInt(p) : (buf.get(p) & 0xFF);
                p += wideExc ? Integer.BYTES : 1;
                out128[pos] |= high << bw;
            }
        }
        return p;
    }

    private static void unpackPforCoreWithHeader(int hdr,
                                                 V10PageCursor cursor,
                                                 int[] out128,
                                                 byte[] scratch,
                                                 int[] wordScratch) throws IOException
    {
        int bw = hdr & PFOR_BW_MASK;
        if (bw > MAX_BIT_WIDTH)
            throw new CorruptIndexException("Invalid PFOR-128 bitWidth " + bw, cursor.filePath());

        boolean hasExc = (hdr & PFOR_FLAG_HAS_EXCEPTIONS) != 0;
        boolean wideExc = (hdr & PFOR_FLAG_WIDE_EXCEPTIONS) != 0;
        int excCount = 0;
        if (hasExc)
        {
            excCount = cursor.readUnsignedByte();
            if (excCount < 1 || excCount > MAX_PFOR_EXCEPTIONS)
                throw new CorruptIndexException("Invalid PFOR-128 exception count " + excCount, cursor.filePath());
        }

        int byteLen = bw << 4;
        int excBytes = excCount * (wideExc ? 5 : 2);
        int totalBytes = byteLen + excBytes;
        int relAll = totalBytes == 0 ? 0 : cursor.contiguousOffset(cursor.position(), totalBytes);
        if (relAll >= 0)
        {
            if (totalBytes == 0)
            {
                Arrays.fill(out128, 0, BLOCK_SIZE, 0);
            }
            else
            {
                unpackPforPayloadFromBuffer(cursor.currentBuffer(), relAll, bw, excCount, wideExc, out128, wordScratch, cursor.filePath());
                cursor.skip(totalBytes);
            }
            return;
        }

        if (bw == 0)
        {
            Arrays.fill(out128, 0, BLOCK_SIZE, 0);
        }
        else
        {
            int rel = cursor.contiguousOffset(cursor.position(), byteLen);
            if (rel >= 0)
            {
                readBigEndianInts(cursor.currentBuffer(), rel, wordScratch, bw << 2);
                unpackWords(wordScratch, bw, 0, out128);
                cursor.skip(byteLen);
            }
            else
            {
                cursor.readBytes(scratch, 0, byteLen);
                readBigEndianInts(scratch, 0, wordScratch, bw << 2);
                unpackWords(wordScratch, bw, 0, out128);
            }
        }

        if (excCount > 0)
        {
            int rel = cursor.contiguousOffset(cursor.position(), excBytes);
            if (rel >= 0)
            {
                ByteBuffer buf = cursor.currentBuffer();
                int p = rel;
                for (int i = 0; i < excCount; i++)
                {
                    int pos = buf.get(p++) & 0xFF;
                    if (pos >= BLOCK_SIZE)
                        throw new CorruptIndexException("Invalid PFOR-128 exception index " + pos, cursor.filePath());
                    int high = wideExc ? buf.getInt(p) : (buf.get(p) & 0xFF);
                    p += wideExc ? Integer.BYTES : 1;
                    out128[pos] |= high << bw;
                }
                cursor.skip(excBytes);
            }
            else
            {
                for (int i = 0; i < excCount; i++)
                {
                    int pos = cursor.readUnsignedByte();
                    if (pos >= BLOCK_SIZE)
                        throw new CorruptIndexException("Invalid PFOR-128 exception index " + pos, cursor.filePath());
                    int high = wideExc ? cursor.readInt() : cursor.readUnsignedByte();
                    out128[pos] |= high << bw;
                }
            }
        }
    }

    private static void readBigEndianInts(ByteBuffer src, int srcOff, int[] dst, int intCount)
    {
        for (int i = 0; i < intCount; i++)
            dst[i] = src.getInt(srcOff + (i << 2));
        dst[intCount] = 0;
        dst[intCount + 1] = 0;
        dst[intCount + 2] = 0;
        dst[intCount + 3] = 0;
    }

    private static void readBigEndianInts(byte[] src, int srcOff, int[] dst, int intCount)
    {
        for (int i = 0; i < intCount; i++)
            dst[i] = ByteArrayUtil.getInt(src, srcOff + (i << 2));
        dst[intCount] = 0;
        dst[intCount + 1] = 0;
        dst[intCount + 2] = 0;
        dst[intCount + 3] = 0;
    }

    private static void unpackWords(int[] words, int bitWidth, int baseVal, int[] out128)
    {
        switch (bitWidth)
        {
            case 0:
                Arrays.fill(out128, 0, BLOCK_SIZE, baseVal);
                return;
            case 1:
                unpack1(words, baseVal, out128);
                return;
            case 2:
                unpack2(words, baseVal, out128);
                return;
            case 3:
                unpack3(words, baseVal, out128);
                return;
            case 4:
                unpack4(words, baseVal, out128);
                return;
            case 5:
                unpack5(words, baseVal, out128);
                return;
            case 6:
                unpack6(words, baseVal, out128);
                return;
            case 7:
                unpack7(words, baseVal, out128);
                return;
            case 8:
                unpack8(words, baseVal, out128);
                return;
            case 16:
                unpack16(words, baseVal, out128);
                return;
            default:
                unpackBranchless(words, bitWidth, baseVal, out128);
        }
    }

    private static void unpack1(int[] words, int baseVal, int[] out)
    {
        int w0 = words[0];
        int w1 = words[1];
        int w2 = words[2];
        int w3 = words[3];
        for (int k = 0, o = 0; k < 32; k++, o += 4)
        {
            out[o]     = ((w0 >>> k) & 1) + baseVal;
            out[o + 1] = ((w1 >>> k) & 1) + baseVal;
            out[o + 2] = ((w2 >>> k) & 1) + baseVal;
            out[o + 3] = ((w3 >>> k) & 1) + baseVal;
        }
    }

    private static void unpack2(int[] words, int baseVal, int[] out)
    {
        int o = 0;
        for (int w = 0, p = 0; w < 2; w++, p += 4)
        {
            int w0 = words[p];
            int w1 = words[p + 1];
            int w2 = words[p + 2];
            int w3 = words[p + 3];
            for (int s = 0; s < 32; s += 2, o += 4)
            {
                out[o]     = ((w0 >>> s) & 0x3) + baseVal;
                out[o + 1] = ((w1 >>> s) & 0x3) + baseVal;
                out[o + 2] = ((w2 >>> s) & 0x3) + baseVal;
                out[o + 3] = ((w3 >>> s) & 0x3) + baseVal;
            }
        }
    }

    private static void unpack3(int[] words, int baseVal, int[] out)
    {
        int w0 = words[0];
        int w1 = words[1];
        int w2 = words[2];
        int w3 = words[3];
        int o = 0;
        for (int s = 0; s < 30; s += 3, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7) + baseVal;
        }
        int n0 = words[4];
        int n1 = words[5];
        int n2 = words[6];
        int n3 = words[7];
        out[o]     = ((w0 >>> 30) | ((n0 & 0x1) << 2)) + baseVal;
        out[o + 1] = ((w1 >>> 30) | ((n1 & 0x1) << 2)) + baseVal;
        out[o + 2] = ((w2 >>> 30) | ((n2 & 0x1) << 2)) + baseVal;
        out[o + 3] = ((w3 >>> 30) | ((n3 & 0x1) << 2)) + baseVal;
        o += 4;
        for (int s = 1; s < 31; s += 3, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x7) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x7) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x7) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x7) + baseVal;
        }
        w0 = words[8];
        w1 = words[9];
        w2 = words[10];
        w3 = words[11];
        out[o]     = ((n0 >>> 31) | ((w0 & 0x3) << 1)) + baseVal;
        out[o + 1] = ((n1 >>> 31) | ((w1 & 0x3) << 1)) + baseVal;
        out[o + 2] = ((n2 >>> 31) | ((w2 & 0x3) << 1)) + baseVal;
        out[o + 3] = ((n3 >>> 31) | ((w3 & 0x3) << 1)) + baseVal;
        o += 4;
        for (int s = 2; s < 32; s += 3, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7) + baseVal;
        }
    }

    private static void unpack4(int[] words, int baseVal, int[] out)
    {
        int o = 0;
        for (int w = 0, p = 0; w < 4; w++, p += 4)
        {
            int w0 = words[p];
            int w1 = words[p + 1];
            int w2 = words[p + 2];
            int w3 = words[p + 3];
            for (int s = 0; s < 32; s += 4, o += 4)
            {
                out[o]     = ((w0 >>> s) & 0xF) + baseVal;
                out[o + 1] = ((w1 >>> s) & 0xF) + baseVal;
                out[o + 2] = ((w2 >>> s) & 0xF) + baseVal;
                out[o + 3] = ((w3 >>> s) & 0xF) + baseVal;
            }
        }
    }

    private static void unpack5(int[] words, int baseVal, int[] out)
    {
        int w0 = words[0];
        int w1 = words[1];
        int w2 = words[2];
        int w3 = words[3];
        int o = 0;
        for (int s = 0; s < 30; s += 5, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x1F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x1F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x1F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x1F) + baseVal;
        }
        int n0 = words[4];
        int n1 = words[5];
        int n2 = words[6];
        int n3 = words[7];
        out[o]     = ((w0 >>> 30) | ((n0 & 0x7) << 2)) + baseVal;
        out[o + 1] = ((w1 >>> 30) | ((n1 & 0x7) << 2)) + baseVal;
        out[o + 2] = ((w2 >>> 30) | ((n2 & 0x7) << 2)) + baseVal;
        out[o + 3] = ((w3 >>> 30) | ((n3 & 0x7) << 2)) + baseVal;
        o += 4;
        for (int s = 3; s < 28; s += 5, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x1F) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x1F) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x1F) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x1F) + baseVal;
        }
        w0 = words[8];
        w1 = words[9];
        w2 = words[10];
        w3 = words[11];
        out[o]     = ((n0 >>> 28) | ((w0 & 0x1) << 4)) + baseVal;
        out[o + 1] = ((n1 >>> 28) | ((w1 & 0x1) << 4)) + baseVal;
        out[o + 2] = ((n2 >>> 28) | ((w2 & 0x1) << 4)) + baseVal;
        out[o + 3] = ((n3 >>> 28) | ((w3 & 0x1) << 4)) + baseVal;
        o += 4;
        for (int s = 1; s < 31; s += 5, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x1F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x1F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x1F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x1F) + baseVal;
        }
        n0 = words[12];
        n1 = words[13];
        n2 = words[14];
        n3 = words[15];
        out[o]     = ((w0 >>> 31) | ((n0 & 0xF) << 1)) + baseVal;
        out[o + 1] = ((w1 >>> 31) | ((n1 & 0xF) << 1)) + baseVal;
        out[o + 2] = ((w2 >>> 31) | ((n2 & 0xF) << 1)) + baseVal;
        out[o + 3] = ((w3 >>> 31) | ((n3 & 0xF) << 1)) + baseVal;
        o += 4;
        for (int s = 4; s < 29; s += 5, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x1F) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x1F) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x1F) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x1F) + baseVal;
        }
        w0 = words[16];
        w1 = words[17];
        w2 = words[18];
        w3 = words[19];
        out[o]     = ((n0 >>> 29) | ((w0 & 0x3) << 3)) + baseVal;
        out[o + 1] = ((n1 >>> 29) | ((w1 & 0x3) << 3)) + baseVal;
        out[o + 2] = ((n2 >>> 29) | ((w2 & 0x3) << 3)) + baseVal;
        out[o + 3] = ((n3 >>> 29) | ((w3 & 0x3) << 3)) + baseVal;
        o += 4;
        for (int s = 2; s < 32; s += 5, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x1F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x1F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x1F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x1F) + baseVal;
        }
    }

    private static void unpack6(int[] words, int baseVal, int[] out)
    {
        int o = 0;
        for (int half = 0, p = 0; half < 2; half++, p += 12)
        {
            int w0 = words[p];
            int w1 = words[p + 1];
            int w2 = words[p + 2];
            int w3 = words[p + 3];
            for (int s = 0; s < 30; s += 6, o += 4)
            {
                out[o]     = ((w0 >>> s) & 0x3F) + baseVal;
                out[o + 1] = ((w1 >>> s) & 0x3F) + baseVal;
                out[o + 2] = ((w2 >>> s) & 0x3F) + baseVal;
                out[o + 3] = ((w3 >>> s) & 0x3F) + baseVal;
            }
            int n0 = words[p + 4];
            int n1 = words[p + 5];
            int n2 = words[p + 6];
            int n3 = words[p + 7];
            out[o]     = ((w0 >>> 30) | ((n0 & 0xF) << 2)) + baseVal;
            out[o + 1] = ((w1 >>> 30) | ((n1 & 0xF) << 2)) + baseVal;
            out[o + 2] = ((w2 >>> 30) | ((n2 & 0xF) << 2)) + baseVal;
            out[o + 3] = ((w3 >>> 30) | ((n3 & 0xF) << 2)) + baseVal;
            o += 4;
            for (int s = 4; s < 28; s += 6, o += 4)
            {
                out[o]     = ((n0 >>> s) & 0x3F) + baseVal;
                out[o + 1] = ((n1 >>> s) & 0x3F) + baseVal;
                out[o + 2] = ((n2 >>> s) & 0x3F) + baseVal;
                out[o + 3] = ((n3 >>> s) & 0x3F) + baseVal;
            }
            w0 = words[p + 8];
            w1 = words[p + 9];
            w2 = words[p + 10];
            w3 = words[p + 11];
            out[o]     = ((n0 >>> 28) | ((w0 & 0x3) << 4)) + baseVal;
            out[o + 1] = ((n1 >>> 28) | ((w1 & 0x3) << 4)) + baseVal;
            out[o + 2] = ((n2 >>> 28) | ((w2 & 0x3) << 4)) + baseVal;
            out[o + 3] = ((n3 >>> 28) | ((w3 & 0x3) << 4)) + baseVal;
            o += 4;
            for (int s = 2; s < 32; s += 6, o += 4)
            {
                out[o]     = ((w0 >>> s) & 0x3F) + baseVal;
                out[o + 1] = ((w1 >>> s) & 0x3F) + baseVal;
                out[o + 2] = ((w2 >>> s) & 0x3F) + baseVal;
                out[o + 3] = ((w3 >>> s) & 0x3F) + baseVal;
            }
        }
    }

    private static void unpack7(int[] words, int baseVal, int[] out)
    {
        int w0 = words[0];
        int w1 = words[1];
        int w2 = words[2];
        int w3 = words[3];
        int o = 0;
        for (int s = 0; s < 28; s += 7, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7F) + baseVal;
        }
        int n0 = words[4];
        int n1 = words[5];
        int n2 = words[6];
        int n3 = words[7];
        out[o]     = ((w0 >>> 28) | ((n0 & 0x7) << 4)) + baseVal;
        out[o + 1] = ((w1 >>> 28) | ((n1 & 0x7) << 4)) + baseVal;
        out[o + 2] = ((w2 >>> 28) | ((n2 & 0x7) << 4)) + baseVal;
        out[o + 3] = ((w3 >>> 28) | ((n3 & 0x7) << 4)) + baseVal;
        o += 4;
        for (int s = 3; s < 31; s += 7, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x7F) + baseVal;
        }
        w0 = words[8];
        w1 = words[9];
        w2 = words[10];
        w3 = words[11];
        out[o]     = ((n0 >>> 31) | ((w0 & 0x3F) << 1)) + baseVal;
        out[o + 1] = ((n1 >>> 31) | ((w1 & 0x3F) << 1)) + baseVal;
        out[o + 2] = ((n2 >>> 31) | ((w2 & 0x3F) << 1)) + baseVal;
        out[o + 3] = ((n3 >>> 31) | ((w3 & 0x3F) << 1)) + baseVal;
        o += 4;
        for (int s = 6; s < 27; s += 7, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7F) + baseVal;
        }
        n0 = words[12];
        n1 = words[13];
        n2 = words[14];
        n3 = words[15];
        out[o]     = ((w0 >>> 27) | ((n0 & 0x3) << 5)) + baseVal;
        out[o + 1] = ((w1 >>> 27) | ((n1 & 0x3) << 5)) + baseVal;
        out[o + 2] = ((w2 >>> 27) | ((n2 & 0x3) << 5)) + baseVal;
        out[o + 3] = ((w3 >>> 27) | ((n3 & 0x3) << 5)) + baseVal;
        o += 4;
        for (int s = 2; s < 30; s += 7, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x7F) + baseVal;
        }
        w0 = words[16];
        w1 = words[17];
        w2 = words[18];
        w3 = words[19];
        out[o]     = ((n0 >>> 30) | ((w0 & 0x1F) << 2)) + baseVal;
        out[o + 1] = ((n1 >>> 30) | ((w1 & 0x1F) << 2)) + baseVal;
        out[o + 2] = ((n2 >>> 30) | ((w2 & 0x1F) << 2)) + baseVal;
        out[o + 3] = ((n3 >>> 30) | ((w3 & 0x1F) << 2)) + baseVal;
        o += 4;
        for (int s = 5; s < 26; s += 7, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7F) + baseVal;
        }
        n0 = words[20];
        n1 = words[21];
        n2 = words[22];
        n3 = words[23];
        out[o]     = ((w0 >>> 26) | ((n0 & 0x1) << 6)) + baseVal;
        out[o + 1] = ((w1 >>> 26) | ((n1 & 0x1) << 6)) + baseVal;
        out[o + 2] = ((w2 >>> 26) | ((n2 & 0x1) << 6)) + baseVal;
        out[o + 3] = ((w3 >>> 26) | ((n3 & 0x1) << 6)) + baseVal;
        o += 4;
        for (int s = 1; s < 29; s += 7, o += 4)
        {
            out[o]     = ((n0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((n1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((n2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((n3 >>> s) & 0x7F) + baseVal;
        }
        w0 = words[24];
        w1 = words[25];
        w2 = words[26];
        w3 = words[27];
        out[o]     = ((n0 >>> 29) | ((w0 & 0xF) << 3)) + baseVal;
        out[o + 1] = ((n1 >>> 29) | ((w1 & 0xF) << 3)) + baseVal;
        out[o + 2] = ((n2 >>> 29) | ((w2 & 0xF) << 3)) + baseVal;
        out[o + 3] = ((n3 >>> 29) | ((w3 & 0xF) << 3)) + baseVal;
        o += 4;
        for (int s = 4; s < 32; s += 7, o += 4)
        {
            out[o]     = ((w0 >>> s) & 0x7F) + baseVal;
            out[o + 1] = ((w1 >>> s) & 0x7F) + baseVal;
            out[o + 2] = ((w2 >>> s) & 0x7F) + baseVal;
            out[o + 3] = ((w3 >>> s) & 0x7F) + baseVal;
        }
    }

    private static void unpack8(int[] words, int baseVal, int[] out)
    {
        int o = 0;
        for (int w = 0, p = 0; w < 8; w++, p += 4)
        {
            int w0 = words[p];
            int w1 = words[p + 1];
            int w2 = words[p + 2];
            int w3 = words[p + 3];
            out[o]      = (w0 & 0xFF) + baseVal;
            out[o + 1]  = (w1 & 0xFF) + baseVal;
            out[o + 2]  = (w2 & 0xFF) + baseVal;
            out[o + 3]  = (w3 & 0xFF) + baseVal;
            out[o + 4]  = ((w0 >>> 8) & 0xFF) + baseVal;
            out[o + 5]  = ((w1 >>> 8) & 0xFF) + baseVal;
            out[o + 6]  = ((w2 >>> 8) & 0xFF) + baseVal;
            out[o + 7]  = ((w3 >>> 8) & 0xFF) + baseVal;
            out[o + 8]  = ((w0 >>> 16) & 0xFF) + baseVal;
            out[o + 9]  = ((w1 >>> 16) & 0xFF) + baseVal;
            out[o + 10] = ((w2 >>> 16) & 0xFF) + baseVal;
            out[o + 11] = ((w3 >>> 16) & 0xFF) + baseVal;
            out[o + 12] = (w0 >>> 24) + baseVal;
            out[o + 13] = (w1 >>> 24) + baseVal;
            out[o + 14] = (w2 >>> 24) + baseVal;
            out[o + 15] = (w3 >>> 24) + baseVal;
            o += 16;
        }
    }

    private static void unpack16(int[] words, int baseVal, int[] out)
    {
        int o = 0;
        for (int w = 0, p = 0; w < 16; w++, p += 4)
        {
            int w0 = words[p];
            int w1 = words[p + 1];
            int w2 = words[p + 2];
            int w3 = words[p + 3];
            out[o]     = (w0 & 0xFFFF) + baseVal;
            out[o + 1] = (w1 & 0xFFFF) + baseVal;
            out[o + 2] = (w2 & 0xFFFF) + baseVal;
            out[o + 3] = (w3 & 0xFFFF) + baseVal;
            out[o + 4] = (w0 >>> 16) + baseVal;
            out[o + 5] = (w1 >>> 16) + baseVal;
            out[o + 6] = (w2 >>> 16) + baseVal;
            out[o + 7] = (w3 >>> 16) + baseVal;
            o += 8;
        }
    }

    private static void unpackBranchless(int[] words, int bitWidth, int baseVal, int[] out)
    {
        long mask = (1L << bitWidth) - 1L;
        int bitPos = 0;
        for (int o = 0; o < BLOCK_SIZE; o += 4, bitPos += bitWidth)
        {
            int w = (bitPos >>> 5) << 2;
            int s = bitPos & 31;
            long v0 = (words[w] & 0xFFFFFFFFL) | (((long) words[w + 4]) << 32);
            long v1 = (words[w + 1] & 0xFFFFFFFFL) | (((long) words[w + 5]) << 32);
            long v2 = (words[w + 2] & 0xFFFFFFFFL) | (((long) words[w + 6]) << 32);
            long v3 = (words[w + 3] & 0xFFFFFFFFL) | (((long) words[w + 7]) << 32);
            out[o]     = (int) ((v0 >>> s) & mask) + baseVal;
            out[o + 1] = (int) ((v1 >>> s) & mask) + baseVal;
            out[o + 2] = (int) ((v2 >>> s) & mask) + baseVal;
            out[o + 3] = (int) ((v3 >>> s) & mask) + baseVal;
        }
    }
}
