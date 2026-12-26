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

import java.io.IOException;
import java.util.Arrays;

import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentFooter.NUMERIC_KIND_INT1;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentFooter.NUMERIC_KIND_INT2;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentFooter.NUMERIC_KIND_INT4;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentFooter.NUMERIC_KIND_INT8;

/**
 * Columnar 128-element numeric leaf block (Section A) supporting O(1) random-access delta bit-packing
 * for 4B/8B types (with raw fast-path when near full width), compact raw 1B/2B chunks, and common-prefix
 * fixed-stride suffixes for 16B/20B/24B types (inet, uuid, varint, decimal).
 */
public final class V10NumericLeafBlock
{
    public static final int CHUNK_SIZE = 128;

    private static final int ENC_CONSTANT = 0;
    private static final int ENC_RAW_SMALL = 1;
    private static final int ENC_RAW_INT32 = 32;
    private static final int ENC_RAW_INT64 = 64;

    private static final int RAW_INT32_THRESHOLD = 29;
    private static final int RAW_INT64_THRESHOLD = 57;

    private V10NumericLeafBlock()
    {
    }

    public static final class Builder
    {
        private final int fixedLen;
        private final int numericKind;

        private final DataOutputBuffer chunksBody = new DataOutputBuffer(4096);
        private final DataOutputBuffer secAOut = new DataOutputBuffer(4096);
        private int[] chunkOffsets = new int[16];
        private int chunkCount = 0;
        private int entryCount = 0;

        private final byte[] firstKey;
        private final byte[] lastKey;

        // Staging for the active 128-element chunk
        private final int[] stage32 = new int[CHUNK_SIZE];
        private final long[] stage64 = new long[CHUNK_SIZE];
        private final byte[] stageBytes;
        private int stageCount = 0;

        public Builder(int fixedLen)
        {
            this.fixedLen = fixedLen;
            this.numericKind = V10SegmentFooter.numericKindFor(fixedLen);
            this.firstKey = new byte[fixedLen];
            this.lastKey = new byte[fixedLen];
            this.stageBytes = new byte[CHUNK_SIZE * fixedLen];
        }

        public void reset()
        {
            chunksBody.clear();
            secAOut.clear();
            chunkCount = 0;
            entryCount = 0;
            stageCount = 0;
        }

        public int entryCount()
        {
            return entryCount;
        }

        public int stageCount()
        {
            return stageCount;
        }

        public byte[] firstKey()
        {
            return firstKey;
        }

        public byte[] lastKey()
        {
            return lastKey;
        }

        public int estimatedSectionABytes()
        {
            int pendingBytes = stageCount * fixedLen;
            return Short.BYTES + (chunkCount + 1) * Integer.BYTES + chunksBody.getLength() + pendingBytes;
        }

        public void addValue(byte[] comparableBytes) throws IOException
        {
            if (entryCount == 0)
                System.arraycopy(comparableBytes, 0, firstKey, 0, fixedLen);
            System.arraycopy(comparableBytes, 0, lastKey, 0, fixedLen);

            if (numericKind == NUMERIC_KIND_INT4)
                stage32[stageCount] = bytesToOrderedInt(comparableBytes, 0);
            else if (numericKind == NUMERIC_KIND_INT8)
                stage64[stageCount] = bytesToOrderedLong(comparableBytes, 0);
            else
                System.arraycopy(comparableBytes, 0, stageBytes, stageCount * fixedLen, fixedLen);

            stageCount++;
            entryCount++;
            if (stageCount == CHUNK_SIZE)
                flushChunk();
        }

        private void flushChunk() throws IOException
        {
            if (stageCount == 0)
                return;
            if (chunkCount == chunkOffsets.length)
                chunkOffsets = Arrays.copyOf(chunkOffsets, chunkCount * 2);
            chunkOffsets[chunkCount++] = chunksBody.getLength();

            int n = stageCount;
            if (numericKind == NUMERIC_KIND_INT4)
            {
                int base = stage32[0];
                int max = stage32[n - 1];
                long span = Integer.toUnsignedLong(max - base);
                int bw = span == 0L ? 0 : 64 - Long.numberOfLeadingZeros(span);
                V10PostingsWriter.writeIntLE(chunksBody, base);
                if (bw == 0)
                {
                    chunksBody.writeByte(ENC_CONSTANT);
                }
                else if (bw >= RAW_INT32_THRESHOLD)
                {
                    chunksBody.writeByte(ENC_RAW_INT32);
                    for (int i = 0; i < n; i++)
                        V10PostingsWriter.writeIntLE(chunksBody, stage32[i]);
                }
                else
                {
                    chunksBody.writeByte(bw);
                    writePackedDeltas32(chunksBody, stage32, n, base, bw);
                }
            }
            else if (numericKind == NUMERIC_KIND_INT8)
            {
                long base = stage64[0];
                long max = stage64[n - 1];
                long span = max - base;
                int bw = span == 0L ? 0 : 64 - Long.numberOfLeadingZeros(span);
                V10PostingsWriter.writeLongLE(chunksBody, base);
                if (bw == 0)
                {
                    chunksBody.writeByte(ENC_CONSTANT);
                }
                else if (bw >= RAW_INT64_THRESHOLD)
                {
                    chunksBody.writeByte(ENC_RAW_INT64);
                    for (int i = 0; i < n; i++)
                        V10PostingsWriter.writeLongLE(chunksBody, stage64[i]);
                }
                else
                {
                    chunksBody.writeByte(bw);
                    writePackedDeltas64(chunksBody, stage64, n, base, bw);
                }
            }
            else if (numericKind == NUMERIC_KIND_INT1 || numericKind == NUMERIC_KIND_INT2)
            {
                boolean constant = compareFixed(stageBytes, 0, stageBytes, (n - 1) * fixedLen, fixedLen) == 0;
                if (constant)
                {
                    chunksBody.writeByte(ENC_CONSTANT);
                    chunksBody.write(stageBytes, 0, fixedLen);
                }
                else
                {
                    chunksBody.writeByte(ENC_RAW_SMALL);
                    chunksBody.write(stageBytes, 0, n * fixedLen);
                }
            }
            else
            {
                int firstOff = 0;
                int lastOff = (n - 1) * fixedLen;
                int prefixLen = 0;
                while (prefixLen < fixedLen && stageBytes[firstOff + prefixLen] == stageBytes[lastOff + prefixLen])
                    prefixLen++;
                int suffixLen = fixedLen - prefixLen;
                chunksBody.writeByte(prefixLen);
                if (prefixLen > 0)
                    chunksBody.write(stageBytes, 0, prefixLen);
                if (suffixLen > 0)
                {
                    for (int i = 0; i < n; i++)
                        chunksBody.write(stageBytes, i * fixedLen + prefixLen, suffixLen);
                }
            }

            stageCount = 0;
        }

        public void finishSectionA() throws IOException
        {
            flushChunk();
            secAOut.clear();
            int headerBytes = Short.BYTES + chunkCount * Integer.BYTES;
            V10PostingsWriter.writeShortLE(secAOut, chunkCount);
            for (int c = 0; c < chunkCount; c++)
                V10PostingsWriter.writeIntLE(secAOut, headerBytes + chunkOffsets[c]);
            secAOut.write(chunksBody.getData(), 0, chunksBody.getLength());
        }

        public byte[] secAData()
        {
            return secAOut.getData();
        }

        public int secALength()
        {
            return secAOut.getLength();
        }
    }

    /**
     * Exact match lookup in a columnar numeric Section A.
     *
     * @return entry index in {@code 0..entryCount-1}, or {@code -1} if absent
     */
    public static int findExact(byte[] secA, int secAOff, int secALen, int entryCount, int numericKind, int fixedLen, byte[] targetBytes) throws CorruptIndexException
    {
        if (entryCount == 0)
            return -1;
        int idx = findLowerBound(secA, secAOff, secALen, entryCount, numericKind, fixedLen, targetBytes, true);
        if (idx >= entryCount)
            return -1;

        int chunkIdx = idx >>> 7;
        int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx);
        if (numericKind == NUMERIC_KIND_INT4)
        {
            int target = bytesToOrderedInt(targetBytes, 0);
            return readInt4At(secA, chunkOff, idx & 127) == target ? idx : -1;
        }
        if (numericKind == NUMERIC_KIND_INT8)
        {
            long target = bytesToOrderedLong(targetBytes, 0);
            return readInt8At(secA, chunkOff, idx & 127) == target ? idx : -1;
        }

        return compareChunkEntry(secA, chunkOff, idx & 127, numericKind, fixedLen, targetBytes) == 0 ? idx : -1;
    }

    /**
     * Finds the first entry index in {@code 0..entryCount} satisfying {@code val >= target} (if {@code inclusive})
     * or {@code val > target} (if {@code !inclusive}).
     */
    public static int findLowerBound(byte[] secA, int secAOff, int secALen, int entryCount, int numericKind, int fixedLen,
                                     byte[] targetBytes, boolean inclusive) throws CorruptIndexException
    {
        if (entryCount == 0)
            return 0;

        int chunkCount = validateChunks(secA, secAOff, secALen, entryCount);

        if (numericKind == NUMERIC_KIND_INT4)
        {
            int target = bytesToOrderedInt(targetBytes, 0);
            int cLo = 0;
            int cHi = chunkCount - 1;
            while (cLo <= cHi)
            {
                int mid = (cLo + cHi) >>> 1;
                int base = ScalarV10BlockKernels.getIntLE(secA, secAOff + chunkOffset(secA, secAOff, secALen, mid));
                if (base < target || (base == target && !inclusive))
                    cLo = mid + 1;
                else
                    cHi = mid - 1;
            }
            int chunkIdx = cHi < 0 ? 0 : cHi;
            int chunkStart = chunkIdx << 7;
            int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx);
            return chunkStart + lowerBoundInt4Branchless(secA, chunkOff, n, target, inclusive);
        }

        if (numericKind == NUMERIC_KIND_INT8)
        {
            long target = bytesToOrderedLong(targetBytes, 0);
            int cLo = 0;
            int cHi = chunkCount - 1;
            while (cLo <= cHi)
            {
                int mid = (cLo + cHi) >>> 1;
                long base = V10SectionB.getLongLE(secA, secAOff + chunkOffset(secA, secAOff, secALen, mid));
                if (base < target || (base == target && !inclusive))
                    cLo = mid + 1;
                else
                    cHi = mid - 1;
            }
            int chunkIdx = cHi < 0 ? 0 : cHi;
            int chunkStart = chunkIdx << 7;
            int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx);
            return chunkStart + lowerBoundInt8Branchless(secA, chunkOff, n, target, inclusive);
        }

        // For INT1, INT2, and FIXED_BYTES, binary search chunk first values and then the target chunk.
        int cLo = 0;
        int cHi = chunkCount - 1;
        while (cLo <= cHi)
        {
            int mid = (cLo + cHi) >>> 1;
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, mid);
            int cmp = compareChunkEntry(secA, chunkOff, 0, numericKind, fixedLen, targetBytes);
            if (cmp < 0 || (cmp == 0 && !inclusive))
                cLo = mid + 1;
            else
                cHi = mid - 1;
        }
        int chunkIdx = cHi < 0 ? 0 : cHi;
        int chunkStart = chunkIdx << 7;
        int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
        int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx);

        int lo = 0;
        int hi = n;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            int cmp = compareChunkEntry(secA, chunkOff, mid, numericKind, fixedLen, targetBytes);
            if (cmp < 0 || (cmp == 0 && !inclusive))
                lo = mid + 1;
            else
                hi = mid;
        }
        return chunkStart + lo;
    }

    /**
     * Finds the exclusive upper entry index in {@code 0..entryCount} of entries {@code <= target} (if {@code inclusive})
     * or {@code < target} (if {@code !inclusive}).
     */
    public static int findUpperBound(byte[] secA, int secAOff, int secALen, int entryCount, int numericKind, int fixedLen,
                                     byte[] targetBytes, boolean inclusive) throws CorruptIndexException
    {
        return findLowerBound(secA, secAOff, secALen, entryCount, numericKind, fixedLen, targetBytes, !inclusive);
    }

    /**
     * Decodes entry {@code entryIdx} into comparable bytes {@code out[0..fixedLen)}.
     */
    public static void decodeTermAt(byte[] secA, int secAOff, int secALen, int entryCount, int numericKind, int fixedLen, int entryIdx, byte[] out) throws CorruptIndexException
    {
        validateChunks(secA, secAOff, secALen, entryCount);
        int chunkIdx = entryIdx >>> 7;
        int localIdx = entryIdx & 127;
        int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx);

        if (numericKind == NUMERIC_KIND_INT4)
        {
            orderedIntToBytes(readInt4At(secA, chunkOff, localIdx), out, 0);
        }
        else if (numericKind == NUMERIC_KIND_INT8)
        {
            orderedLongToBytes(readInt8At(secA, chunkOff, localIdx), out, 0);
        }
        else if (numericKind == NUMERIC_KIND_INT1 || numericKind == NUMERIC_KIND_INT2)
        {
            int enc = secA[chunkOff] & 0xFF;
            int off = enc == ENC_CONSTANT ? chunkOff + 1 : chunkOff + 1 + localIdx * fixedLen;
            System.arraycopy(secA, off, out, 0, fixedLen);
        }
        else
        {
            int prefixLen = secA[chunkOff] & 0xFF;
            int suffixLen = fixedLen - prefixLen;
            if (prefixLen > 0)
                System.arraycopy(secA, chunkOff + 1, out, 0, prefixLen);
            if (suffixLen > 0)
                System.arraycopy(secA, chunkOff + 1 + prefixLen + localIdx * suffixLen, out, prefixLen, suffixLen);
        }
    }

    private static int lowerBoundInt4Branchless(byte[] secA, int chunkOff, int n, int target, boolean inclusive)
    {
        int base = ScalarV10BlockKernels.getIntLE(secA, chunkOff);
        int enc = secA[chunkOff + 4] & 0xFF;
        if (enc == ENC_CONSTANT)
            return (base < target || (base == target && !inclusive)) ? n : 0;

        int dataOff = chunkOff + 5;
        int pos = 0;
        int len = n;
        if (enc == ENC_RAW_INT32)
        {
            while (len > 1)
            {
                int half = len >>> 1;
                int v = ScalarV10BlockKernels.getIntLE(secA, dataOff + ((pos + half) << 2));
                boolean step = inclusive ? (v < target) : (v <= target);
                pos += step ? half : 0;
                len -= half;
            }
            int v = ScalarV10BlockKernels.getIntLE(secA, dataOff + (pos << 2));
            return (inclusive ? (v < target) : (v <= target)) ? pos + 1 : pos;
        }

        while (len > 1)
        {
            int half = len >>> 1;
            int v = base + (int) readPackedBits(secA, dataOff, pos + half, enc);
            boolean step = inclusive ? (v < target) : (v <= target);
            pos += step ? half : 0;
            len -= half;
        }
        int v = base + (int) readPackedBits(secA, dataOff, pos, enc);
        return (inclusive ? (v < target) : (v <= target)) ? pos + 1 : pos;
    }

    private static int lowerBoundInt8Branchless(byte[] secA, int chunkOff, int n, long target, boolean inclusive)
    {
        long base = V10SectionB.getLongLE(secA, chunkOff);
        int enc = secA[chunkOff + 8] & 0xFF;
        if (enc == ENC_CONSTANT)
            return (base < target || (base == target && !inclusive)) ? n : 0;

        int dataOff = chunkOff + 9;
        int pos = 0;
        int len = n;
        if (enc == ENC_RAW_INT64)
        {
            while (len > 1)
            {
                int half = len >>> 1;
                long v = V10SectionB.getLongLE(secA, dataOff + ((pos + half) << 3));
                boolean step = inclusive ? (v < target) : (v <= target);
                pos += step ? half : 0;
                len -= half;
            }
            long v = V10SectionB.getLongLE(secA, dataOff + (pos << 3));
            return (inclusive ? (v < target) : (v <= target)) ? pos + 1 : pos;
        }

        while (len > 1)
        {
            int half = len >>> 1;
            long v = base + readPackedBits(secA, dataOff, pos + half, enc);
            boolean step = inclusive ? (v < target) : (v <= target);
            pos += step ? half : 0;
            len -= half;
        }
        long v = base + readPackedBits(secA, dataOff, pos, enc);
        return (inclusive ? (v < target) : (v <= target)) ? pos + 1 : pos;
    }

    private static int readInt4At(byte[] secA, int chunkOff, int localIdx)
    {
        int base = ScalarV10BlockKernels.getIntLE(secA, chunkOff);
        int enc = secA[chunkOff + 4] & 0xFF;
        if (enc == ENC_CONSTANT)
            return base;
        if (enc == ENC_RAW_INT32)
            return ScalarV10BlockKernels.getIntLE(secA, chunkOff + 5 + (localIdx << 2));
        return base + (int) readPackedBits(secA, chunkOff + 5, localIdx, enc);
    }

    private static long readInt8At(byte[] secA, int chunkOff, int localIdx)
    {
        long base = V10SectionB.getLongLE(secA, chunkOff);
        int enc = secA[chunkOff + 8] & 0xFF;
        if (enc == ENC_CONSTANT)
            return base;
        if (enc == ENC_RAW_INT64)
            return V10SectionB.getLongLE(secA, chunkOff + 9 + (localIdx << 3));
        return base + readPackedBits(secA, chunkOff + 9, localIdx, enc);
    }

    private static int compareChunkEntry(byte[] secA, int chunkOff, int localIdx, int numericKind, int fixedLen, byte[] target)
    {
        if (numericKind == NUMERIC_KIND_INT1 || numericKind == NUMERIC_KIND_INT2)
        {
            int enc = secA[chunkOff] & 0xFF;
            int off = enc == ENC_CONSTANT ? chunkOff + 1 : chunkOff + 1 + localIdx * fixedLen;
            return compareFixed(secA, off, target, 0, fixedLen);
        }

        int prefixLen = secA[chunkOff] & 0xFF;
        int suffixLen = fixedLen - prefixLen;
        if (prefixLen > 0)
        {
            int cmp = compareFixed(secA, chunkOff + 1, target, 0, prefixLen);
            if (cmp != 0)
                return cmp;
        }
        if (suffixLen == 0)
            return 0;
        int suffOff = chunkOff + 1 + prefixLen + localIdx * suffixLen;
        return compareFixed(secA, suffOff, target, prefixLen, suffixLen);
    }

    private static void writePackedDeltas32(DataOutputBuffer out, int[] vals, int n, int base, int bw) throws IOException
    {
        int totalBits = n * bw;
        int words = (totalBits + 63) >>> 6;
        long[] buf = new long[words];
        long mask = (1L << bw) - 1L;
        for (int i = 0; i < n; i++)
        {
            long delta = Integer.toUnsignedLong(vals[i] - base) & mask;
            int bitPos = i * bw;
            int w = bitPos >>> 6;
            int b = bitPos & 63;
            buf[w] |= (delta << b);
            if (b + bw > 64)
                buf[w + 1] |= (delta >>> (64 - b));
        }
        for (int w = 0; w < words; w++)
            V10PostingsWriter.writeLongLE(out, buf[w]);
    }

    private static void writePackedDeltas64(DataOutputBuffer out, long[] vals, int n, long base, int bw) throws IOException
    {
        int totalBits = n * bw;
        int words = (totalBits + 63) >>> 6;
        long[] buf = new long[words];
        long mask = (1L << bw) - 1L;
        for (int i = 0; i < n; i++)
        {
            long delta = (vals[i] - base) & mask;
            int bitPos = i * bw;
            int w = bitPos >>> 6;
            int b = bitPos & 63;
            buf[w] |= (delta << b);
            if (b + bw > 64)
                buf[w + 1] |= (delta >>> (64 - b));
        }
        for (int w = 0; w < words; w++)
            V10PostingsWriter.writeLongLE(out, buf[w]);
    }

    private static long readPackedBits(byte[] buf, int dataOff, int idx, int bw)
    {
        int bitPos = idx * bw;
        int w = bitPos >>> 6;
        int b = bitPos & 63;
        long lo = V10SectionB.getLongLE(buf, dataOff + (w << 3)) >>> b;
        if (b + bw > 64)
        {
            long hi = V10SectionB.getLongLE(buf, dataOff + ((w + 1) << 3));
            lo |= hi << (64 - b);
        }
        return lo & ((1L << bw) - 1L);
    }

    private static int validateChunks(byte[] secA, int secAOff, int secALen, int entryCount) throws CorruptIndexException
    {
        if (entryCount <= 0 || secAOff < 0 || secALen < Short.BYTES || secAOff + secALen > secA.length)
            throw new CorruptIndexException("Invalid numeric leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, "TERMS_DATA");
        int chunkCount = readU16(secA, secAOff);
        int expectedChunks = (entryCount + CHUNK_SIZE - 1) / CHUNK_SIZE;
        long headerBytes = Short.BYTES + (long) chunkCount * Integer.BYTES;
        if (chunkCount <= 0 || chunkCount != expectedChunks || headerBytes >= secALen)
            throw new CorruptIndexException("Invalid numeric leaf chunkCount " + chunkCount + " for entryCount " + entryCount, "TERMS_DATA");
        return chunkCount;
    }

    private static int readU16(byte[] buf, int off)
    {
        return (buf[off] & 0xFF) | ((buf[off + 1] & 0xFF) << 8);
    }

    private static int chunkOffset(byte[] secA, int secAOff, int secALen, int chunkIdx) throws CorruptIndexException
    {
        int off = ScalarV10BlockKernels.getIntLE(secA, secAOff + Short.BYTES + (chunkIdx << 2));
        if (off < Short.BYTES || off >= secALen)
            throw new CorruptIndexException("Invalid numeric leaf chunk offset " + off + " for secALen " + secALen, "TERMS_DATA");
        return off;
    }

    public static int bytesToOrderedInt(byte[] b, int off)
    {
        int be = ((b[off] & 0xFF) << 24)
                 | ((b[off + 1] & 0xFF) << 16)
                 | ((b[off + 2] & 0xFF) << 8)
                 | (b[off + 3] & 0xFF);
        return be ^ 0x80000000;
    }

    public static void orderedIntToBytes(int v, byte[] out, int off)
    {
        int be = v ^ 0x80000000;
        out[off] = (byte) (be >>> 24);
        out[off + 1] = (byte) (be >>> 16);
        out[off + 2] = (byte) (be >>> 8);
        out[off + 3] = (byte) be;
    }

    public static long bytesToOrderedLong(byte[] b, int off)
    {
        long hi = (((b[off] & 0xFFL) << 24)
                   | ((b[off + 1] & 0xFFL) << 16)
                   | ((b[off + 2] & 0xFFL) << 8)
                   | (b[off + 3] & 0xFFL)) << 32;
        long lo = ((b[off + 4] & 0xFFL) << 24)
                  | ((b[off + 5] & 0xFFL) << 16)
                  | ((b[off + 6] & 0xFFL) << 8)
                  | (b[off + 7] & 0xFFL);
        return (hi | lo) ^ 0x8000000000000000L;
    }

    public static void orderedLongToBytes(long v, byte[] out, int off)
    {
        long be = v ^ 0x8000000000000000L;
        out[off] = (byte) (be >>> 56);
        out[off + 1] = (byte) (be >>> 48);
        out[off + 2] = (byte) (be >>> 40);
        out[off + 3] = (byte) (be >>> 32);
        out[off + 4] = (byte) (be >>> 24);
        out[off + 5] = (byte) (be >>> 16);
        out[off + 6] = (byte) (be >>> 8);
        out[off + 7] = (byte) be;
    }

    private static int compareFixed(byte[] a, int aOff, byte[] b, int bOff, int len)
    {
        for (int i = 0; i < len; i++)
        {
            int va = a[aOff + i] & 0xFF;
            int vb = b[bOff + i] & 0xFF;
            if (va != vb)
                return va - vb;
        }
        return 0;
    }
}
