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
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Columnar 128-element big-endian numeric leaf block (Section A) with zero-copy {@link ByteBuffer}
 * search supporting O(1) random-access unsigned delta bit-packing for 4-byte and 8-byte comparable keys
 * and common-prefix fixed-stride suffixes for other fixed widths (1B, 2B, 16B, 20B, 24B).
 */
public final class V10NumericLeafBlock
{
    public static final int CHUNK_SIZE = 128;

    private static final int ENC_CONSTANT = 0;
    private static final int ENC_RAW_INT32 = 32;
    private static final int ENC_RAW_INT64 = 64;

    private static final int RAW_INT32_THRESHOLD = 29;
    private static final int RAW_INT64_THRESHOLD = 57;

    private V10NumericLeafBlock()
    {
    }

    /**
     * Reusable numeric leaf block builder allocating only the active staging array for {@code fixedLen}
     * and accepting raw unsigned 4B/8B keys directly without sign-bit flips or per-row copies.
     */
    public static final class Builder
    {
        private final int fixedLen;

        private final DataOutputBuffer chunksBody = new DataOutputBuffer(4096);
        private final DataOutputBuffer secAOut = new DataOutputBuffer(4096);
        private int[] chunkOffsets = new int[16];
        private int chunkCount = 0;
        private int entryCount = 0;

        private final byte[] firstKey;
        private final byte[] lastKey;
        private int lastVal32;
        private long lastVal64;

        private final int[] stage32;
        private final long[] stage64;
        private final long[] packedScratch;
        private final byte[] stageBytes;
        private int stageCount = 0;

        public Builder(int fixedLen)
        {
            this.fixedLen = fixedLen;
            this.firstKey = new byte[fixedLen];
            this.lastKey = new byte[fixedLen];
            if (fixedLen == Integer.BYTES)
            {
                this.stage32 = new int[CHUNK_SIZE];
                this.stage64 = null;
                this.packedScratch = new long[CHUNK_SIZE];
                this.stageBytes = null;
            }
            else if (fixedLen == Long.BYTES)
            {
                this.stage32 = null;
                this.stage64 = new long[CHUNK_SIZE];
                this.packedScratch = new long[CHUNK_SIZE];
                this.stageBytes = null;
            }
            else
            {
                this.stage32 = null;
                this.stage64 = null;
                this.packedScratch = null;
                this.stageBytes = new byte[CHUNK_SIZE * fixedLen];
            }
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
            return Short.BYTES + (chunkCount + 1) * Integer.BYTES + chunksBody.getLength() + stageCount * fixedLen;
        }

        public void addInt4(int unsignedKey) throws IOException
        {
            if (entryCount == 0)
                ByteArrayUtil.putInt(firstKey, 0, unsignedKey);
            lastVal32 = unsignedKey;
            stage32[stageCount++] = unsignedKey;
            entryCount++;
            if (stageCount == CHUNK_SIZE)
                flushChunk();
        }

        public void addInt8(long unsignedKey) throws IOException
        {
            if (entryCount == 0)
                ByteArrayUtil.putLong(firstKey, 0, unsignedKey);
            lastVal64 = unsignedKey;
            stage64[stageCount++] = unsignedKey;
            entryCount++;
            if (stageCount == CHUNK_SIZE)
                flushChunk();
        }

        public void addValue(byte[] comparableBytes, int off) throws IOException
        {
            if (fixedLen == Integer.BYTES)
            {
                addInt4(ByteArrayUtil.getInt(comparableBytes, off));
                return;
            }
            if (fixedLen == Long.BYTES)
            {
                addInt8(ByteArrayUtil.getLong(comparableBytes, off));
                return;
            }
            if (entryCount == 0)
                System.arraycopy(comparableBytes, off, firstKey, 0, fixedLen);
            System.arraycopy(comparableBytes, off, stageBytes, stageCount * fixedLen, fixedLen);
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
            if (fixedLen == Integer.BYTES)
            {
                int base = stage32[0];
                long span = Integer.toUnsignedLong(stage32[n - 1] - base);
                int bw = span == 0L ? 0 : 64 - Long.numberOfLeadingZeros(span);
                chunksBody.writeInt(base);
                if (bw == 0)
                {
                    chunksBody.writeByte(ENC_CONSTANT);
                }
                else if (bw >= RAW_INT32_THRESHOLD)
                {
                    chunksBody.writeByte(ENC_RAW_INT32);
                    for (int i = 0; i < n; i++)
                        chunksBody.writeInt(stage32[i]);
                }
                else
                {
                    chunksBody.writeByte(bw);
                    writePackedDeltas32(chunksBody, stage32, n, base, bw, packedScratch);
                }
            }
            else if (fixedLen == Long.BYTES)
            {
                long base = stage64[0];
                long span = stage64[n - 1] - base;
                int bw = span == 0L ? 0 : 64 - Long.numberOfLeadingZeros(span);
                chunksBody.writeLong(base);
                if (bw == 0)
                {
                    chunksBody.writeByte(ENC_CONSTANT);
                }
                else if (bw >= RAW_INT64_THRESHOLD)
                {
                    chunksBody.writeByte(ENC_RAW_INT64);
                    for (int i = 0; i < n; i++)
                        chunksBody.writeLong(stage64[i]);
                }
                else
                {
                    chunksBody.writeByte(bw);
                    writePackedDeltas64(chunksBody, stage64, n, base, bw, packedScratch);
                }
            }
            else
            {
                int lastOff = (n - 1) * fixedLen;
                System.arraycopy(stageBytes, lastOff, lastKey, 0, fixedLen);
                int prefixLen = Arrays.mismatch(stageBytes, 0, fixedLen, stageBytes, lastOff, lastOff + fixedLen);
                if (prefixLen < 0)
                    prefixLen = fixedLen;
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
            if (entryCount > 0)
            {
                if (fixedLen == Integer.BYTES)
                    ByteArrayUtil.putInt(lastKey, 0, lastVal32);
                else if (fixedLen == Long.BYTES)
                    ByteArrayUtil.putLong(lastKey, 0, lastVal64);
            }
            secAOut.clear();
            int headerBytes = Short.BYTES + chunkCount * Integer.BYTES;
            secAOut.writeShort(chunkCount);
            for (int c = 0; c < chunkCount; c++)
                secAOut.writeInt(headerBytes + chunkOffsets[c]);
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
     * Reusable cursor decoding numeric terms across a validated leaf block, refreshing chunk bounds
     * only on 128-entry chunk transitions in either ascending or descending order.
     */
    public static final class TermCursor
    {
        private ByteBuffer secA;
        private int secAOff;
        private int secALen;
        private int secAEnd;
        private int entryCount;
        private int fixedLen;
        private String filePath;

        private int loadedChunkIdx = -1;
        private int chunkOff;
        private int chunkEnc;
        private int chunkBase32;
        private long chunkBase64;
        private int chunkPrefixLen;
        private int chunkSuffixLen;

        public void reset(ByteBuffer secA, int secAOff, int secALen, int entryCount, int fixedLen, String filePath) throws CorruptIndexException
        {
            validateChunks(secA, secAOff, secALen, entryCount, filePath);
            this.secA = secA;
            this.secAOff = secAOff;
            this.secALen = secALen;
            this.secAEnd = secAOff + secALen;
            this.entryCount = entryCount;
            this.fixedLen = fixedLen;
            this.filePath = filePath;
            this.loadedChunkIdx = -1;
        }

        public void decodeAt(int entryIdx, byte[] out) throws CorruptIndexException
        {
            int chunkIdx = entryIdx >>> 7;
            if (chunkIdx != loadedChunkIdx)
                loadChunk(chunkIdx);
            int localIdx = entryIdx & 127;
            if (fixedLen == Integer.BYTES)
            {
                int v = chunkEnc == ENC_CONSTANT
                        ? chunkBase32
                        : (chunkEnc == ENC_RAW_INT32
                           ? secA.getInt(chunkOff + 5 + (localIdx << 2))
                           : chunkBase32 + (int) readPackedBits(secA, chunkOff + 5, localIdx, chunkEnc));
                ByteArrayUtil.putInt(out, 0, v);
            }
            else if (fixedLen == Long.BYTES)
            {
                long v = chunkEnc == ENC_CONSTANT
                         ? chunkBase64
                         : (chunkEnc == ENC_RAW_INT64
                            ? secA.getLong(chunkOff + 9 + (localIdx << 3))
                            : chunkBase64 + readPackedBits(secA, chunkOff + 9, localIdx, chunkEnc));
                ByteArrayUtil.putLong(out, 0, v);
            }
            else
            {
                if (chunkPrefixLen > 0)
                    FastByteOperations.copy(secA, chunkOff + 1, out, 0, chunkPrefixLen);
                if (chunkSuffixLen > 0)
                    FastByteOperations.copy(secA, chunkOff + 1 + chunkPrefixLen + localIdx * chunkSuffixLen, out, chunkPrefixLen, chunkSuffixLen);
            }
        }

        private void loadChunk(int chunkIdx) throws CorruptIndexException
        {
            int n = Math.min(CHUNK_SIZE, entryCount - (chunkIdx << 7));
            int off = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx, filePath);
            if (fixedLen == Integer.BYTES)
            {
                validateInt4Chunk(secA, off, secAEnd, n, filePath);
                chunkBase32 = secA.getInt(off);
                chunkEnc = secA.get(off + 4) & 0xFF;
            }
            else if (fixedLen == Long.BYTES)
            {
                validateInt8Chunk(secA, off, secAEnd, n, filePath);
                chunkBase64 = secA.getLong(off);
                chunkEnc = secA.get(off + 8) & 0xFF;
            }
            else
            {
                validateFixedChunk(secA, off, secAEnd, n, fixedLen, filePath);
                chunkPrefixLen = secA.get(off) & 0xFF;
                chunkSuffixLen = fixedLen - chunkPrefixLen;
            }
            this.chunkOff = off;
            this.loadedChunkIdx = chunkIdx;
        }
    }

    /**
     * Single-pass zero-copy exact match lookup directly inside a big-endian {@link ByteBuffer}.
     */
    public static int findExact(ByteBuffer secA, int secAOff, int secALen, int entryCount, int fixedLen,
                                byte[] targetBytes, int targetOff, String filePath) throws CorruptIndexException
    {
        if (entryCount == 0)
            return -1;
        int res = search(secA, secAOff, secALen, entryCount, fixedLen, targetBytes, targetOff, true, true, filePath);
        return res >= 0 ? res : -1;
    }

    /**
     * Finds the first entry index in {@code 0..entryCount} satisfying {@code val >= target} (if {@code inclusive})
     * or {@code val > target} (if {@code !inclusive}).
     */
    public static int findLowerBound(ByteBuffer secA, int secAOff, int secALen, int entryCount, int fixedLen,
                                     byte[] targetBytes, int targetOff, boolean inclusive, String filePath) throws CorruptIndexException
    {
        if (entryCount == 0)
            return 0;
        return search(secA, secAOff, secALen, entryCount, fixedLen, targetBytes, targetOff, inclusive, false, filePath);
    }

    /**
     * Finds the exclusive upper entry index in {@code 0..entryCount} of entries {@code <= target} (if {@code inclusive})
     * or {@code < target} (if {@code !inclusive}).
     */
    public static int findUpperBound(ByteBuffer secA, int secAOff, int secALen, int entryCount, int fixedLen,
                                     byte[] targetBytes, int targetOff, boolean inclusive, String filePath) throws CorruptIndexException
    {
        return findLowerBound(secA, secAOff, secALen, entryCount, fixedLen, targetBytes, targetOff, !inclusive, filePath);
    }

    private static int search(ByteBuffer secA, int secAOff, int secALen, int entryCount, int fixedLen,
                              byte[] targetBytes, int targetOff, boolean inclusive, boolean exactOnly, String filePath) throws CorruptIndexException
    {
        int chunkCount = validateChunks(secA, secAOff, secALen, entryCount, filePath);
        int secAEnd = secAOff + secALen;

        if (fixedLen == Integer.BYTES)
        {
            int target = ByteArrayUtil.getInt(targetBytes, targetOff);
            int cLo = 0;
            int cHi = chunkCount - 1;
            while (cLo <= cHi)
            {
                int mid = (cLo + cHi) >>> 1;
                int midOff = secAOff + chunkOffset(secA, secAOff, secALen, mid, filePath);
                if (5 > secAEnd - midOff)
                    throw new CorruptIndexException("Truncated INT4 chunk header at " + midOff, filePath);
                int cmp = Integer.compareUnsigned(secA.getInt(midOff), target);
                if (cmp < 0 || (cmp == 0 && !inclusive))
                    cLo = mid + 1;
                else
                    cHi = mid - 1;
            }
            int chunkIdx = Math.max(0, cHi);
            int chunkStart = chunkIdx << 7;
            int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx, filePath);
            validateInt4Chunk(secA, chunkOff, secAEnd, n, filePath);
            int local = lowerBoundInt4Branchless(secA, chunkOff, n, target, inclusive);
            if (!exactOnly)
                return chunkStart + local;
            if (local < n)
                return readInt4At(secA, chunkOff, local) == target ? (chunkStart + local) : -1;
            int nextChunk = chunkIdx + 1;
            if (nextChunk >= chunkCount)
                return -1;
            int nextOff = secAOff + chunkOffset(secA, secAOff, secALen, nextChunk, filePath);
            if (5 > secAEnd - nextOff)
                throw new CorruptIndexException("Truncated INT4 chunk header at " + nextOff, filePath);
            return secA.getInt(nextOff) == target ? (nextChunk << 7) : -1;
        }

        if (fixedLen == Long.BYTES)
        {
            long target = ByteArrayUtil.getLong(targetBytes, targetOff);
            int cLo = 0;
            int cHi = chunkCount - 1;
            while (cLo <= cHi)
            {
                int mid = (cLo + cHi) >>> 1;
                int midOff = secAOff + chunkOffset(secA, secAOff, secALen, mid, filePath);
                if (9 > secAEnd - midOff)
                    throw new CorruptIndexException("Truncated INT8 chunk header at " + midOff, filePath);
                int cmp = Long.compareUnsigned(secA.getLong(midOff), target);
                if (cmp < 0 || (cmp == 0 && !inclusive))
                    cLo = mid + 1;
                else
                    cHi = mid - 1;
            }
            int chunkIdx = Math.max(0, cHi);
            int chunkStart = chunkIdx << 7;
            int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx, filePath);
            validateInt8Chunk(secA, chunkOff, secAEnd, n, filePath);
            int local = lowerBoundInt8Branchless(secA, chunkOff, n, target, inclusive);
            if (!exactOnly)
                return chunkStart + local;
            if (local < n)
                return readInt8At(secA, chunkOff, local) == target ? (chunkStart + local) : -1;
            int nextChunk = chunkIdx + 1;
            if (nextChunk >= chunkCount)
                return -1;
            int nextOff = secAOff + chunkOffset(secA, secAOff, secALen, nextChunk, filePath);
            if (9 > secAEnd - nextOff)
                throw new CorruptIndexException("Truncated INT8 chunk header at " + nextOff, filePath);
            return secA.getLong(nextOff) == target ? (nextChunk << 7) : -1;
        }

        int cLo = 0;
        int cHi = chunkCount - 1;
        while (cLo <= cHi)
        {
            int mid = (cLo + cHi) >>> 1;
            int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, mid, filePath);
            validateFixedChunk(secA, chunkOff, secAEnd, 1, fixedLen, filePath);
            int cmp = compareFixedChunkEntry(secA, chunkOff, 0, fixedLen, targetBytes, targetOff);
            if (cmp < 0 || (cmp == 0 && !inclusive))
                cLo = mid + 1;
            else
                cHi = mid - 1;
        }
        int chunkIdx = Math.max(0, cHi);
        int chunkStart = chunkIdx << 7;
        int n = Math.min(CHUNK_SIZE, entryCount - chunkStart);
        int chunkOff = secAOff + chunkOffset(secA, secAOff, secALen, chunkIdx, filePath);
        validateFixedChunk(secA, chunkOff, secAEnd, n, fixedLen, filePath);

        int lo = 0;
        int hi = n;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            int cmp = compareFixedChunkEntry(secA, chunkOff, mid, fixedLen, targetBytes, targetOff);
            if (cmp < 0 || (cmp == 0 && !inclusive))
                lo = mid + 1;
            else
                hi = mid;
        }
        if (!exactOnly)
            return chunkStart + lo;
        if (lo < n)
            return compareFixedChunkEntry(secA, chunkOff, lo, fixedLen, targetBytes, targetOff) == 0 ? (chunkStart + lo) : -1;
        int nextChunk = chunkIdx + 1;
        if (nextChunk >= chunkCount)
            return -1;
        int nextOff = secAOff + chunkOffset(secA, secAOff, secALen, nextChunk, filePath);
        validateFixedChunk(secA, nextOff, secAEnd, 1, fixedLen, filePath);
        return compareFixedChunkEntry(secA, nextOff, 0, fixedLen, targetBytes, targetOff) == 0 ? (nextChunk << 7) : -1;
    }

    private static int lowerBoundInt4Branchless(ByteBuffer secA, int chunkOff, int n, int target, boolean inclusive)
    {
        int base = secA.getInt(chunkOff);
        int enc = secA.get(chunkOff + 4) & 0xFF;
        if (enc == ENC_CONSTANT)
        {
            int cmp = Integer.compareUnsigned(base, target);
            return (cmp < 0 || (cmp == 0 && !inclusive)) ? n : 0;
        }

        int dataOff = chunkOff + 5;
        int pos = 0;
        int len = n;
        if (enc == ENC_RAW_INT32)
        {
            while (len > 1)
            {
                int half = len >>> 1;
                int cmp = Integer.compareUnsigned(secA.getInt(dataOff + ((pos + half) << 2)), target);
                pos += (inclusive ? cmp < 0 : cmp <= 0) ? half : 0;
                len -= half;
            }
            int cmp = Integer.compareUnsigned(secA.getInt(dataOff + (pos << 2)), target);
            return (inclusive ? cmp < 0 : cmp <= 0) ? pos + 1 : pos;
        }

        while (len > 1)
        {
            int half = len >>> 1;
            int cmp = Integer.compareUnsigned(base + (int) readPackedBits(secA, dataOff, pos + half, enc), target);
            pos += (inclusive ? cmp < 0 : cmp <= 0) ? half : 0;
            len -= half;
        }
        int cmp = Integer.compareUnsigned(base + (int) readPackedBits(secA, dataOff, pos, enc), target);
        return (inclusive ? cmp < 0 : cmp <= 0) ? pos + 1 : pos;
    }

    private static int lowerBoundInt8Branchless(ByteBuffer secA, int chunkOff, int n, long target, boolean inclusive)
    {
        long base = secA.getLong(chunkOff);
        int enc = secA.get(chunkOff + 8) & 0xFF;
        if (enc == ENC_CONSTANT)
        {
            int cmp = Long.compareUnsigned(base, target);
            return (cmp < 0 || (cmp == 0 && !inclusive)) ? n : 0;
        }

        int dataOff = chunkOff + 9;
        int pos = 0;
        int len = n;
        if (enc == ENC_RAW_INT64)
        {
            while (len > 1)
            {
                int half = len >>> 1;
                int cmp = Long.compareUnsigned(secA.getLong(dataOff + ((pos + half) << 3)), target);
                pos += (inclusive ? cmp < 0 : cmp <= 0) ? half : 0;
                len -= half;
            }
            int cmp = Long.compareUnsigned(secA.getLong(dataOff + (pos << 3)), target);
            return (inclusive ? cmp < 0 : cmp <= 0) ? pos + 1 : pos;
        }

        while (len > 1)
        {
            int half = len >>> 1;
            int cmp = Long.compareUnsigned(base + readPackedBits(secA, dataOff, pos + half, enc), target);
            pos += (inclusive ? cmp < 0 : cmp <= 0) ? half : 0;
            len -= half;
        }
        int cmp = Long.compareUnsigned(base + readPackedBits(secA, dataOff, pos, enc), target);
        return (inclusive ? cmp < 0 : cmp <= 0) ? pos + 1 : pos;
    }

    private static int readInt4At(ByteBuffer secA, int chunkOff, int localIdx)
    {
        int base = secA.getInt(chunkOff);
        int enc = secA.get(chunkOff + 4) & 0xFF;
        if (enc == ENC_CONSTANT)
            return base;
        if (enc == ENC_RAW_INT32)
            return secA.getInt(chunkOff + 5 + (localIdx << 2));
        return base + (int) readPackedBits(secA, chunkOff + 5, localIdx, enc);
    }

    private static long readInt8At(ByteBuffer secA, int chunkOff, int localIdx)
    {
        long base = secA.getLong(chunkOff);
        int enc = secA.get(chunkOff + 8) & 0xFF;
        if (enc == ENC_CONSTANT)
            return base;
        if (enc == ENC_RAW_INT64)
            return secA.getLong(chunkOff + 9 + (localIdx << 3));
        return base + readPackedBits(secA, chunkOff + 9, localIdx, enc);
    }

    private static int compareFixedChunkEntry(ByteBuffer secA, int chunkOff, int localIdx, int fixedLen, byte[] target, int targetOff)
    {
        int prefixLen = secA.get(chunkOff) & 0xFF;
        int suffixLen = fixedLen - prefixLen;
        if (prefixLen > 0)
        {
            int cmp = FastByteOperations.compareUnsigned(secA, chunkOff + 1, prefixLen, target, targetOff, prefixLen);
            if (cmp != 0)
                return cmp;
        }
        if (suffixLen == 0)
            return 0;
        return FastByteOperations.compareUnsigned(secA, chunkOff + 1 + prefixLen + localIdx * suffixLen, suffixLen,
                                                  target, targetOff + prefixLen, suffixLen);
    }

    private static void writePackedDeltas32(DataOutputBuffer out, int[] vals, int n, int base, int bw, long[] scratch) throws IOException
    {
        int words = ((n * bw) + 63) >>> 6;
        Arrays.fill(scratch, 0, words, 0L);
        long mask = (1L << bw) - 1L;
        for (int i = 0; i < n; i++)
        {
            long delta = Integer.toUnsignedLong(vals[i] - base) & mask;
            int bitPos = i * bw;
            int w = bitPos >>> 6;
            int b = bitPos & 63;
            scratch[w] |= (delta << b);
            if (b + bw > 64)
                scratch[w + 1] |= (delta >>> (64 - b));
        }
        for (int w = 0; w < words; w++)
            out.writeLong(scratch[w]);
    }

    private static void writePackedDeltas64(DataOutputBuffer out, long[] vals, int n, long base, int bw, long[] scratch) throws IOException
    {
        int words = ((n * bw) + 63) >>> 6;
        Arrays.fill(scratch, 0, words, 0L);
        long mask = (1L << bw) - 1L;
        for (int i = 0; i < n; i++)
        {
            long delta = (vals[i] - base) & mask;
            int bitPos = i * bw;
            int w = bitPos >>> 6;
            int b = bitPos & 63;
            scratch[w] |= (delta << b);
            if (b + bw > 64)
                scratch[w + 1] |= (delta >>> (64 - b));
        }
        for (int w = 0; w < words; w++)
            out.writeLong(scratch[w]);
    }

    private static long readPackedBits(ByteBuffer buf, int dataOff, int idx, int bw)
    {
        int bitPos = idx * bw;
        int w = bitPos >>> 6;
        int b = bitPos & 63;
        long lo = buf.getLong(dataOff + (w << 3)) >>> b;
        if (b + bw > 64)
            lo |= buf.getLong(dataOff + ((w + 1) << 3)) << (64 - b);
        return lo & ((1L << bw) - 1L);
    }

    private static int validateChunks(ByteBuffer secA, int secAOff, int secALen, int entryCount, String filePath) throws CorruptIndexException
    {
        if (entryCount <= 0 || secAOff < 0 || secALen < Short.BYTES || secALen > secA.limit() - secAOff)
            throw new CorruptIndexException("Invalid numeric leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
        int chunkCount = secA.getShort(secAOff) & 0xFFFF;
        int expectedChunks = (entryCount + CHUNK_SIZE - 1) / CHUNK_SIZE;
        long headerBytes = Short.BYTES + (long) chunkCount * Integer.BYTES;
        if (chunkCount <= 0 || chunkCount != expectedChunks || headerBytes >= secALen)
            throw new CorruptIndexException("Invalid numeric leaf chunkCount " + chunkCount + " for entryCount " + entryCount, filePath);
        return chunkCount;
    }

    private static int chunkOffset(ByteBuffer secA, int secAOff, int secALen, int chunkIdx, String filePath) throws CorruptIndexException
    {
        int off = secA.getInt(secAOff + Short.BYTES + (chunkIdx << 2));
        if (off < Short.BYTES || off >= secALen)
            throw new CorruptIndexException("Invalid numeric leaf chunk offset " + off + " for secALen " + secALen, filePath);
        return off;
    }

    private static void validateInt4Chunk(ByteBuffer secA, int chunkOff, int secAEnd, int n, String filePath) throws CorruptIndexException
    {
        if (5 > secAEnd - chunkOff)
            throw new CorruptIndexException("Truncated INT4 chunk header at " + chunkOff, filePath);
        int enc = secA.get(chunkOff + 4) & 0xFF;
        int dataAvail = secAEnd - (chunkOff + 5);
        if (enc == ENC_CONSTANT)
            return;
        if (enc == ENC_RAW_INT32)
        {
            if ((long) n * Integer.BYTES > dataAvail)
                throw new CorruptIndexException("Truncated raw INT4 chunk payload for " + n + " entries", filePath);
            return;
        }
        if (enc < 1 || enc >= RAW_INT32_THRESHOLD)
            throw new CorruptIndexException("Invalid INT4 chunk encoding " + enc, filePath);
        long neededBytes = (((long) n * enc + 63L) >>> 6) * Long.BYTES;
        if (neededBytes > dataAvail)
            throw new CorruptIndexException("Truncated bit-packed INT4 chunk payload (enc=" + enc + ", n=" + n + ')', filePath);
    }

    private static void validateInt8Chunk(ByteBuffer secA, int chunkOff, int secAEnd, int n, String filePath) throws CorruptIndexException
    {
        if (9 > secAEnd - chunkOff)
            throw new CorruptIndexException("Truncated INT8 chunk header at " + chunkOff, filePath);
        int enc = secA.get(chunkOff + 8) & 0xFF;
        int dataAvail = secAEnd - (chunkOff + 9);
        if (enc == ENC_CONSTANT)
            return;
        if (enc == ENC_RAW_INT64)
        {
            if ((long) n * Long.BYTES > dataAvail)
                throw new CorruptIndexException("Truncated raw INT8 chunk payload for " + n + " entries", filePath);
            return;
        }
        if (enc < 1 || enc >= RAW_INT64_THRESHOLD)
            throw new CorruptIndexException("Invalid INT8 chunk encoding " + enc, filePath);
        long neededBytes = (((long) n * enc + 63L) >>> 6) * Long.BYTES;
        if (neededBytes > dataAvail)
            throw new CorruptIndexException("Truncated bit-packed INT8 chunk payload (enc=" + enc + ", n=" + n + ')', filePath);
    }

    private static void validateFixedChunk(ByteBuffer secA, int chunkOff, int secAEnd, int n, int fixedLen, String filePath) throws CorruptIndexException
    {
        if (chunkOff >= secAEnd)
            throw new CorruptIndexException("Truncated fixed-width chunk header at " + chunkOff, filePath);
        int prefixLen = secA.get(chunkOff) & 0xFF;
        if (prefixLen > fixedLen)
            throw new CorruptIndexException("Invalid fixed-width chunk prefixLen " + prefixLen + " > fixedLen " + fixedLen, filePath);
        int suffixLen = fixedLen - prefixLen;
        if (1L + prefixLen + (long) n * suffixLen > secAEnd - chunkOff)
            throw new CorruptIndexException("Truncated fixed-width chunk payload for " + n + " entries", filePath);
    }
}
