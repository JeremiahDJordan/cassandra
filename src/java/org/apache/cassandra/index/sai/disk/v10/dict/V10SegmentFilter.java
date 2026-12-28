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

import net.jpountz.xxhash.XXHash64;
import net.jpountz.xxhash.XXHashFactory;
import org.apache.cassandra.index.sai.disk.v10.V10PageChecksums;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererCursor;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Cache-line-aligned (64-byte) split-block Bloom filter stored in {@code TERMS_DATA} for fast exact-match
 * miss rejection before walking the upper trie or reading a leaf block.
 * <p>
 * Block counts are always powers of two so a writer that knows an upper bound on the term count can populate
 * the bitset directly and fold it down in half until it matches the actual term count. Blocks are packed
 * {@value #BLOCKS_PER_PAGE} per 4 KiB page ({@code 63 * 64 = 4032 <= 4092}) so no 64-byte block ever
 * crosses an inline page CRC trailer.
 */
public final class V10SegmentFilter
{
    public static final int BLOCK_BYTES = 64;
    public static final int BLOCKS_PER_PAGE = V10PageChecksums.USABLE_PAGE_BYTES / BLOCK_BYTES;
    public static final int MIN_BLOCKS_FOR_FILTER = 4;
    public static final int MIN_TERMS_FOR_FILTER = 256;
    // Cap filter at 32 MiB (524,288 blocks). Between ~26.8M terms and MAX_TERMS_FOR_FILTER the capped
    // filter operates at 6-10 bits/term before disabling.
    public static final int MAX_FILTER_BLOCKS = 1 << 19;
    public static final long MAX_TERMS_FOR_FILTER = 42_000_000L;

    private static final long HASH_SEED = 0x9747B28C4A7F31D5L;
    private static final XXHash64 XXH64 = XXHashFactory.fastestInstance().hash64();

    // Eight odd multiplicative-hash salts for the 8 x 64-bit lanes inside a 64-byte split block.
    private static final int SALT0 = 0x47B6137B;
    private static final int SALT1 = 0x44974D91;
    private static final int SALT2 = 0x8824AD5B;
    private static final int SALT3 = 0xA2B7289D;
    private static final int SALT4 = 0x705495C7;
    private static final int SALT5 = 0x2DF1424B;
    private static final int SALT6 = 0x9EFC4947;
    private static final int SALT7 = 0x5C6BFB31;

    private V10SegmentFilter()
    {
    }

    public static long hash64(byte[] key, int off, int len)
    {
        return XXH64.hash(key, off, len, HASH_SEED);
    }

    /**
     * Returns the power-of-2 number of 64-byte blocks (~10 bits/key target, ~0.8% FPR), or {@code 0}
     * if {@code termCount} is outside {@code [MIN_TERMS_FOR_FILTER, MAX_TERMS_FOR_FILTER]}.
     */
    public static int blockCountFor(long termCount)
    {
        if (termCount < MIN_TERMS_FOR_FILTER || termCount > MAX_TERMS_FOR_FILTER)
            return 0;
        long targetBits = termCount * 10L;
        long rawBlocks = Math.max(1L, (targetBits + 511L) >>> 9);
        long pow2 = Long.highestOneBit(rawBlocks);
        if (pow2 < rawBlocks && rawBlocks > pow2 + (pow2 >>> 2))
            pow2 <<= 1;
        return (int) Math.min(pow2, MAX_FILTER_BLOCKS);
    }

    /**
     * Computes the physical file offset of the 64-byte filter block selected by {@code hash64}.
     */
    public static long blockOffset(long filterStart, int blockCount, long hash64)
    {
        int blockIdx = ((int) hash64) & (blockCount - 1);
        int pageIdx = blockIdx / BLOCKS_PER_PAGE;
        int slotInPage = blockIdx - pageIdx * BLOCKS_PER_PAGE;
        if (pageIdx == 0)
            return filterStart + ((long) slotInPage << 6);
        return (((filterStart >>> V10PageChecksums.PAGE_SIZE_SHIFT) + pageIdx) << V10PageChecksums.PAGE_SIZE_SHIFT)
               + ((long) slotInPage << 6);
    }

    /**
     * Returns the physical file offset immediately past the last byte of a filter of {@code blockCount} blocks.
     */
    public static long endOffset(long filterStart, int blockCount)
    {
        if (blockCount <= 0)
            return filterStart;
        int lastIdx = blockCount - 1;
        int pageIdx = lastIdx / BLOCKS_PER_PAGE;
        int slotInPage = lastIdx - pageIdx * BLOCKS_PER_PAGE;
        long lastBlockPos = pageIdx == 0
                            ? filterStart + ((long) slotInPage << 6)
                            : (((filterStart >>> V10PageChecksums.PAGE_SIZE_SHIFT) + pageIdx) << V10PageChecksums.PAGE_SIZE_SHIFT)
                              + ((long) slotInPage << 6);
        return lastBlockPos + BLOCK_BYTES;
    }

    /**
     * Direct-populated power-of-2 split-block Bloom filter builder that folds in half when the actual
     * term count is smaller than the initial upper-bound estimate.
     */
    public static final class Builder
    {
        private final long[] words;
        private int blockCount;

        public Builder(long expectedTermCount)
        {
            int blocks = blockCountFor(expectedTermCount);
            if (blocks <= 0)
                throw new IllegalArgumentException("Invalid expectedTermCount for filter: " + expectedTermCount);
            this.blockCount = blocks;
            this.words = new long[blocks << 3];
        }

        public int blockCount()
        {
            return blockCount;
        }

        public void add(long hash64)
        {
            int blockIdx = ((int) hash64) & (blockCount - 1);
            int h2 = (int) (hash64 >>> 32);
            int base = blockIdx << 3;
            words[base]     |= 1L << ((h2 * SALT0) >>> 26);
            words[base + 1] |= 1L << ((h2 * SALT1) >>> 26);
            words[base + 2] |= 1L << ((h2 * SALT2) >>> 26);
            words[base + 3] |= 1L << ((h2 * SALT3) >>> 26);
            words[base + 4] |= 1L << ((h2 * SALT4) >>> 26);
            words[base + 5] |= 1L << ((h2 * SALT5) >>> 26);
            words[base + 6] |= 1L << ((h2 * SALT6) >>> 26);
            words[base + 7] |= 1L << ((h2 * SALT7) >>> 26);
        }

        /**
         * Folds the bitset in half repeatedly until {@code blockCount <= blockCountFor(actualTermCount)}.
         * Because block index is {@code h1 & (blockCount - 1)}, folding preserves every inserted key exactly.
         */
        public void foldTo(long actualTermCount)
        {
            int target = blockCountFor(actualTermCount);
            if (target <= 0)
            {
                blockCount = 0;
                return;
            }
            while (blockCount > target && blockCount > 1)
            {
                int halfBlocks = blockCount >>> 1;
                int halfWords = halfBlocks << 3;
                for (int i = 0; i < halfWords; i++)
                    words[i] |= words[i + halfWords];
                blockCount = halfBlocks;
            }
        }

        public int writeTo(V10PageChecksums.Writer out) throws IOException
        {
            byte[] pageBuf = new byte[BLOCKS_PER_PAGE * BLOCK_BYTES];
            int blockIdx = 0;
            while (blockIdx < blockCount)
            {
                int takeBlocks = Math.min(BLOCKS_PER_PAGE, blockCount - blockIdx);
                int pos = 0;
                int wordStart = blockIdx << 3;
                int wordEnd = (blockIdx + takeBlocks) << 3;
                for (int w = wordStart; w < wordEnd; w++)
                {
                    ByteArrayUtil.putLong(pageBuf, pos, words[w]);
                    pos += Long.BYTES;
                }
                out.write(pageBuf, 0, pos);
                blockIdx += takeBlocks;
                if (blockIdx < blockCount)
                    out.padToPageBoundary();
            }
            return blockCount;
        }
    }

    /**
     * Tests whether a key with precomputed hash {@code h} might exist in the segment, touching a single 64-byte block.
     */
    public static boolean mightContain(V10RebuffererCursor cursor, long filterStart, int blockCount, long h) throws IOException
    {
        long blockPos = blockOffset(filterStart, blockCount, h);
        int rel = cursor.contiguousOffset(blockPos, BLOCK_BYTES);
        if (rel < 0)
            throw new CorruptIndexException("Segment filter block straddles page or chunk boundary at " + blockPos, cursor.filePath());
        ByteBuffer buf = cursor.currentBuffer();
        int h2 = (int) (h >>> 32);
        if ((buf.getLong(rel) & (1L << ((h2 * SALT0) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 8) & (1L << ((h2 * SALT1) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 16) & (1L << ((h2 * SALT2) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 24) & (1L << ((h2 * SALT3) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 32) & (1L << ((h2 * SALT4) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 40) & (1L << ((h2 * SALT5) >>> 26))) == 0L)
            return false;
        if ((buf.getLong(rel + 48) & (1L << ((h2 * SALT6) >>> 26))) == 0L)
            return false;
        return (buf.getLong(rel + 56) & (1L << ((h2 * SALT7) >>> 26))) != 0L;
    }
}
