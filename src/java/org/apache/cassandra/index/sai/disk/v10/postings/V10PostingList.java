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
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererCursor;
import org.apache.cassandra.index.sai.disk.v10.simd.V10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10KernelProvider;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BITSET_WINDOW_BITS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BITSET_WINDOW_WORDS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BLOCK_BITSET_1024;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BLOCK_BP128;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BLOCK_TAIL_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BP128_SIZE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_ALL_ONE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_BP128_MAX;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_CONSTANT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_RAW_BYTE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_RAW_BYTE_OVERFLOW;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_RAW_BYTE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.LIST_FLAG_HAS_DIRECTORY;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.LIST_FLAG_HAS_FREQUENCIES;

/**
 * Single monomorphic {@link PostingList} serving singleton, inline array, external BP128/tail, and external
 * 1024-bit dense bitset posting lists. All four fast paths live inline in {@link #nextPosting()} to avoid
 * megamorphic dispatch at shared iterator call sites.
 */
@NotThreadSafe
public final class V10PostingList implements PostingList
{
    private static final int MODE_SINGLETON = 0;
    private static final int MODE_INLINE_ARRAY = 1;
    private static final int MODE_EXTERNAL_ARRAY = 2;
    private static final int MODE_EXTERNAL_BITSET = 3;
    private static final int MODE_EXHAUSTED = 4;

    private int mode;
    private final int totalCount;

    // Singleton state
    private final int singletonRowId;
    private int currentFreq = 1;

    // Inline / decoded BP128 / tail array state
    private int[] rows;
    private int[] freqs;
    private int rowPos;
    private int rowLimit;

    // Active bitset block state (shared by external 1024-bit blocks and inline range bitsets)
    private long[] bitsetWords;
    private int bitsetWordCount;
    private int bitsetWindowBase;
    private int bitsetWordIdx;
    private long bitsetCurrentWord;
    private int bitsetPopIndex;
    private int bitsetWindowCount;

    // External postings cursor & block directory
    private final V10RebuffererCursor cursor;
    private final QueryEventListener.PostingListEventListener listener;
    private final boolean readFrequencies;
    private final boolean hasFrequenciesOnDisk;
    private final int blockCount;
    private final boolean hasDirectory;
    private final long dirMaxRowIdsOffset;
    private final long dirEndOffsetsOffset;
    private final long blocksPayloadStart;

    private int currentBlockIdx = -1;
    private long currentFreqPayloadOffset = -1L;
    private int currentFreqPayloadLen = 0;
    private boolean currentBlockFreqsLoaded = false;
    private int currentBlockCount = 0;
    private byte[] packedScratch;
    private boolean closed = false;

    private V10PostingList(int singletonRowId, int freq)
    {
        this.mode = MODE_SINGLETON;
        this.totalCount = 1;
        this.singletonRowId = singletonRowId;
        this.currentFreq = freq;
        this.cursor = null;
        this.listener = null;
        this.readFrequencies = false;
        this.hasFrequenciesOnDisk = false;
        this.blockCount = 0;
        this.hasDirectory = false;
        this.dirMaxRowIdsOffset = 0L;
        this.dirEndOffsetsOffset = 0L;
        this.blocksPayloadStart = 0L;
    }

    private V10PostingList(int[] rows, @Nullable int[] freqs, int count)
    {
        this.mode = count == 0 ? MODE_EXHAUSTED : MODE_INLINE_ARRAY;
        this.totalCount = count;
        this.singletonRowId = -1;
        this.rows = rows;
        this.freqs = freqs;
        this.rowPos = 0;
        this.rowLimit = count;
        this.cursor = null;
        this.listener = null;
        this.readFrequencies = freqs != null;
        this.hasFrequenciesOnDisk = freqs != null;
        this.blockCount = 0;
        this.hasDirectory = false;
        this.dirMaxRowIdsOffset = 0L;
        this.dirEndOffsetsOffset = 0L;
        this.blocksPayloadStart = 0L;
    }

    private V10PostingList(long[] bitsetWords, int wordCount, int baseRowId, int count)
    {
        this.mode = count == 0 ? MODE_EXHAUSTED : MODE_EXTERNAL_BITSET;
        this.totalCount = count;
        this.singletonRowId = -1;
        this.bitsetWords = bitsetWords;
        this.bitsetWordCount = wordCount;
        this.bitsetWindowBase = baseRowId;
        this.bitsetWordIdx = 0;
        this.bitsetCurrentWord = wordCount > 0 ? bitsetWords[0] : 0L;
        this.bitsetPopIndex = 0;
        this.bitsetWindowCount = count;
        this.cursor = null;
        this.listener = null;
        this.readFrequencies = false;
        this.hasFrequenciesOnDisk = false;
        this.blockCount = 0;
        this.currentBlockIdx = 0;
        this.hasDirectory = false;
        this.dirMaxRowIdsOffset = 0L;
        this.dirEndOffsetsOffset = 0L;
        this.blocksPayloadStart = 0L;
    }

    private V10PostingList(V10RebuffererCursor cursor,
                           long listOffset,
                           boolean readFrequencies,
                           @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        this.cursor = cursor;
        this.listener = listener;
        this.singletonRowId = -1;

        cursor.seek(listOffset);
        this.totalCount = cursor.readVInt();
        this.blockCount = cursor.readVInt();
        int flags = cursor.readUnsignedByte();
        if (totalCount < 0 || blockCount < 0 || (totalCount > 0 && blockCount == 0))
            throw new CorruptIndexException("Invalid V10 posting list header: count=" + totalCount + ", blocks=" + blockCount, "POSTING_LISTS@" + listOffset);
        if ((flags & ~(LIST_FLAG_HAS_FREQUENCIES | LIST_FLAG_HAS_DIRECTORY)) != 0)
            throw new CorruptIndexException("Unknown V10 posting list flags: 0x" + Integer.toHexString(flags), "POSTING_LISTS@" + listOffset);
        this.hasFrequenciesOnDisk = (flags & LIST_FLAG_HAS_FREQUENCIES) != 0;
        this.readFrequencies = readFrequencies && hasFrequenciesOnDisk;
        this.hasDirectory = (flags & LIST_FLAG_HAS_DIRECTORY) != 0;

        if (hasDirectory)
        {
            this.dirMaxRowIdsOffset = cursor.position();
            long maxIdsBytes = (long) blockCount * Integer.BYTES;
            long endOffsetsBytes = (long) blockCount * Integer.BYTES;
            if (maxIdsBytes + endOffsetsBytes > cursor.fileLength() - dirMaxRowIdsOffset)
                throw new CorruptIndexException("Truncated V10 posting directory for " + blockCount + " blocks", "POSTING_LISTS@" + listOffset);
            this.dirEndOffsetsOffset = dirMaxRowIdsOffset + maxIdsBytes;
            this.blocksPayloadStart = dirEndOffsetsOffset + endOffsetsBytes;
        }
        else
        {
            this.dirMaxRowIdsOffset = -1L;
            this.dirEndOffsetsOffset = -1L;
            this.blocksPayloadStart = cursor.position();
        }

        if (totalCount == 0 || blockCount == 0)
        {
            this.mode = MODE_EXHAUSTED;
        }
        else
        {
            loadBlock(0);
        }
    }

    public static V10PostingList singleton(int rowId)
    {
        return new V10PostingList(rowId, 1);
    }

    public static V10PostingList singleton(int rowId, int freq)
    {
        return new V10PostingList(rowId, freq);
    }

    public static V10PostingList ofArray(int[] rows, int count)
    {
        return new V10PostingList(rows, null, count);
    }

    public static V10PostingList ofArray(int[] rows, @Nullable int[] freqs, int count)
    {
        return new V10PostingList(rows, freqs, count);
    }

    public static V10PostingList ofBitset(long[] words, int wordCount, int baseRowId, int count)
    {
        return new V10PostingList(words, wordCount, baseRowId, count);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              long listOffset,
                                              boolean readFrequencies,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        V10RebuffererCursor cursor = new V10RebuffererCursor(postingsFile);
        try
        {
            return new V10PostingList(cursor, listOffset, readFrequencies, listener);
        }
        catch (Throwable t)
        {
            cursor.close();
            throw t;
        }
    }

    /**
     * Decodes an inline multi-posting list stored in a leaf block's Section B byte array.
     */
    public static V10PostingList decodeInlineList(byte[] data, int off, int limit, boolean hasFrequencies, boolean readFrequencies) throws IOException
    {
        if (off < 0 || off >= limit || limit > data.length)
            throw new CorruptIndexException("Invalid inline posting offset " + off + " for limit " + limit, "TERMS_DATA");

        int p = off;
        int count = readVIntChecked(data, p, limit);
        p += vIntLengthChecked(data, p, limit);
        if (count < 1 || count > V10PostingsWriter.MAX_INLINE_BYTES)
            throw new CorruptIndexException("Invalid inline posting list count: " + count, "TERMS_DATA");

        int[] rows = new int[count];
        int first = readVIntChecked(data, p, limit);
        p += vIntLengthChecked(data, p, limit);
        rows[0] = first;
        int cur = first;
        for (int i = 1; i < count; i++)
        {
            int deltaMinus1 = readVIntChecked(data, p, limit);
            p += vIntLengthChecked(data, p, limit);
            cur += deltaMinus1 + 1;
            rows[i] = cur;
        }

        int[] freqs = null;
        if (hasFrequencies && readFrequencies)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated inline posting frequency mode", "TERMS_DATA");
            int fMode = data[p++] & 0xFF;
            if (fMode == INLINE_FREQ_RAW_BYTE)
            {
                if (limit - p < count)
                    throw new CorruptIndexException("Truncated inline raw byte frequencies for count " + count, "TERMS_DATA");
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                    freqs[i] = data[p++] & 0xFF;
            }
            else if (fMode == INLINE_FREQ_VINT)
            {
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                {
                    freqs[i] = readVIntChecked(data, p, limit);
                    p += vIntLengthChecked(data, p, limit);
                }
            }
            else if (fMode != V10PostingsWriter.INLINE_FREQ_ALL_ONE)
            {
                throw new CorruptIndexException("Unknown inline posting frequency mode: " + fMode, "TERMS_DATA");
            }
            // INLINE_FREQ_ALL_ONE leaves freqs == null so frequency() returns 1.
        }
        return new V10PostingList(rows, freqs, count);
    }

    /**
     * Decodes a singleton with explicit frequency stored in Section B inline pool.
     */
    public static V10PostingList decodeInlineSingletonWithFreq(byte[] data, int off, int limit, boolean readFrequencies) throws IOException
    {
        if (off < 0 || off >= limit || limit > data.length)
            throw new CorruptIndexException("Invalid inline singleton offset " + off + " for limit " + limit, "TERMS_DATA");
        int rowId = readVIntChecked(data, off, limit);
        int freq = 1;
        if (readFrequencies)
        {
            int nextOff = off + vIntLengthChecked(data, off, limit);
            freq = readVIntChecked(data, nextOff, limit);
        }
        return new V10PostingList(rowId, freq);
    }

    @Override
    public int size()
    {
        return totalCount;
    }

    @Override
    public int nextPosting() throws IOException
    {
        int m = mode;
        if (m == MODE_SINGLETON)
        {
            mode = MODE_EXHAUSTED;
            return singletonRowId;
        }
        if (m == MODE_INLINE_ARRAY)
        {
            int pos = rowPos;
            if (pos < rowLimit)
            {
                rowPos = pos + 1;
                return rows[pos];
            }
            mode = MODE_EXHAUSTED;
            return END_OF_STREAM;
        }
        if (m == MODE_EXTERNAL_ARRAY)
        {
            int pos = rowPos;
            if (pos < rowLimit)
            {
                rowPos = pos + 1;
                return rows[pos];
            }
            return nextExternalSlow();
        }
        if (m == MODE_EXTERNAL_BITSET)
        {
            long word = bitsetCurrentWord;
            if (word != 0L)
            {
                int bit = Long.numberOfTrailingZeros(word);
                bitsetCurrentWord = word & (word - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (bitsetWordIdx << 6) + bit;
            }
            return nextBitsetSlow();
        }
        return END_OF_STREAM;
    }

    @Override
    public int frequency()
    {
        int m = mode;
        if (m == MODE_SINGLETON || (m == MODE_EXHAUSTED && singletonRowId >= 0))
            return currentFreq;
        if (!readFrequencies)
            return 1;
        if (m == MODE_INLINE_ARRAY)
            return freqs == null ? 1 : freqs[rowPos - 1];
        if (m == MODE_EXTERNAL_ARRAY)
        {
            if (!currentBlockFreqsLoaded)
                loadCurrentBlockFreqsUnchecked();
            return freqs == null ? currentFreq : freqs[rowPos - 1];
        }
        if (m == MODE_EXTERNAL_BITSET)
        {
            if (!currentBlockFreqsLoaded)
                loadCurrentBlockFreqsUnchecked();
            return freqs == null ? currentFreq : freqs[bitsetPopIndex - 1];
        }
        return 1;
    }

    @Override
    public int advance(int targetRowID) throws IOException
    {
        if (listener != null)
            listener.onAdvance();

        int m = mode;
        if (m == MODE_SINGLETON)
        {
            mode = MODE_EXHAUSTED;
            return singletonRowId >= targetRowID ? singletonRowId : END_OF_STREAM;
        }
        if (m == MODE_INLINE_ARRAY)
        {
            int found = advanceInArrayBlock(targetRowID);
            if (found == END_OF_STREAM)
                mode = MODE_EXHAUSTED;
            return found;
        }
        if (m == MODE_EXTERNAL_ARRAY || m == MODE_EXTERNAL_BITSET)
            return advanceExternalSlow(targetRowID);

        return END_OF_STREAM;
    }

    private int nextExternalSlow() throws IOException
    {
        if (currentBlockIdx + 1 >= blockCount)
        {
            mode = MODE_EXHAUSTED;
            return END_OF_STREAM;
        }
        loadBlock(currentBlockIdx + 1);
        return nextPosting();
    }

    private int nextBitsetSlow() throws IOException
    {
        int w = bitsetWordIdx + 1;
        long[] words = bitsetWords;
        int limit = bitsetWordCount;
        while (w < limit)
        {
            long word = words[w];
            if (word != 0L)
            {
                bitsetWordIdx = w;
                int bit = Long.numberOfTrailingZeros(word);
                bitsetCurrentWord = word & (word - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (w << 6) + bit;
            }
            w++;
        }
        if (currentBlockIdx + 1 >= blockCount)
        {
            mode = MODE_EXHAUSTED;
            return END_OF_STREAM;
        }
        loadBlock(currentBlockIdx + 1);
        return nextPosting();
    }

    private int advanceExternalSlow(int targetRowID) throws IOException
    {
        // Check whether target falls in the currently loaded block before searching the skip directory.
        if (mode == MODE_EXTERNAL_ARRAY)
        {
            if (rowPos < rowLimit && rows[rowLimit - 1] >= targetRowID)
                return advanceInArrayBlock(targetRowID);
        }
        else if (mode == MODE_EXTERNAL_BITSET)
        {
            long windowEnd = (long) bitsetWindowBase + ((long) bitsetWordCount << 6) - 1L;
            if (targetRowID <= windowEnd)
            {
                int found = advanceInBitsetBlock(targetRowID);
                if (found != END_OF_STREAM)
                    return found;
            }
        }

        // Jump via block skip directory if more than one block exists.
        int nextBlock = currentBlockIdx + 1;
        if (nextBlock >= blockCount)
        {
            mode = MODE_EXHAUSTED;
            return END_OF_STREAM;
        }

        if (hasDirectory)
        {
            nextBlock = findBlockForTarget(nextBlock, targetRowID);
            if (nextBlock >= blockCount)
            {
                mode = MODE_EXHAUSTED;
                return END_OF_STREAM;
            }
        }

        loadBlock(nextBlock);
        while (true)
        {
            if (mode == MODE_EXTERNAL_ARRAY)
            {
                if (rowLimit > 0 && rows[rowLimit - 1] >= targetRowID)
                    return advanceInArrayBlock(targetRowID);
            }
            else if (mode == MODE_EXTERNAL_BITSET)
            {
                int found = advanceInBitsetBlock(targetRowID);
                if (found != END_OF_STREAM)
                    return found;
            }
            else
            {
                return END_OF_STREAM;
            }

            if (currentBlockIdx + 1 >= blockCount)
            {
                mode = MODE_EXHAUSTED;
                return END_OF_STREAM;
            }
            loadBlock(currentBlockIdx + 1);
        }
    }

    private int advanceInArrayBlock(int targetRowID)
    {
        int[] arr = rows;
        int lo = rowPos;
        int hi = rowLimit;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (arr[mid] < targetRowID)
                lo = mid + 1;
            else
                hi = mid;
        }
        if (lo < rowLimit)
        {
            rowPos = lo + 1;
            return arr[lo];
        }
        rowPos = rowLimit;
        return END_OF_STREAM;
    }

    private int advanceInBitsetBlock(int targetRowID)
    {
        long relLong = (long) targetRowID - (long) bitsetWindowBase;
        if (relLong <= 0L)
        {
            // Target is at or before this window; consume the next unconsumed set bit.
            long word = bitsetCurrentWord;
            if (word != 0L)
            {
                int bit = Long.numberOfTrailingZeros(word);
                bitsetCurrentWord = word & (word - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (bitsetWordIdx << 6) + bit;
            }
            return nextBitsetInBlockOnly();
        }
        long targetWordLong = relLong >>> 6;
        if (targetWordLong >= bitsetWordCount)
            return END_OF_STREAM;

        int targetWord = (int) targetWordLong;
        int targetBit = (int) (relLong & 63L);

        if (targetWord < bitsetWordIdx)
        {
            long word = bitsetCurrentWord;
            if (word != 0L)
            {
                int bit = Long.numberOfTrailingZeros(word);
                bitsetCurrentWord = word & (word - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (bitsetWordIdx << 6) + bit;
            }
            return nextBitsetInBlockOnly();
        }

        if (targetWord == bitsetWordIdx)
        {
            long masked = bitsetCurrentWord & (-1L << targetBit);
            if (readFrequencies)
                bitsetPopIndex += Long.bitCount(bitsetCurrentWord ^ masked);
            if (masked != 0L)
            {
                int bit = Long.numberOfTrailingZeros(masked);
                bitsetCurrentWord = masked & (masked - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (targetWord << 6) + bit;
            }
            bitsetCurrentWord = 0L;
            return nextBitsetInBlockOnly();
        }

        // When advancing past bitsetWordIdx, count skipped bits if BM25 frequencies are needed.
        long[] words = bitsetWords;
        if (readFrequencies)
        {
            bitsetPopIndex += Long.bitCount(bitsetCurrentWord);
            for (int w = bitsetWordIdx + 1; w < targetWord; w++)
                bitsetPopIndex += Long.bitCount(words[w]);
        }

        long rawWord = words[targetWord];
        long masked = rawWord & (-1L << targetBit);
        if (readFrequencies)
            bitsetPopIndex += Long.bitCount(rawWord ^ masked);
        bitsetWordIdx = targetWord;
        if (masked != 0L)
        {
            int bit = Long.numberOfTrailingZeros(masked);
            bitsetCurrentWord = masked & (masked - 1L);
            bitsetPopIndex++;
            return bitsetWindowBase + (targetWord << 6) + bit;
        }
        bitsetCurrentWord = 0L;
        return nextBitsetInBlockOnly();
    }

    private int nextBitsetInBlockOnly()
    {
        int w = bitsetWordIdx + 1;
        long[] words = bitsetWords;
        int limit = bitsetWordCount;
        while (w < limit)
        {
            long word = words[w];
            if (word != 0L)
            {
                bitsetWordIdx = w;
                int bit = Long.numberOfTrailingZeros(word);
                bitsetCurrentWord = word & (word - 1L);
                bitsetPopIndex++;
                return bitsetWindowBase + (w << 6) + bit;
            }
            w++;
        }
        bitsetWordIdx = limit;
        bitsetCurrentWord = 0L;
        return END_OF_STREAM;
    }

    private int findBlockForTarget(int lo, int targetRowID) throws IOException
    {
        int low = lo;
        int high = blockCount;
        while (low < high)
        {
            int mid = (low + high) >>> 1;
            int maxRow = cursor.readIntLEAt(dirMaxRowIdsOffset + (long) mid * Integer.BYTES);
            if (maxRow < targetRowID)
                low = mid + 1;
            else
                high = mid;
        }
        return low;
    }

    private long blockStartOffset(int blockIdx) throws IOException
    {
        if (blockIdx == 0)
            return blocksPayloadStart;
        long rel = cursor.readIntLEAt(dirEndOffsetsOffset + (long) (blockIdx - 1) * Integer.BYTES) & 0xFFFFFFFFL;
        long offset = blocksPayloadStart + rel;
        if (offset < blocksPayloadStart || offset >= cursor.fileLength())
            throw new CorruptIndexException("Invalid V10 posting block offset " + offset + " for block " + blockIdx, "POSTING_LISTS@" + dirEndOffsetsOffset);
        return offset;
    }

    private void loadBlock(int blockIdx) throws IOException
    {
        currentBlockIdx = blockIdx;
        currentBlockFreqsLoaded = false;
        currentFreqPayloadOffset = -1L;
        currentFreqPayloadLen = 0;

        long blockStart = blockStartOffset(blockIdx);
        cursor.seek(blockStart);
        int blockType = cursor.readUnsignedByte();

        if (blockType == BLOCK_BP128)
        {
            int firstRowId = cursor.readIntLE();
            int baseDelta = cursor.readVInt();
            int bitWidth = cursor.readUnsignedByte();
            if (bitWidth > 32)
                throw new CorruptIndexException("Invalid V10 BP128 bitWidth " + bitWidth, "POSTING_LISTS@" + blockStart);
            if (rows == null || rows.length < BP128_SIZE)
                rows = new int[BP128_SIZE];

            int packedLen = bitWidth * 16;
            V10BlockKernels kernels = V10KernelProvider.kernels();
            if (packedLen == 0)
            {
                kernels.unpackBp128Delta(null, 0, 0, firstRowId, baseDelta, rows);
            }
            else
            {
                long packedPos = cursor.position();
                int off = cursor.contiguousOffset(packedPos, packedLen);
                if (off >= 0)
                {
                    kernels.unpackBp128DeltaDirect(cursor.currentBuffer(), off, bitWidth, firstRowId, baseDelta, rows);
                    cursor.skip(packedLen);
                }
                else
                {
                    if (packedScratch == null)
                        packedScratch = new byte[BP128_SIZE * Integer.BYTES];
                    cursor.readBytes(packedScratch, 0, packedLen);
                    kernels.unpackBp128Delta(packedScratch, 0, bitWidth, firstRowId, baseDelta, rows);
                }
            }

            rowPos = 0;
            rowLimit = BP128_SIZE;
            currentBlockCount = BP128_SIZE;
            mode = MODE_EXTERNAL_ARRAY;
            if (listener != null)
                listener.postingDecoded(BP128_SIZE);
        }
        else if (blockType == BLOCK_BITSET_1024)
        {
            bitsetWindowBase = cursor.readIntLE();
            bitsetWindowCount = cursor.readUnsignedShortLE();
            if (bitsetWindowCount < 1 || bitsetWindowCount > BITSET_WINDOW_BITS)
                throw new CorruptIndexException("Invalid V10 bitset window count " + bitsetWindowCount, "POSTING_LISTS@" + blockStart);
            if (bitsetWords == null || bitsetWords.length < BITSET_WINDOW_WORDS)
                bitsetWords = new long[BITSET_WINDOW_WORDS];
            bitsetWordCount = BITSET_WINDOW_WORDS;

            long wordsPos = cursor.position();
            int off = cursor.contiguousOffset(wordsPos, BITSET_WINDOW_WORDS * Long.BYTES);
            if (off >= 0)
            {
                ByteBuffer buf = cursor.currentBuffer();
                for (int w = 0; w < BITSET_WINDOW_WORDS; w++)
                    bitsetWords[w] = buf.getLong(off + (w << 3));
                cursor.skip(BITSET_WINDOW_WORDS * Long.BYTES);
            }
            else
            {
                for (int w = 0; w < BITSET_WINDOW_WORDS; w++)
                    bitsetWords[w] = cursor.readLongLE();
            }

            bitsetWordIdx = 0;
            bitsetCurrentWord = bitsetWords[0];
            bitsetPopIndex = 0;
            currentBlockCount = bitsetWindowCount;
            mode = MODE_EXTERNAL_BITSET;
            if (listener != null)
                listener.postingDecoded(bitsetWindowCount);
        }
        else if (blockType == BLOCK_TAIL_VINT)
        {
            int count = cursor.readUnsignedByte();
            if (count < 1 || count >= BP128_SIZE)
                throw new CorruptIndexException("Invalid V10 tail block count " + count, "POSTING_LISTS@" + blockStart);
            int firstRowId = cursor.readIntLE();
            if (rows == null || rows.length < count)
                rows = new int[Math.max(count, BP128_SIZE)];

            rows[0] = firstRowId;
            int cur = firstRowId;
            for (int i = 1; i < count; i++)
            {
                cur += cursor.readVInt() + 1;
                rows[i] = cur;
            }
            rowPos = 0;
            rowLimit = count;
            currentBlockCount = count;
            mode = MODE_EXTERNAL_ARRAY;
            if (listener != null)
                listener.postingDecoded(count);
        }
        else
        {
            throw new CorruptIndexException("Unknown V10 posting block type " + blockType, "POSTING_LISTS@" + blockStart);
        }

        if (hasFrequenciesOnDisk)
        {
            currentFreqPayloadLen = cursor.readVInt();
            if (currentFreqPayloadLen < 0 || currentFreqPayloadLen > cursor.fileLength() - cursor.position())
                throw new CorruptIndexException("Invalid V10 frequency payload length " + currentFreqPayloadLen, "POSTING_LISTS@" + blockStart);
            currentFreqPayloadOffset = cursor.position();
        }
    }

    private void loadCurrentBlockFreqsUnchecked()
    {
        try
        {
            loadCurrentBlockFreqs();
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read V10 posting frequencies", e);
        }
    }

    private void loadCurrentBlockFreqs() throws IOException
    {
        currentBlockFreqsLoaded = true;
        if (currentFreqPayloadOffset < 0 || currentFreqPayloadLen <= 0)
        {
            freqs = null;
            currentFreq = 1;
            return;
        }

        cursor.seek(currentFreqPayloadOffset);
        int freqMode = cursor.readUnsignedByte();
        if (freqMode == FREQ_MODE_ALL_ONE)
        {
            freqs = null;
            currentFreq = 1;
        }
        else if (freqMode == FREQ_MODE_CONSTANT)
        {
            freqs = null;
            currentFreq = cursor.readVInt();
        }
        else if (freqMode >= 1 && freqMode <= FREQ_MODE_BP128_MAX)
        {
            int baseFreq = cursor.readVInt();
            if (freqs == null || freqs.length < BP128_SIZE)
                freqs = new int[BP128_SIZE];
            int packedLen = freqMode * 16;
            long packedPos = cursor.position();
            int off = cursor.contiguousOffset(packedPos, packedLen);
            V10BlockKernels kernels = V10KernelProvider.kernels();
            if (off >= 0)
            {
                kernels.unpackBp128Direct(cursor.currentBuffer(), off, freqMode, baseFreq, freqs);
                cursor.skip(packedLen);
            }
            else
            {
                if (packedScratch == null)
                    packedScratch = new byte[BP128_SIZE * Integer.BYTES];
                cursor.readBytes(packedScratch, 0, packedLen);
                kernels.unpackBp128(packedScratch, 0, freqMode, baseFreq, freqs);
            }
        }
        else if (freqMode == FREQ_MODE_RAW_BYTE || freqMode == FREQ_MODE_RAW_BYTE_OVERFLOW)
        {
            int count = currentBlockCount;
            if (freqs == null || freqs.length < count)
                freqs = new int[count];
            for (int i = 0; i < count; i++)
                freqs[i] = cursor.readUnsignedByte();
            if (freqMode == FREQ_MODE_RAW_BYTE_OVERFLOW)
            {
                int overflowCount = cursor.readVInt();
                if (overflowCount < 0 || overflowCount > count)
                    throw new CorruptIndexException("Invalid V10 frequency overflow count " + overflowCount + " for block size " + count,
                                                    "POSTING_LISTS@" + currentFreqPayloadOffset);
                for (int i = 0; i < overflowCount; i++)
                {
                    int idx = cursor.readUnsignedShortLE();
                    if (idx < 0 || idx >= count)
                        throw new CorruptIndexException("Invalid V10 frequency overflow index " + idx + " for block size " + count,
                                                        "POSTING_LISTS@" + currentFreqPayloadOffset);
                    int freq = cursor.readVInt();
                    freqs[idx] = freq;
                }
            }
        }
        else
        {
            throw new CorruptIndexException("Unknown V10 frequency mode " + freqMode, "POSTING_LISTS@" + currentFreqPayloadOffset);
        }
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        if (cursor != null)
            cursor.close();
    }

    public static int readVIntChecked(byte[] buf, int off, int limit) throws CorruptIndexException
    {
        int p = off;
        if (p < 0 || p >= limit)
            throw new CorruptIndexException("Truncated VInt at offset " + off, "TERMS_DATA");
        int b = buf[p++];
        if (b >= 0)
            return b;
        int val = b & 0x7F;
        int shift = 7;
        while (shift <= 28)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated VInt at offset " + off, "TERMS_DATA");
            b = buf[p++];
            val |= (b & 0x7F) << shift;
            if (b >= 0)
                return val;
            shift += 7;
        }
        throw new CorruptIndexException("Overlong VInt at offset " + off, "TERMS_DATA");
    }

    public static int vIntLengthChecked(byte[] buf, int off, int limit) throws CorruptIndexException
    {
        int p = off;
        int maxEnd = Math.min(limit, off + 5);
        while (p < maxEnd)
        {
            if (buf[p++] >= 0)
                return p - off;
        }
        throw new CorruptIndexException("Truncated or overlong VInt at offset " + off, "TERMS_DATA");
    }
}
