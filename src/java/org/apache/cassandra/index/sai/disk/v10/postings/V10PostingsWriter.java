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

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10BlockKernels;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.DataOutputBuffer;

/**
 * Writes SAI format JA external posting lists using hybrid 4-lane striped SIMD-BP128 Frame-of-Reference blocks,
 * aligned 1024-bit dense bitset blocks, compact delta-vInt tails, separated BM25 frequency payloads, and a
 * per-list block skip directory. Also provides inline Section B posting-list encoding helpers.
 */
@NotThreadSafe
public final class V10PostingsWriter implements Closeable
{
    public static final int BP128_SIZE = V10BlockKernels.BP128_BLOCK_SIZE;
    public static final int BITSET_WINDOW_BITS = V10BlockKernels.BITSET_WINDOW_BITS;
    public static final int BITSET_WINDOW_MASK = BITSET_WINDOW_BITS - 1;
    public static final int BITSET_WINDOW_WORDS = V10BlockKernels.BITSET_WINDOW_WORDS;
    /** Minimum postings in an aligned 1024-row window to emit a dense bitset (~22% density). */
    public static final int BITSET_MIN_COUNT = 224;
    /** Maximum encoded byte size for storing a multi-posting list inline in leaf Section B. */
    public static final int MAX_INLINE_BYTES = 256;

    // External list header flags
    public static final int LIST_FLAG_HAS_FREQUENCIES = 1;
    public static final int LIST_FLAG_HAS_DIRECTORY = 1 << 1;

    // External block types
    public static final int BLOCK_BP128 = 0;
    public static final int BLOCK_BITSET_1024 = 1;
    public static final int BLOCK_TAIL_VINT = 2;

    // Separated BM25 frequency modes
    public static final int FREQ_MODE_ALL_ONE = 0;
    public static final int FREQ_MODE_BP128_MAX = 4; // 1..4 = BP128 bit width
    public static final int FREQ_MODE_RAW_BYTE = 8;
    public static final int FREQ_MODE_RAW_BYTE_OVERFLOW = 9;
    public static final int FREQ_MODE_CONSTANT = 10;

    // Inline posting frequency modes (Section B)
    public static final int INLINE_FREQ_ALL_ONE = 0;
    public static final int INLINE_FREQ_RAW_BYTE = 1;
    public static final int INLINE_FREQ_VINT = 2;

    private final IndexOutputWriter output;
    private final long startOffset;
    private final boolean writeFrequencies;

    // Reusable per-list staging buffers
    private final int[] winRows = new int[BITSET_WINDOW_BITS];
    private final int[] winFreqs = new int[BITSET_WINDOW_BITS];
    private int winBase = -1;
    private int winLen = 0;

    private final int[] sparseRows = new int[BP128_SIZE];
    private final int[] sparseFreqs = new int[BP128_SIZE];
    private int sparseLen = 0;

    private final int[] deltaScratch = new int[BP128_SIZE];
    private final int[] freqScratch = new int[BP128_SIZE];
    private final byte[] packedScratch = new byte[BP128_SIZE * Integer.BYTES];
    private final long[] bitsetScratch = new long[BITSET_WINDOW_WORDS];

    private int[] blockMaxRowIds = new int[16];
    private int[] blockEndOffsets = new int[16];
    private int blockCount = 0;

    private final DataOutputBuffer blocksBuf = new DataOutputBuffer(4096);
    private final DataOutputBuffer freqBuf = new DataOutputBuffer(256);

    public V10PostingsWriter(IndexComponents.ForWrite components, boolean writeFrequencies) throws IOException
    {
        this.output = components.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true);
        this.startOffset = output.getFilePointer();
        this.writeFrequencies = writeFrequencies;
        SAICodecUtils.writeHeader(output);
    }

    public long getStartOffset()
    {
        return startOffset;
    }

    public long getFilePointer()
    {
        return output.getFilePointer();
    }

    /**
     * Writes an external posting list from a {@link PostingList} stream and returns its starting file offset,
     * or {@code -1} if empty.
     */
    public long write(PostingList postings) throws IOException
    {
        resetListState();
        int count = 0;
        int prevRow = -1;
        int rowId;
        while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
        {
            assert rowId > prevRow : "Postings must be strictly ascending: " + prevRow + " -> " + rowId;
            prevRow = rowId;
            int freq = writeFrequencies ? postings.frequency() : 1;
            addRow(rowId, freq);
            count++;
        }
        if (count == 0)
            return -1L;
        return finishList(count);
    }

    /**
     * Writes an external posting list from a strictly ascending int array (no BM25 frequencies).
     */
    public long write(int[] rowIds, int count) throws IOException
    {
        return write(rowIds, null, count);
    }

    /**
     * Writes an external posting list from strictly ascending {@code rowIds[0..count)} and optional {@code freqs[0..count)}.
     */
    public long write(int[] rowIds, int[] freqs, int count) throws IOException
    {
        if (count == 0)
            return -1L;
        resetListState();
        for (int i = 0; i < count; i++)
        {
            assert i == 0 || rowIds[i] > rowIds[i - 1] : "Postings must be strictly ascending at " + i;
            addRow(rowIds[i], (writeFrequencies && freqs != null) ? freqs[i] : 1);
        }
        return finishList(count);
    }

    private void resetListState()
    {
        winBase = -1;
        winLen = 0;
        sparseLen = 0;
        blockCount = 0;
        blocksBuf.clear();
    }

    private void addRow(int rowId, int freq) throws IOException
    {
        int window = rowId & ~BITSET_WINDOW_MASK;
        if (winLen > 0 && window != winBase)
            flushCurrentWindow();
        winBase = window;
        winRows[winLen] = rowId;
        if (writeFrequencies)
            winFreqs[winLen] = freq;
        winLen++;
    }

    private void flushCurrentWindow() throws IOException
    {
        if (winLen == 0)
            return;

        boolean consecutive = (winRows[winLen - 1] - winRows[0]) == (winLen - 1);
        if (winLen >= BITSET_MIN_COUNT && !consecutive)
        {
            flushPendingSparse();
            emitBitsetBlock(winBase, winRows, winFreqs, winLen);
        }
        else
        {
            for (int i = 0; i < winLen; i++)
            {
                sparseRows[sparseLen] = winRows[i];
                if (writeFrequencies)
                    sparseFreqs[sparseLen] = winFreqs[i];
                sparseLen++;
                if (sparseLen == BP128_SIZE)
                {
                    emitBp128Block(sparseRows, sparseFreqs);
                    sparseLen = 0;
                }
            }
        }
        winLen = 0;
    }

    private void flushPendingSparse() throws IOException
    {
        if (sparseLen == 0)
            return;
        if (sparseLen == BP128_SIZE)
            emitBp128Block(sparseRows, sparseFreqs);
        else
            emitTailBlock(sparseRows, sparseFreqs, sparseLen);
        sparseLen = 0;
    }

    private void emitBp128Block(int[] rows, int[] freqs) throws IOException
    {
        int firstRowId = rows[0];
        int minDelta = Integer.MAX_VALUE;
        for (int i = 1; i < BP128_SIZE; i++)
        {
            int d = rows[i] - rows[i - 1];
            if (d < minDelta)
                minDelta = d;
        }

        deltaScratch[0] = 0;
        int or = 0;
        for (int i = 1; i < BP128_SIZE; i++)
        {
            int adj = (rows[i] - rows[i - 1]) - minDelta;
            deltaScratch[i] = adj;
            or |= adj;
        }
        int bitWidth = or == 0 ? 0 : 32 - Integer.numberOfLeadingZeros(or);

        blocksBuf.writeByte(BLOCK_BP128);
        writeIntLE(blocksBuf, firstRowId);
        writeVInt(blocksBuf, minDelta);
        blocksBuf.writeByte(bitWidth);
        if (bitWidth > 0)
        {
            ScalarV10BlockKernels.packBp128(deltaScratch, bitWidth, packedScratch, 0);
            blocksBuf.write(packedScratch, 0, bitWidth * 16);
        }

        if (writeFrequencies)
            emitFrequencyPayload(freqs, BP128_SIZE, true);

        recordBlock(rows[BP128_SIZE - 1], blocksBuf.getLength());
    }

    private void emitBitsetBlock(int windowBase, int[] rows, int[] freqs, int count) throws IOException
    {
        Arrays.fill(bitsetScratch, 0L);
        for (int i = 0; i < count; i++)
        {
            int bit = rows[i] - windowBase;
            bitsetScratch[bit >>> 6] |= 1L << bit;
        }

        blocksBuf.writeByte(BLOCK_BITSET_1024);
        writeIntLE(blocksBuf, windowBase);
        writeShortLE(blocksBuf, count);
        for (int w = 0; w < BITSET_WINDOW_WORDS; w++)
            writeLongLE(blocksBuf, bitsetScratch[w]);

        if (writeFrequencies)
            emitFrequencyPayload(freqs, count, false);

        recordBlock(rows[count - 1], blocksBuf.getLength());
    }

    private void emitTailBlock(int[] rows, int[] freqs, int count) throws IOException
    {
        blocksBuf.writeByte(BLOCK_TAIL_VINT);
        blocksBuf.writeByte(count);
        writeIntLE(blocksBuf, rows[0]);
        for (int i = 1; i < count; i++)
            writeVInt(blocksBuf, (rows[i] - rows[i - 1]) - 1);

        if (writeFrequencies)
            emitFrequencyPayload(freqs, count, false);

        recordBlock(rows[count - 1], blocksBuf.getLength());
    }

    private void emitFrequencyPayload(int[] freqs, int count, boolean allowBp128) throws IOException
    {
        freqBuf.clear();
        int minFreq = Integer.MAX_VALUE;
        int maxFreq = 0;
        for (int i = 0; i < count; i++)
        {
            int f = freqs[i];
            if (f < minFreq)
                minFreq = f;
            if (f > maxFreq)
                maxFreq = f;
        }

        if (minFreq == maxFreq)
        {
            if (minFreq == 1)
            {
                freqBuf.writeByte(FREQ_MODE_ALL_ONE);
            }
            else
            {
                freqBuf.writeByte(FREQ_MODE_CONSTANT);
                writeVInt(freqBuf, minFreq);
            }
        }
        else
        {
            int span = maxFreq - minFreq;
            int bw = 32 - Integer.numberOfLeadingZeros(span);
            if (allowBp128 && count == BP128_SIZE && bw <= FREQ_MODE_BP128_MAX)
            {
                for (int i = 0; i < BP128_SIZE; i++)
                    freqScratch[i] = freqs[i] - minFreq;
                ScalarV10BlockKernels.packBp128(freqScratch, bw, packedScratch, 0);
                freqBuf.writeByte(bw);
                writeVInt(freqBuf, minFreq);
                freqBuf.write(packedScratch, 0, bw * 16);
            }
            else if (maxFreq < 255)
            {
                freqBuf.writeByte(FREQ_MODE_RAW_BYTE);
                for (int i = 0; i < count; i++)
                    freqBuf.writeByte(freqs[i]);
            }
            else
            {
                freqBuf.writeByte(FREQ_MODE_RAW_BYTE_OVERFLOW);
                int overflowCount = 0;
                for (int i = 0; i < count; i++)
                {
                    int f = freqs[i];
                    if (f >= 255)
                    {
                        freqBuf.writeByte(0xFF);
                        overflowCount++;
                    }
                    else
                    {
                        freqBuf.writeByte(f);
                    }
                }
                writeVInt(freqBuf, overflowCount);
                for (int i = 0; i < count; i++)
                {
                    if (freqs[i] >= 255)
                    {
                        writeShortLE(freqBuf, i);
                        writeVInt(freqBuf, freqs[i]);
                    }
                }
            }
        }

        int payloadLen = freqBuf.getLength();
        writeVInt(blocksBuf, payloadLen);
        blocksBuf.write(freqBuf.getData(), 0, payloadLen);
    }

    private void recordBlock(int maxRowId, int endOffset)
    {
        if (blockCount == blockMaxRowIds.length)
        {
            blockMaxRowIds = Arrays.copyOf(blockMaxRowIds, blockCount * 2);
            blockEndOffsets = Arrays.copyOf(blockEndOffsets, blockCount * 2);
        }
        blockMaxRowIds[blockCount] = maxRowId;
        blockEndOffsets[blockCount] = endOffset;
        blockCount++;
    }

    private long finishList(int count) throws IOException
    {
        flushCurrentWindow();
        flushPendingSparse();

        long listOffset = output.getFilePointer();
        boolean hasDir = blockCount > 1;

        int flags = 0;
        if (writeFrequencies)
            flags |= LIST_FLAG_HAS_FREQUENCIES;
        if (hasDir)
            flags |= LIST_FLAG_HAS_DIRECTORY;

        writeVInt(output, count);
        writeVInt(output, blockCount);
        output.writeByte((byte) flags);

        if (hasDir)
        {
            for (int b = 0; b < blockCount; b++)
                writeIntLE(output, blockMaxRowIds[b]);
            for (int b = 0; b < blockCount; b++)
                writeIntLE(output, blockEndOffsets[b]);
        }

        output.writeBytes(blocksBuf.getData(), 0, blocksBuf.getLength());
        return listOffset;
    }

    public void flush() throws IOException
    {
        output.asSequentialWriter().flush();
    }

    public void complete() throws IOException
    {
        SAICodecUtils.writeFooter(output);
    }

    @Override
    public void close() throws IOException
    {
        blocksBuf.close();
        freqBuf.close();
        output.close();
    }

    /**
     * Encodes an inline multi-posting list (count >= 2) into {@code out} for storage in leaf Section B.
     */
    public static void encodeInlineList(DataOutputBuffer out, int[] rows, int[] freqs, int count, boolean writeFrequencies) throws IOException
    {
        writeVInt(out, count);
        writeVInt(out, rows[0]);
        for (int i = 1; i < count; i++)
            writeVInt(out, (rows[i] - rows[i - 1]) - 1);

        if (writeFrequencies)
        {
            int maxFreq = 0;
            boolean allOne = true;
            for (int i = 0; i < count; i++)
            {
                int f = freqs[i];
                if (f != 1)
                    allOne = false;
                if (f > maxFreq)
                    maxFreq = f;
            }
            if (allOne)
            {
                out.writeByte(INLINE_FREQ_ALL_ONE);
            }
            else if (maxFreq <= 255)
            {
                out.writeByte(INLINE_FREQ_RAW_BYTE);
                for (int i = 0; i < count; i++)
                    out.writeByte(freqs[i]);
            }
            else
            {
                out.writeByte(INLINE_FREQ_VINT);
                for (int i = 0; i < count; i++)
                    writeVInt(out, freqs[i]);
            }
        }
    }

    /**
     * Encodes a singleton with frequency > 1 into {@code out} for storage in leaf Section B.
     */
    public static void encodeInlineSingletonWithFreq(DataOutputBuffer out, int rowId, int freq) throws IOException
    {
        writeVInt(out, rowId);
        writeVInt(out, freq);
    }

    public static void writeVInt(DataOutputBuffer out, int v) throws IOException
    {
        int val = v;
        while ((val & ~0x7F) != 0)
        {
            out.writeByte((val & 0x7F) | 0x80);
            val >>>= 7;
        }
        out.writeByte(val);
    }

    public static void writeVInt(IndexOutputWriter out, int v) throws IOException
    {
        int val = v;
        while ((val & ~0x7F) != 0)
        {
            out.writeByte((byte) ((val & 0x7F) | 0x80));
            val >>>= 7;
        }
        out.writeByte((byte) val);
    }

    public static void writeShortLE(DataOutputBuffer out, int v) throws IOException
    {
        out.writeByte(v & 0xFF);
        out.writeByte((v >>> 8) & 0xFF);
    }

    public static void writeIntLE(DataOutputBuffer out, int v) throws IOException
    {
        out.writeByte(v & 0xFF);
        out.writeByte((v >>> 8) & 0xFF);
        out.writeByte((v >>> 16) & 0xFF);
        out.writeByte((v >>> 24) & 0xFF);
    }

    public static void writeLongLE(DataOutputBuffer out, long v) throws IOException
    {
        writeIntLE(out, (int) v);
        writeIntLE(out, (int) (v >>> 32));
    }

    public static void writeIntLE(IndexOutputWriter out, int v) throws IOException
    {
        out.writeByte((byte) (v & 0xFF));
        out.writeByte((byte) ((v >>> 8) & 0xFF));
        out.writeByte((byte) ((v >>> 16) & 0xFF));
        out.writeByte((byte) ((v >>> 24) & 0xFF));
    }

    public static void writeLongLE(IndexOutputWriter out, long v) throws IOException
    {
        writeIntLE(out, (int) v);
        writeIntLE(out, (int) (v >>> 32));
    }
}
