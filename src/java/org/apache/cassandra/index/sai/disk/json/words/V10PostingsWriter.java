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

package org.apache.cassandra.index.sai.disk.json.words;

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.store.IndexOutput;

/**
 * Streaming PFOR-128 posting list writer.
 * <p>
 * Full 128-row blocks fuse the block type and PFOR-128 header into one byte, delta-VInt encode the first
 * row from the previous block's last row, and write frequencies with a 1-byte all-one flag or PFOR-128.
 * Lists exceeding 128 rows emit a factor-8 grouped delta-VInt skip directory with Pareto impacts and
 * multi-level coarse skip nodes.
 */
@NotThreadSafe
public final class V10PostingsWriter implements Closeable
{
    public static final int BP128_SIZE = Bp128.BLOCK_SIZE;
    public static final int MAX_INLINE_ROWS = BP128_SIZE;
    public static final int MAX_INLINE_BYTES = 256;

    static final int BLOCK_TAIL_VINT = 0xFF;

    static final int DIR_FLAG_WIDE_OFFSETS = 1 << 0;
    static final int DIR_FLAG_HAS_IMPACTS = 1 << 1;
    static final int DIR_FLAG_HAS_MULTI_LEVEL = 1 << 2;

    static final int FREQ_MODE_CONSTANT = 1;
    static final int FREQ_MODE_PFOR128 = 2;
    static final int FREQ_MODE_VINT = 3;
    static final int FREQ_MODE_PFOR128_MIN1 = 4;

    static final int INLINE_FREQ_RAW_BYTE = 1;
    static final int INLINE_FREQ_VINT = 2;
    static final int INLINE_FREQ_SPARSE = 3;

    private final IndexOutput output;
    private final V10PageCursor.PageAwareOutput out;

    private final int[] blockRows = new int[BP128_SIZE];
    private final int[] blockFreqs = new int[BP128_SIZE];
    private int stagedLen;

    private final int[] deltaScratch = new int[BP128_SIZE];
    private final int[] lowScratch = new int[BP128_SIZE];
    private final int[] histScratch = new int[32];
    private final byte[] packedScratch = new byte[BP128_SIZE * Integer.BYTES + 160];
    private final int[] freqScratch = new int[BP128_SIZE];
    private final DataOutputBuffer freqBuf = new DataOutputBuffer(256);
    private final DataOutputBuffer blockBuf = new DataOutputBuffer(1024);

    private long blocksStartPos;
    private long lastFooterPos;
    private long lastListEndPos;
    private int listRowCount;
    private int prevRowId;
    private int prevBlockMaxRowId = -1;
    private long prevBlockStartRel;
    private int blockCount;

    private int[] groupMaxRowIds = new int[16];
    private long[] groupFirstBlockRels = new long[16];
    private int[] groupDataOffsets = new int[16];
    private int groupCount;
    private final DataOutputBuffer level0GroupDataBuf = new DataOutputBuffer(512);

    private byte[] encodedLengths;
    private final V10Bm25Impacts.ParetoBuilder blockPareto = new V10Bm25Impacts.ParetoBuilder();
    private final V10Bm25Impacts.ParetoBuilder[] coarseBuilders = new V10Bm25Impacts.ParetoBuilder[V10Bm25Impacts.MAX_COARSE_LEVELS];
    private final int[] coarsePendingChildren = new int[V10Bm25Impacts.MAX_COARSE_LEVELS];
    private final int[] coarsePendingMaxRow = new int[V10Bm25Impacts.MAX_COARSE_LEVELS];
    private final DataOutputBuffer[] coarseImpactBufs = new DataOutputBuffer[V10Bm25Impacts.MAX_COARSE_LEVELS];
    private final int[][] coarseMaxRowIds = new int[V10Bm25Impacts.MAX_COARSE_LEVELS][];
    private final int[][] coarseImpactOffsets = new int[V10Bm25Impacts.MAX_COARSE_LEVELS][];
    private final int[] coarseNodeCounts = new int[V10Bm25Impacts.MAX_COARSE_LEVELS];

    public V10PostingsWriter(IndexOutput output)
    {
        this.output = output;
        this.out = new V10PageCursor.PageAwareOutput(output);
        for (int c = 0; c < V10Bm25Impacts.MAX_COARSE_LEVELS; c++)
        {
            coarseBuilders[c] = new V10Bm25Impacts.ParetoBuilder();
            coarseImpactBufs[c] = new DataOutputBuffer(64);
            coarseMaxRowIds[c] = new int[8];
            coarseImpactOffsets[c] = new int[8];
        }
    }

    public long lastBlocksStart()
    {
        return blocksStartPos;
    }

    public long lastFooterOffset()
    {
        return lastFooterPos;
    }

    public long lastListEnd()
    {
        return lastListEndPos;
    }

    public int lastRowCount()
    {
        return listRowCount;
    }

    public long length()
    {
        return output.getFilePointer();
    }

    public void setEncodedLengths(byte[] encodedLengths)
    {
        this.encodedLengths = Objects.requireNonNull(encodedLengths);
    }

    private byte encodedLengthFor(int rowId)
    {
        return rowId < encodedLengths.length ? encodedLengths[rowId] : 0;
    }

    public void startList()
    {
        stagedLen = 0;
        listRowCount = 0;
        prevRowId = -1;
        prevBlockMaxRowId = -1;
        prevBlockStartRel = 0L;
        blockCount = 0;
        groupCount = 0;
        level0GroupDataBuf.clear();
        blocksStartPos = -1L;
        lastFooterPos = -1L;
        lastListEndPos = -1L;
        blockPareto.reset();
        for (int c = 0; c < V10Bm25Impacts.MAX_COARSE_LEVELS; c++)
        {
            coarseBuilders[c].reset();
            coarsePendingChildren[c] = 0;
            coarsePendingMaxRow[c] = 0;
            coarseImpactBufs[c].clear();
            coarseNodeCounts[c] = 0;
        }
    }

    public void addRow(int rowId, int freq) throws IOException
    {
        if (rowId < 0)
            throw new IllegalArgumentException("Negative rowId: " + rowId);
        if (rowId <= prevRowId)
            throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prevRowId + ", cur=" + rowId);
        prevRowId = rowId;
        listRowCount++;

        blockRows[stagedLen] = rowId;
        blockFreqs[stagedLen] = freq;
        blockPareto.add(freq, encodedLengthFor(rowId));
        stagedLen++;
        if (stagedLen == BP128_SIZE)
        {
            emitPfor128Block(blockRows, blockFreqs);
            stagedLen = 0;
        }
    }

    public void finishList() throws IOException
    {
        if (stagedLen > 0)
        {
            emitTailBlock(blockRows, blockFreqs, stagedLen);
            stagedLen = 0;
        }
        assert listRowCount > 0;
        assert blockCount == ((listRowCount + BP128_SIZE - 1) >>> 7)
            : "Block count mismatch: " + blockCount + " for " + listRowCount + " rows";

        long footerOffset = out.position();
        this.lastFooterPos = footerOffset;

        if (blockCount > 1)
        {
            int expectedGroups = (blockCount + V10Bm25Impacts.SKIP_FANOUT - 1) >>> V10Bm25Impacts.SKIP_FANOUT_SHIFT;
            assert groupCount == expectedGroups : "Group count mismatch: " + groupCount + " vs " + expectedGroups;

            boolean wideOffsets = groupCount > 1 && groupFirstBlockRels[groupCount - 1] > 0xFFFFFFFFL;
            int coarseLevels = V10Bm25Impacts.coarseLevelCount(blockCount);
            if (coarseLevels > 0)
                flushPendingCoarseLevels(coarseLevels);

            int dirFlags = DIR_FLAG_HAS_IMPACTS
                           | (wideOffsets ? DIR_FLAG_WIDE_OFFSETS : 0)
                           | (coarseLevels > 0 ? DIR_FLAG_HAS_MULTI_LEVEL : 0);
            out.writeByte(dirFlags);
            out.alignInPage(Integer.BYTES);

            for (int g = 0; g < groupCount; g++)
                out.writeInt(groupMaxRowIds[g]);

            if (groupCount > 1)
            {
                if (wideOffsets)
                {
                    out.alignInPage(Long.BYTES);
                    for (int g = 1; g < groupCount; g++)
                        out.writeLong(groupFirstBlockRels[g]);
                }
                else
                {
                    for (int g = 1; g < groupCount; g++)
                        out.writeInt((int) groupFirstBlockRels[g]);
                }
            }

            out.alignInPage(Integer.BYTES);
            int gDataLen = level0GroupDataBuf.getLength();
            out.writeInt(gDataLen);
            for (int g = 0; g < groupCount; g++)
                out.writeInt(groupDataOffsets[g]);
            if (gDataLen > 0)
                out.write(level0GroupDataBuf.getData(), 0, gDataLen);

            if (coarseLevels > 0)
            {
                out.writeByte(coarseLevels);
                for (int c = 0; c < coarseLevels; c++)
                {
                    int expectedNodes = V10Bm25Impacts.levelNodeCount(blockCount, c + 1);
                    assert coarseNodeCounts[c] == expectedNodes
                        : "Coarse level " + (c + 1) + " node count mismatch: " + coarseNodeCounts[c] + " vs " + expectedNodes;
                    out.alignInPage(Integer.BYTES);
                    int cLen = coarseImpactBufs[c].getLength();
                    out.writeInt(cLen);
                    if (c > 0)
                    {
                        int[] maxRows = coarseMaxRowIds[c];
                        for (int n = 0; n < expectedNodes; n++)
                            out.writeInt(maxRows[n]);
                    }
                    int[] offsets = coarseImpactOffsets[c];
                    for (int n = 0; n < expectedNodes; n++)
                        out.writeInt(offsets[n]);
                    if (cLen > 0)
                        out.write(coarseImpactBufs[c].getData(), 0, cLen);
                }
            }
        }
        this.lastListEndPos = out.position();
    }

    private void emitPfor128Block(int[] rows, int[] freqs) throws IOException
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
        for (int i = 1; i < BP128_SIZE; i++)
            deltaScratch[i] = (rows[i] - rows[i - 1]) - minDelta;

        int packedLen = Bp128.packPfor(deltaScratch, histScratch, lowScratch, packedScratch, 0);
        int hdr = packedScratch[0] & 0xFF;
        if (minDelta == 1)
            hdr |= Bp128.PFOR_FLAG_MIN_DELTA_1;
        assert hdr != BLOCK_TAIL_VINT : "Fused PFOR header collided with tail sentinel";

        int firstDelta = blockCount == 0 ? firstRowId : (firstRowId - prevBlockMaxRowId - 1);

        blockBuf.clear();
        blockBuf.writeByte(hdr);
        VIntCoding.writeUnsignedVInt32(firstDelta, blockBuf);
        if (minDelta != 1)
            VIntCoding.writeUnsignedVInt32(minDelta, blockBuf);
        if (packedLen > 1)
            blockBuf.write(packedScratch, 1, packedLen - 1);

        emitFrequencyPayload(freqs, BP128_SIZE, true);
        flushBlockBuf(rows[BP128_SIZE - 1]);
    }

    private void emitTailBlock(int[] rows, int[] freqs, int count) throws IOException
    {
        int firstDelta = blockCount == 0 ? rows[0] : (rows[0] - prevBlockMaxRowId - 1);

        blockBuf.clear();
        blockBuf.writeByte(BLOCK_TAIL_VINT);
        blockBuf.writeByte(count);
        VIntCoding.writeUnsignedVInt32(firstDelta, blockBuf);
        for (int i = 1; i < count; i++)
            VIntCoding.writeUnsignedVInt32((rows[i] - rows[i - 1]) - 1, blockBuf);

        emitFrequencyPayload(freqs, count, false);
        flushBlockBuf(rows[count - 1]);
    }

    private void flushBlockBuf(int maxRowId) throws IOException
    {
        long pos = out.position();
        if (blockCount == 0)
            blocksStartPos = pos;
        long blockStartRel = pos - blocksStartPos;
        out.write(blockBuf.getData(), 0, blockBuf.getLength());

        int slot = blockCount & V10Bm25Impacts.SKIP_FANOUT_MASK;
        int gIdx = blockCount >>> V10Bm25Impacts.SKIP_FANOUT_SHIFT;
        if (slot == 0)
        {
            if (gIdx == groupMaxRowIds.length)
            {
                int nextCap = gIdx * 2;
                groupMaxRowIds = Arrays.copyOf(groupMaxRowIds, nextCap);
                groupFirstBlockRels = Arrays.copyOf(groupFirstBlockRels, nextCap);
                groupDataOffsets = Arrays.copyOf(groupDataOffsets, nextCap);
            }
            groupFirstBlockRels[gIdx] = blockStartRel;
            groupDataOffsets[gIdx] = level0GroupDataBuf.getLength();
            groupCount = gIdx + 1;
        }
        groupMaxRowIds[gIdx] = maxRowId;

        if (slot < V10Bm25Impacts.SKIP_FANOUT - 1)
        {
            int rowDelta = blockCount == 0 ? maxRowId : (maxRowId - prevBlockMaxRowId - 1);
            VIntCoding.writeUnsignedVInt32(rowDelta, level0GroupDataBuf);
        }
        if (slot > 0)
        {
            long offDelta = blockStartRel - prevBlockStartRel;
            VIntCoding.writeUnsignedVInt(offDelta, level0GroupDataBuf);
        }

        blockPareto.writeTo(level0GroupDataBuf);
        accumulateCoarse(0, blockPareto, maxRowId);
        blockPareto.reset();

        prevBlockMaxRowId = maxRowId;
        prevBlockStartRel = blockStartRel;
        blockCount++;
    }

    private void accumulateCoarse(int coarseIdx, V10Bm25Impacts.ParetoBuilder child, int childMaxRowId) throws IOException
    {
        if (coarseIdx >= V10Bm25Impacts.MAX_COARSE_LEVELS)
            return;
        V10Bm25Impacts.ParetoBuilder builder = coarseBuilders[coarseIdx];
        builder.addAll(child);
        coarsePendingMaxRow[coarseIdx] = childMaxRowId;
        int children = ++coarsePendingChildren[coarseIdx];
        if (children == V10Bm25Impacts.SKIP_FANOUT)
        {
            emitCoarseNode(coarseIdx, builder, childMaxRowId);
            coarsePendingChildren[coarseIdx] = 0;
            if (coarseIdx + 1 < V10Bm25Impacts.MAX_COARSE_LEVELS)
                accumulateCoarse(coarseIdx + 1, builder, childMaxRowId);
            builder.reset();
        }
    }

    private void flushPendingCoarseLevels(int coarseLevels) throws IOException
    {
        for (int c = 0; c < coarseLevels; c++)
        {
            if (coarsePendingChildren[c] > 0)
            {
                V10Bm25Impacts.ParetoBuilder builder = coarseBuilders[c];
                int maxRow = coarsePendingMaxRow[c];
                emitCoarseNode(c, builder, maxRow);
                coarsePendingChildren[c] = 0;
                if (c + 1 < coarseLevels)
                    accumulateCoarse(c + 1, builder, maxRow);
                builder.reset();
            }
        }
    }

    private void emitCoarseNode(int coarseIdx, V10Bm25Impacts.ParetoBuilder builder, int maxRowId) throws IOException
    {
        int nodeIdx = coarseNodeCounts[coarseIdx];
        if (nodeIdx == coarseMaxRowIds[coarseIdx].length)
        {
            int nextCap = nodeIdx * 2;
            coarseMaxRowIds[coarseIdx] = Arrays.copyOf(coarseMaxRowIds[coarseIdx], nextCap);
            coarseImpactOffsets[coarseIdx] = Arrays.copyOf(coarseImpactOffsets[coarseIdx], nextCap);
        }
        DataOutputBuffer buf = coarseImpactBufs[coarseIdx];
        coarseMaxRowIds[coarseIdx][nodeIdx] = maxRowId;
        coarseImpactOffsets[coarseIdx][nodeIdx] = buf.getLength();
        builder.writeTo(buf);
        coarseNodeCounts[coarseIdx] = nodeIdx + 1;
    }

    private void emitFrequencyPayload(int[] freqs, int count, boolean fullBlock) throws IOException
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
                blockBuf.writeByte(0);
                return;
            }
            freqBuf.writeByte(FREQ_MODE_CONSTANT);
            VIntCoding.writeUnsignedVInt32(minFreq, freqBuf);
        }
        else if (fullBlock)
        {
            for (int i = 0; i < BP128_SIZE; i++)
                freqScratch[i] = freqs[i] - minFreq;
            int packedLen = Bp128.packPfor(freqScratch, histScratch, lowScratch, packedScratch, 0);
            if (minFreq == 1)
            {
                freqBuf.writeByte(FREQ_MODE_PFOR128_MIN1);
            }
            else
            {
                freqBuf.writeByte(FREQ_MODE_PFOR128);
                VIntCoding.writeUnsignedVInt32(minFreq, freqBuf);
            }
            freqBuf.write(packedScratch, 0, packedLen);
        }
        else
        {
            freqBuf.writeByte(FREQ_MODE_VINT);
            for (int i = 0; i < count; i++)
                VIntCoding.writeUnsignedVInt32(freqs[i], freqBuf);
        }

        int payloadLen = freqBuf.getLength();
        VIntCoding.writeUnsignedVInt32(payloadLen, blockBuf);
        blockBuf.write(freqBuf.getData(), 0, payloadLen);
    }

    public static boolean tryEncodeInlineList(DataOutputBuffer out,
                                              int[] rows,
                                              int[] freqs,
                                              int count,
                                              int maxBytes) throws IOException
    {
        if (count < 1 || count > MAX_INLINE_ROWS)
            return false;

        out.clear();
        boolean allOne = true;
        int maxFreq = 1;
        int gt1Count = 0;
        for (int i = 0; i < count; i++)
        {
            int f = freqs[i];
            if (f != 1)
            {
                allOne = false;
                gt1Count++;
                if (f > maxFreq)
                    maxFreq = f;
            }
        }

        int headerCount = (count << 1) | (allOne ? 0 : 1);
        VIntCoding.writeUnsignedVInt32(headerCount, out);
        VIntCoding.writeUnsignedVInt32(rows[0], out);
        if (out.getLength() > maxBytes)
            return false;

        for (int i = 1; i < count; i++)
        {
            VIntCoding.writeUnsignedVInt32((rows[i] - rows[i - 1]) - 1, out);
            if (out.getLength() > maxBytes)
                return false;
        }

        if (!allOne)
        {
            if (count > 1 && gt1Count > 0 && 1 + gt1Count * 2 < count)
            {
                out.writeByte(INLINE_FREQ_SPARSE);
                out.writeByte(gt1Count);
                for (int i = 0; i < count; i++)
                {
                    int f = freqs[i];
                    if (f != 1)
                    {
                        out.writeByte(i);
                        VIntCoding.writeUnsignedVInt32(f - 2, out);
                        if (out.getLength() > maxBytes)
                            return false;
                    }
                }
            }
            else if (maxFreq <= 255)
            {
                if (out.getLength() + 1 + count > maxBytes)
                    return false;
                out.writeByte(INLINE_FREQ_RAW_BYTE);
                for (int i = 0; i < count; i++)
                    out.writeByte(freqs[i]);
            }
            else
            {
                out.writeByte(INLINE_FREQ_VINT);
                for (int i = 0; i < count; i++)
                {
                    VIntCoding.writeUnsignedVInt32(freqs[i], out);
                    if (out.getLength() > maxBytes)
                        return false;
                }
            }
        }
        return out.getLength() <= maxBytes;
    }

    @Override
    public void close() throws IOException
    {
        encodedLengths = null;
        Throwable fail = Throwables.close(null, blockBuf, freqBuf, level0GroupDataBuf);
        for (int c = 0; c < coarseImpactBufs.length; c++)
            fail = Throwables.close(fail, coarseImpactBufs[c]);
        fail = Throwables.close(fail, output);
        Throwables.maybeFail(fail, IOException.class);
    }
}
