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
import java.util.BitSet;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * Streaming PFOR-128 posting list writer for SAI format JA.
 * <p>
 * Full 128-row blocks fuse the block type and PFOR-128 header into 1 byte (with implicit
 * {@code minDelta == 1} flag), delta-VInt encode {@code firstRowId} from the previous block's max
 * row ID, and encode optional term frequencies with 1-byte {@code ALL_ONE} or PFOR-128. Lists
 * exceeding 128 rows emit a compact factor-8 grouped delta-VInt skip directory at {@code footerOffset}
 * with optional Pareto-skyline BM25 impacts and multi-level coarse skip nodes.
 */
@NotThreadSafe
public final class V10PostingsWriter implements Closeable
{
    public static final int BP128_SIZE = Bp128.BLOCK_SIZE;
    public static final int MAX_INLINE_ROWS = 255;
    public static final int MAX_INLINE_BYTES = 256;
    public static final int MAX_DENSE_NORM_ROWS = 16_000_000;

    // External tail-block sentinel (impossible as a PFOR-128 header because bw=31 has 0 exceptions)
    public static final int BLOCK_TAIL_VINT = 0xFF;

    // External skip-directory flags (written only when blockCount > 1)
    public static final int DIR_FLAG_WIDE_OFFSETS = 1 << 0;
    public static final int DIR_FLAG_HAS_IMPACTS = 1 << 1;
    public static final int DIR_FLAG_HAS_MULTI_LEVEL = 1 << 2;
    public static final int DIR_FLAG_HAS_POSITIONS = 1 << 3;

    // Also marks inline and single-block lists, which have no directory.
    static final int FREQ_HAS_POSITIONS = 0x80;

    // External frequency modes (immediately after row payload when payloadLen > 0)
    public static final int FREQ_MODE_ALL_ONE = 0;
    public static final int FREQ_MODE_CONSTANT = 1;
    public static final int FREQ_MODE_PFOR128 = 2;
    public static final int FREQ_MODE_VINT = 3;
    public static final int FREQ_MODE_PFOR128_MIN1 = 4;

    // Inline posting list frequency modes (stored inside leaf Section B when hasFreqGt1 bit is set)
    public static final int INLINE_FREQ_ALL_ONE = 0;
    public static final int INLINE_FREQ_RAW_BYTE = 1;
    public static final int INLINE_FREQ_VINT = 2;
    public static final int INLINE_FREQ_SPARSE = 3;

    private final PageChecksums.Output out;
    private final Version version;
    private final long startOffset;
    private final boolean writeFrequencies;

    // Constant-space 128-row staging buffers; frequency buffers allocated only on scoring writers
    private final int[] blockRows = new int[BP128_SIZE];
    @Nullable
    private final int[] blockFreqs;
    private int stagedLen = 0;
    private final int[][] blockPositions;

    private final int[] deltaScratch = new int[BP128_SIZE];
    private final int[] lowScratch = new int[BP128_SIZE];
    private final int[] histScratch = new int[32];
    private final byte[] packedScratch = new byte[BP128_SIZE * Integer.BYTES + 160];

    @Nullable
    private final int[] freqScratch;
    @Nullable
    private final DataOutputBuffer freqBuf;
    private final DataOutputBuffer blockBuf = new DataOutputBuffer(1024);

    // Active streaming list state
    private long blocksStartPos;
    private long lastFooterPos;
    private long lastListEndPos = -1L;
    private int listRowCount;
    private int prevRowId;
    private int prevBlockMaxRowId = -1;
    private long prevBlockStartRel = 0L;
    private int blockCount = 0;

    // Factor-8 grouped Level-0 skip + impact directory buffers
    private int[] groupMaxRowIds = new int[16];
    private long[] groupFirstBlockRels = new long[16];
    private int[] groupDataOffsets = new int[16];
    private int groupCount = 0;
    private final DataOutputBuffer level0GroupDataBuf = new DataOutputBuffer(512);

    // Optional document norms for Pareto BM25 impacts + factor-8 multi-level skip tree
    private boolean hasNorms = false;
    @Nullable
    private byte[] denseEncodedNorms;
    private int denseEncodedNormsLen = 0;
    @Nullable
    private Int2IntHashMap sparseDocLengths;
    @Nullable
    private V10Bm25Impacts.ParetoBuilder blockPareto;
    @Nullable
    private V10Bm25Impacts.ParetoBuilder[] coarseBuilders;
    @Nullable
    private int[] coarsePendingChildren;
    @Nullable
    private int[] coarsePendingMaxRow;
    @Nullable
    private DataOutputBuffer[] coarseImpactBufs;
    @Nullable
    private int[][] coarseMaxRowIds;
    @Nullable
    private int[][] coarseImpactOffsets;
    @Nullable
    private int[] coarseNodeCounts;

    public V10PostingsWriter(PageChecksums.Output out, Version version, boolean writeFrequencies) throws IOException
    {
        this(out, version, writeFrequencies, false);
    }

    public V10PostingsWriter(PageChecksums.Output out, Version version, boolean writeFrequencies, boolean writePositions) throws IOException
    {
        this.blockPositions = writePositions ? new int[BP128_SIZE][] : null;
        this.out = out;
        this.version = version;
        this.startOffset = out.position();
        assert (startOffset & PageChecksums.PAGE_MASK) == 0L : "Unaligned postings segment start: " + startOffset;
        this.writeFrequencies = writeFrequencies;
        if (writeFrequencies)
        {
            this.blockFreqs = new int[BP128_SIZE];
            this.freqScratch = new int[BP128_SIZE];
            this.freqBuf = new DataOutputBuffer(256);
        }
        else
        {
            this.blockFreqs = null;
            this.freqScratch = null;
            this.freqBuf = null;
        }
    }

    private void ensureHeaderWritten() throws IOException
    {
        if (out.position() == 0L)
            SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(out), version);
    }

    public long getStartOffset()
    {
        return startOffset;
    }

    public long getFilePointer()
    {
        return out.position();
    }

    public long lastBlocksStart()
    {
        return blocksStartPos;
    }

    public long lastFooterOffset()
    {
        return lastFooterPos;
    }

    /**
     * Returns the end offset in {@code POSTING_LISTS} of the most recently finished external list,
     * or {@code -1} if no external list has been finished yet.
     */
    public long lastListEndOffset()
    {
        return lastListEndPos;
    }

    public int lastRowCount()
    {
        return listRowCount;
    }

    /**
     * Supplies pre-encoded 1-byte {@link org.apache.lucene.util.SmallFloat} document norms indexed by
     * segment-local row ID so callers that already hold dense norms avoid building a map and re-encoding.
     */
    public void setEncodedDocLengths(@Nullable byte[] denseNorms)
    {
        setEncodedDocLengths(denseNorms, denseNorms == null ? 0 : denseNorms.length);
    }

    public void setEncodedDocLengths(@Nullable byte[] denseNorms, int length)
    {
        if (!writeFrequencies || denseNorms == null)
        {
            clearNorms();
            return;
        }
        if (length < 0 || length > denseNorms.length)
            throw new IllegalArgumentException("Invalid encoded doc lengths length " + length + " for array length " + denseNorms.length);
        this.denseEncodedNorms = denseNorms;
        this.denseEncodedNormsLen = length;
        this.sparseDocLengths = null;
        ensureImpactBuffers();
        this.hasNorms = true;
    }

    /**
     * Encodes a segment-local document length map into a dense {@code byte[maxRowId + 1]} array of
     * 1-byte {@link org.apache.lucene.util.SmallFloat} norms when the row ID space is dense enough,
     * or returns {@code null} for sparse huge row IDs.
     */
    @Nullable
    public static byte[] tryEncodeDenseDocLengths(Int2IntHashMap docLengths)
    {
        int maxRowId = -1;
        Int2IntHashMap.KeyIterator keyIt = docLengths.keySet().iterator();
        while (keyIt.hasNext())
        {
            int key = keyIt.nextValue();
            if (key > maxRowId)
                maxRowId = key;
        }
        if (maxRowId < 0)
            return new byte[0];
        if (maxRowId <= Math.max(65_536, docLengths.size() * 4) && maxRowId < MAX_DENSE_NORM_ROWS)
        {
            byte[] norms = new byte[maxRowId + 1];
            Int2IntHashMap.EntryIterator entryIt = docLengths.entrySet().iterator();
            while (entryIt.hasNext())
            {
                entryIt.next();
                int rowId = entryIt.getIntKey();
                if (rowId >= 0 && rowId < norms.length)
                    norms[rowId] = V10Bm25Impacts.encodeNorm(entryIt.getIntValue());
            }
            return norms;
        }
        return null;
    }

    /**
     * Supplies segment-local document lengths so external multi-block BM25 posting lists emit
     * compact per-block Pareto impacts and a factor-8 multi-level skip tree.
     */
    public void setDocLengths(@Nullable Int2IntHashMap docLengths)
    {
        if (!writeFrequencies || docLengths == null)
        {
            clearNorms();
            return;
        }
        byte[] norms = tryEncodeDenseDocLengths(docLengths);
        if (norms != null)
        {
            this.denseEncodedNorms = norms;
            this.denseEncodedNormsLen = norms.length;
            this.sparseDocLengths = null;
        }
        else
        {
            this.denseEncodedNorms = null;
            this.denseEncodedNormsLen = 0;
            this.sparseDocLengths = docLengths;
        }
        ensureImpactBuffers();
        this.hasNorms = true;
    }

    private void clearNorms()
    {
        this.hasNorms = false;
        this.denseEncodedNorms = null;
        this.denseEncodedNormsLen = 0;
        this.sparseDocLengths = null;
    }

    private void ensureImpactBuffers()
    {
        if (blockPareto != null)
            return;
        blockPareto = new V10Bm25Impacts.ParetoBuilder();
        int maxC = V10Bm25Impacts.MAX_COARSE_LEVELS;
        coarseBuilders = new V10Bm25Impacts.ParetoBuilder[maxC];
        coarsePendingChildren = new int[maxC];
        coarsePendingMaxRow = new int[maxC];
        coarseImpactBufs = new DataOutputBuffer[maxC];
        coarseMaxRowIds = new int[maxC][];
        coarseImpactOffsets = new int[maxC][];
        coarseNodeCounts = new int[maxC];
        for (int c = 0; c < maxC; c++)
        {
            coarseBuilders[c] = new V10Bm25Impacts.ParetoBuilder();
            coarseImpactBufs[c] = new DataOutputBuffer(64);
            coarseMaxRowIds[c] = new int[8];
            coarseImpactOffsets[c] = new int[8];
        }
    }

    private byte encodedNormFor(int rowId)
    {
        if (denseEncodedNorms != null)
            return (rowId >= 0 && rowId < denseEncodedNormsLen) ? denseEncodedNorms[rowId] : 0;
        int len = sparseDocLengths.get(rowId);
        return len == sparseDocLengths.missingValue() ? 0 : V10Bm25Impacts.encodeNorm(len);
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
        if (blockPareto != null)
        {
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
    }

    public void addRows(int[] rowIds, @Nullable int[] freqs, int from, int count) throws IOException
    {
        if (from < 0 || count < 0 || from > rowIds.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for rowIds length " + rowIds.length);
        if (writeFrequencies && freqs != null && from > freqs.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for freqs length " + freqs.length);
        if (count == 0)
            return;
        if (blockPositions != null)
            throw new IllegalArgumentException("Expected one position per occurrence");

        int end = from + count;
        int checkPrev = prevRowId;
        for (int i = from; i < end; i++)
        {
            int rowId = rowIds[i];
            if (rowId < 0)
                throw new IllegalArgumentException("Negative rowId: " + rowId);
            if (rowId == Integer.MAX_VALUE)
                throw new IllegalArgumentException("Reserved rowId: " + rowId);
            if (rowId <= checkPrev)
                throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + checkPrev + ", cur=" + rowId);
            if (writeFrequencies && freqs != null && freqs[i] <= 0)
                throw new IllegalArgumentException("Non-positive frequency: " + freqs[i]);
            checkPrev = rowId;
        }

        for (int i = from; i < end; i++)
        {
            int rowId = rowIds[i];
            prevRowId = rowId;
            listRowCount++;

            blockRows[stagedLen] = rowId;
            if (writeFrequencies)
            {
                int freq = freqs != null ? freqs[i] : 1;
                blockFreqs[stagedLen] = freq;
                if (hasNorms)
                    blockPareto.add(freq, encodedNormFor(rowId));
            }
            stagedLen++;
            if (stagedLen == BP128_SIZE)
            {
                emitPfor128Block(blockRows, blockFreqs);
                stagedLen = 0;
            }
        }
    }

    public void addRow(int rowId, int freq) throws IOException
    {
        addRow(rowId, freq, null);
    }

    public void addRow(int rowId, int freq, @Nullable int[] positions) throws IOException
    {
        if (rowId < 0)
            throw new IllegalArgumentException("Negative rowId: " + rowId);
        if (rowId == Integer.MAX_VALUE)
            throw new IllegalArgumentException("Reserved rowId: " + rowId);
        if (rowId <= prevRowId)
            throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prevRowId + ", cur=" + rowId);
        if (writeFrequencies && freq <= 0)
            throw new IllegalArgumentException("Non-positive frequency: " + freq);
        if (blockPositions != null)
        {
            if (!writeFrequencies || positions == null || freq != positions.length)
                throw new IllegalArgumentException("Expected one position per occurrence");
            blockPositions[stagedLen] = positions;
        }
        prevRowId = rowId;
        listRowCount++;

        blockRows[stagedLen] = rowId;
        if (writeFrequencies)
        {
            blockFreqs[stagedLen] = freq;
            if (hasNorms)
                blockPareto.add(freq, encodedNormFor(rowId));
        }
        stagedLen++;
        if (stagedLen == BP128_SIZE)
        {
            emitPfor128Block(blockRows, blockFreqs);
            stagedLen = 0;
        }
    }

    /**
     * Finalizes the active external posting list. Updates {@link #lastBlocksStart()},
     * {@link #lastFooterOffset()}, {@link #lastListEndOffset()}, and {@link #lastRowCount()}.
     * Returns {@code true} if at least one row was written.
     */
    public boolean finishList() throws IOException
    {
        if (stagedLen > 0)
        {
            emitTailBlock(blockRows, blockFreqs, stagedLen);
            stagedLen = 0;
        }
        if (listRowCount == 0)
            return false;

        assert blockCount == ((listRowCount + BP128_SIZE - 1) >>> 7)
            : "Block count mismatch: " + blockCount + " for " + listRowCount + " rows";

        long footerOffset = out.position();
        this.lastFooterPos = footerOffset;

        // Single-block external lists (<= 128 rows) need no skip directory.
        if (blockCount > 1)
        {
            int expectedGroups = (blockCount + V10Bm25Impacts.SKIP_FANOUT - 1) >>> V10Bm25Impacts.SKIP_FANOUT_SHIFT;
            assert groupCount == expectedGroups
                : "Group count mismatch: " + groupCount + " vs " + expectedGroups;

            boolean wideOffsets = groupCount > 1 && groupFirstBlockRels[groupCount - 1] > 0xFFFFFFFFL;
            boolean writeImpacts = hasNorms;
            int coarseLevels = writeImpacts ? V10Bm25Impacts.coarseLevelCount(blockCount) : 0;
            if (coarseLevels > 0)
                flushPendingCoarseLevels(coarseLevels);

            int dirFlags = (wideOffsets ? DIR_FLAG_WIDE_OFFSETS : 0)
                           | (writeImpacts ? DIR_FLAG_HAS_IMPACTS : 0)
                           | (coarseLevels > 0 ? DIR_FLAG_HAS_MULTI_LEVEL : 0)
                           | (blockPositions != null ? DIR_FLAG_HAS_POSITIONS : 0);
            out.writeByte(dirFlags);
            out.alignInPage(Integer.BYTES);

            // Group max row IDs (shared directly by Level-0 lookup and coarse Level 1).
            for (int g = 0; g < groupCount; g++)
                out.writeInt(groupMaxRowIds[g]);

            // Group first-block relative offsets (group 0 is always 0).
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

            // Compact per-group delta-VInt (maxRowIds, blockStartDeltas, optional Pareto impacts).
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
                    // Coarse level 0 (L1) reuses groupMaxRowIds directly with zero duplication.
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
        return true;
    }

    /**
     * Writes an external posting list from strictly ascending {@code rowIds[0..count)} and optional {@code freqs[0..count)}.
     */
    public boolean write(int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        return write(rowIds, freqs, count, null);
    }

    public boolean write(int[] rowIds, @Nullable int[] freqs, int count, @Nullable int[][] positions) throws IOException
    {
        if (count == 0)
            return false;
        startList();
        if (positions == null)
        {
            addRows(rowIds, freqs, 0, count);
        }
        else
        {
            for (int i = 0; i < count; i++)
                addRow(rowIds[i], (writeFrequencies && freqs != null) ? freqs[i] : 1, positions[i]);
        }
        return finishList();
    }

    private void emitPfor128Block(int[] rows, @Nullable int[] freqs) throws IOException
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

        if (writeFrequencies)
            emitFrequencyPayload(freqs, BP128_SIZE, true);

        flushBlockBuf(rows[BP128_SIZE - 1]);
    }

    private void emitTailBlock(int[] rows, @Nullable int[] freqs, int count) throws IOException
    {
        int firstDelta = blockCount == 0 ? rows[0] : (rows[0] - prevBlockMaxRowId - 1);

        blockBuf.clear();
        blockBuf.writeByte(BLOCK_TAIL_VINT);
        blockBuf.writeByte(count);
        VIntCoding.writeUnsignedVInt32(firstDelta, blockBuf);
        for (int i = 1; i < count; i++)
            VIntCoding.writeUnsignedVInt32((rows[i] - rows[i - 1]) - 1, blockBuf);

        if (writeFrequencies)
            emitFrequencyPayload(freqs, count, false);

        flushBlockBuf(rows[count - 1]);
    }

    private void flushBlockBuf(int maxRowId) throws IOException
    {
        ensureHeaderWritten();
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

        // Write compact delta-VInt group record: (maxRowDelta unless slot==7) + (blockStartDelta if slot>0) + (Pareto if hasNorms)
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

        if (hasNorms)
        {
            blockPareto.writeTo(level0GroupDataBuf);
            accumulateCoarse(0, blockPareto, maxRowId);
            blockPareto.reset();
        }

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
            if (minFreq == 1 && blockPositions == null)
            {
                blockBuf.writeByte(0);
                return;
            }
            if (minFreq == 1)
                freqBuf.writeByte(FREQ_MODE_ALL_ONE);
            else
            {
                freqBuf.writeByte(FREQ_MODE_CONSTANT);
                VIntCoding.writeUnsignedVInt32(minFreq, freqBuf);
            }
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

        // The frequency payload length covers both parts so row-only readers skip both in one seek.
        if (blockPositions != null)
        {
            freqBuf.getData()[0] |= FREQ_HAS_POSITIONS;
            writePositions(freqBuf, blockPositions, count, Integer.MAX_VALUE);
            Arrays.fill(blockPositions, 0, count, null);
        }
        int payloadLen = freqBuf.getLength();
        VIntCoding.writeUnsignedVInt32(payloadLen, blockBuf);
        blockBuf.write(freqBuf.getData(), 0, payloadLen);
    }

    private static boolean writePositions(DataOutputBuffer out, int[][] positions, int count, int maxBytes) throws IOException
    {
        for (int i = 0; i < count; i++)
        {
            int previous = 0;
            for (int position : positions[i])
            {
                VIntCoding.writeUnsignedVInt32(position - previous, out);
                if (out.getLength() > maxBytes)
                    return false;
                previous = position;
            }
        }
        return true;
    }

    public long writePresentRows(BitSet rows) throws IOException
    {
        if (rows != null && !rows.isEmpty() && rows.nextClearBit(0) != rows.length())
            ensureHeaderWritten();
        return V10PresentRows.write(out, rows);
    }

    public void complete() throws IOException
    {
        out.padToPageBoundary();
    }

    @Override
    public void close() throws IOException
    {
        clearNorms();
        Throwable fail = Throwables.close(null, blockBuf, freqBuf, level0GroupDataBuf);
        if (coarseImpactBufs != null)
        {
            for (int c = 0; c < coarseImpactBufs.length; c++)
                fail = Throwables.close(fail, coarseImpactBufs[c]);
        }
        Throwables.maybeFail(fail, IOException.class);
    }

    /**
     * Attempts to encode an inline posting list ({@code 1 <= count <= MAX_INLINE_ROWS}) into {@code out}
     * for storage in leaf Section B, aborting early and returning {@code false} if it exceeds {@code maxBytes}.
     */
    public static boolean tryEncodeInlineList(DataOutputBuffer out,
                                              int[] rows,
                                              @Nullable int[] freqs,
                                              int count,
                                              boolean writeFrequencies,
                                              int maxBytes) throws IOException
    {
        return tryEncodeInlineList(out, rows, freqs, count, writeFrequencies, maxBytes, null);
    }

    public static boolean tryEncodeInlineList(DataOutputBuffer out, int[] rows, @Nullable int[] freqs, int count,
                                              boolean writeFrequencies, int maxBytes, @Nullable int[][] positions) throws IOException
    {
        if (positions != null && !writeFrequencies)
            throw new IllegalArgumentException("Token positions require term frequencies");
        if (count < 1 || count > MAX_INLINE_ROWS)
            return false;

        out.clear();
        boolean allOne = true;
        int maxFreq = 1;
        int gt1Count = 0;
        if (writeFrequencies && freqs != null)
        {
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
        }

        int headerCount = writeFrequencies ? ((count << 1) | (allOne && positions == null ? 0 : 1)) : count;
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

        int modeOffset = out.getLength();
        if (positions != null && allOne)
            out.writeByte(INLINE_FREQ_ALL_ONE);
        if (writeFrequencies && !allOne)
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
        if (positions != null)
        {
            out.getData()[modeOffset] |= FREQ_HAS_POSITIONS;
            return writePositions(out, positions, count, maxBytes);
        }
        return out.getLength() <= maxBytes;
    }
}
