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
import java.util.Objects;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.store.IndexOutput;

/**
 * Streaming PFOR-128 posting list writer for SAI format JA.
 * <p>
 * Full 128-row blocks fuse the block type and PFOR-128 header into 1 byte (with implicit
 * {@code minDelta == 1} flag), delta-VInt encode {@code firstRowId} from the previous block's max
 * row ID, and encode optional term frequencies with 1-byte {@code ALL_ONE} or PFOR-128 without
 * interleaved position bytes. Optional LEB128 delta-encoded positions stream in a single O(1)-memory
 * pass to the separate {@code POSTING_POSITIONS} component, with per-block byte lengths appended at
 * the end of the skip directory (or a compact {@code [posSectionStart, posBlockLen]} footer for
 * 1-block external lists).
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

    /** Lazily provides the optional {@code POSTING_POSITIONS} output on first external position write. */
    @FunctionalInterface
    public interface PositionsOutputProvider
    {
        PageChecksums.Output get() throws IOException;
    }

    /** Lazily provides a standalone Lucene {@link IndexOutput} on first position write. */
    @FunctionalInterface
    public interface IndexOutputProvider
    {
        IndexOutput get() throws IOException;
    }

    private final DataOutputPlus out;
    @Nullable
    private final PositionsOutputProvider positionsOutputProvider;
    @Nullable
    private final IndexOutputProvider standalonePositionsProvider;
    @Nullable
    private final Version version;
    private final boolean standaloneOutputs;
    private final long startOffset;
    private final boolean writeFrequencies;

    @Nullable
    private DataOutputPlus posOut;
    private long positionsStartOffset = -1L;

    // Constant-space 128-row staging buffers; frequency buffers allocated only on scoring writers
    private final int[] blockRows = new int[BP128_SIZE];
    @Nullable
    private final int[] blockFreqs;
    private int stagedLen = 0;

    private final int[] deltaScratch = new int[BP128_SIZE];
    private final int[] lowScratch = new int[BP128_SIZE];
    private final int[] histScratch = new int[32];
    private final byte[] packedScratch = new byte[BP128_SIZE * Integer.BYTES + 160];

    @Nullable
    private final int[] freqScratch;
    @Nullable
    private final DataOutputBuffer freqBuf;
    private final DataOutputBuffer blockBuf = new DataOutputBuffer(1024);
    @Nullable
    private byte[] posEncodeScratch;

    // Active streaming list state
    private boolean listHasPositions;
    private long blocksStartPos;
    private long lastFooterPos;
    private long lastListEndPos = -1L;
    private int lastDirLen = 0;
    private int listRowCount;
    private int prevRowId;
    private int prevBlockMaxRowId = -1;
    private long prevBlockStartRel = 0L;
    private int blockCount = 0;

    // Active streaming single-row position write state (for rows exceeding one chunk)
    private boolean streamingRowActive;
    private int streamingRowId;
    private int streamingRowExpectedFreq;
    private int streamingRowSeenPositions;
    private int streamingRowVarintBytes;
    private boolean streamingRowLastTerminated;
    private boolean failed;

    // Per-list external positions tracking
    private long posSectionStart = -1L;
    private long curBlockPosBytes = 0L;
    private long firstBlockPosLen = 0L;
    private long prevPosBlockEndRel = 0L;
    private long[] groupFirstPosRels = new long[16];
    private int[] groupPosDataOffsets = new int[16];
    private int posGroupCount = 0;
    private final DataOutputBuffer posGroupDataBuf = new DataOutputBuffer(256);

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
        this(out, null, version, writeFrequencies);
    }

    public V10PostingsWriter(PageChecksums.Output out,
                             @Nullable PositionsOutputProvider positionsOutputProvider,
                             Version version,
                             boolean writeFrequencies) throws IOException
    {
        this(out, positionsOutputProvider, null, version, false, writeFrequencies);
    }

    /**
     * Creates a standalone postings writer backed directly by caller-owned Lucene {@link IndexOutput}s,
     * without SAI codec headers or page-boundary tail padding.
     */
    public static V10PostingsWriter forOutputs(IndexOutput postingsOutput,
                                               @Nullable IndexOutputProvider positionsOutputProvider,
                                               boolean writeFrequencies)
    {
        Objects.requireNonNull(postingsOutput, "postingsOutput");
        return new V10PostingsWriter(new V10PageCursor.PageAwareOutput(postingsOutput),
                                     null,
                                     positionsOutputProvider,
                                     null,
                                     true,
                                     writeFrequencies);
    }

    private V10PostingsWriter(DataOutputPlus out,
                              @Nullable PositionsOutputProvider positionsOutputProvider,
                              @Nullable IndexOutputProvider standalonePositionsProvider,
                              @Nullable Version version,
                              boolean standaloneOutputs,
                              boolean writeFrequencies)
    {
        this.out = out;
        this.positionsOutputProvider = positionsOutputProvider;
        this.standalonePositionsProvider = standalonePositionsProvider;
        this.version = version;
        this.standaloneOutputs = standaloneOutputs;
        this.startOffset = out.position();
        assert standaloneOutputs || (startOffset & PageChecksums.PAGE_MASK) == 0L : "Unaligned postings segment start: " + startOffset;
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

    private boolean hasPositionsProvider()
    {
        return positionsOutputProvider != null || standalonePositionsProvider != null;
    }

    private void alignOut(int align) throws IOException
    {
        if (out instanceof PageChecksums.Output)
            ((PageChecksums.Output) out).alignInPage(align);
        else
            ((V10PageCursor.PageAwareOutput) out).alignInPage(align);
    }

    private void ensureHeaderWritten() throws IOException
    {
        if (!standaloneOutputs && out.position() == 0L)
            SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(out), version);
    }

    private void ensurePositionsOutputOpen() throws IOException
    {
        if (posOut == null)
        {
            if (standaloneOutputs)
            {
                if (standalonePositionsProvider == null)
                    throw new IllegalStateException("No positions output configured on V10PostingsWriter");
                IndexOutput raw = Objects.requireNonNull(standalonePositionsProvider.get(), "positionsOutput");
                posOut = new V10PageCursor.PageAwareOutput(raw);
                positionsStartOffset = posOut.position();
                return;
            }
            if (positionsOutputProvider == null)
                throw new IllegalStateException("No positions output configured on V10PostingsWriter");
            posOut = positionsOutputProvider.get();
            positionsStartOffset = posOut.position();
            assert (positionsStartOffset & PageChecksums.PAGE_MASK) == 0L : "Unaligned positions segment start: " + positionsStartOffset;
            if (positionsStartOffset == 0L)
                SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(posOut), version);
        }
    }

    private void ensurePositionsOutput() throws IOException
    {
        ensurePositionsOutputOpen();
        if (posSectionStart < 0L)
            posSectionStart = posOut.position();
    }

    /**
     * Appends one leaf block's contiguous multi-occurrence inline position bytes to {@code POSTING_POSITIONS}
     * and returns their starting file offset.
     */
    public long writeLeafPositions(byte[] data, int off, int len) throws IOException
    {
        checkNotFailed();
        if (streamingRowActive || stagedLen != 0)
            throw new IllegalStateException("Cannot write leaf positions while an external posting list is active");
        if (data == null || off < 0 || len <= 0 || off > data.length - len)
            throw new IllegalArgumentException("Invalid leaf positions slice [" + off + ", " + len + ")");
        ensurePositionsOutputOpen();
        long start = posOut.position();
        try
        {
            posOut.write(data, off, len);
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        return start;
    }

    public long getStartOffset()
    {
        return startOffset;
    }

    public long getFilePointer()
    {
        return out.position();
    }

    public boolean hasWrittenPositions()
    {
        return posOut != null;
    }

    public long positionsStartOffset()
    {
        return positionsStartOffset;
    }

    public long positionsFilePointer()
    {
        return posOut == null ? 0L : posOut.position();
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

    public int lastDirLen()
    {
        return lastDirLen;
    }

    public boolean lastListHasPositions()
    {
        return listHasPositions;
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

    private void checkNotFailed()
    {
        if (failed)
            throw new IllegalStateException("V10PostingsWriter is in a failed state after an earlier error");
    }

    public void startList()
    {
        startList(false);
    }

    public void startList(boolean hasPositions)
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before startList()");
        if (hasPositions)
        {
            if (!writeFrequencies)
                throw new IllegalArgumentException("Token positions require term frequencies");
            if (!hasPositionsProvider())
                throw new IllegalStateException("No positions output configured on V10PostingsWriter");
        }
        listHasPositions = hasPositions;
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
        lastDirLen = 0;
        posSectionStart = -1L;
        curBlockPosBytes = 0L;
        firstBlockPosLen = 0L;
        prevPosBlockEndRel = 0L;
        posGroupCount = 0;
        posGroupDataBuf.clear();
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
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before addRows()");
        if (listHasPositions)
            throw new IllegalStateException("List was started with positions; use addRowsWithPositions()");
        if (from < 0 || count < 0 || from > rowIds.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for rowIds length " + rowIds.length);
        if (writeFrequencies && freqs != null && from > freqs.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for freqs length " + freqs.length);
        if (count == 0)
            return;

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
                if (freq <= 0)
                    throw new IllegalArgumentException("Frequency must be positive: " + freq);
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

    /**
     * Appends strictly ascending rows with pre-encoded LEB128 position slices in
     * {@code posBytes[posOffsets[i] .. posOffsets[i] + posLengths[i])}, streaming position bytes
     * directly to {@code POSTING_POSITIONS} in O(1) memory.
     */
    public void addRowsWithPositions(int[] rowIds,
                                     int[] freqs,
                                     int from,
                                     int count,
                                     byte[] posBytes,
                                     int[] posOffsets,
                                     int[] posLengths) throws IOException
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before addRowsWithPositions()");
        if (!listHasPositions)
            throw new IllegalStateException("List was started without positions; call startList(true)");
        if (freqs == null || posBytes == null || posOffsets == null || posLengths == null)
            throw new IllegalArgumentException("Frequencies and position slices are required");
        if (from < 0 || count < 0 || from > rowIds.length - count || from > freqs.length - count
            || from > posOffsets.length - count || from > posLengths.length - count)
        {
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for row/position arrays");
        }
        if (count == 0)
            return;

        int end = from + count;
        int prev = prevRowId;
        for (int i = from; i < end; i++)
        {
            int rowId = rowIds[i];
            if (rowId < 0)
                throw new IllegalArgumentException("Negative rowId: " + rowId);
            if (rowId == Integer.MAX_VALUE)
                throw new IllegalArgumentException("Reserved rowId: " + rowId);
            if (rowId <= prev)
                throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prev + ", cur=" + rowId);
            V10PositionsCodec.validateSlice(posBytes, posOffsets[i], posLengths[i], freqs[i]);
            prev = rowId;
        }
        addCheckedRowsWithPositions(rowIds, freqs, from, count, posBytes, posOffsets, posLengths);
    }

    /**
     * As {@link #addRowsWithPositions}, but trusts its caller to have checked the rows, the frequencies and the positions.
     */
    public void addCheckedRowsWithPositions(int[] rowIds,
                                            int[] freqs,
                                            int from,
                                            int count,
                                            byte[] posBytes,
                                            int[] posOffsets,
                                            int[] posLengths) throws IOException
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before addCheckedRowsWithPositions()");
        if (!listHasPositions)
            throw new IllegalStateException("List was started without positions; call startList(true)");
        if (count == 0)
            return;
        int end = from + count;
        ensurePositionsOutput();
        try
        {
            for (int i = from; i < end; )
            {
                // slices that follow each other are written together
                int first = posOffsets[i];
                int limit = first;
                for (; i < end && posOffsets[i] == limit; i++)
                {
                    limit += posLengths[i];
                    curBlockPosBytes += posLengths[i];
                    stageRow(rowIds[i], freqs[i]);
                }
                posOut.write(posBytes, first, limit - first);
            }
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
    }

    /**
     * Begins streaming one row whose LEB128 position bytes arrive in multiple chunks via
     * {@link #writeRowPositions(byte[], int, int)} and finalize with {@link #finishRow()}.
     */
    public void startRow(int rowId, int freq) throws IOException
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("A streaming row is already active; call finishRow() first");
        if (!listHasPositions)
            throw new IllegalStateException("Streaming row positions require startList(true)");
        if (rowId < 0)
            throw new IllegalArgumentException("Negative rowId: " + rowId);
        if (rowId == Integer.MAX_VALUE)
            throw new IllegalArgumentException("Reserved rowId: " + rowId);
        if (rowId <= prevRowId)
            throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prevRowId + ", cur=" + rowId);
        if (freq <= 0)
            throw new IllegalArgumentException("Frequency must be positive: " + freq);

        ensurePositionsOutput();
        streamingRowActive = true;
        streamingRowId = rowId;
        streamingRowExpectedFreq = freq;
        streamingRowSeenPositions = 0;
        streamingRowVarintBytes = 0;
        streamingRowLastTerminated = false;
    }

    /**
     * Streams a chunk of LEB128 position bytes for the active row started with {@link #startRow(int, int)}.
     */
    public void writeRowPositions(byte[] posBytes, int off, int len) throws IOException
    {
        checkNotFailed();
        if (!streamingRowActive)
            throw new IllegalStateException("No active streaming row; call startRow() first");
        if (posBytes == null || off < 0 || len < 0 || off > posBytes.length - len)
        {
            failed = true;
            throw new IllegalArgumentException("Invalid position chunk [" + off + ", " + len + ")");
        }
        if (len == 0)
            return;

        long validated;
        try
        {
            validated = V10PositionsCodec.validateChunk(posBytes, off, len, streamingRowVarintBytes);
        }
        catch (IllegalArgumentException e)
        {
            failed = true;
            throw e;
        }
        int terms = (int) (validated >>> 32);
        int trailingVarintBytes = (int) validated;
        if (streamingRowSeenPositions + terms > streamingRowExpectedFreq)
        {
            failed = true;
            throw new IllegalArgumentException("Position count exceeds frequency for row " + streamingRowId
                                               + ": expected " + streamingRowExpectedFreq
                                               + ", saw " + (streamingRowSeenPositions + terms));
        }
        try
        {
            posOut.write(posBytes, off, len);
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        curBlockPosBytes += len;
        streamingRowSeenPositions += terms;
        streamingRowVarintBytes = trailingVarintBytes;
        streamingRowLastTerminated = trailingVarintBytes == 0;
    }

    /**
     * Finalizes the active streaming row, verifying {@code positionCount == freq}.
     */
    public void finishRow() throws IOException
    {
        checkNotFailed();
        if (!streamingRowActive)
            throw new IllegalStateException("No active streaming row; call startRow() first");
        streamingRowActive = false;
        if (!streamingRowLastTerminated || streamingRowSeenPositions != streamingRowExpectedFreq)
        {
            failed = true;
            throw new IllegalArgumentException("Position count mismatch for row " + streamingRowId
                                               + ": expected " + streamingRowExpectedFreq
                                               + ", got " + streamingRowSeenPositions);
        }
        stageRow(streamingRowId, streamingRowExpectedFreq);
    }

    public void addRow(int rowId, int freq) throws IOException
    {
        addRow(rowId, freq, null);
    }

    public void addRow(int rowId, int freq, @Nullable int[] positions) throws IOException
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before addRow()");
        if (rowId < 0)
            throw new IllegalArgumentException("Negative rowId: " + rowId);
        if (rowId == Integer.MAX_VALUE)
            throw new IllegalArgumentException("Reserved rowId: " + rowId);
        if (rowId <= prevRowId)
            throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prevRowId + ", cur=" + rowId);

        if (listHasPositions)
        {
            if (positions == null || freq <= 0 || freq != positions.length)
            {
                throw new IllegalArgumentException("Position count mismatch for row " + rowId
                                                   + ": freq=" + freq
                                                   + ", positions=" + (positions == null ? "null" : positions.length));
            }
            ensurePositionsOutput();
            if (posEncodeScratch == null)
                posEncodeScratch = new byte[4096];
            try
            {
                curBlockPosBytes += V10PositionsCodec.encodePositions(positions, 0, freq, posEncodeScratch, posOut);
            }
            catch (Throwable t)
            {
                failed = true;
                throw t;
            }
        }
        else if (positions != null)
        {
            throw new IllegalArgumentException("Positions passed to list started without positions");
        }
        else if (writeFrequencies && freq <= 0)
        {
            throw new IllegalArgumentException("Non-positive frequency: " + freq);
        }

        stageRow(rowId, freq);
    }

    private void stageRow(int rowId, int freq) throws IOException
    {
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
     * {@link #lastFooterOffset()}, {@link #lastListEndOffset()}, {@link #lastDirLen()},
     * and {@link #lastRowCount()}. Returns {@code true} if at least one row was written.
     */
    public boolean finishList() throws IOException
    {
        checkNotFailed();
        if (streamingRowActive)
            throw new IllegalStateException("finishRow() must be called before finishList()");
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

        if (blockCount == 1)
        {
            if (listHasPositions)
            {
                VIntCoding.writeUnsignedVInt(posSectionStart, out);
                VIntCoding.writeUnsignedVInt(firstBlockPosLen, out);
            }
        }
        else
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
                           | (listHasPositions ? DIR_FLAG_HAS_POSITIONS : 0);
            out.writeByte(dirFlags);
            alignOut(Integer.BYTES);

            // Group max row IDs (shared directly by Level-0 lookup and coarse Level 1).
            for (int g = 0; g < groupCount; g++)
                out.writeInt(groupMaxRowIds[g]);

            // Group first-block relative offsets (group 0 is always 0).
            if (groupCount > 1)
            {
                if (wideOffsets)
                {
                    alignOut(Long.BYTES);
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
            alignOut(Integer.BYTES);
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
                    alignOut(Integer.BYTES);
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

            // Trailing positions offset table sits at the very end so non-phrase readers stop before it.
            if (listHasPositions)
            {
                assert posGroupCount == groupCount
                    : "Position group count mismatch: " + posGroupCount + " vs " + groupCount;
                VIntCoding.writeUnsignedVInt(posSectionStart, out);
                boolean widePos = posGroupCount > 1 && groupFirstPosRels[posGroupCount - 1] > 0xFFFFFFFFL;
                out.writeByte(widePos ? DIR_FLAG_WIDE_OFFSETS : 0);
                if (posGroupCount > 1)
                {
                    if (widePos)
                    {
                        alignOut(Long.BYTES);
                        for (int g = 1; g < posGroupCount; g++)
                            out.writeLong(groupFirstPosRels[g]);
                    }
                    else
                    {
                        alignOut(Integer.BYTES);
                        for (int g = 1; g < posGroupCount; g++)
                            out.writeInt((int) groupFirstPosRels[g]);
                    }
                }
                alignOut(Integer.BYTES);
                int pDataLen = posGroupDataBuf.getLength();
                out.writeInt(pDataLen);
                for (int g = 0; g < posGroupCount; g++)
                    out.writeInt(groupPosDataOffsets[g]);
                if (pDataLen > 0)
                    out.write(posGroupDataBuf.getData(), 0, pDataLen);
            }
        }

        long endPos = out.position();
        long dirLenL = endPos - footerOffset;
        if (dirLenL < 0L || dirLenL > Integer.MAX_VALUE)
            throw new IllegalStateException("External posting skip directory length out of range: " + dirLenL);
        this.lastListEndPos = endPos;
        this.lastDirLen = (int) dirLenL;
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
        startList(positions != null);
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

        if (listHasPositions)
        {
            if (blockCount == 0)
                firstBlockPosLen = curBlockPosBytes;
            if (slot == 0)
            {
                if (gIdx == groupFirstPosRels.length)
                {
                    int nextCap = gIdx * 2;
                    groupFirstPosRels = Arrays.copyOf(groupFirstPosRels, nextCap);
                    groupPosDataOffsets = Arrays.copyOf(groupPosDataOffsets, nextCap);
                }
                groupFirstPosRels[gIdx] = prevPosBlockEndRel;
                groupPosDataOffsets[gIdx] = posGroupDataBuf.getLength();
                posGroupCount = gIdx + 1;
            }
            VIntCoding.writeUnsignedVInt(curBlockPosBytes, posGroupDataBuf);
            prevPosBlockEndRel += curBlockPosBytes;
            curBlockPosBytes = 0L;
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

    public boolean writeBitSet(@Nullable BitSet rows) throws IOException
    {
        if (rows == null || rows.isEmpty())
            return false;
        startList(false);
        int[] chunk = new int[BP128_SIZE];
        int count = 0;
        for (int row = rows.nextSetBit(0); row >= 0; row = rows.nextSetBit(row + 1))
        {
            chunk[count++] = row;
            if (count == chunk.length)
            {
                addRows(chunk, null, 0, count);
                count = 0;
            }
            if (row == Integer.MAX_VALUE)
                break;
        }
        if (count > 0)
            addRows(chunk, null, 0, count);
        return finishList();
    }

    public long writePresentRows(BitSet rows) throws IOException
    {
        if (standaloneOutputs)
            throw new IllegalStateException("Present rows are not supported on standalone V10PostingsWriter");
        if (rows != null && !rows.isEmpty() && rows.nextClearBit(0) != rows.length())
            ensureHeaderWritten();
        return V10PresentRows.write((PageChecksums.Output) out, rows);
    }

    public void complete() throws IOException
    {
        checkNotFailed();
        if (standaloneOutputs)
            return;
        out.padToPageBoundary();
        if (posOut != null)
            posOut.padToPageBoundary();
    }

    @Override
    public void close() throws IOException
    {
        clearNorms();
        Throwable fail = Throwables.close(null, blockBuf, freqBuf, level0GroupDataBuf, posGroupDataBuf);
        if (coarseImpactBufs != null)
        {
            for (int c = 0; c < coarseImpactBufs.length; c++)
                fail = Throwables.close(fail, coarseImpactBufs[c]);
        }
        Throwables.maybeFail(fail, IOException.class);
    }

    /**
     * Attempts to encode an inline posting list ({@code 1 <= count <= MAX_INLINE_ROWS}) of row IDs and
     * optional frequencies into {@code out} for storage in leaf Section B, aborting early and returning
     * {@code false} if it exceeds {@code maxBytes}. Positions live in the leaf positions trailer rather
     * than inside the inline posting list.
     */
    public static boolean tryEncodeInlineList(DataOutputBuffer out,
                                              int[] rows,
                                              @Nullable int[] freqs,
                                              int count,
                                              boolean writeFrequencies,
                                              int maxBytes) throws IOException
    {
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

        int headerCount = writeFrequencies ? ((count << 1) | (allOne ? 0 : 1)) : count;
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
        return out.getLength() <= maxBytes;
    }
}
