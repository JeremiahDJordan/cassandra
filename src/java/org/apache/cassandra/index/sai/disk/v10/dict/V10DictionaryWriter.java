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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexCompressionOptions;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.V10IndexOutputs;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PositionsCodec;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.store.IndexOutput;

/**
 * Unified SAI format JA dictionary writer for both strings (literals) and 1D numerics.
 * <p>
 * Streams strictly ascending terms into self-framing 4 KiB page-aware two-section leaf blocks,
 * streams large postings directly to {@code POSTING_LISTS} without heap buffering, builds an optional
 * single-pass memory-bounded auxiliary postings pyramid for wide numeric ranges (skipping unreachable
 * first and trailing groups), writes a 4 KiB page-aligned {@link V10UpperTrie} and a 64-byte aligned
 * foldable {@link V10SegmentFilter}, and stores segment metadata in {@code ComponentMetadata.attributes}.
 */
@NotThreadSafe
public final class V10DictionaryWriter implements Closeable
{
    public static final int DEFAULT_TARGET_BLOCK_BYTES = PageAware.PAGE_SIZE;
    public static final int DEFAULT_UNCOMPRESSED_STRING_BLOCK_BYTES = PageAware.PAGE_SIZE;
    public static final int MAX_UNCOMPRESSED_STRING_ENTRIES = 128;
    private static final int MAX_BUFFERED_LEAF_POS_BYTES = 1 << 20;
    private static final int PAGE_PAD_THRESHOLD = 128;
    private static final int FILTER_ALIGNMENT = V10SegmentFilter.BLOCK_BYTES;
    private static final byte[] ZERO_PAD = new byte[FILTER_ALIGNMENT];
    public static final int DEFAULT_AUX_BASE_GROUP = 32;
    public static final int DEFAULT_AUX_FANOUT = 8;
    public static final long DEFAULT_MAX_AUX_MEMORY_BYTES = 16L * 1024L * 1024L;

    private final boolean isNumeric;
    private final boolean writeFrequencies;
    private final boolean defaultWritePositions;
    private final int fixedValueLength;
    @Nullable
    private final CompressionParams compression;
    private final int targetBlockBytes;
    private final int maxEntriesPerBlock;
    private final int auxMinBlocks;
    private final int auxBaseGroup;
    private final int auxFanout;
    private final long maxAuxMemoryBytes;

    @Nullable
    private final Version version;
    private final boolean standaloneOutputs;
    private final DataOutputPlus termsWriter;
    private final V10PostingsWriter postingsWriter;
    private BitSet presentRows;
    @Nullable
    private BitSet truncatedRows;
    private int truncatedPrefixBytes;
    private final long termsStartOffset;
    private final long postingsStartOffset;
    private boolean termsHeaderWritten;
    private long blocksStart;

    private final V10StringLeafBlock.Builder stringBlock;
    private final V10NumericLeafBlock.Builder numericBlock;
    private final V10SectionB.Builder sectionB;
    private final DataOutputBuffer sectionBBuf = new DataOutputBuffer(1024);
    private final DataOutputBuffer inlineScratch = new DataOutputBuffer(512);
    private final byte[] blockHeaderScratch = new byte[V10BlockCodec.WIDE_COMPRESSED_HEADER_BYTES];
    @Nullable
    private final IndexCompressionOptions.BlockCompressor blockCompressor;

    // Fixed-size buffer for deciding inline vs streaming external postings (at most 255 rows)
    private int maxInlineRows = V10PostingsWriter.MAX_INLINE_ROWS;
    private final int[] inlineRowBuf = new int[V10PostingsWriter.MAX_INLINE_ROWS + 1];
    @Nullable
    private final int[] inlineFreqBuf;
    private static final int INLINE_POS_BUF_TRIM_BYTES = 64 * 1024;
    private static final int INLINE_POS_BUF_INIT_BYTES = 1024;
    private DataOutputBuffer inlinePosBuf = new DataOutputBuffer(INLINE_POS_BUF_INIT_BYTES);
    private final int[] inlinePosOffsets = new int[V10PostingsWriter.MAX_INLINE_ROWS + 1];
    private final int[] inlinePosLens = new int[V10PostingsWriter.MAX_INLINE_ROWS + 1];
    private final DataOutputBuffer posEncodeScratch = new DataOutputBuffer(256);

    // Active chunked streaming term state
    private boolean termActive;
    private boolean activeTermHasPositions;
    private boolean activeStreamingRow;
    private byte[] activeTermBytes = new byte[256];
    private int activeTermLen;
    private int activeBufferedRows;
    private int activePrevRowId;
    private boolean activeStreamingExternal;
    private boolean failed;

    // Block starts & shortest-prefix separators for the upper page-aligned trie
    private long[] blockStartRelOffsets = new long[64];
    private int numBlocks = 0;
    private long prevBlockStartPos = -1L;
    private long lastBlockStart = 0L;
    private final List<byte[]> separators = new ArrayList<>();
    private byte[] prevBlockLastKey = null;
    private int prevBlockLastKeyLen = 0;

    // Direct power-of-2 foldable Bloom filter builder
    @Nullable
    private V10SegmentFilter.Builder filterBuilder;

    // Single-pass memory-bounded auxiliary postings pyramid (numerics only).
    // Group 0 at every level and any trailing group without a subsequent leaf are unreachable and skipped.
    private boolean auxEnabled;
    private boolean auxActivated;
    private int currentLevel0Group;
    private int auxGroupBlockCount;
    private V10RowIdSet activeLevel0;
    @Nullable
    private V10RowIdSet pendingLevel0;
    private List<V10RowIdSet> deferredLevel0;
    private List<V10RowIdSet> parentAccumulators;
    private int[] levelGroupCounts;
    private List<AuxLevelList> auxLevels;
    private long[] auxGroupEndOffsets;
    private int auxGroupEndCount;
    private long auxMemoryBytes;

    private long termCount = 0L;
    private long postingCount = 0L;

    public V10DictionaryWriter(V10IndexOutputs outputs,
                               boolean isNumeric,
                               boolean writeFrequencies,
                               int fixedValueLength,
                               @Nullable CompressionParams compression,
                               int auxMinBlocks,
                               long expectedTermCount) throws IOException
    {
        this(outputs, isNumeric, writeFrequencies, fixedValueLength, compression, auxMinBlocks,
             expectedTermCount, DEFAULT_MAX_AUX_MEMORY_BYTES);
    }

    /**
     * Metadata returned by {@link #finishBlocks()} and {@link #finishBlocks(IndexOutput)} for a standalone
     * dictionary writer backed directly by caller-owned Lucene {@link IndexOutput}s.
     */
    public static final class StandaloneResult
    {
        public final long blocksStart;
        public final long blocksEnd;
        public final long lastBlockStart;
        public final long trieRoot;
        public final int numBlocks;
        public final long termCount;
        public final long postingCount;
        public final long postingsStartOffset;
        public final long postingsLength;
        public final boolean hasExternalPositions;
        public final long positionsStartOffset;
        public final long positionsLength;

        StandaloneResult(long blocksStart,
                         long blocksEnd,
                         long lastBlockStart,
                         long trieRoot,
                         int numBlocks,
                         long termCount,
                         long postingCount,
                         long postingsStartOffset,
                         long postingsLength,
                         boolean hasExternalPositions,
                         long positionsStartOffset,
                         long positionsLength)
        {
            this.blocksStart = blocksStart;
            this.blocksEnd = blocksEnd;
            this.lastBlockStart = lastBlockStart;
            this.trieRoot = trieRoot;
            this.numBlocks = numBlocks;
            this.termCount = termCount;
            this.postingCount = postingCount;
            this.postingsStartOffset = postingsStartOffset;
            this.postingsLength = postingsLength;
            this.hasExternalPositions = hasExternalPositions;
            this.positionsStartOffset = positionsStartOffset;
            this.positionsLength = positionsLength;
        }
    }

    /**
     * Creates a standalone string dictionary writer backed directly by caller-owned Lucene {@link IndexOutput}s,
     * without SAI codec headers, Bloom filters, or page-boundary tail padding. Callers finalize with
     * {@link #finishBlocks()} or {@link #finishBlocks(IndexOutput)} and remain responsible for closing the outputs.
     */
    public static V10DictionaryWriter forOutputs(IndexOutput wordsOutput,
                                                 IndexOutput postingsOutput,
                                                 @Nullable V10PostingsWriter.IndexOutputProvider positionsOutputProvider,
                                                 boolean writeFrequencies)
    {
        Objects.requireNonNull(wordsOutput, "wordsOutput");
        Objects.requireNonNull(postingsOutput, "postingsOutput");
        return new V10DictionaryWriter(wordsOutput, postingsOutput, positionsOutputProvider, writeFrequencies);
    }

    private V10DictionaryWriter(IndexOutput wordsOutput,
                                IndexOutput postingsOutput,
                                @Nullable V10PostingsWriter.IndexOutputProvider positionsOutputProvider,
                                boolean writeFrequencies)
    {
        this.version = null;
        this.standaloneOutputs = true;
        this.isNumeric = false;
        this.writeFrequencies = writeFrequencies;
        this.defaultWritePositions = false;
        this.fixedValueLength = 0;
        this.compression = null;
        this.targetBlockBytes = DEFAULT_UNCOMPRESSED_STRING_BLOCK_BYTES;
        this.maxEntriesPerBlock = MAX_UNCOMPRESSED_STRING_ENTRIES;
        this.inlineFreqBuf = writeFrequencies ? new int[V10PostingsWriter.MAX_INLINE_ROWS + 1] : null;
        this.maxAuxMemoryBytes = 0L;
        this.auxEnabled = false;
        this.auxBaseGroup = 0;
        this.auxFanout = DEFAULT_AUX_FANOUT;
        this.auxMinBlocks = Integer.MAX_VALUE;

        this.termsWriter = new V10PageCursor.PageAwareOutput(wordsOutput);
        this.termsStartOffset = termsWriter.position();
        this.termsHeaderWritten = true;
        this.blocksStart = termsStartOffset;
        this.lastBlockStart = termsStartOffset;
        this.postingsWriter = V10PostingsWriter.forOutputs(postingsOutput, positionsOutputProvider, writeFrequencies);
        this.postingsStartOffset = postingsWriter.getStartOffset();
        this.stringBlock = new V10StringLeafBlock.Builder();
        this.numericBlock = null;
        this.sectionB = new V10SectionB.Builder(writeFrequencies);
        this.blockCompressor = null;
        this.filterBuilder = null;
    }

    public V10DictionaryWriter(V10IndexOutputs outputs,
                               boolean isNumeric,
                               boolean writeFrequencies,
                               int fixedValueLength,
                               @Nullable CompressionParams compression,
                               int auxMinBlocks,
                               long expectedTermCount,
                               long maxAuxMemoryBytes) throws IOException
    {
        IndexComponents.ForWrite components = outputs.components();
        this.version = outputs.version();
        this.standaloneOutputs = false;
        this.isNumeric = isNumeric;
        this.writeFrequencies = !isNumeric && writeFrequencies;
        this.fixedValueLength = isNumeric ? fixedValueLength : 0;
        this.compression = (compression != null && compression.isEnabled()) ? compression : null;
        if (this.compression != null)
        {
            this.targetBlockBytes = this.compression.chunkLength();
            this.maxEntriesPerBlock = V10BlockCodec.MAX_ENTRIES_PER_BLOCK;
        }
        else if (!isNumeric)
        {
            this.targetBlockBytes = DEFAULT_UNCOMPRESSED_STRING_BLOCK_BYTES;
            this.maxEntriesPerBlock = MAX_UNCOMPRESSED_STRING_ENTRIES;
        }
        else
        {
            this.targetBlockBytes = DEFAULT_TARGET_BLOCK_BYTES;
            this.maxEntriesPerBlock = V10BlockCodec.MAX_ENTRIES_PER_BLOCK;
        }
        this.inlineFreqBuf = this.writeFrequencies ? new int[V10PostingsWriter.MAX_INLINE_ROWS + 1] : null;
        this.defaultWritePositions = this.writeFrequencies && components.context() != null && components.context().hasPositions();
        this.maxAuxMemoryBytes = Math.max(0L, maxAuxMemoryBytes);
        this.auxEnabled = isNumeric && auxMinBlocks != Integer.MAX_VALUE && this.maxAuxMemoryBytes > 0L;
        this.auxBaseGroup = this.auxEnabled ? Math.min(DEFAULT_AUX_BASE_GROUP, Math.max(8, auxMinBlocks)) : 0;
        this.auxFanout = DEFAULT_AUX_FANOUT;
        this.auxMinBlocks = this.auxEnabled ? Math.max(auxBaseGroup, auxMinBlocks) : Integer.MAX_VALUE;

        this.termsWriter = outputs.termsOutput();
        this.termsStartOffset = termsWriter.position();
        assert (termsStartOffset & PageChecksums.PAGE_MASK) == 0L : "Unaligned terms segment start: " + termsStartOffset;
        this.blocksStart = termsStartOffset;
        this.lastBlockStart = termsStartOffset;

        V10PostingsWriter pw = null;
        IndexCompressionOptions.BlockCompressor bc = null;
        try
        {
            pw = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, version, this.writeFrequencies);
            this.postingsStartOffset = pw.getStartOffset();

            this.stringBlock = isNumeric ? null : new V10StringLeafBlock.Builder();
            this.numericBlock = isNumeric ? new V10NumericLeafBlock.Builder(fixedValueLength) : null;
            this.sectionB = new V10SectionB.Builder(this.writeFrequencies);
            bc = this.compression != null
                 ? new IndexCompressionOptions.BlockCompressor(this.compression, targetBlockBytes)
                 : null;

            if (!isNumeric && expectedTermCount > 0L)
            {
                long clamped = Math.min(expectedTermCount, V10SegmentFilter.MAX_TERMS_FOR_FILTER);
                if (V10SegmentFilter.blockCountFor(clamped) > 0)
                    this.filterBuilder = new V10SegmentFilter.Builder(clamped);
            }

            if (this.auxEnabled)
            {
                this.deferredLevel0 = new ArrayList<>(4);
                this.parentAccumulators = new ArrayList<>(4);
                this.levelGroupCounts = new int[16];
                this.auxLevels = new ArrayList<>(4);
                this.auxGroupEndOffsets = new long[16];
            }
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, bc, pw);
            throw t;
        }
        this.postingsWriter = pw;
        this.blockCompressor = bc;
    }

    public void setPresentRows(BitSet rows)
    {
        this.presentRows = rows;
    }

    public void setTruncatedRows(@Nullable BitSet rows, int prefixBytes)
    {
        if (rows != null && !rows.isEmpty())
        {
            if (prefixBytes <= 0)
                throw new IllegalArgumentException("truncated prefixBytes must be positive, got " + prefixBytes);
            this.truncatedRows = rows;
            this.truncatedPrefixBytes = prefixBytes;
        }
        else
        {
            this.truncatedRows = null;
            this.truncatedPrefixBytes = 0;
        }
    }

    public long getPostingCount()
    {
        return postingCount;
    }

    public void setMaxInlineRows(int maxInlineRows)
    {
        if (termCount > 0L || termActive)
            throw new IllegalStateException("maxInlineRows must be configured before adding terms");
        if (maxInlineRows < 0 || maxInlineRows > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new IllegalArgumentException("maxInlineRows out of range [0, " + V10PostingsWriter.MAX_INLINE_ROWS + "]: " + maxInlineRows);
        this.maxInlineRows = maxInlineRows;
    }

    public int maxInlineRows()
    {
        return maxInlineRows;
    }

    public void setDocLengths(@Nullable Int2IntHashMap docLengths)
    {
        postingsWriter.setDocLengths(docLengths);
    }

    public void setEncodedDocLengths(@Nullable byte[] denseNorms)
    {
        postingsWriter.setEncodedDocLengths(denseNorms);
    }

    public void setEncodedDocLengths(@Nullable byte[] denseNorms, int length)
    {
        postingsWriter.setEncodedDocLengths(denseNorms, length);
    }

    /**
     * Returns the end offset in {@code POSTING_LISTS} of the most recently finished external list
     * (including numeric auxiliary lists), or {@code -1} if no external list has been written yet.
     * Singleton and inline terms leave this offset unchanged.
     */
    public long lastListEndOffset()
    {
        return postingsWriter.lastListEndOffset();
    }

    /**
     * Adds one strictly ascending term slice with strictly ascending row IDs and optional BM25 frequencies.
     * If an {@link IOException} is thrown mid-term, the writer must be closed and discarded.
     */
    public void addTerm(byte[] termBytes, int termOff, int termLen, int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        checkNotFailed();
        validateRowSlice(rowIds, freqs, 0, count, -1);
        startTerm(termBytes, termOff, termLen, false);
        addTermRows(rowIds, freqs, 0, count);
        finishTerm();
    }

    /**
     * Adds one strictly ascending term slice with strictly ascending row IDs, term frequencies, and
     * pre-encoded LEB128 position slices in {@code posBytes[posOffsets[i] .. posOffsets[i] + posLengths[i])}.
     * If an {@link IOException} is thrown mid-term, the writer must be closed and discarded.
     */
    public void addTerm(byte[] termBytes,
                        int termOff,
                        int termLen,
                        int[] rowIds,
                        int[] freqs,
                        int count,
                        byte[] posBytes,
                        int[] posOffsets,
                        int[] posLengths) throws IOException
    {
        checkNotFailed();
        validateRowWithPositionsSlice(rowIds, freqs, 0, count, -1, posBytes, posOffsets, posLengths);
        startTerm(termBytes, termOff, termLen, true);
        addTermRowsWithPositions(rowIds, freqs, 0, count, posBytes, posOffsets, posLengths);
        finishTerm();
    }

    private void resetInlinePosBuf()
    {
        if (inlinePosBuf.getData().length > INLINE_POS_BUF_TRIM_BYTES)
            inlinePosBuf = new DataOutputBuffer(INLINE_POS_BUF_INIT_BYTES);
        else
            inlinePosBuf.clear();
    }

    private void checkNotFailed()
    {
        if (failed)
            throw new IllegalStateException("V10DictionaryWriter is in a failed state after an earlier error");
    }

    /**
     * Begins a strictly ascending term whose sorted row IDs will be supplied in one or more chunks via
     * {@link #addTermRows(int[], int[], int, int)} or {@link #addTermRowsWithPositions} and finalized with
     * {@link #finishTerm()}. If an {@link IOException} is thrown mid-term, the writer must be closed and discarded.
     */
    public void startTerm(byte[] termBytes, int termOff, int termLen)
    {
        startTerm(termBytes, termOff, termLen, false);
    }

    public void startTerm(byte[] termBytes, int termOff, int termLen, boolean hasPositions)
    {
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("A term is already active; call finishTerm() before starting another");
        if (termOff < 0 || termLen < 0 || termOff > termBytes.length - termLen)
            throw new IllegalArgumentException("Invalid term slice [" + termOff + ", " + termLen + ") for length " + termBytes.length);
        if (isNumeric && termLen != fixedValueLength)
            throw new IllegalArgumentException("Expected fixed numeric length " + fixedValueLength + ", got " + termLen);
        if (hasPositions && !writeFrequencies)
            throw new IllegalArgumentException("Token positions require term frequencies");

        if (termLen > activeTermBytes.length)
            activeTermBytes = new byte[Math.max(termLen, activeTermBytes.length * 2)];
        System.arraycopy(termBytes, termOff, activeTermBytes, 0, termLen);
        activeTermLen = termLen;
        activeTermHasPositions = hasPositions;
        activeStreamingRow = false;
        activeBufferedRows = 0;
        activePrevRowId = -1;
        activeStreamingExternal = false;
        resetInlinePosBuf();
        termActive = true;
    }

    /**
     * Appends a strictly ascending chunk of row IDs (and optional frequencies) to the active term.
     * Accepts any {@code count >= 0} and buffers up to {@link #maxInlineRows()} rows before
     * transitioning to external streaming.
     */
    public void addTermRows(int[] rowIds, @Nullable int[] freqs, int from, int count) throws IOException
    {
        checkNotFailed();
        if (!termActive)
            throw new IllegalStateException("No active term; call startTerm() first");
        if (activeTermHasPositions)
            throw new IllegalStateException("Term was started with positions; use addTermRowsWithPositions()");
        int prev = validateRowSlice(rowIds, freqs, from, count, activePrevRowId);
        if (count == 0)
            return;

        int end = from + count;
        if (activeStreamingExternal)
        {
            postingsWriter.addRows(rowIds, freqs, from, count);
            if (auxEnabled)
            {
                for (int i = from; i < end; i++)
                    setAuxRow(rowIds[i]);
            }
            activePrevRowId = prev;
            return;
        }

        if (count <= maxInlineRows - activeBufferedRows)
        {
            for (int i = from; i < end; i++)
            {
                inlineRowBuf[activeBufferedRows] = rowIds[i];
                if (writeFrequencies)
                    inlineFreqBuf[activeBufferedRows] = (freqs != null) ? freqs[i] : 1;
                activeBufferedRows++;
            }
            activePrevRowId = prev;
            return;
        }

        transitionActiveTermToExternal();
        postingsWriter.addRows(rowIds, freqs, from, count);
        if (auxEnabled)
        {
            for (int i = from; i < end; i++)
                setAuxRow(rowIds[i]);
        }
        activePrevRowId = prev;
    }

    /**
     * Appends a strictly ascending chunk of row IDs, frequencies, and pre-encoded LEB128 position slices
     * to the active position-enabled term. Accepts any {@code count >= 0}.
     */
    public void addTermRowsWithPositions(int[] rowIds,
                                         int[] freqs,
                                         int from,
                                         int count,
                                         byte[] posBytes,
                                         int[] posOffsets,
                                         int[] posLengths) throws IOException
    {
        checkNotFailed();
        if (!termActive)
            throw new IllegalStateException("No active term; call startTerm() first");
        if (!activeTermHasPositions)
            throw new IllegalStateException("Term was started without positions; use addTermRows()");
        if (activeStreamingRow)
            throw new IllegalStateException("finishTermRow() must be called before addTermRowsWithPositions()");
        long chunkPosBytes = validateRowWithPositionsSlice(rowIds, freqs, from, count, activePrevRowId,
                                                           posBytes, posOffsets, posLengths);
        if (count == 0)
            return;

        int end = from + count;
        int prev = rowIds[end - 1];
        if (activeStreamingExternal)
        {
            try
            {
                postingsWriter.addCheckedRowsWithPositions(rowIds, freqs, from, count, posBytes, posOffsets, posLengths);
            }
            catch (Throwable t)
            {
                failed = true;
                throw t;
            }
            if (auxEnabled)
            {
                for (int i = from; i < end; i++)
                    setAuxRow(rowIds[i]);
            }
            activePrevRowId = prev;
            return;
        }

        if (count <= maxInlineRows - activeBufferedRows
            && (long) inlinePosBuf.getLength() + chunkPosBytes <= Integer.MAX_VALUE - 8)
        {
            for (int i = from; i < end; i++)
            {
                int idx = activeBufferedRows++;
                inlineRowBuf[idx] = rowIds[i];
                inlineFreqBuf[idx] = freqs[i];
                inlinePosOffsets[idx] = inlinePosBuf.getLength();
                inlinePosLens[idx] = posLengths[i];
                inlinePosBuf.write(posBytes, posOffsets[i], posLengths[i]);
            }
            activePrevRowId = prev;
            return;
        }

        transitionActiveTermToExternal();
        try
        {
            postingsWriter.addCheckedRowsWithPositions(rowIds, freqs, from, count, posBytes, posOffsets, posLengths);
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        if (auxEnabled)
        {
            for (int i = from; i < end; i++)
                setAuxRow(rowIds[i]);
        }
        activePrevRowId = prev;
    }

    /**
     * Begins streaming one huge row whose LEB128 position bytes arrive in multiple chunks via
     * {@link #addTermRowPositions(byte[], int, int)} and finalize with {@link #finishTermRow()}.
     */
    public void startTermRow(int rowId, int freq) throws IOException
    {
        checkNotFailed();
        if (!termActive)
            throw new IllegalStateException("No active term; call startTerm() first");
        if (!activeTermHasPositions)
            throw new IllegalStateException("Term was started without positions");
        if (activeStreamingRow)
            throw new IllegalStateException("A streaming row is already active; call finishTermRow() first");
        if (rowId < 0)
            throw new IllegalArgumentException("Negative rowId: " + rowId);
        if (rowId == Integer.MAX_VALUE)
            throw new IllegalArgumentException("Reserved rowId: " + rowId);
        if (rowId <= activePrevRowId)
            throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + activePrevRowId + ", cur=" + rowId);
        if (freq <= 0)
            throw new IllegalArgumentException("Frequency must be positive: " + freq);

        if (!activeStreamingExternal)
            transitionActiveTermToExternal();
        postingsWriter.startRow(rowId, freq);
        activeStreamingRow = true;
        activePrevRowId = rowId;
    }

    public void addTermRowPositions(byte[] posBytes, int off, int len) throws IOException
    {
        checkNotFailed();
        if (!activeStreamingRow)
            throw new IllegalStateException("No active streaming row; call startTermRow() first");
        try
        {
            postingsWriter.writeRowPositions(posBytes, off, len);
        }
        catch (Throwable t)
        {
            failed = true;
            activeStreamingRow = false;
            throw t;
        }
    }

    public void finishTermRow() throws IOException
    {
        checkNotFailed();
        if (!activeStreamingRow)
            throw new IllegalStateException("No active streaming row; call startTermRow() first");
        activeStreamingRow = false;
        try
        {
            postingsWriter.finishRow();
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        if (auxEnabled)
            setAuxRow(activePrevRowId);
    }

    private void transitionActiveTermToExternal() throws IOException
    {
        if (shouldFlushCurrentBlock(activeTermBytes, 0, activeTermLen, estimateNextExternalBytes()))
            flushCurrentBlock(false);
        recordTermKey(activeTermBytes, 0, activeTermLen);
        postingsWriter.startList(activeTermHasPositions);
        activeStreamingExternal = true;
        int buffered = activeBufferedRows;
        activeBufferedRows = 0;
        if (buffered > 0)
        {
            if (activeTermHasPositions)
            {
                postingsWriter.addCheckedRowsWithPositions(inlineRowBuf, inlineFreqBuf, 0, buffered,
                                                           inlinePosBuf.getData(), inlinePosOffsets, inlinePosLens);
            }
            else
            {
                postingsWriter.addRows(inlineRowBuf, inlineFreqBuf, 0, buffered);
            }
            if (auxEnabled)
            {
                for (int i = 0; i < buffered; i++)
                    setAuxRow(inlineRowBuf[i]);
            }
        }
        resetInlinePosBuf();
    }

    private int validateRowSlice(int[] rowIds, @Nullable int[] freqs, int from, int count, int prev)
    {
        if (from < 0 || count < 0 || from > rowIds.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for rowIds length " + rowIds.length);
        if (writeFrequencies && freqs != null && from > freqs.length - count)
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for freqs length " + freqs.length);
        int end = from + count;
        for (int i = from; i < end; i++)
        {
            int r = rowIds[i];
            if (r < 0)
                throw new IllegalArgumentException("Negative rowId: " + r);
            if (r == Integer.MAX_VALUE)
                throw new IllegalArgumentException("Reserved rowId: " + r);
            if (r <= prev)
                throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prev + ", cur=" + r);
            if (writeFrequencies && freqs != null && freqs[i] <= 0)
                throw new IllegalArgumentException("Non-positive frequency: " + freqs[i]);
            prev = r;
        }
        return prev;
    }

    private long validateRowWithPositionsSlice(int[] rowIds,
                                               int[] freqs,
                                               int from,
                                               int count,
                                               int prev,
                                               byte[] posBytes,
                                               int[] posOffsets,
                                               int[] posLengths)
    {
        if (freqs == null || posBytes == null || posOffsets == null || posLengths == null)
            throw new IllegalArgumentException("Frequencies and position slices are required");
        if (from < 0 || count < 0 || from > rowIds.length - count || from > freqs.length - count
            || from > posOffsets.length - count || from > posLengths.length - count)
        {
            throw new IllegalArgumentException("Invalid slice [" + from + ", " + count + ") for row/position arrays");
        }
        int end = from + count;
        long totalPosBytes = 0L;
        for (int i = from; i < end; i++)
        {
            int r = rowIds[i];
            if (r < 0)
                throw new IllegalArgumentException("Negative rowId: " + r);
            if (r == Integer.MAX_VALUE)
                throw new IllegalArgumentException("Reserved rowId: " + r);
            if (r <= prev)
                throw new IllegalArgumentException("Row IDs must be strictly ascending: prev=" + prev + ", cur=" + r);
            V10PositionsCodec.validateSlice(posBytes, posOffsets[i], posLengths[i], freqs[i]);
            totalPosBytes += posLengths[i];
            prev = r;
        }
        return totalPosBytes;
    }

    /**
     * Finalizes the active term started with {@link #startTerm(byte[], int, int, boolean)}.
     */
    public void finishTerm() throws IOException
    {
        checkNotFailed();
        if (!termActive)
            throw new IllegalStateException("No active term; call startTerm() first");
        if (activeStreamingRow)
            throw new IllegalStateException("finishTermRow() must be called before finishTerm()");
        termActive = false;

        if (activeStreamingExternal)
        {
            activeStreamingExternal = false;
            if (postingsWriter.finishList())
            {
                int rowsWritten = postingsWriter.lastRowCount();
                sectionB.addExternalList(postingsWriter.lastBlocksStart(),
                                         postingsWriter.lastFooterOffset(),
                                         rowsWritten,
                                         postingsWriter.lastListHasPositions(),
                                         postingsWriter.lastDirLen());
                postingCount += rowsWritten;
            }
            termCount++;
            return;
        }

        int count = activeBufferedRows;
        activeBufferedRows = 0;
        if (count == 0)
        {
            resetInlinePosBuf();
            return;
        }
        if (activeTermHasPositions)
            addBufferedWithPositions(activeTermBytes, 0, activeTermLen, count);
        else
            addRaw(activeTermBytes, 0, activeTermLen, inlineRowBuf, inlineFreqBuf, count);
    }

    private void addBufferedWithPositions(byte[] termBytes, int termOff, int termLen, int count) throws IOException
    {
        addCheckedWithPositions(termBytes, termOff, termLen, inlineRowBuf, inlineFreqBuf, count,
                                inlinePosBuf.getData(), inlinePosBuf.getLength(), inlinePosOffsets, inlinePosLens);
        resetInlinePosBuf();
    }

    /**
     * Adds one strictly ascending term slice with at most {@link #maxInlineRows()} strictly ascending row IDs, their
     * frequencies, and their pre-encoded LEB128 position slices, which follow each other from the start of
     * {@code posBytes}. The arrays aren't copied, other than by {@link #startTerm} and {@link #addTermRowsWithPositions}.
     */
    public void addRawWithPositions(byte[] termBytes, int termOff, int termLen, int[] rowIds, int[] freqs, int count,
                                    byte[] posBytes, int[] posOffsets, int[] posLengths) throws IOException
    {
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() first");
        if (!writeFrequencies)
            throw new IllegalArgumentException("Token positions require term frequencies");
        if (count == 0)
            return;
        if (count > maxInlineRows)
            throw new IllegalArgumentException("More rows than fit inline: " + count);
        long posLen = validateRowWithPositionsSlice(rowIds, freqs, 0, count, -1, posBytes, posOffsets, posLengths);
        long next = 0L;
        for (int i = 0; i < count; i++)
        {
            if (posOffsets[i] != next)
                throw new IllegalArgumentException("Position slice " + i + " begins at " + posOffsets[i] + " instead of " + next);
            next += posLengths[i];
        }
        addCheckedWithPositions(termBytes, termOff, termLen, rowIds, freqs, count, posBytes, (int) posLen, posOffsets, posLengths);
    }

    private void addCheckedWithPositions(byte[] termBytes, int termOff, int termLen, int[] rowIds, int[] freqs, int count,
                                         byte[] posBytes, int posLen, int[] posOffsets, int[] posLengths) throws IOException
    {
        boolean isSingletonFreq1 = count == 1 && maxInlineRows >= 1 && freqs[0] == 1;
        boolean keepInLeaf = isSingletonFreq1
                             || (count <= maxInlineRows
                                 && V10PostingsWriter.tryEncodeInlineList(inlineScratch, rowIds, freqs, count,
                                                                          writeFrequencies, V10PostingsWriter.MAX_INLINE_BYTES));

        if (keepInLeaf)
        {
            long approxBase = postingsWriter.positionsFilePointer();
            if (isSingletonFreq1)
            {
                int singlePos = V10PositionsCodec.decodeSingleLeb128(posBytes, 0, posLen);
                int basePostingDelta = estimateNextBasePostingBytes(1, rowIds[0], false, 0);
                int trailerDelta = sectionB.estimatedTrailerBytesWithNext(VIntCoding.computeUnsignedVIntSize(singlePos), false, approxBase)
                                   - sectionB.estimatedTrailerBytes(approxBase);
                if (shouldFlushCurrentBlock(termBytes, termOff, termLen, basePostingDelta + trailerDelta))
                    flushCurrentBlock(false);
                recordTermKey(termBytes, termOff, termLen);
                if (auxEnabled)
                    setAuxRow(rowIds[0]);
                sectionB.addSingletonWithPosition(rowIds[0], singlePos);
            }
            else
            {
                int basePostingDelta = estimateNextBasePostingBytes(count, -1, true, inlineScratch.getLength());
                int trailerDelta = sectionB.estimatedTrailerBytesWithNext(VIntCoding.computeUnsignedVIntSize(posLen), true, approxBase)
                                   - sectionB.estimatedTrailerBytes(approxBase);
                if (shouldFlushCurrentBlock(termBytes, termOff, termLen, basePostingDelta + trailerDelta)
                    || (sectionB.count() > 0 && sectionB.leafExtPosBytes() + (long) posLen > MAX_BUFFERED_LEAF_POS_BYTES))
                    flushCurrentBlock(false);
                recordTermKey(termBytes, termOff, termLen);
                if (auxEnabled)
                {
                    for (int i = 0; i < count; i++)
                        setAuxRow(rowIds[i]);
                }
                sectionB.addInlineListWithExternalPositions(inlineScratch.getData(), inlineScratch.getLength(),
                                                            posBytes, 0, posLen);
            }
        }
        else
        {
            if (shouldFlushCurrentBlock(termBytes, termOff, termLen, estimateNextExternalBytes()))
                flushCurrentBlock(false);
            recordTermKey(termBytes, termOff, termLen);
            if (auxEnabled)
            {
                for (int i = 0; i < count; i++)
                    setAuxRow(rowIds[i]);
            }
            postingsWriter.startList(true);
            postingsWriter.addCheckedRowsWithPositions(rowIds, freqs, 0, count, posBytes, posOffsets, posLengths);
            if (postingsWriter.finishList())
            {
                sectionB.addExternalList(postingsWriter.lastBlocksStart(),
                                         postingsWriter.lastFooterOffset(),
                                         postingsWriter.lastRowCount(),
                                         true,
                                         postingsWriter.lastDirLen());
            }
        }

        termCount++;
        postingCount += count;
    }

    /**
     * Adds one strictly ascending term slice with its sorted {@link PostingList}, streaming large
     * posting lists directly to {@code POSTING_LISTS} after buffering at most {@link #maxInlineRows()} rows.
     */
    public void add(byte[] termBytes, int termOff, int termLen, PostingList postings) throws IOException
    {
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() first");
        if (!defaultWritePositions)
        {
            int buffered = 0;
            int rowId;
            while (buffered <= maxInlineRows
                   && (rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
            {
                inlineRowBuf[buffered] = rowId;
                if (writeFrequencies)
                    inlineFreqBuf[buffered] = postings.frequency();
                buffered++;
            }
            if (buffered == 0)
                return;

            if (buffered <= maxInlineRows)
            {
                addRaw(termBytes, termOff, termLen, inlineRowBuf, inlineFreqBuf, buffered);
                return;
            }

            if (shouldFlushCurrentBlock(termBytes, termOff, termLen, estimateNextExternalBytes()))
                flushCurrentBlock(false);

            recordTermKey(termBytes, termOff, termLen);

            postingsWriter.startList(false);
            int totalRows = 0;
            for (int i = 0; i < buffered; i++)
            {
                int r = inlineRowBuf[i];
                postingsWriter.addRow(r, writeFrequencies ? inlineFreqBuf[i] : 1);
                if (auxEnabled)
                    setAuxRow(r);
                totalRows++;
            }
            while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
            {
                postingsWriter.addRow(rowId, writeFrequencies ? postings.frequency() : 1);
                if (auxEnabled)
                    setAuxRow(rowId);
                totalRows++;
            }
            if (postingsWriter.finishList())
            {
                sectionB.addExternalList(postingsWriter.lastBlocksStart(),
                                         postingsWriter.lastFooterOffset(),
                                         postingsWriter.lastRowCount(),
                                         false,
                                         postingsWriter.lastDirLen());
            }

            termCount++;
            postingCount += totalRows;
            return;
        }

        // Position-enabled PostingList streaming path
        resetInlinePosBuf();
        int buffered = 0;
        boolean overflowed = false;
        int overflowRowId = -1;
        int overflowFreq = 0;
        int[] overflowPositions = null;
        int rowId;
        while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
        {
            int freq = postings.frequency();
            int[] pos = postings.positions();
            if (pos == null || freq <= 0 || pos.length != freq)
            {
                failed = true;
                throw new IllegalArgumentException("Position count mismatch for row " + rowId
                                                   + ": freq=" + freq
                                                   + ", positions=" + (pos == null ? "null" : pos.length));
            }
            if (rowId < 0 || buffered > 0 && rowId <= inlineRowBuf[buffered - 1])
            {
                failed = true;
                throw new IllegalArgumentException("Row IDs must be non-negative and strictly ascending, got " + rowId);
            }
            if (buffered >= maxInlineRows || (long) inlinePosBuf.getLength() + freq > Integer.MAX_VALUE - 8)
            {
                overflowed = true;
                overflowRowId = rowId;
                overflowFreq = freq;
                overflowPositions = pos;
                break;
            }
            posEncodeScratch.clear();
            int encodedLen = V10PositionsCodec.encodePositions(pos, 0, freq, posEncodeScratch);
            if ((long) inlinePosBuf.getLength() + encodedLen <= Integer.MAX_VALUE - 8)
            {
                inlineRowBuf[buffered] = rowId;
                inlineFreqBuf[buffered] = freq;
                inlinePosOffsets[buffered] = inlinePosBuf.getLength();
                inlinePosLens[buffered] = encodedLen;
                inlinePosBuf.write(posEncodeScratch.getData(), 0, encodedLen);
                buffered++;
            }
            else
            {
                overflowed = true;
                overflowRowId = rowId;
                overflowFreq = freq;
                overflowPositions = pos;
                break;
            }
        }
        if (buffered == 0 && !overflowed)
            return;

        if (!overflowed)
        {
            addBufferedWithPositions(termBytes, termOff, termLen, buffered);
            return;
        }

        if (shouldFlushCurrentBlock(termBytes, termOff, termLen, estimateNextExternalBytes()))
            flushCurrentBlock(false);
        recordTermKey(termBytes, termOff, termLen);

        postingsWriter.startList(true);
        int totalRows = 0;
        try
        {
            if (buffered > 0)
            {
                postingsWriter.addCheckedRowsWithPositions(inlineRowBuf, inlineFreqBuf, 0, buffered,
                                                           inlinePosBuf.getData(), inlinePosOffsets, inlinePosLens);
                if (auxEnabled)
                {
                    for (int i = 0; i < buffered; i++)
                        setAuxRow(inlineRowBuf[i]);
                }
                totalRows += buffered;
            }
            resetInlinePosBuf();

            postingsWriter.addRow(overflowRowId, overflowFreq, overflowPositions);
            if (auxEnabled)
                setAuxRow(overflowRowId);
            totalRows++;

            while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
            {
                int freq = postings.frequency();
                int[] pos = postings.positions();
                postingsWriter.addRow(rowId, freq, pos);
                if (auxEnabled)
                    setAuxRow(rowId);
                totalRows++;
            }
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        if (postingsWriter.finishList())
        {
            sectionB.addExternalList(postingsWriter.lastBlocksStart(),
                                     postingsWriter.lastFooterOffset(),
                                     postingsWriter.lastRowCount(),
                                     true,
                                     postingsWriter.lastDirLen());
        }
        termCount++;
        postingCount += totalRows;
    }

    /**
     * Adds one strictly ascending term slice with strictly ascending row IDs (and optional BM25 frequencies).
     */
    public void addRaw(byte[] termBytes, int termOff, int termLen, int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() first");
        if (count == 0)
            return;

        int singletonRow = (count == 1 && maxInlineRows >= 1) ? rowIds[0] : -1;
        boolean singletonFreqGt1 = count == 1 && maxInlineRows >= 1 && writeFrequencies && freqs != null && freqs[0] > 1;
        if (!hasRoomForAnyTerm(termLen)
            && shouldFlushCurrentBlock(termBytes, termOff, termLen, estimateNextPostingBytes(count, singletonRow, singletonFreqGt1)))
            flushCurrentBlock(false);

        recordTermKey(termBytes, termOff, termLen);
        addPostingsToCurrentTerm(rowIds, freqs, count);
    }

    /**
     * Adds a strictly ascending 4-byte unsigned numeric key directly without byte-array staging.
     */
    public void addRawInt4(int unsignedKey, int[] rowIds, int count) throws IOException
    {
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() first");
        if (count == 0)
            return;
        int singletonRow = (count == 1 && maxInlineRows >= 1) ? rowIds[0] : -1;
        if (shouldFlushNumericBlock(estimateNextPostingBytes(count, singletonRow, false)))
            flushCurrentBlock(false);
        numericBlock.addInt4(unsignedKey);
        addPostingsToCurrentTerm(rowIds, null, count);
    }

    /**
     * Adds a strictly ascending 8-byte unsigned numeric key directly without byte-array staging.
     */
    public void addRawInt8(long unsignedKey, int[] rowIds, int count) throws IOException
    {
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() first");
        if (count == 0)
            return;
        int singletonRow = (count == 1 && maxInlineRows >= 1) ? rowIds[0] : -1;
        if (shouldFlushNumericBlock(estimateNextPostingBytes(count, singletonRow, false)))
            flushCurrentBlock(false);
        numericBlock.addInt8(unsignedKey);
        addPostingsToCurrentTerm(rowIds, null, count);
    }

    private void addPostingsToCurrentTerm(int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        if (auxEnabled)
        {
            for (int i = 0; i < count; i++)
                setAuxRow(rowIds[i]);
        }

        if (count == 1 && maxInlineRows >= 1)
        {
            int f = (writeFrequencies && freqs != null) ? freqs[0] : 1;
            sectionB.addSingleton(rowIds[0], f);
        }
        else if (count <= maxInlineRows
                 && V10PostingsWriter.tryEncodeInlineList(inlineScratch, rowIds, freqs, count, writeFrequencies, V10PostingsWriter.MAX_INLINE_BYTES))
        {
            sectionB.addInlineList(inlineScratch.getData(), inlineScratch.getLength());
        }
        else if (postingsWriter.write(rowIds, freqs, count))
        {
            sectionB.addExternalList(postingsWriter.lastBlocksStart(),
                                     postingsWriter.lastFooterOffset(),
                                     postingsWriter.lastRowCount(),
                                     false,
                                     postingsWriter.lastDirLen());
        }

        termCount++;
        postingCount += count;
    }

    private void recordTermKey(byte[] termBytes, int termOff, int termLen) throws IOException
    {
        if (isNumeric)
        {
            numericBlock.addValue(termBytes, termOff);
            return;
        }

        stringBlock.addTerm(termBytes, termOff, termLen);
        if (filterBuilder != null)
            filterBuilder.add(V10SegmentFilter.hash64(termBytes, termOff, termLen));
    }

    private int estimateNextExternalBytes()
    {
        return estimateNextBasePostingBytes(maxInlineRows + 1, -1, false, -1);
    }

    private int estimateNextPostingBytes(int count, int singletonRowId, boolean singletonFreqGt1)
    {
        return estimateNextBasePostingBytes(count, singletonRowId, singletonFreqGt1, -1);
    }

    private int estimateNextBasePostingBytes(int count, int singletonRowId, boolean singletonFreqGt1, int exactInlineBytes)
    {
        int entries = sectionB.count();
        int curEst = sectionB.estimatedBaseBytes();
        int curWidth = sectionB.currentSlotWidth();
        if (count == 1 && maxInlineRows >= 1 && !singletonFreqGt1)
        {
            if (sectionB.isAllSingletons())
            {
                int nextEntries = entries + 1;
                int nextMin = entries == 0 ? singletonRowId : Math.min(sectionB.minSingletonRow(), singletonRowId);
                int nextMax = entries == 0 ? singletonRowId : Math.max(sectionB.maxSlot(), singletonRowId);
                int rawBytes = nextEntries * V10SectionB.rowIdWidth(nextMax);
                int est = nextEntries >= 2
                          ? Math.min(rawBytes, V10SectionB.deltaBitPackedBytes(nextEntries, V10SectionB.deltaBitWidth(nextMin, nextMax)))
                          : rawBytes;
                return Math.max(0, est - curEst);
            }
            int nextWidth = singletonRowId >= 0 ? Math.max(curWidth, V10SectionB.rowIdWidth(singletonRowId)) : Math.max(curWidth, Integer.BYTES);
            int nextEst = V10SectionB.packedTagBytes(entries + 1) + (entries + 1) * nextWidth
                          + Integer.BYTES + sectionB.extCount() * V10SectionB.EXT_ENTRY_BYTES + sectionB.inlinePoolLength();
            return Math.max(0, nextEst - curEst);
        }

        boolean maybeInline = exactInlineBytes >= 0 || count <= maxInlineRows;
        int nextSlotVal = maybeInline ? sectionB.inlinePoolLength() : sectionB.extCount();
        int nextWidth = Math.max(curWidth, V10SectionB.rowIdWidth(nextSlotVal));
        int nextExtCount = sectionB.extCount() + (maybeInline ? 0 : 1);
        int payloadCost;
        if (exactInlineBytes >= 0)
            payloadCost = exactInlineBytes;
        else if (maybeInline)
            payloadCost = Math.min(V10PostingsWriter.MAX_INLINE_BYTES, count * (writeFrequencies ? 10 : 5) + 4);
        else
            payloadCost = 0;
        int nextEst = V10SectionB.packedTagBytes(entries + 1) + (entries + 1) * nextWidth
                      + Integer.BYTES + nextExtCount * V10SectionB.EXT_ENTRY_BYTES
                      + sectionB.inlinePoolLength() + payloadCost;
        return Math.max(0, nextEst - curEst);
    }

    private int leafHeaderOverhead()
    {
        return compression != null
               ? V10BlockCodec.COMPACT_COMPRESSED_HEADER_BYTES
               : V10BlockCodec.COMPACT_UNCOMPRESSED_HEADER_BYTES;
    }

    private int leafByteBudget()
    {
        int budget = targetBlockBytes;
        if (compression == null)
        {
            int pageRem = termsWriter.bytesLeftInPage();
            if (pageRem <= targetBlockBytes)
                budget = pageRem;
        }
        return budget;
    }

    private int estimatedSectionABytesWithNext(byte[] nextTerm, int nextTermOff, int nextTermLen)
    {
        if (isNumeric)
            return numericBlock.estimatedSectionABytes() + fixedValueLength;
        return stringBlock.estimatedSectionABytesWithNext(nextTerm, nextTermOff, nextTermLen);
    }

    private boolean shouldFlushNumericBlock(int nextPostingDelta)
    {
        int entries = numericBlock.entryCount();
        if (entries == 0)
            return false;
        if (entries >= maxEntriesPerBlock)
            return true;

        int overhead = leafHeaderOverhead();
        int budget = leafByteBudget();
        int curEst = overhead + numericBlock.estimatedSectionABytes() + sectionB.estimatedBytes();
        if (curEst + fixedValueLength + nextPostingDelta > budget)
            return true;
        if (numericBlock.stageCount() != 0)
            return false;
        int chunksWritten = Math.max(1, entries / V10NumericLeafBlock.CHUNK_SIZE);
        int chunkEst = Math.max(256, (curEst - overhead) / chunksWritten);
        return curEst + chunkEst > budget;
    }

    /**
     * Whether {@link #shouldFlushCurrentBlock} is false for all terms of this length, which takes less than the estimate for
     * one of them.
     */
    private boolean hasRoomForAnyTerm(int termLen)
    {
        return !isNumeric
               && stringBlock.entryCount() < maxEntriesPerBlock
               && leafHeaderOverhead() + stringBlock.maxSectionABytesWithNext(termLen)
                  + sectionB.maxBytesWithNext(postingsWriter.positionsFilePointer()) <= leafByteBudget();
    }

    private boolean shouldFlushCurrentBlock(byte[] nextTerm, int nextTermOff, int nextTermLen, int nextPostingDelta)
    {
        if (isNumeric)
            return shouldFlushNumericBlock(nextPostingDelta);
        int entries = stringBlock.entryCount();
        if (entries == 0)
            return false;
        if (entries >= maxEntriesPerBlock)
            return true;

        int overhead = leafHeaderOverhead();
        int budget = leafByteBudget();
        int est = overhead + stringBlock.estimatedSectionABytesWithNext(nextTerm, nextTermOff, nextTermLen)
                  + sectionB.estimatedBytes(postingsWriter.positionsFilePointer()) + nextPostingDelta;
        return est > budget;
    }

    private void flushCurrentBlock(boolean isFinal) throws IOException
    {
        int entryCount = isNumeric ? numericBlock.entryCount() : stringBlock.entryCount();
        if (entryCount == 0)
            return;

        if (!termsHeaderWritten)
        {
            termsHeaderWritten = true;
            if (termsWriter.position() == 0L)
                SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(termsWriter), version);
            this.blocksStart = termsWriter.position();
            this.lastBlockStart = this.blocksStart;
        }

        byte[] firstKey;
        int firstKeyLen;
        byte[] lastKey;
        int lastKeyOff;
        int lastKeyLen;
        byte[] secAData;
        int secALen;
        int blockFlags = 0;

        if (isNumeric)
        {
            numericBlock.finishSectionA();
            firstKey = numericBlock.firstKey();
            firstKeyLen = fixedValueLength;
            lastKey = numericBlock.lastKey();
            lastKeyOff = 0;
            lastKeyLen = fixedValueLength;
            secAData = numericBlock.secAData();
            secALen = numericBlock.secALength();
        }
        else
        {
            blockFlags |= stringBlock.finishSectionA();
            firstKey = stringBlock.firstKey();
            firstKeyLen = stringBlock.firstKeyLen();
            lastKey = stringBlock.lastKey();
            lastKeyOff = stringBlock.lastKeyOff();
            lastKeyLen = stringBlock.lastKeyLen();
            secAData = stringBlock.secAData();
            secALen = stringBlock.secALength();
        }

        if (sectionB.leafExtPosBytes() > 0)
        {
            long basePosStart = postingsWriter.writeLeafPositions(sectionB.leafExtPosData(), 0, sectionB.leafExtPosBytes());
            sectionB.setLeafBasePosStart(basePosStart);
        }
        else
        {
            sectionB.setLeafBasePosStart(0L);
        }
        sectionBBuf.clear();
        blockFlags |= sectionB.writeTo(sectionBBuf);
        int posSectionLen = sectionB.lastPosSectionLen();

        long blockStartPos = termsWriter.position();
        int prevDelta = prevBlockStartPos < 0L ? 0 : (int) (blockStartPos - prevBlockStartPos);
        if (posSectionLen > 0)
        {
            boolean widePos = V10BlockCodec.needsWideHeader(secALen, secALen, sectionBBuf.getLength() + Short.BYTES, prevDelta);
            if (widePos)
                sectionBBuf.writeInt(posSectionLen);
            else
                sectionBBuf.writeShort(posSectionLen);
        }
        int secBLen = sectionBBuf.getLength();

        boolean padToPage = false;
        if (compression == null && !isFinal)
        {
            boolean wide = V10BlockCodec.needsWideHeader(secALen, secALen, secBLen, prevDelta);
            int exactLen = V10BlockCodec.headerBytes(false, wide) + secALen + secBLen;
            long afterBlock = blockStartPos + exactLen;
            if (PageAware.bytesLeftInPage(afterBlock) < PAGE_PAD_THRESHOLD)
            {
                padToPage = true;
                blockFlags |= V10BlockCodec.FLAG_PAD_TO_PAGE;
            }
        }

        V10BlockCodec.writeBlock(termsWriter,
                                 entryCount,
                                 blockFlags,
                                 secAData,
                                 secALen,
                                 sectionBBuf.getData(),
                                 secBLen,
                                 prevDelta,
                                 blockCompressor,
                                 blockHeaderScratch);
        if (padToPage)
            termsWriter.padToPageBoundary();

        if (numBlocks == blockStartRelOffsets.length)
            blockStartRelOffsets = Arrays.copyOf(blockStartRelOffsets, numBlocks * 2);
        blockStartRelOffsets[numBlocks] = blockStartPos - blocksStart;
        prevBlockStartPos = blockStartPos;
        lastBlockStart = blockStartPos;

        if (numBlocks == 0)
        {
            separators.add(new byte[0]);
        }
        else
        {
            int mismatch = Arrays.mismatch(prevBlockLastKey, 0, prevBlockLastKeyLen, firstKey, 0, firstKeyLen);
            int sepLen = mismatch < 0 ? firstKeyLen : Math.min(firstKeyLen, mismatch + 1);
            separators.add(Arrays.copyOf(firstKey, sepLen));
        }

        if (prevBlockLastKey == null || prevBlockLastKey.length < lastKeyLen)
            prevBlockLastKey = new byte[Math.max(lastKeyLen, 64)];
        System.arraycopy(lastKey, lastKeyOff, prevBlockLastKey, 0, lastKeyLen);
        prevBlockLastKeyLen = lastKeyLen;

        numBlocks++;

        if (auxEnabled)
            onNumericBlockFlushed(termsWriter.position());

        if (isNumeric)
            numericBlock.reset();
        else
            stringBlock.reset();
        sectionB.reset();
    }

    private void setAuxRow(int rowId)
    {
        if (!auxEnabled || currentLevel0Group == 0)
            return;
        if (activeLevel0 == null)
        {
            V10RowIdSet set = new V10RowIdSet(true);
            auxMemoryBytes += set.memoryBytes();
            if (auxMemoryBytes > maxAuxMemoryBytes)
            {
                disableAuxPyramid();
                return;
            }
            activeLevel0 = set;
        }
        long before = activeLevel0.memoryBytes();
        if (!activeLevel0.addBudgeted(rowId, maxAuxMemoryBytes - auxMemoryBytes))
        {
            disableAuxPyramid();
            return;
        }
        auxMemoryBytes += activeLevel0.memoryBytes() - before;
    }

    private void disableAuxPyramid()
    {
        auxEnabled = false;
        auxActivated = false;
        activeLevel0 = null;
        pendingLevel0 = null;
        deferredLevel0 = null;
        parentAccumulators = null;
        levelGroupCounts = null;
        auxLevels = null;
        auxGroupEndOffsets = null;
        auxGroupEndCount = 0;
        auxGroupBlockCount = 0;
        auxMemoryBytes = 0L;
    }

    private void onNumericBlockFlushed(long afterBlockFilePos) throws IOException
    {
        if (!auxEnabled)
            return;

        // A new leaf block now exists strictly after any completed pendingLevel0 group, making it reachable.
        if (pendingLevel0 != null)
        {
            V10RowIdSet ready = pendingLevel0;
            pendingLevel0 = null;
            publishReachableLevel0(ready);
            if (!auxEnabled)
                return;
        }
        else if (!auxActivated && numBlocks > auxMinBlocks && !deferredLevel0.isEmpty())
        {
            activateDeferredLevel0();
            if (!auxEnabled)
                return;
        }

        auxGroupBlockCount++;
        if (auxGroupBlockCount < auxBaseGroup)
            return;
        auxGroupBlockCount = 0;

        if (auxGroupEndCount == auxGroupEndOffsets.length)
            auxGroupEndOffsets = Arrays.copyOf(auxGroupEndOffsets, auxGroupEndCount * 2);
        auxGroupEndOffsets[auxGroupEndCount++] = afterBlockFilePos;

        int completedGroup = currentLevel0Group++;
        if (completedGroup == 0)
            return;

        // Defer publishing until a subsequent leaf block is flushed so trailing unreachable groups are never written.
        pendingLevel0 = activeLevel0;
        activeLevel0 = null;
    }

    private void activateDeferredLevel0() throws IOException
    {
        auxActivated = true;
        for (int i = 0; auxEnabled && i < deferredLevel0.size(); i++)
        {
            V10RowIdSet deferred = deferredLevel0.get(i);
            emitPyramidGroup(0, deferred);
            if (auxEnabled)
                auxMemoryBytes -= deferred.memoryBytes();
        }
        if (deferredLevel0 != null)
            deferredLevel0.clear();
    }

    private void publishReachableLevel0(V10RowIdSet ready) throws IOException
    {
        if (!auxActivated && numBlocks > auxMinBlocks)
            activateDeferredLevel0();
        if (!auxEnabled)
            return;

        if (auxActivated)
        {
            emitPyramidGroup(0, ready);
            if (auxEnabled)
            {
                auxMemoryBytes -= ready.memoryBytes();
                if (activeLevel0 == null)
                {
                    ready.resetForReuse();
                    auxMemoryBytes += ready.memoryBytes();
                    if (auxMemoryBytes > maxAuxMemoryBytes)
                        disableAuxPyramid();
                    else
                        activeLevel0 = ready;
                }
            }
        }
        else
        {
            deferredLevel0.add(ready);
        }
    }

    private void emitPyramidGroup(int level, V10RowIdSet groupSet) throws IOException
    {
        if (!auxEnabled)
            return;
        while (auxLevels.size() <= level)
            auxLevels.add(new AuxLevelList());

        groupSet.compactSparse();
        long start = -1L;
        long footer = -1L;
        int count = 0;
        int dirLen = 0;
        if (groupSet.writeTo(postingsWriter))
        {
            start = postingsWriter.lastBlocksStart();
            footer = postingsWriter.lastFooterOffset();
            count = postingsWriter.lastRowCount();
            dirLen = postingsWriter.lastDirLen();
        }
        // Emitted groups at every level start at group ordinal 1 (group 0 is unreachable and omitted).
        int groupOrdinal = auxLevels.get(level).size() + 1;
        auxLevels.get(level).add(start, footer, count, dirLen);

        // Parent group 0 ([0..span_{L+1})) is unreachable, so only cascade groups whose parent ordinal >= 1.
        int parentLevel = level + 1;
        if (groupOrdinal < auxFanout || parentLevel >= levelGroupCounts.length)
            return;

        int parentIdx = parentLevel - 1;
        while (parentAccumulators.size() <= parentIdx)
            parentAccumulators.add(null);

        V10RowIdSet parentSet = parentAccumulators.get(parentIdx);
        if (parentSet == null)
        {
            parentSet = new V10RowIdSet(true);
            auxMemoryBytes += parentSet.memoryBytes();
            if (auxMemoryBytes > maxAuxMemoryBytes)
            {
                disableAuxPyramid();
                return;
            }
            parentAccumulators.set(parentIdx, parentSet);
        }

        if (!groupSet.isEmpty())
        {
            long before = parentSet.memoryBytes();
            if (!parentSet.mergeFromBudgeted(groupSet, maxAuxMemoryBytes - auxMemoryBytes))
            {
                disableAuxPyramid();
                return;
            }
            auxMemoryBytes += parentSet.memoryBytes() - before;
        }

        levelGroupCounts[parentLevel]++;
        if (levelGroupCounts[parentLevel] == auxFanout)
        {
            levelGroupCounts[parentLevel] = 0;
            emitPyramidGroup(parentLevel, parentSet);
            if (auxEnabled)
            {
                long before = parentSet.memoryBytes();
                parentSet.resetForReuse();
                auxMemoryBytes += parentSet.memoryBytes() - before;
            }
        }
    }

    private static final class AuxLevelList
    {
        long[] starts = new long[16];
        long[] footers = new long[16];
        int[] counts = new int[16];
        int[] dirLens = new int[16];
        int size = 0;

        int size()
        {
            return size;
        }

        void add(long start, long footer, int count, int dirLen)
        {
            if (size == starts.length)
            {
                int next = starts.length * 2;
                starts = Arrays.copyOf(starts, next);
                footers = Arrays.copyOf(footers, next);
                counts = Arrays.copyOf(counts, next);
                dirLens = Arrays.copyOf(dirLens, next);
            }
            starts[size] = start;
            footers[size] = footer;
            counts[size] = count;
            dirLens[size] = dirLen;
            size++;
        }
    }

    private void alignTerms(int align) throws IOException
    {
        if (termsWriter instanceof PageChecksums.Output)
            ((PageChecksums.Output) termsWriter).alignInPage(align);
        else
            ((V10PageCursor.PageAwareOutput) termsWriter).alignInPage(align);
    }

    /**
     * Flushes the final leaf block for a standalone writer without writing a separate upper trie.
     */
    public StandaloneResult finishBlocks() throws IOException
    {
        return finishBlocks(null);
    }

    /**
     * Flushes the final leaf block for a standalone writer and, when {@code treeOutput} is non-null and
     * more than one leaf block was written, writes the page-aligned separator upper trie with absolute
     * block start offsets into {@code treeOutput}. Leaves caller-owned outputs open and unpadded.
     */
    public StandaloneResult finishBlocks(@Nullable IndexOutput treeOutput) throws IOException
    {
        if (!standaloneOutputs)
            throw new IllegalStateException("Use complete() on a V10IndexOutputs-backed V10DictionaryWriter");
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() before finishBlocks()");
        flushCurrentBlock(true);

        long blocksEnd = termsWriter.position();
        long trieRoot = -1L;
        if (treeOutput != null && numBlocks > 1)
        {
            long[] blockStarts = new long[numBlocks];
            for (int i = 0; i < numBlocks; i++)
                blockStarts[i] = blocksStart + blockStartRelOffsets[i];
            trieRoot = V10UpperTrie.write(treeOutput, separators, blockStarts, numBlocks);
        }

        long postingsLength = postingsWriter.getFilePointer() - postingsStartOffset;
        boolean hasExtPos = postingsWriter.hasWrittenPositions();
        long posStart = hasExtPos ? postingsWriter.positionsStartOffset() : -1L;
        long posLength = hasExtPos ? postingsWriter.positionsFilePointer() - posStart : 0L;
        return new StandaloneResult(blocksStart,
                                    blocksEnd,
                                    lastBlockStart,
                                    trieRoot,
                                    numBlocks,
                                    termCount,
                                    postingCount,
                                    postingsStartOffset,
                                    postingsLength,
                                    hasExtPos,
                                    posStart,
                                    posLength);
    }

    /**
     * Completes the segment, writes the optional aux pyramid directory, 4 KiB page-aligned upper trie,
     * and 64-byte aligned foldable Bloom filter, and pads both segment tails to a 4 KiB page boundary.
     */
    public SegmentMetadata.ComponentMetadataMap complete() throws IOException
    {
        if (standaloneOutputs)
            throw new IllegalStateException("Use finishBlocks() on a standalone V10DictionaryWriter");
        checkNotFailed();
        if (termActive)
            throw new IllegalStateException("Active term must be finished with finishTerm() before complete()");
        flushCurrentBlock(true);

        if (numBlocks == 0)
        {
            postingsWriter.complete();
            termsWriter.padToPageBoundary();
            return new SegmentMetadata.ComponentMetadataMap();
        }

        long blocksEnd = termsWriter.position();

        // 1. Write page-aware aux pyramid directory (numerics only, when at least one reachable group emitted).
        long auxDirStart = 0L;
        boolean hasAux = false;
        if (isNumeric && auxActivated && auxLevels != null && !auxLevels.isEmpty())
        {
            int validLevels = 0;
            for (int l = 0; l < auxLevels.size(); l++)
            {
                if (auxLevels.get(l).size() > 0)
                    validLevels = l + 1;
                else
                    break;
            }
            if (validLevels > 0)
            {
                hasAux = true;
                if (termsWriter.bytesLeftInPage() < Long.BYTES)
                    termsWriter.padToPageBoundary();
                auxDirStart = termsWriter.position();
                termsWriter.writeByte(validLevels);
                termsWriter.writeShort(auxBaseGroup);
                termsWriter.writeByte(auxFanout);
                termsWriter.writeInt(auxGroupEndCount);
                alignTerms(Long.BYTES);
                for (int i = 0; i < auxGroupEndCount; i++)
                    termsWriter.writeLong(auxGroupEndOffsets[i]);
                for (int l = 0; l < validLevels; l++)
                {
                    AuxLevelList nodes = auxLevels.get(l);
                    alignTerms(Integer.BYTES);
                    termsWriter.writeInt(nodes.size());
                    for (int i = 0; i < nodes.size(); i++)
                    {
                        termsWriter.writeLong(nodes.starts[i]);
                        termsWriter.writeLong(nodes.footers[i]);
                        termsWriter.writeInt(nodes.counts[i]);
                        termsWriter.writeInt(nodes.dirLens[i]);
                    }
                }
            }
        }

        // 2. Write 4 KiB page-aligned upper trie via IncrementalTrieWriterPageAware.
        long trieRoot = -1L;
        if (numBlocks > 1)
            trieRoot = V10UpperTrie.write(termsWriter, separators, blockStartRelOffsets, numBlocks, hasAux);

        // 3. Write 64-byte aligned split-block Bloom filter packed 64 blocks/page (only when numBlocks >= 4).
        long filterStart = 0L;
        int filterBlockCount = 0;
        if (!isNumeric && numBlocks >= V10SegmentFilter.MIN_BLOCKS_FOR_FILTER && filterBuilder != null)
        {
            filterBuilder.foldTo(termCount);
            if (filterBuilder.blockCount() > 0)
            {
                int blocks = filterBuilder.blockCount();
                int alignPad = (int) ((FILTER_ALIGNMENT - (termsWriter.position() & (FILTER_ALIGNMENT - 1L))) & (FILTER_ALIGNMENT - 1L));
                if (blocks > V10SegmentFilter.BLOCKS_PER_PAGE
                    || alignPad + (long) blocks * V10SegmentFilter.BLOCK_BYTES > termsWriter.bytesLeftInPage())
                {
                    termsWriter.padToPageBoundary();
                }
                else if (alignPad > 0)
                {
                    termsWriter.write(ZERO_PAD, 0, alignPad);
                }
                filterStart = termsWriter.position();
                filterBlockCount = filterBuilder.writeTo(termsWriter);
            }
        }
        filterBuilder = null;

        long dataEnd = termsWriter.position();
        termsWriter.padToPageBoundary();
        int metaTruncPrefixBytes = 0;
        long truncRowsStart = -1L;
        long truncRowsFooter = -1L;
        int truncRowsCount = 0;
        int truncRowsDirLen = 0;
        boolean truncRowsHasFreqs = false;
        if (truncatedRows != null && !truncatedRows.isEmpty() && postingsWriter.writeBitSet(truncatedRows))
        {
            metaTruncPrefixBytes = truncatedPrefixBytes;
            truncRowsStart = postingsWriter.lastBlocksStart();
            truncRowsFooter = postingsWriter.lastFooterOffset();
            truncRowsCount = postingsWriter.lastRowCount();
            truncRowsDirLen = postingsWriter.lastDirLen();
            truncRowsHasFreqs = writeFrequencies;
        }
        long presentRoot = postingsWriter.writePresentRows(presentRows);
        postingsWriter.complete();

        long termsLength = termsWriter.position() - termsStartOffset;
        long postingsLength = postingsWriter.getFilePointer() - postingsStartOffset;
        boolean hasExternalPositions = postingsWriter.hasWrittenPositions();

        V10SegmentMeta meta = new V10SegmentMeta(isNumeric, fixedValueLength, blocksStart, blocksEnd, lastBlockStart,
                                                 trieRoot, filterStart, filterBlockCount, auxDirStart, dataEnd,
                                                 numBlocks, termCount, postingCount, hasExternalPositions,
                                                 metaTruncPrefixBytes, truncRowsStart, truncRowsFooter,
                                                 truncRowsCount, truncRowsDirLen, truncRowsHasFreqs, compression);
        Map<String, String> attrs = meta.toAttributes();

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        metadataMap.put(IndexComponentType.POSTING_LISTS, presentRoot, postingsStartOffset, postingsLength, Collections.emptyMap());
        if (hasExternalPositions)
        {
            long posStart = postingsWriter.positionsStartOffset();
            long posLength = postingsWriter.positionsFilePointer() - posStart;
            metadataMap.put(IndexComponentType.POSTING_POSITIONS, -1L, posStart, posLength, Collections.emptyMap());
        }
        metadataMap.put(IndexComponentType.TERMS_DATA, blocksStart, termsStartOffset, termsLength, attrs);
        return metadataMap;
    }

    @Override
    public void close() throws IOException
    {
        Throwable fail = Throwables.close(null, sectionBBuf, inlineScratch, inlinePosBuf, posEncodeScratch, blockCompressor, postingsWriter);
        Throwables.maybeFail(fail, IOException.class);
    }
}
