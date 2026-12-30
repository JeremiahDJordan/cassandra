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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.MAX_COARSE_LEVELS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT_MASK;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT_SHIFT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BLOCK_TAIL_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BP128_SIZE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_HAS_IMPACTS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_HAS_MULTI_LEVEL;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_HAS_POSITIONS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_WIDE_OFFSETS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_ALL_ONE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_CONSTANT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_PFOR128;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_PFOR128_MIN1;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_ALL_ONE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_RAW_BYTE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_SPARSE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_VINT;

/**
 * Posting list readers for SAI format JA: tiny singleton, compact inline array, bitset-backed wide
 * range, and lazy streaming external PFOR-128 posting lists with optional lazy LEB128 positions
 * streamed directly from the separate {@code POSTING_POSITIONS} component.
 */
@NotThreadSafe
public final class V10PostingList implements PostingList
{
    private static final int FREQ_STATE_UNLOADED = 0;
    private static final int FREQ_STATE_CONSTANT = 1;
    private static final int FREQ_STATE_ARRAY = 2;

    /** Direct indexed access to in-memory singleton and inline posting lists. */
    public interface InMemoryView
    {
        int count();

        int rowAt(int idx);

        int freqAt(int idx);

        void reset();
    }

    private static final int UNKNOWN_DIR_LEN = -1;

    @Nullable
    private final FileHandle postingsFile;
    @Nullable
    private final FileHandle positionsFile;
    @Nullable
    private final String expectedPositionsPath;
    @Nullable
    private final V10RebuffererPageSource source;
    @Nullable
    private final V10PageCursor cursor;
    private final boolean ownsCursor;
    private final String sourcePath;
    @Nullable
    private final QueryEventListener.PostingListEventListener listener;
    private final long blocksStart;
    private final long footerOffset;
    private final int totalCount;
    private final int dirLen;
    private final int blockCount;
    private final boolean isInMemory;
    private final int inlineSingletonPos;
    private boolean inlineSingletonConsumed;
    private final boolean hasFrequenciesOnDisk;
    private final boolean hasPositionsOnDisk;
    private final boolean readFrequencies;
    private final boolean forScan;

    // Lazily parsed factor-8 grouped skip directory on its own cursor
    @Nullable
    private V10RebuffererPageSource dirSource;
    @Nullable
    private V10PageCursor dirCursor;
    private boolean dirLoaded = false;
    private boolean wideDirOffsets;
    private boolean hasImpacts = false;
    private boolean dirHasPositions = false;
    private int coarseLevelCount = 0;
    private int dirGroupCount = 0;
    private int dirGroupDataLen = 0;
    private int lastBlockMaxRowId = -1;
    private long dirGroupMaxRowIdsPos = -1L;
    private long dirGroupFirstBlockRelsPos = -1L;
    private long dirGroupDataOffsetsPos = -1L;
    private long dirGroupDataPos = -1L;
    private long posDirStartPos = -1L;

    // Coarse level (1..MAX_COARSE_LEVELS) metadata (coarseIdx = level - 1; coarseIdx 0 reuses dirGroupMaxRowIdsPos)
    private int[] coarseNodeCounts;
    private int[] coarseImpactByteLens;
    private long[] coarseMaxRowIdsPos;
    private long[] coarseImpactOffsetsPos;
    private long[] coarseImpactDataPos;
    private long[] coarseImpactDataEnd;
    private int[] cachedCoarseNodeIdx;
    private int[] cachedCoarseMaxRowId;

    // Decoded 8-block group cache holding maxRowIds, blockStartRels, and where the optional Pareto impacts are
    private int cachedGroupIdx = -1;
    private int cachedGroupBlocks = 0;
    private int cachedGroupPrevRow = -1;
    private int[] cachedGroupMaxRows;
    private long[] cachedGroupBlockStarts;
    private long[] cachedGroupImpactPos;
    private long cachedGroupEnd = -1L;
    private int impactsDecoded;

    // Lazily parsed trailing positions offset table (never loaded unless position methods are called)
    private boolean posDirLoaded = false;
    private long posSectionStart = -1L;
    private long singleBlockPosLen = -1L;
    private boolean widePosDirOffsets = false;
    private long posDirGroupFirstRelsPos = -1L;
    private long posDirGroupDataOffsetsPos = -1L;
    private long posDirGroupDataPos = -1L;
    private int posDirGroupDataLen = 0;
    private int cachedPosGroupIdx = -1;
    private long[] cachedPosBlockStarts;
    private long[] cachedPosBlockEnds;

    // Lazy cursor over POSTING_POSITIONS (untouched unless position data is actually read)
    @Nullable
    private V10RebuffererPageSource posSource;
    @Nullable
    private V10PageCursor posCursor;
    private final boolean ownsPosCursor;
    private int posBlockIdx = -1;
    private int posRowInBlock = 0;
    private long posCursorOffset = -1L;
    private long posBlockStart = -1L;
    private long posBlockEnd = -1L;
    private int posStreamRow = -1;
    private int posStreamRemaining = 0;
    @Nullable
    private int[] posAccumScratch;
    @Nullable
    private int[] singlePosScratch;
    @Nullable
    private long[] posRangeScratch;
    private int lastPositionsBlockIdx = -1;
    private int lastPositionsRow = -1;
    @Nullable
    private int[] currentPositions;

    // Optional caller abort check and skip byte budget checked inside the SWAR skip loop
    @Nullable
    private Runnable positionAbortCheck;
    private long maxPositionSkipBytes = Long.MAX_VALUE;
    @Nullable
    private long[] positionBytesSkipped;

    private int currentBlockIdx = -1;
    private long nextBlockPos;
    private boolean exhausted = false;
    private boolean closed = false;
    private long postingsDecoded;

    private final int[] rows;
    private int rowPos = 0;
    private int rowLimit = 0;

    // Lazily decoded per-block frequencies (scratch array retained across constant/all-one blocks)
    private long pendingFreqPos = -1L;
    private int pendingFreqCount = 0;
    private int freqState = FREQ_STATE_CONSTANT;
    private int constantFreq = 1;
    private int[] freqs;

    private byte[] packedScratch;
    private int[] wordScratch;

    private V10PostingList(@Nullable FileHandle postingsFile,
                           @Nullable FileHandle positionsFile,
                           @Nullable V10PageCursor sharedPositionsCursor,
                           @Nullable String expectedPositionsPath,
                           @Nullable V10RebuffererPageSource source,
                           V10PageCursor cursor,
                           boolean ownsCursor,
                           long blocksStart,
                           long footerOffset,
                           int totalCount,
                           int dirLen,
                           boolean allowUnknownDirLen,
                           boolean hasFrequenciesOnDisk,
                           boolean hasPositionsOnDisk,
                           boolean readFrequencies,
                           boolean forScan,
                           @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        this.postingsFile = postingsFile;
        this.positionsFile = positionsFile;
        this.posCursor = sharedPositionsCursor;
        this.ownsPosCursor = sharedPositionsCursor == null;
        this.expectedPositionsPath = expectedPositionsPath != null
                                     ? expectedPositionsPath
                                     : (positionsFile != null ? positionsFile.path()
                                                              : (sharedPositionsCursor != null ? sharedPositionsCursor.filePath() : null));
        this.source = source;
        this.cursor = cursor;
        this.ownsCursor = ownsCursor;
        this.sourcePath = this.cursor.filePath();
        this.blocksStart = blocksStart;
        this.footerOffset = footerOffset;
        this.totalCount = totalCount;
        this.dirLen = dirLen;
        this.blockCount = (totalCount + BP128_SIZE - 1) >>> 7;
        this.isInMemory = false;
        this.inlineSingletonPos = -1;
        this.hasFrequenciesOnDisk = hasFrequenciesOnDisk;
        this.hasPositionsOnDisk = hasPositionsOnDisk;
        this.readFrequencies = readFrequencies && hasFrequenciesOnDisk;
        this.forScan = forScan;
        this.listener = listener;
        this.nextBlockPos = blocksStart;
        this.rows = new int[BP128_SIZE];

        String path = sourcePath;
        if (totalCount <= 0 || blocksStart < 0L || footerOffset <= blocksStart || footerOffset > cursor.fileLength())
            throw new CorruptIndexException("Invalid external posting list bounds: start=" + blocksStart
                                            + ", footer=" + footerOffset + ", count=" + totalCount, path);
        if (dirLen < 0 && (!allowUnknownDirLen || dirLen != UNKNOWN_DIR_LEN))
            throw new CorruptIndexException("Negative external posting directory length " + dirLen, path);
        if (dirLen >= 0)
        {
            if (dirLen > cursor.fileLength() - footerOffset)
                throw new CorruptIndexException("Posting skip directory extends past EOF: footer=" + footerOffset
                                                + ", dirLen=" + dirLen + ", fileLength=" + cursor.fileLength(), path);
            if (blockCount == 1 && !hasPositionsOnDisk && dirLen != 0)
                throw new CorruptIndexException("Unexpected non-zero directory length " + dirLen + " for 1-block list without positions", path);
            if ((blockCount > 1 || hasPositionsOnDisk) && dirLen == 0)
                throw new CorruptIndexException("Missing skip directory for external posting list (blocks=" + blockCount
                                                + ", hasPositions=" + hasPositionsOnDisk + ')', path);
        }
        if (hasPositionsOnDisk)
        {
            if (!hasFrequenciesOnDisk)
                throw new CorruptIndexException("Posting positions require term frequencies", path);
            if (!hasPositionsHandle() && (postingsFile != null || this.expectedPositionsPath != null))
            {
                String posPath = this.expectedPositionsPath != null ? this.expectedPositionsPath : path;
                throw new CorruptIndexException("Missing POSTING_POSITIONS file for position-enabled external posting list", posPath);
            }
        }
    }

    private V10PostingList(int rowId,
                           int singlePosition,
                           @Nullable QueryEventListener.PostingListEventListener listener,
                           String filePath)
    {
        this.postingsFile = null;
        this.positionsFile = null;
        this.expectedPositionsPath = null;
        this.source = null;
        this.cursor = null;
        this.ownsCursor = false;
        this.ownsPosCursor = false;
        this.sourcePath = filePath;
        this.listener = listener;
        this.blocksStart = -1L;
        this.footerOffset = -1L;
        this.totalCount = 1;
        this.dirLen = 0;
        this.blockCount = 1;
        this.isInMemory = true;
        this.inlineSingletonPos = singlePosition;
        this.hasFrequenciesOnDisk = true;
        this.hasPositionsOnDisk = false;
        this.readFrequencies = true;
        this.forScan = false;
        this.rows = new int[]{ rowId };
        this.rowLimit = 1;
        this.currentBlockIdx = 0;
        this.freqState = FREQ_STATE_CONSTANT;
        this.constantFreq = 1;
        this.postingsDecoded = 1L;
    }

    private V10PostingList(int[] rows,
                           @Nullable int[] freqs,
                           int count,
                           @Nullable FileHandle positionsFile,
                           @Nullable V10PageCursor sharedPositionsCursor,
                           @Nullable String expectedPositionsPath,
                           long posStart,
                           int posLen,
                           boolean forScan,
                           @Nullable QueryEventListener.PostingListEventListener listener,
                           String filePath) throws CorruptIndexException
    {
        this.postingsFile = null;
        this.positionsFile = positionsFile;
        this.posCursor = sharedPositionsCursor;
        this.ownsPosCursor = sharedPositionsCursor == null;
        this.expectedPositionsPath = expectedPositionsPath != null
                                     ? expectedPositionsPath
                                     : (positionsFile != null ? positionsFile.path()
                                                              : (sharedPositionsCursor != null ? sharedPositionsCursor.filePath() : null));
        this.source = null;
        this.cursor = null;
        this.ownsCursor = false;
        this.sourcePath = filePath;
        this.listener = listener;
        this.blocksStart = -1L;
        this.footerOffset = -1L;
        this.totalCount = count;
        this.dirLen = 0;
        this.blockCount = 1;
        this.isInMemory = true;
        this.inlineSingletonPos = -1;
        this.hasFrequenciesOnDisk = true;
        this.hasPositionsOnDisk = true;
        this.readFrequencies = true;
        this.forScan = forScan;
        this.rows = rows;
        this.rowLimit = count;
        this.currentBlockIdx = 0;
        this.postingsDecoded = count;
        if (freqs != null)
        {
            this.freqs = freqs;
            this.pendingFreqCount = count;
            this.freqState = FREQ_STATE_ARRAY;
        }
        else
        {
            this.freqState = FREQ_STATE_CONSTANT;
            this.constantFreq = 1;
        }

        if (!hasPositionsHandle())
        {
            String posPath = this.expectedPositionsPath != null ? this.expectedPositionsPath : filePath;
            throw new CorruptIndexException("Missing POSTING_POSITIONS file for inline posting list", posPath);
        }
        long posFileLen = positionsLength();
        if (posStart < 0L || posLen <= 0 || posStart > posFileLen || posLen > posFileLen - posStart)
        {
            throw new CorruptIndexException("Invalid inline position range: start=" + posStart + ", len=" + posLen
                                            + ", fileLength=" + posFileLen, positionsPath());
        }
        this.posSectionStart = posStart;
        this.singleBlockPosLen = posLen;
        this.posDirLoaded = true;
    }

    private boolean hasPositionsHandle()
    {
        return positionsFile != null || posCursor != null;
    }

    private long positionsLength()
    {
        return positionsFile != null ? positionsFile.dataLength() : posCursor.fileLength();
    }

    private String positionsPath()
    {
        if (positionsFile != null)
            return positionsFile.path();
        if (posCursor != null)
            return posCursor.filePath();
        return expectedPositionsPath != null ? expectedPositionsPath : sourcePath;
    }

    public static PostingList singleton(int rowId, @Nullable QueryEventListener.PostingListEventListener listener)
    {
        return new SingletonPostingList(rowId, 1, listener);
    }

    public static V10PostingList singletonWithPosition(int rowId,
                                                       int position,
                                                       @Nullable QueryEventListener.PostingListEventListener listener,
                                                       String filePath)
    {
        if (position < 0)
            throw new IllegalArgumentException("Negative singleton position: " + position);
        return new V10PostingList(rowId, position, listener, filePath);
    }

    public static PostingList ofArray(int[] rows, int count)
    {
        if (count <= 0)
            return PostingList.EMPTY;
        if (count == 1)
            return new SingletonPostingList(rows[0], 1, null);
        return new InlineArrayPostingList(rows, null, count, null);
    }

    public static PostingList ofBitset(long[] words, int wordCount, int baseRowId, int count)
    {
        if (count <= 0)
            return PostingList.EMPTY;
        return new BitsetPostingList(words, wordCount, baseRowId, count);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              boolean hasFrequenciesOnDisk,
                                              boolean readFrequencies,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openExternal(postingsFile, blocksStart, footerOffset, totalCount, hasFrequenciesOnDisk, readFrequencies, false, listener);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              boolean hasFrequenciesOnDisk,
                                              boolean readFrequencies,
                                              boolean forScan,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openExternalInternal(postingsFile, null, null, blocksStart, footerOffset, totalCount, UNKNOWN_DIR_LEN,
                                    true, hasFrequenciesOnDisk, false, readFrequencies, forScan, listener);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              @Nullable FileHandle positionsFile,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              int dirLen,
                                              boolean hasFrequenciesOnDisk,
                                              boolean hasPositionsOnDisk,
                                              boolean readFrequencies,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openExternal(postingsFile, positionsFile, null, blocksStart, footerOffset, totalCount, dirLen,
                            hasFrequenciesOnDisk, hasPositionsOnDisk, readFrequencies, false, listener);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              @Nullable FileHandle positionsFile,
                                              @Nullable String expectedPositionsPath,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              int dirLen,
                                              boolean hasFrequenciesOnDisk,
                                              boolean hasPositionsOnDisk,
                                              boolean readFrequencies,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openExternal(postingsFile, positionsFile, expectedPositionsPath, blocksStart, footerOffset, totalCount, dirLen,
                            hasFrequenciesOnDisk, hasPositionsOnDisk, readFrequencies, false, listener);
    }

    public static V10PostingList openExternal(FileHandle postingsFile,
                                              @Nullable FileHandle positionsFile,
                                              @Nullable String expectedPositionsPath,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              int dirLen,
                                              boolean hasFrequenciesOnDisk,
                                              boolean hasPositionsOnDisk,
                                              boolean readFrequencies,
                                              boolean forScan,
                                              @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        return openExternalInternal(postingsFile, positionsFile, expectedPositionsPath, blocksStart, footerOffset,
                                    totalCount, dirLen, false, hasFrequenciesOnDisk, hasPositionsOnDisk,
                                    readFrequencies, forScan, listener);
    }

    /**
     * Opens an external posting list reusing caller-owned postings and positions cursors during sequential scans.
     */
    public static V10PostingList openExternal(V10PageCursor reusableCursor,
                                              @Nullable V10PageCursor sharedPositionsCursor,
                                              @Nullable String expectedPositionsPath,
                                              long blocksStart,
                                              long footerOffset,
                                              int totalCount,
                                              int dirLen,
                                              boolean hasFrequenciesOnDisk,
                                              boolean hasPositionsOnDisk,
                                              boolean readFrequencies) throws IOException
    {
        return new V10PostingList(null, null, sharedPositionsCursor, expectedPositionsPath,
                                  null, reusableCursor, false, blocksStart, footerOffset,
                                  totalCount, dirLen, false, hasFrequenciesOnDisk, hasPositionsOnDisk,
                                  readFrequencies, false, null);
    }

    private static V10PostingList openExternalInternal(FileHandle postingsFile,
                                                       @Nullable FileHandle positionsFile,
                                                       @Nullable String expectedPositionsPath,
                                                       long blocksStart,
                                                       long footerOffset,
                                                       int totalCount,
                                                       int dirLen,
                                                       boolean allowUnknownDirLen,
                                                       boolean hasFrequenciesOnDisk,
                                                       boolean hasPositionsOnDisk,
                                                       boolean readFrequencies,
                                                       boolean forScan,
                                                       @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        V10RebuffererPageSource source = new V10RebuffererPageSource(postingsFile, forScan);
        try
        {
            return new V10PostingList(postingsFile, positionsFile, null, expectedPositionsPath,
                                      source, new V10PageCursor(source), true, blocksStart, footerOffset,
                                      totalCount, dirLen, allowUnknownDirLen, hasFrequenciesOnDisk, hasPositionsOnDisk,
                                      readFrequencies, forScan, listener);
        }
        catch (Throwable t)
        {
            source.close();
            throw t;
        }
    }

    /**
     * Decodes an inline posting list ({@code count >= 1}) directly from a {@link ByteBuffer}.
     */
    public static PostingList decodeInlineList(ByteBuffer data,
                                               int off,
                                               int limit,
                                               boolean hasFrequencies,
                                               boolean readFrequencies,
                                               @Nullable QueryEventListener.PostingListEventListener listener,
                                               String filePath) throws IOException
    {
        if (off < 0 || off >= limit || limit > data.limit())
            throw new CorruptIndexException("Invalid inline posting offset " + off + " for limit " + limit, filePath);

        int p = off;
        int rawCount = V10PageCursor.readVInt(data, p, limit, filePath);
        p += V10PageCursor.unsignedVIntSize(data, p);
        boolean hasFreqPayload = hasFrequencies && (rawCount & 1) != 0;
        int count = hasFrequencies ? (rawCount >>> 1) : rawCount;
        if (count < 1 || count > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new CorruptIndexException("Invalid inline posting list count " + count, filePath);

        int firstRow = V10PageCursor.readVInt(data, p, limit, filePath);
        p += V10PageCursor.unsignedVIntSize(data, p);

        if (count == 1)
        {
            int freq = 1;
            if (hasFreqPayload && readFrequencies)
                freq = decodeInlineSingleFreq(data, p, limit, filePath);
            return new SingletonPostingList(firstRow, freq, listener);
        }

        int[] rows = new int[count];
        rows[0] = firstRow;
        p = decodeInlineRowDeltas(data, p, limit, rows, firstRow, count, filePath);
        int[] freqs = (hasFreqPayload && readFrequencies)
                      ? decodeInlineFreqs(data, p, limit, count, filePath)
                      : null;
        return new InlineArrayPostingList(rows, freqs, count, listener);
    }

    /**
     * Decodes an inline posting list ({@code count >= 1}) whose LEB128 positions reside in
     * {@code POSTING_POSITIONS[posStart .. posStart + posLen)}, returning a {@link V10PostingList}
     * that exposes {@link #positionBlockRange(long[])} and opens {@code POSTING_POSITIONS} lazily.
     */
    public static V10PostingList decodeInlineListWithExternalPositions(ByteBuffer data,
                                                                       int off,
                                                                       int limit,
                                                                       boolean hasFrequencies,
                                                                       @Nullable FileHandle positionsFile,
                                                                       @Nullable String expectedPositionsPath,
                                                                       long posStart,
                                                                       int posLen,
                                                                       boolean forScan,
                                                                       @Nullable QueryEventListener.PostingListEventListener listener,
                                                                       String filePath) throws IOException
    {
        return decodeInlineListWithExternalPositions(data, off, limit, hasFrequencies, positionsFile, null,
                                                     expectedPositionsPath, posStart, posLen, forScan, listener, filePath);
    }

    public static V10PostingList decodeInlineListWithExternalPositions(ByteBuffer data,
                                                                       int off,
                                                                       int limit,
                                                                       boolean hasFrequencies,
                                                                       @Nullable FileHandle positionsFile,
                                                                       @Nullable V10PageCursor sharedPositionsCursor,
                                                                       @Nullable String expectedPositionsPath,
                                                                       long posStart,
                                                                       int posLen,
                                                                       boolean forScan,
                                                                       @Nullable QueryEventListener.PostingListEventListener listener,
                                                                       String filePath) throws IOException
    {
        if (!hasFrequencies)
            throw new CorruptIndexException("Posting positions require term frequencies", filePath);
        if (off < 0 || off >= limit || limit > data.limit())
            throw new CorruptIndexException("Invalid inline posting offset " + off + " for limit " + limit, filePath);

        int p = off;
        int rawCount = V10PageCursor.readVInt(data, p, limit, filePath);
        p += V10PageCursor.unsignedVIntSize(data, p);
        boolean hasFreqPayload = (rawCount & 1) != 0;
        int count = rawCount >>> 1;
        if (count < 1 || count > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new CorruptIndexException("Invalid inline posting list count " + count, filePath);

        int firstRow = V10PageCursor.readVInt(data, p, limit, filePath);
        p += V10PageCursor.unsignedVIntSize(data, p);

        int[] rows;
        int[] freqs;
        if (count == 1)
        {
            rows = new int[]{ firstRow };
            int freq = hasFreqPayload ? decodeInlineSingleFreq(data, p, limit, filePath) : 1;
            freqs = freq == 1 ? null : new int[]{ freq };
        }
        else
        {
            rows = new int[count];
            rows[0] = firstRow;
            p = decodeInlineRowDeltas(data, p, limit, rows, firstRow, count, filePath);
            freqs = hasFreqPayload ? decodeInlineFreqs(data, p, limit, count, filePath) : null;
        }
        return new V10PostingList(rows, freqs, count, positionsFile, sharedPositionsCursor, expectedPositionsPath,
                                  posStart, posLen, forScan, listener, filePath);
    }

    private static int decodeInlineSingleFreq(ByteBuffer data, int p, int limit, String filePath) throws CorruptIndexException
    {
        if (p >= limit)
            throw new CorruptIndexException("Truncated inline posting frequency mode", filePath);
        int fMode = data.get(p++) & 0xFF;
        if (fMode == INLINE_FREQ_RAW_BYTE)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated inline raw byte frequency", filePath);
            return data.get(p) & 0xFF;
        }
        if (fMode == INLINE_FREQ_VINT)
            return V10PageCursor.readVInt(data, p, limit, filePath);
        if (fMode == INLINE_FREQ_ALL_ONE)
            return 1;
        throw new CorruptIndexException("Unknown inline posting frequency mode " + fMode, filePath);
    }

    private static int decodeInlineRowDeltas(ByteBuffer data, int p, int limit, int[] rows, int firstRow, int count, String filePath) throws CorruptIndexException
    {
        int cur = firstRow;
        for (int i = 1; i < count; i++)
        {
            int deltaMinus1 = V10PageCursor.readVInt(data, p, limit, filePath);
            p += V10PageCursor.unsignedVIntSize(data, p);
            cur += deltaMinus1 + 1;
            rows[i] = cur;
        }
        return p;
    }

    @Nullable
    private static int[] decodeInlineFreqs(ByteBuffer data, int p, int limit, int count, String filePath) throws CorruptIndexException
    {
        if (p >= limit)
            throw new CorruptIndexException("Truncated inline posting frequency mode", filePath);
        int fMode = data.get(p++) & 0xFF;
        if (fMode == INLINE_FREQ_SPARSE)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated inline sparse frequency count", filePath);
            int gt1Count = data.get(p++) & 0xFF;
            if (gt1Count <= 0 || gt1Count > count)
                throw new CorruptIndexException("Invalid inline sparse frequency count " + gt1Count, filePath);
            int[] freqs = new int[count];
            Arrays.fill(freqs, 1);
            for (int i = 0; i < gt1Count; i++)
            {
                if (p >= limit)
                    throw new CorruptIndexException("Truncated inline sparse frequency entry " + i, filePath);
                int idx = data.get(p++) & 0xFF;
                if (idx >= count)
                    throw new CorruptIndexException("Invalid inline sparse frequency index " + idx, filePath);
                int fMinus2 = V10PageCursor.readVInt(data, p, limit, filePath);
                p += V10PageCursor.unsignedVIntSize(data, p);
                freqs[idx] = fMinus2 + 2;
            }
            return freqs;
        }
        if (fMode == INLINE_FREQ_RAW_BYTE)
        {
            if (limit - p < count)
                throw new CorruptIndexException("Truncated inline raw byte frequencies for count " + count, filePath);
            int[] freqs = new int[count];
            for (int i = 0; i < count; i++)
                freqs[i] = data.get(p++) & 0xFF;
            return freqs;
        }
        if (fMode == INLINE_FREQ_VINT)
        {
            int[] freqs = new int[count];
            for (int i = 0; i < count; i++)
            {
                freqs[i] = V10PageCursor.readVInt(data, p, limit, filePath);
                p += V10PageCursor.unsignedVIntSize(data, p);
            }
            return freqs;
        }
        if (fMode == INLINE_FREQ_ALL_ONE)
            return null;
        throw new CorruptIndexException("Unknown inline posting frequency mode " + fMode, filePath);
    }

    public long blocksStart()
    {
        return blocksStart;
    }

    public long footerOffset()
    {
        return footerOffset;
    }

    public int directoryLength()
    {
        return dirLen;
    }

    public boolean hasPositions()
    {
        return hasPositionsOnDisk;
    }

    public FileHandle postingsFile()
    {
        return postingsFile;
    }

    @Nullable
    public FileHandle positionsFile()
    {
        return positionsFile;
    }

    /**
     * Prefetches the exact skip directory (and trailing positions offset table, if present) in one read.
     */
    public void prefetchDirectory(Prefetches prefetches)
    {
        if (dirLen > 0 && postingsFile != null)
            prefetches.ask(postingsFile, footerOffset, footerOffset + dirLen);
    }

    /**
     * Configures an abort callback and optional maximum skip byte budget checked inside the SWAR
     * intra-block position skip loop.
     */
    public void setPositionCheck(@Nullable Runnable checkAborted, long maxSkipBytes)
    {
        this.positionAbortCheck = checkAborted;
        this.maxPositionSkipBytes = maxSkipBytes;
    }

    public void setQueryContext(@Nullable QueryContext context)
    {
        this.positionAbortCheck = context == null ? null : context::checkpoint;
    }

    public long positionBytesSkipped()
    {
        return positionBytesSkipped == null ? 0L : positionBytesSkipped[0];
    }

    /**
     * Populates {@code outStartEnd[0] = start, outStartEnd[1] = end} with the byte range in
     * {@code POSTING_POSITIONS} covering the current row's block without touching {@code POSTING_POSITIONS}.
     *
     * @return {@code true} if the current block has a position range, or {@code false} if no block is loaded
     *         or this list has no positions
     */
    public boolean positionBlockRange(long[] outStartEnd) throws IOException
    {
        if (inlineSingletonPos >= 0 || !hasPositionsOnDisk || currentBlockIdx < 0)
            return false;
        if (isInMemory)
        {
            outStartEnd[0] = posSectionStart;
            outStartEnd[1] = posSectionStart + singleBlockPosLen;
            return true;
        }
        ensurePosDirectoryLoaded();
        resolvePosBlockRange(currentBlockIdx, outStartEnd);
        return true;
    }

    @Override
    public int size()
    {
        return totalCount;
    }

    @Override
    public int nextPosting() throws IOException
    {
        int pos = rowPos;
        if (pos < rowLimit)
        {
            rowPos = pos + 1;
            return rows[pos];
        }
        return nextBlockPosting();
    }

    private int nextBlockPosting() throws IOException
    {
        if (exhausted)
            return END_OF_STREAM;
        int nextBlock = currentBlockIdx + 1;
        if (nextBlock >= blockCount)
        {
            exhausted = true;
            return END_OF_STREAM;
        }
        int prevMax = nextBlock == 0 ? 0 : rows[rowLimit - 1];
        loadBlockAt(nextBlock, nextBlock == 0 ? blocksStart : nextBlockPos, prevMax);
        if (rowPos < rowLimit)
            return rows[rowPos++];
        exhausted = true;
        return END_OF_STREAM;
    }

    @Override
    public int advance(int targetRowID) throws IOException
    {
        if (listener != null)
            listener.onAdvance();
        if (exhausted)
            return END_OF_STREAM;

        if (currentBlockIdx < 0)
        {
            if (blockCount == 1 || targetRowID <= 0)
            {
                loadBlockAt(0, blocksStart, 0);
                return advanceInLoadedBlock(targetRowID);
            }
            return jumpViaDirectory(0, targetRowID);
        }

        if (rowPos < rowLimit && rows[rowLimit - 1] >= targetRowID)
            return advanceInLoadedBlock(targetRowID);

        if (currentBlockIdx + 1 >= blockCount)
        {
            exhausted = true;
            rowPos = rowLimit;
            return END_OF_STREAM;
        }
        return jumpViaDirectory(currentBlockIdx + 1, targetRowID);
    }

    @Override
    public int markInto(int firstRow, int endRow, long[] bits, int bitBase, @Nullable QueryContext queryContext) throws IOException
    {
        if (firstRow >= endRow)
            return firstRow;
        int bit = firstRow - bitBase;
        bits[bit >>> 6] |= 1L << bit;

        while (true)
        {
            int[] blockRows = this.rows;
            int pos = this.rowPos;
            int lim = this.rowLimit;
            if (pos < lim)
            {
                if (blockRows[lim - 1] < endRow)
                {
                    for (int i = pos; i < lim; i++)
                    {
                        int b = blockRows[i] - bitBase;
                        bits[b >>> 6] |= 1L << b;
                    }
                    this.rowPos = lim;
                }
                else
                {
                    for (int i = pos; i < lim; i++)
                    {
                        int r = blockRows[i];
                        if (r >= endRow)
                        {
                            this.rowPos = i + 1;
                            return r;
                        }
                        int b = r - bitBase;
                        bits[b >>> 6] |= 1L << b;
                    }
                    this.rowPos = lim;
                }
            }
            if (exhausted)
                return END_OF_STREAM;
            int nextBlock = currentBlockIdx + 1;
            if (nextBlock >= blockCount)
            {
                exhausted = true;
                return END_OF_STREAM;
            }
            if (queryContext != null)
                queryContext.checkpoint();
            int prevMax = nextBlock == 0 ? 0 : blockRows[lim - 1];
            loadBlockAt(nextBlock, nextBlock == 0 ? blocksStart : nextBlockPos, prevMax);
            if (rowPos >= rowLimit)
            {
                exhausted = true;
                return END_OF_STREAM;
            }
        }
    }

    private int advanceInLoadedBlock(int targetRowID)
    {
        int lo = rowPos;
        int hi = rowLimit - 1;
        if (lo > hi || rows[hi] < targetRowID)
        {
            rowPos = rowLimit;
            return END_OF_STREAM;
        }
        if (rows[lo] >= targetRowID)
        {
            rowPos = lo + 1;
            return rows[lo];
        }
        int step = 1;
        int probe = lo + 1;
        while (probe < hi && rows[probe] < targetRowID)
        {
            lo = probe;
            step <<= 1;
            probe = lo + step;
        }
        if (probe < hi)
            hi = probe;
        lo++;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (rows[mid] < targetRowID)
                lo = mid + 1;
            else
                hi = mid;
        }
        rowPos = lo + 1;
        return rows[lo];
    }

    private int jumpViaDirectory(int fromBlock, int targetRowID) throws IOException
    {
        ensureDirectoryLoaded();
        int targetBlock = findBlockInDirectory(fromBlock, targetRowID);
        if (targetBlock >= blockCount)
        {
            exhausted = true;
            rowPos = rowLimit;
            return END_OF_STREAM;
        }
        loadBlock(targetBlock);
        return advanceInLoadedBlock(targetRowID);
    }

    public boolean hasBlockImpacts() throws IOException
    {
        if (blockCount <= 1 || !hasFrequenciesOnDisk)
            return false;
        ensureDirectoryLoaded();
        return hasImpacts;
    }

    public int blockCount()
    {
        return blockCount;
    }

    public int coarseLevelCount() throws IOException
    {
        if (!hasBlockImpacts())
            return 0;
        return coarseLevelCount;
    }

    public int coarseMaxRowId(int coarseIdx, int nodeIdx) throws IOException
    {
        ensureDirectoryLoaded();
        if (coarseIdx == 0 && nodeIdx == cachedGroupIdx)
            return cachedGroupMaxRows[cachedGroupBlocks - 1];
        if (cachedCoarseNodeIdx != null && cachedCoarseNodeIdx[coarseIdx] == nodeIdx)
            return cachedCoarseMaxRowId[coarseIdx];
        long basePos = coarseIdx == 0 ? dirGroupMaxRowIdsPos : coarseMaxRowIdsPos[coarseIdx];
        long pos = basePos + (long) nodeIdx * Integer.BYTES;
        int val = dirCursor.readIntAt(pos);
        if (cachedCoarseNodeIdx != null)
        {
            cachedCoarseNodeIdx[coarseIdx] = nodeIdx;
            cachedCoarseMaxRowId[coarseIdx] = val;
        }
        return val;
    }

    public int blockMaxRowId(int blockIdx) throws IOException
    {
        // a single block has no skip directory
        if (blockCount <= 1)
            return rows[loadBlock(blockIdx) - 1];
        ensureDirectoryLoaded();
        int gIdx = blockIdx >>> SKIP_FANOUT_SHIFT;
        int slot = blockIdx & SKIP_FANOUT_MASK;
        if (slot == SKIP_FANOUT - 1 || blockIdx == blockCount - 1)
            return readGroupMaxRowId(gIdx);
        ensureGroupDecoded(gIdx);
        return cachedGroupMaxRows[slot];
    }

    public int loadBlockImpacts(int blockIdx, int[] outFreqs, byte[] outNorms) throws IOException
    {
        ensureDirectoryLoaded();
        int groupIdx = blockIdx >>> SKIP_FANOUT_SHIFT;
        ensureGroupDecoded(groupIdx);
        return readImpacts(cachedGroupImpactPos[blockIdx & SKIP_FANOUT_MASK], cachedGroupEnd, outFreqs, outNorms);
    }

    public int loadCoarseImpacts(int coarseIdx, int nodeIdx, int[] outFreqs, byte[] outNorms) throws IOException
    {
        ensureDirectoryLoaded();
        long offPos = coarseImpactOffsetsPos[coarseIdx] + (long) nodeIdx * Integer.BYTES;
        int relOff = dirCursor.readIntAt(offPos);
        int byteLen = coarseImpactByteLens[coarseIdx];
        if (relOff < 0 || relOff >= byteLen)
            throw new CorruptIndexException("Invalid coarse impact offset " + relOff + " for level " + (coarseIdx + 1), dirCursor.filePath());
        long dataPos = coarseImpactDataPos[coarseIdx] + relOff;
        return readImpacts(dataPos, coarseImpactDataEnd[coarseIdx], outFreqs, outNorms);
    }

    private int readImpacts(long pos, long end, int[] outFreqs, byte[] outNorms) throws IOException
    {
        impactsDecoded++;
        int length = (int) Math.min(end - pos, V10Bm25Impacts.MAX_ENCODED_BYTES);
        int contiguous = dirCursor.contiguousOffset(pos, length);
        if (contiguous >= 0)
            return V10Bm25Impacts.readFromBuffer(dirCursor.currentBuffer(), contiguous, contiguous + length, outFreqs, outNorms, dirCursor.filePath());
        dirCursor.seek(pos);
        return V10Bm25Impacts.readFrom(dirCursor, end, outFreqs, outNorms);
    }

    /** How many Pareto impact lists were decoded, for the blocks and for the coarse levels. */
    @VisibleForTesting
    public int impactsDecoded()
    {
        return impactsDecoded;
    }

    private void ensureGroupDecoded(int groupIdx) throws IOException
    {
        if (groupIdx == cachedGroupIdx)
            return;
        if (cachedGroupMaxRows == null)
        {
            cachedGroupMaxRows = new int[SKIP_FANOUT];
            cachedGroupBlockStarts = new long[SKIP_FANOUT];
            if (hasImpacts)
                cachedGroupImpactPos = new long[SKIP_FANOUT];
        }

        int blocksInGroup = Math.min(SKIP_FANOUT, blockCount - (groupIdx << SKIP_FANOUT_SHIFT));
        int prevRow = groupIdx == 0
                      ? -1
                      : (groupIdx == cachedGroupIdx + 1 ? cachedGroupMaxRows[cachedGroupBlocks - 1] : readGroupMaxRowId(groupIdx - 1));
        int groupLastRow = readGroupMaxRowId(groupIdx);
        long firstRel = groupIdx == 0 ? 0L : readGroupFirstBlockRel(groupIdx);

        long offPos = dirGroupDataOffsetsPos + (long) groupIdx * Integer.BYTES;
        int relOff = dirCursor.readIntAt(offPos);
        if (relOff < 0 || relOff > dirGroupDataLen)
            throw new CorruptIndexException("Invalid group data offset " + relOff + " for group " + groupIdx, dirCursor.filePath());

        int nextRelOff;
        if (groupIdx + 1 < dirGroupCount)
        {
            long nextOffPos = dirGroupDataOffsetsPos + (long) (groupIdx + 1) * Integer.BYTES;
            nextRelOff = dirCursor.readIntAt(nextOffPos);
            if (nextRelOff < relOff || nextRelOff > dirGroupDataLen)
                throw new CorruptIndexException("Invalid next group data offset " + nextRelOff, dirCursor.filePath());
        }
        else
        {
            nextRelOff = dirGroupDataLen;
        }

        int groupByteLen = nextRelOff - relOff;
        long dataPos = dirGroupDataPos + relOff;
        long groupEnd = dirGroupDataPos + nextRelOff;
        long curRel = firstRel;
        int curPrevRow = prevRow;
        int contiguous = groupByteLen > 0 ? dirCursor.contiguousOffset(dataPos, groupByteLen) : -1;

        cachedGroupIdx = -1;
        cachedGroupBlocks = 0;

        if (contiguous >= 0)
        {
            ByteBuffer buf = dirCursor.currentBuffer();
            int p = contiguous;
            int lim = contiguous + groupByteLen;
            String path = dirCursor.filePath();
            for (int s = 0; s < blocksInGroup; s++)
            {
                int maxRow;
                if (s == SKIP_FANOUT - 1)
                {
                    maxRow = groupLastRow;
                }
                else
                {
                    int delta;
                    byte b0 = p < lim ? buf.get(p) : -1;
                    if (b0 >= 0)
                    {
                        delta = b0;
                        p++;
                    }
                    else
                    {
                        delta = V10PageCursor.readVInt(buf, p, lim, path);
                        p += V10PageCursor.unsignedVIntSize(buf, p);
                    }
                    maxRow = (groupIdx == 0 && s == 0) ? delta : (curPrevRow + 1 + delta);
                }
                cachedGroupMaxRows[s] = maxRow;
                curPrevRow = maxRow;

                if (s == 0)
                {
                    cachedGroupBlockStarts[0] = blocksStart + curRel;
                }
                else
                {
                    long offDelta;
                    byte b0 = p < lim ? buf.get(p) : -1;
                    if (b0 >= 0)
                    {
                        offDelta = b0;
                        p++;
                    }
                    else
                    {
                        offDelta = V10PageCursor.readVLong(buf, p, lim, path);
                        p += V10PageCursor.unsignedVIntSize(buf, p);
                    }
                    curRel += offDelta;
                    long abs = blocksStart + curRel;
                    if (offDelta < 0L || abs >= footerOffset)
                        throw new CorruptIndexException("Invalid posting block offset " + abs, path);
                    cachedGroupBlockStarts[s] = abs;
                }

                if (hasImpacts)
                {
                    cachedGroupImpactPos[s] = dataPos + (p - contiguous);
                    p = V10Bm25Impacts.skipInBuffer(buf, p, lim, path);
                }
            }
        }
        else
        {
            dirCursor.seek(dataPos);
            for (int s = 0; s < blocksInGroup; s++)
            {
                int maxRow;
                if (s == SKIP_FANOUT - 1)
                {
                    maxRow = groupLastRow;
                }
                else
                {
                    int delta = dirCursor.readUnsignedVInt32();
                    maxRow = (groupIdx == 0 && s == 0) ? delta : (curPrevRow + 1 + delta);
                }
                cachedGroupMaxRows[s] = maxRow;
                curPrevRow = maxRow;

                if (s == 0)
                {
                    cachedGroupBlockStarts[0] = blocksStart + curRel;
                }
                else
                {
                    long offDelta = dirCursor.readUnsignedVInt();
                    curRel += offDelta;
                    long abs = blocksStart + curRel;
                    if (offDelta < 0L || abs >= footerOffset)
                        throw new CorruptIndexException("Invalid posting block offset " + abs, dirCursor.filePath());
                    cachedGroupBlockStarts[s] = abs;
                }

                if (hasImpacts)
                {
                    cachedGroupImpactPos[s] = dirCursor.position();
                    V10Bm25Impacts.skip(dirCursor, groupEnd);
                }
            }
        }
        cachedGroupIdx = groupIdx;
        cachedGroupBlocks = blocksInGroup;
        cachedGroupPrevRow = prevRow;
        cachedGroupEnd = groupEnd;
    }

    /**
     * Advances to a block without decoding its postings.
     *
     * @return the first block from {@code fromBlock} on whose last row ID isn't lower than the target, or
     *         {@link #blockCount()} if there is none
     */
    public int findBlock(int fromBlock, int targetRowID) throws IOException
    {
        if (listener != null)
            listener.onAdvance();
        if (fromBlock >= blockCount)
            return blockCount;
        if (blockCount <= 1)
            return blockMaxRowId(fromBlock) < targetRowID ? blockCount : fromBlock;
        ensureDirectoryLoaded();
        return findBlockInDirectory(fromBlock, targetRowID);
    }

    public int loadBlock(int blockIdx) throws IOException
    {
        if (blockIdx == currentBlockIdx)
            return rowLimit;
        long blockStart;
        int prevMax;
        if (blockIdx == 0)
        {
            blockStart = blocksStart;
            prevMax = 0;
        }
        else if (blockIdx == currentBlockIdx + 1)
        {
            blockStart = nextBlockPos;
            prevMax = rows[rowLimit - 1];
        }
        else
        {
            ensureDirectoryLoaded();
            int gIdx = blockIdx >>> SKIP_FANOUT_SHIFT;
            int slot = blockIdx & SKIP_FANOUT_MASK;
            ensureGroupDecoded(gIdx);
            blockStart = cachedGroupBlockStarts[slot];
            prevMax = slot == 0 ? cachedGroupPrevRow : cachedGroupMaxRows[slot - 1];
        }
        loadBlockAt(blockIdx, blockStart, prevMax);
        return rowLimit;
    }

    public int[] currentBlockRows()
    {
        return rows;
    }

    public int currentBlockRowLimit()
    {
        return rowLimit;
    }

    public boolean isCurrentBlockFreqConstant()
    {
        if (!readFrequencies)
            return true;
        if (freqState == FREQ_STATE_UNLOADED)
            loadPendingFrequencies();
        return freqState == FREQ_STATE_CONSTANT;
    }

    public int currentBlockConstantFreq()
    {
        return readFrequencies ? constantFreq : 1;
    }

    public int[] currentBlockFreqs()
    {
        if (freqState == FREQ_STATE_UNLOADED)
            loadPendingFrequencies();
        return freqs;
    }

    public int currentBlockFreqAt(int idx)
    {
        if (!readFrequencies)
            return 1;
        return currentBlockFreqInternal(idx);
    }

    private int currentBlockFreqInternal(int idx)
    {
        if (freqState == FREQ_STATE_CONSTANT)
            return constantFreq;
        if (freqState == FREQ_STATE_UNLOADED)
            loadPendingFrequencies();
        if (freqState == FREQ_STATE_CONSTANT)
            return constantFreq;
        return idx >= 0 && idx < pendingFreqCount ? freqs[idx] : 1;
    }

    public int advanceInCurrentBlock(int fromPos, int targetRowID)
    {
        int lo = fromPos;
        int hi = rowLimit - 1;
        if (lo > hi || rows[hi] < targetRowID)
            return rowLimit;
        if (rows[lo] >= targetRowID)
            return lo;
        int step = 1;
        int probe = lo + 1;
        while (probe < hi && rows[probe] < targetRowID)
        {
            lo = probe;
            step <<= 1;
            probe = lo + step;
        }
        if (probe < hi)
            hi = probe;
        lo++;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (rows[mid] < targetRowID)
                lo = mid + 1;
            else
                hi = mid;
        }
        return lo;
    }

    public void reset()
    {
        if (isInMemory)
        {
            currentBlockIdx = 0;
            rowPos = 0;
            exhausted = false;
            inlineSingletonConsumed = false;
        }
        else
        {
            currentBlockIdx = -1;
            nextBlockPos = blocksStart;
            exhausted = false;
            rowPos = 0;
            rowLimit = 0;
            pendingFreqPos = -1L;
            pendingFreqCount = 0;
            freqState = FREQ_STATE_CONSTANT;
            constantFreq = 1;
        }
        posBlockIdx = -1;
        posRowInBlock = 0;
        posCursorOffset = -1L;
        posBlockStart = -1L;
        posBlockEnd = -1L;
        posStreamRow = -1;
        posStreamRemaining = 0;
        if (posAccumScratch != null)
            posAccumScratch[0] = 0;
        lastPositionsBlockIdx = -1;
        lastPositionsRow = -1;
        currentPositions = null;
    }

    public void releaseBuffers()
    {
        if (ownsCursor && source != null)
            source.release();
        if (dirSource != null && dirSource != source)
            dirSource.release();
        if (ownsPosCursor && posSource != null)
            posSource.release();
    }

    private void ensureDirCursor()
    {
        if (dirCursor == null)
        {
            if (postingsFile != null)
            {
                dirSource = new V10RebuffererPageSource(postingsFile, forScan);
                dirCursor = new V10PageCursor(dirSource);
            }
            else
            {
                dirCursor = cursor;
            }
        }
    }

    private void ensureDirectoryLoaded() throws IOException
    {
        if (dirLoaded)
            return;
        ensureDirCursor();
        String path = dirCursor.filePath();
        dirCursor.seek(footerOffset);
        int flags = dirCursor.readUnsignedByte();
        int knownFlags = DIR_FLAG_WIDE_OFFSETS | DIR_FLAG_HAS_IMPACTS | DIR_FLAG_HAS_MULTI_LEVEL | DIR_FLAG_HAS_POSITIONS;
        if ((flags & ~knownFlags) != 0)
            throw new CorruptIndexException("Unknown posting directory flags 0x" + Integer.toHexString(flags), path);
        boolean dirPosFlag = (flags & DIR_FLAG_HAS_POSITIONS) != 0;
        if (dirPosFlag != hasPositionsOnDisk)
            throw new CorruptIndexException("Posting directory positions flag mismatch: dir=" + dirPosFlag + ", descriptor=" + hasPositionsOnDisk, path);
        if (dirPosFlag && !hasFrequenciesOnDisk)
            throw new CorruptIndexException("Posting positions require term frequencies", path);
        this.wideDirOffsets = (flags & DIR_FLAG_WIDE_OFFSETS) != 0;
        this.hasImpacts = (flags & DIR_FLAG_HAS_IMPACTS) != 0;
        this.dirHasPositions = dirPosFlag;
        boolean hasMultiLevel = (flags & DIR_FLAG_HAS_MULTI_LEVEL) != 0;
        if (hasMultiLevel && (!hasImpacts || blockCount < V10Bm25Impacts.MIN_BLOCKS_FOR_MULTI_LEVEL))
            throw new CorruptIndexException("Invalid multi-level directory flags 0x" + Integer.toHexString(flags)
                                            + " for blockCount " + blockCount, path);

        long dirLimit = dirLen > 0 ? footerOffset + dirLen : dirCursor.fileLength();
        int numGroups = (blockCount + SKIP_FANOUT - 1) >>> SKIP_FANOUT_SHIFT;
        long groupMaxPos = (dirCursor.position() + 3L) & ~3L;
        long afterGroupMax = groupMaxPos + (long) numGroups * Integer.BYTES;
        if (afterGroupMax > dirLimit)
            throw new CorruptIndexException("Truncated grouped posting skip directory for " + numGroups + " groups", path);

        long groupFirstRelPos;
        long afterGroupRels;
        if (numGroups > 1)
        {
            if (wideDirOffsets)
            {
                groupFirstRelPos = (afterGroupMax + 7L) & ~7L;
                afterGroupRels = groupFirstRelPos + ((long) (numGroups - 1) << 3);
            }
            else
            {
                groupFirstRelPos = afterGroupMax;
                afterGroupRels = afterGroupMax + (long) (numGroups - 1) * Integer.BYTES;
            }
            if (afterGroupRels > dirLimit)
                throw new CorruptIndexException("Truncated grouped posting block offsets for " + numGroups + " groups", path);
        }
        else
        {
            groupFirstRelPos = afterGroupMax;
            afterGroupRels = afterGroupMax;
        }

        long gDataHdrPos = (afterGroupRels + 3L) & ~3L;
        if (gDataHdrPos + Integer.BYTES > dirLimit)
            throw new CorruptIndexException("Truncated group data length header", path);
        int gDataLen = dirCursor.readIntAt(gDataHdrPos);
        if (gDataLen < 0)
            throw new CorruptIndexException("Invalid group data length " + gDataLen, path);
        long gOffsetsPos = gDataHdrPos + Integer.BYTES;
        long gDataPos = gOffsetsPos + (long) numGroups * Integer.BYTES;
        long dirEnd = gDataPos + gDataLen;
        if (dirEnd > dirLimit)
            throw new CorruptIndexException("Truncated grouped posting data payload: len=" + gDataLen, path);

        this.dirGroupCount = numGroups;
        this.dirGroupDataLen = gDataLen;
        this.dirGroupMaxRowIdsPos = groupMaxPos;
        this.dirGroupFirstBlockRelsPos = groupFirstRelPos;
        this.dirGroupDataOffsetsPos = gOffsetsPos;
        this.dirGroupDataPos = gDataPos;

        long cur = dirEnd;
        if (hasMultiLevel)
        {
            if (dirEnd >= dirLimit)
                throw new CorruptIndexException("Truncated coarse skip level count", path);
            dirCursor.seek(dirEnd);
            int cLevels = dirCursor.readUnsignedByte();
            int expectedLevels = V10Bm25Impacts.coarseLevelCount(blockCount);
            if (cLevels <= 0 || cLevels > MAX_COARSE_LEVELS || cLevels != expectedLevels)
                throw new CorruptIndexException("Invalid coarse skip level count " + cLevels + " (expected " + expectedLevels + ')', path);

            int[] nodeCounts = new int[cLevels];
            int[] impactLens = new int[cLevels];
            long[] maxRowsPos = new long[cLevels];
            long[] offPos = new long[cLevels];
            long[] dataPos = new long[cLevels];
            long[] dataEnd = new long[cLevels];

            cur = dirCursor.position();
            for (int c = 0; c < cLevels; c++)
            {
                int nodes = V10Bm25Impacts.levelNodeCount(blockCount, c + 1);
                cur = (cur + 3L) & ~3L;
                if (cur + Integer.BYTES > dirLimit)
                    throw new CorruptIndexException("Truncated coarse level " + (c + 1) + " header", path);
                int cLen = dirCursor.readIntAt(cur);
                if (cLen <= 0)
                    throw new CorruptIndexException("Invalid coarse level " + (c + 1) + " byte length " + cLen, path);
                long afterLen = cur + Integer.BYTES;
                long cMaxPos;
                long cOffPos;
                if (c == 0)
                {
                    cMaxPos = groupMaxPos;
                    cOffPos = afterLen;
                }
                else
                {
                    cMaxPos = afterLen;
                    cOffPos = cMaxPos + (long) nodes * Integer.BYTES;
                }
                long cDataPos = cOffPos + (long) nodes * Integer.BYTES;
                long cDataEnd = cDataPos + cLen;
                if (cDataEnd > dirLimit)
                    throw new CorruptIndexException("Truncated coarse level " + (c + 1) + " payload: len=" + cLen + ", nodes=" + nodes, path);

                nodeCounts[c] = nodes;
                impactLens[c] = cLen;
                maxRowsPos[c] = cMaxPos;
                offPos[c] = cOffPos;
                dataPos[c] = cDataPos;
                dataEnd[c] = cDataEnd;
                cur = cDataEnd;
            }
            this.coarseLevelCount = cLevels;
            this.coarseNodeCounts = nodeCounts;
            this.coarseImpactByteLens = impactLens;
            this.coarseMaxRowIdsPos = maxRowsPos;
            this.coarseImpactOffsetsPos = offPos;
            this.coarseImpactDataPos = dataPos;
            this.coarseImpactDataEnd = dataEnd;
            this.cachedCoarseNodeIdx = new int[cLevels];
            Arrays.fill(this.cachedCoarseNodeIdx, -1);
            this.cachedCoarseMaxRowId = new int[cLevels];
        }

        this.posDirStartPos = cur;
        long lastMaxPos = groupMaxPos + (long) (numGroups - 1) * Integer.BYTES;
        this.lastBlockMaxRowId = dirCursor.readIntAt(lastMaxPos);
        this.dirLoaded = true;
    }

    private void ensurePosDirectoryLoaded() throws IOException
    {
        if (posDirLoaded)
            return;
        if (!hasPositionsOnDisk)
            throw new CorruptIndexException("Missing token positions", sourcePath);
        if (!hasPositionsHandle())
        {
            String posPath = expectedPositionsPath != null ? expectedPositionsPath : sourcePath;
            throw new CorruptIndexException("Missing POSTING_POSITIONS file", posPath);
        }

        long posFileLen = positionsLength();
        String posPath = positionsPath();

        if (blockCount == 1)
        {
            ensureDirCursor();
            String dirPath = dirCursor.filePath();
            long dirLimit = dirLen > 0 ? footerOffset + dirLen : dirCursor.fileLength();
            if (footerOffset >= dirLimit)
                throw new CorruptIndexException("Truncated 1-block positions footer", dirPath);
            dirCursor.seek(footerOffset);
            long sectionStart = dirCursor.readUnsignedVInt();
            long blockPosLen = dirCursor.readUnsignedVInt();
            if (dirLen > 0 && dirCursor.position() != dirLimit)
                throw new CorruptIndexException("Invalid 1-block positions footer length: end=" + dirCursor.position() + ", expected=" + dirLimit, dirPath);
            if (sectionStart < 0L || blockPosLen <= 0L || sectionStart > posFileLen || blockPosLen > posFileLen - sectionStart)
                throw new CorruptIndexException("Invalid 1-block position range: start=" + sectionStart + ", len=" + blockPosLen
                                                + ", fileLength=" + posFileLen, posPath);
            this.posSectionStart = sectionStart;
            this.singleBlockPosLen = blockPosLen;
            this.posDirLoaded = true;
            return;
        }

        ensureDirectoryLoaded();
        String dirPath = dirCursor.filePath();
        if (!dirHasPositions)
            throw new CorruptIndexException("Missing DIR_FLAG_HAS_POSITIONS in posting skip directory", dirPath);
        long dirLimit = dirLen > 0 ? footerOffset + dirLen : dirCursor.fileLength();
        if (posDirStartPos < 0L || posDirStartPos >= dirLimit)
            throw new CorruptIndexException("Truncated trailing positions offset table", dirPath);

        dirCursor.seek(posDirStartPos);
        long sectionStart = dirCursor.readUnsignedVInt();
        if (dirCursor.position() >= dirLimit)
            throw new CorruptIndexException("Truncated trailing positions directory flags", dirPath);
        int posFlags = dirCursor.readUnsignedByte();
        if ((posFlags & ~DIR_FLAG_WIDE_OFFSETS) != 0)
            throw new CorruptIndexException("Unknown trailing positions directory flags 0x" + Integer.toHexString(posFlags), dirPath);
        if (sectionStart < 0L || sectionStart >= posFileLen)
            throw new CorruptIndexException("Invalid position section start " + sectionStart + " for file length " + posFileLen, posPath);

        boolean widePos = (posFlags & DIR_FLAG_WIDE_OFFSETS) != 0;
        long groupFirstPos;
        long afterGroupRels;
        if (dirGroupCount > 1)
        {
            if (widePos)
            {
                groupFirstPos = (dirCursor.position() + 7L) & ~7L;
                afterGroupRels = groupFirstPos + ((long) (dirGroupCount - 1) << 3);
            }
            else
            {
                groupFirstPos = (dirCursor.position() + 3L) & ~3L;
                afterGroupRels = groupFirstPos + (long) (dirGroupCount - 1) * Integer.BYTES;
            }
            if (afterGroupRels > dirLimit)
                throw new CorruptIndexException("Truncated trailing positions group offsets for " + dirGroupCount + " groups", dirPath);
        }
        else
        {
            groupFirstPos = dirCursor.position();
            afterGroupRels = groupFirstPos;
        }

        long pDataHdrPos = (afterGroupRels + 3L) & ~3L;
        if (pDataHdrPos + Integer.BYTES > dirLimit)
            throw new CorruptIndexException("Truncated trailing positions group data length", dirPath);
        int pDataLen = dirCursor.readIntAt(pDataHdrPos);
        if (pDataLen <= 0)
            throw new CorruptIndexException("Invalid trailing positions group data length " + pDataLen, dirPath);
        long pOffsetsPos = pDataHdrPos + Integer.BYTES;
        long pDataPos = pOffsetsPos + (long) dirGroupCount * Integer.BYTES;
        long pDataEnd = pDataPos + pDataLen;
        if (pDataEnd > dirLimit || (dirLen > 0 && pDataEnd != dirLimit))
            throw new CorruptIndexException("Invalid trailing positions offset table end " + pDataEnd + " (dirLimit=" + dirLimit + ')', dirPath);

        this.posSectionStart = sectionStart;
        this.widePosDirOffsets = widePos;
        this.posDirGroupFirstRelsPos = groupFirstPos;
        this.posDirGroupDataOffsetsPos = pOffsetsPos;
        this.posDirGroupDataPos = pDataPos;
        this.posDirGroupDataLen = pDataLen;
        this.posDirLoaded = true;
    }

    private void resolvePosBlockRange(int blockIdx, long[] outStartEnd) throws IOException
    {
        if (blockCount == 1)
        {
            outStartEnd[0] = posSectionStart;
            outStartEnd[1] = posSectionStart + singleBlockPosLen;
            return;
        }
        int gIdx = blockIdx >>> SKIP_FANOUT_SHIFT;
        int slot = blockIdx & SKIP_FANOUT_MASK;
        ensurePosGroupDecoded(gIdx);
        outStartEnd[0] = cachedPosBlockStarts[slot];
        outStartEnd[1] = cachedPosBlockEnds[slot];
    }

    private void ensurePosGroupDecoded(int groupIdx) throws IOException
    {
        if (groupIdx == cachedPosGroupIdx)
            return;
        if (cachedPosBlockStarts == null)
        {
            cachedPosBlockStarts = new long[SKIP_FANOUT];
            cachedPosBlockEnds = new long[SKIP_FANOUT];
        }

        int blocksInGroup = Math.min(SKIP_FANOUT, blockCount - (groupIdx << SKIP_FANOUT_SHIFT));
        long firstRel = groupIdx == 0 ? 0L : readGroupFirstPosRel(groupIdx);
        long posFileLen = positionsLength();
        String posPath = positionsPath();
        String dirPath = dirCursor.filePath();

        long offPos = posDirGroupDataOffsetsPos + (long) groupIdx * Integer.BYTES;
        int relOff = dirCursor.readIntAt(offPos);
        if (relOff < 0 || relOff > posDirGroupDataLen)
            throw new CorruptIndexException("Invalid position group data offset " + relOff + " for group " + groupIdx, dirPath);

        int nextRelOff;
        if (groupIdx + 1 < dirGroupCount)
        {
            long nextOffPos = posDirGroupDataOffsetsPos + (long) (groupIdx + 1) * Integer.BYTES;
            nextRelOff = dirCursor.readIntAt(nextOffPos);
            if (nextRelOff < relOff || nextRelOff > posDirGroupDataLen)
                throw new CorruptIndexException("Invalid next position group data offset " + nextRelOff, dirPath);
        }
        else
        {
            nextRelOff = posDirGroupDataLen;
        }

        int groupByteLen = nextRelOff - relOff;
        long dataPos = posDirGroupDataPos + relOff;
        long curAbs = posSectionStart + firstRel;
        if (curAbs < posSectionStart || curAbs >= posFileLen)
            throw new CorruptIndexException("Invalid position group start " + curAbs + " for file length " + posFileLen, posPath);

        cachedPosGroupIdx = -1;
        int contiguous = groupByteLen > 0 ? dirCursor.contiguousOffset(dataPos, groupByteLen) : -1;
        if (contiguous >= 0)
        {
            ByteBuffer buf = dirCursor.currentBuffer();
            int p = contiguous;
            int lim = contiguous + groupByteLen;
            for (int s = 0; s < blocksInGroup; s++)
            {
                long blockLen;
                byte b0 = p < lim ? buf.get(p) : -1;
                if (b0 >= 0)
                {
                    blockLen = b0;
                    p++;
                }
                else
                {
                    blockLen = V10PageCursor.readVLong(buf, p, lim, dirPath);
                    p += V10PageCursor.unsignedVIntSize(buf, p);
                }
                if (blockLen <= 0L || blockLen > posFileLen - curAbs)
                    throw new CorruptIndexException("Invalid position block range: start=" + curAbs + ", len=" + blockLen
                                                    + ", fileLength=" + posFileLen, posPath);
                long nextAbs = curAbs + blockLen;
                cachedPosBlockStarts[s] = curAbs;
                cachedPosBlockEnds[s] = nextAbs;
                curAbs = nextAbs;
            }
            if (p != lim)
                throw new CorruptIndexException("Position group data length mismatch for group " + groupIdx, dirPath);
        }
        else
        {
            dirCursor.seek(dataPos);
            long groupEnd = dataPos + groupByteLen;
            for (int s = 0; s < blocksInGroup; s++)
            {
                long blockLen = dirCursor.readUnsignedVInt();
                if (blockLen <= 0L || blockLen > posFileLen - curAbs)
                    throw new CorruptIndexException("Invalid position block range: start=" + curAbs + ", len=" + blockLen
                                                    + ", fileLength=" + posFileLen, posPath);
                long nextAbs = curAbs + blockLen;
                cachedPosBlockStarts[s] = curAbs;
                cachedPosBlockEnds[s] = nextAbs;
                curAbs = nextAbs;
            }
            if (dirCursor.position() != groupEnd)
                throw new CorruptIndexException("Position group data length mismatch for group " + groupIdx, dirPath);
        }

        if (groupIdx + 1 < dirGroupCount)
        {
            long expectedNext = posSectionStart + readGroupFirstPosRel(groupIdx + 1);
            if (curAbs != expectedNext)
                throw new CorruptIndexException("Position group boundary mismatch: actual=" + curAbs + ", expected=" + expectedNext, posPath);
        }
        cachedPosGroupIdx = groupIdx;
    }

    private long readGroupFirstPosRel(int groupIdx) throws IOException
    {
        long rel;
        if (widePosDirOffsets)
        {
            long pos = posDirGroupFirstRelsPos + ((long) (groupIdx - 1) << 3);
            rel = dirCursor.readLongAt(pos);
        }
        else
        {
            long pos = posDirGroupFirstRelsPos + (long) (groupIdx - 1) * Integer.BYTES;
            rel = dirCursor.readIntAt(pos) & 0xFFFFFFFFL;
        }
        long posFileLen = positionsLength();
        if (rel < 0L || posSectionStart > posFileLen || rel >= posFileLen - posSectionStart)
            throw new CorruptIndexException("Invalid group position offset: sectionStart=" + posSectionStart + ", rel=" + rel
                                            + ", fileLength=" + posFileLen + " for group " + groupIdx, positionsPath());
        return rel;
    }

    private int findBlockInDirectory(int lo, int targetRowID) throws IOException
    {
        if (lastBlockMaxRowId < targetRowID)
            return blockCount;

        int gLo = lo >>> SKIP_FANOUT_SHIFT;
        if (gLo == cachedGroupIdx && cachedGroupMaxRows[cachedGroupBlocks - 1] >= targetRowID)
        {
            int slot = lo & SKIP_FANOUT_MASK;
            int limit = cachedGroupBlocks;
            int[] gMax = cachedGroupMaxRows;
            while (slot < limit && gMax[slot] < targetRowID)
                slot++;
            return (gLo << SKIP_FANOUT_SHIFT) + slot;
        }

        int gHi = dirGroupCount - 1;
        if (readGroupMaxRowId(gLo) < targetRowID)
        {
            if (coarseLevelCount > 1)
            {
                // Narrow group range top-down through L2..Lk before binary searching groupMaxRowIds.
                for (int c = coarseLevelCount - 1; c >= 1; c--)
                {
                    int gShift = c * SKIP_FANOUT_SHIFT;
                    int nLo = gLo >>> gShift;
                    int nHi = Math.min(gHi >>> gShift, coarseNodeCounts[c] - 1);
                    if (coarseMaxRowId(c, nLo) < targetRowID)
                    {
                        nLo++;
                        while (nLo < nHi)
                        {
                            int mid = (nLo + nHi) >>> 1;
                            if (coarseMaxRowId(c, mid) < targetRowID)
                                nLo = mid + 1;
                            else
                                nHi = mid;
                        }
                        gLo = nLo << gShift;
                    }
                    int endG = ((nLo + 1) << gShift) - 1;
                    if (endG < gHi)
                        gHi = endG;
                }
            }
            if (readGroupMaxRowId(gLo) < targetRowID)
            {
                gLo++;
                while (gLo < gHi)
                {
                    int mid = (gLo + gHi) >>> 1;
                    if (readGroupMaxRowId(mid) < targetRowID)
                        gLo = mid + 1;
                    else
                        gHi = mid;
                }
            }
            lo = gLo << SKIP_FANOUT_SHIFT;
        }

        ensureGroupDecoded(gLo);
        int slot = lo & SKIP_FANOUT_MASK;
        int limit = cachedGroupBlocks;
        int[] gMax = cachedGroupMaxRows;
        while (slot < limit && gMax[slot] < targetRowID)
            slot++;
        return (gLo << SKIP_FANOUT_SHIFT) + slot;
    }

    private int readGroupMaxRowId(int groupIdx) throws IOException
    {
        if (groupIdx == cachedGroupIdx)
            return cachedGroupMaxRows[cachedGroupBlocks - 1];
        if (groupIdx == dirGroupCount - 1)
            return lastBlockMaxRowId;
        long pos = dirGroupMaxRowIdsPos + (long) groupIdx * Integer.BYTES;
        return dirCursor.readIntAt(pos);
    }

    private long readGroupFirstBlockRel(int groupIdx) throws IOException
    {
        long rel;
        if (wideDirOffsets)
        {
            long pos = dirGroupFirstBlockRelsPos + ((long) (groupIdx - 1) << 3);
            rel = dirCursor.readLongAt(pos);
        }
        else
        {
            long pos = dirGroupFirstBlockRelsPos + (long) (groupIdx - 1) * Integer.BYTES;
            rel = dirCursor.readIntAt(pos) & 0xFFFFFFFFL;
        }
        if (rel < 0L || blocksStart + rel >= footerOffset)
            throw new CorruptIndexException("Invalid group block offset " + (blocksStart + rel) + " for group " + groupIdx, dirCursor.filePath());
        return rel;
    }

    private void loadBlockAt(int blockIdx, long blockStart, int prevBlockMaxRowId) throws IOException
    {
        String path = cursor.filePath();
        if (blockStart < blocksStart || blockStart >= footerOffset)
            throw new CorruptIndexException("Posting block " + blockIdx + " out of range at " + blockStart, path);

        // Single-page contiguous fast path for full 128-row PFOR blocks (avoids 4-6 per-field cursor checks).
        int rel = cursor.contiguousOffset(blockStart, 1);
        if (rel >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int pageAvail = Math.min(buf.limit() - rel, cursor.currentPageRemaining(blockStart));
            int hdr = buf.get(rel) & 0xFF;
            if (hdr != BLOCK_TAIL_VINT && pageAvail >= 16)
            {
                int bw = hdr & Bp128.PFOR_BW_MASK;
                if (bw > Bp128.MAX_BIT_WIDTH)
                    throw new CorruptIndexException("Invalid PFOR-128 bitWidth " + bw, path);
                int lim = rel + pageAvail;
                int p = rel + 1;
                int firstDelta;
                byte fd0 = buf.get(p);
                if (fd0 >= 0)
                {
                    firstDelta = fd0;
                    p++;
                }
                else
                {
                    firstDelta = V10PageCursor.readVInt(buf, p, lim, path);
                    p += V10PageCursor.unsignedVIntSize(buf, p);
                }
                int minDelta;
                if ((hdr & Bp128.PFOR_FLAG_MIN_DELTA_1) != 0)
                {
                    minDelta = 1;
                }
                else
                {
                    byte md0 = buf.get(p);
                    if (md0 >= 0)
                    {
                        minDelta = md0;
                        p++;
                    }
                    else
                    {
                        minDelta = V10PageCursor.readVInt(buf, p, lim, path);
                        p += V10PageCursor.unsignedVIntSize(buf, p);
                    }
                }
                boolean hasExc = (hdr & Bp128.PFOR_FLAG_HAS_EXCEPTIONS) != 0;
                boolean wideExc = (hdr & Bp128.PFOR_FLAG_WIDE_EXCEPTIONS) != 0;
                int excCount = 0;
                if (hasExc)
                {
                    excCount = buf.get(p++) & 0xFF;
                    if (excCount < 1 || excCount > Bp128.MAX_PFOR_EXCEPTIONS)
                        throw new CorruptIndexException("Invalid PFOR-128 exception count " + excCount, path);
                }
                int payloadBytes = (bw << 4) + excCount * (wideExc ? 5 : 2);
                int needAfter = hasFrequenciesOnDisk ? 5 : 0;
                if (p + payloadBytes + needAfter <= lim)
                {
                    int firstRowId = blockIdx == 0 ? firstDelta : (prevBlockMaxRowId + 1 + firstDelta);
                    ensureWordScratch();
                    p = Bp128.unpackPforDeltaFromBuffer(buf, p, bw, excCount, wideExc, firstRowId, minDelta, rows, wordScratch, path);
                    if (hasFrequenciesOnDisk)
                    {
                        int freqPayloadLen;
                        byte fl0 = buf.get(p);
                        if (fl0 >= 0)
                        {
                            freqPayloadLen = fl0;
                            p++;
                        }
                        else
                        {
                            freqPayloadLen = V10PageCursor.readVInt(buf, p, lim, path);
                            p += V10PageCursor.unsignedVIntSize(buf, p);
                        }
                        long afterHeader = blockStart + (p - rel);
                        if (freqPayloadLen == 0)
                        {
                            pendingFreqPos = -1L;
                            pendingFreqCount = BP128_SIZE;
                            freqState = FREQ_STATE_CONSTANT;
                            constantFreq = 1;
                            nextBlockPos = afterHeader;
                        }
                        else
                        {
                            long afterFreq = afterHeader + freqPayloadLen;
                            if (afterFreq > footerOffset)
                                throw new CorruptIndexException("Frequency payload extends past posting list end", path);
                            pendingFreqPos = afterHeader;
                            pendingFreqCount = BP128_SIZE;
                            freqState = FREQ_STATE_UNLOADED;
                            constantFreq = 1;
                            nextBlockPos = afterFreq;
                        }
                        cursor.seek(afterHeader);
                    }
                    else
                    {
                        long afterRows = blockStart + (p - rel);
                        pendingFreqPos = -1L;
                        pendingFreqCount = 0;
                        freqState = FREQ_STATE_CONSTANT;
                        constantFreq = 1;
                        nextBlockPos = afterRows;
                        cursor.seek(afterRows);
                    }
                    startBlock(blockIdx, BP128_SIZE);
                    return;
                }
            }
        }

        if (cursor.position() != blockStart)
            cursor.seek(blockStart);
        int hdr = cursor.readUnsignedByte();
        int count;
        if (hdr == BLOCK_TAIL_VINT)
        {
            count = cursor.readUnsignedByte();
            if (count <= 0 || count >= BP128_SIZE)
                throw new CorruptIndexException("Invalid tail block count " + count, path);
            int firstDelta = cursor.readUnsignedVInt32();
            int cur = blockIdx == 0 ? firstDelta : (prevBlockMaxRowId + 1 + firstDelta);
            rows[0] = cur;
            for (int i = 1; i < count; i++)
            {
                cur += cursor.readUnsignedVInt32() + 1;
                rows[i] = cur;
            }
        }
        else
        {
            int firstDelta = cursor.readUnsignedVInt32();
            int firstRowId = blockIdx == 0 ? firstDelta : (prevBlockMaxRowId + 1 + firstDelta);
            int minDelta = (hdr & Bp128.PFOR_FLAG_MIN_DELTA_1) != 0 ? 1 : cursor.readUnsignedVInt32();
            ensurePackedScratch();
            Bp128.unpackPforDeltaWithHeader(hdr, cursor, firstRowId, minDelta, rows, packedScratch, wordScratch);
            count = BP128_SIZE;
        }

        if (hasFrequenciesOnDisk)
        {
            int freqPayloadLen = cursor.readUnsignedVInt32();
            if (freqPayloadLen == 0)
            {
                pendingFreqPos = -1L;
                pendingFreqCount = count;
                freqState = FREQ_STATE_CONSTANT;
                constantFreq = 1;
                nextBlockPos = cursor.position();
            }
            else
            {
                long freqStart = cursor.position();
                long afterFreq = freqStart + freqPayloadLen;
                if (afterFreq > footerOffset)
                    throw new CorruptIndexException("Frequency payload extends past posting list end", path);
                pendingFreqPos = freqStart;
                pendingFreqCount = count;
                freqState = FREQ_STATE_UNLOADED;
                constantFreq = 1;
                nextBlockPos = afterFreq;
            }
        }
        else
        {
            pendingFreqPos = -1L;
            pendingFreqCount = 0;
            freqState = FREQ_STATE_CONSTANT;
            constantFreq = 1;
            nextBlockPos = cursor.position();
        }

        startBlock(blockIdx, count);
    }

    private void startBlock(int blockIdx, int count)
    {
        rowPos = 0;
        rowLimit = count;
        currentBlockIdx = blockIdx;
        postingsDecoded += count;
    }

    @Override
    public int frequency()
    {
        if (!readFrequencies)
            return 1;
        if (freqState == FREQ_STATE_CONSTANT)
            return constantFreq;
        if (freqState == FREQ_STATE_UNLOADED)
            loadPendingFrequencies();
        if (freqState == FREQ_STATE_CONSTANT)
            return constantFreq;
        int idx = rowPos - 1;
        return idx >= 0 && idx < pendingFreqCount ? freqs[idx] : 1;
    }

    private void loadPendingFrequencies()
    {
        try
        {
            if (cursor.position() != pendingFreqPos)
                cursor.seek(pendingFreqPos);
            int fMode = cursor.readUnsignedByte();
            if (fMode == FREQ_MODE_ALL_ONE)
            {
                constantFreq = 1;
                freqState = FREQ_STATE_CONSTANT;
                return;
            }
            if (fMode == FREQ_MODE_CONSTANT)
            {
                constantFreq = cursor.readUnsignedVInt32();
                freqState = FREQ_STATE_CONSTANT;
                return;
            }
            if (freqs == null)
                freqs = new int[BP128_SIZE];
            if (fMode == FREQ_MODE_PFOR128_MIN1)
            {
                if (pendingFreqCount != BP128_SIZE)
                    throw new CorruptIndexException("PFOR-128 frequencies require 128 postings, got " + pendingFreqCount, cursor.filePath());
                ensurePackedScratch();
                Bp128.unpackPfor(cursor, 1, freqs, packedScratch, wordScratch);
            }
            else if (fMode == FREQ_MODE_PFOR128)
            {
                if (pendingFreqCount != BP128_SIZE)
                    throw new CorruptIndexException("PFOR-128 frequencies require 128 postings, got " + pendingFreqCount, cursor.filePath());
                int minFreq = cursor.readUnsignedVInt32();
                ensurePackedScratch();
                Bp128.unpackPfor(cursor, minFreq, freqs, packedScratch, wordScratch);
            }
            else if (fMode == FREQ_MODE_VINT)
            {
                for (int i = 0; i < pendingFreqCount; i++)
                    freqs[i] = cursor.readUnsignedVInt32();
            }
            else
            {
                throw new CorruptIndexException("Unknown posting frequency mode " + fMode, cursor.filePath());
            }
            freqState = FREQ_STATE_ARRAY;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException("Failed decoding posting frequencies from " + cursor.filePath(), e);
        }
    }

    private void ensurePosCursor() throws IOException
    {
        ensurePosDirectoryLoaded();
        if (posCursor == null)
        {
            posSource = new V10RebuffererPageSource(positionsFile, forScan);
            posCursor = new V10PageCursor(posSource);
        }
    }

    private void prepareRowPositions(int targetRow) throws IOException
    {
        if (currentBlockIdx < 0 || targetRow < 0 || targetRow >= rowLimit)
            throw new IllegalStateException("No current posting row");
        ensurePosCursor();

        if (posBlockIdx != currentBlockIdx)
        {
            if (isInMemory)
            {
                posBlockStart = posSectionStart;
                posBlockEnd = posSectionStart + singleBlockPosLen;
            }
            else
            {
                if (posRangeScratch == null)
                    posRangeScratch = new long[2];
                resolvePosBlockRange(currentBlockIdx, posRangeScratch);
                posBlockStart = posRangeScratch[0];
                posBlockEnd = posRangeScratch[1];
            }
            posBlockIdx = currentBlockIdx;
            posCursorOffset = posBlockStart;
            posRowInBlock = 0;
            posStreamRow = -1;
            posStreamRemaining = 0;
            if (posAccumScratch == null)
                posAccumScratch = new int[1];
            posAccumScratch[0] = 0;
        }

        if (posStreamRow == targetRow)
            return;

        if (targetRow < posRowInBlock)
            throw new IllegalStateException("Cannot seek backwards within position block: cur=" + posRowInBlock + ", target=" + targetRow);

        long valuesToSkip = 0L;
        if (posStreamRow >= 0 && posStreamRemaining > 0)
        {
            valuesToSkip += posStreamRemaining;
            posStreamRemaining = 0;
        }
        for (int r = posRowInBlock; r < targetRow; r++)
        {
            int f = currentBlockFreqInternal(r);
            if (f <= 0)
                throw new CorruptIndexException("Invalid posting frequency " + f + " at row " + r, sourcePath);
            valuesToSkip += f;
        }

        if (valuesToSkip > 0L)
        {
            if (positionBytesSkipped == null)
                positionBytesSkipped = new long[1];
            long remainingBudget = maxPositionSkipBytes == Long.MAX_VALUE
                                   ? Long.MAX_VALUE
                                   : Math.max(0L, maxPositionSkipBytes - positionBytesSkipped[0]);
            posCursorOffset = V10PositionsCodec.skipLeb128Cursor(posCursor, posCursorOffset, posBlockEnd,
                                                                 valuesToSkip, remainingBudget,
                                                                 positionAbortCheck, positionBytesSkipped);
            if (posCursorOffset >= posBlockEnd)
                throw new CorruptIndexException("Position block ended before row " + targetRow
                                                + " (offset=" + posCursorOffset + ", blockEnd=" + posBlockEnd + ')',
                                                positionsPath());
        }

        int targetFreq = currentBlockFreqInternal(targetRow);
        if (targetFreq <= 0)
            throw new CorruptIndexException("Invalid posting frequency " + targetFreq + " at row " + targetRow, sourcePath);

        posStreamRow = targetRow;
        posStreamRemaining = targetFreq;
        if (posAccumScratch == null)
            posAccumScratch = new int[1];
        posAccumScratch[0] = 0;
        posRowInBlock = targetRow + 1;
    }

    @Override
    public int[] positions() throws IOException
    {
        if (inlineSingletonPos >= 0)
        {
            if (rowPos != 1)
                throw new IllegalStateException("No current posting row");
            if (currentPositions == null)
            {
                if (inlineSingletonConsumed)
                    throw new IllegalStateException("Positions for singleton row were already read");
                currentPositions = new int[]{ inlineSingletonPos };
                inlineSingletonConsumed = true;
            }
            return currentPositions;
        }
        int targetRow = rowPos - 1;
        if (currentBlockIdx < 0 || targetRow < 0 || targetRow >= rowLimit)
            throw new IllegalStateException("No current posting row");
        if (currentBlockIdx == lastPositionsBlockIdx && targetRow == lastPositionsRow && currentPositions != null)
            return currentPositions;
        int freq = currentBlockFreqInternal(targetRow);
        if (freq <= 0)
            throw new CorruptIndexException("Invalid posting frequency " + freq, sourcePath);
        int[] result = new int[freq];
        readPositions(result);
        currentPositions = result;
        lastPositionsBlockIdx = currentBlockIdx;
        lastPositionsRow = targetRow;
        return result;
    }

    @Override
    public int readPositions(int[] dst) throws IOException
    {
        if (inlineSingletonPos >= 0)
        {
            if (rowPos != 1)
                throw new IllegalStateException("No current posting row");
            if (inlineSingletonConsumed)
                throw new IllegalStateException("Positions for singleton row were already read");
            if (dst.length < 1)
                throw new IllegalArgumentException("Destination buffer length " + dst.length + " is smaller than frequency 1");
            dst[0] = inlineSingletonPos;
            inlineSingletonConsumed = true;
            currentPositions = null;
            return 1;
        }
        int targetRow = rowPos - 1;
        prepareRowPositions(targetRow);
        int freq = currentBlockFreqInternal(targetRow);
        if (posStreamRemaining != freq)
            throw new IllegalStateException("Positions for current row were already partially or fully read");
        if (dst.length < freq)
            throw new IllegalArgumentException("Destination buffer length " + dst.length + " is smaller than frequency " + freq);
        currentPositions = null;
        lastPositionsRow = -1;
        return readPositionsPrepared(dst, 0, freq, targetRow);
    }

    @Override
    public int readPositions(int[] dst, int off, int maxCount) throws IOException
    {
        if (off < 0 || maxCount < 0 || off > dst.length - maxCount)
            throw new IllegalArgumentException("Invalid destination slice [" + off + ", " + maxCount + ") for length " + dst.length);
        if (inlineSingletonPos >= 0)
        {
            if (rowPos != 1)
                throw new IllegalStateException("No current posting row");
            if (inlineSingletonConsumed || maxCount == 0)
                return 0;
            dst[off] = inlineSingletonPos;
            inlineSingletonConsumed = true;
            return 1;
        }
        int targetRow = rowPos - 1;
        prepareRowPositions(targetRow);
        return readPositionsPrepared(dst, off, maxCount, targetRow);
    }

    private int readPositionsPrepared(int[] dst, int off, int maxCount, int targetRow) throws IOException
    {
        if (posStreamRemaining == 0 || maxCount == 0)
            return 0;

        int take = Math.min(maxCount, posStreamRemaining);
        posCursorOffset = V10PositionsCodec.readPositionsCursor(posCursor, posCursorOffset, posBlockEnd,
                                                                take, dst, off, posAccumScratch, positionAbortCheck);
        posStreamRemaining -= take;
        if (posStreamRemaining == 0 && targetRow == rowLimit - 1 && posCursorOffset != posBlockEnd)
        {
            throw new CorruptIndexException("Position block boundary mismatch at block " + posBlockIdx
                                            + ": cursor=" + posCursorOffset + ", blockEnd=" + posBlockEnd,
                                            positionsPath());
        }
        return take;
    }

    @Override
    public int nextPosition() throws IOException
    {
        if (singlePosScratch == null)
            singlePosScratch = new int[1];
        int n = readPositions(singlePosScratch, 0, 1);
        return n == 0 ? -1 : singlePosScratch[0];
    }

    private void ensureWordScratch()
    {
        if (wordScratch == null)
            wordScratch = new int[BP128_SIZE];
    }

    private void ensurePackedScratch()
    {
        if (packedScratch == null)
            packedScratch = new byte[BP128_SIZE * Integer.BYTES];
        ensureWordScratch();
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        if (listener != null)
            listener.postingDecoded(postingsDecoded);
        try
        {
            if (ownsCursor && source != null)
                source.close();
        }
        finally
        {
            try
            {
                if (dirSource != null && dirSource != source)
                    dirSource.close();
            }
            finally
            {
                if (ownsPosCursor && posSource != null)
                    posSource.close();
            }
        }
    }

    /** Minimal singleton posting list avoiding external-reader object overhead. */
    private static final class SingletonPostingList implements PostingList, InMemoryView
    {
        private final int initialRowId;
        private int rowId;
        private final int freq;
        @Nullable
        private final QueryEventListener.PostingListEventListener listener;

        SingletonPostingList(int rowId,
                             int freq,
                             @Nullable QueryEventListener.PostingListEventListener listener)
        {
            this.initialRowId = rowId;
            this.rowId = rowId;
            this.freq = freq;
            this.listener = listener;
        }

        @Override
        public int count()
        {
            return 1;
        }

        @Override
        public int rowAt(int idx)
        {
            return initialRowId;
        }

        @Override
        public int freqAt(int idx)
        {
            return freq;
        }

        @Override
        public void reset()
        {
            rowId = initialRowId;
        }

        @Override
        public int nextPosting()
        {
            int r = rowId;
            if (r == END_OF_STREAM)
                return END_OF_STREAM;
            rowId = END_OF_STREAM;
            return r;
        }

        @Override
        public int advance(int targetRowID)
        {
            if (listener != null)
                listener.onAdvance();
            int r = rowId;
            if (r == END_OF_STREAM)
                return END_OF_STREAM;
            rowId = END_OF_STREAM;
            return r >= targetRowID ? r : END_OF_STREAM;
        }

        @Override
        public int markInto(int firstRow, int endRow, long[] bits, int bitBase, @Nullable QueryContext queryContext)
        {
            if (firstRow >= endRow)
                return firstRow;
            int bit = firstRow - bitBase;
            bits[bit >>> 6] |= 1L << bit;
            rowId = END_OF_STREAM;
            return END_OF_STREAM;
        }

        @Override
        public int frequency()
        {
            return freq;
        }

        @Override
        public int size()
        {
            return 1;
        }
    }

    /** Compact inline-array posting list with binary-search advance and optional frequencies. */
    private static final class InlineArrayPostingList implements PostingList, InMemoryView
    {
        private final int[] rows;
        @Nullable
        private final int[] freqs;
        private final int count;
        @Nullable
        private final QueryEventListener.PostingListEventListener listener;
        private int pos;

        InlineArrayPostingList(int[] rows,
                               @Nullable int[] freqs,
                               int count,
                               @Nullable QueryEventListener.PostingListEventListener listener)
        {
            this.rows = rows;
            this.freqs = freqs;
            this.count = count;
            this.listener = listener;
        }

        @Override
        public int count()
        {
            return count;
        }

        @Override
        public int rowAt(int idx)
        {
            return rows[idx];
        }

        @Override
        public int freqAt(int idx)
        {
            return freqs != null ? freqs[idx] : 1;
        }

        @Override
        public void reset()
        {
            pos = 0;
        }

        @Override
        public int nextPosting()
        {
            int p = pos;
            if (p < count)
            {
                pos = p + 1;
                return rows[p];
            }
            return END_OF_STREAM;
        }

        @Override
        public int advance(int targetRowID)
        {
            if (listener != null)
                listener.onAdvance();
            int lo = pos;
            int hi = count - 1;
            if (lo > hi || rows[hi] < targetRowID)
            {
                pos = count;
                return END_OF_STREAM;
            }
            if (rows[lo] >= targetRowID)
            {
                pos = lo + 1;
                return rows[lo];
            }
            int step = 1;
            int probe = lo + 1;
            while (probe < hi && rows[probe] < targetRowID)
            {
                lo = probe;
                step <<= 1;
                probe = lo + step;
            }
            if (probe < hi)
                hi = probe;
            lo++;
            while (lo < hi)
            {
                int mid = (lo + hi) >>> 1;
                if (rows[mid] < targetRowID)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            pos = lo + 1;
            return rows[lo];
        }

        @Override
        public int markInto(int firstRow, int endRow, long[] bits, int bitBase, @Nullable QueryContext queryContext)
        {
            if (firstRow >= endRow)
                return firstRow;
            int bit = firstRow - bitBase;
            bits[bit >>> 6] |= 1L << bit;
            int[] r = this.rows;
            int lim = this.count;
            for (int i = this.pos; i < lim; i++)
            {
                int row = r[i];
                if (row >= endRow)
                {
                    this.pos = i + 1;
                    return row;
                }
                int b = row - bitBase;
                bits[b >>> 6] |= 1L << b;
            }
            this.pos = lim;
            return END_OF_STREAM;
        }

        @Override
        public int frequency()
        {
            int idx = pos - 1;
            return freqs != null && idx >= 0 && idx < count ? freqs[idx] : 1;
        }

        @Override
        public int size()
        {
            return count;
        }
    }

    /** Bitset-backed posting list used when wide range collection spills to a bounded bitset. */
    private static final class BitsetPostingList implements PostingList
    {
        private final long[] words;
        private final int wordCount;
        private final int baseRowId;
        private final int count;
        private int wordIdx = 0;
        private long curWord;

        BitsetPostingList(long[] words, int wordCount, int baseRowId, int count)
        {
            this.words = words;
            this.wordCount = wordCount;
            this.baseRowId = baseRowId;
            this.count = count;
            this.curWord = wordCount > 0 ? words[0] : 0L;
        }

        @Override
        public int nextPosting()
        {
            long w = curWord;
            int wi = wordIdx;
            while (w == 0L)
            {
                wi++;
                if (wi >= wordCount)
                {
                    wordIdx = wordCount;
                    curWord = 0L;
                    return END_OF_STREAM;
                }
                w = words[wi];
            }
            int bit = Long.numberOfTrailingZeros(w);
            curWord = w & (w - 1L);
            wordIdx = wi;
            return baseRowId + (wi << 6) + bit;
        }

        @Override
        public int advance(int targetRowID)
        {
            if (wordIdx >= wordCount)
                return END_OF_STREAM;
            int rel = targetRowID - baseRowId;
            if (rel <= 0)
                return nextPosting();
            int targetWord = rel >>> 6;
            if (targetWord >= wordCount)
            {
                wordIdx = wordCount;
                curWord = 0L;
                return END_OF_STREAM;
            }
            long mask = -1L << (rel & 63);
            if (targetWord > wordIdx)
            {
                wordIdx = targetWord;
                curWord = words[targetWord] & mask;
            }
            else if (targetWord == wordIdx)
            {
                curWord &= mask;
            }
            return nextPosting();
        }

        @Override
        public int size()
        {
            return count;
        }
    }
}
