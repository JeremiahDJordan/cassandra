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
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_HAS_POSITIONS;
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
 * range, and lazy streaming external PFOR-128 posting lists.
 * <p>
 * External lists defer loading block 0 until the first {@link #nextPosting()} call (reading straight from
 * {@code blocksStart} with zero footer I/O on sequential scans), while {@link #advance(int)} and
 * {@link #findBlock(int, int)} jump directly to the factor-8 grouped delta-VInt skip directory at
 * {@code footerOffset}. Its Pareto impacts are only decoded by {@link #loadBlockImpacts} and
 * {@link #loadCoarseImpacts}.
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

    private final FileHandle postingsFile;
    private final V10RebuffererPageSource source;
    private final V10PageCursor cursor;
    @Nullable
    private final QueryEventListener.PostingListEventListener listener;
    private final long blocksStart;
    private final long footerOffset;
    private final int totalCount;
    private final int blockCount;
    private final boolean hasFrequenciesOnDisk;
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
    private int coarseLevelCount = 0;
    private int dirGroupCount = 0;
    private int dirGroupDataLen = 0;
    private int lastBlockMaxRowId = -1;
    private long dirGroupMaxRowIdsPos = -1L;
    private long dirGroupFirstBlockRelsPos = -1L;
    private long dirGroupDataOffsetsPos = -1L;
    private long dirGroupDataPos = -1L;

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

    private int currentBlockIdx = -1;
    private long nextBlockPos;
    private boolean exhausted = false;
    private boolean closed = false;
    private long postingsDecoded;

    private final int[] rows = new int[BP128_SIZE];
    private int rowPos = 0;
    private int rowLimit = 0;

    // Lazily decoded per-block frequencies (scratch array retained across constant/all-one blocks)
    private long pendingFreqPos = -1L;
    private int pendingFreqCount = 0;
    private boolean hasPositions;
    private int positionRow;
    private int[] currentPositions;
    private int freqState = FREQ_STATE_CONSTANT;
    private int constantFreq = 1;
    private int[] freqs;

    private byte[] packedScratch;
    private int[] wordScratch;

    private V10PostingList(FileHandle postingsFile,
                           V10RebuffererPageSource source,
                           long blocksStart,
                           long footerOffset,
                           int totalCount,
                           boolean hasFrequenciesOnDisk,
                           boolean readFrequencies,
                           boolean forScan,
                           @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        this.postingsFile = postingsFile;
        this.source = source;
        this.cursor = new V10PageCursor(source);
        this.blocksStart = blocksStart;
        this.footerOffset = footerOffset;
        this.totalCount = totalCount;
        this.blockCount = (totalCount + BP128_SIZE - 1) >>> 7;
        this.hasFrequenciesOnDisk = hasFrequenciesOnDisk;
        this.readFrequencies = readFrequencies && hasFrequenciesOnDisk;
        this.forScan = forScan;
        this.listener = listener;
        this.nextBlockPos = blocksStart;

        String path = cursor.filePath();
        if (totalCount <= 0 || blocksStart < 0L || footerOffset <= blocksStart || footerOffset > cursor.fileLength())
            throw new CorruptIndexException("Invalid external posting list bounds: start=" + blocksStart
                                            + ", footer=" + footerOffset + ", count=" + totalCount, path);
    }

    public static PostingList singleton(int rowId, @Nullable QueryEventListener.PostingListEventListener listener)
    {
        return new SingletonPostingList(rowId, 1, listener);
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
        V10RebuffererPageSource source = new V10RebuffererPageSource(postingsFile, forScan);
        try
        {
            return new V10PostingList(postingsFile, source, blocksStart, footerOffset, totalCount, hasFrequenciesOnDisk, readFrequencies, forScan, listener);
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
        return decodeInlineList(data, off, limit, hasFrequencies, readFrequencies, false, listener, filePath);
    }

    public static PostingList decodeInlineList(ByteBuffer data, int off, int limit, boolean hasFrequencies,
                                               boolean readFrequencies, boolean readPositions,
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

        if (count == 1 && !readPositions)
        {
            int freq = 1;
            if (hasFreqPayload && readFrequencies)
            {
                if (p >= limit)
                    throw new CorruptIndexException("Truncated inline posting frequency mode", filePath);
                int fMode = data.get(p++) & 0x7F;
                if (fMode == INLINE_FREQ_RAW_BYTE)
                {
                    if (p >= limit)
                        throw new CorruptIndexException("Truncated inline raw byte frequency", filePath);
                    freq = data.get(p) & 0xFF;
                }
                else if (fMode == INLINE_FREQ_VINT)
                {
                    freq = V10PageCursor.readVInt(data, p, limit, filePath);
                }
                else if (fMode != INLINE_FREQ_ALL_ONE)
                {
                    throw new CorruptIndexException("Unknown inline posting frequency mode " + fMode, filePath);
                }
            }
            return new SingletonPostingList(firstRow, freq, listener);
        }

        int[] rows = new int[count];
        rows[0] = firstRow;
        int cur = firstRow;
        for (int i = 1; i < count; i++)
        {
            int deltaMinus1 = V10PageCursor.readVInt(data, p, limit, filePath);
            p += V10PageCursor.unsignedVIntSize(data, p);
            cur += deltaMinus1 + 1;
            rows[i] = cur;
        }

        int[] freqs = null;
        boolean hasPositions = false;
        if (hasFreqPayload && readFrequencies)
        {
            if (p >= limit)
                throw new CorruptIndexException("Truncated inline posting frequency mode", filePath);
            int fMode = data.get(p++) & 0xFF;
            hasPositions = (fMode & FREQ_HAS_POSITIONS) != 0;
            fMode &= ~FREQ_HAS_POSITIONS;
            if (fMode == INLINE_FREQ_SPARSE)
            {
                if (p >= limit)
                    throw new CorruptIndexException("Truncated inline sparse frequency count", filePath);
                int gt1Count = data.get(p++) & 0xFF;
                if (gt1Count <= 0 || gt1Count > count)
                    throw new CorruptIndexException("Invalid inline sparse frequency count " + gt1Count, filePath);
                freqs = new int[count];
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
            }
            else if (fMode == INLINE_FREQ_RAW_BYTE)
            {
                if (limit - p < count)
                    throw new CorruptIndexException("Truncated inline raw byte frequencies for count " + count, filePath);
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                    freqs[i] = data.get(p++) & 0xFF;
            }
            else if (fMode == INLINE_FREQ_VINT)
            {
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                {
                    freqs[i] = V10PageCursor.readVInt(data, p, limit, filePath);
                    p += V10PageCursor.unsignedVIntSize(data, p);
                }
            }
            else if (fMode != INLINE_FREQ_ALL_ONE)
            {
                throw new CorruptIndexException("Unknown inline posting frequency mode " + fMode, filePath);
            }
        }
        InlineArrayPostingList result = new InlineArrayPostingList(rows, freqs, count, listener);
        if (readPositions)
        {
            if (!hasPositions)
                throw new CorruptIndexException("Missing inline token positions", filePath);
            // The dictionary releases its leaf buffer when the lookup returns.
            result.positions = new int[count][];
            for (int i = 0; i < count; i++)
            {
                int frequency = result.freqAt(i);
                if (frequency <= 0 || frequency > limit - p)
                    throw new CorruptIndexException("Invalid inline position count " + frequency, filePath);
                int[] occurrences = result.positions[i] = new int[frequency];
                int position = 0;
                for (int j = 0; j < frequency; j++)
                {
                    position += V10PageCursor.readVInt(data, p, limit, filePath);
                    if (position < 0)
                        throw new CorruptIndexException("Invalid inline token position", filePath);
                    p += V10PageCursor.unsignedVIntSize(data, p);
                    occurrences[j] = position;
                }
            }
        }
        return result;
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
        currentBlockIdx = -1;
        nextBlockPos = blocksStart;
        exhausted = false;
        rowPos = 0;
        rowLimit = 0;
        pendingFreqPos = -1L;
        pendingFreqCount = 0;
        freqState = FREQ_STATE_CONSTANT;
        constantFreq = 1;
        hasPositions = false;
        positionRow = 0;
        currentPositions = null;
    }

    public void releaseBuffers()
    {
        source.release();
        if (dirSource != null)
            dirSource.release();
    }

    private void ensureDirectoryLoaded() throws IOException
    {
        if (dirLoaded)
            return;
        if (dirCursor == null)
        {
            dirSource = new V10RebuffererPageSource(postingsFile, forScan);
            dirCursor = new V10PageCursor(dirSource);
        }
        String path = dirCursor.filePath();
        dirCursor.seek(footerOffset);
        int flags = dirCursor.readUnsignedByte();
        int knownFlags = DIR_FLAG_WIDE_OFFSETS | DIR_FLAG_HAS_IMPACTS | DIR_FLAG_HAS_MULTI_LEVEL | DIR_FLAG_HAS_POSITIONS;
        if ((flags & ~knownFlags) != 0)
            throw new CorruptIndexException("Unknown posting directory flags 0x" + Integer.toHexString(flags), path);
        if ((flags & DIR_FLAG_HAS_POSITIONS) != 0 && !hasFrequenciesOnDisk)
            throw new CorruptIndexException("Posting positions require term frequencies", path);
        this.wideDirOffsets = (flags & DIR_FLAG_WIDE_OFFSETS) != 0;
        this.hasImpacts = (flags & DIR_FLAG_HAS_IMPACTS) != 0;
        boolean hasMultiLevel = (flags & DIR_FLAG_HAS_MULTI_LEVEL) != 0;
        if (hasMultiLevel && (!hasImpacts || blockCount < V10Bm25Impacts.MIN_BLOCKS_FOR_MULTI_LEVEL))
            throw new CorruptIndexException("Invalid multi-level directory flags 0x" + Integer.toHexString(flags)
                                            + " for blockCount " + blockCount, path);

        long dirLimit = dirCursor.fileLength();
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

            long cur = dirCursor.position();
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

        long lastMaxPos = groupMaxPos + (long) (numGroups - 1) * Integer.BYTES;
        this.lastBlockMaxRowId = dirCursor.readIntAt(lastMaxPos);
        this.dirLoaded = true;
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
                            freqState = readFrequencies ? FREQ_STATE_UNLOADED : FREQ_STATE_CONSTANT;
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
                freqState = readFrequencies ? FREQ_STATE_UNLOADED : FREQ_STATE_CONSTANT;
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
        hasPositions = false;
        positionRow = 0;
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
            hasPositions = (fMode & FREQ_HAS_POSITIONS) != 0;
            fMode &= ~FREQ_HAS_POSITIONS;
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

    @Override
    public int[] positions() throws IOException
    {
        if (freqState == FREQ_STATE_UNLOADED)
            loadPendingFrequencies();
        if (!hasPositions)
            throw new CorruptIndexException("Missing token positions", cursor.filePath());

        // Loading frequencies leaves the cursor at the first position delta. A block jump resets positionRow.
        while (positionRow < rowPos)
        {
            int count = freqState == FREQ_STATE_CONSTANT ? constantFreq : freqs[positionRow];
            if (count <= 0 || count > nextBlockPos - cursor.position())
                throw new CorruptIndexException("Invalid position count " + count, cursor.filePath());
            boolean keep = ++positionRow == rowPos;
            if (keep)
                currentPositions = new int[count];
            int position = 0;
            for (int i = 0; i < count; i++)
            {
                position += cursor.readUnsignedVInt32();
                if (cursor.position() > nextBlockPos || position < 0)
                    throw new CorruptIndexException("Invalid token position", cursor.filePath());
                if (keep)
                    currentPositions[i] = position;
            }
        }
        return currentPositions;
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
            source.close();
        }
        finally
        {
            if (dirSource != null)
                dirSource.close();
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

        SingletonPostingList(int rowId, int freq, @Nullable QueryEventListener.PostingListEventListener listener)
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
        private int[][] positions;

        @Override
        public int[] positions()
        {
            return positions[pos - 1];
        }

        InlineArrayPostingList(int[] rows, @Nullable int[] freqs, int count, @Nullable QueryEventListener.PostingListEventListener listener)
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
