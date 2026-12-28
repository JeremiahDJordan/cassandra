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
import java.util.Arrays;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.io.util.PageAware;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.MAX_COARSE_LEVELS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.MAX_PARETO_PAIRS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT_MASK;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts.SKIP_FANOUT_SHIFT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BLOCK_TAIL_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.BP128_SIZE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_HAS_IMPACTS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_HAS_MULTI_LEVEL;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.DIR_FLAG_WIDE_OFFSETS;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_CONSTANT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_PFOR128;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_PFOR128_MIN1;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.FREQ_MODE_VINT;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_RAW_BYTE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_SPARSE;
import static org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter.INLINE_FREQ_VINT;

/**
 * Posting list cursor for singleton, inline, single-block external, and multi-block PFOR-128 posting lists.
 * <p>
 * Owns no resources outside {@link V10PageSource} clones, so callers may abandon an open cursor without calling
 * close. Shallow block-bound queries never move the main posting cursor and always expose at least one level
 * from row 0 on.
 */
@NotThreadSafe
public final class V10PostingList
{
    public static final int END = Integer.MAX_VALUE;

    private static final int FREQ_STATE_UNLOADED = 0;
    private static final int FREQ_STATE_CONSTANT = 1;
    private static final int FREQ_STATE_ARRAY = 2;

    /** Minimum encoded document length for a non-empty text (length 1). */
    private static final byte MIN_TEXT_LENGTH = 1;

    @Nullable
    private final V10PageCursor cursor;
    private final boolean ownsCursor;
    private final long blocksStart;
    private final long footerOffset;
    private final long listEnd;
    private final int totalCount;
    private final int blockCount;
    private final boolean isInMemory;
    private final boolean readFrequencies;
    private final int inMemoryMaxFreq;

    private boolean dirLoaded;
    private boolean wideDirOffsets;
    private boolean hasImpacts;
    private int coarseLevelCount;
    private int dirGroupCount;
    private int dirGroupDataLen;
    private int lastBlockMaxRowId = -1;
    private long dirGroupMaxRowIdsPos = -1L;
    private long dirGroupFirstBlockRelsPos = -1L;
    private long dirGroupDataOffsetsPos = -1L;
    private long dirGroupDataPos = -1L;

    private int[] coarseNodeCounts;
    private int[] coarseImpactByteLens;
    private long[] coarseMaxRowIdsPos;
    private long[] coarseImpactOffsetsPos;
    private long[] coarseImpactDataPos;
    private long[] coarseImpactDataEnd;
    private int[] cachedCoarseNodeIdx;
    private int[] cachedCoarseMaxRowId;

    private int cachedGroupIdx = -1;
    private int cachedGroupBlocks;
    private int cachedGroupPrevRow = -1;
    private int[] cachedGroupMaxRows;
    private long[] cachedGroupBlockStarts;
    private int[] cachedGroupImpCounts;
    private int[] cachedGroupImpFreqs;
    private byte[] cachedGroupImpLengths;
    private int[] cachedGroupTmpFreqs;
    private byte[] cachedGroupTmpLengths;
    private final int[] singleCountScratch = new int[1];

    private int shallowBlockIdx = -1;
    private int shallowBlockMaxRowId = -1;

    private int currentBlockIdx = -1;
    private long nextBlockPos;
    private boolean exhausted;

    private final int[] rows;
    private int rowPos;
    private int rowLimit;
    private int currentRow = -1;

    private long pendingFreqPos = -1L;
    private int pendingFreqCount;
    private int freqState = FREQ_STATE_CONSTANT;
    private int constantFreq = 1;
    @Nullable
    private int[] freqs;

    @Nullable
    private byte[] packedScratch;
    @Nullable
    private int[] wordScratch;

    private V10PostingList(int singletonRow)
    {
        this.cursor = null;
        this.ownsCursor = false;
        this.blocksStart = 0L;
        this.footerOffset = 0L;
        this.listEnd = 0L;
        this.totalCount = 1;
        this.blockCount = 1;
        this.isInMemory = true;
        this.readFrequencies = true;
        this.inMemoryMaxFreq = 1;
        this.rows = new int[]{ singletonRow };
        this.rowLimit = 1;
        this.currentBlockIdx = 0;
        this.freqState = FREQ_STATE_CONSTANT;
        this.constantFreq = 1;
    }

    private V10PostingList(int[] rows, @Nullable int[] freqs, int count, int maxFreq, boolean readFrequencies)
    {
        this.cursor = null;
        this.ownsCursor = false;
        this.blocksStart = 0L;
        this.footerOffset = 0L;
        this.listEnd = 0L;
        this.totalCount = count;
        this.blockCount = 1;
        this.isInMemory = true;
        this.readFrequencies = readFrequencies;
        this.inMemoryMaxFreq = maxFreq;
        this.rows = rows;
        this.rowLimit = count;
        this.currentBlockIdx = 0;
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
    }

    private V10PostingList(V10PageCursor cursor,
                           boolean ownsCursor,
                           long blocksStart,
                           long footerOffset,
                           long listEnd,
                           int totalCount,
                           boolean readFrequencies) throws IOException
    {
        this.cursor = cursor;
        this.ownsCursor = ownsCursor;
        this.blocksStart = blocksStart;
        this.footerOffset = footerOffset;
        this.listEnd = listEnd;
        this.totalCount = totalCount;
        this.blockCount = (totalCount + BP128_SIZE - 1) >>> 7;
        this.isInMemory = false;
        this.readFrequencies = readFrequencies;
        this.inMemoryMaxFreq = Integer.MAX_VALUE;
        this.nextBlockPos = blocksStart;
        this.rows = new int[BP128_SIZE];

        if (totalCount <= 0 || blocksStart < 0L || footerOffset <= blocksStart || listEnd < footerOffset || listEnd > cursor.fileLength())
            throw new CorruptIndexException("Invalid external posting list bounds: start=" + blocksStart
                                            + ", footer=" + footerOffset + ", end=" + listEnd + ", count=" + totalCount, cursor.filePath());
    }

    public static V10PostingList open(V10SectionB.Entry entry, V10PageSource rowsSource, boolean readFrequencies) throws IOException
    {
        if (entry.kind == V10SectionB.Entry.KIND_SINGLETON)
            return new V10PostingList(entry.singletonRow);
        if (entry.kind == V10SectionB.Entry.KIND_INLINE)
            return decodeInlineList(ByteBuffer.wrap(entry.inlineBytes), 0, entry.inlineBytes.length, readFrequencies, rowsSource.filePath());
        return new V10PostingList(new V10PageCursor(rowsSource.clone()), true, entry.blocksStart, entry.footerOffset, entry.listEnd, entry.docFreq, readFrequencies);
    }

    public static V10PostingList open(V10SectionB.Entry entry, V10PageCursor reusableCursor, boolean readFrequencies) throws IOException
    {
        if (entry.kind == V10SectionB.Entry.KIND_SINGLETON)
            return new V10PostingList(entry.singletonRow);
        if (entry.kind == V10SectionB.Entry.KIND_INLINE)
            return decodeInlineList(ByteBuffer.wrap(entry.inlineBytes), 0, entry.inlineBytes.length, readFrequencies, reusableCursor.filePath());
        return new V10PostingList(reusableCursor, false, entry.blocksStart, entry.footerOffset, entry.listEnd, entry.docFreq, readFrequencies);
    }

    public void release()
    {
        if (ownsCursor && cursor != null)
            cursor.release();
    }

    public void close()
    {
        release();
    }

    public static V10PostingList decodeInlineList(ByteBuffer data,
                                                  int off,
                                                  int limit,
                                                  boolean readFrequencies,
                                                  String filePath) throws IOException
    {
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

        int[] rows = new int[count];
        rows[0] = firstRow;
        int cur = firstRow;
        for (int i = 1; i < count; i++)
        {
            int deltaMinus1 = V10PageCursor.readVInt(data, p, limit, filePath);
            p += V10PageCursor.unsignedVIntSize(data, p);
            int next = cur + deltaMinus1 + 1;
            if (next <= cur)
                throw new CorruptIndexException("Non-monotonic inline posting row ID", filePath);
            cur = next;
            rows[i] = cur;
        }

        int[] freqs = null;
        int maxFreq = 1;
        if (hasFreqPayload && readFrequencies)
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
                    if (fMinus2 < 0 || fMinus2 > Integer.MAX_VALUE - 2)
                        throw new CorruptIndexException("Invalid inline sparse frequency " + fMinus2, filePath);
                    int f = fMinus2 + 2;
                    freqs[idx] = f;
                    if (f > maxFreq)
                        maxFreq = f;
                }
            }
            else if (fMode == INLINE_FREQ_RAW_BYTE)
            {
                if (limit - p < count)
                    throw new CorruptIndexException("Truncated inline raw byte frequencies for count " + count, filePath);
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                {
                    int f = data.get(p++) & 0xFF;
                    if (f <= 0)
                        throw new CorruptIndexException("Invalid inline frequency " + f, filePath);
                    freqs[i] = f;
                    if (f > maxFreq)
                        maxFreq = f;
                }
            }
            else if (fMode == INLINE_FREQ_VINT)
            {
                freqs = new int[count];
                for (int i = 0; i < count; i++)
                {
                    int f = V10PageCursor.readVInt(data, p, limit, filePath);
                    p += V10PageCursor.unsignedVIntSize(data, p);
                    if (f <= 0)
                        throw new CorruptIndexException("Invalid inline frequency " + f, filePath);
                    freqs[i] = f;
                    if (f > maxFreq)
                        maxFreq = f;
                }
            }
            else
            {
                throw new CorruptIndexException("Unknown inline posting frequency mode " + fMode, filePath);
            }
        }
        return new V10PostingList(rows, freqs, count, hasFreqPayload && !readFrequencies ? Integer.MAX_VALUE : maxFreq, readFrequencies);
    }

    public int size()
    {
        return totalCount;
    }

    public int next() throws IOException
    {
        int pos = rowPos;
        if (pos < rowLimit)
        {
            rowPos = pos + 1;
            currentRow = rows[pos];
            return currentRow;
        }
        if (isInMemory)
        {
            currentRow = END;
            return END;
        }
        return nextBlockPosting();
    }

    private int nextBlockPosting() throws IOException
    {
        if (exhausted)
        {
            currentRow = END;
            return END;
        }
        int nextBlock = currentBlockIdx + 1;
        if (nextBlock >= blockCount)
        {
            exhausted = true;
            currentRow = END;
            return END;
        }
        int prevMax = nextBlock == 0 ? 0 : rows[rowLimit - 1];
        loadBlockAt(nextBlock, nextBlock == 0 ? blocksStart : nextBlockPos, prevMax);
        if (rowPos < rowLimit)
        {
            currentRow = rows[rowPos++];
            return currentRow;
        }
        exhausted = true;
        currentRow = END;
        return END;
    }

    public int advance(int targetRowID) throws IOException
    {
        if (currentRow >= targetRowID)
            return currentRow;

        if (isInMemory)
            return advanceInLoadedBlock(targetRowID);

        if (exhausted)
        {
            currentRow = END;
            return END;
        }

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
            currentRow = END;
            return END;
        }
        return jumpViaDirectory(currentBlockIdx + 1, targetRowID);
    }

    private int advanceInLoadedBlock(int targetRowID)
    {
        int lo = rowPos;
        int hi = rowLimit - 1;
        if (lo > hi || rows[hi] < targetRowID)
        {
            rowPos = rowLimit;
            currentRow = END;
            return END;
        }
        if (rows[lo] >= targetRowID)
        {
            rowPos = lo + 1;
            currentRow = rows[lo];
            return currentRow;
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
        currentRow = rows[lo];
        return currentRow;
    }

    private int jumpViaDirectory(int fromBlock, int targetRowID) throws IOException
    {
        ensureDirectoryLoaded();
        int targetBlock = findBlockInDirectory(fromBlock, targetRowID);
        if (targetBlock >= blockCount)
        {
            exhausted = true;
            rowPos = rowLimit;
            currentRow = END;
            return END;
        }
        loadBlock(targetBlock);
        int found = advanceInLoadedBlock(targetRowID);
        if (found == END)
            throw new CorruptIndexException("Posting block " + targetBlock + " did not reach directory target " + targetRowID, cursor.filePath());
        return found;
    }

    public int frequency() throws IOException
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
        if (idx < 0 || idx >= pendingFreqCount)
            throw new CorruptIndexException("Frequency position out of range: " + idx + " (count=" + pendingFreqCount + ')', cursor != null ? cursor.filePath() : "inline");
        return freqs[idx];
    }

    /**
     * Advances the shallow block cursor to the block containing {@code targetRowId} without moving the main
     * posting cursor. Works from row 0 on and always exposes at least one level via {@link #impactLevelCount()}.
     */
    public int advanceShallow(int targetRowId) throws IOException
    {
        if (isInMemory)
        {
            int maxRow = rows[rowLimit - 1];
            if (targetRowId <= maxRow)
            {
                shallowBlockIdx = 0;
                shallowBlockMaxRowId = maxRow;
            }
            else
            {
                shallowBlockIdx = 1;
                shallowBlockMaxRowId = END;
            }
            return shallowBlockMaxRowId;
        }

        if (blockCount <= 1)
        {
            shallowBlockIdx = 0;
            shallowBlockMaxRowId = END;
            return END;
        }

        if (shallowBlockIdx >= 0)
        {
            if (shallowBlockIdx >= blockCount)
                return END;
            if (shallowBlockMaxRowId >= targetRowId)
                return shallowBlockMaxRowId;
        }

        ensureDirectoryLoaded();
        int startBlock = Math.max(0, shallowBlockIdx + 1);
        int found = findBlockInDirectory(startBlock, targetRowId);
        if (found >= blockCount)
        {
            shallowBlockIdx = blockCount;
            shallowBlockMaxRowId = END;
            return END;
        }
        shallowBlockIdx = found;
        int gIdx = found >>> SKIP_FANOUT_SHIFT;
        ensureGroupDecoded(gIdx);
        shallowBlockMaxRowId = cachedGroupMaxRows[found & SKIP_FANOUT_MASK];
        return shallowBlockMaxRowId;
    }

    /**
     * @return number of impact levels available for the block resolved by {@link #advanceShallow} (always at least 1)
     */
    public int impactLevelCount()
    {
        if (isInMemory)
            return shallowBlockIdx == 0 ? 2 : 1;
        if (blockCount <= 1 || !hasImpacts || shallowBlockIdx >= blockCount)
            return 1;
        if (coarseLevelCount > 0)
            return 1 + coarseLevelCount;
        return shallowBlockIdx == blockCount - 1 ? 2 : 1;
    }

    public int impactDocIdUpTo(int level) throws IOException
    {
        if (shallowBlockIdx < 0)
            advanceShallow(0);
        if (isInMemory)
            return level == 0 ? shallowBlockMaxRowId : END;
        if (blockCount <= 1 || shallowBlockIdx >= blockCount)
            return shallowBlockMaxRowId;
        if (level == 0)
            return shallowBlockMaxRowId;
        int coarseIdx = level - 1;
        if (!hasImpacts || coarseIdx >= coarseLevelCount)
            return END;
        int nodeIdx = shallowBlockIdx >>> (level * SKIP_FANOUT_SHIFT);
        if (nodeIdx >= coarseNodeCounts[coarseIdx] - 1)
            return END;
        return coarseMaxRowId(coarseIdx, nodeIdx);
    }

    /**
     * Populates {@code outFreqs[0..count)} and {@code outLengths[0..count)} with Pareto bounds for {@code level}
     * at the current shallow block, returning {@code count} (0 when past the end of the list).
     */
    public int loadImpacts(int level, int[] outFreqs, byte[] outLengths) throws IOException
    {
        if (shallowBlockIdx < 0)
            advanceShallow(0);
        if (isInMemory)
        {
            if (shallowBlockIdx >= 1)
                return 0;
            outFreqs[0] = inMemoryMaxFreq;
            outLengths[0] = MIN_TEXT_LENGTH;
            return 1;
        }
        if (blockCount <= 1 || !hasImpacts)
        {
            outFreqs[0] = Integer.MAX_VALUE;
            outLengths[0] = MIN_TEXT_LENGTH;
            return 1;
        }
        if (shallowBlockIdx >= blockCount)
            return 0;
        if (level == 0 || coarseLevelCount == 0)
            return loadBlockImpacts(shallowBlockIdx, outFreqs, outLengths);
        int coarseIdx = level - 1;
        int nodeIdx = shallowBlockIdx >>> (level * SKIP_FANOUT_SHIFT);
        return loadCoarseImpacts(coarseIdx, nodeIdx, outFreqs, outLengths);
    }

    /**
     * Finds the starting file offset of the posting block containing {@code targetRowId} using only the skip directory.
     *
     * @return the block start offset, or {@link #footerOffset} if {@code targetRowId} is after all rows
     */
    public long blockStartForRow(int targetRowId) throws IOException
    {
        if (isInMemory || blockCount <= 1)
            return blocksStart;
        ensureDirectoryLoaded();
        int blk = findBlockInDirectory(0, targetRowId);
        if (blk >= blockCount)
            return footerOffset;
        int gIdx = blk >>> SKIP_FANOUT_SHIFT;
        int slot = blk & SKIP_FANOUT_MASK;
        ensureGroupDecoded(gIdx);
        return cachedGroupBlockStarts[slot];
    }

    private int loadBlockImpacts(int blockIdx, int[] outFreqs, byte[] outLengths) throws IOException
    {
        ensureDirectoryLoaded();
        int groupIdx = blockIdx >>> SKIP_FANOUT_SHIFT;
        ensureGroupDecoded(groupIdx);
        int slot = blockIdx & SKIP_FANOUT_MASK;
        int count = cachedGroupImpCounts[slot];
        int base = slot * MAX_PARETO_PAIRS;
        System.arraycopy(cachedGroupImpFreqs, base, outFreqs, 0, count);
        System.arraycopy(cachedGroupImpLengths, base, outLengths, 0, count);
        return count;
    }

    private int loadCoarseImpacts(int coarseIdx, int nodeIdx, int[] outFreqs, byte[] outLengths) throws IOException
    {
        ensureDirectoryLoaded();
        long offPos = coarseImpactOffsetsPos[coarseIdx] + (long) nodeIdx * Integer.BYTES;
        int relOff = cursor.readIntAt(offPos);
        int byteLen = coarseImpactByteLens[coarseIdx];
        if (relOff < 0 || relOff >= byteLen)
            throw new CorruptIndexException("Invalid coarse impact offset " + relOff + " for level " + (coarseIdx + 1), cursor.filePath());
        long dataPos = coarseImpactDataPos[coarseIdx] + relOff;
        long dataEnd = coarseImpactDataEnd[coarseIdx];
        int remaining = byteLen - relOff;
        int contiguous = cursor.contiguousOffset(dataPos, Math.min(remaining, 64));
        if (contiguous >= 0)
        {
            int limit = Math.min(cursor.currentBuffer().limit(), contiguous + Math.min(remaining, cursor.currentPageRemaining(dataPos)));
            V10Bm25Impacts.readFromBuffer(cursor.currentBuffer(), contiguous, limit, outFreqs, outLengths, singleCountScratch, cursor.filePath());
            return singleCountScratch[0];
        }
        cursor.seek(dataPos);
        return V10Bm25Impacts.readFrom(cursor, dataEnd, outFreqs, outLengths);
    }

    private int coarseMaxRowId(int coarseIdx, int nodeIdx) throws IOException
    {
        ensureDirectoryLoaded();
        if (coarseIdx == 0 && nodeIdx == cachedGroupIdx)
            return cachedGroupMaxRows[cachedGroupBlocks - 1];
        if (cachedCoarseNodeIdx != null && cachedCoarseNodeIdx[coarseIdx] == nodeIdx)
            return cachedCoarseMaxRowId[coarseIdx];
        long basePos = coarseIdx == 0 ? dirGroupMaxRowIdsPos : coarseMaxRowIdsPos[coarseIdx];
        long pos = basePos + (long) nodeIdx * Integer.BYTES;
        int val = cursor.readIntAt(pos);
        if (cachedCoarseNodeIdx != null)
        {
            cachedCoarseNodeIdx[coarseIdx] = nodeIdx;
            cachedCoarseMaxRowId[coarseIdx] = val;
        }
        return val;
    }

    private static long alignInPage(long pos, int align)
    {
        int offInPage = (int) (pos & (PageAware.PAGE_SIZE - 1));
        int pad = (-offInPage) & (align - 1);
        if (offInPage + pad + align > PageAware.PAGE_SIZE)
            return PageAware.padded(pos);
        return pos + pad;
    }

    private void ensureDirectoryLoaded() throws IOException
    {
        if (dirLoaded)
            return;
        String path = cursor.filePath();
        cursor.seek(footerOffset);
        int flags = cursor.readUnsignedByte();
        int knownFlags = DIR_FLAG_WIDE_OFFSETS | DIR_FLAG_HAS_IMPACTS | DIR_FLAG_HAS_MULTI_LEVEL;
        if ((flags & ~knownFlags) != 0)
            throw new CorruptIndexException("Unknown posting directory flags 0x" + Integer.toHexString(flags), path);
        this.wideDirOffsets = (flags & DIR_FLAG_WIDE_OFFSETS) != 0;
        this.hasImpacts = (flags & DIR_FLAG_HAS_IMPACTS) != 0;
        boolean hasMultiLevel = (flags & DIR_FLAG_HAS_MULTI_LEVEL) != 0;
        if (hasMultiLevel && (!hasImpacts || blockCount < V10Bm25Impacts.MIN_BLOCKS_FOR_MULTI_LEVEL))
            throw new CorruptIndexException("Invalid multi-level directory flags 0x" + Integer.toHexString(flags)
                                            + " for blockCount " + blockCount, path);

        long dirLimit = listEnd;
        int numGroups = (blockCount + SKIP_FANOUT - 1) >>> SKIP_FANOUT_SHIFT;
        long groupMaxPos = alignInPage(cursor.position(), Integer.BYTES);
        long afterGroupMax = groupMaxPos + (long) numGroups * Integer.BYTES;
        if (afterGroupMax > dirLimit)
            throw new CorruptIndexException("Truncated grouped posting skip directory for " + numGroups + " groups", path);

        long groupFirstRelPos;
        long afterGroupRels;
        if (numGroups > 1)
        {
            if (wideDirOffsets)
            {
                groupFirstRelPos = alignInPage(afterGroupMax, Long.BYTES);
                afterGroupRels = groupFirstRelPos + (long) (numGroups - 1) * Long.BYTES;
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

        long gDataHdrPos = alignInPage(afterGroupRels, Integer.BYTES);
        if (gDataHdrPos + Integer.BYTES > dirLimit)
            throw new CorruptIndexException("Truncated group data length header", path);
        int gDataLen = cursor.readIntAt(gDataHdrPos);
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
            cursor.seek(dirEnd);
            int cLevels = cursor.readUnsignedByte();
            int expectedLevels = V10Bm25Impacts.coarseLevelCount(blockCount);
            if (cLevels <= 0 || cLevels > MAX_COARSE_LEVELS || cLevels != expectedLevels)
                throw new CorruptIndexException("Invalid coarse skip level count " + cLevels + " (expected " + expectedLevels + ')', path);

            int[] nodeCounts = new int[cLevels];
            int[] impactLens = new int[cLevels];
            long[] maxRowsPos = new long[cLevels];
            long[] offPos = new long[cLevels];
            long[] dataPos = new long[cLevels];
            long[] dataEnd = new long[cLevels];

            long cur = cursor.position();
            for (int c = 0; c < cLevels; c++)
            {
                int nodes = V10Bm25Impacts.levelNodeCount(blockCount, c + 1);
                cur = alignInPage(cur, Integer.BYTES);
                if (cur + Integer.BYTES > dirLimit)
                    throw new CorruptIndexException("Truncated coarse level " + (c + 1) + " header", path);
                int cLen = cursor.readIntAt(cur);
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
        this.lastBlockMaxRowId = cursor.readIntAt(lastMaxPos);
        this.dirLoaded = true;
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
            {
                cachedGroupImpCounts = new int[SKIP_FANOUT];
                cachedGroupImpFreqs = new int[SKIP_FANOUT * MAX_PARETO_PAIRS];
                cachedGroupImpLengths = new byte[SKIP_FANOUT * MAX_PARETO_PAIRS];
                cachedGroupTmpFreqs = new int[MAX_PARETO_PAIRS];
                cachedGroupTmpLengths = new byte[MAX_PARETO_PAIRS];
            }
        }

        int blocksInGroup = Math.min(SKIP_FANOUT, blockCount - (groupIdx << SKIP_FANOUT_SHIFT));
        int prevRow = groupIdx == 0
                      ? -1
                      : (groupIdx == cachedGroupIdx + 1 ? cachedGroupMaxRows[cachedGroupBlocks - 1] : readGroupMaxRowId(groupIdx - 1));
        int groupLastRow = readGroupMaxRowId(groupIdx);
        long firstRel = groupIdx == 0 ? 0L : readGroupFirstBlockRel(groupIdx);
        cachedGroupIdx = -1;

        long offPos = dirGroupDataOffsetsPos + (long) groupIdx * Integer.BYTES;
        int relOff = cursor.readIntAt(offPos);
        if (relOff < 0 || relOff > dirGroupDataLen)
            throw new CorruptIndexException("Invalid group data offset " + relOff + " for group " + groupIdx, cursor.filePath());

        int nextRelOff;
        if (groupIdx + 1 < dirGroupCount)
        {
            long nextOffPos = dirGroupDataOffsetsPos + (long) (groupIdx + 1) * Integer.BYTES;
            nextRelOff = cursor.readIntAt(nextOffPos);
            if (nextRelOff < relOff || nextRelOff > dirGroupDataLen)
                throw new CorruptIndexException("Invalid next group data offset " + nextRelOff, cursor.filePath());
        }
        else
        {
            nextRelOff = dirGroupDataLen;
        }

        int groupByteLen = nextRelOff - relOff;
        long dataPos = dirGroupDataPos + relOff;
        long curRel = firstRel;
        int curPrevRow = prevRow;
        int contiguous = groupByteLen > 0 ? cursor.contiguousOffset(dataPos, groupByteLen) : -1;

        if (contiguous >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int p = contiguous;
            int lim = contiguous + groupByteLen;
            String path = cursor.filePath();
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
                if (maxRow < curPrevRow)
                    throw new CorruptIndexException("Non-monotonic block max row " + maxRow, path);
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
                    p = V10Bm25Impacts.readFromBuffer(buf, p, lim, cachedGroupTmpFreqs, cachedGroupTmpLengths, singleCountScratch, path);
                    int cnt = singleCountScratch[0];
                    cachedGroupImpCounts[s] = cnt;
                    int base = s * MAX_PARETO_PAIRS;
                    System.arraycopy(cachedGroupTmpFreqs, 0, cachedGroupImpFreqs, base, cnt);
                    System.arraycopy(cachedGroupTmpLengths, 0, cachedGroupImpLengths, base, cnt);
                }
            }
        }
        else
        {
            cursor.seek(dataPos);
            long groupEnd = dirGroupDataPos + nextRelOff;
            for (int s = 0; s < blocksInGroup; s++)
            {
                int maxRow;
                if (s == SKIP_FANOUT - 1)
                {
                    maxRow = groupLastRow;
                }
                else
                {
                    int delta = cursor.readUnsignedVInt32();
                    maxRow = (groupIdx == 0 && s == 0) ? delta : (curPrevRow + 1 + delta);
                }
                if (maxRow < curPrevRow)
                    throw new CorruptIndexException("Non-monotonic block max row " + maxRow, cursor.filePath());
                cachedGroupMaxRows[s] = maxRow;
                curPrevRow = maxRow;

                if (s == 0)
                {
                    cachedGroupBlockStarts[0] = blocksStart + curRel;
                }
                else
                {
                    long offDelta = cursor.readUnsignedVInt();
                    curRel += offDelta;
                    long abs = blocksStart + curRel;
                    if (offDelta < 0L || abs >= footerOffset)
                        throw new CorruptIndexException("Invalid posting block offset " + abs, cursor.filePath());
                    cachedGroupBlockStarts[s] = abs;
                }

                if (hasImpacts)
                {
                    int cnt = V10Bm25Impacts.readFrom(cursor, groupEnd, cachedGroupTmpFreqs, cachedGroupTmpLengths);
                    cachedGroupImpCounts[s] = cnt;
                    int base = s * MAX_PARETO_PAIRS;
                    System.arraycopy(cachedGroupTmpFreqs, 0, cachedGroupImpFreqs, base, cnt);
                    System.arraycopy(cachedGroupTmpLengths, 0, cachedGroupImpLengths, base, cnt);
                }
            }
        }
        cachedGroupIdx = groupIdx;
        cachedGroupBlocks = blocksInGroup;
        cachedGroupPrevRow = prevRow;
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
        if (slot >= limit)
            throw new CorruptIndexException("Group " + gLo + " did not reach target " + targetRowID, cursor.filePath());
        return (gLo << SKIP_FANOUT_SHIFT) + slot;
    }

    private int readGroupMaxRowId(int groupIdx) throws IOException
    {
        if (groupIdx == cachedGroupIdx)
            return cachedGroupMaxRows[cachedGroupBlocks - 1];
        if (groupIdx == dirGroupCount - 1)
            return lastBlockMaxRowId;
        long pos = dirGroupMaxRowIdsPos + (long) groupIdx * Integer.BYTES;
        return cursor.readIntAt(pos);
    }

    private long readGroupFirstBlockRel(int groupIdx) throws IOException
    {
        long rel;
        if (wideDirOffsets)
        {
            long pos = dirGroupFirstBlockRelsPos + (long) (groupIdx - 1) * Long.BYTES;
            rel = cursor.readLongAt(pos);
        }
        else
        {
            long pos = dirGroupFirstBlockRelsPos + (long) (groupIdx - 1) * Integer.BYTES;
            rel = cursor.readIntAt(pos) & 0xFFFFFFFFL;
        }
        if (rel < 0L || blocksStart + rel >= footerOffset)
            throw new CorruptIndexException("Invalid group block offset " + (blocksStart + rel) + " for group " + groupIdx, cursor.filePath());
        return rel;
    }

    private void loadBlock(int blockIdx) throws IOException
    {
        if (blockIdx == currentBlockIdx)
            return;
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
    }

    private void loadBlockAt(int blockIdx, long blockStart, int prevBlockMaxRowId) throws IOException
    {
        String path = cursor.filePath();
        if (blockStart < blocksStart || blockStart >= footerOffset)
            throw new CorruptIndexException("Posting block " + blockIdx + " out of range at " + blockStart, path);

        int rel = cursor.contiguousOffset(blockStart, 1);
        if (rel >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int pageAvail = Math.min(cursor.currentPageRemaining(blockStart), (int) Math.min(Integer.MAX_VALUE, footerOffset - blockStart));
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
                if (p + payloadBytes + 5 <= lim)
                {
                    int firstRowId = blockIdx == 0 ? firstDelta : (prevBlockMaxRowId + 1 + firstDelta);
                    if (blockIdx > 0 && firstRowId <= prevBlockMaxRowId)
                        throw new CorruptIndexException("Non-monotonic block first row " + firstRowId, path);
                    ensureWordScratch();
                    p = Bp128.unpackPforDeltaFromBuffer(buf, p, bw, excCount, wideExc, firstRowId, minDelta, rows, wordScratch, path);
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
                    rowPos = 0;
                    rowLimit = BP128_SIZE;
                    currentBlockIdx = blockIdx;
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
            if (cur < 0 || (blockIdx > 0 && cur <= prevBlockMaxRowId))
                throw new CorruptIndexException("Non-monotonic tail block first row " + cur, path);
            rows[0] = cur;
            for (int i = 1; i < count; i++)
            {
                int next = cur + cursor.readUnsignedVInt32() + 1;
                if (next <= cur)
                    throw new CorruptIndexException("Non-monotonic tail block row at " + i, path);
                cur = next;
                rows[i] = cur;
            }
        }
        else
        {
            int firstDelta = cursor.readUnsignedVInt32();
            int firstRowId = blockIdx == 0 ? firstDelta : (prevBlockMaxRowId + 1 + firstDelta);
            if (blockIdx > 0 && firstRowId <= prevBlockMaxRowId)
                throw new CorruptIndexException("Non-monotonic block first row " + firstRowId, path);
            int minDelta = (hdr & Bp128.PFOR_FLAG_MIN_DELTA_1) != 0 ? 1 : cursor.readUnsignedVInt32();
            ensurePackedScratch();
            Bp128.unpackPforDeltaWithHeader(hdr, cursor, firstRowId, minDelta, rows, packedScratch, wordScratch);
            count = BP128_SIZE;
        }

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

        rowPos = 0;
        rowLimit = count;
        currentBlockIdx = blockIdx;
    }

    private void loadPendingFrequencies() throws IOException
    {
        if (cursor.position() != pendingFreqPos)
            cursor.seek(pendingFreqPos);
        int fMode = cursor.readUnsignedByte();
        if (fMode == FREQ_MODE_CONSTANT)
        {
            constantFreq = cursor.readUnsignedVInt32();
            if (constantFreq <= 0)
                throw new CorruptIndexException("Invalid constant frequency " + constantFreq, cursor.filePath());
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
            if (minFreq <= 0)
                throw new CorruptIndexException("Invalid PFOR-128 base frequency " + minFreq, cursor.filePath());
            ensurePackedScratch();
            Bp128.unpackPfor(cursor, minFreq, freqs, packedScratch, wordScratch);
        }
        else if (fMode == FREQ_MODE_VINT)
        {
            for (int i = 0; i < pendingFreqCount; i++)
            {
                int f = cursor.readUnsignedVInt32();
                if (f <= 0)
                    throw new CorruptIndexException("Invalid VInt frequency " + f, cursor.filePath());
                freqs[i] = f;
            }
        }
        else
        {
            throw new CorruptIndexException("Unknown posting frequency mode " + fMode, cursor.filePath());
        }
        freqState = FREQ_STATE_ARRAY;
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
}
