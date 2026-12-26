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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.MergePostingList;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererCursor;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * Unified SAI format JA dictionary reader serving both literal (string/composite) and 1D numeric segments.
 * Reads leaf blocks and upper compact trie directly through {@link FileHandle}'s {@code Rebufferer}
 * with zero off-heap chunk-offset table overhead.
 */
public final class V10DictionaryReader implements Closeable
{
    private static final OnDiskCursor.DataDeserializer<Integer> BLOCK_INDEX_DESERIALIZER =
        OnDiskCursor.DataDeserializer.compact((in, len) -> Integer.valueOf(in.readUnsignedVInt32()));
    private static final int MAX_RETAINED_BLOCK_VIEW_BYTES = 65536;
    private static final FastThreadLocal<V10BlockCodec.BlockView> EXACT_MATCH_VIEW = new FastThreadLocal<V10BlockCodec.BlockView>()
    {
        @Override
        protected V10BlockCodec.BlockView initialValue()
        {
            return new V10BlockCodec.BlockView();
        }
    };

    private static final int DEFAULT_BITSET_SPILL_THRESHOLD = 65_536;
    private static volatile int bitsetSpillThreshold = DEFAULT_BITSET_SPILL_THRESHOLD;

    @VisibleForTesting
    public static int getBitsetSpillThreshold()
    {
        return bitsetSpillThreshold;
    }

    @VisibleForTesting
    public static void setBitsetSpillThreshold(int threshold)
    {
        if (threshold < 1)
            throw new IllegalArgumentException("bitsetSpillThreshold must be >= 1, got " + threshold);
        bitsetSpillThreshold = threshold;
    }

    private final FileHandle termsFile;
    private final FileHandle postingsFile;
    private final V10SegmentFooter footer;
    @Nullable
    private final OnDiskTrie<Integer> upperTrie;
    private final ByteComparable.Version encodingVersion;

    // Small aux pyramid directory (loaded only when segment has an aux pyramid)
    private final int auxBaseGroup;
    private final int auxFanout;
    @Nullable
    private final long[][] auxLevels;

    public V10DictionaryReader(IndexContext indexContext,
                               FileHandle termsFile,
                               FileHandle postingsFile,
                               long footerStart,
                               long termsFooterPointer,
                               ByteComparable.Version encodingVersion) throws IOException
    {
        this.termsFile = termsFile;
        this.postingsFile = postingsFile;
        this.encodingVersion = encodingVersion;

        try (IndexInput termsInput = IndexFileUtils.instance().openInput(termsFile))
        {
            if (termsFooterPointer == -1L)
                SAICodecUtils.validate(termsInput);
            else
                SAICodecUtils.validate(termsInput, termsFooterPointer);
        }
        try (IndexInput postingsInput = IndexFileUtils.instance().openInput(postingsFile))
        {
            SAICodecUtils.validate(postingsInput);
        }

        try (V10RebuffererCursor cursor = new V10RebuffererCursor(termsFile))
        {
            long fileLen = cursor.fileLength();
            this.footer = V10SegmentFooter.read(cursor, footerStart, indexContext.getKeyspace(), indexContext.getTable());
            long offsetsTableBytes = (footer.numBlocks + 1L) * footer.offsetWidth;
            if (footer.blocksStart > footer.offsetsTableStart || offsetsTableBytes > fileLen - footer.offsetsTableStart)
                throw new CorruptIndexException("Invalid V10 block offsets table bounds: blocksStart=" + footer.blocksStart
                                                + ", offsetsTableStart=" + footer.offsetsTableStart + ", numBlocks=" + footer.numBlocks,
                                                "TERMS_DATA@" + footerStart);

            if (footer.hasAuxPyramid())
            {
                if (footer.auxDirStart < 0L || footer.auxDirStart + 4L > fileLen)
                    throw new CorruptIndexException("Invalid V10 aux pyramid directory offset " + footer.auxDirStart, "TERMS_DATA@" + footer.auxDirStart);
                cursor.seek(footer.auxDirStart);
                int levelCount = cursor.readUnsignedByte();
                this.auxBaseGroup = cursor.readUnsignedShortLE();
                this.auxFanout = cursor.readUnsignedByte();
                if (levelCount > 32 || auxBaseGroup <= 0 || auxFanout < 2)
                    throw new CorruptIndexException("Invalid V10 aux pyramid header: levels=" + levelCount
                                                    + ", baseGroup=" + auxBaseGroup + ", fanout=" + auxFanout,
                                                    "TERMS_DATA@" + footer.auxDirStart);
                this.auxLevels = new long[levelCount][];
                for (int l = 0; l < levelCount; l++)
                {
                    int nodeCount = cursor.readIntLE();
                    if (nodeCount < 0 || (long) nodeCount * Long.BYTES > fileLen - cursor.position())
                        throw new CorruptIndexException("Invalid V10 aux pyramid level " + l + " nodeCount=" + nodeCount,
                                                        "TERMS_DATA@" + footer.auxDirStart);
                    long[] nodes = new long[nodeCount];
                    for (int i = 0; i < nodeCount; i++)
                        nodes[i] = cursor.readLongLE();
                    this.auxLevels[l] = nodes;
                }
            }
            else
            {
                this.auxBaseGroup = 0;
                this.auxFanout = 0;
                this.auxLevels = null;
            }
        }

        this.upperTrie = footer.numBlocks > 1 && footer.trieRoot > 0L
                         ? OnDiskTrie.open(termsFile.rebuffererFactory(), BLOCK_INDEX_DESERIALIZER, encodingVersion, true, footer.trieRoot)
                         : null;
    }

    public V10SegmentFooter footer()
    {
        return footer;
    }

    @VisibleForTesting
    public int auxLevelCount()
    {
        return auxLevels == null ? 0 : auxLevels.length;
    }

    public long memoryUsage()
    {
        if (auxLevels == null)
            return 0L;
        long bytes = 0L;
        for (int i = 0; i < auxLevels.length; i++)
            bytes += (long) auxLevels[i].length * Long.BYTES;
        return bytes;
    }

    /**
     * Finds the largest leaf block index whose separator key is {@code <= key[off..off+len)}.
     */
    public int floorBlock(byte[] key, int off, int len) throws CorruptIndexException
    {
        if (upperTrie == null || footer.numBlocks <= 1)
            return 0;

        int blockIdx;
        try (Cursor<Integer> cursor = upperTrie.cursor(Direction.REVERSE))
        {
            long pos = cursor.getPositionAndAssertFresh();
            blockIdx = -1;
            for (int i = 0; i < len; i++)
            {
                int b = key[off + i] & 0xFF;
                long target = Cursor.positionForDescentWithByte(pos, b);
                pos = cursor.skipTo(target);
                if (Cursor.isExhausted(pos))
                {
                    blockIdx = 0;
                    break;
                }
                long cmp = Cursor.compare(pos, target);
                if (cmp == 0L)
                    continue;

                // In REVERSE+ORDERED mode, a leaf node on the matched transition has ON_RETURN_PATH_BIT set
                // (so cmp > 0) and already carries its content; it is a prefix of the query key and the exact floor.
                if (Cursor.isOnReturnPath(pos)
                    && Cursor.depth(pos) == i + 1
                    && Cursor.incomingTransition(pos) == b
                    && cursor.content() != null)
                {
                    blockIdx = cursor.content().intValue();
                    break;
                }

                // Otherwise we jumped past 'b' into the largest strictly smaller branch.
                blockIdx = firstContent(cursor, pos);
                break;
            }

            if (blockIdx == -1)
            {
                // All bytes of key matched, so skip descendants to the return path of this node to find <= key.
                long returnTarget = len == 0
                                    ? Cursor.rootReturnPosition(pos)
                                    : ((pos & ~Cursor.FLAGS_MASK) | Cursor.ON_RETURN_PATH_BIT);
                pos = cursor.skipTo(returnTarget);
                blockIdx = firstContent(cursor, pos);
            }
        }
        if (blockIdx < 0 || blockIdx >= footer.numBlocks)
            throw new CorruptIndexException("Invalid V10 trie block index " + blockIdx + " for numBlocks=" + footer.numBlocks, "TERMS_DATA");
        return blockIdx;
    }

    private static int firstContent(Cursor<Integer> cursor, long pos)
    {
        long cur = pos;
        while (!Cursor.isExhausted(cur))
        {
            Integer val = cursor.content();
            if (val != null)
                return val.intValue();
            cur = cursor.advanceMultiple(null);
        }
        return 0;
    }

    private long blockStart(V10RebuffererCursor cursor, int blockIdx) throws IOException
    {
        if (blockIdx < 0 || blockIdx >= footer.numBlocks)
            throw new CorruptIndexException("Invalid V10 block index " + blockIdx + " for numBlocks=" + footer.numBlocks, "TERMS_DATA");
        if (footer.offsetWidth == 4)
            return footer.blocksStart + (cursor.readIntLEAt(footer.offsetsTableStart + ((long) blockIdx << 2)) & 0xFFFFFFFFL);
        return footer.blocksStart + cursor.readLongLEAt(footer.offsetsTableStart + ((long) blockIdx << 3));
    }

    private int blockLength(V10RebuffererCursor cursor, int blockIdx, long blockStart) throws IOException
    {
        long blockEnd;
        if (footer.offsetWidth == 4)
            blockEnd = footer.blocksStart + (cursor.readIntLEAt(footer.offsetsTableStart + (((long) blockIdx + 1L) << 2)) & 0xFFFFFFFFL);
        else
            blockEnd = footer.blocksStart + cursor.readLongLEAt(footer.offsetsTableStart + (((long) blockIdx + 1L) << 3));
        long len = blockEnd - blockStart;
        if (blockStart < footer.blocksStart || blockEnd < blockStart || blockEnd > footer.offsetsTableStart || len > Integer.MAX_VALUE)
            throw new CorruptIndexException("Invalid V10 block range for block " + blockIdx + ": [" + blockStart + ", " + blockEnd + ") outside ["
                                            + footer.blocksStart + ", " + footer.offsetsTableStart + ")", "TERMS_DATA@" + blockStart);
        return (int) len;
    }

    /**
     * Exact point lookup returning a monomorphic {@link V10PostingList}, or {@code null} if the term is absent.
     */
    @Nullable
    public PostingList exactMatch(byte[] term,
                                  int termOff,
                                  int termLen,
                                  boolean readFrequencies,
                                  @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        if (footer.numBlocks == 0)
            return null;
        int blockIdx = floorBlock(term, termOff, termLen);
        V10BlockCodec.BlockView view = EXACT_MATCH_VIEW.get();
        try (V10RebuffererCursor cursor = new V10RebuffererCursor(termsFile))
        {
            long bStart = blockStart(cursor, blockIdx);
            int bLen = blockLength(cursor, blockIdx, bStart);
            V10BlockCodec.readBlock(cursor, bStart, bLen, footer.compression, view);

            int entryIdx;
            if (footer.isNumeric)
            {
                byte[] target = (termOff == 0 && termLen == footer.fixedValueLength)
                                ? term
                                : Arrays.copyOfRange(term, termOff, termOff + termLen);
                entryIdx = V10NumericLeafBlock.findExact(view.secA, view.secAOff, view.secALen, view.entryCount, footer.numericKind, footer.fixedValueLength, target);
            }
            else
            {
                entryIdx = V10StringLeafBlock.findExact(view.secA, view.secAOff, view.secALen, view.entryCount, view.flags, term, termOff, termLen);
            }

            if (entryIdx < 0)
                return null;

            return V10SectionB.readPostingAt(view.secB, view.secBOff, view.secBLen, view.entryCount, view.flags, entryIdx,
                                             readFrequencies, postingsFile, listener);
        }
        finally
        {
            view.trimIfOversized(MAX_RETAINED_BLOCK_VIEW_BYTES);
        }
    }

    /**
     * Range / prefix / automaton query returning a merged {@link PostingList} of all matching segment row IDs.
     */
    public PostingList rangeMatch(@Nullable byte[] lower,
                                  boolean lowerInclusive,
                                  @Nullable byte[] upper,
                                  boolean upperInclusive,
                                  @Nullable CompiledAutomaton automaton,
                                  QueryContext context,
                                  @Nullable LazyMergePostingList.Rows rows,
                                  @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                                  @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
    {
        if (footer.numBlocks == 0)
            return PostingList.EMPTY;

        if (lower != null && upper != null)
        {
            int cmp = V10StringLeafBlock.compareUnsigned(lower, 0, lower.length, upper, 0, upper.length);
            if (cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive)))
                return PostingList.EMPTY;
        }

        int startBlock = lower == null ? 0 : floorBlock(lower, 0, lower.length);
        int endBlock = upper == null ? footer.numBlocks - 1 : floorBlock(upper, 0, upper.length);
        if (startBlock > endBlock)
            return PostingList.EMPTY;

        RangeCollector collector = new RangeCollector(rows);
        V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        boolean hasFilter = automaton != null;

        try (V10RebuffererCursor cursor = new V10RebuffererCursor(termsFile))
        {
            if (startBlock == endBlock)
            {
                context.checkpoint();
                collectFilteredOrBoundedBlock(cursor, startBlock, lower, lowerInclusive, upper, upperInclusive, automaton, view, collector);
            }
            else
            {
                // 1. Lower boundary block
                context.checkpoint();
                collectFilteredOrBoundedBlock(cursor, startBlock, lower, lowerInclusive, null, true, automaton, view, collector);

                // 2. Interior blocks [startBlock + 1 .. endBlock - 1]
                int intFrom = startBlock + 1;
                int intTo = endBlock; // exclusive
                if (intFrom < intTo)
                {
                    if (!hasFilter && auxLevels != null && auxLevels.length > 0)
                    {
                        collectInteriorWithAuxPyramid(cursor, intFrom, intTo, view, context, collector);
                    }
                    else if (!hasFilter)
                    {
                        for (int b = intFrom; b < intTo; b++)
                        {
                            context.checkpointPeriodically(b);
                            long bStart = blockStart(cursor, b);
                            int bLen = blockLength(cursor, b, bStart);
                            // Skip Section A and read only Section B for interior blocks.
                            V10BlockCodec.readSectionBOnly(cursor, bStart, bLen, view);
                            V10SectionB.collectRange(view.secB, view.secBOff, view.secBLen, view.entryCount, view.flags, 0, view.entryCount, collector);
                        }
                    }
                    else
                    {
                        for (int b = intFrom; b < intTo; b++)
                        {
                            context.checkpointPeriodically(b);
                            collectFilteredOrBoundedBlock(cursor, b, null, true, null, true, automaton, view, collector);
                        }
                    }
                }

                // 3. Upper boundary block
                context.checkpoint();
                collectFilteredOrBoundedBlock(cursor, endBlock, null, true, upper, upperInclusive, automaton, view, collector);
            }
        }

        return collector.buildPostingList(postingsFile, context, rows, trieListener, postingListener);
    }

    private void collectInteriorWithAuxPyramid(V10RebuffererCursor cursor,
                                               int fromBlock,
                                               int toBlockExclusive,
                                               V10BlockCodec.BlockView view,
                                               QueryContext context,
                                               RangeCollector collector) throws IOException
    {
        int cur = fromBlock;
        int end = toBlockExclusive;
        int steps = 0;

        while (cur < end)
        {
            context.checkpointPeriodically(++steps);
            boolean matchedPyramid = false;
            // Greedily pick the highest pyramid level covering [cur, cur + span) <= end.
            long span = auxBaseGroup;
            for (int l = 1; l < auxLevels.length; l++)
                span *= auxFanout;

            for (int l = auxLevels.length - 1; l >= 0; l--)
            {
                if (cur % span == 0 && cur + span <= end)
                {
                    int nodeIdx = (int) (cur / span);
                    if (nodeIdx < auxLevels[l].length)
                    {
                        long off = auxLevels[l][nodeIdx];
                        if (off >= 0L)
                            collector.addExternalOffset(off);
                        cur += (int) span;
                        matchedPyramid = true;
                        break;
                    }
                }
                span /= auxFanout;
            }

            if (!matchedPyramid)
            {
                long bStart = blockStart(cursor, cur);
                int bLen = blockLength(cursor, cur, bStart);
                V10BlockCodec.readSectionBOnly(cursor, bStart, bLen, view);
                V10SectionB.collectRange(view.secB, view.secBOff, view.secBLen, view.entryCount, view.flags, 0, view.entryCount, collector);
                cur++;
            }
        }
    }

    private void collectFilteredOrBoundedBlock(V10RebuffererCursor cursor,
                                               int blockIdx,
                                               @Nullable byte[] lower,
                                               boolean lowerInclusive,
                                               @Nullable byte[] upper,
                                               boolean upperInclusive,
                                               @Nullable CompiledAutomaton automaton,
                                               V10BlockCodec.BlockView view,
                                               RangeCollector collector) throws IOException
    {
        long bStart = blockStart(cursor, blockIdx);
        int bLen = blockLength(cursor, blockIdx, bStart);
        V10BlockCodec.readBlock(cursor, bStart, bLen, footer.compression, view);

        int fromIdx;
        int toIdx;
        if (footer.isNumeric)
        {
            fromIdx = lower == null
                      ? 0
                      : V10NumericLeafBlock.findLowerBound(view.secA, view.secAOff, view.secALen, view.entryCount, footer.numericKind, footer.fixedValueLength, lower, lowerInclusive);
            toIdx = upper == null
                    ? view.entryCount
                    : V10NumericLeafBlock.findUpperBound(view.secA, view.secAOff, view.secALen, view.entryCount, footer.numericKind, footer.fixedValueLength, upper, upperInclusive);
        }
        else
        {
            fromIdx = lower == null
                      ? 0
                      : V10StringLeafBlock.findLowerBound(view.secA, view.secAOff, view.secALen, view.entryCount, view.flags, lower, 0, lower.length, lowerInclusive);
            toIdx = upper == null
                    ? view.entryCount
                    : V10StringLeafBlock.findUpperBound(view.secA, view.secAOff, view.secALen, view.entryCount, view.flags, upper, 0, upper.length, upperInclusive);
        }

        if (fromIdx >= toIdx)
            return;

        if (automaton != null && !footer.isNumeric)
        {
            try
            {
                V10StringLeafBlock.scanAutomaton(view.secA, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                 fromIdx, toIdx, automaton, entryIdx -> {
                    try
                    {
                        V10SectionB.collectEntry(view.secB, view.secBOff, view.secBLen, view.entryCount, view.flags, entryIdx, collector);
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                });
            }
            catch (UncheckedIOException e)
            {
                throw e.getCause();
            }
            return;
        }

        V10SectionB.collectRange(view.secB, view.secBOff, view.secBLen, view.entryCount, view.flags, fromIdx, toIdx, collector);
    }

    /**
     * Returns an ordered {@link TermsIterator} over {@code [lower, upper]} (ASC or DESC) without per-term trie hops.
     */
    public TermsIterator termsIterator(@Nullable byte[] lower,
                                       boolean lowerInclusive,
                                       @Nullable byte[] upper,
                                       boolean upperInclusive,
                                       @Nullable CompiledAutomaton automaton,
                                       boolean ascending,
                                       boolean readFrequencies) throws IOException
    {
        return new BlockTermsIterator(lower, lowerInclusive, upper, upperInclusive, automaton, ascending, readFrequencies);
    }

    @Override
    public void close()
    {
        try
        {
            termsFile.close();
        }
        finally
        {
            postingsFile.close();
        }
    }

    private static final class RangeCollector implements V10SectionB.RowCollector
    {
        @Nullable
        private final LazyMergePostingList.Rows rows;
        private final int spillThreshold;
        private boolean filterByRows;
        private int minRow;
        private int maxRow = Integer.MAX_VALUE;

        private int[] inlineRows = new int[256];
        private int inlineCount = 0;

        // Bitset spillover for wide inline ranges to bound heap to ~1 bit/row and skip radix-sort scratch.
        private long[] inlineBits;
        private int bitWordCount;
        private int bitBase;
        private int bitCount;

        private long[] extOffsets = new long[16];
        private int extCount = 0;

        RangeCollector(@Nullable LazyMergePostingList.Rows rows)
        {
            this.rows = rows;
            this.spillThreshold = bitsetSpillThreshold;
        }

        @Override
        public void addRowId(int rowId)
        {
            if (inlineBits != null)
            {
                if (!filterByRows || (rowId >= minRow && rowId <= maxRow))
                    setBit(rowId);
                return;
            }
            if (inlineCount >= spillThreshold)
            {
                spillToBitset();
                if (!filterByRows || (rowId >= minRow && rowId <= maxRow))
                    setBit(rowId);
                return;
            }
            if (inlineCount == inlineRows.length)
                inlineRows = Arrays.copyOf(inlineRows, inlineRows.length * 2);
            inlineRows[inlineCount++] = rowId;
        }

        private void spillToBitset()
        {
            if (rows != null)
            {
                filterByRows = true;
                minRow = rows.firstRow();
                maxRow = rows.lastRow();
                bitBase = minRow;
                long span = (long) maxRow - minRow + 1L;
                if (span <= 0L)
                {
                    inlineBits = new long[0];
                    bitWordCount = 0;
                    inlineRows = null;
                    inlineCount = 0;
                    return;
                }
                int words = (int) ((span + 63L) >>> 6);
                inlineBits = new long[Math.max(1, words)];
                bitWordCount = inlineBits.length;
            }
            else
            {
                bitBase = 0;
                int maxVal = 0;
                for (int i = 0; i < inlineCount; i++)
                {
                    if (inlineRows[i] > maxVal)
                        maxVal = inlineRows[i];
                }
                int words = (maxVal >>> 6) + 1;
                inlineBits = new long[Math.max(1, words)];
                bitWordCount = inlineBits.length;
            }
            for (int i = 0; i < inlineCount; i++)
            {
                int r = inlineRows[i];
                if (!filterByRows || (r >= minRow && r <= maxRow))
                    setBit(r);
            }
            inlineRows = null;
            inlineCount = 0;
        }

        private void setBit(int rowId)
        {
            int rel = rowId - bitBase;
            int w = rel >>> 6;
            if (w >= inlineBits.length)
                inlineBits = Arrays.copyOf(inlineBits, Math.max(w + 1, inlineBits.length * 2));
            if (w >= bitWordCount)
                bitWordCount = w + 1;
            long mask = 1L << rel;
            if ((inlineBits[w] & mask) == 0L)
            {
                inlineBits[w] |= mask;
                bitCount++;
            }
        }

        @Override
        public void addExternalOffset(long postingsFileOffset)
        {
            if (extCount == extOffsets.length)
                extOffsets = Arrays.copyOf(extOffsets, extOffsets.length * 2);
            extOffsets[extCount++] = postingsFileOffset;
        }

        PostingList buildPostingList(FileHandle postingsFile,
                                     QueryContext context,
                                     @Nullable LazyMergePostingList.Rows rows,
                                     @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                                     @Nullable QueryEventListener.PostingListEventListener postingListener) throws IOException
        {
            boolean hasInline = inlineBits != null ? bitCount > 0 : inlineCount > 0;
            if (!hasInline && extCount == 0)
            {
                if (trieListener != null)
                    trieListener.onPostingListsMerged(0);
                return PostingList.EMPTY;
            }

            int inlineUnique = 0;
            if (inlineBits == null && inlineCount > 0)
                inlineUnique = V10IntRadixSort.sortAndDeduplicate(inlineRows, inlineCount);

            if (extCount == 0)
            {
                if (trieListener != null)
                    trieListener.onPostingListsMerged(1);
                return openInline(inlineUnique);
            }

            int maxLazy = TermsReader.getMaxLazyPostingLists();
            if (rows != null && extCount + (hasInline ? 1 : 0) > maxLazy)
            {
                return LazyMergePostingList.merge(new ExternalMergeSource(postingsFile,
                                                                          inlineBits == null && inlineUnique > 0 ? inlineRows : null,
                                                                          inlineUnique,
                                                                          inlineBits != null && bitCount > 0 ? inlineBits : null,
                                                                          bitWordCount,
                                                                          bitBase,
                                                                          bitCount,
                                                                          extOffsets,
                                                                          extCount,
                                                                          context,
                                                                          rows,
                                                                          trieListener,
                                                                          postingListener),
                                                  maxLazy);
            }

            List<PostingList> lists = new ArrayList<>(extCount + (hasInline ? 1 : 0));
            if (hasInline)
                lists.add(openInline(inlineUnique));
            try
            {
                for (int i = 0; i < extCount; i++)
                {
                    context.checkpointPeriodically(i);
                    lists.add(V10PostingList.openExternal(postingsFile, extOffsets[i], false, postingListener));
                }
                if (trieListener != null)
                    trieListener.onPostingListsMerged(lists.size());
                if (lists.size() == 1)
                    return lists.get(0);
                return MergePostingList.merge(lists);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(lists);
                throw t;
            }
        }

        private PostingList openInline(int inlineUnique)
        {
            if (inlineBits != null)
                return V10PostingList.ofBitset(inlineBits, bitWordCount, bitBase, bitCount);
            return inlineUnique == 1
                   ? V10PostingList.singleton(inlineRows[0])
                   : V10PostingList.ofArray(inlineRows, inlineUnique);
        }
    }

    private static final class ExternalMergeSource implements LazyMergePostingList.Source
    {
        private final FileHandle postingsFile;
        @Nullable
        private final int[] inlineRows;
        private final int inlineUnique;
        @Nullable
        private final long[] inlineBits;
        private final int inlineBitWordCount;
        private final int inlineBitBase;
        private final int inlineBitCount;
        private final long[] extOffsets;
        private final int extCount;
        private final QueryContext context;
        private final LazyMergePostingList.Rows rows;
        @Nullable
        private final QueryEventListener.TrieIndexEventListener trieListener;
        @Nullable
        private final QueryEventListener.PostingListEventListener postingListener;

        private int nextIdx;
        private int steps;
        private int opened;

        ExternalMergeSource(FileHandle postingsFile,
                            @Nullable int[] inlineRows,
                            int inlineUnique,
                            @Nullable long[] inlineBits,
                            int inlineBitWordCount,
                            int inlineBitBase,
                            int inlineBitCount,
                            long[] extOffsets,
                            int extCount,
                            QueryContext context,
                            LazyMergePostingList.Rows rows,
                            @Nullable QueryEventListener.TrieIndexEventListener trieListener,
                            @Nullable QueryEventListener.PostingListEventListener postingListener)
        {
            this.postingsFile = postingsFile;
            this.inlineRows = inlineRows;
            this.inlineUnique = inlineUnique;
            this.inlineBits = inlineBits;
            this.inlineBitWordCount = inlineBitWordCount;
            this.inlineBitBase = inlineBitBase;
            this.inlineBitCount = inlineBitCount;
            this.extOffsets = extOffsets;
            this.extCount = extCount;
            this.context = context;
            this.rows = rows;
            this.trieListener = trieListener;
            this.postingListener = postingListener;
            this.nextIdx = (inlineUnique > 0 || inlineBitCount > 0) ? -1 : 0;
        }

        @Override
        public long nextPostingListId()
        {
            if (nextIdx == -1)
            {
                nextIdx = 0;
                return Long.MAX_VALUE; // sentinel for inline postings
            }
            if (nextIdx < extCount)
                return extOffsets[nextIdx++];
            return -1L;
        }

        @Override
        public PostingList open(long id) throws IOException
        {
            opened++;
            if (id == Long.MAX_VALUE)
            {
                if (inlineBits != null)
                    return V10PostingList.ofBitset(inlineBits, inlineBitWordCount, inlineBitBase, inlineBitCount);
                return inlineUnique == 1
                       ? V10PostingList.singleton(inlineRows[0])
                       : V10PostingList.ofArray(inlineRows, inlineUnique);
            }
            return V10PostingList.openExternal(postingsFile, id, false, postingListener);
        }

        @Override
        public int firstRow()
        {
            return rows.firstRow();
        }

        @Override
        public int lastRow()
        {
            return rows.lastRow();
        }

        @Override
        public int lastSegmentRow()
        {
            return rows.lastSegmentRow();
        }

        @Override
        public void checkpoint()
        {
            context.checkpointPeriodically(++steps);
        }

        @Override
        public void close()
        {
            if (trieListener != null)
                trieListener.onPostingListsMerged(opened);
        }
    }

    private final class BlockTermsIterator implements TermsIterator
    {
        @Nullable
        private final byte[] lower;
        private final boolean lowerInclusive;
        @Nullable
        private final byte[] upper;
        private final boolean upperInclusive;
        @Nullable
        private final CompiledAutomaton automaton;
        private final boolean ascending;
        private final boolean readFrequencies;

        private final V10RebuffererCursor termsCursor;
        // Double-buffered block views so hasNext() prefetching the next block never overwrites currentView before postings()
        private V10BlockCodec.BlockView currentView;
        private V10BlockCodec.BlockView loadView = new V10BlockCodec.BlockView();
        private V10BlockCodec.BlockView spareView;

        private int currentBlock;
        private final int firstBlock;
        private final int lastBlock;
        private boolean exhausted;

        // Decoded slice for loadView
        private byte[][] blockTerms;
        private int[] blockEntryIndices;
        private int slicePos;
        private int sliceLen;

        private byte[] currentTerm;
        private int currentEntryIdx = -1;
        private byte[] pendingTerm;
        private int pendingEntryIdx = -1;
        private V10BlockCodec.BlockView pendingView;

        BlockTermsIterator(@Nullable byte[] lower,
                           boolean lowerInclusive,
                           @Nullable byte[] upper,
                           boolean upperInclusive,
                           @Nullable CompiledAutomaton automaton,
                           boolean ascending,
                           boolean readFrequencies) throws IOException
        {
            this.lower = lower;
            this.lowerInclusive = lowerInclusive;
            this.upper = upper;
            this.upperInclusive = upperInclusive;
            this.automaton = automaton;
            this.ascending = ascending;
            this.readFrequencies = readFrequencies;

            boolean empty = footer.numBlocks == 0;
            if (!empty && lower != null && upper != null)
            {
                int cmp = V10StringLeafBlock.compareUnsigned(lower, 0, lower.length, upper, 0, upper.length);
                if (cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive)))
                    empty = true;
            }

            if (empty)
            {
                this.firstBlock = 0;
                this.lastBlock = -1;
                this.currentBlock = -1;
                this.exhausted = true;
                this.termsCursor = null;
            }
            else
            {
                // Compute block bounds before opening termsCursor so a CorruptIndexException never leaks the cursor.
                this.firstBlock = lower == null ? 0 : floorBlock(lower, 0, lower.length);
                this.lastBlock = upper == null ? footer.numBlocks - 1 : floorBlock(upper, 0, upper.length);
                this.exhausted = firstBlock > lastBlock;
                this.currentBlock = ascending ? firstBlock : lastBlock;
                this.termsCursor = exhausted ? null : new V10RebuffererCursor(termsFile);
            }
        }

        @Override
        public boolean hasNext()
        {
            if (pendingTerm != null)
                return true;
            if (exhausted)
                return false;

            try
            {
                while (true)
                {
                    if (slicePos < sliceLen)
                    {
                        pendingTerm = blockTerms[slicePos];
                        pendingEntryIdx = blockEntryIndices[slicePos];
                        pendingView = loadView;
                        slicePos++;
                        return true;
                    }
                    if (!loadNextBlock())
                    {
                        exhausted = true;
                        return false;
                    }
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private boolean loadNextBlock() throws IOException
        {
            // Keep currentView intact if postings() may still read from it while we advance into the next block.
            if (currentView != null && loadView == currentView)
            {
                if (spareView == null)
                    spareView = new V10BlockCodec.BlockView();
                loadView = spareView;
                spareView = null;
            }

            while (ascending ? currentBlock <= lastBlock : currentBlock >= firstBlock)
            {
                int blk = currentBlock;
                currentBlock = ascending ? currentBlock + 1 : currentBlock - 1;

                long bStart = blockStart(termsCursor, blk);
                int bLen = blockLength(termsCursor, blk, bStart);
                V10BlockCodec.readBlock(termsCursor, bStart, bLen, footer.compression, loadView);

                int fromIdx;
                int toIdx;
                if (footer.isNumeric)
                {
                    fromIdx = (blk == firstBlock && lower != null)
                              ? V10NumericLeafBlock.findLowerBound(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, footer.numericKind, footer.fixedValueLength, lower, lowerInclusive)
                              : 0;
                    toIdx = (blk == lastBlock && upper != null)
                            ? V10NumericLeafBlock.findUpperBound(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, footer.numericKind, footer.fixedValueLength, upper, upperInclusive)
                            : loadView.entryCount;
                }
                else
                {
                    fromIdx = (blk == firstBlock && lower != null)
                              ? V10StringLeafBlock.findLowerBound(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, loadView.flags, lower, 0, lower.length, lowerInclusive)
                              : 0;
                    toIdx = (blk == lastBlock && upper != null)
                            ? V10StringLeafBlock.findUpperBound(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, loadView.flags, upper, 0, upper.length, upperInclusive)
                            : loadView.entryCount;
                }

                if (fromIdx >= toIdx)
                    continue;

                byte[][] decoded;
                if (footer.isNumeric)
                {
                    int n = toIdx - fromIdx;
                    decoded = new byte[n][];
                    for (int i = 0; i < n; i++)
                    {
                        byte[] term = new byte[footer.fixedValueLength];
                        V10NumericLeafBlock.decodeTermAt(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, footer.numericKind, footer.fixedValueLength, fromIdx + i, term);
                        decoded[i] = term;
                    }
                }
                else
                {
                    decoded = V10StringLeafBlock.decodeRangeTerms(loadView.secA, loadView.secAOff, loadView.secALen, loadView.entryCount, loadView.flags, fromIdx, toIdx);
                }

                int count = decoded.length;
                byte[][] keptTerms = new byte[count][];
                int[] keptIndices = new int[count];
                int kept = 0;
                if (ascending)
                {
                    for (int i = 0; i < count; i++)
                    {
                        byte[] t = decoded[i];
                        if (V10StringLeafBlock.matchesPattern(automaton, t))
                        {
                            keptTerms[kept] = t;
                            keptIndices[kept] = fromIdx + i;
                            kept++;
                        }
                    }
                }
                else
                {
                    for (int i = count - 1; i >= 0; i--)
                    {
                        byte[] t = decoded[i];
                        if (V10StringLeafBlock.matchesPattern(automaton, t))
                        {
                            keptTerms[kept] = t;
                            keptIndices[kept] = fromIdx + i;
                            kept++;
                        }
                    }
                }

                if (kept > 0)
                {
                    blockTerms = keptTerms;
                    blockEntryIndices = keptIndices;
                    slicePos = 0;
                    sliceLen = kept;
                    return true;
                }
            }
            return false;
        }

        @Override
        public ByteComparable next()
        {
            if (!hasNext())
                return null;
            if (currentView != null && currentView != pendingView)
                spareView = currentView;
            currentView = pendingView;
            currentTerm = pendingTerm;
            currentEntryIdx = pendingEntryIdx;
            pendingTerm = null;
            pendingEntryIdx = -1;
            pendingView = null;
            return ByteComparable.preencoded(encodingVersion, currentTerm);
        }

        @Override
        public PostingList postings() throws IOException
        {
            assert currentEntryIdx >= 0 && currentView != null;
            return V10SectionB.readPostingAt(currentView.secB, currentView.secBOff, currentView.secBLen, currentView.entryCount, currentView.flags,
                                             currentEntryIdx, readFrequencies, postingsFile, null);
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close()
        {
            if (termsCursor != null)
                termsCursor.close();
        }
    }
}
