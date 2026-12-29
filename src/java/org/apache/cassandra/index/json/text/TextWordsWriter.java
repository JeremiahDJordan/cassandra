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

package org.apache.cassandra.index.json.text;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.json.words.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.json.words.V10SectionB;
import org.apache.cassandra.index.sai.disk.json.words.V10StringLeafBlock;
import org.apache.cassandra.index.sai.disk.json.words.V10UpperTrie;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.store.IndexOutput;

/**
 * Writes all analyzed paths of a segment into one shared {@link TextFiles#WORDS} + {@link TextFiles#ROWS}
 * file pair and a page-aligned {@link TextFiles#TREE} separator trie. Each key is prefixed with its 2-byte
 * big-endian path number so leaf block prefixes absorb the path overhead.
 */
@NotThreadSafe
final class TextWordsWriter implements Closeable
{
    static final int DATA_MAGIC = 0x54584A41;
    static final int DATA_VERSION = 1;
    static final int DATA_HEADER_BYTES = 16;
    static final int DATA_FOOTER_BYTES = 16;
    private static final int TARGET_BLOCK_BYTES = PageAware.PAGE_SIZE;
    private static final int MAX_ENTRIES_PER_BLOCK = V10BlockCodec.MAX_ENTRIES_PER_BLOCK;
    private static final int PAGE_PAD_THRESHOLD = 128;

    private final IndexOutput wordsOutput;
    private final IndexOutput rowsOutput;
    private final V10PageCursor.PageAwareOutput wordsOut;
    private final V10PostingsWriter postingsWriter;

    private final V10StringLeafBlock.Builder sectionA = new V10StringLeafBlock.Builder();
    private final V10SectionB.Builder sectionB = new V10SectionB.Builder();
    private final DataOutputBuffer sectionBBuf = new DataOutputBuffer(1024);
    private final DataOutputBuffer inlineScratch = new DataOutputBuffer(512);
    private final byte[] blockHeaderScratch = new byte[V10BlockCodec.COMPACT_HEADER_BYTES];

    private final int[] inlineRowBuf = new int[V10PostingsWriter.MAX_INLINE_ROWS + 1];
    private final int[] inlineFreqBuf = new int[V10PostingsWriter.MAX_INLINE_ROWS + 1];
    private byte[] keyScratch = new byte[128];

    private long[] blockStartOffsets = new long[64];
    private int numBlocks;
    private final List<byte[]> separators = new ArrayList<>();
    private byte[] prevBlockLastKey;
    private int prevBlockLastKeyLen;

    private long blocksEnd;
    private long treeRoot = -1L;

    static TextWordsWriter open(TextFiles files) throws IOException
    {
        IndexOutput words = files.create(TextFiles.WORDS);
        IndexOutput rows = null;
        try
        {
            rows = files.create(TextFiles.ROWS);
            return new TextWordsWriter(words, rows);
        }
        catch (Throwable t)
        {
            Throwables.close(t, rows, words);
            throw t;
        }
    }

    private TextWordsWriter(IndexOutput wordsOutput, IndexOutput rowsOutput) throws IOException
    {
        this.wordsOutput = wordsOutput;
        this.rowsOutput = rowsOutput;
        writeDataHeader(wordsOutput);
        writeDataHeader(rowsOutput);
        this.wordsOut = new V10PageCursor.PageAwareOutput(wordsOutput);
        this.postingsWriter = new V10PostingsWriter(rowsOutput);
    }

    static void writeDataHeader(IndexOutput out) throws IOException
    {
        out.writeInt(DATA_MAGIC);
        out.writeInt(DATA_VERSION);
        out.writeLong(0L);
    }

    static void writeDataFooter(IndexOutput out) throws IOException
    {
        out.writeInt(~DATA_MAGIC);
        out.writeInt(0);
        out.writeLong(0L);
    }

    void setEncodedLengths(byte[] encodedLengths)
    {
        postingsWriter.setEncodedLengths(encodedLengths);
    }

    /**
     * Adds one strictly ascending {@code (path, word)} entry with its sorted rows and frequencies.
     */
    void add(int path, byte[] wordBytes, int wordOff, int wordLen, TextSource.WordRows rows) throws IOException
    {
        int keyLen = 2 + wordLen;
        if (keyScratch.length < keyLen)
            keyScratch = new byte[Math.max(keyLen, keyScratch.length * 2)];
        keyScratch[0] = (byte) (path >>> 8);
        keyScratch[1] = (byte) path;
        if (wordLen > 0)
            System.arraycopy(wordBytes, wordOff, keyScratch, 2, wordLen);

        int buffered = 0;
        int rowId;
        while (buffered <= V10PostingsWriter.MAX_INLINE_ROWS && (rowId = rows.next()) != RowIterator.END)
        {
            inlineRowBuf[buffered] = rowId;
            inlineFreqBuf[buffered] = rows.frequency();
            buffered++;
        }
        if (buffered == 0)
            return;

        int singletonRow = buffered == 1 ? inlineRowBuf[0] : -1;
        boolean singletonFreqGt1 = buffered == 1 && inlineFreqBuf[0] > 1;
        if (shouldFlushCurrentBlock(keyScratch, keyLen, buffered, singletonRow, singletonFreqGt1))
            flushCurrentBlock(false);
        sectionA.addTerm(keyScratch, 0, keyLen);

        if (buffered == 1)
        {
            sectionB.addSingleton(inlineRowBuf[0], inlineFreqBuf[0]);
            return;
        }
        if (buffered <= V10PostingsWriter.MAX_INLINE_ROWS
            && V10PostingsWriter.tryEncodeInlineList(inlineScratch, inlineRowBuf, inlineFreqBuf, buffered, V10PostingsWriter.MAX_INLINE_BYTES))
        {
            sectionB.addInlineList(inlineScratch.getData(), inlineScratch.getLength());
            return;
        }

        postingsWriter.startList();
        for (int i = 0; i < buffered; i++)
            postingsWriter.addRow(inlineRowBuf[i], inlineFreqBuf[i]);
        if (buffered > V10PostingsWriter.MAX_INLINE_ROWS)
        {
            while ((rowId = rows.next()) != RowIterator.END)
                postingsWriter.addRow(rowId, rows.frequency());
        }
        postingsWriter.finishList();
        sectionB.addExternalList(postingsWriter.lastBlocksStart(), postingsWriter.lastFooterOffset(),
                                 postingsWriter.lastListEnd(), postingsWriter.lastRowCount());
    }

    /**
     * Flushes the final leaf block and writes the separator upper trie to {@code treeOutput}.
     */
    void finish(IndexOutput treeOutput) throws IOException
    {
        flushCurrentBlock(true);
        this.blocksEnd = wordsOut.position();
        if (numBlocks > 1)
            this.treeRoot = V10UpperTrie.write(treeOutput, separators, blockStartOffsets, numBlocks);
        else
            this.treeRoot = -1L;
        writeDataFooter(wordsOutput);
        writeDataFooter(rowsOutput);
    }

    long blocksEnd()
    {
        return blocksEnd;
    }

    long treeRoot()
    {
        return treeRoot;
    }

    int numBlocks()
    {
        return numBlocks;
    }

    long wordsLength()
    {
        return wordsOutput.getFilePointer();
    }

    long wordsChecksum() throws IOException
    {
        return wordsOutput.getChecksum();
    }

    long rowsLength()
    {
        return postingsWriter.length();
    }

    long rowsChecksum() throws IOException
    {
        return rowsOutput.getChecksum();
    }

    private int estimateNextPostingBytes(int count, int singletonRowId, boolean singletonFreqGt1)
    {
        int entries = sectionB.count();
        int curEst = sectionB.estimatedBytes();
        int curWidth = sectionB.currentSlotWidth();
        if (count == 1 && !singletonFreqGt1)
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

        boolean maybeInline = count <= V10PostingsWriter.MAX_INLINE_ROWS;
        int nextSlotVal = maybeInline ? sectionB.inlinePoolLength() : sectionB.extCount();
        int nextWidth = Math.max(curWidth, V10SectionB.rowIdWidth(nextSlotVal));
        int nextExtCount = sectionB.extCount() + (maybeInline ? 0 : 1);
        int payloadCost = maybeInline ? Math.min(V10PostingsWriter.MAX_INLINE_BYTES, count * 10 + 4) : 0;
        int nextEst = V10SectionB.packedTagBytes(entries + 1) + (entries + 1) * nextWidth
                      + Integer.BYTES + nextExtCount * V10SectionB.EXT_ENTRY_BYTES
                      + sectionB.inlinePoolLength() + payloadCost;
        return Math.max(0, nextEst - curEst);
    }

    private boolean shouldFlushCurrentBlock(byte[] nextKey, int nextKeyLen, int count, int singletonRowId, boolean singletonFreqGt1)
    {
        int entries = sectionA.entryCount();
        if (entries == 0)
            return false;
        if (entries >= MAX_ENTRIES_PER_BLOCK)
            return true;

        int pageRem = wordsOut.bytesLeftInPage();
        int budget = pageRem <= TARGET_BLOCK_BYTES ? pageRem : TARGET_BLOCK_BYTES;
        int est = V10BlockCodec.COMPACT_HEADER_BYTES
                  + sectionA.estimatedBytesWithNext(nextKey, 0, nextKeyLen)
                  + sectionB.estimatedBytes()
                  + estimateNextPostingBytes(count, singletonRowId, singletonFreqGt1);
        return est > budget;
    }

    private void flushCurrentBlock(boolean isFinal) throws IOException
    {
        int entryCount = sectionA.entryCount();
        if (entryCount == 0)
            return;

        sectionA.finish();
        byte[] firstKey = sectionA.firstKey();
        int firstKeyLen = sectionA.firstKeyLen();
        byte[] lastKey = sectionA.lastKey();
        int lastKeyOff = sectionA.lastKeyOff();
        int lastKeyLen = sectionA.lastKeyLen();
        byte[] secAData = sectionA.data();
        int secALen = sectionA.length();

        sectionBBuf.clear();
        int blockFlags = sectionB.writeTo(sectionBBuf);
        int secBLen = sectionBBuf.getLength();

        long blockStartPos = wordsOut.position();

        boolean padToPage = false;
        if (!isFinal)
        {
            int exactLen = V10BlockCodec.COMPACT_HEADER_BYTES + secALen + secBLen;
            long afterBlock = blockStartPos + exactLen;
            if (PageAware.bytesLeftInPage(afterBlock) < PAGE_PAD_THRESHOLD)
            {
                padToPage = true;
                blockFlags |= V10BlockCodec.FLAG_PAD_TO_PAGE;
            }
        }

        V10BlockCodec.writeBlock(wordsOut, entryCount, blockFlags, secAData, secALen,
                                 sectionBBuf.getData(), secBLen, blockHeaderScratch);
        if (padToPage)
            wordsOut.padToPageBoundary();

        if (numBlocks == blockStartOffsets.length)
            blockStartOffsets = Arrays.copyOf(blockStartOffsets, numBlocks * 2);
        blockStartOffsets[numBlocks] = blockStartPos;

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
        sectionA.reset();
        sectionB.reset();
    }

    @Override
    public void close() throws IOException
    {
        Throwable fail = Throwables.close(null, sectionBBuf, inlineScratch, postingsWriter, wordsOutput);
        Throwables.maybeFail(fail, IOException.class);
    }
}
