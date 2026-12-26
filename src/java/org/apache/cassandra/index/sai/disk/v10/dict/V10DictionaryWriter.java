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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.postings.MergePostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.Throwables;

/**
 * Unified SAI format JA dictionary writer for both strings (literals) and 1D numerics.
 * <p>
 * Streams strictly ascending terms into two-section leaf blocks (4 KiB default or configured
 * compression chunk length), stores inline small postings in Section B and large postings in
 * {@code POSTING_LISTS}, writes a shortest-prefix compact upper trie using {@link ForwardOnDiskTrieWriter},
 * appends a packed block-offsets table, builds an optional bottom-up auxiliary postings pyramid for wide
 * numeric ranges, and terminates the segment with {@link V10SegmentFooter} and {@link SAICodecUtils#writeFooter}.
 */
@NotThreadSafe
public final class V10DictionaryWriter implements Closeable
{
    public static final int DEFAULT_TARGET_BLOCK_BYTES = 4096;
    public static final int DEFAULT_AUX_BASE_GROUP = 32;
    public static final int DEFAULT_AUX_FANOUT = 8;

    private final IndexComponents.ForWrite components;
    private final boolean isNumeric;
    private final boolean writeFrequencies;
    private final int fixedValueLength;
    private final int numericKind;
    @Nullable
    private final CompressionParams compression;
    private final int targetBlockBytes;
    private final int auxMinBlocks;
    private final int auxBaseGroup;
    private final int auxFanout;

    private final IndexOutputWriter termsOut;
    private final V10PostingsWriter postingsWriter;
    private final long termsStartOffset;
    private final long postingsStartOffset;
    private final long blocksStart;

    private final V10StringLeafBlock.Builder stringBlock;
    private final V10NumericLeafBlock.Builder numericBlock;
    private final V10SectionB.Builder sectionB;
    private final DataOutputBuffer sectionBBuf = new DataOutputBuffer(1024);
    private final DataOutputBuffer inlineScratch = new DataOutputBuffer(512);
    @Nullable
    private final V10BlockCodec.CompressBuffer compressBuffer;

    // Reusable per-term posting collection buffers
    private int[] termRows = new int[256];
    private int[] termFreqs = new int[256];

    // Block metadata & shortest-prefix separators for the upper compact trie
    private long[] blockEndOffsets = new long[64];
    private int numBlocks = 0;
    private final List<byte[]> separators = new ArrayList<>();
    private byte[] prevBlockLastKey = null;
    private int prevBlockLastKeyLen = 0;

    // Streaming Level-0 aux pyramid group buffer (numerics only, allocated only when auxEnabled)
    private final boolean auxEnabled;
    private final List<int[]> deferredGroupRows;
    private final List<Long> level0Offsets;
    private int[] auxGroupRows;
    private int auxGroupRowCount = 0;
    private int auxGroupBlockCount = 0;
    private boolean auxActivated = false;

    private long termCount = 0L;
    private long postingCount = 0L;

    public V10DictionaryWriter(IndexComponents.ForWrite components,
                               boolean isNumeric,
                               boolean writeFrequencies,
                               int fixedValueLength,
                               @Nullable CompressionParams compression,
                               int auxMinBlocks) throws IOException
    {
        this.components = components;
        this.isNumeric = isNumeric;
        this.writeFrequencies = !isNumeric && writeFrequencies;
        this.fixedValueLength = isNumeric ? fixedValueLength : 0;
        this.numericKind = isNumeric ? V10SegmentFooter.numericKindFor(fixedValueLength) : V10SegmentFooter.NUMERIC_KIND_STRING;
        this.compression = (compression != null && compression.isEnabled()) ? compression : null;
        this.targetBlockBytes = this.compression != null ? this.compression.chunkLength() : DEFAULT_TARGET_BLOCK_BYTES;
        this.auxEnabled = isNumeric && auxMinBlocks != Integer.MAX_VALUE;
        this.auxBaseGroup = this.auxEnabled ? Math.min(DEFAULT_AUX_BASE_GROUP, Math.max(8, auxMinBlocks)) : 0;
        this.auxFanout = DEFAULT_AUX_FANOUT;
        this.auxMinBlocks = this.auxEnabled ? Math.max(auxBaseGroup, auxMinBlocks) : Integer.MAX_VALUE;

        this.termsOut = components.addOrGet(IndexComponentType.TERMS_DATA).openOutput(true);
        V10PostingsWriter pw = null;
        try
        {
            this.termsStartOffset = termsOut.getFilePointer();
            SAICodecUtils.writeHeader(termsOut);
            this.blocksStart = termsOut.getFilePointer();

            pw = new V10PostingsWriter(components, this.writeFrequencies);
            this.postingsStartOffset = pw.getStartOffset();
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, pw, termsOut);
            throw t;
        }
        this.postingsWriter = pw;

        this.stringBlock = isNumeric ? null : new V10StringLeafBlock.Builder();
        this.numericBlock = isNumeric ? new V10NumericLeafBlock.Builder(fixedValueLength) : null;
        this.sectionB = new V10SectionB.Builder(this.writeFrequencies);
        this.compressBuffer = this.compression != null
                              ? new V10BlockCodec.CompressBuffer(this.compression.getSstableCompressor(), targetBlockBytes)
                              : null;

        if (this.auxEnabled)
        {
            this.deferredGroupRows = new ArrayList<>();
            this.level0Offsets = new ArrayList<>();
            this.auxGroupRows = null;
        }
        else
        {
            this.deferredGroupRows = null;
            this.level0Offsets = null;
            this.auxGroupRows = null;
        }
    }

    public long getPostingCount()
    {
        return postingCount;
    }

    /**
     * Adds one strictly ascending term with its sorted {@link PostingList}.
     */
    public void add(byte[] termBytes, int termLen, PostingList postings) throws IOException
    {
        int n = 0;
        int rowId;
        while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
        {
            if (n == termRows.length)
            {
                int next = termRows.length * 2;
                termRows = Arrays.copyOf(termRows, next);
                if (writeFrequencies)
                    termFreqs = Arrays.copyOf(termFreqs, next);
            }
            termRows[n] = rowId;
            if (writeFrequencies)
                termFreqs[n] = postings.frequency();
            n++;
        }
        if (n == 0)
            return;
        addRaw(termBytes, termLen, termRows, writeFrequencies ? termFreqs : null, n);
    }

    /**
     * Adds one strictly ascending term with strictly ascending row IDs (and optional BM25 frequencies).
     */
    public void addRaw(byte[] termBytes, int termLen, int[] rowIds, @Nullable int[] freqs, int count) throws IOException
    {
        if (count == 0)
            return;

        // Flush current block before appending if it has reached the target size.
        if (shouldFlushCurrentBlock(termLen))
            flushCurrentBlock();

        if (isNumeric)
        {
            numericBlock.addValue(termBytes);
            if (auxEnabled)
                appendAuxRows(rowIds, count);
        }
        else
        {
            stringBlock.addTerm(termBytes, termLen);
        }

        if (count == 1)
        {
            int f = (writeFrequencies && freqs != null) ? freqs[0] : 1;
            sectionB.addSingleton(rowIds[0], f);
        }
        else
        {
            inlineScratch.clear();
            V10PostingsWriter.encodeInlineList(inlineScratch, rowIds, freqs, count, writeFrequencies);
            int inlineLen = inlineScratch.getLength();
            if (inlineLen <= V10PostingsWriter.MAX_INLINE_BYTES)
            {
                sectionB.addInlineList(inlineScratch.getData(), inlineLen);
            }
            else
            {
                long extOffset = postingsWriter.write(rowIds, freqs, count);
                sectionB.addExternalList(extOffset);
            }
        }

        termCount++;
        postingCount += count;
    }

    private boolean shouldFlushCurrentBlock(int nextTermLen)
    {
        int entries = isNumeric ? numericBlock.entryCount() : stringBlock.entryCount();
        if (entries == 0)
            return false;
        if (entries >= V10BlockCodec.MAX_ENTRIES_PER_BLOCK)
            return true;

        if (isNumeric)
        {
            // Flush numeric blocks on 128-entry chunk boundaries for optimal columnar packing.
            if (numericBlock.stageCount() != 0)
                return false;
            int est = V10BlockCodec.HEADER_BYTES + numericBlock.estimatedSectionABytes()
                      + sectionB.estimatedBytes() + V10BlockCodec.TRAILER_BYTES;
            // Estimate next 128-entry chunk cost from the average bytes per chunk written so far.
            int chunksWritten = Math.max(1, entries / V10NumericLeafBlock.CHUNK_SIZE);
            int payloadSoFar = est - V10BlockCodec.HEADER_BYTES - V10BlockCodec.TRAILER_BYTES;
            int chunkEst = Math.max(256, payloadSoFar / chunksWritten);
            return est + chunkEst > targetBlockBytes;
        }
        else
        {
            int est = V10BlockCodec.HEADER_BYTES + stringBlock.estimatedSectionABytes()
                      + sectionB.estimatedBytes() + V10BlockCodec.TRAILER_BYTES + nextTermLen + 8;
            return est > targetBlockBytes;
        }
    }

    private void flushCurrentBlock() throws IOException
    {
        int entryCount = isNumeric ? numericBlock.entryCount() : stringBlock.entryCount();
        if (entryCount == 0)
            return;

        byte[] firstKey;
        int firstKeyLen;
        byte[] lastKey;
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
            lastKeyLen = stringBlock.lastKeyLen();
            secAData = stringBlock.secAData();
            secALen = stringBlock.secALength();
        }

        sectionBBuf.clear();
        blockFlags |= sectionB.writeTo(sectionBBuf);

        V10BlockCodec.writeBlock(termsOut,
                                 entryCount,
                                 blockFlags,
                                 secAData,
                                 secALen,
                                 sectionBBuf.getData(),
                                 sectionBBuf.getLength(),
                                 compression,
                                 compressBuffer);

        long relEnd = termsOut.getFilePointer() - blocksStart;
        if (numBlocks == blockEndOffsets.length)
            blockEndOffsets = Arrays.copyOf(blockEndOffsets, numBlocks * 2);
        blockEndOffsets[numBlocks] = relEnd;

        // Record shortest distinguishing separator for the upper trie.
        if (numBlocks == 0)
        {
            separators.add(new byte[0]);
        }
        else
        {
            int mismatch = mismatchUnsigned(prevBlockLastKey, prevBlockLastKeyLen, firstKey, firstKeyLen);
            int sepLen = Math.min(firstKeyLen, mismatch + 1);
            separators.add(Arrays.copyOf(firstKey, sepLen));
        }

        if (prevBlockLastKey == null || prevBlockLastKey.length < lastKeyLen)
            prevBlockLastKey = new byte[Math.max(lastKeyLen, 64)];
        System.arraycopy(lastKey, 0, prevBlockLastKey, 0, lastKeyLen);
        prevBlockLastKeyLen = lastKeyLen;

        numBlocks++;

        if (auxEnabled)
            onNumericBlockFlushed();

        if (isNumeric)
            numericBlock.reset();
        else
            stringBlock.reset();
        sectionB.reset();
    }

    private void appendAuxRows(int[] rowIds, int count)
    {
        int needed = auxGroupRowCount + count;
        if (auxGroupRows == null)
            auxGroupRows = new int[Math.max(4096, needed)];
        else if (auxGroupRows.length < needed)
            auxGroupRows = Arrays.copyOf(auxGroupRows, Math.max(needed, auxGroupRows.length * 2));
        System.arraycopy(rowIds, 0, auxGroupRows, auxGroupRowCount, count);
        auxGroupRowCount = needed;
    }

    private void onNumericBlockFlushed() throws IOException
    {
        auxGroupBlockCount++;
        if (auxGroupBlockCount < auxBaseGroup)
            return;

        int unique = V10IntRadixSort.sortAndDeduplicate(auxGroupRows, auxGroupRowCount);
        if (!auxActivated && numBlocks >= auxMinBlocks)
        {
            auxActivated = true;
            // Flush deferred Level-0 groups once segment crosses auxMinBlocks.
            for (int i = 0; i < deferredGroupRows.size(); i++)
            {
                int[] rows = deferredGroupRows.get(i);
                level0Offsets.add(postingsWriter.write(rows, rows.length));
            }
            deferredGroupRows.clear();
        }

        if (auxActivated)
        {
            level0Offsets.add(postingsWriter.write(auxGroupRows, unique));
        }
        else
        {
            // Keep exact copy until segment reaches auxMinBlocks.
            deferredGroupRows.add(Arrays.copyOf(auxGroupRows, unique));
        }

        auxGroupRowCount = 0;
        auxGroupBlockCount = 0;
    }

    /**
     * Completes the segment: flushes the final leaf block, writes the shortest-prefix upper compact trie,
     * packed block-offsets table, optional bottom-up auxiliary postings pyramid, {@link V10SegmentFooter},
     * and {@link SAICodecUtils} footers for both {@code TERMS_DATA} and {@code POSTING_LISTS}.
     */
    public SegmentMetadata.ComponentMetadataMap complete() throws IOException
    {
        flushCurrentBlock();

        if (numBlocks == 0)
        {
            postingsWriter.complete();
            SAICodecUtils.writeFooter(termsOut);
            return new SegmentMetadata.ComponentMetadataMap();
        }

        // 1. Write shortest-prefix compact upper trie (omitted for single-block segments).
        long trieRoot = 0L;
        if (numBlocks > 1)
        {
            OnDiskTrieWriter.DataSerializer<Integer> serializer =
                OnDiskTrieWriter.DataSerializer.compact((out, blockIdx) -> out.writeUnsignedVInt32(blockIdx));
            try (ForwardOnDiskTrieWriter<Integer> trieWriter = new ForwardOnDiskTrieWriter<>(termsOut.asSequentialWriter(), serializer))
            {
                for (int i = 0; i < numBlocks; i++)
                {
                    byte[] sep = separators.get(i);
                    trieWriter.add(sep, sep.length, Integer.valueOf(i));
                }
                trieRoot = trieWriter.finish();
            }
        }

        // 2. Write packed block-offsets table (numBlocks + 1 entries relative to blocksStart).
        long offsetsTableStart = termsOut.getFilePointer();
        long totalBlockBytes = blockEndOffsets[numBlocks - 1];
        int offsetWidth = totalBlockBytes <= Integer.MAX_VALUE ? 4 : 8;
        if (offsetWidth == 4)
        {
            V10PostingsWriter.writeIntLE(termsOut, 0);
            for (int i = 0; i < numBlocks; i++)
                V10PostingsWriter.writeIntLE(termsOut, (int) blockEndOffsets[i]);
        }
        else
        {
            V10PostingsWriter.writeLongLE(termsOut, 0L);
            for (int i = 0; i < numBlocks; i++)
                V10PostingsWriter.writeLongLE(termsOut, blockEndOffsets[i]);
        }

        // 3. Build upper levels of the Aux Pyramid (numerics only) and write directory.
        long auxDirStart = 0L;
        if (isNumeric && auxActivated && !level0Offsets.isEmpty())
        {
            List<long[]> levels = buildAuxPyramidLevels();
            auxDirStart = termsOut.getFilePointer();
            termsOut.writeByte((byte) levels.size());
            termsOut.writeByte((byte) (auxBaseGroup & 0xFF));
            termsOut.writeByte((byte) ((auxBaseGroup >>> 8) & 0xFF));
            termsOut.writeByte((byte) (auxFanout & 0xFF));
            for (int l = 0; l < levels.size(); l++)
            {
                long[] level = levels.get(l);
                V10PostingsWriter.writeIntLE(termsOut, level.length);
                for (int i = 0; i < level.length; i++)
                    V10PostingsWriter.writeLongLE(termsOut, level[i]);
            }
        }
        else if (deferredGroupRows != null)
        {
            deferredGroupRows.clear();
        }

        // 4. Write V10SegmentFooter and SAICodecUtils footers.
        V10SegmentFooter footer = new V10SegmentFooter(isNumeric,
                                                       fixedValueLength,
                                                       numericKind,
                                                       offsetWidth,
                                                       blocksStart,
                                                       trieRoot,
                                                       offsetsTableStart,
                                                       auxDirStart,
                                                       numBlocks,
                                                       termCount,
                                                       postingCount,
                                                       compression);
        long footerStart = footer.write(termsOut);
        long termsFooterPointer = termsOut.getFilePointer();
        SAICodecUtils.writeFooter(termsOut);
        postingsWriter.complete();

        long termsLength = termsOut.getFilePointer() - termsStartOffset;
        long postingsLength = postingsWriter.getFilePointer() - postingsStartOffset;

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        Map<String, String> attrs = new HashMap<>(4);
        attrs.put(SAICodecUtils.FOOTER_POINTER, Long.toString(termsFooterPointer));
        metadataMap.put(IndexComponentType.POSTING_LISTS, -1L, postingsStartOffset, postingsLength);
        metadataMap.put(IndexComponentType.TERMS_DATA, footerStart, termsStartOffset, termsLength, attrs);
        return metadataMap;
    }

    private List<long[]> buildAuxPyramidLevels() throws IOException
    {
        List<long[]> levels = new ArrayList<>();
        long[] prev = new long[level0Offsets.size()];
        for (int i = 0; i < prev.length; i++)
            prev[i] = level0Offsets.get(i);
        levels.add(prev);

        long span = auxBaseGroup;
        while (prev.length >= auxFanout && span * auxFanout < numBlocks)
        {
            // Flush postings output so build-time FileHandle can read level L-1 directly from OS cache.
            postingsWriter.flush();

            int nextCount = prev.length / auxFanout;
            long[] nextLevel = new long[nextCount];
            try (FileHandle buildHandle = components.get(IndexComponentType.POSTING_LISTS).createIndexBuildTimeFileHandle())
            {
                for (int g = 0; g < nextCount; g++)
                {
                    List<PostingList> children = new ArrayList<>(auxFanout);
                    try
                    {
                        for (int c = 0; c < auxFanout; c++)
                        {
                            long childOff = prev[g * auxFanout + c];
                            if (childOff >= 0)
                                children.add(V10PostingList.openExternal(buildHandle, childOff, false, null));
                        }
                        if (children.isEmpty())
                        {
                            nextLevel[g] = -1L;
                        }
                        else if (children.size() == 1)
                        {
                            nextLevel[g] = postingsWriter.write(children.get(0));
                        }
                        else
                        {
                            try (PostingList merged = MergePostingList.merge(children))
                            {
                                nextLevel[g] = postingsWriter.write(merged);
                            }
                        }
                    }
                    finally
                    {
                        for (int c = 0; c < children.size(); c++)
                            children.get(c).close();
                    }
                }
            }
            levels.add(nextLevel);
            prev = nextLevel;
            span *= auxFanout;
        }
        return levels;
    }

    @Override
    public void close() throws IOException
    {
        sectionBBuf.close();
        inlineScratch.close();
        if (compressBuffer != null)
            compressBuffer.close();
        Throwables.maybeFail(Throwables.close(null, postingsWriter, termsOut), IOException.class);
    }

    private static int mismatchUnsigned(byte[] a, int aLen, byte[] b, int bLen)
    {
        int lim = Math.min(aLen, bLen);
        for (int i = 0; i < lim; i++)
        {
            if (a[i] != b[i])
                return i;
        }
        return lim;
    }
}
