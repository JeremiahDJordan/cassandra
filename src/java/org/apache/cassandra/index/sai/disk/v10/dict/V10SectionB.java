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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.BitSet;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ALL_SINGLETONS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_HAS_FREQUENCIES;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ROW_ID_DELTA_BITPACKED;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_SPLIT_SLOTS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_MASK;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_SHIFT;

/**
 * Uncompressed big-endian Section B postings encoder and zero-copy {@link ByteBuffer} reader shared
 * by string and numeric leaf blocks.
 * <p>
 * All-singleton blocks store either fixed-width row IDs or, when smaller, a 4-byte {@code baseRow}
 * plus 1-byte bit width ({@code 0..31}) and tightly bit-packed deltas ({@code FLAG_ROW_ID_DELTA_BITPACKED})
 * preserving O(1) random access. Mixed blocks pack 2-bit tags (4 entries per byte), {@code 1..4}-byte
 * big-endian slots, a 20-byte-per-entry external descriptor table {@code (blocksStart, footerOffset, totalCount)},
 * and an inline postings pool.
 */
public final class V10SectionB
{
    public static final byte TAG_SINGLETON_FREQ1 = 0;
    public static final byte TAG_INLINE_LIST = 1;
    public static final byte TAG_EXTERNAL_LIST = 2;
    public static final int EXT_ENTRY_BYTES = Long.BYTES + Long.BYTES + Integer.BYTES;

    private V10SectionB()
    {
    }

    public static int packedTagBytes(int entryCount)
    {
        return (entryCount + 3) >>> 2;
    }

    public static int rowIdWidth(int maxVal)
    {
        return SizedInts.nonZeroSize(maxVal & 0xFFFFFFFFL);
    }

    public static int deltaBitWidth(int minRow, int maxRow)
    {
        long span = (long) maxRow - minRow;
        return span <= 0L ? 0 : 64 - Long.numberOfLeadingZeros(span);
    }

    public static int deltaBitPackedBytes(int entryCount, int bw)
    {
        return Integer.BYTES + Byte.BYTES + (((entryCount * bw) + 7) >>> 3);
    }

    /**
     * Reusable builder accumulating Section B postings for one leaf block.
     */
    public static final class Builder
    {
        private final boolean hasFrequencies;
        private final DataOutputBuffer singleFreqScratch = new DataOutputBuffer(16);
        private final int[] singleRowArr = new int[1];
        private final int[] singleFreqArr = new int[1];

        private byte[] tags = new byte[256];
        private int[] slots = new int[256];
        private int count = 0;

        private boolean allSingletons = true;
        private int minSingletonRow = Integer.MAX_VALUE;
        private int maxSlot = 0;
        private int singCount = 0;
        private int maxSingRow = 0;
        private int inlineCount = 0;
        private int maxInlineOff = 0;

        private long[] extStarts = new long[16];
        private long[] extFooters = new long[16];
        private int[] extCounts = new int[16];
        private int extCount = 0;

        private final DataOutputBuffer inlinePool = new DataOutputBuffer(1024);
        private byte[] packScratch = new byte[1024];

        public Builder(boolean hasFrequencies)
        {
            this.hasFrequencies = hasFrequencies;
        }

        public void reset()
        {
            count = 0;
            allSingletons = true;
            minSingletonRow = Integer.MAX_VALUE;
            maxSlot = 0;
            singCount = 0;
            maxSingRow = 0;
            inlineCount = 0;
            maxInlineOff = 0;
            extCount = 0;
            inlinePool.clear();
        }

        public int count()
        {
            return count;
        }

        public boolean isAllSingletons()
        {
            return allSingletons;
        }

        public int currentSlotWidth()
        {
            return rowIdWidth(maxSlot);
        }

        public int minSingletonRow()
        {
            return minSingletonRow;
        }

        public int maxSlot()
        {
            return maxSlot;
        }

        public int inlinePoolLength()
        {
            return inlinePool.getLength();
        }

        public int extCount()
        {
            return extCount;
        }

        public int estimatedBytes()
        {
            if (count == 0)
                return 0;
            int width = rowIdWidth(maxSlot);
            if (allSingletons)
            {
                int rawBytes = count * width;
                if (count >= 2)
                {
                    int packed = deltaBitPackedBytes(count, deltaBitWidth(minSingletonRow, maxSlot));
                    if (packed < rawBytes)
                        return packed;
                }
                return rawBytes;
            }
            int uniformBytes = count * width + Integer.BYTES;
            int singW = rowIdWidth(maxSingRow);
            int inlW = rowIdWidth(maxInlineOff);
            int splitBytes = 7 + singCount * singW + inlineCount * inlW;
            int slotSection = Math.min(uniformBytes, splitBytes);
            return packedTagBytes(count) + slotSection + extCount * EXT_ENTRY_BYTES + inlinePool.getLength();
        }

        public void addSingleton(int rowId, int freq) throws IOException
        {
            if (hasFrequencies && freq > 1)
            {
                singleRowArr[0] = rowId;
                singleFreqArr[0] = freq;
                boolean fit = V10PostingsWriter.tryEncodeInlineList(singleFreqScratch, singleRowArr, singleFreqArr, 1,
                                                                    true, V10PostingsWriter.MAX_INLINE_BYTES);
                if (!fit)
                    throw new IllegalStateException("Failed to encode 1-element inline posting with freq " + freq);
                addInlineList(singleFreqScratch.getData(), singleFreqScratch.getLength());
                return;
            }
            ensureCapacity(count + 1);
            tags[count] = TAG_SINGLETON_FREQ1;
            slots[count] = rowId;
            if (allSingletons && rowId < minSingletonRow)
                minSingletonRow = rowId;
            if (rowId > maxSlot)
                maxSlot = rowId;
            if (rowId > maxSingRow)
                maxSingRow = rowId;
            singCount++;
            count++;
        }

        public void addInlineList(byte[] encodedInline, int len) throws IOException
        {
            allSingletons = false;
            int poolOff = inlinePool.getLength();
            inlinePool.write(encodedInline, 0, len);
            ensureCapacity(count + 1);
            tags[count] = TAG_INLINE_LIST;
            slots[count] = poolOff;
            if (poolOff > maxSlot)
                maxSlot = poolOff;
            if (poolOff > maxInlineOff)
                maxInlineOff = poolOff;
            inlineCount++;
            count++;
        }

        public void addExternalList(long blocksStart, long footerOffset, int totalCount)
        {
            allSingletons = false;
            if (extCount == extStarts.length)
            {
                int next = extStarts.length * 2;
                extStarts = Arrays.copyOf(extStarts, next);
                extFooters = Arrays.copyOf(extFooters, next);
                extCounts = Arrays.copyOf(extCounts, next);
            }
            int extIdx = extCount++;
            extStarts[extIdx] = blocksStart;
            extFooters[extIdx] = footerOffset;
            extCounts[extIdx] = totalCount;
            ensureCapacity(count + 1);
            tags[count] = TAG_EXTERNAL_LIST;
            slots[count] = extIdx;
            if (extIdx > maxSlot)
                maxSlot = extIdx;
            count++;
        }

        /**
         * Serializes Section B into {@code out} and returns the Section B block flag bits.
         */
        public int writeTo(DataOutputBuffer out) throws IOException
        {
            int width = rowIdWidth(maxSlot);
            int flags = ((width - 1) & ROW_ID_WIDTH_MASK) << ROW_ID_WIDTH_SHIFT;
            if (hasFrequencies)
                flags |= FLAG_HAS_FREQUENCIES;

            if (allSingletons)
            {
                flags |= FLAG_ALL_SINGLETONS;
                int rawBytes = count * width;
                int bw = count >= 2 ? deltaBitWidth(minSingletonRow, maxSlot) : 0;
                int packedBytes = count >= 2 ? deltaBitPackedBytes(count, bw) : Integer.MAX_VALUE;
                if (packedBytes < rawBytes)
                {
                    flags |= FLAG_ROW_ID_DELTA_BITPACKED;
                    out.writeInt(minSingletonRow);
                    out.writeByte(bw);
                    int payloadBytes = packedBytes - Integer.BYTES - Byte.BYTES;
                    if (payloadBytes > 0)
                    {
                        if (packScratch.length < payloadBytes)
                            packScratch = new byte[Math.max(payloadBytes, packScratch.length * 2)];
                        Arrays.fill(packScratch, 0, payloadBytes, (byte) 0);
                        for (int i = 0; i < count; i++)
                        {
                            long delta = Integer.toUnsignedLong(slots[i] - minSingletonRow);
                            int bitPos = i * bw;
                            int byteOff = bitPos >>> 3;
                            int bitOff = bitPos & 7;
                            long shifted = delta << bitOff;
                            int needBytes = (bitOff + bw + 7) >>> 3;
                            for (int k = 0; k < needBytes; k++)
                                packScratch[byteOff + k] |= (byte) (shifted >>> (k << 3));
                        }
                        out.write(packScratch, 0, payloadBytes);
                    }
                }
                else
                {
                    for (int i = 0; i < count; i++)
                        SizedInts.write(out, slots[i], width);
                }
                return flags;
            }

            int tagBytes = packedTagBytes(count);
            for (int b = 0; b < tagBytes; b++)
            {
                int base = b << 2;
                int packed = tags[base] & 0x3;
                if (base + 1 < count)
                    packed |= (tags[base + 1] & 0x3) << 2;
                if (base + 2 < count)
                    packed |= (tags[base + 2] & 0x3) << 4;
                if (base + 3 < count)
                    packed |= (tags[base + 3] & 0x3) << 6;
                out.writeByte(packed);
            }

            int singW = rowIdWidth(maxSingRow);
            int inlW = rowIdWidth(maxInlineOff);
            int uniformBytes = count * width + Integer.BYTES;
            int splitBytes = 7 + singCount * singW + inlineCount * inlW;
            if (splitBytes < uniformBytes && singCount <= 0xFFFF && inlineCount <= 0xFFFF && extCount <= 0xFFFF)
            {
                flags |= FLAG_SPLIT_SLOTS;
                out.writeByte(((singW - 1) & 3) | (((inlW - 1) & 3) << 2));
                out.writeShort(singCount);
                out.writeShort(inlineCount);
                out.writeShort(extCount);
                for (int i = 0; i < count; i++)
                {
                    if (tags[i] == TAG_SINGLETON_FREQ1)
                        SizedInts.write(out, slots[i], singW);
                }
                for (int i = 0; i < count; i++)
                {
                    if (tags[i] == TAG_INLINE_LIST)
                        SizedInts.write(out, slots[i], inlW);
                }
                for (int i = 0; i < extCount; i++)
                {
                    out.writeLong(extStarts[i]);
                    out.writeLong(extFooters[i]);
                    out.writeInt(extCounts[i]);
                }
            }
            else
            {
                for (int i = 0; i < count; i++)
                    SizedInts.write(out, slots[i], width);
                out.writeInt(extCount);
                for (int i = 0; i < extCount; i++)
                {
                    out.writeLong(extStarts[i]);
                    out.writeLong(extFooters[i]);
                    out.writeInt(extCounts[i]);
                }
            }
            if (inlinePool.getLength() > 0)
                out.write(inlinePool.getData(), 0, inlinePool.getLength());
            return flags;
        }

        private void ensureCapacity(int needed)
        {
            if (tags.length < needed)
            {
                int next = Math.max(needed, tags.length * 2);
                tags = Arrays.copyOf(tags, next);
                slots = Arrays.copyOf(slots, next);
            }
        }
    }

    private static int readTag(ByteBuffer secB, int tagBase, int entryIdx)
    {
        return ((secB.get(tagBase + (entryIdx >>> 2)) & 0xFF) >>> ((entryIdx & 3) << 1)) & 0x3;
    }

    /** Counts how many entries in {@code [0, entryIdx)} have 2-bit tag equal to {@code targetTag}. */
    private static int countTagBefore(ByteBuffer secB, int tagBase, int entryIdx, int targetTag)
    {
        int fullBytes = entryIdx >>> 2;
        int rem = entryIdx & 3;
        int count = 0;
        int b = 0;
        while (b + 8 <= fullBytes)
        {
            long w = secB.getLong(tagBase + b);
            long matches;
            if (targetTag == TAG_SINGLETON_FREQ1)
                matches = ~w & (~w >>> 1) & 0x5555555555555555L;
            else if (targetTag == TAG_INLINE_LIST)
                matches = w & (~w >>> 1) & 0x5555555555555555L;
            else
                matches = ~w & (w >>> 1) & 0x5555555555555555L;
            count += Long.bitCount(matches);
            b += 8;
        }
        while (b < fullBytes)
        {
            int v = secB.get(tagBase + b) & 0xFF;
            if ((v & 0x3) == targetTag) count++;
            if (((v >>> 2) & 0x3) == targetTag) count++;
            if (((v >>> 4) & 0x3) == targetTag) count++;
            if (((v >>> 6) & 0x3) == targetTag) count++;
            b++;
        }
        if (rem > 0)
        {
            int v = secB.get(tagBase + fullBytes) & 0xFF;
            for (int k = 0; k < rem; k++)
            {
                if (((v >>> (k << 1)) & 0x3) == targetTag)
                    count++;
            }
        }
        return count;
    }

    private static int readSlot(ByteBuffer secB, int pos, int width)
    {
        return (int) SizedInts.readUnsigned(secB, pos, width);
    }

    private static int readDeltaBitPacked(ByteBuffer secB, int dataOff, int secBEnd, int baseRow, int bw, int idx)
    {
        if (bw == 0)
            return baseRow;
        int bitPos = idx * bw;
        int byteOff = dataOff + (bitPos >>> 3);
        int bitOff = bitPos & 7;
        long word;
        if (byteOff + Long.BYTES <= secBEnd)
        {
            word = Long.reverseBytes(secB.getLong(byteOff));
        }
        else
        {
            int needBytes = (bitOff + bw + 7) >>> 3;
            word = 0L;
            for (int k = 0; k < needBytes; k++)
                word |= (secB.get(byteOff + k) & 0xFFL) << (k << 3);
        }
        return baseRow + (int) ((word >>> bitOff) & ((1L << bw) - 1L));
    }

    /**
     * Opens the {@link PostingList} for entry {@code entryIdx} directly from Section B.
     */
    public static PostingList readPostingAt(ByteBuffer secB,
                                            int secBOff,
                                            int secBLen,
                                            int entryCount,
                                            int flags,
                                            int entryIdx,
                                            boolean readFrequencies,
                                            boolean readPositions,
                                            FileHandle postingsFile,
                                            @Nullable QueryEventListener.PostingListEventListener listener,
                                            String filePath) throws IOException
    {
        return readPostingAt(secB, secBOff, secBLen, entryCount, flags, entryIdx, readFrequencies, readPositions, postingsFile, listener, filePath, false);
    }

    public static PostingList readPostingAt(ByteBuffer secB,
                                            int secBOff,
                                            int secBLen,
                                            int entryCount,
                                            int flags,
                                            int entryIdx,
                                            boolean readFrequencies,
                                            boolean readPositions,
                                            FileHandle postingsFile,
                                            @Nullable QueryEventListener.PostingListEventListener listener,
                                            String filePath,
                                            boolean forScan) throws IOException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount
                                            + ", secBLen=" + secBLen, filePath);

        int secBEnd = secBOff + secBLen;
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;

        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            if (readPositions)
                throw new CorruptIndexException("Missing token positions of singleton entry " + entryIdx, filePath);
            if ((flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0)
            {
                if (secBLen < Integer.BYTES + Byte.BYTES)
                    throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                int baseRow = secB.getInt(secBOff);
                int bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > secBLen)
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                return V10PostingList.singleton(readDeltaBitPacked(secB, secBOff + 5, secBEnd, baseRow, bw, entryIdx), listener);
            }
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton table for " + entryCount + " entries", filePath);
            return V10PostingList.singleton(readSlot(secB, secBOff + entryIdx * width, width), listener);
        }

        int tagBytes = packedTagBytes(entryCount);
        if ((flags & FLAG_SPLIT_SLOTS) != 0)
        {
            if ((long) tagBytes + 7L > secBLen)
                throw new CorruptIndexException("Truncated Section B split-slot header for " + entryCount + " entries", filePath);
            int hdrOff = secBOff + tagBytes;
            int widthByte = secB.get(hdrOff) & 0xFF;
            int singW = (widthByte & 3) + 1;
            int inlW = ((widthByte >>> 2) & 3) + 1;
            int singCnt = secB.getShort(hdrOff + 1) & 0xFFFF;
            int inlCnt = secB.getShort(hdrOff + 3) & 0xFFFF;
            int extCnt = secB.getShort(hdrOff + 5) & 0xFFFF;
            int singBase = hdrOff + 7;
            long inlBaseL = singBase + (long) singCnt * singW;
            long extBaseL = inlBaseL + (long) inlCnt * inlW;
            long poolBaseL = extBaseL + (long) extCnt * EXT_ENTRY_BYTES;
            if (singCnt + inlCnt + extCnt != entryCount || poolBaseL > secBEnd)
                throw new CorruptIndexException("Invalid Section B split-slot counts: sing=" + singCnt + ", inl=" + inlCnt + ", ext=" + extCnt, filePath);

            int tag = readTag(secB, secBOff, entryIdx);
            int rank = countTagBefore(secB, secBOff, entryIdx, tag);
            if (tag == TAG_SINGLETON_FREQ1)
            {
                if (readPositions)
                    throw new CorruptIndexException("Missing token positions of singleton entry " + entryIdx, filePath);
                if (rank >= singCnt)
                    throw new CorruptIndexException("Singleton rank out of bounds: " + rank, filePath);
                return V10PostingList.singleton(readSlot(secB, singBase + rank * singW, singW), listener);
            }
            if (tag == TAG_INLINE_LIST)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int poolBase = (int) poolBaseL;
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                return V10PostingList.decodeInlineList(secB, poolBase + slot, secBEnd, hasFreqs, readFrequencies, readPositions, listener, filePath);
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                int extOff = (int) extBaseL + rank * EXT_ENTRY_BYTES;
                long blocksStart = secB.getLong(extOff);
                long footerOffset = secB.getLong(extOff + Long.BYTES);
                int totalCount = secB.getInt(extOff + 2 * Long.BYTES);
                return V10PostingList.openExternal(postingsFile, blocksStart, footerOffset, totalCount,
                                                   hasFreqs, readFrequencies, forScan, listener);
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > secBLen)
            throw new CorruptIndexException("Truncated Section B mixed header for " + entryCount + " entries", filePath);

        int slotsBase = secBOff + tagBytes;
        int extCountOff = slotsBase + entryCount * width;
        int extCount = secB.getInt(extCountOff);
        int extTableBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * EXT_ENTRY_BYTES > secBEnd - extTableBase)
            throw new CorruptIndexException("Invalid Section B external posting count " + extCount, filePath);

        int tag = readTag(secB, secBOff, entryIdx);
        int slot = readSlot(secB, slotsBase + entryIdx * width, width);
        if (tag == TAG_SINGLETON_FREQ1)
        {
            if (readPositions)
                throw new CorruptIndexException("Missing token positions of singleton entry " + entryIdx, filePath);
            return V10PostingList.singleton(slot, listener);
        }

        if (tag == TAG_INLINE_LIST)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
            return V10PostingList.decodeInlineList(secB, poolBase + slot, secBEnd, hasFreqs, readFrequencies, readPositions, listener, filePath);
        }

        if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, filePath);
            int extOff = extTableBase + slot * EXT_ENTRY_BYTES;
            long blocksStart = secB.getLong(extOff);
            long footerOffset = secB.getLong(extOff + Long.BYTES);
            int totalCount = secB.getInt(extOff + 2 * Long.BYTES);
            return V10PostingList.openExternal(postingsFile, blocksStart, footerOffset, totalCount,
                                               hasFreqs, readFrequencies, forScan, listener);
        }

        throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
    }

    /**
     * Collects all postings for entries {@code [fromIdx, toIdx)} directly from Section B into {@code collector}.
     */
    public static void collectRange(ByteBuffer secB,
                                    int secBOff,
                                    int secBLen,
                                    int entryCount,
                                    int flags,
                                    int fromIdx,
                                    int toIdx,
                                    RowCollector collector,
                                    String filePath) throws IOException
    {
        if (fromIdx >= toIdx)
            return;
        if (entryCount <= 0 || fromIdx < 0 || toIdx > entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B range [" + fromIdx + ", " + toIdx + ") for entryCount " + entryCount, filePath);

        int secBEnd = secBOff + secBLen;
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            if ((flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0)
            {
                if (secBLen < Integer.BYTES + Byte.BYTES)
                    throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                int baseRow = secB.getInt(secBOff);
                int bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > secBLen)
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                int dataOff = secBOff + 5;
                for (int i = fromIdx; i < toIdx; i++)
                    collector.addRowId(readDeltaBitPacked(secB, dataOff, secBEnd, baseRow, bw, i));
                return;
            }
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton range for " + entryCount + " entries", filePath);
            int p = secBOff + fromIdx * width;
            for (int i = fromIdx; i < toIdx; i++)
            {
                collector.addRowId(readSlot(secB, p, width));
                p += width;
            }
            return;
        }

        int tagBytes = packedTagBytes(entryCount);
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;
        if ((flags & FLAG_SPLIT_SLOTS) != 0)
        {
            if ((long) tagBytes + 7L > secBLen)
                throw new CorruptIndexException("Truncated Section B split-slot header", filePath);
            int hdrOff = secBOff + tagBytes;
            int widthByte = secB.get(hdrOff) & 0xFF;
            int singW = (widthByte & 3) + 1;
            int inlW = ((widthByte >>> 2) & 3) + 1;
            int singCnt = secB.getShort(hdrOff + 1) & 0xFFFF;
            int inlCnt = secB.getShort(hdrOff + 3) & 0xFFFF;
            int extCnt = secB.getShort(hdrOff + 5) & 0xFFFF;
            int singBase = hdrOff + 7;
            long inlBaseL = singBase + (long) singCnt * singW;
            long extBaseL = inlBaseL + (long) inlCnt * inlW;
            long poolBaseL = extBaseL + (long) extCnt * EXT_ENTRY_BYTES;
            if (singCnt + inlCnt + extCnt != entryCount || poolBaseL > secBEnd)
                throw new CorruptIndexException("Invalid Section B split-slot layout", filePath);

            int singRank = fromIdx == 0 ? 0 : countTagBefore(secB, secBOff, fromIdx, TAG_SINGLETON_FREQ1);
            int inlRank = fromIdx == 0 ? 0 : countTagBefore(secB, secBOff, fromIdx, TAG_INLINE_LIST);
            int extRank = fromIdx == 0 ? 0 : countTagBefore(secB, secBOff, fromIdx, TAG_EXTERNAL_LIST);
            int inlBase = (int) inlBaseL;
            int extBase = (int) extBaseL;
            int poolBase = (int) poolBaseL;

            for (int i = fromIdx; i < toIdx; i++)
            {
                int tag = readTag(secB, secBOff, i);
                if (tag == TAG_SINGLETON_FREQ1)
                {
                    if (singRank >= singCnt)
                        throw new CorruptIndexException("Singleton rank out of bounds", filePath);
                    collector.addRowId(readSlot(secB, singBase + (singRank++) * singW, singW));
                }
                else if (tag == TAG_INLINE_LIST)
                {
                    if (inlRank >= inlCnt)
                        throw new CorruptIndexException("Inline rank out of bounds", filePath);
                    int slot = readSlot(secB, inlBase + (inlRank++) * inlW, inlW);
                    if (slot < 0 || slot >= secBEnd - poolBase)
                        throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                    collectInlineList(secB, poolBase + slot, secBEnd, hasFreqs, collector, filePath);
                }
                else if (tag == TAG_EXTERNAL_LIST)
                {
                    if (extRank >= extCnt)
                        throw new CorruptIndexException("External rank out of bounds", filePath);
                    int extOff = extBase + (extRank++) * EXT_ENTRY_BYTES;
                    collector.addExternalList(secB.getLong(extOff),
                                              secB.getLong(extOff + Long.BYTES),
                                              secB.getInt(extOff + 2 * Long.BYTES),
                                              hasFreqs);
                }
                else
                {
                    throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + i, filePath);
                }
            }
            return;
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > secBLen)
            throw new CorruptIndexException("Truncated Section B mixed header", filePath);

        int slotsBase = secBOff + tagBytes;
        int extCountOff = slotsBase + entryCount * width;
        int extCount = secB.getInt(extCountOff);
        int extTableBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * EXT_ENTRY_BYTES > secBEnd - extTableBase)
            throw new CorruptIndexException("Invalid Section B external posting count " + extCount, filePath);
        int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;

        int slotPos = slotsBase + fromIdx * width;
        for (int i = fromIdx; i < toIdx; i++)
        {
            int tag = readTag(secB, secBOff, i);
            int slot = readSlot(secB, slotPos, width);
            slotPos += width;
            if (tag == TAG_SINGLETON_FREQ1)
            {
                collector.addRowId(slot);
            }
            else if (tag == TAG_INLINE_LIST)
            {
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                collectInlineList(secB, poolBase + slot, secBEnd, hasFreqs, collector, filePath);
            }
            else if (tag == TAG_EXTERNAL_LIST)
            {
                if (slot < 0 || slot >= extCount)
                    throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, filePath);
                int extOff = extTableBase + slot * EXT_ENTRY_BYTES;
                collector.addExternalList(secB.getLong(extOff),
                                          secB.getLong(extOff + Long.BYTES),
                                          secB.getInt(extOff + 2 * Long.BYTES),
                                          hasFreqs);
            }
            else
            {
                throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + i, filePath);
            }
        }
    }

    private static void collectInlineList(ByteBuffer secB,
                                          int offset,
                                          int secBEnd,
                                          boolean hasFreqs,
                                          RowCollector collector,
                                          String filePath) throws CorruptIndexException
    {
        int p = offset;
        int rawCnt = V10PageCursor.readVInt(secB, p, secBEnd, filePath);
        p += V10PageCursor.unsignedVIntSize(secB, p);
        int cnt = hasFreqs ? (rawCnt >>> 1) : rawCnt;
        if (cnt < 1 || cnt > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new CorruptIndexException("Invalid Section B inline list count " + cnt, filePath);
        int cur = V10PageCursor.readVInt(secB, p, secBEnd, filePath);
        p += V10PageCursor.unsignedVIntSize(secB, p);
        collector.addRowId(cur);
        for (int j = 1; j < cnt; j++)
        {
            int d = V10PageCursor.readVInt(secB, p, secBEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secB, p);
            cur += d + 1;
            collector.addRowId(cur);
        }
    }

    /**
     * Reusable zero-allocation descriptor for a single Section B entry, valid while the owning
     * leaf block's {@link ByteBuffer} remains pinned.
     */
    public static final class EntryDescriptor
    {
        public int tag;
        public int singletonRowId;
        public long blocksStart;
        public long footerOffset;
        public int totalCount;
        public ByteBuffer secB;
        public int inlineOffset;
        public int inlineLimit;
        public boolean hasFrequencies;
        public String filePath;

        public int docFreq() throws CorruptIndexException
        {
            if (tag == TAG_SINGLETON_FREQ1)
                return 1;
            if (tag == TAG_EXTERNAL_LIST)
                return totalCount;
            int rawCnt = V10PageCursor.readVInt(secB, inlineOffset, inlineLimit, filePath);
            int cnt = hasFrequencies ? (rawCnt >>> 1) : rawCnt;
            if (cnt < 1 || cnt > V10PostingsWriter.MAX_INLINE_ROWS)
                throw new CorruptIndexException("Invalid Section B inline list count " + cnt, filePath);
            return cnt;
        }

        public void collectInto(RowCollector collector) throws CorruptIndexException
        {
            if (tag == TAG_SINGLETON_FREQ1)
            {
                collector.addRowId(singletonRowId);
                return;
            }
            if (tag == TAG_INLINE_LIST)
            {
                collectInlineList(secB, inlineOffset, inlineLimit, hasFrequencies, collector, filePath);
                return;
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                collector.addExternalList(blocksStart, footerOffset, totalCount, hasFrequencies);
                return;
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
        }

        public int collectInlineFiltered(int minRow, int maxRow, @Nullable BitSet matchingRows, int[] out) throws CorruptIndexException
        {
            int p = inlineOffset;
            int rawCnt = V10PageCursor.readVInt(secB, p, inlineLimit, filePath);
            p += V10PageCursor.unsignedVIntSize(secB, p);
            int cnt = hasFrequencies ? (rawCnt >>> 1) : rawCnt;
            if (cnt < 1 || cnt > V10PostingsWriter.MAX_INLINE_ROWS)
                throw new CorruptIndexException("Invalid Section B inline list count " + cnt, filePath);
            int cur = V10PageCursor.readVInt(secB, p, inlineLimit, filePath);
            p += V10PageCursor.unsignedVIntSize(secB, p);
            if (cur > maxRow)
                return 0;
            int matched = 0;
            if (cur >= minRow && (matchingRows == null || matchingRows.get(cur)))
                out[matched++] = cur;
            for (int j = 1; j < cnt; j++)
            {
                int d = V10PageCursor.readVInt(secB, p, inlineLimit, filePath);
                p += V10PageCursor.unsignedVIntSize(secB, p);
                cur += d + 1;
                if (cur > maxRow)
                    break;
                if (cur >= minRow && (matchingRows == null || matchingRows.get(cur)))
                    out[matched++] = cur;
            }
            return matched;
        }

        public void clear()
        {
            secB = null;
            filePath = null;
        }
    }

    /**
     * Reusable validated Section B cursor that parses the block header once per leaf block and
     * populates an {@link EntryDescriptor} for any entry index in O(1) without allocations.
     */
    public static final class BlockCursor
    {
        private ByteBuffer secB;
        private int secBOff;
        private int secBEnd;
        private int entryCount;
        private boolean allSingletons;
        private boolean deltaBitPacked;
        private boolean splitSlots;
        private boolean hasFrequencies;
        private int width;
        private int baseRow;
        private int bw;
        private int singW;
        private int inlW;
        private int singCnt;
        private int inlCnt;
        private int singBase;
        private int inlBase;
        private int slotsBase;
        private int extCount;
        private int extTableBase;
        private int poolBase;
        private int lastSplitIdx;
        private int nextSingRank;
        private int nextInlRank;
        private int nextExtRank;
        private String filePath;

        public void clear()
        {
            this.secB = null;
            this.filePath = null;
        }

        public void reset(ByteBuffer secB, int secBOff, int secBLen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if (entryCount <= 0 || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
                throw new CorruptIndexException("Invalid Section B bounds: entryCount=" + entryCount + ", secBLen=" + secBLen, filePath);
            this.secB = secB;
            this.secBOff = secBOff;
            this.secBEnd = secBOff + secBLen;
            this.entryCount = entryCount;
            this.hasFrequencies = (flags & FLAG_HAS_FREQUENCIES) != 0;
            this.allSingletons = (flags & FLAG_ALL_SINGLETONS) != 0;
            this.deltaBitPacked = (flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0;
            this.splitSlots = (flags & FLAG_SPLIT_SLOTS) != 0;
            this.lastSplitIdx = -1;
            this.nextSingRank = 0;
            this.nextInlRank = 0;
            this.nextExtRank = 0;
            this.filePath = filePath;

            if (allSingletons)
            {
                if (deltaBitPacked)
                {
                    if (secBLen < Integer.BYTES + Byte.BYTES)
                        throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                    this.baseRow = secB.getInt(secBOff);
                    this.bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                    if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > secBLen)
                        throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                }
                else
                {
                    this.width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
                    if ((long) entryCount * width > secBLen)
                        throw new CorruptIndexException("Truncated Section B singleton table for " + entryCount + " entries", filePath);
                }
                return;
            }

            int tagBytes = packedTagBytes(entryCount);
            if (splitSlots)
            {
                if ((long) tagBytes + 7L > secBLen)
                    throw new CorruptIndexException("Truncated Section B split-slot header", filePath);
                int hdrOff = secBOff + tagBytes;
                int widthByte = secB.get(hdrOff) & 0xFF;
                this.singW = (widthByte & 3) + 1;
                this.inlW = ((widthByte >>> 2) & 3) + 1;
                this.singCnt = secB.getShort(hdrOff + 1) & 0xFFFF;
                this.inlCnt = secB.getShort(hdrOff + 3) & 0xFFFF;
                this.extCount = secB.getShort(hdrOff + 5) & 0xFFFF;
                this.singBase = hdrOff + 7;
                long inlBaseL = this.singBase + (long) this.singCnt * this.singW;
                long extBaseL = inlBaseL + (long) this.inlCnt * this.inlW;
                long poolBaseL = extBaseL + (long) this.extCount * EXT_ENTRY_BYTES;
                if (this.singCnt + this.inlCnt + this.extCount != entryCount || poolBaseL > secBEnd)
                    throw new CorruptIndexException("Invalid Section B split-slot layout", filePath);
                this.inlBase = (int) inlBaseL;
                this.extTableBase = (int) extBaseL;
                this.poolBase = (int) poolBaseL;
                return;
            }

            this.width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > secBLen)
                throw new CorruptIndexException("Truncated Section B mixed header for " + entryCount + " entries", filePath);
            this.slotsBase = secBOff + tagBytes;
            int extCountOff = slotsBase + entryCount * width;
            this.extCount = secB.getInt(extCountOff);
            this.extTableBase = extCountOff + Integer.BYTES;
            if (extCount < 0 || (long) extCount * EXT_ENTRY_BYTES > secBEnd - extTableBase)
                throw new CorruptIndexException("Invalid Section B external posting count " + extCount, filePath);
            this.poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
        }

        public void readEntry(int entryIdx, EntryDescriptor out) throws CorruptIndexException
        {
            if (entryIdx < 0 || entryIdx >= entryCount)
                throw new CorruptIndexException("Invalid Section B entryIdx " + entryIdx + " for entryCount " + entryCount, filePath);
            out.hasFrequencies = hasFrequencies;
            out.filePath = filePath;
            if (allSingletons)
            {
                out.tag = TAG_SINGLETON_FREQ1;
                out.singletonRowId = deltaBitPacked
                                     ? readDeltaBitPacked(secB, secBOff + 5, secBEnd, baseRow, bw, entryIdx)
                                     : readSlot(secB, secBOff + entryIdx * width, width);
                return;
            }
            int tag = readTag(secB, secBOff, entryIdx);
            out.tag = tag;
            if (splitSlots)
            {
                int rank;
                if (lastSplitIdx == -1 && entryIdx == entryCount - 1)
                {
                    nextSingRank = singCnt;
                    nextInlRank = inlCnt;
                    nextExtRank = extCount;
                    lastSplitIdx = entryIdx;
                    rank = currentSplitRank(tag);
                }
                else if (entryIdx > lastSplitIdx)
                {
                    for (int i = lastSplitIdx + 1; i <= entryIdx; i++)
                    {
                        int t = readTag(secB, secBOff, i);
                        if (t == TAG_SINGLETON_FREQ1)
                            nextSingRank++;
                        else if (t == TAG_INLINE_LIST)
                            nextInlRank++;
                        else if (t == TAG_EXTERNAL_LIST)
                            nextExtRank++;
                    }
                    lastSplitIdx = entryIdx;
                    rank = currentSplitRank(tag);
                }
                else if (entryIdx == lastSplitIdx)
                {
                    rank = currentSplitRank(tag);
                }
                else if (lastSplitIdx - entryIdx <= entryIdx + 1)
                {
                    for (int i = lastSplitIdx; i > entryIdx; i--)
                    {
                        int t = readTag(secB, secBOff, i);
                        if (t == TAG_SINGLETON_FREQ1)
                            nextSingRank--;
                        else if (t == TAG_INLINE_LIST)
                            nextInlRank--;
                        else if (t == TAG_EXTERNAL_LIST)
                            nextExtRank--;
                    }
                    lastSplitIdx = entryIdx;
                    rank = currentSplitRank(tag);
                }
                else
                {
                    rank = countTagBefore(secB, secBOff, entryIdx, tag);
                }
                if (tag == TAG_SINGLETON_FREQ1)
                {
                    if (rank < 0 || rank >= singCnt)
                        throw new CorruptIndexException("Singleton rank out of bounds: " + rank, filePath);
                    out.singletonRowId = readSlot(secB, singBase + rank * singW, singW);
                    return;
                }
                if (tag == TAG_INLINE_LIST)
                {
                    if (rank < 0 || rank >= inlCnt)
                        throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                    int slot = readSlot(secB, inlBase + rank * inlW, inlW);
                    if (slot < 0 || slot >= secBEnd - poolBase)
                        throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                    out.secB = secB;
                    out.inlineOffset = poolBase + slot;
                    out.inlineLimit = secBEnd;
                    return;
                }
                if (tag == TAG_EXTERNAL_LIST)
                {
                    if (rank < 0 || rank >= extCount)
                        throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                    int extOff = extTableBase + rank * EXT_ENTRY_BYTES;
                    out.blocksStart = secB.getLong(extOff);
                    out.footerOffset = secB.getLong(extOff + Long.BYTES);
                    out.totalCount = secB.getInt(extOff + 2 * Long.BYTES);
                    return;
                }
                throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
            }

            int slot = readSlot(secB, slotsBase + entryIdx * width, width);
            if (tag == TAG_SINGLETON_FREQ1)
            {
                out.singletonRowId = slot;
                return;
            }
            if (tag == TAG_INLINE_LIST)
            {
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                out.secB = secB;
                out.inlineOffset = poolBase + slot;
                out.inlineLimit = secBEnd;
                return;
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (slot < 0 || slot >= extCount)
                    throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, filePath);
                int extOff = extTableBase + slot * EXT_ENTRY_BYTES;
                out.blocksStart = secB.getLong(extOff);
                out.footerOffset = secB.getLong(extOff + Long.BYTES);
                out.totalCount = secB.getInt(extOff + 2 * Long.BYTES);
                return;
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
        }

        private int currentSplitRank(int tag)
        {
            if (tag == TAG_SINGLETON_FREQ1)
                return nextSingRank - 1;
            if (tag == TAG_INLINE_LIST)
                return nextInlRank - 1;
            if (tag == TAG_EXTERNAL_LIST)
                return nextExtRank - 1;
            return -1;
        }
    }

    /**
     * Collects inline row IDs and external posting descriptors during range and automaton scans.
     */
    public interface RowCollector
    {
        void addRowId(int rowId);

        void addExternalList(long blocksStart, long footerOffset, int totalCount, boolean hasFrequencies);
    }
}
