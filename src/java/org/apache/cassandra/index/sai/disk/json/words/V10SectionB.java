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

package org.apache.cassandra.index.sai.disk.json.words;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.SizedInts;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.Bits;

import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.FLAG_ALL_SINGLETONS;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.FLAG_ROW_ID_DELTA_BITPACKED;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.FLAG_SPLIT_SLOTS;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.MAX_ENTRIES_PER_BLOCK;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.ROW_ID_WIDTH_MASK;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.ROW_ID_WIDTH_SHIFT;

/**
 * Uncompressed big-endian Section B postings metadata encoder and zero-copy {@link ByteBuffer} reader.
 * <p>
 * All-singleton blocks store delta-bitpacked or fixed-width row IDs. Mixed blocks store packed 2-bit tags,
 * split or uniform slots, external list descriptors {@code (blocksStart, footerOffset, dirLen, docFreq)},
 * and an inline postings pool.
 */
public final class V10SectionB
{
    public static final int EXT_ENTRY_BYTES = 2 * Long.BYTES + 2 * Integer.BYTES;
    private static final int EXT_DIR_LEN_OFFSET = 2 * Long.BYTES;
    private static final int EXT_DOC_FREQ_OFFSET = 2 * Long.BYTES + Integer.BYTES;

    public static final byte TAG_SINGLETON = 0;
    public static final byte TAG_INLINE = 1;
    public static final byte TAG_EXTERNAL = 2;

    private V10SectionB()
    {
    }

    /**
     * Immutable dictionary entry describing where a term's posting list is stored.
     */
    public static final class Entry
    {
        public static final int KIND_SINGLETON = 0;
        public static final int KIND_INLINE = 1;
        public static final int KIND_EXTERNAL = 2;

        public final int kind;
        public final int docFreq;
        public final int singletonRow;
        @Nullable
        public final byte[] inlineBytes;
        public final long blocksStart;
        public final long footerOffset;
        public final long listEnd;

        private Entry(int kind, int docFreq, int singletonRow, @Nullable byte[] inlineBytes,
                      long blocksStart, long footerOffset, long listEnd)
        {
            this.kind = kind;
            this.docFreq = docFreq;
            this.singletonRow = singletonRow;
            this.inlineBytes = inlineBytes;
            this.blocksStart = blocksStart;
            this.footerOffset = footerOffset;
            this.listEnd = listEnd;
        }

        public static Entry singleton(int row)
        {
            return new Entry(KIND_SINGLETON, 1, row, null, 0L, 0L, 0L);
        }

        public static Entry inline(int docFreq, byte[] bytes)
        {
            return new Entry(KIND_INLINE, docFreq, -1, bytes, 0L, 0L, 0L);
        }

        public static Entry external(int docFreq, long blocksStart, long footerOffset, long listEnd)
        {
            return new Entry(KIND_EXTERNAL, docFreq, -1, null, blocksStart, footerOffset, listEnd);
        }

        public boolean isExternal()
        {
            return kind == KIND_EXTERNAL;
        }

        /**
         * @return whether a row in the entry is marked, or the list is external and the entry alone cannot tell
         */
        public boolean mayMatch(Bits rows, String filePath) throws CorruptIndexException
        {
            if (isExternal())
                return true;
            if (kind == KIND_SINGLETON)
            {
                if (singletonRow < 0)
                    throw new CorruptIndexException("Negative singleton row ID", filePath);
                return singletonRow < rows.length() && rows.get(singletonRow);
            }

            ByteBuffer data = ByteBuffer.wrap(inlineBytes);
            // The count was read when the entry was copied. Only the row deltas follow it before the frequencies.
            int p = V10PageCursor.unsignedVIntSize(data, 0);
            int row = -1;
            for (int i = 0; i < docFreq; i++)
            {
                row += V10PageCursor.readVInt(data, p, data.limit(), filePath) + 1;
                if (row < 0)
                    throw new CorruptIndexException("Non-monotonic inline posting row ID", filePath);
                if (row >= rows.length())
                    return false;
                if (rows.get(row))
                    return true;
                p += V10PageCursor.unsignedVIntSize(data, p);
            }
            return false;
        }

        public boolean hasSkipTable()
        {
            return kind == KIND_EXTERNAL && listEnd > footerOffset;
        }
    }

    /**
     * Reusable builder for Section B postings metadata.
     */
    public static final class Builder
    {
        private final DataOutputBuffer singleFreqScratch = new DataOutputBuffer(16);
        private final int[] singleRowArr = new int[1];
        private final int[] singleFreqArr = new int[1];

        private final byte[] tags = new byte[MAX_ENTRIES_PER_BLOCK];
        private final int[] slots = new int[MAX_ENTRIES_PER_BLOCK];
        private int count;

        private boolean allSingletons = true;
        private int minSingletonRow = Integer.MAX_VALUE;
        private int maxSlot;
        private int singCount;
        private int maxSingRow;
        private int inlineCount;
        private int maxInlineOff;

        private final long[] extStarts = new long[MAX_ENTRIES_PER_BLOCK];
        private final long[] extFooters = new long[MAX_ENTRIES_PER_BLOCK];
        private final int[] extDirLens = new int[MAX_ENTRIES_PER_BLOCK];
        private final int[] extCounts = new int[MAX_ENTRIES_PER_BLOCK];
        private int extCount;

        private final DataOutputBuffer inlinePool = new DataOutputBuffer(1024);
        private final byte[] packScratch = new byte[MAX_ENTRIES_PER_BLOCK * Integer.BYTES];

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
            assert count > 0;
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
            if (freq > 1)
            {
                singleRowArr[0] = rowId;
                singleFreqArr[0] = freq;
                boolean fit = V10PostingsWriter.tryEncodeInlineList(singleFreqScratch, singleRowArr, singleFreqArr, 1,
                                                                    V10PostingsWriter.MAX_INLINE_BYTES);
                if (!fit)
                    throw new IllegalStateException("Failed to encode 1-element inline posting with freq " + freq);
                addInlineList(singleFreqScratch.getData(), singleFreqScratch.getLength());
                return;
            }
            tags[count] = TAG_SINGLETON;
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
            tags[count] = TAG_INLINE;
            slots[count] = poolOff;
            if (poolOff > maxSlot)
                maxSlot = poolOff;
            if (poolOff > maxInlineOff)
                maxInlineOff = poolOff;
            inlineCount++;
            count++;
        }

        public void addExternalList(long blocksStart, long footerOffset, long listEnd, int totalCount)
        {
            if (blocksStart < 0L || footerOffset < blocksStart || listEnd < footerOffset || listEnd - footerOffset > 0xFFFFFFFFL || totalCount <= 0)
                throw new IllegalArgumentException("Invalid external posting descriptor: blocksStart=" + blocksStart
                                                   + ", footerOffset=" + footerOffset + ", listEnd=" + listEnd + ", count=" + totalCount);
            allSingletons = false;
            int extIdx = extCount++;
            extStarts[extIdx] = blocksStart;
            extFooters[extIdx] = footerOffset;
            extDirLens[extIdx] = (int) (listEnd - footerOffset);
            extCounts[extIdx] = totalCount;
            tags[count] = TAG_EXTERNAL;
            slots[count] = extIdx;
            if (extIdx > maxSlot)
                maxSlot = extIdx;
            count++;
        }

        public int writeTo(DataOutputBuffer out) throws IOException
        {
            int width = rowIdWidth(maxSlot);
            int flags = ((width - 1) & ROW_ID_WIDTH_MASK) << ROW_ID_WIDTH_SHIFT;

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
            if (splitBytes < uniformBytes)
            {
                flags |= FLAG_SPLIT_SLOTS;
                out.writeByte(((singW - 1) & 3) | (((inlW - 1) & 3) << 2));
                out.writeShort(singCount);
                out.writeShort(inlineCount);
                out.writeShort(extCount);
                for (int i = 0; i < count; i++)
                {
                    if (tags[i] == TAG_SINGLETON)
                        SizedInts.write(out, slots[i], singW);
                }
                for (int i = 0; i < count; i++)
                {
                    if (tags[i] == TAG_INLINE)
                        SizedInts.write(out, slots[i], inlW);
                }
                for (int i = 0; i < extCount; i++)
                {
                    out.writeLong(extStarts[i]);
                    out.writeLong(extFooters[i]);
                    out.writeInt(extDirLens[i]);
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
                    out.writeInt(extDirLens[i]);
                    out.writeInt(extCounts[i]);
                }
            }
            if (inlinePool.getLength() > 0)
                out.write(inlinePool.getData(), 0, inlinePool.getLength());
            return flags;
        }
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
     * Reads one immutable {@link Entry} for {@code entryIdx} directly from Section B.
     */
    public static Entry readEntry(ByteBuffer secB,
                                  int secBOff,
                                  int secBLen,
                                  int entryCount,
                                  int flags,
                                  int entryIdx,
                                  String filePath) throws CorruptIndexException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount + ", secBLen=" + secBLen, filePath);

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
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout", filePath);
                return Entry.singleton(readDeltaBitPacked(secB, secBOff + 5, secBEnd, baseRow, bw, entryIdx));
            }
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton table", filePath);
            return Entry.singleton(readSlot(secB, secBOff + entryIdx * width, width));
        }

        int tagBytes = packedTagBytes(entryCount);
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
                throw new CorruptIndexException("Invalid Section B split-slot counts", filePath);

            int tag = readTag(secB, secBOff, entryIdx);
            int rank = countTagBefore(secB, secBOff, entryIdx, tag);
            if (tag == TAG_SINGLETON)
            {
                if (rank >= singCnt)
                    throw new CorruptIndexException("Singleton rank out of bounds: " + rank, filePath);
                return Entry.singleton(readSlot(secB, singBase + rank * singW, singW));
            }
            if (tag == TAG_INLINE)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int nextSlot = rank + 1 < inlCnt ? readSlot(secB, (int) inlBaseL + (rank + 1) * inlW, inlW) : (secBEnd - (int) poolBaseL);
                return copyInlineEntry(secB, (int) poolBaseL, slot, nextSlot, secBEnd, filePath);
            }
            if (tag == TAG_EXTERNAL)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                int extOff = (int) extBaseL + rank * EXT_ENTRY_BYTES;
                return readExternalEntry(secB, extOff, filePath);
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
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

        int tag = readTag(secB, secBOff, entryIdx);
        int slot = readSlot(secB, slotsBase + entryIdx * width, width);
        if (tag == TAG_SINGLETON)
            return Entry.singleton(slot);
        if (tag == TAG_INLINE)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            int nextSlot = secBEnd - poolBase;
            for (int i = entryIdx + 1; i < entryCount; i++)
            {
                if (readTag(secB, secBOff, i) == TAG_INLINE)
                {
                    nextSlot = readSlot(secB, slotsBase + i * width, width);
                    break;
                }
            }
            return copyInlineEntry(secB, poolBase, slot, nextSlot, secBEnd, filePath);
        }
        if (tag == TAG_EXTERNAL)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot, filePath);
            return readExternalEntry(secB, extTableBase + slot * EXT_ENTRY_BYTES, filePath);
        }
        throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
    }

    /**
     * Reads only the document frequency for {@code entryIdx} without copying inline payload bytes.
     */
    public static int readDocFreq(ByteBuffer secB,
                                  int secBOff,
                                  int secBLen,
                                  int entryCount,
                                  int flags,
                                  int entryIdx,
                                  String filePath) throws CorruptIndexException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds", filePath);
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
            return 1;

        int secBEnd = secBOff + secBLen;
        int tagBytes = packedTagBytes(entryCount);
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
                throw new CorruptIndexException("Invalid Section B split-slot counts", filePath);

            int tag = readTag(secB, secBOff, entryIdx);
            if (tag == TAG_SINGLETON)
                return 1;
            int rank = countTagBefore(secB, secBOff, entryIdx, tag);
            if (tag == TAG_INLINE)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int poolBase = (int) poolBaseL;
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid inline slot " + slot, filePath);
                int count = V10PageCursor.readVInt(secB, poolBase + slot, secBEnd, filePath) >>> 1;
                if (count < 1 || count > V10PostingsWriter.MAX_INLINE_ROWS)
                    throw new CorruptIndexException("Invalid inline count " + count, filePath);
                return count;
            }
            if (tag == TAG_EXTERNAL)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                int docFreq = secB.getInt((int) extBaseL + rank * EXT_ENTRY_BYTES + EXT_DOC_FREQ_OFFSET);
                if (docFreq <= 0)
                    throw new CorruptIndexException("Invalid Section B external docFreq " + docFreq, filePath);
                return docFreq;
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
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

        int tag = readTag(secB, secBOff, entryIdx);
        if (tag == TAG_SINGLETON)
            return 1;
        int slot = readSlot(secB, slotsBase + entryIdx * width, width);
        if (tag == TAG_INLINE)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid inline slot " + slot, filePath);
            int count = V10PageCursor.readVInt(secB, poolBase + slot, secBEnd, filePath) >>> 1;
            if (count < 1 || count > V10PostingsWriter.MAX_INLINE_ROWS)
                throw new CorruptIndexException("Invalid inline count " + count, filePath);
            return count;
        }
        if (tag == TAG_EXTERNAL)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid external slot " + slot, filePath);
            int docFreq = secB.getInt(extTableBase + slot * EXT_ENTRY_BYTES + EXT_DOC_FREQ_OFFSET);
            if (docFreq <= 0)
                throw new CorruptIndexException("Invalid Section B external docFreq " + docFreq, filePath);
            return docFreq;
        }
        throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
    }

    private static Entry readExternalEntry(ByteBuffer secB, int extOff, String filePath) throws CorruptIndexException
    {
        long blocksStart = secB.getLong(extOff);
        long footerOffset = secB.getLong(extOff + Long.BYTES);
        long dirLen = Integer.toUnsignedLong(secB.getInt(extOff + EXT_DIR_LEN_OFFSET));
        int totalCount = secB.getInt(extOff + EXT_DOC_FREQ_OFFSET);
        if (blocksStart < 0L || footerOffset < blocksStart || dirLen > Long.MAX_VALUE - footerOffset || totalCount <= 0)
            throw new CorruptIndexException("Invalid external posting descriptor: start=" + blocksStart
                                            + ", footer=" + footerOffset + ", dirLen=" + dirLen + ", count=" + totalCount, filePath);
        return Entry.external(totalCount, blocksStart, footerOffset, footerOffset + dirLen);
    }

    private static Entry copyInlineEntry(ByteBuffer secB, int poolBase, int slot, int nextSlot, int secBEnd, String filePath)
    throws CorruptIndexException
    {
        int poolLen = secBEnd - poolBase;
        if (slot < 0 || nextSlot <= slot || nextSlot > poolLen)
            throw new CorruptIndexException("Invalid Section B inline list range [" + slot + ", " + nextSlot + ')', filePath);
        int len = nextSlot - slot;
        int count = V10PageCursor.readVInt(secB, poolBase + slot, poolBase + nextSlot, filePath) >>> 1;
        if (count < 1 || count > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new CorruptIndexException("Invalid Section B inline list count " + count, filePath);
        byte[] copy = new byte[len];
        FastByteOperations.copy(secB, poolBase + slot, copy, 0, len);
        return Entry.inline(count, copy);
    }

    private static int readTag(ByteBuffer secB, int tagBase, int entryIdx)
    {
        return ((secB.get(tagBase + (entryIdx >>> 2)) & 0xFF) >>> ((entryIdx & 3) << 1)) & 0x3;
    }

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
            if (targetTag == TAG_SINGLETON)
                matches = ~w & (~w >>> 1) & 0x5555555555555555L;
            else if (targetTag == TAG_INLINE)
                matches = w & (~w >>> 1) & 0x5555555555555555L;
            else
                matches = ~w & (w >>> 1) & 0x5555555555555555L;
            count += Long.bitCount(matches);
            b += 8;
        }
        while (b < fullBytes)
        {
            int v = secB.get(tagBase + b) & 0xFF;
            if ((v & 0x3) == targetTag)
                count++;
            if (((v >>> 2) & 0x3) == targetTag)
                count++;
            if (((v >>> 4) & 0x3) == targetTag)
                count++;
            if (((v >>> 6) & 0x3) == targetTag)
                count++;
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
}
