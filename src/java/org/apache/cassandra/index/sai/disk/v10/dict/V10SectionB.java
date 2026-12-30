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
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.Bits;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ALL_SINGLETONS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_HAS_FREQUENCIES;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_HAS_LEAF_POSITIONS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ROW_ID_DELTA_BITPACKED;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_SPLIT_SLOTS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_WIDE_BLOCK;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_MASK;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_SHIFT;

/**
 * Uncompressed big-endian Section B postings encoder and zero-copy {@link ByteBuffer} reader shared
 * by string and numeric leaf blocks.
 * <p>
 * All-singleton blocks store either fixed-width row IDs or, when smaller, a 4-byte {@code baseRow}
 * plus 1-byte bit width ({@code 0..31}) and tightly bit-packed deltas ({@code FLAG_ROW_ID_DELTA_BITPACKED})
 * preserving O(1) random access. Mixed blocks pack 2-bit tags (4 entries per byte), {@code 1..4}-byte
 * big-endian slots, a 24-byte-per-entry external descriptor table
 * {@code (blocksStart, footerOffset, totalCountWithFlags, dirLen)}, and an inline postings pool.
 * <p>
 * When any singleton or inline entry in the leaf carries positions, {@code FLAG_HAS_LEAF_POSITIONS}
 * is set and a trailing positions section {@code [posBitset][basePosStart][entryVInts][posSectionLen]}
 * is appended at the end of Section B without altering base Section B framing or non-phrase reads.
 * Freq-1 singletons store their position value directly as a VInt in the trailer; multi-occurrence
 * inline entries store their byte length as a VInt sequentially offset from {@code basePosStart} in
 * {@code POSTING_POSITIONS}.
 */
public final class V10SectionB
{
    public static final byte TAG_SINGLETON_FREQ1 = 0;
    public static final byte TAG_INLINE_LIST = 1;
    public static final byte TAG_EXTERNAL_LIST = 2;
    public static final int EXT_ENTRY_BYTES = Long.BYTES + Long.BYTES + Integer.BYTES + Integer.BYTES;
    public static final int EXT_FLAG_HAS_POSITIONS = 0x8000_0000;
    public static final int EXT_COUNT_MASK = 0x7FFF_FFFF;

    private V10SectionB()
    {
    }

    /**
     * Immutable dictionary entry snapshot describing where a term's posting list and optional
     * positions reside, safe to hold after the leaf block buffer is released.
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
        public final int dirLen;
        public final long listEnd;
        public final boolean hasFrequencies;
        public final boolean hasPositions;
        public final int singletonPosition;
        public final long inlinePosStart;
        public final int inlinePosLen;

        private Entry(int kind,
                      int docFreq,
                      int singletonRow,
                      @Nullable byte[] inlineBytes,
                      long blocksStart,
                      long footerOffset,
                      int dirLen,
                      boolean hasFrequencies,
                      boolean hasPositions,
                      int singletonPosition,
                      long inlinePosStart,
                      int inlinePosLen)
        {
            this.kind = kind;
            this.docFreq = docFreq;
            this.singletonRow = singletonRow;
            this.inlineBytes = inlineBytes;
            this.blocksStart = blocksStart;
            this.footerOffset = footerOffset;
            this.dirLen = dirLen;
            this.listEnd = footerOffset + dirLen;
            this.hasFrequencies = hasFrequencies;
            this.hasPositions = hasPositions;
            this.singletonPosition = singletonPosition;
            this.inlinePosStart = inlinePosStart;
            this.inlinePosLen = inlinePosLen;
        }

        public static Entry singleton(int row, boolean hasFrequencies)
        {
            return new Entry(KIND_SINGLETON, 1, row, null, 0L, 0L, 0, hasFrequencies, false, -1, -1L, 0);
        }

        public static Entry singletonWithPosition(int row, int position)
        {
            return new Entry(KIND_SINGLETON, 1, row, null, 0L, 0L, 0, true, true, position, -1L, 0);
        }

        public static Entry inline(int docFreq, byte[] bytes, boolean hasFrequencies)
        {
            return new Entry(KIND_INLINE, docFreq, -1, bytes, 0L, 0L, 0, hasFrequencies, false, -1, -1L, 0);
        }

        public static Entry inlineWithExternalPositions(int docFreq, byte[] bytes, long posStart, int posLen)
        {
            return new Entry(KIND_INLINE, docFreq, -1, bytes, 0L, 0L, 0, true, true, -1, posStart, posLen);
        }

        public static Entry external(int docFreq, long blocksStart, long footerOffset, int dirLen,
                                     boolean hasFrequencies, boolean hasPositions)
        {
            return new Entry(KIND_EXTERNAL, docFreq, -1, null, blocksStart, footerOffset, dirLen,
                             hasFrequencies, hasPositions, -1, -1L, 0);
        }

        public boolean isExternal()
        {
            return kind == KIND_EXTERNAL;
        }

        public boolean hasSkipTable()
        {
            return kind == KIND_EXTERNAL && docFreq > V10PostingsWriter.BP128_SIZE && dirLen > 0;
        }

        /**
         * @return whether a row in this entry is marked in {@code rows}, or the list is external and cannot be
         *         checked from the entry alone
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
    }

    public static int packedTagBytes(int entryCount)
    {
        return (entryCount + 3) >>> 2;
    }

    public static int posBitsetBytes(int entryCount)
    {
        return (entryCount + 7) >>> 3;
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
     * Reusable builder accumulating Section B postings and optional trailing leaf positions for one leaf block.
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
        private int[] extDirLens = new int[16];
        private int extCount = 0;

        private final DataOutputBuffer inlinePool = new DataOutputBuffer(1024);
        private byte[] packScratch = new byte[1024];

        // Trailing leaf positions section (allocated/written only when at least one leaf entry has positions)
        private byte[] posBitset = new byte[32];
        private int posEntryCount = 0;
        private final DataOutputBuffer posValuesBuf = new DataOutputBuffer(256);
        private DataOutputBuffer leafExtPosBuf = new DataOutputBuffer(1024);
        private long leafBasePosStart = 0L;
        private int lastPosSectionLen = 0;

        public Builder(boolean hasFrequencies)
        {
            this.hasFrequencies = hasFrequencies;
        }

        public void reset()
        {
            if (posEntryCount > 0)
            {
                int bytes = posBitsetBytes(count);
                Arrays.fill(posBitset, 0, Math.min(bytes, posBitset.length), (byte) 0);
                posEntryCount = 0;
                posValuesBuf.clear();
                if (leafExtPosBuf.getData().length > 65536)
                    leafExtPosBuf = new DataOutputBuffer(1024);
                else
                    leafExtPosBuf.clear();
                leafBasePosStart = 0L;
            }
            lastPosSectionLen = 0;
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

        public boolean hasLeafPositions()
        {
            return posEntryCount > 0;
        }

        public int leafExtPosBytes()
        {
            return leafExtPosBuf.getLength();
        }

        public byte[] leafExtPosData()
        {
            return leafExtPosBuf.getData();
        }

        public void setLeafBasePosStart(long basePosStart)
        {
            if (basePosStart < 0L)
                throw new IllegalArgumentException("Negative leaf basePosStart: " + basePosStart);
            this.leafBasePosStart = basePosStart;
        }

        public int lastPosSectionLen()
        {
            return lastPosSectionLen;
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

        public int estimatedBaseBytes()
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

        public int estimatedTrailerBytes()
        {
            return estimatedTrailerBytes(leafBasePosStart);
        }

        public int estimatedTrailerBytes(long approxBasePosStart)
        {
            if (posEntryCount == 0)
                return 0;
            int baseBytes = leafExtPosBuf.getLength() > 0
                            ? (approxBasePosStart == 0L ? 9 : VIntCoding.computeUnsignedVIntSize(approxBasePosStart))
                            : 1;
            int body = posBitsetBytes(count) + baseBytes + posValuesBuf.getLength();
            int lenField = (body > 0xFFFF || estimatedBaseBytes() + body + Short.BYTES > 0xFFFF)
                           ? Integer.BYTES : Short.BYTES;
            return body + lenField;
        }

        public int estimatedTrailerBytesWithNext(int nextValBytes, boolean usesExtPos, long approxBasePosStart)
        {
            int nextPosCount = posEntryCount + (nextValBytes > 0 ? 1 : 0);
            if (nextPosCount == 0)
                return 0;
            int baseBytes = (leafExtPosBuf.getLength() > 0 || usesExtPos)
                            ? (approxBasePosStart == 0L ? 9 : VIntCoding.computeUnsignedVIntSize(approxBasePosStart))
                            : 1;
            int body = posBitsetBytes(count + 1) + baseBytes + posValuesBuf.getLength() + nextValBytes;
            int lenField = (body > 0xFFFF || estimatedBaseBytes() + body + Short.BYTES > 0xFFFF)
                           ? Integer.BYTES : Short.BYTES;
            return body + lenField;
        }

        public int estimatedBytes()
        {
            return estimatedBaseBytes() + estimatedTrailerBytes();
        }

        public int estimatedBytes(long approxBasePosStart)
        {
            return estimatedBaseBytes() + estimatedTrailerBytes(approxBasePosStart);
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
            addSingletonFreq1(rowId, -1);
        }

        public void addSingletonWithPosition(int rowId, int position) throws IOException
        {
            if (position < 0)
                throw new IllegalArgumentException("Negative singleton position: " + position);
            addSingletonFreq1(rowId, position);
        }

        private void addSingletonFreq1(int rowId, int position) throws IOException
        {
            ensureCapacity(count + 1);
            tags[count] = TAG_SINGLETON_FREQ1;
            slots[count] = rowId;
            if (allSingletons && rowId < minSingletonRow)
                minSingletonRow = rowId;
            if (rowId > maxSlot)
                maxSlot = rowId;
            if (rowId > maxSingRow)
                maxSingRow = rowId;
            if (position >= 0)
                appendPosTrailerEntry(count, position, null, 0, 0);
            singCount++;
            count++;
        }

        public void addInlineList(byte[] encodedInline, int len) throws IOException
        {
            addInlineListInternal(encodedInline, len, null, 0, 0);
        }

        public void addInlineListWithExternalPositions(byte[] encodedInline, int len, byte[] posBytes, int posOff, int posLen) throws IOException
        {
            if (posLen <= 0)
                throw new IllegalArgumentException("Position length must be positive, got " + posLen);
            addInlineListInternal(encodedInline, len, posBytes, posOff, posLen);
        }

        private void addInlineListInternal(byte[] encodedInline, int len, @Nullable byte[] posBytes, int posOff, int posLen) throws IOException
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
            if (posBytes != null)
                appendPosTrailerEntry(count, posLen, posBytes, posOff, posLen);
            inlineCount++;
            count++;
        }

        public void addExternalList(long blocksStart, long footerOffset, int totalCount, boolean hasPositions, int dirLen)
        {
            if (totalCount <= 0)
                throw new IllegalArgumentException("External list totalCount must be positive: " + totalCount);
            if (dirLen < 0)
                throw new IllegalArgumentException("External list dirLen must be non-negative: " + dirLen);
            allSingletons = false;
            if (extCount == extStarts.length)
            {
                int next = extStarts.length * 2;
                extStarts = Arrays.copyOf(extStarts, next);
                extFooters = Arrays.copyOf(extFooters, next);
                extCounts = Arrays.copyOf(extCounts, next);
                extDirLens = Arrays.copyOf(extDirLens, next);
            }
            int extIdx = extCount++;
            extStarts[extIdx] = blocksStart;
            extFooters[extIdx] = footerOffset;
            extCounts[extIdx] = (totalCount & EXT_COUNT_MASK) | (hasPositions ? EXT_FLAG_HAS_POSITIONS : 0);
            extDirLens[extIdx] = dirLen;
            ensureCapacity(count + 1);
            tags[count] = TAG_EXTERNAL_LIST;
            slots[count] = extIdx;
            if (extIdx > maxSlot)
                maxSlot = extIdx;
            count++;
        }

        private void appendPosTrailerEntry(int entryIdx, int vintValue, @Nullable byte[] extPosBytes, int posOff, int posLen) throws IOException
        {
            int byteIdx = entryIdx >>> 3;
            if (byteIdx >= posBitset.length)
                posBitset = Arrays.copyOf(posBitset, Math.max(byteIdx + 1, posBitset.length * 2));
            posBitset[byteIdx] |= (byte) (1 << (entryIdx & 7));
            VIntCoding.writeUnsignedVInt32(vintValue, posValuesBuf);
            if (extPosBytes != null)
                leafExtPosBuf.write(extPosBytes, posOff, posLen);
            posEntryCount++;
        }

        /**
         * Serializes base Section B and any trailing leaf positions payload (excluding the final
         * u16/u32 {@code posSectionLen} field, which the caller appends once {@code FLAG_WIDE_BLOCK}
         * is determined) into {@code out}, returning the Section B block flag bits.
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
            }
            else
            {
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
                        out.writeInt(extDirLens[i]);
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
                        out.writeInt(extDirLens[i]);
                    }
                }
                if (inlinePool.getLength() > 0)
                    out.write(inlinePool.getData(), 0, inlinePool.getLength());
            }

            if (posEntryCount > 0)
            {
                flags |= FLAG_HAS_LEAF_POSITIONS;
                int posStart = out.getLength();
                int bitsetBytes = posBitsetBytes(count);
                if (bitsetBytes > posBitset.length)
                    posBitset = Arrays.copyOf(posBitset, Math.max(bitsetBytes, posBitset.length * 2));
                out.write(posBitset, 0, bitsetBytes);
                long baseToWrite = leafExtPosBuf.getLength() > 0 ? leafBasePosStart : 0L;
                VIntCoding.writeUnsignedVInt(baseToWrite, out);
                out.write(posValuesBuf.getData(), 0, posValuesBuf.getLength());
                lastPosSectionLen = out.getLength() - posStart;
            }
            else
            {
                lastPosSectionLen = 0;
            }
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

    private static int baseSectionBEnd(ByteBuffer secB, int secBOff, int secBLen, int flags, String filePath) throws CorruptIndexException
    {
        int secBEnd = secBOff + secBLen;
        if ((flags & FLAG_HAS_LEAF_POSITIONS) == 0)
            return secBEnd;
        if ((flags & FLAG_HAS_FREQUENCIES) == 0)
            throw new CorruptIndexException("Leaf token positions require term frequencies", filePath);
        int lenFieldBytes = (flags & FLAG_WIDE_BLOCK) != 0 ? Integer.BYTES : Short.BYTES;
        if (secBLen < lenFieldBytes)
            throw new CorruptIndexException("Truncated leaf positions section length", filePath);
        int posSectionLen = lenFieldBytes == Integer.BYTES
                            ? secB.getInt(secBEnd - Integer.BYTES)
                            : (secB.getShort(secBEnd - Short.BYTES) & 0xFFFF);
        if (posSectionLen <= 0 || posSectionLen > secBLen - lenFieldBytes)
            throw new CorruptIndexException("Invalid leaf positions section length " + posSectionLen + " for secBLen " + secBLen, filePath);
        return secBEnd - lenFieldBytes - posSectionLen;
    }

    /**
     * Decodes leaf trailer position metadata for {@code entryIdx}.
     * <p>
     * For a freq-1 singleton ({@code targetTag == TAG_SINGLETON_FREQ1}), stores its position value in
     * {@code outPosOrRange[0]} and {@code -1L} in {@code outPosOrRange[1]}.
     * For a multi-occurrence inline entry ({@code targetTag == TAG_INLINE_LIST}), stores
     * {@code [posStart, posLen]} in {@code POSTING_POSITIONS}.
     */
    private static void extractLeafPositionEntry(ByteBuffer secB,
                                                 int secBOff,
                                                 int baseSecBEnd,
                                                 int secBEnd,
                                                 int entryCount,
                                                 int flags,
                                                 int entryIdx,
                                                 int targetTag,
                                                 long[] outPosOrRange,
                                                 String filePath) throws CorruptIndexException
    {
        if ((flags & FLAG_HAS_LEAF_POSITIONS) == 0)
            throw new CorruptIndexException("Missing leaf token positions for entry " + entryIdx, filePath);
        int lenFieldBytes = (flags & FLAG_WIDE_BLOCK) != 0 ? Integer.BYTES : Short.BYTES;
        int posSectionEnd = secBEnd - lenFieldBytes;
        int posSectionLen = posSectionEnd - baseSecBEnd;
        int bitsetBytes = posBitsetBytes(entryCount);
        if (posSectionLen <= bitsetBytes)
            throw new CorruptIndexException("Truncated leaf positions section", filePath);

        int byteIdx = entryIdx >>> 3;
        int bitMask = 1 << (entryIdx & 7);
        if ((secB.get(baseSecBEnd + byteIdx) & bitMask) == 0)
            throw new CorruptIndexException("Missing leaf token positions for entry " + entryIdx, filePath);

        int remBits = entryCount & 7;
        if (remBits != 0)
        {
            int lastByte = secB.get(baseSecBEnd + bitsetBytes - 1) & 0xFF;
            if ((lastByte >>> remBits) != 0)
                throw new CorruptIndexException("Invalid trailing bits in leaf positions bitset", filePath);
        }

        int p = baseSecBEnd + bitsetBytes;
        long basePosStart = V10PageCursor.readVLong(secB, p, posSectionEnd, filePath);
        if (basePosStart < 0L)
            throw new CorruptIndexException("Negative leaf basePosStart: " + basePosStart, filePath);
        p += V10PageCursor.unsignedVIntSize(secB, p);

        boolean allSingletons = (flags & FLAG_ALL_SINGLETONS) != 0;
        long runningRel = 0L;
        boolean anyMulti = false;
        boolean found = false;

        for (int b = 0; b < bitsetBytes; b++)
        {
            int bits = secB.get(baseSecBEnd + b) & 0xFF;
            while (bits != 0)
            {
                int bit = Integer.numberOfTrailingZeros(bits);
                bits &= bits - 1;
                int idx = (b << 3) + bit;
                int tag = allSingletons ? TAG_SINGLETON_FREQ1 : readTag(secB, secBOff, idx);
                if (tag == TAG_EXTERNAL_LIST)
                    throw new CorruptIndexException("External entry " + idx + " has leaf position bit set", filePath);
                int val = V10PageCursor.readVInt(secB, p, posSectionEnd, filePath);
                p += V10PageCursor.unsignedVIntSize(secB, p);
                if (tag == TAG_SINGLETON_FREQ1)
                {
                    if (idx == entryIdx)
                    {
                        if (targetTag != TAG_SINGLETON_FREQ1)
                            throw new CorruptIndexException("Leaf position tag mismatch at entry " + idx, filePath);
                        outPosOrRange[0] = val;
                        outPosOrRange[1] = -1L;
                        found = true;
                    }
                }
                else if (tag == TAG_INLINE_LIST)
                {
                    if (val <= 0)
                        throw new CorruptIndexException("Non-positive inline position length " + val + " at entry " + idx, filePath);
                    anyMulti = true;
                    if (idx == entryIdx)
                    {
                        if (targetTag != TAG_INLINE_LIST)
                            throw new CorruptIndexException("Leaf position tag mismatch at entry " + idx, filePath);
                        if (basePosStart > Long.MAX_VALUE - runningRel)
                            throw new CorruptIndexException("Leaf position offset overflow at entry " + idx, filePath);
                        outPosOrRange[0] = basePosStart + runningRel;
                        outPosOrRange[1] = val;
                        found = true;
                    }
                    if (runningRel > Long.MAX_VALUE - val)
                        throw new CorruptIndexException("Leaf position cumulative length overflow at entry " + idx, filePath);
                    runningRel += val;
                }
                else
                {
                    throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + idx, filePath);
                }
            }
        }

        if (p != posSectionEnd)
            throw new CorruptIndexException("Leaf positions trailer length mismatch: cursor=" + p + ", end=" + posSectionEnd, filePath);
        if (!anyMulti && basePosStart != 0L)
            throw new CorruptIndexException("Non-zero leaf basePosStart " + basePosStart + " with only freq-1 singletons", filePath);
        if (!found)
            throw new CorruptIndexException("Missing leaf token positions for entry " + entryIdx, filePath);
    }

    private static boolean hasLeafPositionBit(ByteBuffer secB,
                                              int baseSecBEnd,
                                              int fullSecBEnd,
                                              int entryCount,
                                              int flags,
                                              int entryIdx,
                                              String filePath) throws CorruptIndexException
    {
        if ((flags & FLAG_HAS_LEAF_POSITIONS) == 0)
            return false;
        int lenFieldBytes = (flags & FLAG_WIDE_BLOCK) != 0 ? Integer.BYTES : Short.BYTES;
        int posSectionLen = (fullSecBEnd - lenFieldBytes) - baseSecBEnd;
        int bitsetBytes = posBitsetBytes(entryCount);
        if (posSectionLen <= bitsetBytes)
            throw new CorruptIndexException("Truncated leaf positions section", filePath);
        int byteIdx = entryIdx >>> 3;
        int bitMask = 1 << (entryIdx & 7);
        return (secB.get(baseSecBEnd + byteIdx) & bitMask) != 0;
    }

    /**
     * Reads one immutable {@link Entry} for a caller that doesn't read positions. The place of the positions of an entry
     * depends on all entries of the leaf before it, so a walk over many entries shouldn't look for it in each.
     */
    public static Entry readEntryWithoutPositions(ByteBuffer secB,
                                                  int secBOff,
                                                  int secBLen,
                                                  int entryCount,
                                                  int flags,
                                                  int entryIdx,
                                                  int maxInlineRows,
                                                  String filePath) throws CorruptIndexException
    {
        if (secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds: secBLen=" + secBLen, filePath);
        int baseLen = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath) - secBOff;
        return readEntry(secB, secBOff, baseLen, entryCount, flags & ~FLAG_HAS_LEAF_POSITIONS, entryIdx, maxInlineRows, filePath);
    }

    /**
     * Reads one immutable {@link Entry} snapshot (including optional leaf or external position pointers)
     * for {@code entryIdx} directly from Section B.
     */
    public static Entry readEntry(ByteBuffer secB,
                                  int secBOff,
                                  int secBLen,
                                  int entryCount,
                                  int flags,
                                  int entryIdx,
                                  String filePath) throws CorruptIndexException
    {
        return readEntry(secB, secBOff, secBLen, entryCount, flags, entryIdx, V10PostingsWriter.MAX_INLINE_ROWS, filePath);
    }

    public static Entry readEntry(ByteBuffer secB,
                                  int secBOff,
                                  int secBLen,
                                  int entryCount,
                                  int flags,
                                  int entryIdx,
                                  int maxInlineRows,
                                  String filePath) throws CorruptIndexException
    {
        if (maxInlineRows < 0 || maxInlineRows > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new IllegalArgumentException("Invalid maxInlineRows: " + maxInlineRows);
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount
                                            + ", secBLen=" + secBLen, filePath);

        int fullSecBEnd = secBOff + secBLen;
        int secBEnd = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath);
        int baseLen = secBEnd - secBOff;
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;

        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            int rowId;
            if ((flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0)
            {
                if (baseLen < Integer.BYTES + Byte.BYTES)
                    throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                int baseRow = secB.getInt(secBOff);
                int bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > baseLen)
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout", filePath);
                rowId = readDeltaBitPacked(secB, secBOff + 5, secBEnd, baseRow, bw, entryIdx);
            }
            else
            {
                int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
                if ((long) entryCount * width > baseLen)
                    throw new CorruptIndexException("Truncated Section B singleton table", filePath);
                rowId = readSlot(secB, secBOff + entryIdx * width, width);
            }
            if (hasLeafPositionBit(secB, secBEnd, fullSecBEnd, entryCount, flags, entryIdx, filePath))
            {
                long[] posInfo = new long[2];
                extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                         TAG_SINGLETON_FREQ1, posInfo, filePath);
                return Entry.singletonWithPosition(rowId, (int) posInfo[0]);
            }
            return Entry.singleton(rowId, hasFreqs);
        }

        int tagBytes = packedTagBytes(entryCount);
        if ((flags & FLAG_SPLIT_SLOTS) != 0)
        {
            if ((long) tagBytes + 7L > baseLen)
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
            if (tag == TAG_SINGLETON_FREQ1)
            {
                if (rank >= singCnt)
                    throw new CorruptIndexException("Singleton rank out of bounds: " + rank, filePath);
                int rowId = readSlot(secB, singBase + rank * singW, singW);
                if (hasLeafPositionBit(secB, secBEnd, fullSecBEnd, entryCount, flags, entryIdx, filePath))
                {
                    long[] posInfo = new long[2];
                    extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                             TAG_SINGLETON_FREQ1, posInfo, filePath);
                    return Entry.singletonWithPosition(rowId, (int) posInfo[0]);
                }
                return Entry.singleton(rowId, hasFreqs);
            }
            if (tag == TAG_INLINE_LIST)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int nextSlot = rank + 1 < inlCnt ? readSlot(secB, (int) inlBaseL + (rank + 1) * inlW, inlW) : (secBEnd - (int) poolBaseL);
                return copyInlineEntry(secB, secBOff, (int) poolBaseL, slot, nextSlot, secBEnd, fullSecBEnd,
                                       entryCount, flags, entryIdx, hasFreqs, maxInlineRows, filePath);
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                return readExternalEntrySnapshot(secB, (int) extBaseL + rank * EXT_ENTRY_BYTES, hasFreqs, filePath);
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > baseLen)
            throw new CorruptIndexException("Truncated Section B mixed header", filePath);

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
            if (hasLeafPositionBit(secB, secBEnd, fullSecBEnd, entryCount, flags, entryIdx, filePath))
            {
                long[] posInfo = new long[2];
                extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                         TAG_SINGLETON_FREQ1, posInfo, filePath);
                return Entry.singletonWithPosition(slot, (int) posInfo[0]);
            }
            return Entry.singleton(slot, hasFreqs);
        }
        if (tag == TAG_INLINE_LIST)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            int nextSlot = secBEnd - poolBase;
            for (int i = entryIdx + 1; i < entryCount; i++)
            {
                if (readTag(secB, secBOff, i) == TAG_INLINE_LIST)
                {
                    nextSlot = readSlot(secB, slotsBase + i * width, width);
                    break;
                }
            }
            return copyInlineEntry(secB, secBOff, poolBase, slot, nextSlot, secBEnd, fullSecBEnd,
                                   entryCount, flags, entryIdx, hasFreqs, maxInlineRows, filePath);
        }
        if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot, filePath);
            return readExternalEntrySnapshot(secB, extTableBase + slot * EXT_ENTRY_BYTES, hasFreqs, filePath);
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
        return readDocFreq(secB, secBOff, secBLen, entryCount, flags, entryIdx, V10PostingsWriter.MAX_INLINE_ROWS, filePath);
    }

    public static int readDocFreq(ByteBuffer secB,
                                  int secBOff,
                                  int secBLen,
                                  int entryCount,
                                  int flags,
                                  int entryIdx,
                                  int maxInlineRows,
                                  String filePath) throws CorruptIndexException
    {
        if (maxInlineRows < 0 || maxInlineRows > V10PostingsWriter.MAX_INLINE_ROWS)
            throw new IllegalArgumentException("Invalid maxInlineRows: " + maxInlineRows);
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds", filePath);
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
            return 1;

        int secBEnd = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath);
        int baseLen = secBEnd - secBOff;
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;
        int tagBytes = packedTagBytes(entryCount);

        if ((flags & FLAG_SPLIT_SLOTS) != 0)
        {
            if ((long) tagBytes + 7L > baseLen)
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
            if (tag == TAG_SINGLETON_FREQ1)
                return 1;
            int rank = countTagBefore(secB, secBOff, entryIdx, tag);
            if (tag == TAG_INLINE_LIST)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int poolBase = (int) poolBaseL;
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid inline slot " + slot, filePath);
                int raw = V10PageCursor.readVInt(secB, poolBase + slot, secBEnd, filePath);
                int count = hasFreqs ? (raw >>> 1) : raw;
                if (count < 1 || count > maxInlineRows)
                    throw new CorruptIndexException("Invalid inline count " + count, filePath);
                return count;
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                int docFreq = secB.getInt((int) extBaseL + rank * EXT_ENTRY_BYTES + 2 * Long.BYTES) & EXT_COUNT_MASK;
                if (docFreq <= 0)
                    throw new CorruptIndexException("Invalid Section B external docFreq " + docFreq, filePath);
                return docFreq;
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > baseLen)
            throw new CorruptIndexException("Truncated Section B mixed header", filePath);

        int slotsBase = secBOff + tagBytes;
        int extCountOff = slotsBase + entryCount * width;
        int extCount = secB.getInt(extCountOff);
        int extTableBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * EXT_ENTRY_BYTES > secBEnd - extTableBase)
            throw new CorruptIndexException("Invalid Section B external posting count " + extCount, filePath);

        int tag = readTag(secB, secBOff, entryIdx);
        if (tag == TAG_SINGLETON_FREQ1)
            return 1;
        int slot = readSlot(secB, slotsBase + entryIdx * width, width);
        if (tag == TAG_INLINE_LIST)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid inline slot " + slot, filePath);
            int raw = V10PageCursor.readVInt(secB, poolBase + slot, secBEnd, filePath);
            int count = hasFreqs ? (raw >>> 1) : raw;
            if (count < 1 || count > maxInlineRows)
                throw new CorruptIndexException("Invalid inline count " + count, filePath);
            return count;
        }
        if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid external slot " + slot, filePath);
            int docFreq = secB.getInt(extTableBase + slot * EXT_ENTRY_BYTES + 2 * Long.BYTES) & EXT_COUNT_MASK;
            if (docFreq <= 0)
                throw new CorruptIndexException("Invalid Section B external docFreq " + docFreq, filePath);
            return docFreq;
        }
        throw new CorruptIndexException("Unknown Section B posting tag " + tag, filePath);
    }

    private static Entry readExternalEntrySnapshot(ByteBuffer secB, int extOff, boolean hasFreqs, String filePath) throws CorruptIndexException
    {
        long blocksStart = secB.getLong(extOff);
        long footerOffset = secB.getLong(extOff + Long.BYTES);
        int rawTotalCount = secB.getInt(extOff + 2 * Long.BYTES);
        int dirLen = secB.getInt(extOff + 2 * Long.BYTES + Integer.BYTES);
        boolean extHasPositions = (rawTotalCount & EXT_FLAG_HAS_POSITIONS) != 0;
        int totalCount = rawTotalCount & EXT_COUNT_MASK;
        if (blocksStart < 0L || footerOffset < blocksStart || dirLen < 0 || dirLen > Long.MAX_VALUE - footerOffset || totalCount <= 0)
            throw new CorruptIndexException("Invalid external posting descriptor: start=" + blocksStart
                                            + ", footer=" + footerOffset + ", dirLen=" + dirLen + ", count=" + totalCount, filePath);
        return Entry.external(totalCount, blocksStart, footerOffset, dirLen, hasFreqs, extHasPositions);
    }

    private static Entry copyInlineEntry(ByteBuffer secB,
                                         int secBOff,
                                         int poolBase,
                                         int slot,
                                         int nextSlot,
                                         int secBEnd,
                                         int fullSecBEnd,
                                         int entryCount,
                                         int flags,
                                         int entryIdx,
                                         boolean hasFreqs,
                                         int maxInlineRows,
                                         String filePath) throws CorruptIndexException
    {
        int poolLen = secBEnd - poolBase;
        if (slot < 0 || nextSlot <= slot || nextSlot > poolLen)
            throw new CorruptIndexException("Invalid Section B inline list range [" + slot + ", " + nextSlot + ')', filePath);
        int len = nextSlot - slot;
        int raw = V10PageCursor.readVInt(secB, poolBase + slot, poolBase + nextSlot, filePath);
        int count = hasFreqs ? (raw >>> 1) : raw;
        if (count < 1 || count > maxInlineRows)
            throw new CorruptIndexException("Invalid Section B inline list count " + count, filePath);
        byte[] copy = new byte[len];
        FastByteOperations.copy(secB, poolBase + slot, copy, 0, len);
        if (hasLeafPositionBit(secB, secBEnd, fullSecBEnd, entryCount, flags, entryIdx, filePath))
        {
            long[] posInfo = new long[2];
            extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                     TAG_INLINE_LIST, posInfo, filePath);
            return Entry.inlineWithExternalPositions(count, copy, posInfo[0], (int) posInfo[1]);
        }
        return Entry.inline(count, copy, hasFreqs);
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
        return readPostingAt(secB, secBOff, secBLen, entryCount, flags, entryIdx,
                             readFrequencies, readPositions, postingsFile, null, null, listener, filePath, false);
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
                                            @Nullable FileHandle positionsFile,
                                            @Nullable String expectedPositionsPath,
                                            @Nullable QueryEventListener.PostingListEventListener listener,
                                            String filePath) throws IOException
    {
        return readPostingAt(secB, secBOff, secBLen, entryCount, flags, entryIdx,
                             readFrequencies, readPositions, postingsFile, positionsFile, expectedPositionsPath,
                             listener, filePath, false);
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
                                            @Nullable FileHandle positionsFile,
                                            @Nullable String expectedPositionsPath,
                                            @Nullable QueryEventListener.PostingListEventListener listener,
                                            String filePath,
                                            boolean forScan) throws IOException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
            throw new CorruptIndexException("Invalid Section B bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount
                                            + ", secBLen=" + secBLen, filePath);

        int fullSecBEnd = secBOff + secBLen;
        int secBEnd = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath);
        int baseLen = secBEnd - secBOff;
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;

        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            int rowId;
            if ((flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0)
            {
                if (baseLen < Integer.BYTES + Byte.BYTES)
                    throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                int baseRow = secB.getInt(secBOff);
                int bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > baseLen)
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                rowId = readDeltaBitPacked(secB, secBOff + 5, secBEnd, baseRow, bw, entryIdx);
            }
            else
            {
                int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
                if ((long) entryCount * width > baseLen)
                    throw new CorruptIndexException("Truncated Section B singleton table for " + entryCount + " entries", filePath);
                rowId = readSlot(secB, secBOff + entryIdx * width, width);
            }
            if (readPositions)
            {
                long[] posInfo = new long[2];
                extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                         TAG_SINGLETON_FREQ1, posInfo, filePath);
                return V10PostingList.singletonWithPosition(rowId, (int) posInfo[0], listener, filePath);
            }
            return V10PostingList.singleton(rowId, listener);
        }

        int tagBytes = packedTagBytes(entryCount);
        if ((flags & FLAG_SPLIT_SLOTS) != 0)
        {
            if ((long) tagBytes + 7L > baseLen)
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
                if (rank >= singCnt)
                    throw new CorruptIndexException("Singleton rank out of bounds: " + rank, filePath);
                int rowId = readSlot(secB, singBase + rank * singW, singW);
                if (readPositions)
                {
                    long[] posInfo = new long[2];
                    extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                             TAG_SINGLETON_FREQ1, posInfo, filePath);
                    return V10PostingList.singletonWithPosition(rowId, (int) posInfo[0], listener, filePath);
                }
                return V10PostingList.singleton(rowId, listener);
            }
            if (tag == TAG_INLINE_LIST)
            {
                if (rank >= inlCnt)
                    throw new CorruptIndexException("Inline rank out of bounds: " + rank, filePath);
                int slot = readSlot(secB, (int) inlBaseL + rank * inlW, inlW);
                int poolBase = (int) poolBaseL;
                if (slot < 0 || slot >= secBEnd - poolBase)
                    throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
                if (readPositions)
                {
                    long[] posInfo = new long[2];
                    extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                             TAG_INLINE_LIST, posInfo, filePath);
                    return V10PostingList.decodeInlineListWithExternalPositions(secB, poolBase + slot, secBEnd, hasFreqs,
                                                                                positionsFile, expectedPositionsPath,
                                                                                posInfo[0], (int) posInfo[1], forScan,
                                                                                listener, filePath);
                }
                return V10PostingList.decodeInlineList(secB, poolBase + slot, secBEnd, hasFreqs,
                                                       readFrequencies, listener, filePath);
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (rank >= extCnt)
                    throw new CorruptIndexException("External rank out of bounds: " + rank, filePath);
                int extOff = (int) extBaseL + rank * EXT_ENTRY_BYTES;
                return openExternalEntry(secB, extOff, hasFreqs, readFrequencies, readPositions,
                                         postingsFile, positionsFile, expectedPositionsPath, forScan, listener, filePath);
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > baseLen)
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
            {
                long[] posInfo = new long[2];
                extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                         TAG_SINGLETON_FREQ1, posInfo, filePath);
                return V10PostingList.singletonWithPosition(slot, (int) posInfo[0], listener, filePath);
            }
            return V10PostingList.singleton(slot, listener);
        }

        if (tag == TAG_INLINE_LIST)
        {
            int poolBase = extTableBase + extCount * EXT_ENTRY_BYTES;
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B inline list slot " + slot, filePath);
            if (readPositions)
            {
                long[] posInfo = new long[2];
                extractLeafPositionEntry(secB, secBOff, secBEnd, fullSecBEnd, entryCount, flags, entryIdx,
                                         TAG_INLINE_LIST, posInfo, filePath);
                return V10PostingList.decodeInlineListWithExternalPositions(secB, poolBase + slot, secBEnd, hasFreqs,
                                                                            positionsFile, expectedPositionsPath,
                                                                            posInfo[0], (int) posInfo[1], forScan,
                                                                            listener, filePath);
            }
            return V10PostingList.decodeInlineList(secB, poolBase + slot, secBEnd, hasFreqs,
                                                   readFrequencies, listener, filePath);
        }

        if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, filePath);
            int extOff = extTableBase + slot * EXT_ENTRY_BYTES;
            return openExternalEntry(secB, extOff, hasFreqs, readFrequencies, readPositions,
                                     postingsFile, positionsFile, expectedPositionsPath, forScan, listener, filePath);
        }

        throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
    }

    private static V10PostingList openExternalEntry(ByteBuffer secB,
                                                    int extOff,
                                                    boolean hasFreqs,
                                                    boolean readFrequencies,
                                                    boolean readPositions,
                                                    FileHandle postingsFile,
                                                    @Nullable FileHandle positionsFile,
                                                    @Nullable String expectedPositionsPath,
                                                    boolean forScan,
                                                    @Nullable QueryEventListener.PostingListEventListener listener,
                                                    String filePath) throws IOException
    {
        long blocksStart = secB.getLong(extOff);
        long footerOffset = secB.getLong(extOff + Long.BYTES);
        int rawTotalCount = secB.getInt(extOff + 2 * Long.BYTES);
        int dirLen = secB.getInt(extOff + 2 * Long.BYTES + Integer.BYTES);
        if (dirLen < 0)
            throw new CorruptIndexException("Negative external posting directory length " + dirLen, filePath);
        boolean extHasPositions = (rawTotalCount & EXT_FLAG_HAS_POSITIONS) != 0;
        int totalCount = rawTotalCount & EXT_COUNT_MASK;
        if (readPositions && !extHasPositions)
            throw new CorruptIndexException("Missing token positions on external posting list", filePath);
        return V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath, blocksStart, footerOffset, totalCount, dirLen,
                                           hasFreqs, extHasPositions, readFrequencies || readPositions, forScan, listener);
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

        int secBEnd = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath);
        int baseLen = secBEnd - secBOff;
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            if ((flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0)
            {
                if (baseLen < Integer.BYTES + Byte.BYTES)
                    throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                int baseRow = secB.getInt(secBOff);
                int bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > baseLen)
                    throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                int dataOff = secBOff + 5;
                for (int i = fromIdx; i < toIdx; i++)
                    collector.addRowId(readDeltaBitPacked(secB, dataOff, secBEnd, baseRow, bw, i));
                return;
            }
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > baseLen)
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
            if ((long) tagBytes + 7L > baseLen)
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
                    int rawTotalCount = secB.getInt(extOff + 2 * Long.BYTES);
                    int dirLen = secB.getInt(extOff + 2 * Long.BYTES + Integer.BYTES);
                    if (dirLen < 0)
                        throw new CorruptIndexException("Negative external posting directory length " + dirLen, filePath);
                    collector.addExternalList(secB.getLong(extOff),
                                              secB.getLong(extOff + Long.BYTES),
                                              rawTotalCount & EXT_COUNT_MASK,
                                              dirLen,
                                              hasFreqs,
                                              (rawTotalCount & EXT_FLAG_HAS_POSITIONS) != 0);
                }
                else
                {
                    throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + i, filePath);
                }
            }
            return;
        }

        int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
        if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > baseLen)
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
                int rawTotalCount = secB.getInt(extOff + 2 * Long.BYTES);
                int dirLen = secB.getInt(extOff + 2 * Long.BYTES + Integer.BYTES);
                if (dirLen < 0)
                    throw new CorruptIndexException("Negative external posting directory length " + dirLen, filePath);
                collector.addExternalList(secB.getLong(extOff),
                                          secB.getLong(extOff + Long.BYTES),
                                          rawTotalCount & EXT_COUNT_MASK,
                                          dirLen,
                                          hasFreqs,
                                          (rawTotalCount & EXT_FLAG_HAS_POSITIONS) != 0);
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
        public int dirLen;
        public boolean hasPositions;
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
            {
                if (totalCount <= 0)
                    throw new CorruptIndexException("Invalid Section B external docFreq " + totalCount, filePath);
                return totalCount;
            }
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
                collector.addExternalList(blocksStart, footerOffset, totalCount, dirLen, hasFrequencies, hasPositions);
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
        private int fullSecBEnd;
        private int flags;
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

        private boolean leafPosDecoded;
        private long[] leafPosStart;
        private int[] leafPosLen;
        private final EntryDescriptor scratchEntry = new EntryDescriptor();

        public void clear()
        {
            this.secB = null;
            this.filePath = null;
            this.leafPosDecoded = false;
            this.scratchEntry.clear();
        }

        public void reset(ByteBuffer secB, int secBOff, int secBLen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if (entryCount <= 0 || secBOff < 0 || secBLen < 0 || secBLen > secB.limit() - secBOff)
                throw new CorruptIndexException("Invalid Section B bounds: entryCount=" + entryCount + ", secBLen=" + secBLen, filePath);
            this.secB = secB;
            this.secBOff = secBOff;
            this.fullSecBEnd = secBOff + secBLen;
            this.flags = flags;
            this.secBEnd = baseSectionBEnd(secB, secBOff, secBLen, flags, filePath);
            int baseLen = this.secBEnd - secBOff;
            this.entryCount = entryCount;
            this.hasFrequencies = (flags & FLAG_HAS_FREQUENCIES) != 0;
            this.allSingletons = (flags & FLAG_ALL_SINGLETONS) != 0;
            this.deltaBitPacked = (flags & FLAG_ROW_ID_DELTA_BITPACKED) != 0;
            this.splitSlots = (flags & FLAG_SPLIT_SLOTS) != 0;
            this.lastSplitIdx = -1;
            this.nextSingRank = 0;
            this.nextInlRank = 0;
            this.nextExtRank = 0;
            this.leafPosDecoded = false;
            this.filePath = filePath;

            if (allSingletons)
            {
                if (deltaBitPacked)
                {
                    if (baseLen < Integer.BYTES + Byte.BYTES)
                        throw new CorruptIndexException("Truncated Section B delta bit-packed header", filePath);
                    this.baseRow = secB.getInt(secBOff);
                    this.bw = secB.get(secBOff + Integer.BYTES) & 0xFF;
                    if (bw > 31 || deltaBitPackedBytes(entryCount, bw) > baseLen)
                        throw new CorruptIndexException("Invalid Section B delta bit-packed layout (bw=" + bw + ", entries=" + entryCount + ')', filePath);
                }
                else
                {
                    this.width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
                    if ((long) entryCount * width > baseLen)
                        throw new CorruptIndexException("Truncated Section B singleton table for " + entryCount + " entries", filePath);
                }
                return;
            }

            int tagBytes = packedTagBytes(entryCount);
            if (splitSlots)
            {
                if ((long) tagBytes + 7L > baseLen)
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
            if ((long) tagBytes + (long) entryCount * width + Integer.BYTES > baseLen)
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
            out.hasPositions = false;
            out.dirLen = 0;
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
                    populateExternalEntry(secB, extOff, out, filePath);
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
                populateExternalEntry(secB, extOff, out, filePath);
                return;
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
        }

        /**
         * Opens the {@link PostingList} for {@code entryIdx} using this cursor's parsed leaf header,
         * one-pass cached leaf-position trailer, and optional shared postings/positions cursors.
         */
        public PostingList openPostingAt(int entryIdx,
                                         boolean readFrequencies,
                                         boolean readPositions,
                                         FileHandle postingsFile,
                                         @Nullable V10PageCursor sharedPostingsCursor,
                                         @Nullable FileHandle positionsFile,
                                         @Nullable V10PageCursor sharedInlinePositionsCursor,
                                         @Nullable V10PageCursor sharedExtPositionsCursor,
                                         @Nullable String expectedPositionsPath,
                                         @Nullable QueryEventListener.PostingListEventListener listener,
                                         boolean forScan) throws IOException
        {
            readEntry(entryIdx, scratchEntry);
            int tag = scratchEntry.tag;
            if (tag == TAG_SINGLETON_FREQ1)
            {
                if (readPositions)
                {
                    ensureLeafPositionsDecoded();
                    if (leafPosLen[entryIdx] != -1)
                        throw new CorruptIndexException("Missing leaf token positions for entry " + entryIdx, filePath);
                    return V10PostingList.singletonWithPosition(scratchEntry.singletonRowId, (int) leafPosStart[entryIdx], listener, filePath);
                }
                return V10PostingList.singleton(scratchEntry.singletonRowId, listener);
            }
            if (tag == TAG_INLINE_LIST)
            {
                if (readPositions)
                {
                    ensureLeafPositionsDecoded();
                    int posLen = leafPosLen[entryIdx];
                    if (posLen <= 0)
                        throw new CorruptIndexException("Missing leaf token positions for entry " + entryIdx, filePath);
                    return V10PostingList.decodeInlineListWithExternalPositions(secB, scratchEntry.inlineOffset, scratchEntry.inlineLimit,
                                                                                hasFrequencies, positionsFile, sharedInlinePositionsCursor,
                                                                                expectedPositionsPath, leafPosStart[entryIdx], posLen,
                                                                                forScan, listener, filePath);
                }
                return V10PostingList.decodeInlineList(secB, scratchEntry.inlineOffset, scratchEntry.inlineLimit,
                                                       hasFrequencies, readFrequencies, listener, filePath);
            }
            if (tag == TAG_EXTERNAL_LIST)
            {
                if (readPositions && !scratchEntry.hasPositions)
                    throw new CorruptIndexException("Missing token positions on external posting list", filePath);
                if (sharedPostingsCursor != null && listener == null)
                {
                    String posPath = readPositions ? expectedPositionsPath : null;
                    return V10PostingList.openExternal(sharedPostingsCursor,
                                                       readPositions ? sharedExtPositionsCursor : null,
                                                       posPath,
                                                       scratchEntry.blocksStart,
                                                       scratchEntry.footerOffset,
                                                       scratchEntry.totalCount,
                                                       scratchEntry.dirLen,
                                                       hasFrequencies,
                                                       scratchEntry.hasPositions,
                                                       readFrequencies || readPositions);
                }
                return V10PostingList.openExternal(postingsFile, positionsFile, expectedPositionsPath,
                                                   scratchEntry.blocksStart, scratchEntry.footerOffset,
                                                   scratchEntry.totalCount, scratchEntry.dirLen,
                                                   hasFrequencies, scratchEntry.hasPositions,
                                                   readFrequencies || readPositions, forScan, listener);
            }
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, filePath);
        }

        private void ensureLeafPositionsDecoded() throws CorruptIndexException
        {
            if (leafPosDecoded)
                return;
            if (leafPosStart == null || leafPosStart.length < entryCount)
            {
                int cap = Math.max(entryCount, 128);
                leafPosStart = new long[cap];
                leafPosLen = new int[cap];
            }
            Arrays.fill(leafPosLen, 0, entryCount, 0);

            if ((flags & FLAG_HAS_LEAF_POSITIONS) == 0)
            {
                leafPosDecoded = true;
                return;
            }

            int lenFieldBytes = (flags & FLAG_WIDE_BLOCK) != 0 ? Integer.BYTES : Short.BYTES;
            int posSectionEnd = fullSecBEnd - lenFieldBytes;
            int posSectionLen = posSectionEnd - secBEnd;
            int bitsetBytes = posBitsetBytes(entryCount);
            if (posSectionLen <= bitsetBytes)
                throw new CorruptIndexException("Truncated leaf positions section", filePath);

            int remBits = entryCount & 7;
            if (remBits != 0)
            {
                int lastByte = secB.get(secBEnd + bitsetBytes - 1) & 0xFF;
                if ((lastByte >>> remBits) != 0)
                    throw new CorruptIndexException("Invalid trailing bits in leaf positions bitset", filePath);
            }

            int p = secBEnd + bitsetBytes;
            long basePosStart = V10PageCursor.readVLong(secB, p, posSectionEnd, filePath);
            if (basePosStart < 0L)
                throw new CorruptIndexException("Negative leaf basePosStart: " + basePosStart, filePath);
            p += V10PageCursor.unsignedVIntSize(secB, p);

            long runningRel = 0L;
            boolean anyMulti = false;
            for (int b = 0; b < bitsetBytes; b++)
            {
                int bits = secB.get(secBEnd + b) & 0xFF;
                while (bits != 0)
                {
                    int bit = Integer.numberOfTrailingZeros(bits);
                    bits &= bits - 1;
                    int idx = (b << 3) + bit;
                    int tag = allSingletons ? TAG_SINGLETON_FREQ1 : readTag(secB, secBOff, idx);
                    if (tag == TAG_EXTERNAL_LIST)
                        throw new CorruptIndexException("External entry " + idx + " has leaf position bit set", filePath);
                    int val = V10PageCursor.readVInt(secB, p, posSectionEnd, filePath);
                    p += V10PageCursor.unsignedVIntSize(secB, p);
                    if (tag == TAG_SINGLETON_FREQ1)
                    {
                        leafPosStart[idx] = val;
                        leafPosLen[idx] = -1;
                    }
                    else if (tag == TAG_INLINE_LIST)
                    {
                        if (val <= 0)
                            throw new CorruptIndexException("Non-positive inline position length " + val + " at entry " + idx, filePath);
                        if (basePosStart > Long.MAX_VALUE - runningRel)
                            throw new CorruptIndexException("Leaf position offset overflow at entry " + idx, filePath);
                        anyMulti = true;
                        leafPosStart[idx] = basePosStart + runningRel;
                        leafPosLen[idx] = val;
                        if (runningRel > Long.MAX_VALUE - val)
                            throw new CorruptIndexException("Leaf position cumulative length overflow at entry " + idx, filePath);
                        runningRel += val;
                    }
                    else
                    {
                        throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + idx, filePath);
                    }
                }
            }
            if (p != posSectionEnd)
                throw new CorruptIndexException("Leaf positions trailer length mismatch: cursor=" + p + ", end=" + posSectionEnd, filePath);
            if (!anyMulti && basePosStart != 0L)
                throw new CorruptIndexException("Non-zero leaf basePosStart " + basePosStart + " with only freq-1 singletons", filePath);
            leafPosDecoded = true;
        }

        private static void populateExternalEntry(ByteBuffer secB, int extOff, EntryDescriptor out, String filePath) throws CorruptIndexException
        {
            out.blocksStart = secB.getLong(extOff);
            out.footerOffset = secB.getLong(extOff + Long.BYTES);
            int rawTotalCount = secB.getInt(extOff + 2 * Long.BYTES);
            int dirLen = secB.getInt(extOff + 2 * Long.BYTES + Integer.BYTES);
            if (dirLen < 0)
                throw new CorruptIndexException("Negative external posting directory length " + dirLen, filePath);
            out.totalCount = rawTotalCount & EXT_COUNT_MASK;
            out.hasPositions = (rawTotalCount & EXT_FLAG_HAS_POSITIONS) != 0;
            out.dirLen = dirLen;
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
        void addRowId(int rowId) throws CorruptIndexException;

        void addExternalList(long blocksStart, long footerOffset, int totalCount, int dirLen,
                             boolean hasFrequencies, boolean hasPositions);
    }
}
