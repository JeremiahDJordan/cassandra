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
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_ALL_SINGLETONS;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_HAS_FREQUENCIES;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_MASK;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.ROW_ID_WIDTH_SHIFT;

/**
 * Uncompressed Section B postings encoder and reader shared by string and numeric leaf blocks.
 */
public final class V10SectionB
{
    public static final byte TAG_SINGLETON_FREQ1 = 0;
    public static final byte TAG_SINGLETON_FREQ = 1;
    public static final byte TAG_INLINE_LIST = 2;
    public static final byte TAG_EXTERNAL_LIST = 3;

    public static final int SINGLETON_FREQ_ALL_ONE = 0;
    public static final int SINGLETON_FREQ_RAW_BYTE = 1;
    public static final int SINGLETON_FREQ_VINT = 2;

    private V10SectionB()
    {
    }

    /**
     * Reusable builder accumulating Section B postings for one leaf block.
     */
    public static final class Builder
    {
        private final boolean hasFrequencies;

        private byte[] tags = new byte[256];
        private int[] slots = new int[256];
        private int[] singletonFreqs = new int[256];
        private int[] singletonRowBackup = new int[256];
        private int count = 0;

        private boolean allSingletons = true;
        private int maxSingletonRowId = 0;

        private long[] extOffsets = new long[16];
        private int extCount = 0;

        private final DataOutputBuffer inlinePool = new DataOutputBuffer(1024);

        public Builder(boolean hasFrequencies)
        {
            this.hasFrequencies = hasFrequencies;
        }

        public void reset()
        {
            count = 0;
            allSingletons = true;
            maxSingletonRowId = 0;
            extCount = 0;
            inlinePool.clear();
        }

        public int count()
        {
            return count;
        }

        public int estimatedBytes()
        {
            if (allSingletons)
            {
                int w = rowIdWidth(maxSingletonRowId);
                return count * w + (hasFrequencies ? count + 1 : 0);
            }
            return count * (1 + Integer.BYTES) + Integer.BYTES + extCount * Long.BYTES + inlinePool.getLength();
        }

        public void addSingleton(int rowId, int freq) throws IOException
        {
            ensureEntryCapacity();
            if (rowId > maxSingletonRowId)
                maxSingletonRowId = rowId;

            if (!hasFrequencies || freq == 1)
            {
                tags[count] = TAG_SINGLETON_FREQ1;
                slots[count] = rowId;
                singletonFreqs[count] = 1;
            }
            else
            {
                tags[count] = TAG_SINGLETON_FREQ;
                slots[count] = inlinePool.getLength();
                V10PostingsWriter.encodeInlineSingletonWithFreq(inlinePool, rowId, freq);
                singletonFreqs[count] = freq;
                // Keep raw rowId accessible in singletonRowBackup if allSingletons stays true.
                storeSingletonRow(count, rowId);
            }
            count++;
        }

        private void storeSingletonRow(int idx, int rowId)
        {
            if (idx >= singletonRowBackup.length)
                singletonRowBackup = Arrays.copyOf(singletonRowBackup, Math.max(idx + 1, singletonRowBackup.length * 2));
            singletonRowBackup[idx] = rowId;
        }

        public void addInlineList(byte[] encoded, int encodedLen) throws IOException
        {
            ensureEntryCapacity();
            allSingletons = false;
            tags[count] = TAG_INLINE_LIST;
            slots[count] = inlinePool.getLength();
            inlinePool.write(encoded, 0, encodedLen);
            count++;
        }

        public void addExternalList(long postingsFileOffset)
        {
            ensureEntryCapacity();
            allSingletons = false;
            if (extCount == extOffsets.length)
                extOffsets = Arrays.copyOf(extOffsets, extCount * 2);
            tags[count] = TAG_EXTERNAL_LIST;
            slots[count] = extCount;
            extOffsets[extCount++] = postingsFileOffset;
            count++;
        }

        private void ensureEntryCapacity()
        {
            if (count == tags.length)
            {
                int next = count * 2;
                tags = Arrays.copyOf(tags, next);
                slots = Arrays.copyOf(slots, next);
                singletonFreqs = Arrays.copyOf(singletonFreqs, next);
            }
        }

        /**
         * Serializes Section B into {@code out} and returns the header flag bits to OR into the block header
         * ({@code FLAG_ALL_SINGLETONS}, {@code FLAG_HAS_FREQUENCIES}, and {@code rowIdWidthCode}).
         */
        public int writeTo(DataOutputBuffer out) throws IOException
        {
            int flags = hasFrequencies ? FLAG_HAS_FREQUENCIES : 0;
            if (allSingletons)
            {
                int width = rowIdWidth(maxSingletonRowId);
                flags |= FLAG_ALL_SINGLETONS | ((width - 1) << ROW_ID_WIDTH_SHIFT);
                for (int i = 0; i < count; i++)
                {
                    int rowId = tags[i] == TAG_SINGLETON_FREQ1 ? slots[i] : singletonRowBackup[i];
                    writeRowId(out, rowId, width);
                }
                if (hasFrequencies)
                {
                    boolean allOne = true;
                    int maxFreq = 1;
                    for (int i = 0; i < count; i++)
                    {
                        int f = singletonFreqs[i];
                        if (f != 1)
                            allOne = false;
                        if (f > maxFreq)
                            maxFreq = f;
                    }
                    if (allOne)
                    {
                        out.writeByte(SINGLETON_FREQ_ALL_ONE);
                    }
                    else if (maxFreq <= 255)
                    {
                        out.writeByte(SINGLETON_FREQ_RAW_BYTE);
                        for (int i = 0; i < count; i++)
                            out.writeByte(singletonFreqs[i]);
                    }
                    else
                    {
                        out.writeByte(SINGLETON_FREQ_VINT);
                        for (int i = 0; i < count; i++)
                            V10PostingsWriter.writeVInt(out, singletonFreqs[i]);
                    }
                }
            }
            else
            {
                out.write(tags, 0, count);
                for (int i = 0; i < count; i++)
                    V10PostingsWriter.writeIntLE(out, slots[i]);
                V10PostingsWriter.writeIntLE(out, extCount);
                for (int i = 0; i < extCount; i++)
                    V10PostingsWriter.writeLongLE(out, extOffsets[i]);
                int poolLen = inlinePool.getLength();
                if (poolLen > 0)
                    out.write(inlinePool.getData(), 0, poolLen);
            }
            return flags;
        }
    }

    public static int rowIdWidth(int maxRowId)
    {
        if (maxRowId <= 0xFF)
            return 1;
        if (maxRowId <= 0xFFFF)
            return 2;
        if (maxRowId <= 0xFFFFFF)
            return 3;
        return 4;
    }

    private static void writeRowId(DataOutputBuffer out, int rowId, int width) throws IOException
    {
        out.writeByte(rowId & 0xFF);
        if (width >= 2)
            out.writeByte((rowId >>> 8) & 0xFF);
        if (width >= 3)
            out.writeByte((rowId >>> 16) & 0xFF);
        if (width == 4)
            out.writeByte((rowId >>> 24) & 0xFF);
    }

    public static int readRowId(byte[] buf, int off, int width)
    {
        switch (width)
        {
            case 1:
                return buf[off] & 0xFF;
            case 2:
                return (buf[off] & 0xFF) | ((buf[off + 1] & 0xFF) << 8);
            case 3:
                return (buf[off] & 0xFF) | ((buf[off + 1] & 0xFF) << 8) | ((buf[off + 2] & 0xFF) << 16);
            default:
                return ScalarV10BlockKernels.getIntLE(buf, off);
        }
    }

    /**
     * Opens the {@link V10PostingList} for a single entry {@code entryIdx} in Section B.
     */
    public static V10PostingList readPostingAt(byte[] secB,
                                               int secBOff,
                                               int secBLen,
                                               int entryCount,
                                               int flags,
                                               int entryIdx,
                                               boolean readFrequencies,
                                               FileHandle postingsFile,
                                               @Nullable QueryEventListener.PostingListEventListener listener) throws IOException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBOff + secBLen > secB.length)
            throw new CorruptIndexException("Invalid Section B bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount + ", secBLen=" + secBLen, "TERMS_DATA");

        int secBEnd = secBOff + secBLen;
        boolean hasFreqs = (flags & FLAG_HAS_FREQUENCIES) != 0;
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            long rowsBytes = (long) entryCount * width;
            if (rowsBytes > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton rows: need " + rowsBytes + ", have " + secBLen, "TERMS_DATA");
            int rowId = readRowId(secB, secBOff + entryIdx * width, width);
            int freq = 1;
            if (hasFreqs && readFrequencies)
            {
                int fOff = secBOff + (int) rowsBytes;
                if (fOff >= secBEnd)
                    throw new CorruptIndexException("Truncated Section B singleton frequency mode", "TERMS_DATA");
                int fMode = secB[fOff++] & 0xFF;
                if (fMode == SINGLETON_FREQ_RAW_BYTE)
                {
                    if (secBEnd - fOff < entryCount)
                        throw new CorruptIndexException("Truncated Section B singleton raw frequencies", "TERMS_DATA");
                    freq = secB[fOff + entryIdx] & 0xFF;
                }
                else if (fMode == SINGLETON_FREQ_VINT)
                {
                    int p = fOff;
                    for (int i = 0; i < entryIdx; i++)
                        p += V10PostingList.vIntLengthChecked(secB, p, secBEnd);
                    freq = V10PostingList.readVIntChecked(secB, p, secBEnd);
                }
                else if (fMode != SINGLETON_FREQ_ALL_ONE)
                {
                    throw new CorruptIndexException("Unknown Section B singleton frequency mode: " + fMode, "TERMS_DATA");
                }
            }
            return V10PostingList.singleton(rowId, freq);
        }

        long headerMinBytes = (long) entryCount * 5L + Integer.BYTES;
        if (headerMinBytes > secBLen)
            throw new CorruptIndexException("Truncated Section B mixed header: need " + headerMinBytes + ", have " + secBLen, "TERMS_DATA");

        byte tag = secB[secBOff + entryIdx];
        int slotsBase = secBOff + entryCount;
        int slot = ScalarV10BlockKernels.getIntLE(secB, slotsBase + (entryIdx << 2));
        if (tag == TAG_SINGLETON_FREQ1)
            return V10PostingList.singleton(slot, 1);

        int extCountOff = slotsBase + (entryCount << 2);
        int extCount = ScalarV10BlockKernels.getIntLE(secB, extCountOff);
        int extOffsetsBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * Long.BYTES > secBEnd - extOffsetsBase)
            throw new CorruptIndexException("Invalid Section B external posting count: " + extCount, "TERMS_DATA");
        int poolBase = extOffsetsBase + (extCount << 3);

        if (tag == TAG_SINGLETON_FREQ)
        {
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B singleton freq slot " + slot, "TERMS_DATA");
            return V10PostingList.decodeInlineSingletonWithFreq(secB, poolBase + slot, secBEnd, readFrequencies);
        }

        if (tag == TAG_INLINE_LIST)
        {
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B inline list slot " + slot, "TERMS_DATA");
            return V10PostingList.decodeInlineList(secB, poolBase + slot, secBEnd, hasFreqs, readFrequencies);
        }

        if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, "TERMS_DATA");
            long extOff = getLongLE(secB, extOffsetsBase + (slot << 3));
            return V10PostingList.openExternal(postingsFile, extOff, readFrequencies, listener);
        }

        throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, "TERMS_DATA");
    }

    /**
     * Collects all inline row IDs and external posting file offsets for entries {@code [fromIdx, toIdx)} in Section B.
     * Used for zero-decompression interior range scans and boundary range slices.
     */
    public static void collectRange(byte[] secB,
                                    int secBOff,
                                    int secBLen,
                                    int entryCount,
                                    int flags,
                                    int fromIdx,
                                    int toIdx,
                                    RowCollector collector) throws IOException
    {
        if (fromIdx >= toIdx)
            return;
        if (entryCount <= 0 || fromIdx < 0 || toIdx > entryCount || secBOff < 0 || secBLen < 0 || secBOff + secBLen > secB.length)
            throw new CorruptIndexException("Invalid Section B range bounds: [" + fromIdx + ", " + toIdx + ") of " + entryCount, "TERMS_DATA");

        int secBEnd = secBOff + secBLen;
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton range", "TERMS_DATA");
            int p = secBOff + fromIdx * width;
            for (int i = fromIdx; i < toIdx; i++)
            {
                collector.addRowId(readRowId(secB, p, width));
                p += width;
            }
            return;
        }

        long headerMinBytes = (long) entryCount * 5L + Integer.BYTES;
        if (headerMinBytes > secBLen)
            throw new CorruptIndexException("Truncated Section B mixed header", "TERMS_DATA");

        int slotsBase = secBOff + entryCount;
        int extCountOff = slotsBase + (entryCount << 2);
        int extCount = ScalarV10BlockKernels.getIntLE(secB, extCountOff);
        int extOffsetsBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * Long.BYTES > secBEnd - extOffsetsBase)
            throw new CorruptIndexException("Invalid Section B external posting count: " + extCount, "TERMS_DATA");
        int poolBase = extOffsetsBase + (extCount << 3);

        for (int i = fromIdx; i < toIdx; i++)
        {
            collectSingleMixedEntry(secB, secBOff, secBEnd, slotsBase, extCount, extOffsetsBase, poolBase, i, collector);
        }
    }

    /**
     * Collects one specific entry {@code entryIdx} from Section B (used by automaton scans).
     */
    public static void collectEntry(byte[] secB,
                                    int secBOff,
                                    int secBLen,
                                    int entryCount,
                                    int flags,
                                    int entryIdx,
                                    RowCollector collector) throws IOException
    {
        if (entryCount <= 0 || entryIdx < 0 || entryIdx >= entryCount || secBOff < 0 || secBLen < 0 || secBOff + secBLen > secB.length)
            throw new CorruptIndexException("Invalid Section B entry bounds: entryIdx=" + entryIdx + ", entryCount=" + entryCount, "TERMS_DATA");

        int secBEnd = secBOff + secBLen;
        if ((flags & FLAG_ALL_SINGLETONS) != 0)
        {
            int width = ((flags >>> ROW_ID_WIDTH_SHIFT) & ROW_ID_WIDTH_MASK) + 1;
            if ((long) entryCount * width > secBLen)
                throw new CorruptIndexException("Truncated Section B singleton entry", "TERMS_DATA");
            collector.addRowId(readRowId(secB, secBOff + entryIdx * width, width));
            return;
        }

        long headerMinBytes = (long) entryCount * 5L + Integer.BYTES;
        if (headerMinBytes > secBLen)
            throw new CorruptIndexException("Truncated Section B mixed header", "TERMS_DATA");

        int slotsBase = secBOff + entryCount;
        int extCountOff = slotsBase + (entryCount << 2);
        int extCount = ScalarV10BlockKernels.getIntLE(secB, extCountOff);
        int extOffsetsBase = extCountOff + Integer.BYTES;
        if (extCount < 0 || (long) extCount * Long.BYTES > secBEnd - extOffsetsBase)
            throw new CorruptIndexException("Invalid Section B external posting count: " + extCount, "TERMS_DATA");
        int poolBase = extOffsetsBase + (extCount << 3);
        collectSingleMixedEntry(secB, secBOff, secBEnd, slotsBase, extCount, extOffsetsBase, poolBase, entryIdx, collector);
    }

    private static void collectSingleMixedEntry(byte[] secB,
                                                int secBOff,
                                                int secBEnd,
                                                int slotsBase,
                                                int extCount,
                                                int extOffsetsBase,
                                                int poolBase,
                                                int entryIdx,
                                                RowCollector collector) throws IOException
    {
        byte tag = secB[secBOff + entryIdx];
        int slot = ScalarV10BlockKernels.getIntLE(secB, slotsBase + (entryIdx << 2));
        if (tag == TAG_SINGLETON_FREQ1)
        {
            collector.addRowId(slot);
        }
        else if (tag == TAG_SINGLETON_FREQ)
        {
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B singleton freq slot " + slot, "TERMS_DATA");
            collector.addRowId(V10PostingList.readVIntChecked(secB, poolBase + slot, secBEnd));
        }
        else if (tag == TAG_INLINE_LIST)
        {
            if (slot < 0 || slot >= secBEnd - poolBase)
                throw new CorruptIndexException("Invalid Section B inline list slot " + slot, "TERMS_DATA");
            int p = poolBase + slot;
            int cnt = V10PostingList.readVIntChecked(secB, p, secBEnd);
            p += V10PostingList.vIntLengthChecked(secB, p, secBEnd);
            if (cnt < 1 || cnt > V10PostingsWriter.MAX_INLINE_BYTES)
                throw new CorruptIndexException("Invalid Section B inline list count " + cnt, "TERMS_DATA");
            int cur = V10PostingList.readVIntChecked(secB, p, secBEnd);
            p += V10PostingList.vIntLengthChecked(secB, p, secBEnd);
            collector.addRowId(cur);
            for (int j = 1; j < cnt; j++)
            {
                int d = V10PostingList.readVIntChecked(secB, p, secBEnd);
                p += V10PostingList.vIntLengthChecked(secB, p, secBEnd);
                cur += d + 1;
                collector.addRowId(cur);
            }
        }
        else if (tag == TAG_EXTERNAL_LIST)
        {
            if (slot < 0 || slot >= extCount)
                throw new CorruptIndexException("Invalid Section B external slot " + slot + " for extCount " + extCount, "TERMS_DATA");
            collector.addExternalOffset(getLongLE(secB, extOffsetsBase + (slot << 3)));
        }
        else
        {
            throw new CorruptIndexException("Unknown Section B posting tag " + tag + " at entry " + entryIdx, "TERMS_DATA");
        }
    }

    public static long getLongLE(byte[] buf, int off)
    {
        long lo = ScalarV10BlockKernels.getIntLE(buf, off) & 0xFFFFFFFFL;
        long hi = ScalarV10BlockKernels.getIntLE(buf, off + 4) & 0xFFFFFFFFL;
        return lo | (hi << 32);
    }

    /**
     * Collects inline row IDs and external posting file offsets during range and automaton scans.
     */
    public interface RowCollector
    {
        void addRowId(int rowId);

        void addExternalOffset(long postingsFileOffset);
    }
}
