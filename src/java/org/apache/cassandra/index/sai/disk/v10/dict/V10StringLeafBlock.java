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
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_WIDE_SECTION_A;

/**
 * Prefix-compressed sorted string leaf block (Section A) with restart points every 16 entries,
 * shared-prefix skip during point lookups, shared-prefix DFA state stack for automaton scans,
 * and restart-bucket reverse decode for descending ORDER BY.
 */
public final class V10StringLeafBlock
{
    public static final int RESTART_INTERVAL = 16;

    private V10StringLeafBlock()
    {
    }

    public static final class Builder
    {
        private final DataOutputBuffer secA = new DataOutputBuffer(4096);
        private int[] restartOffsets = new int[32];
        private int restartCount = 0;
        private int entryCount = 0;

        private byte[] firstKey = new byte[64];
        private int firstKeyLen = 0;
        private byte[] prevKey = new byte[64];
        private int prevKeyLen = 0;

        public void reset()
        {
            secA.clear();
            restartCount = 0;
            entryCount = 0;
            firstKeyLen = 0;
            prevKeyLen = 0;
        }

        public int entryCount()
        {
            return entryCount;
        }

        public int estimatedSectionABytes()
        {
            int restartWidth = secA.getLength() > 0xFFFF ? Integer.BYTES : Short.BYTES;
            return secA.getLength() + restartCount * restartWidth + Short.BYTES;
        }

        public byte[] firstKey()
        {
            return firstKey;
        }

        public int firstKeyLen()
        {
            return firstKeyLen;
        }

        public byte[] lastKey()
        {
            return prevKey;
        }

        public int lastKeyLen()
        {
            return prevKeyLen;
        }

        public void addTerm(byte[] term, int termLen) throws IOException
        {
            int shared;
            if ((entryCount & (RESTART_INTERVAL - 1)) == 0)
            {
                if (restartCount == restartOffsets.length)
                    restartOffsets = Arrays.copyOf(restartOffsets, restartCount * 2);
                restartOffsets[restartCount++] = secA.getLength();
                shared = 0;
            }
            else
            {
                int lim = Math.min(prevKeyLen, termLen);
                shared = 0;
                while (shared < lim && prevKey[shared] == term[shared])
                    shared++;
            }

            int suffix = termLen - shared;
            int hi = Math.min(shared, 15);
            int lo = Math.min(suffix, 15);
            secA.writeByte((hi << 4) | lo);
            if (shared >= 15)
                V10PostingsWriter.writeVInt(secA, shared - 15);
            if (suffix >= 15)
                V10PostingsWriter.writeVInt(secA, suffix - 15);
            if (suffix > 0)
                secA.write(term, shared, suffix);

            if (entryCount == 0)
            {
                if (firstKey.length < termLen)
                    firstKey = new byte[Math.max(termLen, firstKey.length * 2)];
                System.arraycopy(term, 0, firstKey, 0, termLen);
                firstKeyLen = termLen;
            }
            if (prevKey.length < termLen)
                prevKey = new byte[Math.max(termLen, prevKey.length * 2)];
            System.arraycopy(term, 0, prevKey, 0, termLen);
            prevKeyLen = termLen;
            entryCount++;
        }

        /**
         * Appends the restart offset table to Section A and returns the header flag bits ({@code FLAG_WIDE_SECTION_A}
         * if offsets require 32 bits).
         */
        public int finishSectionA() throws IOException
        {
            int dataEnd = secA.getLength();
            boolean wide = dataEnd > 0xFFFF;
            if (wide)
            {
                for (int i = 0; i < restartCount; i++)
                    V10PostingsWriter.writeIntLE(secA, restartOffsets[i]);
            }
            else
            {
                for (int i = 0; i < restartCount; i++)
                    V10PostingsWriter.writeShortLE(secA, restartOffsets[i]);
            }
            V10PostingsWriter.writeShortLE(secA, restartCount);
            return wide ? FLAG_WIDE_SECTION_A : 0;
        }

        public byte[] secAData()
        {
            return secA.getData();
        }

        public int secALength()
        {
            return secA.getLength();
        }
    }

    /**
     * Exact match lookup using binary search on restart points plus shared-prefix skip inside the target bucket.
     *
     * @return entry index in {@code 0..entryCount-1}, or {@code -1} if absent
     */
    public static int findExact(byte[] secA, int secAOff, int secALen, int entryCount, int flags,
                                byte[] target, int targetOff, int targetLen) throws CorruptIndexException
    {
        if (entryCount == 0)
            return -1;

        boolean wide = (flags & FLAG_WIDE_SECTION_A) != 0;
        int numRestarts = validateRestarts(secA, secAOff, secALen, entryCount, wide);
        int restartsBase = secAOff + secALen - 2 - (numRestarts << (wide ? 2 : 1));
        int dataLimit = restartsBase - secAOff;

        // Binary search restart keys (which always have shared == 0).
        int lo = 0;
        int hi = numRestarts - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            int pos = secAOff + readRestartOffset(secA, restartsBase, mid, wide, dataLimit);
            int header = secA[pos++] & 0xFF;
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, "TERMS_DATA");
            int cmp = compareUnsigned(secA, pos, suffixLen, target, targetOff, targetLen);
            if (cmp == 0)
                return mid * RESTART_INTERVAL;
            if (cmp < 0)
                lo = mid + 1;
            else
                hi = mid - 1;
        }

        int bucket = hi;
        if (bucket < 0)
            return -1;

        int entryIdx = bucket * RESTART_INTERVAL;
        int bucketEnd = Math.min(entryIdx + RESTART_INTERVAL, entryCount);
        int pos = secAOff + readRestartOffset(secA, restartsBase, bucket, wide, dataLimit);

        // Compute the LCP of the bucket's first entry (already known < target) with target.
        int header = secA[pos++] & 0xFF;
        int suffixLen = header & 0x0F;
        if (suffixLen == 15)
        {
            suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
            pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
        }
        if (suffixLen < 0 || suffixLen > restartsBase - pos)
            throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, "TERMS_DATA");
        int matched = commonPrefix(secA, pos, suffixLen, target, targetOff, targetLen);
        pos += suffixLen;
        entryIdx++;

        // Linear scan remaining entries in bucket using shared-prefix skip.
        while (entryIdx < bucketEnd)
        {
            if (pos >= restartsBase)
                throw new CorruptIndexException("Truncated string leaf bucket", "TERMS_DATA");
            header = secA[pos++] & 0xFF;
            int shared = header >>> 4;
            suffixLen = header & 0x0F;
            if (shared == 15)
            {
                shared = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (shared < 0 || suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", "TERMS_DATA");

            if (shared > matched)
            {
                // Previous entry was < target at byte 'matched'; sharing more bytes means this entry is also < target.
                pos += suffixLen;
                entryIdx++;
                continue;
            }
            if (shared < matched)
            {
                // This entry diverges earlier than 'matched'; since entries are sorted, it is strictly > target.
                return -1;
            }

            // When shared == matched, compare the suffix directly against target[matched..targetLen).
            int targetRem = targetLen - matched;
            int minRem = Math.min(suffixLen, targetRem);
            int k = 0;
            while (k < minRem && secA[pos + k] == target[targetOff + matched + k])
                k++;

            if (k == minRem)
            {
                if (suffixLen == targetRem)
                    return entryIdx;
                if (suffixLen > targetRem)
                    return -1;
                matched += k;
            }
            else
            {
                int a = secA[pos + k] & 0xFF;
                int b = target[targetOff + matched + k] & 0xFF;
                if (a > b)
                    return -1;
                matched += k;
            }

            pos += suffixLen;
            entryIdx++;
        }
        return -1;
    }

    /**
     * Finds the first entry index in {@code 0..entryCount} whose term is {@code >= target} (if {@code inclusive})
     * or {@code > target} (if {@code !inclusive}).
     */
    public static int findLowerBound(byte[] secA, int secAOff, int secALen, int entryCount, int flags,
                                     byte[] target, int targetOff, int targetLen, boolean inclusive) throws CorruptIndexException
    {
        if (entryCount == 0)
            return 0;

        boolean wide = (flags & FLAG_WIDE_SECTION_A) != 0;
        int numRestarts = validateRestarts(secA, secAOff, secALen, entryCount, wide);
        int restartsBase = secAOff + secALen - 2 - (numRestarts << (wide ? 2 : 1));
        int dataLimit = restartsBase - secAOff;

        int lo = 0;
        int hi = numRestarts - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            int pos = secAOff + readRestartOffset(secA, restartsBase, mid, wide, dataLimit);
            int header = secA[pos++] & 0xFF;
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, "TERMS_DATA");
            int cmp = compareUnsigned(secA, pos, suffixLen, target, targetOff, targetLen);
            if (cmp < 0 || (cmp == 0 && !inclusive))
                lo = mid + 1;
            else
                hi = mid - 1;
        }

        int bucket = hi;
        if (bucket < 0)
            return 0;

        int entryIdx = bucket * RESTART_INTERVAL;
        int bucketEnd = Math.min(entryIdx + RESTART_INTERVAL, entryCount);
        int pos = secAOff + readRestartOffset(secA, restartsBase, bucket, wide, dataLimit);

        // Decode restart entry and scan forward until entry >= (or >) target.
        byte[] keyBuf = new byte[Math.max(64, targetLen)];
        int keyLen = 0;
        while (entryIdx < bucketEnd)
        {
            if (pos >= restartsBase)
                throw new CorruptIndexException("Truncated string leaf bucket", "TERMS_DATA");
            int header = secA[pos++] & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                shared = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (shared < 0 || shared > keyLen || suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", "TERMS_DATA");
            keyLen = shared + suffixLen;
            if (keyBuf.length < keyLen)
                keyBuf = Arrays.copyOf(keyBuf, Math.max(keyLen, keyBuf.length * 2));
            if (suffixLen > 0)
                System.arraycopy(secA, pos, keyBuf, shared, suffixLen);
            pos += suffixLen;

            int cmp = compareUnsigned(keyBuf, 0, keyLen, target, targetOff, targetLen);
            if (cmp > 0 || (cmp == 0 && inclusive))
                return entryIdx;
            entryIdx++;
        }
        return bucketEnd;
    }

    /**
     * Finds the exclusive upper entry index in {@code 0..entryCount} of entries {@code <= target} (if {@code inclusive})
     * or {@code < target} (if {@code !inclusive}).
     */
    public static int findUpperBound(byte[] secA, int secAOff, int secALen, int entryCount, int flags,
                                     byte[] target, int targetOff, int targetLen, boolean inclusive) throws CorruptIndexException
    {
        return findLowerBound(secA, secAOff, secALen, entryCount, flags, target, targetOff, targetLen, !inclusive);
    }

    /**
     * Scans entries in {@code [fromIdx, toIdx)} against a {@link CompiledAutomaton} using a shared-prefix DFA
     * state stack when {@code automaton.type == NORMAL}, invoking {@code matchConsumer} with each matching entry index.
     */
    public static void scanAutomaton(byte[] secA, int secAOff, int secALen, int entryCount, int flags,
                                     int fromIdx, int toIdx,
                                     CompiledAutomaton automaton,
                                     IntConsumer matchConsumer) throws CorruptIndexException
    {
        if (fromIdx >= toIdx)
            return;

        if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
            return;
        if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL)
        {
            for (int i = fromIdx; i < toIdx; i++)
                matchConsumer.accept(i);
            return;
        }
        if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE)
        {
            byte[] single = automaton.term.bytes;
            int idx = findExact(secA, secAOff, secALen, entryCount, flags, single, automaton.term.offset, automaton.term.length);
            if (idx >= fromIdx && idx < toIdx)
                matchConsumer.accept(idx);
            return;
        }

        // Run a shared-prefix DFA state stack over compressed entries for NORMAL automata.
        ByteRunAutomaton dfa = automaton.runAutomaton;
        boolean wide = (flags & FLAG_WIDE_SECTION_A) != 0;
        int numRestarts = validateRestarts(secA, secAOff, secALen, entryCount, wide);
        int restartsBase = secAOff + secALen - 2 - (numRestarts << (wide ? 2 : 1));
        int dataLimit = restartsBase - secAOff;

        int startBucket = fromIdx / RESTART_INTERVAL;
        int entryIdx = startBucket * RESTART_INTERVAL;
        int pos = secAOff + readRestartOffset(secA, restartsBase, startBucket, wide, dataLimit);

        int[] stateStack = new int[256];
        stateStack[0] = 0; // ByteRunAutomaton initial state is always 0
        int prevLen = 0;

        while (entryIdx < toIdx)
        {
            if (pos >= restartsBase)
                throw new CorruptIndexException("Truncated string leaf bucket", "TERMS_DATA");
            int header = secA[pos++] & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                shared = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (shared < 0 || shared > prevLen || suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", "TERMS_DATA");

            int totalLen = shared + suffixLen;
            prevLen = totalLen;
            if (stateStack.length <= totalLen)
                stateStack = Arrays.copyOf(stateStack, Math.max(totalLen + 1, stateStack.length * 2));

            int state = stateStack[shared];
            int p = pos;
            for (int j = 0; j < suffixLen; j++)
            {
                if (state != -1)
                    state = dfa.step(state, secA[p + j] & 0xFF);
                stateStack[shared + 1 + j] = state;
            }
            pos += suffixLen;

            if (entryIdx >= fromIdx && state != -1 && dfa.isAccept(state))
                matchConsumer.accept(entryIdx);
            entryIdx++;
        }
    }

    /**
     * Decodes all terms in {@code [fromIdx, toIdx)} into {@code outTerms[0 .. toIdx - fromIdx)}.
     */
    public static byte[][] decodeRangeTerms(byte[] secA, int secAOff, int secALen, int entryCount, int flags,
                                            int fromIdx, int toIdx) throws CorruptIndexException
    {
        int count = Math.max(0, toIdx - fromIdx);
        byte[][] result = new byte[count][];
        if (count == 0)
            return result;

        boolean wide = (flags & FLAG_WIDE_SECTION_A) != 0;
        int numRestarts = validateRestarts(secA, secAOff, secALen, entryCount, wide);
        int restartsBase = secAOff + secALen - 2 - (numRestarts << (wide ? 2 : 1));
        int dataLimit = restartsBase - secAOff;

        int startBucket = fromIdx / RESTART_INTERVAL;
        int entryIdx = startBucket * RESTART_INTERVAL;
        int pos = secAOff + readRestartOffset(secA, restartsBase, startBucket, wide, dataLimit);

        byte[] keyBuf = new byte[128];
        int prevLen = 0;
        while (entryIdx < toIdx)
        {
            if (pos >= restartsBase)
                throw new CorruptIndexException("Truncated string leaf bucket", "TERMS_DATA");
            int header = secA[pos++] & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                shared = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (suffixLen == 15)
            {
                suffixLen = 15 + V10PostingList.readVIntChecked(secA, pos, restartsBase);
                pos += V10PostingList.vIntLengthChecked(secA, pos, restartsBase);
            }
            if (shared < 0 || shared > prevLen || suffixLen < 0 || suffixLen > restartsBase - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", "TERMS_DATA");
            int totalLen = shared + suffixLen;
            prevLen = totalLen;
            if (keyBuf.length < totalLen)
                keyBuf = Arrays.copyOf(keyBuf, Math.max(totalLen, keyBuf.length * 2));
            if (suffixLen > 0)
                System.arraycopy(secA, pos, keyBuf, shared, suffixLen);
            pos += suffixLen;

            if (entryIdx >= fromIdx)
                result[entryIdx - fromIdx] = Arrays.copyOf(keyBuf, totalLen);
            entryIdx++;
        }
        return result;
    }

    public static boolean matchesPattern(@Nullable CompiledAutomaton automaton, byte[] term)
    {
        return automaton == null || LikePatterns.accepts(automaton, term);
    }

    private static int validateRestarts(byte[] secA, int secAOff, int secALen, int entryCount, boolean wide) throws CorruptIndexException
    {
        if (entryCount <= 0 || secAOff < 0 || secALen < 2 || secAOff + secALen > secA.length)
            throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, "TERMS_DATA");
        int numRestarts = readU16(secA, secAOff + secALen - 2);
        int expectedRestarts = (entryCount + RESTART_INTERVAL - 1) / RESTART_INTERVAL;
        long restartBytes = (long) numRestarts << (wide ? 2 : 1);
        if (numRestarts <= 0 || numRestarts != expectedRestarts || restartBytes > secALen - 2L)
            throw new CorruptIndexException("Invalid string leaf restart count " + numRestarts + " for entryCount " + entryCount, "TERMS_DATA");
        return numRestarts;
    }

    private static int readU16(byte[] buf, int off)
    {
        return (buf[off] & 0xFF) | ((buf[off + 1] & 0xFF) << 8);
    }

    private static int readRestartOffset(byte[] buf, int base, int idx, boolean wide, int dataLimit) throws CorruptIndexException
    {
        int off = wide ? ScalarV10BlockKernels.getIntLE(buf, base + (idx << 2)) : readU16(buf, base + (idx << 1));
        if (off < 0 || off >= dataLimit)
            throw new CorruptIndexException("Invalid string leaf restart offset " + off + " for dataLimit " + dataLimit, "TERMS_DATA");
        return off;
    }

    private static int commonPrefix(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        int lim = Math.min(aLen, bLen);
        int i = 0;
        while (i < lim && a[aOff + i] == b[bOff + i])
            i++;
        return i;
    }

    public static int compareUnsigned(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        int lim = Math.min(aLen, bLen);
        for (int i = 0; i < lim; i++)
        {
            int va = a[aOff + i] & 0xFF;
            int vb = b[bOff + i] & 0xFF;
            if (va != vb)
                return va - vb;
        }
        return aLen - bLen;
    }
}
