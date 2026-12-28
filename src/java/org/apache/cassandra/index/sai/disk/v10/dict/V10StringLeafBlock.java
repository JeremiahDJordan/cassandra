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

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_WIDE_SECTION_A;
import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.MAX_ENTRIES_PER_BLOCK;

/**
 * Section A front-coded string leaf block encoder and zero-copy {@link ByteBuffer} reader with
 * a block-level common prefix and restart points every {@link #RESTART_INTERVAL} entries.
 */
public final class V10StringLeafBlock
{
    public static final int RESTART_INTERVAL = 8;

    private V10StringLeafBlock()
    {
    }

    /**
     * Reusable builder for Section A front-coded string keys.
     */
    public static final class Builder
    {
        private final DataOutputBuffer secA = new DataOutputBuffer(4096);
        private final DataOutputBuffer entriesBuf = new DataOutputBuffer(4096);
        private byte[] rawKeys = new byte[4096];
        private int rawLen;
        private final int[] keyStarts = new int[MAX_ENTRIES_PER_BLOCK];
        private final int[] keyLens = new int[MAX_ENTRIES_PER_BLOCK];
        private final int[] sharedWithPrev = new int[MAX_ENTRIES_PER_BLOCK];
        private final int[] restartOffsets = new int[MAX_ENTRIES_PER_BLOCK / RESTART_INTERVAL];
        private int entryCount;
        private int curBlockPrefixLen;
        private int restartKeyLenSum;
        private int nonRestartBytesUpper;

        private boolean sizedCandidateValid;
        private int sizedNextBlockPrefix;
        private int sizedSharedWithPrev;

        public void reset()
        {
            secA.clear();
            entriesBuf.clear();
            rawLen = 0;
            entryCount = 0;
            curBlockPrefixLen = 0;
            restartKeyLenSum = 0;
            nonRestartBytesUpper = 0;
            sizedCandidateValid = false;
        }

        public int entryCount()
        {
            return entryCount;
        }

        public int estimatedBytesWithNext(byte[] nextTerm, int nextTermOff, int nextTermLen)
        {
            assert entryCount > 0;
            int nextEntries = entryCount + 1;
            int nextRestarts = (nextEntries + RESTART_INTERVAL - 1) / RESTART_INTERVAL;
            int nextBlockPrefix = commonPrefix(rawKeys, 0, curBlockPrefixLen, nextTerm, nextTermOff, nextTermLen);
            int nextRestartKeyLenSum = restartKeyLenSum;
            int nextNonRestartUpper = nonRestartBytesUpper;
            int shared = 0;
            if ((entryCount & (RESTART_INTERVAL - 1)) == 0)
            {
                nextRestartKeyLenSum += nextTermLen;
            }
            else
            {
                int prevStart = keyStarts[entryCount - 1];
                int prevLen = keyLens[entryCount - 1];
                shared = commonPrefix(rawKeys, prevStart, prevLen, nextTerm, nextTermOff, nextTermLen);
                int suffix = nextTermLen - shared;
                nextNonRestartUpper += 1
                                       + (shared >= 15 ? VIntCoding.computeUnsignedVIntSize(shared - 15) : 0)
                                       + (suffix >= 15 ? VIntCoding.computeUnsignedVIntSize(suffix - 15) : 0)
                                       + suffix;
            }
            sizedCandidateValid = true;
            sizedNextBlockPrefix = nextBlockPrefix;
            sizedSharedWithPrev = shared;

            int entriesUpper = (nextRestartKeyLenSum - nextRestarts * nextBlockPrefix) + nextRestarts * 6 + nextNonRestartUpper;
            return VIntCoding.computeUnsignedVIntSize(nextBlockPrefix) + nextBlockPrefix
                   + Short.BYTES + nextRestarts * Short.BYTES + entriesUpper;
        }

        public byte[] firstKey()
        {
            return rawKeys;
        }

        public int firstKeyLen()
        {
            return keyLens[0];
        }

        public byte[] lastKey()
        {
            return rawKeys;
        }

        public int lastKeyOff()
        {
            return keyStarts[entryCount - 1];
        }

        public int lastKeyLen()
        {
            return keyLens[entryCount - 1];
        }

        public void addTerm(byte[] term, int termOff, int termLen)
        {
            if (rawLen + termLen > rawKeys.length)
                rawKeys = Arrays.copyOf(rawKeys, Math.max(rawLen + termLen, rawKeys.length * 2));

            int start = rawLen;
            if (termLen > 0)
                System.arraycopy(term, termOff, rawKeys, start, termLen);
            rawLen += termLen;
            keyStarts[entryCount] = start;
            keyLens[entryCount] = termLen;

            if (entryCount == 0)
            {
                curBlockPrefixLen = termLen;
                restartKeyLenSum = termLen;
                sharedWithPrev[0] = 0;
            }
            else
            {
                curBlockPrefixLen = sizedCandidateValid
                                    ? sizedNextBlockPrefix
                                    : commonPrefix(rawKeys, 0, curBlockPrefixLen, rawKeys, start, termLen);
                if ((entryCount & (RESTART_INTERVAL - 1)) == 0)
                {
                    restartKeyLenSum += termLen;
                    sharedWithPrev[entryCount] = 0;
                }
                else
                {
                    int shared = sizedCandidateValid
                                 ? sizedSharedWithPrev
                                 : commonPrefix(rawKeys, keyStarts[entryCount - 1], keyLens[entryCount - 1], rawKeys, start, termLen);
                    sharedWithPrev[entryCount] = shared;
                    int suffix = termLen - shared;
                    nonRestartBytesUpper += 1
                                            + (shared >= 15 ? VIntCoding.computeUnsignedVIntSize(shared - 15) : 0)
                                            + (suffix >= 15 ? VIntCoding.computeUnsignedVIntSize(suffix - 15) : 0)
                                            + suffix;
                }
            }
            sizedCandidateValid = false;
            entryCount++;
        }

        public void finish() throws IOException
        {
            assert entryCount > 0;
            secA.clear();
            entriesBuf.clear();

            int blockPrefixLen = entryCount == 1 ? 0 : curBlockPrefixLen;
            int restartCount = 0;

            for (int i = 0; i < entryCount; i++)
            {
                int curOff = keyStarts[i] + blockPrefixLen;
                int curRemLen = keyLens[i] - blockPrefixLen;
                int shared;
                if ((i & (RESTART_INTERVAL - 1)) == 0)
                {
                    restartOffsets[restartCount++] = entriesBuf.getLength();
                    shared = 0;
                }
                else
                {
                    shared = sharedWithPrev[i] - blockPrefixLen;
                }

                int suffix = curRemLen - shared;
                int hi = Math.min(shared, 15);
                int lo = Math.min(suffix, 15);
                entriesBuf.writeByte((hi << 4) | lo);
                if (shared >= 15)
                    VIntCoding.writeUnsignedVInt32(shared - 15, entriesBuf);
                if (suffix >= 15)
                    VIntCoding.writeUnsignedVInt32(suffix - 15, entriesBuf);
                if (suffix > 0)
                    entriesBuf.write(rawKeys, curOff + shared, suffix);
            }

            int entriesLen = entriesBuf.getLength();
            if (entriesLen > 0xFFFF)
                throw new IllegalStateException("Section A exceeds compact restart limit: " + entriesLen);

            VIntCoding.writeUnsignedVInt32(blockPrefixLen, secA);
            if (blockPrefixLen > 0)
                secA.write(rawKeys, 0, blockPrefixLen);
            secA.writeShort(restartCount);
            for (int i = 0; i < restartCount; i++)
                secA.writeShort(restartOffsets[i]);
            secA.write(entriesBuf.getData(), 0, entriesLen);
        }

        public byte[] data()
        {
            return secA.getData();
        }

        public int length()
        {
            return secA.getLength();
        }
    }

    private static final class ParsedLeaf
    {
        int secAEnd;
        int blockPrefixOff;
        int blockPrefixLen;
        int numRestarts;
        int restartsBase;
        int entriesStart;
        int dataLimit;

        int entryShared;
        int entrySuffixLen;
        int entrySuffixOff;

        void parse(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if ((flags & FLAG_WIDE_SECTION_A) != 0)
                throw new CorruptIndexException("Unsupported wide Section A block", filePath);
            if (secAOff < 0 || secALen < 3 || secALen > buf.limit() - secAOff)
                throw new CorruptIndexException("Invalid leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
            this.secAEnd = secAOff + secALen;

            int p = secAOff;
            byte b0 = buf.get(p);
            if (b0 >= 0)
            {
                this.blockPrefixLen = b0;
                p++;
            }
            else
            {
                this.blockPrefixLen = V10PageCursor.readVInt(buf, p, secAEnd, filePath);
                p += V10PageCursor.unsignedVIntSize(buf, p);
            }
            if (blockPrefixLen > secAEnd - p)
                throw new CorruptIndexException("Invalid leaf blockPrefixLen " + blockPrefixLen, filePath);
            this.blockPrefixOff = p;
            p += blockPrefixLen;

            if (p + 2 > secAEnd)
                throw new CorruptIndexException("Truncated leaf restart count", filePath);
            this.numRestarts = buf.getShort(p) & 0xFFFF;
            p += 2;
            int expectedRestarts = (entryCount + RESTART_INTERVAL - 1) >>> 3;
            long restartBytes = (long) numRestarts << 1;
            if (numRestarts <= 0 || numRestarts != expectedRestarts || restartBytes >= secAEnd - p)
                throw new CorruptIndexException("Invalid leaf header: numRestarts=" + numRestarts + ", entryCount=" + entryCount, filePath);

            this.restartsBase = p;
            this.entriesStart = restartsBase + (int) restartBytes;
            this.dataLimit = secAEnd - entriesStart;
        }

        int restartPos(ByteBuffer buf, int restartIdx, String filePath) throws CorruptIndexException
        {
            int off = buf.getShort(restartsBase + (restartIdx << 1)) & 0xFFFF;
            if (off < 0 || off >= dataLimit)
                throw new CorruptIndexException("Invalid leaf restart offset " + off + " for dataLimit " + dataLimit, filePath);
            return entriesStart + off;
        }

        int decodeRestartEntry(ByteBuffer buf, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf restart entry", filePath);
            int header = buf.get(pos++) & 0xFF;
            if ((header >>> 4) != 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > secAEnd - pos - 15)
                    throw new CorruptIndexException("Invalid leaf suffix length", filePath);
                suffixLen = 15 + ext;
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid leaf suffix length " + suffixLen, filePath);
            this.entryShared = 0;
            this.entrySuffixLen = suffixLen;
            this.entrySuffixOff = pos;
            return pos + suffixLen;
        }

        int decodeEntry(ByteBuffer buf, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf bucket", filePath);
            int header = buf.get(pos++) & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                    throw new CorruptIndexException("Invalid leaf shared length", filePath);
                shared = 15 + ext;
            }
            if (suffixLen == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > secAEnd - pos - 15)
                    throw new CorruptIndexException("Invalid leaf suffix length", filePath);
                suffixLen = 15 + ext;
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
            this.entryShared = shared;
            this.entrySuffixLen = suffixLen;
            this.entrySuffixOff = pos;
            return pos + suffixLen;
        }
    }

    /**
     * Searches Section A for {@code target}, returning its entry index if present or {@code ~insertionPoint} if absent.
     */
    public static int search(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags,
                             byte[] target, int targetOff, int targetLen, String filePath) throws CorruptIndexException
    {
        if (entryCount == 0)
            return ~0;
        ParsedLeaf leaf = new ParsedLeaf();
        leaf.parse(buf, secAOff, secALen, entryCount, flags, filePath);

        if (leaf.blockPrefixLen > 0)
        {
            int cmpPrefix = FastByteOperations.compareUnsigned(buf, leaf.blockPrefixOff, leaf.blockPrefixLen,
                                                               target, targetOff, Math.min(targetLen, leaf.blockPrefixLen));
            if (cmpPrefix > 0)
                return ~0;
            if (cmpPrefix < 0)
                return ~entryCount;
            if (targetLen < leaf.blockPrefixLen)
                return ~0;
            targetOff += leaf.blockPrefixLen;
            targetLen -= leaf.blockPrefixLen;
        }

        int lo = 0;
        int hi = leaf.numRestarts - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            leaf.decodeRestartEntry(buf, leaf.restartPos(buf, mid, filePath), filePath);
            int cmp = FastByteOperations.compareUnsigned(buf, leaf.entrySuffixOff, leaf.entrySuffixLen, target, targetOff, targetLen);
            if (cmp == 0)
                return mid * RESTART_INTERVAL;
            if (cmp < 0)
                lo = mid + 1;
            else
                hi = mid - 1;
        }

        if (hi < 0)
            return ~0;

        int entryIdx = hi * RESTART_INTERVAL;
        int bucketEnd = Math.min(entryIdx + RESTART_INTERVAL, entryCount);
        int pos = leaf.decodeRestartEntry(buf, leaf.restartPos(buf, hi, filePath), filePath);
        int matched = commonPrefixBuf(buf, leaf.entrySuffixOff, leaf.entrySuffixLen, target, targetOff, targetLen);
        int prevLen = leaf.entrySuffixLen;
        entryIdx++;

        while (entryIdx < bucketEnd)
        {
            pos = leaf.decodeEntry(buf, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared < 0 || shared > prevLen || shared > Integer.MAX_VALUE - suffixLen)
                throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
            prevLen = shared + suffixLen;

            if (shared > matched)
            {
                entryIdx++;
                continue;
            }
            if (shared < matched)
                return ~entryIdx;

            int targetRem = targetLen - matched;
            int minRem = Math.min(suffixLen, targetRem);
            int k = 0;
            int sOff = leaf.entrySuffixOff;
            while (k < minRem && buf.get(sOff + k) == target[targetOff + matched + k])
                k++;

            if (k == minRem)
            {
                if (suffixLen == targetRem)
                    return entryIdx;
                if (suffixLen > targetRem)
                    return ~entryIdx;
                matched += k;
            }
            else
            {
                if ((buf.get(sOff + k) & 0xFF) > (target[targetOff + matched + k] & 0xFF))
                    return ~entryIdx;
                matched += k;
            }
            entryIdx++;
        }
        return ~bucketEnd;
    }

    /**
     * Forward cursor over entries {@code [fromIdx, entryCount)} in a decoded Section A leaf block.
     */
    public static final class TermCursor
    {
        private final ParsedLeaf leaf = new ParsedLeaf();
        private ByteBuffer buf;
        private String filePath;
        private int nextIdx;
        private int endIdx;
        private int pos;
        private byte[] curBuf = new byte[128];
        private int curLen;
        private int currentEntryIdx = -1;

        public void reset(ByteBuffer secA, int secAOff, int secALen, int entryCount, int flags, int fromIdx, String filePath) throws CorruptIndexException
        {
            this.buf = secA;
            this.filePath = filePath;
            this.endIdx = entryCount;
            this.currentEntryIdx = -1;
            if (fromIdx >= entryCount || entryCount == 0)
            {
                this.nextIdx = entryCount;
                return;
            }
            leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);
            ensureCapacity(leaf.blockPrefixLen);
            if (leaf.blockPrefixLen > 0)
                FastByteOperations.copy(secA, leaf.blockPrefixOff, curBuf, 0, leaf.blockPrefixLen);

            int restartIdx = fromIdx >>> 3;
            int idx = restartIdx << 3;
            pos = leaf.decodeRestartEntry(secA, leaf.restartPos(secA, restartIdx, filePath), filePath);
            curLen = leaf.blockPrefixLen + leaf.entrySuffixLen;
            ensureCapacity(curLen);
            if (leaf.entrySuffixLen > 0)
                FastByteOperations.copy(secA, leaf.entrySuffixOff, curBuf, leaf.blockPrefixLen, leaf.entrySuffixLen);
            idx++;
            while (idx <= fromIdx)
            {
                pos = leaf.decodeEntry(secA, pos, filePath);
                if (leaf.entryShared < 0 || leaf.entryShared > curLen - leaf.blockPrefixLen)
                    throw new CorruptIndexException("Invalid leaf shared length", filePath);
                int prefixLen = leaf.blockPrefixLen + leaf.entryShared;
                if (prefixLen > Integer.MAX_VALUE - leaf.entrySuffixLen)
                    throw new CorruptIndexException("Invalid leaf entry length", filePath);
                int total = prefixLen + leaf.entrySuffixLen;
                ensureCapacity(total);
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(secA, leaf.entrySuffixOff, curBuf, prefixLen, leaf.entrySuffixLen);
                curLen = total;
                idx++;
            }
            this.currentEntryIdx = fromIdx;
            this.nextIdx = fromIdx + 1;
        }

        public boolean hasCurrent()
        {
            return currentEntryIdx >= 0 && currentEntryIdx < endIdx;
        }

        public boolean next() throws CorruptIndexException
        {
            if (nextIdx >= endIdx)
            {
                currentEntryIdx = endIdx;
                return false;
            }
            int idx = nextIdx++;
            if ((idx & (RESTART_INTERVAL - 1)) == 0)
            {
                pos = leaf.decodeRestartEntry(buf, pos, filePath);
                curLen = leaf.blockPrefixLen + leaf.entrySuffixLen;
                ensureCapacity(curLen);
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, curBuf, leaf.blockPrefixLen, leaf.entrySuffixLen);
            }
            else
            {
                pos = leaf.decodeEntry(buf, pos, filePath);
                if (leaf.entryShared < 0 || leaf.entryShared > curLen - leaf.blockPrefixLen)
                    throw new CorruptIndexException("Invalid leaf shared length", filePath);
                int prefixLen = leaf.blockPrefixLen + leaf.entryShared;
                if (prefixLen > Integer.MAX_VALUE - leaf.entrySuffixLen)
                    throw new CorruptIndexException("Invalid leaf entry length", filePath);
                curLen = prefixLen + leaf.entrySuffixLen;
                ensureCapacity(curLen);
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, curBuf, prefixLen, leaf.entrySuffixLen);
            }
            currentEntryIdx = idx;
            return true;
        }

        public void clear()
        {
            buf = null;
        }

        public byte[] currentBuffer()
        {
            return curBuf;
        }

        public int currentLength()
        {
            return curLen;
        }

        public int currentEntryIdx()
        {
            return currentEntryIdx;
        }

        private void ensureCapacity(int needed)
        {
            if (curBuf.length < needed)
                curBuf = Arrays.copyOf(curBuf, Math.max(needed, curBuf.length * 2));
        }
    }

    private static int commonPrefix(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        int mismatch = Arrays.mismatch(a, aOff, aOff + aLen, b, bOff, bOff + bLen);
        return mismatch < 0 ? Math.min(aLen, bLen) : mismatch;
    }

    private static int commonPrefixBuf(ByteBuffer buf, int off, int len, byte[] target, int targetOff, int targetLen)
    {
        int min = Math.min(len, targetLen);
        int i = 0;
        while (i < min && buf.get(off + i) == target[targetOff + i])
            i++;
        return i;
    }
}
