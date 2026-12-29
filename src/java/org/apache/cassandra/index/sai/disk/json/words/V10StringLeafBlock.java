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

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.FLAG_WIDE_SECTION_A;
import static org.apache.cassandra.index.sai.disk.json.words.V10BlockCodec.MAX_ENTRIES_PER_BLOCK;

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

        void parseArr(byte[] arr, int secAOff, int secALen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if ((flags & FLAG_WIDE_SECTION_A) != 0)
                throw new CorruptIndexException("Unsupported wide Section A block", filePath);
            if (secAOff < 0 || secALen < 3 || secALen > arr.length - secAOff)
                throw new CorruptIndexException("Invalid leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
            this.secAEnd = secAOff + secALen;

            int p = secAOff;
            byte b0 = arr[p];
            if (b0 >= 0)
            {
                this.blockPrefixLen = b0;
                p++;
            }
            else
            {
                this.blockPrefixLen = readVIntArr(arr, p, secAEnd, filePath);
                p += unsignedVIntSizeArr(arr, p);
            }
            if (blockPrefixLen > secAEnd - p)
                throw new CorruptIndexException("Invalid leaf blockPrefixLen " + blockPrefixLen, filePath);
            this.blockPrefixOff = p;
            p += blockPrefixLen;

            if (p + 2 > secAEnd)
                throw new CorruptIndexException("Truncated leaf restart count", filePath);
            this.numRestarts = ByteArrayUtil.getShort(arr, p) & 0xFFFF;
            p += 2;
            int expectedRestarts = (entryCount + RESTART_INTERVAL - 1) >>> 3;
            long restartBytes = (long) numRestarts << 1;
            if (numRestarts <= 0 || numRestarts != expectedRestarts || restartBytes >= secAEnd - p)
                throw new CorruptIndexException("Invalid leaf header: numRestarts=" + numRestarts + ", entryCount=" + entryCount, filePath);

            this.restartsBase = p;
            this.entriesStart = restartsBase + (int) restartBytes;
            this.dataLimit = secAEnd - entriesStart;
        }

        int restartPosArr(byte[] arr, int restartIdx, String filePath) throws CorruptIndexException
        {
            int off = ByteArrayUtil.getShort(arr, restartsBase + (restartIdx << 1)) & 0xFFFF;
            if (off < 0 || off >= dataLimit)
                throw new CorruptIndexException("Invalid leaf restart offset " + off + " for dataLimit " + dataLimit, filePath);
            return entriesStart + off;
        }

        int decodeRestartEntryArr(byte[] arr, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf restart entry", filePath);
            int header = arr[pos++] & 0xFF;
            if ((header >>> 4) != 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                int ext = readVIntArr(arr, pos, secAEnd, filePath);
                pos += unsignedVIntSizeArr(arr, pos);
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

        int decodeEntryArr(byte[] arr, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf bucket", filePath);
            int header = arr[pos++] & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                int ext = readVIntArr(arr, pos, secAEnd, filePath);
                pos += unsignedVIntSizeArr(arr, pos);
                if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                    throw new CorruptIndexException("Invalid leaf shared length", filePath);
                shared = 15 + ext;
            }
            if (suffixLen == 15)
            {
                int ext = readVIntArr(arr, pos, secAEnd, filePath);
                pos += unsignedVIntSizeArr(arr, pos);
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
     * Reusable holder for the first and last full keys of a leaf block.
     */
    public static final class BlockBounds
    {
        final ParsedLeaf leaf = new ParsedLeaf();
        public byte[] firstKey = new byte[64];
        public int firstKeyLen;
        public byte[] lastKey = new byte[64];
        public int lastKeyLen;

        void ensureFirstCapacity(int needed)
        {
            if (firstKey.length < needed)
                firstKey = new byte[Math.max(needed, firstKey.length * 2)];
        }

        void ensureLastCapacity(int needed)
        {
            if (lastKey.length < needed)
                lastKey = Arrays.copyOf(lastKey, Math.max(needed, lastKey.length * 2));
        }
    }

    /**
     * Decodes the first and last keys of a Section A leaf block into {@code out}.
     */
    public static void readBounds(ByteBuffer secA, int secAOff, int secALen, int entryCount, int flags,
                                  BlockBounds out, String filePath) throws CorruptIndexException
    {
        if (entryCount <= 0)
            throw new CorruptIndexException("Empty leaf block", filePath);
        ParsedLeaf leaf = out.leaf;
        leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);

        leaf.decodeRestartEntry(secA, leaf.restartPos(secA, 0, filePath), filePath);
        int firstLen = checkKeyLen(leaf.blockPrefixLen, leaf.entrySuffixLen, filePath);
        out.ensureFirstCapacity(firstLen);
        copyRestartKey(secA, leaf, out.firstKey);
        out.firstKeyLen = firstLen;

        if (entryCount == 1)
        {
            out.ensureLastCapacity(firstLen);
            if (firstLen > 0)
                System.arraycopy(out.firstKey, 0, out.lastKey, 0, firstLen);
            out.lastKeyLen = firstLen;
            return;
        }

        int lastRestart = leaf.numRestarts - 1;
        int idx = lastRestart << 3;
        int pos = leaf.decodeRestartEntry(secA, leaf.restartPos(secA, lastRestart, filePath), filePath);
        int curLen = checkKeyLen(leaf.blockPrefixLen, leaf.entrySuffixLen, filePath);
        out.ensureLastCapacity(curLen);
        copyRestartKey(secA, leaf, out.lastKey);
        idx++;
        while (idx < entryCount)
        {
            pos = leaf.decodeEntry(secA, pos, filePath);
            if (leaf.entryShared < 0 || leaf.entryShared > curLen - leaf.blockPrefixLen)
                throw new CorruptIndexException("Invalid leaf shared length", filePath);
            int prefixLen = leaf.blockPrefixLen + leaf.entryShared;
            int total = checkKeyLen(prefixLen, leaf.entrySuffixLen, filePath);
            out.ensureLastCapacity(total);
            if (leaf.entrySuffixLen > 0)
                FastByteOperations.copy(secA, leaf.entrySuffixOff, out.lastKey, prefixLen, leaf.entrySuffixLen);
            curLen = total;
            idx++;
        }
        out.lastKeyLen = curLen;
    }

    private static int checkKeyLen(int prefixLen, int suffixLen, String filePath) throws CorruptIndexException
    {
        if (prefixLen > Integer.MAX_VALUE - suffixLen)
            throw new CorruptIndexException("Invalid leaf entry length", filePath);
        return prefixLen + suffixLen;
    }

    private static void copyRestartKey(ByteBuffer secA, ParsedLeaf leaf, byte[] dst)
    {
        if (leaf.blockPrefixLen > 0)
            FastByteOperations.copy(secA, leaf.blockPrefixOff, dst, 0, leaf.blockPrefixLen);
        if (leaf.entrySuffixLen > 0)
            FastByteOperations.copy(secA, leaf.entrySuffixOff, dst, leaf.blockPrefixLen, leaf.entrySuffixLen);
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

    /** Reusable scratch state for zero-allocation automaton leaf scans. */
    public static final class ScanState
    {
        final ParsedLeaf leaf = new ParsedLeaf();
        byte[] termBuf = new byte[256];
        int[] dfaStack = new int[256];
        byte[] secACopy;

        void ensureTermCapacity(int needed)
        {
            if (termBuf.length < needed)
                termBuf = Arrays.copyOf(termBuf, Math.max(needed, termBuf.length * 2));
        }

        void ensureDfaCapacity(int needed)
        {
            if (dfaStack.length < needed)
                dfaStack = Arrays.copyOf(dfaStack, Math.max(needed, dfaStack.length * 2));
        }

        byte[] copySecAToArray(ByteBuffer secA, int off, int len)
        {
            if (secACopy == null || secACopy.length < len)
                secACopy = new byte[Math.max(len, 4096)];
            FastByteOperations.copy(secA, off, secACopy, 0, len);
            return secACopy;
        }
    }

    /** Callback receiving reconstructed term slices directly without per-term array allocation. */
    public interface EntryIndexVisitor
    {
        void visit(byte[] termBuf, int termLen, int entryIdx) throws IOException;
    }

    /**
     * Scans all entries of one 2-byte path-prefixed leaf block matching {@code [pathHi, pathLo] || dfa}.
     */
    public static void scanPathAutomaton(ByteBuffer secA, int secAOff, int secALen,
                                         int entryCount, int flags,
                                         byte pathHi, byte pathLo,
                                         V10UpperTrie.DfaLiveTable liveTable,
                                         ScanState state,
                                         EntryIndexVisitor visitor,
                                         String filePath) throws IOException
    {
        if (entryCount == 0)
            return;
        if (secAOff < 0 || secALen < 3 || secALen > secA.limit() - secAOff)
            throw new CorruptIndexException("Invalid leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);

        if (secA.hasArray())
        {
            scanPathAutomatonArr(secA.array(), secA.arrayOffset() + secAOff, secALen, entryCount, flags,
                                 pathHi, pathLo, liveTable, state, visitor, filePath);
            return;
        }

        ParsedLeaf leaf = state.leaf;
        leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;
        if (bpl < 2 || liveTable.asciiAbsorb == null)
        {
            // blocks with several paths and large automata are rare
            scanPathAutomatonArr(state.copySecAToArray(secA, secAOff, secALen), 0, secALen, entryCount, flags,
                                 pathHi, pathLo, liveTable, state, visitor, filePath);
            return;
        }

        int bpOff = leaf.blockPrefixOff;
        if (secA.get(bpOff) != pathHi || secA.get(bpOff + 1) != pathLo)
            return;
        int prefixState1 = 1;
        for (int j = 2; j < bpl && prefixState1 != 0; j++)
            prefixState1 = liveTable.stepLive1(prefixState1, secA.get(bpOff + j) & 0xFF);
        if (prefixState1 != 0)
            scanAutomatonLinearBuf(secA, leaf, entryCount, prefixState1, liveTable, state, visitor, filePath);
    }

    private static void scanPathAutomatonArr(byte[] arr, int base, int secALen,
                                             int entryCount, int flags,
                                             byte pathHi, byte pathLo,
                                             V10UpperTrie.DfaLiveTable liveTable,
                                             ScanState state,
                                             EntryIndexVisitor visitor,
                                             String filePath) throws IOException
    {
        ParsedLeaf leaf = state.leaf;
        leaf.parseArr(arr, base, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;
        if (bpl < 2)
        {
            scanAutomatonTermsArr(arr, leaf, entryCount, pathHi, pathLo, liveTable, state, visitor, filePath);
            return;
        }

        int bpOff = leaf.blockPrefixOff;
        if (arr[bpOff] != pathHi || arr[bpOff + 1] != pathLo)
            return;
        int prefixState1 = 1;
        for (int j = 2; j < bpl && prefixState1 != 0; j++)
            prefixState1 = liveTable.stepLive1(prefixState1, arr[bpOff + j] & 0xFF);
        if (prefixState1 == 0)
            return;
        if (liveTable.asciiAbsorb == null)
            scanAutomatonTermsArr(arr, leaf, entryCount, pathHi, pathLo, liveTable, state, visitor, filePath);
        else
            scanAutomatonLinearArr(arr, leaf, entryCount, prefixState1, liveTable, state, visitor, filePath);
    }

    /**
     * Matches one whole term after the other, for a block with terms of several paths, and for an automaton without
     * {@link V10UpperTrie.DfaLiveTable#asciiAbsorb}.
     */
    private static void scanAutomatonTermsArr(byte[] arr,
                                              ParsedLeaf leaf,
                                              int entryCount,
                                              byte pathHi,
                                              byte pathLo,
                                              V10UpperTrie.DfaLiveTable liveTable,
                                              ScanState state,
                                              EntryIndexVisitor visitor,
                                              String filePath) throws IOException
    {
        int bpl = leaf.blockPrefixLen;
        state.ensureTermCapacity(bpl + 64);
        System.arraycopy(arr, leaf.blockPrefixOff, state.termBuf, 0, bpl);

        int pathU = ((pathHi & 0xFF) << 8) | (pathLo & 0xFF);
        int pos = leaf.restartPosArr(arr, 0, filePath);
        int prevRem = 0;
        for (int entryIdx = 0; entryIdx < entryCount; entryIdx++)
        {
            pos = (entryIdx & (RESTART_INTERVAL - 1)) == 0
                  ? leaf.decodeRestartEntryArr(arr, pos, filePath)
                  : leaf.decodeEntryArr(arr, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
            prevRem = shared + suffixLen;
            int totalLen = bpl + prevRem;
            state.ensureTermCapacity(totalLen);
            System.arraycopy(arr, leaf.entrySuffixOff, state.termBuf, bpl + shared, suffixLen);
            if (totalLen < 2)
                continue;
            int curPath = ((state.termBuf[0] & 0xFF) << 8) | (state.termBuf[1] & 0xFF);
            if (curPath < pathU)
                continue;
            if (curPath > pathU)
                return;
            if (liveTable.dfa.run(state.termBuf, 2, totalLen - 2))
                visitor.visit(state.termBuf, totalLen, entryIdx);
        }
    }

    private static void scanAutomatonLinearBuf(ByteBuffer secA,
                                               ParsedLeaf leaf,
                                               int entryCount,
                                               int prefixState1,
                                               V10UpperTrie.DfaLiveTable liveTable,
                                               ScanState state,
                                               EntryIndexVisitor visitor,
                                               String filePath) throws IOException
    {
        int lastBucket = (entryCount - 1) >>> 3;
        int entryIdx = 0;
        int curPos = leaf.restartPos(secA, 0, filePath);
        int secAEnd = leaf.secAEnd;
        int[] dfaStack = state.dfaStack;
        dfaStack[0] = prefixState1;
        short[] ascii = liveTable.asciiAbsorb;
        boolean[] accept1 = liveTable.accept1;
        boolean prefixCopied = false;
        int liveDepth = 0;
        int prevRem = 0;

        while (entryIdx < entryCount)
        {
            if (curPos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf bucket", filePath);
            int hdr = secA.get(curPos++) & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            if (shared != 0 && (entryIdx & (RESTART_INTERVAL - 1)) == 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntry(secA, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
                if (shared > prevRem)
                    throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
                if (dfaStack.length <= shared + suffixLen)
                {
                    state.ensureDfaCapacity(shared + suffixLen + 1);
                    dfaStack = state.dfaStack;
                }
            }
            else
            {
                if (shared > prevRem || suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
                ep = curPos;
                curPos += suffixLen;
            }

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared <= liveDepth)
            {
                int s = dfaStack[shared];
                if (suffixLen >= 2)
                {
                    short two = secA.getShort(ep);
                    int s1;
                    int s2;
                    if ((two & 0x8080) == 0)
                    {
                        s1 = ascii[(s << 7) | (two >>> 8)];
                        s2 = ascii[(s1 << 7) | (two & 0x7F)];
                    }
                    else
                    {
                        s1 = liveTable.stepLive1(s, (two >>> 8) & 0xFF);
                        s2 = liveTable.stepLive1(s1, two & 0xFF);
                    }
                    if (s2 == 0)
                    {
                        dfaStack[shared + 1] = s1;
                        liveDepth = (s1 == 0) ? shared : (shared + 1);
                        if (shared == 0)
                        {
                            int b0 = (two >>> 8) & 0xFF;
                            if (s1 == 0)
                            {
                                int nl = liveTable.nextLiveByteAfterFast(prefixState1 - 1, b0);
                                if (nl < 0)
                                    return;
                                int nextBucket = (entryIdx >>> 3) + 1;
                                if (nextBucket <= lastBucket && firstByteOfRestartBuf(secA, leaf, nextBucket, filePath) < nl)
                                {
                                    int lo = nextBucket + 1;
                                    int hi = lastBucket;
                                    int best = nextBucket;
                                    while (lo <= hi)
                                    {
                                        int mid = (lo + hi) >>> 1;
                                        if (firstByteOfRestartBuf(secA, leaf, mid, filePath) < nl)
                                        {
                                            best = mid;
                                            lo = mid + 1;
                                        }
                                        else
                                        {
                                            hi = mid - 1;
                                        }
                                    }
                                    curPos = leaf.decodeRestartEntry(secA, leaf.restartPos(secA, best, filePath), filePath);
                                    entryIdx = (best << 3) + 1;
                                    prevRem = leaf.entrySuffixLen;
                                    continue;
                                }
                            }
                            else if ((entryIdx & 7) == 0)
                            {
                                int nextBucket = (entryIdx >>> 3) + 1;
                                if (nextBucket <= lastBucket)
                                {
                                    int nl = liveTable.nextLiveByteAfterFast(s1 - 1, two & 0xFF);
                                    int targetKey = nl >= 0 ? ((b0 << 8) | nl) : ((b0 + 1) << 8);
                                    int skipTo = -1;
                                    while (nextBucket <= lastBucket && firstTwoBytesOfRestartBuf(secA, leaf, nextBucket, filePath) < targetKey)
                                    {
                                        skipTo = nextBucket;
                                        nextBucket++;
                                    }
                                    if (skipTo >= 0)
                                    {
                                        curPos = leaf.decodeRestartEntry(secA, leaf.restartPos(secA, skipTo, filePath), filePath);
                                        entryIdx = (skipTo << 3) + 1;
                                        prevRem = leaf.entrySuffixLen;
                                        continue;
                                    }
                                }
                            }
                        }
                        entryIdx++;
                        continue;
                    }
                    dfaStack[shared + 1] = s1;
                    dfaStack[shared + 2] = s2;
                    s = s2;
                    int reached = shared + 2;
                    for (int j = 2; j < suffixLen; j++)
                    {
                        byte bj = secA.get(ep + j);
                        int ns = bj >= 0 ? ascii[(s << 7) | bj] : liveTable.stepLive1(s, bj & 0xFF);
                        if (ns == 0)
                            break;
                        reached++;
                        dfaStack[reached] = ns;
                        s = ns;
                    }
                    liveDepth = reached;
                    if (reached == remTotal && accept1[s])
                    {
                        emitAutomatonMatchBuf(secA, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
                else
                {
                    int reached = shared;
                    if (suffixLen == 1)
                    {
                        byte b0 = secA.get(ep);
                        int s1 = b0 >= 0 ? ascii[(s << 7) | b0] : liveTable.stepLive1(s, b0 & 0xFF);
                        if (s1 != 0)
                        {
                            dfaStack[++reached] = s1;
                            s = s1;
                        }
                    }
                    liveDepth = reached;
                    if (reached == remTotal && accept1[s])
                    {
                        emitAutomatonMatchBuf(secA, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
            }
            entryIdx++;
        }
    }

    private static int firstTwoBytesOfRestartBuf(ByteBuffer secA, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPos(secA, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated leaf restart entry", filePath);
        int hdr = secA.get(p++) & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = V10PageCursor.readVInt(secA, p, leaf.secAEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secA, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen >= 2)
        {
            if (p + 2 > leaf.secAEnd)
                throw new CorruptIndexException("Invalid leaf suffix length " + suffixLen, filePath);
            return secA.getShort(p) & 0xFFFF;
        }
        if (suffixLen == 1)
        {
            if (p >= leaf.secAEnd)
                throw new CorruptIndexException("Invalid leaf suffix length 1", filePath);
            return (secA.get(p) & 0xFF) << 8;
        }
        return Integer.MAX_VALUE;
    }

    private static void emitAutomatonMatchBuf(ByteBuffer secA,
                                              ParsedLeaf leaf,
                                              int entryIdx,
                                              boolean prefixCopied,
                                              ScanState state,
                                              EntryIndexVisitor visitor,
                                              String filePath) throws IOException
    {
        if (!prefixCopied)
        {
            state.ensureTermCapacity(leaf.blockPrefixLen + 64);
            FastByteOperations.copy(secA, leaf.blockPrefixOff, state.termBuf, 0, leaf.blockPrefixLen);
        }
        int totalLen = decodeEntryIntoTermBuf(secA, leaf, entryIdx, state, filePath);
        visitor.visit(state.termBuf, totalLen, entryIdx);
    }

    private static int firstByteOfRestartBuf(ByteBuffer secA, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPos(secA, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated leaf restart entry", filePath);
        int hdr = secA.get(p++) & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = V10PageCursor.readVInt(secA, p, leaf.secAEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secA, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen == 0)
            return Integer.MAX_VALUE;
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Invalid leaf suffix length " + suffixLen, filePath);
        return secA.get(p) & 0xFF;
    }

    private static int decodeEntryIntoTermBuf(ByteBuffer secA, ParsedLeaf leaf, int targetIdx, ScanState state, String filePath) throws CorruptIndexException
    {
        int bpl = leaf.blockPrefixLen;
        int bucket = targetIdx >>> 3;
        int pos = leaf.restartPos(secA, bucket, filePath);
        int startIdx = bucket << 3;
        int prevRem = 0;
        int totalLen = bpl;
        for (int idx = startIdx; idx <= targetIdx; idx++)
        {
            pos = leaf.decodeEntry(secA, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
            int remTotal = shared + suffixLen;
            totalLen = bpl + remTotal;
            prevRem = remTotal;
            state.ensureTermCapacity(totalLen);
            if (suffixLen > 0)
                FastByteOperations.copy(secA, leaf.entrySuffixOff, state.termBuf, bpl + shared, suffixLen);
        }
        return totalLen;
    }

    private static void scanAutomatonLinearArr(byte[] arr,
                                               ParsedLeaf leaf,
                                               int entryCount,
                                               int prefixState1,
                                               V10UpperTrie.DfaLiveTable liveTable,
                                               ScanState state,
                                               EntryIndexVisitor visitor,
                                               String filePath) throws IOException
    {
        int lastBucket = (entryCount - 1) >>> 3;
        int entryIdx = 0;
        int curPos = leaf.restartPosArr(arr, 0, filePath);
        int secAEnd = leaf.secAEnd;
        int[] dfaStack = state.dfaStack;
        dfaStack[0] = prefixState1;
        short[] ascii = liveTable.asciiAbsorb;
        boolean[] accept1 = liveTable.accept1;
        boolean prefixCopied = false;
        int liveDepth = 0;
        int prevRem = 0;

        while (entryIdx < entryCount)
        {
            if (curPos >= secAEnd)
                throw new CorruptIndexException("Truncated leaf bucket", filePath);
            int hdr = arr[curPos++] & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            if (shared != 0 && (entryIdx & (RESTART_INTERVAL - 1)) == 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntryArr(arr, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
                if (shared > prevRem)
                    throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
                if (dfaStack.length <= shared + suffixLen)
                {
                    state.ensureDfaCapacity(shared + suffixLen + 1);
                    dfaStack = state.dfaStack;
                }
            }
            else
            {
                if (shared > prevRem || suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
                ep = curPos;
                curPos += suffixLen;
            }

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared <= liveDepth)
            {
                int s = dfaStack[shared];
                if (suffixLen >= 2)
                {
                    short two = ByteArrayUtil.getShort(arr, ep);
                    int s1;
                    int s2;
                    if ((two & 0x8080) == 0)
                    {
                        s1 = ascii[(s << 7) | (two >>> 8)];
                        s2 = ascii[(s1 << 7) | (two & 0x7F)];
                    }
                    else
                    {
                        s1 = liveTable.stepLive1(s, (two >>> 8) & 0xFF);
                        s2 = liveTable.stepLive1(s1, two & 0xFF);
                    }
                    if (s2 == 0)
                    {
                        dfaStack[shared + 1] = s1;
                        liveDepth = (s1 == 0) ? shared : (shared + 1);
                        if (shared == 0)
                        {
                            int b0 = (two >>> 8) & 0xFF;
                            if (s1 == 0)
                            {
                                int nl = liveTable.nextLiveByteAfterFast(prefixState1 - 1, b0);
                                if (nl < 0)
                                    return;
                                int nextBucket = (entryIdx >>> 3) + 1;
                                if (nextBucket <= lastBucket && firstByteOfRestartArr(arr, leaf, nextBucket, filePath) < nl)
                                {
                                    int lo = nextBucket + 1;
                                    int hi = lastBucket;
                                    int best = nextBucket;
                                    while (lo <= hi)
                                    {
                                        int mid = (lo + hi) >>> 1;
                                        if (firstByteOfRestartArr(arr, leaf, mid, filePath) < nl)
                                        {
                                            best = mid;
                                            lo = mid + 1;
                                        }
                                        else
                                        {
                                            hi = mid - 1;
                                        }
                                    }
                                    curPos = leaf.decodeRestartEntryArr(arr, leaf.restartPosArr(arr, best, filePath), filePath);
                                    entryIdx = (best << 3) + 1;
                                    prevRem = leaf.entrySuffixLen;
                                    continue;
                                }
                            }
                            else if ((entryIdx & 7) == 0)
                            {
                                int nextBucket = (entryIdx >>> 3) + 1;
                                if (nextBucket <= lastBucket)
                                {
                                    int nl = liveTable.nextLiveByteAfterFast(s1 - 1, two & 0xFF);
                                    int targetKey = nl >= 0 ? ((b0 << 8) | nl) : ((b0 + 1) << 8);
                                    int skipTo = -1;
                                    while (nextBucket <= lastBucket && firstTwoBytesOfRestartArr(arr, leaf, nextBucket, filePath) < targetKey)
                                    {
                                        skipTo = nextBucket;
                                        nextBucket++;
                                    }
                                    if (skipTo >= 0)
                                    {
                                        curPos = leaf.decodeRestartEntryArr(arr, leaf.restartPosArr(arr, skipTo, filePath), filePath);
                                        entryIdx = (skipTo << 3) + 1;
                                        prevRem = leaf.entrySuffixLen;
                                        continue;
                                    }
                                }
                            }
                        }
                        entryIdx++;
                        continue;
                    }
                    dfaStack[shared + 1] = s1;
                    dfaStack[shared + 2] = s2;
                    s = s2;
                    int reached = shared + 2;
                    for (int j = 2; j < suffixLen; j++)
                    {
                        byte bj = arr[ep + j];
                        int ns = bj >= 0 ? ascii[(s << 7) | bj] : liveTable.stepLive1(s, bj & 0xFF);
                        if (ns == 0)
                            break;
                        reached++;
                        dfaStack[reached] = ns;
                        s = ns;
                    }
                    liveDepth = reached;
                    if (reached == remTotal && accept1[s])
                    {
                        emitAutomatonMatchArr(arr, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
                else
                {
                    int reached = shared;
                    if (suffixLen == 1)
                    {
                        byte b0 = arr[ep];
                        int s1 = b0 >= 0 ? ascii[(s << 7) | b0] : liveTable.stepLive1(s, b0 & 0xFF);
                        if (s1 != 0)
                        {
                            dfaStack[++reached] = s1;
                            s = s1;
                        }
                    }
                    liveDepth = reached;
                    if (reached == remTotal && accept1[s])
                    {
                        emitAutomatonMatchArr(arr, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
            }
            entryIdx++;
        }
    }

    private static int firstTwoBytesOfRestartArr(byte[] arr, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPosArr(arr, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated leaf restart entry", filePath);
        int hdr = arr[p++] & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = readVIntArr(arr, p, leaf.secAEnd, filePath);
            p += unsignedVIntSizeArr(arr, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen >= 2)
        {
            if (p + 2 > leaf.secAEnd)
                throw new CorruptIndexException("Invalid leaf suffix length " + suffixLen, filePath);
            return ByteArrayUtil.getShort(arr, p) & 0xFFFF;
        }
        if (suffixLen == 1)
        {
            if (p >= leaf.secAEnd)
                throw new CorruptIndexException("Invalid leaf suffix length 1", filePath);
            return (arr[p] & 0xFF) << 8;
        }
        return Integer.MAX_VALUE;
    }

    private static void emitAutomatonMatchArr(byte[] arr,
                                              ParsedLeaf leaf,
                                              int entryIdx,
                                              boolean prefixCopied,
                                              ScanState state,
                                              EntryIndexVisitor visitor,
                                              String filePath) throws IOException
    {
        if (!prefixCopied)
        {
            state.ensureTermCapacity(leaf.blockPrefixLen + 64);
            System.arraycopy(arr, leaf.blockPrefixOff, state.termBuf, 0, leaf.blockPrefixLen);
        }
        int totalLen = decodeEntryIntoTermBufArr(arr, leaf, entryIdx, state, filePath);
        visitor.visit(state.termBuf, totalLen, entryIdx);
    }

    private static int firstByteOfRestartArr(byte[] arr, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPosArr(arr, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated leaf restart entry", filePath);
        int hdr = arr[p++] & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = readVIntArr(arr, p, leaf.secAEnd, filePath);
            p += unsignedVIntSizeArr(arr, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen == 0)
            return Integer.MAX_VALUE;
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Invalid leaf suffix length " + suffixLen, filePath);
        return arr[p] & 0xFF;
    }

    private static int decodeEntryIntoTermBufArr(byte[] arr, ParsedLeaf leaf, int targetIdx, ScanState state, String filePath) throws CorruptIndexException
    {
        int bpl = leaf.blockPrefixLen;
        int bucket = targetIdx >>> 3;
        int pos = leaf.restartPosArr(arr, bucket, filePath);
        int startIdx = bucket << 3;
        int prevRem = 0;
        int totalLen = bpl;
        for (int idx = startIdx; idx <= targetIdx; idx++)
        {
            pos = leaf.decodeEntryArr(arr, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid leaf entry lengths", filePath);
            int remTotal = shared + suffixLen;
            totalLen = bpl + remTotal;
            prevRem = remTotal;
            state.ensureTermCapacity(totalLen);
            if (suffixLen > 0)
                System.arraycopy(arr, leaf.entrySuffixOff, state.termBuf, bpl + shared, suffixLen);
        }
        return totalLen;
    }

    private static int readVIntArr(byte[] arr, int off, int limit, String filePath) throws CorruptIndexException
    {
        if (off < 0 || off >= limit)
            throw new CorruptIndexException("Truncated VInt at offset " + off, filePath);
        byte firstByte = arr[off];
        if (firstByte >= 0)
            return firstByte;
        int extra = Integer.numberOfLeadingZeros(~(firstByte << 24));
        if (extra > 4 || off + extra >= limit)
            throw new CorruptIndexException("Truncated or overflowed VInt at offset " + off, filePath);
        long retval = firstByte & (0xFFL >>> (extra + 1));
        for (int i = 1; i <= extra; i++)
            retval = (retval << 8) | (arr[off + i] & 0xFFL);
        if (retval > Integer.MAX_VALUE)
            throw new CorruptIndexException("VInt exceeds 32-bit range: " + retval, filePath);
        return (int) retval;
    }

    private static int unsignedVIntSizeArr(byte[] arr, int off)
    {
        byte firstByte = arr[off];
        return firstByte >= 0 ? 1 : Integer.numberOfLeadingZeros(~(firstByte << 24)) + 1;
    }
}
