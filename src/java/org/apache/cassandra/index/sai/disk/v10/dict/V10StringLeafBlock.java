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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec.FLAG_WIDE_SECTION_A;

/**
 * Prefix-compressed big-endian string leaf block (Section A) with a block-level common prefix header,
 * restart points every {@link #RESTART_INTERVAL} entries, zero-copy {@link ByteBuffer} search, lazy
 * term decoding, and zero-allocation DFA scans.
 */
public final class V10StringLeafBlock
{
    public static final int RESTART_INTERVAL = 8;

    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final long SWAR_LO_BYTES = 0x0101010101010101L;
    private static final long SWAR_7F = 0x7F7F7F7F7F7F7F7FL;

    private V10StringLeafBlock()
    {
    }

    /**
     * Reusable builder accepting pre-encoded byte slices directly and reusing sizing-pass prefix calculations.
     */
    public static final class Builder
    {
        private byte[] secA = new byte[4096];
        private int secALen = 0;
        private byte[] rawKeys = new byte[4096];
        private int rawLen = 0;
        private int[] keyStarts = new int[256];
        private int[] keyLens = new int[256];
        private int[] sharedWithPrev = new int[256];
        private int[] restartOffsets = new int[64];
        private int entryCount = 0;
        private int curBlockPrefixLen = 0;
        private int restartKeyLenSum = 0;
        private int nonRestartBytesUpper = 0;

        // Sizing-pass cache committed if the candidate stays in the current block
        private boolean sizedCandidateValid = false;
        private int sizedSharedWithLast = 0;

        public Builder()
        {
        }

        public void reset()
        {
            secALen = 0;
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

        public int estimatedSectionABytesWithNext(byte[] nextTerm, int nextTermOff, int nextTermLen)
        {
            if (entryCount == 0)
            {
                sizedCandidateValid = false;
                return 3 + nextTermLen + 8;
            }
            int nextEntries = entryCount + 1;
            int nextRestarts = (nextEntries + RESTART_INTERVAL - 1) / RESTART_INTERVAL;
            int sharedWithLast = commonPrefix(rawKeys, keyStarts[entryCount - 1], keyLens[entryCount - 1], nextTerm, nextTermOff, nextTermLen);
            int nextBlockPrefix = Math.min(curBlockPrefixLen, sharedWithLast);
            int nextRestartKeyLenSum = restartKeyLenSum;
            int nextNonRestartUpper = nonRestartBytesUpper;
            if ((entryCount & (RESTART_INTERVAL - 1)) == 0)
            {
                nextRestartKeyLenSum += nextTermLen;
            }
            else
            {
                int suffix = nextTermLen - sharedWithLast;
                nextNonRestartUpper += 1
                                       + (sharedWithLast >= 15 ? VIntCoding.computeUnsignedVIntSize(sharedWithLast - 15) : 0)
                                       + (suffix >= 15 ? VIntCoding.computeUnsignedVIntSize(suffix - 15) : 0)
                                       + suffix;
            }
            sizedCandidateValid = true;
            sizedSharedWithLast = sharedWithLast;

            int entriesUpper = (nextRestartKeyLenSum - nextRestarts * nextBlockPrefix) + nextRestarts * 6 + nextNonRestartUpper;
            int restartWidth = entriesUpper > 0xFFFF ? Integer.BYTES : Short.BYTES;
            return VIntCoding.computeUnsignedVIntSize(nextBlockPrefix) + nextBlockPrefix
                   + Short.BYTES + nextRestarts * restartWidth + entriesUpper;
        }

        /**
         * Returns at least what {@link #estimatedSectionABytesWithNext} does for any term of this length, without reading it.
         */
        public int maxSectionABytesWithNext(int nextTermLen)
        {
            int nextRestarts = entryCount / RESTART_INTERVAL + 1;
            return VIntCoding.MAX_SIZE + Short.BYTES + nextRestarts * (Integer.BYTES + 6) + restartKeyLenSum + nonRestartBytesUpper
                   + 1 + 2 * VIntCoding.MAX_SIZE + nextTermLen;
        }

        public byte[] firstKey()
        {
            return rawKeys;
        }

        public int firstKeyLen()
        {
            return entryCount == 0 ? 0 : keyLens[0];
        }

        public byte[] lastKey()
        {
            return rawKeys;
        }

        public int lastKeyOff()
        {
            return entryCount == 0 ? 0 : keyStarts[entryCount - 1];
        }

        public int lastKeyLen()
        {
            return entryCount == 0 ? 0 : keyLens[entryCount - 1];
        }

        public void addTerm(byte[] term, int termOff, int termLen)
        {
            if (entryCount == keyStarts.length)
            {
                int next = keyStarts.length * 2;
                keyStarts = Arrays.copyOf(keyStarts, next);
                keyLens = Arrays.copyOf(keyLens, next);
                sharedWithPrev = Arrays.copyOf(sharedWithPrev, next);
            }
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
                int sharedWithLast = sizedCandidateValid
                                     ? sizedSharedWithLast
                                     : commonPrefix(rawKeys, keyStarts[entryCount - 1], keyLens[entryCount - 1], rawKeys, start, termLen);
                // the last term begins with the prefix of the block
                curBlockPrefixLen = Math.min(curBlockPrefixLen, sharedWithLast);
                if ((entryCount & (RESTART_INTERVAL - 1)) == 0)
                {
                    restartKeyLenSum += termLen;
                    sharedWithPrev[entryCount] = 0;
                }
                else
                {
                    sharedWithPrev[entryCount] = sharedWithLast;
                    int suffix = termLen - sharedWithLast;
                    nonRestartBytesUpper += 1
                                            + (sharedWithLast >= 15 ? VIntCoding.computeUnsignedVIntSize(sharedWithLast - 15) : 0)
                                            + (suffix >= 15 ? VIntCoding.computeUnsignedVIntSize(suffix - 15) : 0)
                                            + suffix;
                }
            }
            sizedCandidateValid = false;
            entryCount++;
        }

        public int finishSectionA()
        {
            int blockPrefixLen = entryCount <= 1 ? 0 : curBlockPrefixLen;
            int restartCount = (entryCount + RESTART_INTERVAL - 1) / RESTART_INTERVAL;
            int headLen = VIntCoding.computeUnsignedVIntSize(blockPrefixLen) + blockPrefixLen + Short.BYTES;
            if (restartOffsets.length < restartCount)
                restartOffsets = new int[Math.max(restartCount, restartOffsets.length * 2)];
            int maxLen = headLen + restartCount * (Integer.BYTES + 6) + restartKeyLenSum - restartCount * blockPrefixLen + nonRestartBytesUpper;
            if (secA.length < maxLen)
                secA = new byte[Math.max(maxLen, secA.length * 2)];

            // The table before the entries has their offsets, which nearly always fit in a short
            int entriesStart = headLen + restartCount * Short.BYTES;
            secALen = entriesStart;
            for (int i = 0; i < entryCount; i++)
            {
                if ((i & (RESTART_INTERVAL - 1)) == 0)
                    restartOffsets[i / RESTART_INTERVAL] = secALen - entriesStart;
                writeEntry(i, blockPrefixLen);
            }

            int entriesLen = secALen - entriesStart;
            boolean wide = entriesLen > 0xFFFF;
            if (wide)
            {
                System.arraycopy(secA, entriesStart, secA, headLen + restartCount * Integer.BYTES, entriesLen);
                entriesStart = headLen + restartCount * Integer.BYTES;
            }

            secALen = 0;
            writeVInt(blockPrefixLen);
            System.arraycopy(rawKeys, 0, secA, secALen, blockPrefixLen);
            ByteArrayUtil.putShort(secA, headLen - Short.BYTES, (short) restartCount);
            for (int i = 0; i < restartCount; i++)
            {
                if (wide)
                    ByteArrayUtil.putInt(secA, headLen + i * Integer.BYTES, restartOffsets[i]);
                else
                    ByteArrayUtil.putShort(secA, headLen + i * Short.BYTES, (short) restartOffsets[i]);
            }
            secALen = entriesStart + entriesLen;
            return wide ? FLAG_WIDE_SECTION_A : 0;
        }

        private void writeEntry(int i, int blockPrefixLen)
        {
            int shared = (i & (RESTART_INTERVAL - 1)) == 0 ? 0 : sharedWithPrev[i] - blockPrefixLen;
            int suffix = keyLens[i] - blockPrefixLen - shared;
            secA[secALen++] = (byte) (Math.min(shared, 15) << 4 | Math.min(suffix, 15));
            if (shared >= 15)
                writeVInt(shared - 15);
            if (suffix >= 15)
                writeVInt(suffix - 15);
            System.arraycopy(rawKeys, keyStarts[i] + blockPrefixLen + shared, secA, secALen, suffix);
            secALen += suffix;
        }

        private void writeVInt(int value)
        {
            secALen += VIntCoding.writeUnsignedVInt32(value, secA, secALen, ByteArrayAccessor.instance);
        }

        public byte[] secAData()
        {
            return secA;
        }

        public int secALength()
        {
            return secALen;
        }
    }

    /** Parsed and validated Section A header and entry cursor state shared across lookup and scan paths. */
    private static final class ParsedLeaf
    {
        int secAEnd;
        int blockPrefixOff;
        int blockPrefixLen;
        int numRestarts;
        int restartsBase;
        int entriesStart;
        int dataLimit;
        boolean wide;

        // Decoded entry fields written by decodeEntry / decodeRestartEntry
        int entryShared;
        int entrySuffixLen;
        int entrySuffixOff;

        void parse(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if (secAOff < 0 || secALen < 3 || secALen > buf.limit() - secAOff)
                throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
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
                throw new CorruptIndexException("Invalid string leaf blockPrefixLen " + blockPrefixLen, filePath);
            this.blockPrefixOff = p;
            p += blockPrefixLen;

            if (p + 2 > secAEnd)
                throw new CorruptIndexException("Truncated string leaf restart count", filePath);
            this.wide = (flags & FLAG_WIDE_SECTION_A) != 0;
            this.numRestarts = ((buf.get(p) & 0xFF) << 8) | (buf.get(p + 1) & 0xFF);
            p += 2;
            int expectedRestarts = (entryCount + RESTART_INTERVAL - 1) >>> 3;
            long restartBytes = (long) numRestarts << (wide ? 2 : 1);
            if (numRestarts <= 0 || numRestarts != expectedRestarts || restartBytes >= secAEnd - p)
                throw new CorruptIndexException("Invalid string leaf header: numRestarts=" + numRestarts + ", entryCount=" + entryCount, filePath);

            this.restartsBase = p;
            this.entriesStart = restartsBase + (int) restartBytes;
            this.dataLimit = secAEnd - entriesStart;
        }

        void parseArr(byte[] arr, int secAOff, int secALen, int entryCount, int flags, String filePath) throws CorruptIndexException
        {
            if (secAOff < 0 || secALen < 3 || secALen > arr.length - secAOff)
                throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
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
                throw new CorruptIndexException("Invalid string leaf blockPrefixLen " + blockPrefixLen, filePath);
            this.blockPrefixOff = p;
            p += blockPrefixLen;

            if (p + 2 > secAEnd)
                throw new CorruptIndexException("Truncated string leaf restart count", filePath);
            this.wide = (flags & FLAG_WIDE_SECTION_A) != 0;
            this.numRestarts = ((arr[p] & 0xFF) << 8) | (arr[p + 1] & 0xFF);
            p += 2;
            int expectedRestarts = (entryCount + RESTART_INTERVAL - 1) >>> 3;
            long restartBytes = (long) numRestarts << (wide ? 2 : 1);
            if (numRestarts <= 0 || numRestarts != expectedRestarts || restartBytes >= secAEnd - p)
                throw new CorruptIndexException("Invalid string leaf header: numRestarts=" + numRestarts + ", entryCount=" + entryCount, filePath);

            this.restartsBase = p;
            this.entriesStart = restartsBase + (int) restartBytes;
            this.dataLimit = secAEnd - entriesStart;
        }

        int restartPosArr(byte[] arr, int restartIdx, String filePath) throws CorruptIndexException
        {
            int idxOff = restartsBase + (restartIdx << (wide ? 2 : 1));
            int off = wide
                      ? ByteArrayUtil.getInt(arr, idxOff)
                      : (((arr[idxOff] & 0xFF) << 8) | (arr[idxOff + 1] & 0xFF));
            if (off < 0 || off >= dataLimit)
                throw new CorruptIndexException("Invalid string leaf restart offset " + off + " for dataLimit " + dataLimit, filePath);
            return entriesStart + off;
        }

        int decodeRestartEntryArr(byte[] arr, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
            int header = arr[pos++] & 0xFF;
            if ((header >>> 4) != 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                byte b0 = pos < secAEnd ? arr[pos] : -1;
                if (b0 >= 0)
                {
                    suffixLen = 15 + b0;
                    pos++;
                }
                else
                {
                    int ext = readVIntArr(arr, pos, secAEnd, filePath);
                    pos += unsignedVIntSizeArr(arr, pos);
                    if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                        throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
                    suffixLen = 15 + ext;
                }
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
            this.entryShared = 0;
            this.entrySuffixLen = suffixLen;
            this.entrySuffixOff = pos;
            return pos + suffixLen;
        }

        int decodeEntryArr(byte[] arr, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int header = arr[pos++] & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                byte b0 = pos < secAEnd ? arr[pos] : -1;
                if (b0 >= 0)
                {
                    shared = 15 + b0;
                    pos++;
                }
                else
                {
                    int ext = readVIntArr(arr, pos, secAEnd, filePath);
                    pos += unsignedVIntSizeArr(arr, pos);
                    if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                        throw new CorruptIndexException("Invalid string leaf shared prefix overflow: " + ext, filePath);
                    shared = 15 + ext;
                }
            }
            if (suffixLen == 15)
            {
                byte b0 = pos < secAEnd ? arr[pos] : -1;
                if (b0 >= 0)
                {
                    suffixLen = 15 + b0;
                    pos++;
                }
                else
                {
                    int ext = readVIntArr(arr, pos, secAEnd, filePath);
                    pos += unsignedVIntSizeArr(arr, pos);
                    if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                        throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
                    suffixLen = 15 + ext;
                }
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            this.entryShared = shared;
            this.entrySuffixLen = suffixLen;
            this.entrySuffixOff = pos;
            return pos + suffixLen;
        }

        int restartPos(ByteBuffer buf, int restartIdx, String filePath) throws CorruptIndexException
        {
            int idxOff = restartsBase + (restartIdx << (wide ? 2 : 1));
            int off;
            if (wide)
            {
                int raw = buf.getInt(idxOff);
                off = buf.order() == ByteOrder.BIG_ENDIAN ? raw : Integer.reverseBytes(raw);
            }
            else
            {
                short raw = buf.getShort(idxOff);
                off = (buf.order() == ByteOrder.BIG_ENDIAN ? raw : Short.reverseBytes(raw)) & 0xFFFF;
            }
            if (off < 0 || off >= dataLimit)
                throw new CorruptIndexException("Invalid string leaf restart offset " + off + " for dataLimit " + dataLimit, filePath);
            return entriesStart + off;
        }

        int decodeRestartEntry(ByteBuffer buf, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
            int header = buf.get(pos++) & 0xFF;
            if ((header >>> 4) != 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
            int suffixLen = header & 0x0F;
            if (suffixLen == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                    throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
                suffixLen = 15 + ext;
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
            this.entryShared = 0;
            this.entrySuffixLen = suffixLen;
            this.entrySuffixOff = pos;
            return pos + suffixLen;
        }

        int decodeEntry(ByteBuffer buf, int pos, String filePath) throws CorruptIndexException
        {
            if (pos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int header = buf.get(pos++) & 0xFF;
            int shared = header >>> 4;
            int suffixLen = header & 0x0F;
            if (shared == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                    throw new CorruptIndexException("Invalid string leaf shared prefix overflow: " + ext, filePath);
                shared = 15 + ext;
            }
            if (suffixLen == 15)
            {
                int ext = V10PageCursor.readVInt(buf, pos, secAEnd, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
                if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                    throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
                suffixLen = 15 + ext;
            }
            if (suffixLen > secAEnd - pos)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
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
            throw new CorruptIndexException("Empty string leaf block", filePath);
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
                throw new CorruptIndexException("Invalid string leaf shared length", filePath);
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
            throw new CorruptIndexException("Invalid string leaf entry length", filePath);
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
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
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
     * Exact match lookup directly inside a big-endian {@link ByteBuffer} holding Section A bytes.
     *
     * @return entry index in {@code 0..entryCount-1}, or {@code -1} if absent
     */
    public static int findExact(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags,
                                byte[] target, int targetOff, int targetLen, String filePath) throws CorruptIndexException
    {
        if (entryCount == 0)
            return -1;
        ParsedLeaf leaf = new ParsedLeaf();
        leaf.parse(buf, secAOff, secALen, entryCount, flags, filePath);

        if (leaf.blockPrefixLen > 0)
        {
            if (targetLen < leaf.blockPrefixLen || !equalsBuf(buf, leaf.blockPrefixOff, target, targetOff, leaf.blockPrefixLen))
                return -1;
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
            return -1;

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
            if (shared > prevLen)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            prevLen = shared + suffixLen;
            if (shared > matched)
            {
                entryIdx++;
                continue;
            }
            if (shared < matched)
                return -1;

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
                    return -1;
                matched += k;
            }
            else
            {
                if ((buf.get(sOff + k) & 0xFF) > (target[targetOff + matched + k] & 0xFF))
                    return -1;
                matched += k;
            }
            entryIdx++;
        }
        return -1;
    }

    /**
     * Zero-allocation lower-bound search finding the first entry index in {@code 0..entryCount} whose
     * term is {@code >= target} (if {@code inclusive}) or {@code > target} (if {@code !inclusive}).
     */
    public static int findLowerBound(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags,
                                     byte[] target, int targetOff, int targetLen, boolean inclusive, String filePath) throws CorruptIndexException
    {
        if (entryCount == 0)
            return 0;
        ParsedLeaf leaf = new ParsedLeaf();
        leaf.parse(buf, secAOff, secALen, entryCount, flags, filePath);

        if (leaf.blockPrefixLen > 0)
        {
            int cmpPrefix = FastByteOperations.compareUnsigned(buf, leaf.blockPrefixOff, leaf.blockPrefixLen,
                                                               target, targetOff, Math.min(targetLen, leaf.blockPrefixLen));
            if (cmpPrefix > 0)
                return 0;
            if (cmpPrefix < 0)
                return entryCount;
            if (targetLen < leaf.blockPrefixLen)
                return 0;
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
            if (cmp < 0 || (cmp == 0 && !inclusive))
                lo = mid + 1;
            else
                hi = mid - 1;
        }

        if (hi < 0)
            return 0;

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
            if (shared > prevLen)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            prevLen = shared + suffixLen;

            // Entries in the bucket are strictly ascending, and the previous entry was < target (or == if !inclusive).
            if (shared > matched)
            {
                entryIdx++;
                continue;
            }
            if (shared < matched)
                return entryIdx;

            int targetRem = targetLen - matched;
            int minRem = Math.min(suffixLen, targetRem);
            int k = 0;
            int sOff = leaf.entrySuffixOff;
            while (k < minRem && buf.get(sOff + k) == target[targetOff + matched + k])
                k++;

            if (k == minRem)
            {
                if (suffixLen > targetRem || (suffixLen == targetRem && inclusive))
                    return entryIdx;
                matched += k;
            }
            else
            {
                if ((buf.get(sOff + k) & 0xFF) > (target[targetOff + matched + k] & 0xFF))
                    return entryIdx;
                matched += k;
            }
            entryIdx++;
        }
        return bucketEnd;
    }

    /**
     * Finds the exclusive upper entry index in {@code 0..entryCount} of entries {@code <= target} (if {@code inclusive})
     * or {@code < target} (if {@code !inclusive}).
     */
    public static int findUpperBound(ByteBuffer buf, int secAOff, int secALen, int entryCount, int flags,
                                     byte[] target, int targetOff, int targetLen, boolean inclusive, String filePath) throws CorruptIndexException
    {
        return findLowerBound(buf, secAOff, secALen, entryCount, flags, target, targetOff, targetLen, !inclusive, filePath);
    }

    /** Reusable zero-allocation scratch state for automaton and literal substring term scans. */
    public static final class ScanState
    {
        final ParsedLeaf leaf = new ParsedLeaf();
        public int[] dfaStack = new int[256];
        byte[] secACopy = new byte[4096];
        byte[] termBuf = new byte[256];

        void ensureDfaCapacity(int needed)
        {
            if (dfaStack.length < needed)
                dfaStack = Arrays.copyOf(dfaStack, Math.max(needed, dfaStack.length * 2));
        }

        void ensureTermBufCapacity(int needed)
        {
            if (termBuf.length < needed)
                termBuf = Arrays.copyOf(termBuf, Math.max(needed, termBuf.length * 2));
        }

        byte[] copySecAToArray(ByteBuffer secA, int off, int len)
        {
            if (secACopy.length < len)
                secACopy = new byte[Math.max(len, secACopy.length * 2)];
            if (secA.hasArray() || secA.isDirect())
            {
                FastByteOperations.copy(secA, off, secACopy, 0, len);
            }
            else
            {
                ByteBuffer dup = secA.duplicate();
                dup.position(off);
                dup.get(secACopy, 0, len);
            }
            return secACopy;
        }

        public void trimIfOversized(int maxScanBytes, int maxCopyBytes)
        {
            if ((long) dfaStack.length * Integer.BYTES > maxScanBytes)
                dfaStack = new int[256];
            if (secACopy.length > maxCopyBytes)
                secACopy = new byte[4096];
            if (termBuf.length > maxCopyBytes)
                termBuf = new byte[256];
        }
    }

    /** Callback receiving the index of each accepted term in its block. */
    public interface EntryIndexVisitor
    {
        void visit(int entryIdx) throws IOException;
    }

    /** Callback receiving reconstructed term slices and entry indices without per-term array allocation. */
    public interface PathEntryVisitor
    {
        void visit(byte[] termBuf, int termLen, int entryIdx) throws IOException;
    }

    /**
     * Scans all entries of one 2-byte path-prefixed leaf block matching {@code [pathHi, pathLo] || dfa},
     * reconstructing matched keys into {@code state.termBuf} without per-term allocations.
     */
    public static void scanPathAutomaton(ByteBuffer secA, int secAOff, int secALen,
                                         int entryCount, int flags,
                                         byte pathHi, byte pathLo,
                                         V10UpperTrie.DfaLiveTable liveTable,
                                         ScanState state,
                                         PathEntryVisitor visitor,
                                         String filePath) throws IOException
    {
        if (entryCount == 0)
            return;
        if (secAOff < 0 || secALen < 3 || secALen > secA.limit() - secAOff)
            throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);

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
            scanPathAutomatonLinearBuf(secA, leaf, entryCount, prefixState1, liveTable, state, visitor, filePath);
    }

    private static void scanPathAutomatonArr(byte[] arr, int base, int secALen,
                                             int entryCount, int flags,
                                             byte pathHi, byte pathLo,
                                             V10UpperTrie.DfaLiveTable liveTable,
                                             ScanState state,
                                             PathEntryVisitor visitor,
                                             String filePath) throws IOException
    {
        ParsedLeaf leaf = state.leaf;
        leaf.parseArr(arr, base, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;
        if (bpl < 2)
        {
            scanPathAutomatonTermsArr(arr, leaf, entryCount, pathHi, pathLo, liveTable, state, visitor, filePath);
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
            scanPathAutomatonTermsArr(arr, leaf, entryCount, pathHi, pathLo, liveTable, state, visitor, filePath);
        else
            scanPathAutomatonLinearArr(arr, leaf, entryCount, prefixState1, liveTable, state, visitor, filePath);
    }

    private static void scanPathAutomatonTermsArr(byte[] arr,
                                                  ParsedLeaf leaf,
                                                  int entryCount,
                                                  byte pathHi,
                                                  byte pathLo,
                                                  V10UpperTrie.DfaLiveTable liveTable,
                                                  ScanState state,
                                                  PathEntryVisitor visitor,
                                                  String filePath) throws IOException
    {
        int bpl = leaf.blockPrefixLen;
        state.ensureTermBufCapacity(bpl + 64);
        if (bpl > 0)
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
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            prevRem = shared + suffixLen;
            int totalLen = checkKeyLen(bpl, prevRem, filePath);
            state.ensureTermBufCapacity(totalLen);
            if (suffixLen > 0)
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

    private static void scanPathAutomatonLinearBuf(ByteBuffer secA,
                                                   ParsedLeaf leaf,
                                                   int entryCount,
                                                   int prefixState1,
                                                   V10UpperTrie.DfaLiveTable liveTable,
                                                   ScanState state,
                                                   PathEntryVisitor visitor,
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
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int hdr = secA.get(curPos++) & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            if (shared != 0 && (entryIdx & (RESTART_INTERVAL - 1)) == 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntry(secA, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
                if (shared > prevRem)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                if (dfaStack.length <= shared + suffixLen)
                {
                    state.ensureDfaCapacity(shared + suffixLen + 1);
                    dfaStack = state.dfaStack;
                }
            }
            else
            {
                if (shared > prevRem || suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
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
                                if (nextBucket <= lastBucket && firstByteOfPathRestartBuf(secA, leaf, nextBucket, filePath) < nl)
                                {
                                    int lo = nextBucket + 1;
                                    int hi = lastBucket;
                                    int best = nextBucket;
                                    while (lo <= hi)
                                    {
                                        int mid = (lo + hi) >>> 1;
                                        if (firstByteOfPathRestartBuf(secA, leaf, mid, filePath) < nl)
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
                        emitPathMatchBuf(secA, leaf, entryIdx, prefixCopied, state, visitor, filePath);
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
                        emitPathMatchBuf(secA, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
            }
            entryIdx++;
        }
    }

    private static int firstByteOfPathRestartBuf(ByteBuffer secA, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPos(secA, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = secA.get(p++) & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = V10PageCursor.readVInt(secA, p, leaf.secAEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secA, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen == 0)
            return Integer.MAX_VALUE;
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
        return secA.get(p) & 0xFF;
    }

    private static int firstTwoBytesOfRestartBuf(ByteBuffer secA, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPos(secA, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = secA.get(p++) & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = V10PageCursor.readVInt(secA, p, leaf.secAEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secA, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen >= 2)
        {
            if (p + 2 > leaf.secAEnd)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
            return secA.getShort(p) & 0xFFFF;
        }
        if (suffixLen == 1)
        {
            if (p >= leaf.secAEnd)
                throw new CorruptIndexException("Invalid string leaf suffix length 1", filePath);
            return (secA.get(p) & 0xFF) << 8;
        }
        return Integer.MAX_VALUE;
    }

    private static void emitPathMatchBuf(ByteBuffer secA,
                                         ParsedLeaf leaf,
                                         int entryIdx,
                                         boolean prefixCopied,
                                         ScanState state,
                                         PathEntryVisitor visitor,
                                         String filePath) throws IOException
    {
        if (!prefixCopied)
        {
            state.ensureTermBufCapacity(leaf.blockPrefixLen + 64);
            FastByteOperations.copy(secA, leaf.blockPrefixOff, state.termBuf, 0, leaf.blockPrefixLen);
        }
        int totalLen = decodeEntryIntoTermBuf(secA, leaf, entryIdx, state, filePath);
        visitor.visit(state.termBuf, totalLen, entryIdx);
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
            pos = idx == startIdx ? leaf.decodeRestartEntry(secA, pos, filePath) : leaf.decodeEntry(secA, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            int remTotal = shared + suffixLen;
            totalLen = checkKeyLen(bpl, remTotal, filePath);
            prevRem = remTotal;
            state.ensureTermBufCapacity(totalLen);
            if (suffixLen > 0)
                FastByteOperations.copy(secA, leaf.entrySuffixOff, state.termBuf, bpl + shared, suffixLen);
        }
        return totalLen;
    }

    private static void scanPathAutomatonLinearArr(byte[] arr,
                                                   ParsedLeaf leaf,
                                                   int entryCount,
                                                   int prefixState1,
                                                   V10UpperTrie.DfaLiveTable liveTable,
                                                   ScanState state,
                                                   PathEntryVisitor visitor,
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
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int hdr = arr[curPos++] & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            if (shared != 0 && (entryIdx & (RESTART_INTERVAL - 1)) == 0)
                throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntryArr(arr, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
                if (shared > prevRem)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                if (dfaStack.length <= shared + suffixLen)
                {
                    state.ensureDfaCapacity(shared + suffixLen + 1);
                    dfaStack = state.dfaStack;
                }
            }
            else
            {
                if (shared > prevRem || suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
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
                                if (nextBucket <= lastBucket && firstByteOfPathRestartArr(arr, leaf, nextBucket, filePath) < nl)
                                {
                                    int lo = nextBucket + 1;
                                    int hi = lastBucket;
                                    int best = nextBucket;
                                    while (lo <= hi)
                                    {
                                        int mid = (lo + hi) >>> 1;
                                        if (firstByteOfPathRestartArr(arr, leaf, mid, filePath) < nl)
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
                        emitPathMatchArr(arr, leaf, entryIdx, prefixCopied, state, visitor, filePath);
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
                        emitPathMatchArr(arr, leaf, entryIdx, prefixCopied, state, visitor, filePath);
                        prefixCopied = true;
                    }
                }
            }
            entryIdx++;
        }
    }

    private static int firstByteOfPathRestartArr(byte[] arr, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPosArr(arr, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = arr[p++] & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = readVIntArr(arr, p, leaf.secAEnd, filePath);
            p += unsignedVIntSizeArr(arr, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen == 0)
            return Integer.MAX_VALUE;
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
        return arr[p] & 0xFF;
    }

    private static int firstTwoBytesOfRestartArr(byte[] arr, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPosArr(arr, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = arr[p++] & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = readVIntArr(arr, p, leaf.secAEnd, filePath);
            p += unsignedVIntSizeArr(arr, p);
            if (ext < 0 || ext > leaf.secAEnd - p - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length", filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen >= 2)
        {
            if (p + 2 > leaf.secAEnd)
                throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
            return ByteArrayUtil.getShort(arr, p) & 0xFFFF;
        }
        if (suffixLen == 1)
        {
            if (p >= leaf.secAEnd)
                throw new CorruptIndexException("Invalid string leaf suffix length 1", filePath);
            return (arr[p] & 0xFF) << 8;
        }
        return Integer.MAX_VALUE;
    }

    private static void emitPathMatchArr(byte[] arr,
                                         ParsedLeaf leaf,
                                         int entryIdx,
                                         boolean prefixCopied,
                                         ScanState state,
                                         PathEntryVisitor visitor,
                                         String filePath) throws IOException
    {
        if (!prefixCopied)
        {
            state.ensureTermBufCapacity(leaf.blockPrefixLen + 64);
            System.arraycopy(arr, leaf.blockPrefixOff, state.termBuf, 0, leaf.blockPrefixLen);
        }
        int totalLen = decodeEntryIntoTermBufArr(arr, leaf, entryIdx, state, filePath);
        visitor.visit(state.termBuf, totalLen, entryIdx);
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
            pos = idx == startIdx ? leaf.decodeRestartEntryArr(arr, pos, filePath) : leaf.decodeEntryArr(arr, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
            int remTotal = shared + suffixLen;
            totalLen = checkKeyLen(bpl, remTotal, filePath);
            prevRem = remTotal;
            state.ensureTermBufCapacity(totalLen);
            if (suffixLen > 0)
                System.arraycopy(arr, leaf.entrySuffixOff, state.termBuf, bpl + shared, suffixLen);
        }
        return totalLen;
    }

    /**
     * Visits the index of each entry {@code [fromIdx, toIdx)} of a string leaf block whose bytes contain
     * {@code needle} (at least 2 bytes), using block-prefix and front-coded match reuse together with an
     * 8-byte SWAR suffix scan.
     */
    public static void scanLiteralContains(ByteBuffer secA, int secAOff, int secALen,
                                           int entryCount, int flags,
                                           int fromIdx, int toIdx,
                                           byte[] needle,
                                           ScanState state,
                                           EntryIndexVisitor visitor,
                                           String filePath) throws IOException
    {
        if (needle.length < 2)
            throw new IllegalArgumentException("Literal contains needle must be at least 2 bytes");
        if (entryCount == 0 || fromIdx >= toIdx)
            return;
        if (secAOff < 0 || secALen < 3 || secALen > secA.limit() - secAOff)
            throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);
        if (secA.hasArray())
        {
            scanLiteralContainsArr(secA.array(), secA.arrayOffset() + secAOff, secALen, entryCount, flags,
                                   fromIdx, toIdx, needle, state, visitor, filePath);
            return;
        }
        byte[] arr = state.copySecAToArray(secA, secAOff, secALen);
        scanLiteralContainsArr(arr, 0, secALen, entryCount, flags,
                               fromIdx, toIdx, needle, state, visitor, filePath);
    }

    private static void scanLiteralContainsArr(byte[] arr, int base, int secALen,
                                               int entryCount, int flags,
                                               int fromIdx, int toIdx,
                                               byte[] needle,
                                               ScanState state,
                                               EntryIndexVisitor visitor,
                                               String filePath) throws IOException
    {
        ParsedLeaf leaf = state.leaf;
        leaf.parseArr(arr, base, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;
        int needleLen = needle.length;
        byte b0 = needle[0];
        byte bLast = needle[needleLen - 1];
        long pattern0 = SWAR_LO_BYTES * (b0 & 0xFFL);

        if (bpl >= needleLen && findLiteralArr(arr, leaf.blockPrefixOff, bpl, needle, needleLen, b0, bLast, pattern0) >= 0)
        {
            for (int i = fromIdx; i < toIdx; i++)
                visitor.visit(i);
            return;
        }

        if (bpl > 0)
        {
            state.ensureTermBufCapacity(bpl);
            System.arraycopy(arr, leaf.blockPrefixOff, state.termBuf, 0, bpl);
        }
        byte[] termBuf = state.termBuf;

        int startBucket = fromIdx >>> 3;
        int entryIdx = startBucket << 3;
        int curPos = leaf.restartPosArr(arr, startBucket, filePath);
        int secAEnd = leaf.secAEnd;
        int matchedAt = Integer.MAX_VALUE;
        int prevRem = 0;

        while (entryIdx < toIdx)
        {
            if ((entryIdx & 7) == 0)
                prevRem = 0;
            if (curPos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int hdr = arr[curPos++] & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntryArr(arr, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
            }
            else
            {
                if (suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                ep = curPos;
                curPos += suffixLen;
            }
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared >= matchedAt)
            {
                if (entryIdx >= fromIdx)
                    visitor.visit(entryIdx);
            }
            else
            {
                matchedAt = Integer.MAX_VALUE;
                int prefixLen = bpl + shared;
                if (prefixLen > 0 && suffixLen > 0 && prefixLen + suffixLen >= needleLen)
                {
                    int sMin = Math.max(0, prefixLen - needleLen + 1);
                    int sMax = Math.min(prefixLen - 1, prefixLen + suffixLen - needleLen);
                    for (int s = sMin; s <= sMax; s++)
                    {
                        if (termBuf[s] != b0)
                            continue;
                        int inPrefix = prefixLen - s;
                        if (arr[ep + needleLen - inPrefix - 1] != bLast)
                            continue;
                        int j = 1;
                        while (j < inPrefix && termBuf[s + j] == needle[j])
                            j++;
                        if (j == inPrefix)
                        {
                            int k = 0;
                            int rem = needleLen - inPrefix;
                            while (k < rem && arr[ep + k] == needle[inPrefix + k])
                                k++;
                            if (k == rem)
                            {
                                matchedAt = s + needleLen - bpl;
                                break;
                            }
                        }
                    }
                }

                if (matchedAt == Integer.MAX_VALUE && suffixLen >= needleLen)
                {
                    int foundOff = findLiteralArr(arr, ep, suffixLen, needle, needleLen, b0, bLast, pattern0);
                    if (foundOff >= 0)
                        matchedAt = shared + foundOff + needleLen;
                }

                if (matchedAt != Integer.MAX_VALUE && entryIdx >= fromIdx)
                    visitor.visit(entryIdx);

                if ((entryIdx & 7) != 7 && entryIdx + 1 < toIdx)
                {
                    int needRem = Math.min(remTotal, matchedAt);
                    int copyLen = needRem - shared;
                    if (copyLen > 0)
                    {
                        int needed = bpl + needRem;
                        if (termBuf.length < needed)
                        {
                            state.ensureTermBufCapacity(needed);
                            termBuf = state.termBuf;
                        }
                        System.arraycopy(arr, ep, termBuf, bpl + shared, copyLen);
                    }
                }
            }
            entryIdx++;
        }
    }

    /**
     * Returns the first offset relative to {@code off} where {@code needle[0..needleLen)} ({@code needleLen >= 2})
     * occurs inside {@code arr[off..off+len)}, or {@code -1} if absent.
     */
    private static int findLiteralArr(byte[] arr, int off, int len,
                                      byte[] needle, int needleLen,
                                      byte b0, byte bLast, long pattern0)
    {
        int endSearch = off + len - needleLen + 1;
        int p = off;
        while (p + Long.BYTES <= endSearch)
        {
            long word = (long) LONG_LE.get(arr, p);
            long x = word ^ pattern0;
            // Borrow-free zero-byte lane mask setting bit 7 of each byte lane iff that lane in x is 0x00.
            long hasZero = ~(((x & SWAR_7F) + SWAR_7F) | x | SWAR_7F);
            while (hasZero != 0L)
            {
                int pos = p + (Long.numberOfTrailingZeros(hasZero) >>> 3);
                if (matchesNeedleArr(arr, pos, needle, needleLen, b0, bLast))
                    return pos - off;
                hasZero &= hasZero - 1L;
            }
            p += Long.BYTES;
        }
        while (p < endSearch)
        {
            if (matchesNeedleArr(arr, p, needle, needleLen, b0, bLast))
                return p - off;
            p++;
        }
        return -1;
    }

    private static boolean matchesNeedleArr(byte[] arr, int pos, byte[] needle, int needleLen, byte b0, byte bLast)
    {
        if (arr[pos] != b0 || arr[pos + needleLen - 1] != bLast)
            return false;
        for (int j = 1; j < needleLen - 1; j++)
        {
            if (arr[pos + j] != needle[j])
                return false;
        }
        return true;
    }

    /**
     * Visits the index of each entry {@code [fromIdx, toIdx)} of a string leaf block that the automaton accepts.
     */
    public static void scanAutomatonTerms(ByteBuffer secA, int secAOff, int secALen,
                                          int entryCount, int flags,
                                          int fromIdx, int toIdx,
                                          CompiledAutomaton automaton,
                                          ScanState state,
                                          EntryIndexVisitor visitor,
                                          String filePath) throws IOException
    {
        scanAutomatonTerms(secA, secAOff, secALen, entryCount, flags, fromIdx, toIdx, automaton, null, state, visitor, filePath);
    }

    static void scanAutomatonTerms(ByteBuffer secA, int secAOff, int secALen,
                                   int entryCount, int flags,
                                   int fromIdx, int toIdx,
                                   CompiledAutomaton automaton,
                                   @Nullable V10UpperTrie.DfaLiveTable liveTable,
                                   ScanState state,
                                   EntryIndexVisitor visitor,
                                   String filePath) throws IOException
    {
        if (entryCount == 0 || fromIdx >= toIdx || automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
            return;
        if (secAOff < 0 || secALen < 3 || secALen > secA.limit() - secAOff)
            throw new CorruptIndexException("Invalid string leaf Section A bounds: entryCount=" + entryCount + ", secALen=" + secALen, filePath);

        if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE)
        {
            byte[] single = automaton.term.bytes;
            int sOff = automaton.term.offset;
            int sLen = automaton.term.length;
            int idx = findExact(secA, secAOff, secALen, entryCount, flags, single, sOff, sLen, filePath);
            if (idx >= fromIdx && idx < toIdx)
                visitor.visit(idx);
            return;
        }

        if (secA.hasArray())
        {
            scanAutomatonTermsArr(secA.array(), secA.arrayOffset() + secAOff, secALen, entryCount, flags,
                                  fromIdx, toIdx, automaton, liveTable, state, visitor, filePath);
            return;
        }

        // Direct ByteBuffer path avoids copying unread bytes in restart-pruned blocks
        // and keeps monomorphic DirectByteBuffer access.
        ParsedLeaf leaf = state.leaf;
        leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;

        ByteRunAutomaton dfa = automaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL ? null : automaton.runAutomaton;
        int prefixState = 0;
        if (dfa != null)
        {
            int bpOff = leaf.blockPrefixOff;
            if (liveTable != null)
            {
                short[] ascii = liveTable.asciiTrans;
                for (int j = 0; j < bpl; j++)
                {
                    int b = secA.get(bpOff + j) & 0xFF;
                    prefixState = (ascii != null && b < 128) ? ascii[(prefixState << 7) | b] : liveTable.stepLive(prefixState, b);
                    if (prefixState == -1)
                        return;
                }
            }
            else
            {
                for (int j = 0; j < bpl; j++)
                {
                    prefixState = dfa.step(prefixState, secA.get(bpOff + j) & 0xFF);
                    if (prefixState == -1)
                        return;
                }
            }
        }

        if (dfa != null && liveTable != null)
        {
            scanAutomatonLinearBuf(secA, leaf, fromIdx, toIdx, prefixState, liveTable, state, visitor, filePath);
            return;
        }

        byte[] arr = state.copySecAToArray(secA, secAOff, secALen);
        scanAutomatonTermsArr(arr, 0, secALen, entryCount, flags, fromIdx, toIdx, automaton, liveTable, state, visitor, filePath);
    }

    private static void scanAutomatonTermsArr(byte[] arr, int base, int secALen,
                                              int entryCount, int flags,
                                              int fromIdx, int toIdx,
                                              CompiledAutomaton automaton,
                                              @Nullable V10UpperTrie.DfaLiveTable liveTable,
                                              ScanState state,
                                              EntryIndexVisitor visitor,
                                              String filePath) throws IOException
    {
        ParsedLeaf leaf = state.leaf;
        leaf.parseArr(arr, base, secALen, entryCount, flags, filePath);
        int bpl = leaf.blockPrefixLen;

        ByteRunAutomaton dfa = automaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL ? null : automaton.runAutomaton;
        int prefixState = 0;
        if (dfa != null)
        {
            int bpOff = leaf.blockPrefixOff;
            if (liveTable != null)
            {
                short[] ascii = liveTable.asciiTrans;
                for (int j = 0; j < bpl; j++)
                {
                    int b = arr[bpOff + j] & 0xFF;
                    prefixState = (ascii != null && b < 128) ? ascii[(prefixState << 7) | b] : liveTable.stepLive(prefixState, b);
                    if (prefixState == -1)
                        return;
                }
            }
            else
            {
                for (int j = 0; j < bpl; j++)
                {
                    prefixState = dfa.step(prefixState, arr[bpOff + j] & 0xFF);
                    if (prefixState == -1)
                        return;
                }
            }
        }

        if (dfa == null)
        {
            for (int i = fromIdx; i < toIdx; i++)
                visitor.visit(i);
            return;
        }

        if (liveTable != null)
        {
            scanAutomatonLinearArr(arr, leaf, fromIdx, toIdx, prefixState, liveTable, state, visitor, filePath);
            return;
        }

        int startBucket = fromIdx / RESTART_INTERVAL;
        int entryIdx = startBucket * RESTART_INTERVAL;
        int pos = leaf.restartPosArr(arr, startBucket, filePath);
        state.dfaStack[0] = prefixState;
        int liveDepth = 0;
        int prevRem = 0;

        while (entryIdx < toIdx)
        {
            if ((entryIdx & (RESTART_INTERVAL - 1)) == 0)
                prevRem = 0;
            pos = (entryIdx & (RESTART_INTERVAL - 1)) == 0
                  ? leaf.decodeRestartEntryArr(arr, pos, filePath)
                  : leaf.decodeEntryArr(arr, pos, filePath);
            int shared = leaf.entryShared;
            int suffixLen = leaf.entrySuffixLen;
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared <= liveDepth)
            {
                state.ensureDfaCapacity(remTotal + 1);
                int dfaState = state.dfaStack[shared];
                int ep = leaf.entrySuffixOff;
                int reached = shared;
                for (int j = 0; j < suffixLen; j++)
                {
                    dfaState = dfa.step(dfaState, arr[ep + j] & 0xFF);
                    if (dfaState == -1)
                        break;
                    reached = shared + 1 + j;
                    state.dfaStack[reached] = dfaState;
                }
                liveDepth = reached;

                if (reached == remTotal && entryIdx >= fromIdx && dfa.isAccept(dfaState))
                    visitor.visit(entryIdx);
            }
            entryIdx++;
        }
    }

    /**
     * Linear front-coded DFA scan over a direct {@link ByteBuffer}.
     * Skips entries whose {@code shared > liveDepth} without stepping the DFA, and exits the block
     * when a dead byte at {@code shared == 0} has no greater live byte.
     */
    private static void scanAutomatonLinearBuf(ByteBuffer secA,
                                               ParsedLeaf leaf,
                                               int fromIdx,
                                               int toIdx,
                                               int prefixState,
                                               V10UpperTrie.DfaLiveTable liveTable,
                                               ScanState state,
                                               EntryIndexVisitor visitor,
                                               String filePath) throws IOException
    {
        int startBucket = fromIdx >>> 3;
        int lastBucket = (toIdx - 1) >>> 3;
        int entryIdx = startBucket << 3;
        int curPos = leaf.restartPos(secA, startBucket, filePath);
        int secAEnd = leaf.secAEnd;
        int[] dfaStack = state.dfaStack;
        dfaStack[0] = prefixState;
        short[] ascii = liveTable.asciiTrans;
        boolean[] accept = liveTable.accept;
        int liveDepth = 0;
        int prevRem = 0;

        while (entryIdx < toIdx)
        {
            if ((entryIdx & 7) == 0)
                prevRem = 0;
            if (curPos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int hdr = secA.get(curPos++) & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntry(secA, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
            }
            else
            {
                if (suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                ep = curPos;
                curPos += suffixLen;
            }
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared <= liveDepth)
            {
                if (dfaStack.length <= remTotal)
                {
                    state.ensureDfaCapacity(remTotal + 1);
                    dfaStack = state.dfaStack;
                }
                int s = dfaStack[shared];
                int reached = shared;
                boolean jumped = false;
                for (int j = 0; j < suffixLen; j++)
                {
                    int b = secA.get(ep + j) & 0xFF;
                    int ns = (ascii != null && b < 128) ? ascii[(s << 7) | b] : liveTable.stepLive(s, b);
                    if (ns == -1)
                    {
                        if (reached == 0)
                        {
                            int nl = liveTable.nextLiveByteAfterFast(prefixState, b);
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
                                entryIdx = best << 3;
                                curPos = leaf.restartPos(secA, best, filePath);
                                prevRem = 0;
                                liveDepth = 0;
                                jumped = true;
                            }
                        }
                        break;
                    }
                    reached++;
                    dfaStack[reached] = ns;
                    s = ns;
                }
                if (jumped)
                    continue;
                liveDepth = reached;

                if (reached == remTotal && entryIdx >= fromIdx && accept[s])
                    visitor.visit(entryIdx);
            }
            entryIdx++;
        }
    }

    private static int firstByteOfRestartBuf(ByteBuffer secA, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPos(secA, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = secA.get(p++) & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = V10PageCursor.readVInt(secA, p, leaf.secAEnd, filePath);
            p += V10PageCursor.unsignedVIntSize(secA, p);
            if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen > leaf.secAEnd - p)
            throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
        if (suffixLen == 0)
            return -1;
        return secA.get(p) & 0xFF;
    }

    /**
     * Linear front-coded DFA scan over a {@code byte[]} Section A slice.
     */
    private static void scanAutomatonLinearArr(byte[] arr,
                                               ParsedLeaf leaf,
                                               int fromIdx,
                                               int toIdx,
                                               int prefixState,
                                               V10UpperTrie.DfaLiveTable liveTable,
                                               ScanState state,
                                               EntryIndexVisitor visitor,
                                               String filePath) throws IOException
    {
        int startBucket = fromIdx >>> 3;
        int lastBucket = (toIdx - 1) >>> 3;
        int entryIdx = startBucket << 3;
        int curPos = leaf.restartPosArr(arr, startBucket, filePath);
        int secAEnd = leaf.secAEnd;
        int[] dfaStack = state.dfaStack;
        dfaStack[0] = prefixState;
        short[] ascii = liveTable.asciiTrans;
        boolean[] accept = liveTable.accept;
        int liveDepth = 0;
        int prevRem = 0;

        while (entryIdx < toIdx)
        {
            if ((entryIdx & 7) == 0)
                prevRem = 0;
            if (curPos >= secAEnd)
                throw new CorruptIndexException("Truncated string leaf bucket", filePath);
            int hdr = arr[curPos++] & 0xFF;
            int shared = hdr >>> 4;
            int suffixLen = hdr & 0x0F;
            int ep;
            if (shared == 15 || suffixLen == 15)
            {
                curPos = leaf.decodeEntryArr(arr, curPos - 1, filePath);
                shared = leaf.entryShared;
                suffixLen = leaf.entrySuffixLen;
                ep = leaf.entrySuffixOff;
            }
            else
            {
                if (suffixLen > secAEnd - curPos)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                ep = curPos;
                curPos += suffixLen;
            }
            if (shared > prevRem)
                throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);

            int remTotal = shared + suffixLen;
            prevRem = remTotal;

            if (shared <= liveDepth)
            {
                if (dfaStack.length <= remTotal)
                {
                    state.ensureDfaCapacity(remTotal + 1);
                    dfaStack = state.dfaStack;
                }
                int s = dfaStack[shared];
                int reached = shared;
                boolean jumped = false;
                for (int j = 0; j < suffixLen; j++)
                {
                    int b = arr[ep + j] & 0xFF;
                    int ns = (ascii != null && b < 128) ? ascii[(s << 7) | b] : liveTable.stepLive(s, b);
                    if (ns == -1)
                    {
                        if (reached == 0)
                        {
                            int nl = liveTable.nextLiveByteAfterFast(prefixState, b);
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
                                entryIdx = best << 3;
                                curPos = leaf.restartPosArr(arr, best, filePath);
                                prevRem = 0;
                                liveDepth = 0;
                                jumped = true;
                            }
                        }
                        break;
                    }
                    reached++;
                    dfaStack[reached] = ns;
                    s = ns;
                }
                if (jumped)
                    continue;
                liveDepth = reached;

                if (reached == remTotal && entryIdx >= fromIdx && accept[s])
                    visitor.visit(entryIdx);
            }
            entryIdx++;
        }
    }

    private static int firstByteOfRestartArr(byte[] arr, ParsedLeaf leaf, int restartIdx, String filePath) throws CorruptIndexException
    {
        int p = leaf.restartPosArr(arr, restartIdx, filePath);
        if (p >= leaf.secAEnd)
            throw new CorruptIndexException("Truncated string leaf restart entry", filePath);
        int hdr = arr[p++] & 0xFF;
        if ((hdr >>> 4) != 0)
            throw new CorruptIndexException("Invalid non-zero shared prefix at string leaf restart", filePath);
        int suffixLen = hdr & 0x0F;
        if (suffixLen == 15)
        {
            int ext = readVIntArr(arr, p, leaf.secAEnd, filePath);
            p += unsignedVIntSizeArr(arr, p);
            if (ext < 0 || ext > Integer.MAX_VALUE - 15)
                throw new CorruptIndexException("Invalid string leaf suffix length overflow: " + ext, filePath);
            suffixLen = 15 + ext;
        }
        if (suffixLen > leaf.secAEnd - p)
            throw new CorruptIndexException("Invalid string leaf suffix length " + suffixLen, filePath);
        if (suffixLen == 0)
            return -1;
        return arr[p] & 0xFF;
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
        long retval = firstByte & (0xFF >>> (extra + 1));
        for (int i = 1; i <= extra; i++)
            retval = (retval << 8) | (arr[off + i] & 0xFF);
        if (retval > Integer.MAX_VALUE)
            throw new CorruptIndexException("VInt overflow at offset " + off + ": " + retval, filePath);
        return (int) retval;
    }

    private static int unsignedVIntSizeArr(byte[] arr, int off)
    {
        byte firstByte = arr[off];
        return firstByte >= 0 ? 1 : 1 + Integer.numberOfLeadingZeros(~(firstByte << 24));
    }

    /**
     * Lazy term decoder stepping through {@code [fromIdx, toIdx)} in ascending or descending order,
     * filtering LIKE automata directly on slices before copying matching terms.
     */
    public static final class TermCursor
    {
        private final ParsedLeaf leaf = new ParsedLeaf();
        private ByteBuffer buf;
        private String filePath;

        private boolean ascending;
        private int fromIdx;
        private int toIdx;
        private int entryCount;

        // Ascending sequential state
        private int curIdx;
        private int curPos;
        private int prevRemLen;
        private byte[] keyBuf = new byte[128];

        // Descending 8-entry restart-bucket state (stores only accepted terms)
        private int descBucket;
        private int descPosInBucket;
        private final byte[][] bucketTerms = new byte[RESTART_INTERVAL][];
        private final int[] bucketIndices = new int[RESTART_INTERVAL];

        private byte[] matchedTerm;
        private int matchedEntryIdx = -1;
        private int curTermLen = 0;

        /**
         * Resets this cursor for zero-allocation forward iteration starting directly on {@code fromIdx}.
         * After returning, {@link #hasCurrent()} is {@code true} iff {@code fromIdx < entryCount}, and
         * {@link #currentBuffer()} / {@link #currentLength()} expose the reconstructed key without copying.
         */
        public void reset(ByteBuffer secA, int secAOff, int secALen, int entryCount, int flags,
                          int fromIdx, String filePath) throws CorruptIndexException
        {
            this.buf = secA;
            this.entryCount = entryCount;
            this.fromIdx = fromIdx;
            this.toIdx = entryCount;
            this.ascending = true;
            this.filePath = filePath;
            this.matchedTerm = null;
            this.matchedEntryIdx = -1;
            this.curTermLen = 0;
            if (fromIdx >= entryCount || entryCount == 0)
            {
                this.curIdx = entryCount;
                return;
            }

            leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);
            if (keyBuf.length < leaf.blockPrefixLen)
                keyBuf = new byte[Math.max(leaf.blockPrefixLen, keyBuf.length * 2)];
            if (leaf.blockPrefixLen > 0)
                FastByteOperations.copy(secA, leaf.blockPrefixOff, keyBuf, 0, leaf.blockPrefixLen);

            int restartIdx = fromIdx >>> 3;
            int idx = restartIdx << 3;
            curPos = leaf.decodeRestartEntry(secA, leaf.restartPos(secA, restartIdx, filePath), filePath);
            prevRemLen = leaf.entrySuffixLen;
            curTermLen = checkKeyLen(leaf.blockPrefixLen, prevRemLen, filePath);
            if (keyBuf.length < curTermLen)
                keyBuf = Arrays.copyOf(keyBuf, Math.max(curTermLen, keyBuf.length * 2));
            if (leaf.entrySuffixLen > 0)
                FastByteOperations.copy(secA, leaf.entrySuffixOff, keyBuf, leaf.blockPrefixLen, leaf.entrySuffixLen);
            idx++;
            while (idx <= fromIdx)
            {
                curPos = leaf.decodeEntry(secA, curPos, filePath);
                if (leaf.entryShared < 0 || leaf.entryShared > prevRemLen)
                    throw new CorruptIndexException("Invalid string leaf shared length", filePath);
                prevRemLen = leaf.entryShared + leaf.entrySuffixLen;
                int prefixLen = leaf.blockPrefixLen + leaf.entryShared;
                curTermLen = checkKeyLen(prefixLen, leaf.entrySuffixLen, filePath);
                if (keyBuf.length < curTermLen)
                    keyBuf = Arrays.copyOf(keyBuf, Math.max(curTermLen, keyBuf.length * 2));
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(secA, leaf.entrySuffixOff, keyBuf, prefixLen, leaf.entrySuffixLen);
                idx++;
            }
            this.matchedEntryIdx = fromIdx;
            this.curIdx = fromIdx + 1;
        }

        public boolean hasCurrent()
        {
            return matchedEntryIdx >= 0 && matchedEntryIdx < toIdx;
        }

        /**
         * Advances one entry forward in zero-allocation mode, updating {@link #currentBuffer()},
         * {@link #currentLength()}, and {@link #currentEntryIdx()}.
         */
        public boolean next() throws CorruptIndexException
        {
            if (curIdx >= toIdx)
            {
                matchedEntryIdx = toIdx;
                return false;
            }
            int idx = curIdx++;
            if ((idx & (RESTART_INTERVAL - 1)) == 0)
            {
                curPos = leaf.decodeRestartEntry(buf, curPos, filePath);
                prevRemLen = leaf.entrySuffixLen;
                curTermLen = checkKeyLen(leaf.blockPrefixLen, prevRemLen, filePath);
                if (keyBuf.length < curTermLen)
                    keyBuf = Arrays.copyOf(keyBuf, Math.max(curTermLen, keyBuf.length * 2));
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, keyBuf, leaf.blockPrefixLen, leaf.entrySuffixLen);
            }
            else
            {
                curPos = leaf.decodeEntry(buf, curPos, filePath);
                if (leaf.entryShared < 0 || leaf.entryShared > prevRemLen)
                    throw new CorruptIndexException("Invalid string leaf shared length", filePath);
                prevRemLen = leaf.entryShared + leaf.entrySuffixLen;
                int prefixLen = leaf.blockPrefixLen + leaf.entryShared;
                curTermLen = checkKeyLen(prefixLen, leaf.entrySuffixLen, filePath);
                if (keyBuf.length < curTermLen)
                    keyBuf = Arrays.copyOf(keyBuf, Math.max(curTermLen, keyBuf.length * 2));
                if (leaf.entrySuffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, keyBuf, prefixLen, leaf.entrySuffixLen);
            }
            matchedEntryIdx = idx;
            return true;
        }

        public void clear()
        {
            buf = null;
        }

        public byte[] currentBuffer()
        {
            return keyBuf;
        }

        public int currentLength()
        {
            return curTermLen;
        }

        public void reset(ByteBuffer secA, int secAOff, int secALen, int entryCount, int flags,
                          int fromIdx, int toIdx, boolean ascending, String filePath) throws CorruptIndexException
        {
            this.buf = secA;
            this.entryCount = entryCount;
            this.fromIdx = fromIdx;
            this.toIdx = toIdx;
            this.ascending = ascending;
            this.filePath = filePath;
            this.matchedTerm = null;
            this.matchedEntryIdx = -1;
            if (fromIdx >= toIdx)
                return;

            leaf.parse(secA, secAOff, secALen, entryCount, flags, filePath);
            if (keyBuf.length < leaf.blockPrefixLen + 64)
                keyBuf = new byte[Math.max(leaf.blockPrefixLen + 64, keyBuf.length * 2)];
            if (leaf.blockPrefixLen > 0)
                FastByteOperations.copy(secA, leaf.blockPrefixOff, keyBuf, 0, leaf.blockPrefixLen);

            if (ascending)
            {
                int startBucket = fromIdx / RESTART_INTERVAL;
                this.curIdx = startBucket * RESTART_INTERVAL;
                this.curPos = leaf.restartPos(secA, startBucket, filePath);
                this.prevRemLen = 0;
            }
            else
            {
                this.descBucket = (toIdx - 1) / RESTART_INTERVAL;
                this.descPosInBucket = -1;
            }
        }

        public boolean next(@Nullable CompiledAutomaton automaton) throws CorruptIndexException
        {
            if (fromIdx >= toIdx)
                return false;
            return ascending ? nextAsc(automaton) : nextDesc(automaton);
        }

        public byte[] currentTerm()
        {
            return matchedTerm;
        }

        public int currentEntryIdx()
        {
            return matchedEntryIdx;
        }

        /**
         * Decodes the term at {@code entryIdx} directly from its restart bucket.
         */
        public byte[] decodeAt(int entryIdx) throws CorruptIndexException
        {
            if (entryIdx < 0 || entryIdx >= entryCount)
                throw new CorruptIndexException("Invalid string leaf entryIdx " + entryIdx + " for entryCount " + entryCount, filePath);
            int bucket = entryIdx / RESTART_INTERVAL;
            int startIdx = bucket * RESTART_INTERVAL;
            int pos = leaf.restartPos(buf, bucket, filePath);
            int prevLen = 0;
            int totalLen = leaf.blockPrefixLen;
            for (int idx = startIdx; idx <= entryIdx; idx++)
            {
                pos = leaf.decodeEntry(buf, pos, filePath);
                int shared = leaf.entryShared;
                int suffixLen = leaf.entrySuffixLen;
                if (shared > prevLen)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                int remLen = shared + suffixLen;
                prevLen = remLen;
                totalLen = leaf.blockPrefixLen + remLen;
                if (keyBuf.length < totalLen)
                    keyBuf = Arrays.copyOf(keyBuf, Math.max(totalLen, keyBuf.length * 2));
                if (suffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, keyBuf, leaf.blockPrefixLen + shared, suffixLen);
            }
            return Arrays.copyOf(keyBuf, totalLen);
        }

        private boolean nextAsc(@Nullable CompiledAutomaton automaton) throws CorruptIndexException
        {
            while (curIdx < toIdx)
            {
                curPos = leaf.decodeEntry(buf, curPos, filePath);
                int shared = leaf.entryShared;
                int suffixLen = leaf.entrySuffixLen;
                if (shared > prevRemLen)
                    throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);

                int remLen = shared + suffixLen;
                prevRemLen = remLen;
                int totalLen = leaf.blockPrefixLen + remLen;
                if (keyBuf.length < totalLen)
                    keyBuf = Arrays.copyOf(keyBuf, Math.max(totalLen, keyBuf.length * 2));
                if (suffixLen > 0)
                    FastByteOperations.copy(buf, leaf.entrySuffixOff, keyBuf, leaf.blockPrefixLen + shared, suffixLen);

                int idx = curIdx++;
                if (idx >= fromIdx && (automaton == null || LikePatterns.accepts(automaton, keyBuf, 0, totalLen)))
                {
                    matchedTerm = Arrays.copyOf(keyBuf, totalLen);
                    matchedEntryIdx = idx;
                    return true;
                }
            }
            return false;
        }

        private boolean nextDesc(@Nullable CompiledAutomaton automaton) throws CorruptIndexException
        {
            int minBucket = fromIdx / RESTART_INTERVAL;
            while (true)
            {
                if (descPosInBucket >= 0)
                {
                    matchedTerm = bucketTerms[descPosInBucket];
                    matchedEntryIdx = bucketIndices[descPosInBucket];
                    bucketTerms[descPosInBucket] = null;
                    descPosInBucket--;
                    return true;
                }
                if (descBucket < minBucket)
                    return false;

                int bucket = descBucket--;
                int startIdx = bucket * RESTART_INTERVAL;
                int endIdx = Math.min(Math.min(startIdx + RESTART_INTERVAL, entryCount), toIdx);
                int pos = leaf.restartPos(buf, bucket, filePath);
                int prevLen = 0;
                int count = 0;
                for (int idx = startIdx; idx < endIdx; idx++)
                {
                    pos = leaf.decodeEntry(buf, pos, filePath);
                    int shared = leaf.entryShared;
                    int suffixLen = leaf.entrySuffixLen;
                    if (shared > prevLen)
                        throw new CorruptIndexException("Invalid string leaf entry lengths", filePath);
                    int remLen = shared + suffixLen;
                    prevLen = remLen;
                    int totalLen = leaf.blockPrefixLen + remLen;
                    if (keyBuf.length < totalLen)
                        keyBuf = Arrays.copyOf(keyBuf, Math.max(totalLen, keyBuf.length * 2));
                    if (suffixLen > 0)
                        FastByteOperations.copy(buf, leaf.entrySuffixOff, keyBuf, leaf.blockPrefixLen + shared, suffixLen);

                    if (idx >= fromIdx && (automaton == null || LikePatterns.accepts(automaton, keyBuf, 0, totalLen)))
                    {
                        bucketTerms[count] = Arrays.copyOf(keyBuf, totalLen);
                        bucketIndices[count] = idx;
                        count++;
                    }
                }
                descPosInBucket = count - 1;
            }
        }
    }

    private static boolean equalsBuf(ByteBuffer buf, int bufOff, byte[] arr, int arrOff, int len)
    {
        int i = 0;
        while (i + 8 <= len)
        {
            if (buf.getLong(bufOff + i) != ByteArrayUtil.getLong(arr, arrOff + i))
                return false;
            i += 8;
        }
        while (i < len)
        {
            if (buf.get(bufOff + i) != arr[arrOff + i])
                return false;
            i++;
        }
        return true;
    }

    private static int commonPrefix(byte[] a, int aOff, int aLen, byte[] b, int bOff, int bLen)
    {
        int m = Arrays.mismatch(a, aOff, aOff + aLen, b, bOff, bOff + bLen);
        return m < 0 ? Math.min(aLen, bLen) : m;
    }

    private static int commonPrefixBuf(ByteBuffer buf, int bufOff, int bufLen, byte[] b, int bOff, int bLen)
    {
        int lim = Math.min(bufLen, bLen);
        int i = 0;
        while (i < lim && buf.get(bufOff + i) == b[bOff + i])
            i++;
        return i;
    }
}
