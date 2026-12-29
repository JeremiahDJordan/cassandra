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
import java.nio.ByteOrder;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Self-framing two-section big-endian leaf block codec with zero-copy {@link ByteBuffer} access.
 */
public final class V10BlockCodec
{
    public static final int COMPACT_HEADER_BYTES = 8;
    public static final int MAX_ENTRIES_PER_BLOCK = 128;

    public static final int FLAG_ALL_SINGLETONS = 1 << 2;
    public static final int FLAG_WIDE_BLOCK = 1 << 3;
    public static final int ROW_ID_WIDTH_SHIFT = 4;
    public static final int ROW_ID_WIDTH_MASK = 0x3;
    public static final int FLAG_PAD_TO_PAGE = 1 << 7;
    public static final int FLAG_WIDE_SECTION_A = 1 << 8;
    public static final int FLAG_ROW_ID_DELTA_BITPACKED = 1 << 9;
    public static final int FLAG_SPLIT_SLOTS = 1 << 10;

    private V10BlockCodec()
    {
    }

    public static void writeBlock(V10PageCursor.PageAwareOutput out,
                                  int entryCount,
                                  int baseFlags,
                                  byte[] secAData,
                                  int secALen,
                                  byte[] secBData,
                                  int secBLen,
                                  byte[] headerScratch) throws IOException
    {
        if (entryCount <= 0 || entryCount > MAX_ENTRIES_PER_BLOCK || secALen > 0xFFFF || secBLen > 0xFFFF)
            throw new IllegalArgumentException("Block exceeds compact limits: entryCount=" + entryCount
                                               + ", secALen=" + secALen + ", secBLen=" + secBLen);
        int flags = baseFlags & ~FLAG_WIDE_BLOCK;
        ByteArrayUtil.putShort(headerScratch, 0, (short) entryCount);
        ByteArrayUtil.putShort(headerScratch, 2, (short) flags);
        ByteArrayUtil.putShort(headerScratch, 4, (short) secALen);
        ByteArrayUtil.putShort(headerScratch, 6, (short) secBLen);
        out.write(headerScratch, 0, COMPACT_HEADER_BYTES);
        if (secALen > 0)
            out.write(secAData, 0, secALen);
        if (secBLen > 0)
            out.write(secBData, 0, secBLen);
    }

    public static final class BlockView
    {
        public int entryCount;
        public int flags;
        public long nextBlockStart;

        public ByteBuffer secABuf;
        public int secAOff;
        public int secALen;

        public ByteBuffer secBBuf;
        public int secBOff;
        public int secBLen;

        byte[] rawBlockBuf = new byte[4096];
        ByteBuffer rawBufView = ByteBuffer.wrap(rawBlockBuf).order(ByteOrder.BIG_ENDIAN);

        byte[] rawSecBBuf;
        ByteBuffer rawSecBBufView;

        void ensureRawCapacity(int needed)
        {
            if (rawBlockBuf.length < needed)
            {
                rawBlockBuf = new byte[Math.max(needed, rawBlockBuf.length * 2)];
                rawBufView = ByteBuffer.wrap(rawBlockBuf).order(ByteOrder.BIG_ENDIAN);
            }
        }

        void ensureRawSecBCapacity(int needed)
        {
            if (rawSecBBuf == null || rawSecBBuf.length < needed)
            {
                rawSecBBuf = new byte[Math.max(needed, 4096)];
                rawSecBBufView = ByteBuffer.wrap(rawSecBBuf).order(ByteOrder.BIG_ENDIAN);
            }
        }

        public void clearBuffers()
        {
            secABuf = null;
            secBBuf = null;
        }
    }

    private static boolean parseHeader(ByteBuffer buf,
                                       int rel,
                                       int bufLim,
                                       long blockStart,
                                       long blocksEnd,
                                       BlockView out,
                                       String path) throws CorruptIndexException
    {
        if (bufLim - rel < COMPACT_HEADER_BYTES)
            return false;
        int entryCount = buf.getShort(rel) & 0xFFFF;
        int flags = buf.getShort(rel + 2) & 0xFFFF;
        if ((flags & FLAG_WIDE_BLOCK) != 0)
            throw new CorruptIndexException("Unsupported wide leaf block at " + blockStart, path);
        int secALen = buf.getShort(rel + 4) & 0xFFFF;
        int secBLen = buf.getShort(rel + 6) & 0xFFFF;
        populateValidatedHeader(blockStart, blocksEnd, entryCount, flags, secALen, secBLen, out, path);
        return true;
    }

    private static void parseHeaderFromCursor(V10PageCursor cursor,
                                              long blockStart,
                                              long blocksEnd,
                                              BlockView out,
                                              String path) throws IOException
    {
        cursor.seek(blockStart);
        int entryCount = cursor.readUnsignedShort();
        int flags = cursor.readUnsignedShort();
        if ((flags & FLAG_WIDE_BLOCK) != 0)
            throw new CorruptIndexException("Unsupported wide leaf block at " + blockStart, path);
        int secALen = cursor.readUnsignedShort();
        int secBLen = cursor.readUnsignedShort();
        populateValidatedHeader(blockStart, blocksEnd, entryCount, flags, secALen, secBLen, out, path);
    }

    private static void populateValidatedHeader(long blockStart,
                                                long blocksEnd,
                                                int entryCount,
                                                int flags,
                                                int secALen,
                                                int secBLen,
                                                BlockView out,
                                                String path) throws CorruptIndexException
    {
        long totalLen = COMPACT_HEADER_BYTES + (long) secALen + secBLen;
        if (entryCount == 0 || entryCount > MAX_ENTRIES_PER_BLOCK || blockStart + totalLen > blocksEnd)
        {
            throw new CorruptIndexException("Invalid leaf block header at " + blockStart + ": entryCount=" + entryCount
                                            + ", secALen=" + secALen + ", secBLen=" + secBLen, path);
        }
        long afterBlock = blockStart + totalLen;
        out.entryCount = entryCount;
        out.flags = flags;
        out.secALen = secALen;
        out.secBLen = secBLen;
        out.nextBlockStart = (flags & FLAG_PAD_TO_PAGE) != 0 ? PageAware.padded(afterBlock) : afterBlock;
    }

    /**
     * Reads Section A of a leaf block, populating Section B zero-copy when the full block sits in one page,
     * and copying Section A out of the cursor page buffer when Section B crosses a page boundary so a later
     * {@link #ensureSectionBLoaded} cannot release a buffer still read by an active Section A scan.
     */
    public static void readSectionAOnly(V10PageCursor cursor, long blockStart, long blocksEnd, BlockView out) throws IOException
    {
        String path = cursor.filePath();
        if (blockStart < 0L || blockStart + COMPACT_HEADER_BYTES > blocksEnd || blocksEnd > cursor.fileLength())
            throw new CorruptIndexException("Invalid leaf block bounds: start=" + blockStart + ", blocksEnd=" + blocksEnd, path);

        int rel = cursor.contiguousOffset(blockStart, COMPACT_HEADER_BYTES);
        if (rel >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int avail = cursor.currentPageRemaining(blockStart);
            if (parseHeader(buf, rel, rel + avail, blockStart, blocksEnd, out, path))
            {
                if (COMPACT_HEADER_BYTES + out.secALen + out.secBLen <= avail)
                {
                    out.secABuf = buf;
                    out.secAOff = rel + COMPACT_HEADER_BYTES;
                    out.secBBuf = buf;
                    out.secBOff = out.secAOff + out.secALen;
                    return;
                }
                if (COMPACT_HEADER_BYTES + out.secALen <= avail)
                {
                    out.ensureRawCapacity(out.secALen);
                    if (out.secALen > 0)
                        FastByteOperations.copy(buf, rel + COMPACT_HEADER_BYTES, out.rawBlockBuf, 0, out.secALen);
                    out.rawBufView.clear().limit(out.secALen);
                    out.secABuf = out.rawBufView;
                    out.secAOff = 0;
                    out.secBBuf = null;
                    out.secBOff = 0;
                    return;
                }
                readCrossPageSectionAOnly(cursor, blockStart, out);
                return;
            }
        }

        parseHeaderFromCursor(cursor, blockStart, blocksEnd, out, path);
        readCrossPageSectionAOnly(cursor, blockStart, out);
    }

    private static void readCrossPageSectionAOnly(V10PageCursor cursor, long blockStart, BlockView out) throws IOException
    {
        out.ensureRawCapacity(out.secALen);
        if (out.secALen > 0)
            cursor.readBytesAt(blockStart + COMPACT_HEADER_BYTES, out.rawBlockBuf, 0, out.secALen);
        out.rawBufView.clear().limit(out.secALen);
        out.secABuf = out.rawBufView;
        out.secAOff = 0;
        out.secBBuf = null;
        out.secBOff = 0;
    }

    public static void ensureSectionBLoaded(V10PageCursor cursor, long blockStart, BlockView out) throws IOException
    {
        if (out.secBBuf != null)
            return;
        long secBPos = blockStart + COMPACT_HEADER_BYTES + out.secALen;
        int secBOff = cursor.contiguousOffset(secBPos, out.secBLen);
        if (secBOff >= 0)
        {
            out.secBBuf = cursor.currentBuffer();
            out.secBOff = secBOff;
            return;
        }
        out.ensureRawSecBCapacity(out.secBLen);
        if (out.secBLen > 0)
            cursor.readBytesAt(secBPos, out.rawSecBBuf, 0, out.secBLen);
        out.rawSecBBufView.clear().limit(out.secBLen);
        out.secBBuf = out.rawSecBBufView;
        out.secBOff = 0;
    }
}
