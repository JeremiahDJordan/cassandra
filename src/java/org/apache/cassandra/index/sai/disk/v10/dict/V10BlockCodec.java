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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v1.IndexCompressionOptions;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Self-framing two-section big-endian leaf block codec with optional key-only Section A compression
 * and zero-copy {@link ByteBuffer} access. Integrity is covered by out-of-line per-4-KiB-page CRC32C
 * checksums verified on load by {@link org.apache.cassandra.io.util.PageChecksums}.
 * <p>
 * Layout on disk:
 * <pre>
 *   Uncompressed normal (10 B header):
 *     [u16 entryCount][u16 flags][u16 secALen][u16 secBLen][u16 prevBlockDelta][secA][secB]
 *   Compressed normal (12 B header):
 *     [u16 entryCount][u16 flags][u16 secARawLen][u16 secAStoredLen][u16 secBLen][u16 prevBlockDelta][secA][secB]
 *   Wide (FLAG_WIDE_BLOCK set): lengths and prevBlockDelta are 32-bit (16 B uncompressed, 20 B compressed).
 * </pre>
 */
public final class V10BlockCodec
{
    public static final int COMPACT_UNCOMPRESSED_HEADER_BYTES = 10;
    public static final int COMPACT_COMPRESSED_HEADER_BYTES = 12;
    public static final int WIDE_UNCOMPRESSED_HEADER_BYTES = 16;
    public static final int WIDE_COMPRESSED_HEADER_BYTES = 20;
    public static final int MAX_ENTRIES_PER_BLOCK = 65534;

    public static final int FLAG_SECTION_A_COMPRESSED = 1 << 0;
    public static final int FLAG_HAS_FREQUENCIES = 1 << 1;
    public static final int FLAG_ALL_SINGLETONS = 1 << 2;
    public static final int FLAG_WIDE_BLOCK = 1 << 3;
    public static final int ROW_ID_WIDTH_SHIFT = 4;
    public static final int ROW_ID_WIDTH_MASK = 0x3;
    public static final int FLAG_PAD_TO_PAGE = 1 << 7;
    public static final int FLAG_WIDE_SECTION_A = 1 << 8;
    public static final int FLAG_ROW_ID_DELTA_BITPACKED = 1 << 9;
    public static final int FLAG_SPLIT_SLOTS = 1 << 10;
    public static final int FLAG_HAS_LEAF_POSITIONS = 1 << 11;

    private V10BlockCodec()
    {
    }

    public static int headerBytes(boolean compressed, boolean wide)
    {
        if (wide)
            return compressed ? WIDE_COMPRESSED_HEADER_BYTES : WIDE_UNCOMPRESSED_HEADER_BYTES;
        return compressed ? COMPACT_COMPRESSED_HEADER_BYTES : COMPACT_UNCOMPRESSED_HEADER_BYTES;
    }

    public static boolean needsWideHeader(int secARawLen, int secAStoredLen, int secBLen, int prevBlockDelta)
    {
        return secARawLen > 0xFFFF || secAStoredLen > 0xFFFF || secBLen > 0xFFFF || prevBlockDelta > 0xFFFF;
    }

    /**
     * Writes one self-framing two-section leaf block to {@code out}, optionally compressing Section A
     * via the shared {@link IndexCompressionOptions.BlockCompressor} without intermediate heap copies.
     */
    public static void writeBlock(DataOutputPlus out,
                                  int entryCount,
                                  int baseFlags,
                                  byte[] secAData,
                                  int secALen,
                                  byte[] secBData,
                                  int secBLen,
                                  int prevBlockDelta,
                                  @Nullable IndexCompressionOptions.BlockCompressor blockCompressor,
                                  byte[] headerScratch) throws IOException
    {
        int flags = baseFlags & ~(FLAG_SECTION_A_COMPRESSED | FLAG_WIDE_BLOCK);
        ByteBuffer compressedSecA = null;
        if (blockCompressor != null && secALen > 0)
        {
            compressedSecA = blockCompressor.compress(secAData, 0, secALen);
            if (compressedSecA != null)
                flags |= FLAG_SECTION_A_COMPRESSED;
        }

        boolean compressed = compressedSecA != null;
        int secAStoredLen = compressed ? compressedSecA.remaining() : secALen;
        boolean wide = needsWideHeader(secALen, secAStoredLen, secBLen, prevBlockDelta);
        if (wide)
            flags |= FLAG_WIDE_BLOCK;

        int hdrLen = encodeHeader(headerScratch, entryCount, flags, compressed, wide, secALen, secAStoredLen, secBLen, prevBlockDelta);
        out.write(headerScratch, 0, hdrLen);
        if (compressed)
            out.write(compressedSecA);
        else if (secALen > 0)
            out.write(secAData, 0, secALen);
        if (secBLen > 0)
            out.write(secBData, 0, secBLen);
    }

    private static int encodeHeader(byte[] buf,
                                    int entryCount,
                                    int flags,
                                    boolean compressed,
                                    boolean wide,
                                    int secARawLen,
                                    int secAStoredLen,
                                    int secBLen,
                                    int prevBlockDelta)
    {
        int p = 0;
        ByteArrayUtil.putShort(buf, p, (short) entryCount);
        p += 2;
        ByteArrayUtil.putShort(buf, p, (short) flags);
        p += 2;
        if (wide)
        {
            ByteArrayUtil.putInt(buf, p, secARawLen);
            p += 4;
            if (compressed)
            {
                ByteArrayUtil.putInt(buf, p, secAStoredLen);
                p += 4;
            }
            ByteArrayUtil.putInt(buf, p, secBLen);
            p += 4;
            ByteArrayUtil.putInt(buf, p, prevBlockDelta);
            p += 4;
        }
        else
        {
            ByteArrayUtil.putShort(buf, p, (short) secARawLen);
            p += 2;
            if (compressed)
            {
                ByteArrayUtil.putShort(buf, p, (short) secAStoredLen);
                p += 2;
            }
            ByteArrayUtil.putShort(buf, p, (short) secBLen);
            p += 2;
            ByteArrayUtil.putShort(buf, p, (short) prevBlockDelta);
            p += 2;
        }
        return p;
    }

    /**
     * Reusable decoded leaf block view. Retains scratch buffers (including a direct decompression buffer
     * for off-heap-only compressors such as Zstd) across lookups to avoid per-lookup pool churn.
     */
    public static final class BlockView implements Closeable
    {
        public int entryCount;
        public int flags;
        public int prevBlockDelta;
        public long nextBlockStart;

        public ByteBuffer secABuf;
        public int secAOff;
        public int secALen;

        public ByteBuffer secBBuf;
        public int secBOff;
        public int secBLen;

        // Parsed header fields reused across contiguous/fallback paths
        int parsedHdrLen;
        int parsedSecARawLen;
        int parsedSecAStoredLen;

        byte[] rawBlockBuf = new byte[4096];
        ByteBuffer rawBufView = ByteBuffer.wrap(rawBlockBuf).order(ByteOrder.BIG_ENDIAN);

        byte[] rawSecBBuf;
        ByteBuffer rawSecBBufView;

        byte[] decompBuf;
        ByteBuffer decompBufView;
        @Nullable
        ByteBuffer directDecomp;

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

        void ensureDecompCapacity(int needed)
        {
            if (decompBuf == null || decompBuf.length < needed)
            {
                decompBuf = new byte[Math.max(needed, 4096)];
                decompBufView = ByteBuffer.wrap(decompBuf).order(ByteOrder.BIG_ENDIAN);
            }
        }

        ByteBuffer ensureDirectDecomp(int needed)
        {
            if (directDecomp == null || directDecomp.capacity() < needed)
            {
                releaseDirectDecomp();
                directDecomp = BufferPools.forChunkCache().getAtLeast(Math.max(needed, 4096), BufferType.OFF_HEAP);
                directDecomp.order(ByteOrder.BIG_ENDIAN);
            }
            return directDecomp;
        }

        public void releaseDirectDecomp()
        {
            if (directDecomp != null)
            {
                BufferPools.forChunkCache().put(directDecomp);
                directDecomp = null;
            }
        }

        public void trimIfOversized(int maxRetainedBytes)
        {
            if (rawBlockBuf.length > maxRetainedBytes)
            {
                rawBlockBuf = new byte[4096];
                rawBufView = ByteBuffer.wrap(rawBlockBuf).order(ByteOrder.BIG_ENDIAN);
            }
            if (rawSecBBuf != null && rawSecBBuf.length > maxRetainedBytes)
            {
                rawSecBBuf = null;
                rawSecBBufView = null;
            }
            if (decompBuf != null && decompBuf.length > maxRetainedBytes)
            {
                decompBuf = null;
                decompBufView = null;
            }
            if (directDecomp != null && directDecomp.capacity() > maxRetainedBytes)
                releaseDirectDecomp();
        }

        public void clearBuffers()
        {
            secABuf = null;
            secBBuf = null;
            secAOff = 0;
            secALen = 0;
            secBOff = 0;
            secBLen = 0;
        }

        @Override
        public void close()
        {
            releaseDirectDecomp();
            clearBuffers();
        }
    }

    private static int singlePageAvailable(V10PageCursor cursor, long pos, int rel)
    {
        return Math.min(cursor.currentBuffer().limit() - rel, cursor.currentPageRemaining(pos));
    }

    /**
     * Parses a leaf block header from {@code buf[rel .. bufLim)}. Returns {@code false} if fewer bytes
     * than the full header are available in {@code buf} (so the caller should fall back to cursor reads).
     */
    private static boolean parseHeader(ByteBuffer buf,
                                       int rel,
                                       int bufLim,
                                       long blockStart,
                                       long blocksEnd,
                                       int maxLeafEntries,
                                       BlockView out,
                                       String path) throws CorruptIndexException
    {
        if (bufLim - rel < COMPACT_UNCOMPRESSED_HEADER_BYTES)
            return false;
        int entryCount = buf.getShort(rel) & 0xFFFF;
        int flags = buf.getShort(rel + 2) & 0xFFFF;
        boolean compressed = (flags & FLAG_SECTION_A_COMPRESSED) != 0;
        boolean wide = (flags & FLAG_WIDE_BLOCK) != 0;
        int hdrLen = headerBytes(compressed, wide);
        if (bufLim - rel < hdrLen)
            return false;

        int secARawLen;
        int secAStoredLen;
        int secBLen;
        int prevBlockDelta;
        int p = rel + 4;
        if (wide)
        {
            secARawLen = buf.getInt(p);
            p += 4;
            secAStoredLen = compressed ? buf.getInt(p) : secARawLen;
            if (compressed)
                p += 4;
            secBLen = buf.getInt(p);
            p += 4;
            prevBlockDelta = buf.getInt(p);
        }
        else
        {
            secARawLen = buf.getShort(p) & 0xFFFF;
            p += 2;
            secAStoredLen = compressed ? (buf.getShort(p) & 0xFFFF) : secARawLen;
            if (compressed)
                p += 2;
            secBLen = buf.getShort(p) & 0xFFFF;
            p += 2;
            prevBlockDelta = buf.getShort(p) & 0xFFFF;
        }
        populateValidatedHeader(blockStart, blocksEnd, maxLeafEntries, entryCount, flags, hdrLen, secARawLen, secAStoredLen, secBLen, prevBlockDelta, out, path);
        return true;
    }

    private static void parseHeaderFromCursor(V10PageCursor cursor,
                                              long blockStart,
                                              long blocksEnd,
                                              int maxLeafEntries,
                                              BlockView out,
                                              String path) throws IOException
    {
        cursor.seek(blockStart);
        int entryCount = cursor.readUnsignedShort();
        int flags = cursor.readUnsignedShort();
        boolean compressed = (flags & FLAG_SECTION_A_COMPRESSED) != 0;
        boolean wide = (flags & FLAG_WIDE_BLOCK) != 0;
        int hdrLen = headerBytes(compressed, wide);

        int secARawLen;
        int secAStoredLen;
        int secBLen;
        int prevBlockDelta;
        if (wide)
        {
            secARawLen = cursor.readInt();
            secAStoredLen = compressed ? cursor.readInt() : secARawLen;
            secBLen = cursor.readInt();
            prevBlockDelta = cursor.readInt();
        }
        else
        {
            secARawLen = cursor.readUnsignedShort();
            secAStoredLen = compressed ? cursor.readUnsignedShort() : secARawLen;
            secBLen = cursor.readUnsignedShort();
            prevBlockDelta = cursor.readUnsignedShort();
        }
        populateValidatedHeader(blockStart, blocksEnd, maxLeafEntries, entryCount, flags, hdrLen, secARawLen, secAStoredLen, secBLen, prevBlockDelta, out, path);
    }

    private static void populateValidatedHeader(long blockStart,
                                                long blocksEnd,
                                                int maxLeafEntries,
                                                int entryCount,
                                                int flags,
                                                int hdrLen,
                                                int secARawLen,
                                                int secAStoredLen,
                                                int secBLen,
                                                int prevBlockDelta,
                                                BlockView out,
                                                String path) throws CorruptIndexException
    {
        long bodyLen = (long) secAStoredLen + secBLen;
        long totalLen = hdrLen + bodyLen;
        long afterBlock = blockStart + totalLen;
        if (entryCount == 0 || entryCount > maxLeafEntries || secARawLen < 0 || secAStoredLen < 0 || secBLen < 0 || prevBlockDelta < 0
            || totalLen > Integer.MAX_VALUE
            || afterBlock < blockStart
            || afterBlock > blocksEnd)
        {
            throw new CorruptIndexException("Invalid leaf block header at " + blockStart + ": entryCount=" + entryCount
                                            + ", maxLeafEntries=" + maxLeafEntries
                                            + ", secARawLen=" + secARawLen + ", secAStoredLen=" + secAStoredLen
                                            + ", secBLen=" + secBLen, path);
        }
        out.entryCount = entryCount;
        out.flags = flags;
        out.prevBlockDelta = prevBlockDelta;
        out.parsedHdrLen = hdrLen;
        out.parsedSecARawLen = secARawLen;
        out.parsedSecAStoredLen = secAStoredLen;
        out.secBLen = secBLen;
        out.nextBlockStart = (flags & FLAG_PAD_TO_PAGE) != 0 ? PageAware.padded(afterBlock) : afterBlock;
    }

    /**
     * Reads one self-framing leaf block starting at {@code blockStart}, using zero-copy slices when
     * the block sits within a single loaded page and copying only payload bytes when it crosses a page.
     */
    public static void readBlock(V10PageCursor cursor,
                                 long blockStart,
                                 long blocksEnd,
                                 @Nullable CompressionParams compression,
                                 BlockView out) throws IOException
    {
        readBlock(cursor, blockStart, blocksEnd, compression, MAX_ENTRIES_PER_BLOCK, out);
    }

    public static void readBlock(V10PageCursor cursor,
                                 long blockStart,
                                 long blocksEnd,
                                 @Nullable CompressionParams compression,
                                 int maxLeafEntries,
                                 BlockView out) throws IOException
    {
        String path = cursor.filePath();
        if (maxLeafEntries <= 0 || maxLeafEntries > MAX_ENTRIES_PER_BLOCK)
            throw new IllegalArgumentException("Invalid maxLeafEntries: " + maxLeafEntries);
        if (blockStart < 0L || blockStart + COMPACT_UNCOMPRESSED_HEADER_BYTES > blocksEnd
            || blocksEnd > cursor.fileLength())
            throw new CorruptIndexException("Invalid leaf block bounds: start=" + blockStart + ", blocksEnd=" + blocksEnd, path);

        int rel = cursor.contiguousOffset(blockStart, COMPACT_UNCOMPRESSED_HEADER_BYTES);
        if (rel >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int singlePageAvail = singlePageAvailable(cursor, blockStart, rel);
            if (parseHeader(buf, rel, rel + singlePageAvail, blockStart, blocksEnd, maxLeafEntries, out, path))
            {
                int bodyLen = out.parsedSecAStoredLen + out.secBLen;
                if (out.parsedHdrLen + bodyLen <= singlePageAvail)
                {
                    populateBody(buf, rel + out.parsedHdrLen, blockStart, compression, out, path);
                    return;
                }
                // Header already parsed; read only the cross-page payload bytes.
                readCrossPageBody(cursor, blockStart, bodyLen, compression, out, path);
                return;
            }
        }

        parseHeaderFromCursor(cursor, blockStart, blocksEnd, maxLeafEntries, out, path);
        readCrossPageBody(cursor, blockStart, out.parsedSecAStoredLen + out.secBLen, compression, out, path);
    }

    private static void readCrossPageBody(V10PageCursor cursor,
                                          long blockStart,
                                          int bodyLen,
                                          @Nullable CompressionParams compression,
                                          BlockView out,
                                          String path) throws IOException
    {
        out.ensureRawCapacity(bodyLen);
        if (bodyLen > 0)
            cursor.readBytesAt(blockStart + out.parsedHdrLen, out.rawBlockBuf, 0, bodyLen);
        out.rawBufView.clear().limit(bodyLen);
        populateBody(out.rawBufView, 0, blockStart, compression, out, path);
    }

    private static void populateBody(ByteBuffer buf,
                                     int bodyOff,
                                     long blockStart,
                                     @Nullable CompressionParams compression,
                                     BlockView out,
                                     String path) throws IOException
    {
        int secARawLen = out.parsedSecARawLen;
        int secAStoredLen = out.parsedSecAStoredLen;

        out.secBBuf = buf;
        out.secBOff = bodyOff + secAStoredLen;

        if ((out.flags & FLAG_SECTION_A_COMPRESSED) == 0)
        {
            out.secABuf = buf;
            out.secAOff = bodyOff;
            out.secALen = secARawLen;
            return;
        }

        if (compression == null || !compression.isEnabled())
            throw new CorruptIndexException("Compressed leaf block at " + blockStart + " with compression disabled", path);

        ICompressor compressor = compression.getSstableCompressor();
        if (compressor.supports(BufferType.ON_HEAP))
        {
            out.ensureDecompCapacity(secARawLen);
            int actual;
            if (buf.hasArray())
            {
                actual = compressor.uncompress(buf.array(), buf.arrayOffset() + bodyOff, secAStoredLen, out.decompBuf, 0);
            }
            else
            {
                ByteBuffer inSlice = buf.duplicate();
                inSlice.position(bodyOff).limit(bodyOff + secAStoredLen);
                out.decompBufView.clear().limit(secARawLen);
                compressor.uncompress(inSlice, out.decompBufView);
                actual = out.decompBufView.position();
            }
            if (actual != secARawLen)
                throw new CorruptIndexException("Decompressed length mismatch at " + blockStart + ": expected "
                                                + secARawLen + ", actual " + actual, path);
            out.decompBufView.clear().limit(secARawLen);
            out.secABuf = out.decompBufView;
            out.secAOff = 0;
            out.secALen = secARawLen;
        }
        else if (buf.isDirect())
        {
            ByteBuffer directOut = out.ensureDirectDecomp(secARawLen);
            ByteBuffer inSlice = buf.duplicate();
            inSlice.position(bodyOff).limit(bodyOff + secAStoredLen);
            directOut.clear().limit(secARawLen);
            compressor.uncompress(inSlice, directOut);
            if (directOut.position() != secARawLen)
                throw new CorruptIndexException("Decompressed length mismatch at " + blockStart + ": expected "
                                                + secARawLen + ", actual " + directOut.position(), path);
            directOut.flip();
            out.secABuf = directOut;
            out.secAOff = 0;
            out.secALen = secARawLen;
        }
        else
        {
            out.ensureDecompCapacity(secARawLen);
            int actual = compressor.uncompress(buf.array(), buf.arrayOffset() + bodyOff, secAStoredLen, out.decompBuf, 0);
            if (actual != secARawLen)
                throw new CorruptIndexException("Decompressed length mismatch at " + blockStart + ": expected "
                                                + secARawLen + ", actual " + actual, path);
            out.decompBufView.clear().limit(secARawLen);
            out.secABuf = out.decompBufView;
            out.secAOff = 0;
            out.secALen = secARawLen;
        }
    }

    /**
     * Reads Section A of a self-framing leaf block, populating Section B zero-copy when the full block
     * sits within one loaded page and otherwise deferring Section B until {@link #ensureSectionBLoaded}.
     */
    public static void readSectionAOnly(V10PageCursor cursor,
                                        long blockStart,
                                        long blocksEnd,
                                        @Nullable CompressionParams compression,
                                        BlockView out) throws IOException
    {
        readSectionAOnly(cursor, blockStart, blocksEnd, compression, MAX_ENTRIES_PER_BLOCK, out);
    }

    public static void readSectionAOnly(V10PageCursor cursor,
                                        long blockStart,
                                        long blocksEnd,
                                        @Nullable CompressionParams compression,
                                        int maxLeafEntries,
                                        BlockView out) throws IOException
    {
        String path = cursor.filePath();
        if (maxLeafEntries <= 0 || maxLeafEntries > MAX_ENTRIES_PER_BLOCK)
            throw new IllegalArgumentException("Invalid maxLeafEntries: " + maxLeafEntries);
        if (blockStart < 0L || blockStart + COMPACT_UNCOMPRESSED_HEADER_BYTES > blocksEnd
            || blocksEnd > cursor.fileLength())
            throw new CorruptIndexException("Invalid leaf block bounds: start=" + blockStart + ", blocksEnd=" + blocksEnd, path);

        int rel = cursor.contiguousOffset(blockStart, COMPACT_UNCOMPRESSED_HEADER_BYTES);
        if (rel >= 0)
        {
            ByteBuffer buf = cursor.currentBuffer();
            int singlePageAvail = singlePageAvailable(cursor, blockStart, rel);
            if (parseHeader(buf, rel, rel + singlePageAvail, blockStart, blocksEnd, maxLeafEntries, out, path))
            {
                int secAStored = out.parsedSecAStoredLen;
                if (out.parsedHdrLen + secAStored + out.secBLen <= singlePageAvail)
                {
                    populateBody(buf, rel + out.parsedHdrLen, blockStart, compression, out, path);
                    return;
                }
                if (out.parsedHdrLen + secAStored <= singlePageAvail)
                {
                    if ((out.flags & FLAG_SECTION_A_COMPRESSED) != 0)
                    {
                        populateSectionAOnly(buf, rel + out.parsedHdrLen, blockStart, compression, out, path);
                    }
                    else
                    {
                        // Copy uncompressed Section A out of the cursor page buffer so a later
                        // ensureSectionBLoaded rebuffer cannot release the buffer backing secABuf.
                        out.ensureRawCapacity(secAStored);
                        if (secAStored > 0)
                            FastByteOperations.copy(buf, rel + out.parsedHdrLen, out.rawBlockBuf, 0, secAStored);
                        out.rawBufView.clear().limit(secAStored);
                        populateSectionAOnly(out.rawBufView, 0, blockStart, compression, out, path);
                    }
                    return;
                }
                readCrossPageSectionAOnly(cursor, blockStart, secAStored, compression, out, path);
                return;
            }
        }

        parseHeaderFromCursor(cursor, blockStart, blocksEnd, maxLeafEntries, out, path);
        readCrossPageSectionAOnly(cursor, blockStart, out.parsedSecAStoredLen, compression, out, path);
    }

    /**
     * Loads Section B for a block previously opened with {@link #readSectionAOnly} if it was deferred.
     * Leaves {@code out.secABuf} and {@code out.rawBlockBuf} untouched so ongoing Section A scans stay valid.
     */
    public static void ensureSectionBLoaded(V10PageCursor cursor,
                                            long blockStart,
                                            BlockView out) throws IOException
    {
        if (out.secBBuf != null)
            return;
        long secBPos = blockStart + out.parsedHdrLen + out.parsedSecAStoredLen;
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

    private static void readCrossPageSectionAOnly(V10PageCursor cursor,
                                                  long blockStart,
                                                  int secAStoredLen,
                                                  @Nullable CompressionParams compression,
                                                  BlockView out,
                                                  String path) throws IOException
    {
        out.ensureRawCapacity(secAStoredLen);
        if (secAStoredLen > 0)
            cursor.readBytesAt(blockStart + out.parsedHdrLen, out.rawBlockBuf, 0, secAStoredLen);
        out.rawBufView.clear().limit(secAStoredLen);
        populateSectionAOnly(out.rawBufView, 0, blockStart, compression, out, path);
    }

    private static void populateSectionAOnly(ByteBuffer buf,
                                             int bodyOff,
                                             long blockStart,
                                             @Nullable CompressionParams compression,
                                             BlockView out,
                                             String path) throws IOException
    {
        populateBody(buf, bodyOff, blockStart, compression, out, path);
        out.secBBuf = null;
        out.secBOff = 0;
    }

    /**
     * Reads only Section B of a self-framing leaf block without decompressing Section A (used on interior range blocks).
     */
    public static void readSectionBOnly(V10PageCursor cursor,
                                        long blockStart,
                                        long blocksEnd,
                                        BlockView out) throws IOException
    {
        readSectionBOnly(cursor, blockStart, blocksEnd, MAX_ENTRIES_PER_BLOCK, out);
    }

    public static void readSectionBOnly(V10PageCursor cursor,
                                        long blockStart,
                                        long blocksEnd,
                                        int maxLeafEntries,
                                        BlockView out) throws IOException
    {
        String path = cursor.filePath();
        if (maxLeafEntries <= 0 || maxLeafEntries > MAX_ENTRIES_PER_BLOCK)
            throw new IllegalArgumentException("Invalid maxLeafEntries: " + maxLeafEntries);
        if (blockStart < 0L || blockStart + COMPACT_UNCOMPRESSED_HEADER_BYTES > blocksEnd
            || blocksEnd > cursor.fileLength())
            throw new CorruptIndexException("Invalid leaf block bounds: start=" + blockStart + ", blocksEnd=" + blocksEnd, path);

        int rel = cursor.contiguousOffset(blockStart, COMPACT_UNCOMPRESSED_HEADER_BYTES);
        boolean parsedInBuf = false;
        int singlePageAvail = 0;
        if (rel >= 0)
        {
            singlePageAvail = singlePageAvailable(cursor, blockStart, rel);
            parsedInBuf = parseHeader(cursor.currentBuffer(), rel, rel + singlePageAvail, blockStart, blocksEnd, maxLeafEntries, out, path);
        }
        if (!parsedInBuf)
            parseHeaderFromCursor(cursor, blockStart, blocksEnd, maxLeafEntries, out, path);

        out.secABuf = null;
        out.secAOff = 0;
        out.secALen = 0;

        int secBRel = out.parsedHdrLen + out.parsedSecAStoredLen;
        if (parsedInBuf && secBRel + out.secBLen <= singlePageAvail)
        {
            out.secBBuf = cursor.currentBuffer();
            out.secBOff = rel + secBRel;
            return;
        }

        long secBPos = blockStart + secBRel;
        int secBOff = cursor.contiguousOffset(secBPos, out.secBLen);
        if (secBOff >= 0)
        {
            out.secBBuf = cursor.currentBuffer();
            out.secBOff = secBOff;
            return;
        }

        out.ensureRawCapacity(out.secBLen);
        if (out.secBLen > 0)
            cursor.readBytesAt(secBPos, out.rawBlockBuf, 0, out.secBLen);
        out.rawBufView.clear().limit(out.secBLen);
        out.secBBuf = out.rawBufView;
        out.secBOff = 0;
    }
}
