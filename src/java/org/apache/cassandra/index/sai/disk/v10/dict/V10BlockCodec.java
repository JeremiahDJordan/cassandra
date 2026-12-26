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
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererCursor;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Two-section leaf block framing, optional key-only Section A compression, and per-block CRC32C verification.
 * <p>
 * Layout on disk:
 * <pre>
 *   [Header 16 B: u16 entryCount, u16 flags, u32 secARawLen, u32 secAStoredLen, u32 secBLen]
 *   [Section A stored bytes (compressed if FLAG_SECTION_A_COMPRESSED is set)]
 *   [Section B bytes (always uncompressed)]
 *   [u32 CRC32C over Header || Section A stored || Section B]
 * </pre>
 */
public final class V10BlockCodec
{
    public static final int HEADER_BYTES = 16;
    public static final int TRAILER_BYTES = 4;
    public static final int MAX_ENTRIES_PER_BLOCK = 65534;

    public static final int FLAG_SECTION_A_COMPRESSED = 1 << 0;
    public static final int FLAG_HAS_FREQUENCIES = 1 << 1;
    public static final int FLAG_ALL_SINGLETONS = 1 << 2;
    public static final int FLAG_WIDE_SECTION_A = 1 << 3;
    public static final int ROW_ID_WIDTH_SHIFT = 4;
    public static final int ROW_ID_WIDTH_MASK = 0x3;

    private V10BlockCodec()
    {
    }

    /**
     * Reusable compression buffer supporting both on-heap compressors (LZ4) and off-heap-only
     * compressors (Zstd) via {@link BufferPools#forChunkCache()}.
     */
    public static final class CompressBuffer implements Closeable
    {
        private final boolean requiresOffHeap;
        private ByteBuffer inDirect;
        private ByteBuffer outDirect;
        private byte[] outBytes;

        public CompressBuffer(ICompressor compressor, int initialRawCapacity)
        {
            this.requiresOffHeap = !compressor.supports(BufferType.ON_HEAP);
            int maxComp = compressor.initialCompressedBufferLength(initialRawCapacity);
            this.outBytes = new byte[Math.max(maxComp, initialRawCapacity + 256)];
            if (requiresOffHeap)
            {
                this.inDirect = BufferPools.forChunkCache().getAtLeast(initialRawCapacity, BufferType.OFF_HEAP);
                this.outDirect = BufferPools.forChunkCache().getAtLeast(maxComp, BufferType.OFF_HEAP);
            }
        }

        int compress(ICompressor compressor, byte[] src, int srcLen) throws IOException
        {
            int maxComp = compressor.initialCompressedBufferLength(srcLen);
            if (outBytes.length < maxComp)
                outBytes = new byte[maxComp];

            if (!requiresOffHeap)
            {
                ByteBuffer inBuf = ByteBuffer.wrap(src, 0, srcLen);
                ByteBuffer outBuf = ByteBuffer.wrap(outBytes, 0, outBytes.length);
                compressor.compress(inBuf, outBuf);
                return outBuf.position();
            }

            if (inDirect == null || inDirect.capacity() < srcLen)
            {
                if (inDirect != null)
                    BufferPools.forChunkCache().put(inDirect);
                inDirect = BufferPools.forChunkCache().getAtLeast(srcLen, BufferType.OFF_HEAP);
            }
            if (outDirect == null || outDirect.capacity() < maxComp)
            {
                if (outDirect != null)
                    BufferPools.forChunkCache().put(outDirect);
                outDirect = BufferPools.forChunkCache().getAtLeast(maxComp, BufferType.OFF_HEAP);
            }

            inDirect.clear();
            inDirect.put(src, 0, srcLen);
            inDirect.flip();

            outDirect.clear();
            outDirect.limit(maxComp);
            compressor.compress(inDirect, outDirect);
            int compressedLen = outDirect.position();
            outDirect.flip();
            outDirect.get(outBytes, 0, compressedLen);
            return compressedLen;
        }

        byte[] outputBytes()
        {
            return outBytes;
        }

        @Override
        public void close()
        {
            if (inDirect != null)
            {
                BufferPools.forChunkCache().put(inDirect);
                inDirect = null;
            }
            if (outDirect != null)
            {
                BufferPools.forChunkCache().put(outDirect);
                outDirect = null;
            }
        }
    }

    /**
     * Reusable decoded leaf block container avoiding per-block array allocations on hot paths.
     */
    public static final class BlockView
    {
        public int entryCount;
        public int flags;
        public byte[] secA;
        public int secAOff;
        public int secALen;
        public byte[] secB;
        public int secBOff;
        public int secBLen;

        // Backing scratch arrays allocated lazily and grown as needed
        byte[] rawBlockBuf;
        byte[] decompBuf;

        void ensureRawCapacity(int len)
        {
            if (rawBlockBuf == null || rawBlockBuf.length < len)
                rawBlockBuf = new byte[Math.max(len, rawBlockBuf == null ? 4096 + 256 : rawBlockBuf.length * 2)];
        }

        void ensureDecompCapacity(int len)
        {
            if (decompBuf == null || decompBuf.length < len)
                decompBuf = new byte[Math.max(len, decompBuf == null ? 4096 + 256 : decompBuf.length * 2)];
        }

        public void trimIfOversized(int maxRetainedBytes)
        {
            secA = null;
            secB = null;
            if (rawBlockBuf != null && rawBlockBuf.length > maxRetainedBytes)
                rawBlockBuf = null;
            if (decompBuf != null && decompBuf.length > maxRetainedBytes)
                decompBuf = null;
        }
    }

    /**
     * Writes a two-section leaf block, optionally compressing Section A alone when savings meet
     * {@code compression.minCompressRatio()}.
     */
    public static void writeBlock(IndexOutputWriter out,
                                  int entryCount,
                                  int baseFlags,
                                  byte[] secAData,
                                  int secARawLen,
                                  byte[] secBData,
                                  int secBLen,
                                  @Nullable CompressionParams compression,
                                  @Nullable CompressBuffer compressBuffer) throws IOException
    {
        int flags = baseFlags;
        byte[] secAToWrite = secAData;
        int secAStoredLen = secARawLen;

        if (compression != null && compression.isEnabled() && secARawLen > 0)
        {
            if (compressBuffer == null)
                throw new IllegalArgumentException("CompressBuffer is required when block compression is enabled");
            ICompressor compressor = compression.getSstableCompressor();
            int compressedLen = compressBuffer.compress(compressor, secAData, secARawLen);
            int maxAllowed = maxAllowedCompressedLength(secARawLen, compression);
            if (compressedLen > 0 && compressedLen <= maxAllowed)
            {
                flags |= FLAG_SECTION_A_COMPRESSED;
                secAToWrite = compressBuffer.outputBytes();
                secAStoredLen = compressedLen;
            }
        }

        byte[] header = new byte[HEADER_BYTES];
        header[0] = (byte) (entryCount & 0xFF);
        header[1] = (byte) ((entryCount >>> 8) & 0xFF);
        header[2] = (byte) (flags & 0xFF);
        header[3] = (byte) ((flags >>> 8) & 0xFF);
        ScalarV10BlockKernels.putIntLE(header, 4, secARawLen);
        ScalarV10BlockKernels.putIntLE(header, 8, secAStoredLen);
        ScalarV10BlockKernels.putIntLE(header, 12, secBLen);

        CRC32C crc = new CRC32C();
        crc.update(header, 0, HEADER_BYTES);
        if (secAStoredLen > 0)
            crc.update(secAToWrite, 0, secAStoredLen);
        if (secBLen > 0)
            crc.update(secBData, 0, secBLen);
        int crcVal = (int) crc.getValue();

        out.writeBytes(header, 0, HEADER_BYTES);
        if (secAStoredLen > 0)
            out.writeBytes(secAToWrite, 0, secAStoredLen);
        if (secBLen > 0)
            out.writeBytes(secBData, 0, secBLen);
        V10PostingsWriter.writeIntLE(out, crcVal);
    }

    private static int maxAllowedCompressedLength(int rawLen, CompressionParams compression)
    {
        int maxForChunk = compression.maxCompressedLength();
        if (maxForChunk == Integer.MAX_VALUE)
            return rawLen - 1;
        long scaled = ((long) rawLen * (long) maxForChunk) / (long) compression.chunkLength();
        return (int) Math.min(rawLen - 1, scaled);
    }

    /**
     * Reads a full leaf block (Section A decompressed if needed + Section B).
     * Verifies per-block CRC32C unconditionally when Section A is compressed.
     */
    public static void readBlock(V10RebuffererCursor cursor,
                                 long blockStart,
                                 int blockLen,
                                 @Nullable CompressionParams compression,
                                 BlockView out) throws IOException
    {
        long fileLen = cursor.fileLength();
        if (blockStart < 0L || blockLen < HEADER_BYTES + TRAILER_BYTES || blockStart > fileLen - blockLen)
            throw new CorruptIndexException("Invalid V10 leaf block bounds: start=" + blockStart + ", len=" + blockLen + ", fileLen=" + fileLen,
                                            "TERMS_DATA@" + blockStart);

        out.ensureRawCapacity(blockLen);
        byte[] raw = out.rawBlockBuf;
        cursor.readBytesAt(blockStart, raw, 0, blockLen);

        int entryCount = (raw[0] & 0xFF) | ((raw[1] & 0xFF) << 8);
        int flags = (raw[2] & 0xFF) | ((raw[3] & 0xFF) << 8);
        int secARawLen = ScalarV10BlockKernels.getIntLE(raw, 4);
        int secAStoredLen = ScalarV10BlockKernels.getIntLE(raw, 8);
        int secBLen = ScalarV10BlockKernels.getIntLE(raw, 12);

        long expectedLen = HEADER_BYTES + (long) secAStoredLen + secBLen + TRAILER_BYTES;
        if (secARawLen < 0 || secAStoredLen < 0 || secBLen < 0 || expectedLen != blockLen)
            throw new CorruptIndexException("Invalid V10 leaf block lengths: expected " + expectedLen + ", actual " + blockLen,
                                            "TERMS_DATA@" + blockStart);

        boolean compressed = (flags & FLAG_SECTION_A_COMPRESSED) != 0;
        if (compressed)
            verifyRawBlockCrc(raw, blockLen, blockStart);

        out.entryCount = entryCount;
        out.flags = flags;
        out.secB = raw;
        out.secBOff = HEADER_BYTES + secAStoredLen;
        out.secBLen = secBLen;

        if (!compressed)
        {
            if (secARawLen != secAStoredLen)
                throw new CorruptIndexException("Uncompressed V10 leaf block raw/stored length mismatch: raw="
                                                + secARawLen + ", stored=" + secAStoredLen,
                                                "TERMS_DATA@" + blockStart);
            out.secA = raw;
            out.secAOff = HEADER_BYTES;
            out.secALen = secARawLen;
        }
        else
        {
            if (compression == null || !compression.isEnabled())
                throw new CorruptIndexException("Compressed V10 leaf block in segment without compressor", "TERMS_DATA@" + blockStart);
            out.ensureDecompCapacity(secARawLen);
            int actual = compression.getSstableCompressor().uncompress(raw, HEADER_BYTES, secAStoredLen, out.decompBuf, 0);
            if (actual != secARawLen)
                throw new CorruptIndexException("V10 leaf block decompressed length mismatch: expected " + secARawLen + ", actual " + actual,
                                                "TERMS_DATA@" + blockStart);
            out.secA = out.decompBuf;
            out.secAOff = 0;
            out.secALen = secARawLen;
        }
    }

    /**
     * Reads ONLY Section B of a leaf block without decompressing Section A (used on interior range blocks).
     */
    public static void readSectionBOnly(V10RebuffererCursor cursor,
                                        long blockStart,
                                        int blockLen,
                                        BlockView out) throws IOException
    {
        long fileLen = cursor.fileLength();
        if (blockStart < 0L || blockLen < HEADER_BYTES + TRAILER_BYTES || blockStart > fileLen - blockLen)
            throw new CorruptIndexException("Invalid V10 leaf block bounds: start=" + blockStart + ", len=" + blockLen + ", fileLen=" + fileLen,
                                            "TERMS_DATA@" + blockStart);

        // Read the 16-byte header, skip Section A, and read only Section B without decompressing keys.
        out.ensureRawCapacity(HEADER_BYTES);
        byte[] raw = out.rawBlockBuf;
        cursor.readBytesAt(blockStart, raw, 0, HEADER_BYTES);
        int entryCount = (raw[0] & 0xFF) | ((raw[1] & 0xFF) << 8);
        int flags = (raw[2] & 0xFF) | ((raw[3] & 0xFF) << 8);
        int secAStoredLen = ScalarV10BlockKernels.getIntLE(raw, 8);
        int secBLen = ScalarV10BlockKernels.getIntLE(raw, 12);
        long expectedLen = HEADER_BYTES + (long) secAStoredLen + secBLen + TRAILER_BYTES;
        if (secAStoredLen < 0 || secBLen < 0 || expectedLen != blockLen)
            throw new CorruptIndexException("Invalid V10 leaf block lengths at " + blockStart, "TERMS_DATA@" + blockStart);

        out.ensureRawCapacity(secBLen);
        raw = out.rawBlockBuf;
        if (secBLen > 0)
            cursor.readBytesAt(blockStart + HEADER_BYTES + secAStoredLen, raw, 0, secBLen);

        out.entryCount = entryCount;
        out.flags = flags;
        out.secA = null;
        out.secAOff = 0;
        out.secALen = 0;
        out.secB = raw;
        out.secBOff = 0;
        out.secBLen = secBLen;
    }

    private static void verifyRawBlockCrc(byte[] raw, int blockLen, long blockStart) throws CorruptIndexException
    {
        int bodyLen = blockLen - TRAILER_BYTES;
        int expectedCrc = ScalarV10BlockKernels.getIntLE(raw, bodyLen);
        CRC32C crc = new CRC32C();
        crc.update(raw, 0, bodyLen);
        int actualCrc = (int) crc.getValue();
        if (actualCrc != expectedCrc)
            throw new CorruptIndexException("V10 leaf block CRC32C mismatch: expected 0x"
                                            + Integer.toHexString(expectedCrc) + ", actual 0x" + Integer.toHexString(actualCrc),
                                            "TERMS_DATA@" + blockStart);
    }
}
