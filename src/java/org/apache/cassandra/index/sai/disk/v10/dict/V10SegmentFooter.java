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
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererCursor;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Self-describing footer written at the end of each SAI format JA segment in {@code TERMS_DATA}.
 */
public final class V10SegmentFooter
{
    public static final int MAGIC = 0x5341490A;

    public static final int FLAG_IS_NUMERIC = 1 << 0;
    public static final int FLAG_HAS_COMPRESSION = 1 << 1;
    public static final int FLAG_HAS_AUX_PYRAMID = 1 << 2;

    public static final int NUMERIC_KIND_STRING = 0;
    public static final int NUMERIC_KIND_INT1 = 1;
    public static final int NUMERIC_KIND_INT2 = 2;
    public static final int NUMERIC_KIND_INT4 = 3;
    public static final int NUMERIC_KIND_INT8 = 4;
    public static final int NUMERIC_KIND_FIXED_BYTES = 5;

    public final boolean isNumeric;
    public final int fixedValueLength;
    public final int numericKind;
    public final int offsetWidth;
    public final long blocksStart;
    public final long trieRoot;
    public final long offsetsTableStart;
    public final long auxDirStart;
    public final int numBlocks;
    public final long termCount;
    public final long postingCount;
    @Nullable
    public final CompressionParams compression;

    public V10SegmentFooter(boolean isNumeric,
                            int fixedValueLength,
                            int numericKind,
                            int offsetWidth,
                            long blocksStart,
                            long trieRoot,
                            long offsetsTableStart,
                            long auxDirStart,
                            int numBlocks,
                            long termCount,
                            long postingCount,
                            @Nullable CompressionParams compression)
    {
        this.isNumeric = isNumeric;
        this.fixedValueLength = fixedValueLength;
        this.numericKind = numericKind;
        this.offsetWidth = offsetWidth;
        this.blocksStart = blocksStart;
        this.trieRoot = trieRoot;
        this.offsetsTableStart = offsetsTableStart;
        this.auxDirStart = auxDirStart;
        this.numBlocks = numBlocks;
        this.termCount = termCount;
        this.postingCount = postingCount;
        this.compression = compression;
    }

    public boolean hasAuxPyramid()
    {
        return auxDirStart > 0L;
    }

    public long write(IndexOutputWriter out) throws IOException
    {
        long footerStart = out.getFilePointer();
        try (DataOutputBuffer buf = new DataOutputBuffer(128))
        {
            V10PostingsWriter.writeIntLE(buf, MAGIC);
            int flags = 0;
            if (isNumeric)
                flags |= FLAG_IS_NUMERIC;
            if (compression != null && compression.isEnabled())
                flags |= FLAG_HAS_COMPRESSION;
            if (auxDirStart > 0L)
                flags |= FLAG_HAS_AUX_PYRAMID;

            buf.writeByte(flags);
            buf.writeByte(fixedValueLength);
            buf.writeByte(numericKind);
            buf.writeByte(offsetWidth);
            V10PostingsWriter.writeLongLE(buf, blocksStart);
            V10PostingsWriter.writeLongLE(buf, trieRoot);
            V10PostingsWriter.writeLongLE(buf, offsetsTableStart);
            V10PostingsWriter.writeLongLE(buf, auxDirStart);
            V10PostingsWriter.writeIntLE(buf, numBlocks);
            V10PostingsWriter.writeLongLE(buf, termCount);
            V10PostingsWriter.writeLongLE(buf, postingCount);

            if ((flags & FLAG_HAS_COMPRESSION) != 0)
            {
                Map<String, String> map = compression.asMap();
                V10PostingsWriter.writeShortLE(buf, map.size());
                for (Map.Entry<String, String> entry : map.entrySet())
                {
                    byte[] k = entry.getKey().getBytes(StandardCharsets.UTF_8);
                    byte[] v = entry.getValue().getBytes(StandardCharsets.UTF_8);
                    V10PostingsWriter.writeVInt(buf, k.length);
                    buf.write(k, 0, k.length);
                    V10PostingsWriter.writeVInt(buf, v.length);
                    buf.write(v, 0, v.length);
                }
            }

            int payloadLen = buf.getLength();
            CRC32C crc = new CRC32C();
            crc.update(buf.getData(), 0, payloadLen);
            int crcVal = (int) crc.getValue();
            V10PostingsWriter.writeIntLE(buf, crcVal);

            out.writeBytes(buf.getData(), 0, buf.getLength());
        }
        return footerStart;
    }

    public static V10SegmentFooter read(V10RebuffererCursor cursor, long footerStart, String keyspace, String table) throws IOException
    {
        long fileLen = cursor.fileLength();
        if (footerStart < 0 || footerStart + 64L > fileLen)
            throw new CorruptIndexException("Invalid V10SegmentFooter offset " + footerStart + " for file length " + fileLen, "TERMS_DATA@" + footerStart);

        cursor.seek(footerStart);
        int magic = cursor.readIntLE();
        if (magic != MAGIC)
            throw new CorruptIndexException("Invalid V10SegmentFooter magic: 0x" + Integer.toHexString(magic), "TERMS_DATA@" + footerStart);

        int flags = cursor.readUnsignedByte();
        int fixedValueLength = cursor.readUnsignedByte();
        int numericKind = cursor.readUnsignedByte();
        int offsetWidth = cursor.readUnsignedByte();
        if (offsetWidth != 4 && offsetWidth != 8)
            throw new CorruptIndexException("Invalid V10SegmentFooter offsetWidth: " + offsetWidth, "TERMS_DATA@" + footerStart);

        long blocksStart = cursor.readLongLE();
        long trieRoot = cursor.readLongLE();
        long offsetsTableStart = cursor.readLongLE();
        long auxDirStart = cursor.readLongLE();
        int numBlocks = cursor.readIntLE();
        long termCount = cursor.readLongLE();
        long postingCount = cursor.readLongLE();
        if (numBlocks < 0 || termCount < 0L || postingCount < 0L || blocksStart < 0L || offsetsTableStart < 0L || auxDirStart < 0L)
            throw new CorruptIndexException("Invalid V10SegmentFooter header fields", "TERMS_DATA@" + footerStart);

        Map<String, String> compressionMap = null;
        if ((flags & FLAG_HAS_COMPRESSION) != 0)
        {
            int entries = cursor.readUnsignedShortLE();
            if (entries > 64)
                throw new CorruptIndexException("Invalid V10SegmentFooter compression option count: " + entries, "TERMS_DATA@" + footerStart);
            compressionMap = new HashMap<>(entries * 2);
            for (int i = 0; i < entries; i++)
            {
                int kLen = cursor.readVInt();
                if (kLen < 0 || kLen > fileLen - cursor.position())
                    throw new CorruptIndexException("Invalid V10SegmentFooter compression key length: " + kLen, "TERMS_DATA@" + footerStart);
                byte[] k = new byte[kLen];
                cursor.readBytes(k, 0, kLen);
                int vLen = cursor.readVInt();
                if (vLen < 0 || vLen > fileLen - cursor.position())
                    throw new CorruptIndexException("Invalid V10SegmentFooter compression value length: " + vLen, "TERMS_DATA@" + footerStart);
                byte[] v = new byte[vLen];
                cursor.readBytes(v, 0, vLen);
                compressionMap.put(new String(k, StandardCharsets.UTF_8), new String(v, StandardCharsets.UTF_8));
            }
        }

        long crcPos = cursor.position();
        long payloadLenLong = crcPos - footerStart;
        if (payloadLenLong < 0L || payloadLenLong > fileLen - footerStart - Integer.BYTES || payloadLenLong > 1024 * 1024L)
            throw new CorruptIndexException("Invalid V10SegmentFooter payload length: " + payloadLenLong, "TERMS_DATA@" + footerStart);
        int payloadLen = (int) payloadLenLong;
        int expectedCrc = cursor.readIntLE();

        byte[] raw = new byte[payloadLen];
        cursor.readBytesAt(footerStart, raw, 0, payloadLen);
        CRC32C crc = new CRC32C();
        crc.update(raw, 0, payloadLen);
        int actualCrc = (int) crc.getValue();
        if (actualCrc != expectedCrc)
            throw new CorruptIndexException("V10SegmentFooter checksum mismatch: expected 0x"
                                            + Integer.toHexString(expectedCrc) + ", actual 0x" + Integer.toHexString(actualCrc),
                                            "TERMS_DATA@" + footerStart);

        CompressionParams compression = compressionMap == null ? null : CompressionParams.fromStoredMap(compressionMap, keyspace, table);

        return new V10SegmentFooter((flags & FLAG_IS_NUMERIC) != 0,
                                    fixedValueLength,
                                    numericKind,
                                    offsetWidth,
                                    blocksStart,
                                    trieRoot,
                                    offsetsTableStart,
                                    auxDirStart,
                                    numBlocks,
                                    termCount,
                                    postingCount,
                                    compression);
    }

    public static int numericKindFor(int fixedLen)
    {
        switch (fixedLen)
        {
            case 1:
                return NUMERIC_KIND_INT1;
            case 2:
                return NUMERIC_KIND_INT2;
            case 4:
                return NUMERIC_KIND_INT4;
            case 8:
                return NUMERIC_KIND_INT8;
            default:
                return NUMERIC_KIND_FIXED_BYTES;
        }
    }
}
