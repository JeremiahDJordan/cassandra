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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

import javax.annotation.Nullable;

import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Self-contained footer written at the end of a [TrieTableFormat] `Data.db` file.
///
/// Layout:
/// ```
/// [ variable metadata section at metadataOffset (length metadataLength):
///     vint(staticIndexes.length)  + vint(staticIndexes[i])...
///     vint(regularIndexes.length) + vint(regularIndexes[i])...
///     byte(hasMaxDeletionOrExpiringTimestamp ? 1 : 0)
///     [long maxDeletionOrExpiringTimestamp if present]
///     vint(partitionCount)
///     boolean(hasFirstKey) [+ vint(firstKey.length) + firstKeyBytes]
///     boolean(hasLastKey)  [+ vint(lastKey.length)  + lastKeyBytes]
/// ]
/// [ fixed 40-byte trailer at fileLength - 40:
///     long rootPosition          (0 if empty)
///     long metadataOffset
///     int  metadataLength
///     int  formatFlags
///     long MAGIC                 (0x5452494554424C31L = "TRIETBL1")
///     int  crc32c                (over metadata section + first 32 bytes of trailer)
///     int  reserved              (0)
/// ]
/// ```
public final class TrieTableFooter
{
    public static final long MAGIC = 0x5452494554424C31L; // "TRIETBL1"
    public static final int TRAILER_SIZE = 40;
    public static final int FLAG_HAS_ON_DISK_CELL_MARKERS = 1 << 0;

    public final long rootPosition;
    public final long metadataOffset;
    public final int metadataLength;
    public final int formatFlags;
    public final int[] staticIndexes;
    public final int[] regularIndexes;
    public final boolean hasMaxDeletionOrExpiringTimestamp;
    public final long maxDeletionOrExpiringTimestamp;
    public final long partitionCount;
    @Nullable
    public final ByteBuffer firstKey;
    @Nullable
    public final ByteBuffer lastKey;

    public TrieTableFooter(long rootPosition,
                           long metadataOffset,
                           int metadataLength,
                           int formatFlags,
                           int[] staticIndexes,
                           int[] regularIndexes,
                           boolean hasMaxDeletionOrExpiringTimestamp,
                           long maxDeletionOrExpiringTimestamp,
                           long partitionCount,
                           @Nullable ByteBuffer firstKey,
                           @Nullable ByteBuffer lastKey)
    {
        this.rootPosition = rootPosition;
        this.metadataOffset = metadataOffset;
        this.metadataLength = metadataLength;
        this.formatFlags = formatFlags;
        this.staticIndexes = staticIndexes;
        this.regularIndexes = regularIndexes;
        this.hasMaxDeletionOrExpiringTimestamp = hasMaxDeletionOrExpiringTimestamp;
        this.maxDeletionOrExpiringTimestamp = hasMaxDeletionOrExpiringTimestamp ? maxDeletionOrExpiringTimestamp : Long.MIN_VALUE;
        this.partitionCount = partitionCount;
        this.firstKey = firstKey;
        this.lastKey = lastKey;
    }

    public boolean hasOnDiskCellMarkers()
    {
        return (formatFlags & FLAG_HAS_ON_DISK_CELL_MARKERS) != 0;
    }

    public static TrieTableFooter write(DataOutputPlus out,
                                        long rootPosition,
                                        int formatFlags,
                                        int[] staticIndexes,
                                        int[] regularIndexes,
                                        boolean hasMaxDeletionOrExpiringTs,
                                        long maxDeletionOrExpiringTs,
                                        long partitionCount,
                                        @Nullable ByteBuffer firstKey,
                                        @Nullable ByteBuffer lastKey) throws IOException
    {
        long metadataOffset = out.position();
        byte[] metadataBytes;
        try (DataOutputBuffer metaBuf = new DataOutputBuffer())
        {
            metaBuf.writeUnsignedVInt32(staticIndexes.length);
            for (int idx : staticIndexes)
                metaBuf.writeVInt32(idx);
            metaBuf.writeUnsignedVInt32(regularIndexes.length);
            for (int idx : regularIndexes)
                metaBuf.writeVInt32(idx);
            metaBuf.writeByte(hasMaxDeletionOrExpiringTs ? 1 : 0);
            if (hasMaxDeletionOrExpiringTs)
                metaBuf.writeLong(maxDeletionOrExpiringTs);
            metaBuf.writeUnsignedVInt(partitionCount);
            if (firstKey == null)
            {
                metaBuf.writeBoolean(false);
            }
            else
            {
                metaBuf.writeBoolean(true);
                ByteBufferUtil.writeWithVIntLength(firstKey, metaBuf);
            }
            if (lastKey == null)
            {
                metaBuf.writeBoolean(false);
            }
            else
            {
                metaBuf.writeBoolean(true);
                ByteBufferUtil.writeWithVIntLength(lastKey, metaBuf);
            }
            metadataBytes = metaBuf.toByteArray();
        }

        byte[] trailerPrefix;
        try (DataOutputBuffer trailerBuf = new DataOutputBuffer(32))
        {
            trailerBuf.writeLong(rootPosition);
            trailerBuf.writeLong(metadataOffset);
            trailerBuf.writeInt(metadataBytes.length);
            trailerBuf.writeInt(formatFlags);
            trailerBuf.writeLong(MAGIC);
            trailerPrefix = trailerBuf.toByteArray();
        }

        CRC32C crc = new CRC32C();
        crc.update(metadataBytes, 0, metadataBytes.length);
        crc.update(trailerPrefix, 0, trailerPrefix.length);
        int checksum = (int) crc.getValue();

        out.write(metadataBytes);
        out.write(trailerPrefix);
        out.writeInt(checksum);
        out.writeInt(0); // reserved

        return new TrieTableFooter(rootPosition,
                                   metadataOffset,
                                   metadataBytes.length,
                                   formatFlags,
                                   staticIndexes,
                                   regularIndexes,
                                   hasMaxDeletionOrExpiringTs,
                                   maxDeletionOrExpiringTs,
                                   partitionCount,
                                   firstKey,
                                   lastKey);
    }

    public static TrieTableFooter read(FileHandle dataFile) throws IOException
    {
        long fileLength = dataFile.dataLength();
        if (fileLength < TRAILER_SIZE)
            throw new CorruptSSTableException(new IOException("TrieTable Data.db too small for footer: " + fileLength), dataFile.path());

        try (FileDataInput in = dataFile.createReader(fileLength - TRAILER_SIZE))
        {
            byte[] trailer = new byte[TRAILER_SIZE];
            in.readFully(trailer);

            long rootPosition;
            long metadataOffset;
            int metadataLength;
            int formatFlags;
            long magic;
            int storedCrc;
            try (DataInputBuffer tb = new DataInputBuffer(trailer))
            {
                rootPosition = tb.readLong();
                metadataOffset = tb.readLong();
                metadataLength = tb.readInt();
                formatFlags = tb.readInt();
                magic = tb.readLong();
                storedCrc = tb.readInt();
                tb.readInt(); // reserved
            }

            if (magic != MAGIC)
                throw new CorruptSSTableException(new IOException(String.format("Invalid TrieTable footer magic: 0x%016x", magic)), dataFile.path());
            if (metadataOffset < 0 || metadataLength < 0 || metadataOffset + metadataLength != fileLength - TRAILER_SIZE)
                throw new CorruptSSTableException(new IOException(String.format("Invalid TrieTable footer offsets: offset=%d length=%d fileLength=%d",
                                                                                metadataOffset, metadataLength, fileLength)),
                                                  dataFile.path());
            if (rootPosition < 0 || rootPosition > metadataOffset)
                throw new CorruptSSTableException(new IOException(String.format("Invalid TrieTable rootPosition=%d > metadataOffset=%d",
                                                                                rootPosition, metadataOffset)),
                                                  dataFile.path());

            byte[] metadataBytes = new byte[metadataLength];
            in.seek(metadataOffset);
            in.readFully(metadataBytes);

            CRC32C crc = new CRC32C();
            crc.update(metadataBytes, 0, metadataBytes.length);
            crc.update(trailer, 0, 32);
            int actualCrc = (int) crc.getValue();
            if (actualCrc != storedCrc)
                throw new CorruptSSTableException(new IOException(String.format("TrieTable footer CRC mismatch: expected 0x%08x got 0x%08x",
                                                                                storedCrc, actualCrc)),
                                                  dataFile.path());

            try (DataInputBuffer mb = new DataInputBuffer(metadataBytes))
            {
                int staticCount = mb.readUnsignedVInt32();
                int[] staticIndexes = new int[staticCount];
                for (int i = 0; i < staticCount; i++)
                    staticIndexes[i] = mb.readVInt32();

                int regularCount = mb.readUnsignedVInt32();
                int[] regularIndexes = new int[regularCount];
                for (int i = 0; i < regularCount; i++)
                    regularIndexes[i] = mb.readVInt32();

                boolean hasMaxTs = mb.readByte() != 0;
                long maxTs = hasMaxTs ? mb.readLong() : Long.MIN_VALUE;
                long partitionCount = mb.readUnsignedVInt();

                ByteBuffer firstKey = mb.readBoolean() ? ByteBufferUtil.readWithVIntLength(mb) : null;
                ByteBuffer lastKey = mb.readBoolean() ? ByteBufferUtil.readWithVIntLength(mb) : null;

                return new TrieTableFooter(rootPosition,
                                           metadataOffset,
                                           metadataLength,
                                           formatFlags,
                                           staticIndexes,
                                           regularIndexes,
                                           hasMaxTs,
                                           maxTs,
                                           partitionCount,
                                           firstKey,
                                           lastKey);
            }
        }
    }
}
