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
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Footer at the end of the `Partitions.db` file of a [TrieTableFormat] sstable (see [TrieTablePartitionIndex]).
///
/// Layout, with content positions (see [TrieTablePartitionIndex.PageLayout]):
/// ```
/// [ metadata section at metadataOffset (length metadataLength):
///     vint(staticIndexes.length)  + vint(staticIndexes[i])...
///     vint(regularIndexes.length) + vint(regularIndexes[i])...
///     byte(hasMaxDeletionOrExpiringTimestamp ? 1 : 0)
///     [long maxDeletionOrExpiringTimestamp if present]
///     uvint(partitionCount)
///     uvint(dataLength)
///     boolean(hasFirstKey) [+ vint(firstKey.length) + firstKeyBytes]
///     boolean(hasLastKey)  [+ vint(lastKey.length)  + lastKeyBytes]
///     uvint(samplesOffset) uvint(samplesLength) uvint(sampleCount) uvint(sampleInterval) int(samplesCrc32c)
/// ]
/// [ fixed 40-byte trailer at the end of the content, which in an encrypted file is the end of a page:
///     long rootPosition          (0 if empty)
///     long metadataOffset
///     int  metadataLength
///     int  formatFlags
///     int  formatVersion
///     int  crc32c                (over the metadata section and the first 28 bytes of the trailer)
///     long MAGIC                 (0x5452494554424C32L = "TRIETBL2")
/// ]
/// ```
public final class TrieTableFooter
{
    public static final long MAGIC = 0x5452494554424C32L; // "TRIETBL2"
    public static final int FORMAT_VERSION = 1;
    public static final int TRAILER_SIZE = 40;
    private static final int CHECKSUMMED_TRAILER_BYTES = 28;

    public static final int FLAG_HAS_ON_DISK_CELL_MARKERS = 1 << 0;
    /// The partitions are written in ascending key order, each as a contiguous frame in `Data.db`.
    public static final int FLAG_FORWARD_PARTITION_ORDER = 1 << 1;
    /// The flags this version understands. A file with any other flag cannot be read correctly and is refused.
    public static final int SUPPORTED_FLAGS_MASK = FLAG_HAS_ON_DISK_CELL_MARKERS | FLAG_FORWARD_PARTITION_ORDER;

    /// Bounds the metadata section, which holds two keys and the column numbering, before it is allocated.
    static final int MAX_METADATA_LENGTH = 1 << 22;

    public final long rootPosition;
    public final long metadataOffset;
    public final int metadataLength;
    public final int formatFlags;
    public final int formatVersion;
    public final int[] staticIndexes;
    public final int[] regularIndexes;
    public final boolean hasMaxDeletionOrExpiringTimestamp;
    public final long maxDeletionOrExpiringTimestamp;
    public final long partitionCount;
    /// The length of `Data.db`, i.e. where the frame of the last partition ends.
    public final long dataLength;
    @Nullable
    public final ByteBuffer firstKey;
    @Nullable
    public final ByteBuffer lastKey;
    public final long samplesOffset;
    public final int samplesLength;
    public final int sampleCount;
    public final int sampleInterval;
    public final int samplesChecksum;

    private TrieTableFooter(Builder b, long metadataOffset, int metadataLength)
    {
        this.rootPosition = b.rootPosition;
        this.metadataOffset = metadataOffset;
        this.metadataLength = metadataLength;
        this.formatFlags = b.formatFlags;
        this.formatVersion = b.formatVersion;
        this.staticIndexes = b.staticIndexes;
        this.regularIndexes = b.regularIndexes;
        this.hasMaxDeletionOrExpiringTimestamp = b.hasMaxDeletionOrExpiringTimestamp;
        this.maxDeletionOrExpiringTimestamp = b.hasMaxDeletionOrExpiringTimestamp ? b.maxDeletionOrExpiringTimestamp : Long.MIN_VALUE;
        this.partitionCount = b.partitionCount;
        this.dataLength = b.dataLength;
        this.firstKey = b.firstKey;
        this.lastKey = b.lastKey;
        this.samplesOffset = b.samplesOffset;
        this.samplesLength = b.samplesLength;
        this.sampleCount = b.sampleCount;
        this.sampleInterval = b.sampleInterval;
        this.samplesChecksum = b.samplesChecksum;
    }

    public boolean hasOnDiskCellMarkers()
    {
        return (formatFlags & FLAG_HAS_ON_DISK_CELL_MARKERS) != 0;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private long rootPosition;
        private int formatFlags = FLAG_FORWARD_PARTITION_ORDER;
        private int formatVersion = FORMAT_VERSION;
        private int[] staticIndexes = new int[0];
        private int[] regularIndexes = new int[0];
        private boolean hasMaxDeletionOrExpiringTimestamp;
        private long maxDeletionOrExpiringTimestamp = Long.MIN_VALUE;
        private long partitionCount;
        private long dataLength;
        private ByteBuffer firstKey;
        private ByteBuffer lastKey;
        private long samplesOffset;
        private int samplesLength;
        private int sampleCount;
        private int sampleInterval = 1;
        private int samplesChecksum;

        public Builder rootPosition(long rootPosition)
        {
            this.rootPosition = rootPosition;
            return this;
        }

        public Builder formatFlags(int formatFlags)
        {
            this.formatFlags = formatFlags;
            return this;
        }

        public Builder formatVersion(int formatVersion)
        {
            this.formatVersion = formatVersion;
            return this;
        }

        public Builder columnIndexes(int[] staticIndexes, int[] regularIndexes)
        {
            this.staticIndexes = staticIndexes;
            this.regularIndexes = regularIndexes;
            return this;
        }

        public Builder maxDeletionOrExpiringTimestamp(boolean hasMaxDeletionOrExpiringTimestamp, long maxDeletionOrExpiringTimestamp)
        {
            this.hasMaxDeletionOrExpiringTimestamp = hasMaxDeletionOrExpiringTimestamp;
            this.maxDeletionOrExpiringTimestamp = maxDeletionOrExpiringTimestamp;
            return this;
        }

        public Builder partitionCount(long partitionCount)
        {
            this.partitionCount = partitionCount;
            return this;
        }

        public Builder dataLength(long dataLength)
        {
            this.dataLength = dataLength;
            return this;
        }

        public Builder keys(@Nullable ByteBuffer firstKey, @Nullable ByteBuffer lastKey)
        {
            this.firstKey = firstKey;
            this.lastKey = lastKey;
            return this;
        }

        public Builder samples(long samplesOffset, int samplesLength, int sampleCount, int sampleInterval, int samplesChecksum)
        {
            this.samplesOffset = samplesOffset;
            this.samplesLength = samplesLength;
            this.sampleCount = sampleCount;
            this.sampleInterval = sampleInterval;
            this.samplesChecksum = samplesChecksum;
            return this;
        }

        /// Builds a footer that is not written, as an sstable opened early has.
        public TrieTableFooter build()
        {
            return new TrieTableFooter(this, 0, 0);
        }

        /// Writes the footer at the position of `out`, which must be the end of the file.
        public TrieTableFooter write(SequentialWriter out) throws IOException
        {
            byte[] metadataBytes;
            try (DataOutputBuffer metaBuf = new DataOutputBuffer())
            {
                metaBuf.writeUnsignedVInt32(staticIndexes.length);
                for (int idx : staticIndexes)
                    metaBuf.writeVInt32(idx);
                metaBuf.writeUnsignedVInt32(regularIndexes.length);
                for (int idx : regularIndexes)
                    metaBuf.writeVInt32(idx);
                metaBuf.writeByte(hasMaxDeletionOrExpiringTimestamp ? 1 : 0);
                if (hasMaxDeletionOrExpiringTimestamp)
                    metaBuf.writeLong(maxDeletionOrExpiringTimestamp);
                metaBuf.writeUnsignedVInt(partitionCount);
                metaBuf.writeUnsignedVInt(dataLength);
                writeKey(firstKey, metaBuf);
                writeKey(lastKey, metaBuf);
                metaBuf.writeUnsignedVInt(samplesOffset);
                metaBuf.writeUnsignedVInt32(samplesLength);
                metaBuf.writeUnsignedVInt32(sampleCount);
                metaBuf.writeUnsignedVInt32(sampleInterval);
                metaBuf.writeInt(samplesChecksum);
                metadataBytes = metaBuf.toByteArray();
            }

            // The length of an encrypted file does not tell where its last page ends unless it is full.
            TrieTablePartitionIndex.PageLayout layout = TrieTablePartitionIndex.PageLayout.of(out);
            out.write(new byte[layout.paddingAt(layout.contentPosition(out.position()) + metadataBytes.length + TRAILER_SIZE)]);
            long metadataOffset = layout.contentPosition(out.position());

            byte[] trailerPrefix;
            try (DataOutputBuffer trailerBuf = new DataOutputBuffer(CHECKSUMMED_TRAILER_BYTES))
            {
                trailerBuf.writeLong(rootPosition);
                trailerBuf.writeLong(metadataOffset);
                trailerBuf.writeInt(metadataBytes.length);
                trailerBuf.writeInt(formatFlags);
                trailerBuf.writeInt(formatVersion);
                trailerPrefix = trailerBuf.toByteArray();
            }

            CRC32C crc = new CRC32C();
            crc.update(metadataBytes, 0, metadataBytes.length);
            crc.update(trailerPrefix, 0, trailerPrefix.length);

            out.write(metadataBytes);
            out.write(trailerPrefix);
            out.writeInt((int) crc.getValue());
            out.writeLong(MAGIC);
            return new TrieTableFooter(this, metadataOffset, metadataBytes.length);
        }

        private static void writeKey(@Nullable ByteBuffer key, DataOutputPlus out) throws IOException
        {
            out.writeBoolean(key != null);
            if (key != null)
                ByteBufferUtil.writeWithVIntLength(key, out);
        }
    }

    private static CorruptSSTableException corrupt(String message, FileHandle file)
    {
        return new CorruptSSTableException(new IOException(message), file.path());
    }

    public static TrieTableFooter read(FileHandle partitionsFile) throws IOException
    {
        TrieTablePartitionIndex.PageLayout layout = TrieTablePartitionIndex.PageLayout.of(partitionsFile);
        long fileLength = layout.contentPosition(partitionsFile.dataLength());
        if (fileLength < TRAILER_SIZE)
            throw corrupt("TrieTable Partitions.db too small for footer: " + fileLength, partitionsFile);

        try (FileDataInput in = partitionsFile.createReader(layout.filePosition(fileLength - TRAILER_SIZE)))
        {
            byte[] trailer = new byte[TRAILER_SIZE];
            in.readFully(trailer);

            Builder b = new Builder();
            long metadataOffset;
            int metadataLength;
            int storedCrc;
            long magic;
            try (DataInputBuffer tb = new DataInputBuffer(trailer))
            {
                b.rootPosition = tb.readLong();
                metadataOffset = tb.readLong();
                metadataLength = tb.readInt();
                b.formatFlags = tb.readInt();
                b.formatVersion = tb.readInt();
                storedCrc = tb.readInt();
                magic = tb.readLong();
            }

            if (magic != MAGIC)
                throw corrupt(String.format("Invalid TrieTable footer magic: 0x%016x", magic), partitionsFile);
            if (b.formatVersion != FORMAT_VERSION)
                throw corrupt("Unsupported TrieTable footer version " + b.formatVersion, partitionsFile);
            if ((b.formatFlags & ~SUPPORTED_FLAGS_MASK) != 0)
                throw corrupt(String.format("Unknown TrieTable format flags 0x%x", b.formatFlags & ~SUPPORTED_FLAGS_MASK), partitionsFile);
            if ((b.formatFlags & FLAG_FORWARD_PARTITION_ORDER) == 0)
                throw corrupt("TrieTable partitions are not in forward order", partitionsFile);
            if (metadataLength < 0 || metadataLength > MAX_METADATA_LENGTH || metadataOffset < 0
                || metadataOffset + metadataLength != fileLength - TRAILER_SIZE)
                throw corrupt(String.format("Invalid TrieTable footer offsets: offset=%d length=%d fileLength=%d",
                                            metadataOffset, metadataLength, fileLength),
                              partitionsFile);

            byte[] metadataBytes = new byte[metadataLength];
            in.seek(layout.filePosition(metadataOffset));
            in.readFully(metadataBytes);

            CRC32C crc = new CRC32C();
            crc.update(metadataBytes, 0, metadataBytes.length);
            crc.update(trailer, 0, CHECKSUMMED_TRAILER_BYTES);
            int actualCrc = (int) crc.getValue();
            if (actualCrc != storedCrc)
                throw corrupt(String.format("TrieTable footer CRC mismatch: expected 0x%08x got 0x%08x", storedCrc, actualCrc),
                              partitionsFile);

            try (DataInputBuffer mb = new DataInputBuffer(metadataBytes))
            {
                b.staticIndexes = readIndexes(mb, metadataLength, partitionsFile);
                b.regularIndexes = readIndexes(mb, metadataLength, partitionsFile);
                b.hasMaxDeletionOrExpiringTimestamp = mb.readByte() != 0;
                b.maxDeletionOrExpiringTimestamp = b.hasMaxDeletionOrExpiringTimestamp ? mb.readLong() : Long.MIN_VALUE;
                b.partitionCount = mb.readUnsignedVInt();
                b.dataLength = mb.readUnsignedVInt();
                b.firstKey = mb.readBoolean() ? ByteBufferUtil.readWithVIntLength(mb) : null;
                b.lastKey = mb.readBoolean() ? ByteBufferUtil.readWithVIntLength(mb) : null;
                b.samplesOffset = mb.readUnsignedVInt();
                b.samplesLength = mb.readUnsignedVInt32();
                b.sampleCount = mb.readUnsignedVInt32();
                b.sampleInterval = mb.readUnsignedVInt32();
                b.samplesChecksum = mb.readInt();
                if (mb.available() > 0)
                    throw corrupt("Unexpected bytes after the TrieTable footer metadata", partitionsFile);
            }

            boolean empty = b.partitionCount == 0;
            if (empty != (b.rootPosition == 0) || empty != (b.firstKey == null) || empty != (b.lastKey == null))
                throw corrupt(String.format("Inconsistent TrieTable footer: root=%d partitions=%d firstKey=%s lastKey=%s",
                                            b.rootPosition, b.partitionCount, b.firstKey != null, b.lastKey != null),
                              partitionsFile);
            if (b.samplesOffset < 0 || b.samplesOffset > metadataOffset || b.samplesLength > metadataOffset - b.samplesOffset
                || (!empty && (b.rootPosition <= TrieTablePartitionIndex.PARTITIONS_BASE
                               || b.rootPosition > TrieTablePartitionIndex.PARTITIONS_BASE + b.samplesOffset)))
                throw corrupt(String.format("Invalid TrieTable index positions: root=%d samplesOffset=%d samplesLength=%d",
                                            b.rootPosition, b.samplesOffset, b.samplesLength),
                              partitionsFile);
            if (b.sampleInterval < 1 || b.sampleCount > b.partitionCount || (b.sampleCount == 0) != empty)
                throw corrupt(String.format("Invalid TrieTable samples: count=%d interval=%d partitions=%d",
                                            b.sampleCount, b.sampleInterval, b.partitionCount),
                              partitionsFile);
            return new TrieTableFooter(b, metadataOffset, metadataLength);
        }
    }

    private static int[] readIndexes(DataInputBuffer in, int metadataLength, FileHandle file) throws IOException
    {
        int count = in.readUnsignedVInt32();
        if (count < 0 || count > metadataLength)
            throw corrupt("Invalid TrieTable column count " + count, file);
        int[] indexes = new int[count];
        for (int i = 0; i < count; i++)
            indexes[i] = in.readVInt32();
        return indexes;
    }

    /// Reads and checks the sampled partitions this footer describes.
    public TrieTablePartitionIndex.Samples readSamples(FileHandle partitionsFile) throws IOException
    {
        if (sampleCount == 0)
            return TrieTablePartitionIndex.Samples.EMPTY;
        if (sampleCount > TrieTablePartitionIndex.MAX_SAMPLES)
            throw corrupt(String.format("TrieTable sample count %d exceeds maximum %d",
                                        sampleCount, TrieTablePartitionIndex.MAX_SAMPLES), partitionsFile);
        if (samplesLength > TrieTablePartitionIndex.maxSamplesSerializedBytes())
            throw corrupt(String.format("TrieTable samples length %d exceeds maximum %d",
                                        samplesLength, TrieTablePartitionIndex.maxSamplesSerializedBytes()), partitionsFile);
        // A sample takes at least a byte for each of its ordinal, position and key length.
        if (3L * sampleCount > samplesLength)
            throw corrupt(String.format("TrieTable samples of %d bytes cannot hold %d samples", samplesLength, sampleCount), partitionsFile);
        byte[] bytes = new byte[samplesLength];
        long samplesPosition = TrieTablePartitionIndex.PageLayout.of(partitionsFile).filePosition(samplesOffset);
        try (FileDataInput in = partitionsFile.createReader(samplesPosition))
        {
            in.readFully(bytes);
        }
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, bytes.length);
        if ((int) crc.getValue() != samplesChecksum)
            throw corrupt(String.format("TrieTable samples CRC mismatch: expected 0x%08x got 0x%08x", samplesChecksum, (int) crc.getValue()),
                          partitionsFile);
        try
        {
            return TrieTablePartitionIndex.Samples.deserialize(bytes, sampleCount, sampleInterval);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, partitionsFile.path());
        }
    }
}
