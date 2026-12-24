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

import org.apache.cassandra.io.util.ChunkWindow;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.RebuffererFactory;

/// The trailer of the partition frames of a `Data.db`, whose layout is described in [TrieTablePartitionIndex].
///
/// The chunks of compressed data have checksums, so only the frames of uncompressed data do. The length can be read from the
/// start and from the end of the trailer. One that does not fit in two bytes is written in full before a short length of 0,
/// and has two zeros before it as well.
final class FrameTrailer
{
    static final int MAGIC = 0x545250;                      // "TRP"
    static final int MAGIC_SIZE = 3;
    private static final int MAGIC_BITS = 8 * MAGIC_SIZE;
    private static final int MAGIC_MASK = (1 << MAGIC_BITS) - 1;
    static final int MAX_SHORT_LENGTH = (1 << Short.SIZE) - 1;
    /// The size of a short length and the magic, which every trailer ends with.
    static final int END_SIZE = Short.BYTES + MAGIC_SIZE;
    /// The size of the longest trailer, without a checksum.
    static final int MAX_SIZE_WITHOUT_CHECKSUM = Short.BYTES + Long.BYTES + END_SIZE;

    static final FrameTrailer WITH_CHECKSUM = new FrameTrailer(true);
    static final FrameTrailer WITHOUT_CHECKSUM = new FrameTrailer(false);

    final boolean hasChecksum;
    private final int checksumSize;

    private FrameTrailer(boolean hasChecksum)
    {
        this.hasChecksum = hasChecksum;
        this.checksumSize = hasChecksum ? Integer.BYTES : 0;
    }

    static FrameTrailer of(boolean isCompressed)
    {
        return isCompressed ? WITHOUT_CHECKSUM : WITH_CHECKSUM;
    }

    static FrameTrailer of(FileHandle dataFile)
    {
        return of(dataFile.compressionMetadata().isPresent());
    }

    /// The size of the trailer of a frame whose root is at the distance `length` from its start.
    int size(long length)
    {
        return checksumSize + (length <= MAX_SHORT_LENGTH ? END_SIZE : MAX_SIZE_WITHOUT_CHECKSUM);
    }

    int maxSize()
    {
        return checksumSize + MAX_SIZE_WITHOUT_CHECKSUM;
    }

    /// The position of the root of the frame from `start` to `end`, not after `start` if there is no room for one.
    long rootOf(long start, long end)
    {
        long root = end - checksumSize - END_SIZE;
        return root - start <= MAX_SHORT_LENGTH ? root : end - checksumSize - MAX_SIZE_WITHOUT_CHECKSUM;
    }

    /// Opens the frames of `dataFile` to check all that is read of them. Uncompressed ones are read without the checksums of
    /// the chunks, as one that is damaged can have undamaged frames in it, which the checksums of the frames tell.
    static ChunkWindow open(FileHandle dataFile)
    {
        RebuffererFactory data = dataFile.rebuffererFactory();
        return ChunkWindow.checkingContent(of(dataFile).hasChecksum ? data.withoutChecksums() : data.verifying());
    }

    /// @param length the distance from the start of the frame to the root, which is before the trailer
    /// @param checksum the checksum of these bytes, only used if the trailer has one
    void write(DataOutputPlus out, long length, int checksum) throws IOException
    {
        if (length <= 0)
            throw new IOException("A TrieTable cannot have a partition of " + length + " bytes");
        if (hasChecksum)
            out.writeInt(checksum);
        if (length <= MAX_SHORT_LENGTH)
        {
            writeEnd(out, length);
            return;
        }
        out.writeShort(0);
        out.writeLong(length);
        writeEnd(out, 0);
    }

    private static void writeEnd(DataOutputPlus out, long shortLength) throws IOException
    {
        out.writeMostSignificantBytes((shortLength << MAGIC_BITS | MAGIC) << (Long.SIZE - 8 * END_SIZE), END_SIZE);
    }

    /// Reads as many bytes as the end of a trailer has.
    private static long readEnd(DataInputPlus in) throws IOException
    {
        return (long) in.readUnsignedByte() << Integer.SIZE | in.readInt() & 0xFFFFFFFFL;
    }

    /// The length of a frame from the last bytes of its trailer, 0 if it is before them, or -1 if they are not of a trailer.
    private static int shortLength(long end)
    {
        return (end & MAGIC_MASK) == MAGIC ? (int) (end >>> MAGIC_BITS) : -1;
    }

    private static long longLength(int zeros, long length, long end)
    {
        return zeros == 0 && end == MAGIC && length > MAX_SHORT_LENGTH ? length : -1;
    }

    /// The length of the frame up to the root from the trailer that ends at `end`, or -1 if there is none.
    static long lengthBefore(RandomAccessReader in, long end) throws IOException
    {
        if (end < END_SIZE)
            return -1;
        in.seek(end - END_SIZE);
        long last = readEnd(in);
        int shortLength = shortLength(last);
        if (shortLength != 0)
            return shortLength;
        if (end < MAX_SIZE_WITHOUT_CHECKSUM)
            return -1;
        in.seek(end - MAX_SIZE_WITHOUT_CHECKSUM);
        return longLength(in.readUnsignedShort(), in.readLong(), last);
    }

    /// Reads the trailer at the position `root` and returns where the frame starts.
    long readStart(DataInputPlus in, long root) throws IOException
    {
        in.skipBytesFully(checksumSize);
        long first = readEnd(in);
        // After the zeros of a long one, this has the start of its length.
        long length = first >>> MAGIC_BITS != 0 ? shortLength(first)
                                                : longLength(0, first << 8 * END_SIZE | readEnd(in), readEnd(in));
        if (length < 0 || length > root)
            throw new IOException("Invalid TrieTable partition frame trailer at " + root);
        return root - length;
    }

    /// Checks the trailer that `in` is at, after the frame from `start`, of which the bytes up to the root have been added to
    /// `checksum`.
    void check(DataInputPlus in, long start, long root, @Nullable CRC32C checksum) throws IOException
    {
        byte[] trailer = new byte[size(root - start)];
        in.readFully(trailer);
        try (DataInputBuffer buffer = new DataInputBuffer(trailer))
        {
            if (readStart(buffer, root) != start)
                throw new IOException("Invalid TrieTable partition frame trailer at " + root);
        }
        if (!hasChecksum)
            return;
        int stored = ByteBuffer.wrap(trailer).getInt();
        if ((int) checksum.getValue() != stored)
            throw new IOException(String.format("TrieTable partition frame at %d has checksum 0x%08x, expected 0x%08x",
                                                start, (int) checksum.getValue(), stored));
    }
}
