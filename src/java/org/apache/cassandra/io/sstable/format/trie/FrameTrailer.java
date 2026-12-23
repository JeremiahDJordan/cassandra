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

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileHandle;

/// The trailer of the partition frames of a `Data.db`, whose layout is described in [TrieTablePartitionIndex].
///
/// The chunks of compressed data have checksums, so only the frames of uncompressed data do.
final class FrameTrailer
{
    static final int MAGIC = 0x545250;                      // "TRP"
    static final int MAGIC_SIZE = 3;
    private static final int MAGIC_BITS = 8 * MAGIC_SIZE;
    private static final int MAGIC_MASK = (1 << MAGIC_BITS) - 1;
    /// The longest distance from the start of a frame to its root.
    private static final long MAX_LENGTH = (1L << (Long.SIZE - MAGIC_BITS)) - 1;

    static final FrameTrailer WITH_CHECKSUM = new FrameTrailer(true);
    static final FrameTrailer WITHOUT_CHECKSUM = new FrameTrailer(false);

    final boolean hasChecksum;
    final int size;

    private FrameTrailer(boolean hasChecksum)
    {
        this.hasChecksum = hasChecksum;
        this.size = hasChecksum ? Integer.BYTES + Long.BYTES : Long.BYTES;
    }

    static FrameTrailer of(boolean isCompressed)
    {
        return isCompressed ? WITHOUT_CHECKSUM : WITH_CHECKSUM;
    }

    static FrameTrailer of(FileHandle dataFile)
    {
        return of(dataFile.compressionMetadata().isPresent());
    }

    /// @param length the distance from the start of the frame to the root, which is before the trailer
    /// @param checksum the checksum of these bytes, only used if the trailer has one
    void write(DataOutputPlus out, long length, int checksum) throws IOException
    {
        if (length <= 0 || length > MAX_LENGTH)
            throw new IOException("A TrieTable cannot have a partition of " + length + " bytes");
        if (hasChecksum)
            out.writeInt(checksum);
        out.writeLong(length << MAGIC_BITS | MAGIC);
    }

    /// The length of the frame up to the root from the last eight bytes of the trailer, or -1 if they are not of a trailer.
    static long length(long word)
    {
        long length = word >>> MAGIC_BITS;
        return (word & MAGIC_MASK) == MAGIC && length > 0 ? length : -1;
    }

    /// Reads the trailer at the position `root` and returns where the frame starts.
    long readStart(DataInputPlus in, long root) throws IOException
    {
        in.skipBytesFully(size - Long.BYTES);
        long length = length(in.readLong());
        if (length < 0 || length > root)
            throw new IOException("Invalid TrieTable partition frame trailer at " + root);
        return root - length;
    }

    /// Checks the trailer after the frame from `start`, of which the bytes up to the root have been added to `checksum`.
    void check(ByteBuffer trailer, long start, long root, @Nullable CRC32C checksum) throws IOException
    {
        int stored = hasChecksum ? trailer.getInt(trailer.position()) : 0;
        if (length(trailer.getLong(trailer.position() + size - Long.BYTES)) != root - start)
            throw new IOException("Invalid TrieTable partition frame trailer at " + root);
        if (hasChecksum && (int) checksum.getValue() != stored)
            throw new IOException(String.format("TrieTable partition frame at %d has checksum 0x%08x, expected 0x%08x",
                                                start, (int) checksum.getValue(), stored));
    }
}
