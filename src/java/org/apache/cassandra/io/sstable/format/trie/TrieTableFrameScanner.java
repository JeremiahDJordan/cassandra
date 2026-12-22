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
import java.util.Arrays;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.Throwables;

/// Finds the partition frames of the `Data.db` of a [TrieTableFormat] sstable without its index (see
/// [TrieTablePartitionIndex] for the layout of a frame).
///
/// A frame is valid when its trailer gives the distance back to its header and the checksum of what is between them.
/// As the values of a partition can hold the same bytes, a frame inside another one is part of its data, and of several
/// valid ones from the same header the first that is followed by a header or the end of the file is taken.
///
/// The frames are given as they are read until one is damaged. Those after it can be data of the damaged one, so the
/// rest of the file is then read once to find which are not (see [Resolver]), and again to give them. This takes memory
/// for each gap between the valid frames and for each header outside them, but not for each frame.
final class TrieTableFrameScanner implements AutoCloseable
{
    private static final int HEADER_FIXED_SIZE = 6;
    private static final int DEFAULT_BLOCK_SIZE = 1 << 16;

    /// A frame of `Data.db`, or a damaged part of the file.
    static final class Frame
    {
        /// Where the frame or the damaged part starts.
        final long start;
        /// Where the frame or the damaged part ends.
        final long end;
        /// The position of the root of the partition, which is where the trailer starts; -1 if damaged.
        final long root;
        /// The partition key of the frame, null if damaged.
        @Nullable
        final ByteBuffer key;

        private Frame(long start, long end, long root, @Nullable ByteBuffer key)
        {
            this.start = start;
            this.end = end;
            this.root = root;
            this.key = key;
        }

        boolean isValid()
        {
            return root >= 0;
        }

        @Override
        public String toString()
        {
            return isValid() ? "frame at " + start : "damaged part [" + start + ", " + end + ')';
        }
    }

    /// Receives what looks like a header or trailer in the part of the file read by [#read]. The checksums are those of
    /// the file from where the reading started, or resumed after an unreadable part, up to the given position.
    private interface Visitor
    {
        void header(long start, int checksum);

        /// Receives a trailer at `root` for the frame from `start`. Returns false to stop reading.
        boolean trailer(long start, long root, int frameChecksum, int checksum);

        /// Called when a part of the file cannot be read. Returns false to stop reading, true to go on at `resumedAt`.
        boolean unreadable(long resumedAt);
    }

    private final RandomAccessReader search;
    private final RandomAccessReader frames;
    private final long length;
    private final int blockSize;
    private long position;
    @Nullable
    private Resolver resolved;

    // The part of the file being searched.
    private final byte[] block;
    private final ByteBuffer blockBuffer;
    private long blockStart;
    private long blockEnd;

    TrieTableFrameScanner(FileHandle dataFile)
    {
        this.search = dataFile.createReader();
        RandomAccessReader framesReader = null;
        try
        {
            framesReader = dataFile.createReader();
        }
        catch (Throwable t)
        {
            search.close();
            throw t;
        }
        this.frames = framesReader;
        this.length = search.length();
        int chunkSize = dataFile.rebuffererFactory().chunkSize();
        this.blockSize = chunkSize > 0 ? chunkSize : DEFAULT_BLOCK_SIZE;
        this.block = new byte[TrieTablePartitionIndex.FRAME_TRAILER_SIZE + blockSize];
        this.blockBuffer = ByteBuffer.wrap(block);
    }

    /// The position up to which the file has been scanned.
    long position()
    {
        return position;
    }

    /// The next frame or damaged part of the file, or null at its end.
    @Nullable
    Frame next()
    {
        if (position >= length)
            return null;
        Frame frame = null;
        if (resolved == null)
        {
            frame = validFrame(position, length);
            if (frame == null)
            {
                resolved = new Resolver();
                read(position, resolved);
                resolved.dropFramesOfDamaged();
            }
        }
        if (frame == null)
            frame = resolved.partAt(position);
        position = frame.end;
        return frame;
    }

    /// The valid frame that starts at `start` and ends at `limit` or before another header.
    @Nullable
    private Frame validFrame(long start, long limit)
    {
        if (!frameMagicAt(start))
            return null;
        Frame[] found = new Frame[1];
        read(start, new Visitor()
        {
            @Override
            public void header(long headerStart, int checksum)
            {
            }

            @Override
            public boolean trailer(long frameStart, long root, int frameChecksum, int checksum)
            {
                long end = root + TrieTablePartitionIndex.FRAME_TRAILER_SIZE;
                if (end > limit)
                    return false;
                if (frameStart != start || frameChecksum != checksum || (end != limit && !frameMagicAt(end)))
                    return true;
                ByteBuffer key = readKey(start, root);
                if (key == null)
                    return true;
                found[0] = new Frame(start, end, root, key);
                return false;
            }

            @Override
            public boolean unreadable(long resumedAt)
            {
                return false;
            }
        });
        return found[0];
    }

    /// Reads the file from `from` and gives `visitor` all that looks like a header or a trailer.
    private void read(long from, Visitor visitor)
    {
        CRC32C crc = new CRC32C();
        long pos = from;
        while (length - pos >= TrieTablePartitionIndex.FRAME_TRAILER_SIZE)
        {
            if (!fillBlock(pos))
            {
                // The block that failed is the one after what is buffered.
                pos = Math.min(length, blockEnd + nextBlockLength());
                crc.reset();
                if (!visitor.unreadable(pos))
                    return;
                continue;
            }
            int index = (int) (pos - blockStart);
            int checksummed = index;
            int last = (int) (blockEnd - blockStart) - TrieTablePartitionIndex.FRAME_TRAILER_SIZE;
            for (; index <= last; ++index)
            {
                boolean isHeader = blockBuffer.getInt(index) == TrieTablePartitionIndex.FRAME_MAGIC;
                boolean isTrailer = blockBuffer.getInt(index + 12) == TrieTablePartitionIndex.FRAME_END_MAGIC;
                if (!isHeader && !isTrailer)
                    continue;
                crc.update(block, checksummed, index - checksummed);
                checksummed = index;
                int checksum = (int) crc.getValue();
                long at = blockStart + index;
                if (isTrailer && !visitor.trailer(at - blockBuffer.getLong(index), at, blockBuffer.getInt(index + 8), checksum))
                    return;
                if (isHeader)
                    visitor.header(at, checksum);
            }
            crc.update(block, checksummed, index - checksummed);
            pos = blockStart + index;
        }
    }

    /// Buffers the file from `pos` for at least the size of a trailer. Returns false if the next block cannot be read.
    private boolean fillBlock(long pos)
    {
        if (pos < blockStart || pos > blockEnd)
            blockStart = blockEnd = pos;
        while (blockEnd - pos < TrieTablePartitionIndex.FRAME_TRAILER_SIZE)
        {
            int kept = (int) (blockEnd - pos);
            System.arraycopy(block, (int) (pos - blockStart), block, 0, kept);
            blockStart = pos;
            int toRead = nextBlockLength();
            try
            {
                search.seek(blockEnd);
                search.readFully(block, kept, toRead);
            }
            catch (IOException | CorruptSSTableException e)
            {
                return false;
            }
            blockEnd += toRead;
        }
        return true;
    }

    /// The length of the part of the file after what is buffered that is read at once: up to the next chunk, so that
    /// one that cannot be read does not take others with it.
    private int nextBlockLength()
    {
        return (int) Math.min(length - blockEnd, blockSize - blockEnd % blockSize);
    }

    private boolean frameMagicAt(long pos)
    {
        if (length - pos < 4)
            return false;
        try
        {
            frames.seek(pos);
            return frames.readInt() == TrieTablePartitionIndex.FRAME_MAGIC;
        }
        catch (IOException | CorruptSSTableException e)
        {
            return false;
        }
    }

    /// The key in the header at `start`, or null if it does not end before `root`.
    @Nullable
    private ByteBuffer readKey(long start, long root)
    {
        try
        {
            if (root - start < HEADER_FIXED_SIZE)
                return null;
            frames.seek(start + 4);
            int keyLength = frames.readUnsignedShort();
            if (root - start < HEADER_FIXED_SIZE + keyLength)
                return null;
            byte[] key = new byte[keyLength];
            frames.readFully(key);
            return ByteBuffer.wrap(key);
        }
        catch (IOException | CorruptSSTableException e)
        {
            return null;
        }
    }

    /// Finds the valid frames that are not inside another one in a file with damage, as the runs of adjacent ones.
    ///
    /// A trailer that names a header but has another checksum is taken as the end of a frame with damaged data if it is
    /// followed by a header or the end of the file, and the frames inside that one are dropped. A valid frame that
    /// extends beyond that end shows that it is not one.
    private final class Resolver implements Visitor
    {
        /// The headers that are not part of a valid frame, and the checksum up to each.
        private long[] headers = new long[16];
        private int[] headerChecksums = new int[16];
        private int headerCount;
        /// What starts before this cannot be checked, as something that cannot be read follows it.
        private long readableFrom;
        private final Ranges valid = new Ranges();
        private final Ranges damaged = new Ranges();
        private int nextValid;
        private int nextDamaged;
        private int nextHeader;

        @Override
        public void header(long start, int checksum)
        {
            // The trailer of a frame can hold the same bytes.
            if (start < valid.lastEnd())
                return;
            if (headerCount == headers.length)
            {
                headers = Arrays.copyOf(headers, headerCount * 2);
                headerChecksums = Arrays.copyOf(headerChecksums, headerCount * 2);
            }
            headers[headerCount] = start;
            headerChecksums[headerCount++] = checksum;
        }

        @Override
        public boolean trailer(long start, long root, int frameChecksum, int checksum)
        {
            int header = Arrays.binarySearch(headers, 0, headerCount, start);
            if (header < 0)
                return true;
            long end = root + TrieTablePartitionIndex.FRAME_TRAILER_SIZE;
            boolean isFollowed = end == length || frameMagicAt(end);
            if (start >= readableFrom
                && frameChecksum == Crc32cRange.checksum(headerChecksums[header], checksum, root - start)
                && readKey(start, root) != null)
            {
                damaged.removeEndingAfter(start);
                valid.truncate(start);
                valid.append(start, end);
                // Without a header after it, this can be data of a longer frame from the same header.
                headerCount = isFollowed ? header : header + 1;
            }
            else if (isFollowed && !valid.contains(start))
            {
                damaged.removeStartingFrom(start);
                damaged.add(start, end);
            }
            return true;
        }

        @Override
        public boolean unreadable(long resumedAt)
        {
            readableFrom = resumedAt;
            return true;
        }

        void dropFramesOfDamaged()
        {
            int kept = 0;
            int d = 0;
            for (int i = 0; i < valid.count; ++i)
            {
                while (d < damaged.count && damaged.ends[d] <= valid.starts[i])
                    ++d;
                if (d < damaged.count && damaged.starts[d] <= valid.starts[i])
                    continue;
                valid.starts[kept] = valid.starts[i];
                valid.ends[kept++] = valid.ends[i];
            }
            valid.count = kept;
        }

        /// The valid frame at `start`, or the damaged part from there to the next frame or header. The positions must be
        /// given in ascending order.
        Frame partAt(long start)
        {
            while (nextValid < valid.count && valid.ends[nextValid] <= start)
                ++nextValid;
            long end = length;
            if (nextValid < valid.count)
            {
                if (valid.starts[nextValid] <= start)
                {
                    end = valid.ends[nextValid];
                    Frame frame = validFrame(start, end);
                    return frame != null ? frame : new Frame(start, end, -1, null);
                }
                end = valid.starts[nextValid];
            }
            while (nextDamaged < damaged.count && damaged.starts[nextDamaged] < start)
                ++nextDamaged;
            if (nextDamaged < damaged.count && damaged.starts[nextDamaged] == start)
                return new Frame(start, damaged.ends[nextDamaged], -1, null);
            while (nextHeader < headerCount && headers[nextHeader] <= start)
                ++nextHeader;
            if (nextHeader < headerCount)
                end = Math.min(end, headers[nextHeader]);
            return new Frame(start, end, -1, null);
        }
    }

    /// Parts of the file whose starts and ends both ascend.
    private static final class Ranges
    {
        long[] starts = new long[16];
        long[] ends = new long[16];
        int count;

        long lastEnd()
        {
            return count == 0 ? 0 : ends[count - 1];
        }

        void add(long start, long end)
        {
            if (count == starts.length)
            {
                starts = Arrays.copyOf(starts, count * 2);
                ends = Arrays.copyOf(ends, count * 2);
            }
            starts[count] = start;
            ends[count++] = end;
        }

        /// Adds a range, extending the last one if it is adjacent to it.
        void append(long start, long end)
        {
            if (count > 0 && ends[count - 1] == start)
                ends[count - 1] = end;
            else
                add(start, end);
        }

        /// Removes everything from `position` on.
        void truncate(long position)
        {
            removeStartingFrom(position);
            if (lastEnd() > position)
                ends[count - 1] = position;
        }

        void removeStartingFrom(long position)
        {
            while (count > 0 && starts[count - 1] >= position)
                --count;
        }

        void removeEndingAfter(long position)
        {
            while (count > 0 && ends[count - 1] > position)
                --count;
        }

        boolean contains(long position)
        {
            int i = Arrays.binarySearch(starts, 0, count, position);
            if (i < 0)
                i = -i - 2;
            return i >= 0 && position < ends[i];
        }
    }

    /// Gives the CRC32C of a part of the file from the ones of the file up to where the part starts and ends.
    private static final class Crc32cRange
    {
        private static final int POLYNOMIAL = 0x82F63B78;
        /// `x^(8 * 2^i)` modulo the polynomial, bit-reflected: what a checksum is multiplied with for `2^i` more bytes.
        private static final int[] SHIFTS = new int[63];

        static
        {
            SHIFTS[0] = 1 << (31 - 8);
            for (int i = 1; i < SHIFTS.length; ++i)
                SHIFTS[i] = multiply(SHIFTS[i - 1], SHIFTS[i - 1]);
        }

        static int checksum(int upToStart, int upToEnd, long length)
        {
            int shifted = upToStart;
            for (int i = 0; shifted != 0 && length >>> i != 0; ++i)
            {
                if ((length >>> i & 1) != 0)
                    shifted = multiply(SHIFTS[i], shifted);
            }
            return upToEnd ^ shifted;
        }

        private static int multiply(int a, int b)
        {
            int product = 0;
            for (int bit = 1 << 31; bit != 0; bit >>>= 1)
            {
                if ((a & bit) != 0)
                    product ^= b;
                b = (b & 1) != 0 ? (b >>> 1) ^ POLYNOMIAL : b >>> 1;
            }
            return product;
        }
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(Throwables.close(null, search, frames));
    }
}
