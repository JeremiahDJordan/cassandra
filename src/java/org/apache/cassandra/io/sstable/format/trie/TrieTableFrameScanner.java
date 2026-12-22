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
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.Throwables;

/// Finds the partition frames of the `Data.db` of a [TrieTableFormat] sstable by reading the file from start to end,
/// without its index (see [TrieTablePartitionIndex] for the layout of a frame).
///
/// A frame is valid when its header is followed by a trailer that gives its length, its end magic and the checksum of
/// its header and trie. A frame whose trailer is found but whose checksum differs is given as damaged and the scan goes
/// on after it. Where no trailer is found, or the file cannot be read, the part of the file up to the next frame header
/// is given as damaged.
final class TrieTableFrameScanner implements AutoCloseable
{
    private static final int HEADER_FIXED_SIZE = 6;
    private static final int CHECKSUM_BUFFER_SIZE = 1 << 16;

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

    private final RandomAccessReader search;
    private final RandomAccessReader frames;
    private final long length;
    private final int chunkSize;
    private long position;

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
        this.chunkSize = Math.max(1, dataFile.rebuffererFactory().chunkSize());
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
        long start = position;
        Frame frame = frameAt(start);
        if (frame != null)
        {
            position = frame.end;
            return frame;
        }
        position = nextFrameMagic(start + 1);
        return new Frame(start, position, -1, null);
    }

    /// The frame that starts at `start`: a valid one, a damaged one whose trailer was found, or null if there is no
    /// frame header there or no trailer for it.
    @Nullable
    private Frame frameAt(long start)
    {
        try
        {
            if (length - start < HEADER_FIXED_SIZE + TrieTablePartitionIndex.FRAME_TRAILER_SIZE)
                return null;
            frames.seek(start);
            if (frames.readInt() != TrieTablePartitionIndex.FRAME_MAGIC)
                return null;
            int keyLength = frames.readUnsignedShort();
            long bodyStart = start + HEADER_FIXED_SIZE + keyLength;
            if (bodyStart + TrieTablePartitionIndex.FRAME_TRAILER_SIZE > length)
                return null;
            byte[] key = new byte[keyLength];
            frames.readFully(key);
            return findTrailer(start, bodyStart, ByteBuffer.wrap(key));
        }
        catch (IOException | CorruptSSTableException e)
        {
            return null;
        }
    }

    /// Looks for the trailer of the frame that starts at `start` and whose trie starts at `bodyStart`: the first
    /// position after `bodyStart` that holds the length of the frame up to it and the end magic, and the checksum of
    /// the frame up to it. The values of the partition can hold the same bytes, so a candidate whose checksum fails is
    /// passed over unless the next frame or the end of the file follows it; the frame is damaged if no other
    /// candidate is found.
    @Nullable
    private Frame findTrailer(long start, long bodyStart, ByteBuffer key) throws IOException
    {
        Frame damaged = null;
        long pos = bodyStart + TrieTablePartitionIndex.FRAME_TRAILER_SIZE - 4;
        search.seek(pos);
        int window = 0;
        int filled = 0;
        while (pos < length)
        {
            window = (window << 8) | search.readUnsignedByte();
            ++pos;
            if (++filled < 4 || window != TrieTablePartitionIndex.FRAME_END_MAGIC)
                continue;
            long root = pos - TrieTablePartitionIndex.FRAME_TRAILER_SIZE;
            frames.seek(root);
            if (frames.readLong() != root - start)
                continue;
            int storedChecksum = frames.readInt();
            long end = root + TrieTablePartitionIndex.FRAME_TRAILER_SIZE;
            if (checksum(start, root) == storedChecksum)
                return new Frame(start, end, root, key);
            if (damaged == null)
                damaged = new Frame(start, end, -1, key);
            if (end == length || frameMagicAt(end))
                return new Frame(start, end, -1, key);
        }
        return damaged;
    }

    private boolean frameMagicAt(long position) throws IOException
    {
        if (length - position < 4)
            return false;
        frames.seek(position);
        return frames.readInt() == TrieTablePartitionIndex.FRAME_MAGIC;
    }

    private int checksum(long from, long to) throws IOException
    {
        CRC32C crc = new CRC32C();
        byte[] buffer = new byte[(int) Math.min(to - from, CHECKSUM_BUFFER_SIZE)];
        frames.seek(from);
        long remaining = to - from;
        while (remaining > 0)
        {
            int chunk = (int) Math.min(remaining, buffer.length);
            frames.readFully(buffer, 0, chunk);
            crc.update(buffer, 0, chunk);
            remaining -= chunk;
        }
        return (int) crc.getValue();
    }

    /// The position of the first frame magic at or after `from`, or the end of the file. A part of a compressed file
    /// that fails its checksum is passed over.
    private long nextFrameMagic(long from)
    {
        long pos = from;
        while (pos < length)
        {
            try
            {
                search.seek(pos);
                int window = 0;
                int filled = 0;
                while (pos < length)
                {
                    window = (window << 8) | search.readUnsignedByte();
                    ++pos;
                    if (++filled >= 4 && window == TrieTablePartitionIndex.FRAME_MAGIC)
                        return pos - 4;
                }
            }
            catch (IOException | CorruptSSTableException e)
            {
                pos = (pos / chunkSize + 1) * chunkSize;
            }
        }
        return length;
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(Throwables.close(null, search, frames));
    }
}
