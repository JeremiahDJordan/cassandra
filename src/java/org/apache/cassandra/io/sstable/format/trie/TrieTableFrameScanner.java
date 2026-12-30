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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.Long2LongHashMap;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChunkWindow;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.Throwables;

/// Finds the partition frames in `Data.db` without the index, and the parts of the file that are damaged. The checksums of
/// all that is read are checked.
///
/// The trailer of a frame tells where the frame starts, which is where the one before it ends. The frames are therefore
/// found from the end of the file backwards, whatever values hold that looks like a trailer. Only before a trailer that is
/// damaged, the file is searched for the last one that ends a frame, and what is after that is a damaged part. What is below the
/// root of a frame is not read here and can be damaged.
///
/// To give the frames in the order of the file, it is first walked back for the ends of batches of them and for the damaged
/// parts. Each batch is walked back again when its turn comes, which only reads the trailers.
final class TrieTableFrameScanner implements AutoCloseable
{
    private static final int DEFAULT_BATCH_SIZE = 1 << 16;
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

    private final ChunkWindow data;
    private final RandomAccessReader frames;
    private final RandomAccessReader search;
    private final long length;
    private final int batchSize;
    private long position;
    /// The ends of the batches that were not given yet, the first in the file first.
    @Nullable
    private Deque<Long> batchEnds;
    /// The ends of the frames and damaged parts of the batch that were not given yet, the first in the file first.
    private final Deque<Long> batch = new ArrayDeque<>();
    /// Where each damaged part starts, by its end.
    private final Long2LongHashMap damagedParts = new Long2LongHashMap(-1);

    /// The part of the file that was searched last, and up to two bytes after it, as a magic can start in it.
    private final byte[] block;
    private final int blockSize;
    private long blockStart = -1;
    private int blockLength;

    TrieTableFrameScanner(FileHandle dataFile)
    {
        this(dataFile, DEFAULT_BATCH_SIZE);
    }

    @VisibleForTesting
    TrieTableFrameScanner(FileHandle dataFile, int batchSize)
    {
        this.data = open(dataFile);
        this.batchSize = batchSize;
        this.frames = data.createReader();
        this.search = data.createReader();
        this.length = data.fileLength();
        int chunkSize = data.chunkSize();
        this.blockSize = chunkSize > 0 ? chunkSize : DEFAULT_BLOCK_SIZE;
        this.block = new byte[blockSize + FrameTrailer.MAGIC_SIZE - 1];
    }

    /// Opens the frames of `dataFile` to check all that is read of them. As little as possible is lost with damaged data.
    static ChunkWindow open(FileHandle dataFile)
    {
        return ChunkWindow.checkingContent(dataFile.rebuffererFactory().verifyingSmallestChunks());
    }

    /// The position up to which the frames were given.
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
        if (batchEnds == null)
            batchEnds = findDamagedPartsAndBatchEnds();
        if (batch.isEmpty())
        {
            for (long end = batchEnds.pop(); end > position; end = startOfPartBefore(end))
                batch.push(end);
        }
        long start = position;
        position = batch.pop();
        long root = FrameTrailer.rootOf(start, position);
        ByteBuffer key = !damagedParts.containsKey(position) && startNamedBefore(position) == start ? readKey(root) : null;
        return new Frame(start, position, key != null ? root : -1, key);
    }

    private Deque<Long> findDamagedPartsAndBatchEnds()
    {
        Deque<Long> ends = new ArrayDeque<>();
        long end = length;
        for (long count = 0; end > 0; ++count)
        {
            if (count % batchSize == 0)
                ends.push(end);
            long start = startNamedBefore(end);
            if (start < 0)
            {
                start = endOfLastFrameBefore(end);
                damagedParts.put(end, start);
            }
            end = start;
        }
        return ends;
    }

    /// Where the frame or the damaged part starts that ends at `end`, once the damaged parts are known.
    private long startOfPartBefore(long end)
    {
        long start = damagedParts.get(end);
        return start >= 0 ? start : startNamedBefore(end);
    }

    /// Where the frame starts that ends at `end` according to its trailer, or -1 if there is no trailer.
    private long startNamedBefore(long end)
    {
        try
        {
            long frameLength = FrameTrailer.lengthBefore(frames, end);
            if (frameLength < 0)
                return -1;
            long start = end - FrameTrailer.size(frameLength) - frameLength;
            return start < 0 ? -1 : start;
        }
        catch (IOException | CorruptSSTableException e)
        {
            return -1;
        }
    }

    /// Whether there is what looks like a frame before `position`, or nothing.
    private boolean isAfterFrame(long position)
    {
        return position == 0 || startNamedBefore(position) >= 0;
    }

    /// Whether `position` is where data can be read again after a damaged chunk, which may have the end of another frame.
    private boolean isAfterDamagedChunk(long position)
    {
        int trailerSize = FrameTrailer.MAX_SIZE;
        return position > trailerSize && !isReadable(position - trailerSize) && isReadable(position);
    }

    private boolean isReadable(long position)
    {
        try
        {
            frames.seek(position);
            frames.readByte();
            return true;
        }
        catch (IOException | CorruptSSTableException e)
        {
            return false;
        }
    }

    /// The key of the partition whose root is at `root`, or null if there is none.
    @Nullable
    private ByteBuffer readKey(long root)
    {
        try
        {
            return TrieTableReader.partitionKeyAt(data, root);
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            return null;
        }
    }

    /// Searches for the end of the last valid frame before `end`, without the one that ends there. Returns 0 if there is none.
    private long endOfLastFrameBefore(long end)
    {
        long at = end;
        while ((at = endOfLastMagicBefore(at)) > 0)
        {
            if (isEndOfFrame(at))
                return at;
        }
        return 0;
    }

    /// Whether a valid frame ends at `end`, which has a trailer that nothing refers to.
    private boolean isEndOfFrame(long end)
    {
        long start = startNamedBefore(end);
        if (start < 0 || readKey(FrameTrailer.rootOf(start, end)) == null)
            return false;
        return isAfterFrame(start) || isAfterDamagedChunk(start);
    }

    /// Searches for the last position before `end` that has the magic of a trailer before it. Returns 0 if there is none.
    private long endOfLastMagicBefore(long end)
    {
        long lastMagic = end - 1 - FrameTrailer.MAGIC_SIZE;
        for (long at = lastMagic + FrameTrailer.MAGIC_SIZE - 1; at >= 0; at = blockStart - 1)
        {
            if (readBlock(at))
            {
                for (int i = (int) Math.min(blockLength - FrameTrailer.MAGIC_SIZE, lastMagic - blockStart); i >= 0; --i)
                {
                    if (block[i] == (byte) (FrameTrailer.MAGIC >>> 16)
                        && block[i + 1] == (byte) (FrameTrailer.MAGIC >>> 8)
                        && block[i + 2] == (byte) FrameTrailer.MAGIC)
                        return blockStart + i + FrameTrailer.MAGIC_SIZE;
                }
            }
        }
        return 0;
    }

    /// Reads the block of the file that has the byte at `at`, which is a chunk, so that one that cannot be read does not
    /// take others with it. Returns false if it cannot be read.
    private boolean readBlock(long at)
    {
        long start = at - at % blockSize;
        if (start == blockStart)
            return blockLength > 0;
        int toRead = (int) Math.min(blockSize, length - start);
        int after = start + blockSize == blockStart ? Math.min(blockLength, FrameTrailer.MAGIC_SIZE - 1) : 0;
        System.arraycopy(block, 0, block, toRead, after);
        blockStart = start;
        try
        {
            search.seek(start);
            search.readFully(block, 0, toRead);
            blockLength = toRead + after;
        }
        catch (IOException | CorruptSSTableException e)
        {
            blockLength = 0;
        }
        return blockLength > 0;
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(Throwables.close(null, frames, search, data));
    }
}
