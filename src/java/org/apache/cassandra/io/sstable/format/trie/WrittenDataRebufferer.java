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
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.RandomAccessReader;

/// Reads a file that is being written: the part that is flushed from the file, and the rest from the buffer of its
/// writer. For use by a single thread, before anything more is written.
///
/// Holds the blocks read last, as each of the many cursors of a walk over the rows of a partition starts in one of them.
final class WrittenDataRebufferer extends ByteBufferRebufferer
{
    static final int BLOCK_SIZE = 1 << 16;
    private static final int HELD_BLOCKS = 4;

    @Nullable
    private final RandomAccessReader flushed;
    private final BufferHolder unflushed;
    private final long flushedLength;
    private final long length;
    private final Map<Long, BufferHolder> blocks = new LinkedHashMap<>(HELD_BLOCKS * 2, 0.75f, true)
    {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, BufferHolder> eldest)
        {
            return size() > HELD_BLOCKS;
        }
    };

    /// @param flushed   what is flushed, or null if nothing is
    /// @param unflushed what follows the `flushedLength` bytes that can be read from `flushed`
    WrittenDataRebufferer(@Nullable RandomAccessReader flushed, long flushedLength, ByteBuffer unflushed)
    {
        super(unflushed);
        this.flushed = flushed;
        this.flushedLength = flushedLength;
        this.unflushed = new Block(unflushed, flushedLength);
        this.length = flushedLength + unflushed.remaining();
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        if (position >= flushedLength)
            return unflushed;
        long start = position - position % BLOCK_SIZE;
        BufferHolder block = blocks.get(start);
        if (block == null)
        {
            // Not reused, as a cursor can still read a block that is no longer held here.
            byte[] bytes = new byte[(int) Math.min(BLOCK_SIZE, flushedLength - start)];
            try
            {
                flushed.seek(start);
                flushed.readFully(bytes);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            block = new Block(ByteBuffer.wrap(bytes), start);
            blocks.put(start, block);
        }
        return block;
    }

    @Override
    public boolean supportsConcurrentHolders()
    {
        return true;
    }

    @Override
    public boolean supportsConcurrentHolders(boolean isScan)
    {
        return true;
    }

    @Override
    public long fileLength()
    {
        return length;
    }

    private static final class Block implements BufferHolder
    {
        private final ByteBuffer buffer;
        private final long offset;

        Block(ByteBuffer buffer, long offset)
        {
            this.buffer = buffer;
            this.offset = offset;
        }

        @Override
        public ByteBuffer buffer()
        {
            return buffer.duplicate();
        }

        @Override
        public long offset()
        {
            return offset;
        }

        @Override
        public void release()
        {
        }
    }
}
