/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.ChunkWindow;
import org.apache.cassandra.utils.ByteBufferUtil;

/// Reads the partition in one frame of a `Data.db`, and fails to read anything outside of it. For use by a single thread.
final class FrameRebufferer extends ByteBufferRebufferer
{
    private final ChunkWindow data;
    private final long start;
    private final long root;

    /// @param start where the frame starts
    /// @param root  the position of the root of the partition, where the trailer of the frame starts
    FrameRebufferer(ChunkWindow data, long start, long root)
    {
        super(ByteBufferUtil.EMPTY_BYTE_BUFFER);
        this.data = data;
        this.start = start;
        this.root = root;
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        if (position < start || position >= root)
            throw new UncheckedIOException(new IOException("Read at " + position + " outside of the TrieTable partition frame [" + start + ", " + root + ')'));
        BufferHolder chunk = data.rebuffer(position);
        return chunk.offset() >= start ? chunk : new FirstChunk(chunk);
    }

    @Override
    public boolean supportsConcurrentHolders()
    {
        return true;
    }

    @Override
    public boolean retainsChunks()
    {
        return data.retainsChunks();
    }

    @Override
    public boolean supportsConcurrentHolders(boolean isScan)
    {
        return true;
    }

    @Override
    public long fileLength()
    {
        return root;
    }

    /// The chunk the frame starts in, without what is before the frame.
    private final class FirstChunk implements BufferHolder
    {
        private final BufferHolder chunk;

        private FirstChunk(BufferHolder chunk)
        {
            this.chunk = chunk;
        }

        @Override
        public ByteBuffer buffer()
        {
            ByteBuffer buffer = chunk.buffer();
            buffer.position((int) (start - chunk.offset()));
            return buffer.slice();
        }

        @Override
        public long offset()
        {
            return start;
        }

        @Override
        public boolean isCrcVerified()
        {
            return chunk.isCrcVerified();
        }

        @Override
        public void release()
        {
            chunk.release();
        }
    }
}
