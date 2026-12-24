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

package org.apache.cassandra.io.util;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ChunkWindowTest
{
    private static final int CHUNK_SIZE = 4096;
    private static final int CHUNKS = 20;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /// Also if the source gives the same data to all readers.
    @Test
    public void testWindowCheckingContentHasNoVerifiedData()
    {
        ByteBufferRebufferer source = new ByteBufferRebufferer(ByteBuffer.allocate(100))
        {
            @Override
            public BufferHolder rebuffer(long position)
            {
                BufferHolder holder = super.rebuffer(position);
                return new BufferHolder()
                {
                    @Override
                    public ByteBuffer buffer()
                    {
                        return holder.buffer();
                    }

                    @Override
                    public long offset()
                    {
                        return holder.offset();
                    }

                    @Override
                    public boolean isCrcVerified()
                    {
                        return true;
                    }

                    @Override
                    public void release()
                    {
                    }
                };
            }
        };
        try (ChunkWindow window = new ChunkWindow(source); ChunkWindow checking = ChunkWindow.checkingContent(source))
        {
            for (int position : new int[]{ 0, 50 })
            {
                assertTrue(window.rebuffer(position).isCrcVerified());
                assertFalse(checking.rebuffer(position).isCrcVerified());
            }
        }
    }

    @Test
    public void testReadersShareChunksAndReturnTheirBuffers() throws Throwable
    {
        byte[] content = new byte[CHUNKS * CHUNK_SIZE - 100];
        new Random(1).nextBytes(content);
        File file = FileUtils.createTempFile("chunk-window", null);
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            writer.write(content);
            writer.finish();
        }

        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        try (ChannelProxy channel = new ChannelProxy(file))
        {
            int[] reads = new int[1];
            ChunkReader source = new SimpleChunkReader(channel, content.length, BufferType.OFF_HEAP, CHUNK_SIZE)
            {
                @Override
                public boolean readChunk(long position, ByteBuffer buffer)
                {
                    ++reads[0];
                    return super.readChunk(position, buffer);
                }
            };
            ChunkWindow window = new ChunkWindow(source);
            for (int position = 0; position < content.length; position += 50)
            {
                Rebufferer reader = window.instantiateRebufferer(false);
                assertContent(content, reader.rebuffer(position), position).release();
                reader.closeReader();
            }
            assertEquals(CHUNKS, reads[0]);

            // Holders stay valid when their chunks have left the window, and after it is closed.
            List<Rebufferer.BufferHolder> holders = new ArrayList<>();
            for (int position = 0; position < content.length; position += CHUNK_SIZE)
                holders.add(window.rebuffer(position));
            window.close();
            holders.add(window.rebuffer(3 * CHUNK_SIZE));
            for (int i = 0; i < holders.size(); ++i)
                assertContent(content, holders.get(i), (i < CHUNKS ? i : 3) * CHUNK_SIZE).release();
        }
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    private static Rebufferer.BufferHolder assertContent(byte[] content, Rebufferer.BufferHolder holder, int position)
    {
        int offset = (int) holder.offset();
        assertEquals(position / CHUNK_SIZE * CHUNK_SIZE, offset);
        int length = Math.min(CHUNK_SIZE, content.length - offset);
        assertEquals(ByteBuffer.wrap(content, offset, length), holder.buffer());
        return holder;
    }
}
