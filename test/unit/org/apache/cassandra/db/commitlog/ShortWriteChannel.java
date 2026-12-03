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
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A mock {@link FileChannel} over a byte array. Each write writes at most {@code maxWrite} bytes, and the write
 * numbered {@code failingWrite} (counting from 1) throws instead.
 */
class ShortWriteChannel
{
    final byte[] file;
    final FileChannel channel = mock(FileChannel.class);
    private final int maxWrite;
    private final int failingWrite;
    private int writes;
    private long position;

    ShortWriteChannel(int size, int maxWrite) throws IOException
    {
        this(size, maxWrite, 0);
    }

    ShortWriteChannel(int size, int maxWrite, int failingWrite) throws IOException
    {
        this.file = new byte[size];
        this.maxWrite = maxWrite;
        this.failingWrite = failingWrite;
        when(channel.isOpen()).thenReturn(true);
        when(channel.position()).thenAnswer(invocation -> position);
        when(channel.position(anyLong())).thenAnswer(invocation -> {
            position = invocation.getArgument(0);
            return channel;
        });
        when(channel.write(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> write(new ByteBuffer[]{ invocation.getArgument(0) }, invocation.getArgument(1)));
        when(channel.write(any(ByteBuffer.class))).thenAnswer(invocation -> advance(write(new ByteBuffer[]{ invocation.getArgument(0) }, position)));
        when(channel.write(any(ByteBuffer[].class))).thenAnswer(invocation -> (long) advance(write(invocation.getArgument(0), position)));
    }

    private int advance(int length)
    {
        position += length;
        return length;
    }

    private int write(ByteBuffer[] srcs, long offset) throws IOException
    {
        if (++writes == failingWrite)
            throw new IOException("No space left on device");
        int length = 0;
        for (ByteBuffer src : srcs)
        {
            while (src.hasRemaining() && length < maxWrite)
                file[(int) offset + length++] = src.get();
        }
        return length;
    }
}
