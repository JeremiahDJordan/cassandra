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

package org.apache.cassandra.transport;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Queue;

import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.apache.cassandra.net.FrameEncoderCrc.HEADER_AND_TRAILER_LENGTH;
import static org.apache.cassandra.transport.Flusher.MAX_FRAMED_PAYLOAD_SIZE;
import static org.apache.cassandra.transport.Flusher.MAX_UNFLUSHED_FRAMES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class FlusherTest
{
    private final List<Integer> flushedFrames = new ArrayList<>();
    private boolean closeOnFlush;
    private FrameEncoder.PayloadAllocator allocator = FrameEncoderCrc.instance.allocator();

    private final EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter()
    {
        @Override
        public void flush(ChannelHandlerContext ctx)
        {
            if (closeOnFlush)
            {
                ctx.close();
                return;
            }
            Queue<Object> sent = ((EmbeddedChannel) ctx.channel()).outboundMessages();
            int before = sent.size();
            ctx.flush();
            flushedFrames.add(sent.size() - before);
        }
    }, FrameEncoderCrc.instance);

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testLargeResponseIsFlushedOnce()
    {
        int size = 3 * MAX_FRAMED_PAYLOAD_SIZE + 1024;
        flush(1, size - Envelope.Header.LENGTH);
        assertSent(size, 4);
    }

    @Test
    public void testVeryLargeResponseIsFlushedInParts()
    {
        int size = 2 * MAX_UNFLUSHED_FRAMES * MAX_FRAMED_PAYLOAD_SIZE + 1024;
        flush(1, size - Envelope.Header.LENGTH);
        assertSent(size, MAX_UNFLUSHED_FRAMES, MAX_UNFLUSHED_FRAMES, 1);
    }

    @Test
    public void testSmallResponsesAreFlushedOnce()
    {
        int size = MAX_FRAMED_PAYLOAD_SIZE / 2;
        flush(6, size - Envelope.Header.LENGTH);
        assertSent(6L * size, 3);
    }

    @Test
    public void testManySmallResponsesAreFlushedInParts()
    {
        int size = MAX_FRAMED_PAYLOAD_SIZE / 2;
        int responses = 2 * (MAX_UNFLUSHED_FRAMES + 1);
        flush(responses, size - Envelope.Header.LENGTH);
        assertSent((long) responses * size, MAX_UNFLUSHED_FRAMES, 1);
    }

    @Test
    public void testFrameIsFlushedWhenTheNextOneFails()
    {
        // Fits on the small-response path, but two responses require separate frames.
        int size = MAX_FRAMED_PAYLOAD_SIZE - 1024;
        allocator = (isSelfContained, capacity) -> {
            allocator = (s, c) -> { throw new OutOfMemoryError("test"); };
            return FrameEncoderCrc.instance.allocator().allocate(isSelfContained, capacity);
        };
        assertThatThrownBy(() -> flush(2, size - Envelope.Header.LENGTH)).isInstanceOf(OutOfMemoryError.class);
        assertSent(size, 1);
    }

    @Test
    public void testUnflushedFramesAreReleasedWhenChannelIsClosed()
    {
        long used = BufferPools.forNetworking().usedSizeInBytes();
        closeOnFlush = true;
        flush(1, 3 * MAX_FRAMED_PAYLOAD_SIZE);
        assertEquals(used, BufferPools.forNetworking().usedSizeInBytes());
    }

    private void flush(int responses, int bodySize)
    {
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        for (int i = 0; i < responses; i++)
        {
            ByteBuf body = Unpooled.wrappedBuffer(new byte[bodySize]);
            Envelope response = Envelope.create(Message.Type.RESULT, i, ProtocolVersion.V5, EnumSet.noneOf(Envelope.Header.Flag.class), body);
            flusher.enqueue(new Flusher.FlushItem.Framed(channel, response, null, (s, c) -> allocator.allocate(s, c), item -> item.response.release()));
        }
        flusher.run();
    }

    private void assertSent(long payloadSize, Integer... framesPerFlush)
    {
        assertThat(flushedFrames).containsExactly(framesPerFlush);
        long size = 0;
        int frames = 0;
        for (ByteBuf frame; (frame = channel.readOutbound()) != null; frame.release(), frames++)
            size += frame.readableBytes();
        assertEquals(payloadSize + (long) frames * HEADER_AND_TRAILER_LENGTH, size);
    }
}
