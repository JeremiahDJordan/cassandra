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

import java.util.EnumSet;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.net.FrameEncoderLZ4;

import static org.junit.Assert.assertEquals;

public class FlusherTest
{
    private static final int LARGE_RESPONSE_SIZE = 4096;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp()
    {
        DatabaseDescriptor.setNativeTransportLargeResponseThreshold(new DataStorageSpec.IntBytesBound(LARGE_RESPONSE_SIZE));
    }

    @Test
    public void testLargeResponsesHaveFramesOfTheirOwn()
    {
        int bodySize = LARGE_RESPONSE_SIZE - Envelope.Header.LENGTH;
        assertEquals(1, framesOfTwoResponses(bodySize - 1, request()));
        assertEquals(2, framesOfTwoResponses(bodySize, request()));

        // events are sent in order, so a large one can't overtake those collated into a frame
        assertEquals(1, framesOfTwoResponses(bodySize, null));

        DatabaseDescriptor.setNativeTransportLargeResponseThreshold(null);
        assertEquals(1, framesOfTwoResponses(bodySize, request()));
    }

    private static int framesOfTwoResponses(int bodySize, Envelope request)
    {
        EmbeddedChannel channel = new EmbeddedChannel(FrameEncoderCrc.instance);
        flush(channel, framed(channel, response(ProtocolVersion.V5, bodySize), request), framed(channel, response(ProtocolVersion.V5, bodySize), request));
        int frames = channel.outboundMessages().size();
        channel.releaseOutbound();
        return frames;
    }

    @Test
    public void testLargePreV5ResponseIsReleasedWhenChannelIsClosed()
    {
        EmbeddedChannel channel = closedChannel();
        Envelope response = response(ProtocolVersion.V4, LARGE_RESPONSE_SIZE);
        flush(channel, new Flusher.FlushItem.Unframed(channel, response, null, item -> {}));
        assertEquals(0, response.body.refCnt());
    }

    @Test
    public void testLargeFramedResponseIsReleasedWhenChannelIsClosed()
    {
        EmbeddedChannel channel = closedChannel();
        Envelope response = response(ProtocolVersion.V5, LARGE_RESPONSE_SIZE);
        flush(channel, framed(channel, response, request()));
        assertEquals(0, response.body.refCnt());
    }

    @Test
    public void testResponseWhoseFramingThrowsIsFramedByFlusher()
    {
        EmbeddedChannel channel = new EmbeddedChannel();
        Envelope envelope = response(ProtocolVersion.V5, LARGE_RESPONSE_SIZE);
        Envelope response = new Envelope(envelope.header, withFailingAllocator(envelope.body));
        flush(channel, new Flusher.FlushItem.Framed(channel, response, request(), FrameEncoderLZ4.fastInstance, item -> item.response.release()));

        FrameEncoder.Payload written = channel.readOutbound();
        assertEquals(Message.Type.RESULT.opcode, written.buffer.get(4));
        assertEquals(LARGE_RESPONSE_SIZE, written.buffer.getInt(5));
        written.release();
    }

    private static ByteBuf withFailingAllocator(ByteBuf body)
    {
        ByteBuf copy = new UnpooledHeapByteBuf(UnpooledByteBufAllocator.DEFAULT, body.capacity(), body.capacity())
        {
            @Override
            public ByteBufAllocator alloc()
            {
                throw new IllegalStateException("injected");
            }
        };
        copy.writeBytes(body, 0, body.writerIndex()).readerIndex(body.readerIndex());
        body.release();
        return copy;
    }

    private static EmbeddedChannel closedChannel()
    {
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.close().syncUninterruptibly();
        return channel;
    }

    private static Flusher.FlushItem.Framed framed(EmbeddedChannel channel, Envelope response, Envelope request)
    {
        return new Flusher.FlushItem.Framed(channel, response, request, FrameEncoderCrc.instance, item -> item.response.release());
    }

    private static Envelope request()
    {
        return Envelope.create(Message.Type.QUERY, 1, ProtocolVersion.V5, EnumSet.noneOf(Envelope.Header.Flag.class), Unpooled.EMPTY_BUFFER);
    }

    private static Envelope response(ProtocolVersion version, int bodySize)
    {
        ByteBuf body = Envelope.allocateBody(version, bodySize);
        body.writeZero(bodySize);
        return Envelope.create(Message.Type.RESULT, 1, version, EnumSet.noneOf(Envelope.Header.Flag.class), body);
    }

    private static void flush(EmbeddedChannel channel, Flusher.FlushItem<?>... items)
    {
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        for (Flusher.FlushItem<?> item : items)
            flusher.enqueue(item);
        flusher.run();
    }
}
