/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.transport;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.metrics.ClientMessageSizeMetrics;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.service.reads.trie.RefCountedTrieBuffer;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.EventMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.BufferPools;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;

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
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testPreV5ResponseIsNotEncodedWhenChannelIsClosed()
    {
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.close().syncUninterruptibly();

        Envelope request = envelope(ProtocolVersion.V4, 16);
        List<Envelope> encoded = new ArrayList<>();
        AtomicInteger cleanups = new AtomicInteger();

        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Unframed(channel, recordingResponse(encoded), ProtocolVersion.V4, request, item -> {
            cleanups.incrementAndGet();
            item.requestEnvelope.release();
        }));
        flusher.run();

        Assertions.assertThat(encoded).as("response should not have been encoded").isEmpty();
        Assertions.assertThat(cleanups.get()).as("flush item should have been cleaned up exactly once").isOne();
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
    }

    @Test
    public void testPreV5ResponseIsEncodedWithRequestStreamId()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Envelope request = envelope(Message.Type.QUERY, 42, ProtocolVersion.V4, 16);
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Unframed(channel, new ResultMessage.Void(), ProtocolVersion.V4, request, item -> item.requestEnvelope.release()));
        flusher.run();

        Envelope written = channel.readOutbound();
        Assertions.assertThat(written.header.streamId).isEqualTo(42);
        Assertions.assertThat(written.header.version).isEqualTo(ProtocolVersion.V4);
        Assertions.assertThat(written.header.type).isEqualTo(Message.Type.RESULT);
        written.release();
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
    }

    @Test
    public void testPreV5ResponseWhoseEncodeThrows()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Message.Response failing = new ResultMessage.Void();
        failing.setCustomPayload(Collections.singletonMap("key", ByteBufferUtil.bytes("value")));
        Envelope failingRequest = envelope(Message.Type.QUERY, 42, ProtocolVersion.V3, 16);
        Envelope request = envelope(Message.Type.QUERY, 43, ProtocolVersion.V3, 16);
        AtomicInteger cleanups = new AtomicInteger();
        Consumer<Flusher.FlushItem<Message.Response>> tidy = item -> {
            cleanups.incrementAndGet();
            item.requestEnvelope.release();
        };

        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Unframed(channel, failing, ProtocolVersion.V3, failingRequest, tidy));
        flusher.enqueue(new Flusher.FlushItem.Unframed(channel, new ResultMessage.Void(), ProtocolVersion.V3, request, tidy));
        flusher.run();

        Envelope error = channel.readOutbound();
        Assertions.assertThat(error.header.streamId).isEqualTo(42);
        Assertions.assertThat(error.header.type).isEqualTo(Message.Type.ERROR);
        Assertions.assertThat(((ErrorMessage) Message.Type.ERROR.codec.decode(error.body, ProtocolVersion.V3)).error.code())
                  .isEqualTo(ExceptionCode.SERVER_ERROR);
        error.release();
        Envelope written = channel.readOutbound();
        Assertions.assertThat(written.header.streamId).isEqualTo(43);
        written.release();
        Assertions.assertThat((Object) channel.readOutbound()).isNull();
        Assertions.assertThat(cleanups.get()).as("flush items should have been cleaned up once each").isEqualTo(2);
        Assertions.assertThat(failingRequest.body.refCnt()).isZero();
        Assertions.assertThat(request.body.refCnt()).isZero();
    }

    @Test
    public void testFramedResponseIsNotEncodedWhenChannelIsClosed()
    {
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.close().syncUninterruptibly();

        Envelope request = envelope(ProtocolVersion.V5, 16);
        List<Envelope> encoded = new ArrayList<>();
        List<FrameEncoder.Payload> allocated = new ArrayList<>();
        AtomicInteger cleanups = new AtomicInteger();

        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel,
                                                     recordingResponse(encoded),
                                                     ProtocolVersion.V5,
                                                     1,
                                                     request,
                                                     recordingAllocator(allocated),
                                                     item -> {
                                                         cleanups.incrementAndGet();
                                                         item.requestEnvelope.release();
                                                     }));
        flusher.run();

        Assertions.assertThat(encoded).as("response should not have been encoded").isEmpty();
        Assertions.assertThat(allocated).as("no pooled payload should be allocated for a closed channel").isEmpty();
        Assertions.assertThat(cleanups.get()).as("flush item should have been cleaned up exactly once").isOne();
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
    }

    @Test
    public void testFramedPayloadIsReleasedWhenChannelClosesAfterStaging()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Envelope request = envelope(ProtocolVersion.V5, 16);
        List<Envelope> encoded = new ArrayList<>();
        List<FrameEncoder.Payload> allocated = new ArrayList<>();

        // the legacy flusher defers flushWrittenChannels(), so the response is staged in a FlushBuffer while
        // the channel is still open and its payload is only allocated once the channel has already closed
        Flusher flusher = Flusher.legacy(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel,
                                                     recordingResponse(encoded),
                                                     ProtocolVersion.V5,
                                                     1,
                                                     request,
                                                     recordingAllocator(allocated),
                                                     item -> item.requestEnvelope.release()));
        flusher.run();
        Assertions.assertThat(encoded).hasSize(1);
        Envelope response = encoded.get(0);
        Assertions.assertThat(response.body.refCnt()).as("response should still be staged, not yet flushed").isOne();
        Assertions.assertThat(allocated).as("no payload should be allocated before the flush").isEmpty();

        ChannelPromise closed = channel.newPromise();
        channel.unsafe().close(closed);
        closed.syncUninterruptibly();
        flusher.run();

        Assertions.assertThat(allocated).as("flush should have allocated one payload").hasSize(1);
        Assertions.assertThat(response.body.refCnt()).as("response body should have been released").isZero();
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
        // The FrameEncoder.Payload is not refCounted, so a payload handed to a closed channel is dropped
        // without its buffer returning to the pool. finish() transfers ownership to the encoder, so an
        // unfinished payload is one the flusher released itself. remaining() asserts on !isFinished,
        // so it only throws when a finish has completed
        Assertions.assertThatCode(() -> allocated.get(0).remaining())
                  .as("payload must be released rather than written to a closed channel")
                  .doesNotThrowAnyException();
    }

    @Test
    public void testFramedResponseIsEncodedWithStreamId()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Envelope request = envelope(Message.Type.QUERY, 42, ProtocolVersion.V5, 16);
        List<Envelope> encoded = new ArrayList<>();
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel,
                                                     recordingResponse(encoded),
                                                     ProtocolVersion.V5,
                                                     42,
                                                     request,
                                                     FrameEncoder.PayloadAllocator.simple,
                                                     item -> item.requestEnvelope.release()));
        flusher.run();

        Assertions.assertThat(encoded).hasSize(1);
        Assertions.assertThat(encoded.get(0).header.streamId).isEqualTo(42);
        Assertions.assertThat(encoded.get(0).header.version).isEqualTo(ProtocolVersion.V5);
        Assertions.assertThat(encoded.get(0).body.refCnt()).as("response should have been released once framed").isZero();
        FrameEncoder.Payload written = channel.readOutbound();
        Assertions.assertThat(written.buffer.getShort(2)).as("stream id in the written frame").isEqualTo((short) 42);
        written.release();
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
    }

    @Test
    public void testTrieRowsAreReleasedByFlusher() throws IOException
    {
        // sent, closed channel, and an encoding that fails as a value of the custom payload has no key
        for (boolean open : new boolean[]{ true, false })
        {
            for (boolean encodes : new boolean[]{ true, false })
            {
                EmbeddedChannel channel = new EmbeddedChannel();
                if (!open)
                    channel.close().syncUninterruptibly();

                long pooledBefore = RefCountedTrieBuffer.activePooledCount();
                RefCountedTrieBuffer buffer;
                try (DataInputBuffer in = new DataInputBuffer(new byte[]{ 1 }))
                {
                    buffer = RefCountedTrieBuffer.readPooled(in, 1);
                }
                ResultSet.ResultMetadata metadata = new ResultSet.ResultMetadata(Collections.emptyList());
                metadata.setSkipMetadata();
                Message.Response response = new ResultMessage.TrieRows(metadata, null, Collections.singletonList(
                    ResultMessage.TrieRows.Segment.builder().rowCount(1).liveTrie(buffer).build()));
                if (!encodes)
                    response.setCustomPayload(Collections.singletonMap(null, ByteBufferUtil.bytes("value")));

                Envelope request = envelope(ProtocolVersion.V5, 16);
                Flusher flusher = Flusher.immediate(channel.eventLoop());
                flusher.enqueue(new Flusher.FlushItem.Framed(channel, response, ProtocolVersion.V5, 1, request, FrameEncoder.PayloadAllocator.simple, item -> {
                    item.requestEnvelope.release();
                    item.response.release();
                }));
                Assertions.assertThat(buffer.refCount()).as("the event loop has yet to encode the segment").isOne();
                flusher.run();

                Assertions.assertThat(RefCountedTrieBuffer.activePooledCount()).isEqualTo(pooledBefore);
                FrameEncoder.Payload written = channel.readOutbound();
                Assertions.assertThat(written != null).isEqualTo(open);
                if (written != null)
                {
                    Assertions.assertThat(written.buffer.get(4)).isEqualTo((byte) (encodes ? Message.Type.RESULT : Message.Type.ERROR).opcode);
                    written.release();
                }
            }
        }
    }

    @Test
    public void testLargeFramedResponseIsReleased()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Envelope request = envelope(ProtocolVersion.V5, 16);
        List<Envelope> encoded = new ArrayList<>();
        Message.Response response = recordingResponse(encoded);
        response.setCustomPayload(Collections.singletonMap("key", ByteBuffer.allocate(Flusher.MAX_FRAMED_PAYLOAD_SIZE)));
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel,
                                                     response,
                                                     ProtocolVersion.V5,
                                                     1,
                                                     request,
                                                     FrameEncoder.PayloadAllocator.simple,
                                                     item -> item.requestEnvelope.release()));
        flusher.run();

        Assertions.assertThat(encoded).hasSize(1);
        Assertions.assertThat(encoded.get(0).body.refCnt()).as("response should have been released once framed").isZero();
        FrameEncoder.Payload written;
        int frames = 0;
        while ((written = channel.readOutbound()) != null)
        {
            written.release();
            frames++;
        }
        Assertions.assertThat(frames).isEqualTo(2);
        Assertions.assertThat(request.body.refCnt()).as("request should have been released").isZero();
    }

    @Test
    public void testFramedResponseWhoseEncodeThrows()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        Message.Response failing = new ResultMessage.Void();
        failing.setCustomPayload(Collections.singletonMap(null, ByteBufferUtil.bytes("value")));
        Envelope failingRequest = envelope(Message.Type.QUERY, 42, ProtocolVersion.V5, 16);
        Envelope request = envelope(Message.Type.QUERY, 43, ProtocolVersion.V5, 16);
        AtomicInteger cleanups = new AtomicInteger();
        Consumer<Flusher.FlushItem<Message.Response>> tidy = item -> {
            cleanups.incrementAndGet();
            item.requestEnvelope.release();
        };

        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel, failing, ProtocolVersion.V5, 42, failingRequest, FrameEncoder.PayloadAllocator.simple, tidy));
        flusher.enqueue(new Flusher.FlushItem.Framed(channel, new ResultMessage.Void(), ProtocolVersion.V5, 43, request, FrameEncoder.PayloadAllocator.simple, tidy));
        flusher.run();

        // both envelopes are in one frame: version, flags, stream id, opcode, body length, body
        FrameEncoder.Payload written = channel.readOutbound();
        ByteBuffer frame = written.buffer;
        Assertions.assertThat(frame.getShort(2)).as("stream id of the first envelope").isEqualTo((short) 42);
        Assertions.assertThat(frame.get(4)).as("opcode of the first envelope").isEqualTo((byte) Message.Type.ERROR.opcode);
        int second = Envelope.Header.LENGTH + frame.getInt(5);
        ByteBuffer errorBody = frame.duplicate();
        errorBody.position(Envelope.Header.LENGTH).limit(second);
        Assertions.assertThat(((ErrorMessage) Message.Type.ERROR.codec.decode(Unpooled.wrappedBuffer(errorBody), ProtocolVersion.V5)).error.code())
                  .isEqualTo(ExceptionCode.SERVER_ERROR);
        Assertions.assertThat(frame.getShort(second + 2)).as("stream id of the second envelope").isEqualTo((short) 43);
        written.release();
        Assertions.assertThat((Object) channel.readOutbound()).isNull();
        Assertions.assertThat(cleanups.get()).as("flush items should have been cleaned up once each").isEqualTo(2);
        Assertions.assertThat(failingRequest.body.refCnt()).isZero();
        Assertions.assertThat(request.body.refCnt()).isZero();
    }

    @Test
    public void testFramedEvents()
    {
        EmbeddedChannel channel = new EmbeddedChannel();

        List<Envelope> encoded = new ArrayList<>();
        Message.Response failing = new ResultMessage.Void();
        failing.setCustomPayload(Collections.singletonMap(null, ByteBufferUtil.bytes("value")));
        long bytesSent = ClientMessageSizeMetrics.bytesSent.getCount();
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        flusher.enqueue(new Flusher.FlushItem.Framed(channel, failing, ProtocolVersion.V5, EventMessage.EVENT_MESSAGE_STREAM_ID, null, FrameEncoder.PayloadAllocator.simple, item -> {}));
        flusher.enqueue(new Flusher.FlushItem.Framed(channel, recordingResponse(encoded), ProtocolVersion.V5, EventMessage.EVENT_MESSAGE_STREAM_ID, null, FrameEncoder.PayloadAllocator.simple, item -> {}));
        flusher.run();

        FrameEncoder.Payload written = channel.readOutbound();
        Assertions.assertThat(written.buffer.getShort(2)).as("stream id in the written frame").isEqualTo((short) EventMessage.EVENT_MESSAGE_STREAM_ID);
        Assertions.assertThat(written.buffer.limit()).as("the written frame holds one event").isEqualTo(CQLMessageHandler.envelopeSize(encoded.get(0).header));
        Assertions.assertThat(ClientMessageSizeMetrics.bytesSent.getCount() - bytesSent).as("bytes sent for the event").isEqualTo(written.buffer.limit());
        written.release();
        Assertions.assertThat((Object) channel.readOutbound()).isNull();
        Assertions.assertThat(encoded.get(0).body.refCnt()).as("event should have been released once framed").isZero();
    }

    private static Message.Response recordingResponse(List<Envelope> encoded)
    {
        return new ResultMessage.Void()
        {
            @Override
            public Envelope encode(ProtocolVersion version, int streamId)
            {
                Envelope envelope = super.encode(version, streamId);
                encoded.add(envelope);
                return envelope;
            }
        };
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

    private static Envelope envelope(ProtocolVersion version, int bodySize)
    {
        return envelope(Message.Type.RESULT, 1, version, bodySize);
    }

    private static Envelope envelope(Message.Type type, int streamId, ProtocolVersion version, int bodySize)
    {
        return Envelope.create(type,
                               streamId,
                               version,
                               EnumSet.noneOf(Envelope.Header.Flag.class),
                               CBUtil.allocator.buffer(bodySize));
    }

    private static FrameEncoder.PayloadAllocator recordingAllocator(List<FrameEncoder.Payload> allocated)
    {
        return (boolean selfContained, int capacity) ->
        {
            FrameEncoder.Payload payload = FrameEncoder.PayloadAllocator.simple.allocate(selfContained, capacity);
            allocated.add(payload);
            return payload;
        };
    }

    private void flush(int responses, int bodySize)
    {
        Flusher flusher = Flusher.immediate(channel.eventLoop());
        for (int i = 0; i < responses; i++)
        {
            Message.Response response = new ResultMessage.Void()
            {
                @Override
                public Envelope encode(ProtocolVersion version, int streamId)
                {
                    ByteBuf body = Unpooled.wrappedBuffer(new byte[bodySize]);
                    return Envelope.create(Message.Type.RESULT, streamId, version, EnumSet.noneOf(Envelope.Header.Flag.class), body);
                }
            };
            flusher.enqueue(new Flusher.FlushItem.Framed(channel, response, ProtocolVersion.V5, i, null, (s, c) -> allocator.allocate(s, c), item -> {}));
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
