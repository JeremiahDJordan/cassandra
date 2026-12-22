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
package org.apache.cassandra.net;

import java.nio.ByteBuffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;

public abstract class FrameEncoder extends ChannelOutboundHandlerAdapter
{
    protected static final BufferPool bufferPool = BufferPools.forNetworking();

    /** The spare bytes a message needs before and after it to be framed in place by {@link #encodeMessage(ByteBuf)} */
    public static final int MAX_HEADER_LENGTH = 8;
    public static final int MAX_TRAILER_LENGTH = 4;

    /**
     * An abstraction useful for transparently allocating buffers that can be written to upstream
     * of the {@code FrameEncoder} without knowledge of the encoder's frame layout, while ensuring
     * enough space to write the remainder of the frame's contents is reserved.
     */
    public static class Payload
    {
        public static final int MAX_SIZE = 1 << 17;
        // isSelfContained is a flag in the Frame API, indicating if the contents consists of only complete messages
        private boolean isSelfContained;
        // the buffer to write to
        public final ByteBuffer buffer;
        // the number of header bytes to reserve
        final int headerLength;
        // the number of trailer bytes to reserve
        final int trailerLength;
        // an API-misuse detector
        private boolean isFinished = false;

        Payload(boolean isSelfContained, int payloadCapacity)
        {
            this(isSelfContained, payloadCapacity, 0, 0);
        }

        Payload(boolean isSelfContained, int payloadCapacity, int headerLength, int trailerLength)
        {
            this.isSelfContained = isSelfContained;
            this.headerLength = headerLength;
            this.trailerLength = trailerLength;

            buffer = bufferPool.getAtLeast(payloadCapacity + headerLength + trailerLength, BufferType.OFF_HEAP);
            assert buffer.capacity() >= payloadCapacity + headerLength + trailerLength;
            buffer.position(headerLength);
            buffer.limit(buffer.capacity() - trailerLength);
        }

        void setSelfContained(boolean isSelfContained)
        {
            this.isSelfContained = isSelfContained;
        }

        // do not invoke after finish()
        int length()
        {
            assert !isFinished;
            return buffer.position() - headerLength;
        }

        // do not invoke after finish()
        public int remaining()
        {
            assert !isFinished;
            return buffer.remaining();
        }

        // do not invoke after finish()
        void trim(int length)
        {
            assert !isFinished;
            buffer.position(headerLength + length);
        }

        // may not be written to or queried, after this is invoked; must be passed straight to an encoder (or release called)
        public void finish()
        {
            assert !isFinished;
            isFinished = true;
            buffer.limit(buffer.position() + trailerLength);
            buffer.position(0);
            bufferPool.putUnusedPortion(buffer);
        }

        public void release()
        {
            bufferPool.put(buffer);
        }
    }

    public interface PayloadAllocator
    {
        public static final PayloadAllocator simple = Payload::new;
        Payload allocate(boolean isSelfContained, int capacity);
    }

    public PayloadAllocator allocator()
    {
        return PayloadAllocator.simple;
    }

    /**
     * Takes ownership of the lifetime of the provided buffer, which can be assumed to be managed by BufferPool
     */
    abstract ByteBuf encode(boolean isSelfContained, ByteBuffer buffer);

    /**
     * Encodes a whole message into frames of its own, on the calling thread. Without compression the frames share the
     * memory of the message and hold their own reference to it. A message that fits in a frame is then framed in place,
     * so the buffer must have {@link #MAX_HEADER_LENGTH} bytes before its reader index and {@link #MAX_TRAILER_LENGTH}
     * after its writer index for this to overwrite. A larger message is split into frames that aren't self contained.
     *
     * @return the frames, to be written to a channel as they are
     */
    public final ByteBuf encodeMessage(ByteBuf message)
    {
        int length = message.readableBytes();
        if (length < Payload.MAX_SIZE)
            return encodeFrame(true, message, message.readerIndex(), length, true);

        int maxLength = Payload.MAX_SIZE - 1;
        int frames = (length + maxLength - 1) / maxLength;
        CompositeByteBuf encoded = message.alloc().compositeBuffer(frames);
        try
        {
            for (int offset = 0; offset < length; offset += maxLength)
                encoded.addComponent(true, encodeFrame(false, message, message.readerIndex() + offset, Math.min(maxLength, length - offset), false));
            return encoded;
        }
        catch (Throwable t)
        {
            encoded.release();
            throw t;
        }
    }

    /**
     * Encodes {@code length} bytes of {@code message} from {@code index} into one frame.
     *
     * @param inPlace whether the bytes around the payload may be overwritten with the header and trailer
     */
    ByteBuf encodeFrame(boolean isSelfContained, ByteBuf message, int index, int length, boolean inPlace)
    {
        throw new UnsupportedOperationException();
    }

    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception
    {
        // already encoded by encodeMessage
        if (msg instanceof ByteBuf)
        {
            ctx.write(msg, promise);
            return;
        }

        if (!(msg instanceof Payload))
            throw new IllegalStateException("Unexpected type: " + msg);

        Payload payload = (Payload) msg;
        ByteBuf write = encode(payload.isSelfContained, payload.buffer);
        ctx.write(write, promise);
    }
}
