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

import java.net.InetSocketAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class InboundConnectionInitiatorTest
{
    private static final InetSocketAddress SELF = new InetSocketAddress("127.0.0.1", 7001);
    private static final InetSocketAddress PEER = new InetSocketAddress("127.0.0.2", 7001);

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testHandshakeTimeoutWithoutInitiateMessage()
    {
        EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(new InboundConnectionSettings()));
        assertHandshakeTimesOut(channel);
    }

    @Test
    public void testHandshakeTimeoutWithIncompleteInitiateMessage()
    {
        EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(new InboundConnectionSettings()));
        // the start of an initiation message, too short to be decoded
        ByteBuf buf = Unpooled.buffer();
        buf.writeInt(Message.PROTOCOL_MAGIC);
        channel.writeInbound(buf);
        assertHandshakeTimesOut(channel);
    }

    @Test
    public void testHandshakeTimeoutWithPre40InitiateMessage()
    {
        InboundConnectionSettings settings = new InboundConnectionSettings().withAcceptMessaging(MessagingService.accept_messaging)
                                                                            .withEncryption(DatabaseDescriptor.getInternodeMessagingEncyptionOptions());
        EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(settings));
        // the first message of a peer on a messaging version before 4.0, which has no address of the peer; the handshake
        // then waits for its confirmation
        ByteBuf buf = Unpooled.buffer();
        buf.writeInt(Message.PROTOCOL_MAGIC);
        buf.writeInt(MessagingService.VERSION_30 << 8);
        channel.writeInbound(buf);
        assertHandshakeTimesOut(channel);
    }

    @Test
    public void testPre40ConnectionOnRespondedVersion() throws Throwable
    {
        InboundConnectionSettings settings = new InboundConnectionSettings().withAcceptMessaging(MessagingService.accept_messaging)
                                                                            .withEncryption(DatabaseDescriptor.getInternodeMessagingEncyptionOptions())
                                                                            .withAuthenticator(DatabaseDescriptor.getInternodeAuthenticator())
                                                                            .withHandlers(MessagingService.instance()::getInbound);
        InetAddressAndPort peer = InetAddressAndPort.getByAddress(PEER.getAddress());
        Integer peerVersion = MessagingService.instance().versions.getRawIfKnown(peer);
        CountDownLatch received = new CountDownLatch(1);
        Predicate<Message<?>> receive = message -> {
            if (message.verb() == Verb._TEST_1)
                received.countDown();
            return false;
        };
        EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(settings))
        {
            @Override
            public InetSocketAddress remoteAddress()
            {
                return PEER;
            }

            @Override
            public InetSocketAddress localAddress()
            {
                return SELF;
            }
        };
        try
        {
            MessagingService.instance().inboundSink.add(receive);
            // a DSE 6.x peer asks for 4.0 in a first message before 4.0, and goes on with the version this node responds with
            ByteBuf buf = Unpooled.buffer();
            buf.writeInt(Message.PROTOCOL_MAGIC);
            buf.writeInt(VERSION_40 << 8);
            channel.writeInbound(buf);
            ByteBuf response = channel.readOutbound();
            int version = response.readInt();
            response.release();
            assertEquals(VERSION_3014, version);
            channel.writeInbound(new HandshakeProtocol.ConfirmOutboundPre40(version, peer).encode());

            Message<NoPayload> message = Message.out(Verb._TEST_1, NoPayload.noPayload);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Message.serializer.serialize(message, out, version);
                ByteBuf frame = GlobalBufferPoolAllocator.instance.buffer(out.getLength());
                frame.writeBytes(out.getData(), 0, out.getLength());
                channel.writeInbound(frame);
            }
            assertTrue(channel.isOpen());
            assertTrue(received.await(10, SECONDS));
        }
        finally
        {
            channel.close();
            MessagingService.instance().inboundSink.remove(receive);
            MessagingService.instance().removeInbound(peer);
            if (peerVersion == null)
                MessagingService.instance().versions.reset(peer);
            else
                MessagingService.instance().versions.set(peer, peerVersion);
        }
    }

    @Test
    public void testHandshakeTimeoutCancelledWhenHandlerRemoved()
    {
        InboundConnectionInitiator.Handler handler = new InboundConnectionInitiator.Handler(new InboundConnectionSettings());
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        // as the pipeline does when the channel closes; EmbeddedChannel#close cancels every scheduled task itself
        channel.pipeline().remove(handler);
        assertEquals(-1, channel.runScheduledPendingTasks());
    }

    @Test
    public void testHandshakeTimeoutOnClosedChannelBeforeHandlerRemoved()
    {
        AtomicBoolean active = new AtomicBoolean(true);
        EmbeddedChannel channel = new EmbeddedChannel(new InboundConnectionInitiator.Handler(new InboundConnectionSettings()))
        {
            @Override
            public boolean isActive()
            {
                return active.get();
            }
        };
        // a closed socket whose pipeline teardown is still queued
        active.set(false);
        channel.advanceTimeBy(HandshakeProtocol.TIMEOUT_MILLIS + 1, MILLISECONDS);
        channel.runScheduledPendingTasks();
        assertTrue(channel.isOpen());
    }

    private static void assertHandshakeTimesOut(EmbeddedChannel channel)
    {
        assertTrue(channel.isOpen());
        channel.advanceTimeBy(HandshakeProtocol.TIMEOUT_MILLIS + 1, MILLISECONDS);
        channel.runScheduledPendingTasks();
        assertFalse(channel.isOpen());
    }
}
