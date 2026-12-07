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

package org.apache.cassandra.net;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.primitives.Bytes;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.async.NettyStreamingChannel;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The handshake with DSE nodes in the DSE modes. The first messages and answers of DSE 6.8.65, 6.9.26 and 5.1.51 nodes
 * are captured bytes; {@link FakeDse} answers the first messages of other nodes as DSE's own code does.
 */
public class DseHandshakeTest
{
    /** The first message of a DSE 6.8.65 node: 0xFF where a pre-4.0 node puts its version, then relative version 4. */
    private static final String DSE_68_FIRST_MESSAGE = "ca552dfa0400ff00";
    private static final String DSE_69_FIRST_MESSAGE = "ca552dfa0600ff00";
    /** The first message of a stream connection of DSE 6.8 and 6.9: DSE's stream version 3 and the streaming flag. */
    private static final String DSE_STREAMING_FIRST_MESSAGE = "ca552dfa0300ff08";
    /** The answers of DSE 6.8.65 and 6.9.26 nodes with their own version. */
    private static final int DSE_68_VERSION = 0x400;
    private static final int DSE_69_VERSION = 0x600;
    /** The first message of a DSE 5.1.51 node (handshake/dse-5.1.51.txt), and its answer, with version 11. */
    private static final String DSE_51_FIRST_MESSAGE = "ca552dfa00000b00";
    private static final int DSE_51_VERSION = VERSION_3014;

    private static final SocketFactory factory = new SocketFactory();

    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CommitLog.instance.start();
    }

    @AfterClass
    public static void tearDownClass() throws InterruptedException
    {
        factory.shutdownNow();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private static void dseMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
    }

    @Test
    public void testDseFirstMessage() throws Exception
    {
        // DSE 6 is answered 12, at which it also carries repair; the messages keep the 3.0.14 layouts of version 11
        for (String firstMessage : new String[]{ DSE_68_FIRST_MESSAGE, DSE_69_FIRST_MESSAGE })
            checkFirstMessage(StorageCompatibilityMode.DSE_6_9, "192.168.57.11", current_version, firstMessage, VERSION_40, "0000000c04c0a8390b");
        // DSE 5.1.51's messages (handshake/dse-5.1.51.txt) are answered 11: DSE 5.1 then records our version as 11, the
        // one it exchanges schema at
        checkFirstMessage(StorageCompatibilityMode.DSE_5_1, "127.0.51.11", null, DSE_51_FIRST_MESSAGE, VERSION_3014, "0000000b047f00330b");
    }

    private static void checkFirstMessage(StorageCompatibilityMode dseMode, String address, Integer knownVersion, String firstMessage, int answer, String thirdMessage) throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
        InetAddressAndPort peer = InetAddressAndPort.getByName(address);
        if (knownVersion == null)
            MessagingService.instance().versions.reset(peer);
        else
            MessagingService.instance().versions.set(peer, knownVersion);
        InboundChannel channel = new InboundChannel();
        channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes(firstMessage)));
        assertThat(readInt(channel)).isEqualTo(answer);

        // the third message, at the version we answered
        channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes(thirdMessage)));
        assertThat(channel.pipeline().get("deserialize")).isNotNull();
        assertThat(MessagingService.instance().versions.getRaw(peer)).isEqualTo(VERSION_3014);
        channel.close();
        MessagingService.instance().versions.reset(peer);
    }

    @Test
    public void testDseFirstMessageOutsideDseMode()
    {
        EmbeddedChannel channel = new InboundChannel();
        channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes(DSE_69_FIRST_MESSAGE)));
        assertThat((Object) channel.readOutbound()).isNull();
        channel.advanceTimeBy(HandshakeProtocol.TIMEOUT_MILLIS + 1, MILLISECONDS);
        channel.runScheduledPendingTasks();
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    public void testDseHeaderWithModernVersionsOutsideDseMode() throws Exception
    {
        assertThat((Object) HandshakeProtocol.Initiate.maybeDecode(Unpooled.wrappedBuffer(Hex.hexToBytes("ca552dfa6f00ff00")), false)).isNull();
    }

    @Test
    public void testPlainPre40FirstMessage() throws Exception
    {
        dseMode();
        InetAddressAndPort known = InetAddressAndPort.getByName("192.168.57.12");
        InetAddressAndPort unknown = InetAddressAndPort.getByName("192.168.57.13");
        MessagingService.instance().versions.set(known, current_version);
        MessagingService.instance().versions.reset(unknown);

        // DSE 6 requests 12 once it has recorded our gossiped version
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ known, unknown })
        {
            InboundChannel channel = new InboundChannel();
            channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes("ca552dfa00000c02")));
            assertThat(readInt(channel)).isEqualTo(VERSION_40);
            channel.writeInbound(Unpooled.wrappedBuffer(thirdMessage(peer)));
            assertThat(channel.pipeline().get("deserialize")).isNotNull();
            channel.close();
        }
        assertThat(MessagingService.instance().versions.getRaw(known)).isEqualTo(current_version);
        assertThat(MessagingService.instance().versions.getRaw(unknown)).isEqualTo(VERSION_3014);
    }

    @Test
    public void testEncryptionOfPre40Peer() throws Exception
    {
        dseMode();
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        // the socket's address is in another datacenter than the address the peer names in its third message
        DatabaseDescriptor.setEndpointSnitch(new AbstractNetworkTopologySnitch()
        {
            public String getRack(InetAddressAndPort endpoint)
            {
                return "rack1";
            }

            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return endpoint.getHostAddress(false).equals(InboundChannel.REMOTE.getAddress().getHostAddress()) ? "dc2" : "dc1";
            }
        });
        try
        {
            InetAddressAndPort peer = InetAddressAndPort.getByName("192.168.57.11");
            for (InternodeEncryption encryption : new InternodeEncryption[]{ InternodeEncryption.dc, InternodeEncryption.all })
            {
                InboundChannel channel = new InboundChannel(new EncryptionOptions.ServerEncryptionOptions().withInternodeEncryption(encryption));
                channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes(DSE_69_FIRST_MESSAGE)));
                assertThat(readInt(channel)).isEqualTo(VERSION_40);
                channel.writeInbound(Unpooled.wrappedBuffer(thirdMessage(peer)));
                if (encryption == InternodeEncryption.dc)
                    assertThat(channel.pipeline().get("deserialize")).isNotNull();
                else
                    assertThat(channel.isOpen()).isFalse();
                channel.close();
            }
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitch);
        }
    }

    /**
     * DSE 6.8 and 6.9 open a stream connection with one message, which isn't answered: in the DSE modes a stream session
     * reads it in DSE's stream dialect, at version 11.
     */
    @Test
    public void testDseStreamingFirstMessage() throws Exception
    {
        ByteBuf ours = HandshakeProtocol.dseStreamingFirstMessage(Unpooled.buffer().alloc());
        assertThat(Hex.bytesToHex(ByteBufUtil.getBytes(ours))).isEqualTo(DSE_STREAMING_FIRST_MESSAGE);
        ours.release();

        dseMode();
        InboundChannel channel = new InboundChannel();
        channel.writeInbound(Unpooled.wrappedBuffer(Hex.hexToBytes(DSE_STREAMING_FIRST_MESSAGE)));
        assertThat((Object) channel.readOutbound()).isNull();
        assertThat(channel.attr(NettyStreamingChannel.STREAMING_VERSION_ATTR).get()).isEqualTo(VERSION_3014);
        channel.close();
    }

    @Test
    public void testDseAnswerToFirstMessage() throws Exception
    {
        for (int answer : new int[]{ DSE_68_VERSION, DSE_69_VERSION, DSE_51_VERSION })
        {
            StorageCompatibilityMode dseMode = answer == DSE_51_VERSION ? StorageCompatibilityMode.DSE_5_1 : StorageCompatibilityMode.DSE_6_9;
            for (StorageCompatibilityMode other : new StorageCompatibilityMode[]{ mode, StorageCompatibilityMode.DSE_6_9, StorageCompatibilityMode.DSE_5_1 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(other);
                HandshakeProtocol.Accept accept = HandshakeProtocol.Accept.maybeDecode(Unpooled.buffer().writeInt(answer), current_version);
                if (other != dseMode)
                {
                    assertThat(accept).isNull();
                    continue;
                }
                assertThat(accept.maxMessagingVersion).isEqualTo(answer);
                assertThat(accept.useMessagingVersion).isZero();
            }
        }
    }

    @Test
    public void testFirstMessageLegacyVersion()
    {
        HandshakeProtocol.Initiate initiate = new HandshakeProtocol.Initiate(current_version, MessagingService.accept_messaging,
                                                                             ConnectionType.SMALL_MESSAGES, OutboundConnectionSettings.Framing.CRC,
                                                                             InetAddressAndPort.getLocalHost());
        assertThat((initiate.encodeFlags() >>> 8) & 0xFF).isEqualTo(VERSION_40);
        dseMode();
        assertThat((initiate.encodeFlags() >>> 8) & 0xFF).isEqualTo(MessagingService.VERSION_50);
    }

    @Test
    public void testConnectToDse() throws Throwable
    {
        for (int release : new int[]{ DSE_68_VERSION, DSE_69_VERSION, DSE_51_VERSION })
        {
            // 12 with DSE 6, 11 with DSE 5.1
            int version = release == DSE_51_VERSION ? VERSION_3014 : VERSION_40;
            DatabaseDescriptor.setStorageCompatibilityMode(release == DSE_51_VERSION ? StorageCompatibilityMode.DSE_5_1 : StorageCompatibilityMode.DSE_6_9);
            try (FakeDse dse = new FakeDse(release))
            {
                MessagingService.instance().versions.set(dse.address, current_version);
                OutboundConnection outbound = connectAndSend(dse.address);
                try
                {
                    assertThat(outbound.messagingVersion()).isEqualTo(VERSION_3014);
                    assertThat(MessagingService.instance().versions.getRaw(dse.address)).isEqualTo(VERSION_3014);

                    // the probe, then the pre-4.0 first message and our address in the third message, at the version
                    assertThat(dse.firstMessages).hasSize(2);
                    assertThat((dse.firstMessages.get(0)[6]) & 0xFF).isEqualTo(MessagingService.VERSION_50);
                    assertThat(dse.firstMessages.get(1)).hasSize(8);
                    assertThat((dse.firstMessages.get(1)[6]) & 0xFF).isEqualTo(version);
                    assertThat(dse.thirdMessages).hasSize(1);
                    assertThat(Hex.bytesToHex(dse.thirdMessages.get(0))).isEqualTo(String.format("000000%02x04", version) + Hex.bytesToHex(FakeDse.LOCAL.getAddress()));
                }
                finally
                {
                    outbound.close(false).get(30, SECONDS);
                    MessagingService.instance().versions.reset(dse.address);
                }
            }
        }
    }

    /**
     * A peer of unknown version whose version gossip gives while DSE answers the 4.0 first message keeps that version:
     * the next attempt sends the 4.0 first message again, and its answer records 11.
     */
    @Test
    public void testAnswerDoesNotOverwriteVersionLearntMeanwhile() throws Throwable
    {
        dseMode();
        try (FakeDse dse = new FakeDse(DSE_68_VERSION))
        {
            MessagingService.instance().versions.reset(dse.address);
            dse.beforeProbeAnswer = () -> {
                if (dse.firstMessages.size() == 1)
                    MessagingService.instance().setVersion(dse.address, current_version);
            };
            OutboundConnection outbound = connectAndSend(dse.address);
            try
            {
                assertThat(dse.firstMessages).hasSize(3);
                assertThat((dse.firstMessages.get(1)[6]) & 0xFF).isEqualTo(MessagingService.VERSION_50);
                assertThat(dse.firstMessages.get(2)).hasSize(8);
                assertThat(outbound.messagingVersion()).isEqualTo(VERSION_3014);
                assertThat(MessagingService.instance().versions.getRaw(dse.address)).isEqualTo(VERSION_3014);
            }
            finally
            {
                outbound.close(false).get(30, SECONDS);
                MessagingService.instance().versions.reset(dse.address);
            }
        }
    }

    @Test
    public void testReconnectWhenVersionCrosses40() throws Throwable
    {
        dseMode();
        try (FakeDse dse = new FakeDse(DSE_69_VERSION))
        {
            MessagingService.instance().versions.set(dse.address, VERSION_3014);
            OutboundConnections connections = OutboundConnections.unsafeCreate(new OutboundConnectionSettings(dse.address));
            MessagingService.instance().channelManagers.put(dse.address, connections);
            try
            {
                send(connections.small);
                assertThat(connections.small.messagingVersion()).isEqualTo(VERSION_3014);
                assertThat(dse.firstMessages).hasSize(1);
                Awaitility.await().atMost(30, SECONDS).until(() -> dse.messageBytes.size() == 1 && dse.messageBytes.get(0).get() > 0);

                MessagingService.instance().setVersion(dse.address, VERSION_3014);
                MessagingService.instance().setVersion(dse.address, current_version);
                // the connection is made again for the next message with the 4.0 first message, which DSE answers with
                // its own version, then at 11, and the message goes through a connection at 11
                connections.small.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                Awaitility.await().atMost(30, SECONDS).until(() -> dse.messageBytes.stream().skip(1).anyMatch(bytes -> bytes.get() > 0));
                assertThat((dse.firstMessages.get(1)[6]) & 0xFF).isEqualTo(MessagingService.VERSION_50);
            }
            finally
            {
                MessagingService.instance().channelManagers.remove(dse.address, connections);
                connections.close(false).get(30, SECONDS);
                MessagingService.instance().versions.reset(dse.address);
            }
        }
    }

    @Test
    public void testGossipedDseVersion() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("192.168.57.14");
        EndpointState state = new EndpointState(HeartBeatState.empty());
        state.markDead();
        state.addApplicationState(ApplicationState.NET_VERSION, StorageService.instance.valueFactory.networkVersion(DSE_69_VERSION));
        try
        {
            StorageService.instance.onRestart(peer, state);
            assertThat(MessagingService.instance().versions.getRaw(peer)).isEqualTo(DSE_69_VERSION);

            dseMode();
            StorageService.instance.onRestart(peer, state);
            assertThat(MessagingService.instance().versions.getRaw(peer)).isEqualTo(VERSION_3014);
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
        }
    }

    private static OutboundConnection connectAndSend(InetAddressAndPort to) throws Throwable
    {
        OutboundConnectionSettings template = new OutboundConnectionSettings(to).withDefaultReserveLimits()
                                                                                .withSocketFactory(factory)
                                                                                .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.EndpointAndGlobal reserve = new ResourceLimits.EndpointAndGlobal(new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes),
                                                                                        template.applicationSendQueueReserveGlobalCapacityInBytes);
        OutboundConnection outbound = new OutboundConnection(ConnectionType.SMALL_MESSAGES, template, reserve);
        send(outbound);
        return outbound;
    }

    private static void send(OutboundConnection outbound) throws Throwable
    {
        outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
        Awaitility.await().atMost(30, SECONDS).until(outbound::isConnected);
    }

    private static int readInt(EmbeddedChannel channel)
    {
        ByteBuf answer = channel.readOutbound();
        try
        {
            assertThat(answer.readableBytes()).isEqualTo(4);
            return answer.readInt();
        }
        finally
        {
            answer.release();
        }
    }

    /** The third message of a pre-4.0 handshake: version 11 and the address without port. */
    private static byte[] thirdMessage(InetAddressAndPort from) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeInt(VERSION_3014);
            out.writeByte(4);
            out.write(from.getAddress().getAddress());
            return out.toByteArray();
        }
    }

    /** An embedded channel between our storage port and an arbitrary peer, as the inbound handler expects. */
    private static final class InboundChannel extends EmbeddedChannel
    {
        static final InetSocketAddress REMOTE = new InetSocketAddress("192.168.57.20", 45265);

        InboundChannel()
        {
            this(new EncryptionOptions.ServerEncryptionOptions());
        }

        InboundChannel(EncryptionOptions.ServerEncryptionOptions encryption)
        {
            super(new InboundConnectionInitiator.Handler(new InboundConnectionSettings().withBindAddress(FBUtilities.getLocalAddressAndPort())
                                                                                        .withEncryption(encryption)
                                                                                        .withDefaults()));
        }

        @Override
        protected SocketAddress localAddress0()
        {
            return FBUtilities.getLocalAddressAndPort();
        }

        @Override
        protected SocketAddress remoteAddress0()
        {
            return REMOTE;
        }
    }

    /**
     * A DSE storage port. Its first message is the 8 bytes of magic and flags; DSE 6.9 echoes a requested version
     * from 10 to 12 and answers anything else with its own version, DSE 6.8 always answers its own version, DSE 5.1
     * always answers 11. A pre-4.0 first message answered in the dialect is followed by our third message; the 4.0 first
     * message is closed.
     */
    private static final class FakeDse implements AutoCloseable
    {
        static final InetAddress LOCAL = InetAddress.getLoopbackAddress();

        final InetAddressAndPort address;
        final List<byte[]> firstMessages = new CopyOnWriteArrayList<>();
        final List<byte[]> thirdMessages = new CopyOnWriteArrayList<>();
        // the bytes of messages each connection in the dialect received after its third message
        final List<AtomicLong> messageBytes = new CopyOnWriteArrayList<>();
        // run before the answer to the 4.0 first message
        volatile Runnable beforeProbeAnswer = () -> {};
        private final int version;
        private final ServerSocket server;
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final Thread acceptor;

        FakeDse(int version) throws IOException
        {
            this.version = version;
            this.server = new ServerSocket(0, 10, LOCAL);
            this.address = InetAddressAndPort.getByAddressOverrideDefaults(LOCAL, server.getLocalPort());
            this.acceptor = new Thread(this::accept, "FakeDse");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        private void accept()
        {
            while (!server.isClosed())
            {
                try
                {
                    Socket socket = server.accept();
                    sockets.add(socket);
                    Thread handler = new Thread(() -> handle(socket), "FakeDse-connection");
                    handler.setDaemon(true);
                    handler.start();
                }
                catch (IOException e)
                {
                    return;
                }
            }
        }

        private void handle(Socket socket)
        {
            try (DataInputStream in = new DataInputStream(socket.getInputStream());
                 DataOutputStream out = new DataOutputStream(socket.getOutputStream()))
            {
                byte[] first = new byte[8];
                in.readFully(first);
                int requested = first[6] & 0xFF;
                boolean probe = first[4] != 0 || first[5] != 0;
                if (probe)
                {
                    // the 4.0 first message: our address and port, then a CRC
                    byte[] rest = new byte[1 + 4 + 2 + 4];
                    in.readFully(rest);
                    first = Bytes.concat(first, rest);
                }
                firstMessages.add(first);

                int answer = version == DSE_69_VERSION && requested >= 10 && requested <= 12 ? requested : version;
                if (probe)
                    beforeProbeAnswer.run();
                out.writeInt(answer);
                out.flush();
                if (probe)
                    return;

                byte[] third = new byte[4 + 1 + 4];
                in.readFully(third);
                thirdMessages.add(third);
                AtomicLong bytes = new AtomicLong();
                messageBytes.add(bytes);
                while (in.read() >= 0)
                    bytes.incrementAndGet();
            }
            catch (IOException ignore)
            {
                // closed by the peer or by close()
            }
        }

        @Override
        public void close() throws Exception
        {
            server.close();
            for (Socket socket : sockets)
                socket.close();
            acceptor.join(TimeUnit.SECONDS.toMillis(10));
        }
    }
}
