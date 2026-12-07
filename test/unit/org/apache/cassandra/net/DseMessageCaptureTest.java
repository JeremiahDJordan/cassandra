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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Bytes;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.messages.FailSession;
import org.apache.cassandra.repair.messages.PrepareMessage;
import org.apache.cassandra.repair.messages.ValidationResponse;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Mutations at messaging version 11 captured on a test cluster of two data centers, DSE 6.9.26 in {@code dc1}
 * (192.168.57.11-13) and {@code dc2} running this software on .15 and .16 next to the DSE node .14.
 */
public class DseMessageCaptureTest
{
    /**
     * The DSE coordinator .11 (message id 228716) to the forwarder .15, which forwards it to .14 (id 228717) and .16
     * (id 228718). DSE writes a 128-byte {@code FWD_TO} value of which the two targets use the first 22 bytes.
     */
    private static final String DSE_COORDINATOR_MUTATION =
        "ca552dfa00037d6c3bd728d904c0a8390b000000000000000200064657445f54" +
        "4f000000800000000204c0a8390e00037d6d04c0a8391000037d6e0000000000" +
        "0000000000000000000000000000000000000000000000000000000000000000" +
        "0000000000000000000000000000000000000000000000000000000000000000" +
        "0000000000000000000000000000000000000000000000000000000000000000" +
        "0000000000000743414c5f42414300000001000000004a01c4834b13c80011f1" +
        "a25361ddf55403e5047735950610fd3d87129d1058000002016e017601240006" +
        "63616e61727900080000000000003e39080e37313232306638313a3135393239" +
        "01";

    /** The coordinator .15 (message id 10664) to the DSE forwarder .11, which forwards it to .12 and .13. */
    private static final String UPGRADED_COORDINATOR_MUTATION =
        "ca552dfa000029a83bd72bd304c0a8390f000000000000000200064657445f54" +
        "4f000000160000000204c0a8390c000029a804c0a8390d000029a8000743414c" +
        "5f42414300000001000000004a01c4834b13c80011f1a25361ddf55403e50477" +
        "44d78410fd3d8712a8b381000002016e01760124000663616e61727900080000" +
        "000000003e46080e37313232306638313a313539343201";

    /** The DSE forwarder .14 to .15 (message id 228708): the write of the coordinator .11 in {@code FWD_FRM}. */
    private static final String DSE_FORWARDER_MUTATION =
        "ca552dfa00037d643bd7278604c0a8390e000000000000000200074657445f46" +
        "524d00000004c0a8390b000743414c5f42414300000001000000004901ee149e" +
        "c0c80011f191f6dffc55650c1a0477ce2bf510fd3d871297d42c000002016e01" +
        "760124000663616e617279000800000000000020aa080d35653538313963373a" +
        "3833363201";

    /**
     * DSE 6.8.66 at messaging version 12 acknowledging the PREPARE of a repair (message id 1): an INTERNAL_RESPONSE whose
     * payload is the byte that names the message it answers, 5.
     */
    private static final String DSE_PREPARE_ACK = "ca552dfa000000014c05df67047f00000100000017000000000000000105";

    /** DSE 6.8.66 at messaging version 12: REPAIR_MESSAGE with the byte of VALIDATION_COMPLETE, 1, for the table g.n. */
    private static final String DSE_VALIDATION_COMPLETE =
        "ca552dfaffffffff4c0621f0047f0000010000002000000000000000ef0101b8" +
        "e44980f18b11f1b9d702708686d52fbbe05d72f18b11f1b9d702708686d52f00" +
        "016700016e000000010500000008831993af1d7c000000000008831993af1d7c" +
        "000001000000017e00000000000000040000000000000004002b6f72672e6170" +
        "616368652e63617373616e6472612e6468742e4d75726d757233506172746974" +
        "696f6e657200000008831993af1d7c000000000008831993af1d7c0000020000" +
        "0008031993af1d7bffff0200000008c31993af1d7bffff0100012041c1cbb9a8" +
        "8f1df79fb36b6e123a9efe9b5794a9a477e22ae4c139437d3abfe60200000008" +
        "431993af1d7bffff01000100";

    private static final int CREATED_AT_OFFSET = 4 + 4;
    private static final int ADDRESS_OFFSET = CREATED_AT_OFFSET + 4;
    private static final int VERB_OFFSET = ADDRESS_OFFSET + 1 + 4;
    private static final int FWD_TO_VALUE_OFFSET = VERB_OFFSET + 4 + 4 + 2 + 6 + 4;
    private static final int USED_FWD_TO_LENGTH = 4 + 2 * (1 + 4 + 4);
    private static final int UPGRADED_COORDINATOR_PARAMS_END = FWD_TO_VALUE_OFFSET + USED_FWD_TO_LENGTH + 2 + 7 + 4 + 1;

    private static final TableId DEFAULT_CANARY = TableId.fromString("c4834b13-c800-11f1-a253-61ddf55403e5");
    private static final TableId PAXOS_SERIAL_CANARY = TableId.fromString("ee149ec0-c800-11f1-91f6-dffc55650c1a");

    private static InetAddressAndPort peer;

    @BeforeClass
    public static void setUp() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        peer = InetAddressAndPort.getByName("127.0.0.42");
    }

    @Test
    public void testPaddedForwardTo() throws Exception
    {
        Message.Header header = assertHeader(Hex.hexToBytes(DSE_COORDINATOR_MUTATION), 228716, DEFAULT_CANARY);
        assertThat(header.forwardTo().targets).containsExactly(InetAddressAndPort.getByName("192.168.57.14"),
                                                               InetAddressAndPort.getByName("192.168.57.16"));
        assertThat(header.forwardTo().messageIds).containsExactly(228717, 228718);
        assertThat(header.forwardTo().useSameMessageID(228716)).isFalse();
        assertThat(header.callBackOnFailure()).isTrue();
    }

    @Test
    public void testForwardFrom() throws Exception
    {
        Message.Header header = assertHeader(Hex.hexToBytes(DSE_FORWARDER_MUTATION), 228708, PAXOS_SERIAL_CANARY);
        assertThat(header.respondTo()).isEqualTo(InetAddressAndPort.getByName("192.168.57.11"));
        assertThat(header.callBackOnFailure()).isTrue();
    }

    @Test
    public void testUpgradedCoordinatorHeaderBytes() throws Exception
    {
        byte[] packet = Hex.hexToBytes(UPGRADED_COORDINATOR_MUTATION);
        Message.Header header = assertHeader(packet, 10664, DEFAULT_CANARY);
        assertThat(header.forwardTo().useSameMessageID(10664)).isTrue();

        // only the creation time and the verb differ: an echo request has no payload that needs a schema
        ForwardingInfo forwardTo = new ForwardingInfo(ImmutableList.of(InetAddressAndPort.getByName("192.168.57.12"),
                                                                       InetAddressAndPort.getByName("192.168.57.13")),
                                                      new long[]{ 10664, 10664 });
        Message<NoPayload> message = Message.builder(Verb.ECHO_REQ, NoPayload.noPayload)
                                            .withId(10664)
                                            .from(InetAddressAndPort.getByName("192.168.57.15"))
                                            .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                                            .withParam(ParamType.FORWARD_TO, forwardTo)
                                            .build();
        byte[] written;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, VERSION_3014);
            written = out.toByteArray();
        }
        assertThat(written).hasSize(UPGRADED_COORDINATOR_PARAMS_END + 4);
        assertThat(Arrays.copyOfRange(written, 0, CREATED_AT_OFFSET)).isEqualTo(Arrays.copyOfRange(packet, 0, CREATED_AT_OFFSET));
        assertThat(Arrays.copyOfRange(written, ADDRESS_OFFSET, VERB_OFFSET)).isEqualTo(Arrays.copyOfRange(packet, ADDRESS_OFFSET, VERB_OFFSET));
        assertThat(Arrays.copyOfRange(written, VERB_OFFSET + 4, UPGRADED_COORDINATOR_PARAMS_END))
        .isEqualTo(Arrays.copyOfRange(packet, VERB_OFFSET + 4, UPGRADED_COORDINATOR_PARAMS_END));
    }

    @Test
    public void testPaddedValueBeforeUnknownParam() throws Exception
    {
        TimeUUID session = TimeUUID.Generator.nextTimeUUID();
        char[] longName = new char[40000];
        Arrays.fill(longName, 'x');
        byte[] message;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeInt(Message.PROTOCOL_MAGIC);
            out.writeInt(42);
            out.writeInt((int) FBUtilities.now().toEpochMilli());
            out.writeByte(4);
            out.write(peer.getAddress().getAddress());
            out.writeInt(Verb.ECHO_REQ.id);
            out.writeInt(3);
            out.writeUTF("TraceSession");
            out.writeInt((int) TimeUUID.sizeInBytes() + 3);
            session.serialize(out);
            out.write(new byte[3]);
            out.writeUTF(new String(longName));
            out.writeInt(3);
            out.write(new byte[]{ 1, 2, 3 });
            out.writeUTF("CAL_BAC");
            out.writeInt(1);
            out.writeByte(0);
            out.writeInt(0);
            message = out.toByteArray();
        }

        ByteBuffer buf = ByteBuffer.wrap(message);
        assertThat(Message.serializer.inferMessageSize(buf, 0, message.length, VERSION_3014)).isEqualTo(message.length);
        Message.Header header = Message.serializer.extractHeader(buf, peer, approxTime.now(), VERSION_3014);
        assertThat(header.traceSession()).isEqualTo(session);
        assertThat(header.callBackOnFailure()).isTrue();
        try (DataInputBuffer in = new DataInputBuffer(message))
        {
            Message<?> received = Message.serializer.deserialize(in, header, VERSION_3014);
            assertThat(received.traceSession()).isEqualTo(session);
            assertThat(in.available()).isZero();
        }
        try (DataInputBuffer in = new DataInputBuffer(message))
        {
            Message<?> received = Message.serializer.deserialize(in, peer, VERSION_3014);
            assertThat(received.callBackOnFailure()).isTrue();
            assertThat(in.available()).isZero();
        }
    }

    @Test
    public void testResponseReadWithItsRequestSerializer() throws Exception
    {
        UUID schema = UUID.randomUUID();
        Message<UUID> response = Message.builder(Verb.SCHEMA_VERSION_RSP, schema).withId(44).from(peer).build();
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(response, out, VERSION_3014);
            bytes = out.toByteArray();
        }

        // without a callback the payload is skipped
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            Message<?> received = Message.serializer.deserialize(in, peer, VERSION_3014);
            assertThat(received.verb()).isEqualTo(Verb.REQUEST_RSP);
            assertThat(received.payload).isNull();
            assertThat(in.available()).isZero();
        }

        Message<NoPayload> request = Message.builder(Verb.SCHEMA_VERSION_REQ, NoPayload.noPayload).withId(44).from(FBUtilities.getBroadcastAddressAndPort()).build();
        MessagingService.instance().callbacks.addWithExpiration((RequestCallback<Object>) msg -> {}, request, peer);
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            Message<?> received = Message.serializer.deserialize(in, peer, VERSION_3014);
            assertThat(received.verb()).isEqualTo(Verb.REQUEST_RSP);
            assertThat(received.payload).isEqualTo(schema);
        }
        finally
        {
            MessagingService.instance().callbacks.removeAndRespond(44, peer, request);
        }
    }

    @Test
    public void testDseRepairMessages() throws Exception
    {
        PrepareMessage prepare = new PrepareMessage(TimeUUID.Generator.nextTimeUUID(), ImmutableList.of(), ImmutableList.of(), false,
                                                    ActiveRepairService.UNREPAIRED_SSTABLE, false, PreviewKind.NONE);
        Message<PrepareMessage> request = Message.builder(Verb.PREPARE_MSG, prepare).withId(1).from(FBUtilities.getBroadcastAddressAndPort()).build();
        MessagingService.instance().callbacks.addWithExpiration((RequestCallback<Object>) msg -> {}, request, peer);
        byte[] validation = Hex.hexToBytes(DSE_VALIDATION_COMPLETE);
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(DSE_PREPARE_ACK + DSE_VALIDATION_COMPLETE)))
        {
            // the acknowledgement's byte is skipped, and the next message is read from its start
            assertThat(Message.serializer.deserialize(in, peer, VERSION_3014).verb()).isEqualTo(Verb.INTERNAL_RSP);
            Message<?> received = Message.serializer.deserialize(in, peer, VERSION_3014);
            assertThat(received.verb()).isEqualTo(Verb.VALIDATION_RSP);
            ValidationResponse response = (ValidationResponse) received.payload;
            assertThat(response.desc.columnFamily).isEqualTo("n");
            assertThat(response.success()).isTrue();
            assertThat(in.available()).isZero();
        }
        finally
        {
            MessagingService.instance().callbacks.removeAndRespond(1, peer, request);
        }
        assertThat(Message.serializer.extractHeader(ByteBuffer.wrap(validation), peer, approxTime.now(), VERSION_3014).verb).isEqualTo(Verb.VALIDATION_RSP);

        // this node's repair messages: REPAIR_MESSAGE, then the byte that names the message
        Message<?> message = Message.builder(Verb.FAILED_SESSION_MSG, new FailSession(prepare.parentRepairSession)).withId(2).from(peer).build();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, VERSION_3014);
            byte[] bytes = out.toByteArray();
            assertThat(ByteBuffer.wrap(bytes).getInt(VERB_OFFSET)).isEqualTo(32);
            assertThat(bytes[VERB_OFFSET + 4 + 4 + 4]).isEqualTo((byte) 11);
            // its size is known once that byte is read
            assertThat(Message.serializer.inferMessageSize(ByteBuffer.wrap(bytes), 0, VERB_OFFSET + 4 + 4 + 4, VERSION_3014)).isEqualTo(-1);
            assertThat(Message.serializer.inferMessageSize(ByteBuffer.wrap(bytes), 0, VERB_OFFSET + 4 + 4 + 4 + 1, VERSION_3014)).isEqualTo(bytes.length);
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                Message<?> received = Message.serializer.deserialize(in, peer, VERSION_3014);
                assertThat(received.verb()).isEqualTo(Verb.FAILED_SESSION_MSG);
                assertThat(((FailSession) received.payload).sessionID).isEqualTo(prepare.parentRepairSession);
            }

            // one of DSE's incremental repair messages, here a STATUS_REQUEST, is dropped unread
            byte[] statusRequest = bytes.clone();
            statusRequest[VERB_OFFSET + 4 + 4 + 4] = 12;
            long now = approxTime.now();
            Message.Header header = Message.serializer.extractHeader(ByteBuffer.wrap(statusRequest), peer, now, VERSION_3014);
            assertThat(approxTime.isAfter(now, header.expiresAtNanos)).isTrue();
            try (DataInputBuffer in = new DataInputBuffer(Bytes.concat(statusRequest, bytes)))
            {
                assertThat(Message.serializer.deserialize(in, peer, VERSION_3014).payload).isNull();
                assertThat(Message.serializer.deserialize(in, peer, VERSION_3014).verb()).isEqualTo(Verb.FAILED_SESSION_MSG);
            }
        }
    }

    /**
     * In DSE_5_1, repair with DSE 5.1 nodes is refused before a PREPARE goes to one.
     */
    @Test
    public void testRepairWithDse51Refused() throws Exception
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        InetAddressAndPort dse51 = InetAddressAndPort.getByName("127.0.51.11");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try
        {
            MessagingService.instance().versions.reset(dse51);
            assertThat(ApacheUpgradePath.repairRefusal(dse51)).contains("has an unknown messaging version");
            MessagingService.instance().versions.set(dse51, VERSION_3014);
            assertThat(ApacheUpgradePath.repairRefusal(dse51)).contains("127.0.51.11").contains("is a DSE 5.1 node, with which this release doesn't repair");
            assertThat(MessagingService.instance().isDse51Node(dse51)).isTrue();

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThat(ApacheUpgradePath.repairRefusal(dse51)).isNull();
            assertThat(MessagingService.instance().isDse51Node(dse51)).isFalse();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            MessagingService.instance().versions.reset(dse51);
        }
    }

    @Test
    public void testResponseExpiresWithItsRequest() throws Exception
    {
        // a range read waits longer than a generic response would live
        Message<NoPayload> request = Message.builder(Verb.RANGE_REQ, NoPayload.noPayload)
                                            .withId(43)
                                            .from(FBUtilities.getBroadcastAddressAndPort())
                                            .withExpiresAt(approxTime.now() + TimeUnit.MINUTES.toNanos(10))
                                            .build();
        MessagingService.instance().callbacks.addWithExpiration((RequestCallback<Object>) msg -> {}, request, peer);
        try
        {
            Message<NoPayload> response = Message.builder(Verb.ECHO_RSP, NoPayload.noPayload).withId(43).from(peer).build();
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Message.serializer.serialize(response, out, VERSION_3014);
                Message.Header header = Message.serializer.extractHeader(out.buffer(), peer, approxTime.now(), VERSION_3014);
                assertThat(header.verb).isEqualTo(Verb.INTERNAL_RSP);
                assertThat(header.expiresAtNanos).isEqualTo(request.expiresAtNanos());
            }
        }
        finally
        {
            MessagingService.instance().callbacks.removeAndRespond(43, peer, request);
        }
    }

    /**
     * Frames a captured mutation as {@link InboundMessageHandler} does. Its table is unknown here: reading the payload
     * fails on the table id, its first field, which shows where the payload starts.
     */
    private static Message.Header assertHeader(byte[] packet, long id, TableId table) throws IOException
    {
        ByteBuffer buf = ByteBuffer.wrap(packet);
        assertThat(Message.serializer.inferMessageSize(buf, 0, packet.length, VERSION_3014)).isEqualTo(packet.length);

        Message.Header header = Message.serializer.extractHeader(buf, peer, approxTime.now(), VERSION_3014);
        assertThat(header.id).isEqualTo(id);
        assertThat(header.verb).isEqualTo(Verb.MUTATION_REQ);
        assertThat(header.from).isEqualTo(peer);

        try (DataInputBuffer in = new DataInputBuffer(buf, false))
        {
            assertThatThrownBy(() -> Message.serializer.deserialize(in, header, VERSION_3014))
            .isInstanceOfSatisfying(UnknownTableException.class, e -> assertThat(e.id).isEqualTo(table));
        }
        return header;
    }
}
