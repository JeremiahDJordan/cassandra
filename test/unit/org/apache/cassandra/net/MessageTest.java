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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.ByteOrderedPartitioner.BytesToken;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService.Version;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.tracing.Tracing.TraceType;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FreeRunningClock;
import org.apache.cassandra.utils.RangesSerializer;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static org.apache.cassandra.exceptions.RemoteExceptionTest.normalizeThrowable;
import static org.apache.cassandra.net.Message.serializer;
import static org.apache.cassandra.net.MessagingService.VERSION_30;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_50;
import static org.apache.cassandra.net.MessagingService.VERSION_60;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_12;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_22;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_30;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.apache.cassandra.net.ParamType.RESPOND_TO;
import static org.apache.cassandra.net.ParamType.TRACE_SESSION;
import static org.apache.cassandra.net.ParamType.TRACE_TYPE;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class MessageTest
{
    /**
     * The pre-4.0 dialect (DSE 6 compatibility mode) carries only the request verbs of Cassandra 3.0, so the pre-4.0
     * cycles use two of them instead of the test verbs: ECHO_REQ without payload, BATCH_REMOVE_REQ with the int payload
     * of _TEST_2 for the duration of the class.
     */
    private static final Verb PRE40_NO_PAYLOAD = Verb.ECHO_REQ;
    private static final Verb PRE40_INT_PAYLOAD = Verb.BATCH_REMOVE_REQ;
    private static Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> pre40IntPayloadSerializer;

    private static final IVersionedSerializer<Integer> INT_SERIALIZER = new IVersionedSerializer<Integer>()
    {
        public void serialize(Integer value, DataOutputPlus out, int version) throws IOException
        {
            out.writeInt(value);
        }

        public Integer deserialize(DataInputPlus in, int version) throws IOException
        {
            return in.readInt();
        }

        public long serializedSize(Integer value, int version)
        {
            return 4;
        }
    };

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServer();
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setCrossNodeTimeout(true);

        Verb._TEST_2.unsafeSetSerializer(() -> INT_SERIALIZER);
        pre40IntPayloadSerializer = PRE40_INT_PAYLOAD.unsafeSetSerializer(() -> INT_SERIALIZER);
    }

    @AfterClass
    public static void tearDownClass() throws Exception
    {
        Verb._TEST_2.unsafeSetSerializer(() -> NoPayload.serializer);
        PRE40_INT_PAYLOAD.unsafeSetSerializer(pre40IntPayloadSerializer);
    }

    /** Runs the task in DSE 6 compatibility mode, the only mode in which the pre-4.0 layouts are spoken. */
    private static void inDse6Mode(ThrowingRunnable task) throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            task.run();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    @Test
    public void testInferMessageSize() throws Exception
    {
        testInferMessageSize(inferMessageSizeMessage(Verb._TEST_2), VERSION_40);
        // the pre-4.0 layouts are the dialect of the DSE 6 compatibility mode
        Message<Integer> pre40 = inferMessageSizeMessage(PRE40_INT_PAYLOAD);
        inDse6Mode(() -> {
            testInferMessageSize(pre40, VERSION_30);
            testInferMessageSize(pre40, VERSION_3014);
        });
    }

    private static Message<Integer> inferMessageSizeMessage(Verb verb)
    {
        return Message.builder(verb, 37)
                      .withEpoch(Epoch.EMPTY)
                      .withId(1)
                      .from(FBUtilities.getLocalAddressAndPort())
                      .withCreatedAt(approxTime.now())
                      .withExpiresAt(approxTime.now())
                      .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                      .withFlag(MessageFlag.TRACK_REPAIRED_DATA)
                      .withParam(TRACE_TYPE, TraceType.QUERY)
                      .withParam(TRACE_SESSION, nextTimeUUID())
                      .build();
    }

    /** Every codec entry point rejects pre-4.0 messages with the mode off. */
    @Test
    public void pre40LayoutIsRefusedWithTheModeOff() throws Exception
    {
        assertFalse(DseCompat.enabled());
        Message<NoPayload> msg = noPayloadMessage(PRE40_NO_PAYLOAD);
        String refusal = "pre-4.0 serialization version " + VERSION_3014;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertEquals(refusal, assertThrows(AssertionError.class, () -> serializer.serialize(msg, out, VERSION_3014)).getMessage());
            // the size cache has no entry for the version
            assertEquals("Unknown serialization version " + VERSION_3014,
                         assertThrows(IllegalStateException.class, () -> msg.serializedSize(VERSION_3014)).getMessage());
        }

        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            inDse6Mode(() -> serializer.serialize(msg, out, VERSION_3014));
            bytes = out.toByteArray();
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        assertEquals(refusal, assertThrows(AssertionError.class, () -> serializer.inferMessageSize(buffer, 0, bytes.length, VERSION_3014)).getMessage());
        assertEquals(refusal, assertThrows(AssertionError.class, () -> serializer.extractHeader(buffer, msg.from(), approxTime.now(), VERSION_3014)).getMessage());
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            assertEquals(refusal, assertThrows(AssertionError.class, () -> serializer.deserialize(in, msg.from(), VERSION_3014)).getMessage());
        }
    }

    /**
     * The lengths and counts of a pre-4.0 message come from the peer: one that no valid message has, an address of
     * neither 4 nor 16 bytes, a negative count or length, is refused when the size is inferred, and lengths that add up
     * to more than the maximum message size (or would overflow an int) fail as an oversized message.
     */
    @Test
    public void pre40LengthsNoMessageHasAreRefused() throws Exception
    {
        Message<NoPayload> msg = noPayloadMessage(PRE40_NO_PAYLOAD);
        inDse6Mode(() -> {
            byte[] valid;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize(msg, out, VERSION_3014);
                valid = out.toByteArray();
            }
            assertEquals(valid.length, serializer.inferMessageSize(ByteBuffer.wrap(valid), 0, valid.length, VERSION_3014));

            int addressLengthOffset = 12; // magic, id, creation time
            assertEquals(4, valid[addressLengthOffset]);
            int paramCountOffset = addressLengthOffset + 1 + 4 + 4; // the IPv4 address, the verb
            assertEquals(2, ByteBuffer.wrap(valid).getInt(paramCountOffset)); // CAL_BAC and TraceSession
            int firstParamNameLength = ByteBuffer.wrap(valid).getShort(paramCountOffset + 4);
            int firstParamLengthOffset = paramCountOffset + 4 + 2 + firstParamNameLength;
            int payloadSizeOffset = valid.length - 4; // no payload

            assertPre40Refused(valid, addressLengthOffset, (byte) 5, "Invalid pre-4.0 message: address length 5, neither 4 nor 16");
            assertPre40Refused(valid, addressLengthOffset, (byte) -4, "Invalid pre-4.0 message: address length 252, neither 4 nor 16");
            assertPre40Refused(valid, paramCountOffset, -1, "Invalid pre-4.0 message: param count -1");
            assertPre40Refused(valid, firstParamLengthOffset, -1, "Invalid pre-4.0 message: param length -1");
            assertPre40Refused(valid, payloadSizeOffset, -1, "Invalid pre-4.0 message: payload size -1");

            ByteBuffer oversizedParam = ByteBuffer.wrap(valid.clone()).putInt(firstParamLengthOffset, Integer.MAX_VALUE);
            assertThrows(Message.OversizedMessageException.class, () -> serializer.inferMessageSize(oversizedParam, 0, valid.length, VERSION_3014));
            ByteBuffer oversizedPayload = ByteBuffer.wrap(valid.clone()).putInt(payloadSizeOffset, Integer.MAX_VALUE);
            assertThrows(Message.OversizedMessageException.class, () -> serializer.inferMessageSize(oversizedPayload, 0, valid.length, VERSION_3014));
        });
    }

    private static void assertPre40Refused(byte[] valid, int offset, byte value, String expected)
    {
        byte[] bytes = valid.clone();
        bytes[offset] = value;
        assertPre40Refused(bytes, expected);
    }

    private static void assertPre40Refused(byte[] valid, int offset, int value, String expected)
    {
        byte[] bytes = valid.clone();
        ByteBuffer.wrap(bytes).putInt(offset, value);
        assertPre40Refused(bytes, expected);
    }

    private static void assertPre40Refused(byte[] bytes, String expected)
    {
        Message.InvalidPre40MessageException e = assertThrows(Message.InvalidPre40MessageException.class,
                                                              () -> serializer.inferMessageSize(ByteBuffer.wrap(bytes), 0, bytes.length, VERSION_3014));
        assertEquals(expected, e.getMessage());
    }

    @Test
    public void testEpochInHeader() throws Exception
    {
        Message<Integer> msg =
            Message.builder(Verb._TEST_2, 37)
                   .withEpoch(Epoch.create(42))
                   .withId(1)
                   .from(FBUtilities.getLocalAddressAndPort())
                   .withCreatedAt(approxTime.now())
                   .withExpiresAt(approxTime.now())
                   .build();

        for (int version : new int[]{ VERSION_50, VERSION_60, VERSION_DS_22, VERSION_DS_30 })
        {
            testInferMessageSize(msg, version);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                serializer.serialize(msg, out, version);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    Message<?> deserialized = serializer.deserialize(in, msg.from(), version);
                    Epoch expected = MessagingService.isVersion60OrLater(version) ? msg.epoch() : Epoch.EMPTY;
                    assertEquals("version " + version, expected, deserialized.epoch());
                }
            }
        }

        // DataStax versions write the header of the Apache version with the same serialization changes
        assertEquals(serialize(msg, VERSION_50), serialize(msg, VERSION_DS_22));
        assertEquals(serialize(msg, VERSION_60), serialize(msg, VERSION_DS_30));
    }

    @Test
    public void testVerbIdsForDataStax50() throws Exception
    {
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();
        Message<NoPayload> multiRange = Message.builder(Verb.MULTI_RANGE_RSP, noPayload).withEpoch(Epoch.EMPTY).from(from).build();
        Message<NoPayload> lowBallot = Message.builder(Verb.PAXOS2_UPDATE_LOW_BALLOT_RSP, noPayload).withEpoch(Epoch.EMPTY).from(from).build();
        Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> original = Verb.MULTI_RANGE_RSP.unsafeSetSerializer(() -> NoPayload.serializer);
        try
        {
            for (int version : new int[]{ VERSION_50, VERSION_DS_20, VERSION_DS_22 })
            {
                assertEquals(67, wireVerbId(serialize(multiRange, version), version));
                assertEquals(Verb.MULTI_RANGE_RSP, serializer.extractHeader(serialize(multiRange, version), from, approxTime.now(), version).verb);
                assertEquals(serialize(multiRange, version).remaining(), multiRange.serializedSize(version));
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    assertThatThrownBy(() -> serializer.serialize(lowBallot, out, version)).isInstanceOf(IllegalArgumentException.class);
                }
            }
            for (int version : new int[]{ VERSION_60, VERSION_DS_30 })
            {
                assertEquals(Verb.MULTI_RANGE_RSP.id, wireVerbId(serialize(multiRange, version), version));
                assertEquals(Verb.MULTI_RANGE_RSP, serializer.extractHeader(serialize(multiRange, version), from, approxTime.now(), version).verb);
                assertEquals(serialize(multiRange, version).remaining(), multiRange.serializedSize(version));
                assertEquals(67, wireVerbId(serialize(lowBallot, version), version));
                assertEquals(Verb.PAXOS2_UPDATE_LOW_BALLOT_RSP, serializer.extractHeader(serialize(lowBallot, version), from, approxTime.now(), version).verb);
            }
        }
        finally
        {
            Verb.MULTI_RANGE_RSP.unsafeSetSerializer(original);
        }
    }

    @Test
    public void testParamIdsForDataStax50() throws Exception
    {
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();
        Map<TableId, Long> warnings = Collections.singletonMap(TableId.generate(), 1L);
        Message<NoPayload> msg = Message.builder(Verb._TEST_1, noPayload)
                                        .withEpoch(Epoch.EMPTY)
                                        .from(from)
                                        .withParam(ParamType.TRACE_KEYSPACE, "ks")
                                        .withParam(ParamType.REQUEST_VERB_NAME, "READ_REQ")
                                        .withParam(ParamType.WRITE_SIZE_WARN, warnings)
                                        .build();

        for (int version : new int[]{ VERSION_50, VERSION_DS_20, VERSION_DS_22, VERSION_60, VERSION_DS_30 })
        {
            ByteBuffer bytes = serialize(msg, version);
            assertEquals(bytes.remaining(), msg.serializedSize(version));
            Map<ParamType, Object> params = serializer.extractHeader(bytes, from, approxTime.now(), version).params();
            assertEquals("ks", params.get(ParamType.TRACE_KEYSPACE));
            assertEquals("READ_REQ", params.get(ParamType.REQUEST_VERB_NAME));
            assertEquals(MessagingService.isVersion60OrLater(version) ? warnings : null, params.get(ParamType.WRITE_SIZE_WARN));
        }

        assertEquals(18, ParamType.TRACE_KEYSPACE.idFor(VERSION_DS_22));
        assertEquals(19, ParamType.REQUEST_VERB_NAME.idFor(VERSION_DS_22));
        assertEquals(ParamType.TRACE_KEYSPACE.id, ParamType.TRACE_KEYSPACE.idFor(VERSION_DS_30));
        assertEquals(18, ParamType.WRITE_SIZE_WARN.idFor(VERSION_60));
    }

    /** The count written ahead of the params is the number of params that idFor sends to each version. */
    @Test
    public void testSendableParamsCount()
    {
        for (MessagingService.Version version : MessagingService.Version.values())
        {
            Map<ParamType, Object> all = new EnumMap<>(ParamType.class);
            int sendable = 0;
            for (ParamType type : ParamType.values())
            {
                int expected = type.idFor(version.value) >= 0 ? 1 : 0;
                assertEquals(type + " at " + version, expected, ParamType.sendableCount(Collections.singletonMap(type, 1), version.value));
                all.put(type, 1);
                sendable += expected;
            }
            assertEquals(version.toString(), sendable, ParamType.sendableCount(all, version.value));
            assertEquals(0, ParamType.sendableCount(Collections.emptyMap(), version.value));
        }
    }

    @Test
    public void testSnapshotRangesParam() throws Exception
    {
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        List<Range<Token>> ranges = Collections.singletonList(new Range<>(partitioner.getToken(ByteBufferUtil.bytes(1)),
                                                                          partitioner.getToken(ByteBufferUtil.bytes(2))));
        Message<NoPayload> msg = Message.builder(Verb._TEST_1, noPayload)
                                        .withEpoch(Epoch.EMPTY)
                                        .from(from)
                                        .withParam(ParamType.SNAPSHOT_RANGES, ranges)
                                        .build();

        for (int version : new int[]{ VERSION_40, VERSION_50, VERSION_DS_20, VERSION_DS_22, VERSION_60, VERSION_DS_30 })
        {
            ByteBuffer bytes = serialize(msg, version);
            assertEquals(bytes.remaining(), msg.serializedSize(version));
            Map<ParamType, Object> params = serializer.extractHeader(bytes, from, approxTime.now(), version).params();
            assertEquals(MessagingService.isVersion60OrLater(version) ? null : ranges, params.get(ParamType.SNAPSHOT_RANGES));
        }

        assertEquals(15, ParamType.SNAPSHOT_RANGES.idFor(VERSION_DS_22));
        assertEquals(-1, ParamType.SNAPSHOT_RANGES.idFor(VERSION_60));
        assertEquals(-1, ParamType.SNAPSHOT_RANGES.idFor(VERSION_DS_30));
    }

    @Test
    public void testSnapshotRangesSizeWithTokensOfDifferentSizes() throws IOException
    {
        List<Range<Token>> ranges = List.of(new Range<>(new BytesToken(new byte[]{ 1 }), new BytesToken(new byte[]{ 1, 2, 3 })),
                                            new Range<>(new BytesToken(new byte[]{ 4, 5 }), new BytesToken(new byte[]{ 6, 7, 8, 9 })));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RangesSerializer.serializer.serialize(ranges, out, VERSION_DS_22);
            assertEquals(out.getLength(), RangesSerializer.serializer.serializedSize(ranges, VERSION_DS_22));
        }
    }

    private static int wireVerbId(ByteBuffer bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes, true))
        {
            in.readUnsignedVInt(); // id
            if (MessagingService.isVersion60OrLater(version))
                in.readUnsignedVInt(); // epoch
            in.readInt(); // created at
            in.readUnsignedVInt(); // expires in
            return in.readUnsignedVInt32();
        }
    }

    private static ByteBuffer serialize(Message<?> msg, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(msg, out, version);
            return out.asNewBuffer();
        }
    }

    private void testInferMessageSize(Message msg, int version) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(msg, out, version);
            assertEquals(msg.serializedSize(version), out.getLength());

            ByteBuffer buffer = out.buffer();

            int payloadSize = (int) msg.verb().serializer().serializedSize(msg.payload, version);
            int serializedSize = msg.serializedSize(version);

            // should return -1 - fail to infer size - for all lengths of buffer until payload length can be read
            for (int limit = 0; limit < serializedSize - payloadSize; limit++)
                assertEquals(-1, serializer.inferMessageSize(buffer, 0, limit, version));

            // once payload size can be read, should correctly infer message size
            for (int limit = serializedSize - payloadSize; limit < serializedSize; limit++)
                assertEquals(serializedSize, serializer.inferMessageSize(buffer, 0, limit, version));
        }
    }

    @Test
    public void testBuilder()
    {
        long id = 1;
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();
        long createAtNanos = approxTime.now();
        long expiresAtNanos = createAtNanos + TimeUnit.SECONDS.toNanos(1);
        TraceType traceType = TraceType.QUERY;
        TimeUUID traceSession = nextTimeUUID();

        Message<NoPayload> msg =
            Message.builder(Verb._TEST_1, noPayload)
                   .withEpoch(Epoch.EMPTY)
                   .withId(1)
                   .from(from)
                   .withCreatedAt(createAtNanos)
                   .withExpiresAt(expiresAtNanos)
                   .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                   .withParam(TRACE_TYPE, TraceType.QUERY)
                   .withParam(TRACE_SESSION, traceSession)
                   .build();

        assertEquals(id, msg.id());
        assertEquals(from, msg.from());
        assertEquals(createAtNanos, msg.createdAtNanos());
        assertEquals(expiresAtNanos, msg.expiresAtNanos());
        assertTrue(msg.callBackOnFailure());
        assertFalse(msg.trackRepairedData());
        assertEquals(traceType, msg.traceType());
        assertEquals(traceSession, msg.traceSession());
        assertNull(msg.forwardTo());
        assertEquals(from, msg.respondTo());
    }

    @Test
    public void testCycleNoPayload() throws Exception
    {
        testCycle(noPayloadMessage(Verb._TEST_1), VERSION_40);
        testCyclePre40(noPayloadMessage(PRE40_NO_PAYLOAD));
    }

    private static Message<NoPayload> noPayloadMessage(Verb verb)
    {
        return Message.builder(verb, noPayload)
                      .withEpoch(Epoch.EMPTY)
                      .withId(1)
                      .from(FBUtilities.getLocalAddressAndPort())
                      .withCreatedAt(approxTime.now())
                      .withExpiresAt(approxTime.now() + TimeUnit.SECONDS.toNanos(1))
                      .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                      .withParam(TRACE_SESSION, nextTimeUUID())
                      .build();
    }

    @Test
    public void testCycleWithPayload() throws Exception
    {
        testCycle(Message.out(Verb._TEST_2, 42), VERSION_40);
        testCycle(Message.outWithFlag(Verb._TEST_2, 42, MessageFlag.CALL_BACK_ON_FAILURE), VERSION_40);
        testCycle(Message.outWithFlags(Verb._TEST_2, 42, new Dispatcher.RequestTime(nanoTime()), MessageFlag.CALL_BACK_ON_FAILURE.addTo(MessageFlag.TRACK_REPAIRED_DATA.addTo(0))), VERSION_40);
        testCycle(Message.outWithParam(1, Verb._TEST_2, 42, RESPOND_TO, FBUtilities.getBroadcastAddressAndPort()), VERSION_40);
        // testCyclePre40 cycles each message at 4.0 too
        testCyclePre40(Message.out(PRE40_INT_PAYLOAD, 42));
        testCyclePre40(Message.outWithFlag(PRE40_INT_PAYLOAD, 42, MessageFlag.CALL_BACK_ON_FAILURE));
        testCyclePre40(Message.outWithFlags(PRE40_INT_PAYLOAD, 42, new Dispatcher.RequestTime(nanoTime()), MessageFlag.CALL_BACK_ON_FAILURE.addTo(MessageFlag.TRACK_REPAIRED_DATA.addTo(0))));
        // the pre-4.0 FWD_FRM value is the address alone: the port read back is the default storage port
        testCyclePre40(Message.outWithParam(1, PRE40_INT_PAYLOAD, 42, RESPOND_TO, InetAddressAndPort.getByAddress(FBUtilities.getBroadcastAddressAndPort().getAddress())));
    }

    @Test
    public void testFailureResponse() throws Exception
    {
        long expiresAt = approxTime.now();
        ExecutionException cause = new ExecutionException("test", new NullPointerException());
        Throwable root = new Throwable(cause);
        Throwable suppressed = new Throwable();
        root.addSuppressed(suppressed);
        Message<RequestFailure> msg = Message.failureResponse(1, expiresAt, new RequestFailure(RequestFailureReason.INCOMPATIBLE_SCHEMA, root), Verb.MUTATION_REQ);

        assertEquals(1, msg.id());
        assertEquals(Verb.FAILURE_RSP, msg.verb());
        assertEquals(expiresAt, msg.expiresAtNanos());
        assertEquals(RequestFailureReason.INCOMPATIBLE_SCHEMA, msg.payload.reason);
        assertEquals(getStackTraceAsString(root), getStackTraceAsString(msg.payload.failure));
        assertEquals(Verb.MUTATION_REQ.name(), msg.header.params().get(ParamType.REQUEST_VERB_NAME));
        assertTrue(msg.isFailureResponse());

        // the pre-4.0 dialect only knows the reasons of Cassandra 3.0: the others travel as UNKNOWN (V11SerializationAuditTest)
        testCycle(msg, VERSION_40);
        testCyclePre40(Message.failureResponse(1, expiresAt, RequestFailure.forReason(RequestFailureReason.READ_TOO_MANY_TOMBSTONES), Verb.MUTATION_REQ));
    }

    @Test
    public void testNonStaticFailureResponse() throws Exception
    {
        Message<String> incomingMessage = Message.builder(Verb.MUTATION_REQ, "some-payload").withId(1).build();
        Message<RequestFailure> msg = incomingMessage.failureResponse(RequestFailureReason.INCOMPATIBLE_SCHEMA);

        assertEquals(1, msg.id());
        assertEquals(Verb.FAILURE_RSP, msg.verb());
        assertEquals(incomingMessage.expiresAtNanos(), msg.expiresAtNanos());
        assertEquals(RequestFailureReason.INCOMPATIBLE_SCHEMA, msg.payload.reason);
        assertEquals(Verb.MUTATION_REQ.name(), msg.header.params().get(ParamType.REQUEST_VERB_NAME));
        assertTrue(msg.isFailureResponse());

        testCycle(msg, VERSION_40);
        testCyclePre40(incomingMessage.failureResponse(RequestFailureReason.UNKNOWN));
    }

    @Test
    public void testParamIdsForDataStax40() throws IOException
    {
        // DataStax 4.0 has TRACE_KEYSPACE at id 8 and REQUEST_VERB_NAME at 9, both strings, and no tombstone params
        Message<RequestFailure> sent = Message.failureResponse(1, approxTime.now() + TimeUnit.SECONDS.toNanos(1), RequestFailure.forReason(RequestFailureReason.READ_TOO_MANY_TOMBSTONES), Verb.READ_REQ)
                                              .withParams(Map.of(ParamType.TRACE_KEYSPACE, "ks", ParamType.TOMBSTONE_FAIL, 7, ParamType.TOMBSTONE_WARNING, 42));
        for (int version : new int[]{ VERSION_DS_10, VERSION_DS_11, VERSION_DS_12 })
        {
            DataOutputBuffer out = new DataOutputBuffer();
            serializer.serialize(sent, out, version);
            assertEquals(sent.serializedSize(version), out.getLength());

            Map<Integer, ByteBuffer> written = paramsAsWritten(out);
            assertEquals(Set.of(8, 9), written.keySet());
            assertEquals("ks", new DataInputBuffer(written.get(8), false).readUTF());
            assertEquals(Verb.READ_REQ.name(), new DataInputBuffer(written.get(9), false).readUTF());

            Message<RequestFailure> received = serializer.deserialize(new DataInputBuffer(out.buffer(), false), FBUtilities.getBroadcastAddressAndPort(), version);
            assertEquals(Map.of(ParamType.TRACE_KEYSPACE, "ks", ParamType.REQUEST_VERB_NAME, Verb.READ_REQ.name()), received.header.params());
        }

        // DataStax 5.0 has the ids of this version and the tombstone params
        DataOutputBuffer out = new DataOutputBuffer();
        serializer.serialize(sent, out, VERSION_DS_20);
        Message<RequestFailureReason> received = serializer.deserialize(new DataInputBuffer(out.buffer(), false), FBUtilities.getBroadcastAddressAndPort(), VERSION_DS_20);
        assertEquals(sent.header.params(), received.header.params());
    }

    /**
     * The params of the given serialized message, by id, failing on a repeated id.
     */
    private static Map<Integer, ByteBuffer> paramsAsWritten(DataOutputBuffer message) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(message.buffer(), false))
        {
            in.readUnsignedVInt(); // id
            in.readInt(); // created at
            in.readUnsignedVInt(); // expires in
            in.readUnsignedVInt32(); // verb
            in.readUnsignedVInt32(); // flags
            Map<Integer, ByteBuffer> params = new HashMap<>();
            for (int i = in.readUnsignedVInt32(); i > 0; i--)
            {
                int id = in.readUnsignedVInt32();
                byte[] value = new byte[in.readUnsignedVInt32()];
                in.readFully(value);
                assertNull("repeated param id " + id, params.put(id, ByteBuffer.wrap(value)));
            }
            return params;
        }
    }

    @Test
    public void testBuilderAddTraceHeaderWhenTraceSessionPresent()
    {
        Stream.of(TraceType.values()).forEach(this::testAddTraceHeaderWithType);
    }

    @Test
    public void testBuilderNotAddTraceHeaderWithNoTraceSession()
    {
        Message<NoPayload> msg = Message.builder(Verb._TEST_1, noPayload).withTracingParams().withEpoch(Epoch.EMPTY).build();
        assertNull(msg.header.traceSession());
    }

    @Test
    public void testCustomParams() throws IOException
    {
        for (Version version : MessagingService.Version.values())
            if (version.value >= VERSION_40)
                testCustomParams(version.value);
    }

    private void testCustomParams(int version) throws IOException
    {
        long id = 1;
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();

        Message<NoPayload> msg =
        Message.builder(Verb._TEST_1, noPayload)
               .withEpoch(Epoch.EMPTY)
               .withId(1)
               .from(from)
               .withCustomParam("custom1", "custom1value".getBytes(StandardCharsets.UTF_8))
               .withCustomParam("custom2", "custom2value".getBytes(StandardCharsets.UTF_8))
               .build();

        assertEquals(id, msg.id());
        assertEquals(from, msg.from());
        assertEquals(2, msg.header.customParams().size());
        assertEquals("custom1value", new String(msg.header.customParams().get("custom1"), StandardCharsets.UTF_8));
        assertEquals("custom2value", new String(msg.header.customParams().get("custom2"), StandardCharsets.UTF_8));

        DataOutputBuffer out = DataOutputBuffer.scratchBuffer.get();
        out.clear();
        Message.serializer.serialize(msg, out, version);
        DataInputBuffer in = new DataInputBuffer(out.buffer(), true);
        msg = Message.serializer.deserialize(in, from, version);

        assertEquals(id, msg.id());
        assertEquals(from, msg.from());
        assertEquals(2, msg.header.customParams().size());
        assertEquals("custom1value", new String(msg.header.customParams().get("custom1"), StandardCharsets.UTF_8));
        assertEquals("custom2value", new String(msg.header.customParams().get("custom2"), StandardCharsets.UTF_8));
    }

    @Test
    public void testResponseWithCustomParams()
    {
        long id = 1;
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();

        Message<NoPayload> msg =
                Message.builder(Verb.READ_REQ, noPayload)
                        .withId(1)
                        .from(from)
                        .build();

        Message reply = msg.responseWithBuilder(msg)
                           .withCustomParam("custom1", "custom1value".getBytes(StandardCharsets.UTF_8))
                           .withCustomParam("custom2", "custom2value".getBytes(StandardCharsets.UTF_8))
                           .build();

        assertEquals(id, reply.id());
        assertEquals(from, reply.from());
        assertEquals(2, reply.header.customParams().size());
        assertEquals("custom1value", new String(reply.header.customParams().get("custom1"), StandardCharsets.UTF_8));
        assertEquals("custom2value", new String(reply.header.customParams().get("custom2"), StandardCharsets.UTF_8));
    }

    @Test
    public void testEmptyResponseBuilderWithCustomParams()
    {
        long id = 1;
        InetAddressAndPort from = FBUtilities.getLocalAddressAndPort();

        Message<NoPayload> msg =
        Message.builder(Verb.READ_REQ, noPayload)
               .withId(1)
               .from(from)
               .build();

        Message reply = msg.emptyResponseBuilder()
                           .withCustomParam("custom1", "custom1value".getBytes(StandardCharsets.UTF_8))
                           .withCustomParam("custom2", "custom2value".getBytes(StandardCharsets.UTF_8))
                           .build();

        assertEquals(id, reply.id());
        assertEquals(from, reply.from());
        assertEquals(2, reply.header.customParams().size());
        assertEquals("custom1value", new String(reply.header.customParams().get("custom1"), StandardCharsets.UTF_8));
        assertEquals("custom2value", new String(reply.header.customParams().get("custom2"), StandardCharsets.UTF_8));
    }

    private void testAddTraceHeaderWithType(TraceType traceType)
    {
        try
        {
            TimeUUID sessionId = Tracing.instance.newSession(ClientState.forInternalCalls(), traceType);
            Message<NoPayload> msg = Message.builder(Verb._TEST_1, noPayload).withEpoch(Epoch.FIRST).withTracingParams().build();
            assertEquals(sessionId, msg.header.traceSession());
            assertEquals(traceType, msg.header.traceType());
        }
        finally
        {
            Tracing.instance.stopSession();
        }
    }

    private void testCycle(Message msg) throws Exception
    {
        testCycle(msg, VERSION_40);
    }

    /** At every version, the pre-4.0 ones in DSE 6 compatibility mode, the only mode that speaks them. */
    private void testCyclePre40(Message msg) throws Exception
    {
        testCycle(msg, VERSION_40);
        inDse6Mode(() -> {
            testCycle(msg, VERSION_30);
            testCycle(msg, VERSION_3014);
        });
    }

    // serialize (using both variants, all in one or header then rest), verify serialized size, deserialize, compare to the original
    private void testCycle(Message msg, int version) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(msg, out, version);
            assertEquals(msg.serializedSize(version), out.getLength());

            // deserialize the message in one go, compare outcomes
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                Message msgOut = serializer.deserialize(in, msg.from(), version);
                assertEquals(0, in.available());
                assertMessagesEqual(msg, msgOut, version);
            }

            // extract header first, then deserialize the rest of the message and compare outcomes
            ByteBuffer buffer = out.buffer();
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                Message.Header headerOut = serializer.extractHeader(buffer, msg.from(), approxTime.now(), version);
                Message msgOut = serializer.deserialize(in, headerOut, version);
                assertEquals(0, in.available());
                assertMessagesEqual(msg, msgOut, version);
            }
        }
    }

    private static void assertMessagesEqual(Message msg1, Message msg2, int version) throws Exception
    {
        assertEquals(msg1.id(),                msg2.id());
        assertEquals(msg1.verb(),              msg2.verb());
        assertEquals(msg1.callBackOnFailure(), msg2.callBackOnFailure());
        assertEquals(msg1.trackRepairedData(), msg2.trackRepairedData());
        assertEquals(msg1.traceType(),         msg2.traceType());
        assertEquals(msg1.traceSession(),      msg2.traceSession());
        assertEquals(msg1.respondTo(),         msg2.respondTo());
        assertEquals(msg1.forwardTo(),         msg2.forwardTo());

        Object payload1 = msg1.payload;
        Object payload2 = msg2.payload;

        if (null == payload1)
            assertTrue(payload2 == noPayload || payload2 == null);
        else if (null == payload2)
            assertSame(payload1, noPayload);
        else if (msg1.verb() == Verb.FAILURE_RSP)
        {
            RequestFailure reason1 = (RequestFailure)msg1.payload;
            RequestFailure reason2 = (RequestFailure)msg2.payload;
            assertEquals(reason1.reason, reason2.reason);
            if (MessagingService.isVersion60OrLater(version))
            {
                if (reason1.failure == null)
                    assertNull(reason2.failure);
                else
                   assertEquals(getStackTraceAsString(normalizeThrowable(reason1.failure)), getStackTraceAsString(reason2.failure));
            }
        }
        else
            assertEquals(payload1, payload2);
    }

    @Test
    public void testCreationTime()
    {
        long remoteTime = 1632087572480L; // 10111110000000000000000000000000000000000
        long localTime  = 1632087572479L; // 10111101111111111111111111111111111111111
        FreeRunningClock localClock  = new FreeRunningClock(TimeUnit.DAYS.toNanos(1), localTime, 0);

        int remoteCreatedAt = (int) (remoteTime & 0x00000000FFFFFFFFL);

        long localTimeNanos = localClock.now();
        assertTrue( Message.Serializer.calculateCreationTimeNanos(remoteCreatedAt, localClock.translate(), localTimeNanos) > 0);
    }
}
