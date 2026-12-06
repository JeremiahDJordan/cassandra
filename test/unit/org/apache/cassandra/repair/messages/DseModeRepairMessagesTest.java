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

package org.apache.cassandra.repair.messages;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.SessionSummary;
import org.apache.cassandra.streaming.StreamSummary;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The repair messages of full repair as DSE 6.8 and 6.9 write them, in the DSE modes before messaging version 4.0.
 */
public class DseModeRepairMessagesTest
{
    private static final TimeUUID PARENT = TimeUUID.fromString("00000000-0000-1000-8000-000000000001");
    private static final TableId TABLE = TableId.fromString("ae8a2400-f181-11f1-8275-97fa4647159a");
    private static final Range<Token> RANGE = new Range<>(new LongToken(1), new LongToken(2));
    private static final Range<Token> OTHER_RANGE = new Range<>(new LongToken(3), new LongToken(4));
    // a range: token and end inclusive flags, then each token as an int length and its bytes
    private static final String RANGE_HEX = "05" + "00000008" + "0000000000000001" + "00000008" + "0000000000000002";
    private static final String SEPARATOR_HEX = "05" + "00000008" + "8000000000000000" + "00000008" + "8000000000000000";

    private static IPartitioner partitioner;
    private static StorageCompatibilityMode mode;

    @BeforeClass
    public static void before()
    {
        DatabaseDescriptor.daemonInitialization();
        partitioner = StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @AfterClass
    public static void after()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setPartitionerUnsafe(partitioner);
    }

    @Test
    public void testPrepareMessage() throws IOException
    {
        PrepareMessage message = new PrepareMessage(PARENT, Collections.singletonList(TABLE), Collections.singletonList(RANGE), false,
                                                    ActiveRepairService.UNREPAIRED_SSTABLE, false, PreviewKind.NONE);
        // tables, parent session, ranges, incremental, repairedAt, preview kind: no global flag
        String expected = "00000001" + "ae8a2400f18111f1827597fa4647159a" + "00000000000010008000000000000001" +
                          "00000001" + RANGE_HEX + "00" + "0000000000000000" + "00000000";
        assertThat(roundTrip(PrepareMessage.serializer, message, expected)).isEqualTo(message);
    }

    @Test
    public void testSyncRequest() throws IOException
    {
        RepairJobDesc desc = new RepairJobDesc(PARENT, PARENT, "ks", "t", Collections.singletonList(RANGE));
        InetAddressAndPort initiator = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort src = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort dst = InetAddressAndPort.getByName("127.0.0.3");
        String head = hex(RepairJobDesc.serializer, desc) + "047f000001" + "047f000002" + "047f000003";

        // the ranges to fetch, the range from the minimum token to itself and the ranges to send, then the preview kind
        SyncRequest symmetric = new SyncRequest(desc, initiator, src, dst, Collections.singletonList(RANGE), PreviewKind.NONE, false);
        SyncRequest read = roundTrip(SyncRequest.serializer, symmetric, head + "00000003" + RANGE_HEX + SEPARATOR_HEX + RANGE_HEX + "00000000");
        assertThat(read.ranges).containsExactly(RANGE);
        assertThat(read.transferRanges).containsExactly(RANGE);
        assertThat(read.asymmetric).isFalse();

        // nothing to send: no separator
        SyncRequest asymmetric = new SyncRequest(desc, initiator, src, dst, Collections.singletonList(RANGE), PreviewKind.NONE, true);
        read = roundTrip(SyncRequest.serializer, asymmetric, head + "00000001" + RANGE_HEX + "00000000");
        assertThat(read.ranges).containsExactly(RANGE);
        assertThat(read.transferRanges).isEmpty();
        assertThat(read.asymmetric).isTrue();

        // DSE fetches and sends different ranges when another source already sent some of them
        byte[] other = Hex.hexToBytes(head + "00000003" + RANGE_HEX + SEPARATOR_HEX + "05" + "00000008" + "0000000000000003" +
                                      "00000008" + "0000000000000004" + "00000000");
        try (DataInputBuffer in = new DataInputBuffer(other))
        {
            read = SyncRequest.serializer.deserialize(in, VERSION_3014);
        }
        assertThat(read.ranges).containsExactly(RANGE);
        assertThat(read.transferRanges).containsExactly(OTHER_RANGE);
        assertThat(read.asymmetric).isFalse();
        assertThat(read).isNotEqualTo(symmetric);
    }

    @Test
    public void testSessionSummary() throws IOException
    {
        List<StreamSummary> summaries = Collections.singletonList(new StreamSummary(TABLE, 1, 100));
        SessionSummary summary = new SessionSummary(InetAddressAndPort.getByName("127.0.0.1"), InetAddressAndPort.getByName("127.0.0.2"),
                                                    summaries, Collections.emptyList());
        // the addresses with an int length, then the summaries of receiving and of sending
        String expected = "00000004" + "7f000001" + "00000004" + "7f000002" +
                          "00000001" + "ae8a2400f18111f1827597fa4647159a" + "00000001" + "0000000000000064" + "00000000";
        assertThat(roundTrip(SessionSummary.serializer, summary, expected)).isEqualTo(summary);
    }

    @Test
    public void testOneWayToDse() throws IOException
    {
        // a DSE 6 node gets no acknowledgement of a validation or sync completion, and learns of a failed validation or
        // sync from its completion
        InetAddressAndPort dse = InetAddressAndPort.getByName("127.0.0.10");
        RepairJobDesc desc = new RepairJobDesc(PARENT, PARENT, "ks", "t", Collections.singletonList(RANGE));
        SyncRequest sync = new SyncRequest(desc, dse, dse, InetAddressAndPort.getByName("127.0.0.11"), Collections.singletonList(RANGE), PreviewKind.NONE, false);
        List<Message<?>> sent = new ArrayList<>();
        MessagingService.instance().versions.set(dse, VERSION_3014);
        MessagingService.instance().outboundSink.add((message, to) -> !sent.add(message));
        try
        {
            RepairMessage.sendFailureResponse(SharedContext.Global.instance, Message.builder(Verb.VALIDATION_REQ, new ValidationRequest(desc, 0)).from(dse).build());
            RepairMessage.sendFailureResponse(SharedContext.Global.instance, Message.builder(Verb.SYNC_REQ, sync).from(dse).build());
            RepairMessage.sendAck(SharedContext.Global.instance, Message.builder(Verb.VALIDATION_RSP, new ValidationResponse(desc)).from(dse).build());
        }
        finally
        {
            MessagingService.instance().outboundSink.clear();
            MessagingService.instance().versions.reset(dse);
        }
        assertThat(sent).extracting(Message::verb).containsExactly(Verb.VALIDATION_RSP, Verb.SYNC_RSP);
        assertThat(((ValidationResponse) sent.get(0).payload).success()).isFalse();
        assertThat(((SyncResponse) sent.get(1).payload).success).isFalse();
    }

    private static <T> T roundTrip(IVersionedSerializer<T> serializer, T message, String expected) throws IOException
    {
        assertThat(hex(serializer, message)).isEqualTo(expected);
        assertThat(serializer.serializedSize(message, VERSION_3014)).isEqualTo(expected.length() / 2);
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(expected)))
        {
            return serializer.deserialize(in, VERSION_3014);
        }
    }

    private static <T> String hex(IVersionedSerializer<T> serializer, T message) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(message, out, VERSION_3014);
            return Hex.bytesToHex(out.toByteArray());
        }
    }
}
