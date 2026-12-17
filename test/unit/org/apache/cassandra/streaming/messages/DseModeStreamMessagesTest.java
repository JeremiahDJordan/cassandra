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

package org.apache.cassandra.streaming.messages;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamException;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamRequest;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.streaming.StreamSummary;
import org.apache.cassandra.streaming.StreamingDataOutputPlusFixed;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The messages of a stream session as DSE 6.8 and 6.9 write them, in DSE's stream dialect at messaging version 11.
 */
public class DseModeStreamMessagesTest
{
    private static final TimeUUID PLAN = TimeUUID.fromString("00000000-0000-1000-8000-000000000001");
    private static final TableId TABLE = TableId.fromString("ae8a2400-f181-11f1-8275-97fa4647159a");
    private static final String TABLE_HEX = "ae8a2400f18111f1827597fa4647159a";
    private static final Range<Token> RANGE = new Range<>(new LongToken(1), new LongToken(2));

    private static IPartitioner partitioner;

    @BeforeClass
    public static void before()
    {
        DatabaseDescriptor.daemonInitialization();
        partitioner = StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @AfterClass
    public static void after()
    {
        DatabaseDescriptor.setPartitionerUnsafe(partitioner);
    }

    @Test
    public void testStreamInit() throws IOException
    {
        StreamInitMessage message = new StreamInitMessage(InetAddressAndPort.getByName("127.0.0.1"), 0, PLAN, StreamOperation.REPAIR, null, PreviewKind.NONE);
        // the address without port, session index, plan, operation, DSE's keepSSTableLevels, no pending repair, preview kind
        StreamInitMessage read = roundTrip(message, "0a" + "047f000001" + "00000000" + "00000000000010008000000000000001" +
                                                    "0006" + "526570616972" + "00" + "00" + "00000000");
        assertThat(read.planId).isEqualTo(PLAN);
        assertThat(read.streamOperation).isEqualTo(StreamOperation.REPAIR);
    }

    @Test
    public void testPrepare() throws IOException
    {
        PrepareSynMessage syn = new PrepareSynMessage();
        syn.requests.add(new StreamRequest("ks", RangesAtEndpoint.toDummyList(Collections.singletonList(RANGE)),
                                           RangesAtEndpoint.toDummyList(Collections.emptyList()), Collections.singletonList("t")));
        syn.summaries.add(new StreamSummary(TABLE, 1, 100));
        // a request: keyspace, its ranges as pairs of tokens, its tables; a summary: table, DSE's streamed ranges (none),
        // files, size
        PrepareSynMessage readSyn = roundTrip(syn, "01" + "00000001" + "00026b73" + "00000001" +
                                                   "00000008" + "0000000000000001" + "00000008" + "0000000000000002" +
                                                   "00000001" + "000174" +
                                                   "00000001" + TABLE_HEX + "00" + "00000001" + "0000000000000064");
        assertThat(readSyn.requests.iterator().next().full.ranges()).containsExactly(RANGE);
        assertThat(readSyn.summaries).containsExactly(new StreamSummary(TABLE, 1, 100));

        // no acknowledgements of the summaries received, which DSE sends with its disk boundaries
        PrepareSynAckMessage synAck = new PrepareSynAckMessage();
        synAck.summaries.add(new StreamSummary(TABLE, 1, 100));
        PrepareSynAckMessage readSynAck = roundTrip(synAck, "08" + "00000001" + TABLE_HEX + "00" + "00000001" + "0000000000000064" + "00000000");
        assertThat(readSynAck.summaries).containsExactly(new StreamSummary(TABLE, 1, 100));
        roundTrip(new PrepareAckMessage(), "09" + "00000000");
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes("09" + "00000001" + TABLE_HEX + "00000001" + "02" + "00000008" + "0000000000000001")))
        {
            assertThat(StreamMessage.deserialize(in, VERSION_3014)).isInstanceOf(PrepareAckMessage.class);
            assertThat(in.available()).isZero();
        }
    }

    @Test
    public void testOnlyRepairStreamsWithDse6Node() throws IOException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.10");
        MessagingService.instance().versions.set(peer, VERSION_3014);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            RangesAtEndpoint none = RangesAtEndpoint.toDummyList(Collections.emptyList());
            StreamResultFuture rebuild = new StreamPlan(StreamOperation.REBUILD).requestRanges(peer, "ks", none, none).execute();
            assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).hasCauseInstanceOf(StreamException.class);
            assertThat(Iterables.getOnlyElement(rebuild.getCurrentState().sessions()).failureReason)
                .contains("Refusing a Rebuild stream session with DSE 6 node /127.0.0.10");

            StreamInitMessage init = new StreamInitMessage(peer, 0, PLAN, StreamOperation.BOOTSTRAP, null, PreviewKind.NONE);
            assertThatThrownBy(() -> init.getOrCreateAndAttachInboundSession(null, VERSION_3014))
                .hasMessageStartingWith("Refusing a Bootstrap stream session with DSE 6 node /127.0.0.10");
            assertThat(StreamManager.instance.getReceivingStream(PLAN)).isNull();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            MessagingService.instance().versions.reset(peer);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends StreamMessage> T roundTrip(T message, String expected) throws IOException
    {
        int size = (int) StreamMessage.serializedSize(message, VERSION_3014);
        assertThat(size).isEqualTo(expected.length() / 2);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        try (StreamingDataOutputPlusFixed out = new StreamingDataOutputPlusFixed(buffer))
        {
            StreamMessage.serialize(message, out, VERSION_3014, null);
        }
        assertThat(Hex.bytesToHex(buffer.array())).isEqualTo(expected);
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(expected)))
        {
            return (T) StreamMessage.deserialize(in, VERSION_3014);
        }
    }
}
