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

package org.apache.cassandra.db;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.Register;
import org.apache.cassandra.tcm.transformations.UnsafeJoin;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.net.Verb.MULTI_RANGE_REQ;
import static org.apache.cassandra.net.Verb.RANGE_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReadCommandVerbHandlerTest
{
    private final static Random random = new Random();

    private static ReadCommandVerbHandler handler;
    private static TableMetadata metadata;
    private static TableMetadata metadata_with_transient;
    private static TableMetadata metadata_with_set;
    private static TableMetadata metadata_with_static;
    private static DecoratedKey KEY;

    private static final String TEST_NAME = "read_command_vh_test_";
    private static final String KEYSPACE = TEST_NAME + "cql_keyspace_replicated";
    private static final String KEYSPACE_WITH_TRANSIENT = TEST_NAME + "ks_with_transient";
    private static final String TABLE = "table1";

    @BeforeClass
    public static void init() throws Throwable
    {
        ServerTestUtils.prepareServerNoRegister();
        SchemaLoader.schemaDefinition(TEST_NAME);
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        metadata_with_transient = Schema.instance.getTableMetadata(KEYSPACE_WITH_TRANSIENT, TABLE);
        SchemaTestUtil.announceNewTable(TableMetadata.builder(KEYSPACE, "with_set")
                                                     .addPartitionKeyColumn("k", Int32Type.instance)
                                                     .addRegularColumn("s", SetType.getInstance(Int32Type.instance, true))
                                                     .build());
        metadata_with_set = Schema.instance.getTableMetadata(KEYSPACE, "with_set");
        SchemaTestUtil.announceNewTable(TableMetadata.builder(KEYSPACE, "with_static")
                                                     .addPartitionKeyColumn("k", Int32Type.instance)
                                                     .addClusteringColumn("c1", Int32Type.instance)
                                                     .addClusteringColumn("c2", Int32Type.instance)
                                                     .addStaticColumn("st", Int32Type.instance)
                                                     .build());
        metadata_with_static = Schema.instance.getTableMetadata(KEYSPACE, "with_static");
        KEY = key(metadata, 1);
        InetAddressAndPort ep1 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort ep2 = InetAddressAndPort.getByName("127.0.0.3");
        InetAddressAndPort ep3 = FBUtilities.getBroadcastAddressAndPort();
        NodeId node1 = Register.register(new NodeAddresses(UUID.randomUUID(), ep1, ep1, ep1));
        NodeId node2 = Register.register(new NodeAddresses(UUID.randomUUID(), ep2, ep2, ep2));
        NodeId node3 = Register.register(new NodeAddresses(UUID.randomUUID(), ep3, ep3, ep3));
        UnsafeJoin.unsafeJoin(node1, Collections.singleton(KEY.getToken()));
        UnsafeJoin.unsafeJoin(node2, Collections.singleton(key(metadata, 2).getToken()));
        UnsafeJoin.unsafeJoin(node3, Collections.singleton(key(metadata, 3).getToken()));
    }

    @Before
    public void setup()
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();
        MessagingService.instance().outboundSink.add((message, to, type) -> false);
        MessagingService.instance().inboundSink.add((message) -> false);

        handler = new ReadCommandVerbHandler();
    }

    @Test
    public void setRepairedDataTrackingFlagIfHeaderPresent()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withFlag(MessageFlag.TRACK_REPAIRED_DATA)
                              .withId(messageId())
                              .build());
        assertTrue(command.isTrackingRepairedData());
    }

    @Test
    public void dontSetRepairedDataTrackingFlagUnlessHeaderPresent()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withId(messageId())
                              .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                              .build());
        assertFalse(command.isTrackingRepairedData());
    }

    @Test
    public void dontSetRepairedDataTrackingFlagIfHeadersEmpty()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .withId(messageId())
                              .from(peer())
                              .build());
        assertFalse(command.isTrackingRepairedData());
    }

    /**
     * Replicas relax the filtering of non-strict reads (CASSANDRA-19018) only for coordinators that ask for it with
     * the custom message parameter, whatever the messaging version they see for them, except for the reads they receive
     * on an Apache Cassandra version (see {@link #relaxesNonStrictReadsOfApacheCoordinators()}).
     */
    @Test
    public void coordinatorAsksForNonStrictFilteringOnlyWithTheParameter() throws IOException
    {
        ReadCommand command = new TrackingSinglePartitionReadCommand(metadata);

        Message<ReadCommand> withoutParam = Message.builder(READ_REQ, command).from(peer()).withId(messageId()).build();
        assertFalse(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withoutParam));
        Message<ReadCommand> withParam = ReadCommand.withNonStrictFilteringParam(withoutParam);
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withParam));
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(serializeRoundTrip(withParam)));

        // the parameter goes along with other custom parameters, and survives serialization
        Message<ReadCommand> withOtherParam = Message.builder(READ_REQ, command).from(peer()).withId(messageId()).withCustomParam("other", new byte[]{ 2 }).build();
        assertFalse(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withOtherParam));
        Message<ReadCommand> withBothParams = ReadCommand.withNonStrictFilteringParam(withOtherParam);
        assertArrayEquals(new byte[]{ 2 }, withBothParams.header.customParams().get("other"));
        Message<ReadCommand> deserialized = serializeRoundTrip(withBothParams);
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(deserialized));
        assertArrayEquals(new byte[]{ 2 }, deserialized.header.customParams().get("other"));

        // a read from this node needs the parameter too
        Message<ReadCommand> fromSelf = Message.builder(READ_REQ, command)
                                               .from(FBUtilities.getBroadcastAddressAndPort())
                                               .withId(messageId())
                                               .build();
        assertFalse(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(fromSelf));
        Message<ReadCommand> fromSelfWithParam = ReadCommand.withNonStrictFilteringParam(fromSelf);
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(fromSelfWithParam));

        // the messaging version known for the coordinator doesn't matter, only the version the read was received at
        MessagingService.instance().versions.set(peer(), MessagingService.VERSION_50);
        try
        {
            assertFalse(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withoutParam));
            assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withParam));
        }
        finally
        {
            MessagingService.instance().versions.reset(peer());
        }
    }

    /**
     * Replicas relax a non-strict read without the parameter when it comes from a coordinator on an Apache Cassandra
     * version that filters the reconciled rows of that read: every such read at {@link MessagingService#VERSION_60},
     * and the range reads without an IN at {@link MessagingService#VERSION_50}, not the single-partition reads.
     */
    @Test
    public void relaxesNonStrictReadsOfApacheCoordinators() throws IOException
    {
        RowFilter.Builder columns = RowFilter.builder(true);
        columns.add(metadata.getColumn(ByteBufferUtil.bytes("v1")), Operator.EQ, ByteBufferUtil.bytes("a"));
        columns.add(metadata.getColumn(ByteBufferUtil.bytes("v2")), Operator.EQ, ByteBufferUtil.bytes(1));
        RowFilter twoColumns = columns.build();
        assertStrictFilteringRequired(singlePartitionRead(metadata, twoColumns), MessagingService.VERSION_60, false);
        assertStrictFilteringRequired(singlePartitionRead(metadata, twoColumns), MessagingService.VERSION_50, true);
        assertStrictFilteringRequired(rangeRead(metadata, twoColumns), MessagingService.VERSION_50, false);
        RowFilter.Builder withIn = RowFilter.builder(true);
        withIn.add(metadata.getColumn(ByteBufferUtil.bytes("v1")), Operator.EQ, ByteBufferUtil.bytes("a"));
        withIn.add(metadata.getColumn(ByteBufferUtil.bytes("v2")), Operator.IN,
                   ListType.getInstance(Int32Type.instance, false).pack(List.of(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2))));
        assertStrictFilteringRequired(rangeRead(metadata, withIn.build()), MessagingService.VERSION_60, false);
        assertStrictFilteringRequired(rangeRead(metadata, withIn.build()), MessagingService.VERSION_50, true);
        assertStrictFilteringRequired(singlePartitionRead(metadata, twoColumns), MessagingService.VERSION_DS_21, true);
        assertStrictFilteringRequired(singlePartitionRead(metadata, twoColumns), MessagingService.current_version, true);
        assertStrictFilteringRequired(rangeRead(metadata, twoColumns), MessagingService.current_version, true);

        RowFilter.Builder elements = RowFilter.builder(true);
        ColumnMetadata s = metadata_with_set.getColumn(ByteBufferUtil.bytes("s"));
        elements.add(s, Operator.CONTAINS, ByteBufferUtil.bytes(1));
        elements.add(s, Operator.CONTAINS, ByteBufferUtil.bytes(2));
        RowFilter twoElements = elements.build();
        assertStrictFilteringRequired(singlePartitionRead(metadata_with_set, twoElements), MessagingService.VERSION_60, false);
        assertStrictFilteringRequired(singlePartitionRead(metadata_with_set, twoElements), MessagingService.VERSION_50, true);
        assertStrictFilteringRequired(rangeRead(metadata_with_set, twoElements), MessagingService.VERSION_50, false);

        RowFilter.Builder staticAndClustering = RowFilter.builder(true);
        staticAndClustering.add(metadata_with_static.getColumn(ByteBufferUtil.bytes("st")), Operator.EQ, ByteBufferUtil.bytes(1));
        staticAndClustering.add(metadata_with_static.getColumn(ByteBufferUtil.bytes("c2")), Operator.EQ, ByteBufferUtil.bytes(2));
        RowFilter staticFilter = staticAndClustering.build();
        assertStrictFilteringRequired(singlePartitionRead(metadata_with_static, staticFilter), MessagingService.VERSION_50, true);
        assertStrictFilteringRequired(rangeRead(metadata_with_static, staticFilter), MessagingService.VERSION_50, false);
    }

    private static ReadCommand singlePartitionRead(TableMetadata table, RowFilter filter)
    {
        return SinglePartitionReadCommand.create(table,
                                                 FBUtilities.nowInSeconds(),
                                                 ColumnFilter.all(table),
                                                 filter,
                                                 DataLimits.NONE,
                                                 key(table, 1),
                                                 new ClusteringIndexSliceFilter(Slices.ALL, false));
    }

    private static ReadCommand rangeRead(TableMetadata table, RowFilter filter)
    {
        return PartitionRangeReadCommand.create(table,
                                                FBUtilities.nowInSeconds(),
                                                ColumnFilter.all(table),
                                                filter,
                                                DataLimits.NONE,
                                                DataRange.allData(table.partitioner));
    }

    private static void assertStrictFilteringRequired(ReadCommand command, int version, boolean required) throws IOException
    {
        assertFalse(command.rowFilter().isStrict());
        Verb verb = command instanceof PartitionRangeReadCommand ? RANGE_REQ : READ_REQ;
        Message<ReadCommand> received = serializeRoundTrip(Message.builder(verb, command).from(peer()).withId(messageId()).build(), version);
        handler.doVerb(received);
        assertEquals(command.getClass().getSimpleName() + " at version " + version, required, received.payload.isStrictFilteringRequired());
    }

    /**
     * Replicas return static candidates only to coordinators that ask for them with the custom message parameter.
     */
    @Test
    public void coordinatorAsksForStaticCandidatesOnlyWithTheParameter() throws IOException
    {
        ReadCommand command = new TrackingSinglePartitionReadCommand(metadata);

        Message<ReadCommand> withoutParam = Message.builder(READ_REQ, command).from(peer()).withId(messageId()).build();
        assertFalse(ReadCommandVerbHandler.coordinatorAsksForStaticCandidates(withoutParam));
        Message<ReadCommand> withParam = ReadCommand.withStaticCandidatesParam(ReadCommand.withNonStrictFilteringParam(withoutParam));
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForStaticCandidates(withParam));
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForNonStrictFiltering(withParam));
        assertFalse(ReadCommandVerbHandler.coordinatorAsksForStaticCandidates(ReadCommand.withNonStrictFilteringParam(withoutParam)));
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForStaticCandidates(serializeRoundTrip(withParam)));
        assertTrue(ReadCommandVerbHandler.coordinatorAsksForStaticCandidates(serializeRoundTrip(ReadCommand.withStaticCandidatesParam(withoutParam))));
    }

    private static Message<ReadCommand> serializeRoundTrip(Message<ReadCommand> message) throws IOException
    {
        return serializeRoundTrip(message, MessagingService.current_version);
    }

    private static Message<ReadCommand> serializeRoundTrip(Message<ReadCommand> message, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.unsafeGetBufferAndFlip(), false))
            {
                return Message.serializer.deserialize(in, message.from(), version);
            }
        }
    }

    @Test (expected = InvalidRequestException.class)
    public void rejectsRequestWithNonMatchingTransientness()
    {
        ReadCommand command = new TrackingSinglePartitionReadCommand(metadata_with_transient);
        handler.doVerb(Message.builder(READ_REQ, command)
                              .from(peer())
                              .withId(messageId())
                              .build());
    }

    @Test
    public void acceptsMultiRangeReadOfLocalRanges()
    {
        PartitionRangeReadCommand rangeCommand = PartitionRangeReadCommand.allDataRead(metadata, FBUtilities.nowInSeconds());
        ReadCommand command = MultiRangeReadCommand.create(rangeCommand,
                                                           Arrays.asList(new Range<>(key(metadata, 1).getToken().maxKeyBound(),
                                                                                     key(metadata, 2).getToken().maxKeyBound()),
                                                                         new Range<>(key(metadata, 2).getToken().maxKeyBound(),
                                                                                     key(metadata, 3).getToken().maxKeyBound())),
                                                           false);
        handler.doVerb(Message.builder(MULTI_RANGE_REQ, command)
                              .from(peer())
                              .withId(messageId())
                              .build());
    }

    private static int messageId()
    {
        return random.nextInt();
    }

    private static InetAddressAndPort peer()
    {
        try
        {
            return InetAddressAndPort.getByAddress(new byte[]{ 127, 0, 0, 9});
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static class TrackingSinglePartitionReadCommand extends SinglePartitionReadCommand
    {
        private boolean trackingRepairedData = false;
        
        TrackingSinglePartitionReadCommand(TableMetadata metadata)
        {
            super(metadata.epoch,
                  false,
                  0,
                  false,
                  PotentialTxnConflicts.DISALLOW,
                  metadata,
                  FBUtilities.nowInSeconds(),
                  ColumnFilter.all(metadata),
                  RowFilter.none(),
                  DataLimits.NONE,
                  KEY,
                  new ClusteringIndexSliceFilter(Slices.ALL, false),
                  null,
                  false,
                  null);
        }

        @Override
        public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
        {
            trackingRepairedData = executionController.isTrackingRepairedStatus();
            return super.executeLocally(executionController);
        }

        public boolean isTrackingRepairedData()
        {
            return trackingRepairedData;
        }
    }

    private static DecoratedKey key(TableMetadata metadata, int key)
    {
        return metadata.partitioner.decorateKey(ByteBufferUtil.bytes(key));
    }
}
