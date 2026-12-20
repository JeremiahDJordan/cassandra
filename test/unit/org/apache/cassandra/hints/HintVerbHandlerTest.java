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
package org.apache.cassandra.hints;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.exceptions.RequestFailureReason.INCOMPATIBLE_SCHEMA;
import static org.apache.cassandra.exceptions.RequestFailureReason.REPLICA_BEHIND_SCHEMA;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.FAILURE_RSP;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class HintVerbHandlerTest
{
    private static final String KEYSPACE = "hint_verb_handler_test";
    private static final String TABLE = "table";
    private static final String STATIC_TABLE = "static_table";

    private static InetAddressAndPort sender;

    @BeforeClass
    public static void setup() throws UnknownHostException
    {
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE), staticTable(AsciiType.instance));
        sender = InetAddressAndPort.getByName("127.0.0.2");
        Gossiper.instance.initializeNodeUnsafe(sender, UUID.randomUUID(), 1);
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
    }

    @Test
    public void testAcknowledgesHintForDroppedTable() throws Exception
    {
        assertAcknowledged(unknownTableHint(localHostId(), ClusterMetadata.current().epoch));
    }

    @Test
    public void testFailsHintForTableCreatedAfterLocalEpoch() throws Exception
    {
        assertFailed(unknownTableHint(localHostId(), aheadOfLocalEpoch()));
    }

    @Test
    public void testFailsTransferredHintForTableCreatedAfterLocalEpoch() throws Exception
    {
        assertFailed(unknownTableHint(UUID.randomUUID(), aheadOfLocalEpoch()));
    }

    @Test
    public void testFailsHintForTableCreatedBetweenDecodeAndHandling() throws Exception
    {
        TableMetadata table = SchemaLoader.standardCFMD(KEYSPACE, "created_later").build();
        byte[] serialized = serialize(new HintMessage(localHostId(), hint(table)));
        HintMessage decoded = deserialize(serialized);
        assertNull(decoded.hint());

        SchemaTestUtil.announceNewTable(table);
        Epoch senderEpoch = ClusterMetadata.current().epoch;
        assertFailed(Message.out(HINT_REQ, decoded).withEpoch(senderEpoch));

        HintMessage retried = deserialize(serialized);
        assertNotNull(retried.hint());
        assertAcknowledged(Message.out(HINT_REQ, retried).withEpoch(senderEpoch));
    }

    @Test
    public void testHintWithoutEpochInGossipMode() throws Exception
    {
        HintMessage decoded = new HintMessage(localHostId(), hint(Schema.instance.getTableMetadata(KEYSPACE, TABLE)), Epoch.UPGRADE_GOSSIP);
        assertFailed(Message.out(HINT_REQ, decoded).withFrom(sender).withEpoch(Epoch.FIRST), REPLICA_BEHIND_SCHEMA);
        assertAcknowledged(Message.out(HINT_REQ, decoded).withFrom(sender).withEpoch(Epoch.EMPTY));
    }

    @Test
    public void testFailsHintFromSenderWithEpochInGossipMode() throws Exception
    {
        inGossipMode(() -> assertFailed(unknownTableHint(localHostId(), Epoch.FIRST)));
    }

    @Test
    public void testAcknowledgesHintForDroppedTableFromSenderWithoutEpoch() throws Exception
    {
        for (Epoch senderEpoch : new Epoch[]{ Epoch.EMPTY, Epoch.UPGRADE_GOSSIP })
            assertAcknowledged(unknownTableHint(localHostId(), senderEpoch).withFrom(sender));
    }

    @Test
    public void testAcknowledgesHintInGossipModeForDroppedTable() throws Exception
    {
        inGossipMode(() -> {
            UUID digest = SchemaKeyspace.calculateSchemaDigest();
            assertEquals(digest, Schema.instance.getVersion());
            gossipSchemaVersion(sender, digest);
            for (Epoch senderEpoch : new Epoch[]{ Epoch.EMPTY, Epoch.UPGRADE_GOSSIP })
                assertAcknowledged(unknownTableHint(localHostId(), senderEpoch).withFrom(sender));
        });
    }

    @Test
    public void testFailsHintInGossipModeFromSenderWithAnotherSchema() throws Exception
    {
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.3");
        inGossipMode(() -> {
            UUID senderDigest = digestWithTable("created_by_sender", "unknown");
            gossipSchemaVersion(sender, senderDigest);
            for (Epoch senderEpoch : new Epoch[]{ Epoch.EMPTY, Epoch.UPGRADE_GOSSIP })
            {
                assertFailed(unknownTableHint(localHostId(), senderEpoch).withFrom(sender));
                assertFailed(unknownTableHint(localHostId(), senderEpoch).withFrom(unknown));
            }
        });
    }

    /**
     * Outside the DSE modes a sender known at a pre-4.0 or DSE version is no DSE peer: a hint for a table this node
     * doesn't know yet fails while the sender gossips another schema, and is applied once this node has the table.
     */
    @Test
    public void testFailsHintInGossipModeFromSenderWithAnotherSchemaAndADseVersion() throws Exception
    {
        TableMetadata table = SchemaLoader.standardCFMD(KEYSPACE, "created_after_hint").build();
        byte[] serialized = serialize(new HintMessage(localHostId(), hint(table)));
        inGossipMode(() -> {
            gossipSchemaVersion(sender, digestWithTable("created_by_sender", "unknown"));
            for (int version : new int[]{ MessagingService.VERSION_3014, DseCompat.DSE_681_VERSION })
            {
                MessagingService.instance().versions.set(sender, version);
                try
                {
                    assertFailed(Message.out(HINT_REQ, deserialize(serialized)).withFrom(sender).withEpoch(Epoch.EMPTY));
                }
                finally
                {
                    MessagingService.instance().versions.reset(sender);
                }
            }
        });

        SchemaTestUtil.announceNewTable(table);
        assertAcknowledged(Message.out(HINT_REQ, deserialize(serialized)).withFrom(sender).withEpoch(Epoch.EMPTY));
    }

    @Test
    public void testFailsHintFromSenderWithoutEpochForTableCreatedSinceTheHintWasDecoded() throws Exception
    {
        HintMessage decoded = new HintMessage(localHostId(), Schema.instance.getTableMetadata(KEYSPACE, TABLE).id, ClusterMetadata.current().epoch);
        assertFailed(Message.out(HINT_REQ, decoded).withFrom(sender).withEpoch(Epoch.EMPTY));
    }

    @Test
    public void testFailsHintFromLaterTableVersionThanItsSender() throws Exception
    {
        HintMessage decoded = deserialize(serialize(new HintMessage(localHostId(), nonAsciiHint(laterTableVersion())), MessagingService.current_version),
                                          MessagingService.current_version);
        assertFailed(Message.out(HINT_REQ, decoded), REPLICA_BEHIND_SCHEMA);
    }

    @Test
    public void testFailsHintWithoutTableVersionThatDoesNotValidate() throws Exception
    {
        HintMessage decoded = deserialize(serialize(new HintMessage(localHostId(), nonAsciiHint(laterTableVersion())), VERSION_DS_20), VERSION_DS_20);
        assertFailed(Message.out(HINT_REQ, decoded), REPLICA_BEHIND_SCHEMA);
    }

    @Test
    public void testFailsHintWithoutTableVersionWhoseStaticValueDoesNotValidate() throws Exception
    {
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(laterStaticTableVersion(), "key").timestamp(FBUtilities.timestampMicros());
        update.row().add("s", "\u00e9");
        assertFailed(Message.out(HINT_REQ, deserializeAtDS20(update.build())), REPLICA_BEHIND_SCHEMA);
    }

    @Test
    public void testFailsHintWithoutTableVersionWhoseRangeTombstoneBoundDoesNotValidate() throws Exception
    {
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(laterStaticTableVersion(), "key").timestamp(FBUtilities.timestampMicros());
        update.addRangeTombstone().start("\u00e9").end("\u00ea");
        assertFailed(Message.out(HINT_REQ, deserializeAtDS20(update.build())), REPLICA_BEHIND_SCHEMA);
    }

    @Test
    public void testAcknowledgesHintWithTableVersionsThatDoesNotDecode() throws Exception
    {
        HintMessage decoded = new HintMessage(localHostId(), new MarshalException("invalid"), true, ClusterMetadata.current().epoch);
        assertAcknowledged(Message.out(HINT_REQ, decoded));
    }

    @Test
    public void testFailsHintWithoutTableVersionsThatDoesNotDecode() throws Exception
    {
        HintMessage decoded = new HintMessage(localHostId(), new MarshalException("invalid"), false, ClusterMetadata.current().epoch);
        assertFailed(Message.out(HINT_REQ, decoded), REPLICA_BEHIND_SCHEMA);
    }

    @Test
    public void testAppliesLiveTableOfHintWhoseOtherTableIsDroppedAfterDecode() throws Exception
    {
        TableMetadata dropped = SchemaLoader.standardCFMD(KEYSPACE, "dropped_after_decode").build();
        SchemaTestUtil.announceNewTable(dropped);
        TableMetadata laterDropped = SchemaLoader.standardCFMD(KEYSPACE, "dropped_after_decode", 1, AsciiType.instance, UTF8Type.instance)
                                                 .id(dropped.id)
                                                 .epoch(Epoch.create(Schema.instance.getTableMetadata(dropped.id).epoch.getEpoch() + 1))
                                                 .build();
        long now = FBUtilities.timestampMicros();
        PartitionUpdate.SimpleBuilder fromLaterVersion = new SimpleBuilders.PartitionUpdateBuilder(laterDropped, "live").timestamp(now);
        fromLaterVersion.row("column").add("val", "\u00e9");
        PartitionUpdate.SimpleBuilder live = new SimpleBuilders.PartitionUpdateBuilder(Schema.instance.getTableMetadata(KEYSPACE, TABLE), "live").timestamp(now);
        live.row("column").add("val", "val");
        Mutation mutation = Mutation.merge(Arrays.asList(new Mutation(fromLaterVersion.build()), new Mutation(live.build())));
        HintMessage decoded = deserialize(serialize(new HintMessage(localHostId(), Hint.create(mutation, now / 1000))));
        Epoch senderEpoch = ClusterMetadata.current().epoch;

        SchemaTestUtil.announceTableDrop(KEYSPACE, "dropped_after_decode");
        assertAcknowledged(Message.out(HINT_REQ, decoded).withEpoch(senderEpoch));
        assertEquals(1, QueryProcessor.executeInternal(String.format("SELECT val FROM %s.\"%s\" WHERE key = 'live'", KEYSPACE, TABLE)).size());
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    /** Runs the given test with this node's cluster metadata before CMS initialization, read from the schema tables. */
    private static void inGossipMode(ThrowingRunnable test) throws Exception
    {
        ClusterMetadataService service = ClusterMetadataService.unsetInstance();
        try
        {
            StubClusterMetadataService gossipMode = StubClusterMetadataService.forTesting(service.metadata().forceEpoch(Epoch.EMPTY));
            gossipMode.setMetadata(service.metadata().forceEpoch(Epoch.UPGRADE_GOSSIP).transformer().with(DistributedSchema.fromSystemTables()).build().metadata);
            ClusterMetadataService.setInstance(gossipMode);
            test.run();
        }
        finally
        {
            ClusterMetadataService.unsetInstance();
            ClusterMetadataService.setInstance(service);
        }
    }

    /** The schema digest of a node that also has a keyspace with the given table. */
    private static UUID digestWithTable(String keyspace, String table)
    {
        KeyspaceMetadata created = KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(SchemaLoader.standardCFMD(keyspace, table).build()));
        SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(created)), FBUtilities.timestampMicros()));
        UUID digest = SchemaKeyspace.calculateSchemaDigest();
        SchemaKeyspace.applyChanges(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(created), Keyspaces.none()), FBUtilities.timestampMicros()));
        assertEquals(Schema.instance.getVersion(), SchemaKeyspace.calculateSchemaDigest());
        return digest;
    }

    private static void gossipSchemaVersion(InetAddressAndPort endpoint, UUID version)
    {
        Gossiper.instance.initializeNodeUnsafe(endpoint, UUID.randomUUID(), 1);
        Gossiper.instance.injectApplicationState(endpoint, ApplicationState.SCHEMA, StorageService.instance.valueFactory.schema(version));
    }

    /** A table with a static column, on a B-tree memtable. */
    private static TableMetadata.Builder staticTable(AbstractType<?> type)
    {
        return TableMetadata.builder(KEYSPACE, STATIC_TABLE)
                            .addPartitionKeyColumn("key", AsciiType.instance)
                            .addClusteringColumn("name", type)
                            .addStaticColumn("s", type)
                            .addRegularColumn("val", AsciiType.instance)
                            .memtable(MemtableParams.get("skiplist"));
    }

    /** A later version of the static table, whose clustering and static column are text rather than ascii. */
    private static TableMetadata laterStaticTableVersion()
    {
        TableMetadata current = Schema.instance.getTableMetadata(KEYSPACE, STATIC_TABLE);
        return staticTable(UTF8Type.instance).id(current.id).epoch(Epoch.create(current.epoch.getEpoch() + 1)).build();
    }

    private static HintMessage deserializeAtDS20(PartitionUpdate update) throws IOException
    {
        Hint hint = Hint.create(new Mutation(update), FBUtilities.timestampMicros() / 1000);
        return deserialize(serialize(new HintMessage(localHostId(), hint), VERSION_DS_20), VERSION_DS_20);
    }

    /** A later version of the table, whose value column is text rather than ascii. */
    private static TableMetadata laterTableVersion()
    {
        TableMetadata current = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        return SchemaLoader.standardCFMD(KEYSPACE, TABLE, 1, AsciiType.instance, UTF8Type.instance)
                           .id(current.id)
                           .epoch(Epoch.create(current.epoch.getEpoch() + 1))
                           .build();
    }

    private static Hint nonAsciiHint(TableMetadata table)
    {
        long now = FBUtilities.timestampMicros();
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(table, bytes("key")).timestamp(now);
        update.row("column").add("val", "\u00e9");
        return Hint.create(new Mutation(update.build()), now / 1000);
    }

    private static UUID localHostId()
    {
        return StorageService.instance.getLocalHostUUID();
    }

    private static Epoch aheadOfLocalEpoch()
    {
        return Epoch.create(ClusterMetadata.current().epoch.getEpoch() + 1);
    }

    private static Hint hint(TableMetadata table)
    {
        long now = FBUtilities.timestampMicros();
        return Hint.create(new RowUpdateBuilder(table, now, bytes("key")).clustering("column").add("val", "val").build(), now / 1000);
    }

    /** A hint for a table this node doesn't know, as this node decodes it, sent at {@code senderEpoch}. */
    private static Message<HintMessage> unknownTableHint(UUID hostId, Epoch senderEpoch) throws IOException
    {
        HintMessage decoded = deserialize(serialize(new HintMessage(hostId, hint(SchemaLoader.standardCFMD(KEYSPACE, "unknown").build()))));
        assertNull(decoded.hint());
        return Message.out(HINT_REQ, decoded).withEpoch(senderEpoch);
    }

    private static byte[] serialize(HintMessage message) throws IOException
    {
        return serialize(message, MessagingService.current_version);
    }

    private static byte[] serialize(HintMessage message, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            HintMessage.serializer.serialize(message, out, version);
            return out.toByteArray();
        }
    }

    private static HintMessage deserialize(byte[] serialized) throws IOException
    {
        return deserialize(serialized, MessagingService.current_version);
    }

    private static HintMessage deserialize(byte[] serialized, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(serialized))
        {
            return HintMessage.serializer.deserialize(in, version);
        }
    }

    private static void assertAcknowledged(Message<HintMessage> message) throws Exception
    {
        MockMessagingSpy acks = MockMessagingService.when(verb(HINT_RSP)).dontReply();
        MockMessagingSpy failures = MockMessagingService.when(verb(FAILURE_RSP)).dontReply();
        new HintVerbHandler().doVerb(message);
        acks.captureMessageOut().get(1, TimeUnit.SECONDS);
        failures.interceptNoMsg(100, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS);
    }

    private static void assertFailed(Message<HintMessage> message) throws Exception
    {
        assertFailed(message, INCOMPATIBLE_SCHEMA);
    }

    private static void assertFailed(Message<HintMessage> message, RequestFailureReason reason) throws Exception
    {
        MockMessagingSpy acks = MockMessagingService.when(verb(HINT_RSP)).dontReply();
        MockMessagingSpy failures = MockMessagingService.when(verb(FAILURE_RSP)).dontReply();
        new HintVerbHandler().doVerb(message);
        Message<?> failure = failures.captureMessageOut().get(1, TimeUnit.SECONDS);
        assertEquals(reason, ((RequestFailure) failure.payload).reason);
        acks.interceptNoMsg(100, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS);
    }
}
