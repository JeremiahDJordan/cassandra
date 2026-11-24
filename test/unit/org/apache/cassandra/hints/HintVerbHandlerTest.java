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
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.exceptions.RequestFailureReason.INCOMPATIBLE_SCHEMA;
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

    private static InetAddressAndPort sender;

    @BeforeClass
    public static void setup() throws UnknownHostException
    {
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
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
    public void testFailsHintFromSenderWithEpochInGossipMode() throws Exception
    {
        ClusterMetadataService service = ClusterMetadataService.unsetInstance();
        try
        {
            StubClusterMetadataService gossipMode = StubClusterMetadataService.forTesting(service.metadata().forceEpoch(Epoch.EMPTY));
            gossipMode.setMetadata(service.metadata().forceEpoch(Epoch.UPGRADE_GOSSIP));
            ClusterMetadataService.setInstance(gossipMode);
            assertFailed(unknownTableHint(localHostId(), Epoch.FIRST));
        }
        finally
        {
            ClusterMetadataService.unsetInstance();
            ClusterMetadataService.setInstance(service);
        }
    }

    @Test
    public void testAcknowledgesHintForDroppedTableFromSenderWithoutEpoch() throws Exception
    {
        for (Epoch senderEpoch : new Epoch[]{ Epoch.EMPTY, Epoch.UPGRADE_GOSSIP })
            assertAcknowledged(unknownTableHint(localHostId(), senderEpoch).withFrom(sender));
    }

    @Test
    public void testFailsHintFromSenderWithoutEpochForTableCreatedSinceTheHintWasDecoded() throws Exception
    {
        HintMessage decoded = new HintMessage(localHostId(), Schema.instance.getTableMetadata(KEYSPACE, TABLE).id, ClusterMetadata.current().epoch);
        assertFailed(Message.out(HINT_REQ, decoded).withFrom(sender).withEpoch(Epoch.EMPTY));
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
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            HintMessage.serializer.serialize(message, out, MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static HintMessage deserialize(byte[] serialized) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(serialized))
        {
            return HintMessage.serializer.deserialize(in, MessagingService.current_version);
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
        MockMessagingSpy acks = MockMessagingService.when(verb(HINT_RSP)).dontReply();
        MockMessagingSpy failures = MockMessagingService.when(verb(FAILURE_RSP)).dontReply();
        new HintVerbHandler().doVerb(message);
        Message<?> failure = failures.captureMessageOut().get(1, TimeUnit.SECONDS);
        assertEquals(INCOMPATIBLE_SCHEMA, ((RequestFailure) failure.payload).reason);
        acks.interceptNoMsg(100, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS);
    }
}
