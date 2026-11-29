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
package org.apache.cassandra.hints;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.RateLimiter;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class HintsMessaging40Test
{
    private static final String KEYSPACE = "hints_messaging_40_test";
    private static final String TABLE = "tbl";
    private static final UUID HOST_ID = UUID.randomUUID();

    @BeforeClass
    public static void setUpClass()
    {
        // the node runs at the Apache Cassandra 4.0 messaging version
        CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION.setInt(MessagingService.VERSION_40);
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
    }

    @Test
    public void testMessagingVersion40()
    {
        assertEquals(MessagingService.VERSION_40, MessagingService.current_version);
        assertEquals(HintsDescriptor.VERSION_40, new HintsDescriptor(UUID.randomUUID(), System.currentTimeMillis()).version);

        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_12 })
            assertEquals(version, HintsDescriptor.messagingVersion(HintsDescriptor.hintsVersionFromMessagingVersion(version)));

        // a hints file that has the messaging version 12 as its version
        assertEquals(MessagingService.VERSION_40, HintsDescriptor.messagingVersion(MessagingService.VERSION_40));
    }

    @Test
    public void testHintsToPeerAt102SentAt40() throws Exception
    {
        assertEquals(MessagingService.VERSION_40, MessagingService.current_version);
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            // a file kept from a run at 102 is decoded, one of this node's version takes the fast path at 12
            assertTrue(dispatch(directory, HintsDescriptor.VERSION_DS_12) instanceof HintMessage);
            assertTrue(dispatch(directory, HintsDescriptor.VERSION_40) instanceof HintMessage.Encoded);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    /**
     * Dispatches a hints file of {@code version} to a peer at messaging version 102, and returns the message it sends.
     */
    private static Object dispatch(File directory, int version) throws Exception
    {
        HintsDescriptor descriptor = new HintsDescriptor(HOST_ID, version, System.currentTimeMillis(), ImmutableMap.of());
        long now = System.currentTimeMillis();
        Mutation mutation = new RowUpdateBuilder(Schema.instance.getTableMetadata(KEYSPACE, TABLE), TimeUnit.MILLISECONDS.toMicros(now), bytes("key"))
                            .clustering("column")
                            .add("val", "value")
                            .build();
        try (HintsWriter writer = HintsWriter.create(directory, descriptor);
             HintsWriter.Session session = writer.newSession(ByteBuffer.allocate(1024)))
        {
            session.append(Hint.create(mutation, now));
        }

        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));
        try (HintsDispatcher dispatcher = HintsDispatcher.create(new File(directory, descriptor.fileName()),
                                                                 RateLimiter.create(1_000_000_000),
                                                                 FBUtilities.getBroadcastAddressAndPort(),
                                                                 HOST_ID,
                                                                 MessagingService.VERSION_DS_12,
                                                                 () -> false))
        {
            assertTrue(dispatcher.dispatch());
        }
        Object payload = spy.captureMessageOut().get(1, TimeUnit.SECONDS).payload;
        MockMessagingService.cleanup();
        return payload;
    }
}
