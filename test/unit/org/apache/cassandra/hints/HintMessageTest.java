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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.hints.HintsTestUtil.assertHintsEqual;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class HintMessageTest
{
    private static final String KEYSPACE = "hint_message_test";
    private static final String TABLE = "table";
    private static final String DROPPED_TABLE = "dropped_table";

    @BeforeClass
    public static void setup()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, DROPPED_TABLE));
    }

    @Test
    public void testSerializer() throws IOException
    {
        UUID hostId = UUID.randomUUID();
        long now = FBUtilities.timestampMicros();
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, TABLE);

        Mutation mutation =
            new RowUpdateBuilder(table, now, bytes("key")).clustering("column").add("val", "val" + 1234).build();

        Hint hint = Hint.create(mutation, now / 1000);
        HintMessage message = new HintMessage(hostId, hint);

        // serialize
        int serializedSize = (int) HintMessage.serializer.serializedSize(message, MessagingService.current_version);
        HintMessage deserializedMessage;

        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            HintMessage.serializer.serialize(message, dob, MessagingService.current_version);
            assertEquals(serializedSize, dob.getLength());

            // deserialize
            DataInputPlus di = new DataInputBuffer(dob.buffer(), true);
            deserializedMessage = HintMessage.serializer.deserialize(di, MessagingService.current_version);
        }

        // compare before/after
        assertEquals(hostId, deserializedMessage.hostId());
        assertNotNull(deserializedMessage.hint());
        assertHintsEqual(hint, deserializedMessage.hint());
    }

    @Test
    public void testEncodedSerializer() throws IOException
    {
        UUID hostId = UUID.randomUUID();
        long now = FBUtilities.timestampMicros();
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, TABLE);

        Mutation mutation =
            new RowUpdateBuilder(table, now, bytes("key")).clustering("column").add("val", "val" + 1234) .build();

        Hint hint = Hint.create(mutation, now / 1000);
        HintMessage.Encoded message;

        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            Hint.serializer.serialize(hint, dob, MessagingService.current_version);
            message = new HintMessage.Encoded(hostId, dob.buffer(), MessagingService.current_version);
        } 

        // serialize
        int serializedSize = (int) HintMessage.serializer.serializedSize(message, MessagingService.current_version);
        DataOutputBuffer dob = new DataOutputBuffer();
        HintMessage.serializer.serialize(message, dob, MessagingService.current_version);
        assertEquals(serializedSize, dob.getLength());

        // deserialize
        DataInputPlus dip = new DataInputBuffer(dob.buffer(), true);
        HintMessage deserializedMessage = HintMessage.serializer.deserialize(dip, MessagingService.current_version);

        // compare before/after
        assertEquals(hostId, deserializedMessage.hostId());
        assertNotNull(deserializedMessage.hint());
        assertHintsEqual(hint, deserializedMessage.hint());
    }

    @Test
    public void testDeserializerSkipsHintsForDroppedTable() throws IOException
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, DROPPED_TABLE);
        long now = FBUtilities.timestampMicros();
        Mutation mutation = new RowUpdateBuilder(table, now, bytes("key")).clustering("column").add("val", "val").build();
        HintMessage message = new HintMessage(UUID.randomUUID(), Hint.create(mutation, now / 1000));
        int[] versions = { MessagingService.VERSION_DS_20, MessagingService.VERSION_60, MessagingService.current_version };
        List<DataOutputBuffer> serialized = new ArrayList<>();
        for (int version : versions)
        {
            DataOutputBuffer dob = new DataOutputBuffer();
            HintMessage.serializer.serialize(message, dob, version);
            serialized.add(dob);
        }

        SchemaTestUtil.announceTableDrop(KEYSPACE, DROPPED_TABLE);
        for (int i = 0; i < versions.length; i++)
        {
            DataInputBuffer in = new DataInputBuffer(serialized.get(i).buffer(), false);
            HintMessage deserialized = HintMessage.serializer.deserialize(in, versions[i]);
            assertNull(deserialized.hint());
            assertEquals(table.id, deserialized.unknownTableID());
            assertEquals(0, in.available());
        }
    }

    @Test
    public void testEncodedSerializerRefusesAnotherSerializationVersion() throws IOException
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        long now = FBUtilities.timestampMicros();
        Hint hint = Hint.create(new RowUpdateBuilder(table, now, bytes("key")).clustering("column").add("val", "val").build(), now / 1000);
        HintMessage.Encoded message;
        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            Hint.serializer.serialize(hint, dob, MessagingService.VERSION_DS_20);
            message = new HintMessage.Encoded(UUID.randomUUID(), dob.buffer(), MessagingService.VERSION_DS_20);
        }

        // VERSION_DS_21 serializes like VERSION_DS_20
        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            HintMessage.serializer.serialize(message, dob, MessagingService.VERSION_DS_21);
            assertEquals(HintMessage.serializer.serializedSize(message, MessagingService.VERSION_DS_21), dob.getLength());
        }

        // the outbound connection sizes every message at the current version
        assertEquals(HintMessage.serializer.serializedSize(message, MessagingService.VERSION_DS_21),
                     HintMessage.serializer.serializedSize(message, MessagingService.current_version));
        assertThatThrownBy(() -> HintMessage.serializer.serialize(message, new DataOutputBuffer(), MessagingService.current_version))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
