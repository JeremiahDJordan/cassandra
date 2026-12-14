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
package org.apache.cassandra.batchlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.setsRow;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class BatchlogTest
{
    private static final String KEYSPACE = "BatchRequestTest";
    private static final String CF_STANDARD = "Standard";
    private static final String CF_SETS = "Sets";
    private static final String CF_INTS = "Ints";

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD, 1, BytesType.instance),
                                    CreateTableStatement.parse("CREATE TABLE \"" + CF_SETS + "\" (k int PRIMARY KEY, a set<int>, b set<int>)", KEYSPACE),
                                    CreateTableStatement.parse("CREATE TABLE \"" + CF_INTS + "\" (k int PRIMARY KEY, v int)", KEYSPACE));
    }

    @Test
    public void testSerialization() throws IOException
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();

        long now = FBUtilities.timestampMicros();
        int version = MessagingService.current_version;
        TimeUUID uuid = nextTimeUUID();

        List<Mutation> mutations = new ArrayList<>(10);
        for (int i = 0; i < 10; i++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), bytes(i))
                          .clustering("name" + i)
                          .add("val", "val" + i)
                          .build());
        }

        Batch batch1 = Batch.createLocal(uuid, now, mutations);
        assertEquals(uuid, batch1.id);
        assertEquals(now, batch1.creationTime);
        assertEquals(mutations, batch1.decodedMutations);

        DataOutputBuffer out = new DataOutputBuffer();
        Batch.serializer.serialize(batch1, out, version);

        assertEquals(out.getLength(), Batch.serializer.serializedSize(batch1, version));

        DataInputPlus dis = new DataInputBuffer(out.getData());
        Batch batch2 = Batch.serializer.deserialize(dis, version);

        assertEquals(batch1.id, batch2.id);
        assertEquals(batch1.creationTime, batch2.creationTime);
        assertEquals(batch1.decodedMutations.size(), batch2.encodedMutations.size());

        Iterator<Mutation> it1 = batch1.decodedMutations.iterator();
        Iterator<ByteBuffer> it2 = batch2.encodedMutations.iterator();
        while (it1.hasNext())
        {
            try (DataInputBuffer in = new DataInputBuffer(it2.next().array()))
            {
                assertEquals(it1.next().toString(), Mutation.serializer.deserialize(in, version).toString());
            }
        }
    }

    @Test
    public void testStoreAtStorageVersion() throws IOException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        try
        {
            // a row with a LIVE complex deletion, which messaging versions with 32-bit deletion times write differently
            TableMetadata sets = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_SETS).metadata();
            Mutation mutation = new Mutation(PartitionUpdate.singleRowUpdate(sets, sets.partitioner.decorateKey(Int32Type.instance.decompose(0)), setsRow(sets)));
            int storageVersion = StorageCompatibilityMode.current().storageMessagingVersion();
            assertNotEquals(serialize(mutation, MessagingService.current_version), serialize(mutation, storageVersion));

            DataOutputBuffer out = new DataOutputBuffer();
            Batch.serializer.serialize(Batch.createLocal(nextTimeUUID(), FBUtilities.timestampMicros(), Collections.singletonList(mutation)), out, MessagingService.current_version);
            Batch batch = Batch.serializer.deserialize(new DataInputBuffer(out.getData()), MessagingService.current_version);
            BatchlogManager.store(batch);

            UntypedResultSet.Row row = executeInternal("SELECT version, mutations FROM system.batches WHERE id = ?", batch.id).one();
            assertEquals(storageVersion, row.getInt("version"));
            assertEquals(serialize(mutation, storageVersion), row.getList("mutations", BytesType.instance).get(0));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testStoreAsReceived() throws IOException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        try
        {
            // batches of a mutation of a table without two complex columns of the same kind, with a mutation of two
            // tables, with a mutation of a table or a column this node doesn't know, and with a mutation with a LIVE
            // complex deletion
            TableMetadata standard = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();
            TableMetadata sets = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_SETS).metadata();
            TableMetadata ints = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_INTS).metadata();
            DecoratedKey key = sets.partitioner.decorateKey(Int32Type.instance.decompose(0));
            PartitionUpdate setsUpdate = PartitionUpdate.singleRowUpdate(sets, key, setsRow(sets));
            Mutation standardMutation = new RowUpdateBuilder(standard, FBUtilities.timestampMicros(), bytes(0)).clustering("name").add("val", "val").build();
            Mutation setsMutation = new Mutation(setsUpdate);
            Mutation intsAndSetsMutation = new Mutation.PartitionUpdateCollector(KEYSPACE, key)
                                           .add(new RowUpdateBuilder(ints, FBUtilities.timestampMicros(), 0).add("v", 0).buildUpdate())
                                           .add(setsUpdate)
                                           .build();
            Batch batch = receive(Collections.singletonList(standardMutation), MessagingService.current_version);
            assertEquals(Collections.singletonList(serialize(standardMutation, MessagingService.current_version)), batch.getEncodedMutations());
            assertEquals(Collections.emptyList(), batch.getDecodedMutations());

            batch = receive(Arrays.asList(standardMutation, intsAndSetsMutation), MessagingService.current_version);
            assertEquals(Collections.emptyList(), batch.getEncodedMutations());
            assertEquals(2, batch.getDecodedMutations().size());

            TableMetadata unknown = TableMetadata.builder(KEYSPACE, "Unknown")
                                                 .addPartitionKeyColumn("k", Int32Type.instance)
                                                 .addRegularColumn("v", Int32Type.instance)
                                                 .build();
            Mutation unknownTableMutation = new RowUpdateBuilder(unknown, FBUtilities.timestampMicros(), 0).add("v", 0).build();
            TableMetadata standardWithUnknownColumn = standard.unbuild().addRegularColumn("unknown", BytesType.instance).build();
            Mutation unknownColumnMutation = new RowUpdateBuilder(standardWithUnknownColumn, FBUtilities.timestampMicros(), bytes(0)).clustering("name").add("unknown", bytes(0)).build();
            for (List<Mutation> mutations : Arrays.asList(Arrays.asList(standardMutation, unknownTableMutation),
                                                          Arrays.asList(intsAndSetsMutation, unknownColumnMutation)))
            {
                batch = receive(mutations, MessagingService.current_version);
                assertEquals(Arrays.asList(serialize(mutations.get(0), MessagingService.current_version), serialize(mutations.get(1), MessagingService.current_version)),
                             batch.getEncodedMutations());
            }

            batch = receive(Arrays.asList(setsMutation, standardMutation), MessagingService.current_version);
            assertEquals(Collections.emptyList(), batch.getEncodedMutations());
            BatchlogManager.store(batch);

            int storageVersion = StorageCompatibilityMode.current().storageMessagingVersion();
            UntypedResultSet.Row row = executeInternal("SELECT version, mutations FROM system.batches WHERE id = ?", batch.id).one();
            assertEquals(storageVersion, row.getInt("version"));
            assertEquals(Arrays.asList(serialize(setsMutation, storageVersion), serialize(standardMutation, storageVersion)),
                         row.getList("mutations", BytesType.instance));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private static Batch receive(List<Mutation> mutations, int version) throws IOException
    {
        DataOutputBuffer out = new DataOutputBuffer();
        Batch.serializer.serialize(Batch.createLocal(nextTimeUUID(), FBUtilities.timestampMicros(), mutations), out, version);
        return Batch.serializer.deserialize(new DataInputBuffer(out.getData()), version);
    }

    private static ByteBuffer serialize(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.buffer();
        }
    }

    @Test
    public void testDseDeserialization() throws IOException
    {
        SchemaLoader.prepareServer();

        String keyspace = "testDseDeserialization";

        TableMetadata.Builder table = SchemaLoader.standardCFMD(keyspace, "batchlog", 1, BytesType.instance);
        table.id(TableId.fromString("397cb220-bedc-11ee-a2a7-39f39072efe4"));

        SchemaLoader.createKeyspace(keyspace,
                                    KeyspaceParams.simple(1),
                                    table);

        TableMetadata cfm = Keyspace.open(keyspace).getColumnFamilyStore("batchlog").metadata();

        // prepare a batch locally
        long now = 1706556356256000L;
        long mutationTimestamp = now + 10;
        TimeUUID uuid = TimeUUID.fromString("398b0a00-bedc-11ee-a2a7-39f39072efe4");

        List<Mutation> mutations = new ArrayList<>(10);
        for (int i = 0; i < 10; i++)
        {
            mutations.add(new RowUpdateBuilder(cfm, mutationTimestamp, bytes(i))
                          .clustering("name" + i)
                          .add("val", "val" + i)
                          .build());
        }
        Batch batch1 = Batch.createLocal(uuid, now, mutations);
        assertEquals(uuid, batch1.id);
        assertEquals(now, batch1.creationTime);
        assertEquals(mutations, batch1.decodedMutations);

        // deserialize the same (hopefully) batch which was serialized in dse 6.8
        File f = new File("test/data/serialization/DSE_68/batch.bin");
        assert f.exists() : f.path();

        DataInputPlus dis = new FileInputStreamPlus(f);

        int version = MessagingService.VERSION_DSE_68;
        Batch batch2 = Batch.serializer.deserialize(dis, version);

        // expect batches to be equal, i.e. downgrading from 6.8 batch to CC batch works
        assertEquals(batch1.id, batch2.id);
        assertEquals(batch1.creationTime, batch2.creationTime);
        assertEquals(batch1.decodedMutations.size(), batch2.decodedMutations.size());

        assertEquals(batch1.decodedMutations.toString(), batch2.decodedMutations.toString());
    }
}
