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
import java.util.Map;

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
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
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
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class BatchlogTest
{
    private static final String KEYSPACE = "BatchRequestTest";
    private static final String CF_STANDARD = "Standard";
    private static final String CF_SETS = "Sets";
    private static final String CF_INTS = "Ints";

    /** A table with every kind of column: partition key k, clustering c, static s, regular v, list l and map m. */
    private static TableMetadata CORPUS_TABLE;

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD, 1, BytesType.instance),
                                    CreateTableStatement.parse("CREATE TABLE \"" + CF_SETS + "\" (k int PRIMARY KEY, a set<int>, b set<int>)", KEYSPACE),
                                    CreateTableStatement.parse("CREATE TABLE \"" + CF_INTS + "\" (k int PRIMARY KEY, v int)", KEYSPACE));
        CORPUS_TABLE = TableMetadata.builder(KEYSPACE, "corpus")
                                    .addPartitionKeyColumn("k", Int32Type.instance)
                                    .addClusteringColumn("c", Int32Type.instance)
                                    .addStaticColumn("s", Int32Type.instance)
                                    .addRegularColumn("v", Int32Type.instance)
                                    .addRegularColumn("l", ListType.getInstance(Int32Type.instance, true))
                                    .addRegularColumn("m", MapType.getInstance(Int32Type.instance,
                                                                               Int32Type.instance, true))
                                    .build();
    }

    @Test
    public void testSerialization() throws IOException
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();

        long now = FBUtilities.timestampMicros();
        // received mutations stay encoded only at the storage version
        int version = StorageCompatibilityMode.current().storageMessagingVersion();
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

    /**
     * {@link Mutation#serializer} writes the same bytes at 12 and at DS 22 for these mutations, none of which has a
     * LIVE complex deletion next to another complex column of its kind (see {@link #testStoreAsReceived}). In the
     * storage compatibility modes HCD_1 and CASSANDRA_4 the batchlog stores the mutations of a batch received at DS 22
     * under the version 12, keeping the bytes such mutations arrived in.
     */
    @Test
    public void testMutationBytesDoNotDependOnTheVersion() throws IOException
    {
        // given: one mutation for each kind of content a mutation can hold
        long timestamp = FBUtilities.timestampMicros();
        List<Mutation> corpus = List.of(liveRows(timestamp),
                                        staticRow(timestamp),
                                        rangeRowAndColumnDeletions(timestamp),
                                        partitionDeletion(timestamp),
                                        expiringCells(timestamp),
                                        deletionsAfter2038(timestamp));

        // (the last one still serializes what its partition deletion covers: the two bounds of the range tombstone and
        // the three rows, read as the serializer reads them, after shadowing)
        PartitionUpdate after2038 = corpus.get(corpus.size() - 1).getPartitionUpdates().iterator().next();
        int markers = 0;
        int rows = 0;
        try (UnfilteredRowIterator partition = after2038.unfilteredIterator())
        {
            while (partition.hasNext())
            {
                if (partition.next().isRangeTombstoneMarker())
                    markers++;
                else
                    rows++;
            }
        }
        assertEquals(2, markers);
        assertEquals(3, rows);

        for (Mutation mutation : corpus)
        {
            // when: it is serialized at 12 and at DS 22
            byte[] at12 = serialized(mutation, MessagingService.VERSION_40);
            byte[] atDS22 = serialized(mutation, MessagingService.VERSION_DS_22);

            // then: the bytes are the same
            assertArrayEquals(mutation.toString(), at12, atDS22);
        }
    }

    /** Partition 1: a row with a simple cell, and a row that also sets a list and a map. */
    private static Mutation liveRows(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 1).timestamp(timestamp);
        partition.row(1).add("v", 1);
        // setting a whole collection also writes a deletion of its previous content (a complex deletion)
        partition.row(2).add("v", 2).add("l", List.of(1, 2)).add("m", Map.of(1, 2));
        return partition.buildAsMutation();
    }

    /** Partition 2: only the static row. */
    private static Mutation staticRow(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 2).timestamp(timestamp);
        partition.row().add("s", 3);
        return partition.buildAsMutation();
    }

    /** Partition 3: a range tombstone over c in [1, 5], row 6 deleted, and in row 7 a cell and a list deleted. */
    private static Mutation rangeRowAndColumnDeletions(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 3).timestamp(timestamp);
        partition.addRangeTombstone().start(1).end(5);
        partition.row(6).delete();
        partition.row(7).delete("v").delete("l");
        return partition.buildAsMutation();
    }

    /** Partition 4: the whole partition deleted. */
    private static Mutation partitionDeletion(long timestamp)
    {
        return PartitionUpdate.simpleBuilder(CORPUS_TABLE, 4).timestamp(timestamp).delete().buildAsMutation();
    }

    /** Partition 5: a simple cell and a list written with a TTL of one hour. */
    private static Mutation expiringCells(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 5).timestamp(timestamp)
                                                                 .ttl(3600);
        partition.row(1).add("v", 1).add("l", List.of(1));
        return partition.buildAsMutation();
    }

    /**
     * Partition 6: every kind of deletion and an expiring cell, written as if the clock were after 2038. The local
     * deletion times of the deletions, in seconds, are then above {@link Integer#MAX_VALUE} in every mode: the one
     * value that the readers at 12 and at DS 22 do not understand the same way, so the one most likely to be written
     * differently. The expiration of the expiring cell and of its row is above it too in the storage compatibility
     * modes that allow expirations after 2038, such as HCD_2, the default of the unit tests, and NONE (test-latest): in
     * HCD_1 and CASSANDRA_4 it is capped below 2038 when the cell is built
     * ({@link CellData#getVersionedMaxDeletiontionTime}). The partition
     * deletion and the range tombstone are older than what they cover, or they would shadow it when the update is
     * read for serialization, and the partition deletion alone would be serialized.
     */
    private static Mutation deletionsAfter2038(long timestamp)
    {
        long after2038InSeconds = 3_000_000_000L;
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 6)
                                                                 .nowInSec(after2038InSeconds);
        partition.timestamp(timestamp - 2).delete();                              // partition deletion
        partition.timestamp(timestamp - 1).addRangeTombstone().start(1).end(4);   // range tombstone over rows 3 and 4
        partition.timestamp(timestamp);
        partition.row(3).delete();                                                // row deletion
        partition.row(4).delete("v").delete("m");                                 // cell and complex (map) deletion
        partition.ttl(3600).row(5).add("v", 5);                                   // expiring cell
        return partition.buildAsMutation();
    }

    private static byte[] serialized(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.toByteArray();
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
            // batches from a DataStax 5.0 peer of a mutation of a table without two complex columns of the same kind,
            // with a mutation of two tables, with mutations of a table or a column this node doesn't know, and with a
            // mutation with a LIVE complex deletion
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
            Batch batch = receive(Collections.singletonList(standardMutation), MessagingService.VERSION_DS_22);
            assertEquals(Collections.singletonList(serialize(standardMutation, MessagingService.VERSION_DS_22)), batch.getEncodedMutations());
            assertEquals(Collections.emptyList(), batch.getDecodedMutations());

            // the mutations of a 6.0 peer serialize differently at the storage version
            batch = receive(Collections.singletonList(standardMutation), MessagingService.current_version);
            assertEquals(Collections.emptyList(), batch.getEncodedMutations());
            assertEquals(1, batch.getDecodedMutations().size());

            int storageVersion = StorageCompatibilityMode.current().storageMessagingVersion();
            batch = receive(Arrays.asList(standardMutation, intsAndSetsMutation), MessagingService.VERSION_DS_22);
            assertEquals(Arrays.asList(serialize(standardMutation, MessagingService.VERSION_DS_22), serialize(intsAndSetsMutation, storageVersion)),
                         batch.getEncodedMutations());
            assertEquals(Collections.emptyList(), batch.getDecodedMutations());

            TableMetadata unknown = TableMetadata.builder(KEYSPACE, "Unknown")
                                                 .addPartitionKeyColumn("k", Int32Type.instance)
                                                 .addRegularColumn("v", Int32Type.instance)
                                                 .build();
            Mutation unknownMutation = new RowUpdateBuilder(unknown, FBUtilities.timestampMicros(), 0).add("v", 0).build();
            batch = receive(Collections.singletonList(unknownMutation), MessagingService.VERSION_DS_22);
            assertEquals(Collections.singletonList(serialize(unknownMutation, MessagingService.VERSION_DS_22)), batch.getEncodedMutations());
            TableMetadata setsWithColumn = sets.unbuild().addRegularColumn("v", Int32Type.instance).build();
            PartitionUpdate.SimpleBuilder unknownColumnUpdate = new SimpleBuilders.PartitionUpdateBuilder(setsWithColumn, 0)
                                                                .timestamp(FBUtilities.timestampMicros());
            unknownColumnUpdate.row().add("v", 0);
            Mutation unknownColumnMutation = new Mutation(unknownColumnUpdate.build());
            batch = receive(Collections.singletonList(unknownColumnMutation), MessagingService.VERSION_DS_22);
            assertEquals(Collections.singletonList(serialize(unknownColumnMutation, MessagingService.VERSION_DS_22)), batch.getEncodedMutations());

            batch = receive(Arrays.asList(setsMutation, standardMutation), MessagingService.VERSION_DS_22);
            assertEquals(Arrays.asList(serialize(setsMutation, storageVersion), serialize(standardMutation, MessagingService.VERSION_DS_22)),
                         batch.getEncodedMutations());
            BatchlogManager.store(batch);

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
