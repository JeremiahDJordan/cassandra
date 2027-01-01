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
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.CassandraTestBase.SchemaLoaderPrepareServer;
import org.apache.cassandra.CassandraTestBase.UseByteOrderedPartitioner;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.hints.Dse51Hints;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.TimeUUID.Generator.atUnixMillis;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@UseByteOrderedPartitioner
@SchemaLoaderPrepareServer
public class BatchlogManagerTest extends CassandraTestBase
{
    private static final String KEYSPACE1 = "BatchlogManagerTest1";
    private static final String CF_STANDARD1 = "Standard1";
    private static final String CF_STANDARD2 = "Standard2";
    private static final String CF_STANDARD3 = "Standard3";
    private static final String CF_STANDARD4 = "Standard4";
    private static final String CF_STANDARD5 = "Standard5";
    private static final String DROPPED_AFTER_DECODE = "DroppedAfterDecode";
    private static final String DROPPED_BEFORE_DECODE = "DroppedBeforeDecode";
    private static final String NOT_KNOWN_YET = "NotKnownYet";
    private static final String CREATED_WHILE_DECODING = "CreatedWhileDecoding";
    private static final String CF_STANDARD6 = "Standard6";
    private static final String CF_STANDARD7 = "Standard7";
    private static final String CF_STANDARD8 = "Standard8";
    private static final String CF_DSE68 = "Dse68";
    private static final String KEYSPACE_RF2 = "BatchlogManagerTestRf2";
    private static final String ALL_BATCHES = String.format("SELECT * FROM %s.%s", SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                            SystemKeyspace.BATCHES);

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD1, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD2, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD3, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD4, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD5, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD6, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD7, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD8, 1, BytesType.instance),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_DSE68, 1, BytesType.instance)
                                                .id(TableId.fromString("397cb220-bedc-11ee-a2a7-39f39072efe4")));
        SchemaLoader.createKeyspace(KEYSPACE_RF2,
                                    KeyspaceParams.simple(2),
                                    SchemaLoader.standardCFMD(KEYSPACE_RF2, CF_STANDARD1, 1, BytesType.instance));
    }

    @Before
    public void setUp() throws Exception
    {
        InetAddressAndPort localhost = InetAddressAndPort.getByName("127.0.0.1");
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES).truncateBlocking();
        BatchlogManager.instance.resetLastReplayedUuid();
    }

    @Test
    public void testDelete()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1);
        TableMetadata cfm = cfs.metadata();
        new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes("1234"))
                .clustering("c")
                .add("val", "val" + 1234)
                .build()
                .applyUnsafe();

        DecoratedKey dk = cfs.decorateKey(ByteBufferUtil.bytes("1234"));
        Partition results = Util.getOnlyPartitionUnfiltered(Util.cmd(cfs, dk).build());
        Iterator<Row> iter = results.rowIterator();
        assert iter.hasNext();

        Mutation mutation = new Mutation(PartitionUpdate.fullPartitionDelete(cfm,
                                                         dk,
                                                         FBUtilities.timestampMicros(),
                                                         FBUtilities.nowInSeconds()));
        mutation.applyUnsafe();

        Util.assertEmpty(Util.cmd(cfs, dk).build());
    }

    @Test
    public void testReplay() throws Exception
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        long initialBatchlogReplays = StorageMetrics.batchlogReplays.getCount();
        long initialHintedBatchlogReplays = StorageMetrics.hintedBatchlogReplays.getCount();

        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1).metadata();

        // Generate 1000 mutations (100 batches of 10 mutations each) and put them all into the batchlog.
        // Half batches (50) ready to be replayed, half not.
        for (int i = 0; i < 100; i++)
        {
            List<Mutation> mutations = new ArrayList<>(10);
            for (int j = 0; j < 10; j++)
            {
                mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(i))
                              .clustering("name" + j)
                              .add("val", "val" + j)
                              .build());
            }

            long timestamp = i < 50
                           ? (currentTimeMillis() - BatchlogManager.getBatchlogTimeout())
                           : (currentTimeMillis() + BatchlogManager.getBatchlogTimeout());

            BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, i), timestamp * 1000, mutations));
        }

        // Flush the batchlog to disk (see CASSANDRA-6822).
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        assertEquals(100, BatchlogManager.instance.countAllBatches() - initialAllBatches);
        assertEquals(0, BatchlogManager.instance.getTotalBatchesReplayed() - initialReplayedBatches);

        // Force batchlog replay and wait for it to complete.
        BatchlogManager.instance.startBatchlogReplay().get();

        // Ensure that the first half, and only the first half, got replayed.
        assertEquals(50, BatchlogManager.instance.countAllBatches() - initialAllBatches);
        assertEquals(50, BatchlogManager.instance.getTotalBatchesReplayed() - initialReplayedBatches);
        // The local node is the only replica: the mutations are applied locally, nothing is sent and no hint is
        // written, so every replayed batch is a plain, not a hinted, replay.
        assertEquals(50, StorageMetrics.batchlogReplays.getCount() - initialBatchlogReplays);
        assertEquals(0, StorageMetrics.hintedBatchlogReplays.getCount() - initialHintedBatchlogReplays);

        for (int i = 0; i < 100; i++)
        {
            String query = String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = int_as_blob(%d)", KEYSPACE1, CF_STANDARD1, i);
            UntypedResultSet result = executeInternal(query);
            assertNotNull(result);
            if (i < 50)
            {
                Iterator<UntypedResultSet.Row> it = result.iterator();
                assertNotNull(it);
                for (int j = 0; j < 10; j++)
                {
                    assertTrue(it.hasNext());
                    UntypedResultSet.Row row = it.next();

                    assertEquals(ByteBufferUtil.bytes(i), row.getBytes("key"));
                    assertEquals("name" + j, row.getString("name"));
                    assertEquals("val" + j, row.getString("val"));
                }

                assertFalse(it.hasNext());
            }
            else
            {
                assertTrue(result.isEmpty());
            }
        }

        // Ensure that no stray mutations got somehow applied.
        UntypedResultSet result = executeInternal(String.format("SELECT count(*) FROM \"%s\".\"%s\"", KEYSPACE1, CF_STANDARD1));
        assertNotNull(result);
        assertEquals(500, result.one().getLong("count"));
    }

    @Test
    public void testReplayOfBatchFromCoordinatorWithClockBehind() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD5).metadata();
        BatchlogManager.instance.startBatchlogReplay().get();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();

        long timestamp = currentTimeMillis() - 2 * BatchlogManager.getBatchlogTimeout();
        Mutation mutation = new RowUpdateBuilder(cfm, timestamp * 1000, ByteBufferUtil.bytes(1))
                            .clustering("name")
                            .add("val", "val")
                            .build();
        BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp), timestamp * 1000, Collections.singletonList(mutation)));
        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(1, BatchlogManager.instance.getTotalBatchesReplayed() - initialReplayedBatches);
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = int_as_blob(1)", KEYSPACE1, CF_STANDARD5)).size());
    }

    @Test
    public void testTruncatedReplay() throws InterruptedException, ExecutionException
    {
        TableMetadata cf2 = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD2);
        TableMetadata cf3 = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD3);
        long initialBatchlogReplays = StorageMetrics.batchlogReplays.getCount();
        long initialHintedBatchlogReplays = StorageMetrics.hintedBatchlogReplays.getCount();

        try
        {
            // Generate 2000 mutations (1000 batchlog entries) and put them all into the batchlog.
            // Each batchlog entry with a mutation for Standard2 and Standard3.
            // In the middle of the process, 'truncate' Standard2.
            for (int i = 0; i < 1000; i++)
            {
                Mutation mutation1 = new RowUpdateBuilder(cf2, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(i))
                                     .clustering("name" + i)
                                     .add("val", "val" + i)
                                     .build();
                Mutation mutation2 = new RowUpdateBuilder(cf3, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(i))
                                     .clustering("name" + i)
                                     .add("val", "val" + i)
                                     .build();

                List<Mutation> mutations = Lists.newArrayList(mutation1, mutation2);

                // Make sure it's ready to be replayed, so adjust the timestamp.
                long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();

                if (i == 500)
                    SystemKeyspace.saveTruncationRecord(Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD2).metadata.id,
                                                        timestamp,
                                                        CommitLogPosition.NONE);

                // Adjust the timestamp (slightly) to make the test deterministic.
                if (i >= 500)
                    timestamp++;
                else
                    timestamp--;

                BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, i), FBUtilities.timestampMicros(), mutations));
            }

            // Flush the batchlog to disk (see CASSANDRA-6822).
            Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

            // Force batchlog replay and wait for it to complete.
            BatchlogManager.instance.startBatchlogReplay().get();

            // Every batch keeps its Standard3 mutation, so all 1000 are replayed (locally, without hints), the
            // truncated Standard2 mutations notwithstanding.
            assertEquals(1000, StorageMetrics.batchlogReplays.getCount() - initialBatchlogReplays);
            assertEquals(0, StorageMetrics.hintedBatchlogReplays.getCount() - initialHintedBatchlogReplays);

            // We should see half of Standard2-targeted mutations written after the replay and all of Standard3 mutations applied.
            for (int i = 0; i < 1000; i++)
            {
                UntypedResultSet result = executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = int_as_blob(%d)", KEYSPACE1, CF_STANDARD2,i));
                assertNotNull(result);
                if (i >= 500)
                {
                    assertEquals(ByteBufferUtil.bytes(i), result.one().getBytes("key"));
                    assertEquals("name" + i, result.one().getString("name"));
                    assertEquals("val" + i, result.one().getString("val"));
                }
                else
                {
                    assertTrue(result.isEmpty());
                }
            }

            for (int i = 0; i < 1000; i++)
            {
                UntypedResultSet result = executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = int_as_blob(%d)", KEYSPACE1, CF_STANDARD3, i));
                assertNotNull(result);
                assertEquals(ByteBufferUtil.bytes(i), result.one().getBytes("key"));
                assertEquals("name" + i, result.one().getString("name"));
                assertEquals("val" + i, result.one().getString("val"));
            }
        }
        finally
        {
            // don't leak the truncation record into later tests of this class
            SystemKeyspace.removeTruncationRecord(cf2.id);
        }
    }

    @Test
    public void testAddBatch()
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD5).metadata();

        long timestamp = (currentTimeMillis() - DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS) * 2) * 1000;
        TimeUUID uuid = nextTimeUUID();

        // Add a batch with 10 mutations
        List<Mutation> mutations = new ArrayList<>(10);
        for (int j = 0; j < 10; j++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(j))
                          .clustering("name" + j)
                          .add("val", "val" + j)
                          .build());
        }

        BatchlogManager.store(Batch.createLocal(uuid, timestamp, mutations));
        Assert.assertEquals(initialAllBatches + 1, BatchlogManager.instance.countAllBatches());

        String query = String.format("SELECT count(*) FROM %s.%s where id = %s",
                                     SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                     SystemKeyspace.BATCHES,
                                     uuid);
        UntypedResultSet result = executeInternal(query);
        assertNotNull(result);
        assertEquals(1L, result.one().getLong("count"));
    }

    @Test
    public void testRemoveBatch()
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD5).metadata();

        long timestamp = (currentTimeMillis() - DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS) * 2) * 1000;
        TimeUUID uuid = nextTimeUUID();

        // Add a batch with 10 mutations
        List<Mutation> mutations = new ArrayList<>(10);
        for (int j = 0; j < 10; j++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(j))
                          .clustering("name" + j)
                          .add("val", "val" + j)
                          .build());
        }

        // Store the batch
        BatchlogManager.store(Batch.createLocal(uuid, timestamp, mutations));
        Assert.assertEquals(initialAllBatches + 1, BatchlogManager.instance.countAllBatches());

        // Remove the batch
        BatchlogManager.remove(uuid);

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());

        String query = String.format("SELECT count(*) FROM %s.%s where id = %s",
                                     SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                     SystemKeyspace.BATCHES,
                                     uuid);
        UntypedResultSet result = executeInternal(query);
        assertNotNull(result);
        assertEquals(0L, result.one().getLong("count"));
    }

    // CASSANRDA-9223
    @Test
    public void testReplayWithNoPeers() throws Exception
    {
//        StorageService.instance.getTokenMetadata().removeEndpoint(InetAddressAndPort.getByName("127.0.0.1"));

        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();

        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1).metadata();

        long timestamp = (currentTimeMillis() - DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS) * 2) * 1000;
        TimeUUID uuid = nextTimeUUID();

        // Add a batch with 10 mutations
        List<Mutation> mutations = new ArrayList<>(10);
        for (int j = 0; j < 10; j++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(j))
                          .clustering("name" + j)
                          .add("val", "val" + j)
                          .build());
        }
        BatchlogManager.store(Batch.createLocal(uuid, timestamp, mutations));
        assertEquals(1, BatchlogManager.instance.countAllBatches() - initialAllBatches);

        // Flush the batchlog to disk (see CASSANDRA-6822).
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        assertEquals(1, BatchlogManager.instance.countAllBatches() - initialAllBatches);
        assertEquals(0, BatchlogManager.instance.getTotalBatchesReplayed() - initialReplayedBatches);

        // Force batchlog replay and wait for it to complete.
        BatchlogManager.instance.startBatchlogReplay().get();

        // Replay should be cancelled as there are no peers in the ring.
        assertEquals(1, BatchlogManager.instance.countAllBatches() - initialAllBatches);
    }

    @Test
    public void testBatchlogUsesStorageCompatibleVersion()
    {
        // Verify that batches are stored with the storage-compatible messaging version
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1).metadata();
        long timestamp = currentTimeMillis();
        TimeUUID uuid = nextTimeUUID();

        List<Mutation> mutations = new ArrayList<>();
        mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(0))
                      .clustering("name0")
                      .add("val", "val0")
                      .build());

        BatchlogManager.store(Batch.createLocal(uuid, timestamp, mutations));

        // Query the stored batch to verify the version
        String query = String.format("SELECT version FROM %s.%s WHERE id = ?",
                                     SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.BATCHES);
        UntypedResultSet results = executeInternal(query, uuid);
        assertFalse("Batch should be stored", results.isEmpty());

        int storedVersion = results.one().getInt("version");
        int expectedVersion = StorageCompatibilityMode.current().storageMessagingVersion();

        assertEquals("Batch should be stored with storage-compatible messaging version",
                     expectedVersion, storedVersion);

        // Clean up
        BatchlogManager.remove(uuid);
    }

    @Test
    public void testRemoteBatchStoredInStorageVersion() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1).metadata();
        TimeUUID uuid = nextTimeUUID();
        Mutation mutation = new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(0))
                            .clustering("name0")
                            .add("val", "val0")
                            .build();

        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
        try
        {
            // a batch received over a connection at the current messaging version, which differs from the storage version
            int version = MessagingService.current_version;
            DataOutputBuffer out = new DataOutputBuffer();
            Batch.serializer.serialize(Batch.createLocal(uuid, currentTimeMillis(), Collections.singletonList(mutation)), out, version);
            Batch received = Batch.serializer.deserialize(new DataInputBuffer(out.getData()), version);
            BatchlogManager.store(received);

            String query = String.format("SELECT version, mutations FROM %s.%s WHERE id = ?",
                                         SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.BATCHES);
            UntypedResultSet.Row row = executeInternal(query, uuid).one();
            int storedVersion = row.getInt("version");
            assertEquals(MessagingService.VERSION_40, storedVersion);
            List<ByteBuffer> stored = row.getList("mutations", BytesType.instance);
            assertEquals(1, stored.size());
            try (DataInputBuffer in = new DataInputBuffer(stored.get(0), true))
            {
                assertEquals(mutation.toString(), Mutation.serializer.deserialize(in, storedVersion).toString());
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            BatchlogManager.remove(uuid);
        }
    }

    @Test
    public void testReplayWithDownPeer() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");

        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        long initialHintedBatches = BatchlogManager.instance.getHintedBatchesReplayed();
        long initialBatchlogReplays = StorageMetrics.batchlogReplays.getCount();
        long initialHintedBatchlogReplays = StorageMetrics.hintedBatchlogReplays.getCount();
        long initialHints = StorageMetrics.totalHints.getCount();

        TableMetadata cfm = Keyspace.open(KEYSPACE1)
                                    .getColumnFamilyStore(CF_STANDARD1)
                                    .metadata();

        Mutation mutation = new RowUpdateBuilder(cfm,
                                                 FBUtilities.timestampMicros(),
                                                 ByteBufferUtil.bytes("down-peer"))
                            .clustering("name")
                            .add("val", "value")
                            .build();

        try
        {
            ClusterMetadataTestHelper.addEndpoint(peer, mutation.key().getToken());

            // The listener applying the join creates the peer's gossip state, alive; mark it down for the replay.
            ClusterMetadataTestHelper.awaitLegacyStateListener();
            Gossiper.instance.getEndpointStateForEndpoint(peer).markDead();
            assertFalse(IFailureDetector.instance.isAlive(peer));

            long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();

            BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, 0),
                                                    timestamp * 1000,
                                                    Collections.singletonList(mutation)));

            BatchlogManager.instance.startBatchlogReplay().get();

            assertEquals(initialReplayedBatches + 1,
                         BatchlogManager.instance.getTotalBatchesReplayed());

            // Verify that a real hint was generated.
            assertEquals(initialHints + 1,
                         StorageMetrics.totalHints.getCount());

            // And verify that the replay is accounted as a hinted replay, both on the MBean and on the meters.
            assertEquals(initialHintedBatches + 1,
                         BatchlogManager.instance.getHintedBatchesReplayed());
            assertEquals(initialHintedBatchlogReplays + 1,
                         StorageMetrics.hintedBatchlogReplays.getCount());
            assertEquals(initialBatchlogReplays,
                         StorageMetrics.batchlogReplays.getCount());
        }
        finally
        {
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    @Test
    public void testReplayRemovesBatchWithTableVersionsThatDoesNotValidate() throws Exception
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        // the same version of the table with a text clustering, for a value that isn't ascii
        TableMetadata text = SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD4, 1, BytesType.instance, AsciiType.instance, UTF8Type.instance)
                                         .id(cfm.id)
                                         .epoch(cfm.epoch)
                                         .build();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000;
        PartitionUpdate.SimpleBuilder invalid = new SimpleBuilders.PartitionUpdateBuilder(text, ByteBufferUtil.bytes(0)).timestamp(FBUtilities.timestampMicros());
        invalid.row("\u00e9").add("val", "val0");
        storeAtVersion(atUnixMillis(timestamp, 0), new Mutation(invalid.build()));
        storeAtVersion(atUnixMillis(timestamp, 1), new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), ByteBufferUtil.bytes(1)).clustering("name1").add("val", "val1").build());
        assertEquals(2, BatchlogManager.instance.countAllBatches() - initialAllBatches);

        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = 0x00000001", KEYSPACE1, CF_STANDARD4)).size());
    }

    @Test
    public void testReplayAppliesLiveTableOfBatchWhoseOtherTableIsDroppedAfterDecode() throws Throwable
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata dropped = SchemaLoader.standardCFMD(KEYSPACE1, DROPPED_AFTER_DECODE, 1, BytesType.instance).build();
        SchemaTestUtil.announceNewTable(dropped);
        TableMetadata laterDropped = SchemaLoader.standardCFMD(KEYSPACE1, DROPPED_AFTER_DECODE, 1, BytesType.instance, UTF8Type.instance)
                                                 .id(dropped.id)
                                                 .epoch(Epoch.create(Schema.instance.getTableMetadata(dropped.id).epoch.getEpoch() + 1))
                                                 .build();
        long now = FBUtilities.timestampMicros();
        PartitionUpdate.SimpleBuilder fromLaterVersion = new SimpleBuilders.PartitionUpdateBuilder(laterDropped, ByteBufferUtil.bytes(7)).timestamp(now);
        fromLaterVersion.row("name").add("val", "\u00e9");
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        PartitionUpdate.SimpleBuilder live = new SimpleBuilders.PartitionUpdateBuilder(cfm, ByteBufferUtil.bytes(7)).timestamp(now);
        live.row("name").add("val", "val");
        storeAtVersion(atUnixMillis(currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000, 0),
                       Mutation.merge(Arrays.asList(new Mutation(fromLaterVersion.build()), new Mutation(live.build()))));

        // the table is dropped once the batch is decoded, before its updates are validated
        Injection drop = Injections.newCustom("drop_after_decode")
                                   .add(InvokePointBuilder.newInvokePoint()
                                                          .onClass("org.apache.cassandra.batchlog.BatchlogManager$ReplayingBatch")
                                                          .onMethod("addMutations")
                                                          .atInvoke("validateDecoded"))
                                   .add(ActionBuilder.newActionBuilder().actions()
                                                     .doAction(Expression.expr(BatchlogManagerTest.class.getName()).method("dropTableAfterDecode").args()))
                                   .build();
        Injections.inject(drop);
        try
        {
            BatchlogManager.instance.startBatchlogReplay().get();
        }
        finally
        {
            drop.disable();
        }

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = 0x00000007", KEYSPACE1, CF_STANDARD4)).size());
    }

    @Test
    public void testReplaySkipsMutationOfTableDroppedBeforeDecode() throws Throwable
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata dropped = SchemaLoader.standardCFMD(KEYSPACE1, DROPPED_BEFORE_DECODE, 1, BytesType.instance).build();
        SchemaTestUtil.announceNewTable(dropped);
        TableMetadata live = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        long now = FBUtilities.timestampMicros();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000;
        Mutation twoTables = Mutation.merge(Arrays.asList(new RowUpdateBuilder(dropped, now, ByteBufferUtil.bytes(21)).clustering("name").add("val", "val").build(),
                                                          new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(21)).clustering("name").add("val", "val").build()));
        storeAtVersion(atUnixMillis(timestamp, 0), twoTables, new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(23)).clustering("name").add("val", "val").build());
        storeAtVersion(atUnixMillis(timestamp, 1), new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(22)).clustering("name").add("val", "val").build());
        SchemaTestUtil.announceTableDrop(KEYSPACE1, DROPPED_BEFORE_DECODE);

        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        for (int key : new int[]{ 22, 23 })
            assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, CF_STANDARD4), ByteBufferUtil.bytes(key)).size());
    }

    @Test
    public void testReplayKeepsBatchForTableNotKnownYet() throws Throwable
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata notKnownYet = SchemaLoader.standardCFMD(KEYSPACE1, NOT_KNOWN_YET, 1, BytesType.instance)
                                                .epoch(Epoch.create(ClusterMetadata.current().epoch.getEpoch() + 1))
                                                .build();
        TableMetadata live = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        long now = FBUtilities.timestampMicros();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000;
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(notKnownYet, ByteBufferUtil.bytes(31)).timestamp(now);
        update.row("name").add("val", "val");
        storeAtVersion(atUnixMillis(timestamp, 0), new Mutation(update.build()));
        storeAtVersion(atUnixMillis(timestamp, 1), new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(32)).clustering("name").add("val", "val").build());

        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches + 1, BatchlogManager.instance.countAllBatches());
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, CF_STANDARD4), ByteBufferUtil.bytes(32)).size());

        // once this node has the table, the batch replays
        SchemaTestUtil.announceNewTable(notKnownYet);
        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, NOT_KNOWN_YET), ByteBufferUtil.bytes(31)).size());
    }

    @Test
    public void testReplaySkipsMutationOfTableDroppedBeforeDecodeWithoutTableVersions() throws Throwable
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata dropped = SchemaLoader.standardCFMD(KEYSPACE1, DROPPED_BEFORE_DECODE, 1, BytesType.instance).build();
        SchemaTestUtil.announceNewTable(dropped);
        TableMetadata live = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        long now = FBUtilities.timestampMicros();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000;
        storeAtVersion(atUnixMillis(timestamp, 0), MessagingService.VERSION_DS_20,
                       new RowUpdateBuilder(dropped, now, ByteBufferUtil.bytes(41)).clustering("name").add("val", "val").build(),
                       new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(43)).clustering("name").add("val", "val").build());
        storeAtVersion(atUnixMillis(timestamp, 1), MessagingService.VERSION_DS_20,
                       new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(42)).clustering("name").add("val", "val").build());
        SchemaTestUtil.announceTableDrop(KEYSPACE1, DROPPED_BEFORE_DECODE);

        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        for (int key : new int[]{ 42, 43 })
            assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, CF_STANDARD4), ByteBufferUtil.bytes(key)).size());
    }

    /**
     * A batch DSE 6 stored at its messaging version, which has no table versions: a mutation of a table dropped before
     * decoding is skipped, and the other mutation of the batch replays.
     */
    @Test
    public void testReplaySkipsMutationOfTableDroppedBeforeDecodeAtADse6Version() throws Throwable
    {
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        int key = 51;
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE, StorageCompatibilityMode.HCD_2 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                long initialAllBatches = BatchlogManager.instance.countAllBatches();
                TableMetadata dropped = SchemaLoader.standardCFMD(KEYSPACE1, DROPPED_BEFORE_DECODE, 1, BytesType.instance).build();
                SchemaTestUtil.announceNewTable(dropped);
                TableMetadata live = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
                long now = FBUtilities.timestampMicros();
                long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000;
                storeAtVersion(atUnixMillis(timestamp, key), DseCompat.DSE_60_VERSION, MessagingService.VERSION_40,
                               new RowUpdateBuilder(dropped, now, ByteBufferUtil.bytes(key)).clustering("name").add("val", "val").build(),
                               new RowUpdateBuilder(live, now, ByteBufferUtil.bytes(key + 1)).clustering("name").add("val", "val").build());
                SchemaTestUtil.announceTableDrop(KEYSPACE1, DROPPED_BEFORE_DECODE);

                BatchlogManager.instance.startBatchlogReplay().get();

                assertEquals(mode.name(), initialAllBatches, BatchlogManager.instance.countAllBatches());
                assertEquals(mode.name(), 1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, CF_STANDARD4), ByteBufferUtil.bytes(key + 1)).size());
                key += 2;
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        }
    }

    @Test
    public void testReplayKeepsBatchForTableCreatedWhileItIsDecoded() throws Throwable
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata created = SchemaLoader.standardCFMD(KEYSPACE1, CREATED_WHILE_DECODING, 1, BytesType.instance)
                                            .epoch(Epoch.create(ClusterMetadata.current().epoch.getEpoch() + 1))
                                            .build();
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(created, ByteBufferUtil.bytes(51)).timestamp(FBUtilities.timestampMicros());
        update.row("name").add("val", "val");
        storeAtVersion(atUnixMillis(currentTimeMillis() - BatchlogManager.getBatchlogTimeout() - 1000, 0), new Mutation(update.build()));

        // this node catches up past the table's creation once it has failed to find the table
        tableCreatedWhileDecoding = created;
        Injection catchUp = Injections.newCustom("catch_up_while_decoding")
                                      .add(InvokePointBuilder.newInvokePoint()
                                                             .onClass("org.apache.cassandra.db.partitions.PartitionUpdate$PartitionUpdateSerializer")
                                                             .onMethod("deserialize", "org.apache.cassandra.io.util.DataInputPlus", "int", "org.apache.cassandra.db.rows.DeserializationHelper$Flag")
                                                             .atInvoke("current"))
                                      .add(ActionBuilder.newActionBuilder().actions()
                                                        .doAction(Expression.expr(BatchlogManagerTest.class.getName()).method("createTableWhileDecoding").args()))
                                      .build();
        Injections.inject(catchUp);
        try
        {
            BatchlogManager.instance.startBatchlogReplay().get();
        }
        finally
        {
            catchUp.disable();
        }
        assertEquals(initialAllBatches + 1, BatchlogManager.instance.countAllBatches());

        BatchlogManager.instance.startBatchlogReplay().get();

        assertEquals(initialAllBatches, BatchlogManager.instance.countAllBatches());
        assertEquals(1, executeInternal(String.format("SELECT * FROM \"%s\".\"%s\" WHERE key = ?", KEYSPACE1, CREATED_WHILE_DECODING), ByteBufferUtil.bytes(51)).size());
    }

    private static volatile TableMetadata tableCreatedWhileDecoding;

    /** Called by the injection once a replayed batch's decode fails to find a table; creates it and another one after it. */
    public static void createTableWhileDecoding()
    {
        TableMetadata table = tableCreatedWhileDecoding;
        if (table != null && Schema.instance.getTableMetadata(table.id) == null)
        {
            tableCreatedWhileDecoding = null;
            SchemaTestUtil.announceNewTable(table);
            SchemaTestUtil.announceNewTable(SchemaLoader.standardCFMD(KEYSPACE1, CREATED_WHILE_DECODING + "Next", 1, BytesType.instance).build());
        }
    }

    /** Called by the injection once a replayed batch is decoded. */
    public static void dropTableAfterDecode()
    {
        if (Schema.instance.getTableMetadata(KEYSPACE1, DROPPED_AFTER_DECODE) != null)
            SchemaTestUtil.announceTableDrop(KEYSPACE1, DROPPED_AFTER_DECODE);
    }

    private static void storeAtVersion(TimeUUID id, Mutation... mutations) throws IOException
    {
        storeAtVersion(id, MessagingService.VERSION_DS_30, mutations);
    }

    private static void storeAtVersion(TimeUUID id, int version, Mutation... mutations) throws IOException
    {
        storeAtVersion(id, version, version, mutations);
    }

    /** Stores a batch with messaging version {@code version}, its mutations serialized at {@code serializedAt}. */
    private static void storeAtVersion(TimeUUID id, int version, int serializedAt, Mutation... mutations) throws IOException
    {
        List<ByteBuffer> serialized = new ArrayList<>(mutations.length);
        for (Mutation mutation : mutations)
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Mutation.serializer.serialize(mutation, out, serializedAt);
                serialized.add(out.asNewBuffer());
            }
        }
        executeInternal(String.format("INSERT INTO %s.%s (id, mutations, version) VALUES (?, ?, ?)", SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.BATCHES),
                        id, serialized, version);
    }

    @Test
    public void testExpiredBatch() throws Exception
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        long initialHintedBatches = BatchlogManager.instance.getHintedBatchesReplayed();
        long initialBatchlogReplays = StorageMetrics.batchlogReplays.getCount();
        long initialHintedBatchlogReplays = StorageMetrics.hintedBatchlogReplays.getCount();

        TableMetadata cfm = Keyspace.open(KEYSPACE1)
                                    .getColumnFamilyStore(CF_STANDARD1)
                                    .metadata();

        // Make the batch old enough to be both replay-eligible and expired.
        long age = Math.max(BatchlogManager.getBatchlogTimeout(),
                            cfm.params.gcGraceSeconds * 1000L) + 1000L;
        long timestamp = currentTimeMillis() - age;

        Mutation mutation = new RowUpdateBuilder(cfm,
                                                 timestamp * 1000,
                                                 ByteBufferUtil.bytes("expired"))
                            .clustering("name")
                            .add("val", "value")
                            .build();

        BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, 0),
                                                timestamp * 1000,
                                                Collections.singletonList(mutation)));

        assertEquals(initialAllBatches + 1,
                     BatchlogManager.instance.countAllBatches());

        // Force batchlog replay and wait for it to complete.
        BatchlogManager.instance.startBatchlogReplay().get();

        // The expired batch is processed and removed...
        assertEquals(initialAllBatches,
                     BatchlogManager.instance.countAllBatches());
        assertEquals(initialReplayedBatches + 1,
                     BatchlogManager.instance.getTotalBatchesReplayed());

        // ... but no replay was sent, therefore no hint was generated and neither replay meter moved.
        assertEquals(initialHintedBatches,
                     BatchlogManager.instance.getHintedBatchesReplayed());
        assertEquals(initialHintedBatchlogReplays,
                     StorageMetrics.hintedBatchlogReplays.getCount());
        assertEquals(initialBatchlogReplays,
                     StorageMetrics.batchlogReplays.getCount());
    }

    @Test
    public void testUndecodableBatchIsKeptAndOthersReplayed() throws Exception
    {
        long initialAllBatches = BatchlogManager.instance.countAllBatches();
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD8).metadata();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();

        // the batch in the middle of the scan has a messaging version this node does not support: it is kept without
        // decoding its mutations
        TimeUUID undecodable = atUnixMillis(timestamp, 5);
        for (int i = 0; i < 10; i++)
        {
            Mutation mutation = new RowUpdateBuilder(cfm, timestamp * 1000, ByteBufferUtil.bytes(i))
                                .clustering("name")
                                .add("val", "val" + i)
                                .build();
            if (i == 5)
                storeAtUnsupportedVersion(undecodable, mutation);
            else
            {
                BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, i), timestamp * 1000,
                                                        Collections.singletonList(mutation)));
            }
        }

        // a decommission refuses to start before any replay has found the batch
        String checked = keptBatchesFailure(BatchlogManager.instance::checkNoKeptBatches);
        assertTrue(checked, checked.contains(undecodable.toString()));

        // a replay replays the others, and fails for the kept batch
        String replayed = keptBatchesFailure(() -> BatchlogManager.instance.startBatchlogReplay().get());
        assertTrue(replayed, replayed.contains(undecodable.toString()));
        assertEquals(1, BatchlogManager.instance.countAllBatches() - initialAllBatches);
        assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", undecodable).isEmpty());
        String count = String.format("SELECT count(*) FROM \"%s\".\"%s\"", KEYSPACE1, CF_STANDARD8);
        assertEquals(9, executeInternal(count).one().getLong("count"));

        // a forced replay, and a decommission before the node leaves the ring, fail while the batch is kept
        String message = keptBatchesFailure(() -> BatchlogManager.instance.startBatchlogReplay().get());
        assertTrue(message, message.startsWith("1 batch of system.batches"));
        assertTrue(message, message.contains(undecodable.toString()));
        // the recovery: the row is deleted only once its mutations are found on their replicas
        assertTrue(message, message.contains("Delete the row on this node (DELETE FROM system.batches WHERE id = " +
                                             "<id>) only once its mutations are found on their replicas, or their " +
                                             "loss is accepted"));
        assertEquals(message, keptBatchesFailure(BatchlogManager.instance::checkNoKeptBatches));
        assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", undecodable).isEmpty());

        executeInternal("DELETE FROM system.batches WHERE id = ?", undecodable);
        BatchlogManager.instance.startBatchlogReplay().get();
        BatchlogManager.instance.checkNoKeptBatches();
    }

    @Test
    public void testKeptBatchesFailureListsTenIds() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD4).metadata();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
        List<TimeUUID> ids = new ArrayList<>();
        for (int i = 0; i < 11; i++)
        {
            Mutation mutation = new RowUpdateBuilder(cfm, timestamp * 1000, ByteBufferUtil.bytes(100 + i))
                                .clustering("name")
                                .add("val", "val" + i)
                                .build();
            TimeUUID id = atUnixMillis(timestamp, i);
            storeAtUnsupportedVersion(id, mutation);
            ids.add(id);
        }

        String message = keptBatchesFailure(() -> BatchlogManager.instance.startBatchlogReplay().get());
        assertTrue(message, message.startsWith("11 batches of system.batches"));
        assertTrue(message, message.contains(" and 1 more"));
        assertEquals(message, 10, ids.stream().filter(id -> message.contains(id.toString())).count());

        for (TimeUUID id : ids)
            executeInternal("DELETE FROM system.batches WHERE id = ?", id);
        BatchlogManager.instance.startBatchlogReplay().get();
    }

    /**
     * Stores a batch of the mutation at maximum_version + 1, a messaging version this node does not know.
     */
    private static void storeAtUnsupportedVersion(TimeUUID id, Mutation mutation) throws Exception
    {
        ByteBuffer serialized;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, MessagingService.VERSION_40);
            serialized = ByteBuffer.wrap(out.toByteArray());
        }
        assertFalse(BatchlogManager.isSupportedVersion(MessagingService.maximum_version + 1));
        executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                        id, Collections.singletonList(serialized), MessagingService.maximum_version + 1);
    }

    @Test
    public void testBatchesAtWrittenVersionsAreReplayed() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD7).metadata();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
        List<TimeUUID> ids = new ArrayList<>();
        for (MessagingService.Version version : MessagingService.Version.values())
        {
            // every version is accepted, including those this node does not write
            assertTrue(version.toString(), BatchlogManager.isSupportedVersion(version.value));
            if (version.value < MessagingService.minimum_version || version.value > MessagingService.maximum_version)
                continue;
            Mutation mutation = new RowUpdateBuilder(cfm, timestamp * 1000, ByteBufferUtil.bytes(version.value))
                                .clustering("name")
                                .add("val", "val" + version.value)
                                .build();
            ByteBuffer serialized;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Mutation.serializer.serialize(mutation, out, version.value);
                serialized = ByteBuffer.wrap(out.toByteArray());
            }
            TimeUUID id = atUnixMillis(timestamp, ids.size());
            executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                            id, Collections.singletonList(serialized), version.value);
            ids.add(id);
        }
        // the mutations of a batch DSE 6.8 serialized at VERSION_DSE_68, which this node does not write
        TimeUUID dse68 = atUnixMillis(timestamp, ids.size());
        executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                        dse68, dse68Mutations(), MessagingService.VERSION_DSE_68);
        ids.add(dse68);

        BatchlogManager.instance.startBatchlogReplay().get();
        for (TimeUUID id : ids)
            assertTrue(id.toString(), executeInternal("SELECT id FROM system.batches WHERE id = ?", id).isEmpty());
        for (MessagingService.Version version : MessagingService.Version.values())
        {
            if (version.value < MessagingService.minimum_version || version.value > MessagingService.maximum_version)
                continue;
            String select = String.format("SELECT val FROM \"%s\".\"%s\" WHERE key = int_as_blob(%d)",
                                          KEYSPACE1, CF_STANDARD7, version.value);
            assertEquals(version.toString(), "val" + version.value, executeInternal(select).one().getString("val"));
        }
        String count = String.format("SELECT count(*) FROM \"%s\".\"%s\"", KEYSPACE1, CF_DSE68);
        assertEquals(10, executeInternal(count).one().getLong("count"));
    }

    /** The mutations of the batch in test/data/serialization/DSE_68/batch.bin, as DSE 6.8 stores them. */
    private static List<ByteBuffer> dse68Mutations() throws IOException
    {
        try (FileInputStreamPlus in = new FileInputStreamPlus(new File("test/data/serialization/DSE_68/batch.bin")))
        {
            TimeUUID.deserialize(in);
            in.readLong();
            int count = in.readUnsignedVInt32();
            List<ByteBuffer> mutations = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
                mutations.add(ByteBufferUtil.readWithVIntLength(in));
            return mutations;
        }
    }

    /** The message of the failure of the check, which must fail because batches are kept. */
    private static String keptBatchesFailure(ThrowingRunnable check)
    {
        Throwable failure = assertThrows(Throwable.class, check);
        if (failure instanceof ExecutionException)
            failure = failure.getCause();
        assertTrue(failure.toString(), failure instanceof IllegalStateException);
        return failure.getMessage();
    }

    @Test
    public void testBatchWithUnknownColumnIsReplayedOnceColumnIsAdded() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD6).metadata();
        TableMetadata withAdded = cfm.unbuild().addRegularColumn("added", AsciiType.instance).build();
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(withAdded, ByteBufferUtil.bytes(0))
                                               .timestamp(timestamp * 1000);
        update.row("name").add("added", "value");
        Mutation mutation = new Mutation(update.build());
        TimeUUID id = atUnixMillis(timestamp, 2);
        BatchlogManager.store(Batch.createLocal(id, timestamp * 1000, Collections.singletonList(mutation)));
        // system.batches is scanned in id order: the batch before it is replayed and deleted although the cycle
        // fails, the batch after it is left to the next cycle
        TimeUUID before = atUnixMillis(timestamp, 0);
        TimeUUID after = atUnixMillis(timestamp, 3);
        storeOne(cfm, before, timestamp, 1, "before");
        storeOne(cfm, after, timestamp, 2, "after");
        // a batch at a version this node does not decode, scanned before it and kept: reported with the failure
        TimeUUID kept = atUnixMillis(timestamp, 1);
        storeAtUnsupportedVersion(kept, mutation);
        long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();

        // the column is not in this node's schema yet: a JMX client gets one IllegalStateException, the root cause
        // nodetool prints, that names the batch, its decoding error and the kept batch
        try
        {
            BatchlogManager.instance.forceBatchlogReplay();
            fail("Expected the replay to fail");
        }
        catch (IllegalStateException e)
        {
            assertEquals(IllegalStateException.class, e.getClass());
            assertNull(e.getCause());
            String message = e.getMessage();
            assertTrue(message, message.contains(id.toString()));
            assertTrue(message, message.contains("Unknown column added"));
            assertTrue(message, message.contains("1 batch of system.batches"));
            assertTrue(message, message.contains(kept.toString()));
            assertTrue(message, message.contains("(DELETE FROM system.batches WHERE id = " + id + ") only once its " +
                                                 "mutations are found on their replicas, or their loss is accepted"));
        }
        assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", id).isEmpty());
        assertTrue(executeInternal("SELECT id FROM system.batches WHERE id = ?", before).isEmpty());
        assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", after).isEmpty());
        assertEquals(1, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        String selectVal = "SELECT val FROM \"%s\".\"%s\" WHERE key = int_as_blob(%d)";
        UntypedResultSet replayed = executeInternal(String.format(selectVal, KEYSPACE1, CF_STANDARD6, 1));
        assertEquals("before", replayed.one().getString("val"));
        assertTrue(executeInternal(String.format(selectVal, KEYSPACE1, CF_STANDARD6, 2)).isEmpty());

        executeInternal("DELETE FROM system.batches WHERE id = ?", kept);
        SchemaTestUtil.announceTableUpdate(withAdded);
        BatchlogManager.instance.startBatchlogReplay().get();

        // the next cycle replays the batch that failed and the one after it, not the one before it again
        assertEquals(3, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        assertTrue(executeInternal("SELECT id FROM system.batches WHERE id = ?", id).isEmpty());
        assertTrue(executeInternal("SELECT id FROM system.batches WHERE id = ?", after).isEmpty());
        String select = String.format("SELECT added FROM \"%s\".\"%s\" WHERE key = int_as_blob(0)",
                                      KEYSPACE1, CF_STANDARD6);
        assertEquals("value", executeInternal(select).one().getString("added"));
        replayed = executeInternal(String.format(selectVal, KEYSPACE1, CF_STANDARD6, 2));
        assertEquals("after", replayed.one().getString("val"));
    }

    /** Stores a batch of one row of {@code cfm}, key {@code key}, with {@code val} set to {@code value}. */
    private static void storeOne(TableMetadata cfm, TimeUUID id, long timestamp, int key, String value)
    {
        Mutation mutation = new RowUpdateBuilder(cfm, timestamp * 1000, ByteBufferUtil.bytes(key))
                            .clustering("name")
                            .add("val", value)
                            .build();
        BatchlogManager.store(Batch.createLocal(id, timestamp * 1000, Collections.singletonList(mutation)));
    }

    /**
     * In the DSE 5.1 storage mode a replayed batch with a replica down whose hint the mode's hints files cannot hold (a
     * deletion time past 2038) is kept, with no hint written. The next replays do not send it again while that replica
     * stays down; once it has left the ring the batch is replayed and deleted.
     */
    @Test
    public void testReplayWithARefusedHintInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.3");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_RF2).getColumnFamilyStore(CF_STANDARD1);
        Mutation mutation = deletionPast2038(cfs.metadata(), "refused");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialHints = StorageMetrics.totalHints.getCount();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        try
        {
            UUID peerHostId = addDownPeer(peer, mutation.key().getToken());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

            storeOldBatch(mutation);
            long writesBefore = localWrites(cfs);
            BatchlogManager.instance.startBatchlogReplay().get();

            assertEquals("applied on this replica", writesBefore + 1, localWrites(cfs));
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals("not replayed while the peer is down", writesBefore + 1, localWrites(cfs));
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            // the peer is up again but does not answer: replayed, and kept
            markAlive(peer);
            failWritesTo(peer);
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals("replayed once the peer is up", writesBefore + 2, localWrites(cfs));
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            // down again: not replayed
            MessagingService.instance().outboundSink.clear();
            Gossiper.instance.getEndpointStateForEndpoint(peer).markDead();
            assertFalse(IFailureDetector.instance.isAlive(peer));
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals("not replayed while the peer is down", writesBefore + 2, localWrites(cfs));
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            removeIfJoined(peer);
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals(writesBefore + 3, localWrites(cfs));
            assertEquals(initialReplayedBatches + 1, BatchlogManager.instance.getTotalBatchesReplayed());
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            MessagingService.instance().outboundSink.clear();
            removeIfJoined(peer);
        }
    }

    /**
     * In the DSE 6 storage modes, whose hints files are of version 1 too, a replayed batch whose only replica is down
     * and whose hint those files cannot hold (a deletion time past 2038) is kept, with no hint written. The replica is
     * not this node: in these modes its commit log, of version 6, refuses such a mutation too.
     */
    @Test
    public void testReplayWithARefusedHintInTheDse6Modes() throws Exception
    {
        InetAddressAndPort[] peers = { InetAddressAndPort.getByName("127.0.0.8"), InetAddressAndPort.getByName("127.0.0.10") };
        StorageCompatibilityMode[] modes = { StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 };
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1);
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialHints = StorageMetrics.totalHints.getCount();
        try
        {
            for (int i = 0; i < modes.length; i++)
            {
                StorageCompatibilityMode mode = modes[i];
                InetAddressAndPort peer = peers[i];
                Mutation mutation = deletionPast2038(cfs.metadata(), "refused in " + mode);
                UUID peerHostId = addDownPeer(peer, mutation.key().getToken());
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
                long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6);

                storeOldBatch(mutation);
                long writesBefore = localWrites(cfs);
                BatchlogManager.instance.startBatchlogReplay().get();
                assertEquals(mode.name(), writesBefore, localWrites(cfs));
                assertEquals(replayedBefore, BatchlogManager.instance.getTotalBatchesReplayed());
                assertEquals(initialHints, StorageMetrics.totalHints.getCount());
                assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));
                assertEquals(1, executeInternal(ALL_BATCHES).size());
                assertEquals(refusedBefore, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6));

                removeIfJoined(peer);
                Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES)
                        .truncateBlocking();
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            for (InetAddressAndPort peer : peers)
                removeIfJoined(peer);
        }
    }

    /** The batch of {@link #testReplayWithARefusedHintInTheDse51Mode} outside the mode: hinted and deleted. */
    @Test
    public void testReplayWithAHintTheDse51ModeWouldRefuseOutsideTheMode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.5");
        Mutation mutation = deletionPast2038(Schema.instance.getTableMetadata(KEYSPACE_RF2, CF_STANDARD1), "hinted");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialHints = StorageMetrics.totalHints.getCount();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        try
        {
            addDownPeer(peer, mutation.key().getToken());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);

            storeOldBatch(mutation);
            BatchlogManager.instance.startBatchlogReplay().get();

            assertEquals(initialHints + 1, StorageMetrics.totalHints.getCount());
            assertEquals(initialReplayedBatches + 1, BatchlogManager.instance.getTotalBatchesReplayed());
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            removeIfJoined(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a batch kept for a refused hint that reaches the end of its gc grace is removed with
     * a WARN, without being counted as replayed.
     */
    @Test
    public void testKeptBatchExpiresInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.6");
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE_RF2, CF_STANDARD1);
        Mutation mutation = deletionPast2038(table, "expired");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        Logger logger = (Logger) LoggerFactory.getLogger(BatchlogManager.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        logger.addAppender(logged);
        try
        {
            addDownPeer(peer, mutation.key().getToken());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

            storeOldBatch(mutation);
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals(1, executeInternal(ALL_BATCHES).size());
            TimeUUID id = executeInternal(ALL_BATCHES).one().getTimeUUID("id");

            SchemaTestUtil.announceTableUpdate(table.unbuild().gcGraceSeconds(0).build());
            BatchlogManager.instance.startBatchlogReplay().get();
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            String expected = "DSE 5.1 compatibility mode: batch " + id + " kept in the batchlog is removed at the " +
                              "end of its gc grace before its mutations reached [" + peer + "]; repair the tables [" +
                              table + "]";
            assertTrue(logged.list.toString(),
                       logged.list.stream().anyMatch(e -> e.getFormattedMessage().equals(expected)));
        }
        finally
        {
            logger.detachAppender(logged);
            SchemaTestUtil.announceTableUpdate(table);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            removeIfJoined(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a batch kept for a refused hint stays kept across a replay cycle that a batch before
     * it, which fails to decode, stops: once that batch is gone and the kept one reaches the end of its gc grace, it is
     * removed with the WARN, without being counted as replayed.
     */
    @Test
    public void testKeptBatchSurvivesADecodeFailureInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE_RF2, CF_STANDARD1);
        Mutation mutation = deletionPast2038(table, "kept");
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD6).metadata();
        TableMetadata withAdded = cfm.unbuild().addRegularColumn("unknown", AsciiType.instance).build();
        PartitionUpdate.SimpleBuilder update = new SimpleBuilders.PartitionUpdateBuilder(withAdded, ByteBufferUtil.bytes(0))
                                               .timestamp(FBUtilities.timestampMicros());
        update.row("name").add("unknown", "value");
        Mutation undecodable = new Mutation(update.build());
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        Logger logger = (Logger) LoggerFactory.getLogger(BatchlogManager.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        logger.addAppender(logged);
        try
        {
            addDownPeer(peer, mutation.key().getToken());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

            long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
            TimeUUID kept = atUnixMillis(timestamp, 1);
            BatchlogManager.store(Batch.createLocal(kept, timestamp * 1000, Collections.singletonList(mutation)));
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            // scanned before the kept batch by the next cycle, which it stops
            TimeUUID failing = atUnixMillis(timestamp, 0);
            BatchlogManager.store(Batch.createLocal(failing, timestamp * 1000, Collections.singletonList(undecodable)));
            try
            {
                BatchlogManager.instance.startBatchlogReplay().get();
                fail("Expected the replay to fail");
            }
            catch (ExecutionException e)
            {
                assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains(failing.toString()));
            }

            executeInternal("DELETE FROM system.batches WHERE id = ?", failing);
            SchemaTestUtil.announceTableUpdate(table.unbuild().gcGraceSeconds(0).build());
            BatchlogManager.instance.startBatchlogReplay().get();
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            String expected = "DSE 5.1 compatibility mode: batch " + kept + " kept in the batchlog is removed at the " +
                              "end of its gc grace before its mutations reached [" + peer + "]; repair the tables [" +
                              table + "]";
            assertTrue(logged.list.toString(),
                       logged.list.stream().anyMatch(e -> e.getFormattedMessage().equals(expected)));
        }
        finally
        {
            logger.detachAppender(logged);
            SchemaTestUtil.announceTableUpdate(table);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            removeIfJoined(peer);
        }
    }

    /** Adds {@code peer} to the ring as the owner of {@code token}, down, and returns its host id. */
    private static UUID addDownPeer(InetAddressAndPort peer, Token token)
    {
        ClusterMetadataTestHelper.addEndpoint(peer, token);
        // the listener applying the join creates the peer's gossip state, alive
        ClusterMetadataTestHelper.awaitLegacyStateListener();
        Gossiper.instance.getEndpointStateForEndpoint(peer).markDead();
        assertFalse(IFailureDetector.instance.isAlive(peer));
        return StorageService.instance.getHostIdForEndpoint(peer);
    }

    private static void markAlive(InetAddressAndPort peer)
    {
        Gossiper.instance.getEndpointStateForEndpoint(peer).markAlive();
        assertTrue(IFailureDetector.instance.isAlive(peer));
    }

    private static void removeIfJoined(InetAddressAndPort peer)
    {
        if (ClusterMetadata.current().directory.allJoinedEndpoints().contains(peer))
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
    }

    /** The mutations sent to {@code peer} are not sent, and their callbacks fail as expired ones do. */
    private static void failWritesTo(InetAddressAndPort peer)
    {
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            if (!to.equals(peer))
                return true;
            RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
            if (info != null)
                info.callback.onFailure(to, RequestFailure.TIMEOUT);
            return false;
        });
    }

    private static long localWrites(ColumnFamilyStore cfs)
    {
        return cfs.metric.writeLatency.tableOrKeyspaceMetric().latency.getCount();
    }

    private static Mutation deletionPast2038(TableMetadata table, String key)
    {
        return RowUpdateBuilder.deleteRowAt(table, FBUtilities.timestampMicros(),
                                            CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                            ByteBufferUtil.bytes(key), "name");
    }

    /** Stores a batch of {@code mutation} old enough to be replayed. */
    private static void storeOldBatch(Mutation mutation)
    {
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
        BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, 0), timestamp * 1000,
                                                Collections.singletonList(mutation)));
    }

    /**
     * In the DSE 5.1 storage mode a replayed batch whose hint the mode refuses writes no hint for a live replica that
     * does not answer either: the batch is kept, and the next replay delivers it.
     */
    @Test
    public void testReplayToASilentReplicaWithARefusedHintInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.4");
        TableMetadata cfm = Keyspace.open(KEYSPACE1).getColumnFamilyStore(CF_STANDARD1).metadata();
        Mutation mutation = deletionPast2038(cfm, "silent");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialHints = StorageMetrics.totalHints.getCount();
        long initialHintsInProgress = StorageMetrics.totalHintsInProgress.getCount();
        long initialRefusals = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        try
        {
            addDownPeer(peer, mutation.key().getToken());
            markAlive(peer);
            failWritesTo(peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

            storeOldBatch(mutation);
            BatchlogManager.instance.startBatchlogReplay().get();

            Util.spinAssertEquals(initialHintsInProgress, StorageMetrics.totalHintsInProgress::getCount, 10);
            assertEquals(initialRefusals, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            assertEquals(1, executeInternal(ALL_BATCHES).size());

            MessagingService.instance().outboundSink.clear();
            removeIfJoined(peer);
            BatchlogManager.instance.startBatchlogReplay().get();
            assertEquals(initialReplayedBatches + 1, BatchlogManager.instance.getTotalBatchesReplayed());
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            MessagingService.instance().outboundSink.clear();
            removeIfJoined(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a batch with a refused hint whose replica is up, but does not answer before the end
     * of the batch's gc grace, is kept, and the next replay removes it with the WARN, without counting it as replayed.
     * The gc grace ends a few seconds after the batch is stored, and the replica stays silent until then.
     */
    @Test
    public void testKeptBatchWhoseReplicaStaysSilentUntilItsGcGraceEndsInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.9");
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE1, CF_STANDARD3);
        Mutation mutation = deletionPast2038(table, "silent until expiry");
        long timestamp = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
        AtomicInteger sent = new AtomicInteger();
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long initialReplayedBatches = BatchlogManager.instance.getTotalBatchesReplayed();
        Logger logger = (Logger) LoggerFactory.getLogger(BatchlogManager.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        logger.addAppender(logged);
        try
        {
            addDownPeer(peer, mutation.key().getToken());
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

            BatchlogManager.store(Batch.createLocal(atUnixMillis(timestamp, 0), timestamp * 1000,
                                                    Collections.singletonList(mutation)));
            TimeUUID id = executeInternal(ALL_BATCHES).one().getTimeUUID("id");

            // the gc grace of the batch ends 4 to 5 s from now, time for the replay to send; the replica is up, and
            // silent until then
            int gcGrace = (int) (FBUtilities.nowInSeconds() - MILLISECONDS.toSeconds(timestamp)) + 5;
            long expiresAt = MILLISECONDS.toSeconds(timestamp) + gcGrace;
            SchemaTestUtil.announceTableUpdate(table.unbuild().gcGraceSeconds(gcGrace).build());
            MessagingService.instance().outboundSink.add((message, to, type) -> {
                if (!to.equals(peer))
                    return true;
                sent.incrementAndGet();
                while (FBUtilities.nowInSeconds() < expiresAt)
                    Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);
                RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
                if (info != null)
                    info.callback.onFailure(to, RequestFailure.TIMEOUT);
                return false;
            });
            markAlive(peer);
            BatchlogManager.instance.startBatchlogReplay().get();
            assertTrue("sent to the silent replica", sent.get() > 0);
            assertEquals("kept", 1, executeInternal(ALL_BATCHES).size());
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());

            BatchlogManager.instance.startBatchlogReplay().get();
            assertTrue(executeInternal(ALL_BATCHES).isEmpty());
            assertEquals(initialReplayedBatches, BatchlogManager.instance.getTotalBatchesReplayed());
            String expected = "DSE 5.1 compatibility mode: batch " + id + " kept in the batchlog is removed at the " +
                              "end of its gc grace before its mutations reached [" + peer + "]; repair the tables [" +
                              table + "]";
            assertTrue(logged.list.toString(),
                       logged.list.stream().anyMatch(e -> e.getFormattedMessage().equals(expected)));
        }
        finally
        {
            logger.detachAppender(logged);
            SchemaTestUtil.announceTableUpdate(table);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            MessagingService.instance().outboundSink.clear();
            removeIfJoined(peer);
        }
    }
}
