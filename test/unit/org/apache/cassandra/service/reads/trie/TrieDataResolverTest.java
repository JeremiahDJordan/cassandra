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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.Collections.emptyMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieDataResolverTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static final String SCHEMA = "CREATE TABLE %s (pk int, ck int, s text static, v text, w int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'";
    private static final int PARTITIONS = 4;
    private static final int CLUSTERINGS = 12;
    private static SSTableFormat<?, ?> savedFormat;
    private static int savedBudget;

    @BeforeClass
    public static void configureTrieTable()
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        savedBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(100000);
    }

    @AfterClass
    public static void restoreFormat()
    {
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(savedBudget);
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
    }

    /// Splits random writes between two replicas and checks that merging their responses, with short read protection
    /// against the replicas, gives what one replica that received every write returns.
    @Test
    public void testMergeMatchesReplicaWithAllWrites() throws Throwable
    {
        long seed = System.nanoTime();
        AtomicInteger followUps = new AtomicInteger();
        for (int round = 0; round < 3; round++)
            checkMergeMatchesReplicaWithAllWrites(seed + round, followUps);
        assertTrue("No read needed a follow-up, seed " + seed, followUps.get() > 0);
    }

    private void checkMergeMatchesReplicaWithAllWrites(long seed, AtomicInteger followUps) throws Throwable
    {
        Random random = new Random(seed);
        ColumnFamilyStore replica1 = store(createTable(SCHEMA));
        ColumnFamilyStore replica2 = store(createTable(SCHEMA));
        ColumnFamilyStore all = store(createTable(SCHEMA));

        long timestamp = 1000;
        for (int i = 0; i < 400; i++)
        {
            String statement = randomStatement(random, timestamp);
            timestamp += 10;
            int target = random.nextInt(3);
            if (target != 1)
                execute(String.format(statement, tableName(replica1)));
            if (target != 0)
                execute(String.format(statement, tableName(replica2)));
            execute(String.format(statement, tableName(all)));
            if (random.nextInt(80) == 0)
                replica1.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            if (random.nextInt(80) == 0)
                replica2.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }

        Replica r1 = ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort(), new Murmur3Partitioner.LongToken(1));
        Replica r2 = ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort(), new Murmur3Partitioner.LongToken(2));
        long nowInSec = FBUtilities.nowInSeconds();
        List<Query> queries = queries();
        for (int i = 0; i < queries.size(); i++)
        {
            Query query = queries.get(i);
            long activeBefore = RefCountedTrieBuffer.activePooledCount();
            ReadCommand allCommand = query.command(all.metadata(), nowInSec);
            String expected = render(TrieReadResult.single(allCommand, all.metadata(), read(allCommand, all)));
            TrieReadResponse.TrieDataResponse rsp1 = read(query.command(replica1.metadata(), nowInSec), replica1);
            TrieReadResponse.TrieDataResponse rsp2 = read(query.command(replica2.metadata(), nowInSec), replica2);
            ReadCommand command = query.command(replica1.metadata(), nowInSec);
            TrieReadResponse.TrieDataResponse merged;
            try
            {
                merged = TrieDataResolver.resolveWithDeferredRepair(
                    command,
                    replica1.metadata(),
                    ConsistencyLevel.ALL,
                    Dispatcher.RequestTime.forImmediateExecution(),
                    Arrays.asList(new TrieDataResolver.ReplicaResponse(r1, rsp1), new TrieDataResolver.ReplicaResponse(r2, rsp2)),
                    (replica, followUp, remainingNanos) -> {
                        followUps.incrementAndGet();
                        ColumnFamilyStore target = replica.equals(r1) ? replica1 : replica2;
                        return () -> read(query.retarget(followUp, target.metadata()), target);
                    }).response;
            }
            finally
            {
                rsp1.release();
                rsp2.release();
            }
            String actual = render(TrieReadResult.single(command, replica1.metadata(), merged));
            assertEquals("seed " + seed + ", " + query, expected, actual);
            assertEquals("seed " + seed + ", " + query, activeBefore, RefCountedTrieBuffer.activePooledCount());
        }
    }

    @Test
    public void testPerPartitionLimitMultiPartitionWithoutReadRepair() throws Throwable
    {
        String table1 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND read_repair = 'NONE'");
        String table2 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND read_repair = 'NONE'");
        String tableAll = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND read_repair = 'NONE'");
        ColumnFamilyStore replica1 = store(table1);
        ColumnFamilyStore replica2 = store(table2);
        ColumnFamilyStore all = store(tableAll);

        for (int pk = 0; pk < 3; pk++)
        {
            for (int ck : new int[]{ 1, 2 })
            {
                execute("INSERT INTO " + tableName(replica1) + " (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 10", pk, ck, "r1_" + pk + "_" + ck);
                execute("INSERT INTO " + tableName(all) + " (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 10", pk, ck, "r1_" + pk + "_" + ck);
            }
            for (int ck : new int[]{ 3, 4 })
            {
                execute("INSERT INTO " + tableName(replica2) + " (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 10", pk, ck, "r2_" + pk + "_" + ck);
                execute("INSERT INTO " + tableName(all) + " (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 10", pk, ck, "r2_" + pk + "_" + ck);
            }
        }

        long nowInSec = FBUtilities.nowInSeconds();
        Query query = new Query(-1, false, false, DataLimits.NO_LIMIT, 3, false);
        String expected = render(TrieReadResult.single(query.command(all.metadata(), nowInSec), all.metadata(), read(query.command(all.metadata(), nowInSec), all)));

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.1"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.2"), ReplicaUtils.FULL_RANGE);
        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        TrieReadResponse.TrieDataResponse rsp1 = read(query.command(replica1.metadata(), nowInSec), replica1);
        TrieReadResponse.TrieDataResponse rsp2 = read(query.command(replica2.metadata(), nowInSec), replica2);
        ReadCommand command = query.command(replica1.metadata(), nowInSec);
        TrieReadResponse.TrieDataResponse merged;
        try
        {
            merged = TrieDataResolver.resolveWithoutReadRepair(
                command,
                replica1.metadata(),
                ConsistencyLevel.ALL,
                Dispatcher.RequestTime.forImmediateExecution(),
                Arrays.asList(new TrieDataResolver.ReplicaResponse(r1, rsp1), new TrieDataResolver.ReplicaResponse(r2, rsp2)),
                (replica, followUp, remainingNanos) -> {
                    ColumnFamilyStore target = replica.equals(r1) ? replica1 : replica2;
                    return () -> read(query.retarget(followUp, target.metadata()), target);
                });
        }
        finally
        {
            rsp1.release();
            rsp2.release();
        }
        assertEquals(9, merged.rowCount);
        String actual = render(TrieReadResult.single(command, replica1.metadata(), merged));
        assertEquals(expected, actual);
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testFailedFollowUpCancelsOthers() throws Throwable
    {
        ColumnFamilyStore replica1 = store(createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'"));
        ColumnFamilyStore replica2 = store(createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'"));
        for (int pk = 0; pk < 4; pk++)
        {
            for (int ck = 0; ck < 4; ck++)
                execute("INSERT INTO " + tableName(replica1) + " (pk, ck, v) VALUES (?, ?, 'v') USING TIMESTAMP 10", pk, ck);
            execute("DELETE FROM " + tableName(replica2) + " USING TIMESTAMP 20 WHERE pk = ? AND ck < 2", pk);
        }

        // Each partition needs more rows of the first replica.
        for (boolean failsToStart : new boolean[]{ false, true })
            checkFailedFollowUpCancelsOthers(replica1, replica2, failsToStart);
    }

    private void checkFailedFollowUpCancelsOthers(ColumnFamilyStore replica1, ColumnFamilyStore replica2, boolean failsToStart)
    {
        long nowInSec = FBUtilities.nowInSeconds();
        Query query = new Query(-1, false, false, DataLimits.NO_LIMIT, 2, false);
        ReadCommand command = query.command(replica1.metadata(), nowInSec);
        Replica r1 = ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort(), new Murmur3Partitioner.LongToken(1));
        Replica r2 = ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort(), new Murmur3Partitioner.LongToken(2));
        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        TrieReadResponse.TrieDataResponse rsp1 = read(command, replica1);
        TrieReadResponse.TrieDataResponse rsp2 = read(query.command(replica2.metadata(), nowInSec), replica2);
        AtomicInteger started = new AtomicInteger();
        AtomicInteger awaited = new AtomicInteger();
        // The responses that were neither returned nor released.
        Set<TrieReadResponse.TrieDataResponse> outstanding = new HashSet<>();
        AtomicInteger cancelled = new AtomicInteger();
        try
        {
            TrieDataResolver.resolveWithoutReadRepair(
                command,
                replica1.metadata(),
                ConsistencyLevel.ALL,
                Dispatcher.RequestTime.forImmediateExecution(),
                Arrays.asList(new TrieDataResolver.ReplicaResponse(r1, rsp1), new TrieDataResolver.ReplicaResponse(r2, rsp2)),
                (replica, followUp, remainingNanos) -> {
                    if (failsToStart && started.get() == 2)
                        throw new IllegalStateException("follow-up failed");
                    started.incrementAndGet();
                    TrieReadResponse.TrieDataResponse received = read(followUp, replica1);
                    outstanding.add(received);
                    return new TrieDataResolver.FollowUpRead()
                    {
                        @Override
                        public TrieReadResponse.TrieDataResponse await()
                        {
                            if (awaited.incrementAndGet() == 2)
                                throw new IllegalStateException("follow-up failed");
                            outstanding.remove(received);
                            return received;
                        }

                        @Override
                        public void cancel()
                        {
                            cancelled.incrementAndGet();
                            assertTrue(outstanding.remove(received));
                            received.release();
                        }
                    };
                });
            fail("Expected the failure of the follow-up");
        }
        catch (IllegalStateException e)
        {
            assertEquals("follow-up failed", e.getMessage());
        }
        finally
        {
            rsp1.release();
            rsp2.release();
        }
        assertEquals(failsToStart ? 2 : 4, started.get());
        assertEquals(failsToStart ? 2 : 3, cancelled.get());
        assertTrue(outstanding.isEmpty());
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testSinglePartitionPerPartitionLimitDoesNotExtendGlobalFrontier() throws Throwable
    {
        String table1 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        String table2 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore replica1 = store(table1);
        ColumnFamilyStore replica2 = store(table2);

        for (int ck = 0; ck < 5; ck++)
        {
            execute("INSERT INTO " + tableName(replica1) + " (pk, ck, v) VALUES (0, ?, ?) USING TIMESTAMP 10", ck, "r1_" + ck);
            execute("INSERT INTO " + tableName(replica2) + " (pk, ck, v) VALUES (0, ?, ?) USING TIMESTAMP 20", ck, "r2_" + ck);
        }

        long nowInSec = FBUtilities.nowInSeconds();
        Query query = new Query(0, false, false, DataLimits.NO_LIMIT, 1, false);
        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.1"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.2"), ReplicaUtils.FULL_RANGE);
        AtomicInteger followUps = new AtomicInteger();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();

        TrieReadResponse.TrieDataResponse rsp1 = read(query.command(replica1.metadata(), nowInSec), replica1);
        TrieReadResponse.TrieDataResponse rsp2 = read(query.command(replica2.metadata(), nowInSec), replica2);
        assertTrue(rsp1.hasMoreData());
        assertTrue(rsp2.hasMoreData());
        ReadCommand command = query.command(replica1.metadata(), nowInSec);
        TrieReadResponse.TrieDataResponse merged;
        try
        {
            merged = TrieDataResolver.resolveWithoutReadRepair(
                command,
                replica1.metadata(),
                ConsistencyLevel.ALL,
                Dispatcher.RequestTime.forImmediateExecution(),
                Arrays.asList(new TrieDataResolver.ReplicaResponse(r1, rsp1), new TrieDataResolver.ReplicaResponse(r2, rsp2)),
                (replica, followUp, remainingNanos) -> {
                    followUps.incrementAndGet();
                    ColumnFamilyStore target = replica.equals(r1) ? replica1 : replica2;
                    return () -> read(query.retarget(followUp, target.metadata()), target);
                });
        }
        finally
        {
            rsp1.release();
            rsp2.release();
        }
        assertEquals("Satisfied single-partition PER PARTITION LIMIT must not fetch follow-ups", 0, followUps.get());
        assertEquals(1, merged.rowCount);
        assertTrue(merged.hasMoreData());
        TrieReadResult.single(command, replica1.metadata(), merged).release();
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testInputStatsIgnoresEmptyResponseAndHandlesPost2083Expiration() throws Throwable
    {
        StorageCompatibilityMode prevMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            String table1 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            String table2 = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            ColumnFamilyStore replica1 = store(table1);
            ColumnFamilyStore replica2 = store(table2);

            // Replica 1 is empty (NO_STATS); replica 2 holds an expiring row past 1442880000L + Integer.MAX_VALUE (~year 2083).
            long farNowInSec = 1_442_880_000L + Integer.MAX_VALUE + 10_000L;
            PartitionUpdate.SimpleBuilder sb =
                PartitionUpdate.simpleBuilder(replica2.metadata(), 0)
                               .timestamp(100L)
                               .nowInSec(farNowInSec);
            sb.row(1).ttl(3600).add("v", "future_val");
            new Mutation(sb.build()).apply();

            Query query = new Query(0, false, false, DataLimits.NO_LIMIT, DataLimits.NO_LIMIT, false);
            Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.1"), ReplicaUtils.FULL_RANGE);
            Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.2"), ReplicaUtils.FULL_RANGE);
            long activeBefore = RefCountedTrieBuffer.activePooledCount();

            TrieReadResponse.TrieDataResponse rsp1 = read(query.command(replica1.metadata(), farNowInSec), replica1);
            TrieReadResponse.TrieDataResponse rsp2 = read(query.command(replica2.metadata(), farNowInSec), replica2);
            ReadCommand command = query.command(replica2.metadata(), farNowInSec);
            TrieReadResponse.TrieDataResponse merged;
            try
            {
                merged = TrieDataResolver.resolveWithoutReadRepair(
                    command,
                    replica2.metadata(),
                    ConsistencyLevel.ALL,
                    Dispatcher.RequestTime.forImmediateExecution(),
                    Arrays.asList(new TrieDataResolver.ReplicaResponse(r1, rsp1), new TrieDataResolver.ReplicaResponse(r2, rsp2)),
                    (replica, followUp, remainingNanos) -> {
                        throw new AssertionError("No follow-ups expected");
                    });
            }
            finally
            {
                rsp1.release();
                rsp2.release();
            }
            assertEquals(1, merged.rowCount);
            String rendered = render(TrieReadResult.single(command, replica2.metadata(), merged));
            assertTrue(rendered.contains("pk=0"));
            assertTrue(rendered.contains("@100/3600"));
            assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(prevMode);
        }
    }

    @Test
    public void testPartialDispatchFailureReleasesBufferedAndIgnoresLateCallbacks() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 'hello')");
        ColumnFamilyStore cfs = store(table);
        long nowInSec = FBUtilities.nowInSeconds();
        ReadCommand cmd = new Query(0, false, false, DataLimits.NO_LIMIT, DataLimits.NO_LIMIT, false).command(cfs.metadata(), nowInSec);

        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        TrieReadResponse.TrieDataResponse rsp = read(cmd, cfs);
        try
        {
            Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
            Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
            TrieReadRequest req = TrieReadRequest.simple(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, null),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.ALL,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cmd,
                Dispatcher.RequestTime.forImmediateExecution(),
                Clock.Global.nanoTime() + 10_000_000_000L);

            // Simulate an early response retained in slot 0 before slot 1 throws synchronously in start().
            assertTrue(req.recordSuccess(0, r1.endpoint(), rsp, emptyMap(), true));
            try
            {
                req.start(false);
                fail("Expected NullPointerException from null second command");
            }
            catch (NullPointerException expected)
            {
                // expected
            }

            // A late callback arriving after start() aborted must not retain the pooled payload.
            assertFalse(req.recordSuccess(1, r2.endpoint(), rsp, emptyMap(), true));
        }
        finally
        {
            rsp.release();
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    private static ColumnFamilyStore store(String table)
    {
        return Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
    }

    private static String tableName(ColumnFamilyStore cfs)
    {
        return KEYSPACE + '.' + cfs.name;
    }

    private static String randomStatement(Random random, long timestamp)
    {
        int pk = random.nextInt(PARTITIONS);
        int ck = random.nextInt(CLUSTERINGS);
        int value = random.nextInt(1000);
        String using = " USING TIMESTAMP " + timestamp;
        String key = " WHERE pk = " + pk + " AND ck = " + ck;
        switch (random.nextInt(14))
        {
            case 0:
            case 1:
            case 2:
                return "INSERT INTO %s (pk, ck, v, w) VALUES (" + pk + ", " + ck + ", 'v" + value + "', " + value + ")" + using;
            case 3:
                return "INSERT INTO %s (pk, ck, m) VALUES (" + pk + ", " + ck + ", {" + value + ": 1, " + (value + 1) + ": 2})" + using;
            case 4:
                return "INSERT INTO %s (pk, ck, v) VALUES (" + pk + ", " + ck + ", 'e" + value + "') USING TTL 100000 AND TIMESTAMP " + timestamp;
            case 5:
                return "UPDATE %s" + using + " SET v = 'u" + value + "'" + key;
            case 6:
                return "UPDATE %s" + using + " SET m[" + random.nextInt(4) + "] = " + value + key;
            case 7:
                return "UPDATE %s" + using + " SET s = 's" + value + "' WHERE pk = " + pk;
            case 8:
                return "DELETE FROM %s" + using + key;
            case 9:
                return "DELETE v FROM %s" + using + key;
            case 10:
                return "DELETE m[" + random.nextInt(4) + "] FROM %s" + using + key;
            case 11:
                return "DELETE m FROM %s" + using + key;
            case 12:
                int end = ck + 1 + random.nextInt(4);
                return "DELETE FROM %s" + using + " WHERE pk = " + pk + " AND ck >= " + ck + " AND ck < " + end;
            default:
                return random.nextInt(4) == 0 ? "DELETE FROM %s" + using + " WHERE pk = " + pk
                                              : "DELETE s FROM %s" + using + " WHERE pk = " + pk;
        }
    }

    private static List<Query> queries()
    {
        List<Query> queries = new ArrayList<>();
        int[] limits = { DataLimits.NO_LIMIT, 1, 2, 5 };
        for (boolean subset : new boolean[]{ false, true })
        {
            for (int pk = 0; pk < PARTITIONS; pk++)
            {
                for (boolean reversed : new boolean[]{ false, true })
                {
                    for (boolean slice : new boolean[]{ false, true })
                    {
                        for (int limit : limits)
                            queries.add(new Query(pk, reversed, slice, limit, DataLimits.NO_LIMIT, subset));
                    }
                }
            }
            for (int limit : new int[]{ DataLimits.NO_LIMIT, 1, 3, 7 })
            {
                for (int perPartitionLimit : new int[]{ DataLimits.NO_LIMIT, 1, 2 })
                    queries.add(new Query(-1, false, false, limit, perPartitionLimit, subset));
            }
        }
        return queries;
    }

    private static TrieReadResponse.TrieDataResponse read(ReadCommand command, ColumnFamilyStore cfs)
    {
        try (ReadExecutionController controller = command.executionController(false))
        {
            return (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(command, cfs, controller);
        }
    }

    private static String render(TrieReadResult result)
    {
        StringBuilder sb = new StringBuilder();
        try (PartitionIterator partitions = result.toPartitionIterator())
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    sb.append("pk=").append(Int32Type.instance.compose(partition.partitionKey().getKey()));
                    if (!partition.staticRow().isEmpty())
                        sb.append(" static").append(render(partition.staticRow(), partition.metadata()));
                    while (partition.hasNext())
                        sb.append(' ').append(render(partition.next(), partition.metadata()));
                    sb.append('\n');
                }
            }
        }
        return sb.toString();
    }

    private static String render(Row row, TableMetadata metadata)
    {
        StringBuilder sb = new StringBuilder("[").append(row.clustering().toString(metadata));
        if (!row.primaryKeyLivenessInfo().isEmpty())
            sb.append(" @").append(row.primaryKeyLivenessInfo().timestamp()).append('/').append(row.primaryKeyLivenessInfo().ttl());
        for (Cell<?> cell : row.cells())
        {
            sb.append(' ').append(cell.column().name);
            if (cell.path() != null)
                sb.append('[').append(ByteBufferUtil.bytesToHex(cell.path().get(0))).append(']');
            sb.append('=').append(ByteBufferUtil.bytesToHex(cell.buffer()))
              .append('@').append(cell.timestamp()).append('/').append(cell.ttl());
        }
        return sb.append(']').toString();
    }

    private static final class Query
    {
        final int pk;
        final boolean reversed;
        final boolean slice;
        final int limit;
        final int perPartitionLimit;
        final boolean subset;

        Query(int pk, boolean reversed, boolean slice, int limit, int perPartitionLimit, boolean subset)
        {
            this.pk = pk;
            this.reversed = reversed;
            this.slice = slice;
            this.limit = limit;
            this.perPartitionLimit = perPartitionLimit;
            this.subset = subset;
        }

        ReadCommand command(TableMetadata metadata, long nowInSec)
        {
            DataLimits limits = perPartitionLimit == DataLimits.NO_LIMIT
                                ? DataLimits.cqlLimits(limit)
                                : DataLimits.cqlLimits(limit, perPartitionLimit);
            if (pk < 0)
                return PartitionRangeReadCommand.create(metadata, nowInSec, columns(metadata), RowFilter.none(), limits, DataRange.allData(metadata.partitioner));
            DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(pk));
            return SinglePartitionReadCommand.create(metadata, nowInSec, columns(metadata), RowFilter.none(), limits, key, filter(metadata));
        }

        /// The command of `followUp` against another table of the same schema.
        ReadCommand retarget(ReadCommand followUp, TableMetadata metadata)
        {
            if (followUp instanceof SinglePartitionReadCommand)
            {
                SinglePartitionReadCommand command = (SinglePartitionReadCommand) followUp;
                return SinglePartitionReadCommand.create(metadata, command.nowInSec(), columns(metadata), RowFilter.none(),
                                                         command.limits(), command.partitionKey(), command.clusteringIndexFilter());
            }
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) followUp;
            return PartitionRangeReadCommand.create(metadata, command.nowInSec(), columns(metadata), RowFilter.none(),
                                                    command.limits(), command.dataRange());
        }

        private ClusteringIndexSliceFilter filter(TableMetadata metadata)
        {
            if (!slice)
                return new ClusteringIndexSliceFilter(Slices.ALL, reversed);
            Slice s = Slice.make(metadata.comparator.make(2), metadata.comparator.make(9));
            return new ClusteringIndexSliceFilter(Slices.with(metadata.comparator, s), reversed);
        }

        private ColumnFilter columns(TableMetadata metadata)
        {
            if (!subset)
                return ColumnFilter.all(metadata);
            RegularAndStaticColumns queried = RegularAndStaticColumns.builder()
                                                                     .add(metadata.getColumn(ByteBufferUtil.bytes("v")))
                                                                     .add(metadata.getColumn(ByteBufferUtil.bytes("m")))
                                                                     .build();
            return ColumnFilter.selection(metadata, queried, true);
        }

        @Override
        public String toString()
        {
            return "pk=" + pk + " reversed=" + reversed + " slice=" + slice + " limit=" + limit
                   + " perPartitionLimit=" + perPartitionLimit + " subset=" + subset;
        }
    }
}
