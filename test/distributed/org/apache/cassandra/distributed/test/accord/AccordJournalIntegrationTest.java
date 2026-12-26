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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Assert;
import org.junit.Test;

import accord.local.Command;
import accord.local.SafeCommandStore;
import accord.primitives.Txn;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.CassandraKeyspaceWriteHandler;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.Journal;
import org.apache.cassandra.metrics.AccordReplicaMetrics;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.journal.AccordJournal;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.utils.Shared;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertTrue;

public class AccordJournalIntegrationTest extends TestBaseImpl
{
    @Test
    public void saveLoadSanityCheck() throws Throwable
    {
        try (WithProperties wp = new WithProperties().set(CassandraRelevantProperties.DTEST_ACCORD_JOURNAL_SANITY_CHECK_ENABLED, "true");
             Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false"))
                                           .withoutVNodes()
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            List<Thread> threads = new ArrayList<>();
            int numThreads = 10;
            CountDownLatch latch = CountDownLatch.newCountDownLatch(numThreads);
            AtomicInteger counter = new AtomicInteger();
            for (int i = 0; i < numThreads; i++)
            {
                int finalI = i;
                Thread t = new Thread(() -> {
                    latch.decrement();
                    latch.awaitUninterruptibly();
                    try
                    {
                        for (int j = 0; j < 100; j++)
                        {
                            cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                                           "INSERT INTO " + TABLE + "(k, c, v) VALUES (?, ?, ?);\n" +
                                                           "INSERT INTO " + TABLE + "(k, c, v) VALUES (?, ?, ?);\n" +
                                                           "COMMIT TRANSACTION",
                                                           ConsistencyLevel.ALL,
                                                           1, j, finalI * 100 + j,
                                                           2, j, finalI * 100 + j);
                            counter.incrementAndGet();
                        }
                    }
                    catch (Throwable throwable)
                    {
                        throwable.printStackTrace();
                    }
                });
                t.start();
                threads.add(t);
            }
            for (Thread thread : threads)
                thread.join();

            cluster.coordinator(1).execute("SELECT * FROM " + TABLE + " WHERE k = ?;", ConsistencyLevel.SERIAL, 1);
        }
    }

    /**
     * The journal can't be synced any more, which must not keep the node from draining
     */
    @Test
    public void drainWithoutStopMarkerTest() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(FailFsync::install)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP))
                                           .start()))
        {
            insertData(cluster, createTable(cluster));
            cluster.get(1).runOnInstance(() -> {
                FailFsync.enabled = true;
                try
                {
                    StorageService.instance.drain();
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
                Assert.assertTrue(StorageService.instance.isDrained());
                Assert.assertTrue(ReplayMarkers.readStopMarker() < ReplayMarkers.readStartMarker());
            });
        }
    }

    /**
     * Neither the marker nor the state of the journal can be written any more
     */
    @Test
    public void drainWithoutJournalDirectoryTest() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("accord.shutdown_grace_period", "120s"))
                                           .start()))
        {
            insertData(cluster, createTable(cluster));
            cluster.get(1).runOnInstance(() -> {
                new File(DatabaseDescriptor.getAccordJournalDirectory()).deleteRecursive();
                long startedAt = nanoTime();
                try
                {
                    StorageService.instance.drain();
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
                Assert.assertTrue(StorageService.instance.isDrained());
                Assert.assertTrue(nanoTime() - startedAt < SECONDS.toNanos(60));
            });
        }
    }

    public static class FailFsync
    {
        static volatile boolean enabled;

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(Journal.class)
                           .method(named("fsync"))
                           .intercept(MethodDelegation.to(FailFsync.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void fsync(@SuperCall Callable<Void> zuper) throws Exception
        {
            if (enabled)
                throw new IllegalStateException("The journal can't be synced");
            zuper.call();
        }
    }

    @Test
    public void memtableStateReloadingTest() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withoutVNodes()
                                      .withConfig(config -> config.set("accord.catchup_on_start", "false"))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};");
            final String TABLE = createTable(cluster);

            insertData(cluster, TABLE);

            Object[][] before = cluster.coordinator(1).execute("SELECT * FROM " + TABLE + " WHERE k = ?;", ConsistencyLevel.SERIAL, 1);

            cluster.get(1).runOnInstance(() -> {
                ((AccordService) AccordService.instance()).journal().closeCurrentSegmentForTestingIfNonEmpty();
            });
            ClusterUtils.stopUnchecked(cluster.get(1));
            cluster.get(1).startup();

            Object[][] after = cluster.coordinator(1).execute("SELECT * FROM " + TABLE + " WHERE k = ?;", ConsistencyLevel.SERIAL, 1);
            Assert.assertEquals(before.length, after.length);
            for (int i = 0; i < before.length; i++)
            {
                Assert.assertTrue(Arrays.equals(before[i], after[i]));
            }
        }
    }

    @Test
    public void restartWithEpochChanges() throws IOException
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(c -> {
                                          c.with(GOSSIP).with(NETWORK);
                                          c.set("accord.catchup_on_start", "false");
                                      })
                                      .start())
        {
            init(cluster);
            final String TABLE = createTable(cluster);
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();

            insertData(cluster, TABLE);

            IInvokableInstance restartNode = cluster.get(1);
            ClusterUtils.stopUnchecked(restartNode);

            // make epoch changes
            for (int i = 0; i < 10; i++)
                cluster.schemaChange("ALTER TABLE " + TABLE + " WITH comment = 'change " + i + "'", true, cluster.get(2));

            restartNode.startup();
            insertData(cluster, TABLE);
        }
    }

    @Test
    public void restartAfterFailedWrite() throws Throwable
    {
        restartAfterFailedApply(false);
    }

    @Test
    public void restartAfterFailureToRecordWrite() throws Throwable
    {
        restartAfterFailedApply(true);
    }

    private void restartAfterFailedApply(boolean afterWrite) throws Throwable
    {
        FailApply.State.afterWrite = afterWrite;
        FailApply.State.txnId = null;
        FailApply.State.failures.set(0);
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false"))
                                           .withInstanceInitializer(FailApply::install)
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            insert(cluster, TABLE, 1, 1);
            // this restart leaves a save point from before the failure
            restart(node);

            FailApply.State.enabled = true;
            insert(cluster, TABLE, FailApply.KEY, 1);
            Util.spinUntilTrue(() -> FailApply.State.failures.get() > 0);
            insert(cluster, TABLE, 1, 2);
            node.runOnInstance(() -> {
                AccordJournal journal = ((AccordService) AccordService.instance()).journal();
                journal.closeCurrentSegmentForTestingIfNonEmpty();
                journal.runCompactorForTesting();
            });

            // it fails again when the journal is replayed
            int failures = FailApply.State.failures.get();
            restart(node);
            assertRows(select(cluster, TABLE, 1), row(2));
            assertTrue(FailApply.State.failures.get() > failures);

            FailApply.State.enabled = false;
            restart(node);
            assertRows(select(cluster, TABLE, FailApply.KEY), row(1));
            insert(cluster, TABLE, FailApply.KEY, 2);
            assertRows(select(cluster, TABLE, FailApply.KEY), row(2));
        }
        finally
        {
            FailApply.State.enabled = false;
        }
    }

    private static void restart(IInvokableInstance node)
    {
        ClusterUtils.stopUnchecked(node);
        node.startup();
    }

    private static void insert(Cluster cluster, String table, int k, int v)
    {
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v) VALUES (?, 1, ?)", ConsistencyLevel.QUORUM, k, v);
    }

    private static Object[][] select(Cluster cluster, String table, int k)
    {
        return cluster.coordinator(1).execute("SELECT v FROM " + table + " WHERE k = ?", ConsistencyLevel.SERIAL, k);
    }

    public static class FailApply
    {
        static final int KEY = 2;

        // restarts of the node don't reset it
        @Shared
        public static class State
        {
            public static volatile boolean enabled;
            public static volatile boolean afterWrite;
            public static volatile String txnId;
            public static final AtomicInteger failures = new AtomicInteger();

            public static void fail()
            {
                failures.incrementAndGet();
                throw new RuntimeException("Injected failure to apply a transaction");
            }
        }

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(CassandraKeyspaceWriteHandler.class)
                           .method(named("beginWrite"))
                           .intercept(MethodDelegation.to(FailApply.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(AccordReplicaMetrics.Listener.class)
                           .method(named("onApplied"))
                           .intercept(MethodDelegation.to(FailApply.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static WriteContext beginWrite(Mutation mutation, boolean makeDurable, @SuperCall Callable<WriteContext> zuper) throws Exception
        {
            if (State.enabled && !State.afterWrite && mutation.getKeyspaceName().equals(KEYSPACE) && Int32Type.instance.compose(mutation.key().getKey()) == KEY)
                State.fail();
            return zuper.call();
        }

        @SuppressWarnings("unused")
        public static void onApplied(SafeCommandStore safeStore, Command command, @SuperCall Runnable zuper)
        {
            if (State.enabled && State.afterWrite && command.txnId().is(Txn.Kind.Write))
            {
                // the first write is the one of KEY
                if (State.txnId == null)
                    State.txnId = command.txnId().toString();
                if (State.txnId.equals(command.txnId().toString()))
                    State.fail();
            }
            zuper.run();
        }
    }

    /**
     * The journal has to write the record of a transaction again, although one of its tables is gone
     */
    @Test
    public void compactionAfterDropTable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false"))
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".dropped (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'");
            cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                           "INSERT INTO " + TABLE + " (k, c, v) VALUES (1, 1, 1);\n" +
                                           "INSERT INTO " + KEYSPACE + ".dropped (k, c, v) VALUES (1, 1, 1);\n" +
                                           "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            cluster.schemaChange("DROP TABLE " + KEYSPACE + ".dropped");

            cluster.get(1).runOnInstance(() -> {
                AccordJournal journal = ((AccordService) AccordService.instance()).journal();
                journal.closeCurrentSegmentForTestingIfNonEmpty();
                journal.runCompactorForTesting();
            });

            ClusterUtils.stopUnchecked(cluster.get(1));
            cluster.get(1).startup();
            assertRows(cluster.coordinator(1).execute("SELECT v FROM " + TABLE + " WHERE k = 1", ConsistencyLevel.SERIAL), row(1));
        }
    }

    /**
     * The write of a transaction took its value from a table that is gone when the journal is replayed
     */
    @Test
    public void restartAfterDropOfReadTable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false")
                                                                       .set("accord.shard_durability_cycle", "1h")
                                                                       .set("accord.journal.replay_save_point", "NO"))
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".dropped (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'");
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".dropped (k, c, v) VALUES (1, 1, 5)", ConsistencyLevel.QUORUM);
            cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                           "LET r = (SELECT v FROM " + KEYSPACE + ".dropped WHERE k = 1 AND c = 1);\n" +
                                           "INSERT INTO " + TABLE + " (k, c, v) VALUES (1, 1, r.v);\n" +
                                           "INSERT INTO " + TABLE + " (k, c, v) VALUES (1, 2, 6);\n" +
                                           "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            Object[][] rows = { row(5), row(6) };
            assertRows(cluster.coordinator(1).execute("SELECT v FROM " + TABLE + " WHERE k = 1", ConsistencyLevel.SERIAL), rows);
            cluster.schemaChange("DROP TABLE " + KEYSPACE + ".dropped");

            // only the replay can bring the rows back
            cluster.get(1).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("test_table");
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                cfs.discardSSTables(Long.MAX_VALUE);
            });
            ClusterUtils.stopUnchecked(cluster.get(1));
            cluster.get(1).startup();
            assertRows(cluster.coordinator(1).execute("SELECT v FROM " + TABLE + " WHERE k = 1", ConsistencyLevel.SERIAL), rows);
        }
    }

    private void insertData(Cluster cluster, String TABLE) {
        for (int j = 0; j < 1_000; j++)
        {
            cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                           "INSERT INTO " + TABLE + "(k, c, v) VALUES (?, ?, ?);\n" +
                                           "COMMIT TRANSACTION",
                                           ConsistencyLevel.ALL,
                                           j, j, 1
            );
        }
    }

    private String createTable(Cluster cluster) {
        final String TABLE = KEYSPACE + ".test_table";
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'");
        return TABLE;
    }
}