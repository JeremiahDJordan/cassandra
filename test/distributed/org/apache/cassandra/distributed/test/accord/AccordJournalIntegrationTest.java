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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.apache.commons.io.FileUtils;
import org.junit.Assert;
import org.junit.Test;

import accord.local.Command;
import accord.local.CommandStore;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Status;
import accord.primitives.Txn;
import accord.primitives.TxnId;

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
import org.apache.cassandra.distributed.shared.AssertUtils;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.Journal;
import org.apache.cassandra.metrics.AccordReplicaMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.JournalKey;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.journal.AccordJournal;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Shared;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static accord.local.durability.DurabilityService.SyncLocal.Self;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertEquals;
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
    public void restartWithUnfinishedRecordTest() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false"))
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            node.runOnInstance(() -> ((AccordService) AccordService.instance()).journal().unsafeGetJournal().unsafeConsumeBytesForTesting(200, buffer -> buffer.putInt(buffer.position() + Integer.BYTES, 7)));
            insertData(cluster, TABLE);
            Object[][] before = cluster.coordinator(1).execute("SELECT * FROM " + TABLE + " WHERE k = ?;", ConsistencyLevel.SERIAL, 1);

            ClusterUtils.stopUnchecked(node);
            // a killed node hasn't written the stop marker, and not the metadata and the index of its last segment
            for (File file : ClusterUtils.getJournalDirectory(node).tryList())
                if (file.name().equals("stopped") || file.name().endsWith(".meta") || file.name().endsWith(".indx"))
                    file.delete();
            node.config().set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP");
            node.startup();

            Object[][] after = cluster.coordinator(1).execute("SELECT * FROM " + TABLE + " WHERE k = ?;", ConsistencyLevel.SERIAL, 1);
            AssertUtils.assertRows(after, before);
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

    @Test
    public void restartAfterFailedWriteInReplay() throws Throwable
    {
        FailApply.State.afterWrite = false;
        FailApply.State.failures.set(0);
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false")
                                                                       .set("accord.shard_durability_cycle", "1h")
                                                                       .set("accord.journal.failure_policy", "ALLOW_UNSAFE_STARTUP"))
                                           .withInstanceInitializer(FailApply::install)
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            insert(cluster, TABLE, 1, 1);
            restart(node);
            insert(cluster, TABLE, FailApply.KEY, 1);

            stopAndLoseLastWrites(node);
            FailApply.State.enabled = true;
            node.startup();
            assertTrue(FailApply.State.failures.get() > 0);
            assertRows(select(cluster, TABLE, FailApply.KEY));

            // a later sync point and a flush don't make the missing write durable, so the next start tries it again
            node.runOnInstance(() -> syncTable("test_table"));
            FailApply.State.enabled = false;
            restart(node);
            assertRows(select(cluster, TABLE, FailApply.KEY), row(1));
        }
        finally
        {
            FailApply.State.enabled = false;
        }
    }

    @Test(timeout = 300_000)
    public void failedWriteInReplayEndsStart() throws Throwable
    {
        FailApply.State.afterWrite = false;
        FailApply.State.failures.set(0);
        FailApply.State.exits.set(0);
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false")
                                                                       .set("accord.shard_durability_cycle", "1h"))
                                           .withInstanceInitializer(FailApply::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> true);
            final String TABLE = createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            insert(cluster, TABLE, 1, 1);
            restart(node);
            insert(cluster, TABLE, FailApply.KEY, 1);

            stopAndLoseLastWrites(node);
            FailApply.State.enabled = true;
            node.startup();
            assertTrue(FailApply.State.failures.get() > 0);
            assertTrue(FailApply.State.exits.get() > 0);
            Assert.assertFalse(node.logs().grep("Could not apply the write of transaction .* of table").getResult().isEmpty());
        }
        finally
        {
            FailApply.State.enabled = false;
        }
    }

    /**
     * The end of the journal is lost, so it still has the store of the dropped table, and its writes as applied
     */
    @Test
    public void restartAfterCrashWithDroppedTable() throws Throwable
    {
        FailApply.State.exits.set(0);
        try (Cluster cluster = init(Cluster.build(1)
                                           .withoutVNodes()
                                           .withConfig(config -> config.set("accord.catchup_on_start", "false")
                                                                       .set("accord.shard_durability_cycle", "1h")
                                                                       .set("accord.journal.replay_save_point", "NO")
                                                                       .set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP")
                                                                       .set("auto_snapshot", false))
                                           .withInstanceInitializer(FailApply::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> true);
            final String TABLE = createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange("CREATE KEYSPACE dropped WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE dropped.tbl (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'");
            insert(cluster, "dropped.tbl", 1, 1);
            cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                           "INSERT INTO " + TABLE + " (k, c, v) VALUES (1, 1, 1);\n" +
                                           "INSERT INTO dropped.tbl (k, c, v) VALUES (3, 1, 1);\n" +
                                           "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            Path journal = Path.of(node.config().getString("accord.journal_directory"));
            Path crashed = journal.resolveSibling("crashed_journal");
            node.runOnInstance(() -> {
                Util.spinUntilTrue(AccordJournalIntegrationTest::allWritesAreApplied, 60);
                ((AccordService) AccordService.instance()).journal().unsafeGetJournal().fsync();
            });
            FileUtils.copyDirectory(journal.toFile(), crashed.toFile());
            cluster.schemaChange("DROP TABLE dropped.tbl");
            ClusterUtils.stopUnchecked(node);
            FileUtils.deleteDirectory(journal.toFile());
            FileUtils.moveDirectory(crashed.toFile(), journal.toFile());

            node.startup();
            assertEquals(0, FailApply.State.exits.get());
            assertRows(select(cluster, TABLE, 1), row(1));
        }
    }

    private static void syncTable(String table)
    {
        AccordService service = (AccordService) AccordService.instance();
        TableMetadata metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metadata();
        Node node = service.node();
        // one from before would do otherwise
        TxnId minBound = new TxnId(node.epoch(), node.uniqueNow(), Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range, node.id());
        getBlocking(service.sync(null, minBound, Ranges.single(TokenRange.fullRange(metadata.id, metadata.partitioner)), null, null, Self, SyncRemote.Quorum, UnknownReadable, 1L, TimeUnit.MINUTES));
    }

    /**
     * As after a crash: the data that was written since the last start is gone, and so is the save point of the stop
     */
    private static void stopAndLoseLastWrites(IInvokableInstance node)
    {
        String saveDirectory = node.callOnInstance(() -> {
            // an insert can return before it is applied
            Util.spinUntilTrue(AccordJournalIntegrationTest::allWritesAreApplied, 60);
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("test_table");
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            cfs.discardSSTables(Long.MAX_VALUE);
            return ReplayMarkers.saveDirectory().path();
        });
        ClusterUtils.stopUnchecked(node);
        for (File store : new File(saveDirectory).tryList())
        {
            File[] savePoints = store.tryList();
            Arrays.sort(savePoints, Comparator.comparingLong(savePoint -> Long.parseLong(savePoint.name())));
            savePoints[savePoints.length - 1].deleteRecursive();
        }
    }

    private static boolean allWritesAreApplied()
    {
        AccordService service = (AccordService) AccordService.instance();
        for (CommandStore commandStore : service.node().commandStores().all())
        {
            JournalKey min = new JournalKey(TxnId.NONE, JournalKey.Type.COMMAND_DIFF, commandStore.id());
            JournalKey max = new JournalKey(TxnId.MAX.withoutNonIdentityFlags(), JournalKey.Type.COMMAND_DIFF, commandStore.id());
            try (CloseableIterator<Journal.KeyRefs<JournalKey>> keys = service.journal().keyIterator(min, max, true, 0))
            {
                while (keys.hasNext())
                {
                    TxnId txnId = keys.next().key().id;
                    if (!txnId.is(Txn.Kind.Write))
                        continue;

                    Command command = ((AccordCommandStore) commandStore).loadCommand(txnId);
                    if (command == null || !command.hasBeen(Status.Applied))
                        return false;
                }
            }
        }
        return true;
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
            public static final AtomicInteger exits = new AtomicInteger();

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
            // the replay runs before the instance replaces the killer
            new ByteBuddy().rebase(JVMStabilityInspector.Killer.class)
                           .method(named("killCurrentJVM").and(takesArguments(3)))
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
        public static void killCurrentJVM(Throwable t, boolean quiet, boolean callShutDownOnLogger)
        {
            State.exits.incrementAndGet();
            throw new RuntimeException("The JVM exits");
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

    @Test
    public void slowCatchupIsNotRepeated() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withoutVNodes()
                                           .withConfig(c -> {
                                               c.with(GOSSIP).with(NETWORK);
                                               c.set("accord.catchup_on_start", "false");
                                           })
                                           .start()))
        {
            final String TABLE = createTable(cluster);
            insertData(cluster, TABLE);

            IInvokableInstance restartNode = cluster.get(2);
            restartNode.config().set("accord.catchup_on_start", "true");
            restartNode.config().set("accord.catchup_on_start_success_latency", "0s");
            restartNode.config().set("accord.catchup_on_start_on_timeout", "EXIT");
            ClusterUtils.stopUnchecked(restartNode);
            restartNode.startup();

            Assert.assertEquals(1, restartNode.logs().grep("Finished catchup with all quorums").getResult().size());
        }
    }
}
