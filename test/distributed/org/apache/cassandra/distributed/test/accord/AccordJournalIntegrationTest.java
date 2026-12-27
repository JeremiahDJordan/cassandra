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

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.AssertUtils;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.Journal;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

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