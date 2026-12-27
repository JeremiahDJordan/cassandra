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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.service.StorageService;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SecondaryIndexFlushTest extends TestBaseImpl
{
    /**
     * A node that stops before the table of an index is flushed has the index entries after its restart.
     */
    @Test
    public void testRestartAfterIndexTableWasNotFlushed() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(IndexFlushFailure::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ConsistencyLevel.ALL);

            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(IndexFlushFailure.MESSAGE));
            cluster.get(1).runOnInstance(() -> IndexFlushFailure.enabled = true);
            cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl").asserts().failure();

            stopUnchecked(cluster.get(1));
            cluster.get(1).startup();

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.tbl WHERE v = 10"), ConsistencyLevel.ALL),
                       row(1));
        }
    }

    @Test
    public void testCommitLogIsSyncedIfIndexTableIsFlushedAlone() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.set("commit_failure_policy", "ignore"))
                                           .withInstanceInitializer(CommitLogSyncFailure::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ConsistencyLevel.ALL);

            cluster.get(1).runOnInstance(() -> CommitLogSyncFailure.enabled = true);
            cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").indexManager.flushAllIndexesBlocking());
            assertTrue(cluster.get(1).callOnInstance(() -> CommitLogSyncFailure.failed));
        }
    }

    /**
     * The first flush of an ALTER TABLE that includes the table of an index fails.
     */
    @Test
    public void testRestartAfterFailedFlushInAlterTable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(IndexFlushFailure::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ConsistencyLevel.ALL);

            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(IndexFlushFailure.MESSAGE));
            cluster.get(1).runOnInstance(() -> IndexFlushFailure.enabled = true);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD c int"));
            Awaitility.await().dontCatchUncaughtExceptions().atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.get(1).callOnInstance(() -> !IndexFlushFailure.enabled));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (2, 20)"), ConsistencyLevel.ALL);
            cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl").asserts().success();

            stopUnchecked(cluster.get(1));
            cluster.get(1).startup();

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.tbl WHERE v = 10"), ConsistencyLevel.ALL),
                       row(1));
        }
    }

    @Test
    public void testFlushWithFailedCommitLogSync() throws Throwable
    {
        for (String policy : new String[]{ "ignore", "stop_commit" })
        {
            try (Cluster cluster = init(Cluster.build(1)
                                               .withConfig(c -> c.set("commit_failure_policy", policy)
                                                                 .set("disk_failure_policy", "stop"))
                                               .withInstanceInitializer(CommitLogSyncFailure::install)
                                               .start()))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
                cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ConsistencyLevel.ALL);

                cluster.get(1).runOnInstance(() -> CommitLogSyncFailure.enabled = true);
                cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl").asserts().success();
                assertTrue(cluster.get(1).callOnInstance(() -> CommitLogSyncFailure.failed));
                assertFalse(cluster.get(1).isShutdown());
                boolean isLogRunning = policy.equals("ignore");
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> cluster.get(1).callOnInstance(() -> CommitLogSyncFailure.logThread.isAlive()) == isLogRunning);
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.tbl WHERE v = 10"), ConsistencyLevel.ALL),
                           row(1));

                cluster.get(1).runOnInstance(() -> CommitLogSyncFailure.enabled = false);
                cluster.get(1).nodetoolResult("drain").asserts().success();
            }
        }
    }

    /**
     * The stop policy can't stop gossip on a node that isn't in the normal state, but has to stop the commit log.
     */
    @Test
    public void testFlushWithFailedCommitLogSyncIfGossipCantBeStopped() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("commit_failure_policy", "stop")
                                                             .set("commitlog_sync_period_in_ms", 600000)
                                                             .set("disk_failure_policy", "stop"))
                                           .withInstanceInitializer(CommitLogSyncFailure::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ConsistencyLevel.ALL);

            cluster.get(1).runOnInstance(() -> {
                StorageService.instance.markDecommissionFailed();
                CommitLogSyncFailure.isLogThreadFailing = CommitLogSyncFailure.enabled = true;
            });
            cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl").asserts().success();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> !cluster.get(1).callOnInstance(() -> CommitLogSyncFailure.logThread.isAlive()));
        }
    }

    @Test
    public void testWritesAreRefusedAfterFailedCommitLogSync() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.set("commit_failure_policy", "fail_writes")
                                                             .set("commitlog_sync_period_in_ms", 600000)
                                                             .set("disk_failure_policy", "ignore"))
                                           .withInstanceInitializer(CommitLogSyncFailure::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> FSWriteError.class.getName().equals(t.getClass().getName()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            String insert = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 10)");
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, 1);

            cluster.get(1).runOnInstance(() -> CommitLogSyncFailure.isLogThreadFailing = CommitLogSyncFailure.enabled = true);
            cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl").asserts().success();
            // longer than the interval at which the commit log updates its headers without a sync
            for (int i = 0; i < 10; i++)
            {
                assertThatThrownBy(() -> cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, 2)).isNotNull();
                TimeUnit.MILLISECONDS.sleep(100);
            }

            cluster.get(1).runOnInstance(() -> CommitLogSyncFailure.isLogThreadFailing = CommitLogSyncFailure.enabled = false);
            // long before the next periodic sync
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .untilAsserted(() -> cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, 3));
        }
    }

    /**
     * Fails the syncs of memtable flushes, and those of the commit log's own thread if it is told to.
     */
    public static class CommitLogSyncFailure
    {
        static volatile boolean enabled;
        static volatile boolean failed;
        static volatile Thread logThread;
        static volatile boolean isLogThreadFailing;

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(CommitLog.class)
                           .method(named("sync").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(CommitLogSyncFailure.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void sync(boolean flush, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (Thread.currentThread().getName().contains("COMMIT-LOG"))
                logThread = Thread.currentThread();
            if (enabled && flush && (isLogThreadFailing || Thread.currentThread().getName().contains("MemtableFlushWriter")))
            {
                failed = true;
                throw new FSWriteError(new IOException("Failing the sync of the commit log"));
            }
            zuper.call();
        }
    }

    /**
     * Fails the next flush of the table of an index.
     */
    public static class IndexFlushFailure
    {
        static final String MESSAGE = "Failing the flush of an index table";
        static volatile boolean enabled;

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(Flushing.class)
                           .method(named("flushRunnables").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(IndexFlushFailure.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static List<Flushing.FlushRunnable> flushRunnables(ColumnFamilyStore cfs,
                                                                  Memtable memtable,
                                                                  LifecycleTransaction txn,
                                                                  @SuperCall Callable<List<Flushing.FlushRunnable>> zuper) throws Exception
        {
            if (enabled && cfs.isIndex())
            {
                enabled = false;
                throw new RuntimeException(MESSAGE);
            }
            return zuper.call();
        }
    }
}
