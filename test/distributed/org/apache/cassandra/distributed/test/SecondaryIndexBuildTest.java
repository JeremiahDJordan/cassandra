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

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.FieldValue;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.internal.CollatedViewIndexBuilder;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;

/**
 * A node on which a flush fails during the build of an index has the index entries after its restart.
 */
public class SecondaryIndexBuildTest extends TestBaseImpl
{
    @Test
    public void testFailedFlushDuringInitialBuild() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(FailedFlushDuringBuild::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> true); // the failed flush and build
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"));
            cluster.get(1).flush(KEYSPACE);

            cluster.get(1).runOnInstance(() -> FailedFlushDuringBuild.enabled = true);
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));

            restartAndQuery(cluster.get(1));
        }
    }

    @Test
    public void testFailedFlushDuringBuildForStreamedSSTable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK))
                                           .withInstanceInitializer(FailedFlushDuringBuild::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> true); // the failed flush, build and repair
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"));
            cluster.get(1).flush(KEYSPACE);

            cluster.get(2).runOnInstance(() -> FailedFlushDuringBuild.enabled = true);
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "tbl");

            restartAndQuery(cluster.get(2));
        }
    }

    private static void restartAndQuery(IInvokableInstance node)
    {
        Awaitility.await().dontCatchUncaughtExceptions().atMost(1, TimeUnit.MINUTES)
                  .until(() -> node.callOnInstance(() -> !FailedFlushDuringBuild.enabled
                                                         && !Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").indexManager.isIndexBuilding("tbl_v_idx")));
        stopUnchecked(node);
        node.startup();
        Awaitility.await().dontCatchUncaughtExceptions().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE v = 10")), row(1)));
    }

    /**
     * Requests a flush of the base table when a build has written its entries, and fails the flush of the index table.
     */
    public static class FailedFlushDuringBuild
    {
        static final String MESSAGE = "Failing the flush of an index table";
        static volatile boolean enabled;
        static volatile boolean failing;

        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(CollatedViewIndexBuilder.class)
                           .method(named("build"))
                           .intercept(MethodDelegation.to(FailedFlushDuringBuild.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Flushing.class)
                           .method(named("flushRunnables").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(FailedFlushDuringBuild.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void build(@FieldValue("cfs") ColumnFamilyStore cfs, @SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            if (!enabled)
                return;

            failing = true;
            // keeps the flush waiting until the build has ended
            OpOrder.Group group = Keyspace.writeOrder.start();
            cfs.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            new Thread(() -> {
                Uninterruptibles.sleepUninterruptibly(2, TimeUnit.SECONDS);
                group.close();
            }).start();
        }

        @SuppressWarnings("unused")
        public static List<Flushing.FlushRunnable> flushRunnables(ColumnFamilyStore cfs,
                                                                  Memtable memtable,
                                                                  LifecycleTransaction txn,
                                                                  @SuperCall Callable<List<Flushing.FlushRunnable>> zuper) throws Exception
        {
            if (failing && cfs.isIndex())
            {
                failing = false;
                enabled = false;
                throw new RuntimeException(MESSAGE);
            }
            return zuper.call();
        }
    }
}
