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

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertTrue;

public class SnapshotFlushTest extends TestBaseImpl
{
    /**
     * The row is in a memtable that is being flushed, and the current memtable is clean.
     */
    @Test
    public void testSnapshotHasRowsOfRunningFlush() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withDataDirCount(1)
                                           .withInstanceInitializer((cl, node) -> BBHelper.install(cl))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id) VALUES (1)"));

            CompletableFuture<NodeToolResult> flush = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("flush", KEYSPACE, "tbl"));
            try
            {
                assertTrue(Flush.written.await(1, TimeUnit.MINUTES));
                CompletableFuture<NodeToolResult> snapshot = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("snapshot", "-t", "snap", "-cf", "tbl", KEYSPACE));
                try
                {
                    snapshot.get(5, TimeUnit.SECONDS);
                }
                catch (TimeoutException e)
                {
                    // it waits for the flush
                }
                Flush.proceed.countDown();
                snapshot.get(1, TimeUnit.MINUTES).asserts().success();
            }
            finally
            {
                Flush.proceed.countDown();
            }
            flush.get(1, TimeUnit.MINUTES).asserts().success();
            assertSnapshotHasRow(cluster);
        }
    }

    @Test
    public void testSnapshotAfterDrain() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withDataDirCount(1)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id) VALUES (1)"));

            cluster.get(1).nodetoolResult("drain").asserts().success();
            cluster.get(1).nodetoolResult("snapshot", "-t", "snap", "-cf", "tbl", KEYSPACE).asserts().success();

            cluster.get(1).shutdown().get(1, TimeUnit.MINUTES);
            cluster.get(1).startup();
            assertSnapshotHasRow(cluster);
        }
    }

    private static void assertSnapshotHasRow(Cluster cluster)
    {
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT id FROM %s.tbl")));
        cluster.get(1).nodetoolResult("import", "--copy-data", KEYSPACE, "tbl", snapshotDirectory(cluster)).asserts().success();
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT id FROM %s.tbl")), row(1));
    }

    private static String snapshotDirectory(Cluster cluster)
    {
        File keyspace = new File(((String[]) cluster.get(1).config().get("data_file_directories"))[0], KEYSPACE);
        File table = keyspace.tryList((dir, name) -> name.startsWith("tbl-"))[0];
        return new File(table, "snapshots/snap").absolutePath();
    }

    @Shared
    public static class Flush
    {
        public static final CountDownLatch written = new CountDownLatch(1);
        public static final CountDownLatch proceed = new CountDownLatch(1);
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl)
        {
            new ByteBuddy().rebase(Tracker.class)
                           .method(named("replaceFlushed"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void replaceFlushed(@Argument(0) Memtable memtable, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (memtable.metadata().name.equals("tbl"))
            {
                Flush.written.countDown();
                Flush.proceed.await();
            }
            zuper.call();
        }
    }
}
