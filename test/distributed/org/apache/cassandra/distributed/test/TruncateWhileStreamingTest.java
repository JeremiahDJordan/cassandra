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
import java.util.Collection;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.FieldValue;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.streaming.CassandraStreamReceiver;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_WRITE_SURVEY;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

/**
 * Rows from before a TRUNCATE don't come back with data that was streamed while it ran.
 */
public class TruncateWhileStreamingTest extends TestBaseImpl
{
    private static final int ROWS = 100;

    @After
    public void clearHold()
    {
        Hold.received = null;
        Hold.truncation = null;
        Hold.waiting = null;
        Hold.plan = false;
    }

    @Test
    public void testBootstrapStreamedBeforeTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            IInvokableInstance joining = bootstrap(cluster);
            withProperty(TEST_WRITE_SURVEY, true, () -> joining.startup(cluster));
            truncateOnJoining(cluster);
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testBootstrapStreamingDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            IInvokableInstance joining = bootstrap(cluster);
            truncateDuring(() -> truncateOnJoining(cluster), () -> {
                joining.startup(cluster);
                return null;
            });
            // it doesn't join if the bootstrap failed
            awaitRingJoin(cluster.get(1), joining);
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testRebuildStreamingDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            truncateDuring(() -> truncate(cluster), () -> cluster.get(2).nodetoolResult("rebuild")).asserts().success();
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testRebuildStreamingDuringFailedTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            cluster.setUncaughtExceptionsFilter(throwable -> throwable.getMessage() != null && throwable.getMessage().contains("Failed for the test"));
            Hold.truncation = () -> {
                completeStream();
                throw new RuntimeException("Failed for the test");
            };
            truncateDuring(() -> assertThatThrownBy(() -> truncate(cluster)).hasMessageContaining("Truncate failed"),
                           () -> cluster.get(2).nodetoolResult("rebuild")).asserts().failure();
            cluster.get(2).nodetoolResult("rebuild").asserts().success();
        }
    }

    /**
     * The streamed data is complete while the TRUNCATE is still running.
     */
    @Test
    public void testRebuildCompletingDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            Hold.truncation = () -> {
                completeStream();
                assertPending();
            };
            truncateDuring(() -> truncate(cluster), () -> cluster.get(2).nodetoolResult("rebuild")).asserts().success();
            assertNoRows(cluster, "tbl");
        }
    }

    /**
     * The streamed data is complete while one of two truncations has succeeded and the other one is still running.
     */
    @Test
    public void testRebuildCompletingDuringOverlappingTruncates() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            cluster.setUncaughtExceptionsFilter(throwable -> throwable.getMessage() != null && throwable.getMessage().contains("Failed for the test"));
            IInvokableInstance node2 = cluster.get(2);
            CountDownLatch firstEnded = new CountDownLatch(1);
            AtomicReference<CompletableFuture<Void>> second = new AtomicReference<>();
            truncateDuring(() -> {
                Hold.truncation = () -> {
                    Hold.truncation = () -> {
                        assertTrue(Uninterruptibles.awaitUninterruptibly(firstEnded, 30, TimeUnit.SECONDS));
                        completeStream();
                        assertPending();
                        throw new RuntimeException("Failed for the test");
                    };
                    second.set(CompletableFuture.runAsync(() -> truncateLocally(node2)));
                    await().atMost(30, TimeUnit.SECONDS).until(() -> node2.logs().grep("Truncating " + KEYSPACE + ".tbl$").getResult().size() == 2);
                };
                truncateLocally(node2);
                firstEnded.countDown();
                assertThatThrownBy(() -> second.get().get(1, TimeUnit.MINUTES)).hasStackTraceContaining("Failed for the test");
            }, () -> node2.nodetoolResult("rebuild")).asserts().success();
            truncateLocally(cluster.get(1));
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testRebuildStreamingDuringLongTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            cluster.get(2).runOnInstance(() -> DatabaseDescriptor.setTruncateRpcTimeout(1000));
            Hold.truncation = () -> {
                Hold.proceed.countDown();
                awaitOperation();
            };
            truncateDuring(() -> truncate(cluster), () -> cluster.get(2).nodetoolResult("rebuild")).asserts().failure();
            assertNoRows(cluster, "tbl");
        }
    }

    /**
     * The rebuild starts while its node is truncated, and the node it gets the data from is truncated after it.
     */
    @Test
    public void testRebuildStartedDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows())
        {
            Hold.truncation = () -> {
                start(() -> cluster.get(2).nodetoolResult("rebuild"));
                awaitReceived();
            };
            try
            {
                truncateLocally(cluster.get(2));
                Hold.received = null;
            }
            finally
            {
                Hold.proceed.countDown();
            }
            Hold.operation.get(3, TimeUnit.MINUTES).asserts().success();
            truncateLocally(cluster.get(1));
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testDecommissionStreamingDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows(1))
        {
            truncateDuring(() -> truncate(cluster), () -> cluster.get(2).nodetoolResult("decommission", "--force")).asserts().success();
            assertNoRows(cluster, "tbl");
        }
    }

    /**
     * The sender has chosen its data before the TRUNCATE, and connects to the receiver after it.
     */
    @Test
    public void testDecommissionPlannedBeforeTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows(1))
        {
            Hold.plan = true;
            truncateDuring(() -> truncate(cluster), () -> cluster.get(2).nodetoolResult("decommission", "--force")).asserts().failure();
            assertNoRows(cluster, "tbl");
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testBulkLoadStreamingDuringTruncate() throws Exception
    {
        try (Cluster cluster = startWithRows(1))
        {
            assertThatThrownBy(() -> truncateDuring(() -> truncate(cluster), () -> {
                cluster.get(1).runOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                    StorageService.instance.bulkLoad(cfs.getLiveSSTables().iterator().next().descriptor.directory.toString());
                });
                return null;
            })).hasStackTraceContaining("Stream failed");
            assertNoRows(cluster, "tbl");
        }
    }

    @Test
    public void testRepairStreamingDuringTruncate() throws Exception
    {
        try (Cluster cluster = start())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, v int)"));
            assertRepairFailsOnce(cluster, "tbl");
        }
    }

    /**
     * The data repaired into a table with a view goes through the write path.
     */
    @Test
    public void testRepairStreamingToTableWithViewDuringTruncate() throws Exception
    {
        try (Cluster cluster = start())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.tbl WHERE id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, id)"));
            assertRepairFailsOnce(cluster, "tbl", "mv");
        }
    }

    private void assertRepairFailsOnce(Cluster cluster, String... tables) throws Exception
    {
        for (int i = 0; i < ROWS; i++)
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (?, ?)"), i, i);
        cluster.get(1).flush(KEYSPACE);

        truncateDuring(() -> truncate(cluster), () -> cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, "tbl")).asserts().failure();
        assertNoRows(cluster, tables);
        cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, "tbl").asserts().success();
        assertNoRows(cluster, tables);
    }

    private static Cluster start() throws IOException
    {
        return start(2);
    }

    private static Cluster start(int replicationFactor) throws IOException
    {
        return init(Cluster.build(2)
                           .withTokenSupplier(evenlyDistributedTokens(3))
                           .withNodeIdTopology(singleDcNetworkTopology(3, "dc0", "rack0"))
                           .withConfig(config -> config.with(GOSSIP, NETWORK).set("materialized_views_enabled", true)
                                                       .set("write_request_timeout", "10s"))
                           .withInstanceInitializer(BBHelper::install)
                           .start(), replicationFactor);
    }

    private static Cluster startWithRows() throws IOException
    {
        return startWithRows(2);
    }

    private static Cluster startWithRows(int replicationFactor) throws IOException
    {
        Cluster cluster = start(replicationFactor);
        try
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, v int)"));
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (?, ?)"), ConsistencyLevel.ALL, i, i);
            cluster.forEach(instance -> instance.flush(KEYSPACE));
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    private static IInvokableInstance bootstrap(Cluster cluster)
    {
        return cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", true));
    }

    private static void truncate(Cluster cluster)
    {
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
    }

    private static void truncateLocally(IInvokableInstance instance)
    {
        instance.runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").truncateBlocking());
    }

    /**
     * Truncates the table once the node that runs the TRUNCATE sees the joining node.
     */
    private static void truncateOnJoining(Cluster cluster)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> {
            Collection<InetAddressAndPort> joining = StorageService.instance.getTokenMetadata().getBootstrapTokens().valueSet();
            return !joining.isEmpty() && Gossiper.instance.getLiveMembers().containsAll(joining);
        }));
        truncate(cluster);
    }

    /**
     * Truncates the table once the operation has received its data, and before that is added to the table.
     */
    private static NodeToolResult truncateDuring(Runnable truncate, Callable<NodeToolResult> operation) throws Exception
    {
        start(operation);
        try
        {
            awaitReceived();
            truncate.run();
            Hold.received = null;
        }
        finally
        {
            Hold.proceed.countDown();
        }
        return Hold.operation.get(3, TimeUnit.MINUTES);
    }

    private static void start(Callable<NodeToolResult> operation)
    {
        Hold.proceed = new CountDownLatch(1);
        Hold.received = new CountDownLatch(1);
        Hold.operation = CompletableFuture.supplyAsync(() -> {
            try
            {
                return operation.call();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static void awaitReceived()
    {
        assertTrue(Uninterruptibles.awaitUninterruptibly(Hold.received, 3, TimeUnit.MINUTES));
    }

    /**
     * Lets the held operation go on, until it waits for the running truncation.
     */
    private static void completeStream()
    {
        Hold.waiting = new CountDownLatch(1);
        Hold.proceed.countDown();
        assertTrue(Uninterruptibles.awaitUninterruptibly(Hold.waiting, 30, TimeUnit.SECONDS));
    }

    private static void assertPending()
    {
        assertThatThrownBy(() -> Hold.operation.get(2, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
    }

    private static void awaitOperation()
    {
        try
        {
            Hold.operation.get(30, TimeUnit.SECONDS);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    private static void assertNoRows(Cluster cluster, String... tables)
    {
        for (String table : tables)
            cluster.forEach(instance -> assertRows(instance.executeInternal(withKeyspace("SELECT id FROM %s." + table))));
    }

    @Shared
    public static class Hold
    {
        public static volatile CountDownLatch received;
        public static volatile CountDownLatch proceed;
        public static volatile CountDownLatch waiting;
        public static volatile Runnable truncation;
        public static volatile boolean plan;
        public static volatile CompletableFuture<NodeToolResult> operation;
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            new ByteBuddy().rebase(CassandraStreamReceiver.class)
                           .method(named("finished"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            if (nodeNumber != 2)
                return;
            new ByteBuddy().rebase(StreamPlan.class)
                           .method(named("execute"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(ColumnFamilyStore.class)
                           .method(named("discardSSTables").and(takesArguments(long.class)).or(named("awaitTruncation")))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static boolean awaitTruncation(@SuperCall Callable<Boolean> zuper) throws Exception
        {
            if (Hold.waiting != null)
                Hold.waiting.countDown();
            return zuper.call();
        }

        public static StreamResultFuture execute(@SuperCall Callable<StreamResultFuture> zuper) throws Exception
        {
            CountDownLatch received = Hold.received;
            if (received != null && Hold.plan)
            {
                received.countDown();
                Hold.proceed.await();
            }
            return zuper.call();
        }

        public static void discardSSTables(@SuperCall Callable<Void> zuper) throws Exception
        {
            Runnable truncation = Hold.truncation;
            if (truncation != null)
                truncation.run();
            zuper.call();
        }

        public static void finished(@FieldValue("cfs") ColumnFamilyStore cfs, @SuperCall Callable<Void> zuper) throws Exception
        {
            CountDownLatch received = Hold.received;
            if (received != null && cfs.keyspace.getName().equals(KEYSPACE))
            {
                received.countDown();
                Hold.proceed.await();
            }
            zuper.call();
        }
    }
}
