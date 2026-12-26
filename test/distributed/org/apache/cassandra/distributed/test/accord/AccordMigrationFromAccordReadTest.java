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

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import com.google.common.collect.Iterables;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Origin;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.primitives.Ranges;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;
import accord.utils.async.AsyncResults;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.accord.AccordService;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordMigrationFromAccordReadTest extends TestBaseImpl
{
    private static final String CREATE = withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full' AND speculative_retry='ALWAYS'");
    private static final String MIGRATE = withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='off'");
    private static final String SELECT = withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?");

    @Test
    public void testQuorumRead() throws Throwable
    {
        testReadAfterMigrationStarted(ConsistencyLevel.QUORUM, 2);
    }

    @Test
    public void testQuorumReadThroughOtherNode() throws Throwable
    {
        testReadAfterMigrationStarted(ConsistencyLevel.QUORUM, 4);
    }

    @Test
    public void testSerialRead() throws Throwable
    {
        testReadAfterMigrationStarted(ConsistencyLevel.SERIAL, 2);
    }

    /**
     * The coordinator is not a replica, so only the replicas can know that the key has not been migrated
     */
    @Test
    public void testSerialReadThroughOtherNode() throws Throwable
    {
        testReadAfterMigrationStarted(ConsistencyLevel.SERIAL, 4);
    }

    private static void testReadAfterMigrationStarted(ConsistencyLevel consistencyLevel, int coordinator) throws Throwable
    {
        try (Cluster cluster = createCluster("10s"))
        {
            int[] keys = keysOfNode1(3);
            writeAndStartMigration(cluster, keys);
            for (int k : keys)
                assertRows(cluster.coordinator(coordinator).execute(SELECT, consistencyLevel, k), row(k, k));
        }
    }

    @Test
    public void testReadOfSeveralKeys() throws Throwable
    {
        try (Cluster cluster = createCluster("10s"))
        {
            int[] keys = keysOfNode1(3);
            writeAndStartMigration(cluster, keys);
            String select = withKeyspace("SELECT k, v FROM %s.tbl WHERE k IN (?, ?, ?)");
            for (int i = 0; i < 2; i++)
            {
                Object[][] rows = cluster.coordinator(4).execute(select, ConsistencyLevel.QUORUM, keys[0], keys[1], keys[2]);
                assertEquals(3, rows.length);
                for (Object[] row : rows)
                    assertEquals(row[0], row[1]);
                // the first read waited for all keys, so that the next one doesn't need Accord
                cluster.filters().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).drop();
            }
        }
    }

    /**
     * Another repair can finish the migration while a read waits for its key
     */
    @Test
    public void testMigrationFinishesBeforeTransaction() throws Throwable
    {
        testMigrationFinishesDuringRead("syncKeysForMigration");
    }

    @Test
    public void testMigrationFinishesAfterTransaction() throws Throwable
    {
        testMigrationFinishesDuringRead("maxConflict");
    }

    private static void testMigrationFinishesDuringRead(String heldMethod) throws Throwable
    {
        try (Cluster cluster = createCluster("30s"))
        {
            int[] keys = keysOfNode1(3);
            writeAndStartMigration(cluster, keys);
            cluster.get(2).runOnInstance(() -> HoldKeyMigration.method = heldMethod);

            // node 2 coordinates the first two reads, and is a replica of the third
            ExecutorService executor = Executors.newFixedThreadPool(keys.length);
            try
            {
                List<Future<Object[][]>> reads = new ArrayList<>();
                for (int i = 0; i < keys.length; i++)
                {
                    int k = keys[i];
                    int coordinator = i == 2 ? 4 : 2;
                    ConsistencyLevel consistencyLevel = i == 0 ? ConsistencyLevel.QUORUM : ConsistencyLevel.SERIAL;
                    int held = cluster.get(2).callOnInstance(() -> HoldKeyMigration.held.get());
                    reads.add(executor.submit(() -> cluster.coordinator(coordinator).execute(SELECT, consistencyLevel, k)));
                    Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(2).callOnInstance(() -> HoldKeyMigration.held.get()) > held);
                }

                // together the ranges of these nodes are all ranges
                for (int node : new int[]{ 1, 3 })
                    cluster.get(node).nodetoolResult("consensus_admin", "finish-migration", KEYSPACE).asserts().success();
                Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(2).callOnInstance(() -> !Schema.instance.getTableMetadata(KEYSPACE, "tbl").params.transactionalMigrationFrom.isMigrating()));

                cluster.get(2).runOnInstance(HoldKeyMigration::release);
                for (int i = 0; i < keys.length; i++)
                    assertRows(reads.get(i).get(1, TimeUnit.MINUTES), row(keys[i], keys[i]));
            }
            finally
            {
                executor.shutdownNow();
            }
        }
    }

    /**
     * The clock of the coordinator is behind that of the node that wrote the key through Accord
     */
    @Test
    public void testConditionalUpdateIsNewerThanAccordWrites() throws Throwable
    {
        try (Cluster cluster = createCluster("10s"))
        {
            cluster.get(1).runOnInstance(() -> ((AccordService) AccordService.instance()).node().uniqueNow(TimeUnit.MILLISECONDS.toMicros(currentTimeMillis()) + TimeUnit.MINUTES.toMicros(10)));
            int k = keysOfNode1(1)[0];
            writeAndStartMigration(cluster, new int[]{ k });
            // both replicas have waited for the key before the update
            for (int node = 2; node <= 3; node++)
                assertRows(cluster.coordinator(node).execute(SELECT, ConsistencyLevel.QUORUM, k), row(k, k));

            assertRows(cluster.coordinator(4).execute(withKeyspace("UPDATE %s.tbl SET v = ? WHERE k = ? IF v = ?"), ConsistencyLevel.QUORUM, k + 1, k, k), row(true));
            assertRows(cluster.coordinator(4).execute(SELECT, ConsistencyLevel.SERIAL, k), row(k, k + 1));
            assertRows(cluster.coordinator(4).execute(SELECT, ConsistencyLevel.QUORUM, k), row(k, k + 1));
        }
    }

    /**
     * A replica that is starting refuses to prepare as long as its Accord can't migrate the key
     */
    @Test
    public void testConditionalUpdateDuringRestart() throws Throwable
    {
        try (Cluster cluster = createCluster("10s"))
        {
            int k = keysOfNode1(1)[0];
            cluster.schemaChange(CREATE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, k);
            cluster.schemaChange(MIGRATE);

            IInvokableInstance starting = cluster.get(2);
            long mark = starting.logs().mark();
            starting.shutdown().get();
            AtomicInteger refused = new AtomicInteger();
            cluster.filters().verbs(Verb.FAILURE_RSP.id).from(2).to(4).messagesMatching((from, to, message) -> {
                refused.incrementAndGet();
                return false;
            }).drop();
            // Accord doesn't start before it has the topologies
            IMessageFilters.Filter topologies = cluster.filters().verbs(Verb.ACCORD_FETCH_TOPOLOGY_REQ.id).from(2).drop();
            CompletableFuture<Void> start = CompletableFuture.runAsync(starting::startup);
            ClusterUtils.awaitRingStatus(cluster.get(4), starting, "Up");

            assertRows(cluster.coordinator(4).execute(withKeyspace("UPDATE %s.tbl SET v = ? WHERE k = ? IF v = ?"), ConsistencyLevel.QUORUM, k + 1, k, k), row(true));
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> refused.get() > 0);
            assertThat(starting.logs().grep(mark, "Failed to migrate the key").getResult()).isEmpty();

            topologies.off();
            start.get(3, TimeUnit.MINUTES);
            assertRows(cluster.coordinator(2).execute(SELECT, ConsistencyLevel.SERIAL, k), row(k, k + 1));
        }
    }

    /**
     * The replicas can't finish the wait for the keys, which must not take the threads that ordinary writes need
     */
    @Test
    public void testWaitingReadsDontHoldUpWrites() throws Throwable
    {
        try (Cluster cluster = createCluster("3s"))
        {
            cluster.schemaChange(CREATE);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.other (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(MIGRATE);
            cluster.filters().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).drop();

            int[] keys = keysOfNode1(8);
            ExecutorService reads = Executors.newFixedThreadPool(keys.length);
            try
            {
                for (int k : keys)
                    reads.submit(() -> cluster.coordinator(4).execute(SELECT, ConsistencyLevel.SERIAL, k));
                TimeUnit.SECONDS.sleep(1);
                for (int k : keys)
                    cluster.coordinator(4).execute(withKeyspace("INSERT INTO %s.other (k, v) VALUES (?, 1)"), ConsistencyLevel.ALL, k);
            }
            finally
            {
                reads.shutdown();
                reads.awaitTermination(1, TimeUnit.MINUTES);
            }
        }
    }

    private static Cluster createCluster(String writeTimeout) throws Throwable
    {
        return init(Cluster.build(4)
                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                           .withInstanceInitializer(HoldKeyMigration::install)
                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                             .set("paxos_variant", "v2")
                                             .set("concurrent_writes", 2)
                                             .set("write_request_timeout", writeTimeout)
                                             .set("read_request_timeout", "30s")
                                             // the replicas fetch the write that they missed only after the read has started
                                             .set("accord.fetch_txn", "4s")
                                             .set("accord.expire_txn", "10s")
                                             .set("native_transport_timeout", "60s")).start(), 3);
    }

    /**
     * Accord has acknowledged a write to each key, but only applied it on node 1. The quorum of the following reads is
     * nodes 2 and 3.
     */
    private static void writeAndStartMigration(Cluster cluster, int[] keys)
    {
        cluster.schemaChange(CREATE);
        String insert = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)");
        for (int k : keys)
        {
            // an earlier write, which all replicas apply
            cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM, k, -1);
            for (int node = 1; node <= 3; node++)
            {
                IInvokableInstance replica = cluster.get(node);
                Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> replica.executeInternal(SELECT, k).length == 1);
            }
        }
        // nodes 2 and 3 don't learn of the next write
        IMessageFilters.Filter to = cluster.filters().verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id, Verb.ACCORD_INTEROP_APPLY_REQ.id).to(2, 3).drop();
        for (int k : keys)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM, k, k);
        cluster.schemaChange(MIGRATE);
        cluster.filters().verbs(Verb.READ_REQ.id, Verb.PAXOS2_PREPARE_REQ.id).from(2, 3, 4).to(1).drop();
        to.off();
    }

    // their replicas are nodes 1 to 3
    private static int[] keysOfNode1(int count)
    {
        long token = Long.parseLong(Iterables.getOnlyElement(TokenSupplier.evenlyDistributedTokens(4).tokens(1)));
        return IntStream.iterate(0, k -> k + 1)
                        .filter(k -> Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue() < token)
                        .limit(count)
                        .toArray();
    }

    /**
     * Holds up one step of the wait for a key on node 2
     */
    public static class HoldKeyMigration
    {
        static final AsyncResults.SettableResult<Void> release = new AsyncResults.SettableResult<>();
        static final AtomicInteger held = new AtomicInteger();
        static volatile String method;

        static void install(ClassLoader classLoader, int node)
        {
            if (node != 2)
                return;
            new ByteBuddy().rebase(AccordService.class)
                           .method(named("syncKeysForMigration").or(named("maxConflict").and(takesArguments(Ranges.class))))
                           .intercept(MethodDelegation.withDefaultConfiguration().filter(named("hold")).to(HoldKeyMigration.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        static void release()
        {
            method = null;
            release.trySuccess(null);
        }

        @SuppressWarnings("unused")
        public static AsyncChain<?> hold(@Origin Method origin, @SuperCall Callable<AsyncChain<?>> zuper) throws Exception
        {
            if (!origin.getName().equals(method))
                return zuper.call();

            held.incrementAndGet();
            return release.chain().flatMap(ignore -> {
                try
                {
                    return zuper.call();
                }
                catch (Exception e)
                {
                    return AsyncChains.failure(e);
                }
            });
        }
    }
}
