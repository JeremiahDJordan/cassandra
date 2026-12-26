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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.local.CommandStore;
import accord.messages.PreAccept;
import accord.primitives.SaveStatus;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.metrics.AccordReplicaMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.fail;

/**
 * A replica that recovers a transaction can also execute the next one on the key, for its coordinator
 */
@RequiresClusterMetadataService
public class AccordBacklogExecutionTest extends TestBaseImpl
{
    private static final int[] APPLY = { Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id, Verb.ACCORD_INTEROP_APPLY_REQ.id };

    private static Cluster cluster;
    private static int key;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        cluster = init(Cluster.build(4)
                              .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                              .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                .set("paxos_variant", "v2")
                                                .set("accord.recover_txn", "4s")
                                                .set("read_request_timeout", "20s")
                                                .set("write_request_timeout", "20s")
                                                .set("native_transport_timeout", "60s")).start(), 3);
        long firstToken = Long.parseLong(TokenSupplier.evenlyDistributedTokens(4).tokens(1).iterator().next());
        while (Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(key)).getLongValue() > firstToken)
            key++;
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void tearDown()
    {
        resetCluster();
    }

    private static void resetCluster()
    {
        cluster.filters().reset();
        for (int node = 2; node <= 3; node++)
            cluster.get(node).runOnInstance(() -> AccordService.unsafeInstance().node().commandStores().forAllUnsafe(store -> store.unsafeProgressLog().start()));
    }

    @Test
    public void testConditionalUpdateDuringMigration() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.migrated (k int PRIMARY KEY, v int, w int)"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.migrated (k, v, w) VALUES (?, 1, 1)"), ConsistencyLevel.ALL, key);
        cluster.schemaChange(withKeyspace("ALTER TABLE %s.migrated WITH transactional_mode='full'"));
        cluster.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", KEYSPACE, "migrated").asserts().success();
        // node 1 doesn't have the latest value, as after a Paxos commit at QUORUM
        for (int node = 2; node <= 3; node++)
            cluster.get(node).executeInternal(withKeyspace("UPDATE %s.migrated SET v = 2 WHERE k = ?"), key);

        executeWithoutCoordinator("migrated");
        assertResult("migrated", row(2, 2));
    }

    @Test
    public void testConditionalUpdate() throws Throwable
    {
        testLocalExecution("full");
    }

    @Test
    public void testConditionalUpdateWithMixedReads() throws Throwable
    {
        testLocalExecution("mixed_reads");
    }

    private static void testLocalExecution(String mode) throws Throwable
    {
        // node 1 can also recover the second update before it gets to the backlog
        for (int i = 0; i < 5; i++)
        {
            String table = "tbl_" + mode + i;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY, v int, w int) WITH transactional_mode='" + mode + '\''));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (k, v, w) VALUES (?, 1, 1)"), ConsistencyLevel.ALL, key);

            long before = localExecutions();
            executeWithoutCoordinator(table);
            assertResult(table, row(3, 2));
            if (localExecutions() > before)
                return;
            resetCluster();
        }
        fail("Node 1 never executed an update for its coordinator");
    }

    /**
     * Node 4 coordinates two updates and isn't a replica. The replicas don't know that the first one can be applied, the
     * second one waits for it, and then node 4 is gone. Only node 1 recovers transactions, the first one a second before
     * the other.
     */
    private static void executeWithoutCoordinator(String table) throws Throwable
    {
        for (int node = 2; node <= 3; node++)
            cluster.get(node).runOnInstance(() -> AccordService.unsafeInstance().node().commandStores().forAllUnsafe(store -> store.unsafeProgressLog().stop()));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            cluster.filters().verbs(APPLY).from(4).drop();
            cluster.coordinator(4).execute(withKeyspace("INSERT INTO %s." + table + " (k, w) VALUES (?, 2)"), ConsistencyLevel.ANY, key);
            Thread.sleep(1000);

            AtomicReference<String> txnId = new AtomicReference<>();
            cluster.filters().outbound().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).from(4).to(1).messagesMatching((from, to, message) -> {
                txnId.set(cluster.get(1).callOnInstance(() -> ((PreAccept) Instance.deserializeMessage(message).payload).txnId.toString()));
                return false;
            }).drop();
            executor.submit(() -> cluster.coordinator(4).execute(withKeyspace("UPDATE %s." + table + " SET v = 3 WHERE k = ? IF v = 1"), ConsistencyLevel.QUORUM, key));
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> txnId.get() != null && isStable(cluster.get(1), txnId.get()));
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT w FROM %s." + table + " WHERE k = ?"), key), row(1));
            cluster.filters().allVerbs().from(4).drop();
            cluster.filters().allVerbs().to(4).drop();
        }
        finally
        {
            executor.shutdown();
        }
    }

    private static boolean isStable(IInvokableInstance instance, String txnId)
    {
        int[] stores = instance.callOnInstance(() -> {
            CommandStore[] all = AccordService.unsafeInstance().node().commandStores().all();
            int[] ids = new int[all.length];
            for (int i = 0; i < all.length; i++)
                ids[i] = all[i].id();
            return ids;
        });
        for (int store : stores)
        {
            Object[][] rows = instance.executeInternal("SELECT save_status FROM system_accord_debug.txn WHERE command_store_id = " + store + " AND txn_id = '" + txnId + '\'');
            if (rows.length > 0 && rows[0][0] != null)
                return SaveStatus.valueOf((String) rows[0][0]).compareTo(SaveStatus.Stable) >= 0;
        }
        return false;
    }

    // a serial read waits for all earlier transactions of the key
    private static void assertResult(String table, Object[] expected)
    {
        Object[][][] result = new Object[1][][];
        Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
            result[0] = cluster.coordinator(2).execute(withKeyspace("SELECT v, w FROM %s." + table + " WHERE k = ?"), ConsistencyLevel.SERIAL, key);
            return true;
        });
        assertRows(result[0], expected);
    }

    private static long localExecutions()
    {
        return cluster.get(1).callOnInstance(() -> AccordReplicaMetrics.writeMetrics.localExecutions.getCount());
    }
}
