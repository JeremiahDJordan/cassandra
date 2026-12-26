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

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.local.CommandStore;
import accord.local.Node;
import accord.messages.AbstractRequest;
import accord.messages.Commit;
import accord.messages.Request;
import accord.primitives.SaveStatus;
import accord.topology.ActiveEpoch;
import accord.topology.ActiveEpochs;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.interop.AccordInteropReadRepair;
import org.apache.cassandra.service.accord.interop.AccordInteropStableThenRead;
import org.apache.cassandra.utils.AssertionUtils;

import static net.bytebuddy.matcher.ElementMatchers.isPublic;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArgument;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Recovery of transactions whose reads Cassandra executes itself
 */
@RequiresClusterMetadataService
public class AccordInteropRecoveryTest extends TestBaseImpl
{
    private static Cluster cluster;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        // without the dynamic snitch node 1 always reads from node 2 besides itself, and not from node 3, which doesn't get the request
        cluster = init(Cluster.build(3)
                              .withInstanceInitializer(Hold::install)
                              .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                .set("dynamic_snitch", false)
                                                .set("paxos_variant", "v2")
                                                .set("accord.recover_txn", "2s")
                                                .set("accord.expire_txn", "20s")
                                                .set("read_request_timeout", "30s")
                                                .set("write_request_timeout", "30s")
                                                .set("native_transport_timeout", "60s")).start(), 3);
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testReadRepair() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.repaired (k int PRIMARY KEY, v int) WITH transactional_mode='mixed_reads'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.repaired (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        // only node 1 has this one, so the read has to repair it
        cluster.get(1).executeInternal(withKeyspace("UPDATE %s.repaired SET v = 2 WHERE k = 1"));
        testRecovery(withKeyspace("SELECT v FROM %s.repaired WHERE k = 1"), row(2));
        testLaterWrite("repaired");
    }

    @Test
    public void testConditionalUpdateDuringMigration() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.migrated (k int PRIMARY KEY, v int)"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.migrated (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        cluster.schemaChange(withKeyspace("ALTER TABLE %s.migrated WITH transactional_mode='full'"));
        cluster.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", KEYSPACE, "migrated").asserts().success();
        // migrates the key
        cluster.coordinator(1).execute(withKeyspace("UPDATE %s.migrated SET v = 2 WHERE k = 1 IF v = 1"), ConsistencyLevel.QUORUM);
        testRecovery(withKeyspace("UPDATE %s.migrated SET v = 3 WHERE k = 1 IF v = 2"), row(true));
        awaitValue("migrated", 3);
        testLaterWrite("migrated");
    }

    /**
     * Node 1 coordinates and is slow to commit itself. Node 2 has the commit, node 3 doesn't, and node 3 recovers the
     * transaction with the help of node 1.
     */
    private static void testRecovery(String request, Object[] expected) throws Throwable
    {
        awaitEpochReady();
        cluster.filters().allVerbs().messagesMatching((from, to, message) -> from + to == 5 && Verb.fromId(message.verb()).name().startsWith("ACCORD")).drop();
        // only node 3 recovers
        cluster.filters().verbs(Verb.ACCORD_BEGIN_RECOVER_REQ.id, Verb.ACCORD_CHECK_STATUS_REQ.id, Verb.ACCORD_AWAIT_REQ.id, Verb.ACCORD_FETCH_DATA_REQ.id).from(1, 2).drop();
        cluster.filters().verbs(Verb.ACCORD_COMMIT_REQ.id, Verb.ACCORD_INTEROP_STABLE_THEN_READ_REQ.id).from(1).to(3).drop();
        // the recovery must not finish before the client has its result
        cluster.filters().verbs(Verb.ACCORD_COMMIT_REQ.id, Verb.ACCORD_STABLE_THEN_READ_REQ.id, Verb.ACCORD_INTEROP_STABLE_THEN_READ_REQ.id).from(3).to(1).drop();
        cluster.get(1).runOnInstance(() -> Hold.isEnabled = true);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<Object[][]> result = executor.submit(() -> cluster.coordinator(1).execute(request, ConsistencyLevel.QUORUM));
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> cluster.get(1).callOnInstance(() -> Hold.txnId) != null);
            String txnId = cluster.get(1).callOnInstance(() -> Hold.txnId);
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> status(cluster.get(2), txnId).compareTo(SaveStatus.Stable) >= 0);
            // the recovery either invalidates the transaction or proposes it on the slow path
            for (int node : new int[]{ 1, 3 })
                Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> status(cluster.get(node), txnId).compareTo(SaveStatus.AcceptedSlow) >= 0);
            for (int node = 1; node <= 3; node++)
                assertNotEquals("node " + node, SaveStatus.Invalidated, status(cluster.get(node), txnId));
            cluster.get(1).runOnInstance(Hold::release);
            assertResultOrTimeout(result, expected);
        }
        finally
        {
            cluster.get(1).runOnInstance(Hold::release);
            cluster.filters().reset();
            executor.shutdownNow();
        }
    }

    // the write of the coordinator doesn't count for the consistency level on replicas that have promised the recovery
    private static void assertResultOrTimeout(Future<Object[][]> result, Object[] expected) throws Exception
    {
        try
        {
            assertRows(result.get(60, TimeUnit.SECONDS), expected);
        }
        catch (ExecutionException e)
        {
            assertTrue(e.toString(), AssertionUtils.isInstanceof(RequestTimeoutException.class).matches(e.getCause()));
        }
    }

    // a replica that never finishes the transaction doesn't apply later ones
    private static void testLaterWrite(String table)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (1, 9)"), ConsistencyLevel.QUORUM);
        awaitValue(table, 9);
    }

    private static void awaitValue(String table, int v)
    {
        for (int node = 1; node <= 3; node++)
        {
            IInvokableInstance instance = cluster.get(node);
            Awaitility.await().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> assertArrayEquals(new Object[][]{ row(v) }, instance.executeInternal(withKeyspace("SELECT v FROM %s." + table + " WHERE k = 1"))));
        }
    }

    private static SaveStatus status(IInvokableInstance instance, String txnId)
    {
        String stores = instance.callOnInstance(() -> {
            StringBuilder ids = new StringBuilder();
            for (CommandStore store : AccordService.unsafeInstance().node().commandStores().all())
                ids.append(store.id()).append(' ');
            return ids.toString();
        });
        for (String store : stores.trim().split(" "))
        {
            Object[][] rows = instance.executeInternal("SELECT save_status FROM system_accord_debug.txn WHERE command_store_id = " + store + " AND txn_id = '" + txnId + '\'');
            if (rows.length > 0 && rows[0][0] != null)
                return SaveStatus.valueOf((String) rows[0][0]);
        }
        return SaveStatus.NotDefined;
    }

    // a transaction doesn't use the fast path of its coordinator in an epoch that a quorum isn't ready for
    private static void awaitEpochReady()
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> {
            ActiveEpochs active = AccordService.unsafeInstance().node().topology().active();
            ActiveEpoch current = active.getKnown(active.epoch());
            return current.quorumReady().containsAll(current.all().ranges());
        }));
    }

    /**
     * Holds up the commit of node 1 to itself, and its read repairs
     */
    public static class Hold
    {
        static volatile boolean isEnabled;
        static volatile String txnId;
        static final List<Callable<?>> held = new CopyOnWriteArrayList<>();

        static void install(ClassLoader classLoader, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(Node.class)
                           .method(named("send").and(isPublic()).and(takesArgument(0, Node.Id.class)))
                           .intercept(MethodDelegation.withDefaultConfiguration().filter(named("send")).to(Hold.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        static void release()
        {
            isEnabled = false;
            txnId = null;
            try
            {
                for (Callable<?> send : held)
                {
                    held.remove(send);
                    send.call();
                }
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        @SuppressWarnings("unused")
        @RuntimeType
        public static Object send(@Argument(0) Node.Id to, @Argument(1) Request request, @SuperCall Callable<?> zuper) throws Exception
        {
            if (isEnabled && isHeld(to, request))
            {
                held.add(zuper);
                txnId = ((AbstractRequest<?, ?>) request).txnId.toString();
                return null;
            }
            return zuper.call();
        }

        private static boolean isHeld(Node.Id to, Request request)
        {
            if (request instanceof AccordInteropReadRepair)
                return true;

            return to.id == 1 && (request instanceof AccordInteropStableThenRead
                                  || request instanceof Commit && ((Commit) request).kind.saveStatus == SaveStatus.Stable);
        }
    }
}
