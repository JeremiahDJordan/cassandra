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

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.interop.AccordInteropExecution;
import org.apache.cassandra.service.accord.txn.TxnUpdate;
import org.apache.cassandra.service.accord.txn.TxnWrite;
import org.apache.cassandra.service.consensus.migration.TableMigrationHistory;
import org.apache.cassandra.service.consensus.migration.UnknownMigrationStateException;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.returns;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Accord rejects a transaction whose table migrates in the epoch that the transaction executes in
 */
@RequiresClusterMetadataService
public class AccordRejectedTransactionTest extends TestBaseImpl
{
    private static final String INSERT = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1) IF NOT EXISTS");
    private static final String SELECT = withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 1");

    /**
     * Node 2 sends the requests to Accord, as it doesn't know that the table migrates. The conditional ones are executed on
     * Paxos afterwards.
     */
    @Test
    public void testRejectedTransactionIsNotApplied() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            Object[][] applied = { row(true) };
            Object[][] error = null;
            testRejected(cluster, INSERT, applied);
            testRejected(cluster, withKeyspace("UPDATE %s.tbl SET v = 1 WHERE k = 1 IF v = null"), applied);
            testRejected(cluster, withKeyspace("BEGIN TRANSACTION LET r = (SELECT v FROM %s.tbl WHERE k = 1); IF r IS NULL THEN INSERT INTO %<s.tbl (k, v) VALUES (1, 1); END IF COMMIT TRANSACTION"), error);
            testRejected(cluster, withKeyspace("BEGIN TRANSACTION SELECT v FROM %s.tbl WHERE k = 1; INSERT INTO %<s.tbl (k, v) VALUES (1, 1); COMMIT TRANSACTION"), error);
        }
    }

    private static void testRejected(Cluster cluster, String request, Object[][] expected)
    {
        createTable(cluster, "full");
        // any message can tell node 2 of the new epoch
        AtomicBoolean isSent = new AtomicBoolean();
        IMessageFilters.Filter filter = cluster.filters().allVerbs().from(1, 3).to(2).messagesMatching((from, to, message) -> !isSent.get()).drop();
        alterTable(cluster, "transactional_mode = 'off'");
        // the transaction executes in the new epoch if the replicas know it
        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        for (int node : new int[]{ 1, 3 })
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(node).callOnInstance(() -> AccordService.instance().topology().epoch()) >= epoch);
        IMessageFilters.Filter sent = cluster.filters().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).from(2).messagesMatching((from, to, message) -> {
            isSent.set(true);
            return false;
        }).drop();
        if (expected != null)
            assertRows(cluster.coordinator(2).execute(request, ConsistencyLevel.QUORUM), expected);
        else
            Assertions.assertThatThrownBy(() -> cluster.coordinator(2).execute(request, ConsistencyLevel.QUORUM))
                      .hasMessageContaining("Transaction Statement is unsupported when migrating");
        assertTrue(isSent.get());
        filter.off();
        sent.off();
        assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), expected == null ? new Object[0][] : new Object[][]{ row(1, 1) });
        dropTable(cluster);
    }

    /**
     * The table is altered after a transaction has been agreed, and before node 2 executes it
     */
    @Test
    public void testTransactionBeforeMigrationIsApplied() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            createTable(cluster, "full");
            testAlteredDuringExecution(cluster, "apply", "ADD x int");
            dropTable(cluster);

            createTable(cluster, "full");
            testAlteredDuringExecution(cluster, "apply", "WITH transactional_mode = 'off'");
            dropTable(cluster);
        }
    }

    private static void testAlteredDuringExecution(Cluster cluster, String held, String... alter) throws Throwable
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            cluster.get(2).runOnInstance(() -> Hold.method = held);
            Future<Object[][]> result = executor.submit(() -> cluster.coordinator(2).execute(INSERT, ConsistencyLevel.QUORUM));
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(2).callOnInstance(() -> Hold.isHeld));
            for (String change : alter)
                cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.tbl " + change), ConsistencyLevel.ONE);
            awaitMetadata(cluster);
            cluster.get(2).runOnInstance(Hold::release);

            assertRows(result.get(1, TimeUnit.MINUTES), row(true));
            assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(1, 1));
        }
        finally
        {
            cluster.get(2).runOnInstance(Hold::release);
            executor.shutdownNow();
        }
    }

    /**
     * Accord may read the table while it migrates, as its data has been repaired. The migration is reversed before the read,
     * which must still find the row.
     */
    @Test
    public void testReversedBeforeRead() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            createTable(cluster, "off");
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 7)"), ConsistencyLevel.ALL);
            alterTable(cluster, "transactional_mode = 'full'");
            cluster.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", KEYSPACE, "tbl").asserts().success();

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try
            {
                cluster.get(2).runOnInstance(() -> Hold.method = "start");
                Future<Object[][]> result = executor.submit(() -> cluster.coordinator(2).execute(INSERT, ConsistencyLevel.QUORUM));
                Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(2).callOnInstance(() -> Hold.isHeld));
                alterTable(cluster, "transactional_mode = 'off'");
                awaitMetadata(cluster);
                cluster.get(2).runOnInstance(Hold::release);
                assertRows(result.get(1, TimeUnit.MINUTES), row(false, 1, 7));
                assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(1, 7));
            }
            finally
            {
                cluster.get(2).runOnInstance(Hold::release);
                executor.shutdownNow();
            }
        }
    }

    /**
     * Node 2 can't tell whether its transaction is rejected, and another node finishes it
     */
    @Test
    public void testUnknownEpoch() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            createTable(cluster, "full");
            cluster.get(2).runOnInstance(() -> Hold.isUnknown = true);
            Assertions.assertThatThrownBy(() -> cluster.coordinator(2).execute(INSERT, ConsistencyLevel.QUORUM))
                      .hasStackTraceContaining("WriteTimeoutException");
            // the read can time out before the transaction has been recovered
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(1, 1)));
        }
    }

    /**
     * Node 2 has applied its transaction, but nobody else knows that. The node that finishes it must not reject it, although the
     * table migrates by then.
     */
    @Test
    public void testRecoveredDuringMigration() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            createTable(cluster, "full");
            cluster.filters().verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id, Verb.ACCORD_INTEROP_APPLY_REQ.id).from(2).drop();
            assertRows(cluster.coordinator(2).execute(INSERT, ConsistencyLevel.QUORUM), row(true));
            cluster.filters().allVerbs().from(2).drop();
            cluster.filters().allVerbs().to(2).drop();
            alterTable(cluster, "transactional_mode = 'off'");
            // the read can time out before the transaction has been recovered
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(1, 1)));
        }
    }

    /**
     * A node that restarts restores the same history from its metadata log
     */
    @Test
    public void testHistoryIsRestored() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            createTable(cluster, "full");
            long first = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD x int"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='off'"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));
            cluster.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", KEYSPACE, "tbl").asserts().success();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='off'"));

            String kept = history(cluster, first);
            cluster.get(1).runOnInstance(() -> TableMigrationHistory.instance.start(Epoch.create(first)));
            assertEquals(kept, history(cluster, first));

            // the log has a hole before a snapshot
            long snapshot = cluster.get(1).callOnInstance(() -> ClusterMetadataService.instance().triggerSnapshot().epoch.getEpoch());
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD y int"));
            cluster.get(1).executeInternal("DELETE FROM system.local_metadata_log WHERE epoch = ?", first + 1);
            kept = history(cluster, snapshot);
            cluster.get(1).runOnInstance(() -> TableMigrationHistory.instance.start(Epoch.create(first)));
            assertEquals(kept, history(cluster, snapshot));
        }
    }

    private static String history(Cluster cluster, long first)
    {
        return cluster.get(1).callOnInstance(() -> {
            TableId id = Schema.instance.getTableMetadata(KEYSPACE, "tbl").id;
            StringBuilder history = new StringBuilder();
            for (long epoch = first; epoch <= ClusterMetadata.current().epoch.getEpoch(); epoch++)
            {
                TableMigrationHistory.State state = TableMigrationHistory.instance.get(id, epoch);
                history.append(epoch).append(' ').append(state.metadata.params.transactionalMode).append(' ').append(state.metadata.params.transactionalMigrationFrom);
                if (state.migrationState != null)
                    history.append(' ').append(state.migrationState.toMap()).append(' ').append(state.migrationState.repairPendingRanges);
                history.append('\n');
            }
            return history.toString();
        });
    }

    private static Cluster createCluster() throws Throwable
    {
        return init(Cluster.build(3)
                           .withInstanceInitializer(Hold::install)
                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                             .set("paxos_variant", "v2")
                                             .set("cas_contention_timeout", "10s")
                                             .set("native_transport_timeout", "60s")
                                             .set("read_request_timeout", "30s")
                                             .set("write_request_timeout", "30s")).start(), 3);
    }

    private static void createTable(Cluster cluster, String mode)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='" + mode + '\''));
    }

    // doesn't wait for the other nodes to learn of the change
    private static void alterTable(Cluster cluster, String options)
    {
        cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.tbl WITH " + options), ConsistencyLevel.ONE);
    }

    private static void awaitMetadata(Cluster cluster)
    {
        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> cluster.get(2).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch()) >= epoch);
    }

    private static void dropTable(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("DROP TABLE %s.tbl"));
    }

    /**
     * Holds up the execution of a transaction on node 2
     */
    public static class Hold
    {
        static volatile String method;
        static volatile boolean isHeld;
        static volatile boolean isUnknown;
        static volatile CountDownLatch released = new CountDownLatch(1);

        static void install(ClassLoader classLoader, int node)
        {
            if (node != 2)
                return;
            new ByteBuddy().rebase(TxnUpdate.class)
                           .method(named("apply").and(returns(TxnWrite.class)))
                           .intercept(MethodDelegation.withDefaultConfiguration().filter(named("holdApply")).to(Hold.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(AccordInteropExecution.class)
                           .method(named("start"))
                           .intercept(MethodDelegation.withDefaultConfiguration().filter(named("holdStart")).to(Hold.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(TableMigrationHistory.class)
                           .method(named("get"))
                           .intercept(MethodDelegation.withDefaultConfiguration().filter(named("getState")).to(Hold.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        static void release()
        {
            method = null;
            isHeld = false;
            released.countDown();
            released = new CountDownLatch(1);
        }

        private static void hold(String current) throws Exception
        {
            if (!current.equals(method))
                return;
            method = null;
            CountDownLatch latch = released;
            isHeld = true;
            latch.await(1, TimeUnit.MINUTES);
        }

        @SuppressWarnings("unused")
        public static TxnWrite holdApply(@SuperCall Callable<TxnWrite> zuper) throws Exception
        {
            hold("apply");
            return zuper.call();
        }

        @SuppressWarnings("unused")
        public static void holdStart(@SuperCall Callable<Void> zuper) throws Exception
        {
            hold("start");
            zuper.call();
        }

        @SuppressWarnings("unused")
        public static TableMigrationHistory.State getState(@SuperCall Callable<TableMigrationHistory.State> zuper) throws Exception
        {
            if (isUnknown)
                throw new UnknownMigrationStateException(TableId.generate(), ClusterMetadata.current().epoch);
            return zuper.call();
        }
    }
}
