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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.transformations.PrepareJoin;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.SerializablePredicate;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Migrations of ranges that only one node replicates, which repairs skip
 */
@RequiresClusterMetadataService
public class AccordMigrationSingleReplicaTest extends TestBaseImpl
{
    private static final int KEYS = 20;
    private static final String TRANSACTION = "BEGIN TRANSACTION\n" +
                                              "  LET a = (SELECT v FROM %1$s.tbl WHERE k = ?);\n" +
                                              "  SELECT a.v;\n" +
                                              "  UPDATE %1$s.tbl SET v += 1 WHERE k = ?;\n" +
                                              "COMMIT TRANSACTION";

    @Test
    public void testToAccord() throws Throwable
    {
        testToAccord(1);
    }

    /**
     * The keyspace has more replicas than the cluster has nodes
     */
    @Test
    public void testToAccordWithHigherReplicationFactor() throws Throwable
    {
        testToAccord(3);
    }

    private static void testToAccord(int replicationFactor) throws Throwable
    {
        try (Cluster cluster = createCluster(1))
        {
            createTable(cluster, replicationFactor, "off");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'full'"));
            assertReadsRefused(cluster);

            finishMigration(cluster, 1).asserts().success().stdoutContains("Finished consensus migration");
            assertNotMigrating(cluster);
            executeTransactions(cluster, 0);
            executeTransactions(cluster, 1);
        }
    }

    @Test
    public void testToPaxos() throws Throwable
    {
        testToPaxos(1);
    }

    /**
     * A named table can be done after the first of the two rounds that finish-migration makes
     */
    @Test
    public void testToPaxosWithSeveralReplicas() throws Throwable
    {
        testToPaxos(3);
    }

    private static void testToPaxos(int nodes) throws Throwable
    {
        try (Cluster cluster = createCluster(nodes))
        {
            createTable(cluster, nodes, "full");
            // finishing the migration must not involve a table that doesn't use Accord
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.other (k int PRIMARY KEY, v int)"));
            executeTransactions(cluster, 0);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'off'"));

            finishMigration(cluster, 1).asserts().success().stdoutContains("Finished consensus migration");
            assertNotMigrating(cluster);
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(1).execute(withKeyspace("UPDATE %s.tbl SET v = 2 WHERE k = ? IF v = 1"), ConsistencyLevel.QUORUM, k), row(true));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT count(*) FROM %s.tbl"), ConsistencyLevel.SERIAL), row((long) KEYS));
        }
    }

    @Test
    public void testOneReplicaOnSeveralNodes() throws Throwable
    {
        try (Cluster cluster = createCluster(3))
        {
            createTable(cluster, 1, "off");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'full'"));

            // each node completes only the ranges that it replicates
            for (int node = 1; node <= 2; node++)
                finishMigration(cluster, node).asserts().success().stdoutContains("are still migrating");
            assertReadsRefused(cluster);
            finishMigration(cluster, 3).asserts().success().stdoutContains("Finished consensus migration");
            assertNotMigrating(cluster);
            executeTransactions(cluster, 0);
        }
    }

    /**
     * The migration finishes a Paxos write that was accepted but not committed
     */
    @Test
    public void testUncommittedPaxosWrite() throws Throwable
    {
        try (Cluster cluster = createCluster(2))
        {
            createTable(cluster, 1, "off");
            cluster.filters().verbs(Verb.PAXOS_COMMIT_REQ.id).drop();
            List<Integer> uncommitted = new ArrayList<>();
            for (int k = 0; k < KEYS; k++)
            {
                try
                {
                    cluster.coordinator(1).execute(withKeyspace("UPDATE %s.tbl SET v = 5 WHERE k = ? IF v = 0"), ConsistencyLevel.QUORUM, k);
                }
                catch (RuntimeException e)
                {
                    uncommitted.add(k);
                }
            }
            cluster.filters().reset();
            assertThat(uncommitted).isNotEmpty();
            for (int k : uncommitted)
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), k), row(0));

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'full'"));
            for (int node = 1; node <= 2; node++)
                finishMigration(cluster, node).asserts().success();
            assertNotMigrating(cluster);
            executeTransactions(cluster, 5);
        }
    }

    /**
     * A node that takes over a range would not take part in the end of its migration
     */
    @Test
    public void testPendingReplica() throws Throwable
    {
        testJoiningReplica(e -> e instanceof PrepareJoin.MidJoin);
    }

    /**
     * The joining node is already used for reads
     */
    @Test
    public void testReplacedReadReplica() throws Throwable
    {
        testJoiningReplica(e -> e instanceof PrepareJoin.FinishJoin);
    }

    private void testJoiningReplica(SerializablePredicate<Transformation> pauseBefore) throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(2);
        try (Cluster cluster = builder().withNodes(1)
                                        .withTokenSupplier(tokens)
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(2, "dc0", "rack0"))
                                        .withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2"))
                                        .start())
        {
            createTable(cluster, 1, "off");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode = 'full'"));

            IInstanceConfig config = cluster.newInstanceConfig().set("auto_bootstrap", true).set(Constants.KEY_DTEST_FULL_STARTUP, true);
            IInvokableInstance joining = cluster.bootstrap(config);
            Callable<Epoch> paused = pauseBeforeCommit(cluster.get(1), pauseBefore);
            Thread startup = new Thread(() -> joining.startup(cluster));
            startup.start();
            try
            {
                paused.call();
                finishMigration(cluster, 1).asserts().failure().errorContains("while its replicas are changing");
            }
            finally
            {
                unpauseCommits(cluster.get(1));
                startup.join(TimeUnit.MINUTES.toMillis(2));
            }

            for (int node = 1; node <= 2; node++)
                finishMigration(cluster, node).asserts().success();
            assertNotMigrating(cluster);
            executeTransactions(cluster, 0);
        }
    }

    private static Cluster createCluster(int nodes) throws Throwable
    {
        // hints could deliver a write that a test holds back
        return Cluster.build(nodes).withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2").set("hinted_handoff_enabled", false)).start();
    }

    private static void createTable(Cluster cluster, int replicationFactor, String transactionalMode)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}'));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode = '" + transactionalMode + '\''));
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 0)"), ConsistencyLevel.ONE, k);
    }

    private static NodeToolResult finishMigration(Cluster cluster, int node)
    {
        return cluster.get(node).nodetoolResult("consensus_admin", "finish-migration", KEYSPACE, "tbl");
    }

    private static void executeTransactions(Cluster cluster, int expected)
    {
        for (int k = 0; k < KEYS; k++)
            assertRows(cluster.coordinator(1).execute(withKeyspace(TRANSACTION), ConsistencyLevel.QUORUM, k, k), row(expected));
    }

    // some of the keys are in a range that is still migrating
    private static void assertReadsRefused(Cluster cluster)
    {
        assertThatThrownBy(() -> {
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute(withKeyspace("BEGIN TRANSACTION SELECT v FROM %s.tbl WHERE k = ?; COMMIT TRANSACTION"), ConsistencyLevel.QUORUM, k);
        }).hasMessageContaining("before migration to Accord is complete");
    }

    private static void assertNotMigrating(Cluster cluster)
    {
        cluster.get(1).nodetoolResult("consensus_admin", "list", KEYSPACE).asserts().success().stdoutContains("tableStates: []");
    }
}
