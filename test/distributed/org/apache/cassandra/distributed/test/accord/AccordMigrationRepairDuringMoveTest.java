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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.consensus.migration.TableMigrationState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertTrue;

/**
 * Repairs that run while a node joins or moves, and that would otherwise finish the migration of a table to Accord
 */
public class AccordMigrationRepairDuringMoveTest extends AccordBootstrapTestBase
{
    private static final int KEYS = 200;
    private static final String NOT_COUNTED = "This repair didn't count towards the migration of ks.tbl to Accord";

    @Test
    public void testJoin() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            startMigration(cluster);
            String output = repairDuring(cluster, Transformation.Kind.MID_JOIN, () -> bootstrapAndJoinNode(cluster));
            boolean migrating = isMigrating(cluster);
            finishMigration(cluster);

            assertReadable(cluster);
            assertTrue(migrating);
            assertThat(output).contains(NOT_COUNTED);
        }
    }

    @Test
    public void testMove() throws Throwable
    {
        try (Cluster cluster = cluster(4))
        {
            startMigration(cluster);
            long first = Long.parseLong(cluster.get(1).config().getString("initial_token"));
            long second = Long.parseLong(cluster.get(2).config().getString("initial_token"));
            String output = repairDuring(cluster, Transformation.Kind.MID_MOVE,
                                         () -> cluster.get(4).nodetoolResult("move", Long.toString(first / 2 + second / 2)).asserts().success());
            assertThat(output).contains(NOT_COUNTED);
            assertTrue(isMigrating(cluster));
            // ranges whose replicas don't change have migrated
            assertTrue(cluster.get(1).callOnInstance(() -> !migrationState().migratedRanges.isEmpty()));
            finishMigration(cluster);
            assertReadable(cluster);
        }
    }

    private static Cluster cluster(int nodes) throws IOException
    {
        return Cluster.build(nodes)
                      .withoutVNodes()
                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                      .withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                  .set("cms_await_timeout", "5s")
                                                  .set("paxos_variant", "v2")
                                                  .set("accord.shard_durability_target_splits", "1")
                                                  .set("accord.shard_durability_cycle", "20s")
                                                  .with(NETWORK, GOSSIP))
                      .start();
    }

    /**
     * Each row is missing on one replica
     */
    private static void startMigration(Cluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy', 'replication_factor':3}");
        cluster.schemaChange("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int)");
        for (int k = 0; k < KEYS; k++)
        {
            int missing = 1 + k % cluster.size();
            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(missing).drop();
            cluster.coordinator(1 + missing % cluster.size()).execute("INSERT INTO ks.tbl (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
            filter.off();
        }
        cluster.schemaChange("ALTER TABLE ks.tbl WITH transactional_mode = 'full'");
        awaitMaxEpochReadyToRead(cluster);
    }

    /**
     * Repairs all nodes when the changing node has streamed its data and asks for the next step
     */
    private static String repairDuring(Cluster cluster, Transformation.Kind nextStep, Runnable change) throws Exception
    {
        int nodes = cluster.size();
        String request = "kind=" + nextStep;
        CountDownLatch streamed = new CountDownLatch(1);
        IMessageFilters.Filter filter = cluster.filters().verbs(Verb.TCM_COMMIT_REQ.id).messagesMatching((from, to, message) -> {
            boolean matches = cluster.get(to).callOnInstance(() -> Instance.deserializeMessage(message).payload.toString().contains(request));
            if (matches)
                streamed.countDown();
            return matches;
        }).drop();
        CompletableFuture<Void> changed = CompletableFuture.runAsync(change);
        assertTrue(streamed.await(4, TimeUnit.MINUTES));

        // an incremental repair ends the first phase of the migration, a full one the second
        StringBuilder output = new StringBuilder();
        for (int node = 1; node <= nodes; node++)
            output.append(repair(cluster, node, "ks", "tbl"));
        for (int node = 1; node <= nodes; node++)
            output.append(repair(cluster, node, "--full", "ks", "tbl"));

        filter.off();
        changed.get(5, TimeUnit.MINUTES);
        return output.toString();
    }

    private static void finishMigration(Cluster cluster)
    {
        for (int i = 0; i < 2; i++)
            for (int node = 1; node <= cluster.size() && isMigrating(cluster); node++)
                assertThat(repair(cluster, node, "--full", "ks", "tbl")).doesNotContain(NOT_COUNTED);
        Util.spinUntilTrue(() -> !isMigrating(cluster), 30);
    }

    /**
     * With transactional_mode = 'full', Accord reads one replica
     */
    private static void assertReadable(Cluster cluster)
    {
        for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(coordinator).execute("SELECT k, v FROM ks.tbl WHERE k = ?", ConsistencyLevel.QUORUM, k), row(k, k));
    }

    private static String repair(Cluster cluster, int node, String... options)
    {
        String[] command = new String[options.length + 1];
        command[0] = "repair";
        System.arraycopy(options, 0, command, 1, options.length);
        NodeToolResult result = cluster.get(node).nodetoolResult(command);
        result.asserts().success();
        return result.getStdout();
    }

    private static boolean isMigrating(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> migrationState() != null);
    }

    private static TableMigrationState migrationState()
    {
        return ClusterMetadata.current().consensusMigrationState.tableStates.get(Schema.instance.getTableMetadata("ks", "tbl").id);
    }
}
