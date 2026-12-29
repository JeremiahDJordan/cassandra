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

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Topology changes between the ALTER TABLE that starts a migration and its repairs, with writes that one replica missed
 */
public class AccordMigrationTopologyChangeTest extends AccordBootstrapTestBase
{
    private static final int KEYS = 100;
    private static final String INSERT = "INSERT INTO ks.tbl (k, v) VALUES (?, ?)";

    @Test
    public void testJoinWhileMigratingToAccord() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createTable(cluster, "off");
            writeWithOneReplicaMissing(cluster, INSERT, Verb.MUTATION_REQ);
            alterTable(cluster, "full");

            bootstrapAndJoinNode(cluster);
            assertReadableAtQuorum(cluster);
        }
    }

    @Test
    public void testMoveWhileMigratingToAccord() throws Throwable
    {
        try (Cluster cluster = cluster(4))
        {
            createTable(cluster, "off");
            writeWithOneReplicaMissing(cluster, INSERT, Verb.MUTATION_REQ);
            alterTable(cluster, "full");

            long first = Long.parseLong(cluster.get(1).config().getString("initial_token"));
            long second = Long.parseLong(cluster.get(2).config().getString("initial_token"));
            cluster.get(4).nodetoolResult("move", Long.toString(first / 2 + second / 2)).asserts().success();
            assertReadableAtQuorum(cluster);
        }
    }

    @Test
    public void testJoinWhileMigratingFromAccord() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createTable(cluster, "full");
            awaitMaxEpochReadyToRead(cluster);
            alterTable(cluster, "off");
            writeWithOneReplicaMissing(cluster, INSERT + " IF NOT EXISTS",
                                       Verb.PAXOS2_PREPARE_REQ, Verb.PAXOS2_PROPOSE_REQ, Verb.PAXOS2_COMMIT_AND_PREPARE_REQ, Verb.PAXOS_COMMIT_REQ);

            bootstrapAndJoinNode(cluster);
            assertReadableAtQuorum(cluster);
        }
    }

    @Test
    public void testRebuildWhileMigratingToAccord() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createTable(cluster, "off");
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute(INSERT, ConsistencyLevel.ALL, k, k);
            alterTable(cluster, "full");

            cluster.get(3).runOnInstance(() -> ColumnFamilyStore.getIfExists("ks", "tbl").truncateBlocking());
            cluster.get(3).nodetoolResult("rebuild", "--keyspace", "ks").asserts().success();
            assertEquals(KEYS, cluster.get(3).executeInternal("SELECT k FROM ks.tbl").length);
        }
    }

    private static Cluster cluster(int nodes) throws IOException
    {
        return Cluster.build(nodes)
                      .withoutVNodes()
                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                      .withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                  .set("paxos_variant", "v2")
                                                  .set("cas_contention_timeout", "10s")
                                                  .set("write_request_timeout", "10s")
                                                  .set("read_request_timeout", "10s")
                                                  .set("accord.shard_durability_target_splits", "1")
                                                  .set("accord.shard_durability_cycle", "20s")
                                                  .with(NETWORK, GOSSIP))
                      .start();
    }

    private static void createTable(Cluster cluster, String transactionalMode)
    {
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy', 'replication_factor':3}");
        cluster.schemaChange("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int) WITH read_repair = 'NONE' AND speculative_retry = 'ALWAYS' AND transactional_mode = '" + transactionalMode + '\'');
    }

    private static void alterTable(Cluster cluster, String transactionalMode)
    {
        cluster.schemaChange("ALTER TABLE ks.tbl WITH transactional_mode = '" + transactionalMode + '\'');
        awaitMaxEpochReadyToRead(cluster);
    }

    private static void writeWithOneReplicaMissing(Cluster cluster, String query, Verb... verbs)
    {
        int[] ids = new int[verbs.length];
        for (int i = 0; i < verbs.length; i++)
            ids[i] = verbs[i].id;

        for (int k = 0; k < KEYS; k++)
        {
            int missing = 1 + k % cluster.size();
            int coordinator = 1 + missing % cluster.size();
            IMessageFilters.Filter filter = cluster.filters().verbs(ids).to(missing).drop();
            cluster.coordinator(coordinator).execute(query, ConsistencyLevel.QUORUM, k, k);
            filter.off();
        }
    }

    /**
     * Reads every row from each quorum of its replicas
     */
    private static void assertReadableAtQuorum(Cluster cluster)
    {
        for (int excluded = 1; excluded <= cluster.size(); excluded++)
        {
            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.READ_REQ.id).to(excluded).drop();
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(1 + excluded % cluster.size()).execute("SELECT k, v FROM ks.tbl WHERE k = ?", ConsistencyLevel.QUORUM, k), row(k, k));
            filter.off();
        }
    }
}
