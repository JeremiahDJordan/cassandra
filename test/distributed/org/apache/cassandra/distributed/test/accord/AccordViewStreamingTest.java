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

import org.junit.Test;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Materialized views have to be streamed to the nodes that gain ranges, also next to tables that use Accord.
 */
public class AccordViewStreamingTest extends AccordBootstrapTestBase
{
    private static final int ROWS = 100;

    @Test
    public void testBootstrapAndMove() throws Throwable
    {
        try (Cluster cluster = cluster(2))
        {
            createTableAndView(cluster, "accord", "mixed_reads");
            createTableAndView(cluster, "other", "off");

            IInvokableInstance added = bootstrapAndJoinNode(cluster);
            awaitMaxEpochReadyToRead(cluster);
            assertViewComplete(added, "accord");
            assertViewComplete(added, "other");

            move(cluster);
            cluster.forEach(i -> assertViewComplete(i, "accord"));
            cluster.forEach(i -> assertViewComplete(i, "other"));
        }
    }

    @Test
    public void testMoveWithoutAccord() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createTableAndView(cluster, "other", "off");
            move(cluster);
            cluster.forEach(i -> assertViewComplete(i, "other"));
        }
    }

    @Test
    public void testMoveWithOnlyAccordTable() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            createTableAndView(cluster, "accord", "mixed_reads");
            move(cluster);
            cluster.forEach(i -> assertViewComplete(i, "accord"));
        }
    }

    private static Cluster cluster(int nodes) throws Throwable
    {
        Cluster cluster = Cluster.build(nodes)
                                 .withoutVNodes()
                                 .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                 .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                 .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                   .set("materialized_views_enabled", "true")
                                                   .set("accord.shard_durability_target_splits", "1")
                                                   .set("accord.shard_durability_cycle", "20s"))
                                 .start();
        return init(cluster, 2);
    }

    private static void createTableAndView(Cluster cluster, String table, String mode)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY, a int) WITH transactional_mode = '" + mode + "'"));
        cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s." + table + "_view AS SELECT * FROM %1$s." + table + " WHERE a IS NOT NULL AND k IS NOT NULL PRIMARY KEY (a, k)"));
        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (k, a) VALUES (?, ?)"), ConsistencyLevel.ALL, i, i);
        await().untilAsserted(() -> cluster.forEach(i -> assertViewComplete(i, table)));
    }

    /**
     * Moves node 3 between nodes 1 and 2, so that all three gain ranges.
     */
    private static void move(Cluster cluster)
    {
        long[] tokens = new long[2];
        for (int i = 0; i < 2; i++)
            tokens[i] = cluster.get(i + 1).callOnInstance(() -> Long.parseLong(StorageService.instance.getTokens().iterator().next()));
        String token = Long.toString(tokens[0] + (tokens[1] - tokens[0]) / 2);
        cluster.get(3).runOnInstance(() -> StorageService.instance.move(token));
        waitForCMSToQuiesce(cluster, cluster.get(1));
    }

    private static void assertViewComplete(IInvokableInstance instance, String table)
    {
        instance.runOnInstance(() -> {
            TableMetadata view = Schema.instance.getTableMetadata(KEYSPACE, table + "_view");
            ReplicationParams replication = Schema.instance.getKeyspaceMetadata(KEYSPACE).params.replication;
            int owned = 0;
            for (int a = 0; a < ROWS; a++)
            {
                DecoratedKey key = view.partitioner.decorateKey(Int32Type.instance.decompose(a));
                if (!ClusterMetadata.current().placement(replication).reads.forToken(key.getToken()).get().containsSelf())
                    continue;
                owned++;
                assertEquals("view of " + table + ", row " + a, 1, executeInternal(withKeyspace("SELECT * FROM %s." + table + "_view WHERE a = ?"), a).size());
            }
            assertTrue(owned > 0);
        });
    }
}
