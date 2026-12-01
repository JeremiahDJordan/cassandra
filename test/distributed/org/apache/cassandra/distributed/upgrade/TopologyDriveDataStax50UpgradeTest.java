/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.upgrade;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ring changes driven by nodes of this release in HCD_2 next to DataStax 5.0 nodes, whose dtest jar is in the
 * directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}, and joins along the rest of the upgrade.
 */
public class TopologyDriveDataStax50UpgradeTest extends TopologyDriveTestBase
{
    /**
     * Nodes 1 and 3 of this release, 2 and 4 of DataStax 5.0, in token order; with two replicas, node 4 gains node 2's
     * primary range when node 2 is removed, of which it held nothing.
     */
    @Test
    public void testDriveInMixedCluster() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(4, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(6)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");

            IUpgradeableInstance joiner;
            try (Workload workload = new Workload(cluster, 1000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertOnReplicas(cluster, keys);
            // the joiner asks only nodes of this release whether the metadata service is initialized
            for (int node : new int[]{ 2, 4 })
                assertThat(cluster.get(node).logs().grep("Unknown verb").getResult()).isEmpty();

            // rows of a table of this release's replicated system keyspaces that DataStax 5.0 doesn't have, which the
            // move and the decommission don't send to the DataStax 5.0 nodes
            for (int i = 0; i < 64; i++)
                joiner.executeInternal("INSERT INTO system_distributed.compression_dictionaries (keyspace_name, table_name, table_id, dict_id, dict) VALUES (?, ?, ?, ?, ?)",
                                       KEYSPACE, "t" + i, "id", 1L, ByteBuffer.wrap(new byte[]{ 1 }));
            joiner.flush("system_distributed");

            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(2)).get(0)) + 1000);
            try (Workload workload = new Workload(cluster, 10_000))
            {
                joiner.nodetoolResult("move", token).asserts().success();
                keys.addAll(workload.acknowledged);
            }
            awaitToken(cluster.get(1), "127.0.0.5", token);
            assertOnReplicas(cluster, keys);

            try (Workload workload = new Workload(cluster, 20_000))
            {
                joiner.nodetoolResult("decommission").asserts().success();
                keys.addAll(workload.acknowledged);
            }
            joiner.shutdown().get();
            assertThat(ClusterUtils.ring(cluster.get(1))).noneMatch(node -> node.getAddress().equals("127.0.0.5"));
            assertOnReplicas(cluster, keys);

            // node 1 removes node 2, of DataStax 5.0; node 4, of DataStax 5.0, restores what it gains and confirms
            IUpgradeableInstance removed = cluster.get(2);
            String hostId = hostId(removed);
            removed.shutdown().get();
            try (Workload workload = new Workload(cluster, 30_000))
            {
                cluster.get(1).nodetoolResult("removenode", hostId).asserts().success();
                keys.addAll(workload.acknowledged);
            }
            assertThat(ClusterUtils.ring(cluster.get(4))).noneMatch(node -> node.getAddress().equals("127.0.0.2"));
            assertOnReplicas(cluster, keys);

            // a node of this release replaces node 4, of DataStax 5.0
            IUpgradeableInstance replaced = cluster.get(4);
            replaced.shutdown().get();
            IInstanceConfig config = newNode(cluster, "HCD_2");
            IUpgradeableInstance replacement;
            try (Workload workload = new Workload(cluster, 40_000);
                 WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.4"))
            {
                replacement = bootstrap(cluster, config);
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), replacement);
            ClusterUtils.awaitRingHealthy(cluster.get(1));
            assertOnReplicas(cluster, keys);
        }
    }

    /**
     * A node of this release decommissions next to DataStax 5.0 nodes with a materialized view keyed so that its rows
     * are on the replicas of their base rows: the nodes that gain ranges get the view's rows with the base rows.
     */
    @Test
    public void testViewStreamedToDataStax50() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(4, earlier, config -> config.set("materialized_views_enabled", true))
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            cluster.schemaChange("CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv AS SELECT k, v FROM " + TABLE +
                                 " WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)");
            List<Integer> keys = write(cluster, 0, 200);
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            while (!withoutViewRow(cluster, 1, 2, 3, 4).isEmpty() && System.nanoTime() < deadline)
                Thread.sleep(200);
            assertThat(withoutViewRow(cluster, 1, 2, 3, 4)).isEmpty();
            // in sstables of DataStax 5.0, which node 4 receives entire, without making view rows of them
            for (int node = 1; node <= 4; node++)
                cluster.get(node).flush(KEYSPACE);
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");

            cluster.get(3).nodetoolResult("decommission").asserts().success();
            cluster.get(3).shutdown().get();
            assertOnReplicas(cluster, keys);
            assertThat(withoutViewRow(cluster, 1, 2, 4)).isEmpty();
        }
    }

    /** The base rows of the nodes without their view row, as "node:k". */
    private static List<String> withoutViewRow(UpgradeableCluster cluster, int... nodes)
    {
        List<String> missing = new ArrayList<>();
        for (int node : nodes)
        {
            Set<Object> view = new HashSet<>();
            for (Object[] row : cluster.get(node).executeInternal("SELECT k FROM " + KEYSPACE + ".mv"))
                view.add(row[0]);
            for (Object[] row : cluster.get(node).executeInternal("SELECT k FROM " + TABLE))
            {
                if (!view.contains(row[0]))
                    missing.add(node + ":" + row[0]);
            }
        }
        return missing;
    }

    /**
     * A DataStax 5.0 node that joins with only a node of this release as its seed gets the schema from the nodes of
     * this release before it streams.
     */
    @Test
    public void testDataStax50JoinerSeededByThisRelease() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            restart(cluster, 2, CURRENT_VERSION, "HCD_2");

            IInstanceConfig config = newNode(cluster, "NONE");
            IUpgradeableInstance joiner = cluster.bootstrap(config, earlier);
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertThat(joiner.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", KEYSPACE).length).isEqualTo(1);
            assertOnReplicas(cluster, keys);
        }
    }

    /**
     * New nodes join in HCD_2 while the cluster is in UPGRADING, then in NONE, and move along with it.
     */
    @Test
    public void testBootstrapAlongTheUpgrade() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = gossipEraCluster(builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5)),
                                                           "UPGRADING",
                                                           TopologyDriveTestBase::createTable))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance joiner;
            try (Workload workload = new Workload(cluster, 1000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            restart(cluster, 4, CURRENT_VERSION, "UPGRADING");
            assertOnReplicas(cluster, keys);

            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> {});
            try (Workload workload = new Workload(cluster, 10_000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            restart(cluster, 5, CURRENT_VERSION, "UPGRADING");
            restart(cluster, 5, CURRENT_VERSION, "NONE");
            assertOnReplicas(cluster, keys);
        }
    }
}
