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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A rolling upgrade from a DataStax 5.0 release without JSON indexes, in the two restarts of NEWS.txt: the first one with the
 * messaging version of the old release, and the second one without that option. The old nodes run from the dtest jar in the
 * directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}; without that property the test is skipped.
 */
public class JsonIndexUpgradeTest extends UpgradeTestBase
{
    private static final String TABLE = KEYSPACE + ".t";
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX t_idx ON " + TABLE + " (doc) USING '" + JsonIndex.class.getName() +
                                               "' WITH OPTIONS = {'text_paths': 'title'}";

    private int columns;

    private static void restart(UpgradeableCluster cluster, int node, Version version, boolean hasOption) throws Exception
    {
        IUpgradeableInstance instance = cluster.get(node);
        instance.shutdown().get();
        instance.setVersion(version);
        try (WithProperties properties = new WithProperties())
        {
            if (hasOption)
                properties.set(CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION, MessagingService.VERSION_DS_22);
            instance.startup();
        }
        cluster.forEach(ClusterUtils::awaitRingHealthy);
    }

    private static Object[][] search(UpgradeableCluster cluster, int coordinator, String expression, ConsistencyLevel consistency)
    {
        return cluster.coordinator(coordinator).execute("SELECT id FROM " + TABLE + " WHERE expr(t_idx, '" + expression + "') LIMIT 10", consistency);
    }

    private static void assertIndexRefused(UpgradeableCluster cluster, int coordinator)
    {
        assertThatThrownBy(() -> cluster.coordinator(coordinator).execute(CREATE_INDEX, ConsistencyLevel.ALL)).hasMessageContaining("Cannot create a JSON index");
    }

    /**
     * A schema change of each of the nodes reaches the others, which all read and write.
     */
    private void assertNodesWorkTogether(UpgradeableCluster cluster, int... changing)
    {
        for (int node : changing)
        {
            String column = "c" + columns++;
            cluster.coordinator(node).execute("ALTER TABLE " + TABLE + " ADD " + column + " int", ConsistencyLevel.ALL);
            for (int i = 1; i <= 3; i++)
            {
                int coordinator = i;
                await().atMost(60, TimeUnit.SECONDS).ignoreExceptions()
                       .untilAsserted(() -> assertThat(cluster.get(coordinator).executeInternal("SELECT " + column + " FROM " + TABLE)).isNotEmpty());
            }
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                cluster.coordinator(coordinator).execute("UPDATE " + TABLE + " SET " + column + " = ? WHERE id = 'k1'", ConsistencyLevel.ALL, coordinator);
                assertRows(cluster.coordinator(coordinator).execute("SELECT " + column + " FROM " + TABLE + " WHERE id = 'k1'", ConsistencyLevel.ALL), row(coordinator));
                assertThat(cluster.coordinator(coordinator).execute("SELECT id FROM " + TABLE, ConsistencyLevel.ALL).length).isEqualTo(3);
            }
        }
    }

    /**
     * What only this node has.
     */
    private static void write(UpgradeableCluster cluster, int node, String id)
    {
        cluster.get(node).executeInternal("INSERT INTO " + TABLE + " (id, doc) VALUES (?, '{}')", id);
    }

    private static void assertHas(UpgradeableCluster cluster, int node, String id)
    {
        assertRows(cluster.get(node).executeInternal("SELECT id FROM " + TABLE + " WHERE id = ?", id), row(id));
    }

    @Test
    public void testIndexIsCreatedAfterTheLastNode() throws Throwable
    {
        Version old = ApacheMixedClusterTestBase.dtestJarVersion(TEST_DATASTAX_50_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = UpgradeableCluster.build(3).withVersion(old)
                                                            .withNodeIdTopology(networkTopology(3, node -> dcAndRack(node == 3 ? "dc2" : "dc1", "rack1")))
                                                            .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                                        .set("storage_compatibility_mode", "NONE")).start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1}");
            cluster.schemaChange("CREATE TABLE " + TABLE + " (id text PRIMARY KEY, doc text)");
            for (int i = 1; i <= 3; i++)
                cluster.coordinator(i).execute("INSERT INTO " + TABLE + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL,
                                               "k" + i, "{\"price\": " + (4 - i) + ", \"title\": \"red" + " shoe".repeat(i) + "\"}");

            restart(cluster, 1, CURRENT_VERSION, true);
            assertIndexRefused(cluster, 1);
            assertNodesWorkTogether(cluster, 1, 3);

            // back to the old release and forward again
            write(cluster, 1, "new");
            restart(cluster, 1, old, false);
            assertHas(cluster, 1, "new");
            write(cluster, 1, "old");
            restart(cluster, 1, CURRENT_VERSION, true);
            for (String id : new String[]{ "new", "old" })
            {
                assertHas(cluster, 1, id);
                cluster.coordinator(1).execute("DELETE FROM " + TABLE + " WHERE id = ?", ConsistencyLevel.ALL, id);
            }
            assertNodesWorkTogether(cluster, 3, 1);

            restart(cluster, 2, CURRENT_VERSION, true);
            assertNodesWorkTogether(cluster, 2, 3);
            restart(cluster, 3, CURRENT_VERSION, true);
            for (int node = 1; node <= 3; node++)
            {
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                    assertIndexRefused(cluster, coordinator);
                restart(cluster, node, CURRENT_VERSION, false);
            }

            // once the version of the last node has arrived
            await().atMost(60, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).ignoreExceptions()
                   .untilAsserted(() -> cluster.coordinator(1).execute(CREATE_INDEX, ConsistencyLevel.ALL));
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertBeforeWrites(cluster, coordinator, ConsistencyLevel.QUORUM);

            cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (id, doc) VALUES ('k4', '{\"price\": 4, \"title\": \"blue coat\"}')", ConsistencyLevel.ALL);
            cluster.coordinator(2).execute("INSERT INTO " + TABLE + " (id, doc) VALUES ('k5', '{\"price\": 0, \"title\": \"red shoe coat\"}')", ConsistencyLevel.ALL);
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertFound(cluster, coordinator, ConsistencyLevel.QUORUM);

            cluster.forEach(node -> node.flush(KEYSPACE));
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertFound(cluster, coordinator, ConsistencyLevel.QUORUM);

            cluster.forEach(node -> node.forceCompact(KEYSPACE, "t"));
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertFound(cluster, coordinator, ConsistencyLevel.QUORUM);

            // only searches that can ask a node without JSON indexes are refused
            restart(cluster, 3, CURRENT_VERSION, true);
            for (int coordinator = 1; coordinator <= 2; coordinator++)
            {
                int node = coordinator;
                assertThatThrownBy(() -> search(cluster, node, "{\"sort\": {\"price\": 1}}", ConsistencyLevel.QUORUM)).hasMessageContaining("Cannot search a JSON index");
                assertFound(cluster, coordinator, ConsistencyLevel.LOCAL_QUORUM);
            }
        }
    }

    private static List<String> ids(Object[][] rows)
    {
        List<String> ids = new ArrayList<>(rows.length);
        for (Object[] row : rows)
            ids.add((String) row[0]);
        return ids;
    }

    private static void assertBeforeWrites(UpgradeableCluster cluster, int coordinator, ConsistencyLevel consistency)
    {
        await().atMost(60, TimeUnit.SECONDS).ignoreExceptions()
               .untilAsserted(() -> assertRows(search(cluster, coordinator, "{\"sort\": {\"price\": 1}}", consistency), row("k3"), row("k2"), row("k1")));
        assertThat(ids(search(cluster, coordinator, "{\"filter\": {\"price\": {\"$lte\": 2}}}", consistency))).containsExactlyInAnyOrder("k3", "k2");
        assertThat(ids(search(cluster, coordinator, "{\"query\":{\"match\":{\"title\":\"red shoe\"}}}", consistency))).containsExactlyInAnyOrder("k1", "k2", "k3");
    }

    private static void assertFound(UpgradeableCluster cluster, int coordinator, ConsistencyLevel consistency)
    {
        await().atMost(60, TimeUnit.SECONDS).ignoreExceptions()
               .untilAsserted(() -> assertRows(search(cluster, coordinator, "{\"sort\": {\"price\": 1}}", consistency), row("k5"), row("k3"), row("k2"), row("k1"), row("k4")));
        assertThat(ids(search(cluster, coordinator, "{\"filter\": {\"price\": {\"$lte\": 2}}}", consistency))).containsExactlyInAnyOrder("k5", "k3", "k2");
        assertThat(ids(search(cluster, coordinator, "{\"filter\": {\"price\": 4}}", consistency))).containsExactly("k4");
        assertThat(ids(search(cluster, coordinator, "{\"query\":{\"match\":{\"title\":\"red shoe\"}}}", consistency))).containsExactlyInAnyOrder("k1", "k2", "k3", "k5");
        assertThat(ids(search(cluster, coordinator, "{\"query\":{\"match\":{\"title\":\"coat\"}}}", consistency))).containsExactlyInAnyOrder("k4", "k5");
    }
}
