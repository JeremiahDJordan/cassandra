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

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.migration.UpgradeFeatures;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The features of this release that DataStax 5.0 doesn't have, in a cluster upgraded from DataStax 5.0, whose dtest
 * jar is in the directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}, before the cluster metadata
 * service is initialized: every node runs this release, one in UPGRADING and the others in HCD_2, one of them down.
 * BETWEEN works from the UPGRADING node, reads and deletes on the HCD_2 replicas, and is refused by the HCD_2 nodes;
 * Accord transactions are refused by every node until the cluster metadata service is initialized; the restrictions
 * that DataStax 5.0 has work from every node.
 */
public class UpgradeFeaturesDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    private static final int NODES = 4;
    private static final int KEYS = 10;

    private static final String BETWEEN = "SELECT c FROM " + KEYSPACE + ".t WHERE k = ? AND c BETWEEN 1 AND 2";
    private static final String FILTERED_BETWEEN = "SELECT c FROM " + KEYSPACE + ".t WHERE k = ? AND v BETWEEN 1 AND 2 ALLOW FILTERING";
    private static final String SLICE = "SELECT c FROM " + KEYSPACE + ".t WHERE k = ? AND c >= 1 AND c <= 2";
    private static final String DELETE_BETWEEN = "DELETE FROM " + KEYSPACE + ".t WHERE k = ? AND c BETWEEN 1 AND 1";
    private static final String TRANSACTION = "BEGIN TRANSACTION SELECT c FROM " + KEYSPACE + ".t WHERE k = 0 AND c = 1; COMMIT TRANSACTION";

    @Test
    public void testFeaturesBeforeMetadataService() throws Throwable
    {
        UpgradeableCluster.Builder builder = builder(NODES, dataStax50Version(), config -> config.with(NATIVE_PROTOCOL));
        try (UpgradeableCluster cluster = gossipEraCluster(builder, "HCD_2", UpgradeFeaturesDataStax50UpgradeTest::setup))
        {
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            cluster.get(NODES).shutdown().get();

            try (Cluster upgrading = driver(cluster.get(1)); Session session = upgrading.connect();
                 Cluster hcd2 = driver(cluster.get(2)); Session hcd2Session = hcd2.connect())
            {
                for (int i = 0; i < KEYS; i++)
                {
                    int k = i;
                    assertThat(clusterings(session, BETWEEN, k)).containsExactly(1, 2);
                    assertThat(clusterings(session, FILTERED_BETWEEN, k)).containsExactly(1, 2);
                    assertThat(clusterings(hcd2Session, SLICE, k)).containsExactly(1, 2);
                    assertThatThrownBy(() -> clusterings(hcd2Session, BETWEEN, k))
                    .isInstanceOf(InvalidQueryException.class)
                    .hasMessage(String.format(UpgradeFeatures.REFUSED_IN_COMPATIBILITY_MODE, "The BETWEEN operator", "HCD_2"));

                    session.execute(new SimpleStatement(DELETE_BETWEEN, k).setConsistencyLevel(ConsistencyLevel.QUORUM));
                    assertThat(clusterings(hcd2Session, SLICE, k)).containsExactly(2);
                }

                String refused = String.format(UpgradeFeatures.REFUSED_BEFORE_METADATA_SERVICE, "BEGIN TRANSACTION");
                for (Session coordinator : new Session[]{ session, hcd2Session })
                    assertThatThrownBy(() -> coordinator.execute(TRANSACTION)).isInstanceOf(InvalidQueryException.class).hasMessage(refused);
            }

            cluster.get(NODES).startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            awaitPeersUp(cluster);
            rollingRestart(cluster, CURRENT_VERSION, "UPGRADING", (c, n) -> {});
            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> {});
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IUpgradeableInstance node : cluster)
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP));

            try (Cluster none = driver(cluster.get(2)); Session session = none.connect())
            {
                assertThat(clusterings(session, BETWEEN, 0)).containsExactly(2);
                // refused by Accord itself, as the table doesn't use it
                assertThatThrownBy(() -> session.execute(TRANSACTION)).isInstanceOf(InvalidQueryException.class)
                                                                      .hasMessageContaining("Accord transactions are disabled");
            }
        }
    }

    private static void setup(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY (k, c))"));
        for (int k = 0; k < KEYS; k++)
            for (int c = 1; c <= 3; c++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, ?, ?)"), ALL, k, c, c);
    }

    /** A driver that sends every request to the given node, which coordinates it. */
    private static Cluster driver(IUpgradeableInstance node)
    {
        InetSocketAddress address = ClusterUtils.getNativeInetSocketAddress(node);
        return Cluster.builder()
                      .addContactPointsWithPorts(address)
                      .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(address)))
                      .build();
    }

    private static List<Integer> clusterings(Session session, String query, int k)
    {
        return session.execute(new SimpleStatement(query, k).setConsistencyLevel(ConsistencyLevel.QUORUM))
                      .all()
                      .stream()
                      .map(row -> row.getInt("c"))
                      .collect(Collectors.toList());
    }
}
