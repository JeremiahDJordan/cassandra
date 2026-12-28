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

package org.apache.cassandra.distributed.test.sai;

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.sai.DataStaxOnlyRowFilterDistributedTest.restartAndAwaitVersions;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_22;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests analyzer matches of map entries, and LIKE and range conditions on the elements of collections, when several
 * replicas answer the query.
 */
public class CollectionSearchDistributedTest extends TestBaseImpl
{
    @Test
    public void testSeveralReplicas() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                                       .with(GOSSIP).with(NETWORK))
                                           .start(), 3))
        {
            createSchema(cluster, " WITH read_repair = 'NONE'");

            for (int c = 1; c <= 5; c++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, attrs, tags, scores) " +
                                                            "VALUES (1, ?, {'color': 'Dark Red'}, {'shoe', 'red'}, [5, 25]) USING TIMESTAMP 1"),
                                               ConsistencyLevel.ALL, c);
            // node 1 misses the updates and deletions, and node 3 a new row
            for (int node = 2; node <= 3; node++)
            {
                cluster.get(node).executeInternal(withKeyspace("UPDATE %s.t USING TIMESTAMP 2 SET attrs['color'] = 'light red', " +
                                                               "tags = tags - {'shoe'}, scores = [15] WHERE k = 1 AND c = 1"));
                cluster.get(node).executeInternal(withKeyspace("DELETE attrs['color'], tags, scores FROM %s.t USING TIMESTAMP 2 WHERE k = 1 AND c = 2"));
                cluster.get(node).executeInternal(withKeyspace("DELETE FROM %s.t USING TIMESTAMP 2 WHERE k = 1 AND c = 3"));
            }
            for (int node = 1; node <= 2; node++)
                cluster.get(node).executeInternal(withKeyspace("INSERT INTO %s.t (k, c, attrs, tags, scores) " +
                                                               "VALUES (1, 6, {'color': 'red'}, {'shoelace'}, [30]) USING TIMESTAMP 2"));

            for (boolean flush : new boolean[]{ false, true })
            {
                if (flush)
                    cluster.forEach(node -> node.flush(KEYSPACE));
                for (boolean nonStrict : new boolean[]{ false, true })
                {
                    SAIUtil.setNonStrictReplicaFiltering(cluster, nonStrict);
                    for (int i = 1; i <= cluster.size(); i++)
                    {
                        // a quorum with node 1 also has a node with the updates
                        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                            checkRows(cluster.coordinator(i), cl);
                    }
                }
            }
        }
    }

    private static void createSchema(Cluster cluster, String options)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, attrs map<text, text>, tags set<text>, scores list<int>, PRIMARY KEY (k, c))" + options));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(tags) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(scores) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    private static void checkRows(ICoordinator coordinator, ConsistencyLevel cl)
    {
        assertClusterings(coordinator, cl, "attrs['color'] : 'red'", 1, 4, 5, 6);
        assertClusterings(coordinator, cl, "attrs['color'] : 'red dark'", 4, 5);
        assertClusterings(coordinator, cl, "attrs['color'] : 'light' OR tags CONTAINS LIKE 'shoel%'", 1, 6);
        assertClusterings(coordinator, cl, "tags CONTAINS LIKE 'shoe%'", 4, 5, 6);
        assertClusterings(coordinator, cl, "tags CONTAINS LIKE '%e%' AND tags CONTAINS LIKE 'r_d'", 1, 4, 5);
        assertClusterings(coordinator, cl, "tags CONTAINS > 'shoe'", 6);
        assertClusterings(coordinator, cl, "scores CONTAINS >= 10 AND scores CONTAINS <= 20", 1, 4, 5);
        assertClusterings(coordinator, cl, "scores CONTAINS > 25", 6);
        assertClusterings(coordinator, cl, "attrs['color'] : 'red' AND tags CONTAINS LIKE 'shoe%' AND scores CONTAINS < 10", 4, 5);
        assertClusterings(coordinator, cl, "k = 1 AND scores CONTAINS < 20", 1, 4, 5);
    }

    private static void assertClusterings(ICoordinator coordinator, ConsistencyLevel cl, String where, Integer... clusterings)
    {
        assertRows(coordinator.execute(withKeyspace("SELECT c FROM %s.t WHERE ") + where, cl),
                   Arrays.stream(clusterings).map(c -> row(c)).toArray(Object[][]::new));
    }

    /**
     * An upgrade from a DataStax 5.0 release on DS 22, which node 1 still runs. Node 2 has been restarted without the pin.
     */
    @Test
    public void testOlderDataStaxNode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withInstanceInitializer((classLoader, threadGroup, node, generation) -> {
                                               if (node == 1 || generation == 0)
                                                   SAIUtil.pinMessagingVersion(VERSION_DS_22, 1, 2).accept(classLoader, node);
                                           })
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, attrs map<text, text>, tags set<text>)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(tags) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, tags) VALUES (1, {'shoe'})"), ConsistencyLevel.ALL);
            restartAndAwaitVersions(cluster, 2);
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            ICoordinator coordinator = cluster.coordinator(2);
            for (String condition : new String[]{ "LIKE 'shoe%'", ">= 'shoe'" })
                assertThatThrownBy(() -> coordinator.execute(withKeyspace("SELECT k FROM %s.t WHERE tags CONTAINS ") + condition, ConsistencyLevel.ONE))
                    .hasMessageContaining("is not supported while the query can contact nodes on a messaging version without it");
            assertRows(coordinator.execute(withKeyspace("SELECT k FROM %s.t WHERE tags CONTAINS 'shoe'"), ConsistencyLevel.ALL), row(1));
            assertThatThrownBy(() -> coordinator.execute(withKeyspace("CREATE INDEX ON %s.t(ENTRIES(attrs)) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"),
                                                                    ConsistencyLevel.ONE))
                .hasMessageContaining("with an analyzer on the entries of map attrs while there are nodes on a messaging version without it");
        }
    }
}
