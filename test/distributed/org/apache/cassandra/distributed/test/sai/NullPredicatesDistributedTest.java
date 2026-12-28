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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.sai.DataStaxOnlyRowFilterDistributedTest.restartAndAwaitVersions;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_22;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests IS NULL, IS NOT NULL, NULLS FIRST and NULLS LAST when several replicas answer the query.
 */
public class NullPredicatesDistributedTest extends TestBaseImpl
{
    @Test
    public void testSeveralReplicas() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("storage_compatibility_mode", "NONE")
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .with(GOSSIP).with(NETWORK))
                                           .start(), 2))
        {
            cluster.forEach(node -> node.runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.JA)));
            testOrdering(cluster);
            testDivergentReplicas(cluster);
            testUnrepairedRangeDeletion(cluster);
        }
    }

    private void testOrdering(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.ordered (k int, c int, n int, PRIMARY KEY (k, c))"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.ordered(n) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

        // the partitions are on different replicas, in the token order 1, 2, 3
        for (int k = 1; k <= 3; k++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.ordered (k, c, n) VALUES (?, 1, ?)"), ConsistencyLevel.ALL, k, 10 - k);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.ordered (k, c) VALUES (?, 2)"), ConsistencyLevel.ALL, k);
        }

        Object[][] nullRows = { row(1, 2), row(2, 2), row(3, 2) };
        Object[][] valueRows = { row(3, 1), row(2, 1), row(1, 1) };
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush(KEYSPACE));
            for (int i = 1; i <= cluster.size(); i++)
            {
                ICoordinator coordinator = cluster.coordinator(i);
                for (int limit = 1; limit <= 7; limit++)
                {
                    String select = withKeyspace("SELECT k, c FROM %s.ordered ORDER BY n ");
                    assertRows(coordinator.execute(select + "NULLS FIRST LIMIT " + limit, ConsistencyLevel.ONE),
                               firstRows(limit, nullRows, valueRows));
                    assertRows(coordinator.execute(select + "ASC NULLS LAST LIMIT " + limit, ConsistencyLevel.ONE),
                               firstRows(limit, valueRows, nullRows));
                }
            }
        }
    }

    private static Object[][] firstRows(int limit, Object[][] first, Object[][] second)
    {
        Object[][] rows = new Object[Math.min(limit, first.length + second.length)][];
        for (int i = 0; i < rows.length; i++)
            rows[i] = i < first.length ? first[i] : second[i - first.length];
        return rows;
    }

    /**
     * One replica has a value that a deletion on the other one shadows, or misses a value that the other one has.
     */
    private void testDivergentReplicas(Cluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE divergent WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.schemaChange("CREATE TABLE divergent.t (k int, c int, n int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE INDEX ON divergent.t(n) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "divergent");

        for (int node = 1; node <= 3; node++)
        {
            cluster.get(node).executeInternal("INSERT INTO divergent.t (k, c, n) VALUES (1, 1, 1) USING TIMESTAMP 1");
            cluster.get(node).executeInternal("INSERT INTO divergent.t (k, c) VALUES (1, 2) USING TIMESTAMP 1");
            cluster.get(node).executeInternal("INSERT INTO divergent.t (k, c) VALUES (1, 3) USING TIMESTAMP 1");
        }
        for (int node = 2; node <= 3; node++)
        {
            cluster.get(node).executeInternal("DELETE n FROM divergent.t USING TIMESTAMP 2 WHERE k = 1 AND c = 1");
            cluster.get(node).executeInternal("UPDATE divergent.t USING TIMESTAMP 2 SET n = 2 WHERE k = 1 AND c = 2");
        }

        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush("divergent"));
            for (int i = 1; i <= cluster.size(); i++)
            {
                for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                {
                    assertRows(cluster.coordinator(i).execute("SELECT c FROM divergent.t WHERE n IS NULL", cl), row(1), row(3));
                    assertRows(cluster.coordinator(i).execute("SELECT c FROM divergent.t WHERE n IS NOT NULL", cl), row(2));
                }
            }
        }
    }

    /**
     * An unrepaired range deletion shadows the repaired value of a row that a later write keeps alive, for replicas that
     * search their repaired and unrepaired data separately.
     */
    private void testUnrepairedRangeDeletion(Cluster cluster)
    {
        SAIUtil.setNonStrictReplicaFiltering(cluster, true);
        cluster.schemaChange("CREATE KEYSPACE deleted WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        cluster.schemaChange("CREATE TABLE deleted.t (k int, c int, n int, m int, body text, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE INDEX ON deleted.t(n) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON deleted.t(m) USING 'sai'");
        cluster.schemaChange("CREATE INDEX ON deleted.t(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "deleted");

        cluster.coordinator(1).execute("INSERT INTO deleted.t (k, c, n, body) VALUES (1, 1, 5, 'red') USING TIMESTAMP 1", ConsistencyLevel.ALL);
        cluster.coordinator(1).execute("UPDATE deleted.t USING TIMESTAMP 3 SET m = 1 WHERE k = 1 AND c = 1", ConsistencyLevel.ALL);
        cluster.get(1).nodetoolResult("repair", "deleted").asserts().success();
        SAIUtil.waitForRepairedSSTables(cluster, "deleted", "t");
        cluster.coordinator(1).execute("DELETE FROM deleted.t USING TIMESTAMP 2 WHERE k = 1 AND c >= 1", ConsistencyLevel.ALL);

        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                cluster.forEach(node -> node.flush("deleted"));
            assertRows(cluster.coordinator(1).execute("SELECT c FROM deleted.t WHERE n IS NULL AND NOT (body : 'red')", ConsistencyLevel.QUORUM), row(1));
            assertRows(cluster.coordinator(1).execute("SELECT c FROM deleted.t WHERE n IS NOT NULL AND m = 1", ConsistencyLevel.QUORUM));
        }
    }

    /**
     * An upgrade from a DataStax 5.0 release on DS 22, which node 1 still speaks. Node 2, restarted without the pin,
     * coordinates the queries.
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
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, n int, body text)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(n) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (1)"), ConsistencyLevel.ALL);
            restartAndAwaitVersions(cluster, 2);
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            ICoordinator coordinator = cluster.coordinator(2);
            for (String query : new String[]{ "SELECT k FROM %s.t WHERE n IS NULL",
                                              "SELECT k FROM %s.t WHERE n IS NOT NULL",
                                              "SELECT k FROM %s.t WHERE NOT (body : 'red')",
                                              "SELECT k FROM %s.t ORDER BY n NULLS FIRST LIMIT 1",
                                              "SELECT k FROM %s.t ORDER BY n NULLS LAST LIMIT 1",
                                              "SELECT k FROM %s.t ORDER BY n, k LIMIT 1" })
                assertThatThrownBy(() -> coordinator.execute(withKeyspace(query), ConsistencyLevel.ONE))
                    .hasMessageContaining("is not supported while the query can contact nodes on a messaging version without it");
            assertRows(coordinator.execute(withKeyspace("SELECT k FROM %s.t ORDER BY n LIMIT 1"), ConsistencyLevel.ONE));
        }
    }
}
