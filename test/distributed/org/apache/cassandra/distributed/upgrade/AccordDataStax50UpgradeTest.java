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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.MetadataServiceInitializationTestBase.awaitInitialized;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Transactions across a table migrated from DataStax 5.0 and one created with Accord after the upgrade. */
public class AccordDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    private static final String MIGRATED = KEYSPACE + ".migrated";
    private static final String CREATED = KEYSPACE + ".created";

    @Test
    public void testTransactionsAfterUpgrade() throws Throwable
    {
        UpgradeableCluster.Builder builder = builder(3, dataStax50Version(), config -> {});
        try (UpgradeableCluster cluster = gossipEraCluster(builder, "NONE", AccordDataStax50UpgradeTest::setup))
        {
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IUpgradeableInstance node : cluster)
                awaitInitialized(node);
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            for (IUpgradeableInstance node : cluster)
            {
                await().atMost(1, TimeUnit.MINUTES).untilAsserted(() ->
                    assertThat(node.nodetoolResult("cms", "describe").getStdout()).contains("127.0.0.1", "127.0.0.2", "127.0.0.3"));
                node.config().set("accord.enabled", true).set("paxos_variant", "v2");
            }
            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> {});

            cluster.schemaChange("CREATE TABLE " + CREATED + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
            cluster.schemaChange("ALTER TABLE " + MIGRATED + " WITH transactional_mode = 'full'");
            // With three replicas node 1 repairs the entire ring.
            cluster.get(1).nodetoolResult("consensus_admin", "finish-migration", KEYSPACE, "migrated")
                   .asserts().success().stdoutContains("Finished consensus migration");
            for (IUpgradeableInstance node : cluster)
                await().atMost(1, TimeUnit.MINUTES).untilAsserted(() ->
                    node.nodetoolResult("consensus_admin", "list", KEYSPACE).asserts().success().stdoutContains("tableStates: []"));

            cluster.coordinator(1).execute("INSERT INTO " + CREATED + " (k, v) VALUES (0, 0)", QUORUM);
            for (String table : new String[]{ MIGRATED, CREATED })
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, v) VALUES (2, 20)", QUORUM);
                String insert = "INSERT INTO " + table + " (k, v) VALUES (3, ?) IF NOT EXISTS";
                assertRows(cluster.coordinator(2).execute(insert, SERIAL, QUORUM, 30), row(true));
                assertRows(cluster.coordinator(3).execute(insert, SERIAL, QUORUM, 31), row(false, 3, 30));
            }

            int value = 0;
            increment(cluster.coordinator(1), value++);
            checkRows(cluster, value);
            for (int n = 1; n <= cluster.size(); n++)
            {
                cluster.get(n).shutdown().get();
                increment(cluster.coordinator(nextNode(n, cluster.size())), value++);
                restart(cluster, n, CURRENT_VERSION, "NONE");
                increment(cluster.coordinator(n), value++);
            }

            checkRows(cluster, value);
            for (int n = 1; n <= cluster.size(); n++)
                increment(cluster.coordinator(n), value++);
            checkRows(cluster, value);
        }
    }

    private static void setup(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
        cluster.schemaChange("CREATE TABLE " + MIGRATED + " (k int PRIMARY KEY, v int)");
        cluster.coordinator(1).execute("INSERT INTO " + MIGRATED + " (k, v) VALUES (0, 0)", ALL);
        cluster.coordinator(1).execute("INSERT INTO " + MIGRATED + " (k, v) VALUES (1, 10)", ALL);
    }

    private static void increment(ICoordinator coordinator, int value)
    {
        String transaction = "BEGIN TRANSACTION\n" +
                             "  LET a = (SELECT v FROM " + MIGRATED + " WHERE k = 0);\n" +
                             "  LET b = (SELECT v FROM " + CREATED + " WHERE k = 0);\n" +
                             "  SELECT a.v, b.v;\n" +
                             "  IF a.v = ? AND b.v = ? THEN\n" +
                             "    UPDATE " + MIGRATED + " SET v = ? WHERE k = 0;\n" +
                             "    UPDATE " + CREATED + " SET v = ? WHERE k = 0;\n" +
                             "  END IF\n" +
                             "COMMIT TRANSACTION";
        assertRows(coordinator.execute(transaction, QUORUM, value, value, value + 1, value + 1), row(value, value));
    }

    private static void checkRows(UpgradeableCluster cluster, int value)
    {
        for (int n = 1; n <= cluster.size(); n++)
        {
            ICoordinator coordinator = cluster.coordinator(n);
            assertRows(coordinator.execute("SELECT v FROM " + MIGRATED + " WHERE k = 1", QUORUM), row(10));
            for (String table : new String[]{ MIGRATED, CREATED })
            {
                String select = "SELECT v FROM " + table + " WHERE k = ?";
                assertRows(coordinator.execute(select, QUORUM, 0), row(value));
                assertRows(coordinator.execute(select, QUORUM, 2), row(20));
                assertRows(coordinator.execute(select, QUORUM, 3), row(30));
            }
        }
    }
}
