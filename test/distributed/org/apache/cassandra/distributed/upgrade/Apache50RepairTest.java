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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;

public class Apache50RepairTest extends UpgradeTestBase
{
    @Test
    public void testRepairDuringUpgrade() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apacheVersion(), apacheVersion()))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));

            restart(cluster, 1, "CASSANDRA_5");
            incrementalRepairBothWays(cluster, 0);
            repairBothWays(cluster, 2);

            restart(cluster, 2, "CASSANDRA_5");
            restart(cluster, 1, "UPGRADING");
            incrementalRepairBothWays(cluster, 10);
            repairBothWays(cluster, 12);
            for (int node = 1; node <= 2; node++)
                cluster.get(node).nodetoolResult("repair", "-full", "--include-gcgs-expired-tombstones", KEYSPACE)
                       .asserts().errorContains("--include-gcgs-expired-tombstones");
        }
    }

    private static void restart(UpgradeableCluster cluster, int node, String mode) throws Exception
    {
        IUpgradeableInstance instance = cluster.get(node);
        instance.shutdown().get();
        instance.config().set("storage_compatibility_mode", mode);
        instance.setVersion(CURRENT_VERSION);
        instance.startup();
        ClusterUtils.recordOwnMessagingVersions(cluster);
        cluster.forEach(ClusterUtils::awaitRingHealthy);
        ClusterUtils.awaitGossipSchemaMatch(cluster);
    }

    private static void incrementalRepairBothWays(UpgradeableCluster cluster, int start)
    {
        for (int node = 1; node <= 2; node++)
        {
            int pk = start + node;
            cluster.get(node).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 'incremental')"), pk);
            cluster.get(node).nodetoolResult("repair", KEYSPACE).asserts().success();
            assertRows(cluster.get(3 - node).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = ?"), pk), row("incremental"));
        }
    }

    private static void repairBothWays(UpgradeableCluster cluster, int start)
    {
        for (int node = 1; node <= 2; node++)
        {
            int pk = start + node;
            cluster.get(node).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 'r')"), pk);
            cluster.get(node).nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
            assertRows(cluster.get(3 - node).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = ?"), pk), row("r"));
        }
    }
}
