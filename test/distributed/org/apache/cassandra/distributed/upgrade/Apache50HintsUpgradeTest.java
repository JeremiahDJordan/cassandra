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
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.awaitility.Awaitility.await;

public class Apache50HintsUpgradeTest extends UpgradeTestBase
{
    @Test
    public void testHintsFromApache() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apacheVersion(), apacheVersion()))
        {
            upgradeReplica(cluster);
            hintWhileReplicaRestarts(cluster, "CASSANDRA_5", 0);
        }
    }

    @Test
    public void testHintsBetweenUpgradedNodes() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apacheVersion(), apacheVersion()))
        {
            upgradeReplica(cluster);
            cluster.get(1).shutdown().get();
            startNode(cluster, 1, "CASSANDRA_5");
            hintWhileReplicaRestarts(cluster, "CASSANDRA_5", 0);
            hintWhileReplicaRestarts(cluster, "UPGRADING", 10);
        }
    }

    private static void upgradeReplica(UpgradeableCluster cluster) throws Exception
    {
        cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));
        cluster.get(2).shutdown().get();
        startNode(cluster, 2, "CASSANDRA_5");
    }

    private static void hintWhileReplicaRestarts(UpgradeableCluster cluster, String mode, int start) throws Exception
    {
        cluster.get(2).shutdown().get();
        for (int pk = start; pk < start + 10; pk++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 'h')"), ConsistencyLevel.ONE, pk);
        startNode(cluster, 2, mode);
        await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length == start + 10);
    }

    private static void startNode(UpgradeableCluster cluster, int node, String mode)
    {
        IUpgradeableInstance instance = cluster.get(node);
        instance.config().set("storage_compatibility_mode", mode);
        instance.setVersion(CURRENT_VERSION);
        instance.startup();
        ClusterUtils.recordOwnMessagingVersions(cluster);
        cluster.forEach(ClusterUtils::awaitRingHealthy);
        ClusterUtils.awaitGossipSchemaMatch(cluster);
    }
}
