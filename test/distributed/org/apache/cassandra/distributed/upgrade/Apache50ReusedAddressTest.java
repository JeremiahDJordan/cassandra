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

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_VERSIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.awaitMigrationDelay;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class Apache50ReusedAddressTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testFirstApacheNodeAtRemovedAddress() throws Throwable
    {
        Version apache = apacheVersion();
        try (WithProperties properties = new WithProperties().set(SCHEMA_PULL_INTERVAL_MS, 5000);
             UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY)"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k) VALUES (?)"), ALL, k);
            for (String mode : new String[]{ "CASSANDRA_5", "UPGRADING", "NONE" })
                rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {});

            IUpgradeableInstance removed = cluster.get(3);
            String hostId = TopologyDriveTestBase.hostId(removed);
            removed.shutdown().get();
            for (int n = 1; n <= 2; n++)
                ClusterUtils.awaitRingStatus(cluster.get(n), removed, "Down");
            cluster.get(1).nodetoolResult("removenode", hostId).asserts().success();
            await().atMost(2, TimeUnit.MINUTES).untilAsserted(() -> {
                for (int n = 1; n <= 2; n++)
                    assertThat(ClusterUtils.ring(cluster.get(n))).noneMatch(node -> node.getAddress().equals("127.0.0.3"));
            });
            TopologyDriveTestBase.wipe(removed);

            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).schemaVersion().equals(cluster.get(2).schemaVersion()));
            UUID agreed = cluster.get(1).schemaVersion();

            removed.config().set("storage_compatibility_mode", "NONE").set("auto_bootstrap", true);
            removed.setVersion(apache);
            try (WithProperties first = new WithProperties().set(JOIN_RING, false).set(IGNORED_SCHEMA_CHECK_VERSIONS, agreed.toString()))
            {
                removed.startup();
                ClusterUtils.recordOwnMessagingVersions(cluster);
                await().atMost(2, TimeUnit.MINUTES).until(() -> agreed.equals(removed.schemaVersion()));
                removed.nodetoolResult("join").asserts().success();
                cluster.forEach(node -> ClusterUtils.awaitRingJoin(node, removed));
            }
            assertThat(removed.executeInternal(withKeyspace("SELECT k FROM %s.tbl")).length).isGreaterThan(0);

            // Apache won't push to nodes advertising 120. Both donors must pull from the reused address.
            awaitMigrationDelay();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD v int"), false, removed, 10, TimeUnit.SECONDS);
        }
    }
}
