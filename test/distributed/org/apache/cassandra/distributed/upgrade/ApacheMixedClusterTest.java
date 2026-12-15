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

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class ApacheMixedClusterTest extends ApacheMixedClusterTestBase
{
    private static final int ROWS = 20;

    @Test
    public void testReadAndWriteAcrossNodeKinds() throws Throwable
    {
        Version apache = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, CURRENT))
        {
            assertTrue(cluster.get(1).getReleaseVersionString().startsWith(apache.version.getValue()));
            awaitMigrationDelay();
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"),
                                 false, cluster.get(1), 10, TimeUnit.SECONDS);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(2), 10, TimeUnit.SECONDS);

            for (int pk = 0; pk < ROWS; pk++)
                cluster.coordinator(pk % 2 + 1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
            assertAllRows(cluster, 1, 2);

            bootstrapNode(cluster, CURRENT);
            assertAllRows(cluster, 1, 2, 3);
        }
    }

    @Test
    public void testSchemaChangeWhileApacheNodeIsDown() throws Throwable
    {
        Version apache = apacheVersion();
        Assume.assumeTrue(apache.version.getMajor() == 5);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            IUpgradeableInstance upgraded = cluster.get(1);
            upgraded.shutdown().get();
            useCassandra5Mode(upgraded);
            upgraded.setVersion(CURRENT);
            upgraded.startup();
            assertCassandra5Mode(upgraded);
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.forEach(ClusterUtils::awaitRingHealthy);

            awaitMigrationDelay();
            cluster.get(2).shutdown().get();
            cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.tbl ADD extra int"), ALL);
            cluster.get(2).startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            await().atMost(10, TimeUnit.SECONDS).until(() -> upgraded.schemaVersion().equals(cluster.get(2).schemaVersion()));
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            ClusterUtils.awaitGossipSchemaMatch(cluster);

            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (pk, extra) VALUES (1, 42)"), ALL);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT extra FROM %s.tbl WHERE pk = 1"), ALL), row(42));
        }
    }

    private static void assertAllRows(UpgradeableCluster cluster, int... coordinators)
    {
        for (int node : coordinators)
        {
            for (int pk = 0; pk < ROWS; pk++)
                assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT pk, v FROM %s.tbl WHERE pk = ?"), ALL, pk), row(pk, pk));
        }
    }
}
