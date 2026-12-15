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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class Apache50IgnoredNodeUpgradeTest extends MetadataServiceInitializationTestBase
{
    @Test
    public void testIgnoredSeedCatchesUp() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(3, ApacheMixedClusterTestBase.apacheVersion(), config -> {}).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);
            IUpgradeableInstance seed = cluster.get(1);
            UUID original = (UUID) seed.executeInternal("SELECT host_id FROM system.local")[0][0];
            for (String mode : new String[]{ "CASSANDRA_5", "UPGRADING", "NONE" })
                rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {});

            seed.shutdown().get();
            for (int i = 2; i <= 3; i++)
                ClusterUtils.awaitRingStatus(cluster.get(i), seed, "Down");
            cluster.get(2).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.1").asserts().success();
            execute(cluster, 2, withKeyspace("CREATE TABLE %s.after_init (k int PRIMARY KEY)"));

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            assertInitializedWith(cluster, "after_init");
            UUID assigned = (UUID) seed.executeInternal("SELECT host_id FROM system.local")[0][0];
            assertThat(assigned).isNotNull().isNotEqualTo(original);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.after_init (k) VALUES (2)"), ALL);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k FROM %s.after_init"), ALL), row(2));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1"), ALL), row(10));

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            assertThat(seed.executeInternal("SELECT host_id FROM system.local")[0][0]).isEqualTo(assigned);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.after_init"), ALL), row(2));
        }
    }
}
