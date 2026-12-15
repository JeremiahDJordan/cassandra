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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

public class Apache50DefaultCompactionTest extends MetadataServiceInitializationTestBase
{
    @Test
    public void testDefaultCompaction() throws Throwable
    {
        Version apache = ApacheMixedClusterTestBase.apacheVersion();
        try (UpgradeableCluster cluster = builder(2, apache, config -> {
            if (config.num() == 1)
                ((InstanceConfig) config).remove("default_compaction");
            else
                config.set("default_compaction", Map.of("class_name", "LeveledCompactionStrategy", "parameters", Map.of()));
        }).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            checkCompaction(cluster, 1, "original", "SizeTieredCompactionStrategy");
            for (String mode : new String[]{ "CASSANDRA_5", "UPGRADING", "NONE" })
            {
                restart(cluster, 1, CURRENT_VERSION, mode);
                checkCompaction(cluster, 1, "implicit_" + toLowerCaseLocalized(mode), "SizeTieredCompactionStrategy");
                restart(cluster, 2, CURRENT_VERSION, mode);
                checkCompaction(cluster, 2, "configured_" + toLowerCaseLocalized(mode), "LeveledCompactionStrategy");
            }

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (IUpgradeableInstance node : cluster)
                awaitInitialized(node);
            checkCompaction(cluster, 1, "initialized", "UnifiedCompactionStrategy");
        }
    }

    private static void checkCompaction(UpgradeableCluster cluster, int coordinator, String table, String strategy)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY)"), false, cluster.get(coordinator));
        String query = withKeyspace("SELECT compaction['class'] FROM system_schema.tables WHERE keyspace_name = '%s' AND table_name = ?");
        for (IUpgradeableInstance node : cluster)
            assertRows(node.executeInternal(query, table), row("org.apache.cassandra.db.compaction." + strategy));
    }
}
