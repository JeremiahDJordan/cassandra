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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;


import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;

public class Apache50TopologyChangesTest extends MetadataServiceInitializationTestBase
{
    @Test
    public void testSchemaAndTopologyDuringUpgrade() throws Throwable
    {
        Version apache = apacheVersion();
        try (UpgradeableCluster cluster = builder(3, apache, config -> {})
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5))
                                          .start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            List<String> tables = new ArrayList<>();
            createTable(cluster, 1, tables);

            upgradeWithTopologyChanges(cluster, apache, "CASSANDRA_5", keys, tables);
            assertTables(cluster, tables);
        }
    }
}
