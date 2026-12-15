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
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;

public class Apache50AddNodeAfterUpgradeTest extends MetadataServiceInitializationTestBase
{
    @Test
    public void testAddNodeAfterBothRollingRestarts() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, apacheVersion(), config -> {})
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                          .start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            List<String> tables = new ArrayList<>();
            for (String mode : new String[]{ "CASSANDRA_5", "UPGRADING", "NONE" })
                rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {});
            keys.addAll(write(cluster, 100, 100));
            cluster.forEach(node -> node.flush(KEYSPACE));

            IUpgradeableInstance joiner = bootstrap(cluster, newNode(cluster, "CASSANDRA_5"));
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertCassandra5Mode(joiner);
            createTable(cluster, 1, tables);
            createTable(cluster, 3, tables);
            keys.addAll(write(cluster, 200, 100));
            assertOnReplicas(cluster, keys);

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            restart(cluster, 3, CURRENT_VERSION, "UPGRADING");
            createTable(cluster, 3, tables);
            restart(cluster, 3, CURRENT_VERSION, "NONE");
            createTable(cluster, 2, tables);
            keys.addAll(write(cluster, 300, 100));
            assertOnReplicas(cluster, keys);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertTables(cluster, tables);
        }
    }
}
