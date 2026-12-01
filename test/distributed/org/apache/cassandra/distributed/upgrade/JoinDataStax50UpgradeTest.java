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
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;

/**
 * Joins of new nodes along the upgrade from DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}.
 */
public class JoinDataStax50UpgradeTest extends TopologyDriveTestBase
{
    /**
     * New nodes join in HCD_2 while the cluster is in UPGRADING, then in NONE, and move along with it.
     */
    @Test
    public void testBootstrapAlongTheUpgrade() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = gossipEraCluster(builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5)),
                                                           "UPGRADING",
                                                           TopologyDriveTestBase::createTable))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance joiner;
            try (Workload workload = new Workload(cluster, 1000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            restart(cluster, 4, CURRENT_VERSION, "UPGRADING");
            assertOnReplicas(cluster, keys);

            rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> {});
            try (Workload workload = new Workload(cluster, 10_000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.acknowledged);
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            restart(cluster, 5, CURRENT_VERSION, "UPGRADING");
            restart(cluster, 5, CURRENT_VERSION, "NONE");
            assertOnReplicas(cluster, keys);
        }
    }
}
