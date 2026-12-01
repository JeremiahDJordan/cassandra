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
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The join of a DataStax 5.0 node, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, seeded by a node of this release.
 */
public class SeededJoinDataStax50UpgradeTest extends TopologyDriveTestBase
{
    /**
     * A DataStax 5.0 node that joins with only a node of this release as its seed gets the schema from the nodes of
     * this release before it streams.
     */
    @Test
    public void testDataStax50JoinerSeededByThisRelease() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            restart(cluster, 2, CURRENT_VERSION, "HCD_2");

            IInstanceConfig config = newNode(cluster, "NONE");
            IUpgradeableInstance joiner = cluster.bootstrap(config, earlier);
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertThat(joiner.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", KEYSPACE).length).isEqualTo(1);
            assertOnReplicas(cluster, keys);
        }
    }
}
