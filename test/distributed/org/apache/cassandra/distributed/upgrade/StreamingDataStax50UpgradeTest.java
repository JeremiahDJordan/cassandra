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

import java.nio.ByteBuffer;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;

/**
 * Streams from nodes of this release to DataStax 5.0 nodes, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, before the metadata service is initialized.
 */
public class StreamingDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    /**
     * A DataStax 5.0 node bootstraps from nodes of this release that hold rows of
     * {@code system_distributed.compression_dictionaries}, which DataStax 5.0 doesn't have.
     */
    @Test
    public void testDataStax50JoinerFetchesFromThisRelease() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {}).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4)).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            restart(cluster, 2, CURRENT_VERSION, "HCD_2");
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            for (int node = 2; node <= 3; node++)
            {
                for (int i = 0; i < 64; i++)
                    cluster.get(node).executeInternal("INSERT INTO system_distributed.compression_dictionaries (keyspace_name, table_name, table_id, dict_id, dict) VALUES (?, ?, ?, ?, ?)",
                                                      KEYSPACE, "t" + i, "id", 1L, ByteBuffer.wrap(new byte[]{ 1 }));
                cluster.get(node).flush("system_distributed");
            }

            IInstanceConfig config = cluster.newInstanceConfig();
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(cluster.get(1).config().localDatacenter(),
                                                                                            cluster.get(1).config().localRack()));
            config.set("storage_compatibility_mode", "NONE").set("auto_bootstrap", true);
            IUpgradeableInstance joiner = cluster.bootstrap(config, earlier);
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            ClusterUtils.awaitRingJoin(cluster.get(2), joiner);
        }
    }
}
