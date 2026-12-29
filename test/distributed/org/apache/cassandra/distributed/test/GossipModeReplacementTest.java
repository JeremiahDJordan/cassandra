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

package org.apache.cassandra.distributed.test;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class GossipModeReplacementTest extends TestBaseImpl
{
    @Test
    public void testReplacementInAnotherRackRefused() throws Throwable
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = Cluster.build()
                                      .withRacks(1, 3, 1)
                                      .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                        .set("storage_compatibility_mode", "HCD_2")
                                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                                      .start())
        {
            init(cluster);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
            IInvokableInstance replaced = cluster.get(3);
            ClusterUtils.stopUnchecked(replaced);

            IInvokableInstance replacement = ClusterUtils.addInstance(cluster, cluster.get(2).config(), c -> c.set("auto_bootstrap", true));
            assertThatThrownBy(() -> ClusterUtils.startHostReplacement(replaced, replacement))
                .hasMessageContaining("rack rack3 with a node in datacenter datacenter1 and rack rack2");

            ClusterUtils.stopUnchecked(replacement);
            IInstanceConfig config = replacement.config();
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(config.localDatacenter(), replaced.config().localRack()));
            ClusterUtils.startHostReplacement(replaced, replacement);
            ClusterUtils.awaitRingJoin(cluster.get(1), replacement);
            assertRows(replacement.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl")), row(1, 1));
        }
    }

    /**
     * A replacement at the same address gossips its own rack, which would make other nodes replicas without the data.
     */
    @Test
    public void testReplacementAtSameAddressInAnotherRackRefused() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build()
                                           .withRacks(1, 3, 1)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("storage_compatibility_mode", "HCD_2")
                                                             .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
            IInvokableInstance node = cluster.get(3);
            IInstanceConfig config = node.config();
            String rack = config.localRack();
            ClusterUtils.stopUnchecked(node);
            clearDirectories(node);

            config.set("auto_bootstrap", true);
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(config.localDatacenter(), "rack2"));
            assertThatThrownBy(() -> ClusterUtils.startHostReplacement(node, node))
                .hasMessageContaining("rack rack3 with a node at the same address in datacenter datacenter1 and rack rack2");

            ClusterUtils.stopUnchecked(node);
            clearDirectories(node);
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(config.localDatacenter(), rack));
            ClusterUtils.startHostReplacement(node, node);
            ClusterUtils.awaitRingJoin(cluster.get(1), node);
            assertRows(node.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl")), row(1, 1));
        }
    }

    private static void clearDirectories(IInvokableInstance node)
    {
        for (File directory : ClusterUtils.getDirectories(node))
        {
            if (directory.exists())
                directory.deleteRecursive();
        }
        File metadata = ClusterUtils.getMetadataDirectory(node);
        if (metadata.exists())
            metadata.deleteRecursive();
    }
}
