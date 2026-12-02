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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Bootstrap, move and decommission driven by nodes of this release before the metadata service is initialized.
 */
public class GossipTopologyDriveTest extends GossipTopologyDriveTestBase
{
    @Test
    public void testBootstrapMoveAndDecommission() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(3))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance joiner;
            try (Workload workload = new Workload(cluster, 1000))
            {
                joiner = bootstrap(cluster, newNode(cluster, "HCD_2"));
                keys.addAll(workload.stop());
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
            assertOnReplicas(cluster, keys);

            // a node stopped while moving is told to run the same move again, which completes it
            String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(1)).get(0)) + 1000);
            CompletableFuture<NodeToolResult> stopped = CompletableFuture.supplyAsync(() -> joiner.nodetoolResult("move", token));
            awaitState(cluster.get(1), "127.0.0.4", "MOVING");
            joiner.shutdown().get();
            stopped.handle((r, t) -> null).get(1, TimeUnit.MINUTES);
            joiner.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            joiner.logs().watchFor("run the same nodetool move again to complete it");
            assertThat(joiner.logs().grep(GOSSIP_STATE_ERROR).getResult()).isEmpty();
            try (Workload workload = new Workload(cluster, 10_000))
            {
                joiner.nodetoolResult("move", token).asserts().success();
                keys.addAll(workload.stop());
            }
            // every node sees the move finished before another ring change starts
            for (IUpgradeableInstance node : cluster)
            {
                awaitToken(node, "127.0.0.4", token);
                awaitState(node, "127.0.0.4", "JOINED");
            }
            assertOnReplicas(cluster, keys);

            try (Workload workload = new Workload(cluster, 20_000))
            {
                cluster.get(2).nodetoolResult("decommission").asserts().success();
                keys.addAll(workload.stop());
            }
            cluster.get(2).shutdown().get();
            assertThat(ClusterUtils.ring(cluster.get(1))).noneMatch(node -> node.getAddress().equals("127.0.0.2"));
            assertOnReplicas(cluster, keys);
        }
    }
}
