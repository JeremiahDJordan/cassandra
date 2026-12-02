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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.TimeUUID;

import static java.util.concurrent.TimeUnit.DAYS;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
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

            // a node that keeps a batch it doesn't decode refuses to leave, before it announces LEAVING
            String batch = ((IInvokableInstance) cluster.get(2)).callOnInstance(() -> {
                TimeUUID id = TimeUUID.Generator.atUnixMillis(currentTimeMillis() - DAYS.toMillis(1), 0);
                executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                                id, List.of(ByteBuffer.wrap(new byte[]{ 1 })), MessagingService.maximum_version + 1);
                return id.toString();
            });
            cluster.get(2).nodetoolResult("decommission").asserts().failure().errorContains(batch);
            assertThat(peerState(cluster.get(1), "127.0.0.2")).isEqualTo("JOINED");
            ((IInvokableInstance) cluster.get(2)).runOnInstance(() -> executeInternal("DELETE FROM system.batches WHERE id = ?",
                                                                                      TimeUUID.fromString(batch)));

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
