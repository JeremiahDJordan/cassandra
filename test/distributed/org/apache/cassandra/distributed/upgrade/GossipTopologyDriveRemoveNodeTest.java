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
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Node removals driven by nodes of this release before the metadata service is initialized.
 */
public class GossipTopologyDriveRemoveNodeTest extends GossipTopologyDriveTestBase
{
    @Test
    public void testRemoveNode() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(4))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            IUpgradeableInstance removed = cluster.get(4);
            String hostId = hostId(removed);
            removed.shutdown().get();
            assertThat(cluster.get(1).nodetoolResult("removenode", "force").getError()).hasMessageContaining("removenode --force <host id>");
            try (Workload workload = new Workload(cluster, 1000))
            {
                cluster.get(1).nodetoolResult("removenode", hostId).asserts().success();
                keys.addAll(workload.acknowledged);
            }
            assertThat(cluster.get(1).nodetoolResult("removenode", "status").getStdout()).contains("No token removals in process.");
            assertThat(ClusterUtils.ring(cluster.get(2))).noneMatch(node -> node.getAddress().equals("127.0.0.4"));
            assertOnReplicas(cluster, keys);

            // a gaining node that never confirms holds the removal until it is forced
            IUpgradeableInstance forced = cluster.get(3);
            String forcedId = hostId(forced);
            forced.shutdown().get();
            cluster.filters().verbs(Verb.REPLICATION_DONE_REQ.id).from(2).to(1).drop();
            CompletableFuture<Void> removal = CompletableFuture.runAsync(() -> cluster.get(1).nodetoolResult("removenode", forcedId).asserts().success());
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
            String status;
            do
            {
                Thread.sleep(500);
                status = cluster.get(1).nodetoolResult("removenode", "status").getStdout();
            }
            while (!status.contains("Waiting for replication confirmation from [/127.0.0.2]") && System.nanoTime() < deadline);
            assertThat(status).contains("Waiting for replication confirmation from [/127.0.0.2]");
            cluster.get(1).nodetoolResult("removenode", "--force", forcedId).asserts().success();
            removal.get(1, TimeUnit.MINUTES);
            cluster.filters().reset();
            assertThat(ClusterUtils.ring(cluster.get(2))).noneMatch(node -> node.getAddress().equals("127.0.0.3"));
        }
    }
}
