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
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Replacements driven by nodes of this release before the metadata service is initialized.
 */
public class GossipTopologyDriveReplaceTest extends GossipTopologyDriveTestBase
{
    @Test
    public void testReplace() throws Throwable
    {
        try (UpgradeableCluster cluster = cluster(4))
        {
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));

            // another address
            IUpgradeableInstance replaced = cluster.get(3);
            replaced.shutdown().get();
            IInstanceConfig config = newNode(cluster, "HCD_2");
            IUpgradeableInstance replacement;
            try (Workload workload = new Workload(cluster, 1000);
                 WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.3"))
            {
                replacement = bootstrap(cluster, config);
                keys.addAll(workload.stop());
            }
            ClusterUtils.awaitRingJoin(cluster.get(1), replacement);
            String replacedToken = ClusterUtils.getTokens(replaced).get(0);
            assertThat(ClusterUtils.ring(cluster.get(1))).anyMatch(node -> node.getAddress().equals("127.0.0.5") && node.getToken().equals(replacedToken))
                                                          .noneMatch(node -> node.getAddress().equals("127.0.0.3"));
            assertOnReplicas(cluster, keys);

            // the same address, the node's data lost; its first stream fails, and a restart completes the replacement
            Faults.failStreams("127.0.0.2", 1);
            IUpgradeableInstance lost = cluster.get(2);
            String hostId = hostId(lost);
            lost.shutdown().get();
            wipe(lost);
            try (Workload workload = new Workload(cluster, 10_000);
                 WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.2"))
            {
                lost.config().set("auto_bootstrap", true);
                lost.startup();
                ClusterUtils.recordOwnMessagingVersions(cluster);
                assertThat(lost.nodetoolResult("bootstrap", "resume", "--force").getError())
                .hasMessageContaining("resumes when the node is restarted");
                lost.shutdown().get();
                lost.startup();
                ClusterUtils.recordOwnMessagingVersions(cluster);
                keys.addAll(workload.stop());
            }
            assertThat(Faults.streams("127.0.0.2")).isEqualTo(1);
            // the replacement keeps the replaced node's host id, as in DataStax 5.0
            assertThat(hostId(lost)).isEqualTo(hostId);
            assertThat(location(cluster.get(1), "127.0.0.2")).isEqualTo("datacenter0/rack0");
            assertThat(location(lost, "127.0.0.2")).isEqualTo("datacenter0/rack0");
            assertOnReplicas(cluster, keys);
        }
    }
}
