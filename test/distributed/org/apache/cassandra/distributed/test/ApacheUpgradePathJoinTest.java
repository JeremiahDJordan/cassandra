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
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode CASSANDRA_4 doesn't join a cluster with nodes of this build that aren't on the
 * Apache upgrade path, at messaging version 12 or above it, nor one whose path has ended.
 */
public class ApacheUpgradePathJoinTest extends TestBaseImpl
{
    // node 4 is pinned to messaging version 12
    private static final String[] MODES = { "CASSANDRA_4", "NONE", "NONE", "NONE", "CASSANDRA_4" };

    @Test
    public void testModeNodeRefusesNodeOutsidePath() throws Throwable
    {
        try (Cluster cluster = Cluster.build(5)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("storage_compatibility_mode", MODES[config.num() - 1]))
                                      .withInstanceInitializer(SAIUtil.pinMessagingVersion(MessagingService.VERSION_40, 4))
                                      .createWithoutStarting())
        {
            cluster.get(1).startup();
            cluster.get(1).shutdown().get();
            cluster.get(1).config().set("storage_compatibility_mode", "UPGRADING");
            cluster.get(1).startup();
            cluster.get(2).startup();
            cluster.get(3).startup();
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(3).shutdown().get();
            cluster.get(4).startup();

            assertThatThrownBy(() -> cluster.get(5).startup())
            .hasMessageContaining("storage_compatibility_mode CASSANDRA_4 can't join this cluster: ")
            .hasMessageContaining("/127.0.0.2:7012 runs messaging version 102 in storage_compatibility_mode NONE, last compatibility mode none")
            .hasMessageContaining("/127.0.0.4:7012 runs messaging version 12 in storage_compatibility_mode NONE")
            .hasMessageContaining("the Apache upgrade path has ended, as no node at messaging version 12 runs Apache Cassandra 4.0 or CASSANDRA_4; start this node in UPGRADING")
            .hasMessageNotContaining("127.0.0.1")
            .hasMessageNotContaining("127.0.0.3");
        }
    }
}
