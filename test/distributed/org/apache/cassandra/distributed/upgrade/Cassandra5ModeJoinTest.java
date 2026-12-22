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

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode CASSANDRA_5 doesn't join a cluster whose Apache nodes are still in CASSANDRA_4,
 * at messaging version 12.
 */
public class Cassandra5ModeJoinTest extends ApacheMixedClusterTestBase
{
    @Test
    public void testModeNodeRefusesApacheNodeInCassandra4() throws Throwable
    {
        try (UpgradeableCluster cluster = UpgradeableCluster.build(1)
                                                           .withVersion(apacheVersion())
                                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(2))
                                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(2, "dc0", "rack0"))
                                                           .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                                       .set("storage_compatibility_mode", "CASSANDRA_4"))
                                                           .start())
        {
            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("storage_compatibility_mode", "CASSANDRA_5")
                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            IUpgradeableInstance mode = cluster.bootstrap(config, CURRENT_VERSION);
            assertThatThrownBy(() -> mode.startup(cluster))
            .hasMessageContaining("Nodes at messaging version 12 are in the cluster: ")
            .hasMessageMatching("(?s).*/127\\.0\\.0\\.1:7012 \\(.*messaging version 12, release 5\\.0\\.\\S+\\).*")
            .hasMessageContaining("storage_compatibility_mode CASSANDRA_5 starts from Apache Cassandra 5.0.9 or later in storage_compatibility_mode NONE");
        }
    }
}
