/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.upgrade;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;

import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SCHEMA_DELAY_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.ClusterUtils.start;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopAbrupt;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Replacement of a 5.0 node in HCD_1 while the other nodes run DataStax 4.0.
 */
public class DataStax40ReplaceNodeUpgradeTest extends DataStax40UpgradeTestBase
{
    @Test
    public void testReplaceOnlyUpgradedNode() throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(2);
        try (UpgradeableCluster cluster = init(clusterBuilder(2, dataStax40Version())
                                               .withTokenSupplier(node -> tokens.token(node == 3 ? 2 : node))
                                               .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                               .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            stopAbrupt(cluster, cluster.get(2));

            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("storage_compatibility_mode", "HCD_1").set("auto_bootstrap", true);
            IUpgradeableInstance replacement = cluster.bootstrap(config, CURRENT_VERSION);
            // a 5.0 node doesn't pull the schema of a 4.0 node, and no other node is up
            assertThatThrownBy(() -> start(replacement, properties -> properties.set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.2")
                                                                                .set(BOOTSTRAP_SCHEMA_DELAY_MS, 10_000L)
                                                                                .set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true)))
            .hasMessageContaining("Could not get the schema");
        }
    }
}
