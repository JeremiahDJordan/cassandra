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
import org.apache.cassandra.distributed.api.IInvokableInstance;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node on the DSE upgrade path refuses incremental repair as coordinator and as participant, and runs full and
 * preview repairs.
 */
public class DseModeRepairTest extends TestBaseImpl
{
    @Test
    public void testIncrementalRepairRefused() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2).withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", "DSE_6_8")).start())
        {
            for (IInvokableInstance instance : cluster)
            {
                instance.executeInternal("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
                instance.executeInternal("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int) WITH id = 5a1c395e-b41f-11e5-9f22-ba0be0483c18");
            }
            cluster.get(1).executeInternal("INSERT INTO ks.tbl (pk, v) VALUES (1, 1)");

            cluster.get(1).nodetoolResult("repair", "ks").asserts().failure()
                   .errorContains("Incremental repair isn't available in storage_compatibility_mode DSE_6_8 until every node runs in storage_compatibility_mode NONE; run a full repair (nodetool repair --full)");
            cluster.get(1).nodetoolResult("repair", "--full", "ks").asserts().success();
            assertRows(cluster.get(2).executeInternal("SELECT pk, v FROM ks.tbl"), row(1, 1));
            cluster.get(1).nodetoolResult("repair", "--validate", "ks").asserts().success();

            // node 2 runs in UPGRADING after DSE_6_8, node 1 in NONE
            restart(cluster.get(2), "UPGRADING");
            restart(cluster.get(1), "UPGRADING");
            restart(cluster.get(1), "NONE");
            long mark = cluster.get(2).logs().mark();
            cluster.get(1).nodetoolResult("repair", "ks").asserts().failure();
            assertThat(cluster.get(2).logs().grep(mark, "Rejecting repair .*: Incremental repair isn't available in storage_compatibility_mode UPGRADING after DSE_6_8").getResult()).isNotEmpty();
            cluster.get(1).nodetoolResult("repair", "--full", "ks").asserts().success();

            restart(cluster.get(2), "NONE");
            cluster.get(1).nodetoolResult("repair", "ks").asserts().success();
        }
    }

    private static void restart(IInvokableInstance node, String mode) throws Exception
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode);
        node.startup();
    }
}
