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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Initializations of the metadata service of a cluster upgraded from DataStax 5.0 that fail for a node, and their
 * retries.
 */
public class MetadataServiceInitializationRetryUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * An attempt with a node down since a schema change it missed fails without that node's answer. An attempt without
     * an answer from one node is aborted, which unfences the nodes it prepared; the next attempt matches every node by
     * the host id it had before.
     */
    @Test
    public void testRetryAfterAbort() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            Map<Integer, String> hostIds = new HashMap<>();
            for (int n = 1; n <= 3; n++)
                hostIds.put(n, hostId(cluster.get(n)));

            // the schema agreement wait skips a node down since before a schema change, which then doesn't answer
            cluster.get(3).shutdown().get();
            List<String> tables = new ArrayList<>();
            createTable(cluster, 1, tables);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.3:7012]");
            restart(cluster, 3, CURRENT_VERSION, "NONE");
            assertTables(cluster, tables);

            cluster.filters().verbs(Verb.TCM_INIT_MIG_RSP.id).from(3).to(1).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure()
                   .errorContains("Did not get response from [/127.0.0.3:7012]");
            for (int n = 1; n <= 3; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                await().atMost(1, TimeUnit.MINUTES).until(() -> !isMigrating(node));
            }
            createTable(cluster, 3, tables);
            // nothing of the aborted attempt changed how a node knows the others
            for (int n = 1; n <= 3; n++)
            {
                String expected = hostIds.get(n);
                String address = cluster.get(n).config().broadcastAddress().getAddress().getHostAddress();
                for (int m = 1; m <= 3; m++)
                {
                    String hostId = ((IInvokableInstance) cluster.get(m)).callOnInstance(() -> {
                        ClusterMetadata metadata = ClusterMetadata.current();
                        NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
                        return metadata.directory.hostId(id).toString();
                    });
                    assertThat(hostId).describedAs("host id of node %s on node %s", n, m).isEqualTo(expected);
                }
            }

            cluster.filters().reset();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertTables(cluster, tables);
        }
    }
}
