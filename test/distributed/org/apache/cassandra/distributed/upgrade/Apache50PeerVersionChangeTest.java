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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.awaitility.Awaitility.await;

/**
 * The cluster of {@link Apache50ReadRefusalTest}, on its own, as its nodes change versions.
 */
public class Apache50PeerVersionChangeTest extends UpgradeTestBase
{
    /**
     * An in-place rollback keeps version 13. During the roll to UPGRADING the coordinator at 120 reconnects
     * to a replica at 13 without knowing its version, then learns its new version when it too restarts at 120.
     */
    @Test
    public void testPeerVersionChanges() throws Throwable
    {
        try (UpgradeableCluster changing = Apache50ReadRefusalTest.startCluster())
        {
            String or = String.format("SELECT k FROM %s.t WHERE n = 1 OR n = 2", Apache50ReadRefusalTest.KS);
            String like = String.format("SELECT k FROM %s.g WHERE w LIKE 'app%%' ALLOW FILTERING", Apache50ReadRefusalTest.KS);
            String ann = String.format("SELECT k FROM %s.t ORDER BY vec ANN OF [1, 0] LIMIT 3", Apache50ReadRefusalTest.KS);
            List<Object> annKeys = Arrays.asList(2, 1, 0);
            // ANN reads at ONE whatever the consistency level, so a read of every row checks that node 2 is read too
            String scan = String.format("SELECT k FROM %s.t", Apache50ReadRefusalTest.KS);

            Apache50ReadRefusalTest.assertKnownVersion(changing, 1, 2, MessagingService.VERSION_50);

            // node 2 rolls back to Apache Cassandra 5.0
            Apache50ReadRefusalTest.restart(changing, 2, ApacheMixedClusterTestBase.apacheVersion(), "NONE");
            Apache50ReadRefusalTest.assertKnownVersion(changing, 1, 2, MessagingService.VERSION_50);
            Assertions.assertThatThrownBy(() -> changing.coordinator(1).execute(or, ConsistencyLevel.ALL)).hasMessageContaining("The OR operator");
            Assertions.assertThat(Apache50ReadRefusalTest.keys(changing.coordinator(1).execute(ann, ConsistencyLevel.ALL))).isEqualTo(annKeys);
            Assertions.assertThat(changing.coordinator(1).execute(scan, ConsistencyLevel.ALL).length).isEqualTo(4);

            for (int node = 2; node <= 3; node++)
                Apache50ReadRefusalTest.restart(changing, node, CURRENT_VERSION, "CASSANDRA_5");
            Apache50ReadRefusalTest.restart(changing, 1, CURRENT_VERSION, "UPGRADING");
            Apache50ReadRefusalTest.assertKnownVersion(changing, 1, 2, MessagingService.VERSION_50);
            int key = Apache50ReadRefusalTest.keyWithReplicas(changing, 1, 2);

            // a new connection to node 2, whose version node 1 doesn't know before the handshake
            InetSocketAddress node2 = changing.get(2).broadcastAddress();
            ((IInvokableInstance) changing.get(1)).runOnInstance(() -> {
                MessagingService messaging = MessagingService.instance();
                InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(node2);
                // Gossip can reopen a connection while the old one is closing.
                messaging.outboundSink.clear();
                messaging.outboundSink.add((message, to, type) -> !to.equals(endpoint));
                try
                {
                    messaging.closeOutboundNow(endpoint);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> !messaging.channelManagers.containsKey(endpoint));
                    messaging.versions.reset(endpoint);
                }
                finally
                {
                    messaging.outboundSink.clear();
                }
            });
            Assertions.assertThat(Apache50ReadRefusalTest.keys(changing.coordinator(1).execute(ann, ConsistencyLevel.ALL))).isEqualTo(annKeys);
            Assertions.assertThat(changing.coordinator(1).execute(scan, ConsistencyLevel.ALL).length).isEqualTo(4);

            checkReplica(changing, key, "before");
            // An outbound handshake negotiates the connection version without restoring the gossip entry.
            Assertions.assertThat(connectionVersions(changing)).contains(MessagingService.VERSION_50);
            Apache50ReadRefusalTest.restart(changing, 2, CURRENT_VERSION, "UPGRADING");
            Apache50ReadRefusalTest.assertKnownVersion(changing, 1, 2, MessagingService.VERSION_DS_30);
            checkReplica(changing, key, "after");
            Assertions.assertThat(connectionVersions(changing)).containsOnly(MessagingService.VERSION_DS_30);

            Apache50ReadRefusalTest.restart(changing, 3, CURRENT_VERSION, "UPGRADING");
            for (int node = 1; node <= 3; node++)
                Apache50ReadRefusalTest.restart(changing, node, CURRENT_VERSION, "NONE");
            for (int node = 1; node <= 3; node++)
            {
                changing.coordinator(node).execute(or, ConsistencyLevel.ALL);
                changing.coordinator(node).execute(like, ConsistencyLevel.ALL);
            }
        }
    }

    private static List<Integer> connectionVersions(UpgradeableCluster cluster)
    {
        InetSocketAddress node2 = cluster.get(2).broadcastAddress();
        return ((IInvokableInstance) cluster.get(1)).callOnInstance(() -> {
            List<Integer> versions = new ArrayList<>();
            MessagingService.instance().forEachConnectionVersion(InetAddressAndPort.getByAddress(node2), versions::add);
            return versions;
        });
    }

    private static void checkReplica(UpgradeableCluster cluster, int key, String value)
    {
        String table = Apache50ReadRefusalTest.KS + ".g";
        cluster.coordinator(1).execute("UPDATE " + table + " SET w2 = ? WHERE k = ?", ConsistencyLevel.ALL, value, key);
        String read = "SELECT w2 FROM " + table + " WHERE k = ?";
        Assertions.assertThat(cluster.get(2).executeInternal(read, key)[0][0]).isEqualTo(value);
        Assertions.assertThat(cluster.coordinator(1).execute(read, ConsistencyLevel.ALL, key)[0][0]).isEqualTo(value);
    }
}
