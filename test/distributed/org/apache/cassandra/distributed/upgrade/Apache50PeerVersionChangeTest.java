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
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Uninterruptibles;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;

/**
 * The cluster of {@link Apache50ReadRefusalTest}, on its own, as its nodes change versions.
 */
public class Apache50PeerVersionChangeTest extends UpgradeTestBase
{
    /**
     * A coordinator of this release learns that a peer runs Apache Cassandra 5.0 again after the peer rolls back to it,
     * and over a new connection without knowing its version first, and reads ANN queries and DataStax-only filters
     * accordingly. Once every node has moved through UPGRADING to NONE, every coordinator accepts OR and LIKE.
     */
    @Test
    public void testPeerVersionChanges() throws Throwable
    {
        try (UpgradeableCluster changing = Apache50ReadRefusalTest.startCluster())
        {
            String or = String.format("SELECT k FROM %s.t WHERE n = 1 OR n = 2", Apache50ReadRefusalTest.KS);
            String like = String.format("SELECT k FROM %s.t WHERE a LIKE 'app%%' ALLOW FILTERING", Apache50ReadRefusalTest.KS);
            String ann = String.format("SELECT k FROM %s.t ORDER BY vec ANN OF [1, 0] LIMIT 3", Apache50ReadRefusalTest.KS);
            List<Object> annKeys = Arrays.asList(2, 1, 0);
            // ANN reads at ONE whatever the consistency level, so a read of every row checks that node 2 is read too
            String scan = String.format("SELECT k FROM %s.t", Apache50ReadRefusalTest.KS);

            // node 2 rolls back to Apache Cassandra 5.0
            Apache50ReadRefusalTest.restart(changing, 2, ApacheMixedClusterTestBase.apacheVersion(), "NONE");
            Apache50ReadRefusalTest.assertKnownVersion(changing, 1, 2, MessagingService.VERSION_50);
            Assertions.assertThatThrownBy(() -> changing.coordinator(1).execute(or, ConsistencyLevel.ALL)).hasMessageContaining("The OR operator");
            Assertions.assertThat(Apache50ReadRefusalTest.keys(changing.coordinator(1).execute(ann, ConsistencyLevel.ALL))).isEqualTo(annKeys);
            Assertions.assertThat(changing.coordinator(1).execute(scan, ConsistencyLevel.ALL).length).isEqualTo(4);

            // a new connection to node 2, whose version node 1 doesn't know before the handshake
            InetSocketAddress node2 = changing.get(2).broadcastAddress();
            ((IInvokableInstance) changing.get(1)).runOnInstance(() -> {
                MessagingService.instance().outboundSink.clear();
                InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(node2);
                MessagingService.instance().closeOutboundNow(endpoint);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (MessagingService.instance().channelManagers.containsKey(endpoint) && System.nanoTime() < deadline)
                    Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
                Assertions.assertThat(MessagingService.instance().channelManagers).doesNotContainKey(endpoint);
                MessagingService.instance().versions.reset(endpoint);
            });
            Assertions.assertThat(Apache50ReadRefusalTest.keys(changing.coordinator(1).execute(ann, ConsistencyLevel.ALL))).isEqualTo(annKeys);
            Assertions.assertThat(changing.coordinator(1).execute(scan, ConsistencyLevel.ALL).length).isEqualTo(4);

            // every node moves to this release, then through UPGRADING to NONE
            for (int node = 2; node <= 3; node++)
                Apache50ReadRefusalTest.restart(changing, node, CURRENT_VERSION, "CASSANDRA_5");
            restartThroughUpgradingToNone(changing, IUpgradeableInstance::startup, 1, 2, 3);
            for (int node = 1; node <= 3; node++)
            {
                changing.coordinator(node).execute(or, ConsistencyLevel.ALL);
                changing.coordinator(node).execute(like, ConsistencyLevel.ALL);
            }
        }
    }
}
