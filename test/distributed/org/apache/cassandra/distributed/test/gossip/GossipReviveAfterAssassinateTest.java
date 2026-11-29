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
package org.apache.cassandra.distributed.test.gossip;

import java.net.InetSocketAddress;

import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Gossip doesn't revive a node that the cluster metadata has as left, as after its assassination, nor give it a status
 * other than left, which it still sets.
 */
@RequiresClusterMetadataService
public class GossipReviveAfterAssassinateTest extends TestBaseImpl
{
    @Test
    public void testReviveOfAssassinatedNodeIsRefused() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(config -> config.with(NETWORK, GOSSIP)).start()))
        {
            InetSocketAddress assassinated = cluster.get(3).broadcastAddress();
            cluster.get(3).shutdown().get();
            cluster.get(1).nodetoolResult("assassinate", assassinated.getHostString()).asserts().success();

            cluster.get(1).acceptsOnInstance((InetSocketAddress address) -> {
                InetAddressAndPort endpoint = InetAddressAndPort.getByAddress(address);
                Directory directory = ClusterMetadata.current().directory;
                assertThat(directory.peerState(directory.peerId(endpoint))).isEqualTo(NodeState.LEFT);
                assertThat(Gossiper.instance.getEndpointStateForEndpoint(endpoint)).isNotNull();

                String peer = endpoint.getHostAddressAndPort();
                assertThat(onGossipStage(() -> Gossiper.instance.reviveEndpoint(peer))).hasMessageContaining("left the cluster metadata");
                assertThat(onGossipStage(() -> Gossiper.instance.unsafeSetEndpointState(peer, "hibernate"))).hasMessageContaining("left the cluster metadata");

                assertThat(onGossipStage(() -> Gossiper.instance.unsafeSetEndpointState(peer, "left"))).isNull();
                assertThat(Gossiper.instance.getEndpointStateForEndpoint(endpoint).getStatus()).isEqualTo(VersionedValue.STATUS_LEFT);
                Directory after = ClusterMetadata.current().directory;
                assertThat(after.peerState(after.peerId(endpoint))).isEqualTo(NodeState.LEFT);
            }).accept(assassinated);
        }
    }

    /** Runs the call on the gossip stage, as gossip changes are, and returns what it threw. */
    private static Throwable onGossipStage(Throwables.ThrowingRunnable call)
    {
        return FBUtilities.waitOnFuture(Stage.GOSSIP.executor().submit(() -> {
            try
            {
                call.run();
                return null;
            }
            catch (Exception e)
            {
                return e;
            }
        }));
    }
}
