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

package org.apache.cassandra.distributed.test.dsecompat;

import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.assertj.core.api.Assertions.assertThat;

/** Outside the DSE modes, a node starts from the answers of its shadow round without the gossip states of DSE nodes. */
@Category(SlowDseUpgradeTests.class)
public class DseShadowRoundStateTest extends TestBaseImpl
{
    /**
     * A restart whose shadow round answers with a DSE state at the node's own address, with its host id and the token
     * of another node, leaves that node and the restarted node their tokens.
     */
    @Test
    public void testDseStateAtOwnAddressTakesNoToken() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withTokenSupplier(evenlyDistributedTokens(3, 1))
                                           .withNodeIdTopology(singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(c -> c.with(GOSSIP, NETWORK).set("storage_compatibility_mode", "HCD_2"))
                                           .start()))
        {
            IInvokableInstance restarting = cluster.get(3);
            String owner = address(cluster.get(2));
            String self = address(restarting);
            String ownerToken = cluster.get(2).config().getString("initial_token");
            String selfToken = restarting.config().getString("initial_token");
            String hostId = restarting.callOnInstance(() -> SystemKeyspace.getLocalHostId().toString());
            restarting.shutdown().get();

            // node 1, the seed the shadow round asks
            cluster.get(1).runOnInstance(() -> {
                InetAddressAndPort endpoint = endpoint(self);
                int generation = Gossiper.instance.getEndpointStateForEndpoint(endpoint).getHeartBeatState().getGeneration() + 1;
                VersionedValue.VersionedValueFactory values = StorageService.instance.valueFactory;
                List<Token> tokens = Collections.singletonList(token(ownerToken));
                Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
                states.put(ApplicationState.NET_VERSION, values.networkVersion(DseCompat.DSE_681_VERSION));
                states.put(ApplicationState.HOST_ID, values.hostId(UUID.fromString(hostId)));
                states.put(ApplicationState.RELEASE_VERSION, values.releaseVersion("4.0.0.6865"));
                states.put(ApplicationState.DC, values.datacenter(DatabaseDescriptor.getLocalDataCenter()));
                states.put(ApplicationState.RACK, values.rack(DatabaseDescriptor.getLocator().local().rack));
                states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, values.internalAddressAndPort(endpoint));
                states.put(ApplicationState.TOKENS, values.tokens(tokens));
                states.put(ApplicationState.STATUS_WITH_PORT, values.normal(tokens));
                states.put(ApplicationState.STATUS, values.normal(tokens));
                EndpointState state = new EndpointState(new HeartBeatState(generation, 1), states);
                state.markDead();
                Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.endpointStateMap.put(endpoint, state));
            });
            restarting.startup();

            restarting.runOnInstance(() -> {
                assertThat(ownsAlone(owner, ownerToken)).isTrue();
                assertThat(ownsAlone(self, selfToken)).isTrue();
                assertThat(SystemKeyspace.getSavedTokens()).containsExactly(token(selfToken));
            });
        }
    }

    /** Whether the node at {@code address} owns {@code token} alone and is the replica of that token for reads and writes. */
    private static boolean ownsAlone(String address, String token)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        ReplicationParams replication = Keyspace.open(KEYSPACE).getMetadata().params.replication;
        InetAddressAndPort endpoint = endpoint(address);
        NodeId id = metadata.directory.peerId(endpoint);
        Token owned = token(token);
        return id != null
               && metadata.tokenMap.tokens(id).equals(Collections.singletonList(owned))
               && metadata.placements().get(replication).reads.forToken(owned).get().contains(endpoint)
               && metadata.placements().get(replication).writes.forToken(owned).get().contains(endpoint);
    }

    private static Token token(String token)
    {
        return DatabaseDescriptor.getPartitioner().getTokenFactory().fromString(token);
    }

    private static String address(IInvokableInstance node)
    {
        InetSocketAddress address = node.config().broadcastAddress();
        return address.getAddress().getHostAddress() + ':' + address.getPort();
    }

    private static InetAddressAndPort endpoint(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }
}
