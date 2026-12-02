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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * Gossip endpoint states of the nodes of the gossip-mode tests, with Murmur3 tokens.
 */
final class GossipStates
{
    private static final VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);

    private GossipStates()
    {
    }

    /** A node in NORMAL with the tokens, in rack1 of the datacenter, on the release and messaging version. */
    static EndpointState normal(int generation, UUID hostId, String datacenter, String releaseVersion, int messagingVersion, long... tokenValues)
    {
        List<Token> tokens = new ArrayList<>();
        for (long token : tokenValues)
            tokens.add(t(token));
        EndpointState state = new EndpointState(new HeartBeatState(generation, 0));
        state.addApplicationState(ApplicationState.HOST_ID, vvf.hostId(hostId));
        state.addApplicationState(ApplicationState.DC, vvf.datacenter(datacenter));
        state.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));
        state.addApplicationState(ApplicationState.RELEASE_VERSION, vvf.releaseVersion(releaseVersion));
        state.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(messagingVersion));
        state.addApplicationState(ApplicationState.TOKENS, vvf.tokens(tokens));
        state.addApplicationState(ApplicationState.STATUS_WITH_PORT, vvf.normal(tokens));
        return state;
    }

    /** A copy of the state with the status. */
    static EndpointState withStatus(EndpointState state, VersionedValue status)
    {
        EndpointState copy = new EndpointState(state);
        copy.addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
        return copy;
    }

    static void put(InetAddressAndPort endpoint, EndpointState state)
    {
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.endpointStateMap.put(endpoint, state));
    }

    static Token t(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
