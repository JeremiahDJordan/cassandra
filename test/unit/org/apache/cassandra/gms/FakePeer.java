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
package org.apache.cassandra.gms;

import java.net.UnknownHostException;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.membership.Location;

/**
 * A fake peer in the ring of a single-node test, to test the checks of {@link DataStaxFeatureSupport}: its messaging
 * version is the one {@link MessagingService} knows, and the failure detector reads its liveness from its gossip state.
 * The peer can't be sent any message. It starts with an unknown messaging version, and with a gossip state that isn't
 * alive. Closing it removes it.
 */
public class FakePeer implements AutoCloseable
{
    public final InetAddressAndPort address;

    public FakePeer(String address) throws UnknownHostException
    {
        this(address, DatabaseDescriptor.getLocator().local());
    }

    public FakePeer(String address, Location location) throws UnknownHostException
    {
        this.address = InetAddressAndPort.getByName(address);
        ClusterMetadataTestHelper.addEndpoint(this.address, DatabaseDescriptor.getPartitioner().getRandomToken(), location);
        // the cluster metadata listener makes the joined peer known to Nodes
        ClusterMetadataTestHelper.awaitLegacyStateListener();
        // joining gives the peer a gossip state that is alive
        alive(false);
    }

    public FakePeer messagingVersion(int version)
    {
        MessagingService.instance().versions.set(address, version);
        return this;
    }

    /**
     * Forgets the messaging version of the peer, as a restart of this node does: messaging versions are only kept in
     * memory.
     */
    public FakePeer forgetMessagingVersion()
    {
        MessagingService.instance().versions.reset(address);
        return this;
    }

    public FakePeer alive(boolean alive)
    {
        if (alive)
            state().markAlive();
        else
            state().markDead();
        return this;
    }

    private EndpointState state()
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(address);
        if (state == null)
        {
            state = new EndpointState(new HeartBeatState(1));
            state.markDead();
            Gossiper.instance.endpointStateMap.put(address, state);
        }
        return state;
    }

    @Override
    public void close()
    {
        ClusterMetadataTestHelper.removeEndpoint(address, true);
        ClusterMetadataTestHelper.unregister(address);
        MessagingService.instance().versions.reset(address);
        Gossiper.instance.endpointStateMap.remove(address);
    }

    @Override
    public String toString()
    {
        return address.toString();
    }
}
