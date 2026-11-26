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

package org.apache.cassandra.service.paxos;

import java.net.UnknownHostException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Paxos tells the peers that don't run Paxos v2 by the messaging version they announced.
 */
public class PaxosPeerVersionTest
{
    private static Replica hcd1Peer;
    private static Replica dse68Peer;
    private static Replica apache4Peer;
    private static Replica modernPeer;
    private static Replica unknownPeer;

    @BeforeClass
    public static void setUpClass() throws UnknownHostException
    {
        DatabaseDescriptor.daemonInitialization();

        hcd1Peer = peer("127.0.0.10", MessagingService.VERSION_DS_12);
        dse68Peer = peer("127.0.0.11", MessagingService.VERSION_DSE_68);
        apache4Peer = peer("127.0.0.12", MessagingService.VERSION_40);
        modernPeer = peer("127.0.0.13", MessagingService.VERSION_DS_20);
        unknownPeer = full(InetAddressAndPort.getByName("127.0.0.14"));
    }

    @Test
    public void testIsOldParticipant()
    {
        assertTrue(Paxos.isOldParticipant(hcd1Peer));
        assertTrue(Paxos.isOldParticipant(dse68Peer));
        assertFalse(Paxos.isOldParticipant(apache4Peer));
        assertFalse(Paxos.isOldParticipant(modernPeer));
        assertFalse(Paxos.isOldParticipant(unknownPeer));
    }

    @Test
    public void testValidatePeerCompatibility()
    {
        assertFalse(PaxosRepair.validatePeerCompatibility(Directory.EMPTY, hcd1Peer));
        assertFalse(PaxosRepair.validatePeerCompatibility(Directory.EMPTY, dse68Peer));
        assertTrue(PaxosRepair.validatePeerCompatibility(Directory.EMPTY, apache4Peer));
        assertTrue(PaxosRepair.validatePeerCompatibility(Directory.EMPTY, modernPeer));
        assertFalse(PaxosRepair.validatePeerCompatibility(Directory.EMPTY, unknownPeer));
    }

    /**
     * A peer whose messaging version isn't known runs Paxos v2 if it registered at a cluster metadata version, and the
     * version a peer announced comes first.
     */
    @Test
    public void testValidatePeerCompatibilityByRegisteredVersion()
    {
        NodeVersion old = new NodeVersion(new CassandraVersion("5.0.0"), Version.OLD);
        assertTrue(PaxosRepair.validatePeerCompatibility(register(unknownPeer, NodeVersion.CURRENT), unknownPeer));
        assertFalse(PaxosRepair.validatePeerCompatibility(register(unknownPeer, old), unknownPeer));
        assertFalse(PaxosRepair.validatePeerCompatibility(register(hcd1Peer, NodeVersion.CURRENT), hcd1Peer));
    }

    private static Directory register(Replica peer, NodeVersion version)
    {
        return Directory.EMPTY.with(new NodeAddresses(peer.endpoint()), new Location("dc1", "rack1"), version);
    }

    private static Replica peer(String address, int messagingVersion) throws UnknownHostException
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        MessagingService.instance().versions.set(endpoint, messagingVersion);
        return full(endpoint);
    }
}
