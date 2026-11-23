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

import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.utils.CassandraVersion;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class GossipCMSListenerTest
{
    private static VersionedValue.VersionedValueFactory vvf;

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.prepareServerNoRegister();
        vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
    }

    @Test
    public void testVersionFollowsMessagingVersionChange() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        NodeId nodeId = registerUpgradedPeer(peer);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);

        GossipCMSListener listener = new GossipCMSListener();
        VersionedValue pinned = vvf.networkVersion(MessagingService.VERSION_DS_21);
        epState.addApplicationState(ApplicationState.NET_VERSION, pinned);
        listener.onChange(peer, ApplicationState.NET_VERSION, pinned);
        assertFalse(ClusterMetadata.current().directory.versions.get(nodeId).isUpgraded());

        VersionedValue upgraded = vvf.networkVersion(MessagingService.VERSION_DS_30);
        epState.addApplicationState(ApplicationState.NET_VERSION, upgraded);
        listener.onChange(peer, ApplicationState.NET_VERSION, upgraded);
        assertTrue(ClusterMetadata.current().directory.versions.get(nodeId).isUpgraded());
    }

    @Test
    public void testVersionFollowsMessagingVersionWithoutReleaseVersion() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.3");
        NodeId nodeId = registerUpgradedPeer(peer);
        CassandraVersion releaseVersion = ClusterMetadata.current().directory.versions.get(nodeId).cassandraVersion;

        // a new gossip generation of the peer, whose release version hasn't arrived yet
        EndpointState restarted = new EndpointState(new HeartBeatState(2, 0));
        for (Map.Entry<ApplicationState, VersionedValue> state : Gossiper.instance.getEndpointStateForEndpoint(peer).states())
        {
            if (state.getKey() != ApplicationState.RELEASE_VERSION)
                restarted.addApplicationState(state.getKey(), state.getValue());
        }
        restarted.addApplicationState(ApplicationState.NET_VERSION, vvf.networkVersion(MessagingService.VERSION_DS_21));

        new GossipCMSListener().onJoin(peer, restarted);
        NodeVersion version = ClusterMetadata.current().directory.versions.get(nodeId);
        assertFalse(version.isUpgraded());
        assertEquals(releaseVersion, version.cassandraVersion);
    }

    private static NodeId registerUpgradedPeer(InetAddressAndPort peer)
    {
        Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), MessagingService.VERSION_DS_30, 1);
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(peer);
        epState.addApplicationState(ApplicationState.DC, vvf.datacenter("dc1"));
        epState.addApplicationState(ApplicationState.RACK, vvf.rack("rack1"));

        ClusterMetadata metadata = GossipHelper.fromEndpointStates(Collections.singletonMap(peer, epState),
                                                                   DatabaseDescriptor.getPartitioner(),
                                                                   DistributedSchema.empty());
        LocalLog log = LocalLog.logSpec()
                               .withInitialState(new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP))
                               .createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        ClusterMetadataService.instance().setFromGossip(metadata);

        NodeId nodeId = metadata.directory.peerId(peer);
        assertTrue(ClusterMetadata.current().directory.versions.get(nodeId).isUpgraded());
        return nodeId;
    }
}
