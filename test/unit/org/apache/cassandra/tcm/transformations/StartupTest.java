/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tcm.transformations;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tcm.Startup.apacheNodeWithoutV11;
import static org.apache.cassandra.tcm.Startup.checkMetadataMode;
import static org.apache.cassandra.tcm.membership.MembershipUtils.futureVersion;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class StartupTest
{
    private static final Location LOCATION = new Location("dc", "rack");

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testEmptyDirectoryUsesConfiguredMode()
    {
        StorageCompatibilityMode previous = StorageCompatibilityMode.current();
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_6, StorageCompatibilityMode.UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                ClusterMetadata metadata = new ClusterMetadata(Murmur3Partitioner.instance);
                assertEquals(mode == StorageCompatibilityMode.CASSANDRA_6 ? Version.V11 : Version.DS_1_V11, metadata.directory.commonSerializationVersion);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
    }

    @Test
    public void checkApacheUpgradeMode() throws UnknownHostException
    {
        NodeId one = new NodeId(1);
        NodeId two = new NodeId(2);
        NodeVersion apache = new NodeVersion(new CassandraVersion("6.0.0"), Version.V11);
        UUID localHostId = UUID.randomUUID();
        Directory mixed = Directory.EMPTY
                           .unsafeWithNodeForTesting(one, new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1")), LOCATION, apache)
                           .withNodeState(one, NodeState.JOINED)
                           .unsafeWithNodeForTesting(two, new NodeAddresses(InetAddressAndPort.getByName("127.0.0.2")), LOCATION, NodeVersion.CURRENT)
                           .withNodeState(two, NodeState.JOINED);
        checkMetadataMode(mixed, StorageCompatibilityMode.CASSANDRA_6, localHostId);
        checkMetadataMode(mixed, StorageCompatibilityMode.UPGRADING, localHostId);
        assertThatThrownBy(() -> checkMetadataMode(mixed, StorageCompatibilityMode.NONE, localHostId))
        .hasMessageContaining("If every node already runs in UPGRADING or NONE")
        .hasMessageContaining("restart in UPGRADING to catch up")
        .hasMessageContaining("start once in CASSANDRA_6")
        .hasMessageContaining("nodetool drain");

        assertThatThrownBy(() -> checkMetadataMode(mixed, StorageCompatibilityMode.NONE, null))
        .hasMessageContaining("Start in CASSANDRA_6")
        .hasMessageNotContaining("nodetool drain");

        Directory upgraded = mixed.withNodeState(one, NodeState.LEFT);
        checkMetadataMode(upgraded, StorageCompatibilityMode.UPGRADING, localHostId);
        checkMetadataMode(upgraded, StorageCompatibilityMode.NONE, localHostId);
        assertThatThrownBy(() -> checkMetadataMode(upgraded, StorageCompatibilityMode.CASSANDRA_6, localHostId)).hasMessageContaining("1011");
    }

    @Test
    public void findsApacheNodesWithoutV11() throws UnknownHostException
    {
        NodeId peer = new NodeId(1);
        NodeId self = new NodeId(2);
        NodeVersion withoutV11 = new NodeVersion(new CassandraVersion("6.0.0-alpha3"), Version.V10);
        NodeVersion withV11 = new NodeVersion(new CassandraVersion("6.0.0"), Version.V11);
        Directory directory = Directory.EMPTY
                              .unsafeWithNodeForTesting(peer, new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1")), LOCATION, withoutV11)
                              .withNodeState(peer, NodeState.JOINED)
                              .unsafeWithNodeForTesting(self, new NodeAddresses(InetAddressAndPort.getByName("127.0.0.2")), LOCATION, withoutV11)
                              .withNodeState(self, NodeState.JOINED);

        // this node may come from any Apache version
        for (UUID localHostId : new UUID[]{ self.toUUID(), null })
            assertThat(apacheNodeWithoutV11(directory, localHostId)).isEqualTo(peer);
        assertThat(apacheNodeWithoutV11(directory.withNodeVersion(peer, withV11), self.toUUID())).isNull();
        assertThat(apacheNodeWithoutV11(directory.withNodeState(peer, NodeState.LEFT), self.toUUID())).isNull();

        // a DataStax node in CASSANDRA_6, one with another release name, and a 5.0 node that was down when the service was initialized
        for (NodeVersion other : new NodeVersion[]{ new NodeVersion(new CassandraVersion("6.0.0.0"), Version.V10),
                                                    new NodeVersion(new CassandraVersion("6.0.0"), Version.DS_1),
                                                    new NodeVersion(new CassandraVersion("5.0.4"), Version.OLD) })
            assertThat(apacheNodeWithoutV11(directory.withNodeVersion(peer, other), self.toUUID())).isNull();
    }

    /**
     * Tests that the Startup transformation rejects downgrading a node to a version
     * that cannot read cluster metadata.
     */
    @Test
    public void rejectsDowngrade() throws UnknownHostException
    {
        NodeId nodeId = new NodeId(1);
        NodeAddresses addresses = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1"));

        Directory directory = Directory.EMPTY
                              .unsafeWithNodeForTesting(nodeId, addresses, LOCATION, NodeVersion.CURRENT)
                              .withNodeState(nodeId, NodeState.JOINED);

        ClusterMetadata metadata = ClusterMetadataTestHelper.minimalForTesting(Murmur3Partitioner.instance)
                                                            .transformer()
                                                            .with(directory)
                                                            .build().metadata;

        assertEquals("commonSerializationVersion should be CURRENT_METADATA_VERSION",
                     NodeVersion.CURRENT_METADATA_VERSION, metadata.directory.commonSerializationVersion);

        // Try to "downgrade" the node to V3 (simulating restart with older binary)
        NodeVersion downgradedVersion = new NodeVersion(NodeVersion.CURRENT.cassandraVersion, Version.V3);
        Startup startup = new Startup(nodeId, addresses, downgradedVersion);

        Transformation.Result result = startup.execute(metadata);

        assertTrue("Startup should be rejected for downgrade to lower serialization version", result.isRejected());
        assertEquals(ExceptionCode.INVALID, result.rejected().code);
    }

    /**
     * Tests that the Startup transformation allows a node to restart with equal or higher
     * serialization version.
     */
    @Test
    public void allowsEqualOrHigherSerializationVersion() throws UnknownHostException
    {
        NodeId nodeId = new NodeId(1);
        NodeAddresses addresses = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1"));
        NodeVersion v3 = new NodeVersion(NodeVersion.CURRENT.cassandraVersion, Version.V3);

        Directory directory = Directory.EMPTY
                              .unsafeWithNodeForTesting(nodeId, addresses, LOCATION, v3)
                              .withNodeState(nodeId, NodeState.JOINED);

        ClusterMetadata metadata = ClusterMetadataTestHelper.minimalForTesting(Murmur3Partitioner.instance)
                                                            .transformer()
                                                            .with(directory)
                                                            .build().metadata;

        assertEquals("commonSerializationVersion should be V3", Version.V3, metadata.directory.commonSerializationVersion);

        // Startup with higher version - should succeed
        Startup startupHigher = new Startup(nodeId, addresses, NodeVersion.CURRENT);

        Transformation.Result resultHigher = startupHigher.execute(metadata);
        assertTrue("Startup should succeed for higher serialization version", resultHigher.isSuccess());

        // Startup with equal version - should succeed
        Startup startupEqual = new Startup(nodeId, addresses, v3);

        Transformation.Result resultEqual = startupEqual.execute(metadata);
        assertTrue("Startup should succeed for equal serialization version", resultEqual.isSuccess());
    }

    @Test
    public void rejectsVersionBelowFutureMinimum() throws IOException
    {
        NodeId nodeId = new NodeId(1);
        NodeAddresses addresses = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1"));
        Directory directory = Directory.EMPTY
                              .unsafeWithNodeForTesting(nodeId, addresses, LOCATION, futureVersion())
                              .withNodeState(nodeId, NodeState.JOINED);
        ClusterMetadata metadata = ClusterMetadataTestHelper.minimalForTesting(Murmur3Partitioner.instance)
                                                            .transformer()
                                                            .with(directory)
                                                            .build().metadata;

        // every node has a later version than this one knows: it can write its own, but nodes at it can't join
        assertEquals(NodeVersion.CURRENT_METADATA_VERSION, metadata.directory.commonSerializationVersion);
        Transformation.Result startup = new Startup(nodeId, addresses, NodeVersion.CURRENT).execute(metadata);
        assertTrue(startup.isRejected());
        NodeAddresses joining = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.2"));
        Transformation.Result register = new Register(joining, LOCATION, NodeVersion.CURRENT).execute(metadata);
        assertTrue(register.isRejected());
    }

    @Test
    public void rejectsFutureVersionBelowLaterFutureMinimum() throws IOException
    {
        NodeId nodeId = new NodeId(1);
        NodeAddresses addresses = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1"));
        Directory directory = Directory.EMPTY
                              .unsafeWithNodeForTesting(nodeId, addresses, LOCATION, futureVersion(2))
                              .withNodeState(nodeId, NodeState.JOINED);
        ClusterMetadata metadata = ClusterMetadataTestHelper.minimalForTesting(Murmur3Partitioner.instance)
                                                            .transformer()
                                                            .with(directory)
                                                            .build().metadata;

        // both versions are unknown to this node, which decides as the nodes that know them do
        assertTrue(new Startup(nodeId, addresses, futureVersion(1)).execute(metadata).isRejected());
        assertTrue(new Startup(nodeId, addresses, futureVersion(2)).execute(metadata).isSuccess());
        NodeAddresses joining = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.2"));
        Transformation.Result register = new Register(joining, LOCATION, futureVersion(1)).execute(metadata);
        assertTrue(register.isRejected());
        assertEquals("Cannot register node: this node's metadata serialization version V" + (NodeVersion.CURRENT.serializationVersion + 1) +
                     " is lower than the cluster's minimum required version V" + (NodeVersion.CURRENT.serializationVersion + 2) + ".",
                     register.rejected().reason.substring(0, register.rejected().reason.indexOf('.') + 1));
    }
}
