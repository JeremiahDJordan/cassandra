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

import java.util.function.UnaryOperator;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThat;

public class DataStaxFeatureSupportTest extends CQLTester
{
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.99");

    @After
    public void resetPeer()
    {
        MessagingService.instance().versions.reset(PEER);
    }

    /**
     * The bytes count as DataStax 5.0 does while a node that hasn't left announced a DataStax version before DS 30, or,
     * with no version known, isn't registered at a cluster metadata version.
     */
    @Test
    public void testCountsBytesAsDataStax50()
    {
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();

        updateDirectory(directory -> directory.with(new NodeAddresses(PEER), new Location("dc1", "rack1"), NodeVersion.CURRENT));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();
        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_21);
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isTrue();
        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_30);
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();
        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_60);
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();

        MessagingService.instance().versions.reset(PEER);
        NodeVersion old = new NodeVersion(new CassandraVersion("5.0.0"), Version.OLD);
        updateDirectory(directory -> directory.withNodeVersion(directory.peerId(PEER), old));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isTrue();

        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_21);
        updateDirectory(directory -> directory.withNodeState(directory.peerId(PEER), NodeState.LEFT));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();
    }

    private static void updateDirectory(UnaryOperator<Directory> update)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = update.apply(metadata.directory);
        ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
    }
}
