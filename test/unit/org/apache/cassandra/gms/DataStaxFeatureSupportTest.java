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

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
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
    private static final InetAddressAndPort OLD_PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.98");
    private static final InetAddressAndPort PEER_60 = InetAddressAndPort.getByNameUnchecked("127.0.0.97");

    @After
    public void resetPeer() throws Exception
    {
        // on the gossip stage, which also resets the versions of a node that left
        Stage.GOSSIP.submit(() -> {
            MessagingService.instance().versions.reset(PEER);
            MessagingService.instance().versions.reset(OLD_PEER);
            MessagingService.instance().versions.reset(PEER_60);
        }).get();
    }

    /**
     * The bytes count as DataStax 5.0 does while a node that hasn't left isn't registered at a cluster metadata version
     * and announced a DataStax version before DS 30, or none that is known.
     */
    @Test
    public void testCountsBytesAsDataStax50()
    {
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();

        updateDirectory(directory -> directory.with(new NodeAddresses(PEER), new Location("dc1", "rack1"), NodeVersion.CURRENT));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();

        NodeVersion old = new NodeVersion(new CassandraVersion("5.0.0"), Version.OLD);
        updateDirectory(directory -> directory.withNodeVersion(directory.peerId(PEER), old));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isTrue();
        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_50);
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();
        MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_22);
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isTrue();

        updateDirectory(directory -> directory.withNodeState(directory.peerId(PEER), NodeState.LEFT));
        assertThat(DataStaxFeatureSupport.countsBytesAsDataStax50()).isFalse();
    }

    /**
     * A node that hasn't left is before 5.0 while it announced a messaging version before 5.0, whatever its release
     * version, and then column filters fetch every static column. One registered at a cluster metadata version isn't.
     */
    @Test
    public void testHasNodesBefore50()
    {
        createTable("CREATE TABLE %s (k int, c int, s1 int static, s2 int static, v int, PRIMARY KEY (k, c))");
        TableMetadata table = currentTableMetadata();
        RegularAndStaticColumns queried = RegularAndStaticColumns.builder().add(table.getColumn(ColumnIdentifier.getInterned("s1", false))).build();
        assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isFalse();

        updateDirectory(directory -> directory.with(new NodeAddresses(OLD_PEER), new Location("dc1", "rack1"), NodeVersion.CURRENT));
        assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isFalse();
        NodeVersion old = new NodeVersion(NodeVersion.CURRENT.cassandraVersion, Version.OLD);
        updateDirectory(directory -> directory.withNodeVersion(directory.peerId(OLD_PEER), old));
        assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isFalse();
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_12 })
        {
            MessagingService.instance().versions.set(OLD_PEER, version);
            assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isTrue();
            assertThat(ColumnFilter.selection(table, queried, false).fetchedColumns().statics.size()).isEqualTo(2);
        }
        for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_20, MessagingService.VERSION_60, MessagingService.VERSION_DS_30 })
        {
            MessagingService.instance().versions.set(OLD_PEER, version);
            assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isFalse();
            assertThat(ColumnFilter.selection(table, queried, false).fetchedColumns().statics.size()).isEqualTo(1);
        }

        MessagingService.instance().versions.set(OLD_PEER, MessagingService.VERSION_DS_12);
        updateDirectory(directory -> directory.withNodeState(directory.peerId(OLD_PEER), NodeState.LEFT));
        assertThat(DataStaxFeatureSupport.hasNodesBefore50()).isFalse();
    }

    /**
     * A node that hasn't left runs 6.0 while it's registered at a cluster metadata version and doesn't announce a
     * messaging version before 6.0; one down whose messaging version isn't known counts by its registered version.
     */
    @Test
    public void testNodesBefore60()
    {
        assertThat(DataStaxFeatureSupport.nodesBefore60()).isEmpty();

        updateDirectory(directory -> directory.with(new NodeAddresses(PEER_60), new Location("dc1", "rack1"), NodeVersion.CURRENT));
        assertThat(DataStaxFeatureSupport.nodesBefore60()).isEmpty();
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_22 })
        {
            MessagingService.instance().versions.set(PEER_60, version);
            assertThat(DataStaxFeatureSupport.nodesBefore60()).containsExactly(PEER_60);
        }
        for (int version : new int[]{ MessagingService.VERSION_60, MessagingService.VERSION_DS_30 })
        {
            MessagingService.instance().versions.set(PEER_60, version);
            assertThat(DataStaxFeatureSupport.nodesBefore60()).isEmpty();
        }

        MessagingService.instance().versions.reset(PEER_60);
        NodeVersion old = new NodeVersion(new CassandraVersion("5.0.10"), Version.OLD);
        updateDirectory(directory -> directory.withNodeVersion(directory.peerId(PEER_60), old));
        assertThat(DataStaxFeatureSupport.nodesBefore60()).containsExactly(PEER_60);

        updateDirectory(directory -> directory.withNodeState(directory.peerId(PEER_60), NodeState.LEFT));
        assertThat(DataStaxFeatureSupport.nodesBefore60()).isEmpty();
    }

    private static void updateDirectory(UnaryOperator<Directory> update)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = update.apply(metadata.directory);
        ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
    }
}
