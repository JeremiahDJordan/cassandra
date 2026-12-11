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

package org.apache.cassandra.service;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in a DSE mode takes the saved peers of the mode's DSE release for nodes that speak the 3.0.14 dialect.
 */
public class DseModePeerVersionsTest extends CQLTester
{
    private final StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testSavedPeers() throws Exception
    {
        InetAddressAndPort dse68 = savedPeer("127.0.0.11", "4.0.0.6866");
        InetAddressAndPort dse69 = savedPeer("127.0.0.12", "4.0.0.6926");
        InetAddressAndPort current = savedPeer("127.0.0.13", "5.0.0");
        InetAddressAndPort otherDse69 = savedPeer("127.0.0.14", "4.0.0.6926");

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        StorageService.seedDsePeerVersions();
        assertThat(MessagingService.instance().versions.knows(dse68)).isFalse();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        StorageService.seedDsePeerVersions();
        assertThat(MessagingService.instance().versions.get(dse68)).isEqualTo(MessagingService.VERSION_3014);
        assertThat(MessagingService.instance().versions.knows(dse69)).isFalse();
        assertThat(MessagingService.instance().versions.knows(current)).isFalse();

        // a version the node knows is kept
        MessagingService.instance().versions.set(dse69, MessagingService.VERSION_40);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        StorageService.seedDsePeerVersions();
        assertThat(MessagingService.instance().versions.get(dse69)).isEqualTo(MessagingService.VERSION_40);
        assertThat(MessagingService.instance().versions.get(otherDse69)).isEqualTo(MessagingService.VERSION_3014);
        assertThat(MessagingService.instance().versions.knows(current)).isFalse();
    }

    private static InetAddressAndPort savedPeer(String address, String release) throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName(address);
        Nodes.peers().update(peer, info -> info.setReleaseVersion(new CassandraVersion(release)), true);
        MessagingService.instance().versions.reset(peer);
        return peer;
    }
}
