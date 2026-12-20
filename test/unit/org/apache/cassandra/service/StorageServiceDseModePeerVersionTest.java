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

import java.util.List;
import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Outside the DSE modes, the 12 that a node of this software still in DSE_6_8 or DSE_6_9 gossips doesn't lower the
 * version a handshake negotiated with it; any other gossiped version is recorded as it is.
 */
public class StorageServiceDseModePeerVersionTest
{
    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // the gossiper checks that state changes run on the gossip stage; the property is read when the class
        // initialises
        try (WithProperties properties = new WithProperties().set(GOSSIP_DISABLE_THREAD_VALIDATION, true))
        {
            Gossiper.instance.getClass();
        }
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void testPeerInDse6ModeKeepsItsNegotiatedVersion() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.207:7000");
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
            Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), DseCompat.NET_VERSION_PUBLISHED, 2);
            // a peer that gossips no DSE state: the gossiped value is stored as it is
            MessagingService.instance().versions.set(peer, MessagingService.current_version);
            assertThat(recordedVersion(peer)).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);

            // a peer of this software still in DSE_6_8 or DSE_6_9 while the nodes leave the mode
            Gossiper.instance.getEndpointStateForEndpoint(peer)
                             .addApplicationState(ApplicationState.X_11_PADDING, factory().dseState("6.8.1"));
            MessagingService.instance().versions.set(peer, MessagingService.current_version);
            assertThat(recordedVersion(peer)).isEqualTo(MessagingService.current_version);
            // gossip first: 12 is recorded until a handshake says more
            MessagingService.instance().versions.reset(peer);
            assertThat(recordedVersion(peer)).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * In UPGRADING, a peer of this software still in DSE_6_8 or DSE_6_9 with no DSE version to gossip
     * ({@code -Dcassandra.storage_compatibility_mode.dse_version=none}) gossips 12 and this software's release, no DSE
     * state: a version a handshake negotiated is kept too. 12 from a release before 5.0, or in another mode, is stored
     * as it is.
     */
    @Test
    public void testPeerInDse6ModeWithoutDseVersionKeepsItsNegotiatedVersionInUpgrading() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.208:7000");
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            // it gossips this software's release
            Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), DseCompat.NET_VERSION_PUBLISHED, 2);
            MessagingService.instance().versions.set(peer, MessagingService.current_version);
            assertThat(recordedVersion(peer)).isEqualTo(MessagingService.current_version);
            // gossip first: 12 is recorded until a handshake says more
            MessagingService.instance().versions.reset(peer);
            assertThat(recordedVersion(peer)).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);
            // the other modes store 12 as it is
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.NONE, StorageCompatibilityMode.HCD_2))
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                MessagingService.instance().versions.set(peer, MessagingService.current_version);
                assertThat(recordedVersion(peer)).as(mode.name()).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);
            }

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            Gossiper.instance.getEndpointStateForEndpoint(peer)
                             .addApplicationState(ApplicationState.RELEASE_VERSION, factory().releaseVersion("4.0.11"));
            MessagingService.instance().versions.set(peer, MessagingService.current_version);
            assertThat(recordedVersion(peer)).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /** The version recorded for {@code peer} once it restarts with the NET_VERSION its gossip state holds. */
    private static int recordedVersion(InetAddressAndPort peer)
    {
        EndpointState previous = new EndpointState(new HeartBeatState(1, 0));
        previous.markDead(); // onRestart would otherwise first treat the peer as one that went down
        StorageService.instance.onRestart(peer, previous);
        return MessagingService.instance().versions.getRaw(peer);
    }

    private static VersionedValue.VersionedValueFactory factory()
    {
        return new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);
    }
}
