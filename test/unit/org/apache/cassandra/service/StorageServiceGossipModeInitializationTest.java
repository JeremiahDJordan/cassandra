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

import java.lang.reflect.Field;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Startup;
import org.apache.cassandra.tcm.listeners.UpgradeMigrationListener;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The host id in system.local of a node in gossip mode while the metadata service is initialized.
 */
public class StorageServiceGossipModeInitializationTest
{
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort peer;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        peer = InetAddressAndPort.getByName("127.0.0.2");
        StorageServiceGossipModeHostIdTest.setGossipModeMetadata(ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), LOCAL_HOST_ID, peer, UUID.randomUUID()));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLocalHostIdOnReceivedInitialization() throws Exception
    {
        // a node notified of the initialization by the elected one keeps system.local's host id until it applies it
        Field initiator = Election.class.getDeclaredField("initiator");
        initiator.setAccessible(true);
        AtomicReference<CMSInitializationRequest.Initiator> reference = (AtomicReference<CMSInitializationRequest.Initiator>) initiator.get(Election.instance);
        reference.set(new CMSInitializationRequest.Initiator(peer, UUID.randomUUID()));
        try
        {
            Message<LogState> notification = Message.builder(Verb.TCM_NOTIFY_REQ, LogState.EMPTY).from(peer).build();
            new LogState.LogNotifyHandler(ClusterMetadataService.instance().log()).doVerb(notification);
            assertEquals(LOCAL_HOST_ID, SystemKeyspace.getLocalHostId());
        }
        finally
        {
            reference.set(null);
            SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        }
    }

    @Test
    public void testLocalHostIdOnAppliedInitialization()
    {
        ClusterMetadata gossip = ClusterMetadata.current();
        NodeId nodeId = gossip.myNodeId();
        UpgradeMigrationListener listener = new UpgradeMigrationListener();
        try
        {
            // PRE_INITIALIZE_CMS, then INITIALIZE_CMS
            ClusterMetadata preInitialized = gossip.forceEpoch(Epoch.FIRST);
            listener.notifyPostCommit(gossip, preInitialized, false);
            assertEquals(LOCAL_HOST_ID, SystemKeyspace.getLocalHostId());
            listener.notifyPostCommit(preInitialized, gossip.forceEpoch(Epoch.FIRST.nextEpoch()), false);
            assertEquals(nodeId.toUUID(), SystemKeyspace.getLocalHostId());

            // catching up from gossip mode with a snapshot
            SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
            listener.notifyPostCommit(gossip, gossip.forceEpoch(Epoch.create(5)), true);
            assertEquals(nodeId.toUUID(), SystemKeyspace.getLocalHostId());

            // the log replayed at startup, or caught up by a new node, leaves system.local to the startup check
            SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
            listener.notifyPostCommit(new ClusterMetadata(DatabaseDescriptor.getPartitioner()), gossip.forceEpoch(Epoch.create(5)), true);
            assertEquals(LOCAL_HOST_ID, SystemKeyspace.getLocalHostId());

            // system.local holding the id of another node, as one that took this node's address
            UUID otherHostId = UUID.randomUUID();
            SystemKeyspace.setLocalHostId(otherHostId);
            listener.notifyPostCommit(gossip, gossip.forceEpoch(Epoch.create(5)), true);
            assertEquals(otherHostId, SystemKeyspace.getLocalHostId());
        }
        finally
        {
            SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        }
    }

    @Test
    public void testLocalHostIdCheckedAtStartup()
    {
        ClusterMetadata initialized = ClusterMetadata.current().forceEpoch(Epoch.create(5));
        NodeId nodeId = initialized.myNodeId();
        try
        {
            // the node stopped after it applied the initialization, before it recorded its node id
            Startup.checkLocalHostId(initialized);
            assertEquals(nodeId.toUUID(), SystemKeyspace.getLocalHostId());

            // a node that took the address of another one
            SystemKeyspace.setLocalHostId(UUID.randomUUID());
            assertThatThrownBy(() -> Startup.checkLocalHostId(initialized)).isInstanceOf(IllegalStateException.class)
                                                                         .hasMessageContaining("NodeId does not match locally set one");
        }
        finally
        {
            SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        }
    }

    @Test
    public void testStartupAfterSnapshotCatchUp()
    {
        // a node that caught up from gossip mode with a snapshot alone has no log entries
        assertFalse(SystemKeyspaceStorage.hasAnyEpoch());
        SystemKeyspace.storeSnapshot(Epoch.create(5), ByteBufferUtil.bytes(0));
        try
        {
            assertTrue(SystemKeyspaceStorage.hasAnyEpoch());
        }
        finally
        {
            QueryProcessor.executeInternal("DELETE FROM system.metadata_snapshots WHERE epoch = 5");
        }
    }
}
