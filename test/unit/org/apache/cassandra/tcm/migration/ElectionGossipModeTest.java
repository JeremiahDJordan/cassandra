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

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageServiceGossipModeHostIdTest;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.listeners.UpgradeMigrationListener;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The metadata service election as seen by a node in gossip mode, from a joined node and from a node outside the
 * directory.
 */
public class ElectionGossipModeTest
{
    private static final UUID LOCAL_HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort member;
    private static InetAddressAndPort nonMember;
    private static InetAddressAndPort left;

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
        member = InetAddressAndPort.getByName("127.0.0.2");
        nonMember = InetAddressAndPort.getByName("127.0.0.3");
        left = InetAddressAndPort.getByName("127.0.0.4");
    }

    @Before
    public void setUp()
    {
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        EndpointState leftState = StorageServiceGossipModeHostIdTest.gossipState(left, UUID.randomUUID());
        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        leftState.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                      vvf.left(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken()), Gossiper.computeExpireTime()));
        StorageServiceGossipModeHostIdTest.setGossipModeMetadataFromStates(ImmutableMap.of(local, StorageServiceGossipModeHostIdTest.gossipState(local, LOCAL_HOST_ID),
                                                                                           member, StorageServiceGossipModeHostIdTest.gossipState(member, UUID.randomUUID()),
                                                                                           left, leftState));
        assertEquals(NodeState.LEFT, ClusterMetadata.current().directory.peerState(left));
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            sent.add(message);
            return false;
        });
    }

    @After
    @SuppressWarnings("unchecked")
    public void tearDown() throws Exception
    {
        MessagingService.instance().outboundSink.clear();
        Field initiator = Election.class.getDeclaredField("initiator");
        initiator.setAccessible(true);
        ((AtomicReference<CMSInitializationRequest.Initiator>) initiator.get(Election.instance)).set(null);
        SystemKeyspace.setLocalHostId(LOCAL_HOST_ID);
    }

    @Test
    public void testPrepareFromMember() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertEquals(initiator, Election.instance.initiator());
        assertTrue(Election.instance.isMigrating());
        assertEquals(1, sent.size());
        assertEquals(Verb.TCM_INIT_MIG_RSP, sent.get(0).verb());
    }

    @Test
    public void testPrepareFromNonMemberRefused() throws Exception
    {
        prepare(nonMember);
        assertNull(Election.instance.initiator());
        assertEquals(1, sent.size());
        assertEquals(Verb.FAILURE_RSP, sent.get(0).verb());

        // a joined node can still initiate
        CMSInitializationRequest.Initiator initiator = prepare(member);
        assertEquals(initiator, Election.instance.initiator());
    }

    @Test
    public void testPrepareFromLeftNodeRefused() throws Exception
    {
        prepare(left);
        assertNull(Election.instance.initiator());
        assertEquals(1, sent.size());
        assertEquals(Verb.FAILURE_RSP, sent.get(0).verb());
    }

    @Test
    public void testPrepareFromFreshNodeAtJoinedAddressRefused() throws Exception
    {
        // a node started with no data at the address of a joined node
        prepare(member, new ClusterMetadata(DatabaseDescriptor.getPartitioner()).directory);
        assertNull(Election.instance.initiator());

        // a replacement at the same address, with another host id
        Directory replacement = new Directory().withNonUpgradedNode(new NodeAddresses(member), new Location("dc1", "rack1"),
                                                                    NodeVersion.CURRENT, NodeState.JOINED, UUID.randomUUID());
        prepare(member, replacement);
        assertNull(Election.instance.initiator());
        assertEquals(2, sent.size());
        sent.forEach(message -> assertEquals(Verb.FAILURE_RSP, message.verb()));
    }

    @Test
    public void testNotificationFromNonMemberIgnored() throws Exception
    {
        CMSInitializationRequest.Initiator initiator = prepare(member);
        sent.clear();
        ClusterMetadata initialized = ClusterMetadata.current().forceEpoch(Epoch.create(5));
        for (InetAddressAndPort from : new InetAddressAndPort[]{ nonMember, left })
        {
            Message<LogState> notification = Message.builder(Verb.TCM_NOTIFY_REQ, new LogState(initialized, ImmutableList.of())).from(from).build();
            new LogState.LogNotifyHandler(ClusterMetadataService.instance().log()).doVerb(notification);
            assertFalse(ClusterMetadataService.instance().log().highestPending().isPresent());
            assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
            assertEquals(initiator, Election.instance.initiator());
        }
        assertEquals(2, sent.size());
        sent.forEach(message -> assertEquals(Verb.FAILURE_RSP, message.verb()));
    }

    @Test
    public void testMigrationCompleteOnceInitializationEnacted() throws Exception
    {
        prepare(member);
        new LogState.LogNotifyHandler(ClusterMetadataService.instance().log()).doVerb(Message.builder(Verb.TCM_NOTIFY_REQ, LogState.EMPTY).from(member).build());
        assertTrue(Election.instance.isMigrating());

        // PRE_INITIALIZE_CMS, then INITIALIZE_CMS
        ClusterMetadata gossip = ClusterMetadata.current();
        ClusterMetadata preInitialized = gossip.forceEpoch(Epoch.FIRST);
        UpgradeMigrationListener listener = new UpgradeMigrationListener();
        listener.notifyPostCommit(gossip, preInitialized, false);
        assertTrue(Election.instance.isMigrating());
        listener.notifyPostCommit(preInitialized, gossip.forceEpoch(Epoch.FIRST.nextEpoch()), false);
        assertFalse(Election.instance.isMigrating());
    }

    private static CMSInitializationRequest.Initiator prepare(InetAddressAndPort from) throws Exception
    {
        return prepare(from, ClusterMetadata.current().directory);
    }

    /**
     * Sends a prepare from the given endpoint carrying the given directory as the initiator's.
     */
    private static CMSInitializationRequest.Initiator prepare(InetAddressAndPort from, Directory directory) throws Exception
    {
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(from, UUID.randomUUID()),
                                                                        directory,
                                                                        ClusterMetadata.current().tokenMap,
                                                                        UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(from).build());
        return request.initiator;
    }
}
