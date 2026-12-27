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

package org.apache.cassandra.tcm.log;

import java.io.IOException;
import java.util.UUID;

import com.google.common.collect.ImmutableList;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.tcm.transformations.TriggerSnapshot;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Which cluster metadata a node in gossip mode takes from others
 */
public class GossipModeLogTest
{
    private static final UUID HOST_ID = UUID.randomUUID();
    private static final UUID NODE_ID = new NodeId(1).toUUID();
    private static final Epoch SNAPSHOT = Epoch.create(5);

    private static InetAddressAndPort local;
    private static InetAddressAndPort other;

    @BeforeClass
    public static void setUpClass() throws IOException
    {
        ServerTestUtils.prepareServerNoRegister();
        local = FBUtilities.getBroadcastAddressAndPort();
        other = InetAddressAndPort.getByName("127.0.0.2");
    }

    @Before
    public void setUp()
    {
        SystemKeyspace.setLocalHostId(HOST_ID);
        MessagingService.instance().outboundSink.add((message, to, type) -> false);
    }

    @After
    public void tearDown()
    {
        MessagingService.instance().outboundSink.clear();
    }

    @Test
    public void testOwnCluster()
    {
        assertEquals(SNAPSHOT, epochAfter(HOST_ID, snapshot(local, HOST_ID)));
    }

    @Test
    public void testOwnClusterAtOtherAddress()
    {
        assertEquals(SNAPSHOT, epochAfter(HOST_ID, snapshot(other, HOST_ID)));
    }

    @Test
    public void testOtherCluster()
    {
        assertIgnored(HOST_ID, snapshot(other, UUID.randomUUID()));
        assertIgnored(HOST_ID, snapshot(other, NODE_ID));
        assertIgnored(HOST_ID, snapshot(local, NODE_ID));
    }

    /**
     * This node has the data of another cluster, but the address of a node of this one
     */
    @Test
    public void testOtherStoredHostId()
    {
        assertIgnored(UUID.randomUUID(), snapshot(local, UUID.randomUUID()));
        UUID gossiped = UUID.randomUUID();
        assertIgnored(gossiped, snapshot(local, gossiped));
    }

    /**
     * The CMS was initialized while this node was down, and the others gossip its node id as its host id
     */
    @Test
    public void testGossipedNodeId()
    {
        assertEquals(SNAPSHOT, epochAfter(NODE_ID, snapshot(local, HOST_ID)));
        assertIgnored(NODE_ID, snapshot(other, NODE_ID));
        assertIgnored(NODE_ID, snapshot(local, NODE_ID));
    }

    /**
     * This node has stored its node id, but the initialization isn't enacted yet, or it was stopped before
     */
    @Test
    public void testStoredAndGossipedNodeId()
    {
        SystemKeyspace.setLocalHostId(NODE_ID);
        assertEquals(SNAPSHOT, epochAfter(HOST_ID, snapshot(local, HOST_ID)));
        assertEquals(SNAPSHOT, epochAfter(NODE_ID, snapshot(local, HOST_ID)));
        assertIgnored(NODE_ID, snapshot(other, UUID.randomUUID()));
        assertIgnored(NODE_ID, snapshot(other, NODE_ID));
        assertIgnored(NODE_ID, snapshot(local, NODE_ID));
    }

    @Test
    public void testNoStoredHostId()
    {
        QueryProcessor.executeInternal("DELETE host_id FROM system.local WHERE key = 'local'");
        assertEquals(SNAPSHOT, epochAfter(HOST_ID, snapshot(local, HOST_ID)));
        assertIgnored(HOST_ID, snapshot(other, NODE_ID));
    }

    @Test
    public void testSnapshotEntry()
    {
        assertEquals(SNAPSHOT, epochAfter(HOST_ID, entry(SNAPSHOT, new ForceSnapshot(metadata(local, HOST_ID, SNAPSHOT)))));
        assertIgnored(HOST_ID, entry(SNAPSHOT, new ForceSnapshot(metadata(other, NODE_ID, SNAPSHOT))));
    }

    @Test
    public void testEntriesWithoutMetadata()
    {
        assertIgnored(HOST_ID, entry(Epoch.FIRST, PreInitialize.withFirstCMS(other, "dc1")));
        assertIgnored(HOST_ID, entry(Epoch.create(3), TriggerSnapshot.instance));
    }

    @Test
    public void testNotificationFromOtherCluster() throws IOException
    {
        testIgnoredNotification(snapshot(other, NODE_ID));
    }

    @Test
    public void testEmptyNotification() throws IOException
    {
        testIgnoredNotification(LogState.EMPTY);
    }

    private static void testIgnoredNotification(LogState logState) throws IOException
    {
        CMSInitializationRequest.Initiator initiator = new CMSInitializationRequest.Initiator(other, UUID.randomUUID());
        CMSInitializationRequest request = new CMSInitializationRequest(initiator, new Directory(), ClusterMetadata.current().tokenMap, UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(other).build());

        LocalLog log = gossipModeLog(HOST_ID);
        new LogState.LogNotifyHandler(log).doVerb(Message.builder(Verb.TCM_NOTIFY_REQ, logState).from(other).build());
        assertEquals(Epoch.UPGRADE_GOSSIP, log.metadata().epoch);
        assertEquals(initiator, Election.instance.initiator());
        Election.instance.abortHandler.doVerb(Message.builder(Verb.TCM_ABORT_MIG, initiator).from(other).build());
    }

    private static void assertIgnored(UUID gossipedHostId, LogState logState)
    {
        LocalLog log = gossipModeLog(gossipedHostId);
        log.append(logState);
        assertEquals(Epoch.UPGRADE_GOSSIP, log.metadata().epoch);
        assertEquals(0, log.pendingBufferSize());
        assertFalse(log.hasGaps());
    }

    private static Epoch epochAfter(UUID gossipedHostId, LogState logState)
    {
        LocalLog log = gossipModeLog(gossipedHostId);
        log.append(logState);
        return log.metadata().epoch;
    }

    private static LocalLog gossipModeLog(UUID gossipedHostId)
    {
        ClusterMetadata initial = new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP);
        LocalLog log = LocalLog.logSpec().withInitialState(initial).sync().createLog();
        log.readyUnchecked();
        log.unsafeSetCommittedFromGossip(metadata(local, gossipedHostId, Epoch.UPGRADE_GOSSIP));
        return log;
    }

    private static LogState snapshot(InetAddressAndPort endpoint, UUID hostId)
    {
        return new LogState(metadata(endpoint, hostId, SNAPSHOT), ImmutableList.of());
    }

    private static LogState entry(Epoch epoch, Transformation transformation)
    {
        return LogState.of(new Entry(Entry.Id.NONE, epoch, transformation));
    }

    /**
     * Metadata with a single node, which has the node id 1
     */
    private static ClusterMetadata metadata(InetAddressAndPort endpoint, UUID hostId, Epoch epoch)
    {
        Directory directory = new Directory().withNonUpgradedNode(new NodeAddresses(endpoint), new Location("dc1", "rack1"),
                                                                  NodeVersion.CURRENT, NodeState.JOINED, hostId);
        return new ClusterMetadata(DatabaseDescriptor.getPartitioner()).transformer().with(directory).build().metadata.forceEpoch(epoch);
    }
}
