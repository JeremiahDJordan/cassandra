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

package org.apache.cassandra.tcm.migration;

import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.AtomicLongBackedProcessor;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Which nodes can initialize the CMS of a cluster in gossip mode
 */
public class ElectionPrepareTest
{
    private static final UUID HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort sender;

    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        sender = InetAddressAndPort.getByName("127.0.0.2");
    }

    @Before
    public void setUp()
    {
        MessagingService.instance().outboundSink.add((message, to, type) -> {
            sent.add(message);
            return false;
        });
    }

    @After
    public void tearDown() throws IOException
    {
        MessagingService.instance().outboundSink.clear();
        CMSInitializationRequest.Initiator initiator = Election.instance.initiator();
        if (initiator != null)
            Election.instance.abortHandler.doVerb(Message.builder(Verb.TCM_ABORT_MIG, initiator).from(sender).build());
    }

    @Test
    public void testJoinedNode() throws IOException
    {
        testPrepare(directory(NodeState.JOINED, HOST_ID), directory(NodeState.JOINED, HOST_ID), true);
    }

    @Test
    public void testUnknownNode() throws IOException
    {
        testPrepare(new Directory(), directory(NodeState.JOINED, HOST_ID), false);
    }

    @Test
    public void testLeftNode() throws IOException
    {
        testPrepare(directory(NodeState.LEFT, HOST_ID), directory(NodeState.JOINED, HOST_ID), false);
    }

    @Test
    public void testNodeWithoutData() throws IOException
    {
        testPrepare(directory(NodeState.JOINED, HOST_ID), new Directory(), false);
    }

    @Test
    public void testOtherNodeWithSameAddress() throws IOException
    {
        testPrepare(directory(NodeState.JOINED, HOST_ID), directory(NodeState.JOINED, UUID.randomUUID()), false);
    }

    private void testPrepare(Directory own, Directory senders, boolean accepted) throws IOException
    {
        setGossipMode(own);
        CMSInitializationRequest.Initiator initiator = new CMSInitializationRequest.Initiator(sender, UUID.randomUUID());
        CMSInitializationRequest request = new CMSInitializationRequest(initiator, senders, ClusterMetadata.current().tokenMap, UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(sender).build());

        assertEquals(1, sent.size());
        assertEquals(accepted ? Verb.TCM_INIT_MIG_RSP : Verb.FAILURE_RSP, sent.get(0).verb());
        if (accepted)
            assertEquals(initiator, Election.instance.initiator());
        else
            assertNull(Election.instance.initiator());
    }

    private static Directory directory(NodeState state, UUID hostId)
    {
        return new Directory().withNonUpgradedNode(new NodeAddresses(sender), new Location("dc1", "rack1"), NodeVersion.CURRENT, state, hostId);
    }

    private static void setGossipMode(Directory directory)
    {
        ClusterMetadata initial = new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceEpoch(Epoch.UPGRADE_STARTUP);
        LocalLog log = LocalLog.logSpec().withInitialState(initial).createLog();
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(new ClusterMetadataService(new UniformRangePlacement(),
                                                                      MetadataSnapshots.NO_OP,
                                                                      log,
                                                                      new AtomicLongBackedProcessor(log, true),
                                                                      Commit.Replicator.NO_OP,
                                                                      false));
        log.readyUnchecked();
        ClusterMetadataService.instance().setFromGossip(initial.transformer().with(directory).build().metadata.forceEpoch(Epoch.UPGRADE_GOSSIP));
    }
}
