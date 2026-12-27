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

package org.apache.cassandra.tcm.listeners;

import java.io.IOException;
import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;
import org.apache.cassandra.tcm.migration.Election;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class UpgradeMigrationListenerTest
{
    /**
     * A node that takes part in the initialization of the CMS gets the metadata from a peer, and not with the notification
     */
    @Test
    public void testCatchUpEndsMigration() throws IOException
    {
        ServerTestUtils.prepareServerNoRegister();
        MessagingService.instance().outboundSink.add((message, to, type) -> false);
        InetAddressAndPort initiator = InetAddressAndPort.getByName("127.0.0.2");
        ClusterMetadata metadata = ClusterMetadata.current();
        CMSInitializationRequest request = new CMSInitializationRequest(new CMSInitializationRequest.Initiator(initiator, UUID.randomUUID()),
                                                                        metadata.directory, metadata.tokenMap, UUID.randomUUID());
        Election.instance.prepareHandler.doVerb(Message.builder(Verb.TCM_INIT_MIG_REQ, request).from(initiator).build());
        assertTrue(Election.instance.isMigrating());

        new UpgradeMigrationListener().notifyPostCommit(metadata.forceEpoch(Epoch.UPGRADE_GOSSIP), metadata.forceEpoch(Epoch.create(5)), true);
        assertFalse(Election.instance.isMigrating());
    }
}
