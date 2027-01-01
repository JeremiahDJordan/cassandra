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

package org.apache.cassandra.service.paxos.cleanup;

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.schema.TableId;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PaxosCleanupSessionTest
{
    private static InetAddressAndPort first;
    private static InetAddressAndPort second;

    @BeforeClass
    public static void setUp() throws UnknownHostException
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
        first = InetAddressAndPort.getByName("127.0.0.1");
        second = InetAddressAndPort.getByName("127.0.0.2");
        // the gossiper only tells its subscribers about registered nodes
        ClusterMetadataTestHelper.register(first);
        ClusterMetadataTestHelper.register(second);
    }

    @Test
    public void testDeathOfEndpointInProgress()
    {
        PaxosCleanupSession session = startSession();
        markDead(first);
        assertTrue(session.isDone());
        assertFalse(session.isSuccess());
    }

    @Test
    public void testDeathOfPendingEndpoint()
    {
        PaxosCleanupSession session = startSession();
        markDead(second);
        assertTrue(session.isDone());
        assertFalse(session.isSuccess());
    }

    @Test
    public void testDeathOfFinishedEndpoint()
    {
        PaxosCleanupSession session = startSession();
        session.finish(first, PaxosCleanupResponse.success(session.session));
        markDead(first);
        assertFalse(session.isDone());
        session.finish(second, PaxosCleanupResponse.success(session.session));
        assertTrue(session.isSuccess());
    }

    private static void markDead(InetAddressAndPort endpoint)
    {
        EndpointState state = new EndpointState(new HeartBeatState(0, 0));
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.markDead(endpoint, state));
    }

    private static PaxosCleanupSession startSession()
    {
        SharedContext ctx = SharedContext.Global.instance.withMessaging(Mockito.mock(MessageDelivery.class));
        PaxosCleanupSession session = new PaxosCleanupSession(ctx, Arrays.asList(first, second), TableId.generate(), Collections.emptyList(), false);
        session.run();
        assertFalse(session.isDone());
        return session;
    }
}
