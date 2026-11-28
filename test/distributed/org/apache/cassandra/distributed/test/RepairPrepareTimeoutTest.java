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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallbacks;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.Instance.deserializeMessage;
import static org.apache.cassandra.net.Verb.PREPARE_MSG;
import static org.apache.cassandra.net.Verb.REPAIR_RSP;

/**
 * With repair retries disabled, prepare fails after request_timeout while the PREPARE_MSG callback stays registered
 * until repair_prepare_message_timeout. The tests complete that callback after prepare has failed.
 */
public class RepairPrepareTimeoutTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void setup() throws IOException
    {
        CLUSTER = init(Cluster.build(2)
                              .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                          .set("request_timeout", "1000ms")
                                                          .set("repair_prepare_message_timeout", "60000ms"))
                              .start());
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
    }

    @AfterClass
    public static void teardown()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Before
    public void before()
    {
        CLUSTER.filters().reset();
    }

    @Test
    public void testPrepareTimeoutAfterPrepareFailed()
    {
        long prepareId = failPrepareWithoutReplyFromNode2();
        InetSocketAddress node2 = CLUSTER.get(2).broadcastAddress();
        CLUSTER.get(1).runOnInstance(() -> {
            InetAddressAndPort peer = InetAddressAndPort.getByAddress(node2);
            RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(prepareId, peer);
            Assert.assertNotNull(info);
            info.callback.onFailure(peer, RequestFailureReason.TIMEOUT);
        });
    }

    @Test
    public void testPrepareResponseAfterPrepareFailed()
    {
        long prepareId = failPrepareWithoutReplyFromNode2();
        InetSocketAddress node2 = CLUSTER.get(2).broadcastAddress();
        CLUSTER.get(1).runOnInstance(() -> {
            InetAddressAndPort peer = InetAddressAndPort.getByAddress(node2);
            RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(prepareId, peer);
            Assert.assertNotNull(info);
            info.callback.onResponse(Message.builder(REPAIR_RSP, NoPayload.noPayload).from(peer).build());
        });
    }

    private static long failPrepareWithoutReplyFromNode2()
    {
        AtomicLong prepareId = new AtomicLong();
        CLUSTER.filters().outbound().verbs(PREPARE_MSG.id).from(1).to(2).messagesMatching((from, to, message) -> {
            prepareId.set(CLUSTER.get(1).callOnInstance(() -> deserializeMessage(message).id()));
            return true;
        }).drop();
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE, "tbl").asserts().failure().errorContains("Did not get replies from all endpoints.");
        return prepareId.get();
    }
}
