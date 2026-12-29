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

package org.apache.cassandra.gms;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.ConnectionType;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.gms.ApplicationState.DC;
import static org.apache.cassandra.gms.ApplicationState.HOST_ID;
import static org.apache.cassandra.gms.ApplicationState.RACK;
import static org.apache.cassandra.gms.ApplicationState.RELEASE_VERSION;
import static org.apache.cassandra.gms.ApplicationState.TOKENS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class NewGossiperTest
{
    static Set<InetAddressAndPort> fakePeers = new HashSet<>();
    static
    {
        for (int i = 1; i < 21; i++) // we require 10% of nodes to respond, so for two responses we need a cluster with 20 nodes
            fakePeers.add(InetAddressAndPort.getByNameUnchecked("127.0.0." + i));
    }

    @Test
    public void mergeTest()
    {
        ServerTestUtils.prepareServerNoRegister();

        Random r = new Random(System.currentTimeMillis());
        for (int i = 0; i < 5000; i++)
        {
            NewGossiper.ShadowRoundHandler srh = new NewGossiper.ShadowRoundHandler(fakePeers, new NoOpMessageDelivery());
            srh.doShadowRound();
            Map<InetAddressAndPort, EndpointState> firstResp = buildEpstates(fakePeers, r);
            srh.onAck(InetAddressAndPort.getByNameUnchecked("127.0.0.1"), firstResp);
            Map<InetAddressAndPort, EndpointState> secondResp = buildEpstates(fakePeers, r);
            srh.onAck(InetAddressAndPort.getByNameUnchecked("127.0.0.2"), secondResp);
            srh.onAck(InetAddressAndPort.getByNameUnchecked("127.0.0.3"), secondResp);
            srh.onAck(InetAddressAndPort.getByNameUnchecked("127.0.0.4"), secondResp);
            NewGossiper.ShadowRound round = srh.snapshot(false);
            assertEquals(4, round.answered.size());
            verifyResult(round.states, firstResp, secondResp);
        }
    }

    private static void verifyResult(Map<InetAddressAndPort, EndpointState> result,
                                     Map<InetAddressAndPort, EndpointState> firstResp,
                                     Map<InetAddressAndPort, EndpointState> secondResp)
    {
        assertEquals(Sets.union(firstResp.keySet(), secondResp.keySet()), result.keySet());
        assertTrue(GossipHelper.isValidForClusterMetadata(result));

        for (InetAddressAndPort ep : Sets.union(firstResp.keySet(), secondResp.keySet()))
        {
            EndpointState first = firstResp.get(ep);
            EndpointState second = secondResp.get(ep);
            assertTrue(first != null || second != null);
            if (first == null)
                assertEquals(second, result.get(ep));
            else if (second == null)
                assertEquals(first, result.get(ep));
            else if (first.getHeartBeatState().getGeneration() > second.getHeartBeatState().getGeneration())
                assertEquals(first, result.get(ep));
            else if (first.getHeartBeatState().getGeneration() < second.getHeartBeatState().getGeneration())
                assertEquals(second, result.get(ep));
            else // equal generations
            {
                if (first.isSupersededBy(second))
                    assertEquals(second, result.get(ep));
                else if (second.isSupersededBy(first))
                    assertEquals(first, result.get(ep));
                else
                    assertEquals(Gossiper.getMaxEndpointStateVersion(first), Gossiper.getMaxEndpointStateVersion(second));
            }
        }
    }

    private static Map<InetAddressAndPort, EndpointState> buildEpstates(Set<InetAddressAndPort> fakePeers, Random r)
    {
        Map<InetAddressAndPort, EndpointState> epstates = new HashMap<>();

        VersionedValue.VersionedValueFactory vvf = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance, () -> r.nextInt(500));
        for (InetAddressAndPort endpoint : fakePeers)
        {
            if (fakePeers.size() > 1 && r.nextDouble() < 0.001)
                continue;
            EndpointState epstate = new EndpointState(new HeartBeatState(r.nextInt(50), r.nextInt(100)));
            epstate.addApplicationState(TOKENS, vvf.tokens(Collections.singleton(new Murmur3Partitioner.LongToken(r.nextInt(5000)))));
            epstate.addApplicationState(HOST_ID, vvf.hostId(UUID.randomUUID()));
            epstate.addApplicationState(DC, vvf.datacenter("dc" + r.nextInt(5)));
            epstate.addApplicationState(RACK, vvf.rack("rack" + r.nextInt(5)));
            epstate.addApplicationState(RELEASE_VERSION, vvf.releaseVersion("5.0."+r.nextInt()));
            epstates.put(endpoint, epstate);
        }
        return epstates;
    }

    @Test
    public void testAnswersAndWait()
    {
        ServerTestUtils.prepareServerNoRegister();
        RecordingMessageDelivery delivery = new RecordingMessageDelivery();
        InetAddressAndPort first = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
        InetAddressAndPort second = InetAddressAndPort.getByNameUnchecked("127.0.0.3");
        NewGossiper.ShadowRoundHandler srh = new NewGossiper.ShadowRoundHandler(Sets.newHashSet(first, second), delivery);
        srh.doShadowRound();
        assertEquals(Sets.newHashSet(first, second), delivery.sentTo);

        // an answer between a snapshot and the wait ends the wait at once
        NewGossiper.ShadowRound round = srh.snapshot(false);
        Map<InetAddressAndPort, EndpointState> states = buildEpstates(Collections.singleton(first), new Random());
        srh.onAck(first, states);
        long start = System.nanoTime();
        assertTrue(srh.awaitAnswer(round.version, TimeUnit.SECONDS.toNanos(10)));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));

        // states and answers are one snapshot; an empty answer from the same peer keeps its states
        srh.onAck(first, Collections.emptyMap());
        round = srh.snapshot(false);
        assertEquals(Collections.singleton(first), round.answered);
        assertEquals(states.keySet(), round.states.keySet());
        assertFalse(srh.awaitAnswer(round.version, TimeUnit.MILLISECONDS.toNanos(100)));

        // the syn goes again to the peers that haven't answered
        delivery.sentTo.clear();
        srh.resendToUnanswered();
        assertEquals(Collections.singleton(second), delivery.sentTo);

        // an answer from another thread wakes a thread already waiting
        round = srh.snapshot(false);
        Thread answering = new Thread(() -> {
            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
            srh.onAck(second, Collections.emptyMap());
        });
        answering.start();
        start = System.nanoTime();
        assertTrue(srh.awaitAnswer(round.version, TimeUnit.SECONDS.toNanos(10)));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
        Uninterruptibles.joinUninterruptibly(answering);
    }

    /** A peer of an earlier release has only some of the states of a node, and a later heartbeat. */
    @Test
    public void testPartialStateInOneAnswer()
    {
        ServerTestUtils.prepareServerNoRegister();
        InetAddressAndPort node = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
        InetAddressAndPort first = InetAddressAndPort.getByNameUnchecked("127.0.0.3");
        InetAddressAndPort second = InetAddressAndPort.getByNameUnchecked("127.0.0.4");
        EndpointState complete = new EndpointState(new HeartBeatState(2, 20));
        complete.addApplicationState(HOST_ID, VersionedValue.unsafeMakeVersionedValue(UUID.randomUUID().toString(), 8));
        complete.addApplicationState(DC, VersionedValue.unsafeMakeVersionedValue("dc1", 4));
        complete.addApplicationState(RACK, VersionedValue.unsafeMakeVersionedValue("rack1", 5));
        EndpointState partial = new EndpointState(new HeartBeatState(2, 25));
        for (boolean isPartialFirst : new boolean[]{ true, false })
        {
            NewGossiper.ShadowRoundHandler srh = new NewGossiper.ShadowRoundHandler(Sets.newHashSet(first, second), new NoOpMessageDelivery());
            srh.doShadowRound();
            srh.onAck(first, Collections.singletonMap(node, isPartialFirst ? partial : complete));
            srh.onAck(second, Collections.singletonMap(node, isPartialFirst ? complete : partial));
            assertNotNull(srh.snapshot(true).states.get(node).getApplicationState(HOST_ID));
        }

        EndpointState left = new EndpointState(new HeartBeatState(2, 25));
        left.addApplicationState(ApplicationState.STATUS_WITH_PORT, VersionedValue.unsafeMakeVersionedValue(VersionedValue.STATUS_LEFT + ",1,1", 24));
        NewGossiper.ShadowRoundHandler srh = new NewGossiper.ShadowRoundHandler(Sets.newHashSet(first, second), new NoOpMessageDelivery());
        srh.doShadowRound();
        srh.onAck(first, Collections.singletonMap(node, left));
        srh.onAck(second, Collections.singletonMap(node, complete));
        assertEquals(VersionedValue.STATUS_LEFT, srh.snapshot(true).states.get(node).getStatus());
    }

    private static class RecordingMessageDelivery extends NoOpMessageDelivery
    {
        final Set<InetAddressAndPort> sentTo = new HashSet<>();

        @Override
        public <REQ> void send(Message<REQ> message, InetAddressAndPort to)
        {
            sentTo.add(to);
        }
    }

    private static class NoOpMessageDelivery implements MessageDelivery
    {
        public <REQ> void send(Message<REQ> message, InetAddressAndPort to) {}
        public <REQ, RSP> void sendWithCallback(Message<REQ> message, InetAddressAndPort to, RequestCallback<RSP> cb) {}
        public <REQ, RSP> void sendWithCallback(Message<REQ> message, InetAddressAndPort to, RequestCallback<RSP> cb, ConnectionType specifyConnection) {}
        public <REQ, RSP> Future<Message<RSP>> sendWithResult(Message<REQ> message, InetAddressAndPort to) {return null;}
        public <V> void respond(V response, Message<?> message) {}
    }

    @Test
    public void testIncompleteState()
    {
        Map<InetAddressAndPort, EndpointState> epstates = buildEpstates(Collections.singleton(fakePeers.iterator().next()), new Random());
        assertTrue(GossipHelper.isValidForClusterMetadata(epstates));
        Map<InetAddressAndPort, EndpointState> brokenEpstates = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : epstates.entrySet())
        {
            EndpointState epstate = new EndpointState(entry.getValue().getHeartBeatState());
            for (Map.Entry<ApplicationState, VersionedValue> vals : entry.getValue().states())
            {
                if (vals.getKey() != HOST_ID)
                    epstate.addApplicationState(vals.getKey(), vals.getValue());
            }
            brokenEpstates.put(entry.getKey(), epstate);
        }
        assertFalse(GossipHelper.isValidForClusterMetadata(brokenEpstates)); // does not contain HOST_ID anymore
    }
}
