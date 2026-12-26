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

package org.apache.cassandra.service.accord;

import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import accord.impl.RequestCallbacks;
import accord.local.Node;
import accord.messages.Request;
import accord.messages.SimpleReply;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.topology.TopologyManager;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class AccordResponseVerbHandlerTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
    }

    /**
     * Accord has fetched the topology with the mark from another node, and the endpoint map doesn't have it yet
     */
    @Test
    public void testHardRemovedInTopologyOnly()
    {
        Node.Id id = new Node.Id(2);
        SortedArrayList<Node.Id> none = SortedArrayList.ofSorted();
        assertDropped(id, new Topology(2, none, SortedArrayList.ofSorted(id), none, new Shard[0]), true);
        assertDropped(id, new Topology(1, none, none, none, new Shard[0]), false);
    }

    @Test
    public void testRequestOfHardRemovedInTopologyOnly() throws Throwable
    {
        for (boolean isHardRemoved : new boolean[]{ true, false })
        {
            Node.Id id = new Node.Id(2);
            Node node = Mockito.mock(Node.class, Mockito.RETURNS_DEEP_STUBS);
            when(node.topology().current().hardRemovedIds()).thenReturn(isHardRemoved ? SortedArrayList.ofSorted(id) : SortedArrayList.ofSorted());
            when(node.topology().active().hasAtLeastEpoch(anyLong())).thenReturn(true);
            Request request = Mockito.mock(Request.class);
            Message<Request> message = Message.builder(Verb.ACCORD_GET_DURABLE_BEFORE_REQ, request).from(SimpleAccordEndpointMap.INSTANCE.mappedEndpointOrNull(id, null)).withId(1).build();
            new AccordVerbHandler<>(node, SimpleAccordEndpointMap.INSTANCE).doVerb(message);
            verify(request, isHardRemoved ? never() : Mockito.times(1)).process(any(), any(), any());
        }
    }

    private static void assertDropped(Node.Id from, Topology topology, boolean expected)
    {
        Node node = Mockito.mock(Node.class);
        TopologyManager topologies = Mockito.mock(TopologyManager.class);
        when(node.topology()).thenReturn(topologies);
        when(topologies.current()).thenReturn(topology);
        RequestCallbacks callbacks = Mockito.mock(RequestCallbacks.class);
        Message<SimpleReply> reply = Message.builder(Verb.ACCORD_SIMPLE_RSP, SimpleReply.Ok).from(SimpleAccordEndpointMap.INSTANCE.mappedEndpointOrNull(from, null)).withId(1).build();
        new AccordResponseVerbHandler<SimpleReply>(node, callbacks, SimpleAccordEndpointMap.INSTANCE).doVerb(reply);
        verify(callbacks, expected ? never() : Mockito.times(1)).onSuccess(anyLong(), any(), any(), anyBoolean());
    }
}
