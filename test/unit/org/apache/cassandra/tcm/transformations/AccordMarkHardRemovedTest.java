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

package org.apache.cassandra.tcm.transformations;

import java.net.UnknownHostException;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;

import static org.junit.Assert.assertTrue;

public class AccordMarkHardRemovedTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testNodeState() throws UnknownHostException
    {
        NodeAddresses addresses = new NodeAddresses(InetAddressAndPort.getByName("127.0.0.1"));
        Directory directory = Directory.EMPTY.with(addresses, new Location("dc1", "rack1"));
        NodeId id = directory.peerId(addresses.broadcastAddress);
        for (NodeState state : new NodeState[]{ NodeState.JOINED, NodeState.LEFT })
        {
            ClusterMetadata metadata = new ClusterMetadata(Murmur3Partitioner.instance, directory.withNodeState(id, state));
            assertTrue(new AccordMarkHardRemoved(Collections.singleton(id), false).execute(metadata).isRejected());
            assertTrue(new AccordMarkHardRemoved(Collections.singleton(id), true).execute(metadata).isSuccess());
        }
    }
}
