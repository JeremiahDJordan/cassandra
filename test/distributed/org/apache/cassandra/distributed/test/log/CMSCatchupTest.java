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

package org.apache.cassandra.distributed.test.log;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.sequences.AddToCMS;

@RequiresClusterMetadataService
public class CMSCatchupTest extends TestBaseImpl
{
    /**
     * A node that misses an entry of the metadata log fetches it when it gets a later one.
     */
    @Test
    public void testCatchupAfterMissedReplication() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int primary key)"));

            // node2 misses one entry, and no message but the replication of a later one can tell it that it is behind
            AtomicBoolean dropReplication = new AtomicBoolean(true);
            cluster.filters().inbound().from(1).to(2).messagesMatching((from, to, message) -> {
                if (message.verb() == Verb.TCM_REPLICATION.id)
                    return dropReplication.getAndSet(false);
                return message.verb() != Verb.TCM_FETCH_PEER_LOG_RSP.id;
            }).drop();
            cluster.coordinator(1).execute(withKeyspace("alter table %s.tbl with comment = 'missed'"), ConsistencyLevel.ONE);
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> !dropReplication.get());
            cluster.coordinator(1).execute(withKeyspace("alter table %s.tbl with comment = 'replicated'"), ConsistencyLevel.ONE);

            long epoch = epoch(cluster, 1);
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> epoch(cluster, 2) == epoch);
        }
    }

    private static long epoch(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    @Test
    public void testCMSCatchup() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(4)
                                             .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)) // needed for addtocms below
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int primary key)"));
            cluster.get(2).runOnInstance(() -> AddToCMS.initiate());
            cluster.get(3).runOnInstance(() -> AddToCMS.initiate());
            // isolate node2 from the other CMS members to ensure it's behind
            cluster.filters().inbound().from(1).to(2).drop();
            cluster.filters().inbound().from(3).to(2).drop();
            AtomicInteger fetchedFromPeer = new AtomicInteger();
            cluster.filters().inbound().from(2).to(4).verbs(Verb.GOSSIP_DIGEST_ACK.id, Verb.GOSSIP_DIGEST_SYN.id, Verb.GOSSIP_DIGEST_ACK2.id).drop();
            cluster.filters().inbound().from(2).to(4).messagesMatching((from, to, msg) -> {
                if (msg.verb() == Verb.TCM_FETCH_PEER_LOG_REQ.id)
                    fetchedFromPeer.getAndIncrement();
                return false;
            }).drop();

            int before = fetchedFromPeer.get();
            cluster.coordinator(1).execute(withKeyspace("alter table %s.tbl with comment='test 123'"), ConsistencyLevel.ONE);
            cluster.get(1).shutdown().get();

            // node2, a CMS member, is now behind and node1 is shut down.
            // Try reading at QUORUM from node4, node2 should detect it's behind and catch up from node4, if it has not by now.
            cluster.coordinator(4).execute(withKeyspace("select * from %s.tbl where id = 55"), ConsistencyLevel.QUORUM);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            BooleanSupplier condition = () -> fetchedFromPeer.get() > before;
            while (true)
            {
                if (System.nanoTime() > deadline)
                    throw new AssertionError("Condition did not trigger before the deadline");

                if (condition.getAsBoolean())
                    return;
            }
        }
    }

}
