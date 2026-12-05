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
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.impl.CoordinatorHelper;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.MonotonicClock;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class DynamicSnitchLatencyTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        // scores are never updated, so node1 keeps its replicas in the subsnitch order
        CLUSTER = init(Cluster.build(3).withConfig(config -> config.set("dynamic_snitch", true)
                                                                   .set("dynamic_snitch_update_interval_in_ms", "3600000"))
                              .start());
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int) WITH speculative_retry = '2000ms'"));
        CLUSTER.get(1).runOnInstance(() -> {
            Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").updateSpeculationThreshold();
            // the first update subscribes the snitch to replica latencies
            ((DynamicEndpointSnitch) DatabaseDescriptor.getEndpointSnitch()).updateScores();
        });
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Test
    public void testSpeculativeRetry()
    {
        // node1 reads from itself and a peer that doesn't get the request, then retries on the other peer after 2 s
        AtomicInteger dropped = new AtomicInteger();
        CLUSTER.filters().outbound().verbs(Verb.READ_REQ.id).from(1).messagesMatching((from, to, message) -> dropped.compareAndSet(0, to)).drop();
        int samples1 = timings(1).size();
        int samples2 = timings(2).size();
        int samples3 = timings(3).size();
        try
        {
            long retries = speculativeRetries();
            CLUSTER.coordinator(1).execute(withKeyspace("SELECT * FROM %s.tbl WHERE pk = 1"), ConsistencyLevel.QUORUM);
            assertEquals(retries + 1, speculativeRetries());
        }
        finally
        {
            CLUSTER.filters().reset();
        }

        if (dropped.get() == 2)
            assertNewTimingsBelow(3, samples3, 1000);
        else
            assertNewTimingsBelow(2, samples2, 1000);
        assertNewTimingsBelow(1, samples1, 1000);
    }

    @Test
    public void testLocalRead()
    {
        // node1 reads from itself for a request that started 1.5 s earlier, under the speculative retry threshold
        String query = withKeyspace("SELECT * FROM %s.tbl WHERE pk = 1");
        int samples = timings(1).size();
        CLUSTER.get(1).runOnInstance(() -> {
            long startedAtNanos = MonotonicClock.Global.preciseTime.now() - MILLISECONDS.toNanos(1500);
            CoordinatorHelper.unsafeExecuteInternal(query, null, ConsistencyLevel.ONE, new Dispatcher.RequestTime(startedAtNanos, startedAtNanos));
        });

        assertNewTimingsBelow(1, samples, 1000);
    }

    private static long speculativeRetries()
    {
        return CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metric.speculativeRetries.getCount());
    }

    // node1's snitch gets a new latency for the node, and all its latencies for it are under the given milliseconds
    private static void assertNewTimingsBelow(int node, int previousSamples, long millis)
    {
        await().atMost(30, SECONDS).until(() -> timings(node).size() > previousSamples);
        List<Double> timings = timings(node);
        for (double timing : timings)
            assertTrue("node" + node + " timings " + timings, timing < millis);
    }

    // the latencies in milliseconds node1's snitch has for the node
    private static List<Double> timings(int node)
    {
        InetSocketAddress address = CLUSTER.get(node).broadcastAddress();
        return CLUSTER.get(1).callOnInstance(() -> {
            DynamicEndpointSnitch snitch = (DynamicEndpointSnitch) DatabaseDescriptor.getEndpointSnitch();
            try
            {
                return snitch.dumpTimings(address.getAddress().getHostAddress() + ':' + address.getPort());
            }
            catch (UnknownHostException e)
            {
                throw new AssertionError(e);
            }
        });
    }
}
