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

package org.apache.cassandra.distributed.test.accord;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordOperations;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that is marked hard removed, but was only cut off and is still running
 */
@RequiresClusterMetadataService
public class AccordHardRemovedNodeTest extends TestBaseImpl
{
    private static final int KEYS = 10;
    private static final int WRITES = 10;

    @Test
    public void testReplicationFactor2() throws Throwable
    {
        testCutOffNode(2);
    }

    @Test
    public void testReplicationFactor3() throws Throwable
    {
        testCutOffNode(3);
    }

    private void testCutOffNode(int rf) throws Throwable
    {
        try (Cluster cluster = start(rf))
        {
            cluster.filters().allVerbs().from(2).to(1, 3).drop();
            cluster.filters().allVerbs().from(1, 3).to(2).drop();
            markHardRemoved(cluster, 2);
            Map<Integer, Set<Integer>> acknowledged = acknowledged(write(cluster, 1, 0));
            for (Set<Integer> elements : acknowledged.values())
                assertThat(elements).hasSize(WRITES);
            assertThat(acknowledged(write(cluster, 2, 100))).allSatisfy((k, elements) -> assertThat(elements).isEmpty());

            cluster.filters().reset();
            awaitSameEpoch(cluster);
            assertThat(acknowledged(write(cluster, 2, 200))).allSatisfy((k, elements) -> assertThat(elements).isEmpty());
            for (int node : new int[]{ 1, 3 })
            {
                for (int k = 0; k < KEYS; k++)
                    assertThat(read(cluster, node, k)).isEqualTo(acknowledged.get(k));
            }
        }
    }

    @Test
    public void testMarkNotSeenByAllReplicasReplicationFactor2() throws Throwable
    {
        testMarkNotSeenByAllReplicas(2);
    }

    @Test
    public void testMarkNotSeenByAllReplicasReplicationFactor3() throws Throwable
    {
        testMarkNotSeenByAllReplicas(3);
    }

    private void testMarkNotSeenByAllReplicas(int rf) throws Throwable
    {
        try (Cluster cluster = start(rf))
        {
            // node 3 doesn't get the epoch that the messages of node 1 need
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().startsWith("Timed out waiting for epoch when processing message"));
            for (Verb verb : Verb.values())
            {
                if (verb.name().startsWith("TCM_"))
                    cluster.filters().verbs(verb.id).from(1).to(2, 3).drop();
            }
            markHardRemoved(cluster, 2);
            Map<Integer, Map<Integer, Future<?>>> removed = write(cluster, 2, 0);
            Map<Integer, Map<Integer, Future<?>>> seen = write(cluster, 1, 100);
            Map<Integer, Map<Integer, Future<?>>> notSeen = write(cluster, 3, 200);
            Thread.sleep(1000);
            cluster.filters().reset();

            Map<Integer, Set<Integer>> acknowledged = acknowledged(removed);
            acknowledged(seen).forEach((k, elements) -> acknowledged.get(k).addAll(elements));
            acknowledged(notSeen).forEach((k, elements) -> acknowledged.get(k).addAll(elements));
            awaitSameEpoch(cluster);
            for (int node : new int[]{ 1, 3 })
            {
                for (int k = 0; k < KEYS; k++)
                    assertThat(read(cluster, node, k)).containsAll(acknowledged.get(k));
            }
        }
    }

    private static Cluster start(int rf) throws Throwable
    {
        Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(NETWORK, GOSSIP).set("write_request_timeout", "10s")).start(), rf);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, s set<int>) WITH transactional_mode='full'"));
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, s) VALUES (?, 0, {})"), ConsistencyLevel.QUORUM, k);
        return cluster;
    }

    private static void markHardRemoved(Cluster cluster, int node)
    {
        String id = cluster.get(node).callOnInstance(() -> Integer.toString(ClusterMetadata.current().myNodeId().id()));
        cluster.get(1).runOnInstance(() -> AccordOperations.instance.accordForceMarkHardRemoved(Collections.singletonList(id)));
    }

    private static Map<Integer, Map<Integer, Future<?>>> write(Cluster cluster, int coordinator, int firstElement)
    {
        Map<Integer, Map<Integer, Future<?>>> writes = new HashMap<>();
        for (int i = firstElement; i < firstElement + WRITES; i++)
        {
            for (int k = 0; k < KEYS; k++)
            {
                String txn = withKeyspace("BEGIN TRANSACTION\n" +
                                          "  UPDATE %s.tbl SET v += 1, s += {" + i + "} WHERE k = " + k + ";\n" +
                                          "COMMIT TRANSACTION");
                writes.computeIfAbsent(k, ignore -> new HashMap<>()).put(i, cluster.coordinator(coordinator).asyncExecuteWithResult(txn, ConsistencyLevel.QUORUM));
            }
        }
        return writes;
    }

    private static Map<Integer, Set<Integer>> acknowledged(Map<Integer, Map<Integer, Future<?>>> writes) throws InterruptedException
    {
        Map<Integer, Set<Integer>> acknowledged = new HashMap<>();
        for (Map.Entry<Integer, Map<Integer, Future<?>>> e : writes.entrySet())
        {
            Set<Integer> elements = new HashSet<>();
            for (Map.Entry<Integer, Future<?>> write : e.getValue().entrySet())
            {
                try
                {
                    write.getValue().get();
                    elements.add(write.getKey());
                }
                catch (ExecutionException ignore)
                {
                    // timed out
                }
            }
            acknowledged.put(e.getKey(), elements);
        }
        return acknowledged;
    }

    private static Set<Integer> read(Cluster cluster, int coordinator, int k)
    {
        // reads can time out until the transactions that were in flight have been recovered
        AtomicReference<Object[][]> rows = new AtomicReference<>();
        spinUntilTrue(() -> {
            try
            {
                rows.set(cluster.coordinator(coordinator).execute(withKeyspace("SELECT v, s FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k));
                return true;
            }
            catch (RuntimeException e)
            {
                return false;
            }
        }, 120);
        Object[] row = rows.get()[0];
        Set<Integer> elements = row[1] == null ? Collections.emptySet() : (Set<Integer>) row[1];
        // each transaction was applied once
        assertThat(row[0]).isEqualTo(elements.size());
        return elements;
    }

    private static void awaitSameEpoch(Cluster cluster)
    {
        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        for (int node : new int[]{ 2, 3 })
            cluster.get(node).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().epoch.getEpoch() >= epoch, 60));
    }
}
