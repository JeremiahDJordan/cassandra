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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.service.StorageService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.apache.cassandra.Util.spinUntilTrue;

/**
 * Node 3 loses the range of node 1 when the replication factor is decreased, and gets it back when node 2 moves
 */
public class AccordMoveLostRangeTest extends AccordDecommissionTestBase
{
    @Test
    public void testMoveAfterDecreaseOfReplicationFactor() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            decreaseReplicationFactor(cluster);
            CompletableFuture<NodeToolResult> move = waitingFor(cluster, 3, "move", newToken(cluster));
            cluster.filters().reset();
            move.get(5, TimeUnit.MINUTES).asserts().success();
            assertMoved(cluster);
        }
    }

    @Test
    public void testResumeAfterReplicaDown() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            decreaseReplicationFactor(cluster);
            String token = newToken(cluster);
            cluster.get(3).shutdown(false).get();
            awaitAlive(cluster.get(2), cluster.get(3), false);
            CompletableFuture<NodeToolResult> move = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("move", token));
            move.get(5, TimeUnit.MINUTES).asserts().failure().errorContains("have not applied all transactions").errorContains("nodetool move --resume");
            assertMode(cluster.get(2), StorageService.Mode.MOVE_FAILED);

            cluster.filters().reset();
            cluster.get(3).startup();
            awaitAlive(cluster.get(2), cluster.get(3), true);
            CompletableFuture<NodeToolResult> resumed = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("move", "--resume"));
            resumed.get(5, TimeUnit.MINUTES).asserts().success();
            assertMoved(cluster);
        }
    }

    private static void decreaseReplicationFactor(Cluster cluster)
    {
        // the epoch in which node 3 loses the range can't be retired before the move starts
        keepFromSyncing(cluster, 3);
        cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
    }

    // between nodes 3 and 4
    private static String newToken(Cluster cluster)
    {
        return Long.toString(token(cluster, 3) / 2 + token(cluster, 4) / 2);
    }

    private static long token(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> Long.valueOf(getOnlyElement(StorageService.instance.getTokens())));
    }

    private static void assertMoved(Cluster cluster)
    {
        assertMode(cluster.get(2), StorageService.Mode.NORMAL);
        for (int node = 1; node <= cluster.size(); node++)
            spinUntilTrue(cluster.get(node).callsOnInstance(AccordMoveLostRangeTest::isReady)::call, WAIT_SECONDS);
        assertReadsAndWrites(cluster, 2, 0);
    }
}
