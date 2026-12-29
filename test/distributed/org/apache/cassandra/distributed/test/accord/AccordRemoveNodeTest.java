/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.junit.Assert.assertTrue;

public class AccordRemoveNodeTest extends AccordDecommissionTestBase
{
    @Test
    public void testNodeThatJustJoined() throws Throwable
    {
        try (Cluster cluster = startAndLoseJoinedNode())
        {
            CompletableFuture<NodeToolResult> removal = waitingFor(cluster, 3, "removenode", "5");
            cluster.get(2).nodetoolResult("removenode", "status").asserts().success().stdoutContains("waiting for Accord");
            cluster.filters().reset();
            removal.get(5, TimeUnit.MINUTES).asserts().success();
            assertTrue(isStale(cluster, 5));

            join(cluster);
            for (int node : new int[]{ 1, 2, 3, 4, 6 })
                spinUntilTrue(cluster.get(node).callsOnInstance(AccordDecommissionTestBase::isReady)::call, WAIT_SECONDS);
            int value = 0;
            for (int node : new int[]{ 1, 6 })
            {
                assertReads(cluster, node, value++);
                write(cluster, node, value);
            }
            for (int node : new int[]{ 1, 2, 3, 4, 6 })
                assertReads(cluster, node, value);
        }
    }

    @Test
    public void testAbortDuringWait() throws Throwable
    {
        try (Cluster cluster = startAndLoseJoinedNode())
        {
            CompletableFuture<NodeToolResult> removal = waitingFor(cluster, 3, "removenode", "5");
            cluster.get(4).nodetoolResult("abortremovenode", "--node", "5").asserts().success().stdoutContains("mark_rejoining 5");
            long aborted = epoch(cluster.get(4));
            spinUntilTrue(() -> epoch(cluster.get(2)) >= aborted, WAIT_SECONDS);
            CompletableFuture<NodeToolResult> another = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("removenode", "5"));
            removal.get(WAIT_SECONDS, TimeUnit.SECONDS).asserts().failure().errorContains("cancelled");
            assertTrue(isStale(cluster, 5));

            cluster.filters().reset();
            another.get(5, TimeUnit.MINUTES).asserts().success();
            for (int node = 1; node <= 4; node++)
                spinUntilTrue(cluster.get(node).callsOnInstance(AccordDecommissionTestBase::isReady)::call, WAIT_SECONDS);
            assertReadsAndWrites(cluster, 6, 0);
        }
    }

    @Test
    public void testRestartDuringWait() throws Throwable
    {
        try (Cluster cluster = startAndLoseJoinedNode())
        {
            waitingFor(cluster, 3, "removenode", "5");
            cluster.get(2).shutdown(false).get();
            cluster.filters().reset();
            cluster.get(2).startup();
            for (int node : new int[]{ 1, 3, 4 })
                awaitAlive(cluster.get(2), cluster.get(node), true);

            cluster.get(2).nodetoolResult("removenode", "5").asserts().failure().errorContains("in-progress sequence");
            cluster.get(2).nodetoolResult("abortremovenode", "--node", "5").asserts().success();
            cluster.get(2).nodetoolResult("removenode", "5").asserts().success();
            assertReadsAndWrites(cluster, 6, 0);
        }
    }

    @Test
    public void testNodeReturnsDuringWait() throws Throwable
    {
        try (Cluster cluster = startAndLoseJoinedNode())
        {
            CompletableFuture<NodeToolResult> removal = waitingFor(cluster, 3, "removenode", "5");
            cluster.get(5).startup();
            awaitAlive(cluster.get(2), cluster.get(5), true);
            cluster.filters().reset();
            removal.get(5, TimeUnit.MINUTES).asserts().failure().errorContains("is up again");

            cluster.get(5).nodetoolResult("abortremovenode", "--node", "5").asserts().success();
            assertReadsAndWrites(cluster, 5, 0);
        }
    }

    // the other nodes have just lost the ranges that they get back when node 5 is removed
    private static Cluster startAndLoseJoinedNode() throws Throwable
    {
        Cluster cluster = start(4, 6, 3, "5m");
        join(cluster);
        stop(cluster, 5);
        return cluster;
    }
}
