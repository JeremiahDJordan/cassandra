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
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.junit.Assert.assertFalse;

/**
 * Decommissions while a replica is marked stale, or has left without a mark
 */
public class AccordDecommissionUnavailableReplicaTest extends AccordDecommissionTestBase
{
    @Test
    public void testMissingMark() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            // node 2 leaves, but can't mark itself stale
            int left = nodeId(cluster, 2);
            IMessageFilters.Filter commits = cluster.filters().verbs(Verb.TCM_COMMIT_REQ.id).from(2).messagesMatching((from, to, message) -> hasLeft(cluster, left)).drop();
            cluster.get(2).nodetoolResult("decommission").asserts().success();
            commits.off();
            assertFalse(isStale(cluster, 2));
            int value = assertReadsAndWrites(cluster, 3, 0);

            assertRefused(cluster, 3, "mark_stale");
            cluster.get(3).nodetoolResult("accord", "mark_stale", Integer.toString(left)).asserts().success();
            cluster.get(3).nodetoolResult("decommission").asserts().success();
            assertReadsAndWrites(cluster, 4, value);
        }
    }

    @Test
    public void testDecommissionAfterRemoveNode() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            String removed = Integer.toString(nodeId(cluster, 2));
            cluster.get(2).shutdown(false).get();
            awaitAlive(cluster.get(1), cluster.get(2), false);
            cluster.get(1).nodetoolResult("removenode", removed, "--force", "--skip-accord-wait").asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            assertRefused(cluster, 3, "mark_stale");
            cluster.get(3).nodetoolResult("accord", "mark_stale", removed).asserts().success();
            cluster.get(3).nodetoolResult("decommission").asserts().success();
            assertReadsAndWrites(cluster, 4, 0);
        }
    }

    @Test
    public void testDecommissionAfterSkippedWait() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            int left = nodeId(cluster, 2);
            cluster.get(2).nodetoolResult("decommission", "--skip-accord-wait").asserts().success();
            cluster.get(2).shutdown(false).get();
            awaitAlive(cluster.get(3), cluster.get(2), false);
            cluster.get(3).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().directory.peerState(new NodeId(left)) == NodeState.LEFT, WAIT_SECONDS));
            assertRefused(cluster, 3, "can't be marked stale");

            // the epochs from before still have too few replicas
            cluster.get(3).nodetoolResult("cms", "unregister", Integer.toString(left)).asserts().success();
            assertRefused(cluster, 3, "can't be marked stale");
            assertDecommissionAfterMark(cluster, left);
        }
    }

    @Test
    public void testDecommissionAfterRemoveNodeWithTwoReplicas() throws Throwable
    {
        try (Cluster cluster = start(5, 2))
        {
            int removed = nodeId(cluster, 2);
            cluster.get(2).shutdown(false).get();
            awaitAlive(cluster.get(1), cluster.get(2), false);
            awaitAlive(cluster.get(3), cluster.get(2), false);
            cluster.get(1).nodetoolResult("removenode", Integer.toString(removed), "--force", "--skip-accord-wait").asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            assertRefused(cluster, 3, "mark_hard_removed");
            assertDecommissionAfterMark(cluster, removed);
        }
    }

    // the other nodes take over the ranges once the node that has left is marked
    private static void assertDecommissionAfterMark(Cluster cluster, int left) throws Throwable
    {
        cluster.get(3).nodetoolResult("accord", "mark_hard_removed", Integer.toString(left)).asserts().success();
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(3));
        int value = assertReadsAndWrites(cluster, 3, 0);
        ClusterUtils.awaitAccordEpochReady(cluster, epoch(cluster.get(3)));
        cluster.get(3).nodetoolResult("decommission").asserts().success();
        assertReadsAndWrites(cluster, 4, value);
    }

    @Test
    public void testReplicaMarkedStaleDuringWait() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            CompletableFuture<NodeToolResult> decommission = decommissionWaitingFor(cluster, 3);
            cluster.get(1).nodetoolResult("accord", "mark_stale", Integer.toString(nodeId(cluster, 3))).asserts().success();
            // two marks are too many for a range of both nodes
            decommission.get(WAIT_SECONDS, TimeUnit.SECONDS).asserts().failure().errorContains("too few other Accord replicas");
            assertMode(cluster.get(2), StorageService.Mode.DECOMMISSION_FAILED);
        }
    }

    @Test
    public void testRefusedWithStaleReplica() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            String id = Integer.toString(nodeId(cluster, 3));
            cluster.get(1).nodetoolResult("accord", "mark_stale", id).asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            assertRefused(cluster, 2, "too few other Accord replicas");
            cluster.get(1).nodetoolResult("accord", "mark_rejoining", "--force", id).asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            cluster.get(2).nodetoolResult("decommission").asserts().success();
        }
    }

    private static boolean hasLeft(Cluster cluster, int nodeId)
    {
        return cluster.get(1).callOnInstance(() -> ClusterMetadata.current().directory.peerState(new NodeId(nodeId)) == NodeState.LEFT);
    }
}
