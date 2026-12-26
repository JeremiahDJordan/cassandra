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

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import accord.primitives.Ranges;
import accord.primitives.TxnId;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.sequences.InProgressSequences;
import org.apache.cassandra.tcm.transformations.CancelInProgressSequence;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordDecommissionFailureTest extends AccordDecommissionTestBase
{
    @Test
    public void testResumeAfterReplicaDown() throws Throwable
    {
        try (Cluster cluster = start(6, 3))
        {
            failWithReplicaDown(cluster);

            // still down, so refused at once
            cluster.get(2).nodetoolResult("decommission").asserts().failure().errorContains("Accord needs a response from nodes");
            assertMode(cluster.get(2), StorageService.Mode.DECOMMISSION_FAILED);

            cluster.get(6).startup();
            awaitAlive(cluster.get(2), cluster.get(6), true);
            cluster.get(2).nodetoolResult("decommission").asserts().success();
            assertTrue(isStale(cluster, 2));
            assertReadsAndWrites(cluster, 3, 0);
        }
    }

    @Test
    public void testResumeWithoutWaiting() throws Throwable
    {
        try (Cluster cluster = start(6, 3))
        {
            failWithReplicaDown(cluster);
            cluster.get(2).nodetoolResult("decommission", "--skip-accord-wait").asserts().success();
            assertFalse(isStale(cluster, 2));
        }
    }

    @Test
    public void testResumeAfterEverythingIsApplied() throws Throwable
    {
        try (Cluster cluster = start(5, 2, "1s"))
        {
            CompletableFuture<NodeToolResult> decommission = decommissionWaitingFor(cluster, 3);
            cluster.filters().reset();
            IMessageFilters.Filter notifications = cluster.filters().verbs(Verb.ACCORD_SYNC_NOTIFY_REQ.id).from(2).drop();
            decommission.get(5, TimeUnit.MINUTES).asserts().failure().errorContains("did not confirm");
            notifications.off();
            cluster.get(2).runOnInstance(() -> spinUntilTrue(() -> {
                TxnId min = TxnId.minForEpoch(ClusterMetadata.current().epoch.getEpoch());
                Ranges ranges = AccordService.instance().topology().current().ranges();
                return AccordService.instance().node().durableBefore().minEntry(ranges).universal.compareTo(min) >= 0;
            }, WAIT_SECONDS));

            CompletableFuture<NodeToolResult> resumed = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("decommission"));
            resumed.get(WAIT_SECONDS, TimeUnit.SECONDS).asserts().success();
            assertTrue(isStale(cluster, 2));
        }
    }

    @Test
    public void testCancelledAndStartedAgainBeforeWaitFails() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            CompletableFuture<NodeToolResult> decommission = decommissionWaitingFor(cluster, 3);
            int id = nodeId(cluster, 2);
            cluster.get(1).runOnInstance(() -> ClusterMetadataService.instance().commit(new CancelInProgressSequence(new NodeId(id))));
            cluster.get(2).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().inProgressSequences.isEmpty(), WAIT_SECONDS));
            CompletableFuture<NodeToolResult> another = CompletableFuture.supplyAsync(() -> cluster.get(2).nodetoolResult("decommission"));
            // the other nodes have lost the ranges again with the cancellation, so this one waits before its first step
            cluster.get(2).logs().watchFor(Duration.ofSeconds(WAIT_SECONDS), "go back to nodes that lost them");
            cluster.get(3).shutdown(false).get();
            decommission.get(WAIT_SECONDS, TimeUnit.SECONDS).asserts().failure().errorContains("cancelled");
            another.get(WAIT_SECONDS, TimeUnit.SECONDS).asserts().failure().errorContains("have not applied all transactions");
        }
    }

    @Test
    public void testCancelledBeforeWaitFinishes() throws Throwable
    {
        try (Cluster cluster = start(5, 3))
        {
            CompletableFuture<NodeToolResult> decommission = decommissionWaitingFor(cluster, 3);
            int id = nodeId(cluster, 2);
            cluster.get(1).runOnInstance(() -> ClusterMetadataService.instance().commit(new CancelInProgressSequence(new NodeId(id))));
            cluster.get(2).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().inProgressSequences.isEmpty(), WAIT_SECONDS));
            cluster.filters().reset();
            decommission.get(5, TimeUnit.MINUTES).asserts().failure().errorContains("cancelled");
            assertMode(cluster.get(2), StorageService.Mode.NORMAL);
        }
    }

    @Test
    public void testAbortBeforeFirstStep() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            keepFromSyncing(cluster, 3);
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            decommissionWaitingFor(cluster, 3);
            cluster.get(2).nodetoolResult("decommission").asserts().failure().errorContains("already waits for Accord");
            assertMode(cluster.get(2), StorageService.Mode.NORMAL);

            cluster.get(2).shutdown(false).get();
            cluster.filters().reset();
            cluster.get(2).startup();
            assertMode(cluster.get(2), StorageService.Mode.DECOMMISSION_FAILED);
            cluster.get(2).nodetoolResult("abortdecommission").asserts().success();
            assertMode(cluster.get(2), StorageService.Mode.NORMAL);
            assertTrue(cluster.get(2).callOnInstance(() -> ClusterMetadata.current().inProgressSequences.isEmpty()));
        }
    }

    // node 6, which gains no ranges from node 2, goes down before node 2 waits for Accord
    private static void failWithReplicaDown(Cluster cluster) throws Throwable
    {
        InetAddressAndPort down = InetAddressAndPort.getByAddress(cluster.get(6).broadcastAddress());
        cluster.get(2).runOnInstance(() -> InProgressSequences.replaceListener((sequence, state) -> {
            if (sequence.nextStep() == Transformation.Kind.MID_LEAVE && state.isContinuable())
                spinUntilTrue(() -> !FailureDetector.instance.isAlive(down), WAIT_SECONDS);
            return state;
        }));
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            awaitFinishLeave(cluster);
            cluster.get(6).shutdown(false);
        });
        cluster.get(2).nodetoolResult("decommission").asserts().failure().errorContains("have not applied all transactions");
        shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertMode(cluster.get(2), StorageService.Mode.DECOMMISSION_FAILED);
        assertFalse(isStale(cluster, 2));
    }

    private static void awaitFinishLeave(Cluster cluster)
    {
        cluster.get(2).runOnInstance(() -> {
            NodeId self = ClusterMetadata.current().myNodeId();
            spinUntilTrue(() -> {
                MultiStepOperation<?> sequence = ClusterMetadata.current().inProgressSequences.get(self);
                return sequence != null && sequence.nextStep() == Transformation.Kind.FINISH_LEAVE;
            }, WAIT_SECONDS);
        });
    }

    @Test
    public void testRefusedWithoutOtherReplica() throws Throwable
    {
        try (Cluster cluster = start(4, 1))
        {
            assertRefused(cluster, 2, "too few other Accord replicas");
            cluster.get(2).nodetoolResult("decommission", "--skip-accord-wait").asserts().success();
            assertFalse(isStale(cluster, 2));
        }
    }
}
