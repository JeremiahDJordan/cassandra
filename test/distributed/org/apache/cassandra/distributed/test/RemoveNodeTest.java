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
import java.io.UncheckedIOException;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.streaming.DataMovement;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.sequences.DataMovements;
import org.apache.cassandra.tcm.sequences.SingleNodeSequences;
import org.apache.cassandra.tcm.transformations.PrepareLeave;
import org.apache.cassandra.tools.nodetool.RemoveNode;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.impl.Instance.deserializeMessage;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeEnacting;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseEnactment;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * @see org.apache.cassandra.tools.nodetool.RemoveNode
 * @see org.apache.cassandra.tools.nodetool.RemoveNode.Abort
 * @see RemoveNode.Status
 */
@RequiresClusterMetadataService
public class RemoveNodeTest extends TestBaseImpl
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testAbort() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(conf -> conf.set("hinted_handoff_enabled", "false")
                                                                   .with(Feature.NETWORK, Feature.GOSSIP))
                                           .start()))
        {
            IInvokableInstance cmsInstance = cluster.get(1);
            IInvokableInstance leavingInstance = cluster.get(3);
            IInvokableInstance otherInstance = cluster.get(2);
            String nodeId = leavingInstance.callOnInstance(() -> ClusterMetadata.current().myNodeId().toUUID().toString());
            leavingInstance.shutdown().get();

            // Have the CMS node pause before the mid-leave step is committed, then initiate the removal. Make a note
            // of the _next_ epoch (i.e. when the mid-leave will be enacted), so we can pause before it is enacted
            Callable<Epoch> pending = pauseBeforeCommit(cmsInstance, (e) -> e instanceof PrepareLeave.MidLeave);
            Thread t = new Thread(() -> cluster.get(1).nodetoolResult("removenode", nodeId, "--force"));
            t.start();
            Epoch pauseBeforeEnacting = pending.call().nextEpoch();

            // Check the status of the removal
            String stdout = cluster.get(1).nodetoolResult("removenode", "status").getStdout();
            assertTrue(String.format("\"%s\" does not contain correct node id", stdout), stdout.contains("Removing node " + nodeId));
            assertTrue(String.format("\"%s\" does not contain MID_LEAVE", stdout), stdout.contains("step: MID_LEAVE"));

            // Allow the CMS to proceed with committing the mid-leave step, but make the other node pause before
            // enacting it so we can abort the removal before the final step (FINISH_LEAVE) is committed
            Callable<?> beforeEnacted = pauseBeforeEnacting(otherInstance, pauseBeforeEnacting);
            unpauseCommits(cmsInstance);
            beforeEnacted.call();

            // Now abort the removal. This should succeed in committing a cancellation of the removal sequence before
            // it can be completed, as non-CMS instance is still paused.
            cmsInstance.nodetoolResult("abortremovenode", "--node", nodeId).asserts().success();

            // Resume processing on the non-CMS instance. It will enact the MID_LEAVE step followed by the cancellation
            // of the removal process.
            unpauseEnactment(otherInstance);
            otherInstance.logs().watchFor("Enacted CancelInProgressSequence");

            // Finally, validate that cluster metadata is in the expected state - i.e. the "leaving" node is still joined
            waitForCMSToQuiesce(cluster, cmsInstance, leavingInstance.config().num());
            for (IInvokableInstance instance : new IInvokableInstance[] {cmsInstance, otherInstance})
            {
                instance.runOnInstance(() -> {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    assertTrue(metadata.inProgressSequences.isEmpty());
                    assertTrue(metadata.directory.peerState(NodeId.fromString(nodeId)) == NodeState.JOINED);
                });
            }
        }
    }

    @Test
    public void testDestinationRestartsWhileStreaming() throws Exception
    {
        testRemovalWithoutReport((cluster, removal) -> {
            cluster.filters().reset();
            restart(cluster.get(2));
        }, true, NodeState.LEFT);
    }

    /**
     * The first attempt is over when its report arrives, and node 2 hasn't got the request of the second one.
     */
    @Test
    public void testLateReportOfEarlierAttempt() throws Exception
    {
        testRemovalWithoutReport((cluster, removal) -> {
            cluster.filters().verbs(Verb.INITIATE_DATA_MOVEMENTS_REQ.id).from(1).to(2).drop();
            long mark = cluster.get(1).logs().mark();
            restart(cluster.get(2));
            watchFor(cluster.get(1), mark, "Received stream completion from /127.0.0.3");

            reportFromNode2(cluster, removal.report, true);
            watchFor(cluster.get(1), mark, "no tracker registered for that operation");
            assertFalse(removal.command.isDone());

            cluster.filters().reset();
            restart(cluster.get(2));
        }, true, NodeState.LEFT);
    }

    /**
     * Each attempt starts the streams of all nodes again.
     */
    @Test
    public void testFailedStreamsAreNotRepeatedAtOnce() throws Exception
    {
        AtomicInteger attempts = new AtomicInteger();
        testRemovalWithoutReport((cluster, removal) -> {
            cluster.filters().reset();
            cluster.filters().verbs(Verb.DATA_MOVEMENT_EXECUTED_REQ.id).from(2).to(1).messagesMatching((from, to, message) -> {
                attempts.incrementAndGet();
                CompletableFuture.runAsync(() -> reportFromNode2(cluster, message, false));
                return true;
            }).drop();
            reportFromNode2(cluster, removal.report, false);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> attempts.get() > 0);
            Uninterruptibles.sleepUninterruptibly(5, TimeUnit.SECONDS);
            cluster.filters().reset();
        }, true, NodeState.LEFT);
        assertTrue("Attempts: " + attempts, attempts.get() <= 2);
    }

    @Test
    public void testAbortWhileStreaming() throws Exception
    {
        testRemovalWithoutReport((cluster, removal) -> cluster.get(1).nodetoolResult("abortremovenode", "--node", removal.nodeId).asserts().success(),
                                 false, NodeState.JOINED);
    }

    @Test
    public void testAbortAndRemoveAgainWhileStreaming() throws Exception
    {
        testRemovalWithoutReport((cluster, removal) -> {
            cluster.get(1).nodetoolResult("abortremovenode", "--node", removal.nodeId).asserts().success();
            cluster.filters().reset();
            cluster.get(1).nodetoolResult("removenode", removal.nodeId, "--force").asserts().success();
        }, false, NodeState.LEFT);
    }

    private static class Removal
    {
        private String nodeId;
        private Future<NodeToolResult> command;
        private volatile IMessage report;
    }

    /**
     * Node 2 gets data of the removed node 4, but node 1 doesn't learn that it is complete.
     */
    private static void testRemovalWithoutReport(BiConsumer<Cluster, Removal> whileWaiting, boolean isRemoved, NodeState expected) throws Exception
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withConfig(conf -> conf.with(Feature.NETWORK, Feature.GOSSIP))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY)"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k) VALUES (?)"), ConsistencyLevel.ALL, k);

            Removal removal = new Removal();
            removal.nodeId = cluster.get(4).callOnInstance(() -> ClusterMetadata.current().myNodeId().toUUID().toString());
            cluster.get(4).shutdown().get();
            cluster.filters().verbs(Verb.DATA_MOVEMENT_EXECUTED_REQ.id).from(2).to(1).messagesMatching((from, to, message) -> {
                removal.report = message;
                return true;
            }).drop();

            removal.command = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult("removenode", removal.nodeId, "--force"));
            cluster.get(1).logs().watchFor("Received stream completion from /127.0.0.3");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> removal.report != null);
            whileWaiting.accept(cluster, removal);

            NodeToolResult result = removal.command.get(2, TimeUnit.MINUTES);
            assertEquals(result.getStderr(), isRemoved ? 0 : 1, result.getRc());
            String nodeId = removal.nodeId;
            cluster.get(1).runOnInstance(() -> assertEquals(expected, ClusterMetadata.current().directory.peerState(NodeId.fromString(nodeId))));
        }
    }

    /**
     * Gives node 1 the report of node 2, which may have expired, with the given result.
     */
    private static void reportFromNode2(Cluster cluster, IMessage original, boolean success)
    {
        String operationId = ((DataMovement.Status) deserializeMessage(original).payload).operationId;
        cluster.get(1).runOnInstance(() -> {
            InetAddressAndPort from = ClusterMetadata.current().directory.endpoint(new NodeId(2));
            DataMovement.Status report = new DataMovement.Status(success, StreamOperation.RESTORE_REPLICA_COUNT.name(), operationId);
            try
            {
                DataMovements.instance.doVerb(Message.builder(Verb.DATA_MOVEMENT_EXECUTED_REQ, report).from(from).build());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }

    private static void restart(IInvokableInstance instance)
    {
        FBUtilities.waitOnFuture(instance.shutdown());
        instance.startup();
    }

    private static void watchFor(IInvokableInstance instance, long mark, String pattern)
    {
        try
        {
            instance.logs().watchFor(mark, pattern);
        }
        catch (TimeoutException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void removeNodeWithNoStreamingRequired() throws Exception
    {
        // 2 node cluster, keyspaces have RF=2. If we removenode(node2), then no outbound streams are created
        // as all the data is already fully replicated to node1. In this case, ensure that RemoveNodeStreams
        // doesn't hang indefinitely.
        try (Cluster cluster = init(Cluster.build(2)
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(2, "dc0", "rack0"))
                                           .withConfig(config -> config.set("default_keyspace_rf", "2")
                                                                       .with(Feature.NETWORK, Feature.GOSSIP))
                                           .start()))
        {
            int toRemove = cluster.get(2).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
            cluster.get(2).shutdown(false).get();

            cluster.get(1).runOnInstance(() -> {
                NodeId nodeId = new NodeId(toRemove);
                InetAddressAndPort endpoint = ClusterMetadata.current().directory.endpoint(nodeId);
                FailureDetector.instance.forceConviction(endpoint);
                SingleNodeSequences.removeNode(nodeId, true);
            });

            cluster.get(1).runOnInstance(() -> {
                ClusterMetadata metadata = ClusterMetadata.current();
                assertTrue(metadata.inProgressSequences.isEmpty());
                assertTrue(metadata.directory.peerState(new NodeId(toRemove)) == NodeState.LEFT);
            });
        }

    }
}
