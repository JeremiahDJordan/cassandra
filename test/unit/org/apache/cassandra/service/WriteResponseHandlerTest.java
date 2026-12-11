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

package org.apache.cassandra.service;


import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.locator.BaseProximity;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NodeProximity;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.DAYS;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class WriteResponseHandlerTest
{
    static Keyspace ks;
    static ColumnFamilyStore cfs;
    static EndpointsForToken targets;
    static EndpointsForToken pending;

    private static Replica full(String name)
    {
        try
        {
            return ReplicaUtils.full(InetAddressAndPort.getByName(name));
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        SchemaLoader.loadSchema();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        // Register peers with expected DC for NetworkTopologyStrategy.
        NodeProximity sorter = new BaseProximity()
        {
            public <C extends ReplicaCollection<? extends C>> C sortedByProximity(InetAddressAndPort address, C replicas)
            {
                return replicas;
            }

            public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
            {
                return 0;
            }

            public boolean isWorthMergingForRangeQuery(ReplicaCollection<?> merged, ReplicaCollection<?> l1, ReplicaCollection<?> l2)
            {
                return false;
            }
        };
        DatabaseDescriptor.setNodeProximity(sorter);
        DatabaseDescriptor.setBroadcastAddress(InetAddress.getByName("127.1.0.1"));
        targets = EndpointsForToken.of(DatabaseDescriptor.getPartitioner().getToken(ByteBufferUtil.bytes(0)),
                                       full("127.1.0.255"), full("127.1.0.254"), full("127.1.0.253"),
                                       full("127.2.0.255"), full("127.2.0.254"), full("127.2.0.253"));
        for (InetAddressAndPort ep : targets.endpoints())
            ClusterMetadataTestHelper.register(ep, ep.addressBytes[1] == 1 ? "datacenter1" : "datacenter2", "rack1");
        pending = EndpointsForToken.empty(DatabaseDescriptor.getPartitioner().getToken(ByteBufferUtil.bytes(0)));
        SchemaLoader.createKeyspace("Foo", KeyspaceParams.nts("datacenter1", 3, "datacenter2", 3), SchemaLoader.standardCFMD("Foo", "Bar"));
        ks = Keyspace.open("Foo");
        cfs = ks.getColumnFamilyStore("Bar");
        SchemaLoader.createKeyspace("Foo2", KeyspaceParams.nts("datacenter2", 3), SchemaLoader.standardCFMD("Foo2", "Bar"));
    }

    @Before
    public void resetCounters()
    {
        ks.metric.writeFailedIdealCL.dec(ks.metric.writeFailedIdealCL.getCount());
    }

    /**
     * Validate that a successful write at ideal CL logs latency information. Also validates
     * DatacenterSyncWriteResponseHandler
     * @throws Throwable
     */
    @Test
    public void idealCLLatencyTracked() throws Throwable
    {
        long startingCount = ks.metric.idealCLWriteLatency.latency.getCount();
        //Specify query start time in past to ensure minimum latency measurement
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM, new Dispatcher.RequestTime(nanoTime() - DAYS.toNanos(1)));

        //dc1
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));

        // there are not enough responses for ideal EACH_QUORUM yet
        assertEquals(startingCount, ks.metric.idealCLWriteLatency.latency.getCount());

        //dc2
        awr.onResponse(createDummyMessage(4));
        awr.onResponse(createDummyMessage(5));

        // there are enough responses for ideal EACH_QUORUM, we should not wait for all responses
        assertTrue( TimeUnit.DAYS.toMicros(1) < ks.metric.idealCLWriteLatency.totalLatency.getCount());
        assertEquals(startingCount + 1, ks.metric.idealCLWriteLatency.latency.getCount());

        //Don't need the others
        awr.expired();
        awr.expired();

        assertEquals(0,  ks.metric.writeFailedIdealCL.getCount());
    }

    /**
     * Validate that WriteResponseHandler does the right thing on success.
     * @throws Throwable
     */
    @Test
    public void idealCLWriteResponeHandlerWorks() throws Throwable
    {
        long startingCount = ks.metric.idealCLWriteLatency.latency.getCount();
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ALL);

        //dc1
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));
        awr.onResponse(createDummyMessage(2));
        //dc2
        awr.onResponse(createDummyMessage(3));
        awr.onResponse(createDummyMessage(4));
        awr.onResponse(createDummyMessage(5));

        assertEquals(0,  ks.metric.writeFailedIdealCL.getCount());
        assertEquals(startingCount + 1, ks.metric.idealCLWriteLatency.latency.getCount());
    }

    /**
     * Validate that DatacenterWriteResponseHandler does the right thing on success.
     * @throws Throwable
     */
    @Test
    public void idealCLDatacenterWriteResponeHandlerWorks() throws Throwable
    {
        long startingCount = ks.metric.idealCLWriteLatency.latency.getCount();
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM);

        //dc1
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));
        awr.onResponse(createDummyMessage(2));
        //dc2
        awr.onResponse(createDummyMessage(3));
        awr.onResponse(createDummyMessage(4));
        awr.onResponse(createDummyMessage(5));

        assertEquals(0,  ks.metric.writeFailedIdealCL.getCount());
        assertEquals(startingCount + 1, ks.metric.idealCLWriteLatency.latency.getCount());
    }

    /**
     * Validate that failing to achieve ideal CL increments the failure counter
     * @throws Throwable
     */
    @Test
    public void failedIdealCLIncrementsStat() throws Throwable
    {
        ks.metric.idealCLWriteLatency.totalLatency.dec(ks.metric.idealCLWriteLatency.totalLatency.getCount());
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM);

        //Succeed in local DC
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));
        awr.onResponse(createDummyMessage(2));

        //Fail in remote DC
        awr.expired();
        awr.expired();
        awr.expired();
        assertEquals(1, ks.metric.writeFailedIdealCL.getCount());
        assertEquals(0, ks.metric.idealCLWriteLatency.totalLatency.getCount());
    }

    @Test
    public void failedIdealCLIncrementsStatForExplicitOnFailure()
    {
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM);

        long startingCountForWriteFailedIdealCL = ks.metric.writeFailedIdealCL.getCount();
        long startingCountForIdealCLWriteLatency = ks.metric.idealCLWriteLatency.totalLatency.getCount();


        //Succeed in local DC
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));
        awr.onResponse(createDummyMessage(2));


        //Fail in remote DC
        awr.onFailure(targets.get(3).endpoint(), RequestFailure.TIMEOUT);
        awr.onFailure(targets.get(4).endpoint(), RequestFailure.TIMEOUT);
        awr.onResponse(createDummyMessage(5));

        assertEquals(startingCountForWriteFailedIdealCL + 1, ks.metric.writeFailedIdealCL.getCount());
        assertEquals(startingCountForIdealCLWriteLatency, ks.metric.idealCLWriteLatency.totalLatency.getCount());
    }

    /**
     * Validate that failing to achieve ideal CL doesn't increase the failure counter when not meeting CL
     * @throws Throwable
     */
    @Test
    public void failedIdealCLDoesNotIncrementsStatOnQueryFailure() throws Throwable
    {
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM);

        long startingCount = ks.metric.writeFailedIdealCL.getCount();

        // Failure in local DC
        awr.onResponse(createDummyMessage(0));
        
        awr.expired();
        awr.expired();

        //Fail in remote DC
        awr.expired();
        awr.expired();
        awr.expired();

        assertEquals(startingCount, ks.metric.writeFailedIdealCL.getCount());
    }

    @Test
    public void failedIdealCLDoesNotIncrementsStatOnExplicitQueryFailure()
    {
        AbstractWriteResponseHandler awr = createWriteResponseHandler(ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM);

        long startingCountForWriteFailedIdealCL = ks.metric.writeFailedIdealCL.getCount();
        long startingCountForIdealCLWriteLatency = ks.metric.idealCLWriteLatency.totalLatency.getCount();


        //Fail in local DC
        awr.onFailure(targets.get(0).endpoint(), RequestFailure.TIMEOUT);
        awr.onFailure(targets.get(1).endpoint(), RequestFailure.TIMEOUT);
        awr.onResponse(createDummyMessage(2));


        //Fail in remote DC
        awr.onFailure(targets.get(3).endpoint(), RequestFailure.TIMEOUT);
        awr.onFailure(targets.get(4).endpoint(), RequestFailure.TIMEOUT);
        awr.onResponse(createDummyMessage(5));

        assertEquals(startingCountForWriteFailedIdealCL, ks.metric.writeFailedIdealCL.getCount());
        assertEquals(startingCountForIdealCLWriteLatency, ks.metric.idealCLWriteLatency.totalLatency.getCount());
    }

    @Test
    public void testNoHintAfterTheNativeDeadline()
    {
        Mutation mutation = new RowUpdateBuilder(cfs.metadata(), FBUtilities.timestampMicros(), "key").clustering("c").add("val", "v").build();
        Dispatcher.RequestTime requestTime = new Dispatcher.RequestTime(nanoTime() - DAYS.toNanos(1));
        RequestFailure retryOnDifferentSystem = RequestFailure.forReason(RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM);
        assertNotNull(hintOnFailure(createWriteResponseHandler(ConsistencyLevel.ONE, ConsistencyLevel.ONE, requestTime, () -> mutation), 0, RequestFailure.UNKNOWN));
        assertNotNull(hintOnFailure(createWriteResponseHandler(ConsistencyLevel.ONE, ConsistencyLevel.ONE, requestTime, () -> mutation), 0, retryOnDifferentSystem));

        DatabaseDescriptor.setEnforceNativeDeadlineForHints(true);
        try
        {
            assertNull(hintOnFailure(createWriteResponseHandler(ConsistencyLevel.ONE, ConsistencyLevel.ONE, requestTime, () -> mutation), 0, RequestFailure.UNKNOWN));
            assertNull(hintOnFailure(createWriteResponseHandler(ConsistencyLevel.ONE, ConsistencyLevel.ONE, requestTime, () -> mutation), 0, retryOnDifferentSystem));
        }
        finally
        {
            DatabaseDescriptor.setEnforceNativeDeadlineForHints(false);
        }
    }

    @Test
    public void testNoLocalWriteRequeuedAfterTheNativeDeadline()
    {
        Dispatcher.RequestTime requestTime = new Dispatcher.RequestTime(nanoTime() - DAYS.toNanos(1));
        writeLocally("requeued", requestTime);
        Util.getOnlyRow(Util.cmd(cfs, "requeued").build());

        DatabaseDescriptor.setEnforceNativeDeadlineForHints(true);
        try
        {
            writeLocally("dropped", requestTime);
            Util.assertEmpty(Util.cmd(cfs, "dropped").build());
        }
        finally
        {
            DatabaseDescriptor.setEnforceNativeDeadlineForHints(false);
        }
    }
    /**
     * EACH_QUORUM waits for a pending replica's datacenter even if the replica leaves the cluster metadata before the
     * handler is made.
     */
    @Test
    public void eachQuorumWithPendingReplicaRemovedAfterPlanning() throws Throwable
    {
        Replica removed = full("127.1.0.252");
        ClusterMetadataTestHelper.register(removed.endpoint(), "datacenter1", "rack1");
        EndpointsForToken withRemoved = EndpointsForToken.of(targets.token(), removed);
        Function<ClusterMetadata, EndpointsForToken> pendingIn = (cm) -> cm.directory.peerId(removed.endpoint()) == null ? pending : withRemoved;
        ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, (cm) -> targets, pendingIn, Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll);
        ClusterMetadataTestHelper.unregister(removed.endpoint());

        AtomicBoolean completed = new AtomicBoolean();
        AbstractWriteResponseHandler awr = ks.getReplicationStrategy().getWriteResponseHandler(plan, () -> completed.set(true), WriteType.SIMPLE, null, Dispatcher.RequestTime.forImmediateExecution());
        awr.onResponse(createDummyMessage(0));
        awr.onResponse(createDummyMessage(1));
        awr.onResponse(createDummyMessage(3));
        awr.onResponse(createDummyMessage(4));
        // datacenter1 needs a third response for the pending replica
        assertFalse(completed.get());
        awr.onResponse(Message.builder(Verb.ECHO_REQ, noPayload).from(removed.endpoint()).build());
        awr.get();
        assertTrue(completed.get());
    }
    /**
     * Validate that a hint written for a CL.ANY write doesn't count towards the ideal CL, with no replicas in the
     * coordinator's datacenter
     */
    @Test
    public void idealCLDoesNotCountHintForAnyWrite() throws Throwable
    {
        Keyspace remoteKs = Keyspace.open("Foo2");
        long startingCount = remoteKs.metric.idealCLWriteLatency.latency.getCount();
        long startingFailures = remoteKs.metric.writeFailedIdealCL.getCount();
        EndpointsForToken remoteTargets = EndpointsForToken.of(targets.token(), targets.get(3), targets.get(4), targets.get(5));
        AbstractWriteResponseHandler<IMutation> awr = remoteKs.getReplicationStrategy().getWriteResponseHandler(ReplicaPlans.forWrite(remoteKs, ConsistencyLevel.ANY, (cm) -> remoteTargets, (cm) -> pending, Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll),
                                                                                                             null, WriteType.SIMPLE, null, Dispatcher.RequestTime.forImmediateExecution(), ConsistencyLevel.EACH_QUORUM);

        //The first replica is down and gets a hint
        awr.expired();
        Mutation mutation = new RowUpdateBuilder(remoteKs.getColumnFamilyStore("Bar").metadata(), 0, "key").clustering("c").add("val", "v").build();
        StorageProxy.submitHint(mutation, remoteTargets.get(0), awr).get();
        awr.get();

        awr.onResponse(createDummyMessage(4));
        awr.onResponse(createDummyMessage(5));

        assertEquals(startingFailures, remoteKs.metric.writeFailedIdealCL.getCount());
        assertEquals(startingCount + 1, remoteKs.metric.idealCLWriteLatency.latency.getCount());
    }

    /**
     * Validate that a replica known to be down when a logged batch is written counts towards the ideal CL
     */
    @Test
    public void failedIdealCLIncrementsStatForBatchWithDownReplica()
    {
        Keyspace remoteKs = Keyspace.open("Foo2");
        long startingFailures = remoteKs.metric.writeFailedIdealCL.getCount();
        EndpointsForToken remoteTargets = EndpointsForToken.of(targets.token(), targets.get(3), targets.get(4), targets.get(5));
        AbstractWriteResponseHandler<?> wrapped = remoteKs.getReplicationStrategy().getWriteResponseHandler(ReplicaPlans.forWrite(remoteKs, ConsistencyLevel.ONE, (cm) -> remoteTargets, (cm) -> pending, Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll),
                                                                                                         null, WriteType.BATCH, null, Dispatcher.RequestTime.forImmediateExecution(), ConsistencyLevel.EACH_QUORUM);
        AbstractWriteResponseHandler awr = new BatchlogResponseHandler<>(wrapped, 1, new BatchlogResponseHandler.BatchlogCleanup(1, () -> {}), Dispatcher.RequestTime.forImmediateExecution());

        //The first replica is down
        awr.expired();
        awr.onResponse(createDummyMessage(4));
        awr.onFailure(targets.get(5).endpoint(), RequestFailure.TIMEOUT);

        assertEquals(startingFailures + 1, remoteKs.metric.writeFailedIdealCL.getCount());
    }

    private static AbstractWriteResponseHandler createWriteResponseHandler(ConsistencyLevel cl, ConsistencyLevel ideal)
    {
        return createWriteResponseHandler(cl, ideal, Dispatcher.RequestTime.forImmediateExecution());
    }

    private static AbstractWriteResponseHandler createWriteResponseHandler(ConsistencyLevel cl, ConsistencyLevel ideal, Dispatcher.RequestTime requestTime)
    {
        return createWriteResponseHandler(cl, ideal, requestTime, null);
    }

    private static AbstractWriteResponseHandler createWriteResponseHandler(ConsistencyLevel cl, ConsistencyLevel ideal, Dispatcher.RequestTime requestTime, @Nullable Supplier<Mutation> hintOnFailure)
    {
        return ks.getReplicationStrategy().getWriteResponseHandler(ReplicaPlans.forWrite(ks, cl, (cm) -> targets, (cm) -> pending, Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll),
                                                                   null, WriteType.SIMPLE, hintOnFailure, requestTime, ideal);
    }

    /**
     * The hint written by the handler on the failure of the given replica, or null if none is written, the hint
     * service's writes stubbed.
     */
    private static Hint hintOnFailure(AbstractWriteResponseHandler<?> handler, int target, RequestFailure failure)
    {
        HintsService hintsService = HintsService.instance;
        HintsService.instance = spy(hintsService);
        try
        {
            doNothing().when(HintsService.instance).write(anyCollection(), any(Hint.class));
            handler.onFailure(targets.get(target).endpoint(), failure);
            awaitMutationStage();
            ArgumentCaptor<Hint> hint = ArgumentCaptor.forClass(Hint.class);
            verify(HintsService.instance, atMost(1)).write(anyCollection(), hint.capture());
            return hint.getAllValues().isEmpty() ? null : hint.getValue();
        }
        finally
        {
            HintsService.instance = hintsService;
        }
    }

    /**
     * Writes a row to the given partition through StorageProxy with the local replica as the only replica, and waits for
     * the mutation stage.
     */
    private static void writeLocally(String key, Dispatcher.RequestTime requestTime)
    {
        Mutation mutation = new RowUpdateBuilder(cfs.metadata(), FBUtilities.timestampMicros(), key).clustering("c").add("val", "v").build();
        EndpointsForToken self = EndpointsForToken.of(mutation.key().getToken(), ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort()));
        ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.ONE, (cm) -> self, (cm) -> EndpointsForToken.empty(self.token()), Epoch.FIRST, Predicates.alwaysTrue(), ReplicaPlans.writeAll);
        AbstractWriteResponseHandler<IMutation> handler = ks.getReplicationStrategy().getWriteResponseHandler(plan, null, WriteType.SIMPLE, null, requestTime);
        StorageProxy.sendToHintedReplicas(mutation, plan, handler, DatabaseDescriptor.getLocalDataCenter(), Stage.MUTATION, requestTime);
        awaitMutationStage();
    }

    /** Waits for the mutation stage, which writes the hints and runs the requeued local writes, to run its tasks. */
    private static void awaitMutationStage()
    {
        Util.spinUntilTrue(() -> Stage.MUTATION.executor().getPendingTaskCount() == 0 && Stage.MUTATION.executor().getActiveTaskCount() == 0);
    }

    private static Message createDummyMessage(int target)
    {
        return Message.builder(Verb.ECHO_REQ, noPayload)
                      .from(targets.get(target).endpoint())
                      .build();
    }
}
