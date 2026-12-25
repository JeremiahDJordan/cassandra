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

package org.apache.cassandra.service.accord;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;

import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import accord.api.DataStore;
import accord.local.CommandStore;
import accord.local.Node;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.topology.TopologyException;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordFetchCoordinator.StreamData;
import org.apache.cassandra.service.accord.execution.ExclusiveExecutor;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamCoordinator;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.streaming.StreamingChannel;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.cql3.statements.schema.CreateTableStatement.parse;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

public class AccordFetchCoordinatorTest
{
    private static final Node.Id PEER = new Node.Id(2);

    private TokenRange range;
    // whether each call was made by the executor of the coordinator
    private BlockingQueue<Boolean> inExecutor;
    private TestCoordinator coordinator;

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace("ks", KeyspaceParams.simple(1),
                                    parse("CREATE TABLE tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'", "ks"));
        StorageService.instance.initServer();
    }

    @Before
    public void before() throws TopologyException
    {
        TableMetadata metadata = Schema.instance.getTableMetadata("ks", "tbl");
        range = TokenRange.fullRange(metadata.id, metadata.partitioner);
        inExecutor = new LinkedBlockingQueue<>();
        Node node = AccordService.instance().node();
        coordinator = new TestCoordinator(node, node.commandStores().all()[0]);
    }

    @Test
    public void testStart() throws InterruptedException
    {
        coordinator.start();
        assertInExecutor();
    }

    @Test
    public void testStreamCompleted() throws InterruptedException
    {
        TimeUUID planId = nextTimeUUID();
        StreamCoordinator streams = new StreamCoordinator(StreamOperation.BOOTSTRAP, 1, Mockito.mock(StreamingChannel.Factory.class), false, false, null, PreviewKind.NONE);
        coordinator.onRegister(new StreamResultFuture(planId, StreamOperation.BOOTSTRAP, streams));
        coordinator.onReadOk(PEER, coordinator.commandStore(), StreamData.of(range, planId, true), Ranges.of(range));
        assertInExecutor();
    }

    @Test
    public void testAbort() throws InterruptedException
    {
        coordinator.result().abort(Ranges.of(range));
        assertInExecutor();
        Assert.assertEquals(Ranges.EMPTY, getBlocking(coordinator.result()));

        // there is nothing left to fetch
        coordinator.start();
        getBlocking(coordinator.executor().chain(() -> {}));
        Assert.assertEquals(1, coordinator.done);
    }

    @Test
    public void testStartFails() throws InterruptedException
    {
        coordinator.failure = new IllegalStateException();
        coordinator.start();
        assertInExecutor();
        coordinator.result().abort(Ranges.of(range));
        assertInExecutor();
        getBlocking(coordinator.executor().chain(() -> {}));
        Assert.assertEquals(1, coordinator.done);
        Assert.assertTrue(coordinator.result().isDone());
        Assert.assertFalse(coordinator.result().isSuccess());
        Assert.assertFalse(Iterables.contains(AccordService.instance().node().coordinations(), coordinator));
    }

    private void assertInExecutor() throws InterruptedException
    {
        Assert.assertEquals(Boolean.TRUE, inExecutor.poll(1, TimeUnit.MINUTES));
    }

    private class TestCoordinator extends AccordFetchCoordinator
    {
        volatile int done;
        volatile RuntimeException failure;

        TestCoordinator(Node node, CommandStore commandStore) throws TopologyException
        {
            super(node, Ranges.of(range), AccordTestUtils.txnId(node.epoch(), 1, 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range), SortedArrayList.ofSorted(), Mockito.mock(DataStore.FetchRanges.class), commandStore);
        }

        @Override
        protected void exhausted(Ranges exhausted)
        {
            record();
            if (failure != null)
                throw failure;
        }

        @Override
        protected void success(Node.Id to, Ranges ranges)
        {
            record();
        }

        @Override
        protected void abort(Ranges abort)
        {
            super.abort(abort);
            record();
        }

        @Override
        protected void onDone(Ranges success, Throwable failure)
        {
            ++done;
            super.onDone(success, failure);
        }

        private void record()
        {
            inExecutor.add(((ExclusiveExecutor) executor()).inExecutor());
        }
    }
}
