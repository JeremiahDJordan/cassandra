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
package org.apache.cassandra.service.reads;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SimpleBuilders;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ReplicaResponseSizeMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.*;

/**
 * Integration tests for ReadCallback replica response size metrics tracking.
 * This test class verifies that read responses from replicas are properly tracked in metrics.
 */
public class ReadCallbackTest extends AbstractReadResponseTest
{
    private SinglePartitionReadCommand command;
    private EndpointsForToken targetReplicas;
    
    @Before
    public void setUp()
    {
        dk = dk("key1");
        nowInSec = FBUtilities.nowInSeconds();
        command = SinglePartitionReadCommand.fullPartitionRead(cfm, nowInSec, dk);
        targetReplicas = EndpointsForToken.of(dk.getToken(), full(EP1), full(EP2), full(EP3));
    }
    
    /**
     * Test that read response metrics are properly collected for remote responses
     */
    @Test
    public void testReadResponseMetricsForRemoteResponses() throws Throwable
    {
        long initialTotalBytes = ReplicaResponseSizeMetrics.totalBytesReceived.getCount();
        long initialReadBytes = ReplicaResponseSizeMetrics.readResponseBytesReceived.getCount();
        long initialHistogramCount = ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount();
        
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = 
            new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker());
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = 
            new ReadCallback<>(resolver, command, plan, queryStartNanoTime());
        
        PartitionUpdate.Builder updateBuilder = PartitionUpdate.builder(cfm, dk, cfm.regularAndStaticColumns(), 1);
        updateBuilder.add(createRow(1000, 1, "value1"));
        PartitionUpdate update = updateBuilder.build();
        ReadResponse readResponse = command.createResponse(iter(update), command.executionController().getRepairedDataInfo());
        
        callback.onResponse(createReadResponseMessage(readResponse, EP1));
        callback.onResponse(createReadResponseMessage(readResponse, EP2));
        
        callback.awaitResults();
        
        assertTrue("Total bytes metric should have increased",
                   ReplicaResponseSizeMetrics.totalBytesReceived.getCount() > initialTotalBytes);
        assertTrue("Read bytes metric should have increased", 
                   ReplicaResponseSizeMetrics.readResponseBytesReceived.getCount() > initialReadBytes);
        assertTrue("Histogram count should have increased by at least 2", 
                   ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount() >= initialHistogramCount + 2);
    }
    
    
    /**
     * Test that read response metrics track all responses, including those after consistency is met
     */
    @Test
    public void testReadResponseMetricsTracksAllResponses() throws Throwable
    {
        long initialHistogramCount = ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount();
        
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = 
            new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker());
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = 
            new ReadCallback<>(resolver, command, plan, queryStartNanoTime());
        
        PartitionUpdate.Builder updateBuilder = PartitionUpdate.builder(cfm, dk, cfm.regularAndStaticColumns(), 1);
        updateBuilder.add(createRow(1000, 1, "value1"));
        PartitionUpdate update = updateBuilder.build();
        ReadResponse readResponse = command.createResponse(iter(update), command.executionController().getRepairedDataInfo());
        
        callback.onResponse(createReadResponseMessage(readResponse, EP1));
        callback.onResponse(createReadResponseMessage(readResponse, EP2));
        callback.onResponse(createReadResponseMessage(readResponse, EP3)); // Extra response after consistency met
        
        assertTrue("All responses should be tracked, not just those meeting consistency",
                   ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount() >= initialHistogramCount + 3);
    }
    
    /**
     * Test that metrics collection handles unsupported responses
     */
    @Test
    public void testReadResponseMetricsHandlesUnsupportedResponse() throws Throwable
    {
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.ONE, targetReplicas);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = 
            new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker());
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = 
            new ReadCallback<>(resolver, command, plan, queryStartNanoTime());
        
        // Test with a response that doesn't support size tracking
        ReadResponse unsupportedResponse = new TestUnsupportedReadResponse();
        Message<ReadResponse> message = Message.builder(Verb.READ_RSP, unsupportedResponse)
                                               .from(EP1)
                                               .build();
        
        // This should not throw an exception even though the response doesn't support tracking
        callback.onResponse(message);
    }
    
    /**
     * Test that MultiRangeReadResponse doesn't cause exceptions in metrics tracking
     */
    @Test
    public void testReadResponseMetricsWithMultiRangeReadResponse() throws Throwable
    {
        long initialHistogramCount = ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount();
        
        PartitionRangeReadCommand partitionRangeCommand = PartitionRangeReadCommand.allDataRead(cfm, nowInSec);
        
        AbstractBounds<PartitionPosition> keyRange = new Bounds<>(dk.getToken().minKeyBound(), dk.getToken().maxKeyBound());
        MultiRangeReadCommand multiRangeCommand = MultiRangeReadCommand.create(partitionRangeCommand, 
                                                                                Collections.singletonList(keyRange), 
                                                                                false);
        
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = 
            new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker());
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = 
            new ReadCallback<>(resolver, command, plan, queryStartNanoTime());
        
        PartitionUpdate.Builder updateBuilder = PartitionUpdate.builder(cfm, dk, cfm.regularAndStaticColumns(), 1);
        updateBuilder.add(createRow(1000, 1, "value1"));
        PartitionUpdate update = updateBuilder.build();
        UnfilteredPartitionIterator data = iter(update);
        
        ReadResponse multiRangeResponse = multiRangeCommand.createResponse(data, null);
        
        Message<ReadResponse> message = Message.builder(Verb.READ_RSP, multiRangeResponse)
                                               .from(EP1)
                                               .build();
        
        // Should handle gracefully without exceptions
        callback.onResponse(message);
        
        // Another response to meet consistency
        callback.onResponse(createReadResponseMessage(
            command.createResponse(iter(update), command.executionController().getRepairedDataInfo()), EP2));
        
        callback.awaitResults();
        
        // Verify we didn't increment metrics for the MultiRangeReadResponse since it doesn't support tracking
        // But we should have incremented for the regular response
        assertTrue("Regular response should still be tracked",
                   ReplicaResponseSizeMetrics.readResponseBytesPerResponse.getCount() > initialHistogramCount);
    }
    
    /**
     * Test that digest responses are handled correctly for metrics
     */
    @Test
    public void testReadResponseMetricsWithDigestResponses() throws Throwable
    {
        long initialReadBytes = ReplicaResponseSizeMetrics.readResponseBytesReceived.getCount();
        
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = 
            new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker());
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = 
            new ReadCallback<>(resolver, command, plan, queryStartNanoTime());
        
        ReadResponse digestResponse = ReadResponse.createDigestResponse(iter(PartitionUpdate.emptyUpdate(cfm, dk)), command);
        
        callback.onResponse(createReadResponseMessage(digestResponse, EP1));
        callback.onResponse(createReadResponseMessage(digestResponse, EP2));
        
        assertTrue("Digest responses should also be tracked in metrics",
                   ReplicaResponseSizeMetrics.readResponseBytesReceived.getCount() > initialReadBytes);
    }
    
    @Test
    public void testWhenSignalledRunsOnceOnSignal()
    {
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
            new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime());
        AtomicInteger runs = new AtomicInteger();
        callback.whenSignalled(runs::incrementAndGet);

        callback.onResponse(createReadResponseMessage(dataResponse(), EP1));
        assertEquals(0, runs.get());
        callback.onResponse(createReadResponseMessage(dataResponse(), EP2));
        assertEquals(1, runs.get());
        callback.onResponse(createReadResponseMessage(dataResponse(), EP3));
        callback.expire();
        assertEquals(1, runs.get());
        callback.checkResults();
    }

    @Test
    public void testWhenSignalledRunsAtOnceIfSignalled()
    {
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
            new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime());
        callback.onResponse(createReadResponseMessage(dataResponse(), EP1));
        callback.onResponse(createReadResponseMessage(dataResponse(), EP2));

        AtomicInteger runs = new AtomicInteger();
        callback.whenSignalled(runs::incrementAndGet);
        assertEquals(1, runs.get());
        callback.checkResults();
    }

    @Test
    public void testExpireBeforeResponses()
    {
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
            new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime());
        AtomicInteger runs = new AtomicInteger();
        callback.whenSignalled(runs::incrementAndGet);
        callback.onResponse(createReadResponseMessage(dataResponse(), EP1));

        callback.expire();
        assertEquals(1, runs.get());
        callback.onResponse(createReadResponseMessage(dataResponse(), EP2));
        assertEquals(1, runs.get());
        assertThatThrownBy(callback::checkResults).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testFailureSignalsBeforeExpire()
    {
        ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
            new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime());
        AtomicInteger runs = new AtomicInteger();
        callback.whenSignalled(runs::incrementAndGet);

        callback.onFailure(EP1, RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        callback.onFailure(EP2, RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        assertEquals(1, runs.get());
        callback.expire();
        assertEquals(1, runs.get());
        assertThatThrownBy(callback::checkResults).isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void testNoSpeculativeRetrySignalsAfterFailure()
    {
        EndpointsForToken candidates = EndpointsForToken.of(dk.getToken(), full(EP1), full(EP2), full(EP3));
        ReplicaPlan.SharedForTokenRead plan =
            ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM, candidates, candidates.subList(0, 2)));
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
            new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime(), true);
        AtomicInteger runs = new AtomicInteger();
        callback.whenSignalled(runs::incrementAndGet);

        callback.onFailure(EP2, RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        assertEquals(0, runs.get());
        callback.onNoSpeculativeRetry();
        assertEquals(1, runs.get());
        assertThatThrownBy(callback::checkResults).isInstanceOf(ReadFailureException.class);
    }

    @Test
    public void testResponseRacesExpiry() throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            for (int i = 0; i < 1000; i++)
            {
                ReplicaPlan.SharedForTokenRead plan = plan(ConsistencyLevel.QUORUM, targetReplicas);
                ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback =
                    new ReadCallback<>(new DigestResolver<>(command, plan, queryStartNanoTime(), noopReadTracker()), command, plan, queryStartNanoTime());
                callback.onResponse(createReadResponseMessage(dataResponse(), EP1));
                AtomicReference<Thread> listenerThread = new AtomicReference<>();
                AtomicInteger runs = new AtomicInteger();
                callback.whenSignalled(() -> {
                    runs.incrementAndGet();
                    listenerThread.set(Thread.currentThread());
                });

                ReadResponse response = dataResponse();
                CyclicBarrier start = new CyclicBarrier(2);
                AtomicReference<Thread> expiryThread = new AtomicReference<>();
                Future<?> responding = executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    callback.onResponse(createReadResponseMessage(response, EP2));
                    return null;
                });
                Future<?> expiring = executor.submit(() -> {
                    expiryThread.set(Thread.currentThread());
                    start.await(30, TimeUnit.SECONDS);
                    callback.expire();
                    return null;
                });
                responding.get(30, TimeUnit.SECONDS);
                expiring.get(30, TimeUnit.SECONDS);

                assertEquals(1, runs.get());
                if (listenerThread.get() == expiryThread.get())
                    assertThatThrownBy(callback::checkResults).isInstanceOf(ReadTimeoutException.class);
                else
                    callback.checkResults();
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private ReadResponse dataResponse()
    {
        PartitionUpdate.Builder builder = PartitionUpdate.builder(cfm, dk, cfm.regularAndStaticColumns(), 1);
        builder.add(createRow(1000, 1, "value1"));
        try (ReadExecutionController controller = command.executionController())
        {
            return command.createResponse(iter(builder.build()), controller.getRepairedDataInfo());
        }
    }

    // Helper methods
    
    private Message<ReadResponse> createReadResponseMessage(ReadResponse response, InetAddressAndPort from)
    {
        return Message.builder(Verb.READ_RSP, response)
                      .from(from)
                      .build();
    }
    
    private Row createRow(long timestamp, int clustering, String value)
    {
        SimpleBuilders.RowBuilder builder = new SimpleBuilders.RowBuilder(cfm, Integer.toString(clustering));
        builder.timestamp(timestamp).add("c1", value);
        return builder.build();
    }
    
    private Dispatcher.RequestTime queryStartNanoTime()
    {
        return Dispatcher.RequestTime.forImmediateExecution();
    }
    
    private ReplicaPlan.SharedForTokenRead plan(ConsistencyLevel consistencyLevel, EndpointsForToken replicas)
    {
        return ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(ks, ks.getReplicationStrategy(), consistencyLevel, replicas, replicas));
    }
    
    // Test implementation that doesn't support response size tracking
    private static class TestUnsupportedReadResponse extends ReadResponse
    {
        @Override
        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            return EmptyIterators.unfilteredPartition(command.metadata());
        }
        
        @Override
        public ByteBuffer digest(ReadCommand command)
        {
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        }
        
        @Override
        public ByteBuffer repairedDataDigest()
        {
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        }
        
        @Override
        public boolean isRepairedDigestConclusive()
        {
            return false;
        }
        
        @Override
        public boolean mayIncludeRepairedDigest()
        {
            return false;
        }
        
        @Override
        public boolean isDigestResponse()
        {
            return false;
        }
        
        @Override
        public boolean supportsResponseSizeTracking()
        {
            return false; // This response type doesn't support size tracking
        }
    }
}
