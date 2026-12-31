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

package org.apache.cassandra.service.reads.trie;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;

import com.dynatrace.hash4j.hashing.HashValue128;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.Collections.emptyMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieReadRequestTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());
    private static SSTableFormat<?, ?> savedFormat;
    private static final BiPredicate<Message<?>, InetAddressAndPort> DROP_ALL = (message, to) -> false;
    private static ExecutorService executor;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        executor = Executors.newFixedThreadPool(4);
        MessagingService.instance().outboundSink.add(DROP_ALL);
    }

    @AfterClass
    public static void tearDownClass()
    {
        MessagingService.instance().outboundSink.remove(DROP_ALL);
        if (executor != null)
            executor.shutdownNow();
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        PROPERTIES.close();
    }

    private SinglePartitionReadCommand createCommandWithRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'hello')");
        TableMetadata meta = currentTableMetadata();
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(1));
        return SinglePartitionReadCommand.fullPartitionRead(meta, nowInSec(), key);
    }

    private TrieReadResponse.TrieDataResponse executePooledData(ReadCommand cmd)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            return (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
        }
    }

    private static TrieReadResponse.TrieDigestResponse digestResponse()
    {
        return new TrieReadResponse.TrieDigestResponse(TrieSummaryMode.EXACT, false, new HashValue128(1L, 2L));
    }

    @Test
    public void testConcurrentQuorumWakeup() throws Throwable
    {
        SinglePartitionReadCommand cmd = createCommandWithRow();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
        TrieReadResponse.TrieDataResponse dataRsp = executePooledData(cmd);
        try
        {
            TrieReadRequest req = TrieReadRequest.simple(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, cmd.copyAsDigestQuery(r2)),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.QUORUM,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cmd,
                Dispatcher.RequestTime.forImmediateExecution(),
                Clock.Global.nanoTime() + TimeUnit.SECONDS.toNanos(10));
            req.start(false);

            Future<?> deliver = executor.submit(() -> {
                try
                {
                    Thread.sleep(25);
                    assertTrue(req.recordSuccess(1, r2.endpoint(), digestResponse(), emptyMap(), true));
                    Thread.sleep(25);
                    assertTrue(req.recordSuccess(0, r1.endpoint(), dataRsp, emptyMap(), true));
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            });

            TrieReadRequest.ParallelReadResult result = req.await();
            deliver.get(5, TimeUnit.SECONDS);
            try
            {
                assertEquals(2, result.responses.length);
                assertNotNull(result.responses[0]);
                assertNotNull(result.responses[1]);
                assertFalse(result.responses[0].isDigestResponse());
                assertTrue(result.responses[1].isDigestResponse());
            }
            finally
            {
                for (TrieReadResponse rsp : result.responses)
                {
                    if (rsp != null)
                        rsp.release();
                }
            }
        }
        finally
        {
            dataRsp.release();
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testLateCallbackRaceWithAwaitAndCancel() throws Throwable
    {
        SinglePartitionReadCommand cmd = createCommandWithRow();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
        Replica r3 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.12"), ReplicaUtils.FULL_RANGE);

        for (int iter = 0; iter < 200; iter++)
        {
            TrieReadResponse.TrieDataResponse rsp0 = executePooledData(cmd);
            TrieReadResponse.TrieDataResponse rsp2 = executePooledData(cmd);
            try
            {
                TrieReadRequest req = TrieReadRequest.simple(
                    Arrays.asList(r1, r2, r3),
                    Arrays.asList(cmd, cmd.copyAsDigestQuery(r2), cmd),
                    Verb.TRIE_READ_REQ,
                    ConsistencyLevel.QUORUM,
                    2,
                    TrieReadCommand.ResponseUse.MERGED,
                    cmd,
                    Dispatcher.RequestTime.forImmediateExecution(),
                    Clock.Global.nanoTime() + TimeUnit.SECONDS.toNanos(10));
                req.start(false);

                CountDownLatch gate = new CountDownLatch(1);
                boolean cancelMode = (iter & 1) == 1;
                Future<?> lateCallback = executor.submit(() -> {
                    awaitLatch(gate);
                    req.recordSuccess(2, r3.endpoint(), rsp2, emptyMap(), true);
                });

                if (cancelMode)
                {
                    assertTrue(req.recordSuccess(0, r1.endpoint(), rsp0, emptyMap(), true));
                    gate.countDown();
                    req.cancelAndRelease();
                    // Second cancel must be a safe no-op with no double-release.
                    req.cancelAndRelease();
                    lateCallback.get(5, TimeUnit.SECONDS);
                }
                else
                {
                    assertTrue(req.recordSuccess(0, r1.endpoint(), rsp0, emptyMap(), true));
                    assertTrue(req.recordSuccess(1, r2.endpoint(), digestResponse(), emptyMap(), true));
                    gate.countDown();
                    TrieReadRequest.ParallelReadResult res = req.await();
                    lateCallback.get(5, TimeUnit.SECONDS);
                    for (TrieReadResponse r : res.responses)
                    {
                        if (r != null)
                            r.release();
                    }
                }
            }
            finally
            {
                rsp0.release();
                rsp2.release();
            }
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testDynamicSpeculationDispatchAndWakeup() throws Throwable
    {
        SinglePartitionReadCommand cmd = createCommandWithRow();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        long prevSampleMicros = cfs.sampleReadLatencyMicros;
        long specBefore = cfs.metric.speculativeRetries.getCount();

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
        Replica r3 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.12"), ReplicaUtils.FULL_RANGE);
        EndpointsForToken candidates = EndpointsForToken.of(cmd.partitionKey().getToken(), r1, r2, r3);
        EndpointsForToken contacts = EndpointsForToken.of(cmd.partitionKey().getToken(), r1, r2);
        ReplicaPlan.ForTokenRead tokenPlan = new ReplicaPlan.ForTokenRead(cfs.keyspace,
                                                                          cfs.keyspace.getReplicationStrategy(),
                                                                          ConsistencyLevel.QUORUM,
                                                                          candidates,
                                                                          contacts);

        TrieReadResponse.TrieDataResponse dataRsp = executePooledData(cmd);
        cfs.sampleReadLatencyMicros = TimeUnit.MILLISECONDS.toMicros(15);
        try
        {
            Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
            TrieReadRequest req = new TrieReadRequest(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, cmd.copyAsDigestQuery(r2)),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.QUORUM,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cfs,
                tokenPlan,
                cmd,
                TrieReadRequest.SpeculationMode.DYNAMIC,
                requestTime,
                Clock.Global.nanoTime() + TimeUnit.SECONDS.toNanos(10));
            req.start(false);
            assertTrue(req.recordSuccess(0, r1.endpoint(), dataRsp, emptyMap(), true));

            Future<?> deliverSpec = executor.submit(() -> {
                try
                {
                    // Wait until dynamic speculation has fired, then complete slot 2.
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (cfs.metric.speculativeRetries.getCount() == specBefore && System.nanoTime() < deadline)
                        Thread.sleep(5);
                    assertTrue(req.recordSuccess(2, r3.endpoint(), digestResponse(), emptyMap(), true));
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            });

            TrieReadRequest.ParallelReadResult result = req.await();
            deliverSpec.get(5, TimeUnit.SECONDS);
            try
            {
                assertEquals(specBefore + 1, cfs.metric.speculativeRetries.getCount());
                assertEquals(3, result.replicas.size());
                assertNotNull(result.responses[0]);
                assertNotNull(result.responses[2]);
            }
            finally
            {
                for (TrieReadResponse rsp : result.responses)
                {
                    if (rsp != null)
                        rsp.release();
                }
            }
        }
        finally
        {
            cfs.sampleReadLatencyMicros = prevSampleMicros;
            dataRsp.release();
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testImpossibilityFailureWakeup() throws Throwable
    {
        SinglePartitionReadCommand cmd = createCommandWithRow();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
        TrieReadResponse.TrieDataResponse dataRsp = executePooledData(cmd);
        try
        {
            TrieReadRequest req = TrieReadRequest.simple(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, cmd.copyAsDigestQuery(r2)),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.ALL,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cmd,
                Dispatcher.RequestTime.forImmediateExecution(),
                Clock.Global.nanoTime() + TimeUnit.SECONDS.toNanos(10));
            req.start(false);
            assertTrue(req.recordSuccess(0, r1.endpoint(), dataRsp, emptyMap(), true));

            Future<?> deliverFailure = executor.submit(() -> {
                try
                {
                    Thread.sleep(30);
                    req.recordFailure(r2.endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES, null);
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            });

            long startNanos = System.nanoTime();
            try
            {
                req.await();
                fail("Expected ReadFailureException");
            }
            catch (ReadFailureException expected)
            {
                assertEquals(1, expected.received);
                assertEquals(2, expected.blockFor);
            }
            deliverFailure.get(5, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertTrue("Expected prompt wakeup on impossibility, took " + elapsedMs + "ms", elapsedMs < 3000);
        }
        finally
        {
            dataRsp.release();
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    @Test
    public void testTimeoutAndInterruptReleasePartialResponses() throws Throwable
    {
        SinglePartitionReadCommand cmd = createCommandWithRow();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();

        Replica r1 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.10"), ReplicaUtils.FULL_RANGE);
        Replica r2 = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.11"), ReplicaUtils.FULL_RANGE);
        TrieReadResponse.TrieDataResponse dataRsp = executePooledData(cmd);
        try
        {
            // Timeout path with one partial data response buffered.
            TrieReadRequest timeoutReq = TrieReadRequest.simple(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, cmd.copyAsDigestQuery(r2)),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.ALL,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cmd,
                Dispatcher.RequestTime.forImmediateExecution(),
                Clock.Global.nanoTime() + TimeUnit.MILLISECONDS.toNanos(40));
            timeoutReq.start(false);
            assertTrue(timeoutReq.recordSuccess(0, r1.endpoint(), dataRsp, emptyMap(), true));
            try
            {
                timeoutReq.await();
                fail("Expected ReadTimeoutException");
            }
            catch (ReadTimeoutException expected)
            {
                assertEquals(1, expected.received);
                assertEquals(2, expected.blockFor);
                assertTrue(expected.dataPresent);
            }

            // Interrupt path wakes immediately, preserves interrupt flag, and releases buffered payload.
            TrieReadRequest interruptReq = TrieReadRequest.simple(
                Arrays.asList(r1, r2),
                Arrays.asList(cmd, cmd.copyAsDigestQuery(r2)),
                Verb.TRIE_READ_REQ,
                ConsistencyLevel.ALL,
                2,
                TrieReadCommand.ResponseUse.MERGED,
                cmd,
                Dispatcher.RequestTime.forImmediateExecution(),
                Clock.Global.nanoTime() + TimeUnit.SECONDS.toNanos(10));
            interruptReq.start(false);
            assertTrue(interruptReq.recordSuccess(0, r1.endpoint(), dataRsp, emptyMap(), true));

            AtomicBoolean interruptPreserved = new AtomicBoolean(false);
            CountDownLatch started = new CountDownLatch(1);
            Thread waiterThread = new Thread(() -> {
                started.countDown();
                try
                {
                    interruptReq.await();
                    fail("Expected ReadTimeoutException on interrupt");
                }
                catch (ReadTimeoutException expected)
                {
                    interruptPreserved.set(Thread.currentThread().isInterrupted());
                }
            }, "trie-read-request-interrupt-test");
            waiterThread.start();
            assertTrue(started.await(5, TimeUnit.SECONDS));
            Thread.sleep(30);
            waiterThread.interrupt();
            waiterThread.join(3000);
            assertFalse("Waiter thread should exit promptly on interrupt", waiterThread.isAlive());
            assertTrue("Interrupt flag must be preserved", interruptPreserved.get());
        }
        finally
        {
            dataRsp.release();
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
    }

    private static void awaitLatch(CountDownLatch latch)
    {
        try
        {
            latch.await();
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }

    private static int nowInSec()
    {
        return (int) TimeUnit.MILLISECONDS.toSeconds(Clock.Global.currentTimeMillis());
    }
}
