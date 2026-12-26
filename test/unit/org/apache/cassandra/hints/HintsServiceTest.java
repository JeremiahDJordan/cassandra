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
package org.apache.cassandra.hints;

import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import javax.annotation.Nullable;

import com.datastax.driver.core.utils.MoreFutures;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;

import accord.primitives.Keys;
import accord.primitives.TxnId;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.diag.DiagnosticEventService;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.AccordTimestamps;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordResult;
import org.apache.cassandra.service.accord.AccordTestUtils;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.txn.TxnDataResult;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.MockFailureDetector;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.config.CassandraRelevantProperties.HINT_DISPATCH_INTERVAL_MS;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.apache.cassandra.hints.HintsTestUtil.sendHintsAndResponses;
import static org.apache.cassandra.hints.HintsTestUtil.sendHintsWithRetryDifferentSystemUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class HintsServiceTest
{
    private static final String KEYSPACE = "hints_service_test";
    private static final String TABLE = "table";

    private final MockFailureDetector failureDetector = new MockFailureDetector();
    private static TableMetadata metadata;

    // Had some trouble with this test OOM'ing and misbehaving; trying to tighten things up a bit. It's good now but leaving
    // this here to defend against future long CI hangs making workers burn cycles.
    @Rule
    public final Timeout perTestTimeout = Timeout.builder()
                                          .withTimeout(8, MINUTES)              // match test.timeout in build.xml
                                          .withLookingForStuckThread(true)      // dumps stack of a likely stuck thread
                                          .build();

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                KeyspaceParams.simple(1),
                SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        HINT_DISPATCH_INTERVAL_MS.setLong(100);
        DatabaseDescriptor.setHintsFlushPeriodInMS(100);
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
        ConsensusMigrationMutationHelper.resetInstanceForTest();
    }

    @Before
    public void reinstanciateService() throws Throwable
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();

        if (!HintsService.instance.isShutDown())
        {
            HintsService.instance.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }

        failureDetector.isAlive = true;

        HintsService.instance = new HintsService(failureDetector);

        HintsService.instance.startDispatch();
    }

    @Test
    public void testDispatchHints() throws InterruptedException, ExecutionException
    {
        long cnt = StorageMetrics.totalHints.getCount();

        // create spy for hint messages
       try(MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1))
       {
           // metrics should have been updated with number of create hints
           assertEquals(cnt + 100, StorageMetrics.totalHints.getCount());

           // wait until hints have been send
           spy.interceptMessageOut(100).get();
           spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
       }
    }

    @Test
    public void testPauseAndResume() throws InterruptedException, ExecutionException
    {
        HintsService.instance.pauseDispatch();

        // create spy for hint messages
        try(MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1))
        {

            // we should not send any hints while paused
            ListenableFuture<Boolean> noMessagesWhilePaused = spy.interceptNoMsg(15, TimeUnit.SECONDS);
            Futures.addCallback(noMessagesWhilePaused, new MoreFutures.SuccessCallback<Boolean>()
            {
                public void onSuccess(@Nullable Boolean aBoolean)
                {
                    HintsService.instance.resumeDispatch();
                }
            }, MoreExecutors.directExecutor());

            Futures.allAsList(
            noMessagesWhilePaused,
            spy.interceptMessageOut(100),
            spy.interceptNoMsg(200, TimeUnit.MILLISECONDS)
            ).get();
        }
    }

    /**
     * The first flush takes the hints of all callers out of the buffer, so all of them have to see that it failed.
     */
    @Test
    public void testFlushAndFsyncFailsIfTheHintsCannotBeWritten()
    {
        long now = Clock.Global.currentTimeMillis();
        Mutation mutation = new RowUpdateBuilder(metadata, now, "key").clustering("column0").add("val", "value0").build();
        UUID hostId = UUID.randomUUID();
        java.io.File directory = DatabaseDescriptor.getHintsDirectory().toJavaIOFile();
        long failedDiskWrites = HintsService.instance.failedDiskWrites();
        assertTrue(directory.setWritable(false));
        try
        {
            Assume.assumeFalse(directory.canWrite());
            HintsService.instance.write(hostId, Hint.create(mutation, now));
            assertFlushAndFsyncFails(hostId, failedDiskWrites);
        }
        finally
        {
            assertTrue(directory.setWritable(true));
        }
        assertFlushAndFsyncFails(hostId, failedDiskWrites);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId), HintsService.instance.failedDiskWrites());
    }

    @Test
    public void testFlushAndFsyncFailsIfAnEarlierCloseFailed()
    {
        long now = Clock.Global.currentTimeMillis();
        Mutation mutation = new RowUpdateBuilder(metadata, now, "key").clustering("column0").add("val", "value0").build();
        UUID hostId = UUID.randomUUID();
        long failedDiskWrites = HintsService.instance.failedDiskWrites();
        // the dispatch closes files too
        HintsService.instance.pauseDispatch();
        HintsService.instance.write(hostId, Hint.create(mutation, now));
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId), failedDiskWrites);
        java.io.File directory = DatabaseDescriptor.getHintsDirectory().toJavaIOFile();
        assertTrue(directory.setWritable(false));
        try
        {
            Assume.assumeFalse(directory.canWrite());
            assertThatThrownBy(() -> HintsService.instance.excise(hostId)).hasRootCauseInstanceOf(AccessDeniedException.class);
        }
        finally
        {
            assertTrue(directory.setWritable(true));
        }
        assertFlushAndFsyncFails(hostId, failedDiskWrites);
    }

    private static void assertFlushAndFsyncFails(UUID hostId, long failedDiskWrites)
    {
        assertThatThrownBy(() -> HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId), failedDiskWrites)).isInstanceOf(RuntimeException.class);
    }

    @Test
    public void testPageRetry() throws InterruptedException, ExecutionException, TimeoutException
    {
        // create spy for hint messages, but only create responses for 5 hints
        try(MockMessagingSpy spy = sendHintsAndResponses(metadata, 20, 5))
        {

            Futures.allAsList(
            // the dispatcher will always send all hints within the current page
            // and only wait for the acks before going to the next page
            spy.interceptMessageOut(20),
            spy.interceptNoMsg(200, TimeUnit.MILLISECONDS),

            // next tick will trigger a retry of the same page as we only replied with 5/20 acks
            spy.interceptMessageOut(20)
            ).get();

            // marking the destination node as dead should stop sending hints
            failureDetector.isAlive = false;
            spy.interceptNoMsg(20, TimeUnit.SECONDS).get();
        }
    }

    @Test
    public void testPageSeek() throws InterruptedException, ExecutionException
    {
        // create spy for hint messages, stop replying after 12k (should be on 3rd page)
        try(MockMessagingSpy spy = sendHintsAndResponses(metadata, 20000, 12000))
        {
            // At this point the dispatcher will constantly retry the page we stopped acking,
            // thus we receive the same hints from the page multiple times and in total more than
            // all written hints. Lets just consume them for a while and then pause the dispatcher.
            spy.interceptMessageOut(22000).get();
            HintsService.instance.pauseDispatch();

            // the dispatch puts its file back in front of the others once the current page is done
            HintsStore store = HintsService.instance.getCatalog().get(StorageService.instance.getLocalHostUUID());
            HintsService.instance.dispatchExecutor.completeDispatchBlockingly(store);

            // verify that we have a dispatch offset set for the page we're currently stuck at
            HintsDescriptor descriptor = store.poll();
            store.offerFirst(descriptor); // add again for cleanup during re-instanciation
            InputPosition dispatchOffset = store.getDispatchOffset(descriptor);
            assertTrue(dispatchOffset != null);
            assertTrue(((ChecksummedDataInput.Position) dispatchOffset).sourcePosition > 0);
        }
    }

    @Test
    public void testTransferFailsWhenDispatchedHintsAreNotDelivered() throws Exception
    {
        // no periodic dispatch, and no response to the hint
        HintsService.instance.shutdownBlocking();
        HintsService.instance = new HintsService(failureDetector);
        try (MockMessagingSpy spy = sendHintsAndResponses(metadata, 1, 0))
        {
            UUID hostId = StorageService.instance.getLocalHostUUID();
            HintsStore store = HintsService.instance.getCatalog().get(hostId);
            HintsDispatchExecutor executor = HintsService.instance.dispatchExecutor;

            // the same hints are dispatched during each attempt of the transfer
            Future<?> transfer = HintsService.instance.transferHints(() -> {
                executor.dispatch(store);
                while (executor.isScheduled(store) && store.hasFiles())
                    Thread.yield();
                return hostId;
            });
            try
            {
                transfer.get(1, TimeUnit.MINUTES);
                fail("The hint was not delivered");
            }
            catch (ExecutionException e)
            {
                assertTrue(e.getMessage(), e.getMessage().contains("Failed to transfer all hints"));
            }
        }
    }

    @Test
    public void testDispatchForDifferentSystemWithDiagnosticEvents() throws Throwable
    {
        writeHintsForDifferentSystem();
        AtomicInteger events = new AtomicInteger();
        Consumer<HintEvent> subscriber = event -> events.incrementAndGet();
        DatabaseDescriptor.setDiagnosticEventsEnabled(true);
        DiagnosticEventService.instance().subscribe(HintEvent.class, subscriber);
        try
        {
            HintsService.instance.resumeDispatch();
            spinAssertEquals(0, HintsServiceTest::countHintsFilesForDifferentSystem);
            assertTrue(events.get() > 0);
        }
        finally
        {
            DiagnosticEventService.instance().unsubscribe(subscriber);
            DatabaseDescriptor.setDiagnosticEventsEnabled(false);
        }
    }

    @Test
    public void testCleanupKeepsHintsForDifferentSystem() throws Throwable
    {
        writeHintsForDifferentSystem();
        HintsService.instance.getCatalog().get(RETRY_ON_DIFFERENT_SYSTEM_UUID).closeWriter();
        // older than any hint can be
        for (File file : hintsFilesForDifferentSystem())
            Files.setLastModifiedTime(file.toPath(), FileTime.from(Instant.now().minusSeconds(Schema.instance.largestGcgs() + 1)));

        boolean cleanupEnabled = DatabaseDescriptor.isAutoHintsCleanupEnabled();
        DatabaseDescriptor.setAutoHintsCleanupEnabled(true);
        try
        {
            new HintsCleanupTrigger(HintsService.instance.getCatalog(), mock(HintsWriteExecutor.class), mock(HintsDispatchExecutor.class)).run();
            ScheduledExecutors.optionalTasks.submit(() -> {}).get(); // the cleanup runs there
        }
        finally
        {
            DatabaseDescriptor.setAutoHintsCleanupEnabled(cleanupEnabled);
        }
        assertEquals(1, countHintsFilesForDifferentSystem());
    }

    private static void writeHintsForDifferentSystem()
    {
        HintsService.instance.pauseDispatch();
        sendHintsWithRetryDifferentSystemUUID(metadata);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(RETRY_ON_DIFFERENT_SYSTEM_UUID), HintsService.instance.failedDiskWrites());
        assertEquals(1, countHintsFilesForDifferentSystem());
    }

    private static int countHintsFilesForDifferentSystem()
    {
        return hintsFilesForDifferentSystem().length;
    }

    private static File[] hintsFilesForDifferentSystem()
    {
        return DatabaseDescriptor.getHintsDirectory().tryList((dir, name) -> name.startsWith(RETRY_ON_DIFFERENT_SYSTEM_UUID.toString()) && name.endsWith(".hints"));
    }

    @Test
    public void testHintsNeedingRehintingAfterTruncate() throws Throwable
    {
        HintsService.instance.pauseDispatch();
        sendHintsWithRetryDifferentSystemUUID(metadata);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(RETRY_ON_DIFFERENT_SYSTEM_UUID), HintsService.instance.failedDiskWrites());
        assertEquals(1, countHintsFilesForDifferentSystem());
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        Thread.sleep(1); // the truncation is later than the hints
        cfs.truncateBlocking();

        long mutationTasks = Stage.MUTATION.executor().getCompletedTaskCount();
        HintsService.instance.resumeDispatch();
        spinAssertEquals(0, HintsServiceTest::countHintsFilesForDifferentSystem);
        // the three hints are applied there
        spinAssertEquals(true, () -> Stage.MUTATION.executor().getCompletedTaskCount() >= mutationTasks + 3);
        assertTrue(cfs.isEmpty());
    }

    @Test
    public void testHintsFileIsNotCorruptWhenReadIsInterrupted() throws InterruptedException, ExecutionException
    {
        HintsService.instance.pauseDispatch();
        sendHintsAndResponses(metadata, 1, -1);
        HintsService.instance.shutdownBlocking(); // closes the file

        HintsStore store = HintsService.instance.getCatalog().get(StorageService.instance.getLocalHostUUID());
        // the dispatch checks that the host is alive between two reads of the file
        HintsDispatchExecutor executor = new HintsDispatchExecutor(DatabaseDescriptor.getHintsDirectory(), 1, new AtomicBoolean(), host -> {
            Thread.currentThread().interrupt();
            return true;
        });
        try
        {
            executor.dispatch(store).get();
            assertTrue(store.hasFiles());
        }
        finally
        {
            executor.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }
    }

    /*
     * Make sure that if hints from the batchlog end up needing to be executed without Accord
     * that they are turned into
     */
    @Test
    public void testHintsNeedingRehinting() throws Throwable
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        long startWrites =  cfs.metric.writeLatency.latency.getCount();
        long startDelays = HintsServiceMetrics.getDelayCount(HintsServiceMetrics.ACCORD_HINT_ENDPOINT);
        HintsService.instance = spy(HintsService.instance);
        AtomicInteger accordTxnCount = new AtomicInteger();
        ConsensusMigrationMutationHelper.replaceInstanceForTest(
            new ConsensusMigrationMutationHelper()
                {
                    int count = 0;

                    @Override
                    public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
                    {
                        if (count > 2)
                            return super.splitMutationIntoAccordAndNormal(mutation, cm);

                        SplitMutation split;
                        if (count % 2 == 0)
                            split = new SplitMutation(mutation, null);
                        else
                            split = new SplitMutation<>(null, mutation);
                        count++;
                        return split;
                    }

                    @Override
                    public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
                    {
                        accordTxnCount.incrementAndGet();
                        TxnId txnId = AccordTestUtils.txnId(42, 43, 44);
                        AccordResult<TxnResult> result = new AccordResult<>(txnId, Keys.EMPTY, new LatencyRequestBookkeeping(null), requestTime.startedAtNanos(), requestTime.startedAtNanos(), true, null);
                        result.accept(new TxnDataResult(txnId.hlc()), null);
                        return result;
                    }
                });
        sendHintsWithRetryDifferentSystemUUID(metadata);
        // Two should be Accord transactions
        spinAssertEquals(2, accordTxnCount::get, 10);
        Thread.sleep(1000);
        // An attempt should be made to write to all replicas
        verify(HintsService.instance, times(1)).writeForAllReplicas(notNull());
        // And it should be written locally
        spinAssertEquals(startWrites + 1L, cfs.metric.writeLatency.latency::getCount, 10);

        // Hints that are rehinted are treated as succeeding immediately for the ACCORD_HINT_ENDPOINT
        assertEquals(startDelays + 3, HintsServiceMetrics.getDelayCount(HintsServiceMetrics.ACCORD_HINT_ENDPOINT));
    }

    @Test
    public void testHintsNeedingRehintingWaitForLocalWrite() throws Throwable
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        long startWrites = cfs.metric.writeLatency.latency.getCount();
        long startFailures = HintsServiceMetrics.hintsFailed.getCount();
        HintsService.instance = spy(HintsService.instance);
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS);
        CountDownLatch mutationStageBlocked = new CountDownLatch(1);
        try
        {
            DatabaseDescriptor.setWriteRpcTimeout(200);
            for (int i = 0; i < Stage.MUTATION.executor().getMaximumPoolSize(); i++)
                Stage.MUTATION.execute(() -> Uninterruptibles.awaitUninterruptibly(mutationStageBlocked));

            sendHintsWithRetryDifferentSystemUUID(metadata);
            Awaitility.waitAtMost(20, SECONDS).until(() -> HintsServiceMetrics.hintsFailed.getCount() > startFailures);
            verify(HintsService.instance, never()).writeForAllReplicas(any());
        }
        finally
        {
            mutationStageBlocked.countDown();
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
        }

        // the hints are dispatched again
        verify(HintsService.instance, timeout(20000).times(3)).writeForAllReplicas(notNull());
        spinAssertEquals(0, () -> Stage.MUTATION.executor().getPendingTaskCount() + Stage.MUTATION.executor().getActiveTaskCount(), 10);
        assertTrue(cfs.metric.writeLatency.latency.getCount() >= startWrites + 3);
    }
}
