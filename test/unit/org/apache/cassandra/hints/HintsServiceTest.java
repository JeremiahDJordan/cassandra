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

import java.net.UnknownHostException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

import javax.annotation.Nullable;

import com.codahale.metrics.Counter;
import com.datastax.driver.core.utils.MoreFutures;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;
import org.junit.After;
import org.junit.AfterClass;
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
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.diag.DiagnosticEventService;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NoOpProximity;
import org.apache.cassandra.locator.NodeProximity;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.service.AccordTimestamps;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordResult;
import org.apache.cassandra.service.accord.AccordTestUtils;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.txn.TxnDataResult;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MockFailureDetector;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.Util.dk;
import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.config.CassandraRelevantProperties.HINT_DISPATCH_INTERVAL_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_REWRITING_HINTS_ON_HOST_LEFT;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.apache.cassandra.hints.HintsTestUtil.sendHintsAndResponses;
import static org.apache.cassandra.hints.HintsTestUtil.sendHintsWithRetryDifferentSystemUUID;
import static org.apache.cassandra.hints.HintsTestUtil.writeAndFlushHints;
import static org.apache.cassandra.hints.HintsTestUtil.writeHints;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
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
    private final AtomicBoolean isAlive = new AtomicBoolean(true);
    private final List<InetAddressAndPort> members = new ArrayList<>();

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
        SKIP_REWRITING_HINTS_ON_HOST_LEFT.setBoolean(true);
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                KeyspaceParams.simple(1),
                SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        HINT_DISPATCH_INTERVAL_MS.setLong(100);
        DatabaseDescriptor.setHintsFlushPeriodInMS(100);
    }

    @AfterClass
    public static void tearDown()
    {
        System.clearProperty(SKIP_REWRITING_HINTS_ON_HOST_LEFT.getKey());
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
        ConsensusMigrationMutationHelper.resetInstanceForTest();
        members.forEach(ClusterMetadataTestHelper::unregister);
        members.clear();
    }

    @Before
    public void reinstanciateService() throws Throwable
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();

        // Hint service has to know the endpoint version to be able to send the hints. Otherwise,
        // it wouldn't be able to make a decision whether to decode (rewrap) or not.
        MessagingService.instance().versions.set(
            HintsEndpointProvider.instance.endpointForHost(StorageService.instance.getLocalHostUUID()),
            MessagingService.current_version);

        if (!HintsService.instance.isShutDown())
        {
            HintsService.instance.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }

        isAlive.set(true);

        HintsService.instance = new HintsService(e -> isAlive.get());

        HintsService.instance.startDispatch();
    }

    @Test
    public void testHintsDroppedForUnknownHost()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();

        long totalHints = StorageMetrics.totalHints.getCount();

        // write 100 hints on disk for host that is not part of cluster
        UUID randomHost = UUID.randomUUID();
        int numHints = 100;

        HintsStore store = writeAndFlushHints(metadata, randomHost, numHints);
        assertTrue(store.hasFiles());

        // metrics should have been updated with number of create hints
        assertEquals(totalHints + numHints, StorageMetrics.totalHints.getCount());

        // re-enable dispatching
        HintsService.instance.resumeDispatch();

        // trigger a manual dispatching on host that is not part of cluster: hints should be dropped
        HintsService.instance.dispatcherExecutor().dispatch(store);
        ConditionFactory hints_dropped = Awaitility.await("Hints dropped");
        hints_dropped.atMost(30, TimeUnit.SECONDS);
        hints_dropped.untilAsserted(() ->
                                    assertEquals(totalHints + numHints,
                                                 StorageMetrics.totalHints.getCount())
        );
    }

    @Test
    public void testCountingCorruptedHints()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();
        try
        {
            long hintsOnDisk0 = HintsServiceMetrics.hintsOnDisk.getCount();
            long corruptedHintsOnDisk0 = HintsServiceMetrics.corruptedHintsOnDisk.getCount();

            UUID randomHost1 = UUID.randomUUID();
            UUID randomHost2 = UUID.randomUUID();
            int numHints = 10;

            HintsStore store1 = writeAndFlushHints(metadata, randomHost1, numHints);
            HintsStore store2 = writeAndFlushHints(metadata, randomHost2, numHints);

            HintsDescriptor desc1 = store1.poll();
            store1.markCorrupted(desc1);

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0 + 20);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0 + 10);

            store1.deleteAllHints();
            store2.deleteAllHints();

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0);
        }
        finally
        {
            // re-enable dispatching
            HintsService.instance.resumeDispatch();
        }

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
    public void testDispatchSendsHintsStoredBelowThePeerVersionAsStored() throws Exception
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        // hints are stored at the HCD_2 storage version, the peer is at the current version
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        try (MockMessagingSpy spy = sendHintsAndResponses(metadata, 1, -1))
        {
            Message<?> message = spy.captureMessageOut().get(30, SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                HintMessage.serializer.serialize((HintMessage.Encoded) message.payload, out, MessagingService.current_version);
                HintMessage received = HintMessage.serializer.deserialize(new DataInputBuffer(out.buffer(), false), MessagingService.current_version);
                assertEquals(metadata.id, received.hint().mutation().getTableIds().iterator().next());
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testTransferHintsForDownHost() throws Exception
    {
        // only the transfer target is alive, the host the hints were written for is down
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));
        HintsStore store = writeAndFlushHints(downHost, 100);
        assertTrue(store.hasFiles());

        // the transfer must not be aborted because the host the hints are for is down (HCD-473)
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        spy.interceptMessageOut(100).get(30, TimeUnit.SECONDS);
        assertFalse(store.hasFiles());
    }

    @Test
    public void testTransferHintsWrittenDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        // this node keeps coordinating writes, and so writing hints, while the transfer runs: write some
        // while the first hint is in flight, into the buffer the transfer has to flush and close
        AtomicBoolean written = new AtomicBoolean();
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (written.compareAndSet(false, true))
                writeHints(downHost, 50);
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the transfer completes only once every hint it sent was acknowledged, so the count is final here:
        // it delivers what it found when it started, and does not fail because of the hints written since
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(100, delivered.get());

        // those are left for the next transfer, the one decommission runs once nothing coordinates writes any more
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(150, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(store.isWriting());
    }

    @Test
    public void testTransferNotFailedByHintsFilesClosedDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost1 = addMember("127.0.0.2");
        UUID downHost2 = addMember("127.0.0.3");
        restartWithLiveHosts(target);

        // Whenever the transfer moves on to a store, give the other one a new file, as the dispatch trigger does
        // when it closes the writer of a live host's store: whichever store goes first, it has a file again once
        // the transfer is over. Do it twice per store, so that the old success criterion (no file left) fails
        // the first attempt and the retry too.
        Map<UUID, AtomicInteger> newFiles = ImmutableMap.of(downHost1, new AtomicInteger(), downHost2, new AtomicInteger());
        AtomicReference<UUID> current = new AtomicReference<>();
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            UUID hinted = hostIdOf(message);
            if (!hinted.equals(current.getAndSet(hinted)))
            {
                UUID other = hinted.equals(downHost1) ? downHost2 : downHost1;
                if (newFiles.get(other).getAndIncrement() < 2)
                    writeAndFlushHints(other, 10);
            }
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        writeAndFlushHints(downHost1, 10);
        writeAndFlushHints(downHost2, 10);

        // the transfer succeeds although the store it went through first has a file again
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(30, delivered.get());
        assertTrue(HintsService.instance.getCatalog().hasFiles());

        // and so does the next one; the third finds no new file and leaves nothing behind
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(50, delivered.get());
        assertTrue(HintsService.instance.getCatalog().hasFiles());

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(60, delivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
    }

    @Test
    public void testTransferWaitsForDispatchInFlight() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);
        HintsDispatchExecutor executor = HintsService.instance.dispatcherExecutor();
        // the held dispatch needs a delivery thread of its own next to the transfer's
        assertTrue(executor.getDispatcherCorePoolSize() >= 2);

        // Hold the dispatch of the target's own hints in flight: the transfer must wait for it before delivering
        // anything, or that dispatch could put a file it failed to deliver back after the transfer had found the
        // store empty. The held hints must not time out meanwhile, which would end that dispatch by itself.
        DurationSpec.LongMillisecondsBound savedTimeout = DatabaseDescriptor.getRawConfig().hints_request_timeout;
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("60s");
        HintsStore targetStore = writeAndFlushHints(target, 10);
        writeAndFlushHints(downHost, 10);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger targetDelivered = new AtomicInteger();
        AtomicBoolean transferWaited = new AtomicBoolean(true);
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (hostIdOf(message).equals(target))
            {
                Uninterruptibles.awaitUninterruptibly(release);
                targetDelivered.incrementAndGet();
            }
            else if (targetDelivered.get() != 10 || executor.isScheduled(targetStore))
                transferWaited.set(false);
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });

        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            executor.dispatch(targetStore);
            // transferHints() waits for the held dispatch on its caller's thread, once the transfer is registered
            java.util.concurrent.Future<Future> transfer = thread.submit(() -> HintsService.instance.transferHints(() -> target));
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(executor::isTransferring);
            release.countDown();
            transfer.get(30, TimeUnit.SECONDS).get(30, TimeUnit.SECONDS);
        }
        finally
        {
            release.countDown();
            thread.shutdownNow();
            DatabaseDescriptor.getRawConfig().hints_request_timeout = savedTimeout;
        }

        assertTrue(transferWaited.get());
        assertEquals(10, targetDelivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
        assertFalse(executor.isTransferring());
    }

    @Test
    public void testNoDispatchScheduledDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);
        HintsDispatchExecutor executor = HintsService.instance.dispatcherExecutor();

        // While the transfer runs, hints for the target itself are written and their dispatch is asked for, as the
        // trigger does for a live host: nothing is scheduled, they are left to the transfer, this one if it has
        // not gone past the target's store yet, else the next.
        AtomicInteger delivered = new AtomicInteger();
        AtomicBoolean asked = new AtomicBoolean();
        AtomicBoolean scheduled = new AtomicBoolean();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (asked.compareAndSet(false, true))
            {
                HintsStore targetStore = writeAndFlushHints(target, 10);
                executor.dispatch(targetStore);
                scheduled.set(executor.isScheduled(targetStore));
            }
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        writeAndFlushHints(downHost, 10);

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertTrue(asked.get());
        assertFalse(scheduled.get());

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(20, delivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
    }

    @Test
    public void testTransferRetriesWithAnotherTargetWhenTargetLeft() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID leftTarget = UUID.randomUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target, leftTarget);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the first target cannot be resolved any more: the hints must neither be dropped nor rewritten for it,
        // the transfer retries with the next target (after its 10 seconds delay)
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> targets.getAndIncrement() == 0 ? leftTarget : target).get(60, TimeUnit.SECONDS);

        assertEquals(2, targets.get());
        assertEquals(100, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    @Test
    public void testTransferRetriesWhenTargetVersionIsUnknown() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID unknownTarget = addMember("127.0.0.3");
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target, unknownTarget);
        MessagingService.instance().versions.reset(HintsEndpointProvider.instance.endpointForHost(unknownTarget));

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the messaging version of the first target is not known: a failure, and the file must go back to the
        // store, so that the retry with the next target finds it
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> targets.getAndIncrement() == 0 ? unknownTarget : target).get(60, TimeUnit.SECONDS);

        assertEquals(2, targets.get());
        assertEquals(100, delivered.get());
        assertFalse(store.hasFiles());
    }

    @Test
    public void testTransferSkipsCorruptedFile() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 10);
        HintsDescriptor corrupted = store.poll();
        store.offerFirst(corrupted);
        writeAndFlushHints(downHost, 10);
        File file = corrupted.file(DatabaseDescriptor.getHintsDirectory());
        Files.write(file.toPath(), new byte[(int) file.length()]);

        // a corrupted file can be transferred by no one: it is set aside, and the transfer carries on with the next
        // file within the same attempt (a retry asks the supplier again)
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> { targets.incrementAndGet(); return target; }).get(30, TimeUnit.SECONDS);

        assertEquals(1, targets.get());
        assertEquals(10, delivered.get());
        assertFalse(store.hasFiles());
        assertEquals(1, store.getCorruptedFilesNum());
    }

    @Test
    public void testTransferWaitsForRunningTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        // hold the first transfer at its first deliveries
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            Uninterruptibles.awaitUninterruptibly(release);
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 10);
        Future first = HintsService.instance.transferHints(() -> target);

        // A decommission retried while the transfer of the previous attempt still runs waits for it, rather than
        // running a second transfer alongside or refusing. The wait on the first transfer is the only wait on the
        // second call's way, hence the thread state check.
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread second = new Thread(() -> {
            try
            {
                HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        try
        {
            second.start();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> second.getState() == Thread.State.WAITING);
            assertEquals(0, delivered.get());
            release.countDown();
            first.get(30, TimeUnit.SECONDS);
            second.join(TimeUnit.SECONDS.toMillis(30));
        }
        finally
        {
            release.countDown();
        }

        assertFalse(second.isAlive());
        assertNull(failure.get());
        assertEquals(10, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    @Test
    public void testTransferDropsHintsForLeftHost() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        UUID leftHost = UUID.randomUUID();
        restartWithLiveHosts(target);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore downStore = writeAndFlushHints(downHost, 10);
        HintsStore leftStore = writeAndFlushHints(leftHost, 100);

        // hints for a host that left are not handed to the target, which could never dispatch them: with
        // SKIP_REWRITING_HINTS_ON_HOST_LEFT set they are dropped, as their own dispatch would
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(10, delivered.get());
        assertFalse(downStore.hasFiles());
        assertFalse(leftStore.hasFiles());
    }

    @Test
    public void testTransferDeliversOtherHintsWhenAccordFails() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        replaceServiceWithoutDispatch(target);
        mutateThroughAccord(new RuntimeException("Accord fails"));

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        // several hosts, as the order of the stores depends on their ids
        for (int i = 2; i < 10; i++)
            writeAndFlushHints(addMember("127.0.0." + i), 1);
        HintsStore accordStore = writeAndFlushHints(RETRY_ON_DIFFERENT_SYSTEM_UUID, 1);

        Future transfer = HintsService.instance.transferHints(() -> target);
        assertThatThrownBy(() -> transfer.get(60, TimeUnit.SECONDS)).hasMessageContaining("Failed to transfer all hints");

        assertEquals(8, delivered.get());
        assertTrue(accordStore.hasFiles());
    }

    @Test
    public void testTransferDeliversAccordHintsWhenTargetLeft() throws Exception
    {
        UUID leftTarget = UUID.randomUUID();
        replaceServiceWithoutDispatch(leftTarget);
        AtomicInteger accordTxns = mutateThroughAccord(null);

        HintsStore downStore = writeAndFlushHints(addMember("127.0.0.2"), 1);
        HintsStore accordStore = writeAndFlushHints(RETRY_ON_DIFFERENT_SYSTEM_UUID, 1);

        Future transfer = HintsService.instance.transferHints(() -> leftTarget);
        assertThatThrownBy(() -> transfer.get(60, TimeUnit.SECONDS)).hasMessageContaining("Failed to transfer all hints");

        assertEquals(1, accordTxns.get());
        assertFalse(accordStore.hasFiles());
        assertTrue(downStore.hasFiles());
    }

    /** Has every mutation go through Accord, with the given failure or null for success; returns the number of them. */
    private static AtomicInteger mutateThroughAccord(@Nullable Throwable failure)
    {
        AtomicInteger txns = new AtomicInteger();
        ConsensusMigrationMutationHelper.replaceInstanceForTest(new ConsensusMigrationMutationHelper()
        {
            @Override
            public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
            {
                return new SplitMutation<>(mutation, null);
            }

            @Override
            public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
            {
                txns.incrementAndGet();
                return new IAccordResult<>()
                {
                    public TxnResult success() { return null; }
                    public Throwable fail() { return failure; }
                    public TxnResult awaitAndGet() { throw new UnsupportedOperationException(); }
                    public IAccordResult<TxnResult> addCallback(BiConsumer<? super TxnResult, Throwable> callback)
                    {
                        callback.accept(failure == null ? new TxnDataResult(0) : null, failure);
                        return this;
                    }
                };
            }
        });
        return txns;
    }

    @Test
    public void testTransferWithNoHints() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        restartWithLiveHosts(target);

        // nothing to transfer: done at once, no target is even looked up
        HintsService.instance.transferHints(() -> { throw new AssertionError("no target needed"); }).get(5, TimeUnit.SECONDS);
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    /**
     * Registers a member of the cluster hints can be written for: a host the endpoint provider resolves, unlike
     * a random host id, which is a host that left. Whether it is alive is up to the liveness predicate.
     */
    private UUID addMember(String address) throws UnknownHostException
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        NodeId nodeId = ClusterMetadataTestHelper.register(endpoint);
        members.add(endpoint);
        return nodeId.toUUID();
    }

    private void restartWithLiveHosts(UUID... liveHosts) throws Exception
    {
        replaceServiceWithoutDispatch(liveHosts);
        HintsService.instance.startDispatch();
    }

    /** Only a transfer, or a dispatch the test starts, takes the hints files. */
    private void replaceServiceWithoutDispatch(UUID... liveHosts) throws Exception
    {
        Set<UUID> live = ImmutableSet.copyOf(liveHosts);
        HintsService.instance.shutdownBlocking();
        HintsService.instance = new HintsService(live::contains);
    }

    private static UUID hostIdOf(Message<?> message)
    {
        return message.payload instanceof HintMessage ? ((HintMessage) message.payload).hostId
                                                      : ((HintMessage.Encoded) message.payload).hostId();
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
            isAlive.set(false);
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
            HintsService.instance.dispatcherExecutor().completeDispatchBlockingly(store);

            // verify that we have a dispatch offset set for the page we're currently stuck at
            HintsDescriptor descriptor = store.poll();
            store.offerFirst(descriptor); // add again for cleanup during re-instanciation
            InputPosition dispatchOffset = store.getDispatchOffset(descriptor);
            assertTrue(dispatchOffset != null);
            assertTrue(((ChecksummedDataInput.Position) dispatchOffset).sourcePosition > 0);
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
        return DatabaseDescriptor.getHintsDirectory().tryList((dir, name) -> name.startsWith(RETRY_ON_DIFFERENT_SYSTEM_UUID.toString()) && HintsDescriptor.isHintFileName(new File(dir, name).toPath()));
    }

    /*
     * Make sure that if hints from the batchlog end up needing to be executed without Accord
     * that they are turned into
     */
    @Test
    public void testHintsNeedingRehinting() throws Throwable
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        long startWrites =  cfs.metric.writeLatency.tableOrKeyspaceMetric().latency.getCount();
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
        spinAssertEquals(startWrites + 1L, cfs.metric.writeLatency.tableOrKeyspaceMetric().latency::getCount, 10);

        // Hints that are rehinted are treated as succeeding immediately for the ACCORD_HINT_ENDPOINT
        assertEquals(startDelays + 3, HintsServiceMetrics.getDelayCount(HintsServiceMetrics.ACCORD_HINT_ENDPOINT));
    }

    @Test
    public void testDeleteHintsForEndpoint() throws UnknownHostException
    {
        int numHints = 10;
        InetAddressAndPort endpointToDeleteHints = InetAddressAndPort.getByName("1.1.1.1");
        UUID hostIdToDeleteHints = addMember("1.1.1.1");
        UUID anotherHostId = addMember("1.1.1.2");

        HintsStore storeToDeleteHints = writeAndFlushHints(metadata, hostIdToDeleteHints, numHints);
        assertTrue(storeToDeleteHints.hasFiles());
        HintsStore anotherStore = writeAndFlushHints(metadata, anotherHostId, numHints);
        assertTrue(anotherStore.hasFiles());
        assertThat(HintsService.instance.getTotalFilesNum()).isEqualTo(2);
        assertThat(HintsService.instance.getCorruptedFilesNum()).isEqualTo(0);
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(20);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHintsForEndpoint(endpointToDeleteHints);
        assertFalse(storeToDeleteHints.hasFiles());
        assertTrue(anotherStore.hasFiles());
        assertTrue(HintsService.instance.getCatalog().hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(10);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHints();
        assertEquals(0, HintsService.instance.getTotalHintsSize());
        assertFalse(anotherStore.hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(0);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();
    }

    @Test
    public void testReplayWaitsForWriteAffinity() throws Exception
    {
        UUID hostId = StorageService.instance.getLocalHostUUID();
        InetAddressAndPort endpoint = HintsEndpointProvider.instance.endpointForHost(hostId);
        NodeProximity savedProximity = DatabaseDescriptor.getNodeProximity();
        replaceServiceWithoutDispatch(hostId);
        HintsService.instance.resumeDispatch(); // a new service is paused

        try
        {
            DatabaseDescriptor.setNodeProximity(new WriteAffinityExcludingProximity(endpoint));
            HintsStore store = writeAndFlushHints(hostId, 1);
            MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                       .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
            assertTrue(store.hasFiles());

            DatabaseDescriptor.setNodeProximity(savedProximity);
            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptMessageOut(1).get();
            assertFalse(store.hasFiles());
        }
        finally
        {
            DatabaseDescriptor.setNodeProximity(savedProximity);
        }
    }

    private static class WriteAffinityExcludingProximity extends NoOpProximity
    {
        private final InetAddressAndPort excluded;

        WriteAffinityExcludingProximity(InetAddressAndPort excluded)
        {
            this.excluded = excluded;
        }

        @Override
        public Predicate<InetAddressAndPort> filterByAffinityForWrites(String keyspace)
        {
            return endpoint -> !endpoint.equals(excluded);
        }
    }

    private MockMessagingSpy sendHintsAndResponses(TableMetadata ignored, int noOfHints, int noOfResponses)
    {
        return sendHintsAndResponses(noOfHints, noOfResponses);
    }

    private MockMessagingSpy sendHintsAndResponses(int noOfHints, int noOfResponses)
    {
        // create spy for hint messages, but only create responses for noOfResponses hints
        Message<NoPayload> message = Message.internalResponse(HINT_RSP, NoPayload.noPayload);

        MockMessagingSpy spy;
        if (noOfResponses != -1)
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respondN(message, noOfResponses);
        }
        else
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respond(message);
        }

        writeHints(StorageService.instance.getLocalHostUUID(), noOfHints);
        return spy;
    }

    private HintsStore writeAndFlushHints(TableMetadata ignored, UUID hostId, int noOfHints)
    {
        return writeAndFlushHints(hostId, noOfHints);
    }

    private HintsStore writeAndFlushHints(UUID hostId, int noOfHints)
    {
        writeHints(hostId, noOfHints);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId), HintsService.instance.failedDiskWrites());

        // close the write so hints are available for dispatching
        HintsStore store = HintsService.instance.getCatalog().get(hostId);
        store.closeWriter();

        return store;
    }

    private void writeHints(UUID hostId, int noOfHints)
    {
        // create and write noOfHints using service
        for (int i = 0; i < noOfHints; i++)
        {
            long now = System.currentTimeMillis();
            DecoratedKey dkey = dk(String.valueOf(i));
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, dkey).timestamp(now);
            builder.row("column0").add("val", "value0");
            Hint hint = Hint.create(builder.buildAsMutation(), now);
            HintsService.instance.write(hostId, hint);
        }
    }

    /**
     * The hint of a write at ANY whose replica left the ring before the hint task ran is stored for no one, and the
     * hint task acknowledges the write, though {@link HintsService#tryWrite} reports a hint for no target as not
     * stored.
     */
    @Test
    public void testWriteAtAnyToAReplicaNoLongerInTheRingIsAcknowledged() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        Mutation mutation = new RowUpdateBuilder(metadata, FBUtilities.timestampMicros(), "not in the ring")
                            .clustering("column").add("val", "value").build();
        long hints = StorageMetrics.totalHints.getCount();
        HintsService.instance.pauseDispatch();
        // the peer is not part of the ring for the hint task
        Token token = mutation.key().getToken();
        AbstractWriteResponseHandler<IMutation> handler = submitHintAtAny(mutation, peer, token);
        assertEquals(1, handler.ackCount());
        assertEquals(hints, StorageMetrics.totalHints.getCount());
    }

    @Test
    public void testHintsKeptWhenShutdownInterruptsDispatch() throws InterruptedException, ExecutionException
    {
        // the hint must not time out, which would keep the file by itself
        DurationSpec.LongMillisecondsBound savedTimeout = DatabaseDescriptor.getRawConfig().hints_request_timeout;
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("60s");
        try
        {
            // no response to the only hint, which the dispatcher waits for
            MockMessagingSpy spy = sendHintsAndResponses(metadata, 1, 0);
            spy.interceptMessageOut(1).get();

            HintsService.instance.shutdownBlocking();

            HintsStore store = HintsService.instance.getCatalog().get(StorageService.instance.getLocalHostUUID());
            assertTrue(store.hasFiles());
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().hints_request_timeout = savedTimeout;
            HintsService.instance.deleteAllHints(); // not done for a service that is shut down
        }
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

    /**
     * In the DSE 5.1 storage mode a hint re-addressed to all the replicas of its token (a hint of a host that left)
     * that the mode's hints files cannot hold, a deletion time past 2038, is refused and counted, for all of them.
     */
    @Test
    public void testWriteForAllReplicasRefusedInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.4");
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long initialHints = StorageMetrics.totalHints.getCount();
        // the hint stored outside the mode stays on disk
        HintsService.instance.pauseDispatch();
        try
        {
            ClusterMetadataTestHelper.addEndpoint(peer, mutation.key().getToken());
            members.add(peer);
            UUID peerHostId = StorageService.instance.getHostIdForEndpoint(peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));

            // the same hint outside the mode is stored for the replica
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(initialHints + 1, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    /**
     * In the DSE 6 storage modes, whose hints files are of version 1 too, a hint those files cannot hold (a deletion
     * time past 2038) is refused and counted under its own name, for all its targets; DSE 5.1's counter is not.
     */
    @Test
    public void testWriteForAllReplicasRefusedInTheDse6Modes() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused in DSE 6", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long dse51Before = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long initialHints = StorageMetrics.totalHints.getCount();
        HintsService.instance.pauseDispatch();
        try
        {
            ClusterMetadataTestHelper.addEndpoint(peer, mutation.key().getToken());
            members.add(peer);
            UUID peerHostId = StorageService.instance.getHostIdForEndpoint(peer);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                long dse6Before = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6);
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertNotNull(HintsService.instance.refusal(mutation));
                HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
                assertEquals(mode.name(), dse6Before + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6));
            }
            assertEquals(dse51Before, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    /**
     * In the DSE 5.1 storage mode a write at ANY whose hint the mode's hints files cannot hold (a deletion time past
     * 2038) is not answered by the hint: the hint is refused and counted, neither counted as created nor taken as the
     * write, which then times out as no write took place; outside the mode the same hint is taken as the write.
     */
    @Test
    public void testWriteAtAnyNotAnsweredByARefusedHintInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.6");
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused at any", "name");
        String createdName = "Hints_created-" + peer.toString().replace(':', '.');
        Counter created = CassandraMetricsRegistry.Metrics.counter(new DefaultNameFactory("HintsService")
                                                                   .createMetricName(createdName));
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        HintsService.instance.pauseDispatch();
        try
        {
            Token token = mutation.key().getToken();
            ClusterMetadataTestHelper.addEndpoint(peer, token);
            members.add(peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            long createdBefore = created.getCount();
            AbstractWriteResponseHandler<IMutation> refused = submitHintAtAny(mutation, peer, token);
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(0, refused.ackCount());
            assertEquals(createdBefore, created.getCount());

            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            AbstractWriteResponseHandler<IMutation> stored = submitHintAtAny(mutation, peer, token);
            assertEquals(1, stored.ackCount());
            assertEquals(createdBefore + 1, created.getCount());
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    /**
     * In the DSE storage modes a write at ANY to a replica that is down, whose hint the mode's hints files cannot hold,
     * times out: the coordinator's fallback for a write at ANY that timed out does not take the refused hint as the
     * write either; outside the modes the same write succeeds with its hint stored.
     */
    @Test
    public void testMutateAtAnyWithARefusedHintTimesOutInTheDseModes() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused at any by mutate", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        HintsService.instance.pauseDispatch();
        try
        {
            ClusterMetadataTestHelper.addEndpoint(peer, mutation.key().getToken());
            members.add(peer);
            // a joined node is alive for this one; a write to it would be hinted once more when its callback expires
            ClusterMetadataTestHelper.awaitLegacyStateListener();
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.markDead(peer, Gossiper.instance.getEndpointStateForEndpoint(peer)));
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1,
                                                                                 StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                long hintsBefore = StorageMetrics.totalHints.getCount();
                assertThatThrownBy(() -> mutateAtAny(mutation)).as(mode.name())
                                                               .isInstanceOf(WriteTimeoutException.class);
                assertEquals(mode.name(), hintsBefore, StorageMetrics.totalHints.getCount());
            }

            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            long hintsBefore = StorageMetrics.totalHints.getCount();
            mutateAtAny(mutation);
            assertEquals(hintsBefore + 1, StorageMetrics.totalHints.getCount());
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    /**
     * In the DSE 5.1 storage mode a write at ANY of two mutations, one acknowledged by its replica whose hint the
     * mode's hints files cannot hold, the other to a live replica that does not answer, succeeds with the second one
     * hinted. Outside the mode the coordinator's fallback hints both.
     */
    @Test
    public void testMutateAtAnyWithAnAcknowledgedRefusedHintHintsTheOtherInTheDse51Mode() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        Mutation acknowledged = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                             CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                             "acknowledged at any", "name");
        Mutation silent = new RowUpdateBuilder(metadata, FBUtilities.timestampMicros(), "silent at any")
                          .clustering("column").add("val", "value").build();
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        HintsService.instance.pauseDispatch();
        try
        {
            // the peer takes the token of each key: this node's own token is random, and a key in its range would be
            // written locally and never hinted
            ClusterMetadataTestHelper.addEndpoint(peer, List.of(acknowledged.key().getToken(), silent.key().getToken()));
            members.add(peer);
            UUID peerHostId = StorageService.instance.getHostIdForEndpoint(peer);
            for (Mutation mutation : List.of(acknowledged, silent))
                assertEquals(mutation.key().toString(), Collections.singleton(peer),
                             ReplicaLayout.forTokenWriteLiveAndDown(Keyspace.open(KEYSPACE), mutation.key().getToken())
                                          .all()
                                          .endpoints());
            Gossiper.instance.initializeNodeUnsafe(peer, peerHostId, 1);
            assertTrue(IFailureDetector.instance.isAlive(peer));
            // the replica acknowledges the first mutation and never answers for the second, whose callback does not
            // expire either, so that only the write's own timeout hints it
            MessagingService.instance().outboundSink.add((message, to, type) -> {
                if (!to.equals(peer))
                    return true;
                RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
                if (message.payload == acknowledged)
                    info.callback.onResponse(Message.synthetic(peer, Verb.MUTATION_RSP, NoPayload.noPayload));
                return false;
            });
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertNotNull(HintsService.instance.refusal(acknowledged));
            long hintsBefore = StorageMetrics.totalHints.getCount();
            long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
            long inProgress = StorageMetrics.totalHintsInProgress.getCount();

            mutateAtAny(List.of(acknowledged, silent));
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                      .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
            assertEquals(hintsBefore + 1, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            mutateAtAny(List.of(acknowledged, silent));
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                      .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
            assertEquals(hintsBefore + 3, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            MessagingService.instance().outboundSink.clear();
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(peer));
            ClusterMetadataTestHelper.removeEndpoint(peer, true);
        }
    }

    private static void mutateAtAny(Mutation mutation)
    {
        mutateAtAny(Collections.singletonList(mutation));
    }

    private static void mutateAtAny(List<Mutation> mutations)
    {
        StorageProxy.mutate(mutations, ConsistencyLevel.ANY, Dispatcher.RequestTime.forImmediateExecution(),
                            ClientRequestsMetricsProvider.instance.metrics(KEYSPACE), ClientState.forInternalCalls());
    }

    /** Submits the hint of a write at ANY to the replica, as the write's coordinator does, and waits for its task. */
    private static AbstractWriteResponseHandler<IMutation> submitHintAtAny(Mutation mutation, InetAddressAndPort peer,
                                                                           Token token)
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(keyspace, ConsistencyLevel.ANY, token, ReplicaPlans.writeAll);
        AbstractWriteResponseHandler<IMutation> handler =
        keyspace.getReplicationStrategy().getWriteResponseHandler(plan, null, WriteType.SIMPLE, null,
                                                                  Dispatcher.RequestTime.forImmediateExecution());
        long inProgress = StorageMetrics.totalHintsInProgress.getCount();
        StorageProxy.submitHint(mutation, ReplicaUtils.full(peer, token), handler);
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                  .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
        return handler;
    }

    @Test
    public void testHintsNeedingRehintingWaitForLocalWrite() throws Throwable
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(metadata.id);
        long startWrites = cfs.metric.writeLatency.tableOrKeyspaceMetric().latency.getCount();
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
        assertTrue(cfs.metric.writeLatency.tableOrKeyspaceMetric().latency.getCount() >= startWrites + 3);
    }
}
