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

package org.apache.cassandra.service.accord.execution;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.Test;
import org.mockito.Mockito;

import accord.api.DataStore;
import accord.api.ProgressLog.NoOpProgressLog;
import accord.api.RemoteListeners.NoOpRemoteListeners;
import accord.api.Result.PersistableResult;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultLocalListeners.NotifySink.NoOpNotifySink;
import accord.local.CheckedCommands;
import accord.local.CommandStores;
import accord.local.ExecutionContext;
import accord.local.MapReduceConsumeCommandStores;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.local.SafeCommandStore;
import accord.local.StoreParticipants;
import accord.messages.ReadData;
import accord.messages.ReadData.ReadOk;
import accord.messages.ReplyContext;
import accord.messages.WaitUntilApplied;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.SaveStatus;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.Writes;

import org.apache.cassandra.config.AccordConfig.JournalConfig.ReplayMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.RecordPointer;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordKeyspace.AccordColumnFamilyStores;
import org.apache.cassandra.service.accord.AccordTestUtils;
import org.apache.cassandra.service.accord.JournalKey;
import org.apache.cassandra.service.accord.journal.AccordJournal;
import org.apache.cassandra.service.accord.txn.TxnResult;

import static accord.local.ExecutionContext.contextFor;
import static accord.local.FindKeys.CONFLICTS;
import static accord.local.LoadKeys.SYNC;
import static accord.local.RedundantStatus.SomeStatus.LOCALLY_WITNESSED_ONLY;
import static accord.primitives.SaveStatus.Applied;
import static accord.primitives.SaveStatus.Invalidated;
import static accord.primitives.SaveStatus.PreAccepted;
import static accord.primitives.SaveStatus.PreApplied;
import static accord.primitives.SaveStatus.Stable;
import static org.apache.cassandra.service.accord.JournalKey.Type.COMMAND_DIFF;
import static org.apache.cassandra.service.accord.JournalKey.Type.REDUNDANT_BEFORE;
import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITH_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tasks that apply a sync point and fail, or whose changes are only partly in the journal
 */
public class AccordFailedSyncPointTest extends AccordCommandFailureTestBase
{
    private static final PersistableResult RESULT = TxnResult.PERSISTABLE;
    private static int nextKey = 800;

    /**
     * A sync point waits for a write that changes nothing in this store, so that one task applies both of them
     */
    @Test
    public void failedTaskDoesNotInvalidateTheWriteBehindTheSyncPointTest()
    {
        try (Harness harness = new Harness("ks", "tbl"))
        {
            Fixture write = newWriteWithoutData(harness);
            SyncPoint sync = waitingSyncPoint(harness, write);

            harness.fault = Fault.at(Point.TASK_BODY, write.txnId);
            assertNotNull(apply(harness, write));
            harness.fault = Fault.none();
            assertEquals(PreAccepted, statusForMessage(harness.store, write));
            assertEquals(PreAccepted, persistedStatus(harness, write.txnId));

            assertNull(apply(harness, write));
            assertEquals(Applied, statusForMessage(harness.store, write));
            assertEquals(Applied, status(harness, sync.txnId));
        }
    }

    /**
     * Neither this node's durability service nor another node that waits for the sync point may count us as having applied it
     */
    @Test
    public void failedSyncPointIsNotReportedTest()
    {
        try (Harness harness = new Harness("ks", "tbl"))
        {
            SyncPoint sync = new SyncPoint(harness, null);
            Node node = Mockito.mock(Node.class);
            ReadData request = waitUntilApplied(harness, sync, node);

            assertNotNull(runTask(harness, sync.context(), safeStore -> {
                applyAndNotify(safeStore, sync, request);
                throw new InjectedFault("after the sync point was applied");
            }));
            assertNotEquals(Applied, status(harness, sync.txnId));
            verify(harness.store.node().durability(), never()).report(any());
            verify(node, never()).reply(any(), any(), any(ReadOk.class), any(), any());

            assertNull(runTask(harness, sync.context(), safeStore -> applyAndNotify(safeStore, sync, request)));
            verify(harness.store.node().durability(), timeout(10_000)).report(any());
            verify(node, timeout(10_000)).reply(any(), any(), any(ReadOk.class), isNull(), any());
        }
    }

    /**
     * The request ends while the task runs that applies what it waits for
     */
    @Test
    public void endedRequestIsNotAnsweredTest()
    {
        try (Harness harness = new Harness("ks", "tbl"))
        {
            SyncPoint sync = new SyncPoint(harness, null);
            Node node = Mockito.mock(Node.class);
            ReadData request = waitUntilApplied(harness, sync, node);

            assertNull(runTask(harness, sync.context(), safeStore -> {
                applyAndNotify(safeStore, sync, request);
                request.timeout();
            }));
            verify(node, never()).reply(any(), any(), any(ReadOk.class), any(), any());
            assertEquals(Collections.emptyList(), harness.agent.exceptions);
        }
    }

    /**
     * What follows from new bounds fails when they are saved already. The next update must not take them back.
     */
    @Test
    public void failureAfterTheSaveKeepsTheBoundsTest()
    {
        try (Harness harness = new Harness("ks", "tbl"))
        {
            TxnId earlier = AccordTestUtils.txnId(1, clock.incrementAndGet(), 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
            SyncPoint sync = new SyncPoint(harness, null);
            harness.fault = Fault.at(Point.PROGRESS_LOG_CLEAR, null);
            assertNull(runTask(harness, sync.context(), sync.apply()));
            harness.fault = Fault.none();
            assertFalse(harness.agent.exceptions.isEmpty());
            assertEquals(Applied, status(harness, sync.txnId));

            RedundantBefore saved = journal(harness).loadRedundantBefore(harness.store.id());
            assertEquals(saved, harness.store.unsafeGetRedundantBefore());

            Ranges ranges = harness.store.unsafeGetRangesForEpoch().currentRanges();
            assertNull(runTask(harness, ExecutionContext.unsequenced(earlier, "Test"), safeStore ->
                safeStore.upsertRedundantBefore(RedundantBefore.create(ranges, earlier, LOCALLY_WITNESSED_ONLY))));
            assertTrue(journal(harness).loadRedundantBefore(harness.store.id()).isAtLeast(saved));
        }
    }

    /**
     * We crash after any of the records that the task has written, so that the journal ends there when we start again
     */
    @Test
    public void crashDoesNotInvalidateTheWriteBehindTheSyncPointTest() throws Exception
    {
        crashAfterEachRecord((write, sync) -> write.context());
        crashAfterEachRecord((write, sync) -> contextFor(sync.txnId, write.txnId, write.route, SYNC, CONFLICTS, "Test"));
    }

    private void crashAfterEachRecord(BiFunction<Fixture, SyncPoint, ExecutionContext> context) throws Exception
    {
        try (Harness harness = new Harness("ks", "tbl"))
        {
            Fixture write = newWriteWithoutData(harness);
            SyncPoint sync = waitingSyncPoint(harness, write);
            assertNull(runTask(harness, context.apply(write, sync), safeStore ->
                CheckedCommands.apply(safeStore, write.txnId, write.route, write.txnId, write.deps, write.partialTxn, write.writes, write.result)));
            assertEquals(Applied, status(harness, write.txnId));
            assertEquals(Applied, status(harness, sync.txnId));

            List<RecordPointer> records = new ArrayList<>();
            for (JournalKey key : new JournalKey[] { key(harness, TxnId.NONE, REDUNDANT_BEFORE), key(harness, write.txnId, COMMAND_DIFF), key(harness, sync.txnId, COMMAND_DIFF) })
                journal(harness).readAll(key, (segment, position, k, buffer, userVersion) -> records.add(new RecordPointer(segment, position)));
            assertTrue(records.size() > 3);

            for (RecordPointer last : records)
            {
                // the first store has saved the key as it was after the task; without that we only test the order in the journal
                AccordColumnFamilyStores.commandsForKey.truncateBlockingWithoutSnapshot();
                AccordJournal journal = startWithRecordsUntil(harness, last);
                AccordExecutor executor = new AccordExecutorSyncSubmit(0, RUN_WITH_LOCK, "Restarted", harness.agent);
                try
                {
                    AccordCommandStore store = new AccordCommandStore(harness.store.id(), harness.store.node(), harness.agent, Mockito.mock(DataStore.class),
                                                                      ignore -> new NoOpProgressLog(),
                                                                      cs -> new DefaultLocalListeners(cs, new NoOpRemoteListeners(), new NoOpNotifySink()),
                                                                      harness.store.unsafeGetRangesForEpoch(), journal, executor);
                    journal.replay(store, ReplayMode.PART_NON_DURABLE, 1);
                    assertNotEquals("the journal ends with " + last, Invalidated, statusForMessage(store, write));
                }
                finally
                {
                    executor.shutdown();
                    journal.stop();
                    journal.close();
                }
            }
        }
    }

    private static JournalKey key(Harness harness, TxnId txnId, JournalKey.Type type)
    {
        return new JournalKey(txnId, type, harness.store.id());
    }

    private static AccordJournal journal(Harness harness)
    {
        return (AccordJournal) harness.store.journal;
    }

    /** a journal that has the records up to and including {@code last} */
    private static AccordJournal startWithRecordsUntil(Harness harness, RecordPointer last) throws IOException
    {
        File directory = new File(Files.createTempDirectory("journal"));
        directory.deleteRecursiveOnExit();
        for (File file : new File(DatabaseDescriptor.getAccordJournalDirectory()).tryList(f -> f.name().startsWith("log-" + last.segment + '-') && f.name().endsWith(".data")))
        {
            byte[] records = Files.readAllBytes(file.toPath());
            // each record begins with the position of the next one, and the file is filled with zeros
            Arrays.fill(records, ByteBuffer.wrap(records).getInt(last.position), records.length, (byte) 0);
            Files.write(new File(directory, file.name()).toPath(), records);
        }

        AccordJournal journal = new AccordJournal(journal(harness).configuration(), directory, AccordColumnFamilyStores.journal);
        journal.start(null);
        return journal;
    }

    private Fixture newWriteWithoutData(Harness harness)
    {
        Fixture write = newTxn(harness, nextKey++);
        assertNull(preaccept(harness, write));
        write.writes = new Writes(write.txnId, write.txnId, Keys.EMPTY, null);
        write.result = RESULT;
        return write;
    }

    private SyncPoint waitingSyncPoint(Harness harness, Fixture write)
    {
        SyncPoint sync = new SyncPoint(harness, write);
        assertNull(runTask(harness, sync.context(), safeStore ->
            CheckedCommands.commit(safeStore, Stable, Ballot.ZERO, sync.txnId, sync.route, sync.txn, sync.txnId, sync.deps)));
        assertNull(runTask(harness, sync.context(), sync.apply()));
        assertEquals(PreApplied, status(harness, sync.txnId));
        return sync;
    }

    /** the status as the next message about the transaction finds it, which cleans up the record */
    private static SaveStatus statusForMessage(AccordCommandStore store, Fixture write)
    {
        Function<SafeCommandStore, SaveStatus> get = safeStore -> {
            StoreParticipants participants = StoreParticipants.execute(safeStore, write.route, write.txnId.epoch(), write.txnId, write.txnId.epoch());
            return safeStore.get(write.txnId, participants).current().saveStatus();
        };
        return getBlockingUnchecked(store.chain(write.context(), get));
    }

    /** the listeners of the test store do nothing, so we have to notify the request that waits */
    private static void applyAndNotify(SafeCommandStore safeStore, SyncPoint sync, ReadData request)
    {
        sync.apply().accept(safeStore);
        request.notify(safeStore, safeStore.unsafeGet(sync.txnId));
    }

    private ReadData waitUntilApplied(Harness harness, SyncPoint sync, Node node)
    {
        CommandStores stores = Mockito.mock(CommandStores.class);
        when(node.commandStores()).thenReturn(stores);
        when(node.agent()).thenReturn(harness.agent);
        when(stores.mapReduceConsume(anyLong(), anyLong(), any(MapReduceConsumeCommandStores.class))).thenAnswer(call -> {
            MapReduceConsumeCommandStores<?, Object> consumer = call.getArgument(2);
            Function<SafeCommandStore, Object> apply = consumer::apply;
            harness.store.chain(sync.context(), apply).begin(consumer);
            return null;
        });
        long epoch = sync.txnId.epoch();
        ReadData request = WaitUntilApplied.SerializerSupport.create(sync.txnId, sync.route.participants(), epoch, epoch);
        request.process(node, new Node.Id(2), Mockito.mock(ReplyContext.class));
        drain(harness);
        return request;
    }

    private static class SyncPoint
    {
        final TxnId txnId = AccordTestUtils.txnId(1, clock.incrementAndGet(), 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
        final FullRoute<?> route;
        final PartialTxn txn;
        final PartialDeps deps;

        SyncPoint(Harness harness, Fixture dependsOn)
        {
            Ranges ranges = harness.store.unsafeGetRangesForEpoch().currentRanges();
            route = ranges.toRoute(ranges.get(0).end());
            txn = AccordTestUtils.createTxn(Txn.Kind.ExclusiveSyncPoint, ranges).slice(ranges, true);
            if (dependsOn == null)
            {
                deps = Deps.NONE.intersecting(ranges);
                return;
            }
            try (PartialDeps.Builder builder = PartialDeps.builder(ranges, true))
            {
                builder.add(dependsOn.routingKey(), dependsOn.txnId);
                deps = builder.build();
            }
        }

        ExecutionContext context()
        {
            return ExecutionContext.unsequenced(txnId, "Test");
        }

        Consumer<SafeCommandStore> apply()
        {
            return safeStore -> CheckedCommands.apply(safeStore, txnId, route, txnId, deps, txn, null, RESULT);
        }
    }
}
