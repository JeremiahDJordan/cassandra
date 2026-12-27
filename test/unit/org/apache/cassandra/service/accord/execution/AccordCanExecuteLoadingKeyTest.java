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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.api.AsyncExecutor;
import accord.api.ExclusiveAsyncExecutor;
import accord.api.ProgressLog;
import accord.api.Result;
import accord.api.RoutingKey;
import accord.api.Scheduler;
import accord.coordinate.Coordinations;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultLocalListeners.NotifySink;
import accord.impl.DefaultRemoteListeners;
import accord.impl.TestAgent;
import accord.impl.basic.InMemoryJournal;
import accord.local.CommandStores.RangesForEpoch;
import accord.local.DurableBefore;
import accord.local.ExecutionContext;
import accord.local.FindKeys;
import accord.local.LoadKeys;
import accord.local.Node.Id;
import accord.local.NodeCommandStoreService;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.local.durability.DurabilityService;
import accord.primitives.Ballot;
import accord.primitives.Ranges;
import accord.primitives.Route;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.primitives.Writes;
import accord.topology.TopologyManager;
import accord.utils.DefaultRandom;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordCacheEntry.Status.FAILED_TO_LOAD;
import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A task that doesn't wait for all of its keys must not take a key that is still loading for one that it can use
 */
public class AccordCanExecuteLoadingKeyTest
{
    private static final int TIMEOUT_SECONDS = 30;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        // run batched tasks over batches of one key, so that a task runs with one key while another is still loading;
        // AccordExecutor reads these once, statically, so they must be set before we create one
        DatabaseDescriptor.getAccord().queue_nonsync_min_batch_size = 1;
        DatabaseDescriptor.getAccord().queue_nonsync_max_batch_size = 1;
    }

    private final TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
    private final IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
    private final RoutingKey ready = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
    private final RoutingKey slow = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(1)));
    private final Condition releaseLoad = Condition.newOneTimeCondition();
    private volatile boolean failLoad;
    private AccordExecutor executor;
    private AccordCommandStore store;

    @Before
    public void before()
    {
        executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 3, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, key) -> {
            if (slow.equals(key))
            {
                releaseLoad.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (failLoad)
                    throw new RuntimeException("can't load the key");
            }
            return null;
        }));
        store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });
    }

    @After
    public void after() throws InterruptedException
    {
        releaseLoad.signal();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCanExecuteWithLoadingKey() throws InterruptedException
    {
        AtomicReference<ExecutionContext> both = new AtomicReference<>();
        AtomicReference<ExecutionContext> onlySlow = new AtomicReference<>();
        Condition done = Condition.newOneTimeCondition();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(ready, slow), LoadKeys.ASYNC, FindKeys.CONFLICTS, "task"), (Consumer<? super SafeCommandStore>) safeStore -> {
            both.set(safeStore.canExecute(update(RoutingKeys.of(ready, slow))));
            onlySlow.set(safeStore.canExecute(update(RoutingKeys.of(slow))));
        }, (success, fail) -> {
            failure.set(fail);
            done.signal();
        });
        assertTrue(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNull(failure.get());
        assertEquals(RoutingKeys.of(ready), both.get().keys());
        assertNull(onlySlow.get());
    }

    /**
     * The update of the keys of a transaction runs as an incremental task that can't be repeated in part. If it fails, no later task can use
     * its keys.
     */
    @Test
    public void testKeyIsUsableAfterUpdateWithLoadingKey() throws InterruptedException
    {
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        ExecutionContext update = update(txnId, RoutingKeys.of(ready, slow));
        Set<RoutingKey> updated = ConcurrentHashMap.newKeySet();
        AtomicReference<Throwable> updateFailure = new AtomicReference<>();
        Condition updateDone = Condition.newOneTimeCondition();
        Condition firstRun = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(txnId, null, RoutingKeys.EMPTY, LoadKeys.NONE, FindKeys.DECLARED, "parent"), (Consumer<? super SafeCommandStore>) parentStore ->
            parentStore.commandStore().executeContinuation(update, (Consumer<? super SafeCommandStore>) safeStore -> {
                try
                {
                    // as SafeCommandStore#updateManagedCommandsForKey does if the update lets the transaction itself go on
                    ExecutionContext execute = safeStore.canExecute(update);
                    execute.keys().forEach(key -> {
                        safeStore.get((RoutingKey) key).current();
                        updated.add((RoutingKey) key);
                    });
                }
                finally
                {
                    firstRun.signal();
                }
            }, (success, fail) -> {
                updateFailure.set(fail);
                updateDone.signal();
            }), (success, fail) -> {});
        assertTrue(firstRun.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        releaseLoad.signal();
        assertTrue(updateDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        AtomicReference<Throwable> laterFailure = new AtomicReference<>();
        Condition laterDone = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(ready), LoadKeys.SYNC, FindKeys.CONFLICTS, "later"), (Consumer<? super SafeCommandStore>) ignore -> {},
                      (success, fail) -> {
                          laterFailure.set(fail);
                          laterDone.signal();
                      });
        assertTrue(laterDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNull("a later task can't use the key", laterFailure.get());
        assertNull(updateFailure.get());
        assertEquals(Set.of(ready, slow), updated);
    }

    @Test
    public void testUpdateAfterFailedLoad() throws InterruptedException
    {
        failLoad = true;
        RoutingKey other = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(2)));
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        Set<RoutingKey> updated = ConcurrentHashMap.newKeySet();
        AtomicReference<Throwable> updateFailure = new AtomicReference<>();
        Condition updateDone = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(txnId, null, RoutingKeys.of(ready, slow), LoadKeys.ASYNC, FindKeys.CONFLICTS, "parent"), (Consumer<? super SafeCommandStore>) parentStore -> {
            parentStore.commandStore().executeContinuation(update(txnId, RoutingKeys.of(slow, other)), (Consumer<? super SafeCommandStore>) safeStore ->
                safeStore.context().keys().forEach(key -> updated.add((RoutingKey) key)), (success, fail) -> {
                    updateFailure.set(fail);
                    updateDone.signal();
                });
            // the load fails before the update is submitted, which happens at the end of this task
            releaseLoad.signal();
            Util.spinAssertEquals(true, () -> isFailedToLoad(slow), TIMEOUT_SECONDS);
        }, (success, fail) -> {});
        assertTrue(updateDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        // the failure is reported before the other key is updated
        Util.spinAssertEquals(Set.of(other), () -> updated, TIMEOUT_SECONDS);
        assertTrue(String.valueOf(updateFailure.get()), updateFailure.get().getMessage().startsWith("Failed to load"));
    }

    /**
     * Another task keeps the key in the cache after its load has failed, so the update finds it when it is submitted
     */
    @Test
    public void testUpdateOfKeyThatFailedToLoadForAnotherTask() throws InterruptedException
    {
        failLoad = true;
        RoutingKey failing = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(2)));
        RoutingKey other = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(3)));
        Condition otherTaskStarted = Condition.newOneTimeCondition();
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, key) -> {
            if (slow.equals(key))
                releaseLoad.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            else if (failing.equals(key) && failLoad)
            {
                // the other task only keeps the key if it has started
                otherTaskStarted.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                throw new RuntimeException("can't load the key");
            }
            return null;
        }));
        Condition otherTaskDone = Condition.newOneTimeCondition();
        store.execute(update(RoutingKeys.of(ready, slow, failing)), (Consumer<? super SafeCommandStore>) ignore -> otherTaskStarted.signal(), (success, fail) -> otherTaskDone.signal());
        Util.spinAssertEquals(true, () -> isFailedToLoad(failing), TIMEOUT_SECONDS);

        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        Set<RoutingKey> updated = ConcurrentHashMap.newKeySet();
        store.execute(ExecutionContext.contextFor(txnId, null, RoutingKeys.EMPTY, LoadKeys.NONE, FindKeys.DECLARED, "parent"), (Consumer<? super SafeCommandStore>) parentStore ->
            parentStore.commandStore().executeContinuation(update(txnId, RoutingKeys.of(failing, other)), (Consumer<? super SafeCommandStore>) safeStore ->
                safeStore.context().keys().forEach(key -> updated.add((RoutingKey) key)), (success, fail) -> {}), (success, fail) -> {});
        Util.spinAssertEquals(Set.of(other), () -> updated, TIMEOUT_SECONDS);

        // the key can be loaded again, but it still lacks the update
        failLoad = false;
        releaseLoad.signal();
        assertTrue(otherTaskDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        AtomicReference<Throwable> laterFailure = new AtomicReference<>();
        Condition laterDone = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(failing), LoadKeys.SYNC, FindKeys.CONFLICTS, "later"), (Consumer<? super SafeCommandStore>) ignore -> {},
                      (success, fail) -> {
                          laterFailure.set(fail);
                          laterDone.signal();
                      });
        assertTrue(laterDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(String.valueOf(laterFailure.get()), laterFailure.get() instanceof InconsistentEntryException);
    }

    private Throwable run(RoutingKey key)
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Condition done = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "task"), (Consumer<? super SafeCommandStore>) ignore -> {},
                      (success, fail) -> {
                          failure.set(fail);
                          done.signal();
                      });
        assertTrue(done.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        return failure.get();
    }

    /**
     * A calculation loses nothing if a key fails to load, so later tasks fail because of the load, and not because the key lacks an update
     */
    @Test
    public void testCalculationWithFailedLoadDoesNotMarkKey() throws InterruptedException
    {
        failLoad = true;
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        Condition calculationDone = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(txnId, null, RoutingKeys.of(ready, slow), LoadKeys.ASYNC, FindKeys.CONFLICTS, "parent"), (Consumer<? super SafeCommandStore>) parentStore -> {
            parentStore.commandStore().executeContinuation(calculation(txnId, RoutingKeys.of(slow)), (Consumer<? super SafeCommandStore>) ignore -> {}, (success, fail) -> calculationDone.signal());
            // the load fails before the calculation is submitted, which happens at the end of this task
            releaseLoad.signal();
            Util.spinAssertEquals(true, () -> isFailedToLoad(slow), TIMEOUT_SECONDS);
        }, (success, fail) -> {});
        assertTrue(calculationDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertFalse(run(slow) instanceof InconsistentEntryException);
    }

    /**
     * The task still holds the key when its load fails, so the key stays in the cache until the task ends, and the next task loads it again
     */
    @Test
    public void testKeyIsLoadedAgainAfterFailedLoad() throws InterruptedException
    {
        failLoad = true;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Condition done = Condition.newOneTimeCondition();
        store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(ready, slow), LoadKeys.ASYNC, FindKeys.CONFLICTS, "task"), (Consumer<? super SafeCommandStore>) ignore -> {
            releaseLoad.signal();
            Util.spinAssertEquals(true, () -> isFailedToLoad(slow), TIMEOUT_SECONDS);
        }, (success, fail) -> {
            failure.set(fail);
            done.signal();
        });
        assertTrue(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals("can't load the key", failure.get().getMessage());

        failLoad = false;
        // the result is reported before the task releases its keys
        Util.spinAssertEquals(null, () -> run(slow), TIMEOUT_SECONDS);
    }

    /**
     * Nothing repeats what is left to do once the writes of a transaction are applied, so the next start has to
     */
    @Test
    public void testPostApplyWithFailedLoadLosesUpdate() throws InterruptedException
    {
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        failLoad(ExecutionContext.contextFor(txnId, null, RoutingKeys.of(slow), LoadKeys.ASYNC, FindKeys.CONFLICTS, "post apply"));
        assertTrue(hasLostUpdate());
    }

    @Test
    public void testCalculationWithFailedLoadLosesNoUpdate() throws InterruptedException
    {
        failLoad(calculation(TxnId.fromValues(1, 1, 0, new Id(1)), RoutingKeys.of(slow)));
        assertFalse(hasLostUpdate());
    }

    private void failLoad(ExecutionContext context) throws InterruptedException
    {
        failLoad = true;
        releaseLoad.signal();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Condition done = Condition.newOneTimeCondition();
        store.continuationChain(context, (Consumer<? super SafeCommandStore>) ignore -> {}).begin((success, fail) -> {
            failure.set(fail);
            done.signal();
        });
        assertTrue(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals("can't load the key", failure.get().getMessage());
    }

    private boolean hasLostUpdate() throws InterruptedException
    {
        AtomicBoolean lost = new AtomicBoolean();
        Condition done = Condition.newOneTimeCondition();
        store.execute((Unstoppable) () -> "check", (Consumer<? super SafeCommandStore>) ignore -> lost.set(store.exclusiveExecutor().hasRejectedConsequence()), (success, fail) -> done.signal());
        assertTrue(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        return lost.get();
    }

    private boolean isFailedToLoad(RoutingKey key)
    {
        AtomicBoolean failed = new AtomicBoolean();
        executor.executeDirectlyWithLock(() -> {
            AccordCacheEntry<?, ?, ?> entry = store.cachesUnsafe().commandsForKeys().getUnsafe(key);
            failed.set(entry != null && entry.is(FAILED_TO_LOAD));
        });
        return failed.get();
    }

    private static ExecutionContext update(RoutingKeys keys)
    {
        return ExecutionContext.unsequencedIdempotentIncrementalWrite(keys, "update");
    }

    private static ExecutionContext update(TxnId txnId, RoutingKeys keys)
    {
        return atomic(txnId, keys, false);
    }

    private static ExecutionContext calculation(TxnId txnId, RoutingKeys keys)
    {
        return atomic(txnId, keys, true);
    }

    private static ExecutionContext atomic(TxnId txnId, RoutingKeys keys, boolean abandonPartialSuccess)
    {
        return new ExecutionContext()
        {
            @Override public TxnId primaryTxnId() { return txnId; }
            @Override public Unseekables<?> keys() { return keys; }
            @Override public LoadKeys loadKeys() { return LoadKeys.INCR; }
            @Override public ExecutionSequence executionSequence() { return ExecutionSequence.ATOMIC; }
            @Override public boolean isIdempotent() { return !abandonPartialSuccess; }
            @Override public boolean abandonPartialSuccess() { return abandonPartialSuccess; }
            @Override public String reason() { return "update"; }
        };
    }

    /**
     * A command store with an in-memory journal and no persistence, so that we need no schema, cluster metadata or
     * commit log. We deliberately do not use {@code AccordAgent}, as reporting an exception there initialises
     * {@code AccordSystemMetrics}, which requires a started {@code AccordService}.
     */
    private static AccordCommandStore commandStore(TableId tableId, IPartitioner partitioner, AccordExecutor executor)
    {
        AtomicLong clock = new AtomicLong();
        LongSupplier now = clock::incrementAndGet;
        Id nodeId = new Id(1);
        NodeCommandStoreService node = new NodeCommandStoreService()
        {
            private final ToLongFunction<TimeUnit> elapsed = TimeService.elapsedWrapperFromNonMonotonicSource(TimeUnit.MICROSECONDS, this::now);
            private long stamp = 0;

            @Override public AsyncExecutor someExecutor() { return null; }
            @Override public ExclusiveAsyncExecutor someExclusiveExecutor() { return null; }
            @Override public accord.api.Timeouts timeouts() { return null; }
            @Override public DurableBefore durableBefore() { return DurableBefore.EMPTY; }
            @Override public DurabilityService durability() { return null; }
            @Override public Id id() { return nodeId; }
            @Override public long epoch() { return 1; }
            @Override public long now() { return now.getAsLong(); }
            @Override public long uniqueNow(long atLeast) { return now.getAsLong(); }
            @Override public long elapsed(TimeUnit units) { return elapsed.applyAsLong(units); }
            @Override public TopologyManager topology() { throw new UnsupportedOperationException(); }
            @Override public Coordinations coordinations() { return new Coordinations(); }
            @Override public Scheduler scheduler() { return null; }
            @Override public long currentStamp() { return stamp; }
            @Override public void updateStamp() { ++stamp; }
            @Override public boolean isReplaying() { return false; }
            @Override public void reportLocalExecution(TxnId txnId, Route<?> route, Ballot ballot, Timestamp applyAt, Writes writes, Result result) {}
        };

        return new AccordCommandStore(0, node, new TestAgent(), null,
                                      cs -> new ProgressLog.NoOpProgressLog(),
                                      cs -> new DefaultLocalListeners(null, new DefaultRemoteListeners.NoOpRemoteListeners(), new NotifySink.NoOpNotifySink()),
                                      new RangesForEpoch(1, Ranges.of(TokenRange.fullRange(tableId, partitioner))),
                                      new InMemoryJournal(nodeId, new DefaultRandom(1)),
                                      executor);
    }
}
