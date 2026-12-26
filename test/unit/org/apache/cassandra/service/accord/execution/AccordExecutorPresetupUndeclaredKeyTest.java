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

import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

import com.google.common.util.concurrent.Uninterruptibles;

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
import accord.local.cfk.CommandsForKey;
import accord.local.cfk.SafeCommandsForKey;
import accord.local.durability.DurabilityService;
import accord.primitives.Ballot;
import accord.primitives.Ranges;
import accord.primitives.Route;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.primitives.Writes;
import accord.topology.TopologyManager;
import accord.utils.DefaultRandom;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.ControllableRangeIndex;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A running task can take keys from the cache that it hasn't declared. A task that it submits must not count on them.
 */
public class AccordExecutorPresetupUndeclaredKeyTest
{
    private static final int TIMEOUT_SECONDS = 20;

    private final TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
    private final IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
    private final RoutingKey declared = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
    private final RoutingKey undeclared = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(1)));

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testAsyncWithSameKeysAfterTakingAnotherKey() throws InterruptedException
    {
        test(declared(LoadKeys.SYNC), true, LoadKeys.ASYNC, declared);
    }

    @Test
    public void testIncrementalSkipsKeyOfItsParent() throws InterruptedException
    {
        test(declared(LoadKeys.SYNC), false, LoadKeys.INCR, declared);
    }

    /*
     * In these cases the key isn't available when the parent asks what it can update itself, but it takes the key before it submits the rest
     */

    @Test
    public void testIncrementalWithKeyTakenLaterBySync() throws InterruptedException
    {
        test(declared(LoadKeys.SYNC), true, LoadKeys.INCR, undeclared);
    }

    @Test
    public void testIncrementalWithKeyTakenLaterByAsync() throws InterruptedException
    {
        test(declared(LoadKeys.ASYNC), true, LoadKeys.INCR, undeclared);
    }

    @Test
    public void testIncrementalWithKeyTakenLaterByTaskThatLoadsNoKeys() throws InterruptedException
    {
        test(ExecutionContext.contextFor(null, null, RoutingKeys.of(undeclared), LoadKeys.NONE, FindKeys.DECLARED, "parent"), true, LoadKeys.INCR, undeclared);
    }

    @Test
    public void testIncrementalWithKeyTakenLaterByTaskOverRanges() throws InterruptedException
    {
        test(fullRange(LoadKeys.SYNC, FindKeys.DECLARED), true, LoadKeys.INCR, undeclared);
    }

    /**
     * The ranges aren't covered by the keys of the parent, so the task has to find the keys itself, also the one that the parent has loaded
     */
    @Test
    public void testAsyncOverRangesWithKeyOfItsParent() throws InterruptedException
    {
        test(declared(LoadKeys.SYNC), false, fullRange(LoadKeys.ASYNC, FindKeys.CONFLICTS), Set.of(declared, undeclared));
    }

    private ExecutionContext fullRange(LoadKeys loadKeys, FindKeys findKeys)
    {
        return ExecutionContext.contextFor(TxnId.fromValues(1, 1, 0, new Id(1)), null, Ranges.of(TokenRange.fullRange(tableId, partitioner)), loadKeys, findKeys, "ranges");
    }

    private ExecutionContext declared(LoadKeys loadKeys)
    {
        return ExecutionContext.contextFor(null, null, RoutingKeys.of(declared), loadKeys, FindKeys.CONFLICTS, "parent");
    }

    private void test(ExecutionContext parent, boolean take, LoadKeys nestedLoadKeys, RoutingKey nestedKey) throws InterruptedException
    {
        RoutingKeys nestedKeys = RoutingKeys.of(nestedKey);
        if (nestedLoadKeys == LoadKeys.INCR) // leaves the key to its parent if this was given it
            test(parent, take, ExecutionContext.unsequencedIdempotentIncrementalWrite(nestedKeys, "nested"), nestedKey == declared ? Set.of() : Set.of(nestedKey));
        else
            test(parent, take, ExecutionContext.contextFor(null, null, nestedKeys, nestedLoadKeys, FindKeys.CONFLICTS, "nested"), Set.of(nestedKey));
    }

    private void test(ExecutionContext parent, boolean take, ExecutionContext nested, Set<RoutingKey> expected) throws InterruptedException
    {
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        // an entry without a value is evicted once it is released
        for (AccordCache.Type type : executor.cacheUnsafe().types())
            type.unsafeSetLoadFunction((ignoreStore, key) -> key instanceof RoutingKey ? new CommandsForKey((RoutingKey) key) : null);
        AccordCommandStore.unsafeOverrideRangeIndexFactory = commandStore -> new ControllableRangeIndex(commandStore, ignore -> ControllableRangeIndex.Outcome.NOTHING);
        AccordCommandStore store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<SafeTask<?>> nestedTask = new AtomicReference<>();
        Queue<RoutingKey> seen = new ConcurrentLinkedQueue<>();
        Condition loaded = Condition.newOneTimeCondition();
        Condition nestedDone = Condition.newOneTimeCondition();
        try
        {
            store.execute(ExecutionContext.contextFor(null, null, RoutingKeys.of(undeclared), LoadKeys.SYNC, FindKeys.CONFLICTS, "load"),
                          (Consumer<? super SafeCommandStore>) ignore -> {}, (success, fail) -> loaded.signal());
            assertTrue(loaded.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            store.execute(parent, (Consumer<? super SafeCommandStore>) safeStore -> {
                if (take && nested.loadKeys() == LoadKeys.INCR)
                {
                    // the parent can't take keys while another thread has the lock of the caches
                    Condition locked = Condition.newOneTimeCondition();
                    Condition asked = Condition.newOneTimeCondition();
                    Thread holder = new Thread(() -> executor.executeDirectlyWithLock(() -> {
                        locked.signal();
                        asked.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    }));
                    holder.start();
                    locked.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    assertNull(safeStore.canExecute(nested));
                    asked.signal();
                    Uninterruptibles.joinUninterruptibly(holder);
                }
                if (take)
                {
                    SafeCommandsForKey taken = null;
                    for (int i = 0; i < 1000 && taken == null; i++)
                    {
                        taken = safeStore.ifLoadedAndInitialised(undeclared);
                        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                    }
                    assertNotNull("the parent could not take the key", taken);
                }
                Consumer<? super SafeCommandStore> see = nestedStore -> {
                    for (SafeCommandsForKey safeCfk : ((SaferCommandStore) nestedStore).safeCommandsForKeys())
                    {
                        if (!safeCfk.isUninitialised())
                            seen.add(safeCfk.key());
                    }
                };
                nestedTask.set((SafeTask<?>) store.execute(nested, see, (success, fail) -> {
                    failure.compareAndSet(null, fail);
                    nestedDone.signal();
                }));
            }, (success, fail) -> failure.compareAndSet(null, fail));

            boolean done = nestedDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNull(failure.get());
            assertTrue("the nested task never ended: " + nestedTask.get(), done);
            assertEquals(expected, Set.copyOf(seen));
            assertEquals(expected.size(), seen.size());
        }
        finally
        {
            AccordCommandStore.unsafeOverrideRangeIndexFactory = null;
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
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
