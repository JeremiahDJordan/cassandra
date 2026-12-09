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

import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * This test has been authored entirely by LLM.
 *
 * A task that is submitted from within another task running on the same command store inherits that task's references
 * ({@link SafeTask#preSetup}) instead of acquiring its own. {@link SafeTask#completePresetupExclusive} handles an
 * inherited entry that is still loading - it queues on it - but, unlike
 * {@code setupExclusive}, it does not add it to {@code waitingForState}. So the task believes everything it requires is
 * loaded, goes straight to {@code waitOnCacheQueuesExclusive} and trips
 * {@code Invariants.require(optional)} there, failing with an {@link IllegalStateException}.
 *
 * <p>This is only reachable from a batched ({@code ASYNC}/{@code INCR}) parent, as that is the only kind of task that
 * runs while still holding references to keys it has not yet loaded. It is benign for a batched child, whose keys are
 * "optional" and which is therefore notified when the load completes; it is fatal for a {@code SYNC} child.
 */
public class AccordExecutorCancelledConsequenceTest
{
    private static final int TIMEOUT_SECONDS = 30;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * When a task fails, each of its consequences is cancelled with
     * {@code failExclusive(new CancellationException("Parent task failed"), CANCELLED)}. That neither completes the task
     * nor releases its resources, so the cache references {@link SafeTask#preSetup} already acquired for it - a
     * consequence submitted from within a running task on the same command store inherits its parent's references
     * eagerly, before it is ever registered - are leaked for the lifetime of the process. The entry can then never be
     * evicted, as it is permanently referenced.
     */
    @Test
    public void cancelledConsequenceReleasesReferencesTest() throws InterruptedException
    {
        test(true);
    }

    /** the same with a parent that succeeds, which is expected to pass */
    @Test
    public void completedConsequenceReleasesReferencesTest() throws InterruptedException
    {
        test(false);
    }

    private void test(boolean parentFails) throws InterruptedException
    {
        TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        RoutingKey key = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));

        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, ignoreKey) -> null));
        AccordCommandStore store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        Condition parentDone = Condition.newOneTimeCondition();
        Condition nestedDone = Condition.newOneTimeCondition();
        AtomicReference<Throwable> nestedFailure = new AtomicReference<>();
        try
        {
            ExecutionContext parentContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "parent");
            store.execute(parentContext, (Consumer<? super SafeCommandStore>) safeStore -> {
                // submitted from within the parent, on the parent's store, so it inherits the parent's references
                ExecutionContext nested = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "nested");
                store.execute(nested, (Consumer<? super SafeCommandStore>) ignore -> {},
                              (success, fail) -> {
                                  nestedFailure.set(fail);
                                  nestedDone.signal();
                              });
                if (parentFails)
                    throw new RuntimeException("parent fails");
            }, (success, fail) -> parentDone.signal());

            assertTrue("the parent was never notified", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the nested task was never notified", nestedDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (parentFails)
                assertNotNull("the nested task should have been cancelled", nestedFailure.get());
            else
            {
                // a failed task also releases its references and also invokes its callback, so without this the happy
                // path is satisfied by a consequence that failed - including with the IllegalStateException this class
                // exists to rule out
                assertNull("the nested consequence failed: " + nestedFailure.get(), nestedFailure.get());
            }

            // the executors are idle, so anything still referenced has been leaked
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            String referenced;
            while ((referenced = stillReferenced(store)) != null && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertNull(referenced, referenced);
        }
        finally
        {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * A consequence cancelled while its parent runs stays among the parent's consequences
     */
    @Test
    public void consequenceAfterCancelledConsequenceTest() throws InterruptedException
    {
        testCancelledBeforeSubmission(false);
    }

    @Test
    public void parentFailsAfterCancelledConsequenceTest() throws InterruptedException
    {
        testCancelledBeforeSubmission(true);
    }

    private void testCancelledBeforeSubmission(boolean parentFails) throws InterruptedException
    {
        TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        RoutingKey key = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));

        AtomicReference<Throwable> unhandled = new AtomicReference<>();
        TestAgent agent = new TestAgent()
        {
            @Override public void onException(Throwable t) { unhandled.compareAndSet(null, t); }
            @Override public void onException(Throwable t, String context) { unhandled.compareAndSet(null, t); }
        };
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, agent);
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, ignoreKey) -> null));
        AccordCommandStore store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        RuntimeException parentException = new RuntimeException("parent fails");
        AtomicInteger cancelledCallbacks = new AtomicInteger();
        Condition parentDone = Condition.newOneTimeCondition();
        Condition cancelledDone = Condition.newOneTimeCondition();
        Condition nextDone = Condition.newOneTimeCondition();
        AtomicReference<Throwable> parentFailure = new AtomicReference<>();
        AtomicReference<Throwable> cancelledFailure = new AtomicReference<>();
        AtomicReference<Throwable> nextFailure = new AtomicReference<>();
        try
        {
            ExecutionContext parentContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "parent");
            store.execute(parentContext, (Consumer<? super SafeCommandStore>) safeStore -> {
                ExecutionContext nextContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "next");
                Runnable submitNext = () -> store.execute(nextContext, (Consumer<? super SafeCommandStore>) ignore -> {},
                                                          (success, fail) -> {
                                                              nextFailure.set(fail);
                                                              nextDone.signal();
                                                          });
                if (parentFails)
                    submitNext.run();

                ExecutionContext cancelledContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "cancelled");
                Task cancelled = (Task) store.execute(cancelledContext, (Consumer<? super SafeCommandStore>) ignore -> {},
                                                      (success, fail) -> {
                                                          cancelledCallbacks.incrementAndGet();
                                                          cancelledFailure.set(fail);
                                                          cancelledDone.signal();
                                                      });
                // the other executor thread runs the cancellation while the parent still runs
                cancelled.cancel();
                if (!cancelledDone.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                    throw new IllegalStateException("the consequence was not cancelled: " + cancelled.state());

                if (parentFails)
                    throw parentException;
                submitNext.run();
            }, (success, fail) -> {
                parentFailure.set(fail);
                parentDone.signal();
            });

            assertTrue("the parent was never notified", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (parentFails)
                assertTrue("the parent failed with " + parentFailure.get(), Throwables.anyCauseMatches(parentFailure.get(), t -> t == parentException));
            else
                assertNull("the parent failed: " + parentFailure.get(), parentFailure.get());
            assertTrue("the next task was never notified", nextDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (parentFails)
                assertTrue("the next task failed with " + nextFailure.get(), nextFailure.get() instanceof CancellationException);
            else
                assertNull("the next task failed: " + nextFailure.get(), nextFailure.get());
            assertTrue("the cancelled task failed with " + cancelledFailure.get(), cancelledFailure.get() instanceof CancellationException);
            assertEquals(1, cancelledCallbacks.get());
            assertNull("unhandled exception: " + unhandled.get(), unhandled.get());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            String referenced;
            while ((referenced = stillReferenced(store)) != null && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertNull(referenced, referenced);
        }
        finally
        {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * Cancelling an ATOMIC consequence before it is submitted releases the references it inherited
     */
    @Test
    public void cancelledAtomicConsequenceTest() throws InterruptedException
    {
        testCancelledAtomicConsequence(false);
    }

    @Test
    public void parentFailsWithAtomicConsequenceTest() throws InterruptedException
    {
        testCancelledAtomicConsequence(true);
    }

    private void testCancelledAtomicConsequence(boolean parentFails) throws InterruptedException
    {
        TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        RoutingKey key = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));

        AtomicReference<Throwable> unhandled = new AtomicReference<>();
        TestAgent agent = new TestAgent()
        {
            @Override public void onException(Throwable t) { unhandled.compareAndSet(null, t); }
            @Override public void onException(Throwable t, String context) { unhandled.compareAndSet(null, t); }
        };
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, agent);
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, ignoreKey) -> null));
        AccordCommandStore store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        RuntimeException parentException = new RuntimeException("parent fails");
        Condition parentDone = Condition.newOneTimeCondition();
        Condition childDone = Condition.newOneTimeCondition();
        AtomicReference<Throwable> parentFailure = new AtomicReference<>();
        AtomicReference<Throwable> childFailure = new AtomicReference<>();
        try
        {
            ExecutionContext parentContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "parent");
            ExecutionContext keysOnly = ExecutionContext.contextFor(null, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "atomic");
            ExecutionContext atomic = new ExecutionContext.Wrapped()
            {
                @Override public ExecutionContext wrapped() { return keysOnly; }
                @Override public ExecutionContext.ExecutionSequence executionSequence() { return ExecutionContext.ExecutionSequence.ATOMIC; }
            };
            store.execute(parentContext, (Consumer<? super SafeCommandStore>) safeStore -> {
                Task child = (Task) store.execute(atomic, (Consumer<? super SafeCommandStore>) ignore -> {},
                                                  (success, fail) -> {
                                                      childFailure.set(fail);
                                                      childDone.signal();
                                                  });
                if (parentFails)
                    throw parentException;
                child.cancel();
                if (!childDone.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                    throw new IllegalStateException("the consequence was not cancelled: " + child.state());
            }, (success, fail) -> {
                parentFailure.set(fail);
                parentDone.signal();
            });

            assertTrue("the parent was never notified", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (parentFails)
                assertTrue("the parent failed with " + parentFailure.get(), Throwables.anyCauseMatches(parentFailure.get(), t -> t == parentException));
            else
                assertNull("the parent failed: " + parentFailure.get(), parentFailure.get());
            assertTrue("the consequence was never notified", childDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the consequence failed with " + childFailure.get(), childFailure.get() instanceof CancellationException);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            String referenced;
            while ((referenced = stillReferenced(store)) != null && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertNull(referenced, referenced);
            assertNull("unhandled exception: " + unhandled.get(), unhandled.get());
        }
        finally
        {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private static volatile Thread unlockedCompletion;
    private static volatile Task cancelDuringCompletion;
    private static volatile Thread canceller;

    /**
     * A failed parent cancels its consequences while another thread may cancel one of them, so both must hold the
     * executor lock
     */
    @Test
    public void cancelWhileFailedParentCompletesTest() throws Throwable
    {
        TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        RoutingKey key = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0)));
        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));

        AtomicReference<Throwable> unhandled = new AtomicReference<>();
        TestAgent agent = new TestAgent()
        {
            @Override public void onException(Throwable t) { unhandled.compareAndSet(null, t); }
            @Override public void onException(Throwable t, String context) { unhandled.compareAndSet(null, t); }
        };
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, agent);
        executor.cacheUnsafe().types().forEach(type -> type.unsafeSetLoadFunction((ignoreStore, ignoreKey) -> null));
        AccordCommandStore store = commandStore(tableId, partitioner, executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        // complete the parent without the lock where possible, and cancel the consequence from another thread just before the parent does
        Injection unlocked = Injections.newCustom("unlocked_completion")
                                       .add(InvokePointBuilder.newInvokePoint().onClass(AccordExecutorSignalLoop.LoopTask.class).onMethod("tryLock").atEntry())
                                       .add(ActionBuilder.newActionBuilder()
                                                         .conditions().when(Expression.clazz(AccordExecutorCancelledConsequenceTest.class).method("forceUnlockedCompletion").args())
                                                         .actions().doReturn(false))
                                       .build();
        Injection cancel = Injections.newCustom("cancel_during_completion")
                                     .add(InvokePointBuilder.newInvokePoint().onClass(Task.class).onMethod("cancelSafeTasksAndContinuations").atInvoke("setStateExclusive"))
                                     .add(ActionBuilder.newActionBuilder().actions().doAction(Expression.clazz(AccordExecutorCancelledConsequenceTest.class).method("cancelDuringCompletion").args()))
                                     .build();

        RuntimeException parentException = new RuntimeException("parent fails");
        AtomicInteger cancelledCallbacks = new AtomicInteger();
        Condition parentDone = Condition.newOneTimeCondition();
        Condition cancelledDone = Condition.newOneTimeCondition();
        AtomicReference<Throwable> parentFailure = new AtomicReference<>();
        AtomicReference<Throwable> cancelledFailure = new AtomicReference<>();
        try
        {
            Injections.inject(unlocked, cancel);
            ExecutionContext parentContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "parent");
            store.execute(parentContext, (Consumer<? super SafeCommandStore>) safeStore -> {
                ExecutionContext cancelledContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(key), LoadKeys.SYNC, FindKeys.CONFLICTS, "cancelled");
                cancelDuringCompletion = (Task) store.execute(cancelledContext, (Consumer<? super SafeCommandStore>) ignore -> {},
                                                              (success, fail) -> {
                                                                  cancelledCallbacks.incrementAndGet();
                                                                  cancelledFailure.set(fail);
                                                                  cancelledDone.signal();
                                                              });
                unlockedCompletion = Thread.currentThread();
                throw parentException;
            }, (success, fail) -> {
                parentFailure.set(fail);
                parentDone.signal();
            });

            assertTrue("the parent was never notified", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the parent failed with " + parentFailure.get(), Throwables.anyCauseMatches(parentFailure.get(), t -> t == parentException));
            assertTrue("the cancelled task was never notified", cancelledDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            Thread cancelling = canceller;
            assertNotNull("the consequence was not cancelled concurrently", cancelling);
            cancelling.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertFalse("the concurrent cancel did not finish", cancelling.isAlive());
            assertTrue("the cancelled task failed with " + cancelledFailure.get(), cancelledFailure.get() instanceof CancellationException);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            String referenced;
            while ((referenced = stillReferenced(store)) != null && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertNull(referenced, referenced);
            assertNull("unhandled exception: " + unhandled.get(), unhandled.get());
            assertEquals(1, cancelledCallbacks.get());
        }
        finally
        {
            Injections.deleteAll();
            unlockedCompletion = null;
            cancelDuringCompletion = null;
            canceller = null;
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    public static boolean forceUnlockedCompletion()
    {
        if (Thread.currentThread() != unlockedCompletion)
            return false;
        unlockedCompletion = null;
        return true;
    }

    public static void cancelDuringCompletion()
    {
        Task task = cancelDuringCompletion;
        if (task == null)
            return;
        cancelDuringCompletion = null;
        AccordExecutor executor = task.executor();
        Thread cancelling = new Thread(() -> executor.executeDirectlyWithLock(() -> task.tryCancelExclusive(new CancellationException())));
        canceller = cancelling;
        cancelling.start();
        // unless this thread holds the lock, let the other thread's cancel finish before this one changes the task's state
        if (!executor.isOwningThread())
            Uninterruptibles.joinUninterruptibly(cancelling);
    }

    private static String stillReferenced(AccordCommandStore store)
    {
        try (AccordCommandStore.ExclusiveCaches caches = store.lockCaches())
        {
            for (AccordCacheEntry<?, ?, ?> entry : caches.commands())
            {
                if (entry.references() != 0)
                    return "leaked " + entry.references() + " references to " + entry;
            }
            for (AccordCacheEntry<?, ?, ?> entry : caches.commandsForKeys())
            {
                if (entry.references() != 0)
                    return "leaked " + entry.references() + " references to " + entry;
            }
        }
        return null;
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
