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

package org.apache.cassandra.concurrent;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.concurrent.DebuggableThreadPoolExecutorTest.checkLocalStateIsPropagated;

public class SEPExecutorTest
{
    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void shutdownTest() throws Throwable
    {
        for (int i = 0; i < 1000; i++)
        {
            shutdownOnce(i);
        }
    }

    private static void shutdownOnce(int run) throws Throwable
    {
        SharedExecutorPool sharedPool = new SharedExecutorPool("SharedPool");
        String MAGIC = "UNREPEATABLE_MAGIC_STRING";
        OutputStream nullOutputStream = new OutputStream() {
            public void write(int b) { }
        };
        try (PrintStream nullPrintSteam = new PrintStream(nullOutputStream))
        {
            for (int idx = 0; idx < 20; idx++)
            {
                ExecutorService es = sharedPool.newExecutor(FBUtilities.getAvailableProcessors(), "STAGE", run + MAGIC + idx);
                // Write to black hole
                es.execute(() -> nullPrintSteam.println("TEST" + es));
            }
        }

        // shutdown does not guarantee that threads are actually dead once it exits, only that they will stop promptly afterwards
        sharedPool.shutdownAndWait(1L, TimeUnit.MINUTES);
        for (Thread thread : Thread.getAllStackTraces().keySet())
        {
            if (thread.getName().contains(MAGIC))
            {
                thread.join(1000);
                if (thread.isAlive())
                    Assert.fail(thread + " is still running " + Arrays.toString(thread.getStackTrace()));
            }
        }
    }

    private static class BusyExecutor
    {
        // Number of busy worker threads to run and gum things up. Chosen to be
        // between the low and high max pool size so the test exercises resizing
        // under a number of different conditions.
        static final int numBusyWorkers = 2;
        final AtomicInteger notifiedMaxPoolSize = new AtomicInteger();

        SharedExecutorPool sharedPool;
        LocalAwareExecutorService executor;

        Thread makeBusy;
        AtomicBoolean stayBusy;

        public BusyExecutor(String poolName, String executorName)
        {
            sharedPool = new SharedExecutorPool(poolName);
            executor = sharedPool.newExecutor(0, notifiedMaxPoolSize::set, "internal", executorName);
        }

        public void start()
        {
            // Keep feeding the executor work while resizing
            // so it stays under load.
            stayBusy = new AtomicBoolean(true);
            Semaphore busyWorkerPermits = new Semaphore(numBusyWorkers);
            makeBusy = new Thread(() -> {
                while (stayBusy.get())
                {
                    try
                    {
                        if (busyWorkerPermits.tryAcquire(1, MILLISECONDS)) {
                            executor.execute(new BusyWork(busyWorkerPermits));
                        }
                    }
                    catch (InterruptedException e)
                    {
                        // ignore, will either stop looping if done or retry the lock
                    }
                }
            });

            makeBusy.start();
        }

        public void shutdown() throws TimeoutException, InterruptedException
        {
            stayBusy.set(false);
            makeBusy.join(TimeUnit.SECONDS.toMillis(5));
            Assert.assertFalse("makeBusy thread should have checked stayBusy and exited",
                               makeBusy.isAlive());
            sharedPool.shutdownAndWait(1L, MINUTES);
        }

        public LocalAwareExecutorService getExecutor()
        {
            return executor;
        }

        public int getNotifiedMaxPoolSize()
        {
            return notifiedMaxPoolSize.get();
        }
    }

    @Test
    public void changingMaxWorkersMeetsConcurrencyGoalsTest() throws InterruptedException, TimeoutException
    {
        BusyExecutor busyExecutor = new BusyExecutor("ChangingMaxWorkersMeetsConcurrencyGoalsTest", "resizetest");
        LocalAwareExecutorService executor = busyExecutor.getExecutor();

        busyExecutor.start();
        try
        {
            for (int repeat = 0; repeat < 1000; repeat++)
            {
                assertMaxTaskConcurrency(executor, 1);
                Assert.assertEquals(1, busyExecutor.getNotifiedMaxPoolSize());

                assertMaxTaskConcurrency(executor, 2);
                Assert.assertEquals(2, busyExecutor.getNotifiedMaxPoolSize());

                assertMaxTaskConcurrency(executor, 1);
                Assert.assertEquals(1, busyExecutor.getNotifiedMaxPoolSize());

                assertMaxTaskConcurrency(executor, 3);
                Assert.assertEquals(3, busyExecutor.getNotifiedMaxPoolSize());

                executor.setMaximumPoolSize(0);
                Assert.assertEquals(0, busyExecutor.getNotifiedMaxPoolSize());

                assertMaxTaskConcurrency(executor, 4);
                Assert.assertEquals(4, busyExecutor.getNotifiedMaxPoolSize());
            }
        }
        finally
        {
            busyExecutor.shutdown();
        }
    }


    @Test
    public void stoppedWorkersProcessTasksWhenConcurrencyIncreases() throws InterruptedException, TimeoutException
    {
        BusyExecutor busyExecutor = new BusyExecutor("StoppedWorkersProcessTasksWhenConcurrencyIncreases", "stoptest");
        LocalAwareExecutorService executor = busyExecutor.getExecutor();
        busyExecutor.start();
        try
        {
            for (int repeat = 0; repeat < 25; repeat++)
            {
                assertMaxTaskConcurrency(executor, 3);
                Assert.assertEquals(3, busyExecutor.getNotifiedMaxPoolSize());

                executor.setMaximumPoolSize(0);
                Assert.assertEquals(0, busyExecutor.getNotifiedMaxPoolSize());
                Thread.sleep(250);

                assertMaxTaskConcurrency(executor, 4);
                Assert.assertEquals(4, busyExecutor.getNotifiedMaxPoolSize());
            }
        }
        finally
        {
            busyExecutor.shutdown();
       }
    }

    static class LatchWaiter implements Runnable
    {
        CountDownLatch latch;
        long timeout;
        TimeUnit unit;

        public LatchWaiter(CountDownLatch latch, long timeout, TimeUnit unit)
        {
            this.latch = latch;
            this.timeout = timeout;
            this.unit = unit;
        }

        public void run()
        {
            latch.countDown();
            try
            {
                latch.await(timeout, unit); // block until all the latch waiters have run, now at desired concurrency
            }
            catch (InterruptedException e)
            {
                Assert.fail("interrupted: " + e);
            }
        }
    }

    static class BusyWork implements Runnable
    {
        private final Semaphore busyWorkers;

        public BusyWork(Semaphore busyWorkers)
        {
            this.busyWorkers = busyWorkers;
        }

        public void run()
        {
            busyWorkers.release();
        }
    }

    void assertMaxTaskConcurrency(LocalAwareExecutorService executor, int concurrency) throws InterruptedException
    {
        executor.setMaximumPoolSize(concurrency);

        CountDownLatch concurrencyGoal = new CountDownLatch(concurrency);
        for (int i = 0; i < concurrency; i++)
        {
            executor.execute(new LatchWaiter(concurrencyGoal, 5L, TimeUnit.SECONDS));
        }
        // Will return true if all of the LatchWaiters count down before the timeout
        Assert.assertTrue("Test tasks did not hit max concurrency goal", concurrencyGoal.await(3L, TimeUnit.SECONDS));
    }

    @Test
    public void testLocalStatePropagation() throws InterruptedException, TimeoutException
    {
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool");
        try
        {
            LocalAwareExecutorService executor = sharedPool.newExecutor(1, "TEST", "TEST");
            checkLocalStateIsPropagated(executor);
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testTerminationAfterInlineTaskReturnsLastWorkPermit() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed, so maybeExecuteImmediately runs on the calling thread
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(2, "TEST", "InlineTermination");
            CountDownLatch queuedTaskRan = new CountDownLatch(1);
            CountDownLatch started = new CountDownLatch(1);
            executor.execute(queuedTaskRan::countDown);
            Thread caller = new Thread(() -> executor.maybeExecuteImmediately(() -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
            }));
            caller.start();
            Assert.assertTrue(started.await(10, TimeUnit.SECONDS));
            executor.maybeSchedule();
            Assert.assertTrue(queuedTaskRan.await(10, TimeUnit.SECONDS));
            Util.spinAssertEquals(1, executor::getActiveTaskCount, 10);

            // the inline task holds the only work permit in use when shutdown() runs
            executor.shutdown();
            release.countDown();
            caller.join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        finally
        {
            release.countDown();
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testQueuedTaskRunsAfterInlineTaskAtShutdown() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed until the inline task ends
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(1, "TEST", "QueuedAfterInline");
            CountDownLatch queuedTaskRan = new CountDownLatch(1);
            CountDownLatch started = new CountDownLatch(1);
            executor.execute(queuedTaskRan::countDown);
            Thread caller = new Thread(() -> executor.maybeExecuteImmediately(() -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
            }));
            caller.start();
            Assert.assertTrue(started.await(10, TimeUnit.SECONDS));

            executor.shutdown();
            release.countDown();
            caller.join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertTrue(queuedTaskRan.await(10, TimeUnit.SECONDS));
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        finally
        {
            release.countDown();
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testShutdownRunsQueuedTaskBeforeTermination() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed, and after shutdown() no worker looks for it
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(1, "TEST", "QueuedAtShutdown");
            CountDownLatch queuedTaskRan = new CountDownLatch(1);
            executor.execute(queuedTaskRan::countDown);

            executor.shutdown();

            Assert.assertTrue(queuedTaskRan.await(10, TimeUnit.SECONDS));
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testNoTaskStartsAfterTermination() throws InterruptedException, TimeoutException
    {
        // without a spinning worker a task queued after termination stays unclaimed
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(1, "TEST", "AfterTermination");
            executor.shutdown();
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));

            AtomicBoolean ran = new AtomicBoolean();
            executor.execute(() -> ran.set(true));
            // with a task queued the inline call takes a work permit, and must give it back
            executor.maybeExecuteImmediately(() -> ran.set(true));
            // a spinning worker that read the executor list before shutdown() claims queued tasks this way
            Assert.assertFalse(executor.takeWorkPermit(true));
            Assert.assertFalse(ran.get());
            Assert.assertEquals(0, executor.getActiveTaskCount());
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testTerminationWaitsForSpinningWorkerClaimAtShutdown() throws InterruptedException, TimeoutException
    {
        claimDuringTerminationCheck(false);
    }

    @Test
    public void testTerminationWaitsForInlineClaimAtShutdown() throws InterruptedException, TimeoutException
    {
        claimDuringTerminationCheck(true);
    }

    // takes a work permit while shutdown() decides termination, after it has counted the active tasks
    private static void claimDuringTerminationCheck(boolean inline) throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        AtomicBoolean claim = new AtomicBoolean();
        AtomicReference<Thread> claimer = new AtomicReference<>();
        CountDownLatch inlineTaskRan = new CountDownLatch(1);
        SEPExecutor executor = new SEPExecutor(sharedPool, 1, i -> {}, "TEST", "ClaimAtShutdown")
        {
            @Override
            public int getPendingTaskCount()
            {
                if (claim.compareAndSet(true, false))
                {
                    Thread thread = new Thread(() -> {
                        if (inline)
                        {
                            maybeExecuteImmediately(inlineTaskRan::countDown);
                        }
                        // as a spinning worker that read the executor list before shutdown() does
                        else if (takeWorkPermit(true))
                        {
                            tasks.poll().run();
                            returnWorkPermit();
                            maybeSignalTermination();
                        }
                    });
                    claimer.set(thread);
                    thread.start();
                    // the claim takes its permit, then waits for the lock shutdown() holds
                    while (getActiveTaskCount() == 0)
                        Thread.yield();
                }
                return super.getPendingTaskCount();
            }
        };
        sharedPool.executors.add(executor);
        try
        {
            CountDownLatch queuedTaskRan = new CountDownLatch(1);
            executor.execute(queuedTaskRan::countDown);
            claim.set(true);
            executor.shutdown();
            claimer.get().join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertTrue(queuedTaskRan.await(10, TimeUnit.SECONDS));
            Assert.assertTrue(!inline || inlineTaskRan.await(10, TimeUnit.SECONDS));
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            Assert.assertEquals(0, executor.getPendingTaskCount());
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testShutdownDrainsQueueWithoutAWorkerPerTask() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued tasks stay unclaimed until shutdown()
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(4, "TEST", "DrainAtShutdown");
            Set<Thread> threads = ConcurrentHashMap.newKeySet();
            AtomicInteger ran = new AtomicInteger();
            for (int i = 0; i < 1000; i++)
                executor.execute(() -> {
                    threads.add(Thread.currentThread());
                    ran.incrementAndGet();
                });

            executor.shutdown();

            Assert.assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));
            Assert.assertEquals(1000, ran.get());
            Assert.assertTrue(threads.size() <= 4);
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testShutdownNowReturnsOrRunsEveryQueuedTask() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued tasks stay unclaimed
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        AtomicBoolean claim = new AtomicBoolean();
        AtomicReference<Thread> claimer = new AtomicReference<>();
        AtomicBoolean terminatedBeforeDrain = new AtomicBoolean();
        SEPExecutor executor = new SEPExecutor(sharedPool, 1, i -> {}, "TEST", "ShutdownNowClaim")
        {
            @Override
            TakeTaskPermitResult takeTaskPermit(boolean checkForWorkPermitOvercommit)
            {
                // shutdownNow() calls this to take the queue, after shutdown(), and must not have signalled termination
                if (claim.compareAndSet(true, false))
                {
                    terminatedBeforeDrain.set(isTerminated());
                    // as a spinning worker that read the executor list before shutdown() does
                    Thread thread = new Thread(() -> {
                        if (takeWorkPermit(true))
                        {
                            tasks.poll().run();
                            returnWorkPermit();
                            maybeSignalTermination();
                        }
                    });
                    claimer.set(thread);
                    thread.start();
                    // the claim either takes its permits and waits for the lock shutdownNow() holds, or is refused
                    while (thread.isAlive() && getPendingTaskCount() == 3)
                        Thread.yield();
                }
                return super.takeTaskPermit(checkForWorkPermitOvercommit);
            }
        };
        sharedPool.executors.add(executor);
        try
        {
            AtomicInteger ran = new AtomicInteger();
            for (int i = 0; i < 3; i++)
                executor.execute(ran::incrementAndGet);
            claim.set(true);
            List<Runnable> notRun = executor.shutdownNow();
            claimer.get().join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertFalse(terminatedBeforeDrain.get());
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            Assert.assertEquals(3, notRun.size() + ran.get());
            Assert.assertEquals(0, executor.getPendingTaskCount());
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testTerminationAfterInlineClaimRefusedByShutdownNow() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(2, "TEST", "InlineRefusedByShutdownNow");
            executor.execute(() -> {});
            // a permit held as by a running task keeps shutdown() from signalling termination
            Assert.assertTrue(executor.takeWorkPermit(false));
            executor.shutdown();

            AtomicBoolean ran = new AtomicBoolean();
            Thread caller;
            synchronized (executor)
            {
                // the inline claim takes the last work permit, then waits for this lock
                caller = new Thread(() -> executor.maybeExecuteImmediately(() -> ran.set(true)));
                caller.start();
                Util.spinAssertEquals(2, executor::getActiveTaskCount, 10);

                Assert.assertEquals(1, executor.shutdownNow().size());
                // the other permit is returned before the inline claim gives its permit back
                executor.returnWorkPermit();
                executor.maybeSignalTermination();
            }
            caller.join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            Assert.assertFalse(ran.get());
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testNoTaskStartsAfterShutdownNow() throws InterruptedException, TimeoutException
    {
        // without a spinning worker a queued task stays unclaimed until it is handed to a worker
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(2, "TEST", "AfterShutdownNow");
            CountDownLatch started = new CountDownLatch(1);
            executor.execute(() -> {
                started.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
            });
            Assert.assertTrue(executor.maybeSchedule());
            Assert.assertTrue(started.await(10, TimeUnit.SECONDS));

            // a task still running keeps the executor from terminating
            Assert.assertEquals(0, executor.shutdownNow().size());
            AtomicBoolean ran = new AtomicBoolean();
            executor.execute(() -> ran.set(true));
            executor.maybeExecuteImmediately(() -> ran.set(true));
            Assert.assertFalse(executor.takeWorkPermit(true));
            Assert.assertFalse(ran.get());

            release.countDown();
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            Assert.assertFalse(ran.get());
        }
        finally
        {
            release.countDown();
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testWorkerStoppedByPoolShutdownGivesBackItsPermits() throws InterruptedException, TimeoutException
    {
        // without a spinning worker the queued task stays unclaimed
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool")
        {
            @Override
            void maybeStartSpinningWorker()
            {
            }
        };
        try
        {
            SEPExecutor executor = (SEPExecutor) sharedPool.newExecutor(1, "TEST", "PoolShutdown");
            executor.execute(() -> {});
            // the worker handed the task sees the pool shutting down before it starts it
            sharedPool.shuttingDown = true;
            Assert.assertTrue(executor.maybeSchedule());
            Util.spinAssertEquals(0, executor::getActiveTaskCount, 10);
            Assert.assertEquals(1, executor.getPendingTaskCount());
        }
        finally
        {
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testTerminationAfterWorkerReturnsLastWorkPermit() throws InterruptedException, TimeoutException
    {
        SharedExecutorPool sharedPool = new SharedExecutorPool("TestPool");
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean hold = new AtomicBoolean(true);
        SEPExecutor executor = new SEPExecutor(sharedPool, 1, i -> {}, "TEST", "WorkerTermination")
        {
            @Override
            TakeTaskPermitResult takeTaskPermit(boolean checkForWorkPermitOvercommit)
            {
                // the worker calls this after its task, before it returns its work permit
                if (hold.compareAndSet(true, false))
                {
                    held.countDown();
                    Uninterruptibles.awaitUninterruptibly(release);
                }
                return super.takeTaskPermit(checkForWorkPermitOvercommit);
            }
        };
        sharedPool.executors.add(executor);
        try
        {
            executor.execute(() -> {});
            Assert.assertTrue(held.await(10, TimeUnit.SECONDS));

            executor.shutdown();
            release.countDown();

            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        finally
        {
            release.countDown();
            sharedPool.shutdownAndWait(1, TimeUnit.SECONDS);
        }
    }
}
