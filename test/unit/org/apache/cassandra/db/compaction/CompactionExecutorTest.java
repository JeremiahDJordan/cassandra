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

package org.apache.cassandra.db.compaction;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.config.DatabaseDescriptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class CompactionExecutorTest
{
    static Throwable testTaskThrowable = null;
    private static Supplier<Boolean> canRaiseThreadPriority;
    private CompactionManager.CompactionExecutor executor;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        canRaiseThreadPriority = CompactionManager.CompactionExecutor.canRaiseThreadPriority;
    }

    @Before
    public void setup()
    {
        executor = newExecutor("test");
    }

    private static CompactionManager.CompactionExecutor newExecutor(String name)
    {
        return new CompactionManager.CompactionExecutor(new ExecutorFactory.Default(null, null, (thread, throwable) -> {
            if (throwable != null)
                testTaskThrowable = throwable;
        }), 1, name, Integer.MAX_VALUE);
    }

    @After
    public void destroy() throws Exception
    {
        shutdown(executor);
        ThreadGroup group = CompactionManager.CompactionExecutor.compactionThreadGroup;
        Thread[] threads = new Thread[group.activeCount() + 16];
        for (int i = 0, count = group.enumerate(threads, true); i < count; i++)
            threads[i].join(TimeUnit.MINUTES.toMillis(1));
        CompactionManager.CompactionExecutor.canRaiseThreadPriority = canRaiseThreadPriority;
        CompactionManager.CompactionExecutor.setLowThreadPriority(true);
    }

    private static void shutdown(CompactionManager.CompactionExecutor executor) throws Exception
    {
        executor.shutdown();
        Assert.assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));
    }

    @Test
    public void testThreadPriority() throws Exception
    {
        assertEquals("low", CompactionManager.CompactionExecutor.describeThreadPriority());
        assertEquals(Thread.MIN_PRIORITY, thread(executor).getPriority());
    }

    @Test
    public void testSetThreadPriority() throws Exception
    {
        CompactionManager.CompactionExecutor.canRaiseThreadPriority = () -> true;
        Thread thread = thread(executor);

        assertEquals("normal", CompactionManager.CompactionExecutor.setLowThreadPriority(false));
        assertEquals(Thread.NORM_PRIORITY, thread.getPriority());
        assertNewExecutorThreadPriority(Thread.NORM_PRIORITY);

        assertEquals("low", CompactionManager.CompactionExecutor.setLowThreadPriority(true));
        assertEquals(Thread.MIN_PRIORITY, thread.getPriority());
        assertNewExecutorThreadPriority(Thread.MIN_PRIORITY);
    }

    @Test
    public void testTaskTakesThreadGroupPriority() throws Exception
    {
        CompactionManager.CompactionExecutor.canRaiseThreadPriority = () -> true;
        CompactionManager.CompactionExecutor.setLowThreadPriority(false);
        Thread thread = thread(executor);
        thread.setPriority(Thread.MIN_PRIORITY);

        assertEquals(thread, thread(executor));
        assertEquals(Thread.NORM_PRIORITY, thread.getPriority());
    }

    @Test
    public void testRaiseThreadPriorityRefused() throws Exception
    {
        assertRaiseThreadPriorityLeavesRunningThread(false, "still");
    }

    @Test
    public void testRaiseThreadPriorityUnchecked() throws Exception
    {
        assertRaiseThreadPriorityLeavesRunningThread(null, "may still be");
    }

    private void assertRaiseThreadPriorityLeavesRunningThread(Boolean raised, String still) throws Exception
    {
        CompactionManager.CompactionExecutor.canRaiseThreadPriority = () -> raised;
        Thread thread = thread(executor);

        assertEquals("normal; 1 running compaction thread " + still + " at low priority until it exits",
                     CompactionManager.CompactionExecutor.setLowThreadPriority(false));
        assertEquals(Thread.NORM_PRIORITY, thread.getPriority());
        assertNewExecutorThreadPriority(Thread.NORM_PRIORITY);

        shutdown(executor);
        thread.join(TimeUnit.MINUTES.toMillis(1));
        assertEquals("normal", CompactionManager.CompactionExecutor.describeThreadPriority());
    }

    private static void assertNewExecutorThreadPriority(int priority) throws Exception
    {
        CompactionManager.CompactionExecutor newExecutor = newExecutor("testNewExecutor");
        Thread thread;
        try
        {
            thread = thread(newExecutor);
        }
        finally
        {
            shutdown(newExecutor);
        }
        thread.join(TimeUnit.MINUTES.toMillis(1));
        assertEquals(priority, thread.getPriority());
    }

    private static Thread thread(CompactionManager.CompactionExecutor executor) throws Exception
    {
        return executor.submitIfRunning(Thread::currentThread, "compactionExecutorTest").get();
    }

    @Test
    public void testFailedRunnable() throws Exception
    {
        testTaskThrowable = null;
        Future<?> tt = executor.submitIfRunning(
            () -> { assert false : "testFailedRunnable"; }
            , "compactionExecutorTest");

        while (!tt.isDone())
            Thread.sleep(10);
        assertNotNull(testTaskThrowable);
        assertEquals(testTaskThrowable.getMessage(), "testFailedRunnable");
    }

    @Test
    public void testFailedCallable() throws Exception
    {
        testTaskThrowable = null;
        Future<?> tt = executor.submitIfRunning(
            () -> { assert false : "testFailedCallable"; return 1; }
            , "compactionExecutorTest");

        while (!tt.isDone())
            Thread.sleep(10);
        assertNotNull(testTaskThrowable);
        assertEquals(testTaskThrowable.getMessage(), "testFailedCallable");
    }

    @Test
    public void testExceptionRunnable() throws Exception
    {
        testTaskThrowable = null;
        Future<?> tt = executor.submitIfRunning(
        () -> { throw new RuntimeException("testExceptionRunnable"); }
        , "compactionExecutorTest");

        while (!tt.isDone())
            Thread.sleep(10);
        assertNotNull(testTaskThrowable);
        assertEquals(testTaskThrowable.getMessage(), "testExceptionRunnable");
    }
}
