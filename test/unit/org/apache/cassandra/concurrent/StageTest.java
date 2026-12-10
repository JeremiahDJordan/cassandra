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

package org.apache.cassandra.concurrent;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_TASK_EXECUTION_CALLBACK_CLASS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StageTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testMaybeExecuteImmediatelyUsesExecutorMaybeExecuteImmediately()
    {
        assertFalse(CUSTOM_TASK_EXECUTION_CALLBACK_CLASS.isPresent());
        ExecutorPlus executor = Stage.READ.executor();
        AtomicBoolean ranImmediately = new AtomicBoolean();
        Stage.READ.unsafeSetExecutor(new ForwardingExecutorPlus(executor)
        {
            @Override
            public void maybeExecuteImmediately(Runnable task)
            {
                ranImmediately.set(true);
                task.run();
            }
        });
        try
        {
            Stage.READ.maybeExecuteImmediately(() -> {});
            assertTrue(ranImmediately.get());
        }
        finally
        {
            Stage.READ.unsafeSetExecutor(executor);
        }
    }

    @Test
    public void testMaybeExecuteImmediatelyRunsOnCallingThread()
    {
        assertFalse(CUSTOM_TASK_EXECUTION_CALLBACK_CLASS.isPresent());
        AtomicReference<Thread> ranOn = new AtomicReference<>();
        Stage.READ.maybeExecuteImmediately(() -> ranOn.set(Thread.currentThread()));
        assertEquals(Thread.currentThread(), ranOn.get());
    }
}
