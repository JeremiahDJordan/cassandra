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

package org.apache.cassandra.service;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.LocalAwareExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class AsyncCompletionTest
{
    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testAgeOfQueuedCompletion() throws Throwable
    {
        SharedExecutorPool pool = new SharedExecutorPool("TestPool");
        CountDownLatch release = new CountDownLatch(1);
        try
        {
            LocalAwareExecutorPlus executor = pool.newExecutor(1, "TEST", "TEST");
            executor.execute(() -> Uninterruptibles.awaitUninterruptibly(release, 1, TimeUnit.MINUTES));

            CountDownLatch completed = new CountDownLatch(1);
            AtomicLong waited = new AtomicLong();
            AsyncCompletion.execute(executor, completed::countDown, RequestContext.capture(), new AsyncPromise<>(), waited::set);
            await().atMost(30, TimeUnit.SECONDS)
                   .until(() -> executor.oldestTaskQueueTime() > TimeUnit.MILLISECONDS.toNanos(50));

            release.countDown();
            assertThat(completed.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(waited.get()).isGreaterThan(TimeUnit.MILLISECONDS.toNanos(50));
        }
        finally
        {
            release.countDown();
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }
}
