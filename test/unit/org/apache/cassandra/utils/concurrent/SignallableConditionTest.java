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

package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.utils.Clock;

import static org.assertj.core.api.Assertions.assertThat;

public class SignallableConditionTest
{
    @Test
    public void testRunsTaskOnce()
    {
        SignallableCondition condition = new SignallableCondition();
        AtomicInteger runs = new AtomicInteger();
        assertThat(condition.whenSignalled(runs::incrementAndGet)).isTrue();
        assertThat(runs).hasValue(0);

        condition.signalAll();
        condition.signalAll();
        condition.expire();
        assertThat(runs).hasValue(1);
        assertThat(condition.isExpired()).isFalse();
    }

    @Test
    public void testSignalledBeforeTaskIsGiven()
    {
        SignallableCondition condition = new SignallableCondition();
        condition.signalAll();
        AtomicInteger runs = new AtomicInteger();
        assertThat(condition.whenSignalled(runs::incrementAndGet)).isFalse();
        assertThat(runs).hasValue(0);
    }

    @Test
    public void testExpiredWaitTimesOut() throws Throwable
    {
        long deadline = Clock.Global.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        SignallableCondition signalled = new SignallableCondition();
        signalled.signalAll();
        signalled.expire();
        assertThat(signalled.awaitUntil(deadline)).isTrue();

        SignallableCondition expired = new SignallableCondition();
        expired.expire();
        expired.signalAll();
        assertThat(expired.awaitUntil(deadline)).isFalse();
    }

    @Test
    public void testRaces() throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            for (int i = 0; i < 1000; i++)
            {
                SignallableCondition condition = new SignallableCondition();
                AtomicInteger runs = new AtomicInteger();
                CyclicBarrier start = new CyclicBarrier(3);
                Future<?> signalling = executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    condition.signalAll();
                    return null;
                });
                Future<?> expiring = executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    condition.expire();
                    return null;
                });
                start.await(30, TimeUnit.SECONDS);
                boolean runsTask = condition.whenSignalled(runs::incrementAndGet);
                // once the condition has ended, it is so for a thread that can't wait as well
                if (!runsTask)
                    assertThat(condition.awaitUntil(Clock.Global.nanoTime())).isEqualTo(!condition.isExpired());
                signalling.get(30, TimeUnit.SECONDS);
                expiring.get(30, TimeUnit.SECONDS);
                assertThat(runs).hasValue(runsTask ? 1 : 0);
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
