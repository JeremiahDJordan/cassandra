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

package org.apache.cassandra.io.util;

import java.util.concurrent.TimeUnit;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

public class ThreadWaitsTest
{
    @Test
    public void testWaits()
    {
        Assume.assumeTrue(FBUtilities.isLinux);
        ThreadWaits waits = new ThreadWaits();
        for (int i = 0; i < 100; i++)
        {
            sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
            assertThat(waits.mayHaveWaited()).isTrue();
        }
    }

    @Test
    public void testWork()
    {
        Assume.assumeTrue(FBUtilities.isLinux);
        ThreadWaits waits = new ThreadWaits();
        int count = 0;
        for (int i = 0; i < 100; i++)
        {
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1);
            while (System.nanoTime() < end)
                Thread.onSpinWait();
            count += waits.mayHaveWaited() ? 1 : 0;
        }
        // the JVM stops all threads at times
        assertThat(count).isLessThan(20);
    }
}
