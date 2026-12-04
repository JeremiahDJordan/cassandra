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

package org.apache.cassandra.metrics;

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.codahale.metrics.Clock;
import com.codahale.metrics.ExponentialMovingAverages;
import com.codahale.metrics.MovingAverages;

import static org.junit.Assert.assertEquals;

public class TimerMovingAveragesTest
{
    private static class ManualClock extends Clock
    {
        long tick;

        @Override
        public long getTick()
        {
            return tick;
        }
    }

    @Test
    public void testSameRatesAsExponentialMovingAverages()
    {
        ManualClock clock = new ManualClock();
        MovingAverages expected = new ExponentialMovingAverages(clock);
        MovingAverages actual = new TimerMovingAverages(clock);

        // Within an interval, one and several intervals later, and after an idle time that resets the averages.
        long[] steps = { TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(5) + 1, TimeUnit.SECONDS.toNanos(7),
                         TimeUnit.MINUTES.toNanos(3), TimeUnit.HOURS.toNanos(20), TimeUnit.SECONDS.toNanos(6) };
        for (int i = 0; i < 60; ++i)
        {
            clock.tick += steps[i % steps.length];
            for (int j = 0; j < i % 7; ++j)
            {
                expected.tickIfNecessary();
                expected.update(i);
                actual.tickIfNecessary();
                actual.update(i);
            }
            expected.tickIfNecessary();
            actual.tickIfNecessary();
            assertEquals(expected.getM1Rate(), actual.getM1Rate(), 0);
            assertEquals(expected.getM5Rate(), actual.getM5Rate(), 0);
            assertEquals(expected.getM15Rate(), actual.getM15Rate(), 0);
        }
    }
}
