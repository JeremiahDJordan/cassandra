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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import com.codahale.metrics.Clock;
import com.codahale.metrics.EWMA;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MovingAverages;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The one, five and fifteen minute rates of a timer, computed as {@link com.codahale.metrics.ExponentialMovingAverages}
 * does, but with one counter for all three averages instead of one each.
 */
class TimerMovingAverages implements MovingAverages
{
    private static final long TICK_INTERVAL = TimeUnit.SECONDS.toNanos(5);
    /**
     * When this many ticks are due at once, the averages are reset instead, as the library does. It is the number of
     * ticks after which the fifteen minute rate of the largest count falls below 1.0E-4.
     */
    private static final int MAX_TICKS;
    static
    {
        EWMA m15 = EWMA.fifteenMinuteEWMA();
        m15.update(Long.MAX_VALUE);
        int ticks = 1;
        do
        {
            m15.tick();
            ++ticks;
        }
        while (m15.getRate(TimeUnit.SECONDS) > 1.0E-4);
        MAX_TICKS = ticks;
    }

    /** The approximate clock, which timers check the ticks of their rates against. */
    private static final Clock APPROXIMATE_CLOCK = new Clock()
    {
        @Override
        public long getTick()
        {
            return approxTime.now();
        }
    };

    private final EWMA m1Rate = EWMA.oneMinuteEWMA();
    private final EWMA m5Rate = EWMA.fiveMinuteEWMA();
    private final EWMA m15Rate = EWMA.fifteenMinuteEWMA();
    private final LongAdder uncounted = new LongAdder();
    private final Clock clock;
    private final AtomicLong lastTick;

    TimerMovingAverages(Clock clock)
    {
        this.clock = clock;
        this.lastTick = new AtomicLong(clock.getTick());
    }

    /** A meter for a timer, with these moving averages ticking with the approximate clock. */
    static Meter meter()
    {
        return new Meter(new TimerMovingAverages(APPROXIMATE_CLOCK), Clock.defaultClock());
    }

    @Override
    public void update(long n)
    {
        uncounted.add(n);
    }

    @Override
    public void tickIfNecessary()
    {
        long oldTick = lastTick.get();
        long newTick = clock.getTick();
        long age = newTick - oldTick;
        if (age > TICK_INTERVAL)
        {
            long newIntervalStartTick = newTick - age % TICK_INTERVAL;
            if (lastTick.compareAndSet(oldTick, newIntervalStartTick))
            {
                long requiredTicks = age / TICK_INTERVAL;
                if (requiredTicks >= MAX_TICKS)
                {
                    uncounted.reset();
                    m1Rate.reset();
                    m5Rate.reset();
                    m15Rate.reset();
                    return;
                }

                long count = uncounted.sumThenReset();
                m1Rate.update(count);
                m5Rate.update(count);
                m15Rate.update(count);
                for (long i = 0; i < requiredTicks; ++i)
                {
                    m1Rate.tick();
                    m5Rate.tick();
                    m15Rate.tick();
                }
            }
        }
    }

    @Override
    public double getM1Rate()
    {
        return m1Rate.getRate(TimeUnit.SECONDS);
    }

    @Override
    public double getM5Rate()
    {
        return m5Rate.getRate(TimeUnit.SECONDS);
    }

    @Override
    public double getM15Rate()
    {
        return m15Rate.getRate(TimeUnit.SECONDS);
    }
}
