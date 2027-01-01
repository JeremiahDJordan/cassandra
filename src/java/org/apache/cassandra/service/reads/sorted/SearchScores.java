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
package org.apache.cassandra.service.reads.sorted;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.ToDoubleFunction;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.Clock;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The time a node takes to answer compared with the other nodes asked the same question.
 */
public final class SearchScores
{
    @VisibleForTesting
    public static volatile SearchScores instance = new SearchScores(Clock.Global::nanoTime);
    private static final double MAX = 10;
    /** Answers in less time than this are equally good. */
    private static final long MIN_NANOS = MILLISECONDS.toNanos(1);
    private static final long HALF_LIFE = SECONDS.toNanos(10);
    private static final long RETRY_INTERVAL = MILLISECONDS.toNanos(4 * RankedReads.MAX_WAIT_MILLIS);

    private static final class Score
    {
        final double value;
        final long time;
        /** Only one choice sees the lower score until the node answers or the interval ends. */
        @Nullable
        final AtomicLong lastChoice;

        Score(double value, long time, boolean failed)
        {
            this.value = value;
            this.time = time;
            lastChoice = failed ? new AtomicLong(time - RETRY_INTERVAL) : null;
        }

        double at(long now)
        {
            return 1 + (value - 1) * Math.pow(0.5, (double) (now - time) / HALF_LIFE);
        }
    }

    private final Map<InetAddressAndPort, Score> scores = new ConcurrentHashMap<>();
    private final LongSupplier clock;

    SearchScores(LongSupplier clock)
    {
        this.clock = clock;
    }

    public double of(InetAddressAndPort node)
    {
        Score score = scores.get(node);
        if (score == null)
            return 1;
        long now = clock.getAsLong();
        if (score.lastChoice == null)
            return score.at(now);
        long last = score.lastChoice.get();
        return now - last >= RETRY_INTERVAL && score.lastChoice.compareAndSet(last, now) ? score.at(now) : MAX;
    }

    /**
     * Keeps the given order among those close enough to the best.
     */
    public static <T> Comparator<T> byScore(Iterable<T> choices, ToDoubleFunction<T> score)
    {
        double best = Double.MAX_VALUE;
        for (T choice : choices)
            best = Math.min(best, score.applyAsDouble(choice));
        double limit = best * (1 + DatabaseDescriptor.getDynamicBadnessThreshold());
        return Comparator.comparingDouble(choice -> Math.max(limit, score.applyAsDouble(choice)));
    }

    /**
     * @return whether the answer can be that to a request from before the failure, which doesn't say that the node is well again
     */
    private static boolean isFailed(@Nullable Score score, long now)
    {
        return score != null && score.lastChoice != null && score.at(now) > MAX / 2;
    }

    public void onFailure(InetAddressAndPort node)
    {
        scores.put(node, new Score(MAX, clock.getAsLong(), true));
    }

    /**
     * A node that is faster than the others doesn't make them slow, as the coordinator itself often is.
     */
    public void record(Map<InetAddressAndPort, Long> times)
    {
        if (times.size() < 2)
        {
            for (InetAddressAndPort node : times.keySet())
                scores.computeIfPresent(node, (key, score) -> new Score(score.value, score.time, isFailed(score, clock.getAsLong())));
            return;
        }
        long[] sorted = new long[times.size()];
        int i = 0;
        for (long time : times.values())
            sorted[i++] = time;
        Arrays.sort(sorted);
        double median = Math.max(MIN_NANOS, sorted[(sorted.length - 1) / 2]);
        times.forEach((node, time) -> scores.compute(node, (key, score) -> {
            long now = clock.getAsLong();
            double previous = score == null ? 1 : score.at(now);
            return new Score(previous + 0.1 * (Math.max(1, Math.min(MAX, time / median)) - previous), now, isFailed(score, now));
        }));
    }
}
