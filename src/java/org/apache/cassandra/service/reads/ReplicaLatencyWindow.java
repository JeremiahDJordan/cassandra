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
package org.apache.cassandra.service.reads;

import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;

import com.codahale.metrics.Snapshot;
import com.google.common.primitives.Ints;

import org.apache.cassandra.metrics.DecayingEstimatedHistogramReservoir;
import org.apache.cassandra.utils.EstimatedHistogram;

/**
 * For each of a table's reads, the response time in microseconds of the slowest replica it waited for, over the last
 * {@link #SLOTS} updates of the speculative retry threshold. A slow period leaves the window once it is that old, while
 * the coordinator read latency keeps it for minutes.
 */
public class ReplicaLatencyWindow
{
    public static final int SLOTS = 3;
    // updates that lower the percentile after a start: reads that started before the first one can finish after it
    public static final int STARTING_UPDATES = SLOTS + 1;
    // response times up to about six hours
    private static final int BUCKETS = DecayingEstimatedHistogramReservoir.LOW_BUCKET_COUNT;
    // for tables that have no response times yet
    public static final Snapshot EMPTY = new WindowSnapshot(new EstimatedHistogram(BUCKETS), 0);

    // two stripes, as the coordinator latency histograms have, so concurrent reads rarely update the same counter
    private final EstimatedHistogram[] stripes = { new EstimatedHistogram(BUCKETS), new EstimatedHistogram(BUCKETS) };
    private final long[] offsets = stripes[0].getBucketOffsets();
    private final long maxValue = stripes[0].getLargestBucketOffset();
    private final long[][] slots = new long[SLOTS][];
    private int nextSlot;
    private volatile EstimatedHistogram histogram = new EstimatedHistogram(BUCKETS);

    public void update(long micros)
    {
        stripes[(int) (Thread.currentThread().getId() & 1)].add(Math.min(micros, maxValue));
    }

    /**
     * Moves the response times recorded since the last call into the window, and drops the oldest ones.
     */
    public synchronized void rotate()
    {
        long[] slot = stripes[0].getBuckets(true);
        long[] other = stripes[1].getBuckets(true);
        for (int i = 0; i < slot.length; i++)
            slot[i] += other[i];
        slots[nextSlot] = slot;
        nextSlot = (nextSlot + 1) % SLOTS;

        long[] window = new long[slot.length];
        for (long[] s : slots)
        {
            if (s == null)
                continue;
            for (int i = 0; i < window.length; i++)
                window[i] += s[i];
        }
        histogram = new EstimatedHistogram(offsets, window);
    }

    /**
     * @param quantileReduction how much lower than asked each quantile of the snapshot is taken, down to half of it
     * @return the window as of the last {@link #rotate()}
     */
    public Snapshot snapshot(double quantileReduction)
    {
        return new WindowSnapshot(histogram, quantileReduction);
    }

    private static class WindowSnapshot extends Snapshot
    {
        private final EstimatedHistogram histogram;
        private final double quantileReduction;

        WindowSnapshot(EstimatedHistogram histogram, double quantileReduction)
        {
            this.histogram = histogram;
            this.quantileReduction = quantileReduction;
        }

        @Override
        public double getValue(double quantile)
        {
            // never below half the quantile, and at least the first recorded response time
            double reduced = Math.max(quantile / 2, quantile - quantileReduction);
            return histogram.percentile(Math.max(Double.MIN_NORMAL, reduced));
        }

        @Override
        public long[] getValues()
        {
            return histogram.getBuckets(false);
        }

        @Override
        public int size()
        {
            return Ints.saturatedCast(histogram.count());
        }

        @Override
        public long getMax()
        {
            return histogram.max();
        }

        @Override
        public double getMean()
        {
            return histogram.count() == 0 ? 0 : histogram.rawMean();
        }

        @Override
        public long getMin()
        {
            return histogram.min();
        }

        @Override
        public double getStdDev()
        {
            long count = histogram.count();
            if (count <= 1)
                return 0;
            double mean = histogram.rawMean();
            long[] offsets = histogram.getBucketOffsets();
            long[] counts = histogram.getBuckets(false);
            double sum = 0;
            for (int i = 0; i < offsets.length; i++)
                sum += counts[i] * Math.pow(offsets[i] - mean, 2);
            return Math.sqrt(sum / (count - 1));
        }

        @Override
        public void dump(OutputStream output)
        {
            try (PrintWriter out = new PrintWriter(new OutputStreamWriter(output, StandardCharsets.UTF_8)))
            {
                for (long count : histogram.getBuckets(false))
                    out.println(count);
            }
        }
    }
}
