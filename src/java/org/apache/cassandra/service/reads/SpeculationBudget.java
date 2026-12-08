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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Limits the speculative retries this coordinator has in flight, until their replica answers or fails, to
 * speculative_retry_budget_percent of its single-partition reads in flight, but allows at least one per available
 * processor. Without a limit, replicas that slow down under load get speculative retries for many reads at once, which
 * adds to that load. A read counts as in flight from when it sends its requests until it has waited for their
 * responses, so the partitions of a multi-partition read count until the coordinator gets to each of them.
 */
public class SpeculationBudget
{
    public static final SpeculationBudget instance = new SpeculationBudget(FBUtilities.getAvailableProcessors());

    private final int minInFlight;
    private final LongAdder readsInFlight = new LongAdder();
    // guarded by this, as are the counts by replica: speculative retries are a small share of reads
    private long speculationsInFlight;
    // the speculative retries in flight by the one replica each read waited for when it sent it
    private final Map<InetAddressAndPort, long[]> inFlightAround = new HashMap<>();

    @VisibleForTesting
    SpeculationBudget(int minInFlight)
    {
        this.minInFlight = minInFlight;
    }

    public void readStarted()
    {
        readsInFlight.increment();
    }

    public void readFinished()
    {
        readsInFlight.decrement();
    }

    /**
     * A speculative retry of a read that waits for one replica only is also allowed above the limit while more than
     * three quarters of the speculative retries in flight wait for that same replica: it is slow, and the speculative
     * retries take its place rather than add load. Replicas that are slow alike share the speculative retries, and stay
     * within the limit.
     *
     * @param around the one replica the read waits for, if there is one
     * @return whether a speculative retry may be sent; if it may, {@link #release(InetAddressAndPort)} must be called
     * with the same replica once it is answered or fails
     */
    public boolean tryAcquire(@Nullable InetAddressAndPort around)
    {
        boolean overLimit;
        synchronized (this)
        {
            long limit = Math.max(minInFlight, (long) (readsInFlight.sum() * DatabaseDescriptor.getSpeculativeRetryBudgetPercent() / 100));
            long[] aroundInFlight = around == null ? null : inFlightAround.computeIfAbsent(around, k -> new long[1]);
            overLimit = speculationsInFlight >= limit;
            if (overLimit && (aroundInFlight == null || aroundInFlight[0] * 4 <= speculationsInFlight * 3))
                return false;
            speculationsInFlight++;
            if (aroundInFlight != null)
                aroundInFlight[0]++;
        }
        if (overLimit)
            ReadCoordinationMetrics.speculativeRetriesAroundSlowReplica.inc();
        return true;
    }

    public synchronized void release(@Nullable InetAddressAndPort around)
    {
        speculationsInFlight--;
        if (around != null)
            inFlightAround.get(around)[0]--;
    }
}
