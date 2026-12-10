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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Counts the single-partition read requests this coordinator has sent to each replica and not yet heard back from.
 * With read_replica_load_balancing_enabled, a read's replicas keep the snitch's order, except that a replica moves ahead
 * of one that is as close as it by the configured snitch (the same rack, or the same datacenter, and never the local
 * node) when it has fewer requests in flight by more than the dynamic snitch's badness threshold:
 * {@code (fewer + 1) * (1 + badness) < (more + 1)}. A replica that is paused or slower than the others gathers requests
 * in flight, so reads move to the others within a few requests, and come back once its requests are answered.
 */
public class ReplicaLoad
{
    public static final ReplicaLoad instance = new ReplicaLoad();

    private final ConcurrentHashMap<InetAddressAndPort, AtomicLong> outstanding = new ConcurrentHashMap<>();

    void sent(InetAddressAndPort to)
    {
        outstanding.computeIfAbsent(to, k -> new AtomicLong()).incrementAndGet();
    }

    void finished(InetAddressAndPort to)
    {
        outstanding.get(to).decrementAndGet();
    }

    long outstanding(InetAddressAndPort to)
    {
        AtomicLong count = outstanding.get(to);
        return count == null ? 0 : count.get();
    }

    public Map<String, Long> outstandingByReplica()
    {
        Map<String, Long> result = new HashMap<>();
        outstanding.forEach((endpoint, count) -> result.put(endpoint.toString(true), count.get()));
        return result;
    }

    /**
     * @return the replicas of a single-partition read in the order to contact them, from the snitch's order
     */
    public EndpointsForToken sorted(EndpointsForToken replicas)
    {
        if (replicas.size() < 2)
            return replicas;
        double badness = DatabaseDescriptor.getDynamicBadnessThreshold();
        long[] counts = new long[replicas.size()];
        for (int i = 0; i < counts.length; i++)
            counts[i] = outstanding(replicas.get(i).endpoint());
        // most often no replica has fewer requests in flight than one before it by the margin
        long fewest = Long.MAX_VALUE;
        boolean mayMove = false;
        for (int i = counts.length - 2; i >= 0 && !mayMove; i--)
        {
            fewest = Math.min(fewest, counts[i + 1]);
            mayMove = movesAhead(fewest, counts[i], badness);
        }
        if (!mayMove)
            return replicas;

        List<Replica> order = new ArrayList<>(replicas.size());
        replicas.forEach(order::add);
        if (!reorder(order, counts, proximity(), badness))
            return replicas;
        ReadCoordinationMetrics.replicaLoadReordered.inc();
        return EndpointsForToken.copyOf(replicas.token(), order);
    }

    /**
     * @return the replica a speculative retry goes to: {@code first}, the first eligible uncontacted one in plan order,
     * or one of {@code others} as close as it with fewer requests in flight by the margin
     */
    public Replica backupTarget(Replica first, Iterable<Replica> others)
    {
        return backupTarget(first, others, proximity(), DatabaseDescriptor.getDynamicBadnessThreshold());
    }

    @VisibleForTesting
    Replica backupTarget(Replica first, Iterable<Replica> others, Comparator<Replica> proximity, double badness)
    {
        long firstCount = outstanding(first.endpoint());
        Replica target = first;
        long targetCount = firstCount;
        for (Replica other : others)
        {
            long count = outstanding(other.endpoint());
            if (count < targetCount && movesAhead(count, firstCount, badness) && proximity.compare(first, other) == 0)
            {
                target = other;
                targetCount = count;
            }
        }
        return target;
    }

    /**
     * Moves ahead of the replica at each position the one with the fewest requests in flight among those as close as it
     * that follow it directly, if it has fewer by the margin, keeping the others in their order.
     *
     * @return whether the order changed
     */
    @VisibleForTesting
    boolean reorder(List<Replica> order, Comparator<Replica> proximity, double badness)
    {
        long[] counts = new long[order.size()];
        for (int i = 0; i < counts.length; i++)
            counts[i] = outstanding(order.get(i).endpoint());
        return reorder(order, counts, proximity, badness);
    }

    private static boolean reorder(List<Replica> order, long[] counts, Comparator<Replica> proximity, double badness)
    {
        boolean changed = false;
        for (int i = 0; i < counts.length - 1; i++)
        {
            long fewest = Long.MAX_VALUE;
            for (int j = i + 1; j < counts.length; j++)
                fewest = Math.min(fewest, counts[j]);
            if (!movesAhead(fewest, counts[i], badness))
                continue;

            int best = i;
            for (int j = i + 1; j < counts.length && proximity.compare(order.get(i), order.get(j)) == 0; j++)
            {
                if (counts[j] < counts[best])
                    best = j;
            }
            if (best == i || !movesAhead(counts[best], counts[i], badness))
                continue;

            Replica replica = order.remove(best);
            order.add(i, replica);
            long count = counts[best];
            System.arraycopy(counts, i, counts, i + 1, best - i);
            counts[i] = count;
            changed = true;
        }
        return changed;
    }

    private static boolean movesAhead(long fewer, long more, double badness)
    {
        return (fewer + 1) * (1 + badness) < more + 1;
    }

    private static Comparator<Replica> proximity()
    {
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        IEndpointSnitch configured = snitch instanceof DynamicEndpointSnitch ? ((DynamicEndpointSnitch) snitch).subsnitch : snitch;
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        return (r1, r2) -> configured.compareEndpoints(self, r1, r2);
    }
}
