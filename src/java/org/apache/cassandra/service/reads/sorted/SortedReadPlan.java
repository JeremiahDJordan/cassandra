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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;

/**
 * Which replicas a page of a sorted read asks, and which can take their place. There can be tens of thousands of token
 * ranges, so those with the same replicas share their lists.
 */
public final class SortedReadPlan
{
    /**
     * The nodes that can read a token range.
     */
    public static final class Replicas
    {
        /** Those that are asked first, and then the spare ones in the order in which they are taken. */
        public final List<Replica> candidates;
        public final int contacts;

        public Replicas(List<Replica> candidates, int contacts)
        {
            this.candidates = candidates;
            this.contacts = contacts;
        }
    }

    /**
     * A token range, or a partition that the query names.
     */
    public static final class Range
    {
        public final AbstractBounds<PartitionPosition> bounds;
        public final Replicas replicas;

        public Range(AbstractBounds<PartitionPosition> bounds, Replicas replicas)
        {
            this.bounds = bounds;
            this.replicas = replicas;
        }
    }

    final Keyspace keyspace;
    final AbstractReplicationStrategy replicationStrategy;
    /** That of the ring before the replicas were chosen. */
    final long ringVersion;
    /** In the order of the ring. */
    public final List<Range> ranges;
    /** All that can be asked. */
    final Set<InetAddressAndPort> candidates;

    public SortedReadPlan(Keyspace keyspace, AbstractReplicationStrategy replicationStrategy, long ringVersion, List<Range> ranges, Set<InetAddressAndPort> candidates)
    {
        this.keyspace = keyspace;
        this.replicationStrategy = replicationStrategy;
        this.ringVersion = ringVersion;
        this.ranges = ranges;
        this.candidates = candidates;
    }

    /**
     * @param plans in the order of the ring, each with a token range or a named partition
     * @param order in which the replicas are asked, {@code null} for that of the plans
     */
    public static SortedReadPlan of(List<ReplicaPlan.ForRangeRead> plans, @Nullable Comparator<Replica> order, long ringVersion)
    {
        List<Range> ranges = new ArrayList<>(plans.size());
        Set<InetAddressAndPort> all = new LinkedHashSet<>();
        for (ReplicaPlan.ForRangeRead plan : plans)
        {
            List<Replica> candidates = new ArrayList<>(plan.readCandidates().size());
            for (Replica replica : plan.contacts())
                candidates.add(replica);
            for (Replica replica : plan.readCandidates())
            {
                all.add(replica.endpoint());
                if (!plan.contacts().contains(replica))
                    candidates.add(replica);
            }
            if (order != null)
                candidates.sort(order);
            ranges.add(new Range(plan.range(), new Replicas(candidates, plan.contacts().size())));
        }
        ReplicaPlan.ForRangeRead first = plans.get(0);
        return new SortedReadPlan(first.keyspace(), first.replicationStrategy(), ringVersion, ranges, all);
    }
}
