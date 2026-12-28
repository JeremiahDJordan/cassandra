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

package org.apache.cassandra.service.reads.range;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;

/**
 * A range command iterator that executes requests by endpoints and then merges responses in token order. It's designed to
 * reduce the number of range requests when scanning the whole token ring (eg. rows per range is low) for all range
 * reads that don't use digests and also to reduce the amount of disk-access for storage-attached indexes, as they will
 * be able to read index content for all required ranges at once.
 *
 * <ul>
 *     <li> With the non-grouping range command iterator, scanning the entire ring requires "num_of_nodes * num_of_tokens * consistency"
 *     range requests (assuming no ranges are merged by {@link ReplicaPlanMerger}) to their respective replicas.
 *
 *     <li> With the endpoint grouping range command iterator, scanning the entire ring only requires at most "num_of_nodes" multi-range
 *     requests to their respective replicas. So coordinator will cache up to "num_of_nodes" responses.
 * </ul>
 *
 * Nodes on a messaging version that doesn't support them (see {@link MessagingService#supportsMultiRangeRead}), such as
 * Apache Cassandra nodes, don't know the multi-range requests, so a batch of ranges that has such a replica is queried as
 * {@link NonGroupingRangeCommandIterator} does.
 */
public class EndpointGroupingRangeCommandIterator extends NonGroupingRangeCommandIterator
{
    EndpointGroupingRangeCommandIterator(CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                         PartitionRangeReadCommand command,
                                         ReadCoordinator readCoordinator,
                                         int concurrencyFactor,
                                         int maxConcurrencyFactor,
                                         int totalRangeCount,
                                         Dispatcher.RequestTime requestTime,
                                         QueryInfoTracker.ReadTracker readTracker)
    {
        super(replicaPlans, command, readCoordinator, concurrencyFactor, maxConcurrencyFactor, totalRangeCount, requestTime, readTracker);
    }

    @Override
    protected PartitionIterator sendNextRequests()
    {
        // the plans of one batch, as both EndpointGroupingCoordinator and sendNextRangeRequests take them
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        Set<InetAddressAndPort> endpoints = new HashSet<>();
        for (int vnodeRanges = 0; vnodeRanges < concurrencyFactor() && replicaPlans.hasNext(); )
        {
            ReplicaPlan.ForRangeRead plan = replicaPlans.next();
            plans.add(plan);
            vnodeRanges += plan.vnodeCount();
            for (Replica replica : plan.contacts())
                endpoints.add(replica.endpoint());
        }

        boolean grouping = true;
        for (InetAddressAndPort endpoint : endpoints)
            grouping = grouping && canSendMultiRangeRead(endpoint);

        if (!grouping)
        {
            Tracing.trace("Not grouping range requests by endpoint, as a replica may be on a messaging version without multi-range reads");
            // these plans have been taken from replicaPlans, so all of them have to be sent
            Iterator<ReplicaPlan.ForRangeRead> remaining = plans.iterator();
            PartitionIterator partitions = sendNextRangeRequests(remaining, Integer.MAX_VALUE);
            assert !remaining.hasNext() : "Ranges were left out of a range read";
            return partitions;
        }

        counter = command.createUnlimitedCounter(true);

        // the read repairs of the ranges read again with single-range requests
        List<ReadRepair<?, ?>> readRepairs = new ArrayList<>();
        EndpointGroupingCoordinator coordinator = new EndpointGroupingCoordinator(command,
                                                                                  readCoordinator,
                                                                                  counter,
                                                                                  plans.iterator(),
                                                                                  concurrencyFactor(),
                                                                                  requestTime,
                                                                                  readTracker,
                                                                                  (replicaPlan, isFirst, groupedResponse) -> singleRangeQuery(replicaPlan, isFirst, groupedResponse, readRepairs));
        PartitionIterator partitions = coordinator.execute();

        rangesQueried += coordinator.vnodeRanges();
        batchesRequested++;
        Tracing.trace("Submitted concurrent grouped range read requests to {} endpoints", coordinator.endpoints());
        return PartitionIterators.doOnClose(partitions, () -> {
            readRepairs.forEach(ReadRepair::maybeSendAdditionalWrites);
            readRepairs.forEach(ReadRepair::awaitWrites);
        });
    }

    /**
     * Returns the multi-range read response of the range first, and reads the range with single-range requests on a
     * retry after a misrouted read, as {@link NonGroupingRangeCommandIterator} does.
     */
    private PartitionIterator singleRangeQuery(ReplicaPlan.ForRangeRead replicaPlan,
                                               boolean isFirst,
                                               PartitionIterator groupedResponse,
                                               List<ReadRepair<?, ?>> readRepairs)
    {
        boolean[] grouped = { true };
        return retryingPartitionIterator(metadata -> {
            if (grouped[0])
            {
                grouped[0] = false;
                return groupedResponse;
            }
            return query(metadata, replicaPlan, readCoordinator, readRepairs, isFirst);
        }, replicaPlan.consistencyLevel());
    }

    /**
     * Whether the given node can be sent a multi-range read: this node and the given one are on versions that support
     * it, as is every messaging connection to it. A node whose version isn't known yet may be on another version.
     */
    @VisibleForTesting
    static boolean canSendMultiRangeRead(InetAddressAndPort endpoint)
    {
        if (!MessagingService.supportsMultiRangeRead(MessagingService.current_version))
            return false;

        return endpoint.equals(FBUtilities.getBroadcastAddressAndPort())
               || DataStaxFeatureSupport.supports(endpoint, MessagingService::supportsMultiRangeRead, true);
    }
}
