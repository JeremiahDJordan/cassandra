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
import java.util.Iterator;
import java.util.List;
import java.util.function.Function;

import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.CloseableIterator;

public class NonGroupingRangeCommandIterator extends RangeCommandIterator
{
    NonGroupingRangeCommandIterator(CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                    PartitionRangeReadCommand command,
                                    ReadCoordinator readCoordinator,
                                    int concurrencyFactor,
                                    int maxConcurrencyFactor,
                                    int totalRangeCount,
                                    final Dispatcher.RequestTime requestTime,
                                    QueryInfoTracker.ReadTracker readTracker)
    {
        super(replicaPlans, command, readCoordinator, concurrencyFactor, maxConcurrencyFactor, totalRangeCount, requestTime, readTracker);
    }

    protected PartitionIterator sendNextRequests()
    {
        return sendNextRangeRequests(replicaPlans, maxConcurrentRequests(ClusterMetadata.current()));
    }

    /**
     * Sends the requests for the next ranges of the given replica plans, as many as the concurrency factor and the given
     * limit allow, with one request per range and replica.
     */
    PartitionIterator sendNextRangeRequests(Iterator<ReplicaPlan.ForRangeRead> plans, int maxConcurrentRequests)
    {
        List<PartitionIterator> concurrentQueries = new ArrayList<>(Math.min(concurrencyFactor, maxConcurrentRequests));
        List<ReadRepair<?, ?>> readRepairs = new ArrayList<>(Math.min(concurrencyFactor, maxConcurrentRequests));

        ClusterMetadata cm = ClusterMetadata.current();
        try
        {
            for (int i = 0; i < concurrencyFactor() && plans.hasNext() && concurrentQueries.size() < maxConcurrentRequests; )
            {
                ReplicaPlan.ForRangeRead replicaPlan = plans.next();
                readTracker.onReplicaPlan(replicaPlan);

                boolean isFirst = i == 0;
                PartitionIterator response;
                // Only add the retry wrapper to reroute for the top level coordinator execution
                // not Accord's interop execution
                if (readCoordinator.isEventuallyConsistent())
                {
                    Function<ClusterMetadata, PartitionIterator> querySupplier = clusterMetadata -> query(clusterMetadata, replicaPlan, readCoordinator, readRepairs, isFirst);
                    response = retryingPartitionIterator(querySupplier, replicaPlan.consistencyLevel());
                }
                else
                {
                    response = query(cm, replicaPlan, readCoordinator, readRepairs, isFirst);
                }
                concurrentQueries.add(response);
                // due to RangeMerger, coordinator may fetch more ranges than required by concurrency factor.
                rangesQueried += replicaPlan.vnodeCount();
                i += replicaPlan.vnodeCount();
            }
            batchesRequested++;
        }
        catch (Throwable t)
        {
            for (PartitionIterator response : concurrentQueries)
                response.close();
            throw t;
        }

        Tracing.trace("Submitted {} concurrent range requests", concurrentQueries.size());
        // We want to count the results for the sake of updating the concurrency factor (see updateConcurrencyFactor)
        // but we don't want to enforce any particular limit at this point (this could break code than rely on
        // postReconciliationProcessing), hence the unlimited counter that uses DataLimits.NONE.
        counter = command.createUnlimitedCounter(true);
        return counter.applyTo(StorageProxy.concatAndBlockOnRepair(concurrentQueries, readRepairs));
    }
}
