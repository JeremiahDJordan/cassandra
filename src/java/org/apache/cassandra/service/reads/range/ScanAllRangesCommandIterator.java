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

import java.util.Map;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;

import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.CloseableIterator;

/**
 * A custom {@link RangeCommandIterator} that queries all replicas required by consistency level at once with data range
 * specify in {@link PartitionRangeReadCommand}.
 *
 * This is to speed up {@link Index.QueryPlan#isTopK()} queries that needs to find global top-k rows in the cluster, because
 * existing {@link RangeCommandIterator} has to execute a top-k search per vnode range which is wasting resources.
 */
public class ScanAllRangesCommandIterator extends RangeCommandIterator
{
    private final Keyspace keyspace;
    /** Null as long as they have to be found range by range. */
    @Nullable
    private FullRangeContacts contacts;

    ScanAllRangesCommandIterator(Keyspace keyspace, CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                 PartitionRangeReadCommand command,
                                 ReadCoordinator readCoordinator,
                                 int totalRangeCount,
                                 Dispatcher.RequestTime requestTime,
                                 QueryInfoTracker.ReadTracker readTracker)
    {
        super(replicaPlans, command, readCoordinator, totalRangeCount, totalRangeCount, totalRangeCount, requestTime, readTracker);
        Preconditions.checkState(command.isTopK());

        this.keyspace = keyspace;
    }

    ScanAllRangesCommandIterator(Keyspace keyspace,
                                 FullRangeContacts contacts,
                                 PartitionRangeReadCommand command,
                                 ReadCoordinator readCoordinator,
                                 Dispatcher.RequestTime requestTime,
                                 QueryInfoTracker.ReadTracker readTracker)
    {
        this(keyspace, CloseableIterator.wrap(Iterators.singletonIterator(plan(keyspace, contacts, command))), command, readCoordinator, contacts.rangeCount, requestTime, readTracker);
        this.contacts = contacts;
    }

    private static ReplicaPlan.ForRangeRead plan(Keyspace keyspace, FullRangeContacts contacts, PartitionRangeReadCommand command)
    {
        return ReplicaPlans.forFullRangeRead(keyspace, contacts.consistencyLevel, command.dataRange().keyRange(), contacts.endpoints, contacts.rangeCount);
    }

    @Override
    protected PartitionIterator sendNextRequests()
    {
        ReplicaPlan.ForRangeRead plan;
        if (contacts == null)
        {
            contacts = FullRangeContacts.create(replicaPlans, command, totalRangeCount);
            if (contacts.endpoints.isEmpty())
                return EmptyIterators.partition();
            plan = plan(keyspace, contacts, command);
        }
        else
        {
            plan = replicaPlans.next();
        }

        rangesQueried += plan.vnodeCount();
        batchesRequested++;

        while (true)
        {
            SingleRangeResponse response = sendRequests(plan);
            try
            {
                // waits for the nodes
                response.hasNext();
                return response;
            }
            catch (ReadFailureException e)
            {
                if (!schemaRetry.pauseBeforeRetry(e, command, schemaRetry.pauses()))
                    throw e;
            }
        }
    }

    private SingleRangeResponse sendRequests(ReplicaPlan.ForRangeRead plan)
    {
        // A node may still have data of ranges that it doesn't replicate anymore, so it has to know those it does
        Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = contacts.replicatedRanges;
        replicatedRanges.forEach(command::validateReplicatedRanges);

        ReplicaPlan.SharedForRangeRead sharedReplicaPlan = ReplicaPlan.shared(plan);
        DataResolver<EndpointsForRange, ReplicaPlan.ForRangeRead> resolver = new DataResolver<>(ReadCoordinator.DEFAULT, command, sharedReplicaPlan, NoopReadRepair.instance, requestTime, false, readTracker);
        ReadCallback<EndpointsForRange, ReplicaPlan.ForRangeRead> handler = new ReadCallback<>(resolver, command, sharedReplicaPlan, requestTime);

        int nodes = 0;
        for (InetAddressAndPort endpoint : contacts.endpoints)
        {
            Tracing.trace("Enqueuing request to {}", endpoint);
            ReplicatedRanges ranges = replicatedRanges.get(endpoint);
            Message<ReadCommand> message = ranges == null
                                           ? command.createMessage(false, requestTime)
                                           : command.createMessage(requestTime, ranges);
            MessagingService.instance().sendWithCallback(message, endpoint, handler);
            nodes++;
        }

        Tracing.trace("Submitted scanning all ranges requests to {} nodes", nodes);

        // skip read-repair for top-k query because data mismatch may be caused by top-k algorithm instead of actual inconsistency.
        return new SingleRangeResponse(resolver, handler, NoopReadRepair.instance);
    }
}
