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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;

/**
 * A custom {@link RangeCommandIterator} that queries all replicas required by consistency level at once with data range
 * specify in {@link PartitionRangeReadCommand}.
 *
 * This is to speed up {@link Index.QueryPlan#isTopK()} queries that needs to find global top-k rows in the cluster, because
 * existing {@link RangeCommandIterator} has to execute a top-k search per vnode range which is wasting resources.
 */
public class ScanAllRangesCommandIterator extends RangeCommandIterator
{
    @Nullable
    @VisibleForTesting
    Callback handler;

    ScanAllRangesCommandIterator(CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                 PartitionRangeReadCommand command,
                                 int totalRangeCount,
                                 Dispatcher.RequestTime requestTime,
                                 QueryInfoTracker.ReadTracker readTracker)
    {
        super(replicaPlans, command, totalRangeCount, totalRangeCount, totalRangeCount, requestTime, readTracker);
        Preconditions.checkState(command.isTopK());
    }

    @Override
    protected PartitionIterator sendNextRequests()
    {
        List<ReplicaPlan.ForRangeRead> tokenRanges = new ArrayList<>(totalRangeCount);
        while (replicaPlans.hasNext())
            tokenRanges.add(replicaPlans.next());

        if (tokenRanges.isEmpty())
            return EmptyIterators.partition();

        FullRangeReplicaPlan plan = new FullRangeReplicaPlan(tokenRanges, command.dataRange().keyRange(), totalRangeCount);
        DataResolver<EndpointsForRange, ReplicaPlan.ForRangeRead> resolver = new DataResolver<>(command, plan, NoopReadRepair.instance, requestTime, false, readTracker);
        handler = new Callback(resolver, plan);

        // get all replicas to contact
        Set<InetAddressAndPort> replicasToQuery = plan.get().contacts().endpoints();
        Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = plan.replicatedRanges(replicasToQuery);
        replicatedRanges.forEach(command::validateReplicatedRanges);
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort endpoint : replicasToQuery)
        {
            if (!endpoint.equals(self))
                handler.send(endpoint, replicatedRanges.get(endpoint));
        }
        // the messages come first, as they are made from the same command
        if (replicasToQuery.contains(self))
            handler.send(self, replicatedRanges.get(self));

        rangesQueried += plan.get().vnodeCount();
        batchesRequested++;

        Tracing.trace("Submitted scanning all ranges requests to {} nodes", replicasToQuery.size());

        // skip read-repair for top-k query because data mismatch may be caused by top-k algorithm instead of actual inconsistency.
        return new SingleRangeResponse(resolver, handler, NoopReadRepair.instance);
    }

    @Override
    public void close()
    {
        if (handler != null)
            batchesRequested += handler.plan.replacements();
        super.close();
    }

    /**
     * Waits for one response for each token range, and asks other replicas instead of those that fail.
     */
    class Callback extends ReadCallback<EndpointsForRange, ReplicaPlan.ForRangeRead>
    {
        private final FullRangeReplicaPlan plan;

        private Callback(DataResolver<EndpointsForRange, ReplicaPlan.ForRangeRead> resolver, FullRangeReplicaPlan plan)
        {
            super(resolver, ScanAllRangesCommandIterator.this.command, plan, requestTime);
            this.plan = plan;
        }

        private void send(InetAddressAndPort endpoint, @Nullable ReplicatedRanges ranges)
        {
            Tracing.trace("Enqueuing request to {}", endpoint);
            PartitionRangeReadCommand command = ScanAllRangesCommandIterator.this.command;
            // the handler of the message refuses a read of a table that isn't ready
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) && Keyspace.openAndGetStore(command.metadata()).isReadyToServeData())
            {
                // a copy, as a trie read that falls back to this one has executed the command
                PartitionRangeReadCommand local = command.withReplicatedRanges(ranges);
                Stage.READ.execute(new StorageProxy.LocalReadRunnable(local, this, requestTime));
                return;
            }

            Message<ReadCommand> message = ranges == null
                                           ? command.createMessage(false, requestTime)
                                           : command.createMessage(requestTime, ranges);
            MessagingService.instance().sendWithCallback(message, endpoint, this);
        }

        private void sendInstead(InetAddressAndPort endpoint, @Nullable ReplicatedRanges ranges)
        {
            try
            {
                if (ranges != null)
                    ScanAllRangesCommandIterator.this.command.validateReplicatedRanges(endpoint, ranges);
            }
            catch (InvalidRequestException e)
            {
                Tracing.trace("Can't contact {}: {}", endpoint, e.getMessage());
                onFailure(endpoint, RequestFailureReason.UNKNOWN);
                return;
            }
            send(endpoint, ranges);
        }

        @Override
        public int blockFor()
        {
            return plan.get().contacts().size();
        }

        @Override
        public boolean await(long commandTimeout, TimeUnit unit)
        {
            try
            {
                return super.await(commandTimeout, unit);
            }
            finally
            {
                plan.end();
            }
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
        {
            Set<InetAddressAndPort> others = plan.replace(from, failureReason);
            if (others == null)
            {
                // a query that ends because of a timeout is reported as such
                if (failureReason != RequestFailureReason.TIMEOUT)
                    plan.failures().forEach(this::recordReason);
                super.onFailure(from, failureReason);
                return;
            }
            if (!others.isEmpty())
            {
                Tracing.trace("Request to {} failed with {}, contacting {} instead", from, failureReason, others);
                Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = plan.replicatedRanges(others);
                for (InetAddressAndPort other : others)
                    sendInstead(other, replicatedRanges.get(other));
            }
            signalIfComplete();
        }
    }
}
