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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.MutationExceededMaxSizeException;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.ReadRepairMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Trie-native blocking read repair for the coordinator trie read path.
///
/// Builds minimal [TriePartitionUpdate] repair mutations directly in trie space (without constructing intermediate
/// `BTreeRow` objects), honors `read_repair = NONE`, excludes transient replicas, enforces `max_mutation_size`,
/// and blocks in [#awaitWrites] until all targeted replicas acknowledge the repair mutations.
public final class TrieBlockingReadRepair
{
    private static final Logger logger = LoggerFactory.getLogger(TrieBlockingReadRepair.class);

    private final TableMetadata metadata;
    private final ConsistencyLevel consistencyLevel;
    private final Dispatcher.RequestTime requestTime;
    private final Map<Replica, Map<DecoratedKey, TriePartitionUpdate.Builder>> buildersByReplica = new HashMap<>();

    public TrieBlockingReadRepair(TableMetadata metadata,
                                  ConsistencyLevel consistencyLevel,
                                  Dispatcher.RequestTime requestTime)
    {
        this.metadata = metadata;
        this.consistencyLevel = consistencyLevel;
        this.requestTime = requestTime;
    }

    public boolean isEnabled()
    {
        return metadata.params.readRepair != ReadRepairStrategy.NONE;
    }

    public TriePartitionUpdate.Builder builderFor(Replica replica, DecoratedKey key)
    {
        Map<DecoratedKey, TriePartitionUpdate.Builder> perPartition =
            buildersByReplica.computeIfAbsent(replica, r -> new HashMap<>());
        return perPartition.computeIfAbsent(key, k -> new TriePartitionUpdate.Builder(metadata, k, metadata.regularAndStaticColumns()));
    }

    /// Dispatches all non-empty repair mutations and blocks until every target replica acknowledges or the request
    /// deadline expires.
    public void sendAndAwaitWrites()
    {
        if (!isEnabled() || buildersByReplica.isEmpty())
            return;

        List<PendingRepair> pending = new ArrayList<>();
        for (Map.Entry<Replica, Map<DecoratedKey, TriePartitionUpdate.Builder>> replicaEntry : buildersByReplica.entrySet())
        {
            Replica replica = replicaEntry.getKey();
            if (replica.isTransient())
                continue;
            for (TriePartitionUpdate.Builder builder : replicaEntry.getValue().values())
            {
                if (builder.isEmpty())
                    continue;
                TriePartitionUpdate update = builder.build();
                Mutation mutation = new Mutation(update);
                try
                {
                    mutation.validateSize(MessagingService.current_version, 0);
                }
                catch (MutationExceededMaxSizeException e)
                {
                    if (CassandraRelevantProperties.DROP_OVERSIZED_READ_REPAIR_MUTATIONS.getBoolean())
                    {
                        logger.debug("Skipping oversized trie read-repair mutation for {}.{} to {}: {}",
                                     metadata.keyspace, metadata.name, replica.endpoint(), e.getMessage());
                        continue;
                    }
                    logger.warn("Encountered oversized trie read-repair mutation for {}.{} to {}: {}",
                                metadata.keyspace, metadata.name, replica.endpoint(), e.getMessage());
                    Keyspace keyspace = Keyspace.open(metadata.keyspace);
                    int blockFor = consistencyLevel.blockFor(keyspace.getReplicationStrategy());
                    throw new ReadTimeoutException(consistencyLevel, Math.max(0, blockFor - 1), blockFor, true);
                }
                pending.add(new PendingRepair(replica, mutation));
            }
        }

        if (pending.isEmpty())
            return;

        ReadRepairMetrics.repairedBlocking.mark();

        CountDownLatch latch = CountDownLatch.newCountDownLatch(pending.size());
        AtomicInteger acked = new AtomicInteger();
        AtomicReference<Throwable> localFailure = new AtomicReference<>();

        for (int i = 0; i < pending.size(); i++)
        {
            PendingRepair pr = pending.get(i);
            ColumnFamilyStore.metricsFor(metadata.id).readRepairRequests.mark();
            if (pr.replica.isSelf())
            {
                try
                {
                    pr.mutation.apply();
                    acked.incrementAndGet();
                }
                catch (Throwable t)
                {
                    localFailure.compareAndSet(null, t);
                }
                finally
                {
                    latch.decrement();
                }
            }
            else
            {
                Message<Mutation> msg = Message.outWithFlag(Verb.READ_REPAIR_REQ, pr.mutation, MessageFlag.CALL_BACK_ON_FAILURE);
                MessagingService.instance().sendWithCallback(msg, pr.replica.endpoint(), new RequestCallback<Object>()
                {
                    @Override
                    public void onResponse(Message<Object> response)
                    {
                        acked.incrementAndGet();
                        latch.decrement();
                    }

                    @Override
                    public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
                    {
                        latch.decrement();
                    }

                    @Override
                    public boolean invokeOnFailure()
                    {
                        return true;
                    }
                });
            }
        }

        long deadline = requestTime.computeDeadline(DatabaseDescriptor.getWriteRpcTimeout(NANOSECONDS));
        long remainingNanos = Math.max(1L, deadline - Clock.Global.nanoTime());
        try
        {
            boolean completed = latch.await(remainingNanos, TimeUnit.NANOSECONDS);
            if (localFailure.get() != null)
            {
                Throwable t = localFailure.get();
                if (t instanceof RuntimeException)
                    throw (RuntimeException) t;
                throw new RuntimeException(t);
            }
            if (!completed || acked.get() < pending.size())
                throw new ReadTimeoutException(consistencyLevel, acked.get(), pending.size(), false);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new ReadTimeoutException(consistencyLevel, acked.get(), pending.size(), false);
        }
    }

    private static final class PendingRepair
    {
        final Replica replica;
        final Mutation mutation;

        PendingRepair(Replica replica, Mutation mutation)
        {
            this.replica = replica;
            this.mutation = mutation;
        }
    }
}
