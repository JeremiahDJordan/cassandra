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

package org.apache.cassandra.service.consensus.migration;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Weigher;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.primitives.Keys;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.io.UnversionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.IAccordService;
import org.apache.cassandra.service.accord.RequestBookkeeping;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.api.PartitionKey;
import org.apache.cassandra.service.paxos.AbstractPaxosRepair.Failure;
import org.apache.cassandra.service.paxos.AbstractPaxosRepair.Result;
import org.apache.cassandra.service.paxos.PaxosRepair;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.UUIDSerializer;
import org.apache.cassandra.utils.concurrent.Future;

import static accord.local.durability.DurabilityService.SyncLocal.Self;
import static accord.local.durability.DurabilityService.SyncRemote.Quorum;
import static org.apache.cassandra.config.DatabaseDescriptor.getReadRpcTimeout;
import static org.apache.cassandra.config.DatabaseDescriptor.getWriteRpcTimeout;
import static org.apache.cassandra.net.Verb.CONSENSUS_KEY_MIGRATION;
import static org.apache.cassandra.service.consensus.migration.ConsensusMigrationTarget.paxos;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Tracks the migration state of individual keys storing the migration (or not) in system.consensus_migration_state
 * with an in-memory cache in front. Only locally replicated keys are tracked here to avoid storing too much
 * state when token aware routing is not used.
 *
 * It is safe to migrate keys multiple times so no effort is made to ensure exactly once behavior and the system table
 * expires key migration state after 7 days.
 */
public abstract class ConsensusKeyMigrationState
{
    private static final Logger logger = LoggerFactory.getLogger(ConsensusKeyMigrationState.class);

    /*
     * Used to notify other replicas when key migration has occurred so they can
     * also cache that the key migration was done
     */
    public static class ConsensusKeyMigrationFinished
    {
        @Nonnull
        private final UUID tableId;
        @Nonnull
        private final ByteBuffer partitionKey;
        @Nonnull
        private final ConsensusMigratedAt consensusMigratedAt;

        private ConsensusKeyMigrationFinished(@Nonnull UUID tableId,
                                              @Nonnull ByteBuffer partitionKey,
                                              @Nonnull ConsensusMigratedAt consensusMigratedAt)
        {
            this.tableId = tableId;
            this.partitionKey = partitionKey;
            this.consensusMigratedAt = consensusMigratedAt;
        }

        public static final UnversionedSerializer<ConsensusKeyMigrationFinished> serializer = new UnversionedSerializer<ConsensusKeyMigrationFinished>()
        {
            @Override
            public void serialize(ConsensusKeyMigrationFinished t, DataOutputPlus out) throws IOException
            {
                UUIDSerializer.serializer.serialize(t.tableId, out);
                ByteBufferUtil.writeWithVIntLength(t.partitionKey, out);
                ConsensusMigratedAt.serializer.serialize(t.consensusMigratedAt, out);
            }

            @Override
            public ConsensusKeyMigrationFinished deserialize(DataInputPlus in) throws IOException
            {
                UUID tableId = UUIDSerializer.serializer.deserialize(in);
                ByteBuffer partitionKey = ByteBufferUtil.readWithVIntLength(in);
                ConsensusMigratedAt consensusMigratedAt = ConsensusMigratedAt.serializer.deserialize(in);
                return new ConsensusKeyMigrationFinished(tableId, partitionKey, consensusMigratedAt);
            }

            @Override
            public long serializedSize(ConsensusKeyMigrationFinished t)
            {
                return UUIDSerializer.serializer.serializedSize(t.tableId)
                       + ByteBufferUtil.serializedSizeWithVIntLength(t.partitionKey)
                       + ConsensusMigratedAt.serializer.serializedSize(t.consensusMigratedAt);
            }
        };
    }

    /*
     * Bundles various aspects of key migration state together to avoid multiple lookups
     * and to communicate multiple result values and state
     */
    public static class KeyMigrationState
    {
        static final KeyMigrationState MIGRATION_NOT_NEEDED = new KeyMigrationState(null, null, null, null);

        public final ConsensusMigratedAt consensusMigratedAt;

        public final Epoch currentEpoch;

        public final TableMigrationState tableMigrationState;

        public final DecoratedKey key;

        private KeyMigrationState(ConsensusMigratedAt consensusMigratedAt, Epoch currentEpoch,
                                  TableMigrationState tableMigrationState, DecoratedKey key)
        {
            this.consensusMigratedAt = consensusMigratedAt;
            this.currentEpoch = currentEpoch;
            this.tableMigrationState = tableMigrationState;
            this.key = key;
        }

        /*
         * This will trigger a distributed migration for the key, which is complete once this node and a quorum have applied
         * the transactions of the key.
         */
        public Future<Long> performAccordToPaxosKeyMigration(boolean isForWrite)
        {
            TableMigrationState tms = tableMigrationState;
            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tms.tableId);
            long start = nanoTime();
            return AccordService.toFuture(migrateKeysAccord(ImmutableList.of(key), tms.tableId, tms.minMigrationEpoch(key.getToken()).getEpoch(), isForWrite)
                                          .map(maxHlc -> {
                                              if (cfs != null)
                                                  cfs.metric.keyMigration.addNano(nanoTime() - start);
                                              return maxHlc;
                                          }));
        }

        /*
         * The max HLC of the transactions that Accord finished when the key was migrated to Paxos, which a ballot has to be
         * after. NO_HLC if the key wasn't migrated on its own, a repair that migrates its range raises the low bound of ballots.
         */
        public long maxAccordHLC()
        {
            return consensusMigratedAt != null && consensusMigratedAt.migratedAtTarget == paxos ? consensusMigratedAt.maxHLC : IAccordService.NO_HLC;
        }

        public boolean paxosReadSatisfiedByKeyMigration()
        {
            // No migration in progress, it's safe
            if (tableMigrationState == null)
                return true;

            return tableMigrationState.paxosReadSatisfiedByKeyMigrationAtEpoch(key, consensusMigratedAt);
        }
    }

    private static final int EMPTY_KEY_SIZE = Ints.checkedCast(ObjectSizes.measureDeep(Pair.create(null, UUID.randomUUID())));
    private static final int VALUE_SIZE = Ints.checkedCast(ObjectSizes.measureDeep(new ConsensusMigratedAt(Epoch.EMPTY, IAccordService.NO_HLC, ConsensusMigrationTarget.accord)));

    private static final CacheLoader<Pair<ByteBuffer, UUID>, ConsensusMigratedAt> LOADING_FUNCTION = k -> SystemKeyspace.loadConsensusKeyMigrationState(k.left, k.right);
    private static final Weigher<Pair<ByteBuffer, UUID>, ConsensusMigratedAt> WEIGHER_FUNCTION = (k, v) -> EMPTY_KEY_SIZE + Ints.checkedCast(ByteBufferUtil.estimatedSizeOnHeap(k.left)) + VALUE_SIZE;

    @VisibleForTesting
    public static final LoadingCache<Pair<ByteBuffer, UUID>, ConsensusMigratedAt> MIGRATION_STATE_CACHE =
            Caffeine.newBuilder()
                    .maximumWeight(DatabaseDescriptor.getConsensusMigrationCacheSizeInMiB() << 20)
                    .weigher(WEIGHER_FUNCTION)
                    .executor(ImmediateExecutor.INSTANCE)
                    .build(LOADING_FUNCTION);

    public static final IVerbHandler<ConsensusKeyMigrationFinished> consensusKeyMigrationFinishedHandler = message -> {
        saveConsensusKeyMigrationLocally(message.payload.partitionKey, message.payload.tableId, message.payload.consensusMigratedAt);
    };

    private ConsensusKeyMigrationState()
    {
    }

    @VisibleForTesting
    public static void reset()
    {
        MIGRATION_STATE_CACHE.invalidateAll();
    }

    public static void maybeSaveAccordKeyMigrationLocally(PartitionKey partitionKey, Epoch epoch, long maxHLC)
    {
        if (maxHLC == IAccordService.NO_HLC)
            return;
        TableId tableId = partitionKey.table();
        UUID tableUUID = tableId.asUUID();
        DecoratedKey dk = partitionKey.partitionKey();
        ByteBuffer key = dk.getKey();

        TableMigrationState tms = ClusterMetadata.current().consensusMigrationState.tableStates.get(tableId);
        if (tms == null)
            return;

        ConsensusMigratedAt migratedAt = new ConsensusMigratedAt(epoch, maxHLC, paxos);
        if (!tms.paxosReadSatisfiedByKeyMigrationAtEpoch(dk, migratedAt))
            return;

        saveConsensusKeyMigrationLocally(key, tableUUID, migratedAt);
    }

    public static KeyMigrationState getKeyMigrationState(TableId tableId, DecoratedKey key)
    {
        return getKeyMigrationState(ClusterMetadata.current(), tableId, key);
    }

    public static KeyMigrationState getKeyMigrationState(ClusterMetadata cm, TableId tableId, DecoratedKey key)
    {
        TableMigrationState tms = cm.consensusMigrationState.tableStates.get(tableId);
        // No state means no migration for this table
        if (tms == null)
            return KeyMigrationState.MIGRATION_NOT_NEEDED;
        return getKeyMigrationState(cm, tms, key);
    }

    /*
     * Should be called where we know we replicate the key so that the system table contains useful information
     * about whether the migration already occurred.
     *
     * This is a more expensive check that might read from the system table to determine if migration occurred.
     */
    static KeyMigrationState getKeyMigrationState(ClusterMetadata cm, TableMigrationState tms, DecoratedKey key)
    {
        if (tms.migratingRanges.intersects(key.getToken()))
        {
            ConsensusMigratedAt consensusMigratedAt = getConsensusMigratedAt(tms.tableId, key);
            if (consensusMigratedAt == null)
                return new KeyMigrationState(null, cm.epoch, tms, key);
            return new KeyMigrationState(consensusMigratedAt, cm.epoch, tms, key);
        }

        return KeyMigrationState.MIGRATION_NOT_NEEDED;
    }

    public static @Nullable ConsensusMigratedAt getConsensusMigratedAt(TableId tableId, DecoratedKey key)
    {
        return MIGRATION_STATE_CACHE.get(Pair.create(key.getKey(), tableId.asUUID()));
    }

    /*
     * Trigger a distributed repair of Accord state for this key.
     */
    static long repairKeyAccord(DecoratedKey key,
                                TableId tableId,
                                long minEpoch,
                                Dispatcher.RequestTime requestTime,
                                boolean isForWrite)
    {
        return repairKeysAccord(ImmutableList.of(key), tableId, minEpoch, requestTime, isForWrite);
    }

    static long repairKeysAccord(List<DecoratedKey> keys,
                                 TableId tableId,
                                 long minEpoch,
                                 Dispatcher.RequestTime requestTime,
                                 boolean isForWrite)
    {
        long start = nanoTime();
        long deadline = requestTime.computeDeadline(isForWrite ? getWriteRpcTimeout(TimeUnit.NANOSECONDS) : getReadRpcTimeout(TimeUnit.NANOSECONDS));
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
        RequestBookkeeping bookkeeping = LatencyRequestBookkeeping.forTable(cfs == null ? null : cfs.metric.keyMigration);
        Keys partitionKeys = Keys.of(keys, k -> new PartitionKey(tableId, k));
        return AccordService.getBlocking(migrateKeysAccord(keys, tableId, minEpoch, isForWrite), partitionKeys, bookkeeping, start, deadline);
    }

    /*
     * Creates a transaction that depends on all earlier ones of the keys, and completes once it is applied. Paxos reads need
     * that on this node, and non-SERIAL reads at a quorum. Returns the max HLC of the transactions, or NO_HLC if the migration
     * of the table has finished, as Accord then has no unfinished transactions of the keys and doesn't know them any more.
     */
    private static AsyncChain<Long> migrateKeysAccord(List<DecoratedKey> keys, TableId tableId, long minEpoch, boolean isForWrite)
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(cfs == null ? null : cfs.getKeyspaceName());
        if (isForWrite) metrics.casWriteMetrics.accordKeyMigrations.mark();
        else metrics.casReadMetrics.accordKeyMigrations.mark();
        Keys partitionKeys = AccordService.intersecting(Keys.of(keys, k -> new PartitionKey(tableId, k)));
        // Without an HLC a ballot is still late enough, as the repair that finishes the migration first raises the low bound of
        // the ballots on all replicas above Accord's last transaction
        if (partitionKeys.isEmpty())
            return AsyncChains.success(IAccordService.NO_HLC);

        IAccordService accord = AccordService.instance();
        Range[] asRanges = new Range[partitionKeys.size()];
        for (int i = 0; i < partitionKeys.size(); i++)
            asRanges[i] = partitionKeys.get(i).asRange();
        return accord.syncKeysForMigration(TxnId.minForEpoch(minEpoch), partitionKeys, Self, Quorum)
                     .flatMap(ignore -> {
                         long start = nanoTime();
                         return accord.maxConflict(Ranges.of(asRanges)).map(maxConflict -> {
                             if (cfs != null)
                                 cfs.keyspace.metric.accordGetMaxConflicts.addNano(nanoTime() - start);
                             return maxConflict;
                         });
                     })
                     .map(maxConflict -> {
                         long maxHlc = maxConflict.hlc();
                         for (int i = 0; i < partitionKeys.size(); i++)
                             maybeSaveAccordKeyMigrationLocally((PartitionKey) partitionKeys.get(i), Epoch.create(minEpoch), maxHlc);
                         return maxHlc;
                     })
                     .recover(failure -> AccordService.intersecting(partitionKeys).isEmpty() ? AsyncChains.success(IAccordService.NO_HLC) : null);
    }

    static long repairKeyPaxos(EndpointsForToken naturalReplicas,
                               Epoch currentEpoch,
                               DecoratedKey key,
                               ColumnFamilyStore cfs,
                               ConsistencyLevel consistencyLevel,
                               Dispatcher.RequestTime requestTime,
                               long timeoutNanos,
                               boolean isLocallyReplicated,
                               boolean isForWrite)
    {
        if (isForWrite)
            ClientRequestsMetricsProvider.instance.metrics(cfs.getKeyspaceName()).accordWriteMetrics.paxosKeyMigrations.mark();
        else
            ClientRequestsMetricsProvider.instance.metrics(cfs.getKeyspaceName()).accordReadMetrics.paxosKeyMigrations.mark();
        TableMetadata tableMetadata = cfs.metadata();
        PaxosRepair repair = PaxosRepair.create(consistencyLevel, key, tableMetadata, timeoutNanos);
        long start = nanoTime();
        repair.start(requestTime.startedAtNanos());
        Result result;
        try
        {
            result = repair.await();
            switch (result.outcome)
            {
                default:
                case CANCELLED:
                    throw new IllegalStateException("Unexpected PaxosRepair outcome " + result.outcome);
                case DONE:
                    // Don't want to repeatedly save this in the non-token aware case
                    if (isLocallyReplicated)
                        saveConsensusKeyMigration(naturalReplicas,
                                                  new ConsensusKeyMigrationFinished(tableMetadata.id.asUUID(),
                                                                                    key.getKey(),
                                                                                    new ConsensusMigratedAt(currentEpoch, repair.maxHlc(), ConsensusMigrationTarget.accord)));
                    return repair.maxHlc();
                case FAILURE:
                    Failure failure = (Failure)result;
                    if (failure.failure == null)
                        throw new CasWriteTimeoutException(WriteType.CAS, consistencyLevel, 0, 0, 0);
                    throw new RuntimeException(failure.failure);
            }
        }
        catch (InterruptedException e)
        {
            throw new RuntimeException(e);
        }
        finally
        {
            cfs.metric.keyMigration.addNano(nanoTime() - start);
        }
    }

    private static void saveConsensusKeyMigration(EndpointsForToken replicas, ConsensusKeyMigrationFinished finished)
    {
        Message<ConsensusKeyMigrationFinished> out = Message.out(CONSENSUS_KEY_MIGRATION, finished);
        replicas.endpoints();
        for (Replica replica : replicas)
        {
            if (replica.isSelf())
                saveConsensusKeyMigrationLocally(finished.partitionKey, finished.tableId, finished.consensusMigratedAt);
            else
                MessagingService.instance().send(out, replica.endpoint());
        }
    }

    private static void saveConsensusKeyMigrationLocally(ByteBuffer partitionKey, UUID tableId, ConsensusMigratedAt consensusMigratedAt)
    {
        // Order doesn't matter, existing values don't matter, version doesn't matter
        // If any of this races or goes backwards the result is that key migration is
        // reattempted and it should be very rare
        MIGRATION_STATE_CACHE.put(Pair.create(partitionKey, tableId), consensusMigratedAt);
        Stage.MUTATION.execute(() -> SystemKeyspace.saveConsensusKeyMigrationState(partitionKey, tableId, consensusMigratedAt));
    }
}
