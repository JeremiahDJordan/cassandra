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

package org.apache.cassandra.service.accord.interop;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.function.BiConsumer;

import javax.annotation.Nullable;

import accord.api.Data;
import accord.api.ExclusiveAsyncExecutor;
import accord.api.Key;
import accord.api.Result;
import accord.coordinate.CoordinationAdapter;
import accord.coordinate.ExecuteFlag.CoordinationFlags;
import accord.coordinate.ExecutePath;
import accord.coordinate.Exhausted;
import accord.local.Node;
import accord.local.Node.Id;
import accord.messages.Callback;
import accord.messages.Commit;
import accord.messages.Commit.Kind;
import accord.messages.ReadData.ReadOk;
import accord.messages.ReadData.ReadReply;
import accord.messages.StableThenRead;
import accord.primitives.AbstractRanges;
import accord.primitives.Ballot;
import accord.primitives.Deps;
import accord.primitives.FullRoute;
import accord.primitives.Keys;
import accord.primitives.Participants;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;
import accord.primitives.TimestampWithUniqueHlc;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.Writes;
import accord.topology.ActiveEpochs;
import accord.topology.Shard;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.topology.TopologyException;
import accord.utils.Invariants;
import accord.utils.UnhandledEnum;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;
import accord.utils.async.AsyncResult;
import accord.utils.async.AsyncResults;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.MoreRows;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.metrics.AccordClientRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.service.accord.serializers.TableMetadatasAndKeys;
import org.apache.cassandra.service.accord.topology.AccordEndpointMap;
import org.apache.cassandra.service.accord.txn.AccordUpdate;
import org.apache.cassandra.service.accord.txn.TxnData;
import org.apache.cassandra.service.accord.txn.TxnDataKeyValue;
import org.apache.cassandra.service.accord.txn.TxnDataRangeValue;
import org.apache.cassandra.service.accord.txn.TxnNamedRead;
import org.apache.cassandra.service.accord.txn.TxnRead;
import org.apache.cassandra.service.accord.txn.UnrecoverableRepairUpdate;
import org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter;
import org.apache.cassandra.service.consensus.migration.TableMigrationHistory;
import org.apache.cassandra.service.consensus.migration.UnknownMigrationStateException;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Throwables;

import static accord.api.ProtocolModifiers.sendMinimal;
import static accord.coordinate.CoordinationAdapter.Factory.Kind.Standard;
import static accord.messages.ReadData.CommitOrReadNack.InsufficientAndWaiting;
import static accord.primitives.Txn.Kind.Write;
import static accord.topology.SelectShards.LIVE;
import static accord.utils.Invariants.illegalState;
import static accord.utils.Invariants.requireArgument;

/*
 * The core interoperability problem between Accord and C* writes (regular, and read repair)
 * is that when the writes don't go through Accord then Accord can read data that is not yet committed
 * because Accord replicas can lag behind and multiple coordinators can be attempting to compute the result of a
 * transaction and they can compute different results depending on what they consider to be the inputs to the Accord
 * transaction.
 *
 * We generally solve this by forcing non-Accord writes through Accord as well as by having Accord perform read repair
 * on its inputs.
 *
 */
public class AccordInteropExecution implements ReadCoordinator
{
    private static final AtomicLongFieldUpdater<AccordInteropExecution> UNIQUE_HLC_UPDATER = AtomicLongFieldUpdater.newUpdater(AccordInteropExecution.class, "uniqueHlc");

    private final Node node;
    private final TxnId txnId;
    private final Txn txn;
    private final FullRoute<?> route;
    private final Ballot ballot;
    private final ExecutePath path;
    private final Timestamp executeAt;
    private final Deps deps;
    private final BiConsumer<? super Result, Throwable> callback;
    private final ExclusiveAsyncExecutor executor;
    private final ConsistencyLevel consistencyLevel;
    private final AccordEndpointMap endpointMapper;

    private final Topologies executes;
    private final Topologies allTopologies;
    private final Topology executeTopology;
    private final Topology coordinateTopology;

    private final AtomicInteger readsCurrentlyUnderConstruction;

    private final Set<InetAddressAndPort> contacted;
    private final AccordUpdate.Kind updateKind;
    private volatile long uniqueHlc;

    public AccordInteropExecution(Node node, TxnId txnId, Txn txn, AccordUpdate.Kind updateKind, FullRoute<?> route, Ballot ballot, ExecutePath path, Timestamp executeAt, Deps deps, BiConsumer<? super Result, Throwable> callback,
                                  ExclusiveAsyncExecutor executor, ConsistencyLevel consistencyLevel, AccordEndpointMap endpointMapper) throws TopologyException
    {
        requireArgument(!txn.read().keys().isEmpty() || updateKind == AccordUpdate.Kind.UNRECOVERABLE_REPAIR);
        // must apply local stable before any other message is sent, see AccordInteropAdapter.doInteropExecute
        requireArgument(path != ExecutePath.FAST || !txnId.hasPrivilegedCoordinator());
        this.node = node;
        this.txnId = txnId;
        this.txn = txn;
        this.route = route;
        this.ballot = ballot;
        this.path = ballot.equals(Ballot.ZERO) ? path : ExecutePath.RECOVER;
        this.executeAt = executeAt;
        this.deps = deps;
        this.callback = callback;
        this.executor = executor;

        requireArgument(updateKind == AccordUpdate.Kind.UNRECOVERABLE_REPAIR || consistencyLevel == ConsistencyLevel.QUORUM || consistencyLevel == ConsistencyLevel.ALL || consistencyLevel == ConsistencyLevel.SERIAL);
        this.consistencyLevel = consistencyLevel;
        this.endpointMapper = endpointMapper;

        // TODO (required): compare this to latest logic in Accord, make sure it makes sense
        ActiveEpochs epochs = node.topology().active();
        this.executes = epochs.forEpoch(route, executeAt.epoch(), LIVE);
        this.allTopologies = txnId.epoch() != executeAt.epoch()
                             ? epochs.preciseEpochs(route, txnId.epoch(), executeAt.epoch(), LIVE)
                             : executes;
        this.executeTopology = executes.getEpoch(executeAt.epoch());
        this.coordinateTopology = allTopologies.getEpoch(txnId.epoch());
        if (consistencyLevel != ConsistencyLevel.ALL)
        {
            readsCurrentlyUnderConstruction = new AtomicInteger(txn.read().keys().size());
            contacted = Collections.newSetFromMap(new ConcurrentHashMap<>());
        }
        else
        {
            readsCurrentlyUnderConstruction = null;
            contacted = null;
        }
        this.updateKind = updateKind;
    }

    @Override
    public boolean localReadSupported()
    {
        return false;
    }

    @Override
    public EndpointsForToken forNonLocalStrategyTokenRead(ClusterMetadata metadata, KeyspaceMetadata keyspace, TableId tableId, Token token)
    {
        TokenKey key = new TokenKey(tableId, token);
        Shard shard = executeTopology.forKey(key);
        Range<Token> range = ((TokenRange) shard.range).toKeyspaceRange();

        Replica[] replicas = new Replica[shard.nodes.size()];
        for (int i=0; i<replicas.length; i++)
        {
            Node.Id id = shard.nodes.get(i);
            InetAddressAndPort endpoint = endpointMapper.mappedEndpointOrNull(id);
            if (endpoint == null) // TODO (required): how should this be handled?
                throw illegalState();
            replicas[i] = new Replica(endpoint, range, true);
        }

        // joining replicas can't serve reads yet, so they are only used if there aren't enough others
        EndpointsForToken all = EndpointsForToken.of(token, replicas);
        Set<InetAddressAndPort> readable = ReplicaLayout.forNonLocalStrategyTokenRead(metadata, keyspace, token).endpoints();
        EndpointsForToken readReplicas = all.keep(readable);
        return readReplicas.size() >= consistencyLevel.blockFor(Keyspace.open(keyspace.name).getReplicationStrategy()) ? readReplicas : all;
    }

    @Override
    public void sendReadCommand(Message<ReadCommand> message, InetAddressAndPort to, RequestCallback<ReadResponse> callback)
    {
        Node.Id id = endpointMapper.mappedIdOrNull(to, message);
        if (id == null)
        {
            callback.onFailure(to, RequestFailure.NODE_DOWN);
            return;
        }
        ReadCommand command = message.payload;
        if (command.isRangeRequest() && !((Ranges) txn.read().keys()).intersects(TxnNamedRead.boundsAsAccordRange(command.dataRange().keyRange(), command.metadata().id)))
        {
            // short read protection can ask for what is left between the last token of the transaction and an excluded end
            callback.onResponse(message.responseWith(command.createEmptyResponse()).withFrom(to));
            return;
        }
        // TODO (desired): It would be better to use the re-use the command from the transaction but it's fragile
        //  to try and figure out exactly what changed for things like read repair and short read protection
        //  Also this read scope doesn't reflect the contents of this particular read and is larger than it needs to be
        AccordInteropStableThenRead commit = new AccordInteropStableThenRead(id, allTopologies, txnId, commitKind(), executeAt, txn, deps, route, message.payload);
        node.send(id, commit, executor, new AccordInteropRead.ReadCallback(id, to, message, callback, this), null);
    }

    @Override
    public void sendReadRepairMutation(Message<Mutation> message, InetAddressAndPort to, RequestCallback<Object> callback)
    {
        requireArgument(message.payload.potentialTxnConflicts().allowed);
        requireArgument(message.payload.getTableIds().size() == 1);
        Node.Id id = endpointMapper.mappedIdOrNull(to, message);
        if (id == null)
        {
            callback.onFailure(to, RequestFailure.NODE_DOWN);
            return;
        }
        Participants<?> readScope = Participants.singleton(txn.read().keys().domain(), new TokenKey(message.payload.getTableIds().iterator().next(), message.payload.key().getToken()));
        AccordInteropReadRepair readRepair = new AccordInteropReadRepair(id, executes, txnId, readScope, executeAt.epoch(), message.payload);
        node.send(id, readRepair, executor, new AccordInteropReadRepair.ReadRepairCallback(id, to, message, callback, this), null);
    }

    private List<AsyncChain<Data>> readChains(Dispatcher.RequestTime requestTime)
    {
        switch (txnId.domain())
        {
            case Key:
                return Collections.singletonList(keyReadChain((Txn.InMemory)txn, requestTime));
            case Range:
                return rangeReadChains((Txn.InMemory)txn, requestTime);
            default:
                throw UnhandledEnum.unknown(txnId.domain());
        }
    }

    /**
     * The reads wait until the earlier transactions of their keys are applied. They share one thread, so that a transaction
     * needs only one of the pool. If more transactions than threads wait, an earlier one can still be left without a thread.
     */
    private AsyncChain<Data> keyReadChain(Txn.InMemory txn, Dispatcher.RequestTime requestTime)
    {
        long nowInSeconds = TxnNamedRead.nowInSeconds(executeAt);
        TxnRead read = (TxnRead) txn.read();
        Keys keys = (Keys) read.keys();
        TableMetadatasAndKeys tablesAndKeys = (TableMetadatasAndKeys) txn.implementationDefined;
        TxnData result = new TxnData();
        List<TxnNamedRead> fragments = new ArrayList<>();
        List<SinglePartitionReadCommand> commands = new ArrayList<>();
        keys.forEach(key -> {
                         read.forEachWithKey(key, fragment -> {
                             SinglePartitionReadCommand command = ((SinglePartitionReadCommand) fragment.command(tablesAndKeys.tables)).withTransactionalSettings(false, nowInSeconds);

                             // This should only rarely occur when coordinators start a transaction in a migrating range
                             // because they haven't yet updated their cluster metadata. `TxnQuery` rejects the transaction then.
                             ClientRequestsMetrics keyspaceMetrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace);
                             AccordClientRequestMetrics metrics = txnId.isWrite() ? keyspaceMetrics.accordWriteMetrics : keyspaceMetrics.accordReadMetrics;
                             TableMigrationHistory.State state = TableMigrationHistory.instance.get(command.metadata().id, executeAt.epoch());
                             if (!ConsensusRequestRouter.instance.isKeyManagedByAccordForReadAndWrite(state, command.partitionKey()))
                             {
                                 metrics.migrationSkippedReads.mark();
                                 result.putAll(TxnData.emptyPartition(fragment.txnDataName(), command));
                                 return;
                             }

                             fragments.add(fragment);
                             commands.add(command);
                         });

                     });
        if (commands.isEmpty())
            return AsyncChains.success(result);

        if (readsCurrentlyUnderConstruction != null)
            readsCurrentlyUnderConstruction.set(commands.size());

        return AsyncChains.chain(Stage.ACCORD_MIGRATION.executor(), () -> {
            List<PartitionIterator> partitions = StorageProxy.fetchRowsSeparately(commands, consistencyLevel, this, requestTime, QueryInfoTracker.ReadTracker.NOOP);
            Throwable failure = null;
            try
            {
                for (int i = 0; i < partitions.size(); i++)
                {
                    PartitionIterator iterator = partitions.get(i);
                    SinglePartitionReadCommand command = commands.get(i);
                    // replica filtering protection can return the partition in several parts
                    List<TxnDataKeyValue> parts = new ArrayList<>(1);
                    while (iterator.hasNext())
                    {
                        // closing the partition sends its read repair
                        try (RowIterator part = iterator.next())
                        {
                            parts.add(new TxnDataKeyValue(part));
                        }
                    }
                    if (parts.isEmpty())
                        continue;

                    TxnDataKeyValue value = parts.size() == 1 ? parts.get(0) : join(parts, command);
                    if (value.hasRows() || command.selectsFullPartition())
                        result.put(fragments.get(i).txnDataName(), value);
                }
            }
            catch (Throwable t)
            {
                failure = t;
            }
            // closing the iterators waits for the read repairs
            Throwables.maybeFail(Throwables.close(failure, partitions));
            return result;
        });
    }

    /**
     * Joins the parts of a partition, each of which has been limited by itself
     */
    private static TxnDataKeyValue join(List<TxnDataKeyValue> parts, SinglePartitionReadCommand command)
    {
        Iterator<TxnDataKeyValue> remaining = parts.iterator();
        MoreRows<RowIterator> nextPart = () -> remaining.hasNext() ? remaining.next().rowIterator(command.isReversed()) : null;
        DataLimits.Counter counter = command.limits().newCounter(command.nowInSec(), true, command.selectsFullPartition(), command.metadata().enforceStrictLiveness());
        try (RowIterator partition = counter.applyTo(MoreRows.extend(nextPart.moreContents(), nextPart)))
        {
            return new TxnDataKeyValue(partition);
        }
    }

    private List<AsyncChain<Data>> rangeReadChains(Txn.InMemory txn, Dispatcher.RequestTime requestTime)
    {
        long nowInSeconds = TxnNamedRead.nowInSeconds(executeAt);
        TxnRead read = (TxnRead) txn.read();
        AbstractRanges ranges = (AbstractRanges) read.keys();
        TableMetadatasAndKeys tablesAndKeys = (TableMetadatasAndKeys) txn.implementationDefined;
        List<AsyncChain<Data>> results = new ArrayList<>();
        ranges.forEach(range -> {
            read.forEachWithKey(range, fragment -> {
                PartitionRangeReadCommand untimed = (PartitionRangeReadCommand) fragment.command(tablesAndKeys.tables);
                PartitionRangeReadCommand command = untimed.withTransactionalSettings(nowInSeconds, untimed.dataRange().keyRange(), true, false);

                // TODO (required): To make migration work we need to validate that the range is all on Accord

                results.add(AsyncChains.chain(Stage.ACCORD_MIGRATION.executor(), () -> {
                    TxnData result = new TxnData();
                    try (PartitionIterator iterator = StorageProxy.getRangeSlice(command, consistencyLevel, this, requestTime, QueryInfoTracker.ReadTracker.NOOP))
                    {
                        TxnDataRangeValue value = new TxnDataRangeValue();
                        while (iterator.hasNext())
                        {
                            try (RowIterator partition = iterator.next())
                            {
                                FilteredPartition filtered = FilteredPartition.create(partition);
                                if (filtered.hasRows() || command.selectsFullPartition())
                                    value.add(filtered);
                            }
                        }
                        result.put(fragment.txnDataName(), value);
                    }
                    return result;
                }));
            });

        });
        return results;
    }

    private AsyncChain<Data> readChains()
    {
        // TODO (expected): use normal query nano time
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();

        List<AsyncChain<Data>> results = new ArrayList<>(readChains(requestTime));
        if (txnId.is(Write))
            askShardsOfWrittenKeys(results);
        if (results.isEmpty())
            return AsyncChains.success(new TxnData());

        if (results.size() == 1)
            return results.get(0);

        return AsyncChains.reduce(results, TxnData::mergeInto, new TxnData());
    }

    /**
     * Accord needs to hear from a replica of each key that is written which timestamp the write has to be newer than. The
     * replicas of the keys that are read say so with their answer.
     */
    private void askShardsOfWrittenKeys(List<AsyncChain<Data>> results)
    {
        Keys read = (Keys) txn.read().keys();
        Set<Shard> asked = new HashSet<>();
        for (Key key : (Keys) txn.keys())
        {
            Shard shard = executeTopology.forKey(key.toUnseekable());
            if (!read.contains(key) && asked.add(shard))
                results.add(new ShardCallback(shard).ask());
        }
    }

    /**
     * Waits for the answer of one replica
     */
    private class ShardCallback implements Callback<ReadReply>
    {
        private final Shard shard;
        private final AtomicInteger pending;
        private final AsyncResult.Settable<Data> result = AsyncResults.settable();

        ShardCallback(Shard shard)
        {
            this.shard = shard;
            this.pending = new AtomicInteger(shard.nodes.size());
        }

        AsyncChain<Data> ask()
        {
            for (Node.Id to : shard.nodes)
            {
                InetAddressAndPort endpoint = endpointMapper.mappedEndpointOrNull(to);
                if (endpoint == null)
                {
                    onFailure(to, null);
                    continue;
                }
                if (contacted != null)
                    contacted.add(endpoint);
                node.send(to, new StableThenRead(commitKind(), to, allTopologies, txnId, txn, route, executeAt, deps), executor, this, null);
            }
            return result.chain();
        }

        @Override
        public void onSuccess(Node.Id from, ReadReply reply)
        {
            if (reply.isOk() && isAvailable((ReadOk) reply))
            {
                maybeUpdateUniqueHlc(((ReadOk) reply).uniqueHlc);
                result.trySuccess(new TxnData());
            }
            else if (reply == InsufficientAndWaiting)
            {
                sendMaximalCommit(from);
            }
            else if (reply.isFinal())
            {
                onFailure(from, null);
            }
        }

        // the answer is for all keys that the replica has
        private boolean isAvailable(ReadOk ok)
        {
            return ok.unavailable == null || !ok.unavailable.intersects(shard.range);
        }

        @Override
        public void onFailure(Node.Id from, @Nullable Throwable failure)
        {
            if (pending.decrementAndGet() == 0)
                result.tryFailure(Exhausted.exhausted(node.agent(), txnId, route.homeKey(), null));
        }

        @Override
        public boolean onCallbackFailure(Node.Id from, Throwable failure)
        {
            result.tryFailure(failure);
            return true;
        }
    }

    /*
     * Any nodes not contacted for read need to be sent commits
     */
    @Override
    public void notifyOfInitialContacts(EndpointsForToken fullDataRequests, EndpointsForToken transientRequests, EndpointsForToken digestRequests)
    {
        if (readsCurrentlyUnderConstruction == null)
            return;

        for (int i = 0; i < fullDataRequests.size(); i++)
            contacted.add(fullDataRequests.endpoint(i));
        for (int i = 0; i < transientRequests.size(); i++)
            contacted.add(transientRequests.endpoint(i));
        for (int i = 0; i < digestRequests.size(); i++)
            contacted.add(digestRequests.endpoint(i));
        if (readsCurrentlyUnderConstruction.decrementAndGet() == 0)
            sendStableToUncontacted();
    }

    private void sendStableToUncontacted()
    {
        for (Node.Id to : executeTopology.nodes())
        {
            InetAddressAndPort endpoint = endpointMapper.mappedEndpointOrNull(to);
            if (endpoint != null && !contacted.contains(endpoint))
                node.send(to, new Commit(commitKind(), to, allTopologies, txnId, txn, route, Ballot.ZERO, executeAt, deps), null);
        }
    }

    public void start()
    {
        if (coordinateTopology != executeTopology)
        {
            for (Node.Id to : allTopologies.nodes())
            {
                if (!executeTopology.contains(to))
                    node.send(to, new Commit(commitKind(), to, allTopologies, txnId, txn, route, Ballot.ZERO, executeAt, deps), null);
            }
        }
        AsyncChain<Data> result;
        if (updateKind == AccordUpdate.Kind.UNRECOVERABLE_REPAIR)
        {
            result = executeUnrecoverableRepairUpdate();
        }
        else
        {
            try
            {
                result = readChains();
            }
            catch (UnknownMigrationStateException e)
            {
                callback.accept(null, e);
                return;
            }
        }

        result.begin((data, failure) -> {
            if (failure == null)
            {
                long uniqueHlc = this.uniqueHlc;
                Timestamp executeAt = this.executeAt;
                if (txnId.is(Txn.Kind.Write) && uniqueHlc != 0)
                {
                    Invariants.require(uniqueHlc > executeAt.hlc());
                    executeAt = new TimestampWithUniqueHlc(executeAt, uniqueHlc);
                }
                Writes writes;
                Result queryResult;
                try
                {
                    writes = txnId.is(Write) ? txn.execute(txnId, executeAt, data) : null;
                    queryResult = txn.result(txnId, executeAt, data);
                }
                catch (Throwable t)
                {
                    callback.accept(null, t);
                    return;
                }
                ((CoordinationAdapter)node.coordinationAdapter(txnId, Standard)).persist(node, executor, executes, route, ballot, CoordinationFlags.none(), txnId, txn, executeAt, deps, writes, queryResult, callback);
            }
            else
            {
                callback.accept(null, failure);
            }
        });
    }

    private Commit.Kind commitKind()
    {
        if (!sendMinimal())
            return Kind.StableWithTxnAndDeps;

        switch (path)
        {
            default: throw UnhandledEnum.unknown(path);
            case FAST: return Kind.StableFastPath;
            case MEDIUM: return Kind.StableMediumPath;
            case SLOW: return Kind.StableSlowPath;
            // a replica that has promised the recovery refuses StableFastPath
            case RECOVER: return Kind.StableWithTxnAndDeps;
        }
    }

    private AsyncChain<Data> executeUnrecoverableRepairUpdate()
    {
        return AsyncChains.chain(Stage.ACCORD_MIGRATION.executor(), () -> {
            UnrecoverableRepairUpdate repairUpdate = (UnrecoverableRepairUpdate)txn.update();
            // TODO (expected): We should send the read in the same message as the commit. This requires refactor ReadData.Kind so that it doesn't specify the ordinal encoding
            // and can be extended similar to MessageType which allows additional types not from Accord to be added
            // This commit won't necessarily execute before the interop read repair message so there could be an insufficient which is fine
            for (Node.Id to : executeTopology.nodes())
                    node.send(to, new Commit(commitKind(), to, allTopologies, txnId, txn, route, Ballot.ZERO, executeAt, deps), null);
            repairUpdate.runBRR(AccordInteropExecution.this);
            return new TxnData();
        });
    }

    @Override
    public boolean isEventuallyConsistent()
    {
        return false;
    }

    @Override
    public ReadCommand maybeAllowOutOfRangeReads(ReadCommand readCommand, ConsistencyLevel cl)
    {
        // We always reconcile the replies here. A read from a single replica, whose consistency level is ONE, only asks for more
        // data for this, so it must filter like the first read.
        // Really just want to enable allowPotentialTxnConflicts without changing anything else
        // but didn't want to add another method for constructing a modified read command
        if (readCommand instanceof SinglePartitionReadCommand)
            return ((SinglePartitionReadCommand)readCommand).withTransactionalSettings(false, readCommand.nowInSec());
        else
        {
            PartitionRangeReadCommand rangeCommand = ((PartitionRangeReadCommand)readCommand);
            return rangeCommand.withTransactionalSettings(readCommand.nowInSec(), rangeCommand.dataRange().keyRange(), true, false);
        }
    }

    // Provide request callbacks with a way to send maximal commits on Insufficient responses
    public void sendMaximalCommit(Id to)
    {
        node.send(to, new Commit(Kind.StableWithTxnAndDeps, to, allTopologies, txnId, txn, route, ballot, executeAt, deps), null);
    }

    public void maybeUpdateUniqueHlc(long uniqueHlc)
    {
        if (txnId.is(Txn.Kind.Write) && uniqueHlc > 0)
        {
            Invariants.require(uniqueHlc > executeAt.hlc());
            UNIQUE_HLC_UPDATER.accumulateAndGet(this, uniqueHlc, Math::max);
        }
    }
}
