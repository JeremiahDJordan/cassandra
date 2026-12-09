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
package org.apache.cassandra.db;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.statements.SelectOptions;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PurgeFunction;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.transform.BasePartitions;
import org.apache.cassandra.db.transform.BaseRows;
import org.apache.cassandra.db.transform.RTBoundCloser;
import org.apache.cassandra.db.transform.RTBoundValidator;
import org.apache.cassandra.db.transform.RTBoundValidator.Stage;
import org.apache.cassandra.db.transform.StoppingTransformation;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.UnknownIndexException;
import org.apache.cassandra.guardrails.DefaultGuardrail;
import org.apache.cassandra.guardrails.Guardrails;
import org.apache.cassandra.guardrails.Threshold;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaProvider;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.read.TrackingRowIterator;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.collect.Iterables.any;
import static com.google.common.collect.Iterables.filter;
import static org.apache.cassandra.db.partitions.UnfilteredPartitionIterators.MergeListener.NOOP;
import static org.apache.cassandra.utils.MonotonicClock.approxTime;

/**
 * General interface for storage-engine read commands (common to both range and
 * single partition commands).
 * <p>
 * This contains all the informations needed to do a local read.
 */
public abstract class ReadCommand extends AbstractReadQuery
{
    private static final int TEST_ITERATION_DELAY_MILLIS = Integer.parseInt(System.getProperty("cassandra.test.read_iteration_delay_ms", "0"));

    protected static final Logger logger = LoggerFactory.getLogger(ReadCommand.class);
    public static final IVersionedSerializer<ReadCommand> serializer = new Serializer();

    private final Kind kind;

    private final boolean isDigestQuery;
    private final boolean acceptsTransient;
    // if a digest query, the version for which the digest is expected. Ignored if not a digest.
    private int digestVersion;

    @Nullable
    protected final Index.QueryPlan indexQueryPlan;

    /**
     * Whether this node is missing an index that this command was built with: the index the command names, an index its
     * hints include, or an index for an expression of its row filter that only an index can evaluate (see
     * {@link RowFilter#hasIndexOnlyOperator()}).
     * This isn't serialized: {@link Serializer#deserialize} sets it.
     */
    private boolean missingIndex;

    private Supplier<ExecutionInfo> executionInfoSupplier = ExecutionInfo.EMPTY_SUPPLIER;

    protected static abstract class SelectionDeserializer
    {
        public abstract ReadCommand deserialize(DataInputPlus in,
                                                int version,
                                                boolean isDigest,
                                                int digestVersion,
                                                boolean acceptsTransient,
                                                TableMetadata metadata,
                                                int nowInSec,
                                                ColumnFilter columnFilter,
                                                RowFilter rowFilter,
                                                DataLimits limits,
                                                Index.QueryPlan indexQueryPlan) throws IOException;
    }

    protected enum Kind
    {
        SINGLE_PARTITION (SinglePartitionReadCommand.selectionDeserializer),
        PARTITION_RANGE  (PartitionRangeReadCommand.selectionDeserializer),
        MULTI_RANGE      (MultiRangeReadCommand.selectionDeserializer);

        private final SelectionDeserializer selectionDeserializer;

        Kind(SelectionDeserializer selectionDeserializer)
        {
            this.selectionDeserializer = selectionDeserializer;
        }
    }

    protected ReadCommand(Kind kind,
                          boolean isDigestQuery,
                          int digestVersion,
                          boolean acceptsTransient,
                          TableMetadata metadata,
                          int nowInSec,
                          ColumnFilter columnFilter,
                          RowFilter rowFilter,
                          DataLimits limits,
                          Index.QueryPlan indexQueryPlan)
    {
        super(metadata, nowInSec, columnFilter, rowFilter, limits);
        if (acceptsTransient && isDigestQuery)
            throw new IllegalArgumentException("Attempted to issue a digest response to transient replica");

        this.kind = kind;
        this.isDigestQuery = isDigestQuery;
        this.digestVersion = digestVersion;
        this.acceptsTransient = acceptsTransient;
        this.indexQueryPlan = indexQueryPlan;
    }

    protected abstract void serializeSelection(DataOutputPlus out, int version) throws IOException;
    protected abstract long selectionSerializedSize(int version);

    public abstract boolean isLimitedToOnePartition();

    /**
     * Whether this command is a single partition read
     *
     * @return true if the command is a single partition read, false otherwise
     */
    public boolean isSinglePartitionRead()
    {
        return kind == Kind.SINGLE_PARTITION;
    }

    public abstract boolean isRangeRequest();

    /**
     * Creates a new <code>ReadCommand</code> instance with new limits.
     *
     * @param newLimits the new limits
     * @return a new <code>ReadCommand</code> with the updated limits
     */
    public abstract ReadCommand withUpdatedLimit(DataLimits newLimits);

    /**
     * The configured timeout for this command.
     *
     * @return the configured timeout for this command.
     */
    public abstract long getTimeout(TimeUnit unit);

    /**
     * Whether this query is a digest one or not.
     *
     * @return Whether this query is a digest query.
     */
    public boolean isDigestQuery()
    {
        return isDigestQuery;
    }

    /**
     * If the query is a digest one, the requested digest version.
     *
     * @return the requested digest version if the query is a digest. Otherwise, this can return
     * anything.
     */
    public int digestVersion()
    {
        return digestVersion;
    }

    /**
     * Sets the digest version, for when digest for that command is requested.
     * <p>
     * Note that we allow setting this independently of setting the command as a digest query as
     * this allows us to use the command as a carrier of the digest version even if we only call
     * setIsDigestQuery on some copy of it.
     *
     * @param digestVersion the version for the digest is this command is used for digest query..
     * @return this read command.
     */
    public ReadCommand setDigestVersion(int digestVersion)
    {
        this.digestVersion = digestVersion;
        return this;
    }

    /**
     * @return Whether this query expects only a transient data response, or a full response
     */
    public boolean acceptsTransient()
    {
        return acceptsTransient;
    }

    /**
     * Index query plan chosen for this query. Can be null.
     *
     * @return index query plan chosen for this query
     */
    @Override
    @Nullable
    public Index.QueryPlan indexQueryPlan()
    {
        return indexQueryPlan;
    }

    /**
     * @return {@code true} if this command uses index-based filtering, {@code false} otherwise
     */
    public boolean usesIndexFiltering()
    {
        return indexQueryPlan != null && indexQueryPlan.usesIndexFiltering();
    }

    @Override
    public boolean isTopK()
    {
        return indexQueryPlan != null && indexQueryPlan.isTopK();
    }

    /**
     * @return {@code true} if this command is a BM25 request, {@code false} otherwise
     */
    public boolean isBM25()
    {
        return indexQueryPlan != null && indexQueryPlan.isBM25();
    }

    /**
     * @return {@code true} if this command only queries a single partition, {@code false} otherwise.
     */
    public abstract boolean isSinglePartition();

    @Override
    public ExecutionInfo executionInfo()
    {
        return executionInfoSupplier.get();
    }

    /**
     * The clustering index filter this command to use for the provided key.
     * <p>
     * Note that that method should only be called on a key actually queried by this command
     * and in practice, this will almost always return the same filter, but for the sake of
     * paging, the filter on the first key of a range command might be slightly different.
     *
     * @param key a partition key queried by this command.
     *
     * @return the {@code ClusteringIndexFilter} to use for the partition of key {@code key}.
     */
    public abstract ClusteringIndexFilter clusteringIndexFilter(DecoratedKey key);

    /**
     * Returns a copy of this command.
     *
     * @return a copy of this command.
     */
    public abstract ReadCommand copy();

    /**
     * Returns a copy of this command with acceptsTransient set to true.
     */
    public ReadCommand copyAsTransientQuery(Replica replica)
    {
        Preconditions.checkArgument(replica.isTransient(),
                                    "Can't make a transient request on a full replica: " + replica);
        return copyAsTransientQuery();
    }

    /**
     * Returns a copy of this command with acceptsTransient set to true.
     */
    public ReadCommand copyAsTransientQuery(Iterable<Replica> replicas)
    {
        if (any(replicas, Replica::isFull))
            throw new IllegalArgumentException("Can't make a transient request on full replicas: " + Iterables.toString(filter(replicas, Replica::isFull)));
        return copyAsTransientQuery();
    }

    protected abstract ReadCommand copyAsTransientQuery();

    /**
     * Returns a copy of this command with isDigestQuery set to true.
     */
    public ReadCommand copyAsDigestQuery(Replica replica)
    {
        Preconditions.checkArgument(replica.isFull(),
                                    "Can't make a digest request on a transient replica " + replica);
        return copyAsDigestQuery();
    }

    /**
     * Returns a copy of this command with isDigestQuery set to true.
     */
    public ReadCommand copyAsDigestQuery(Iterable<Replica> replicas)
    {
        if (any(replicas, Replica::isTransient))
            throw new IllegalArgumentException("Can't make a digest request on a transient replica " + Iterables.toString(filter(replicas, Replica::isTransient)));

        return copyAsDigestQuery();
    }

    protected abstract ReadCommand copyAsDigestQuery();

    @VisibleForTesting
    public abstract UnfilteredPartitionIterator queryStorage(ColumnFamilyStore cfs, ReadExecutionController executionController);

    /**
     * Lowers the oldest unrepaired tombstone of the controller to the min local deletion time of the memtable data and
     * unrepaired sstables that may hold the data this command reads.
     */
    protected abstract void updateMinOldestUnrepairedTombstone(ColumnFamilyStore cfs, ReadExecutionController executionController);

    /**
     * Whether the underlying {@code ClusteringIndexFilter} is reversed or not.
     *
     * @return whether the underlying {@code ClusteringIndexFilter} is reversed or not.
     */
    public abstract boolean isReversed();

    @SuppressWarnings("resource")
    public ReadResponse createResponse(UnfilteredPartitionIterator iterator, RepairedDataInfo rdi)
    {
        // validate that the sequence of RT markers is correct: open is followed by close, deletion times for both
        // ends equal, and there are no dangling RT bound in any partition.
        iterator = RTBoundValidator.validate(iterator, Stage.PROCESSED, true);

        return isDigestQuery()
               ? ReadResponse.createDigestResponse(iterator, this)
               : ReadResponse.createDataResponse(iterator, this, rdi);
    }

    public DataLimits.Counter createLimitedCounter(boolean assumeLiveData)
    {
        return limits().newCounter(nowInSec(), assumeLiveData, selectsFullPartition(), metadata().enforceStrictLiveness()).onlyCount();
    }

    public DataLimits.Counter createUnlimitedCounter(boolean assumeLiveData)
    {
        return DataLimits.NONE.newCounter(nowInSec(), assumeLiveData, selectsFullPartition(), metadata().enforceStrictLiveness());
    }

    long indexSerializedSize(int version)
    {
        return null != indexQueryPlan
             ? IndexMetadata.serializer.serializedSize(indexQueryPlan.getFirst().getIndexMetadata(), version)
             : 0;
    }

    public Index getIndex(ColumnFamilyStore cfs)
    {
        return null != indexQueryPlan
             ? indexQueryPlan.getFirst()
             : null;
    }

    static Index.QueryPlan findIndexQueryPlan(TableMetadata table, RowFilter rowFilter)
    {
        if (table.indexes.isEmpty() || rowFilter.isEmpty())
            return null;

        ColumnFamilyStore cfs = Keyspace.openAndGetStore(table);

        return cfs.indexManager.getBestIndexQueryPlanFor(rowFilter);
    }

    @Override
    public void maybeValidateIndexes()
    {
        if (null != indexQueryPlan)
            indexQueryPlan.validate(this);
    }

    @Override
    public void validateSelectOptions(SelectOptions selectOptions, QueryState queryState)
    {
        selectOptions.validate(queryState, metadata(), limits().count(), IndexRegistry.obtain(metadata()), indexQueryPlan);
    }

    /**
     * Executes this command on the local host.
     *
     * @param executionController the execution controller spanning this command
     *
     * @return an iterator over the result of executing this command locally.
     */
    @SuppressWarnings("resource") // The result iterator is closed upon exceptions (we know it's fine to potentially not close the intermediary
                                  // iterators created inside the try as long as we do close the original resultIterator), or by closing the result.
    public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
    {
        long startTimeNanos = System.nanoTime();

        ColumnFamilyStore cfs = Keyspace.openAndGetStore(metadata());

        Index.Searcher searcher = null;
        if (indexQueryPlan != null)
        {
            cfs.indexManager.checkQueryability(indexQueryPlan);
            searcher = indexQueryPlan.searcherFor(this);

            // trace the index(es) used for the query
            if (Tracing.isTracing())
            {
                Set<Index> indexes = indexQueryPlan.getIndexes();
                if (indexes.size() == 1)
                {
                    String indexName = indexes.iterator().next().getIndexMetadata().name;
                    Tracing.trace("Executing read on {}.{} using index {}",
                                  cfs.metadata.keyspace, cfs.metadata.name, indexName);
                }
                else
                {
                    Tracing.trace("Executing read on {}.{} using indexes {}",
                                  cfs.metadata.keyspace, cfs.metadata.name, Index.joinNames(indexes));
                }
            }
        }
        // a read must use all its included indexes, and other indexes may evaluate it differently
        else if (rowFilter().indexHints.includesUnknownIndex
                 || (missingIndex ? rowFilter().hasIndexOnlyOperator() : rowFilter().requiresIndex()))
        {
            throw new IndexNotAvailableException(metadata());
        }

        Context context = Context.from(this);

        // Prepare the monitorable execution info, which will be null if it's deferred to the index
        ReadCommandExecutionInfo executionInfo = setupExecutionInfo(searcher);

        // Searchers lower the controller's value as they read the base table through it. It starts from the sources
        // of the queried partition or range, for searchers that read the base table another way
        if (null != searcher && cfs.onlyPurgeRepairedTombstones())
            updateMinOldestUnrepairedTombstone(cfs, executionController);

        var storageTarget = (null == searcher) ? queryStorage(cfs, executionController)
                                               : searchStorage(searcher, executionController);

        UnfilteredPartitionIterator iterator = Transformation.apply(storageTarget, new TrackingRowIterator(context));
        iterator = RTBoundValidator.validate(iterator, Stage.MERGED, false);

        try
        {
            iterator = maybeSlowDownForTesting(iterator);
            iterator = withQueryCancellation(iterator);
            iterator = withReadObserver(iterator);
            iterator = RTBoundValidator.validate(withoutPurgeableTombstones(iterator, cfs, executionController), Stage.PURGED, false);
            iterator = withMetricsRecording(iterator, cfs.metric, startTimeNanos, executionController);
            if (executionInfo != null)
                iterator = executionInfo.countFetched(iterator, nowInSec());

            // If we've used a 2ndary index, we know the result already satisfy the primary expression used, so
            // no point in checking it again.
            RowFilter filter = (null == searcher) ? rowFilter() : indexQueryPlan.postIndexQueryFilter();

            /*
             * TODO: We'll currently do filtering by the rowFilter here because it's convenient. However,
             * we'll probably want to optimize by pushing it down the layer (like for dropped columns) as it
             * would be more efficient (the sooner we discard stuff we know we don't care, the less useless
             * processing we do on it).
             */
            iterator = filter.filter(iterator, nowInSec());

            // GROUP BY limits can read a row that they don't return, RTBoundCloser needs to know about it
            RTBoundCloser.LastReadRow lastReadRow = null;
            if (limits().isGroupByLimit())
            {
                lastReadRow = new RTBoundCloser.LastReadRow();
                iterator = Transformation.apply(iterator, lastReadRow);
            }

            // apply the limits/row counter; this transformation is stopping and would close the iterator as soon
            // as the count is observed; if that happens in the middle of an open RT, its end bound will not be included.
            // If tracking repaired data, the counter is needed for overreading repaired data, otherwise we can
            // optimise the case where this.limit = DataLimits.NONE which skips an unnecessary transform
            if (executionController.isTrackingRepairedStatus())
            {
                DataLimits.Counter limit =
                limits().newCounter(nowInSec(), false, selectsFullPartition(), metadata().enforceStrictLiveness());
                iterator = limit.applyTo(iterator);
                // ensure that a consistent amount of repaired data is read on each replica. This causes silent
                // overreading from the repaired data set, up to limits(). The extra data is not visible to
                // the caller, only iterated to produce the repaired data digest.
                iterator = executionController.getRepairedDataInfo().extend(iterator, limit);
            }
            else
            {
                iterator = limits().filter(iterator, nowInSec(), selectsFullPartition());
            }

            // because of the above, we need to append an artifical end bound if the source iterator was stopped short by a counter.
            iterator = RTBoundCloser.close(iterator, lastReadRow);

            if (executionInfo != null)
                iterator = executionInfo.countReturned(iterator, nowInSec());

            return iterator;
        }
        catch (RuntimeException | Error e)
        {
            iterator.close();
            throw e;
        }
    }

    public UnfilteredPartitionIterator withReadObserver(UnfilteredPartitionIterator partitions)
    {
        ReadObserver observer = ReadObserverFactory.instance.create(this.metadata());

        // skip if observer is disabled
        if (observer == ReadObserver.NO_OP)
            return partitions;

        class ReadObserverTransformation extends Transformation<UnfilteredRowIterator>
        {
            @Override
            protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
            {
                observer.onPartition(partition.partitionKey(), partition.partitionLevelDeletion());
                return Transformation.apply(partition, this);
            }

            @Override
            protected Row applyToStatic(Row row)
            {
                if (!row.isEmpty())
                    observer.onStaticRow(row);
                return row;
            }

            @Override
            protected Row applyToRow(Row row)
            {
                observer.onUnfiltered(row);
                return row;
            }

            @Override
            protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                observer.onUnfiltered(marker);
                return marker;
            }

            @Override
            protected void onClose()
            {
                observer.onComplete();
            }
        }

        return Transformation.apply(partitions, new ReadObserverTransformation());
    }

    public UnfilteredPartitionIterator searchStorage(Index.Searcher searcher, ReadExecutionController executionController)
    {
        return searcher.search(executionController);
    }

    protected abstract void recordReadRequest(TableMetrics metric);
    protected abstract void recordReadLatency(TableMetrics metric, long latencyNanos);

    public ReadExecutionController executionController(boolean trackRepairedStatus)
    {
        return ReadExecutionController.forCommand(this, trackRepairedStatus);
    }

    /**
     * Allow to post-process the result of the query after it has been reconciled on the coordinator
     * but before it is passed to the CQL layer to return the ResultSet.
     *
     * See CASSANDRA-8717 for why this exists.
     */
    public PartitionIterator postReconciliationProcessing(PartitionIterator result)
    {
        return indexQueryPlan == null ? result : indexQueryPlan.postProcessor(this).apply(result);
    }

    @Override
    public PartitionIterator executeInternal(ReadExecutionController controller)
    {
        return postReconciliationProcessing(UnfilteredPartitionIterators.filter(executeLocally(controller), nowInSec()));
    }

    public ReadExecutionController executionController()
    {
        return ReadExecutionController.forCommand(this, false);
    }

    /**
     * Whether tombstone guardrail ({@link Guardrails#scannedTombstones} should be respected for this query.
     *
     * @return {@code true} if the tombstone thresholds should be respected for the query. If {@code false}, no
     * tombstone warning will ever be logged, and the query will never fail due to tombstones.
     */
    protected boolean shouldRespectTombstoneThresholds()
    {
        return !SchemaConstants.isLocalSystemKeyspace(ReadCommand.this.metadata().keyspace);
    }

    /**
     * The number of tombstones that the read counts for a row, static or not, or a range tombstone marker
     * ({@link #withMetricsRecording}): one for each cell of a row that isn't live, or, for a row without such cells and
     * without live data, one for its deletion or expired primary key liveness; one for a marker.
     */
    public static int countedTombstones(Unfiltered unfiltered, int nowInSec, boolean enforceStrictLiveness)
    {
        if (!unfiltered.isRow())
            return 1;

        Row row = (Row) unfiltered;
        return countedRowTombstones(row, nowInSec, row.hasLiveData(nowInSec, enforceStrictLiveness));
    }

    private static int countedRowTombstones(Row row, int nowInSec, boolean hasLiveData)
    {
        int tombstones = 0;
        for (Cell<?> cell : row.cells())
            if (!cell.isLive(nowInSec))
                tombstones++;

        // a row without tombstone cells counts one for its primary key deletion
        if (tombstones == 0
            && !hasLiveData
            && !row.primaryKeyLivenessInfo().isLive(nowInSec)
            && row.hasDeletion(nowInSec))
            tombstones = 1;

        return tombstones;
    }

    /**
     * Wraps the provided iterator so that metrics on what is scanned by the command are recorded.
     * This also log warning/trow TombstoneOverwhelmingException if appropriate.
     * <p>
     * It also counts the tombstones that an index searcher scans and doesn't return
     * ({@link ReadExecutionController#scannedTombstones()}), so that the thresholds and metrics see one total.
     */
    private UnfilteredPartitionIterator withMetricsRecording(UnfilteredPartitionIterator iter,
                                                             final TableMetrics metric,
                                                             final long startTimeNanos,
                                                             ReadExecutionController executionController)
    {
        class MetricRecording extends Transformation<UnfilteredRowIterator> implements ReadExecutionController.ScannedTombstones
        {
            private final boolean enforceStrictLiveness = metadata().enforceStrictLiveness();

            private int liveRows = 0;
            private final Threshold.GuardedCounter tombstones = createTombstoneCounter();

            private DecoratedKey currentKey;

            private Threshold.GuardedCounter createTombstoneCounter()
            {
                Threshold guardrail = shouldRespectTombstoneThresholds()
                                                ? Guardrails.scannedTombstones
                                                : DefaultGuardrail.DefaultThreshold.NEVER_TRIGGERED;
                return guardrail.newCounter(() -> ReadCommand.this.toCQLString(Redaction.REDACT), false, null);
            }

            private MetricRecording()
            {
                recordReadRequest(metric);
                executionController.setScannedTombstones(this);
            }

            @Override
            public UnfilteredRowIterator applyToPartition(UnfilteredRowIterator iter)
            {
                currentKey = iter.partitionKey();
                return Transformation.apply(iter, this);
            }

            @Override
            public Row applyToStatic(Row row)
            {
                return applyToRow(row);
            }

            @Override
            public Row applyToRow(Row row)
            {
                boolean hasLiveData = row.hasLiveData(ReadCommand.this.nowInSec(), enforceStrictLiveness);
                int rowTombstones = countedRowTombstones(row, ReadCommand.this.nowInSec(), hasLiveData);
                for (int i = 0; i < rowTombstones; i++)
                    countTombstone(currentKey, row.clustering());

                if (hasLiveData)
                    ++liveRows;

                return row;
            }

            @Override
            public RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                countTombstone(currentKey, marker.clustering());
                return marker;
            }

            @Override
            public void countDropped(DecoratedKey partitionKey, Unfiltered dropped)
            {
                int droppedNow = countedTombstones(dropped, ReadCommand.this.nowInSec(), enforceStrictLiveness);
                for (int i = 0; i < droppedNow; i++)
                    countTombstone(partitionKey, dropped.clustering());
            }

            @Override
            public void checkHeld(DecoratedKey partitionKey, Unfiltered held, long heldTombstones)
            {
                try
                {
                    tombstones.checkIncrement(heldTombstones);
                }
                catch (InvalidRequestException e)
                {
                    throw failOnTombstones(partitionKey, held.clustering());
                }
            }

            private void countTombstone(DecoratedKey partitionKey, ClusteringPrefix<?> clustering)
            {
                try
                {
                    tombstones.add(1);
                }
                catch (InvalidRequestException e)
                {
                    throw failOnTombstones(partitionKey, clustering);
                }
            }

            private TombstoneOverwhelmingException failOnTombstones(DecoratedKey partitionKey, ClusteringPrefix<?> clustering)
            {
                metric.tombstoneFailures.inc();
                return new TombstoneOverwhelmingException(tombstones.get(),
                                                          ReadCommand.this.toCQLString(Redaction.REDACT),
                                                          ReadCommand.this.metadata(),
                                                          partitionKey,
                                                          clustering);
            }

            @Override
            public void onClose()
            {
                recordReadLatency(metric, System.nanoTime() - startTimeNanos);
                metric.incLiveRows(liveRows);
                metric.incTombstones(tombstones.get(), tombstones.checkAndTriggerWarning());

                Tracing.trace("Read {} live rows and {} tombstone ones", liveRows, tombstones.get());
            }
        }

        return Transformation.apply(iter, new MetricRecording());
    }

    private class QueryCancellationChecker extends StoppingTransformation<UnfilteredRowIterator>
    {
        long lastCheckedAt = 0;

        @Override
        protected void attachTo(BasePartitions partitions)
        {
            Preconditions.checkArgument(this.partitions == null || this.partitions == partitions,
                                        "Attempted to attach 2nd different BasePartitions in StoppingTransformation; this is a bug.");
            this.partitions = partitions;
        }

        @Override
        protected void attachTo(BaseRows rows)
        {
            Preconditions.checkArgument(this.rows == null || this.rows == rows,
                                        "Attempted to attach 2nd different BaseRows in StoppingTransformation; this is a bug.");
            this.rows = rows;
        }

        @Override
        protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
        {
            maybeCancel();
            return Transformation.apply(partition, this);
        }

        @Override
        protected Row applyToRow(Row row)
        {
            maybeCancel();
            return row;
        }

        private void maybeCancel()
        {
            /*
             * The value returned by approxTime.now() is updated only every
             * {@link org.apache.cassandra.utils.MonotonicClock.SampledClock.CHECK_INTERVAL_MS}, by default 2 millis.
             * Since MonitorableImpl relies on approxTime, we don't need to check unless the approximate time has elapsed.
             */
            if (lastCheckedAt == approxTime.now())
                return;
            lastCheckedAt = approxTime.now();

            if (isAborted())
            {
                stop();
                throw new QueryCancelledException(ReadCommand.this);
            }
        }
    }

    private UnfilteredPartitionIterator withQueryCancellation(UnfilteredPartitionIterator iter)
    {
        return Transformation.apply(iter, new QueryCancellationChecker());
    }

    /**
     * A transformation used for simulating slow queries by tests.
     */
    @VisibleForTesting
    private static class DelayInjector extends Transformation<UnfilteredRowIterator>
    {
        @Override
        protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
        {
            FBUtilities.sleepQuietly(TEST_ITERATION_DELAY_MILLIS);
            return Transformation.apply(partition, this);
        }

        @Override
        protected Row applyToRow(Row row)
        {
            FBUtilities.sleepQuietly(TEST_ITERATION_DELAY_MILLIS);
            return row;
        }
    }

    private UnfilteredPartitionIterator maybeSlowDownForTesting(UnfilteredPartitionIterator iter)
    {
        if (TEST_ITERATION_DELAY_MILLIS > 0 && !SchemaConstants.isSystemKeyspace(metadata().keyspace))
            return Transformation.apply(iter, new DelayInjector());
        else
            return iter;
    }

    /**
     * Creates a message for this command.
     */
    public Message<ReadCommand> createMessage(boolean trackRepairedData)
    {
        return trackRepairedData
             ? Message.outWithFlags(verb(), this, MessageFlag.CALL_BACK_ON_FAILURE, MessageFlag.TRACK_REPAIRED_DATA)
             : Message.outWithFlag (verb(), this, MessageFlag.CALL_BACK_ON_FAILURE);
    }

    public abstract Verb verb();

    /**
     * The part of a response's data that its digest covers.
     */
    UnfilteredPartitionIterator digestedData(UnfilteredPartitionIterator data)
    {
        return data;
    }

    /**
     * Whether a source can drop cells that this read needs to tell whether a row exists. A source drops the cells of
     * the fetched but not queried columns that are older than its row's liveness info when that info can't expire (see
     * DeserializationHelper#dropsOlderNotQueriedCells). When a newer liveness info of another source supersedes it and
     * isn't live, whether the row exists depends on those cells (see #readAgain). That doesn't apply to a table that
     * enforces strict liveness, whose rows are dead without a live liveness info.
     * <p>
     * A replica only knows its own data: when its liveness info without TTL, superseded or not by a live one with a TTL,
     * made a source drop cells, or a read by name stopped at its live liveness info with a TTL without reading older
     * sources, and another replica has a newer liveness info with a TTL that has expired, the coordinator reconciles the
     * row without those cells, as in Apache Cassandra.
     */
    boolean mayNeedRowsReadAgain()
    {
        return !columnFilter().allFetchedColumnsAreQueried() && !metadata().enforceStrictLiveness();
    }

    /**
     * Whether a merged row may lack cells that its sources dropped (see #mayNeedRowsReadAgain), if one of its versions
     * had a liveness info that drops cells: its liveness info isn't live.
     */
    boolean mayNeedReadAgain(Row merged)
    {
        LivenessInfo liveness = merged.primaryKeyLivenessInfo();
        return !merged.isStatic() && !liveness.isEmpty() && !liveness.isLive(nowInSec());
    }

    /**
     * A listener for the merge of the sources of the given partition that reads again the rows that need it (see
     * #mayNeedReadAgain), or null if no row can need it.
     *
     * @param view the sources of the read, or null to select them again
     * @param rowTransformer the transformation of each source's rows, if any
     */
    UnfilteredRowIterators.MergeListener readAgainListener(ColumnFamilyStore cfs,
                                                           @Nullable ColumnFamilyStore.ViewFragment view,
                                                           @Nullable Function<Object, Transformation<BaseRowIterator<?>>> rowTransformer,
                                                           ReadExecutionController controller,
                                                           DecoratedKey partitionKey)
    {
        if (!mayNeedRowsReadAgain())
            return null;

        return new UnfilteredRowIterators.MergeListener()
        {
            @Override
            public void onMergedPartitionLevelDeletion(DeletionTime mergedDeletion, DeletionTime[] versions)
            {
            }

            @Override
            public Row onMergedRows(Row merged, Row[] versions)
            {
                if (!mayNeedReadAgain(merged))
                    return merged;

                for (Row version : versions)
                {
                    if (version != null && DeserializationHelper.dropsOlderNotQueriedCells(version.primaryKeyLivenessInfo()))
                        return readAgain(cfs, view, rowTransformer, controller, partitionKey, merged);
                }
                return merged;
            }

            @Override
            public void onMergedRangeTombstoneMarkers(RangeTombstoneMarker merged, RangeTombstoneMarker[] versions)
            {
            }

            @Override
            public void close()
            {
            }
        };
    }

    /**
     * Reads the given merged row again from all its sources with every column queried, so that no source drops any of
     * its cells, and returns it with this read's column filter applied. The read doesn't add to this read's repaired
     * data digest.
     */
    Row readAgain(ColumnFamilyStore cfs,
                  @Nullable ColumnFamilyStore.ViewFragment view,
                  @Nullable Function<Object, Transformation<BaseRowIterator<?>>> rowTransformer,
                  ReadExecutionController controller,
                  DecoratedKey partitionKey,
                  Row merged)
    {
        ClusteringIndexNamesFilter filter = new ClusteringIndexNamesFilter(FBUtilities.singleton(merged.clustering(), metadata().comparator), false);
        SinglePartitionReadCommand command = SinglePartitionReadCommand.create(metadata(), nowInSec(), partitionKey, ColumnFilter.all(metadata()), filter);
        ReadExecutionController readAgainController = controller.withoutRepairedDataTracking();
        try (UnfilteredRowIterator partition = view == null
                                               ? command.queryMemtableAndDisk(cfs, readAgainController)
                                               : command.queryMemtableAndDisk(cfs, view, rowTransformer, readAgainController))
        {
            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow())
                    return ((Row) unfiltered).filter(columnFilter(), metadata());
            }
        }
        finally
        {
            controller.updateMinOldestUnrepairedTombstone(readAgainController.oldestUnrepairedTombstone());
        }
        return merged;
    }

    // Skip purgeable tombstones. We do this because it's safe to do (post-merge of the memtable and sstable at least), it
    // can save us some bandwith, and avoid making us throw a TombstoneOverwhelmingException for purgeable tombstones (which
    // are to some extend an artefact of compaction lagging behind and hence counting them is somewhat unintuitive).
    protected UnfilteredPartitionIterator withoutPurgeableTombstones(UnfilteredPartitionIterator iterator,
                                                                     ColumnFamilyStore cfs,
                                                                     ReadExecutionController controller)
    {
        return Transformation.apply(iterator, new WithoutPurgeableTombstones(cfs, controller));
    }

    /**
     * The purge of {@link #withoutPurgeableTombstones} for one partition at a time, for an index searcher that holds,
     * drops or counts deletions before the read's own purge: a tombstone the read would purge isn't one it would count.
     * It must be created before the read starts. The function returns {@code null}, after closing the partition, if
     * nothing is left of it.
     */
    public UnaryOperator<UnfilteredRowIterator> partitionPurger(ColumnFamilyStore cfs, ReadExecutionController controller)
    {
        WithoutPurgeableTombstones purge = new WithoutPurgeableTombstones(cfs, controller);
        return purge::applyToPartition;
    }

    private class WithoutPurgeableTombstones extends PurgeFunction
    {
        private final ReadExecutionController controller;

        private WithoutPurgeableTombstones(ColumnFamilyStore cfs, ReadExecutionController controller)
        {
            super(nowInSec(), cfs.gcBefore(nowInSec()), controller.oldestUnrepairedTombstone(),
                  cfs.onlyPurgeRepairedTombstones(),
                  metadata().enforceStrictLiveness());
            this.controller = controller;
        }

        // Index searches, and writes to the memtables the read opened, lower the controller's value after this is created
        @Override
        protected int oldestUnrepairedTombstone()
        {
            return controller.oldestUnrepairedTombstone();
        }

        protected LongPredicate getPurgeEvaluator()
        {
            return time -> true;
        }

        @Override
        protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
        {
            return super.applyToPartition(partition);
        }
    }

    @SuppressWarnings("resource") // resultant iterators are closed by their callers
    InputCollector<UnfilteredRowIterator> iteratorsForPartition(ColumnFamilyStore.ViewFragment view, ReadExecutionController controller)
    {
        final BiFunction<List<UnfilteredRowIterator>, RepairedDataInfo, UnfilteredRowIterator> merge =
            (unfilteredRowIterators, repairedDataInfo) -> {
                UnfilteredRowIterator repaired = UnfilteredRowIterators.merge(unfilteredRowIterators);
                return repairedDataInfo.withRepairedDataInfo(repaired);
            };

        // For single partition reads, after reading up to the command's DataLimit nothing extra is required.
        // The merged & repaired row iterator will be consumed until it's exhausted or the RepairedDataInfo's
        // internal counter is satisfied
        final Function<UnfilteredRowIterator, UnfilteredPartitionIterator> postLimitPartitions =
            (rows) -> EmptyIterators.unfilteredPartition(metadata());
        return new InputCollector<>(view, controller, merge, postLimitPartitions);
    }

    @SuppressWarnings("resource") // resultant iterators are closed by their callers
    InputCollector<UnfilteredPartitionIterator> iteratorsForRange(ColumnFamilyStore.ViewFragment view, ReadExecutionController controller)
    {
        final BiFunction<List<UnfilteredPartitionIterator>, RepairedDataInfo, UnfilteredPartitionIterator> merge =
            (unfilteredPartitionIterators, repairedDataInfo) -> {
                UnfilteredPartitionIterator repaired = UnfilteredPartitionIterators.merge(unfilteredPartitionIterators,
                                                                                          NOOP);
                return repairedDataInfo.withRepairedDataInfo(repaired);
            };

        // Uses identity function to provide additional partitions to be consumed after the command's
        // DataLimits are satisfied. The input to the function will be the iterator of merged, repaired partitions
        // which we'll keep reading until the RepairedDataInfo's internal counter is satisfied.
        return new InputCollector<>(view, controller, merge, Function.identity());
    }

    /**
     * Handles the collation of unfiltered row or partition iterators that comprise the
     * input for a query. Separates them according to repaired status and of repaired
     * status is being tracked, handles the merge and wrapping in a digest generator of
     * the repaired iterators.
     *
     * Intentionally not AutoCloseable so we don't mistakenly use this in ARM blocks
     * as this prematurely closes the underlying iterators
     */
    static class InputCollector<T extends AutoCloseable>
    {
        final RepairedDataInfo repairedDataInfo;
        private final boolean isTrackingRepairedStatus;
        Set<SSTableReader> repairedSSTables;
        BiFunction<List<T>, RepairedDataInfo, T> repairedMerger;
        Function<T, UnfilteredPartitionIterator> postLimitAdditionalPartitions;
        List<T> repairedIters;
        List<T> unrepairedIters;

        InputCollector(ColumnFamilyStore.ViewFragment view,
                       ReadExecutionController controller,
                       BiFunction<List<T>, RepairedDataInfo, T> repairedMerger,
                       Function<T, UnfilteredPartitionIterator> postLimitAdditionalPartitions)
        {
            this.repairedDataInfo = controller.getRepairedDataInfo();
            this.isTrackingRepairedStatus = controller.isTrackingRepairedStatus();

            if (isTrackingRepairedStatus)
            {
                for (SSTableReader sstable : view.sstables)
                {
                    if (considerRepairedForTracking(sstable))
                    {
                        if (repairedSSTables == null)
                            repairedSSTables = Sets.newHashSetWithExpectedSize(view.sstables.size());
                        repairedSSTables.add(sstable);
                    }
                }
            }
            if (repairedSSTables == null)
            {
                repairedIters = Collections.emptyList();
                unrepairedIters = new ArrayList<>(view.sstables.size());
            }
            else
            {
                repairedIters = new ArrayList<>(repairedSSTables.size());
                // when we're done collating, we'll merge the repaired iters and add the
                // result to the unrepaired list, so size that list accordingly
                unrepairedIters = new ArrayList<>((view.sstables.size() - repairedSSTables.size()) + Iterables.size(view.memtables) + 1);
            }
            this.repairedMerger = repairedMerger;
            this.postLimitAdditionalPartitions = postLimitAdditionalPartitions;
        }

        void addMemtableIterator(T iter)
        {
            unrepairedIters.add(iter);
        }

        void addSSTableIterator(SSTableReader sstable, T iter)
        {
            if (repairedSSTables != null && repairedSSTables.contains(sstable))
                repairedIters.add(iter);
            else
                unrepairedIters.add(iter);
        }

        @SuppressWarnings("resource") // the returned iterators are closed by the caller
        List<T> finalizeIterators(ColumnFamilyStore cfs, int nowInSec, int oldestUnrepairedTombstone)
        {
            if (repairedIters.isEmpty())
                return unrepairedIters;

            // merge the repaired data before returning, wrapping in a digest generator
            repairedDataInfo.prepare(cfs, nowInSec, oldestUnrepairedTombstone);
            T repairedIter = repairedMerger.apply(repairedIters, repairedDataInfo);
            repairedDataInfo.finalize(postLimitAdditionalPartitions.apply(repairedIter));
            unrepairedIters.add(repairedIter);
            return unrepairedIters;
        }

        boolean isEmpty()
        {
            return repairedIters.isEmpty() && unrepairedIters.isEmpty();
        }

        // For tracking purposes we consider data repaired if the sstable is either:
        // * marked repaired
        // * marked pending, but the local session has been committed. This reduces the window
        //   whereby the tracking is affected by compaction backlog causing repaired sstables to
        //   remain in the pending state
        // If an sstable is involved in a pending repair which is not yet committed, we mark the
        // repaired data info inconclusive, as the same data on other replicas may be in a
        // slightly different state.
        private boolean considerRepairedForTracking(SSTableReader sstable)
        {
            if (!isTrackingRepairedStatus)
                return false;

            UUID pendingRepair = sstable.getPendingRepair();
            if (pendingRepair != ActiveRepairService.NO_PENDING_REPAIR)
            {
                if (ActiveRepairService.instance.consistent.local.isSessionFinalized(pendingRepair))
                    return true;

                // In the edge case where compaction is backed up long enough for the session to
                // timeout and be purged by LocalSessions::cleanup, consider the sstable unrepaired
                // as it will be marked unrepaired when compaction catches up
                if (!ActiveRepairService.instance.consistent.local.sessionExists(pendingRepair))
                    return false;

                repairedDataInfo.markInconclusive();
            }

            return sstable.isRepaired();
        }

        void markInconclusive()
        {
            repairedDataInfo.markInconclusive();
        }

        public void close() throws Exception
        {
            FBUtilities.closeAll(unrepairedIters);
            FBUtilities.closeAll(repairedIters);
        }
    }

    @VisibleForTesting
    public static class Serializer implements IVersionedSerializer<ReadCommand>
    {
        private final SchemaProvider schema;

        public Serializer()
        {
            this(Schema.instance);
        }

        @VisibleForTesting
        public Serializer(SchemaProvider schema)
        {
            this.schema = Objects.requireNonNull(schema, "schema");
        }

        private static int digestFlag(boolean isDigest)
        {
            return isDigest ? 0x01 : 0;
        }

        private static boolean isDigest(int flags)
        {
            return (flags & 0x01) != 0;
        }

        private static boolean acceptsTransient(int flags)
        {
            return (flags & 0x08) != 0;
        }

        private static int acceptsTransientFlag(boolean acceptsTransient)
        {
            return acceptsTransient ? 0x08 : 0;
        }

        // We don't set this flag anymore, but still look if we receive a
        // command with it set in case someone is using thrift a mixed 3.0/4.0+
        // cluster (which is unsupported). This is also a reminder for not
        // re-using this flag until we drop 3.0/3.X compatibility (since it's
        // used by these release for thrift and would thus confuse things)
        private static boolean isForThrift(int flags)
        {
            return (flags & 0x02) != 0;
        }

        private static int indexFlag(boolean hasIndex)
        {
            return hasIndex ? 0x04 : 0;
        }

        private static boolean hasIndex(int flags)
        {
            return (flags & 0x04) != 0;
        }

        public void serialize(ReadCommand command, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(command.kind.ordinal());
            out.writeByte(
                    digestFlag(command.isDigestQuery())
                    | indexFlag(null != command.indexQueryPlan())
                    | acceptsTransientFlag(command.acceptsTransient())
            );
            if (command.isDigestQuery())
                out.writeUnsignedVInt(command.digestVersion());
            command.metadata().id.serialize(out);
            out.writeInt(command.nowInSec());
            ColumnFilter.serializer.serialize(command.columnFilter(), out, version);
            RowFilter.serializer.serialize(command.rowFilter(), out, version);
            DataLimits.serializer.serialize(command.limits(), out, version, command.metadata().comparator);
            if (null != command.indexQueryPlan)
                IndexMetadata.serializer.serialize(command.indexQueryPlan.getFirst().getIndexMetadata(), out, version);

            command.serializeSelection(out, version);
        }

        public ReadCommand deserialize(DataInputPlus in, int version) throws IOException
        {
            Kind kind = Kind.values()[in.readByte()];
            int flags = in.readByte();
            boolean isDigest = isDigest(flags);
            boolean acceptsTransient = acceptsTransient(flags);
            // Shouldn't happen or it's a user error (see comment above) but
            // better complain loudly than doing the wrong thing.
            if (isForThrift(flags))
                throw new IllegalStateException("Received a command with the thrift flag set. "
                                               + "This means thrift is in use in a mixed 3.0/3.X and 4.0+ cluster, "
                                               + "which is unsupported. Make sure to stop using thrift before "
                                               + "upgrading to 4.0");

            boolean hasIndex = hasIndex(flags);
            int digestVersion = isDigest ? (int)in.readUnsignedVInt() : 0;
            TableMetadata metadata = schema.getExistingTableMetadata(TableId.deserialize(in));
            int nowInSec = in.readInt();
            ColumnFilter columnFilter = ColumnFilter.serializer.deserialize(in, version, metadata);

            // add synthetic columns to the tablemetadata so we can serialize them in our response
            TableMetadata.Builder tmb = null;
            for (var it = columnFilter.fetchedColumns().regulars.simpleColumns(); it.hasNext(); )
            {
                var c = it.next();
                // synthetic columns sort first, so when we hit the first non-synthetic, we're done
                if (!c.isSynthetic())
                    break;
                assert c.sythenticSourceColumn != null;
                if (tmb == null)
                    tmb = metadata.unbuild();
                tmb.addColumn(c);
            }
            if (tmb != null)
                metadata = tmb.build();

            RowFilter rowFilter = RowFilter.serializer.deserialize(in, version, metadata);
            DataLimits limits = DataLimits.serializer.deserialize(in, version,  metadata.comparator);
            Index.QueryPlan indexQueryPlan = null;
            IndexMetadata index = hasIndex ? deserializeIndexMetadata(in, version, metadata) : null;
            boolean missingIndex = rowFilter.indexHints.includesUnknownIndex;
            if (hasIndex && !missingIndex)
            {
                SecondaryIndexManager indexManager = Keyspace.openAndGetStore(metadata).indexManager;
                Index.Group indexGroup = index == null ? null : indexManager.getIndexGroup(index);
                // a plan without the index of an expression that only an index can evaluate would drop the expression,
                // or fail to order by it
                if (indexGroup == null || !hasIndexesForIndexOnlyExpressions(rowFilter, indexManager, indexGroup))
                {
                    missingIndex = true;
                }
                else
                {
                    indexQueryPlan = indexGroup.queryPlanFor(rowFilter);
                    if (indexQueryPlan != null && !evaluatesIndexOnlyExpressions(indexQueryPlan, rowFilter, indexGroup))
                    {
                        indexQueryPlan = null;
                        missingIndex = true;
                    }
                }
            }

            ReadCommand command = kind.selectionDeserializer.deserialize(in, version, isDigest, digestVersion, acceptsTransient, metadata, nowInSec, columnFilter, rowFilter, limits, indexQueryPlan);
            command.missingIndex = missingIndex;
            return command;
        }

        private static boolean hasIndexesForIndexOnlyExpressions(RowFilter rowFilter, SecondaryIndexManager indexManager, Index.Group indexGroup)
        {
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (!expression.hasIndexOnlyOperator())
                    continue;

                // the plan of the named index's group orders the results, so that group must have an index for it
                boolean hasIndex = expression.isOrderingExpression()
                                   ? hasIndexInGroup(indexGroup, expression, rowFilter.indexHints)
                                   : indexManager.getBestIndexFor(expression, rowFilter.indexHints, Index.class).isPresent();
                if (!hasIndex)
                    return false;
            }
            return true;
        }

        /**
         * Whether the plan can evaluate each ":" expression: one it leaves to the row filter if the expression it leaves
         * has an analyzer, and any other with an index of the plan's group.
         */
        private static boolean evaluatesIndexOnlyExpressions(Index.QueryPlan plan, RowFilter rowFilter, Index.Group indexGroup)
        {
            List<RowFilter.Expression> postIndexExpressions = plan.postIndexQueryFilter().expressions();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (!expression.hasIndexOnlyOperator() || expression.isOrderingExpression())
                    continue;

                int residual = postIndexExpressions.indexOf(expression);
                boolean evaluated = residual >= 0
                                    ? !postIndexExpressions.get(residual).requiresIndex()
                                    : hasIndexInGroup(indexGroup, expression, rowFilter.indexHints);
                if (!evaluated)
                    return false;
            }
            return true;
        }

        private static boolean hasIndexInGroup(Index.Group indexGroup, RowFilter.Expression expression, IndexHints hints)
        {
            for (Index index : indexGroup.getIndexes())
            {
                if (!hints.excludes(index) && index.supportsExpression(expression))
                    return true;
            }
            return false;
        }

        private @Nullable IndexMetadata deserializeIndexMetadata(DataInputPlus in, int version, TableMetadata metadata) throws IOException
        {
            try
            {
                return IndexMetadata.serializer.deserialize(in, version, metadata);
            }
            catch (UnknownIndexException e)
            {
                logger.info("Couldn't find a defined index on {}.{} with the id {}. " +
                            "If an index was just created, this is likely due to the schema not " +
                            "being fully propagated. Local read will proceed without using the " +
                            "index, or fail as index not available if one of its expressions needs " +
                            "the index. Please wait for schema agreement after index creation.",
                            metadata.keyspace, metadata.name, e.indexId);
                return null;
            }
        }

        public long serializedSize(ReadCommand command, int version)
        {
            return 2 // kind + flags
                   + (command.isDigestQuery() ? TypeSizes.sizeofUnsignedVInt(command.digestVersion()) : 0)
                   + command.metadata().id.serializedSize()
                   + TypeSizes.sizeof(command.nowInSec())
                   + ColumnFilter.serializer.serializedSize(command.columnFilter(), version)
                   + RowFilter.serializer.serializedSize(command.rowFilter(), version)
                   + DataLimits.serializer.serializedSize(command.limits(), version, command.metadata().comparator)
                   + command.selectionSerializedSize(version)
                   + command.indexSerializedSize(version);
        }
    }

    @Nullable
    private ReadCommandExecutionInfo setupExecutionInfo(Index.Searcher searcher)
    {
        // if we have a searcher, it may use its own custom execution info instead of the generic one
        if (searcher != null)
        {
            Supplier<Monitorable.ExecutionInfo> searcherExecutionInfoSupplier = searcher.monitorableExecutionInfo();
            if (searcherExecutionInfoSupplier != null)
            {
                executionInfoSupplier = searcherExecutionInfoSupplier;
                return null;
            }
        }

        // if execution info is disabled, return null so we will keep using the default empty supplier
        if (!CassandraRelevantProperties.MONITORING_EXECUTION_INFO_ENABLED.getBoolean())
            return null;

        // otherwise, create and use the generic execution info
        ReadCommandExecutionInfo commandExecutionInfo = new ReadCommandExecutionInfo();
        executionInfoSupplier = () -> commandExecutionInfo;
        return commandExecutionInfo;
    }
}
