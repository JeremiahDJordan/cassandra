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

package org.apache.cassandra.index.sai.plan;

import java.io.IOError;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeComplexColumn;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.btree.BTree;

import io.netty.util.concurrent.FastThreadLocal;

public class StorageAttachedIndexSearcher implements Index.Searcher
{
    protected static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexSearcher.class);

    private static final int PARTITION_ROW_BATCH_SIZE = CassandraRelevantProperties.SAI_PARTITION_ROW_BATCH_SIZE.getInt();

    private final ReadCommand command;
    private final ColumnFamilyStore cfs;
    private final QueryController controller;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    private Plan plan;

    private static final FastThreadLocal<List<PrimaryKey>> nextKeys = new FastThreadLocal<>()
    {
        @Override
        protected List<PrimaryKey> initialValue()
        {
            return new ArrayList<>(PARTITION_ROW_BATCH_SIZE);
        }
    };

    public StorageAttachedIndexSearcher(ColumnFamilyStore cfs,
                                        TableQueryMetrics tableQueryMetrics,
                                        ReadCommand command,
                                        Orderer orderer,
                                        IndexFeatureSet indexFeatureSet)
    {
        this.command = command;
        this.cfs = cfs;
        this.queryContext = new QueryContext(command);
        this.controller = new QueryController(cfs, command, orderer, indexFeatureSet, queryContext, tableQueryMetrics);
        this.tableQueryMetrics = tableQueryMetrics;
    }

    @Override
    public ReadCommand command()
    {
        return command;
    }

    @VisibleForTesting
    public QueryContext queryContext()
    {
        return queryContext;
    }

    /**
     * Builds a Plan and stops. Leaves the controller in aborted state, and the Plan cannot be used to
     * execute the query as all its iterators will be closed. This is only useful for testing purposes.
     */
    @VisibleForTesting
    public Plan.RowsIteration buildPlan()
    {
        return (Plan.RowsIteration) controller.buildPlan();
    }

    @VisibleForTesting
    public void abort()
    {
        controller.abort();
    }

    @Override
    @SuppressWarnings("unchecked")
    public UnfilteredPartitionIterator search(ReadExecutionController executionController) throws RequestTimeoutException
    {
        int retries = 0;
        while (true)
        {
            try
            {
                FilterTree filterTree = analyzeFilter();
                maybeTriggerReferencedIndexesGuardrail(filterTree);

                plan = controller.buildPlan();

                Iterator<? extends PrimaryKey> keysIterator = controller.buildIterator(plan);

                // Can't check for `command.isTopK()` because the planner could optimize sorting out
                UnfilteredPartitionIterator result;
                Orderer ordering = plan.ordering();
                if (ordering == null)
                {
                    assert keysIterator instanceof KeyRangeIterator;
                    result = new ResultRetriever((KeyRangeIterator) keysIterator, filterTree, executionController);
                }
                else
                {
                    assert !(keysIterator instanceof KeyRangeIterator);
                    var scoredKeysIterator = (CloseableIterator<PrimaryKeyWithSortKey>) keysIterator;
                    var retriever = new ScoreOrderedResultRetriever(scoredKeysIterator, filterTree, controller,
                                                                    executionController, queryContext,
                                                                    command.nowInSec(),
                                                                    command.limits().count(),
                                                                    ordering.context.getDefinition());
                    result = new TopKProcessor(command).filter(retriever);
                }
                return CountReturnedTransformation.apply(result, queryContext, controller::finish);
            }
            catch (QueryView.Builder.MissingIndexException e)
            {
                // If an index was dropped while we were preparing the plan or between preparing the plan
                // and creating the result retriever, we can retry without that index,
                // because there may be other indexes that could be used to run the query.
                // And if there are no good indexes left, we'd get a good contextual request error message.
                if (e.isDropped && retries < 8)
                {
                    logger.debug("Index " + e.indexName + " dropped while preparing the query plan. Retrying.");
                    retries++;
                    continue;
                }

                // If we end up here, this is either a bug or a problem with an index (corrupted / missing components?).
                controller.abort();
                // Throwing IOError here because we want the coordinator to handle it as any other serious storage error
                // and report it up to the user as failed query. It is better to fail than to return an incomplete
                // result set.
                throw new IOError(e);
            }
            catch (Throwable t)
            {
                controller.abort();
                throw t;
            }
        }
    }

    private void maybeTriggerReferencedIndexesGuardrail(FilterTree filterTree)
    {
        if (!Guardrails.saiSSTableIndexesPerQuery.enabled())
            return;

        int numReferencedIndexes = filterTree.maxSSTableIndexesPerExpression(controller);

        if (Guardrails.saiSSTableIndexesPerQuery.failsOn(numReferencedIndexes, null))
        {
            String msg = String.format("Query %s attempted to read from too many indexes (%s) but max allowed is %s; " +
                                       "query aborted (see sai_sstable_indexes_per_query_fail_threshold)",
                                       command.toRedactedCQLString(),
                                       numReferencedIndexes,
                                       Guardrails.CONFIG_PROVIDER.getOrCreate(null).getSaiSSTableIndexesPerQueryFailThreshold());
            Tracing.trace(msg);
            MessageParams.add(ParamType.TOO_MANY_REFERENCED_INDEXES_FAIL, numReferencedIndexes);
            throw new QueryReferencingTooManyIndexesException(msg);
        }
        else if (Guardrails.saiSSTableIndexesPerQuery.warnsOn(numReferencedIndexes, null))
        {
            MessageParams.add(ParamType.TOO_MANY_REFERENCED_INDEXES_WARN, numReferencedIndexes);
        }
    }

    @Override
    public Supplier<Monitorable.ExecutionInfo> monitorableExecutionInfo()
    {
        return CassandraRelevantProperties.SAI_MONITORING_EXECUTION_INFO_ENABLED.getBoolean()
               ? () -> QueryMonitorableExecutionInfo.create(queryContext, plan)
               : Monitorable.ExecutionInfo.EMPTY_SUPPLIER;
    }

    /**
     * Converts expressions into filter tree (which is currently just a single AND).
     * </p>
     * Filter tree allows us to do a couple of important optimizations
     * namely, group flattening for AND operations (query rewrite), expression bounds checks,
     * "satisfies by" checks for resulting rows with an early exit.
     *
     * @return root of the filter tree.
     */
    private FilterTree analyzeFilter()
    {
        return controller.buildFilter();
    }

    @VisibleForTesting
    public class ResultRetriever extends AbstractIterator<UnfilteredRowIterator> implements UnfilteredPartitionIterator
    {
        private final PrimaryKey firstPrimaryKey;
        private final Iterator<DataRange> keyRanges;
        private final DataRange firstDataRange;
        private AbstractBounds<PartitionPosition> currentKeyRange;

        private final KeyRangeIterator operation;
        private final FilterTree filterTree;
        private final ReadExecutionController executionController;
        private final PrimaryKey.Factory keyFactory;
        private final int partitionRowBatchSize;
        private final CountFetchedTransformation fetchedRowsCounter;
        // the partition whose deletions computeNext holds or drops, and the tombstones it holds for it
        private DecoratedKey currentHeldPartition;
        private long heldTombstones;
        // the purge that the read applies before it counts tombstones (ReadCommand#withoutPurgeableTombstones), only
        // used for filters with a static expression
        private final UnaryOperator<UnfilteredRowIterator> purge;

        private PrimaryKey lastKey;

        private ResultRetriever(KeyRangeIterator operation,
                                FilterTree filterTree,
                                ReadExecutionController executionController)
        {
            this.keyRanges = controller.dataRanges().iterator();
            this.firstDataRange = keyRanges.next();
            this.currentKeyRange = firstDataRange.keyRange();

            this.operation = operation;
            this.filterTree = filterTree;
            this.executionController = executionController;
            this.keyFactory = controller.primaryKeyFactory();
            this.fetchedRowsCounter = new CountFetchedTransformation(queryContext, command.nowInSec());
            this.purge = command.rowFilter().hasStaticExpression() ? command.partitionPurger(cfs, executionController) : null;

            this.firstPrimaryKey = controller.firstPrimaryKey();

            // Ensure we don't fetch larger batches than the provided LIMIT to avoid fetching keys we won't use:
            this.partitionRowBatchSize = Math.min(PARTITION_ROW_BATCH_SIZE, command.limits().count());
        }

        @Override
        public UnfilteredRowIterator computeNext()
        {
            // IMPORTANT: The correctness of the entire query pipeline relies on the fact that we consume a token
            // and materialize its keys before moving on to the next token in the flow. This sequence must not be broken
            // with toList() or similar. (Both the union and intersection flow constructs, to avoid excessive object
            // allocation, reuse their token mergers as they process individual positions on the ring.)

            if (operation == null)
                return endOfData();

            // If being called for the first time, skip to the beginning of the range.
            // We can't put this code in the constructor because it may throw and the caller
            // may not be prepared for that.
            if (lastKey == null)
                operation.skipTo(firstSkipTarget());

            // Theoretically we wouldn't need this if the caller of computeNext always ran the
            // returned iterators to the completion. Unfortunately, we have no control over the caller behavior here.
            // Hence, we skip to the next partition in order to comply to the unwritten partition iterator contract
            // saying this iterator must not return the same partition twice.
            skipToNextPartition();

            while (true)
            {
                UnfilteredRowIterator iterator = nextRowIterator(this::nextSelectedKeysInRange);
                if (iterator == null)
                    return endOfData();

                UnfilteredRowIterator partition = iteratePartition(iterator);

                // A partition whose static row doesn't satisfy the filter on its own is only a match if one of its
                // live rows is: its markers and rows without live data are held over all its batches of keys, and
                // the partition is dropped if no live row matches, so a reconciling coordinator reads it again
                // here. A read that needs no reconciliation drops them instead of holding them.
                if (!command.rowFilter().hasStaticExpression()
                    || filterTree.isSatisfiedByStaticRow(partition.partitionKey(), partition.staticRow()))
                    return partition;

                // The read purges what SAI returns before it counts its tombstones, so what it would purge is neither
                // held nor counted here: purging only removes what isn't live, which doesn't change what matches.
                DecoratedKey key = partition.partitionKey();
                partition = purge.apply(partition);
                if (partition == null)
                {
                    skipToNextPartition();
                    continue;
                }

                currentHeldPartition = key;
                heldTombstones = 0;
                Row staticRow = partition.staticRow();
                partition = UnfilteredRowIterators.withLiveRowsOrNull(partition,
                                                                       command.rowFilter().needsReconciliation(),
                                                                       command.nowInSec(),
                                                                       command.metadata().enforceStrictLiveness(),
                                                                       this::hold,
                                                                       this::drop);
                if (partition != null)
                    return partition;

                // the static row is dropped with the partition
                if (!staticRow.isEmpty())
                    drop(staticRow);
                skipToNextPartition();
            }
        }

        /** Counts a held deletion, failing the read once what it counted and what is held cross the threshold. */
        private void hold(Unfiltered held)
        {
            int tombstones = ReadCommand.countedTombstones(held, command.nowInSec(), command.metadata().enforceStrictLiveness());
            for (int i = 0; i < tombstones; i++)
                executionController.scannedTombstones().checkHeld(currentHeldPartition, held, ++heldTombstones);
        }

        /** Counts a dropped deletion in the read's tombstones (for the warning, the metrics and the trace). */
        private void drop(Unfiltered dropped)
        {
            executionController.scannedTombstones().countDropped(currentHeldPartition, dropped);
        }

        /**
         * Returns the key to skip to before reading the first key. That's the first key of the first key range, unless
         * the first key range is a single partition and the query selects only some of its rows. Then it's the first
         * row the query selects, so that we don't read the keys of all the rows before it. This is what makes later
         * pages of a paged query within a large partition cheap.
         */
        private PrimaryKey firstSkipTarget()
        {
            // Only row-aware keys have clusterings. Keys of static rows sort before the keys of regular rows,
            // so we must not skip past them if the query has static column expressions.
            ClusteringComparator comparator = command.metadata().comparator;
            if (!controller.indexFeatureSet().isRowAware()
                || comparator.size() == 0
                || firstDataRange.selectsAllPartition()
                || command.rowFilter().hasStaticExpression())
                return firstPrimaryKey;

            if (!currentKeyRange.left.equals(currentKeyRange.right) || !(currentKeyRange.left instanceof DecoratedKey))
                return firstPrimaryKey;

            DecoratedKey partitionKey = (DecoratedKey) currentKeyRange.left;
            ClusteringIndexFilter filter = firstDataRange.clusteringIndexFilter(partitionKey);

            if (filter instanceof ClusteringIndexSliceFilter)
            {
                Slices slices = ((ClusteringIndexSliceFilter) filter).requestedSlices();
                if (slices.isEmpty())
                    return firstPrimaryKey;

                // Slices are in clustering order whether the query is reversed or not. The start bound of the first
                // slice can only be used if it has a value for every clustering column.
                ClusteringBound<?> start = slices.get(0).start();
                if (start.size() != comparator.size())
                    return firstPrimaryKey;

                return keyFactory.create(partitionKey, Clustering.make(start.getBufferArray()));
            }

            if (filter instanceof ClusteringIndexNamesFilter)
            {
                NavigableSet<Clustering<?>> clusterings = ((ClusteringIndexNamesFilter) filter).requestedRows();
                if (clusterings.isEmpty())
                    return firstPrimaryKey;

                return keyFactory.create(partitionKey, clusterings.first());
            }

            return firstPrimaryKey;
        }

        /**
         * Tries to obtain a row iterator for one of the supplied keys by repeatedly calling
         * {@link ResultRetriever#apply} until it gives a non-null result.
         * The keySupplier should return the next key with every call to get() and
         * null when there are no more keys to try.
         *
         * @return an iterator or null if all keys were tried with no success
         */
        private @Nullable UnfilteredRowIterator nextRowIterator(@Nonnull Supplier<List<PrimaryKey>> keySupplier)
        {
            UnfilteredRowIterator iterator = null;
            while (iterator == null)
            {
                List<PrimaryKey> keys = keySupplier.get();
                if (keys.isEmpty())
                    return null;
                iterator = apply(keys);
            }
            return iterator;
        }

        /**
         * Returns the next available key contained by one of the keyRanges.
         * If the next key falls out of the current key range, it skips to the next key range, and so on.
         * If no more keys or no more ranges are available, returns null.
         */
        private @Nullable PrimaryKey nextKeyInRange()
        {
            PrimaryKey key = nextKey();

            while (key != null && !(currentKeyRange.contains(key.partitionKey())))
            {
                if (!currentKeyRange.right.isMinimum() && currentKeyRange.right.compareTo(key.partitionKey()) <= 0)
                {
                    // currentKeyRange before the currentKey so need to move currentKeyRange forward
                    currentKeyRange = nextKeyRange();
                    if (currentKeyRange == null)
                        return null;
                }
                else
                {
                    // the following condition may be false if currentKeyRange.left is not inclusive,
                    // and key == currentKeyRange.left; in this case we should not try to skipTo the beginning
                    // of the range because that would be requesting the key to go backwards
                    // (in some implementations, skipTo can go backwards, and we don't want that)
                    if (currentKeyRange.left.getToken().compareTo(key.token()) > 0)
                    {
                        // key before the current range, so let's move the key forward
                        skipTo(currentKeyRange.left.getToken());
                    }
                    key = nextKey();
                }
            }
            return key;
        }

        private boolean isEqualToLastKey(PrimaryKey key)
        {
            // We don't want key.equals(lastKey) because some PrimaryKey implementations consider more than just
            // partition key and clustering for equality. This can break lastKey skipping, which is necessary for
            // correctness when PrimaryKey doesn't have a clustering (as otherwise, the same partition may get
            // filtered and considered as a result multiple times).
            return lastKey != null &&
                   Objects.equals(lastKey.partitionKey(), key.partitionKey()) &&
                   (!lastKey.hasClustering() || !key.hasClustering() || Objects.equals(lastKey.clustering(), key.clustering()));
        }

        private void fillNextSelectedKeysInPartition(DecoratedKey partitionKey, List<PrimaryKey> nextPrimaryKeys)
        {
            while (operation.hasNext()
                   && operation.peek().partitionKey().equals(partitionKey)
                   && nextPrimaryKeys.size() < partitionRowBatchSize)
            {
                PrimaryKey key = nextKey();

                if (key == null)
                    break;

                if (!controller.selects(key) || isEqualToLastKey(key))
                    continue;

                nextPrimaryKeys.add(key);
                lastKey = key;
            }
        }

        /**
         * Retrieves the next batch of primary keys (i.e. up to {@link #partitionRowBatchSize} of them) that are
         * contained by one of the query key ranges and selected by the {@link QueryController}. If the next key falls
         * out of the current key range, it skips to the next key range, and so on. If no more keys accepted by
         * the controller are available, and empty list is returned.
         *
         * @return a list of up to {@link #partitionRowBatchSize} primary keys
         */
        private List<PrimaryKey> nextSelectedKeysInRange()
        {
            List<PrimaryKey> threadLocalNextKeys = nextKeys.get();
            threadLocalNextKeys.clear();
            PrimaryKey firstKey;

            do
            {
                firstKey = nextKeyInRange();

                if (firstKey == null)
                    return Collections.emptyList();
            }
            while (!controller.selects(firstKey) || isEqualToLastKey(firstKey));

            lastKey = firstKey;
            threadLocalNextKeys.add(firstKey);
            // A key without a clustering (e.g. the key of a static row) reads its whole partition, and every other
            // key of that partition would be skipped as equal to it, so don't walk them now: for a wide partition,
            // that would read all its keys before returning its first row, even if a LIMIT only needs a few rows.
            if (firstKey.hasClustering())
                fillNextSelectedKeysInPartition(firstKey.partitionKey(), threadLocalNextKeys);
            return threadLocalNextKeys;
        }

        /**
         * Retrieves the next batch of primary keys (i.e. up to {@link #partitionRowBatchSize} of them) that belong to
         * the given partition and are selected by the query controller, advancing the underlying iterator only while
         * the next key belongs to that partition.
         *
         * @return a list of up to {@link #partitionRowBatchSize} primary keys within the given partition
         */
        private List<PrimaryKey> nextSelectedKeysInPartition(DecoratedKey partitionKey)
        {
            List<PrimaryKey> threadLocalNextKeys = nextKeys.get();
            threadLocalNextKeys.clear();
            fillNextSelectedKeysInPartition(partitionKey, threadLocalNextKeys);
            return threadLocalNextKeys;
        }

        /**
         * Gets the next key from the underlying operation.
         * Returns null if there are no more keys <= lastPrimaryKey.
         */
        private @Nullable PrimaryKey nextKey()
        {
            return operation.hasNext() ? operation.next() : null;
        }

        /**
         * Gets the next key range from the underlying range iterator.
         */
        private @Nullable AbstractBounds<PartitionPosition> nextKeyRange()
        {
            return keyRanges.hasNext() ? keyRanges.next().keyRange() : null;
        }

        /**
         * Convenience function to skip to a given token.
         */
        private void skipTo(@Nonnull Token token)
        {
            operation.skipTo(keyFactory.createTokenOnly(token));
        }

        /**
         * Skips to the key that belongs to a different partition than the last key we fetched.
         */
        private void skipToNextPartition()
        {
            if (lastKey == null)
                return;
            DecoratedKey lastPartitionKey = lastKey.partitionKey();
            while (operation.hasNext() && operation.peek().partitionKey().equals(lastPartitionKey))
                operation.next();
        }


        /**
         * Returns an iterator over the rows in the partition associated with the given iterator.
         * Initially, it retrieves the rows from the given iterator until it runs out of data.
         * Then it iterates the primary keys obtained from the index until the end of the partition
         * and lazily constructs new row itertors for each of the key. At a given time, only one row iterator is open.
         * </p>
         * The rows are retrieved in the order of primary keys provided by the underlying index.
         * The iterator is complete when the next key to be fetched belongs to different partition
         * (but the iterator does not consume that key).
         *
         * @param startIter an iterator positioned at the first row in the partition that we want to return
         */
        private @Nonnull UnfilteredRowIterator iteratePartition(@Nonnull UnfilteredRowIterator startIter)
        {
            return new AbstractUnfilteredRowIterator(
                startIter.metadata(),
                startIter.partitionKey(),
                startIter.partitionLevelDeletion(),
                startIter.columns(),
                startIter.staticRow(),
                startIter.isReverseOrder(),
                startIter.stats())
            {
                private UnfilteredRowIterator currentIter = startIter;
                private final DecoratedKey partitionKey = startIter.partitionKey();

                @Override
                protected Unfiltered computeNext()
                {
                    while (!currentIter.hasNext())
                    {
                        currentIter.close();
                        currentIter = nextRowIterator(() -> nextSelectedKeysInPartition(partitionKey));
                        if (currentIter == null)
                            return endOfData();
                    }
                    return currentIter.next();
                }

                @Override
                public void close()
                {
                    FileUtils.closeQuietly(currentIter);
                    super.close();
                }
            };
        }

        public UnfilteredRowIterator apply(List<PrimaryKey> keys)
        {
            long startTimeNanos = Clock.Global.nanoTime();
            UnfilteredRowIterator partition = controller.getPartition(keys, executionController);
            try
            {
                UnfilteredRowIterator counted = fetchedRowsCounter.apply(partition);
                queryContext.checkpoint();

                // Note that we record the duration of the read after post-filtering, which actually
                // materializes the rows from disk.
                queryContext.addPostFilteringReadLatency(Clock.Global.nanoTime() - startTimeNanos);

                queryContext.addKeysFetched(keys.size());
                // If there is an unresolved static expression during RFP, completion reads to silent replicas will
                // fetch entire partitions. If we don't return range tombstones in this initial read, there may not be
                // enough information at the coordinator for RFP to shadow logically deleted rows from those replicas.
                return applyIndexFilter(counted, filterTree, command.rowFilter().hasStaticExpression());
            }
            catch (Throwable t)
            {
                // The partition isn't returned, so nothing else will close it. This happens when the query times out.
                FileUtils.closeQuietly(partition);
                throw t;
            }
        }

        @Override
        public TableMetadata metadata()
        {
            return controller.metadata();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(operation);
        }
    }

    /**
     * A result retriever that consumes an iterator primary keys sorted by some score, materializes the row for each
     * primary key (each primary key is required to be fully qualified and should only point to one row, unless the
     * ordered column is static), apply the filter tree to the row to test that the real row satisfies the WHERE
     * clause, and finally tests that the row is valid for the ORDER BY clause. The class performs some optimizations
     * to avoid materializing rows unnecessarily. See the class for more details.
     * <p>
     * If the ordered column is static, its index has one key per partition, pointing to the static row. All the rows
     * of that partition share the sort value of the static row, so each key produces a partition with all its rows
     * that satisfy the WHERE clause, up to the limit.
     * <p>
     * The resulting {@link UnfilteredRowIterator} objects are not guaranteed to be in any particular order. It is
     * the responsibility of the caller to sort the results if necessary.
     */
    public class ScoreOrderedResultRetriever extends AbstractIterator<UnfilteredRowIterator> implements UnfilteredPartitionIterator
    {
        private final ColumnFamilyStore.ViewFragment view;
        private final List<AbstractBounds<PartitionPosition>> keyRanges;
        private final boolean coversFullRing;
        private final CloseableIterator<PrimaryKeyWithSortKey> scoredPrimaryKeyIterator;
        private final FilterTree filterTree;
        private final ReadExecutionController executionController;
        private final QueryContext queryContext;
        private final long nowInSec;
        private final CountFetchedTransformation fetchedRowsCounter;

        // The keys of the rows returned so far, told apart from the key of a static row (see PrimaryKey#STATIC_BEFORE_ROWS)
        private final TreeSet<PrimaryKey> processedKeys;
        private final Queue<UnfilteredRowIterator> pendingRows;

        // Null indicates we are not sending the synthetic score column to the coordinator
        @Nullable
        private final ColumnMetadata syntheticScoreColumn;

        // Whether the ordered column is static, in which case each key selects all the rows of its partition
        private final boolean isOrderedColumnStatic;

        // Whether the ordered column is a primary key column, which no cell holds, so the liveness of a row tells a
        // stale key
        private final boolean isOrderedColumnPrimaryKey;

        // The limit requested by the query. We cannot load more than softLimit rows in bulk because we only want
        // to fetch the topk rows where k is the limit. However, we allow the iterator to fetch more rows than the
        // soft limit to avoid confusing behavior. When the softLimit is reached, the iterator will fetch one row
        // at a time.
        private final int softLimit;

        // The limit, or the per-partition limit (PER PARTITION LIMIT, or 1 for SELECT DISTINCT) if lower
        private final int maxRowsPerPartition;

        // Rows returned per partition, when a key gives one row and the per-partition limit is lower than the limit
        @Nullable
        private final Map<DecoratedKey, Integer> rowsByPartition;

        // Whether we materialize one key at a time, to return the rows in score order: see fillPendingRows
        private final boolean oneKeyAtATime;

        // Whether the partition is the unit (the ordered column is in the partition key of a table with clustering
        // columns): the first key of a partition gives its rows (see readPartitionUnit)
        private final boolean isPartitionUnit;
        // The partitions read so far, if the partition is the unit
        @Nullable
        private final Set<DecoratedKey> processedPartitions;

        // The number of partition iterators returned. Each has a single row unless the ordered column is static or in
        // the partition key, but it's only used when materializing several keys at a time, so not in those cases.
        private int returnedPartitionCount = 0;

        private ScoreOrderedResultRetriever(CloseableIterator<PrimaryKeyWithSortKey> scoredPrimaryKeyIterator,
                                            FilterTree filterTree,
                                            QueryController controller,
                                            ReadExecutionController executionController,
                                            QueryContext queryContext,
                                            long nowInSec,
                                            int limit,
                                            ColumnMetadata orderedColumn)
        {
            IndexContext context = controller.getOrderer().context;
            this.view = controller.getQueryView(context).viewFragment;
            this.keyRanges = controller.dataRanges().stream().map(DataRange::keyRange).collect(Collectors.toList());
            this.coversFullRing = keyRanges.size() == 1 && RangeUtil.coversFullRing(keyRanges.get(0));

            this.scoredPrimaryKeyIterator = scoredPrimaryKeyIterator;
            this.filterTree = filterTree;
            this.executionController = executionController;
            this.queryContext = queryContext;
            this.nowInSec = nowInSec;
            this.fetchedRowsCounter = new CountFetchedTransformation(queryContext, nowInSec);

            this.processedKeys = new TreeSet<>(PrimaryKey.STATIC_BEFORE_ROWS);
            this.pendingRows = new ArrayDeque<>(limit);
            this.softLimit = limit;
            this.maxRowsPerPartition = Math.min(limit, controller.command().limits().perPartitionCount());

            // When +score is added on the coordinator side, it's represented as a PrecomputedColumnFilter
            // even in a 'SELECT *' because WCF is not capable of representing synthetic columns.
            // This can be simplified when we remove ANN_USE_SYNTHETIC_SCORE
            var tempColumn = ColumnMetadata.syntheticScoreColumn(orderedColumn, FloatType.instance);
            var isScoreFetched = controller.command().columnFilter().fetchesExplicitly(tempColumn);
            this.syntheticScoreColumn = isScoreFetched ? tempColumn : null;
            this.isOrderedColumnStatic = orderedColumn.isStatic();
            this.isOrderedColumnPrimaryKey = orderedColumn.isPrimaryKeyColumn();
            this.isPartitionUnit = orderedColumn.isPartitionKey() && !controller.metadata().clusteringColumns().isEmpty();
            this.processedPartitions = isPartitionUnit ? new HashSet<>() : null;
            this.rowsByPartition = !isOrderedColumnStatic && !isPartitionUnit && maxRowsPerPartition < softLimit ? new HashMap<>() : null;
            this.oneKeyAtATime = isOrderedColumnStatic || rowsByPartition != null || isPartitionUnit;
        }

        @Override
        public UnfilteredRowIterator computeNext()
        {
            if (pendingRows.isEmpty())
                fillPendingRows();
            returnedPartitionCount++;
            // Because we know ordered keys are fully qualified (or point to a static row), we do not iterate partitions
            return !pendingRows.isEmpty() ? pendingRows.poll() : endOfData();
        }

        /**
         * Fills the pendingRows queue to generate a queue of row iterators for the supplied keys by repeatedly calling
         * {@link #readAndValidatePartition} until it gives enough non-null results.
         */
        private void fillPendingRows()
        {
            // Group PKs by source sstable/memtable. Keep the key of a static row apart from the keys of the rows, and
            // merge its copies from several sources (see PrimaryKey#STATIC_BEFORE_ROWS).
            var groupedKeys = new TreeMap<PrimaryKey, List<PrimaryKeyWithSortKey>>(PrimaryKey.STATIC_BEFORE_ROWS);
            // We always want to get at least 1. A batch of keys is materialized in primary key order, not score
            // order, which is only fine if all its rows make it to the results. So we go one key at a time when a
            // key can give several rows (a static ordered column, or a partition key one: see readPartitionUnit),
            // or with a per-partition limit lower than the limit, where only the best rows of each partition are
            // kept and full partitions are skipped unread (that can scan the whole ordering index).
            int rowsToRetrieve = oneKeyAtATime ? 1 : Math.max(1, softLimit - returnedPartitionCount);
            // We want to get the first unique `rowsToRetrieve` keys to materialize
            // Don't pass the priority queue here because it is more efficient to add keys in bulk
            fillKeys(groupedKeys, rowsToRetrieve, null);
            // Sort the primary keys by PrK order, just in case that helps with cache and disk efficiency
            var primaryKeyPriorityQueue = new PriorityQueue<>(groupedKeys.keySet());

            // drain groupedKeys into pendingRows
            while (!groupedKeys.isEmpty())
            {
                var pk = primaryKeyPriorityQueue.poll();
                var sourceKeys = groupedKeys.remove(pk);
                var partitionIterator = readAndValidatePartition(pk, sourceKeys);
                if (partitionIterator != null)
                    pendingRows.add(partitionIterator);
                else
                    // The current primaryKey did not produce a partition iterator. We know the caller will need
                    // `rowsToRetrieve` rows, so we get the next unique key and add it to the queue.
                    fillKeys(groupedKeys, 1, primaryKeyPriorityQueue);
            }
        }

        /**
         * Fills the `groupedKeys` Map with the next `count` unique primary keys that are in the keys produced by calling
         * {@link #nextSelectedKeyInRange()}. We map PrimaryKey to {@literal List<PrimaryKeyWithSortKey>} because the same
         * primary key can be in the result set multiple times, but with different source tables.
         * @param groupedKeys the map to fill
         * @param count the number of unique PrimaryKeys to consume from the iterator
         * @param primaryKeyPriorityQueue the priority queue to add new keys to. If the queue is null, we do not add
         *                                keys to the queue.
         */
        private void fillKeys(Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys, int count, PriorityQueue<PrimaryKey> primaryKeyPriorityQueue)
        {
            int initialSize = groupedKeys.size();
            while (groupedKeys.size() - initialSize < count)
            {
                var primaryKeyWithSortKey = nextSelectedKeyInRange();
                if (primaryKeyWithSortKey == null)
                    return;
                var nextPrimaryKey = primaryKeyWithSortKey.primaryKey();
                var accumulator = groupedKeys.computeIfAbsent(nextPrimaryKey, k -> new ArrayList<>());
                if (primaryKeyPriorityQueue != null && accumulator.isEmpty())
                    primaryKeyPriorityQueue.add(nextPrimaryKey);
                accumulator.add(primaryKeyWithSortKey);
            }
        }

        /**
         * Determine if the key is in one of the queried key ranges. We do not iterate through results in
         * {@link PrimaryKey} order, so we have to check each range.
         *
         * @param key a partition key
         * @return true if the key is in one of the queried key ranges
         */
        private boolean isInRange(DecoratedKey key)
        {
            if (coversFullRing)
                return true;

            for (AbstractBounds<PartitionPosition> range : keyRanges)
                if (range.contains(key))
                    return true;
            return false;
        }

        /**
         * Returns the next available key contained by one of the keyRanges and selected by the queryController.
         * If the next key falls out of the current key range, it skips to the next key range, and so on.
         * If no more keys acceptd by the controller are available, returns null.
         */
        private @Nullable PrimaryKeyWithSortKey nextSelectedKeyInRange()
        {
            while (scoredPrimaryKeyIterator.hasNext())
            {
                var key = scoredPrimaryKeyIterator.next();
                if (isInRange(key.partitionKey()) && controller.selects(key) && !isPartitionFull(key.partitionKey())
                    && (processedPartitions == null || !processedPartitions.contains(key.partitionKey())))
                    return key;
                // Skipped keys aren't read, so nothing else notices that the query has timed out. With a
                // per-partition limit this loop can go through every key of the index (a few wide partitions, or
                // fewer partitions than LIMIT / PER PARTITION LIMIT), so check here.
                queryContext.checkpoint();
            }
            return null;
        }

        /**
         * @return whether the per-partition limit doesn't let more rows of the partition be in the results
         */
        private boolean isPartitionFull(DecoratedKey partitionKey)
        {
            return rowsByPartition != null && rowsByPartition.getOrDefault(partitionKey, 0) >= maxRowsPerPartition;
        }

        private void countReturnedRow(DecoratedKey partitionKey)
        {
            if (rowsByPartition != null)
                rowsByPartition.merge(partitionKey, 1, Integer::sum);
        }

        /**
         * Reads and validates a partition for a given primary key against its sources.
         * <p>
         * @param pk The primary key of the partition to read and validate
         * @param sourceKeys A list of PrimaryKeyWithSortKey objects associated with the primary key.
         *                   Multiple sort keys can exist for the same primary key when data comes from different
         *                   sstables or memtables.
         *
         * @return An UnfilteredRowIterator containing the validated partition data, or null if:
         *         - The key has already been processed
         *         - The partition does not pass index filters
         *         - The partition contains no valid rows
         *         - The row data does not match the index metadata for any of the provided primary keys
         */
        public UnfilteredRowIterator readAndValidatePartition(PrimaryKey pk, List<PrimaryKeyWithSortKey> sourceKeys)
        {
            // The partitions read so far tell the keys to skip then, rather than processedKeys
            if (isPartitionUnit)
                return readPartitionUnit(pk, sourceKeys);

            // If we've already processed the key, we can skip it. Because the score ordered iterator does not
            // deduplicate rows, we could see dupes if a row is in the ordering index multiple times. This happens
            // in the case of dupes and of overwrites.
            if (processedKeys.contains(pk))
                return null;

            try (UnfilteredRowIterator partition = controller.getPartition(pk, view, executionController))
            {
                queryContext.checkpoint();
                queryContext.addKeysFetched(sourceKeys.size());

                var staticRow = partition.staticRow();
                PrimaryKeyWithSortKey validStaticKey = null;

                // Each of the primary keys are equal, but they have different source tables.
                // Therefore, we check to see if the static row is valid for any of them. We do it before filtering the
                // rows, so a stale key of a static column doesn't make us scan the partition.
                for (PrimaryKeyWithSortKey sourceKey : sourceKeys)
                {
                    if (sourceKey.isIndexDataValid(staticRow, nowInSec))
                    {
                        validStaticKey = sourceKey;
                        break;
                    }
                }

                // If the static row isn't valid, we can skip the partition.
                if (validStaticKey == null)
                    return null;

                UnfilteredRowIterator counted = fetchedRowsCounter.apply(partition);
                // Scored queries do not involve RFP, and therefore can ignore range tombstones.
                UnfilteredRowIterator clusters = applyIndexFilter(counted, filterTree, false);

                if (clusters == null)
                    return null;

                // If the ordered column is static, its key selects every row of the partition that satisfies the
                // filter, and the rows don't hold the indexed value, so the static row is the one to validate.
                if (isOrderedColumnStatic)
                {
                    processedKeys.add(pk);
                    boolean enforceStrictLiveness = partition.metadata().enforceStrictLiveness();
                    List<Unfiltered> rows = liveRows(clusters, enforceStrictLiveness);
                    // If no row is live, only the static row can be returned, if it satisfies the filter on its own.
                    // A deleted row can satisfy a clustering restriction, but the partition doesn't match then.
                    if (rows.isEmpty() && !filterTree.isSatisfiedByStaticRow(partition.partitionKey(), staticRow))
                        return null;
                    return new PrimaryKeyIterator(partition, staticRow, rows, validStaticKey, syntheticScoreColumn, controller.getOrderer());
                }

                // A primary key column has no cell to tell a stale key with (isIndexDataValid accepts any row), so the
                // row has to be live.
                if (isOrderedColumnPrimaryKey)
                    return readPrimaryKeyOrderedPartition(pk, partition, staticRow, clusters, validStaticKey);

                // If there are no regular rows, return the static row only. That can only be a match when the ordered
                // column is a partition key column (handled above): an index on a regular column has no key for a
                // partition without rows, and the filter, which has the ordering expression, doesn't match the static
                // row on its own.
                if (!clusters.hasNext())
                    return null;

                var row = clusters.next();
                if (!row.isRangeTombstoneMarker())
                {
                    for (PrimaryKeyWithSortKey sourceKey : sourceKeys)
                    {
                        // Each of these primary keys are equal, but they have different source tables.
                        // Only one can be valid.
                        if (sourceKey.isIndexDataValid((Row) row, nowInSec))
                        {
                            // We can only count the pk as processed once we know it was valid for one of the
                            // scored keys.
                            processedKeys.add(pk);
                            countReturnedRow(partition.partitionKey());
                            return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(row), sourceKey, syntheticScoreColumn, controller.getOrderer());
                        }
                    }
                }
                return null;
            }
        }

        /**
         * Reads the row of a key when the ordered column is a clustering column, or a partition key column of a table
         * without clustering columns: the key gives its row if it is live. The index has keys for rows that were
         * deleted or expired since, or that only ever had tombstones.
         */
        private UnfilteredRowIterator readPrimaryKeyOrderedPartition(PrimaryKey pk,
                                                                     UnfilteredRowIterator partition,
                                                                     Row staticRow,
                                                                     UnfilteredRowIterator clusters,
                                                                     PrimaryKeyWithSortKey sourceKey)
        {
            boolean enforceStrictLiveness = partition.metadata().enforceStrictLiveness();
            while (clusters.hasNext())
            {
                Unfiltered unfiltered = clusters.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, enforceStrictLiveness))
                {
                    processedKeys.add(pk);
                    countReturnedRow(partition.partitionKey());
                    return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(unfiltered), sourceKey, syntheticScoreColumn, controller.getOrderer());
                }
            }
            return null;
        }

        /**
         * Reads the partition of a key when the ordered column is in the partition key of a table with clustering
         * columns: its live rows the query selects, up to the limits, or else its static row if it is live and
         * satisfies the filter on its own. The first key of the partition gives them; the others are skipped.
         */
        private UnfilteredRowIterator readPartitionUnit(PrimaryKey pk, List<PrimaryKeyWithSortKey> sourceKeys)
        {
            DecoratedKey partitionKey = pk.partitionKey();
            if (!processedPartitions.add(partitionKey))
                return null;

            // With filter-then-sort, only the rows the keys given to the ordering stand for can satisfy the query, so
            // read those by their clusterings when the controller has them. Otherwise, a key without a clustering
            // reads what the command selects in the partition.
            NavigableSet<Clustering<?>> candidates = controller.candidateClusterings(partitionKey);
            PrimaryKey partitionLevelKey = pk.hasClustering() ? pk.forStaticRow() : pk;
            try (UnfilteredRowIterator partition = candidates == null
                                                   ? controller.getPartition(partitionLevelKey, view, executionController)
                                                   : controller.getPartition(partitionKey, candidates, view, executionController))
            {
                queryContext.checkpoint();
                queryContext.addKeysFetched(sourceKeys.size());

                Row staticRow = partition.staticRow();
                UnfilteredRowIterator clusters = applyIndexFilter(fetchedRowsCounter.apply(partition), filterTree, false);
                if (clusters == null)
                    return null;

                boolean enforceStrictLiveness = partition.metadata().enforceStrictLiveness();
                List<Unfiltered> rows = liveRows(clusters, enforceStrictLiveness);
                if (rows.isEmpty() && (!staticRow.hasLiveData(nowInSec, enforceStrictLiveness)
                                       || !filterTree.isSatisfiedByStaticRow(partitionKey, staticRow)))
                    return null;
                return new PrimaryKeyIterator(partition, staticRow, rows, sourceKeys.get(0), syntheticScoreColumn, controller.getOrderer());
            }
        }

        // No more than maxRowsPerPartition rows of a partition can be in the results; deleted rows don't count.
        private List<Unfiltered> liveRows(UnfilteredRowIterator clusters, boolean enforceStrictLiveness)
        {
            List<Unfiltered> rows = new ArrayList<>();
            while (clusters.hasNext() && rows.size() < maxRowsPerPartition)
            {
                Unfiltered unfiltered = clusters.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, enforceStrictLiveness))
                    rows.add(unfiltered);
            }
            return rows;
        }

        @Override
        public TableMetadata metadata()
        {
            return controller.metadata();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(scoredPrimaryKeyIterator);
        }

        public class PrimaryKeyIterator extends AbstractUnfilteredRowIterator
        {
            private final Iterator<Unfiltered> rows;

            /**
             * @param content the rows of the partition, which all have the sort value of {@code primaryKeyWithSortKey}.
             *                There can only be more than one if the ordered column is static, or in the partition
             *                key of a table with clustering columns (the first key of a partition gives its rows, see
             *                readPartitionUnit). It is empty if only the static row is returned.
             */
            public PrimaryKeyIterator(UnfilteredRowIterator partition,
                                      Row staticRow,
                                      List<Unfiltered> content,
                                      PrimaryKeyWithSortKey primaryKeyWithSortKey,
                                      ColumnMetadata syntheticScoreColumn,
                                      Orderer orderer)
            {
                super(partition.metadata(),
                      partition.partitionKey(),
                      partition.partitionLevelDeletion(),
                      partition.columns(),
                      staticRow,
                      partition.isReverseOrder(),
                      partition.stats());

                // The rows of a static or partition key vector don't get the synthetic score: the coordinator scores
                // all the rows of the partition with the vector of its static row or partition key (see
                // TopKProcessor#processScoredPartition).
                if (syntheticScoreColumn == null
                    || isOrderedColumnStatic
                    || orderer.context.getDefinition().isPartitionKey()
                    || !(primaryKeyWithSortKey instanceof PrimaryKeyWithScore))
                {
                    this.rows = content.iterator();
                    return;
                }

                List<Unfiltered> scoredRows = new ArrayList<>(content.size());
                for (Unfiltered unfiltered : content)
                {
                    if (!unfiltered.isRow())
                    {
                        scoredRows.add(unfiltered);
                        continue;
                    }

                    Row originalRow = (Row) unfiltered;
                    float score = ((PrimaryKeyWithScore) primaryKeyWithSortKey).getExactScore(orderer, originalRow);
                    scoredRows.add(withScore(originalRow, syntheticScoreColumn, score, orderer));
                }
                this.rows = scoredRows.iterator();
            }

            private Row withScore(Row originalRow, ColumnMetadata syntheticScoreColumn, float score, Orderer orderer)
            {
                // Clone the original Row
                ArrayList<ColumnData> columnData = new ArrayList<>(originalRow.columnCount() + 1);

                for (var cd : originalRow)
                    columnData.add(cd instanceof ComplexColumnData ? BTreeComplexColumn.from((ComplexColumnData) cd) : cd);

                // inject +score as a new column, with the timestamp of the data it is computed from: the ordered
                // column's, or the newest of the row if the row doesn't have it. With an older timestamp, a row deletion
                // that the row's data supersedes (a row deleted and written again) would shadow the score, and the
                // coordinator would drop it when it deserializes the row.
                ColumnData orderedData = originalRow.getColumnData(orderer.context.getDefinition());
                columnData.add(BufferCell.live(syntheticScoreColumn,
                                               orderedData != null ? orderedData.maxTimestamp() : newestTimestamp(originalRow),
                                               FloatType.instance.decompose(score)));

                return BTreeRow.create(originalRow.clustering(),
                                       originalRow.primaryKeyLivenessInfo(),
                                       originalRow.deletion(),
                                       BTree.builder(ColumnData.comparator)
                                            .auto(true)
                                            .addAll(columnData)
                                            .build());
            }

            /**
             * @return the newest timestamp of the data of the given row: its primary key liveness info and its cells
             */
            private long newestTimestamp(Row row)
            {
                long timestamp = row.primaryKeyLivenessInfo().timestamp();
                for (ColumnData cd : row)
                    timestamp = Math.max(timestamp, cd.maxTimestamp());
                return timestamp;
            }

            @Override
            protected Unfiltered computeNext()
            {
                return rows.hasNext() ? rows.next() : endOfData();
            }
        }
    }

    private static UnfilteredRowIterator applyIndexFilter(UnfilteredRowIterator partition, FilterTree tree, boolean matchTombstones)
    {
        FilteringPartitionIterator filtered = new FilteringPartitionIterator(partition, tree, matchTombstones);
        if (!filtered.hasNext() && !filtered.matchesStaticRow())
        {
            filtered.close();
            return null;
        }
        return filtered;
    }

    /**
     * Filters the rows of a batch of keys of a partition so that only the non-static rows that match the given filter
     * are returned, and the range tombstone markers if {@code matchTombstones}.
     * <p>
     * Neither the markers nor the rows without live data that satisfy the filter are matches on their own
     * (CASSANDRA-21332), but whether the partition is returned for them is decided for the whole partition, over all
     * its batches (see {@link ResultRetriever#computeNext}): a batch that only has such rows or markers can be followed
     * by one with a live match, and the partition must then be returned with all of them.
     */
    private static class FilteringPartitionIterator extends AbstractUnfilteredRowIterator
    {
        private final FilterTree filter;
        private final UnfilteredRowIterator rows;
        private final boolean matchTombstones;

        private final DecoratedKey key;
        private final Row staticRow;
        private final ColumnFilter allColumns;

        // the deletion of the range tombstone the iteration is in, folded into the matched rows when the markers aren't
        // returned, so that replica filtering protection shadows the stale rows of other replicas with it
        private DeletionTime activeDeletion = DeletionTime.LIVE;

        public FilteringPartitionIterator(UnfilteredRowIterator partition, FilterTree filter, boolean matchTombstones)
        {
            super(partition.metadata(),
                  partition.partitionKey(),
                  partition.partitionLevelDeletion(),
                  partition.columns(),
                  partition.staticRow(),
                  partition.isReverseOrder(),
                  partition.stats());

            this.rows = partition;
            this.filter = filter;
            this.matchTombstones = matchTombstones;
            this.key = partition.partitionKey();
            this.staticRow = partition.staticRow();
            this.allColumns = matchTombstones ? null : ColumnFilter.all(partition.metadata());
        }

        public boolean matchesStaticRow()
        {
            return filter.isSatisfiedByStaticRow(key, staticRow);
        }

        @Override
        protected Unfiltered computeNext()
        {
            while (rows.hasNext())
            {
                Unfiltered row = rows.next();

                if (row.isRangeTombstoneMarker())
                {
                    if (matchTombstones)
                        return row;

                    RangeTombstoneMarker marker = (RangeTombstoneMarker) row;
                    if (marker.isClose(isReverseOrder()))
                        activeDeletion = DeletionTime.LIVE;
                    if (marker.isOpen(isReverseOrder()))
                        activeDeletion = marker.openDeletionTime(isReverseOrder());
                    continue;
                }

                if (!((Row) row).isStatic() && filter.isSatisfiedBy(key, row, staticRow))
                {
                    if (matchTombstones || activeDeletion.isLive())
                        return row;
                    Row withDeletion = ((Row) row).filter(allColumns, activeDeletion, true, metadata());
                    if (withDeletion != null)
                        return withDeletion;
                }
            }
            return endOfData();
        }

        @Override
        public void close()
        {
            super.close();
            rows.close();
        }
    }
}
