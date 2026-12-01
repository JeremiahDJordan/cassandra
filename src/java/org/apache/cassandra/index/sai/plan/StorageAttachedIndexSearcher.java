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
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.concurrent.FastThreadLocal;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeComplexColumn;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.InMemoryUnfilteredPartitionIterator;
import org.apache.cassandra.index.sai.utils.PartitionInfo;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.TopKSelector;
import org.apache.cassandra.utils.btree.BTree;

public class StorageAttachedIndexSearcher implements Index.Searcher
{
    protected static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexSearcher.class);

    private static final int PARTITION_ROW_BATCH_SIZE = CassandraRelevantProperties.SAI_PARTITION_ROW_BATCH_SIZE.getInt();

    /**
     * The least rows a filter-then-sort reads before it tries a range of the ordering index, and the keys that must be
     * left then for the first range to be built, see {@link OrderingRangeKeys}.
     */
    static final int ORDERING_RANGE_FIRST_ROWS = 256;
    static final int ORDERING_RANGE_FIRST_KEYS_LEFT = OrderingRangeKeys.READS_PER_BUILD * OrderingRangeKeys.RANGE_STEPS_PER_CHECK;

    /**
     * Returns the rows a filter-then-sort of the given number of WHERE keys reads before its first range of the ordering
     * index, or infinity if too few keys are left for one.
     */
    static double orderingRangeFirstRows(double keys, double limit)
    {
        double rows = Math.max(ORDERING_RANGE_FIRST_ROWS, 2 * limit);
        return keys - rows > ORDERING_RANGE_FIRST_KEYS_LEFT ? rows : Double.POSITIVE_INFINITY;
    }

    private final ReadCommand command;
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
                    // Ensure we don't fetch larger batches than the provided LIMIT to avoid fetching keys we won't use:
                    int partitionRowBatchSize = Math.min(PARTITION_ROW_BATCH_SIZE, command.limits().count());
                    result = new ResultRetriever((KeyRangeIterator) keysIterator, filterTree, partitionRowBatchSize, null, executionController);
                }
                else if (keysIterator instanceof KeyRangeIterator)
                {
                    result = selectTopRows((KeyRangeIterator) keysIterator, filterTree, executionController);
                }
                else
                {
                    assert !(keysIterator instanceof KeyRangeIterator);
                    var scoredKeysIterator = (CloseableIterator<PrimaryKeyWithSortKey>) keysIterator;
                    long keyBudget = controller.sortThenFilterKeyBudget(plan);
                    var retriever = new ScoreOrderedResultRetriever(scoredKeysIterator, filterTree, controller,
                                                                    executionController, queryContext,
                                                                    command.nowInSec(),
                                                                    command.limits().count(),
                                                                    ordering.context.getDefinition(),
                                                                    keyBudget);
                    result = new TopKProcessor(command).filter(retriever);
                    if (retriever.exceededKeyBudget())
                    {
                        // The rows found so far are replaced by those of the filter-then-sort
                        result.close();
                        Tracing.logAndTrace(logger, "SAI sort-then-filter found fewer than {} rows in {} of {} keys, switching to filter-then-sort",
                                            command.limits().count(), retriever.selectedKeys, retriever.scannedKeys);
                        plan = controller.fallBackToFilterThenSort(plan);
                        result = selectTopRows((KeyRangeIterator) controller.buildIterator(plan), filterTree, executionController);
                    }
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

        int numReferencedIndexes = filterTree.numSSTableIndexes();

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
        private AbstractBounds<PartitionPosition> currentKeyRange;

        private final KeyRangeIterator operation;
        private final FilterTree filterTree;
        private final ReadExecutionController executionController;
        private final PrimaryKey.Factory keyFactory;
        private final int partitionRowBatchSize;
        @Nullable
        private final ColumnFamilyStore.ViewFragment view;
        private final CountFetchedTransformation fetchedRowsCounter;

        private PrimaryKey lastKey;

        private ResultRetriever(KeyRangeIterator operation,
                                FilterTree filterTree,
                                int partitionRowBatchSize,
                                @Nullable ColumnFamilyStore.ViewFragment view,
                                ReadExecutionController executionController)
        {
            this.keyRanges = controller.dataRanges().iterator();
            this.currentKeyRange = keyRanges.next().keyRange();

            this.operation = operation;
            this.filterTree = filterTree;
            this.partitionRowBatchSize = partitionRowBatchSize;
            this.view = view;
            this.executionController = executionController;
            this.keyFactory = controller.primaryKeyFactory();
            this.fetchedRowsCounter = new CountFetchedTransformation(queryContext, command.nowInSec());

            this.firstPrimaryKey = controller.firstPrimaryKey();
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
                operation.skipTo(firstPrimaryKey);

            // Theoretically we wouldn't need this if the caller of computeNext always ran the
            // returned iterators to the completion. Unfortunately, we have no control over the caller behavior here.
            // Hence, we skip to the next partition in order to comply to the unwritten partition iterator contract
            // saying this iterator must not return the same partition twice.
            skipToNextPartition();

            UnfilteredRowIterator iterator = nextRowIterator(this::nextSelectedKeysInRange);
            return iterator != null
                   ? iteratePartition(iterator)
                   : endOfData();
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
            UnfilteredRowIterator partition = view == null ? controller.getPartition(keys, executionController)
                                                           : controller.getPartition(keys, view, executionController);
            // The partition can hold an open sstable iterator, which must be closed if the timeout checks throw
            try
            {
                UnfilteredRowIterator counted = fetchedRowsCounter.apply(partition);
                queryContext.checkpoint();

                // Note that we record the duration of the read after post-filtering, which actually
                // materializes the rows from disk.
                queryContext.addPostFilteringReadLatency(Clock.Global.nanoTime() - startTimeNanos);

                queryContext.addKeysFetched(keys.size());
                return applyIndexFilter(counted, filterTree);
            }
            catch (Throwable t)
            {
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

        // The keys of the rows returned so far
        private final Set<PrimaryKey> processedKeys;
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

        // Whether a key stands for its partition (a static ordered column, or one in the partition key of a table with
        // clustering columns): the first valid key of a partition gives its rows (see readPartition)
        private final boolean keyGivesPartition;
        // The partitions read so far, if a key stands for its partition
        @Nullable
        private final Set<DecoratedKey> processedPartitions;

        // The number of partition iterators returned, used when several keys are materialized at a time
        private int returnedPartitionCount = 0;

        // The iterator stops, and the query falls back to filter-then-sort, once it has read the rows of keyBudget
        // selected keys
        private final long keyBudget;
        private long selectedKeys = 0;
        private long scannedKeys = 0;
        private boolean exceededKeyBudget = false;

        private ScoreOrderedResultRetriever(CloseableIterator<PrimaryKeyWithSortKey> scoredPrimaryKeyIterator,
                                            FilterTree filterTree,
                                            QueryController controller,
                                            ReadExecutionController executionController,
                                            QueryContext queryContext,
                                            long nowInSec,
                                            int limit,
                                            ColumnMetadata orderedColumn,
                                            long keyBudget)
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

            this.pendingRows = new ArrayDeque<>(limit);
            this.softLimit = limit;
            this.keyBudget = keyBudget;
            this.maxRowsPerPartition = Math.min(limit, controller.command().limits().perPartitionCount());

            // This can be simplified when we remove ANN_USE_SYNTHETIC_SCORE
            this.syntheticScoreColumn = fetchedScoreColumn(orderedColumn);
            this.isOrderedColumnStatic = orderedColumn.isStatic();
            this.isOrderedColumnPrimaryKey = orderedColumn.isPrimaryKeyColumn();
            this.keyGivesPartition = isOrderedColumnStatic
                                     || orderedColumn.isPartitionKey() && !controller.metadata().clusteringColumns().isEmpty();
            this.processedKeys = new HashSet<>(limit);
            this.processedPartitions = keyGivesPartition ? new HashSet<>() : null;
            this.rowsByPartition = !keyGivesPartition && maxRowsPerPartition < softLimit ? new HashMap<>() : null;
            this.oneKeyAtATime = keyGivesPartition || rowsByPartition != null;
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
            // Group PKs by source sstable/memtable
            var groupedKeys = new HashMap<PrimaryKey, List<PrimaryKeyWithSortKey>>();
            // We always want to get at least 1. A batch of keys is materialized in primary key order, not score
            // order, which is only fine if all its rows make it to the results. So we go one key at a time when a
            // key can give several rows (a static ordered column, or a partition key one: see readPartition),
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
            while (!exceededKeyBudget && scoredPrimaryKeyIterator.hasNext())
            {
                if (selectedKeys >= keyBudget)
                {
                    exceededKeyBudget = true;
                    return null;
                }
                var key = scoredPrimaryKeyIterator.next();
                scannedKeys++;
                if (isInRange(key.partitionKey()) && controller.selects(key) && !isPartitionFull(key.partitionKey())
                    && (processedPartitions == null || !processedPartitions.contains(key.partitionKey())))
                {
                    selectedKeys++;
                    return key;
                }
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
            if (keyGivesPartition)
                return readPartition(pk, sourceKeys);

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
                UnfilteredRowIterator clusters = applyIndexFilter(counted, filterTree);

                if (clusters == null)
                    return null;

                // A primary key column has no cell to tell a stale key with (isIndexDataValid accepts any row), so the
                // row has to be live.
                if (isOrderedColumnPrimaryKey)
                    return readPrimaryKeyOrderedPartition(pk, partition, staticRow, clusters, validStaticKey);

                // A partition without rows is not a match: the filter has the ordering expression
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
                            return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(row), sourceKey, syntheticScoreColumn, controller.getOrderer(), nowInSec);
                        }
                    }
                }
                return null;
            }
        }

        /**
         * Whether the iterator stopped because it used its key budget.
         */
        public boolean exceededKeyBudget()
        {
            return exceededKeyBudget;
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
                    return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(unfiltered), sourceKey, syntheticScoreColumn, controller.getOrderer(), nowInSec);
                }
            }
            return null;
        }

        /**
         * Reads the partition of a key that stands for it: its live rows the query selects, up to the limits, or else its
         * static row if it is live and satisfies the filter on its own. The first valid key of a partition gives them;
         * the others are skipped.
         */
        private UnfilteredRowIterator readPartition(PrimaryKey pk, List<PrimaryKeyWithSortKey> sourceKeys)
        {
            DecoratedKey partitionKey = pk.partitionKey();
            if (processedPartitions.contains(partitionKey))
                return null;

            // a key with a clustering reads what the command selects in the partition too
            PrimaryKey partitionLevelKey = pk.hasClustering() ? pk.forStaticRow() : pk;
            try (UnfilteredRowIterator partition = controller.getPartition(partitionLevelKey, view, executionController))
            {
                queryContext.checkpoint();
                queryContext.addKeysFetched(sourceKeys.size());

                // The static row holds a static vector, so a key whose value it no longer holds is stale. A primary key
                // column has no cell, and any row is valid for its keys.
                Row staticRow = partition.staticRow();
                PrimaryKeyWithSortKey validKey = null;
                for (PrimaryKeyWithSortKey sourceKey : sourceKeys)
                {
                    if (sourceKey.isIndexDataValid(staticRow, nowInSec))
                    {
                        validKey = sourceKey;
                        break;
                    }
                }
                if (validKey == null)
                    return null;
                processedPartitions.add(partitionKey);

                UnfilteredRowIterator clusters = applyIndexFilter(fetchedRowsCounter.apply(partition), filterTree);
                if (clusters == null)
                    return null;

                boolean enforceStrictLiveness = partition.metadata().enforceStrictLiveness();
                List<Unfiltered> rows = liveRows(clusters, enforceStrictLiveness);
                if (rows.isEmpty() && (!staticRow.hasLiveData(nowInSec, enforceStrictLiveness)
                                       || !filterTree.isSatisfiedByStaticRow(partitionKey, staticRow)))
                    return null;
                return new PrimaryKeyIterator(partition, staticRow, rows, validKey, syntheticScoreColumn, controller.getOrderer(), nowInSec);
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
             *                There can only be more than one if the key stands for its partition (see readPartition).
             *                It is empty if only the static row is returned.
             */
            public PrimaryKeyIterator(UnfilteredRowIterator partition,
                                      Row staticRow,
                                      List<Unfiltered> content,
                                      PrimaryKeyWithSortKey primaryKeyWithSortKey,
                                      ColumnMetadata syntheticScoreColumn,
                                      Orderer orderer,
                                      long nowInSec)
            {
                super(partition.metadata(),
                      partition.partitionKey(),
                      partition.partitionLevelDeletion(),
                      partition.columns(),
                      staticRow,
                      partition.isReverseOrder(),
                      partition.stats());

                // The rows of a static vector don't get the synthetic score: the coordinator scores all the rows of
                // the partition with the vector of its static row (see TopKProcessor#processScoredPartition).
                if (syntheticScoreColumn == null
                    || isOrderedColumnStatic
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
                    scoredRows.add(withScore(originalRow, syntheticScoreColumn, score, nowInSec));
                }
                this.rows = scoredRows.iterator();
            }

            @Override
            protected Unfiltered computeNext()
            {
                return rows.hasNext() ? rows.next() : endOfData();
            }
        }
    }

    /**
     * Runs a filter-then-sort query that doesn't use ANN: reads the rows of the keys matching the WHERE clause, keeps
     * the LIMIT best rows by the live value or BM25 score of the ordering column, in the order of the index terms, and
     * returns them by primary key. Memory is bounded by the LIMIT rows and one partition batch.
     */
    private UnfilteredPartitionIterator selectTopRows(KeyRangeIterator keys, FilterTree filterTree, ReadExecutionController executionController)
    {
        Orderer orderer = controller.getOrderer();
        ColumnMetadata column = orderer.context.getDefinition();
        long nowInSec = command.nowInSec();
        Function<Row, Object> sortKey;
        Comparator<Triple<PartitionInfo, Row, ?>> comparator;
        TopKSelector<Triple<PartitionInfo, Row, Object>> topK;
        ColumnFamilyStore.ViewFragment view;
        // the keys are closed by the result retriever once it is created
        try
        {
            if (orderer.isBM25() && !controller.computeBm25Statistics())
            {
                FileUtils.closeQuietly(keys);
                return EmptyIterators.unfilteredPartition(command.metadata());
            }
            sortKey = rowSortKey(orderer, nowInSec);
            comparator = new TopKProcessor(command).indexRowComparator();
            topK = new TopKSelector<>(comparator, command.limits().count());
            // the ordering index holds a view of the table for the query
            view = controller.getQueryView(orderer.context).viewFragment;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(keys);
            throw t;
        }

        int rowsRead = 0;
        OrderingRangeKeys rangeKeys = controller.skipsByOrderingRange(orderer) ? new OrderingRangeKeys(keys, orderer, topK) : null;
        // Only the best rows of a partition up to the per-partition limit can be in the results, so the others mustn't
        // take the place of rows of other partitions: the per-partition limit is only applied after this.
        int perPartitionLimit = command.limits().perPartitionCount();
        boolean limitsPartitions = perPartitionLimit < command.limits().count();
        TopKSelector<Triple<PartitionInfo, Row, Object>> partitionTopK = null;
        DecoratedKey partitionKey = null;
        // The rows are kept by their ordering value, not by the LIMIT, so read whole batches.
        try (ResultRetriever partitions = new ResultRetriever(rangeKeys == null ? keys : rangeKeys, filterTree, PARTITION_ROW_BATCH_SIZE, view, executionController))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    // the rows of a partition can come in several batches, one after the other
                    if (limitsPartitions && !partition.partitionKey().equals(partitionKey))
                    {
                        if (partitionTopK != null)
                            topK.addAll(partitionTopK.getUnsortedShared());
                        partitionTopK = new TopKSelector<>(comparator, perPartitionLimit);
                        partitionKey = partition.partitionKey();
                    }
                    PartitionInfo partitionInfo = null;
                    while (partition.hasNext())
                    {
                        Row row = (Row) partition.next();
                        rowsRead++;
                        Object key = sortKey.apply(row);
                        if (key == null)
                            continue;
                        if (partitionInfo == null)
                            partitionInfo = PartitionInfo.create(partition);
                        (limitsPartitions ? partitionTopK : topK).add(Triple.of(partitionInfo, row, key));
                        if (rangeKeys != null)
                            rangeKeys.afterRow(rowsRead);
                    }
                }
            }
        }
        if (partitionTopK != null)
            topK.addAll(partitionTopK.getUnsortedShared());
        logger.debug("SAI filter-then-sort read {} rows matching the WHERE clause", rowsRead);
        Tracing.trace("SAI filter-then-sort read {} rows matching the WHERE clause", rowsRead);
        if (rangeKeys != null && rangeKeys.builds > 0)
            Tracing.trace("SAI filter-then-sort built {} ranges of the ordering index and dropped {}", rangeKeys.builds, rangeKeys.drops);

        ColumnMetadata scoreColumn = orderer.isBM25() ? fetchedScoreColumn(column) : null;
        TreeMap<PartitionInfo, TreeSet<Unfiltered>> rowsByPartition = new TreeMap<>(Comparator.comparing(pi -> pi.key));
        for (Triple<PartitionInfo, Row, Object> selected : topK.getUnsortedShared())
        {
            Row row = scoreColumn == null ? selected.getMiddle() : withScore(selected.getMiddle(), scoreColumn, (Float) selected.getRight(), nowInSec);
            rowsByPartition.computeIfAbsent(selected.getLeft(), k -> new TreeSet<>(command.metadata().comparator)).add(row);
        }

        return new InMemoryUnfilteredPartitionIterator(command, rowsByPartition);
    }

    /**
     * The WHERE keys of {@link #selectTopRows}, intersected with a range of the ordering index once the top-k is
     * full: a later row is kept only if its ordering value is better than that of the worst kept row. The range holds
     * the key of every such row, because the index of the memtable or SSTable holding the live value has it, and
     * stale entries only add keys whose rows are dropped by their live value. The bound is strict, because the keys
     * arrive in primary key order and ties are broken by primary key.
     */
    private class OrderingRangeKeys extends KeyRangeIterator
    {
        private static final int READS_PER_BUILD = 32;
        // a step of the range is a match or a skip of either iterator
        private static final int RANGE_STEPS_PER_CHECK = 64;
        // the source keys stepped through before skipping to the next key of the range
        private static final int STEPS_BEFORE_SKIP = 4;

        private final KeyRangeIterator source;
        private final Operator operator;
        private final TopKSelector<Triple<PartitionInfo, Row, Object>> topK;
        private final int rowsPerRange;
        private final boolean singlePartition = command.isSinglePartition();
        private final long startNanos = Clock.Global.nanoTime();

        @Nullable
        private KeyRangeIterator range;
        private ByteBuffer bound;
        private long buildNanos;
        private long rangeNanos;
        private Triple<PartitionInfo, Row, Object> worst;
        private long rowsNotKept;

        // since the range was tried
        private long stepNanos;
        private long removedKeys;
        private long sourceSkips;
        private int rangeSteps;

        private int rowsRead;
        private long nextCheck;
        private long backoff = 1;
        private long sourceKeys;
        private int builds;
        private int drops;

        OrderingRangeKeys(KeyRangeIterator source, Orderer orderer, TopKSelector<Triple<PartitionInfo, Row, Object>> topK)
        {
            super(source);
            this.source = source;
            this.operator = orderer.isAscending() ? Operator.LT : Operator.GT;
            this.topK = topK;
            this.rowsPerRange = Math.max(RANGE_STEPS_PER_CHECK, command.limits().count());
            // a range bounded by the worst of the first LIMIT rows holds about every key
            this.nextCheck = Math.max(ORDERING_RANGE_FIRST_ROWS, 2L * command.limits().count());
        }

        /**
         * Tries or tightens the range after a row of the WHERE keys was read and offered to the top-k.
         */
        void afterRow(int rowsRead)
        {
            this.rowsRead = rowsRead;
            // the worst kept row is replaced if, and only if, the row was kept
            Triple<PartitionInfo, Row, Object> previousWorst = worst;
            worst = topK.largestKept();
            if (range != null && worst == previousWorst)
                rowsNotKept++;
            if (rowsRead < nextCheck || worst == null)
                return;

            ByteBuffer worstValue = (ByteBuffer) worst.getRight();
            long now = Clock.Global.nanoTime();
            if (range == null ? paysToTry(worstValue, now) : tightens(worstValue, now))
                buildRange(worstValue, now);
            else
                nextCheck = rowsRead + rowsPerRange * (range == null ? backoff : 1);
        }

        /**
         * Whether to build a range for a better bound, once the rows read through the range that the top-k didn't
         * keep took as long to read as building it.
         */
        private boolean tightens(ByteBuffer worstValue, long nowNanos)
        {
            return !worstValue.equals(bound) && rowsNotKept * nanosPerRow(nowNanos) >= buildNanos;
        }

        /**
         * Whether the rows left take {@link #READS_PER_BUILD} times longer to read than building a range, as long as
         * the last one took, or as reading {@link #RANGE_STEPS_PER_CHECK} rows before the first, and the range holds no
         * more memtable keys than there are keys left by the memtable indexes' estimate: the range of a memtable index
         * is built and stepped through key by key. A range refused for its memtable keys counts as a dropped one for
         * the next try.
         */
        private boolean paysToTry(ByteBuffer bound, long nowNanos)
        {
            double nanosPerRow = nanosPerRow(nowNanos);
            double build = buildNanos > 0 ? buildNanos : RANGE_STEPS_PER_CHECK * nanosPerRow;
            long keysLeft = keysLeft();
            if (nanosPerRow * keysLeft <= READS_PER_BUILD * build)
                return false;
            if (controller.estimateOrderingRangeMemtableKeys(operator, bound) <= keysLeft)
                return true;
            backoff *= 8;
            return false;
        }

        /**
         * @return an upper bound on the WHERE keys left; the index counts the keys of every partition, so in a single
         * partition no more keys are assumed to be left than were read
         */
        private long keysLeft()
        {
            long left = source.getMaxKeys() - sourceKeys;
            return singlePartition ? Math.min(left, sourceKeys) : left;
        }

        /**
         * @return the time spent reading a row, apart from the time spent building and stepping through ranges
         */
        private double nanosPerRow(long nowNanos)
        {
            return (double) (nowNanos - startNanos - rangeNanos) / rowsRead;
        }

        private void buildRange(ByteBuffer newBound, long nowNanos)
        {
            boolean tried = range == null;
            FileUtils.closeQuietly(range);
            range = null;
            range = controller.buildOrderingRangeIterator(operator, newBound);
            buildNanos = Clock.Global.nanoTime() - nowNanos;
            rangeNanos += buildNanos;
            bound = newBound;
            rowsNotKept = 0;
            builds++;
            if (tried)
            {
                stepNanos = 0;
                removedKeys = 0;
                sourceSkips = 0;
                rangeSteps = 0;
            }
            nextCheck = rowsRead + rowsPerRange;
        }

        /**
         * Whether the range removed fewer keys than a quarter of its steps since it was tried, or stepping through it
         * took longer than reading the rows of the keys it removed would. A skip of the source passes keys that aren't
         * counted; they are estimated from the share of compared source keys that come before the range's key.
         */
        private boolean doesNotPay()
        {
            if (removedKeys * 4 < rangeSteps)
                return true;
            // every skip of the source is followed by another step, so at least half of the steps are not skips
            double removed = removedKeys + (double) sourceSkips * removedKeys / (rangeSteps - sourceSkips);
            return stepNanos > removed * nanosPerRow(Clock.Global.nanoTime());
        }

        private void dropRange()
        {
            FileUtils.closeQuietly(range);
            range = null;
            drops++;
            backoff *= 8;
            nextCheck = rowsRead + rowsPerRange * backoff;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            if (range == null)
                return nextSourceKey();

            long start = Clock.Global.nanoTime();
            PrimaryKey key = nextInRange();
            long nanos = Clock.Global.nanoTime() - start;
            stepNanos += nanos;
            rangeNanos += nanos;
            if (range == null && key == null)
                return nextSourceKey();
            return key == null ? endOfData() : key;
        }

        /**
         * @return the next source key in the range, or null if there is none or the range was dropped
         */
        private PrimaryKey nextInRange()
        {
            int steps = 0;
            while (source.hasNext() && range.hasNext())
            {
                int cmp = source.peek().compareTo(range.peek());
                if (cmp < 0 && steps++ < STEPS_BEFORE_SKIP)
                {
                    source.next();
                    sourceKeys++;
                    removedKeys++;
                    continue;
                }

                PrimaryKey key = null;
                if (cmp == 0)
                {
                    range.next();
                    sourceKeys++;
                    key = source.next();
                }
                else if (cmp < 0)
                {
                    source.skipTo(range.peek());
                    removedKeys++;
                    sourceSkips++;
                }
                else
                {
                    range.skipTo(source.peek());
                }
                steps = 0;
                if (++rangeSteps % RANGE_STEPS_PER_CHECK == 0 && doesNotPay())
                {
                    dropRange();
                    return key;
                }
                if (key != null)
                    return key;
            }
            return null;
        }

        private PrimaryKey nextSourceKey()
        {
            if (!source.hasNext())
                return endOfData();
            sourceKeys++;
            return source.next();
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            source.skipTo(nextKey);
            if (range != null)
                range.skipTo(nextKey);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(range);
            FileUtils.closeQuietly(source);
        }
    }

    /**
     * Returns the value a row is ordered by: the live value of the ordering column, or its BM25 score. Null if the
     * row has no live value, or an empty value that the index doesn't hold, so that it isn't ordered by the index
     * either.
     */
    private Function<Row, Object> rowSortKey(Orderer orderer, long nowInSec)
    {
        ColumnMetadata column = orderer.context.getDefinition();
        if (!orderer.isBM25())
        {
            boolean skipsEmptyValue = TypeUtil.skipsEmptyValue(orderer.context.getValidator());
            return row ->
            {
                Cell<?> cell = row.getCell(column);
                if (cell == null || !cell.isLive(nowInSec))
                    return null;
                ByteBuffer value = cell.buffer();
                return skipsEmptyValue && !value.hasRemaining() ? null : value;
            };
        }

        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        double[] idf = BM25Utils.idf(orderer.bm25stats, queryTerms);
        AbstractAnalyzer analyzer = orderer.context.getAnalyzerFactory().create();
        return row ->
        {
            Cell<?> cell = row.getCell(column);
            if (cell == null || !cell.isLive(nowInSec))
                return null;
            BM25Utils.DocTF doc = BM25Utils.EagerDocTF.createFromDocument(null, cell, analyzer, queryTerms);
            return doc == null ? null : BM25Utils.score(doc, idf, orderer.bm25stats.getAvgDocLength(), queryTerms);
        };
    }

    /**
     * @return the synthetic score column if the coordinator asks for it, null otherwise
     */
    @Nullable
    private ColumnMetadata fetchedScoreColumn(ColumnMetadata orderedColumn)
    {
        // When +score is added on the coordinator side, it's represented as a PrecomputedColumnFilter
        // even in a 'SELECT *' because WCF is not capable of representing synthetic columns.
        var column = ColumnMetadata.syntheticScoreColumn(orderedColumn, FloatType.instance);
        return command.columnFilter().fetchesExplicitly(column) ? column : null;
    }

    /**
     * Returns a copy of the row with the synthetic score column set to the given score.
     */
    private static Row withScore(Row originalRow, ColumnMetadata scoreColumn, float score, long nowInSec)
    {
        ArrayList<ColumnData> columnData = new ArrayList<>(originalRow.columnCount() + 1);

        for (var cd : originalRow)
            columnData.add(cd instanceof ComplexColumnData ? BTreeComplexColumn.from((ComplexColumnData) cd) : cd);

        columnData.add(BufferCell.live(scoreColumn, nowInSec, FloatType.instance.decompose(score)));

        return BTreeRow.create(originalRow.clustering(),
                               originalRow.primaryKeyLivenessInfo(),
                               originalRow.deletion(),
                               BTree.builder(ColumnData.comparator)
                                    .auto(true)
                                    .addAll(columnData)
                                    .build());
    }

    private static UnfilteredRowIterator applyIndexFilter(UnfilteredRowIterator partition, FilterTree tree)
    {
        FilteringPartitionIterator filtered = new FilteringPartitionIterator(partition, tree);
        if (!filtered.hasNext() && !filtered.matchesStaticRow())
        {
            filtered.close();
            return null;
        }
        return filtered;
    }

    /**
     * Filters the rows in the partition so that only non-static rows that match given filter are returned.
     */
    private static class FilteringPartitionIterator extends AbstractUnfilteredRowIterator
    {
        private final FilterTree filter;
        private final UnfilteredRowIterator rows;

        private final DecoratedKey key;
        private final Row staticRow;

        public FilteringPartitionIterator(UnfilteredRowIterator partition, FilterTree filter)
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
            this.key = partition.partitionKey();
            this.staticRow = partition.staticRow();
        }

        public boolean matchesStaticRow()
        {
            return filter.isSatisfiedBy(key, staticRow, staticRow);
        }

        @Override
        protected Unfiltered computeNext()
        {
            while (rows.hasNext())
            {
                Unfiltered row = rows.next();

                if (!row.isRow() || ((Row)row).isStatic())
                    continue;

                if (filter.isSatisfiedBy(key, row, staticRow))
                    return row;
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
