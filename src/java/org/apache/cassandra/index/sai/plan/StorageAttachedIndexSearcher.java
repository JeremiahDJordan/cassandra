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
import java.util.NavigableSet;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.MinMaxPriorityQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.concurrent.FastThreadLocal;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.CellSourceIdentifier;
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
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeComplexColumn;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.CellWithSource;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithDistance;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.btree.BTree;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

public class StorageAttachedIndexSearcher implements Index.Searcher
{
    protected static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexSearcher.class);

    private static final Comparator<SortedPlace> PLACES = SortedPlace.comparator(false);

    private static final int PARTITION_ROW_BATCH_SIZE = CassandraRelevantProperties.SAI_PARTITION_ROW_BATCH_SIZE.getInt();

    private final ReadCommand command;
    private final QueryController controller;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    // The ranges that this node replicates according to the coordinator of a top-K query, or null if it didn't send them
    @Nullable
    private final ReplicatedRanges replicatedRanges;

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
        this.replicatedRanges = command.replicatedRanges();
    }

    private boolean isReplicated(DecoratedKey key)
    {
        return replicatedRanges == null || replicatedRanges.contains(key.getToken());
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
    public UnfilteredPartitionIterator search(ReadExecutionController executionController) throws RequestTimeoutException
    {
        int retries = 0;
        while (true)
        {
            try
            {
                FilterTree filterTree = analyzeFilter();
                maybeTriggerReferencedIndexesGuardrail(filterTree, controller, command);

                controller.setExecutionController(executionController);
                Plan plan = controller.buildPlan();
                long keyBudget = controller.sortThenFilterKeyBudget();

                Iterator<? extends PrimaryKey> keysIterator = controller.buildIterator(plan);
                plan = controller.optimizedPlan();

                // Can't check for `command.isTopK()` because the planner could optimize sorting out
                UnfilteredPartitionIterator result;
                Orderer ordering = plan.ordering();
                if (ordering == null)
                {
                    assert keysIterator instanceof KeyRangeIterator;
                    result = new ResultRetriever((KeyRangeIterator) keysIterator, filterTree, executionController);
                }
                else if (command instanceof SortedReadCommand)
                {
                    result = new SortedRows(keysIterator, filterTree, executionController, ordering, keyBudget);
                }
                else
                {
                    // Created once, because its constructor fails if the ordering index has been dropped since
                    TopKProcessor processor;
                    try
                    {
                        processor = new TopKProcessor(command);
                    }
                    catch (Throwable t)
                    {
                        // the index may have been dropped since the keys were opened
                        FileUtils.closeQuietly((CloseableIterator<?>) keysIterator);
                        throw t;
                    }
                    ScoreOrderedResultRetriever retriever = scoreOrderedRetriever(keysIterator, filterTree, executionController, ordering,
                                                                                  command.limits().count(), command.limits().perPartitionCount(), keyBudget);
                    result = processor.filter(retriever);
                    if (retriever.exceededKeyBudget)
                    {
                        // The rows found so far are among those that the filter-then-sort finds again
                        result.close();
                        Tracing.logAndTrace(logger, "SAI sort-then-filter found fewer than {} rows in {} keys, falling back to filter-then-sort",
                                            command.limits().count(), keyBudget);
                        keysIterator = controller.fallBackToFilterThenSort();
                        retriever = scoreOrderedRetriever(keysIterator, filterTree, executionController, ordering,
                                                          command.limits().count(), command.limits().perPartitionCount(), Long.MAX_VALUE);
                        result = processor.filter(retriever);
                    }
                }
                return CountReturnedTransformation.apply(result, queryContext, command instanceof SortedReadCommand, controller::finish);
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

    @SuppressWarnings("unchecked")
    private ScoreOrderedResultRetriever scoreOrderedRetriever(Iterator<? extends PrimaryKey> keysIterator,
                                                              FilterTree filterTree,
                                                              ReadExecutionController executionController,
                                                              Orderer ordering,
                                                              int limit,
                                                              int maxRowsPerPartition,
                                                              long keyBudget)
    {
        assert !(keysIterator instanceof KeyRangeIterator);
        CloseableIterator<PrimaryKeyWithSortKey> scoredKeysIterator = (CloseableIterator<PrimaryKeyWithSortKey>) keysIterator;
        try
        {
            return new ScoreOrderedResultRetriever(scoredKeysIterator, filterTree, controller,
                                                   executionController, queryContext,
                                                   command.nowInSec(),
                                                   limit,
                                                   maxRowsPerPartition,
                                                   ordering.context.getDefinition(),
                                                   keyBudget);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(scoredKeysIterator);
            throw t;
        }
    }

    /**
     * The rows of a {@link SortedReadCommand} in the order of their places, each as a partition of its own.
     */
    private final class SortedRows extends AbstractIterator<UnfilteredRowIterator> implements UnfilteredPartitionIterator
    {
        private final class SortedRow
        {
            private final SortedPlace place;
            private final ImmutableBTreePartition partition;

            private SortedRow(SortedPlace place, ImmutableBTreePartition partition)
            {
                this.place = place;
                this.partition = partition;
            }
        }

        private static final int FIRST_BATCH = 32;

        private final SortedReadCommand sorted = (SortedReadCommand) command;
        private final FilterTree filterTree;
        private final ReadExecutionController executionController;
        private final Orderer ordering;
        private final SortedOrder order;
        private final Queue<SortedRow> rows = new ArrayDeque<>();
        /** The rows of a batch are all in memory, so there are fewer of them if they are large. */
        private final long maxBatchBytes = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 8;
        private int lastBatch = FIRST_BATCH / 2;
        /** Starts with a row of the mean size of the table. */
        private long readRows = 1;
        private long readBytes = (long) controller.planFactory.tableMetrics.avgBytesPerRow;
        private int givenRows;
        private ScoreOrderedResultRetriever retriever;
        private boolean isExhausted;
        @Nullable
        private SortedPlace last;

        /**
         * Reads the first rows already, as the search can find then that an index was dropped.
         */
        private SortedRows(Iterator<? extends PrimaryKey> keys, FilterTree filterTree, ReadExecutionController executionController, Orderer ordering, long keyBudget)
        {
            this.filterTree = filterTree;
            this.executionController = executionController;
            this.ordering = ordering;
            this.last = sorted.after();
            this.retriever = retriever(keys, keyBudget);
            try
            {
                this.order = ordering.columnOrder();
                read();
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(this.retriever);
                throw t;
            }
        }

        /**
         * The coordinator applies the limit for each partition, as a row of a list can turn out to be old. Only if it asks
         * no other replica, without digests, further rows of a partition are left out here as well.
         */
        private ScoreOrderedResultRetriever retriever(Iterator<? extends PrimaryKey> keys, long keyBudget)
        {
            int maxRowsPerPartition = sorted.digestVersion() == 0 ? sorted.limits().perPartitionCount() : Integer.MAX_VALUE;
            return scoreOrderedRetriever(keys, filterTree, executionController, ordering, sorted.rowLimit(), maxRowsPerPartition, keyBudget);
        }

        private int nextBatch()
        {
            long fitting = maxBatchBytes * readRows / Math.max(1, readBytes);
            long batch = Math.min(Math.min(fitting, 2L * lastBatch), sorted.rowLimit() - givenRows);
            return (int) Math.max(1, batch);
        }

        /**
         * The retriever gives the rows of a batch in the order of their keys. More of them, which are needed if one
         * isn't live any more, come one by one in the order of their places.
         */
        private void read()
        {
            int count = nextBatch();
            lastBatch = count;
            retriever.startBatch(count);
            List<SortedRow> read = new ArrayList<>(count);
            while (read.size() < count && retriever.hasNext())
            {
                ImmutableBTreePartition partition;
                try (UnfilteredRowIterator next = retriever.next())
                {
                    partition = ImmutableBTreePartition.create(next);
                }
                Row row = partition.lastRow();
                readRows++;
                readBytes += row.dataSize();
                SortedPlace place = order.place(RowKey.of(partition.partitionKey(), row.clustering(), partition.metadata().comparator), row, command.nowInSec());
                // a write during the search can move a row to before the ones that were given
                if (place != null && (last == null || PLACES.compare(place, last) > 0))
                    read.add(new SortedRow(place, partition));
            }
            if (retriever.exceededKeyBudget)
            {
                Tracing.logAndTrace(logger, "SAI sort-then-filter found too few rows in the keys that it can read, falling back to filter-then-sort");
                retriever.close();
                retriever = null;
                retriever = retriever(controller.fallBackToFilterThenSort(), Long.MAX_VALUE);
                read();
                return;
            }
            isExhausted = read.size() < count;
            read.sort((left, right) -> PLACES.compare(left.place, right.place));
            rows.addAll(read);
        }

        @Override
        protected UnfilteredRowIterator computeNext()
        {
            if (rows.isEmpty() && !isExhausted)
                read();
            SortedRow row = rows.poll();
            if (row == null)
                return endOfData();
            last = row.place;
            givenRows++;
            sorted.readAccount().countGiven(row.partition.lastRow());
            return sorted.withRow(row.partition.unfilteredIterator(), row.partition.lastRow());
        }

        @Override
        public TableMetadata metadata()
        {
            return command.metadata();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(retriever);
        }
    }

    static void maybeTriggerReferencedIndexesGuardrail(FilterTree filterTree, QueryController controller, ReadCommand command)
    {
        if (!Guardrails.saiSSTableIndexesPerQuery.enabled())
            return;

        int numReferencedIndexes = filterTree.maxSSTableIndexesPerExpression(controller);
        Orderer orderer = controller.getOrderer();
        // Explicit null placement and multi-column BM25 have no existence check in the filter tree.
        if (orderer != null && (orderer.includesNulls() || orderer.isMultiColumnBM25()))
        {
            List<IndexContext> contexts = orderer.isMultiColumnBM25() ? orderer.bm25Contexts() : Collections.singletonList(orderer.context);
            for (int i = 0; i < contexts.size(); i++)
            {
                int count = 0;
                for (SSTableIndex index : contexts.get(i).getView().getIndexes())
                    if (controller.indexInRange(index))
                        count++;
                numReferencedIndexes = Math.max(count, numReferencedIndexes);
            }
        }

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
               ? () -> QueryMonitorableExecutionInfo.create(queryContext, controller.optimizedPlan())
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

            UnfilteredRowIterator iterator = nextRowIterator(this::nextSelectedKeysInRange);
            return iterator != null
                   ? iteratePartition(iterator)
                   : endOfData();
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
            while (!controller.selects(firstKey) || isEqualToLastKey(firstKey) || skipsUnreplicated(firstKey));

            lastKey = firstKey;
            threadLocalNextKeys.add(firstKey);
            // A key without a clustering (e.g. the key of a static row) reads its whole partition, and every other
            // key of that partition would be skipped as equal to it, so don't walk them now: for a wide partition,
            // that would read all its keys before returning its first row, even if a LIMIT only needs a few rows.
            if (firstKey.hasClustering())
                fillNextSelectedKeysInPartition(firstKey.partitionKey(), threadLocalNextKeys);
            return threadLocalNextKeys;
        }

        private boolean skipsUnreplicated(PrimaryKey key)
        {
            if (isReplicated(key.partitionKey()))
                return false;

            // Skipped keys aren't read, so nothing else checks the timeout.
            queryContext.checkpoint();
            return true;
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
            // The first keys' read can be empty and declare no columns, so declare every fetched column.
            return new AbstractUnfilteredRowIterator(
                startIter.metadata(),
                startIter.partitionKey(),
                startIter.partitionLevelDeletion(),
                command.columnFilter().fetchedColumns(),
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
            // its keys can hold on to what this query used
            nextKeys.get().clear();
        }
    }

    /**
     * A result retriever that consumes an iterator primary keys sorted by some score, materializes the row for each
     * primary key (each primary key is required to be fully qualified and should only point to one row, unless the
     * ordered column is static or in the partition key), apply the filter tree to the row to test that the real row
     * satisfies the WHERE clause, and finally tests that the row is valid for the ORDER BY clause. The class performs
     * some optimizations to avoid materializing rows unnecessarily. See the class for more details.
     * <p>
     * If the ordered column is static, its index has one key per partition, pointing to the static row. All the rows
     * of that partition share the sort value of the static row, so each key produces a partition with all its rows
     * that satisfy the WHERE clause, up to the limit. So does the first key of a partition if the ordered column is in
     * the partition key of a table with clustering columns: its static row and all its rows have the same value.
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

        // Of the rows that were given or are in overwrittenRows
        private final HashSet<PrimaryKey> processedKeys;
        private final Queue<UnfilteredRowIterator> pendingRows;

        // Rows whose index entry is outdated because of a write to a memtable, at the place of their current value.
        // The memtable's index may have given its keys before the write, so scoredPrimaryKeyIterator may lack them.
        private final MinMaxPriorityQueue<PrimaryKeyIterator> overwrittenRows;
        private int overwrittenRowCount;
        private final Comparator<? super PrimaryKeyWithSortKey> comparator;

        // The next key of scoredPrimaryKeyIterator, if it was compared with overwrittenRows and not taken
        @Nullable
        private PrimaryKeyWithSortKey peekedKey;

        // Null indicates we are not sending the synthetic score column to the coordinator
        @Nullable
        private final ColumnMetadata syntheticScoreColumn;

        // Whether each key selects all the rows of its partition: the ordered column is static, or in the partition key
        // of a table with clustering columns
        private final boolean keySelectsPartition;
        // The partitions read so far, if each key selects its partition. The keys of a static row from a memtable and
        // from an sstable are equal but don't hash the same, so they can't tell the partitions read.
        @Nullable
        private final Set<DecoratedKey> processedPartitions;

        // Whether the ordered column is a primary key column, which no cell holds, so the liveness of a row tells a
        // stale key
        private final boolean isOrderedColumnPrimaryKey;

        // The limit requested by the query. We cannot load more than softLimit rows in bulk because we only want
        // to fetch the topk rows where k is the limit. However, we allow the iterator to fetch more rows than the
        // soft limit to avoid confusing behavior. When the softLimit is reached, the iterator will fetch one row
        // at a time.
        private final int softLimit;
        private int returnedRowCount = 0;
        // As softLimit, but for the rows of the current batch, if the caller takes them in several ones
        private int batchEnd = Integer.MAX_VALUE;

        // The limit, or the per-partition limit (PER PARTITION LIMIT, or 1 for SELECT DISTINCT) if lower
        private final int maxRowsPerPartition;

        // Rows returned per partition, when a key gives one row and the per-partition limit is lower than the limit
        @Nullable
        private final Map<DecoratedKey, Integer> rowsByPartition;

        // Whether we materialize one key at a time, to return the rows in score order: see fillPendingRows
        private final boolean oneKeyAtATime;

        // The iterator stops when it needs the row of another key after those of keyBudget selected keys
        private final long keyBudget;
        private long selectedKeys = 0;
        private boolean exceededKeyBudget = false;

        private final FilteredCandidates candidates;

        // The next keys of scoredPrimaryKeyIterator, which were loaded together
        private final Queue<PrimaryKeyWithSortKey> keysAhead = new ArrayDeque<>();

        private ScoreOrderedResultRetriever(CloseableIterator<PrimaryKeyWithSortKey> scoredPrimaryKeyIterator,
                                            FilterTree filterTree,
                                            QueryController controller,
                                            ReadExecutionController executionController,
                                            QueryContext queryContext,
                                            long nowInSec,
                                            int limit,
                                            int maxRowsPerPartition,
                                            ColumnMetadata orderedColumn,
                                            long keyBudget)
        {
            this.view = controller.getOrderingQueryView().viewFragment;
            this.keyRanges = controller.dataRanges().stream().map(DataRange::keyRange).collect(Collectors.toList());
            this.coversFullRing = keyRanges.size() == 1 && RangeUtil.coversFullRing(keyRanges.get(0));

            this.scoredPrimaryKeyIterator = scoredPrimaryKeyIterator;
            this.filterTree = filterTree;
            this.executionController = executionController;
            this.queryContext = queryContext;
            this.nowInSec = nowInSec;
            this.fetchedRowsCounter = new CountFetchedTransformation(queryContext, nowInSec);

            this.processedKeys = new HashSet<>(limit);
            this.pendingRows = new ArrayDeque<>(limit);
            this.comparator = controller.getOrderer().getComparator();
            this.overwrittenRows = MinMaxPriorityQueue.<PrimaryKeyIterator>orderedBy((a, b) -> comparator.compare(a.sortKey, b.sortKey))
                                                      .create();
            this.softLimit = limit;
            this.maxRowsPerPartition = Math.min(limit, maxRowsPerPartition);
            this.keyBudget = keyBudget;

            // When +score is added on the coordinator side, it's represented as a PrecomputedColumnFilter
            // even in a 'SELECT *' because WCF is not capable of representing synthetic columns.
            // This can be simplified when we remove ANN_USE_SYNTHETIC_SCORE
            var tempColumn = ColumnMetadata.syntheticScoreColumn(orderedColumn, FloatType.instance);
            var isScoreFetched = controller.command().columnFilter().fetchesExplicitly(tempColumn);
            this.syntheticScoreColumn = isScoreFetched ? tempColumn : null;
            this.keySelectsPartition = orderedColumn.isStatic() || (orderedColumn.isPartitionKey() && controller.metadata().hasClustering());
            this.isOrderedColumnPrimaryKey = orderedColumn.isPrimaryKeyColumn();
            this.processedPartitions = keySelectsPartition ? new HashSet<>() : null;
            this.rowsByPartition = !keySelectsPartition && maxRowsPerPartition < softLimit ? new HashMap<>() : null;
            this.oneKeyAtATime = keySelectsPartition || rowsByPartition != null || controller.getOrderer().includesNulls();
            this.candidates = controller.filteredCandidates(this::nextSelectedKeyInRange, softLimit);
        }

        /**
         * Starts a batch when all rows of the one before were taken.
         */
        private void startBatch(int rows)
        {
            batchEnd = returnedRowCount + rows;
        }

        @Override
        public UnfilteredRowIterator computeNext()
        {
            if (pendingRows.isEmpty())
                fillPendingRows();
            returnedRowCount++;
            // Because we know ordered keys are fully qualified, we do not iterate partitions
            return !pendingRows.isEmpty() ? pendingRows.poll() : endOfData();
        }

        /**
         * Fills the pendingRows queue to generate a queue of row iterators for the supplied keys by repeatedly calling
         * {@link #readAndValidatePartition} until it gives enough non-null results.
         */
        private void fillPendingRows()
        {
            // A batch of keys is materialized in primary key order, not score order, which is only fine if all its
            // rows make it to the results. So we go one key at a time when a key can give several rows (an ordered
            // column that is static or in the partition key), or with a per-partition limit lower than the limit,
            // where only the best rows of each partition are kept and full partitions are skipped unread (that can
            // scan the whole ordering index).
            if (oneKeyAtATime)
            {
                while (pendingRows.isEmpty())
                {
                    PrimaryKeyWithSortKey key = nextCandidate(1);
                    if (takeOverwrittenRow(key) || key == null)
                        return;
                    var partitionIterator = readAndValidatePartition(key.primaryKey(), Collections.singletonList(key));
                    if (partitionIterator != null)
                        pendingRows.add(partitionIterator);
                }
                return;
            }

            // We always want to get at least 1.
            int missingRows = Math.max(1, Math.min(softLimit, batchEnd) - returnedRowCount);
            while (missingRows > 0)
            {
                // Group PKs by source sstable/memtable
                Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys = new HashMap<>();
                // We want to get the first unique `missingRows` keys to materialize
                fillKeys(groupedKeys, missingRows);
                // Sort the primary keys by PrK order, just in case that helps with cache and disk efficiency
                PriorityQueue<PrimaryKey> primaryKeyPriorityQueue = new PriorityQueue<>(groupedKeys.keySet());

                // The caller needs a row for each key that doesn't give one, so the next round takes as many more keys
                missingRows = 0;
                while (!primaryKeyPriorityQueue.isEmpty())
                {
                    PrimaryKey pk = primaryKeyPriorityQueue.poll();
                    UnfilteredRowIterator partitionIterator = readAndValidatePartition(pk, groupedKeys.get(pk));
                    if (partitionIterator != null)
                        pendingRows.add(partitionIterator);
                    else
                        missingRows++;
                }
            }
        }

        /**
         * Fills the `groupedKeys` Map with the next `count` unique primary keys that are in the keys produced by calling
         * {@link #nextCandidate}. We map PrimaryKey to {@literal List<PrimaryKeyWithSortKey>} because the same
         * primary key can be in the result set multiple times, but with different source tables. An overwritten row that
         * comes before the next key takes its place and goes to the pendingRows, as it was read already.
         * @param groupedKeys the map to fill
         * @param count the number of unique PrimaryKeys to consume from the iterator
         */
        private void fillKeys(Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys, int count)
        {
            int targetSize = count;
            while (groupedKeys.size() < targetSize)
            {
                PrimaryKeyWithSortKey primaryKeyWithSortKey = nextCandidate(targetSize - groupedKeys.size());
                if (takeOverwrittenRow(primaryKeyWithSortKey))
                {
                    targetSize--;
                    continue;
                }
                if (primaryKeyWithSortKey == null)
                    return;
                groupedKeys.computeIfAbsent(primaryKeyWithSortKey.primaryKey(), k -> new ArrayList<>()).add(primaryKeyWithSortKey);
            }
        }

        /**
         * Determine if the key is in one of the queried key ranges, and in one that this node replicates. We do not
         * iterate through results in {@link PrimaryKey} order, so we have to check each range.
         *
         * @param key a partition key
         * @return true if the key is in one of the queried key ranges, and in one that this node replicates
         */
        private boolean isInRange(DecoratedKey key)
        {
            if (!isReplicated(key))
                return false;

            if (coversFullRing)
                return true;

            for (AbstractBounds<PartitionPosition> range : keyRanges)
                if (range.contains(key))
                    return true;
            return false;
        }

        /**
         * Returns the next of the {@link #candidates}, or null if there are no more.
         *
         * @param needed how many of them are needed at least, with this one
         */
        private @Nullable PrimaryKeyWithSortKey nextCandidate(int needed)
        {
            if (peekedKey != null)
            {
                PrimaryKeyWithSortKey key = peekedKey;
                peekedKey = null;
                if (!isPartitionFull(key.partitionKey()))
                    return key;
            }
            return candidates.next(needed);
        }

        /**
         * Returns the next available key contained by one of the keyRanges and selected by the queryController.
         * If the next key falls out of the current key range, it skips to the next key range, and so on.
         * If no more keys accepted by the controller are available, or the key budget is used, returns null.
         *
         * @param needed how many of these keys are needed at least, with this one
         */
        private @Nullable PrimaryKeyWithSortKey nextSelectedKeyInRange(int needed)
        {
            while (!exceededKeyBudget && (!keysAhead.isEmpty() || scoredPrimaryKeyIterator.hasNext()))
            {
                PrimaryKeyWithSortKey key = nextScoredKey(needed);
                if (controller.getOrderer().isAfterCursor(key) && isInRange(key.partitionKey())
                    && controller.selects(key) && !isPartitionFull(key.partitionKey())
                    && (processedPartitions == null || !processedPartitions.contains(key.partitionKey())))
                {
                    exceededKeyBudget = selectedKeys++ >= keyBudget;
                    return exceededKeyBudget ? null : key;
                }
                // Skipped keys aren't read, so nothing else checks the timeout.
                queryContext.checkpoint();
            }
            return null;
        }

        /**
         * The whole key of each row is read next, so those of the rows that are needed are loaded together, as many as the
         * query can load at the same time.
         */
        private PrimaryKeyWithSortKey nextScoredKey(int needed)
        {
            if (!keysAhead.isEmpty())
                return keysAhead.poll();

            PrimaryKeyWithSortKey first = scoredPrimaryKeyIterator.next();
            long count = Math.min(needed, keyBudget - selectedKeys);
            if (count > 1)
                count = Math.min(count, PrimaryKeyWithSource.rowsAtOnce(first));
            if (count <= 1)
            {
                queryContext.checkpoint();
                return first;
            }

            keysAhead.add(first);
            while (keysAhead.size() < count && scoredPrimaryKeyIterator.hasNext())
                keysAhead.add(scoredPrimaryKeyIterator.next());
            PrimaryKeyWithSource.loadTogether(keysAhead, queryContext);
            return keysAhead.poll();
        }

        /**
         * @return whether the per-partition limit doesn't let more rows of the partition be in the results
         */
        private boolean isPartitionFull(DecoratedKey partitionKey)
        {
            return rowsByPartition != null && rowsByPartition.getOrDefault(partitionKey, 0) >= maxRowsPerPartition;
        }

        /**
         * Skips the next keys of a partition, because the per-partition limit doesn't let more of its rows in the
         * results. With tie breakers, {@link TopKProcessor} tells it, as it compares the rows that tie.
         */
        void skipPartition(DecoratedKey partitionKey)
        {
            rowsByPartition.put(partitionKey, maxRowsPerPartition);
        }

        private void countReturnedRow(DecoratedKey partitionKey)
        {
            if (rowsByPartition != null && !controller.getOrderer().hasTieBreakers())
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
         *         - The row data does not match the index metadata for any of the provided primary keys. If the current
         *           value is in a memtable, the row is added to the overwrittenRows.
         */
        public UnfilteredRowIterator readAndValidatePartition(PrimaryKey pk, List<PrimaryKeyWithSortKey> sourceKeys)
        {
            // If we've already processed the key, we can skip it. Because the score ordered iterator does not
            // deduplicate rows, we could see dupes if a row is in the ordering index multiple times. This happens
            // in the case of dupes and of overwrites.
            if (processedKeys.contains(pk))
                return null;

            // The key of a static row reads the rows of the partition that the command selects
            PrimaryKey readKey = keySelectsPartition ? pk.forStaticRow() : pk;
            try (UnfilteredRowIterator partition = queryContext.countRead(controller.getPartition(readKey, view, executionController)))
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

                boolean overwritten = validStaticKey == null;
                if (overwritten)
                {
                    validStaticKey = currentSortKey(pk, staticRow);
                    if (validStaticKey == null)
                        return null;
                }

                // Whether it matches or not, the partition is read once
                if (keySelectsPartition)
                    processedPartitions.add(partition.partitionKey());

                UnfilteredRowIterator counted = fetchedRowsCounter.apply(partition);
                // Scored queries do not involve RFP, and therefore can ignore range tombstones.
                UnfilteredRowIterator clusters = applyIndexFilter(counted, filterTree, false);

                if (clusters == null)
                    return null;

                // If the ordered column is static or in the partition key, its key selects every row of the partition
                // that satisfies the filter, and the static row is the one to validate.
                if (keySelectsPartition)
                {
                    RowPurger rowPurger = partition.metadata().rowPurger();
                    List<Unfiltered> rows = new ArrayList<>();
                    // No more than maxRowsPerPartition rows of a single partition can be in the results. Deleted rows
                    // don't count, so we skip them.
                    while (rows.size() < maxRowsPerPartition && clusters.hasNext())
                    {
                        Unfiltered unfiltered = clusters.next();
                        if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, rowPurger))
                            rows.add(unfiltered);
                    }
                    // If no row is live, only the static row can be returned, if it is live and satisfies the filter on
                    // its own. A deleted row can satisfy a clustering restriction, but the partition doesn't match then.
                    if (rows.isEmpty() && (!staticRow.hasLiveData(nowInSec, rowPurger)
                                           || !filterTree.isSatisfiedByStaticRow(partition.partitionKey(), staticRow)))
                        return null;
                    PrimaryKeyIterator result = new PrimaryKeyIterator(partition, staticRow, rows, validStaticKey, syntheticScoreColumn, controller.getOrderer());
                    if (!overwritten)
                        return result;
                    addOverwrittenRow(result);
                    return null;
                }

                // A primary key column has no cell to tell a stale key with (isIndexDataValid accepts any row), so the
                // row has to be live.
                if (isOrderedColumnPrimaryKey)
                    return readPrimaryKeyOrderedRow(pk, partition, staticRow, clusters, validStaticKey);

                // A regular ordered column's key is that of a row, so without rows nothing matches: the static row can't
                // satisfy the filter, which has the ordering expression, on its own
                if (!clusters.hasNext())
                    return null;

                var row = clusters.next();
                if (!row.isRangeTombstoneMarker())
                {
                    for (PrimaryKeyWithSortKey sourceKey : sourceKeys)
                    {
                        // Each of these primary keys are equal, but they have different source tables.
                        // Only one can be valid.
                        if (sourceKey.isIndexDataValid((Row) row, nowInSec)
                            && (sourceKey.sourceTable() != null || ((Row) row).hasLiveData(nowInSec, partition.metadata().rowPurger())))
                        {
                            // We can only count the pk as processed once we know it was valid for one of the
                            // scored keys.
                            processedKeys.add(pk);
                            countReturnedRow(partition.partitionKey());
                            return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(row), sourceKey, syntheticScoreColumn, controller.getOrderer());
                        }
                    }
                    // the scan for rows without a value gives the keys of all rows
                    PrimaryKeyWithSortKey currentKey = isWithoutValue(sourceKeys.get(0)) ? null : currentSortKey(pk, (Row) row);
                    if (currentKey != null)
                    {
                        processedKeys.add(pk);
                        addOverwrittenRow(new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(row), currentKey, syntheticScoreColumn, controller.getOrderer()));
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
        private UnfilteredRowIterator readPrimaryKeyOrderedRow(PrimaryKey pk,
                                                               UnfilteredRowIterator partition,
                                                               Row staticRow,
                                                               UnfilteredRowIterator clusters,
                                                               PrimaryKeyWithSortKey sourceKey)
        {
            RowPurger rowPurger = partition.metadata().rowPurger();
            while (clusters.hasNext())
            {
                Unfiltered unfiltered = clusters.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, rowPurger))
                {
                    processedKeys.add(pk);
                    countReturnedRow(partition.partitionKey());
                    return new PrimaryKeyIterator(partition, staticRow, Collections.singletonList(unfiltered), sourceKey, syntheticScoreColumn, controller.getOrderer());
                }
            }
            return null;
        }

        private void addOverwrittenRow(PrimaryKeyIterator row)
        {
            // A partition can't take more than its limit of the places in the queue either.
            if (rowsByPartition != null && overwrittenRows.size() >= maxRowsPerPartition)
            {
                int count = 0;
                PrimaryKeyIterator worst = row;
                for (PrimaryKeyIterator other : overwrittenRows)
                {
                    if (!other.partitionKey().equals(row.partitionKey()))
                        continue;
                    count++;
                    if (comparator.compare(other.sortKey, worst.sortKey) > 0)
                        worst = other;
                }
                if (count == maxRowsPerPartition)
                {
                    processedKeys.remove(worst.sortKey.primaryKey());
                    if (worst == row)
                        return;
                    overwrittenRows.remove(worst);
                    overwrittenRowCount--;
                }
            }

            overwrittenRows.add(row);
            overwrittenRowCount += row.rowCount;
            // A static value can give a whole partition. Keep it only if at least one row can make the limit.
            while (overwrittenRowCount - overwrittenRows.peekLast().rowCount >= softLimit)
            {
                PrimaryKeyIterator last = overwrittenRows.pollLast();
                overwrittenRowCount -= last.rowCount;
                processedKeys.remove(last.sortKey.primaryKey());
            }
        }

        /** Whether the key comes from the scan for NULLS FIRST or NULLS LAST. */
        private boolean isWithoutValue(PrimaryKeyWithSortKey key)
        {
            return key.sourceTable() == null && controller.getOrderer().includesNulls();
        }

        private boolean takeOverwrittenRow(@Nullable PrimaryKeyWithSortKey next)
        {
            while (!overwrittenRows.isEmpty() && (next == null || isWithoutValue(next) || comparator.compare(overwrittenRows.peek().sortKey, next) <= 0))
            {
                PrimaryKeyIterator row = overwrittenRows.poll();
                overwrittenRowCount -= row.rowCount;
                if (isPartitionFull(row.partitionKey()))
                    continue;
                countReturnedRow(row.partitionKey());
                pendingRows.add(row);
                peekedKey = next;
                return true;
            }
            return false;
        }

        /**
         * @return the sort key of the row's current value, or null if the value isn't in a memtable, or isn't indexed
         */
        private @Nullable PrimaryKeyWithSortKey currentSortKey(PrimaryKey pk, Row row)
        {
            Orderer orderer = controller.getOrderer();
            // it scores the current values of the rows itself
            if (orderer.isBM25() && controller.usesMultiColumnBM25Executor())
                return null;

            IndexContext context = orderer.context;
            Cell<?> cell = row.getCell(context.getDefinition());
            if (cell == null || !cell.isLive(nowInSec) || !(cell instanceof CellWithSource))
                return null;

            CellSourceIdentifier source = ((CellWithSource<?>) cell).sourceTable();
            if (!(source instanceof Memtable))
                return null;

            if (orderer.isBM25())
                return BM25Utils.computeScore(pk, cell, orderer, (Memtable) source);

            if (orderer.isANN())
            {
                if (!context.validateMaxTermSize(pk.partitionKey(), cell.buffer(), context.version()))
                    return null;
                float score = orderer.score(cell.buffer());
                // The index leaves out vectors without a similarity, which can come from the commit log.
                return Float.isNaN(score) ? null : new PrimaryKeyWithScore(context, (Memtable) source, pk, score);
            }

            ByteBuffer sortKey = context.sortKey(cell);
            if (sortKey == null)
                return null;
            if (orderer.isGeo())
                return PrimaryKeyWithDistance.create(context, source, pk, orderer.geoOrder(), sortKey);

            ByteBuffer value = TypeUtil.asIndexBytes(sortKey, context.getValidator());
            if (!context.validateMaxTermSize(pk.partitionKey(), value, context.version()))
                return null;
            ByteComparable encoded = context.version().onDiskFormat().encodeForTrie(value, context.getValidator());
            PrimaryKeyWithByteComparable key = new PrimaryKeyWithByteComparable(context, (Memtable) source, pk, encoded);
            return orderer.isAfterCursor(key) ? key : null;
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
            private final PrimaryKeyWithSortKey sortKey;
            private final int rowCount;

            /**
             * @param content the rows of the partition, which all have the sort value of {@code primaryKeyWithSortKey}.
             *                There can only be more than one if the ordered column is static or in the partition key. It
             *                is empty if only the static row is returned.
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
                this.sortKey = primaryKeyWithSortKey;
                this.rowCount = Math.max(1, content.size());

                // Only a regular ordered column has the synthetic score, and its key gives a single row
                if (content.isEmpty() || syntheticScoreColumn == null || !(primaryKeyWithSortKey instanceof PrimaryKeyWithScore))
                {
                    this.rows = content.iterator();
                    return;
                }

                // Clone the original Row
                Row originalRow = (Row) content.get(0);
                ArrayList<ColumnData> columnData = new ArrayList<>(originalRow.columnCount() + 1);

                // a column that only the filter needs is read with its value, which the coordinator has no use for
                ColumnFilter selected = controller.command().columnFilter();
                for (var cd : originalRow)
                {
                    if (cd instanceof ComplexColumnData)
                        columnData.add(BTreeComplexColumn.from((ComplexColumnData) cd));
                    else
                        columnData.add(selected.fetchedColumnIsQueried(cd.column()) ? cd : ((Cell<?>) cd).withSkippedValue());
                }

                // inject +score as a new column, with the timestamp of the ordered cell it is computed from. With an
                // older timestamp, a row deletion that the row's data supersedes (a row deleted and written again)
                // would shadow the score, and the coordinator would drop it when it deserializes the row.
                float score = ((PrimaryKeyWithScore) primaryKeyWithSortKey).getExactScore(orderer, originalRow);
                long scoreTimestamp = orderer.isMultiColumnBM25()
                                      ? PrimaryKeyWithMultiColumnScore.maxLiveColumnTimestamp(originalRow, orderer.bm25Contexts(), nowInSec)
                                      : originalRow.getCell(orderer.context.getDefinition()).timestamp();
                columnData.add(BufferCell.live(syntheticScoreColumn,
                                               scoreTimestamp,
                                               FloatType.instance.decompose(score)));

                Unfiltered row = BTreeRow.create(originalRow.clustering(),
                                                 originalRow.primaryKeyLivenessInfo(),
                                                 originalRow.deletion(),
                                                 BTree.builder(ColumnData.comparator)
                                                      .auto(true)
                                                      .addAll(columnData)
                                                      .build());
                this.rows = Collections.singletonList(row).iterator();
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
     * Filters the rows in the partition so that only non-static rows that match given filter are returned.
     * <p>
     * If {@code matchTombstones} is true, range tombstone markers are also returned, but only if at least one row
     * (or the static row) matches the filter: range tombstones do not constitute matches on their own, so they are
     * buffered until the first match and discarded if there is none (CASSANDRA-21332). Otherwise, a matching row in a
     * range tombstone gets the tombstone's deletion as its own, so that it shadows the older data of the row that
     * other replicas return.
     */
    private static class FilteringPartitionIterator extends AbstractUnfilteredRowIterator
    {
        private final FilterTree filter;
        private final UnfilteredRowIterator rows;
        private final boolean matchTombstones;

        private final DecoratedKey key;
        private final Row staticRow;

        // range tombstone markers (and the first matching row following them) not yet returned
        private final Queue<Unfiltered> pending = new ArrayDeque<>();
        private boolean matchedRow = false;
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
        }

        public boolean matchesStaticRow()
        {
            return filter.isSatisfiedByStaticRow(key, staticRow);
        }

        @Override
        protected Unfiltered computeNext()
        {
            if (!pending.isEmpty())
                return pending.poll();

            while (rows.hasNext())
            {
                Unfiltered row = rows.next();

                if (row.isRangeTombstoneMarker())
                {
                    RangeTombstoneMarker marker = (RangeTombstoneMarker) row;
                    if (marker.isClose(isReverseOrder()))
                        activeDeletion = DeletionTime.LIVE;
                    if (marker.isOpen(isReverseOrder()))
                        activeDeletion = marker.openDeletionTime(isReverseOrder());

                    if (matchTombstones)
                    {
                        // Once something matched, the markers can be returned directly; until then, hold them back.
                        if (matchedRow)
                            return row;
                        pending.add(row);
                    }
                    continue;
                }

                if (((Row) row).isStatic())
                    continue;

                Unfiltered shadowed = activeDeletion.isLive()
                                      ? row
                                      : ((Row) row).filter(ColumnFilter.all(metadata()), activeDeletion, true, metadata());
                if (filter.isSatisfiedBy(key, shadowed, staticRow))
                {
                    matchedRow = true;
                    // with the markers, the row is returned as it was read
                    if (!matchTombstones)
                        row = shadowed;
                    if (pending.isEmpty())
                        return row;
                    pending.add(row);
                    return pending.poll();
                }
            }

            // No more rows. Buffered markers are only returned if the partition matched through its static row.
            if (!pending.isEmpty() && matchesStaticRow())
                return pending.poll();

            pending.clear();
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
