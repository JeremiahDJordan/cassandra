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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;

import org.apache.cassandra.db.CellSourceIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.UnfilteredSource;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.OrderingCollector;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowWithSource;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.InsertionOrderedNavigableSet;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;

import static java.lang.Math.max;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public class QueryController implements Plan.Executor, Plan.CostEstimator
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. " +
                                                             StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE;
    public static final String INDEX_VERSION_DOES_NOT_SUPPORT_BM25 = "%s does not support BM25 scoring until it is rebuilt";
    private static final Logger logger = LoggerFactory.getLogger(QueryController.class);

    /**
     * How often the query timeout is checked while reading the keys matching the WHERE clause. Must be a power of two.
     */
    private static final int KEYS_PER_CHECKPOINT = 1024;

    /** How many keys an ANN filter-then-sort query passes to the ordering index at a time. */
    private static final int KEYS_PER_BATCH = 16384;

    private static final boolean FORCE_FILTER_THEN_SORT = CassandraRelevantProperties.SAI_TEST_FORCE_FILTER_THEN_SORT.getBoolean();

    /** The least keys, and the multiple of its expected keys, a planned sort-then-filter reads before a fallback. */
    private static final long MIN_SORT_THEN_FILTER_KEYS = 1024;
    private static final double SORT_THEN_FILTER_KEYS_FACTOR = 8;

    private final ColumnFamilyStore cfs;
    private final ReadCommand command;
    private final Orderer orderer;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    private final IndexFeatureSet indexFeatureSet;
    private final List<DataRange> ranges;
    private final AbstractBounds<PartitionPosition> mergeRange;

    private final PrimaryKey.Factory keyFactory;
    private final PrimaryKey firstPrimaryKey;

    private final NavigableSet<Clustering<?>> nextClusterings;

    final Plan.Factory planFactory;

    /** Per-query SAI optimizer settings; falls back to global {@link CassandraRelevantProperties} values when not overridden. */
    private final OptimizerOptions optimizerOptions;

    /**
     * The {@code WHERE} clause keys plan, before the sort node is attached. Used for post-optimization hybrid
     * sort-order override.
     * <p>
     * In BM25 queries it will be the intersection of the CQL {@code WHERE} clause with {@code ANALYZER_MATCHES}
     * filters representing the filtering effect of BM25, as done by {@link #intersectWhereClauseWithBM25Terms}.
     */
    private Plan.KeysIteration whereKeysPlan;

    /**
     * The {@link #whereKeysPlan} with no more intersected clauses than the optimized plan, which a filter-then-sort
     * that replaces the ordered scan sorts.
     */
    private Plan.KeysIteration limitedWhereKeysPlan;

    /** The plan built by {@link #buildPlan()} before optimization. */
    private Plan.RowsIteration originalPlan;

    /**
     * Holds the primary key iterators for indexed expressions in the query (i.e. leaves of the expression tree).
     * We will construct the final iterator from those.
     * We need a MultiMap because the same Expression can occur more than once in a query.
     * <p>
     * Longer explanation why this is needed:
     * In order to construct a Plan for a query, we need predicate selectivity estimates. But at the moment
     * of writing this code, the only way to estimate an index predicate selectivity is to look at the posting
     * list(s) in the index, by obtaining a {@link KeyRangeIterator} and callling {@link KeyRangeIterator#getMaxKeys()} on it.
     * Hence, we need to create the iterators before creating the Plan.
     * But later when we assemble the final key iterator according to the optimized Plan, we need those iterators
     * again. In order to avoid recreating them, which would be costly, we just keep them here in this map.
     */
    private final Multimap<Expression, KeyRangeIterator> keyIterators = ArrayListMultimap.create();

    private final Map<IndexContext, QueryView> queryViews = new HashMap<>();

    static
    {
        logger.info(String.format("Query plan optimization is %s (level = %d)",
                                  OptimizerOptions.NONE.queryOptimizationLevel() > 0 ? "enabled" : "disabled",
                                  OptimizerOptions.NONE.queryOptimizationLevel()));
    }

    @VisibleForTesting
    public QueryController(ColumnFamilyStore cfs,
                           ReadCommand command,
                           IndexFeatureSet indexFeatureSet,
                           QueryContext queryContext,
                           TableQueryMetrics tableQueryMetrics)
    {
        this(cfs, command, null, indexFeatureSet, queryContext, tableQueryMetrics);
    }

    public QueryController(ColumnFamilyStore cfs,
                           ReadCommand command,
                           Orderer orderer,
                           IndexFeatureSet indexFeatureSet,
                           QueryContext queryContext,
                           TableQueryMetrics tableQueryMetrics)
    {
        this.cfs = cfs;
        this.command = command;
        this.orderer = orderer;
        this.queryContext = queryContext;
        this.tableQueryMetrics = tableQueryMetrics;
        this.indexFeatureSet = indexFeatureSet;
        this.ranges = dataRanges(command);
        this.mergeRange = merge(ranges);

        this.keyFactory = PrimaryKey.factory(cfs.metadata().comparator, indexFeatureSet);
        this.firstPrimaryKey = keyFactory.createTokenOnly(mergeRange.left.getToken());
        this.nextClusterings = new InsertionOrderedNavigableSet<>(cfs.metadata().comparator);
        var tableMetrics = new Plan.TableMetrics(estimateTotalAvailableRows(ranges),
                                                 avgCellsPerRow(),
                                                 avgRowSizeInBytes(),
                                                 cfs.getLiveSSTables().size());
        this.planFactory = new Plan.Factory(cfs.metadata.keyspace, tableMetrics, this, command.rowFilter().indexHints);
        this.optimizerOptions = command.rowFilter().optimizerOptions;
    }

    public PrimaryKey.Factory primaryKeyFactory()
    {
        return keyFactory;
    }

    public PrimaryKey firstPrimaryKey()
    {
        return firstPrimaryKey;
    }

    public TableMetadata metadata()
    {
        return command.metadata();
    }

    public ReadCommand command()
    {
        return command;
    }

    RowFilter.FilterElement filterOperation()
    {
        // NOTE: we cannot remove the order by filter expression here yet because it is used in the FilterTree class
        // to filter out shadowed rows.
        return this.command.rowFilter().root;
    }

    /**
     * @return token ranges used in the read command
     */
    List<DataRange> dataRanges()
    {
        return ranges;
    }

    /**
     * Note: merged range may contain subrange that no longer belongs to the local node after range movement.
     * It should only be used as an optimization to reduce search space. Use {@link #dataRanges()} instead to filter data.
     *
     * @return merged token range
     */
    AbstractBounds<PartitionPosition> mergeRange()
    {
        return mergeRange;
    }

    /**
     * @return indexed {@code ColumnContext} if index is found; otherwise return non-indexed {@code ColumnContext}.
     */
    public IndexContext getContext(RowFilter.Expression expression)
    {
        StorageAttachedIndex index = getBestIndexFor(expression);

        if (index != null)
            return index.getIndexContext();

        return new IndexContext(cfs.metadata().keyspace,
                                cfs.metadata().name,
                                cfs.metadata().id,
                                cfs.metadata().partitionKeyType,
                                cfs.metadata().comparator,
                                expression.column(),
                                determineIndexTargetType(expression),
                                null,
                                cfs);
    }

    /**
     * Determines the {@link IndexTarget.Type} for the expression. In this case we are only interested in map types and
     * the operator being used in the expression.
     */
    public static IndexTarget.Type determineIndexTargetType(RowFilter.Expression expression)
    {
        AbstractType<?> type  = expression.column().type;
        IndexTarget.Type indexTargetType = IndexTarget.Type.SIMPLE;
        if (type.isCollection() && type.isMultiCell())
        {
            CollectionType<?> collection = ((CollectionType<?>) type);
            if (collection.kind == CollectionType.Kind.MAP)
            {
                Operator operator = expression.operator();
                switch (operator)
                {
                    case EQ:
                    case NEQ:
                    case LT:
                    case LTE:
                    case GT:
                    case GTE:
                        indexTargetType = IndexTarget.Type.KEYS_AND_VALUES;
                        break;
                    case CONTAINS:
                    case NOT_CONTAINS:
                        indexTargetType = IndexTarget.Type.VALUES;
                        break;
                    case CONTAINS_KEY:
                    case NOT_CONTAINS_KEY:
                        indexTargetType = IndexTarget.Type.KEYS;
                        break;
                    default:
                        throw new InvalidRequestException("Invalid operator " + operator + " for map type");
                }
            }
        }
        return indexTargetType;
    }

    /**
     * Get an iterator over the rows for this partition key. Builds a search view that includes all memtables and all
     * {@link SSTableSet#LIVE} sstables.
     * @param keys
     * @param executionController
     * @return
     */
    public UnfilteredRowIterator getPartition(List<PrimaryKey> keys, ReadExecutionController executionController)
    {
        if (keys == null)
            throw new IllegalArgumentException("non-null keys required");
        if (keys.isEmpty())
            throw new IllegalArgumentException("At least one primary key is required!");

        return getPartitionReadCommand(keys).queryMemtableAndDisk(cfs, executionController);
    }

    /**
     * Get an iterator over the rows for these primary keys of one partition. Restrict the search to the specified view.
     */
    public UnfilteredRowIterator getPartition(List<PrimaryKey> keys, ColumnFamilyStore.ViewFragment view, ReadExecutionController executionController)
    {
        if (keys.isEmpty())
            throw new IllegalArgumentException("At least one primary key is required!");

        SinglePartitionReadCommand partition = getPartitionReadCommand(keys);
        return partition.queryMemtableAndDisk(cfs, sstablesHolding(view, partition.partitionKey()), null, executionController);
    }

    /**
     * Returns the memtables of the view and those of its sstables whose key range holds the given key, as
     * {@link org.apache.cassandra.db.lifecycle.View#select} does for a read of the live view. Returns the view itself
     * if every sstable holds the key; the read sorts its sstables in place.
     */
    private static ColumnFamilyStore.ViewFragment sstablesHolding(ColumnFamilyStore.ViewFragment view, DecoratedKey key)
    {
        List<SSTableReader> sstables = null;
        for (int i = 0; i < view.sstables.size(); i++)
        {
            SSTableReader sstable = view.sstables.get(i);
            boolean holds = sstable.getFirst().compareTo(key) <= 0 && sstable.getLast().compareTo(key) >= 0;
            if (sstables == null && !holds)
            {
                sstables = new ArrayList<>(Math.min(view.sstables.size(), 4));
                sstables.addAll(view.sstables.subList(0, i));
            }
            else if (sstables != null && holds)
            {
                sstables.add(sstable);
            }
        }
        return sstables == null ? view : new ColumnFamilyStore.ViewFragment(sstables, view.memtables);
    }

    private SinglePartitionReadCommand getPartitionReadCommand(List<PrimaryKey> keys)
    {
        return SinglePartitionReadCommand.create(cfs.metadata(),
                                                 command.nowInSec(),
                                                 command.columnFilter(),
                                                 RowFilter.REJECT_NONE,
                                                 DataLimits.NONE,
                                                 keys.get(0).partitionKey(),
                                                 makeFilter(keys));
    }

    /**
     * Get an iterator over the rows for this partition key. Restrict the search to the specified view.
     * @param key
     * @param executionController
     * @return
     */
    public UnfilteredRowIterator getPartition(PrimaryKey key, ColumnFamilyStore.ViewFragment view, ReadExecutionController executionController)
    {
        if (key == null)
            throw new IllegalArgumentException("non-null key required");

        SinglePartitionReadCommand partition = getPartitionReadCommand(key, executionController);

        // Class to transform the row to include its source table.
        Function<CellSourceIdentifier, Transformation<BaseRowIterator<?>>> rowTransformer = (CellSourceIdentifier sourceTable) -> new Transformation<>()
        {
            @Override
            protected Row applyToStatic(Row row)
            {
                return new RowWithSource(row, sourceTable);
            }

            @Override
            protected Row applyToRow(Row row)
            {
                return new RowWithSource(row, sourceTable);
            }
        };

        return partition.queryMemtableAndDisk(cfs, sstablesHolding(view, partition.partitionKey()), rowTransformer, executionController);
    }

    public SinglePartitionReadCommand getPartitionReadCommand(PrimaryKey key, ReadExecutionController executionController)
    {
        if (key == null)
            throw new IllegalArgumentException("non-null key required");

        return SinglePartitionReadCommand.create(cfs.metadata(),
                                                 command.nowInSec(),
                                                 command.columnFilter(),
                                                 RowFilter.none(),
                                                 DataLimits.NONE,
                                                 key.partitionKey(),
                                                 makeFilter(key));
    }

    private void updateIndexMetricsQueriesCount(Plan plan)
    {
        updateIndexMetricsQueriesCount(plan, Set.of());
    }

    /**
     * Counts a query for each index of the plan, except those already counted for the query.
     */
    private void updateIndexMetricsQueriesCount(Plan plan, Set<IndexContext> counted)
    {
        HashSet<IndexContext> queriedIndexesContexts = new HashSet<>();
        plan.visitIndexesRecursive(queriedIndexesContexts::add);
        queriedIndexesContexts.removeAll(counted);
        queriedIndexesContexts.forEach(indexContext ->
                                       indexContext.getIndexMetrics()
                                                   .ifPresent(m -> m.queriesCount.inc()));
    }

    Plan buildPlan()
    {
        Plan.KeysIteration keysIterationPlan = buildKeysIterationPlan();
        Plan.RowsIteration rowsIteration = planFactory.fetch(keysIterationPlan);

        rowsIteration = planFactory.recheckFilter(command.rowFilter().withoutOrderingExpressions(), rowsIteration);
        rowsIteration = planFactory.limit(rowsIteration, command.limits().rows());

        // Limit the number of intersected clauses before optimizing so we reduce the size of the
        // plan given to the optimizer and hence reduce the plan search space and speed up optimization.
        // It is possible that some index operators like ':' expand to a huge number of MATCH predicates
        // (see CNDB-10085) and could overload the optimizer.
        // The intersected subplans are ordered by selectivity in the way the best ones are at the beginning
        // of the list, therefore this limit is unlikely to remove good branches of the tree.
        // The limit here is higher than the final limit, so that the optimizer has a bit more freedom
        // in which predicates it leaves in the plan and the probability of accidentally removing a good branch
        // here is even lower.
        int intersectionClauseLimit = optimizerOptions.intersectionClauseLimit();
        Plan.RowsIteration origPlan = rowsIteration.limitIntersectedClauses(intersectionClauseLimit * 3);
        Plan.RowsIteration plan = origPlan;

        if (optimizerOptions.queryOptimizationLevel() > 0)
            plan = origPlan.optimize();

        plan = plan.limitIntersectedClauses(intersectionClauseLimit);
        limitedWhereKeysPlan = whereKeysPlan.limitIntersectedClauses(intersectionClauseLimit);

        // Apply the hybrid sort-order override AFTER optimization, so the optimizer cannot undo it.
        // (The optimizer replaces any KeysSort back to a ScoredIndexScan for non-selective WHERE clauses.)
        plan = applyHybridSortOrderOverrideToRows(plan);
        queryContext.recordQueryPlan(origPlan, plan);
        originalPlan = origPlan;
        updateIndexMetricsQueriesCount(plan);

        if (logger.isTraceEnabled())
            logger.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.REDACT));

        if (Tracing.isTracing())
        {
            if (optimizerOptions != OptimizerOptions.NONE)
                Tracing.trace("Per-query SAI options: opt_level={}, intersection_clause_limit={}, use_term_statistics={}, hybrid_sort_order={}",
                              optimizerOptions.queryOptimizationLevel(),
                              intersectionClauseLimit,
                              optimizerOptions.useTermStatistics(),
                              optimizerOptions.hybridSortOrder());

            Tracing.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.NONE));
            List<Plan.IndexScan> origIndexScans = keysIterationPlan.nodesOfType(Plan.IndexScan.class);
            List<Plan.IndexScan> selectedIndexScans = plan.nodesOfType(Plan.IndexScan.class);
            Tracing.trace("Selecting {} {} of {} out of {} indexes",
                          selectedIndexScans.size(),
                          selectedIndexScans.size() > 1 ? "indexes with cardinalities" : "index with cardinality",
                          selectedIndexScans.stream().map(s -> "" + ((long) s.expectedKeys())).collect(Collectors.joining(", ")),
                          origIndexScans.size());
        }
        return plan;
    }

    private Plan.KeysIteration buildKeysIterationPlan()
    {
        // Remove the ORDER BY filter expression from the filter tree, as it is added below.
        var filterElement = filterOperation().filter(e -> !Orderer.isFilterExpressionOrderer(e));
        whereKeysPlan = Operation.Node.buildTree(this, filterElement)
                                      .analyzeTree(this)
                                      .plan(this);

        // Because the orderer has a specific queue view
        Plan.KeysIteration keysIterationPlan = whereKeysPlan;
        if (orderer != null)
        {
            whereKeysPlan = orderer.isBM25() ? intersectWhereClauseWithBM25Terms(whereKeysPlan) : whereKeysPlan;
            keysIterationPlan = planFactory.sort(whereKeysPlan, orderer);
        }

        // This would mean we have no WHERE nor ANN clauses at all; this can happen in case an index was dropped after the
        // query was initiated
        if (keysIterationPlan == planFactory.everything)
            throw invalidRequest(INDEX_MAY_HAVE_BEEN_DROPPED);

        return keysIterationPlan;
    }

    /**
     * BM25 ordering also acts as a filter: only the rows containing all the query terms are returned.
     * We intersect the given WHERE clause plan with an {@code ANALYZER_MATCHES} index scan per term in the BM25 ordering.
     * If the WHERE clause plan is already an intersection, the term scans are added to it instead of nesting intersections.
     * <p>
     * Those scans are regular leaves, so the optimizer is free to remove them. If it removes all of them together with
     * the rest of the WHERE clause, the plan becomes a sort-then-filter plan with a {@link Plan.Bm25IndexScan}.
     * <p>
     * When there is no WHERE clause plan to sort the result of, the plan is returned as it is. It will be turned into
     * a {@link Plan.Bm25IndexScan}, which already takes care of matching the terms.
     */
    private Plan.KeysIteration intersectWhereClauseWithBM25Terms(Plan.KeysIteration source)
    {
        // If the plan selects everything there is nothing to optimize.
        // If the plan selects nothing we don't have a hybrid query, but only ORDER BY, so there is no prefiltering.
        if (source == planFactory.everything || source == planFactory.nothing)
            return source;

        // don't add scans for the terms that are already explicitly present in the WHERE clause
        Set<Expression> existing = new HashSet<>();
        for (Plan.IndexScan scan : source.nodesOfType(Plan.IndexScan.class))
            if (scan.predicate != null)
                existing.add(scan.predicate);

        List<Plan.KeysIteration> termScans = new ArrayList<>();
        for (ByteBuffer term : orderer.getQueryTerms())
        {
            Expression expression = new Expression(orderer.context).add(Operator.ANALYZER_MATCHES, term);
            if (existing.contains(expression))
                continue;
            long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(expression), planFactory.tableMetrics.rows);
            termScans.add(planFactory.indexScan(expression, expectedMatchingRowCount));
        }

        return termScans.isEmpty() ? source : planFactory.intersection(source, termScans);
    }

    /**
     * Applies the {@code hybrid_sort_order} override to the fully-optimised {@link Plan.RowsIteration}.
     * This must run after {@link Plan#optimize()} because the optimizer may convert any {@link Plan.KeysSort}
     * back to a {@link Plan.ScoredIndexScan} for non-selective WHERE predicates.
     */
    private Plan.RowsIteration applyHybridSortOrderOverrideToRows(Plan.RowsIteration plan)
    {
        // Not a hybrid query: either there is no ORDER BY, or there are no WHERE predicates to filter on.
        // In that case the option has no effect.
        if (orderer == null || whereKeysPlan == planFactory.everything)
            return plan;

        OptimizerOptions.HybridSortOrder hybridSortOrder = optimizerOptions.hybridSortOrder();
        if (hybridSortOrder == OptimizerOptions.HybridSortOrder.AUTO && FORCE_FILTER_THEN_SORT)
            hybridSortOrder = OptimizerOptions.HybridSortOrder.FILTER_THEN_SORT;
        switch (hybridSortOrder)
        {
            case SORT_THEN_FILTER:
            {
                // Replace any KeysSort with a ScoredIndexScan.
                List<Plan.KeysSort> keySorts = plan.nodesOfType(Plan.KeysSort.class);
                if (keySorts.isEmpty())
                    return plan; // already sort-then-filter; nothing to do
                Plan.KeysSort keysSort = keySorts.get(0);
                Plan.RowsIteration overridden = (Plan.RowsIteration) plan.removeRestriction(keysSort.id);
                Tracing.logAndTrace(logger, "sai_hybrid_sort_order=sort_then_filter: forcing sort-then-filter, replacing filter-then-sort plan");
                return overridden;
            }
            case FILTER_THEN_SORT:
            {
                Plan.RowsIteration overridden = withFilterThenSort(plan);
                if (overridden == null)
                    return plan; // already filter-then-sort; nothing to do
                Tracing.logAndTrace(logger, "sai_hybrid_sort_order=filter_then_sort: forcing filter-then-sort, replacing sort-then-filter plan");
                return overridden;
            }
            default:
                return plan;
        }
    }

    /**
     * Replaces the ordered scan (a ScoredIndexScan for ANN/BM25, or an ordered IndexScan for generic ORDER BY) with a
     * KeysSort wrapping the WHERE-clause plan, with as many clauses as the optimized plan may intersect.
     *
     * @return the new plan, or null if the plan has no ordered scan
     */
    @Nullable
    private Plan.RowsIteration withFilterThenSort(Plan plan)
    {
        Plan.Leaf orderedScan = orderedScan(plan);
        if (orderedScan == null)
            return null;
        Plan.KeysSort keysSort = planFactory.sortForced(limitedWhereKeysPlan, orderer);
        return (Plan.RowsIteration) plan.replaceNode(orderedScan.id, keysSort);
    }

    @Nullable
    private static Plan.Leaf orderedScan(Plan plan)
    {
        for (Plan.Leaf leaf : plan.nodesOfType(Plan.Leaf.class))
        {
            if (isOrderedScan(leaf))
                return leaf;
        }
        return null;
    }

    private static boolean isOrderedScan(Plan.Leaf leaf)
    {
        return leaf instanceof Plan.ScoredIndexScan
               || (leaf instanceof Plan.IndexScan && ((Plan.IndexScan) leaf).ordering != null);
    }

    /**
     * Returns how many keys in the queried ranges a sort-then-filter plan reads the rows of before the query falls back
     * to filter-then-sort: at least 1024, 8 times the keys the plan expects, and the keys whose cost equals the planned
     * filter-then-sort. Keys outside the queried partitions and clusterings don't count. There is no limit for ANN and
     * BM25 ordering, a forced plan, a WHERE clause that only restricts the ordering column, or one on a static column.
     */
    long sortThenFilterKeyBudget(Plan plan)
    {
        if (optimizerOptions.hybridSortOrder() != OptimizerOptions.HybridSortOrder.AUTO
            || orderer.isBM25()
            || !sortsRows()
            || !originalPlan.isSearchThenOrderHybrid())
            return Long.MAX_VALUE;
        Plan.Leaf orderedScan = orderedScan(plan);
        if (orderedScan == null)
            return Long.MAX_VALUE;
        List<IndexContext> whereIndexes = new ArrayList<>();
        limitedWhereKeysPlan.visitIndexesRecursive(whereIndexes::add);
        if (whereIndexes.stream().anyMatch(context -> context.getDefinition().isStatic()))
            return Long.MAX_VALUE;
        Plan.Fetch fetch = plan.firstNodeOfType(Plan.Fetch.class);
        double filterThenSortKeys = withFilterThenSort(plan).fullCost() / fetch.costPerRow();
        double keys = Math.max(SORT_THEN_FILTER_KEYS_FACTOR * fetch.expectedRows(), filterThenSortKeys);
        return max(MIN_SORT_THEN_FILTER_KEYS, (long) Math.ceil(keys));
    }

    /**
     * Returns the given sort-then-filter plan with its ordered scan replaced by a filter-then-sort, records it as the
     * plan of the query, and counts the query for the indexes that only the new plan uses.
     */
    Plan fallBackToFilterThenSort(Plan plan)
    {
        Plan.RowsIteration filterThenSort = withFilterThenSort(plan);
        queryContext.recordQueryPlan(originalPlan, filterThenSort);
        HashSet<IndexContext> counted = new HashSet<>();
        plan.visitIndexesRecursive(counted::add);
        updateIndexMetricsQueriesCount(filterThenSort, counted);
        return filterThenSort;
    }

    public Iterator<? extends PrimaryKey> buildIterator(Plan plan)
    {
        try
        {
            Plan.KeysIteration keysIteration = plan.firstNodeOfType(Plan.KeysIteration.class);
            assert keysIteration != null : "No index scan found";
            if (keysIteration instanceof Plan.KeysSort && sortsRows())
                return ((Plan.KeysSort) keysIteration).executeSource(this);
            return keysIteration.execute(this);
        }
        finally
        {
            // Because we optimize the plan, it is possible that there exist iterators that we
            // constructed but which weren't used by the final plan.
            // Let's close them here, so they don't hold the resources.
            closeUnusedIterators();
        }
    }

    /**
     * Whether a filter-then-sort plan reads the rows of the WHERE keys and keeps the best of them by their live data,
     * instead of sorting the keys with the ordering index. ANN keeps the index path, because scoring rows would read
     * the full vector of every candidate. BM25 keeps it if an index was written before {@link Version#BM25_EARLIEST},
     * which doesn't support BM25. Static, partition key, clustering and multi-cell ordering columns keep it too.
     */
    boolean sortsRows()
    {
        ColumnMetadata column = orderer.context.getDefinition();
        if (orderer.isANN() || !column.isRegular() || column.type.isMultiCell())
            return false;
        if (!orderer.isBM25())
            return true;
        if (!orderer.context.version().onOrAfter(Version.BM25_EARLIEST))
            throw new FeatureNeedsIndexRebuildException(String.format(INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      orderer.context.getIndexName()));
        for (SSTableIndex index : getQueryView(orderer.context).sstableIndexes)
            if (!index.getVersion().onOrAfter(Version.BM25_EARLIEST))
                return false;
        return true;
    }

    /**
     * Gathers the BM25 statistics of the queried indexes into the orderer.
     *
     * @return false if no document is indexed
     */
    boolean computeBm25Statistics()
    {
        QueryView view = getQueryView(orderer.context);
        // Pre-calculate term expressions
        List<Pair<ByteBuffer, Expression>> termAndExpressions = new ArrayList<>();
        for (ByteBuffer term : orderer.getQueryTerms())
        {
            Expression termExpression = new Expression(orderer.context)
                                        .add(Operator.ANALYZER_MATCHES, term);
            termAndExpressions.add(Pair.create(term, termExpression));
        }

        for (MemtableIndex index : view.memtableIndexes)
            orderer.bm25stats.add(index.getRowCount(),
                                  index.getApproximateTermCount(),
                                  termAndExpressions,
                                  termExpression -> index.estimateMatchingRowsCount(termExpression));
        for (SSTableIndex index : view.sstableIndexes)
            orderer.bm25stats.add(index.getRowCount(),
                                  index.getApproximateTermCount(queryContext),
                                  termAndExpressions,
                                  termExpression -> index.getMatchingRowsCount(termExpression, mergeRange, queryContext));
        return orderer.bm25stats.getDocCount() > 0;
    }

    /**
     * Creates an iterator over keys of rows that match the given WHERE predicate.
     * Does not cache the iterator!
     */
    private KeyRangeIterator buildIterator(Expression predicate)
    {
        QueryView view = getQueryView(predicate.context);
        return KeyRangeTermIterator.build(predicate, view, mergeRange, queryContext, false);
    }

    /**
     * Creates an iterator over the keys of the ordering index whose value is on the given side of the bound, from the
     * view of the ordering index the rows of a filter-then-sort query are read from.
     */
    KeyRangeIterator buildOrderingRangeIterator(Operator op, ByteBuffer bound)
    {
        Expression predicate = new Expression(orderer.context).add(op, bound);
        return KeyRangeTermIterator.build(predicate, getQueryView(orderer.context), mergeRange, queryContext, false);
    }

    /**
     * @return the memtable indexes' estimate of the keys of the ordering index whose value is on the given side of the
     * bound, as for {@link #buildOrderingRangeIterator}
     */
    long estimateOrderingRangeMemtableKeys(Operator op, ByteBuffer bound)
    {
        Expression predicate = new Expression(orderer.context).add(op, bound);
        long keys = 0;
        for (MemtableIndex index : getQueryView(orderer.context).memtableIndexes)
            keys += index.estimateMatchingRowsCount(predicate, mergeRange);
        return keys;
    }

    /**
     * Creates a consistent view of indexes.
     * Invocations are memorized - multiple calls for the same context return the same view.
     * The views are kept for the lifetime of this {@code QueryController}.
     */
    QueryView getQueryView(IndexContext context) throws QueryView.Builder.MissingIndexException
    {
        return queryViews.computeIfAbsent(context,
                                          c -> new QueryView.Builder(c, mergeRange).build());
    }

    private float avgCellsPerRow()
    {
        long cells = 0;
        long rows = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            rows += sstable.getTotalRows();
            cells += sstable.getEstimatedCellPerPartitionCount().mean() * sstable.getEstimatedCellPerPartitionCount().count();
        }
        return rows == 0 ? 0.0f : ((float) cells) / rows;
    }

    private float avgRowSizeInBytes()
    {
        long totalLength = 0;
        long rows = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            rows += sstable.getTotalRows();
            totalLength += sstable.uncompressedLength();
        }
        return rows == 0 ? 0.0f : ((float) totalLength) / rows;
    }

    public FilterTree buildFilter()
    {
        return Operation.Node.buildTree(this, filterOperation()).analyzeTree(this).filterTree();
    }

    private Plan.KeysIteration buildHalfRangeFromInequality(Expression originPredicate, Operator op)
    {
        assert originPredicate.getOp() == Expression.Op.NOT_EQ : "assumes inequality";
        assert originPredicate.lower.value == originPredicate.upper.value : "assumes lower and upper are the same in inequality";

        Expression halfRange = new Expression(originPredicate.context);
        halfRange.add(op, originPredicate.lower.value.raw);
        long matchingRowCount = Math.min(estimateMatchingRowCount(halfRange), planFactory.tableMetrics.rows);
        return planFactory.indexScan(halfRange, matchingRowCount);
    }

    /**
     * Builds a plan for a restriction with inequality. It's implemented as
     * union of two ranges, before the value and after the value.
     * If the column type is truncatable, e.g., BigInteger or BigDecimal,
     * then it returns a full index scan, since the ranges might result
     * in false negatives when a truncated value is equivalent to
     * the value to exclude.
     * @param predicate Inequality expression with indexContext
     * @return A plan on the index, which can also result false positives.
     */
    private Plan.KeysIteration buildInequalityPlan(Expression predicate)
    {
        assert predicate.getOp()== Expression.Op.NOT_EQ : "Only inequality predicate is expected";

        if (TypeUtil.supportsRounding(predicate.validator))
            return planFactory.fullIndexScan(predicate.context);
        else
        {
            Plan.KeysIteration left = buildHalfRangeFromInequality(predicate, Operator.LT);
            Plan.KeysIteration right = buildHalfRangeFromInequality(predicate, Operator.GT);
            return planFactory.union(new ArrayList<>(Arrays.asList(left, right)), true);
        }
    }

    /**
     * Build a {@link Plan} from the given list of expressions by applying given operation (OR/AND).
     * Building of such builder involves index search, results of which are persisted in the internal resources list
     *
     * @param builder The plan node builder which receives the built index scans
     * @param expressions The expressions to build the plan from
     */
    void buildPlanForExpressions(Plan.Builder builder, Collection<Expression> expressions)
    {
        Operation.OperationType op = builder.type;
        assert !expressions.isEmpty() : "expressions should not be empty for " + op + " in " + command.rowFilter().root;

        assert !expressions.stream().anyMatch(e -> e.operation == Expression.Op.ORDER_BY);

        // we cannot use indexes with OR if we have a mix of indexed and non-indexed columns (see CNDB-10142)
        if (op == Operation.OperationType.OR && !expressions.stream().allMatch(e -> e.context.isIndexed()))
        {
            builder.add(planFactory.everything);
            return;
        }

        IndexHints hints = command.rowFilter().indexHints;

        for (Expression expression : expressions)
        {
            if (expression.context.isIndexed())
            {
                // Skip the expressions using indexes that are excluded by the user-provided hints
                if (hints.excludes(expression.context.getIndexName()))
                    continue;

                if (expression.getOp() == Expression.Op.NOT_EQ)
                    builder.add(buildInequalityPlan(expression));
                else
                {
                    long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(expression), planFactory.tableMetrics.rows);
                    builder.add(planFactory.indexScan(expression, expectedMatchingRowCount));
                }
            }
        }
    }

    @Override
    public Iterator<? extends PrimaryKey> getKeysFromIndex(Expression predicate)
    {
        Collection<KeyRangeIterator> rangeIterators = keyIterators.get(predicate);
        // This will be non-empty only if we created the iterator as part of the query planning process.
        if (!rangeIterators.isEmpty())
        {
            KeyRangeIterator iterator = rangeIterators.iterator().next();
            keyIterators.remove(predicate, iterator);  // remove so we never accidentally reuse the same iterator
            return iterator;
        }

        return buildIterator(predicate);
    }

    /**
     * Use the configured {@link Orderer} to create an iterator that sorts the whole table by a specific column.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(Expression predicate, int softLimit)
    {
        // Only the disk format limits the features of the index, but we also fail for in memory indexes because they
        // will fail when flushed.
        if (orderer.isBM25() && !orderer.context.version().onOrAfter(Version.BM25_EARLIEST))
        {
            throw new FeatureNeedsIndexRebuildException(String.format(INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      orderer.context.getIndexName()));
        }

        MemtableSearcher memtableSearcher = index -> index.orderBy(queryContext, orderer, predicate, mergeRange, softLimit);
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderBy(orderer, predicate, mergeRange, queryContext, softLimit, totalRows);
        return searchTopKRows(memtableSearcher, ssTableSearcher);
    }

    /**
     * Use the configured {@link Orderer} to sort the rows from the given source iterator.
     */
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(KeyRangeIterator source, int softLimit)
    {
        try
        {
            CloseableIterator<PrimaryKeyWithSortKey> result;
            if (orderer.isANN())
            {
                result = collectTopKRows(source, softLimit);
            }
            else
            {
                var primaryKeys = materializeKeys(source);
                if (primaryKeys.isEmpty())
                {
                    FileUtils.closeQuietly(source);
                    return CloseableIterator.emptyIterator();
                }
                result = getTopKRows(primaryKeys, softLimit);
            }
            // We cannot close the source iterator eagerly because it produces partially loaded PrimaryKeys
            // that might not be needed until a deeper search into the ordering index, which happens after
            // we exit this block.
            return CloseableIterator.withOnClose(result, source);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(source);
            throw t;
        }
    }

    /**
     * Materialize the keys from the given source iterator. If there is a meaningful {@link #mergeRange}, the keys
     * are filtered to only include those within the range. Note: does not close the source iterator.
     * @param source The source iterator to materialize keys from.
     * @return The list of materialized keys within the {@link #mergeRange}.
     */
    private List<PrimaryKey> materializeKeys(KeyRangeIterator source)
    {
        List<PrimaryKey> primaryKeys = new ArrayList<>();
        forEachKeyInRange(source, primaryKeys::add);
        return primaryKeys;
    }

    /**
     * Passes the keys from the given source iterator within the {@link #mergeRange} to the consumer, in order, until
     * the consumer returns false. Note: does not close the source iterator.
     * @return the number of keys passed to the consumer
     */
    private long forEachKeyInRange(KeyRangeIterator source, Predicate<PrimaryKey> consumer)
    {
        // Skip to the first key (which is really just a token) in the range if it is not the minimum token
        if (!mergeRange.left.isMinimum())
            source.skipTo(firstPrimaryKey);

        if (!source.hasNext())
            return 0;

        var maxToken = primaryKeyFactory().createTokenOnly(mergeRange.right.getToken());
        var hasLimitingMaxToken = !maxToken.token().isMinimum() && maxToken.compareTo(source.getMaximum()) < 0;
        long keys = 0;
        while (source.hasNext())
        {
            var next = source.next();
            if (hasLimitingMaxToken && next.compareTo(maxToken) > 0)
                break;
            keys++;
            if (!consumer.test(next))
                break;
            if ((keys & (KEYS_PER_CHECKPOINT - 1)) == 0)
                queryContext.checkpoint();
        }
        return keys;
    }

    /**
     * Sorts the keys from the given source iterator by passing them, in batches of {@link #KEYS_PER_BATCH}, to a
     * collector of every sstable segment and memtable index of the ordering column, which keeps what it needs to order
     * the keys that it has. Unless the query asks for filter-then-sort, a collector of a query over the whole ring may
     * stop taking keys and search its whole graph, leaving the rows that don't match the keys to the post-filter.
     * <p>
     * If a key stands for its whole partition, the keys go through a {@link PartitionKeyExpander}, which replaces them
     * by the keys of the partition's rows.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> collectTopKRows(KeyRangeIterator source, int softLimit)
    {
        List<CollectorSource> sources = new ArrayList<>();
        List<CloseableIterator<PrimaryKeyWithSortKey>> results = new ArrayList<>();
        try
        {
            QueryView view = getQueryView(orderer.context);
            boolean mayPostFilter = RangeUtil.coversFullRing(mergeRange)
                                    && optimizerOptions.hybridSortOrder() != OptimizerOptions.HybridSortOrder.FILTER_THEN_SORT
                                    && !FORCE_FILTER_THEN_SORT;
            for (MemtableIndex index : view.memtableIndexes)
                sources.add(new CollectorSource(null, index.collectResultsBy(queryContext, orderer, mayPostFilter, softLimit)));
            long totalRows = view.getTotalSStableRows();
            for (SSTableIndex index : view.sstableIndexes)
                for (OrderingCollector collector : index.collectResultsBy(queryContext, orderer, mayPostFilter, softLimit,
                                                                          totalRows))
                    sources.add(new CollectorSource(index, collector));

            List<CollectorSource> remaining = new ArrayList<>(sources);
            List<PrimaryKey> batch = new ArrayList<>();
            Predicate<PrimaryKey> batcher = key -> {
                if (batch.size() < KEYS_PER_BATCH)
                {
                    batch.add(key);
                    return true;
                }
                // a full batch is added with the key that follows it, which starts the next batch
                addBatch(remaining, batch, key);
                batch.add(key);
                return !remaining.isEmpty();
            };
            PartitionKeyExpander expander = expandsPartitionKeys() ? new PartitionKeyExpander(batcher) : null;
            long keys = forEachKeyInRange(source, expander == null ? batcher : expander);
            if (expander != null)
                expander.flush();
            if (!batch.isEmpty())
                addBatch(remaining, batch, null);
            Tracing.logAndTrace(logger, "SAI predicates produced {} keys", keys);
            if (keys == 0)
                return CloseableIterator.emptyIterator();

            Set<SSTableIndex> sstablesHit = new HashSet<>();
            for (CollectorSource collectorSource : sources)
            {
                if (collectorSource.sstableIndex != null && collectorSource.collector.hasKeys())
                    sstablesHit.add(collectorSource.sstableIndex);
            }
            queryContext.addSstablesHit(sstablesHit.size());

            for (CollectorSource collectorSource : sources)
            {
                queryContext.checkpoint();
                try
                {
                    results.add(collectorSource.collector.orderResults());
                }
                catch (Throwable t)
                {
                    collectorSource.logFailure(t);
                    throw t;
                }
            }
            return MergeIterator.getNonReducingCloseable(results, orderer.getComparator());
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            throw missingOrderingIndex(e);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(results);
            throw Throwables.throwAsUncheckedException(t);
        }
    }

    /**
     * Passes the batch of keys, and the key that follows it if any, to the remaining collectors, drops those that
     * don't take later keys, and clears it.
     */
    private static void addBatch(List<CollectorSource> remaining, List<PrimaryKey> batch, @Nullable PrimaryKey nextKey)
    {
        for (int i = remaining.size() - 1; i >= 0; i--)
        {
            CollectorSource collectorSource = remaining.get(i);
            boolean takesLaterKeys;
            try
            {
                takesLaterKeys = collectorSource.collector.add(batch, nextKey);
            }
            catch (Throwable t)
            {
                collectorSource.logFailure(t);
                throw t;
            }
            if (!takesLaterKeys)
                remaining.remove(i);
        }
        batch.clear();
    }

    /**
     * A collector and the sstable index it belongs to, or null for a memtable index.
     */
    private static class CollectorSource
    {
        @Nullable
        final SSTableIndex sstableIndex;
        final OrderingCollector collector;

        CollectorSource(@Nullable SSTableIndex sstableIndex, OrderingCollector collector)
        {
            this.sstableIndex = sstableIndex;
            this.collector = collector;
        }

        void logFailure(Throwable t)
        {
            if (sstableIndex != null)
                logFailedSearch(sstableIndex, t);
        }
    }

    private static void logFailedSearch(SSTableIndex index, Throwable t)
    {
        if (logger.isDebugEnabled() && !(t instanceof AbortedOperationException))
        {
            var msg = String.format("Failed search on index %s, aborting query.", index.getSSTable());
            logger.debug(index.getIndexContext().logMessage(msg), t);
        }
    }

    /**
     * The ordering indexes need a key per row, but a key without a clustering (of a static row, from an index on a
     * static or partition key column) stands for its whole partition. This replaces the keys of every partition with
     * such a key by the keys of its rows that have a value for the ordered column in the ordering index's memtables
     * and sstables: for a primary key column, the keys of its live rows, or, for a partition key column and no live
     * row, the clustering-less key, which the ordering answers with the static row. The keys of a partition are
     * adjacent, since they are sorted by partition first.
     */
    private List<PrimaryKey> expandPartitionKeys(List<PrimaryKey> keys)
    {
        TableMetadata table = cfs.metadata();
        ColumnMetadata orderedColumn = orderer.context.getDefinition();

        List<PrimaryKey> expanded = null;
        ColumnFilter columnFilter = null;
        int start = 0;
        while (start < keys.size())
        {
            DecoratedKey partitionKey = keys.get(start).partitionKey();
            boolean wholePartition = false;
            int end = start;
            while (end < keys.size() && keys.get(end).partitionKey().equals(partitionKey))
                wholePartition |= !keys.get(end++).hasClustering();

            if (wholePartition && expanded == null)
            {
                expanded = new ArrayList<>(keys.subList(0, start));
                // every row has a value for a primary key column, which no cell holds
                columnFilter = orderedColumn.isPrimaryKeyColumn()
                               ? ColumnFilter.all(table)
                               : ColumnFilter.selection(RegularAndStaticColumns.of(orderedColumn));
            }

            if (wholePartition && orderedColumn.isPrimaryKeyColumn())
            {
                // A dead row of a primary key column is never stale by its value, so take the live rows of the merged
                // partition, or the static key if none is live and the column is in the partition key
                if (!addLiveRowKeys(partitionKey, columnFilter, expanded) && orderedColumn.isPartitionKey())
                {
                    for (int i = start; i < end; i++)
                    {
                        if (!keys.get(i).hasClustering())
                        {
                            expanded.add(keys.get(i));
                            break;
                        }
                    }
                }
            }
            else if (wholePartition)
            {
                addRowKeys(partitionKey, orderedColumn, columnFilter, expanded);
            }
            else if (expanded != null)
                expanded.addAll(keys.subList(start, end));
            start = end;
        }
        return expanded == null ? keys : expanded;
    }

    /**
     * Only row-aware keys of the static rows of a table with clustering columns lack a clustering, and only an index on
     * a static or partition key column gives them. (An index on a static column orders static rows, so their keys are
     * the ones it needs.)
     */
    private boolean expandsPartitionKeys()
    {
        TableMetadata table = cfs.metadata();
        if (!indexFeatureSet.isRowAware()
            || table.clusteringColumns().isEmpty()
            || !table.hasStaticColumns()
            || orderer.context.getDefinition().isStatic())
            return false;
        for (RowFilter.Expression expression : command.rowFilter().withoutOrderingExpressions().expressions())
        {
            if (expression.column().isStatic() || expression.column().isPartitionKey())
                return true;
        }
        return false;
    }

    /**
     * Passes the keys on to a consumer partition by partition, replacing the keys of a partition as
     * {@link #expandPartitionKeys} does, for the keys streamed to the collectors of an ANN ordering.
     */
    private class PartitionKeyExpander implements Predicate<PrimaryKey>
    {
        private final Predicate<PrimaryKey> consumer;
        private final List<PrimaryKey> partitionKeys = new ArrayList<>();

        PartitionKeyExpander(Predicate<PrimaryKey> consumer)
        {
            this.consumer = consumer;
        }

        @Override
        public boolean test(PrimaryKey key)
        {
            if (!partitionKeys.isEmpty() && !partitionKeys.get(0).partitionKey().equals(key.partitionKey()) && !flush())
                return false;
            partitionKeys.add(key);
            return true;
        }

        /**
         * Passes on the keys of the current partition.
         *
         * @return false if the consumer takes no more keys
         */
        boolean flush()
        {
            try
            {
                for (PrimaryKey key : expandPartitionKeys(partitionKeys))
                {
                    if (!consumer.test(key))
                        return false;
                }
                return true;
            }
            finally
            {
                partitionKeys.clear();
            }
        }
    }

    private void addRowKeys(DecoratedKey partitionKey, ColumnMetadata orderedColumn, ColumnFilter columnFilter, List<PrimaryKey> keys)
    {
        ColumnFamilyStore.ViewFragment view = sstablesHolding(getQueryView(orderer.context).viewFragment, partitionKey);
        NavigableSet<Clustering<?>> clusterings = new TreeSet<>(cfs.metadata().comparator);
        for (Memtable memtable : view.memtables)
            addClusterings(memtable, partitionKey, orderedColumn, columnFilter, clusterings, queryContext);
        for (SSTableReader sstable : view.sstables)
            addClusterings(sstable, partitionKey, orderedColumn, columnFilter, clusterings, queryContext);

        for (Clustering<?> clustering : clusterings)
            keys.add(primaryKeyFactory().create(partitionKey, clustering));
    }

    /**
     * Adds the keys of the live rows of the given partition, merged over the memtables and sstables of the ordering
     * index's view.
     *
     * @return whether the partition has a live row
     */
    private boolean addLiveRowKeys(DecoratedKey partitionKey, ColumnFilter columnFilter, List<PrimaryKey> keys)
    {
        ColumnFamilyStore.ViewFragment view = sstablesHolding(getQueryView(orderer.context).viewFragment, partitionKey);
        List<UnfilteredRowIterator> sources = new ArrayList<>();
        try
        {
            for (Memtable memtable : view.memtables)
                addSource(memtable, partitionKey, columnFilter, sources);
            for (SSTableReader sstable : view.sstables)
                addSource(sstable, partitionKey, columnFilter, sources);
        }
        catch (Throwable t)
        {
            // UnfilteredRowIterators.merge closes the sources itself if it fails
            Throwables.closeAndAddSuppressed(t, sources.toArray(new AutoCloseable[0]));
            throw t;
        }
        if (sources.isEmpty())
            return false;

        boolean enforceStrictLiveness = cfs.metadata().enforceStrictLiveness();
        boolean anyLive = false;
        try (UnfilteredRowIterator rows = UnfilteredRowIterators.merge(sources))
        {
            while (rows.hasNext())
            {
                queryContext.checkpoint();
                Unfiltered unfiltered = rows.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(command.nowInSec(), enforceStrictLiveness))
                {
                    keys.add(primaryKeyFactory().create(partitionKey, ((Row) unfiltered).clustering()));
                    anyLive = true;
                }
            }
        }
        return anyLive;
    }

    private static void addSource(UnfilteredSource source, DecoratedKey partitionKey, ColumnFilter columnFilter, List<UnfilteredRowIterator> sources)
    {
        UnfilteredRowIterator rows = source.rowIterator(partitionKey, Slices.ALL, columnFilter, false, SSTableReadsListener.NOOP_LISTENER);
        // a memtable returns null for a partition it doesn't have
        if (rows != null)
            sources.add(rows);
    }

    private static void addClusterings(UnfilteredSource source,
                                       DecoratedKey partitionKey,
                                       ColumnMetadata orderedColumn,
                                       ColumnFilter columnFilter,
                                       NavigableSet<Clustering<?>> clusterings,
                                       QueryContext queryContext)
    {
        try (UnfilteredRowIterator rows = source.rowIterator(partitionKey, Slices.ALL, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
        {
            while (rows != null && rows.hasNext())
            {
                queryContext.checkpoint();
                Unfiltered unfiltered = rows.next();
                if (!unfiltered.isRow())
                    continue;
                // Rows without a value for the ordered column in this source can't be ordered by it from this source.
                Row row = (Row) unfiltered;
                if (row.getCell(orderedColumn) != null)
                    clusterings.add(row.clustering());
            }
        }
    }

    private CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(List<PrimaryKey> sourceKeys, int softLimit)
    {
        Tracing.logAndTrace(logger, "SAI predicates produced {} keys", sourceKeys.size());

        MemtableSearcher memtableSearcher = index -> List.of(index.orderResultsBy(queryContext,
                                                                                  sourceKeys,
                                                                                  orderer,
                                                                                  softLimit));
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderResultsBy(queryContext,
                                                                                     sourceKeys,
                                                                                     orderer,
                                                                                     softLimit,
                                                                                     totalRows);
        return searchTopKRows(memtableSearcher, ssTableSearcher);
    }

    private CloseableIterator<PrimaryKeyWithSortKey> searchTopKRows(MemtableSearcher memtableSearcher, SSTableSearcher ssTableSearcher)
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> memtableResults = new ArrayList<>();
        try
        {
            QueryView view = getQueryView(orderer.context);
            // No documents indexed, the iterator will be empty
            if (orderer.isBM25() && !computeBm25Statistics())
                return CloseableIterator.emptyIterator();

            for (MemtableIndex index : view.memtableIndexes)
                memtableResults.addAll(memtableSearcher.search(index));
            List<CloseableIterator<PrimaryKeyWithSortKey>> sstableScoredPrimaryKeyIterators = searchSSTables(view, ssTableSearcher);
            sstableScoredPrimaryKeyIterators.addAll(memtableResults);
            return MergeIterator.getNonReducingCloseable(sstableScoredPrimaryKeyIterators, orderer.getComparator());
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            throw missingOrderingIndex(e);
        }
        catch (Throwable t)
        {
            if (!memtableResults.isEmpty())
                FileUtils.closeQuietly(memtableResults);
            throw t;
        }
    }

    private RuntimeException missingOrderingIndex(QueryView.Builder.MissingIndexException e)
    {
        if (orderer.context.isDropped())
            return invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
        else
            return new IllegalStateException("Index not found but hasn't been dropped", e);
    }

    @FunctionalInterface
    interface SSTableSearcher
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> search(SSTableIndex index, long totalRows) throws Exception;
    }

    @FunctionalInterface
    interface MemtableSearcher
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> search(MemtableIndex index);
    }
    /**
     * Create the list of iterators over {@link PrimaryKeyWithSortKey} from the given {@link QueryView}.
     * @param queryView The view to use to create the iterators.
     * @return The list of iterators over {@link PrimaryKeyWithSortKey}.
     */
    private List<CloseableIterator<PrimaryKeyWithSortKey>> searchSSTables(QueryView queryView, SSTableSearcher searcher)
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> results = new ArrayList<>();
        long totalRows = queryView.getTotalSStableRows();
        for (var index : queryView.sstableIndexes)
        {
            try
            {
                var iterators = searcher.search(index, totalRows);
                results.addAll(iterators);
            }
            catch (Throwable ex)
            {
                // Close any iterators that were successfully opened before the exception
                FileUtils.closeQuietly(results);
                logFailedSearch(index, ex);
                throw Throwables.cleaned(ex);
            }
        }
        return results;
    }

    public IndexFeatureSet indexFeatureSet()
    {
        return indexFeatureSet;
    }

    public Orderer getOrderer()
    {
        return orderer;
    }

    /**
     * Returns whether this query is selecting the {@link PrimaryKey}.
     * The query selects the key if the clustering index filter for the command wants the row.
     * If the key has no clustering information, it is always selected.
     * <p>
     * Checking the clustering index filter is important in paged queries where the {@link ClusteringIndexSliceFilter}
     * for subsequent paged queries may not select rows that are returned by the index search because that is
     * initially partition based.
     *
     * @param key The {@link PrimaryKey} to be tested
     * @return true if the key is selected by the query
     */
    public boolean selects(PrimaryKey key)
    {
        return !key.hasClustering() ||
               command.clusteringIndexFilter(key.partitionKey()).selects(key.clustering());
    }

    @Nullable
    private StorageAttachedIndex getBestIndexFor(RowFilter.Expression expression)
    {
        return cfs.indexManager.getBestIndexFor(expression, command.rowFilter().indexHints, StorageAttachedIndex.class)
                               .orElse(null);
    }

    // Note: This method assumes that the selects method has already been called for the
    // key to avoid having to (potentially) call selects twice
    private ClusteringIndexFilter makeFilter(PrimaryKey key)
    {
        ClusteringIndexFilter clusteringIndexFilter = command.clusteringIndexFilter(key.partitionKey());

        if (!indexFeatureSet.isRowAware() || !key.hasClustering())
            return clusteringIndexFilter;
        else
            return new ClusteringIndexNamesFilter(FBUtilities.singleton(key.clustering(), cfs.metadata().comparator),
                                                  clusteringIndexFilter.isReversed());
    }

    private ClusteringIndexFilter makeFilter(List<PrimaryKey> keys)
    {
        PrimaryKey firstKey = keys.get(0);

        assert !indexFeatureSet.isRowAware() ||
               !cfs.metadata().hasClustering() && !firstKey.hasClustering() ||
               cfs.metadata().hasClustering() && (firstKey.hasClustering() || cfs.metadata().hasStaticColumns()) :
        "PrimaryKey " + firstKey + " clustering does not match table. There should be a clustering of size " + cfs.metadata().comparator.size();

        ClusteringIndexFilter clusteringIndexFilter = command.clusteringIndexFilter(firstKey.partitionKey());
        if (!cfs.metadata().hasClustering() || !firstKey.hasClustering())
        {
            return clusteringIndexFilter;
        }
        else
        {
            nextClusterings.clear();
            for (PrimaryKey key : keys)
                nextClusterings.add(key.clustering());
            return new ClusteringIndexNamesFilter(nextClusterings, clusteringIndexFilter.isReversed());
        }
    }

    /**
     * Used to release all resources and record metrics when query finishes.
     */
    public void finish()
    {
        closeUnusedIterators();
        closeQueryViews();
        if (tableQueryMetrics != null)
            tableQueryMetrics.record(queryContext, command);
    }

    /**
     * Releases all resources and does not record the metrics.
     */
    public void abort()
    {
        closeUnusedIterators();
        closeQueryViews();
    }

    private void closeUnusedIterators()
    {
        Iterator<Map.Entry<Expression, KeyRangeIterator>> entries = keyIterators.entries().iterator();
        while (entries.hasNext())
        {
            FileUtils.closeQuietly(entries.next().getValue());
            entries.remove();
        }
    }

    /**
     * Try to reference all SSTableIndexes before querying on disk indexes.
     *
     * If we attempt to proceed into {@link KeyRangeTermIterator#build(Expression, Set, AbstractBounds, QueryContext, boolean, int)}
     * without first referencing all indexes, a concurrent compaction may decrement one or more of their backing
     * SSTable {@link Ref} instances. This will allow the {@link SSTableIndex} itself to be released and will fail the query.
     */
    private void closeQueryViews()
    {
        Iterator<Map.Entry<IndexContext, QueryView>> entries = queryViews.entrySet().iterator();
        while (entries.hasNext())
        {
            entries.next().getValue().close();
            entries.remove();
        }
    }

    /**
     * Returns the {@link DataRange} list covered by the specified {@link ReadCommand}.
     *
     * @param command a read command
     * @return the data ranges covered by {@code command}
     */
    private static List<DataRange> dataRanges(ReadCommand command)
    {
        if (command instanceof SinglePartitionReadCommand)
        {
            SinglePartitionReadCommand cmd = (SinglePartitionReadCommand) command;
            DecoratedKey key = cmd.partitionKey();
            return Lists.newArrayList(new DataRange(new Bounds<>(key, key), cmd.clusteringIndexFilter()));
        }
        else if (command instanceof PartitionRangeReadCommand)
        {
            return Lists.newArrayList(command.dataRange());
        }
        else if (command instanceof MultiRangeReadCommand)
        {
            MultiRangeReadCommand cmd = (MultiRangeReadCommand) command;
            return cmd.ranges();
        }
        else
        {
            throw new AssertionError("Unsupported read command type: " + command.getClass().getName());
        }
    }

    /**
     * Returns the total count of rows in the sstables which overlap with any of the given ranges
     * and the rows in the memtables restricted to the queried token ranges. Token ranges are
     * approximated to full shards, according to the way how TrieMemtableIndex shards the indexes.
     */
    private long estimateTotalAvailableRows(List<DataRange> ranges)
    {
        long rows = 0;
        for (Memtable memtable : cfs.getAllMemtables())
            rows += Memtable.estimateRowCount(memtable);

        for (SSTableReader sstable : cfs.getLiveSSTables())
            for (DataRange range : ranges)
                if (RangeUtil.intersects(sstable, range.keyRange()))
                    rows += sstable.getTotalRows();

        return rows;
    }

    private static AbstractBounds<PartitionPosition> merge(List<DataRange> ranges)
    {
        DataRange first = ranges.get(0);
        DataRange last = ranges.get(ranges.size() - 1);
        return ranges.size() == 1 ? first.keyRange() : first.keyRange().withNewRight(last.keyRange().right);
    }

    /**
     * Estimates how many rows match the predicate.
     * There are no guarantees. The returned value may come with a significant estimation error.
     * You must not rely on this except for query optimization purposes.
     */
    private long estimateMatchingRowCount(Expression predicate)
    {
        switch (predicate.getOp())
        {
            case EQ:
            case MATCH:
            case CONTAINS_KEY:
            case CONTAINS_VALUE:
            case NOT_EQ:
            case NOT_CONTAINS_KEY:
            case NOT_CONTAINS_VALUE:
            case RANGE:
            case PREFIX:
            case AUTOMATON:
                return (indexFeatureSet.hasTermsHistogram() && optimizerOptions.useTermStatistics())
                       ? estimateMatchingRowCountUsingHistograms(predicate)
                       : estimateMatchingRowCountUsingIndex(predicate);
            default:
                return estimateMatchingRowCountUsingIndex(predicate);
        }
    }

    /**
     * Estimates the number of matching rows by consulting the terms histograms on the indexes.
     * This is faster but the histograms are not available on indexes before V6.
     */
    private long estimateMatchingRowCountUsingHistograms(Expression predicate)
    {
        assert indexFeatureSet.hasTermsHistogram();
        var queryView = getQueryView(predicate.context);

        long rowCount = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
            rowCount += index.estimateMatchingRowsCount(predicate);

        for (SSTableIndex index : queryView.sstableIndexes)
            rowCount += index.estimateMatchingRowsCount(predicate);

        return rowCount;
    }

    /**
     * Legacy way of estimating predicate selectivity.
     * Runs the search on the index and returns the size of the iterator.
     * Caches the iterator for future use to avoid doing search twice.
     */
    private long estimateMatchingRowCountUsingIndex(Expression predicate)
    {
        // For older indexes we don't have histograms, so we need to construct the iterator
        // and ask for the posting list size.
        KeyRangeIterator iterator = buildIterator(predicate);

        // We're not going to consume the iterator here, so memorize it for future uses.
        // It can be used when executing the plan.
        keyIterators.put(predicate, iterator);
        return iterator.getMaxKeys();
    }

    @Override
    public double estimateAnnSearchCost(Orderer orderer, int limit, long candidates)
    {
        Preconditions.checkArgument(limit > 0, "limit must be > 0");

        QueryView queryView = getQueryView(orderer.context);

        int memoryRerankK = orderer.rerankKFor(limit, VectorCompression.NO_COMPRESSION);
        double cost = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
        {
            // FIXME convert nodes visited to search cost
            int memtableCandidates = (int) Math.min(Integer.MAX_VALUE, candidates);
            cost += ((VectorMemtableIndex) index).estimateAnnNodesVisited(memoryRerankK, memtableCandidates);
        }

        long totalRows = 0;
        for (SSTableIndex index : queryView.sstableIndexes)
            totalRows += index.getSSTable().getTotalRows();

        for (SSTableIndex index : queryView.sstableIndexes)
        {
            for (Segment segment : index.getSegments())
            {
                if (!segment.intersects(mergeRange))
                    continue;
                int segmentLimit = segment.proportionalAnnLimit(limit, totalRows);
                int segmentCandidates = max(1, (int) (candidates * (double) segment.metadata.numRows / totalRows));
                cost += segment.estimateAnnSearchCost(orderer, segmentLimit, segmentCandidates);
            }
        }
        return cost;
    }

    /**
     * Whether the WHERE keys of a filter-then-sort that reads rows can be intersected with a range of the ordering
     * index: the index must support range queries on the column, which excludes BM25 and text, and hold each value
     * under the key of its row, which excludes indexes that aren't row-aware and tables with static columns, whose
     * static key compares equal to every row key of its partition.
     */
    @Override
    public boolean skipsByOrderingRange(Orderer orderer)
    {
        return !orderer.isBM25()
               && sortsRows()
               && orderer.context.supports(orderer.isAscending() ? Operator.LT : Operator.GT)
               && indexFeatureSet.isRowAware()
               && !command.metadata().hasStaticColumns();
    }

    @Override
    public double estimateBM25Selectivity(Orderer orderer)
    {
        long totalRows = planFactory.tableMetrics.rows;
        if (totalRows == 0)
            return 0.0;

        // BM25 returns documents that contain ALL query terms (intersection semantics).
        // Assuming term occurrences are independent across rows,
        // the selectivity is the product of the per-term selectivities,
        // same as we do for filter intersections.
        // Note that CQL will reject queries without any query terms.
        double selectivity = 1.0;
        for (ByteBuffer term : orderer.getQueryTerms())
        {
            Expression termExpression = new Expression(orderer.context).add(Operator.ANALYZER_MATCHES, term);
            long termMatchingRows = estimateMatchingRowCount(termExpression);
            selectivity *= (double) termMatchingRows / totalRows;
        }
        return Math.min(1.0, selectivity);
    }
}
