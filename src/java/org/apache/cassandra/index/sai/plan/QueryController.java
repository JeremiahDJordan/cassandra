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
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.CellSourceIdentifier;
import org.apache.cassandra.db.Clustering;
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
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.Redaction;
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
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.RowWithSource;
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
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;

import static java.lang.Math.max;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public class QueryController implements Plan.Executor, Plan.CostEstimator
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. " +
                                                             StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE;
    public static final String INDEX_VERSION_DOES_NOT_SUPPORT_BM25 = "%s does not support BM25 scoring until it is rebuilt";
    public static final String INDEX_VERSION_DOES_NOT_SUPPORT_ORDERING_ROWS =
    "Ordering with index %s isn't supported on table %s, which has clustering columns, because the query uses " +
    "indexes with an on-disk format version older than %s. Those versions index partitions rather than rows. " +
    "The on-disk format version can be set via the -D%s system property, and the indexes on the sstables can be " +
    "upgraded via nodetool upgradesstables.";
    private static final Logger logger = LoggerFactory.getLogger(QueryController.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** The heap a filter-then-sort holds per key with short values and a few overlapping indexes. */
    private static final int FILTER_THEN_SORT_BYTES_PER_KEY = 1024;

    /** The share of the heap, as a divisor, that the keys of concurrent filter-then-sort reads may take by default. */
    private static final int FILTER_THEN_SORT_HEAP_SHARE = 8;

    private final ColumnFamilyStore cfs;
    private final ReadCommand command;
    private final Orderer orderer;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    private final IndexFeatureSet indexFeatureSet;
    private final List<DataRange> ranges;
    private final AbstractBounds<PartitionPosition> mergeRange;
    @Nullable
    private final QueryView.KeyInFilters keyInFilters;

    private final PrimaryKey.Factory keyFactory;
    private final PrimaryKey firstPrimaryKey;

    private final NavigableSet<Clustering<?>> nextClusterings;

    /** The most candidate rows of a partition read by their clusterings; with more, it is read from its start. */
    static final int MAX_CANDIDATE_CLUSTERINGS = 128;

    /** The most keys of a partition looked at to find its candidate rows; with more, the partition is read whole. */
    public static final int MAX_CANDIDATE_KEYS_SCANNED = 4 * MAX_CANDIDATE_CLUSTERINGS;

    /** The keys filter-then-sort orders by a partition key column of a table with clustering columns, if any. */
    @Nullable
    private List<PrimaryKey> filterThenSortKeys;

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
     * The plan built by {@link #buildPlan()} before and after optimization. The optimized plan is updated if a
     * filter-then-sort switches to sort-then-filter as it is executed.
     */
    private Plan.RowsIteration originalPlan;
    private Plan.RowsIteration optimizedPlan;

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
    private final Multimap<Pair<Expression, Plan.DataScope>, KeyRangeIterator> keyIterators = ArrayListMultimap.create();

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
        this.keyInFilters = QueryView.Builder.isSingleKey(mergeRange) ? new QueryView.KeyInFilters((DecoratedKey) mergeRange.left) : null;

        this.keyFactory = PrimaryKey.factory(cfs.metadata().comparator, indexFeatureSet);
        this.firstPrimaryKey = keyFactory.createTokenOnly(mergeRange.left.getToken());
        this.nextClusterings = new InsertionOrderedNavigableSet<>(cfs.metadata().comparator);
        queryContext.setEstimatedRowsInQueryRange(() -> estimateTotalRows(ranges));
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

    QueryContext queryContext()
    {
        return queryContext;
    }

    /**
     * Whether the index matches are intersected, and the rows filtered, strictly on local data. A query that needs
     * reconciliation and restricts several mutable columns (see {@link RowFilter#isStrict()}) can match a row only
     * after the coordinator merges its partial updates, so its matches on unrepaired data are united (see
     * {@link #buildNonStrictIntersectionPlan}) and the filter relaxed (CASSANDRA-19018). Ordered queries filter
     * strictly, and so do the commands of coordinators that don't filter the reconciled rows (see
     * {@link ReadCommand#isStrictFilteringRequired()}) or don't let replicas relax the filter.
     */
    public boolean usesStrictFiltering()
    {
        return orderer != null
               || command.rowFilter().isStrict()
               || command.isStrictFilteringRequired();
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
     * @return whether the given SSTable index holds data in the merged key range of the query, as the query view of its
     * column would include it
     */
    boolean indexInRange(SSTableIndex index)
    {
        return QueryView.Builder.indexInRange(index, mergeRange, keyInFilters);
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
     * the operator being used in the expression, and in the operators on the elements of frozen collections.
     */
    public static IndexTarget.Type determineIndexTargetType(RowFilter.Expression expression)
    {
        AbstractType<?> type  = expression.column().type;
        IndexTarget.Type indexTargetType = IndexTarget.Type.SIMPLE;
        if (TypeUtil.isFrozenCollection(type))
        {
            // evaluated on the keys or values of the frozen value, as on those of a non-frozen collection
            switch (expression.operator())
            {
                case CONTAINS:
                case NOT_CONTAINS:
                    return IndexTarget.Type.VALUES;
                case CONTAINS_KEY:
                case NOT_CONTAINS_KEY:
                    return IndexTarget.Type.KEYS;
                default:
                    return indexTargetType;
            }
        }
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

        SinglePartitionReadCommand partition = SinglePartitionReadCommand.create(cfs.metadata(),
                                                                                 command.nowInSec(),
                                                                                 command.columnFilter(),
                                                                                 RowFilter.REJECT_NONE,
                                                                                 DataLimits.NONE,
                                                                                 keys.get(0).partitionKey(),
                                                                                 makeFilter(keys));
        return partition.queryMemtableAndDisk(cfs, executionController);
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

        return getPartition(getPartitionReadCommand(key, executionController), view, executionController);
    }

    /**
     * Get an iterator over the rows of the partition with the given clusterings (and its static row). Restrict the
     * search to the specified view.
     */
    public UnfilteredRowIterator getPartition(DecoratedKey partitionKey,
                                              NavigableSet<Clustering<?>> clusterings,
                                              ColumnFamilyStore.ViewFragment view,
                                              ReadExecutionController executionController)
    {
        boolean reversed = command.clusteringIndexFilter(partitionKey).isReversed();
        SinglePartitionReadCommand partition = SinglePartitionReadCommand.create(cfs.metadata(),
                                                                                 command.nowInSec(),
                                                                                 command.columnFilter(),
                                                                                 RowFilter.none(),
                                                                                 DataLimits.NONE,
                                                                                 partitionKey,
                                                                                 new ClusteringIndexNamesFilter(clusterings, reversed));
        return getPartition(partition, view, executionController);
    }

    private UnfilteredRowIterator getPartition(SinglePartitionReadCommand partition, ColumnFamilyStore.ViewFragment view, ReadExecutionController executionController)
    {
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

        return partition.queryMemtableAndDisk(cfs, view, rowTransformer, executionController);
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
        HashSet<IndexContext> queriedIndexesContexts = new HashSet<>();
        plan.visitIndexesRecursive(queriedIndexesContexts::add);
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
        Plan.RowsIteration origPlan = rowsIteration.limitIntersectedClauses(optimizerOptions.intersectionClauseLimit() * 3);
        Plan.RowsIteration plan = origPlan;

        if (optimizerOptions.queryOptimizationLevel() > 0)
            plan = origPlan.optimize();

        plan = plan.limitIntersectedClauses(optimizerOptions.intersectionClauseLimit());

        // Apply the hybrid sort-order override AFTER optimization, so the optimizer cannot undo it.
        // (The optimizer replaces any KeysSort back to a ScoredIndexScan for non-selective WHERE clauses.)
        plan = applyHybridSortOrderOverrideToRows(plan);
        queryContext.recordQueryPlan(origPlan, plan);
        originalPlan = origPlan;
        optimizedPlan = plan;
        updateIndexMetricsQueriesCount(plan);

        if (logger.isTraceEnabled())
            logger.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.REDACT));

        if (Tracing.isTracing())
        {
            if (optimizerOptions != OptimizerOptions.NONE)
                Tracing.trace("Per-query SAI options: opt_level={}, intersection_clause_limit={}, use_term_statistics={}, hybrid_sort_order={}",
                              optimizerOptions.queryOptimizationLevel(),
                              optimizerOptions.intersectionClauseLimit(),
                              optimizerOptions.useTermStatistics(),
                              optimizerOptions.hybridSortOrder());

            Tracing.traceSensitive("Query execution plan:\n{}",
                                   plan.toStringRecursive(Redaction.NONE),
                                   plan.toStringRecursive(Redaction.REDACT));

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

    /**
     * Returns the plan being executed: the plan built by {@link #buildPlan()} or, after the execution switched to
     * sort-then-filter, that plan with its {@link Plan.KeysSort} node replaced by the ordered scan.
     */
    Plan optimizedPlan()
    {
        return optimizedPlan;
    }

    private Plan.KeysIteration buildKeysIterationPlan()
    {
        // Remove the ORDER BY filter expression from the filter tree, as it is added below.
        var filterElement = filterOperation().filter(e -> !Orderer.isFilterExpressionOrderer(e));
        Operation.Node tree = Operation.Node.buildTree(this, filterElement).analyzeTree(this);

        // If the intersections can't be evaluated strictly, find out whether any of the indexed expressions has
        // matches in unrepaired data before building the plan, as the post-filtering depends on it, and the plan
        // optimizer might not use the index scans that would tell us.
        if (!usesStrictFiltering())
            detectUnrepairedMatches(tree, true);

        whereKeysPlan = tree.plan(this);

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
            long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(expression, Plan.DataScope.ALL), planFactory.tableMetrics.rows);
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

        switch (optimizerOptions.hybridSortOrder())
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
                // Replace the ordered scan (a ScoredIndexScan for ANN/BM25, or an ordered IndexScan for generic
                // ORDER BY) with a KeysSort wrapping the WHERE-clause plan.
                Plan.Leaf orderedScan = null;
                for (Plan.Leaf leaf : plan.nodesOfType(Plan.Leaf.class))
                {
                    if (isOrderedScan(leaf))
                    {
                        orderedScan = leaf;
                        break;
                    }
                }
                if (orderedScan == null)
                    return plan; // already filter-then-sort; nothing to do
                Plan.KeysSort keysSort = planFactory.sortForced(whereKeysPlan, orderer);
                Plan.RowsIteration overridden = (Plan.RowsIteration) plan.replaceNode(orderedScan.id, keysSort);
                Tracing.logAndTrace(logger, "sai_hybrid_sort_order=filter_then_sort: forcing filter-then-sort, replacing sort-then-filter plan");
                return overridden;
            }
            default:
                return plan;
        }
    }

    private static boolean isOrderedScan(Plan.Leaf leaf)
    {
        return leaf instanceof Plan.ScoredIndexScan
               || (leaf instanceof Plan.IndexScan && ((Plan.IndexScan) leaf).ordering != null);
    }

    public Iterator<? extends PrimaryKey> buildIterator(Plan plan)
    {
        try
        {
            Plan.KeysIteration keysIteration = plan.firstNodeOfType(Plan.KeysIteration.class);
            assert keysIteration != null : "No index scan found";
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
     * Creates an iterator over keys of rows that match the given WHERE predicate within the given subset of the
     * indexed data.
     * Does not cache the iterator!
     */
    private KeyRangeIterator buildIterator(Expression predicate, Plan.DataScope scope)
    {
        return buildIterator(predicate, scope, true);
    }

    private KeyRangeIterator buildIterator(Expression predicate, Plan.DataScope scope, boolean allowSubtraction)
    {
        QueryView view = getQueryView(predicate.context).forScope(scope);
        KeyRangeIterator iterator = KeyRangeTermIterator.build(predicate, view, mergeRange, queryContext, false, allowSubtraction);

        // The indexes written before map entries, frozen values and varints were indexed in canonical form hold them as
        // they were written, so they are also searched for the predicate's values as written (see
        // Expression#withUncanonicalizedBounds).
        Expression uncanonicalized = predicate.withUncanonicalizedBounds();
        if (uncanonicalized == null)
            return iterator;

        try
        {
            // (withUncanonicalizedBounds returns null for every negation, i.e. != and NOT CONTAINS KEY/VALUE (see
            // Expression.Op#isNonEquality), so this build never gets one, and allowSubtraction only matters for the build
            // of the predicate above)
            KeyRangeIterator uncanonicalizedIterator =
                KeyRangeTermIterator.build(uncanonicalized, view, mergeRange, queryContext, false, allowSubtraction);
            return KeyRangeUnionIterator.build(List.of(iterator, uncanonicalizedIterator));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(iterator);
            throw t;
        }
    }

    /**
     * Creates a consistent view of indexes.
     * Invocations are memorized - multiple calls for the same context return the same view.
     * The views are kept for the lifetime of this {@code QueryController}.
     */
    QueryView getQueryView(IndexContext context) throws QueryView.Builder.MissingIndexException
    {
        return queryViews.computeIfAbsent(context,
                                          c -> new QueryView.Builder(c, mergeRange, keyInFilters).build());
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
        return Operation.Node.buildTree(this, filterOperation()).analyzeTree(this).filterTree(this, usesStrictFiltering());
    }

    private Plan.KeysIteration buildHalfRangeFromInequality(Expression originPredicate, Operator op, Plan.DataScope scope)
    {
        assert originPredicate.getOp() == Expression.Op.NOT_EQ : "assumes inequality";
        assert originPredicate.lower.value == originPredicate.upper.value : "assumes lower and upper are the same in inequality";

        Expression halfRange = new Expression(originPredicate.context);
        halfRange.add(op, originPredicate.lower.value.raw);
        return buildIndexScanPlan(halfRange, scope);
    }

    /**
     * Builds the plan of an index scan for the given predicate, which can be a NOT CONTAINS or NOT CONTAINS KEY but
     * not a != (see #buildInequalityPlan).
     */
    private Plan.KeysIteration buildIndexScanPlan(Expression predicate, Plan.DataScope scope)
    {
        assert predicate.getOp() != Expression.Op.NOT_EQ : "inequalities are planned by buildInequalityPlan";
        if (predicate.hasUnindexedEmptyValue())
        {
            // The index can't search an empty value it doesn't store, but we know which indexed values it selects.
            // The searches and the estimates do the same rewrite (see KeyRangeTermIterator#build and
            // #estimateMatchingRowCount); doing it here plans nothing or a full index scan instead.
            if (predicate.getOp().isNonEquality())
            {
                // The empty value matches no indexed value, so the negation matches all the keys
                // (see IndexContext#getNonEqIterator and SSTableIndex#getNonEqIterator).
                return planFactory.indexScan(predicate, planFactory.tableMetrics.rows, scope);
            }

            predicate = predicate.withoutUnindexedEmptyBounds();
            if (predicate == null)
                return planFactory.nothing;
            if (predicate.getOp() == Expression.Op.RANGE && predicate.lower == null && predicate.upper == null)
                return planFactory.fullIndexScan(predicate.context, scope);
        }

        long matchingRowCount = Math.min(estimateMatchingRowCount(predicate, scope), planFactory.tableMetrics.rows);
        return planFactory.indexScan(predicate, matchingRowCount, scope);
    }

    /**
     * Builds a plan for a restriction with inequality. It's implemented as
     * union of two ranges, before the value and after the value.
     * If the column type is truncatable, e.g., BigInteger or BigDecimal,
     * then it returns a full index scan, since the ranges might result
     * in false negatives when a truncated value is equivalent to
     * the value to exclude. So is an inet inequality, whose two ranges overlap in the order of the index
     * terms (see {@link Expression#searchedRanges()}). A map entry inequality is planned as an index scan of
     * all the keys, like NOT CONTAINS. An inequality on a frozen value searched
     * in an index before {@link Version#DB} is planned as a full index scan too
     * (see {@link #searchesByteOrderedTermsBeforeDB}).
     * @param predicate Inequality expression with indexContext
     * @return A plan on the index, which can also result false positives.
     */
    private Plan.KeysIteration buildInequalityPlan(Expression predicate, Plan.DataScope scope)
    {
        assert predicate.getOp()== Expression.Op.NOT_EQ : "Only inequality predicate is expected";

        // A map entry inequality can match a missing entry in the older modes. As for NOT CONTAINS,
        // scan the keys and check the coordinator's restriction on each candidate row.
        if (predicate.context.indexesCollectionElements())
        {
            long matchingRowCount = Math.min(estimateMatchingRowCount(predicate, scope), planFactory.tableMetrics.rows);
            return planFactory.indexScan(predicate, matchingRowCount, scope);
        }

        if (TypeUtil.supportsRounding(predicate.validator)
            || TypeUtil.isInetAddress(predicate.validator)
            || searchesByteOrderedTermsBeforeDB(predicate))
            return planFactory.fullIndexScan(predicate.context, scope);
        else
        {
            Plan.KeysIteration left = buildHalfRangeFromInequality(predicate, Operator.LT, scope);
            Plan.KeysIteration right = buildHalfRangeFromInequality(predicate, Operator.GT, scope);
            return planFactory.union(new ArrayList<>(Arrays.asList(left, right)), true);
        }
    }

    /**
     * Before {@link Version#DB}, the terms of an index on a frozen value (tuple, UDT, frozen collection) are ordered by
     * their serialized bytes, and a range search keeps the terms that satisfy the range in the type's order. The two
     * half ranges of an inequality then lose the terms that sort differently by their bytes than by their type (a
     * negative number, a decimal with another scale), so the whole index is scanned instead and post-filtering does the
     * rest.
     */
    private boolean searchesByteOrderedTermsBeforeDB(Expression predicate)
    {
        if (!TypeUtil.isFrozen(predicate.validator))
            return false;
        if (!predicate.context.version().onOrAfter(Version.DB))
            return true;
        for (SSTableIndex index : getQueryView(predicate.context).sstableIndexes)
        {
            if (!index.getVersion().onOrAfter(Version.DB))
                return true;
        }
        return false;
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

        addIndexScans(builder, scannableExpressions(expressions), Plan.DataScope.ALL);
    }

    /**
     * Builds a plan for an intersection of expressions that can't be strictly evaluated on this replica (see
     * {@link #usesStrictFiltering()}): the union of the matches of each expression in memtable indexes and indexes on
     * unrepaired SSTables, and of the intersection of their matches on repaired SSTables (consistent across replicas)
     * with the union of the nested operations' plans. That is a superset of the rows matching the intersection, so
     * the post-filtering must not intersect strictly either (see {@link FilterTree}).
     */
    Plan.KeysIteration buildNonStrictIntersectionPlan(Collection<Expression> expressions, List<Plan.KeysIteration> children)
    {
        List<Expression> indexed = scannableExpressions(expressions);
        if (indexed.isEmpty() && children.isEmpty())
            return planFactory.everything;

        Plan.Builder union = planFactory.unionBuilder();
        if (hasRepairedSSTableIndexes(indexed))
        {
            addIndexScans(union, indexed, Plan.DataScope.UNREPAIRED);

            Plan.Builder repaired = planFactory.intersectionBuilder();
            addIndexScans(repaired, indexed, Plan.DataScope.REPAIRED);
            if (!children.isEmpty())
                repaired.add(planFactory.union(new ArrayList<>(children)));
            union.add(repaired.build());
        }
        else
        {
            // All the indexed data is unrepaired. Searching it as such reuses the searches done to detect unrepaired
            // matches (see #detectUnrepairedMatches).
            addIndexScans(union, indexed, Plan.DataScope.UNREPAIRED);

            // A nested operation that can't be served by indexes, such as a disjunction restricting an unindexed
            // column, selects everything. Like the unindexed expressions of this intersection, it can't narrow down
            // the candidates, and it doesn't need to: a row that matches the intersection after reconciliation
            // matches any of the other terms on the replica holding their latest values, which returns it, and replica
            // filtering protection completes it. Only if there is nothing else does the intersection need everything.
            int terms = indexed.size();
            for (Plan.KeysIteration child : children)
            {
                if (child != planFactory.everything)
                {
                    union.add(child);
                    terms++;
                }
            }
            if (terms == 0)
                return planFactory.everything;
        }
        return union.build();
    }

    /**
     * @return the expressions that can be served by index scans, excluding those using indexes that are excluded by
     * the user-provided hints
     */
    private List<Expression> scannableExpressions(Collection<Expression> expressions)
    {
        List<Expression> scannable = new ArrayList<>(expressions.size());
        for (Expression expression : expressions)
        {
            if (isIndexScanned(expression))
                scannable.add(expression);
        }
        return scannable;
    }

    /**
     * @return {@code true} if the given expression can be served by an index scan, which requires an index that isn't
     * excluded by the user-provided hints, {@code false} otherwise
     */
    boolean isIndexScanned(Expression expression)
    {
        return isIndexScanned(expression.context);
    }

    boolean isIndexScanned(IndexContext context)
    {
        return context.isIndexed() && !command.rowFilter().indexHints.excludes(context.getIndexName());
    }

    private void addIndexScans(Plan.Builder builder, Collection<Expression> expressions, Plan.DataScope scope)
    {
        for (Expression expression : expressions)
        {
            if (expression.getOp() == Expression.Op.NOT_EQ)
                builder.add(buildInequalityPlan(expression, scope));
            else
                builder.add(buildIndexScanPlan(expression, scope));
        }
    }

    private boolean hasRepairedSSTableIndexes(Collection<Expression> expressions)
    {
        for (Expression expression : expressions)
        {
            if (getQueryView(expression.context).hasRepairedSSTableIndexes())
                return true;
        }
        return false;
    }

    /**
     * Records in the query context whether any indexed expression of the tree has matches in memtable indexes or in
     * indexes on unrepaired SSTables; the searches are kept for the execution of the plan. Negations are searched
     * without subtracting (see {@link IndexContext#canSubtractMatches}): a stale entry could hide a matching key.
     */
    private void detectUnrepairedMatches(Operation.Node node, boolean searched)
    {
        if (queryContext.hasUnrepairedMatches())
            return;

        // the plan doesn't search the indexes of a disjunction that doesn't use them (see Operation.OrNode#plan)
        searched &= !(node instanceof Operation.OrNode) || node.usesIndexes(this);

        if (node.expressionMap != null)
        {
            for (Expression expression : scannableExpressions(node.expressionMap.values()))
            {
                // ORDER BY expressions are not filters, and their queries are always strict
                if (expression.getOp() == Expression.Op.ORDER_BY)
                    continue;

                // The automaton of a suffix or contains literal that the plan doesn't search may not compile (see
                // StorageAttachedIndexQueryPlan#validatePatterns): any unrepaired data of its index may match.
                if (!searched && isLiteralPattern(expression))
                {
                    if (hasUnrepairedData(expression.context))
                    {
                        queryContext.markUnrepairedMatches();
                        return;
                    }
                    continue;
                }

                KeyRangeIterator iterator = buildIterator(expression, Plan.DataScope.UNREPAIRED, false);
                keyIterators.put(Pair.create(expression, Plan.DataScope.UNREPAIRED), iterator);

                // The key count is only an upper bound, so we look for an actual match. The iterator keeps the key it
                // finds, so it can still be used to execute the plan.
                if (iterator.hasNext())
                {
                    queryContext.markUnrepairedMatches();
                    return;
                }
            }
        }

        for (Operation.Node child : node.children())
            detectUnrepairedMatches(child, searched);
    }

    private static boolean isLiteralPattern(Expression expression)
    {
        return expression.getOp() == Expression.Op.AUTOMATON
               && (expression.getPatternOperator() == Operator.LIKE_SUFFIX || expression.getPatternOperator() == Operator.LIKE_CONTAINS);
    }

    private boolean hasUnrepairedData(IndexContext context)
    {
        QueryView unrepaired = getQueryView(context).forScope(Plan.DataScope.UNREPAIRED);
        if (!unrepaired.sstableIndexes.isEmpty())
            return true;
        for (MemtableIndex index : unrepaired.memtableIndexes)
            if (!index.isEmpty())
                return true;
        return false;
    }

    @Override
    public Iterator<? extends PrimaryKey> getKeysFromIndex(Expression predicate)
    {
        return getKeysFromIndex(predicate, Plan.DataScope.ALL);
    }

    @Override
    public Iterator<? extends PrimaryKey> getKeysFromIndex(Expression predicate, Plan.DataScope scope)
    {
        Pair<Expression, Plan.DataScope> key = Pair.create(predicate, scope);
        Collection<KeyRangeIterator> rangeIterators = keyIterators.get(key);
        // This will be non-empty only if we created the iterator as part of the query planning process.
        if (!rangeIterators.isEmpty())
        {
            KeyRangeIterator iterator = rangeIterators.iterator().next();
            keyIterators.remove(key, iterator);  // remove so we never accidentally reuse the same iterator
            return iterator;
        }

        return buildIterator(predicate, scope);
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
        validateOrderingSupported();

        Expression searched = predicate == null ? null : predicate.withoutUnindexedEmptyBounds();
        if (predicate != null && searched == null)
            return CloseableIterator.emptyIterator();
        if (searched != null && searched.getOp() == Expression.Op.RANGE && searched.lower == null && searched.upper == null)
            searched = null; // all the indexed values

        Expression orderedPredicate = searched;
        MemtableSearcher memtableSearcher = index -> index.orderBy(queryContext, orderer, orderedPredicate, mergeRange, softLimit);
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderBy(orderer, orderedPredicate, mergeRange, queryContext, softLimit, totalRows);
        return searchTopKRows(memtableSearcher, ssTableSearcher);
    }

    /**
     * Indexes that aren't row-aware (on-disk format version {@link Version#AA}) only have partition keys, so in a
     * table with clustering columns they can't say which row of a partition has each value: reject ordering with
     * them, as for BM25 on versions that don't support it. A single such index (or sstable) among those of the query
     * is enough.
     */
    private void validateOrderingSupported()
    {
        if (!isOrderingSupported(indexFeatureSet, cfs.metadata()))
            throw new FeatureNeedsIndexRebuildException(orderingNotSupportedMessage(orderer, cfs.metadata()));
    }

    /**
     * @return whether queries using indexes with the given features can be ordered by an index on the given table
     * @see #validateOrderingSupported()
     */
    static boolean isOrderingSupported(IndexFeatureSet indexFeatureSet, TableMetadata table)
    {
        return indexFeatureSet.isRowAware() || !table.hasClustering();
    }

    static String orderingNotSupportedMessage(Orderer orderer, TableMetadata table)
    {
        return String.format(INDEX_VERSION_DOES_NOT_SUPPORT_ORDERING_ROWS,
                             orderer.context.getIndexName(),
                             table,
                             Version.ROW_AWARE_EARLIEST,
                             CassandraRelevantProperties.SAI_CURRENT_VERSION.getKey());
    }

    /**
     * Sorts the keys of the given source with the configured {@link Orderer} (filter-then-sort).
     * <p>
     * If the source has more than {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS} keys, it runs the
     * ordered scan of the ordering index, with the rows post-filtered by the WHERE clause, instead of sorting the
     * keys. The cap applies to ANN, and to the other orderers only when the read is a single range covering the whole
     * ring, because their ordered scans read the whole index whatever the key range.
     *
     * @param source the keys produced/returned by the index; closed by this method or by the returned iterator
     * @param softLimit the estimated number of rows that the parent node expects from this sort
     * @return the rows in the order of the {@link Orderer}
     * @throws AbortedOperationException if the query times out
     */
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(KeyRangeIterator source, int softLimit)
    {
        int maxKeys;
        List<PrimaryKey> primaryKeys;
        boolean sourceReturned = false;
        try
        {
            // Checked before reading the keys, so the rejection doesn't depend on whether the other indexes match
            validateOrderingSupported();

            maxKeys = orderer.isANN() || (ranges.size() == 1 && RangeUtil.coversFullRing(mergeRange))
                      ? maxFilterThenSortKeys()
                      : 0;
            primaryKeys = materializeKeys(source, maxKeys);
            if (primaryKeys != null)
                primaryKeys = expandPartitionKeys(primaryKeys, maxKeys);
            if (primaryKeys != null && !primaryKeys.isEmpty())
            {
                keepFilterThenSortKeys(primaryKeys);
                var result = getTopKRows(primaryKeys, softLimit);
                // We cannot close the source iterator eagerly because it produces partially loaded PrimaryKeys
                // that might not be needed until a deeper search into the ordering index, which happens after
                // we exit this block.
                CloseableIterator<PrimaryKeyWithSortKey> sorted = CloseableIterator.withOnClose(result, source);
                sourceReturned = true;
                return sorted;
            }
        }
        finally
        {
            if (!sourceReturned)
                FileUtils.closeQuietly(source);
        }

        // Outside the try, so that a failing switch doesn't close the source again.
        return primaryKeys == null
               ? switchToSortThenFilter(maxKeys, softLimit)
               : CloseableIterator.emptyIterator();
    }

    /**
     * Returns {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS}, or if it isn't set, the cap derived
     * from the maximum heap size and {@code concurrent_reads}.
     */
    private static int maxFilterThenSortKeys()
    {
        return CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.getInt(maxFilterThenSortKeys(Runtime.getRuntime().maxMemory(),
                                                                                                      DatabaseDescriptor.getConcurrentReaders()));
    }

    /**
     * Returns the number of keys that {@code concurrentReaders} filter-then-sort reads can collect in an eighth of
     * the given heap size.
     */
    @VisibleForTesting
    static int maxFilterThenSortKeys(long maxHeapBytes, int concurrentReaders)
    {
        long keys = maxHeapBytes / FILTER_THEN_SORT_HEAP_SHARE / FILTER_THEN_SORT_BYTES_PER_KEY / max(1, concurrentReaders);
        return (int) Math.min(Integer.MAX_VALUE, max(1, keys));
    }

    /**
     * Keeps the keys of filter-then-sort on a partition key column of a table with clustering columns, so that each
     * partition can be read by the clusterings of its candidate rows (see {@link #candidateClusterings}), not whole.
     */
    private void keepFilterThenSortKeys(List<PrimaryKey> keys)
    {
        if (orderer.context.getDefinition().isPartitionKey() && cfs.metadata().hasClustering())
            filterThenSortKeys = keys;
    }

    /**
     * @return the clusterings of the partition's candidate rows that the command's clustering filter selects, or null
     * if the partition must be read whole: another plan, a key without a clustering, no candidate, or more than
     * {@link #MAX_CANDIDATE_CLUSTERINGS} rows or {@link #MAX_CANDIDATE_KEYS_SCANNED} keys
     */
    @Nullable
    public NavigableSet<Clustering<?>> candidateClusterings(DecoratedKey partitionKey)
    {
        List<PrimaryKey> keys = filterThenSortKeys;
        if (keys == null)
            return null;

        // the keys of a partition are adjacent: find the first of them
        int low = 0, high = keys.size();
        while (low < high)
        {
            int mid = (low + high) >>> 1;
            if (keys.get(mid).partitionKey().compareTo(partitionKey) < 0)
                low = mid + 1;
            else
                high = mid;
        }

        NavigableSet<Clustering<?>> clusterings = null;
        for (int i = low; i < keys.size(); i++)
        {
            PrimaryKey key = keys.get(i);
            if (!key.partitionKey().equals(partitionKey))
                break;
            if (i - low >= MAX_CANDIDATE_KEYS_SCANNED || !key.hasClustering())
                return null;
            // a row outside the command's clustering restriction isn't read (the ordering doesn't read its key)
            if (!selects(key))
                continue;
            if (clusterings == null)
                clusterings = new TreeSet<>(cfs.metadata().comparator);
            clusterings.add(key.clustering().ensureAccessorFactorySupport());
            if (clusterings.size() > MAX_CANDIDATE_CLUSTERINGS)
                return null;
        }
        return clusterings;
    }

    /**
     * Materialize the keys from the given source iterator. If there is a meaningful {@link #mergeRange}, the keys
     * are filtered to only include those within the range. Stops and returns null as soon as there are more than
     * {@code maxKeys} keys. Checks the query timeout every 1024 keys. Note: does not close the source iterator.
     * @param source The source iterator to materialize keys from.
     * @param maxKeys The maximum number of keys to materialize, or zero or less for no maximum.
     * @return The list of materialized keys within the {@link #mergeRange}, or null if there are more than
     * {@code maxKeys} of them.
     * @throws AbortedOperationException if the query times out
     */
    @Nullable
    private List<PrimaryKey> materializeKeys(KeyRangeIterator source, int maxKeys)
    {
        // Skip to the first key (which is really just a token) in the range if it is not the minimum token
        if (!mergeRange.left.isMinimum())
            source.skipTo(firstPrimaryKey);

        if (!source.hasNext())
            return List.of();

        var maxToken = primaryKeyFactory().createTokenOnly(mergeRange.right.getToken());
        var hasLimitingMaxToken = !maxToken.token().isMinimum() && maxToken.compareTo(source.getMaximum()) < 0;
        List<PrimaryKey> primaryKeys = new ArrayList<>();
        while (source.hasNext())
        {
            var next = source.next();
            if (hasLimitingMaxToken && next.compareTo(maxToken) > 0)
                break;
            if (maxKeys > 0 && primaryKeys.size() >= maxKeys)
                return null;
            primaryKeys.add(next);
            queryContext.checkpointPeriodically(primaryKeys.size());
        }
        return primaryKeys;
    }

    /**
     * Run the ordered scan of the ordering index instead of sorting the keys produced by the WHERE clause, when
     * these are too many to be kept in memory, even if the query sets {@code hybrid_sort_order: filter_then_sort}.
     * The rows are post-filtered with the whole WHERE clause in either case.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> switchToSortThenFilter(int maxKeys, int softLimit)
    {
        Tracing.logAndTrace(logger, "SAI predicates produced more than {} keys, switching to sort-then-filter", maxKeys);
        Plan.KeysSort keysSort = optimizedPlan.firstNodeOfType(Plan.KeysSort.class);
        Plan.IndexScan restriction = keysSort.getOrderingRestriction();
        Plan.KeysIteration scan = keysSort.getSortThenFilterScan(restriction);
        optimizedPlan = (Plan.RowsIteration) optimizedPlan.replaceNode(keysSort.id, scan);
        // estimated while the query views are open, because the slow query log formats the plan after they're closed
        optimizedPlan.fullCost();
        queryContext.recordQueryPlan(originalPlan, optimizedPlan);
        // the estimates can open iterators that the ordered scan doesn't use
        closeUnusedIterators();
        int scanSoftLimit = keysSort.calculateSortThenFilterSoftLimit(softLimit, maxKeys);
        return getTopKRows(restriction == null ? null : restriction.predicate, scanSoftLimit);
    }

    /**
     * The ordering indexes need a key per row, but a key without a clustering (of a static row, from an index on a
     * static or partition key column) stands for its whole partition. This replaces the keys of every partition with
     * such a key by the keys of its rows that have a value for the ordered column in the ordering index's memtables
     * and sstables: for a primary key column, the keys of its live rows, or, for a partition key column and no live
     * row, the clustering-less key, which the ordering answers with the static row. The keys of a partition are
     * adjacent, since they are sorted by partition first. The rows count against the cap on the keys of a
     * filter-then-sort: this stops reading them and returns null as soon as there are more than {@code maxKeys} keys, if
     * it is positive.
     */
    @Nullable
    private List<PrimaryKey> expandPartitionKeys(List<PrimaryKey> keys, int maxKeys)
    {
        TableMetadata table = cfs.metadata();
        ColumnMetadata orderedColumn = orderer.context.getDefinition();
        // Only row-aware keys of the static rows of a table with clustering columns lack a clustering. (An index on a
        // static column orders static rows, so their keys are the ones it needs.)
        if (!indexFeatureSet.isRowAware()
            || table.clusteringColumns().isEmpty()
            || !table.hasStaticColumns()
            || orderedColumn.isStatic())
            return keys;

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
                // Every row has a value for a primary key column, so the key of a dead row is never stale by its
                // value: decide from the merged partition. The keys of its live rows, or, if no row is live, the key
                // of the static row, which answers for a partition without live rows with a partition key column.
                if (!addLiveRowKeys(partitionKey, columnFilter, expanded, maxKeys) && orderedColumn.isPartitionKey())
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
                if (!addRowKeys(partitionKey, orderedColumn, columnFilter, expanded, maxKeys))
                    return null;
            }
            else if (expanded != null)
                expanded.addAll(keys.subList(start, end));
            if (expanded != null && maxKeys > 0 && expanded.size() > maxKeys)
                return null;
            start = end;
        }
        return expanded == null ? keys : expanded;
    }

    /**
     * Adds the keys of the rows of the partition to {@code keys}, unless that makes more than {@code maxKeys} keys (if
     * it is positive).
     *
     * @return whether the keys were added
     */
    private boolean addRowKeys(DecoratedKey partitionKey, ColumnMetadata orderedColumn, ColumnFilter columnFilter, List<PrimaryKey> keys, int maxKeys)
    {
        QueryView view = getQueryView(orderer.context);
        NavigableSet<Clustering<?>> clusterings = new TreeSet<>(cfs.metadata().comparator);
        int maxClusterings = maxKeys > 0 ? maxKeys - keys.size() : Integer.MAX_VALUE;
        for (Memtable memtable : view.viewFragment.memtables)
            if (!addClusterings(memtable, partitionKey, orderedColumn, columnFilter, clusterings, maxClusterings, queryContext))
                return false;
        for (SSTableReader sstable : view.viewFragment.sstables)
            if (!addClusterings(sstable, partitionKey, orderedColumn, columnFilter, clusterings, maxClusterings, queryContext))
                return false;

        for (Clustering<?> clustering : clusterings)
            keys.add(primaryKeyFactory().create(partitionKey, clustering));
        return true;
    }

    /**
     * Adds the keys of the live rows of the given partition, merged over the memtables and sstables of the ordering
     * index's view. Stops once there are more than {@code maxKeys} keys, if it is positive.
     *
     * @return whether the partition has a live row
     */
    private boolean addLiveRowKeys(DecoratedKey partitionKey, ColumnFilter columnFilter, List<PrimaryKey> keys, int maxKeys)
    {
        QueryView view = getQueryView(orderer.context);
        List<UnfilteredRowIterator> sources = new ArrayList<>();
        try
        {
            for (Memtable memtable : view.viewFragment.memtables)
                addSource(memtable, partitionKey, columnFilter, sources);
            for (SSTableReader sstable : view.viewFragment.sstables)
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
                // reading a wide partition can take a while, so stop if the query timed out or was aborted
                queryContext.checkpoint();
                Unfiltered unfiltered = rows.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(command.nowInSec(), enforceStrictLiveness))
                {
                    keys.add(primaryKeyFactory().create(partitionKey, ((Row) unfiltered).clustering()));
                    anyLive = true;
                    if (maxKeys > 0 && keys.size() > maxKeys)
                        break;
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

    /**
     * @return false if this made more than {@code maxClusterings} clusterings
     */
    private static boolean addClusterings(UnfilteredSource source,
                                          DecoratedKey partitionKey,
                                          ColumnMetadata orderedColumn,
                                          ColumnFilter columnFilter,
                                          NavigableSet<Clustering<?>> clusterings,
                                          int maxClusterings,
                                          QueryContext queryContext)
    {
        try (UnfilteredRowIterator rows = source.rowIterator(partitionKey, Slices.ALL, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
        {
            // a memtable returns null for a partition it doesn't have
            while (rows != null && rows.hasNext())
            {
                // reading a wide partition can take a while, so stop if the query timed out or was aborted
                queryContext.checkpoint();
                Unfiltered unfiltered = rows.next();
                if (!unfiltered.isRow())
                    continue;
                // Rows without a value for the ordered column in this source can't be ordered by it from this source.
                Row row = (Row) unfiltered;
                if (row.getCell(orderedColumn) != null && clusterings.add(row.clustering()) && clusterings.size() > maxClusterings)
                    return false;
            }
        }
        return true;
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
            if (orderer.isBM25())
            {
                // Pre-calculate term expressions
                List<Pair<ByteBuffer, Expression>> termAndExpressions = new ArrayList<>();
                for (ByteBuffer term : orderer.getQueryTerms())
                {
                    Expression termExpression = new Expression(orderer.context)
                                                .add(Operator.ANALYZER_MATCHES, term);
                    termAndExpressions.add(Pair.create(term, termExpression));
                }

                // If any sstable index was written before Version.ED it lacks a serialized totalTermCount,
                // so the global avgDocLength cannot be computed reliably. Flag this so that every segment
                // falls back to computing its own local average from the DOC_LENGTHS data.
                for (SSTableIndex index : view.sstableIndexes)
                {
                    if (!index.getVersion().onOrAfter(Version.ED))
                    {
                        orderer.bm25stats.setHasOldFormatIndex();
                        break;
                    }
                }

                for (MemtableIndex index : view.memtableIndexes)
                    orderer.bm25stats.add(index.getRowCount(),
                                          index.getApproximateTermCount(),
                                          termAndExpressions,
                                          termExpression -> index.estimateMatchingRowsCount(termExpression));
                for (SSTableIndex index : view.sstableIndexes)
                    orderer.bm25stats.add(index.getRowCount(),
                                          index.getApproximateTermCount(),
                                          termAndExpressions,
                                          termExpression -> index.getMatchingRowsCount(termExpression, mergeRange, queryContext));
                // No documents indexed, the iterator will be empty
                if (orderer.bm25stats.getDocCount() == 0)
                    return CloseableIterator.emptyIterator();
            }

            for (MemtableIndex index : view.memtableIndexes)
                memtableResults.addAll(memtableSearcher.search(index));
            List<CloseableIterator<PrimaryKeyWithSortKey>> sstableScoredPrimaryKeyIterators = searchSSTables(view, ssTableSearcher);
            sstableScoredPrimaryKeyIterators.addAll(memtableResults);
            return MergeIterator.getNonReducingCloseable(sstableScoredPrimaryKeyIterators, orderer.getComparator());
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            if (orderer.context.isDropped())
                throw invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
            else
                throw new IllegalStateException("Index not found but hasn't been dropped", e);
        }
        catch (Throwable t)
        {
            if (!memtableResults.isEmpty())
                FileUtils.closeQuietly(memtableResults);
            throw t;
        }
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
                if (logger.isDebugEnabled() && !(ex instanceof AbortedOperationException))
                {
                    var msg = String.format("Failed search on index %s, aborting query.", index.getSSTable());
                    logger.debug(index.getIndexContext().logMessage(msg), ex);
                }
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
            return new ClusteringIndexNamesFilter(FBUtilities.singleton(key.clustering().ensureAccessorFactorySupport(), cfs.metadata().comparator),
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
            // primary keys provided by SAI may contain NativeClustering, whose accessor can't make the slices the
            // read of the names needs
            for (PrimaryKey key : keys)
                nextClusterings.add(key.clustering().ensureAccessorFactorySupport());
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
        Iterator<Map.Entry<Pair<Expression, Plan.DataScope>, KeyRangeIterator>> entries = keyIterators.entries().iterator();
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

    /**
     * Estimates the number of rows in all memtables and sstables that fall into any of the given ranges.
     * <p>
     * It does no I/O, it only uses ring arithmetic: rows are assumed to be uniformly distributed over the tokens
     * between the min and the max partition key of each memtable and sstable. Therefore, for each
     * range only the fraction of rows corresponding to the fraction of the token span covered by the range is counted.
     * A range is assumed to match at least one partition in each memtable and each intersecting sstable.
     */
    private long estimateTotalRows(List<DataRange> ranges)
    {
        long rows = 0;
        for (DataRange range : ranges)
        {
            for (Memtable memtable : cfs.getAllMemtables())
                rows += RangeUtil.estimateRowsInRange(memtable, range.keyRange());

            for (SSTableReader sstable : cfs.getLiveSSTables())
                if (RangeUtil.intersects(sstable, range.keyRange()))
                    rows += RangeUtil.estimateRowsInRange(sstable, range.keyRange());
        }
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
    private long estimateMatchingRowCount(Expression predicate, Plan.DataScope scope)
    {
        if (predicate.hasUnindexedEmptyValue())
        {
            // the negation of such a value matches all the keys (see IndexContext#getNonEqIterator)
            if (predicate.getOp().isNonEquality())
                return planFactory.tableMetrics.rows;
            predicate = predicate.withoutUnindexedEmptyBounds();
            if (predicate == null)
                return 0;
        }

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
                       ? estimateMatchingRowCountUsingHistograms(predicate, scope)
                       : estimateMatchingRowCountUsingIndex(predicate, scope);
            default:
                return estimateMatchingRowCountUsingIndex(predicate, scope);
        }
    }

    /**
     * Estimates the number of matching rows by consulting the terms histograms on the indexes.
     * This is faster but the histograms are not available on indexes before V6.
     */
    private long estimateMatchingRowCountUsingHistograms(Expression predicate, Plan.DataScope scope)
    {
        assert indexFeatureSet.hasTermsHistogram();
        var queryView = getQueryView(predicate.context).forScope(scope);

        long rowCount = 0;
        for (Expression range : predicate.searchedRanges())
        {
            for (MemtableIndex index : queryView.memtableIndexes)
                rowCount += estimateOrAssumeAllRows(range, index, index::estimateMatchingRowsCount, index::getRowCount);

            for (SSTableIndex index : queryView.sstableIndexes)
                rowCount += estimateOrAssumeAllRows(range, index, index::estimateMatchingRowsCount, index::getRowCount);
        }

        return rowCount;
    }

    /**
     * Estimates the number of rows of an index matching the predicate with the given estimator, or, if the estimator
     * fails, conservatively assumes that all the rows of the index match. An estimate is only meant for planning the
     * query, so it must never fail the query. A failure is a bug in the estimation: it is logged, and counted in the
     * TotalEstimateFailures table query metric (see {@link QueryContext#addEstimateFailure()}).
     */
    private long estimateOrAssumeAllRows(Expression predicate,
                                         Object index,
                                         ToLongFunction<Expression> estimator,
                                         LongSupplier rowCount)
    {
        try
        {
            return estimator.applyAsLong(predicate);
        }
        catch (RuntimeException | AssertionError e)
        {
            queryContext.addEstimateFailure();
            long allRows = rowCount.getAsLong();
            noSpamLogger.warn("Failed to estimate the number of rows of {} matching {}, assuming all its {} rows match",
                              index, predicate, allRows, e);
            return allRows;
        }
    }

    /**
     * Legacy way of estimating predicate selectivity.
     * Runs the search on the index and returns the size of the iterator.
     * Caches the iterator for future use to avoid doing search twice.
     */
    private long estimateMatchingRowCountUsingIndex(Expression predicate, Plan.DataScope scope)
    {
        Pair<Expression, Plan.DataScope> key = Pair.create(predicate, scope);

        // Reuse the iterator if we already built one, e.g. to detect unrepaired matches
        Collection<KeyRangeIterator> cached = keyIterators.get(key);
        if (!cached.isEmpty())
            return cached.iterator().next().getMaxKeys();

        // For older indexes we don't have histograms, so we need to construct the iterator
        // and ask for the posting list size.
        KeyRangeIterator iterator = buildIterator(predicate, scope);

        // We're not going to consume the iterator here, so memorize it for future uses.
        // It can be used when executing the plan.
        keyIterators.put(key, iterator);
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
            long termMatchingRows = estimateMatchingRowCount(termExpression, Plan.DataScope.ALL);
            selectivity *= (double) termMatchingRows / totalRows;
        }
        return Math.min(1.0, selectivity);
    }
}
