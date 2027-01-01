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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.db.CellSourceIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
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
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.SortedReadCommand;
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
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredSource;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeCollectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.DocBm25Stats;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowWithSource;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Prefetches;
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
import org.apache.cassandra.config.CassandraRelevantProperties;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public class QueryController implements Plan.Executor, Plan.CostEstimator
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. " +
                                                             StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE;
    public static final String INDEX_VERSION_DOES_NOT_SUPPORT_BM25 = "%s does not support BM25 scoring in SAI on-disk " +
                                                                     "format versions older than " + Version.BM25_EARLIEST +
                                                                     ". Select version " + Version.BM25_EARLIEST + " or " +
                                                                     "later, flush the table and run nodetool " +
                                                                     "upgradesstables -a.";
    public static final String ORDERING_NEEDS_ROW_AWARE_INDEXES = "Ordering by %s needs SAI indexes that map terms " +
                                                                  "to rows, but the table, or a memtable or sstable " +
                                                                  "index of an index the query uses, has the " +
                                                                  "partition-aware version aa. Select SAI version " +
                                                                  "%s or later, flush the table and run nodetool " +
                                                                  "upgradesstables -a.";
    private static final int MAX_VIEWS_TAKEN = 5;
    private static final int MAX_VIEWS_RENEWED = 3;
    private static final Logger logger = LoggerFactory.getLogger(QueryController.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** The heap a filter-then-sort holds per key with short values and a few overlapping indexes. */
    private static final int FILTER_THEN_SORT_BYTES_PER_KEY = 1024;

    /** The share of the heap, as a divisor, that the keys of concurrent filter-then-sort reads may take by default. */
    private static final int FILTER_THEN_SORT_HEAP_SHARE = 8;

    /**
     * The least keys, and the multiple of its expected keys, a planned sort-then-filter reads before it falls back.
     * 1024 amortizes the fixed cost of opening the fallback plan on small scans, and 8x absorbs normal selectivity
     * estimate noise before switching.
     */
    private static final long MIN_SORT_THEN_FILTER_KEYS = 1024;
    private static final double SORT_THEN_FILTER_KEYS_FACTOR = 8;

    private final ColumnFamilyStore cfs;
    private final ReadCommand command;
    private final Orderer orderer;
    /** The columns of the command, and those that only a custom expression or the order beside it needs. */
    private final ColumnFilter readColumns;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    private final IndexFeatureSet indexFeatureSet;
    private final List<DataRange> ranges;
    private final AbstractBounds<PartitionPosition> mergeRange;
    @Nullable
    private final QueryView.KeyInFilters keyInFilters;

    private final PrimaryKey.Factory keyFactory;
    private final PrimaryKey firstPrimaryKey;
    private final ClusteringIndexFilter pagingFilter;

    private final NavigableSet<Clustering<?>> nextClusterings;

    final Plan.Factory planFactory;

    /** Per-query SAI optimizer settings; falls back to global {@link CassandraRelevantProperties} values when not overridden. */
    private final OptimizerOptions optimizerOptions;

    /**
     * The {@code WHERE} clause keys plan, before the sort node is attached. Used for post-optimization hybrid
     * sort-order override.
     * <p>
     * In conjunctive BM25 queries it will be the intersection of the CQL {@code WHERE} clause with {@code ANALYZER_MATCHES}
     * filters representing the filtering effect of BM25, as done by {@link #intersectWhereClauseWithBM25Terms}.
     */
    private Plan.KeysIteration whereKeysPlan;

    /** The segments whose terms distributions the plan can need and hasn't asked for yet. */
    private final Queue<Segment> unaskedSegments = new ArrayDeque<>();

    private List<Expression> exclusions = List.of();

    /**
     * The plan built by {@link #buildPlan()} before and after optimization. The optimized plan is updated if a
     * filter-then-sort switches to sort-then-filter, or a sort-then-filter falls back to filter-then-sort, as it is
     * executed.
     */
    private Plan.RowsIteration originalPlan;
    private Plan.RowsIteration optimizedPlan;

    /** The filter-then-sort that {@link #fallBackToFilterThenSort()} replaces the optimized plan with. */
    private Plan.RowsIteration fallbackPlan;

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
    private final Multimap<Pair<IndexContext, Pair<Expression, Plan.DataScope>>, KeyRangeIterator> keyIterators = ArrayListMultimap.create();

    // how many memtables and sstables the search of each estimated predicate merges
    private final Map<Pair<IndexContext, Pair<Expression, Plan.DataScope>>, Integer> mergedKeySources = new HashMap<>();

    private final Map<IndexContext, QueryView> queryViews = new HashMap<>();
    /** Views that {@link #renewRankingViews()} replaced. Iterators of the query can still read from them. */
    private final List<QueryView> replacedViews = new ArrayList<>();
    private boolean queryViewsClosed;
    private int rankingViewsRenewed;
    @Nullable
    private OrderedSSTables cachedV10OrderSSTables;
    @Nullable
    private OrderedSSTables cachedV10Bm25SSTables;
    @Nullable
    private Boolean cachedCompleteOrderIndex;
    private double cachedBm25Selectivity = -1.0;

    private final boolean coversFullRing;
    private final boolean scaleByRange;
    @Nullable
    private final List<Range<Token>> normalizedTokenRanges;
    private final double memtableRangeFraction;
    private double queryRangeFraction = 1.0;
    @Nullable
    private Map<SSTableReader, Double> sstableRangeFractions;

    @Nullable
    private KeyFilter keyFilter;
    @Nullable
    private ReadExecutionController executionController;

    // Whether MultiColumnBM25Executor scores the rows, null before the first use
    @Nullable
    private Boolean usesMultiColumnBM25Executor;

    void setExecutionController(ReadExecutionController executionController)
    {
        this.executionController = executionController;
    }

    /** The answers of {@link #isInRanges} for a query of several ranges, which asks again for each expression. */
    private final Map<SSTableReader, Boolean> sstablesInRanges = new IdentityHashMap<>();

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
        this.readColumns = columnsToRead(cfs, command, orderer);
        this.queryContext = queryContext;
        this.tableQueryMetrics = tableQueryMetrics;
        this.indexFeatureSet = indexFeatureSet;
        // A scored ordering reads the scored rows, which partition-aware keys can't identify within a partition.
        if (orderer != null && (orderer.isANN() || orderer.isBM25()) && !indexFeatureSet.isRowAware() && cfs.metadata().hasClustering())
        {
            Version required = orderer.isBM25()
                               ? Orderer.minimumBM25Version(orderer.bm25Options, orderer.isMultiColumnBM25())
                               : Version.JVECTOR_EARLIEST;
            throw new FeatureNeedsIndexRebuildException(String.format(ORDERING_NEEDS_ROW_AWARE_INDEXES, orderer.getIndexName(), required));
        }
        this.ranges = dataRanges(command);
        this.mergeRange = merge(ranges);
        this.keyInFilters = QueryView.Builder.isSingleKey(mergeRange) ? new QueryView.KeyInFilters((DecoratedKey) mergeRange.left) : null;

        this.keyFactory = PrimaryKey.factory(cfs.metadata().comparator, indexFeatureSet);
        DataRange firstRange = ranges.get(0);
        if (firstRange instanceof DataRange.Paging && mergeRange.inclusiveLeft() && mergeRange.left instanceof DecoratedKey)
        {
            DecoratedKey startKey = (DecoratedKey) mergeRange.left;
            Clustering<?> lastReturned = ((DataRange.Paging) firstRange).getLastReturned();
            this.pagingFilter = firstRange.clusteringIndexFilter(startKey);
            // The seek is inclusive. The paging filter decides whether to return the boundary row.
            // Static index iterators round the seek down to the static row of the partition.
            this.firstPrimaryKey = indexFeatureSet.isRowAware() && metadata().hasClustering() && !command.isReversed() && !lastReturned.isEmpty()
                                   ? keyFactory.create(startKey, lastReturned)
                                   : keyFactory.createTokenOnly(startKey.getToken());
        }
        else
        {
            this.pagingFilter = null;
            this.firstPrimaryKey = keyFactory.createTokenOnly(mergeRange.left.getToken());
        }
        this.nextClusterings = new InsertionOrderedNavigableSet<>(cfs.metadata().comparator);
        boolean isSingleKey = QueryView.Builder.isSingleKey(mergeRange);
        boolean fullRing = ranges.size() == 1 && RangeUtil.coversFullRing(mergeRange);
        boolean hasFormatJABm25 = !fullRing && !isSingleKey && hasFormatJABm25SSTables(orderer);
        List<Range<Token>> normalized = null;
        if (!fullRing && !isSingleKey && (ranges.size() > 1 || hasFormatJABm25))
        {
            List<Range<Token>> rawTokenRanges = new ArrayList<>(ranges.size());
            for (DataRange range : ranges)
            {
                AbstractBounds<PartitionPosition> bounds = range.keyRange();
                if (RangeUtil.coversFullRing(bounds)
                    || (bounds instanceof Range && bounds.left.compareTo(bounds.right) == 0))
                {
                    fullRing = true;
                    break;
                }
                Token leftToken = bounds.left.getToken();
                Token rightToken = bounds.right.getToken();
                if (leftToken.equals(rightToken))
                    rawTokenRanges.add(new Range<>(leftToken, leftToken.nextValidToken()));
                else
                    rawTokenRanges.add(new Range<>(leftToken, rightToken));
            }
            if (!fullRing && !rawTokenRanges.isEmpty())
            {
                normalized = Range.normalize(rawTokenRanges);
                if (normalized.size() == 1
                    && normalized.get(0).left.isMinimum()
                    && normalized.get(0).right.isMinimum())
                {
                    fullRing = true;
                    normalized = null;
                }
            }
        }
        this.coversFullRing = fullRing;
        this.scaleByRange = !fullRing && hasFormatJABm25;
        this.normalizedTokenRanges = this.scaleByRange ? normalized : null;
        if (this.scaleByRange)
        {
            double ringFraction = RangeUtil.getRingFraction(ranges);
            this.memtableRangeFraction = ringFraction <= 0.0 ? 1.0 : Math.min(1.0, ringFraction);
            this.sstableRangeFractions = new IdentityHashMap<>();
        }
        else
        {
            this.memtableRangeFraction = 1.0;
            this.sstableRangeFractions = null;
        }
        Plan.TableMetrics tableMetrics = computeTableMetrics();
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
     * @return whether the given SSTable index holds data in the key ranges of the query, as the query view of its column
     * would include it
     */
    boolean indexInRange(SSTableIndex index)
    {
        return QueryView.Builder.indexInRange(index, mergeRange, keyInFilters) && isInRanges(index.getSSTable());
    }

    /**
     * @return whether an SSTable can have rows of a token range that this node is asked for, by its first and last token
     */
    private boolean isInRanges(SSTableReader sstable)
    {
        return ranges.size() == 1 ? intersectsRanges(sstable) : sstablesInRanges.computeIfAbsent(sstable, this::intersectsRanges);
    }

    private boolean intersectsRanges(SSTableReader sstable)
    {
        Token first = sstable.first.getToken();
        Token last = sstable.last.getToken();
        ReplicatedRanges replicatedRanges = command.replicatedRanges();
        if (replicatedRanges != null && !replicatedRanges.intersects(first, last))
            return false;

        Token.KeyBound minKeyBound = first.minKeyBound();
        Token.KeyBound maxKeyBound = last.maxKeyBound();
        for (DataRange range : ranges)
        {
            if (RangeUtil.intersects(minKeyBound, maxKeyBound, range.keyRange()))
                return true;
        }
        return false;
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
        if (expression.operator().isContainsElement())
            return expression.operator().isContainsKeyElement() ? IndexTarget.Type.KEYS : IndexTarget.Type.VALUES;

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
                    case ANALYZER_MATCHES:
                        indexTargetType = IndexTarget.Type.KEYS_AND_VALUES;
                        break;
                    case IS_NULL:
                    case IS_NOT:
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
                                                                                 readColumns,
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

        return partition.queryMemtableAndDisk(cfs, view, rowTransformer, executionController);
    }

    public SinglePartitionReadCommand getPartitionReadCommand(PrimaryKey key, ReadExecutionController executionController)
    {
        if (key == null)
            throw new IllegalArgumentException("non-null key required");

        return SinglePartitionReadCommand.create(cfs.metadata(),
                                                 command.nowInSec(),
                                                 readColumns,
                                                 RowFilter.none(),
                                                 DataLimits.NONE,
                                                 key.partitionKey(),
                                                 makeFilter(key));
    }

    private void updateIndexMetricsQueriesCount(Plan plan, @Nullable Plan countedPlan)
    {
        HashSet<IndexContext> queriedIndexesContexts = new HashSet<>();
        plan.visitIndexesRecursive(queriedIndexesContexts::add);
        if (countedPlan != null)
            countedPlan.visitIndexesRecursive(queriedIndexesContexts::remove);
        queriedIndexesContexts.forEach(indexContext ->
                                       indexContext.getIndexMetrics()
                                                   .ifPresent(m -> m.queriesCount.inc()));
    }

    Plan buildPlan()
    {
        // of an attempt that found a dropped index
        closeKeyFilter();

        if (orderer != null && orderer.isBM25())
            validateBM25Support();

        Plan.KeysIteration keysIterationPlan = buildKeysIterationPlan();
        Plan.RowsIteration rowsIteration = planFactory.fetch(keysIterationPlan);

        rowsIteration = planFactory.recheckFilter(command.rowFilter().withoutOrderingExpressions(), rowsIteration);
        rowsIteration = planFactory.limit(rowsIteration, command.rowLimit());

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
        {
            plan = origPlan.optimize();

            // Removing the leaves one by one can stop at a filter-then-sort plan whose leaves each cost more on their own
            // than together, so compare it with sort-then-filter as well. Not for named partitions, because the ordered
            // scan reads the whole index, and the plan is costed as if they had all the rows of their sstables,
            // and not when an incomplete literal ordering index could omit oversized values that cell reads would find.
            if (canFallBackToFilterThenSort()
                && hasCompleteLiteralIndex(orderer.context)
                && !(command instanceof SinglePartitionReadCommand)
                && !(command instanceof SortedReadCommand && ranges.get(0).isSinglePartition()))
            {
                Plan.RowsIteration sortThenFilter = origPlan.withSortThenFilter();
                if (sortThenFilter != null && sortThenFilter.fullCost() < plan.fullCost() && fallbackOf(sortThenFilter) != null)
                    plan = sortThenFilter;
            }
        }

        plan = plan.limitIntersectedClauses(optimizerOptions.intersectionClauseLimit());
        if (optimizerOptions.queryOptimizationLevel() > 0)
            plan = plan.preferCheaperFormatJABm25Scan().replaceOverCapKeysSort();

        // Apply the hybrid sort-order override AFTER optimization, so the optimizer cannot undo it.
        // (The optimizer replaces any KeysSort back to a ScoredIndexScan for non-selective WHERE clauses.)
        plan = applyHybridSortOrderOverrideToRows(plan);
        if (orderer != null)
        {
            hasCompleteOrderIndex(orderer);
            v10FilteredOrderSSTables(orderer);
            v10Bm25SSTables(orderer);
            if (orderer.isBM25())
                estimateBM25Selectivity(orderer);
        }
        queryContext.recordQueryPlan(origPlan, plan);
        originalPlan = origPlan;
        optimizedPlan = plan;
        updateIndexMetricsQueriesCount(plan, null);

        if (logger.isTraceEnabled())
            logger.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.REDACT));

        if (Tracing.isTracing())
        {
            if (optimizerOptions != OptimizerOptions.NONE)
                Tracing.trace("Per-query SAI options: opt_level={}, intersection_clause_limit={}, use_term_statistics={}, hybrid_sort_order={}",
                              optimizerOptions.queryOptimizationLevel(),
                              optimizerOptions.intersectionClauseLimit(),
                              usesTermStatistics(),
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
     * @param candidates in the order of the query, {@code null} after the last one
     * @return those that pass the key filter of the plan, unless they come from it already
     */
    FilteredCandidates filteredCandidates(IntFunction<PrimaryKeyWithSortKey> candidates, int limit)
    {
        boolean isTested = optimizedPlan.firstNodeOfType(Plan.KeyFilterScan.class) == null;
        return new FilteredCandidates(candidates, isTested ? keyFilter : null, planFactory.tableMetrics.rows, limit);
    }

    /**
     * Returns the plan being executed: the plan built by {@link #buildPlan()} or, after the execution switched to
     * sort-then-filter, that plan with its {@link Plan.KeysSort} node replaced by the ordered scan, or the other way
     * round after it fell back to filter-then-sort.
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

        boolean isStrict = usesStrictFiltering();
        try
        {
            List<Expression> equalities = new ArrayList<>();
            addEqualities(tree, isStrict, equalities);
            lookUpAhead(equalities, Plan.DataScope.ALL, true);

            // If the intersections can't be evaluated strictly, find out whether any of the indexed expressions has
            // matches in unrepaired data before building the plan, as the post-filtering depends on it, and the plan
            // optimizer might not use the index scans that would tell us.
            if (!isStrict)
            {
                askForTermsDistributions(tree);
                detectUnrepairedMatches(tree, true);
            }

            exclusions = candidateExclusions(tree);
            whereKeysPlan = maybeBuildSinglePrefixlessAutomatonPlan(tree);
            if (whereKeysPlan == null)
            {
                if (isStrict)
                    askForTermsDistributions(tree);
                whereKeysPlan = tree.plan(this);
            }
        }
        finally
        {
            queryContext.termsAhead().clear();
        }

        // Because the orderer has a specific queue view
        Plan.KeysIteration keysIterationPlan = whereKeysPlan;
        if (orderer != null)
        {
            if (orderer.isBM25() && !orderer.usesMultiColumnBM25Engine() && !orderer.isDisjunctiveBM25())
                whereKeysPlan = intersectWhereClauseWithBM25Terms(whereKeysPlan);
            keysIterationPlan = planFactory.sort(whereKeysPlan, orderer);
        }

        // This would mean we have no WHERE nor ANN clauses at all; this can happen in case an index was dropped after the
        // query was initiated
        if (keysIterationPlan == planFactory.everything)
            throw invalidRequest(INDEX_MAY_HAVE_BEEN_DROPPED);

        return keysIterationPlan;
    }

    private void addEqualities(Operation.Node node, boolean isStrict, List<Expression> equalities)
    {
        // the plan doesn't search the indexes of a disjunction that doesn't use them, but #detectUnrepairedMatches does
        if (isStrict && node instanceof Operation.OrNode && !node.usesIndexes(this))
            return;

        if (node.expressionMap != null)
        {
            for (Expression expression : node.expressionMap.values())
            {
                if (isIndexScanned(expression))
                    addEquality(expression, equalities);
            }
        }
        for (Operation.Node child : node.children())
            addEqualities(child, isStrict, equalities);
    }

    private static void addEquality(Expression expression, List<Expression> equalities)
    {
        if (V10LiteralIndexSearcher.isBatchablePointExpression(expression) && !expression.hasUnindexedEmptyValue())
            equalities.add(expression);
    }

    /**
     * Announces the look-ups of the given equalities in the segments of the key range, for the estimates or for the
     * search, so that they wait for the storage together and not one after another.
     */
    private void lookUpAhead(List<Expression> equalities, Plan.DataScope scope, boolean forEstimates)
    {
        boolean onlyRare = forEstimates && usesTermsHistograms();
        for (int from = 0, to; from < equalities.size(); from = to)
        {
            IndexContext context = equalities.get(from).context;
            to = from + 1;
            while (to < equalities.size() && equalities.get(to).context == context)
                to++;
            List<Expression> ofIndex = equalities.subList(from, to);
            for (SSTableIndex index : getQueryView(context).forScope(scope).sstableIndexes)
            {
                // the rows of the other segments are read after those of the first one, if at all
                boolean withPostings = !onlyRare;
                for (Segment segment : index.getSegments())
                {
                    if (!segment.intersects(mergeRange))
                        continue;
                    boolean isFirst = withPostings;
                    withPostings = false;
                    queryContext.termsAhead().add(() -> {
                        if (onlyRare)
                            beforeSegmentEstimate();
                        segment.addLookUps(ofIndex, onlyRare, isFirst, queryContext);
                    });
                }
            }
        }
    }

    /**
     * Asks for the terms distributions of all the segments that the plan can need, so that the estimates wait for
     * the storage once and not once for each segment.
     */
    private void askForTermsDistributions(Operation.Node tree)
    {
        unaskedSegments.clear();
        if (!usesTermsHistograms())
            return;

        Set<IndexContext> contexts = new LinkedHashSet<>();
        addScannedIndexes(tree, contexts);
        if (orderer != null && orderer.isBM25())
            contexts.addAll(orderer.isMultiColumnBM25() ? orderer.bm25Contexts() : List.of(orderer.context));

        askForTermsDistributions(contexts);
    }

    private void askForTermsDistributions(Collection<IndexContext> contexts)
    {
        for (IndexContext context : contexts)
        {
            for (SSTableIndex index : getQueryView(context).sstableIndexes)
                unaskedSegments.addAll(index.getSegments());
        }
        askForMoreTermsDistributions();
    }

    /**
     * Asks for as many as the query may load at once. An error is left to the estimate that needs the file.
     */
    private void askForMoreTermsDistributions()
    {
        if (unaskedSegments.isEmpty())
            return;
        Prefetches prefetches = queryContext.prefetches();
        while (!unaskedSegments.isEmpty())
        {
            try
            {
                if (!unaskedSegments.peek().askForTermsDistribution(prefetches))
                    break;
            }
            catch (RuntimeException | FSReadError e)
            {
                logger.debug("Failed to ask for the terms distribution of {}", unaskedSegments.peek(), e);
            }
            unaskedSegments.remove();
        }
        prefetches.start();
    }

    private void beforeSegmentEstimate()
    {
        queryContext.checkpoint();
        askForMoreTermsDistributions();
    }

    private void addScannedIndexes(Operation.Node node, Set<IndexContext> contexts)
    {
        if (node.expressionMap != null)
        {
            for (Expression expression : node.expressionMap.values())
            {
                if (isIndexScanned(expression))
                    contexts.add(expression.context);
            }
        }
        for (Operation.Node child : node.children())
            addScannedIndexes(child, contexts);
    }

    /**
     * Skips selectivity estimation on a strict, unordered query whose only scannable leaf is a prefixless automaton,
     * since there is no alternative index scan or ordering to compare against.
     */
    @Nullable
    private Plan.KeysIteration maybeBuildSinglePrefixlessAutomatonPlan(Operation.Node tree)
    {
        if (orderer != null || !usesStrictFiltering() || !exclusions.isEmpty() || !(tree instanceof Operation.AndNode))
            return null;
        for (Operation.Node child : tree.children())
        {
            if (child.canFilter())
                return null;
        }
        if (tree.expressionMap == null || tree.expressionMap.isEmpty())
            return null;
        List<Expression> scannable = scannableExpressions(tree.expressionMap.values());
        if (scannable.size() != 1)
            return null;
        Expression expr = scannable.get(0);
        if (!isPrefixlessAutomaton(expr))
            return null;
        return planFactory.indexScan(expr, planFactory.tableMetrics.rows, Plan.DataScope.ALL);
    }

    private static boolean isPrefixlessAutomaton(Expression predicate)
    {
        if (predicate.getOp() != Expression.Op.AUTOMATON)
            return false;
        Operator patternOp = predicate.getPatternOperator();
        if (patternOp == Operator.LIKE_CONTAINS || patternOp == Operator.LIKE_SUFFIX)
            return true;
        return predicate.getAutomatonCommonPrefix().length == 0;
    }

    /**
     * With a sibling scan, subtract exact matches from its keys instead of enumerating the complement.
     * The filter tree still checks each surviving row after reconciliation.
     */
    private List<Expression> candidateExclusions(Operation.Node tree)
    {
        if (orderer != null || !usesStrictFiltering() || !(tree instanceof Operation.AndNode)
            || tree.expressionMap.size() < 2 || !indexFeatureSet.isRowAware() || command.rowFilter().hasPartitionLevelExpression())
            return List.of();

        List<Expression> excluded = new ArrayList<>();
        boolean hasSibling = false;
        for (Expression expression : scannableExpressions(tree.expressionMap.values()))
        {
            if (expression.getOp() == Expression.Op.IS_NULL || expression.getOp() == Expression.Op.NOT_MATCH)
                excluded.add(expression);
            else
                hasSibling = true;
        }
        if (!hasSibling || excluded.isEmpty())
            return List.of();

        tree.expressionMap.values().removeAll(excluded);
        return excluded;
    }

    private static boolean hasMemtableData(QueryView view)
    {
        for (MemtableIndex index : view.memtableIndexes)
            if (!index.getMemtable().isClean())
                return true;
        return false;
    }

    private KeyRangeIterator subtractExclusions(KeyRangeIterator candidates)
    {
        try
        {
            for (Expression expression : exclusions)
            {
                if (!expression.canSubtractMatches())
                    continue;
                QueryView view = getQueryView(expression.context);
                if (view.sstableIndexes.size() != 1 || hasMemtableData(view))
                    continue;
                SSTableIndex index = view.sstableIndexes.iterator().next();
                queryContext.checkpoint();
                queryContext.addSstablesHit(1);
                candidates = index.subtractMatches(candidates, expression, mergeRange, queryContext, true);
            }
            return candidates;
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(candidates);
            throw Throwables.cleaned(t);
        }
    }

    /**
     * Conjunctive BM25 ordering only returns rows containing all the query terms.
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

        boolean skipLessSelectiveTerms = optimizerOptions.queryOptimizationLevel() > 0 && isFormatJABm25Only();
        double sourceExpectedKeys = skipLessSelectiveTerms ? source.expectedKeys() : Double.POSITIVE_INFINITY;
        if (skipLessSelectiveTerms)
        {
            int maxKeys = maxFilterThenSortKeys();
            if (maxKeys > 0 && maxKeys != Integer.MAX_VALUE && sourceExpectedKeys > maxKeys)
                skipLessSelectiveTerms = false;
        }

        List<Plan.KeysIteration> termScans = new ArrayList<>();
        for (ByteBuffer term : orderer.getQueryTerms())
        {
            Expression expression = new Expression(orderer.context).add(Operator.ANALYZER_MATCHES, term);
            if (existing.contains(expression))
                continue;
            long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(expression, Plan.DataScope.ALL), planFactory.tableMetrics.rows);
            // Format JA BM25 already intersects query terms with the candidate bitset per segment,
            // so cross-SSTable intersections with less selective terms only add skip overhead.
            if (skipLessSelectiveTerms && expectedMatchingRowCount > 0L && expectedMatchingRowCount >= sourceExpectedKeys)
                continue;
            termScans.add(planFactory.indexScan(expression, expectedMatchingRowCount));
        }

        return termScans.isEmpty() ? source : planFactory.intersection(source, termScans);
    }

    private boolean isFormatJABm25Only()
    {
        int rowLimit = command.rowLimit();
        if (orderer == null
            || !orderer.isBM25()
            || orderer.usesMultiColumnBM25Engine()
            || QueryView.Builder.isSingleKey(mergeRange)
            || rowLimit <= 0
            || rowLimit == Integer.MAX_VALUE)
            return false;
        QueryView view = getOrderingQueryView(orderer);
        if (hasMemtableData(view) || view.sstableIndexes.isEmpty())
            return false;
        Plan.CostEstimator.OrderedSSTables tables = v10Bm25SSTables(orderer);
        return tables.total > 0 && tables.v10Filtered == tables.total;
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

        // A vector in the partition key of a table with clustering columns that has static columns, or had them when an
        // sstable was written, is indexed under the key of the partition's static row, the keys of its rows, or both (an
        // index flushed by an earlier release has one or the other), so sorting the keys of the predicate can miss the
        // partition. The ordered scan finds any of its keys, and each gives the partition, but a selective predicate can
        // make it read many more partitions.
        boolean forceSortThenFilter = orderer.context.getDefinition().isPartitionKey()
                                      && cfs.metadata().hasClustering()
                                      && (cfs.metadata().hasStaticColumns() || cfs.metadata().hasDroppedStaticColumns());
        OptimizerOptions.HybridSortOrder hybridSortOrder = forceSortThenFilter
                                                           ? OptimizerOptions.HybridSortOrder.SORT_THEN_FILTER
                                                           : optimizerOptions.hybridSortOrder();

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
                Tracing.logAndTrace(logger, forceSortThenFilter
                                            ? "ordering by a vector in the partition key of a table with current or dropped static columns: forcing sort-then-filter, replacing filter-then-sort plan"
                                            : "sai_hybrid_sort_order=sort_then_filter: forcing sort-then-filter, replacing filter-then-sort plan");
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
     * @return the new plan, or null if the given plan has no ordered scan
     */
    @Nullable
    private Plan.RowsIteration withFilterThenSort(Plan.RowsIteration plan)
    {
        Plan.KeysIteration whereKeys = whereKeysPlan.limitIntersectedClauses(optimizerOptions.intersectionClauseLimit());
        for (Plan.Leaf leaf : plan.nodesOfType(Plan.Leaf.class))
        {
            if (isOrderedScan(leaf))
                return (Plan.RowsIteration) plan.replaceNode(leaf.id, planFactory.sortForced(whereKeys, orderer));
        }
        return null;
    }

    private boolean canFallBackToFilterThenSort()
    {
        return CassandraRelevantProperties.SAI_SORT_THEN_FILTER_FALLBACK.getBoolean()
               && orderer != null
               && !orderer.isANN()
               && !orderer.isBM25();
    }

    /**
     * Whether a literal index contains every non-null value of its column, so index postings will not miss rows whose
     * values were omitted (for example oversized literal terms or unindexed empty values).
     */
    private boolean hasCompleteLiteralIndex(IndexContext context)
    {
        if (!context.isLiteral())
            return true;
        if (TypeUtil.skipsEmptyValue(context.getValidator()))
            return false;

        QueryView view = orderer != null && context.equals(orderer.context)
                         ? getOrderingQueryView()
                         : getQueryView(context);
        for (MemtableIndex index : view.memtableIndexes)
        {
            if (index instanceof TrieMemtableIndex)
            {
                TrieMemtableIndex trie = (TrieMemtableIndex) index;
                if (trie.hasSkippedTerms() || trie.hasUnindexedValues() || trie.hasTruncatedTerms())
                    return false;
            }
            else if (index instanceof CompactTextMemtableIndex)
            {
                CompactTextMemtableIndex compact = (CompactTextMemtableIndex) index;
                if (compact.hasSkippedTerms() || compact.hasFailedWrite())
                    return false;
            }
            else
            {
                return false;
            }
        }
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (index.isEmpty())
                return false;
            if (!index.getVersion().onOrAfter(Version.ED))
                return false;
            List<Segment> segments = index.getSegments();
            if (segments.isEmpty())
                return false;
            for (Segment segment : segments)
            {
                if (!V10LiteralIndexSearcher.hasCompletePostings(context, segment.metadata))
                    return false;
                IndexSearcher searcher = segment.getIndexSearcher();
                if (searcher instanceof V10LiteralIndexSearcher && !((V10LiteralIndexSearcher) searcher).hasCompletePostings())
                    return false;
            }
        }
        return true;
    }

    /**
     * Whether a literal index is known to have omitted or prefix-truncated rows (oversized/unindexed/truncated
     * memtable terms, failed writes, unindexed empty values, or post-ED SSTable segments whose postings are
     * incomplete or prefix-truncated). Unlike {@link #hasCompleteLiteralIndex(IndexContext)}, legacy pre-ED
     * SSTables without term-count metadata and empty indexes are not treated as incomplete so automatic leaf
     * removal preserves ordered text scans there.
     */
    private boolean hasKnownIncompleteLiteralIndex(IndexContext context)
    {
        if (!context.isLiteral())
            return false;
        if (TypeUtil.skipsEmptyValue(context.getValidator()))
            return true;

        QueryView view = orderer != null && context.equals(orderer.context)
                         ? getOrderingQueryView()
                         : getQueryView(context);
        for (MemtableIndex index : view.memtableIndexes)
        {
            if (index instanceof TrieMemtableIndex)
            {
                TrieMemtableIndex trie = (TrieMemtableIndex) index;
                if (trie.hasSkippedTerms() || trie.hasUnindexedValues() || trie.hasTruncatedTerms())
                    return true;
            }
            else if (index instanceof CompactTextMemtableIndex)
            {
                CompactTextMemtableIndex compact = (CompactTextMemtableIndex) index;
                if (compact.hasSkippedTerms() || compact.hasFailedWrite())
                    return true;
            }
        }
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (!index.getVersion().onOrAfter(Version.ED) || index.isEmpty())
                continue;
            List<Segment> segments = index.getSegments();
            for (int i = 0; i < segments.size(); i++)
            {
                Segment segment = segments.get(i);
                if (!V10LiteralIndexSearcher.hasCompletePostings(context, segment.metadata))
                    return true;
                IndexSearcher searcher = segment.getIndexSearcher();
                if (searcher instanceof V10LiteralIndexSearcher && !((V10LiteralIndexSearcher) searcher).hasCompletePostings())
                    return true;
            }
        }
        return false;
    }

    private boolean hasCompleteWhereIndexes(Plan.KeysSort keysSort)
    {
        List<IndexContext> contexts = new ArrayList<>();
        keysSort.visitSourceIndexes(contexts::add);
        for (int i = 0; i < contexts.size(); i++)
        {
            if (!hasCompleteLiteralIndex(contexts.get(i)))
                return false;
        }
        return true;
    }

    /**
     * Returns how many keys in the queried ranges the planned sort-then-filter may read the rows of before the query
     * falls back to filter-then-sort: the keys that cost as much as the filter-then-sort, but at least
     * {@link #MIN_SORT_THEN_FILTER_KEYS} and {@link #SORT_THEN_FILTER_KEYS_FACTOR} times the keys the plan expects to
     * read.
     * <p>
     * There is no limit if the query can't fall back.
     */
    long sortThenFilterKeyBudget()
    {
        if (!canFallBackToFilterThenSort() || !originalPlan.isSearchThenOrderHybrid())
            return Long.MAX_VALUE;

        fallbackPlan = fallbackOf(optimizedPlan);
        if (fallbackPlan == null)
            return Long.MAX_VALUE;

        Plan.Fetch fetch = optimizedPlan.firstNodeOfType(Plan.Fetch.class);
        // a plan that expects no rows has no cost per row
        double keys = fetch.costPerRow() > 0
                      ? max(SORT_THEN_FILTER_KEYS_FACTOR * fetch.expectedRows(), fallbackPlan.fullCost() / fetch.costPerRow())
                      : 0;
        return max(MIN_SORT_THEN_FILTER_KEYS, (long) Math.ceil(keys));
    }

    /**
     * Returns the filter-then-sort that the given sort-then-filter can fall back to, or null if it can't: for an
     * ordered scan that the query options or an index hint ask for, for indexes whose keys can stand for whole
     * partitions, which filter-then-sort can't sort, when a literal WHERE index is incomplete and could omit oversized
     * or unindexed values that live cell evaluation matched, or if the filter-then-sort is expected to have too many
     * keys, because it would switch back to the ordered scan.
     */
    @Nullable
    private Plan.RowsIteration fallbackOf(Plan.RowsIteration sortThenFilter)
    {
        if (optimizerOptions.hybridSortOrder() != OptimizerOptions.HybridSortOrder.AUTO
            || planFactory.hints.includes(orderer.getIndexName()))
            return null;

        Plan.RowsIteration fallback = withFilterThenSort(sortThenFilter);
        if (fallback == null || hasPartitionKeys(fallback))
            return null;

        Plan.KeysSort keysSort = fallback.firstNodeOfType(Plan.KeysSort.class);
        if (!hasCompleteWhereIndexes(keysSort))
            return null;

        int maxKeys = maxFilterThenSortKeysInRange();
        return maxKeys > 0 && keysSort.sourceExpectedKeys() > maxKeys ? null : fallback;
    }

    /**
     * Whether an index of the plan can have keys without a clustering in a table with clustering columns: any
     * partition-aware index, indexes that cover static rows, and regular-column full primary-key-map scans when
     * the table has dropped static columns.
     */
    private boolean hasPartitionKeys(Plan plan)
    {
        if (!metadata().hasClustering())
            return false;
        if (!indexFeatureSet.isRowAware())
            return true;
        boolean hasDroppedStatic = metadata().hasDroppedStaticColumns();
        if (!metadata().hasStaticColumns() && !hasDroppedStatic)
            return false;

        Orderer ordering = plan.ordering();
        if (ordering != null && (ordering.context.getDefinition().isStatic() || ordering.context.getDefinition().isPartitionKey()))
            return true;

        if (hasDroppedStatic && hasFullPrimaryKeyMapScan(plan))
            return true;

        List<IndexContext> contexts = new ArrayList<>();
        plan.visitIndexesRecursive(contexts::add);
        for (IndexContext context : contexts)
        {
            if (context.getDefinition().isStatic() || context.getDefinition().isPartitionKey())
                return true;
        }
        return false;
    }

    private static boolean hasFullPrimaryKeyMapScan(Plan plan)
    {
        for (Plan.IndexScan scan : plan.nodesOfType(Plan.IndexScan.class))
        {
            if (scan.predicate == null)
                continue;
            Expression.Op op = scan.predicate.getOp();
            if (op.isNullPredicate() || op == Expression.Op.NOT_MATCH || op.isNonEquality())
                return true;
        }
        return false;
    }

    /**
     * Replaces the plan being executed with the filter-then-sort that {@link #sortThenFilterKeyBudget()} compared it
     * with, and returns the iterator of the new plan.
     */
    Iterator<? extends PrimaryKey> fallBackToFilterThenSort()
    {
        updateIndexMetricsQueriesCount(fallbackPlan, optimizedPlan);
        optimizedPlan = fallbackPlan;
        // estimated while the query views are open, as in #switchToSortThenFilter
        optimizedPlan.fullCost();
        queryContext.recordQueryPlan(originalPlan, optimizedPlan);
        return buildIterator(optimizedPlan);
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
            lookUpAhead(keysIteration);
            Iterator<? extends PrimaryKey> keys = keysIteration.execute(this);
            return exclusions.isEmpty() ? keys : subtractExclusions((KeyRangeIterator) keys);
        }
        finally
        {
            // Because we optimize the plan, it is possible that there exist iterators that we
            // constructed but which weren't used by the final plan.
            // Let's close them here, so they don't hold the resources.
            closeUnusedIterators();
            queryContext.termsAhead().clear();
        }
    }

    private void lookUpAhead(Plan.KeysIteration plan)
    {
        Plan.DataScope scope = null;
        List<Expression> equalities = new ArrayList<>();
        for (Plan.IndexScan scan : plan.nodesOfType(Plan.IndexScan.class))
        {
            if (scan.predicate == null || scan.ordering != null || hasCachedKeyIterator(scan.predicate, scan.scope))
                continue;
            if (scan.scope != scope)
            {
                if (scope != null)
                    lookUpAhead(equalities, scope, false);
                equalities = new ArrayList<>();
                scope = scan.scope;
            }
            addEquality(scan.predicate, equalities);
        }
        if (scope != null)
            lookUpAhead(equalities, scope, false);
    }

    /**
     * Creates an iterator over keys of rows that match the given WHERE predicate within the given subset of the
     * indexed data.
     * Does not cache the iterator!
     */
    KeyRangeIterator buildIterator(Expression predicate, Plan.DataScope scope)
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
     * Creates a consistent view of indexes. The columns of a BM25 search get theirs together.
     * Invocations are memorized - multiple calls for the same context return the same view.
     * The views are kept for the lifetime of this {@code QueryController}.
     */
    QueryView getQueryView(IndexContext context) throws QueryView.Builder.MissingIndexException
    {
        QueryView view = queryViews.get(context);
        if (view == null)
        {
            boolean isRankedWithOthers = orderer != null && orderer.isMultiColumnBM25() && orderer.bm25Contexts().contains(context);
            takeQueryViews(isRankedWithOthers ? orderer.bm25Contexts() : Collections.singletonList(context));
            view = queryViews.get(context);
        }
        return view;
    }

    /**
     * An SSTable is added to the indexes one after another, so the views of several can differ for a moment.
     */
    private void takeQueryViews(List<IndexContext> contexts)
    {
        for (int tries = 1; ; tries++)
        {
            Map<IndexContext, QueryView> taken = new HashMap<>();
            boolean isKept = false;
            try
            {
                for (int i = 0; i < contexts.size(); i++)
                {
                    if (!taken.containsKey(contexts.get(i)))
                        taken.put(contexts.get(i), takeQueryView(contexts.get(i)));
                }
                isKept = taken.size() == 1
                         || tries == MAX_VIEWS_TAKEN
                         || MultiColumnBM25Executor.consistentViewFragment(taken.values().toArray(new QueryView[0])) != null;
                if (isKept)
                {
                    queryViews.putAll(taken);
                    return;
                }
            }
            finally
            {
                if (!isKept)
                    taken.values().forEach(QueryView::close);
            }
            queryContext.checkpoint();
            Uninterruptibles.sleepUninterruptibly(tries, TimeUnit.MILLISECONDS);
        }
    }

    private QueryView takeQueryView(IndexContext context)
    {
        while (true)
        {
            QueryView taken = new QueryView.Builder(context, mergeRange, this::isInRanges, keyInFilters).build();
            boolean isUsable = false;
            try
            {
                isUsable = isUsable(taken, context);
                if (isUsable)
                    return taken;
            }
            finally
            {
                if (!isUsable)
                    taken.close();
            }
            queryContext.checkpoint();
        }
    }

    /**
     * Takes new views of the columns of a BM25 search, for one that can't use those it has because an SSTable or a memtable
     * is gone. Only before the search has given a row, as the reader has to use the same views.
     *
     * @return false if they are the current ones, or have been replaced too often
     */
    boolean renewRankingViews()
    {
        List<IndexContext> contexts = orderer.bm25Contexts();
        boolean isCurrent = true;
        for (int i = 0; i < contexts.size(); i++)
            isCurrent &= getOrderingQueryView(contexts.get(i)).saiView == contexts.get(i).getView();
        if (isCurrent || rankingViewsRenewed == MAX_VIEWS_RENEWED)
            return false;

        rankingViewsRenewed++;
        Tracing.logAndTrace(logger, "SSTables or memtables of the search are gone, starting again with the current ones");
        for (int i = 0; i < contexts.size(); i++)
        {
            QueryView replaced = queryViews.remove(contexts.get(i));
            if (replaced != null)
                replacedViews.add(replaced);
        }
        validateBM25Support();
        return true;
    }

    /**
     * A full rebuild makes the index non-queryable, takes sstables out of its view, and publishes other views until it
     * ends, so a view that lacks them is either refused or not the current one anymore.
     *
     * @return false if the query has to take another view, because this isn't the current one anymore
     */
    private boolean isUsable(QueryView view, IndexContext context)
    {
        for (Index index : command.indexQueryPlan().getIndexes())
        {
            // The plan can have the index of an expr() condition, which isn't an SAI index
            if (!(index instanceof StorageAttachedIndex) || ((StorageAttachedIndex) index).getIndexContext() != context)
                continue;

            if (!cfs.indexManager.isIndexQueryable(index))
            {
                // A dropped index leaves the index manager before it becomes non-queryable
                if (cfs.indexManager.getIndexByName(context.getIndexName()) != index)
                    throw new QueryView.Builder.MissingIndexException(context, true);
                cfs.indexManager.checkQueryability(index);
            }
            return view.saiView == context.getView();
        }
        // The planner also estimates the selectivity of indexes that the query doesn't use
        return true;
    }

    public FilterTree buildFilter()
    {
        RowFilter.FilterElement filterElement = orderer != null && orderer.isMultiColumnBM25()
                                                ? filterOperation().filter(e -> !(e instanceof RowFilter.MultiColumnBm25Expression))
                                                : filterOperation();
        return Operation.Node.buildTree(this, filterElement).analyzeTree(this).filterTree(this, usesStrictFiltering());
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
    Plan.KeysIteration buildIndexScanPlan(Expression predicate, Plan.DataScope scope)
    {
        assert predicate.getOp() != Expression.Op.NOT_EQ : "inequalities are planned by buildInequalityPlan";
        if (predicate.getOp().isNullPredicate() || predicate.getOp() == Expression.Op.NOT_MATCH)
            return planFactory.indexScan(predicate, planFactory.tableMetrics.rows, scope);

        if (predicate.hasUnindexedEmptyValue())
        {
            // The index can't search an empty value it doesn't store, but we know which indexed values it selects.
            // The searches, the estimates and the ordered scans get the rewritten predicate from the plan.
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
     * (see {@link #searchesByteOrderedTermsBeforeDB}). So is an analyzed inequality, which an index without
     * analyzer can't search.
     * @param predicate Inequality expression with indexContext
     * @return A plan on the index, which can also result false positives.
     */
    Plan.KeysIteration buildInequalityPlan(Expression predicate, Plan.DataScope scope)
    {
        assert predicate.getOp()== Expression.Op.NOT_EQ : "Only inequality predicate is expected";

        // A map entry inequality, m[k] != v, is satisfied by the rows whose map doesn't have the entry, including the
        // rows whose map has no entry at all, which no range of entries can find. So, like NOT CONTAINS, it is
        // served by all the keys of the index, which post-filtering then checks (see IndexContext#getNonEqIterator
        // and IndexContext#canSubtractMatches).
        if (predicate.context.isNonFrozenCollection())
        {
            long matchingRowCount = Math.min(estimateMatchingRowCount(predicate, scope), planFactory.tableMetrics.rows);
            return planFactory.indexScan(predicate, matchingRowCount, scope);
        }

        if (predicate.unindexed != null
            || TypeUtil.supportsRounding(predicate.validator)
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

    private static ColumnFilter columnsToRead(ColumnFamilyStore cfs, ReadCommand command, @Nullable Orderer orderer)
    {
        ColumnFilter selected = command.columnFilter();
        RowFilter.CustomExpression expression = command.rowFilter().customExpression;
        Index index = expression == null ? null : cfs.indexManager.getIndex(expression.getTargetIndex());
        boolean multiBm25 = orderer != null && orderer.usesMultiColumnBM25Engine();
        if (index == null && !multiBm25)
            return selected;
        ColumnFilter.Builder builder = null;
        for (ColumnMetadata column : command.metadata().regularAndStaticColumns())
        {
            boolean isRead = (index != null && index.dependsOn(column)) || isOrderedColumn(orderer, column);
            if (!isRead || selected.fetchedColumnIsQueried(column))
                continue;
            if (builder == null)
            {
                builder = ColumnFilter.allRegularColumnsBuilder(command.metadata(), false);
                for (ColumnMetadata queried : selected.queriedColumns())
                    builder.add(queried, selected);
            }
            builder.add(column);
        }
        return builder == null ? selected : builder.build();
    }

    private static boolean isOrderedColumn(@Nullable Orderer orderer, ColumnMetadata column)
    {
        if (orderer == null)
            return false;
        if (orderer.isMultiColumnBM25())
        {
            List<IndexContext> contexts = orderer.bm25Contexts();
            for (int i = 0; i < contexts.size(); i++)
            {
                if (contexts.get(i).getDefinition().equals(column))
                    return true;
            }
            return false;
        }
        return orderer.context.getDefinition().equals(column);
    }

    Plan.KeysIteration buildKeyFilterPlan(RowFilter.CustomExpression expression)
    {
        assert orderer != null && keyFilter == null : "Only a top-K query can have a custom expression, and only one: " + command.rowFilter();
        Index index = cfs.indexManager.getIndex(expression.getTargetIndex());
        if (!(index instanceof KeyFilter.Source))
            throw new IndexNotAvailableException(cfs.metadata());
        List<AbstractBounds<PartitionPosition>> keyRanges = new ArrayList<>(ranges.size());
        for (DataRange range : ranges)
            keyRanges.add(range.keyRange());
        keyFilter = ((KeyFilter.Source) index).keyFilter(expression, keyRanges, this::isInRanges, keyFactory, command.nowInSec(), queryContext);
        return keyFilter == null ? planFactory.everything : planFactory.keyFilterScan(keyFilter, expression.getTargetIndex().name, keyFilter.expectedRows());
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
        if (CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.getBoolean()
            && builder.type == Operation.OperationType.OR
            && !expressions.isEmpty())
        {
            SegmentLocalUnionHelper.addBatchedOrIndexScans(this, builder, expressions, scope);
            return;
        }

        for (Expression expression : expressions)
        {
            if (expression.getOp() == Expression.Op.NOT_EQ)
                builder.add(buildInequalityPlan(expression, scope));
            else
                builder.add(buildIndexScanPlan(expression, scope));
        }
    }

    boolean usesTermsHistograms()
    {
        return indexFeatureSet.hasTermsHistogram() && usesTermStatistics();
    }

    private boolean usesTermStatistics()
    {
        return optimizerOptions.useTermStatistics(indexFeatureSet.usesTermsHistogramByDefault());
    }

    /**
     * Adds an index scan for each of the given equalities on a literal column, estimated like by
     * {@link #estimateMatchingRowCountUsingHistograms}, but the index of a segment counts its rare values together.
     */
    void addIndexScansUsingHistograms(Plan.Builder builder, List<Expression> predicates, Plan.DataScope scope)
    {
        List<Expression> searched = new ArrayList<>(predicates.size());
        for (Expression predicate : predicates)
            searched.add(predicate.searchedRanges().get(0));

        Map<SSTableIndex, long[]> countsOfIndexes = new IdentityHashMap<>();
        for (SSTableIndex index : getQueryView(predicates.get(0).context).forScope(scope).sstableIndexes)
            countsOfIndexes.put(index, estimateSSTableRows(searched, index));

        for (int i = 0; i < searched.size(); i++)
        {
            int position = i;
            long rowCount = sumMatchingRows(predicates.get(i), scope,
                                            index -> estimateMemtableRows(searched.get(position), index),
                                            index -> countsOfIndexes.get(index)[position]);
            builder.add(planFactory.indexScan(predicates.get(i), Math.min(rowCount, planFactory.tableMetrics.rows), scope));
        }
    }

    private long[] estimateSSTableRows(List<Expression> predicates, SSTableIndex index)
    {
        long[] counts = new long[predicates.size()];
        long countedRows = 0;
        try
        {
            for (Segment segment : index.getSegments())
            {
                if (!segment.intersects(mergeRange))
                    continue;
                beforeSegmentEstimate();
                countedRows += segment.metadata.numRows;
                long[] segmentCounts = segment.estimateMatchingRowsCounts(predicates, queryContext);
                for (int i = 0; i < counts.length; i++)
                    counts[i] += segmentCounts[i];
            }
        }
        catch (AbortedOperationException e)
        {
            throw e;
        }
        catch (IOException | RuntimeException | AssertionError | FSReadError e)
        {
            countedRows = index.getRowCount();
            Arrays.fill(counts, assumeAllRows(predicates, index, countedRows, e));
        }

        double rangeFraction = intersectingSegmentRangeFraction(index.getSSTable(), countedRows);
        for (int i = 0; i < counts.length; i++)
            counts[i] = scaleRowCount(counts[i], rangeFraction);
        return counts;
    }

    AbstractBounds<PartitionPosition> mergeRange()
    {
        return mergeRange;
    }

    boolean hasCachedKeyIterator(Expression predicate, Plan.DataScope scope)
    {
        return !keyIterators.get(keyIteratorsKey(predicate, scope)).isEmpty();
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

                // the index can't search an empty value it doesn't store, as in #buildIndexScanPlan
                Expression searchedExpression = expression.getOp().isNonEquality() ? expression : expression.withoutUnindexedEmptyBounds();
                if (searchedExpression == null)
                    continue;

                KeyRangeIterator iterator = buildIterator(searchedExpression, Plan.DataScope.UNREPAIRED, false);
                keyIterators.put(keyIteratorsKey(searchedExpression, Plan.DataScope.UNREPAIRED), iterator);

                // The key count is only an estimate, so we look for an actual match. The iterator keeps the key it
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
        Pair<IndexContext, Pair<Expression, Plan.DataScope>> key = keyIteratorsKey(predicate, scope);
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

    @Override
    public KeyRangeIterator executeUnion(List<Plan.KeysIteration> subplans)
    {
        if (!CassandraRelevantProperties.SAI_SEGMENT_LOCAL_FILTER_COMBINATION.getBoolean())
            return Plan.Executor.super.executeUnion(subplans);
        KeyRangeIterator combined = SegmentLocalUnionHelper.executeUnion(this, subplans);
        return combined != null ? combined : Plan.Executor.super.executeUnion(subplans);
    }

    /**
     * Use the configured {@link Orderer} to create an iterator that sorts the whole table by a specific column.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(Expression predicate, int softLimit)
    {
        if (usesMultiColumnBM25Executor())
            return MultiColumnBM25Executor.execute(this, cfs, command, orderer, mergeRange, queryContext, executionController, softLimit, null);
        // these select no range of the terms, so only the filter of the rows checks them
        boolean isSlice = predicate != null && !predicate.getOp().isNullPredicate() && predicate.getOp() != Expression.Op.NOT_MATCH;
        Expression slice = isSlice ? toSlice(predicate) : null;
        MemtableSearcher memtableSearcher = index -> index.orderBy(queryContext, orderer, slice, mergeRange, softLimit);
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderBy(orderer, slice, mergeRange, queryContext, softLimit, totalRows);
        startAnnSearch(softLimit);
        return searchTopKRows(memtableSearcher, ssTableSearcher, null);
    }

    /**
     * The ordered scans of literal indexes only read a part of the terms for a range, so an equality, which is only
     * scanned in order for an ordering by several columns or a paged read, is the range of its value.
     */
    private Expression toSlice(Expression predicate)
    {
        if (predicate.getOp() != Expression.Op.EQ)
            return predicate;

        ByteBuffer value = predicate.lower.value.raw;
        return new Expression(orderer.context).add(Operator.GTE, value).add(Operator.LTE, value);
    }

    /**
     * Sorts the keys of the given source with the configured {@link Orderer} (filter-then-sort).
     * <p>
     * If the source has more than {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS} keys, it runs the
     * ordered scan of the ordering index, with the rows post-filtered by the WHERE clause, instead of sorting the
     * keys. The cap applies to ANN in any key range, to BM25 on all non-single-partition reads, and to the other
     * orderers only when the read is a single range covering the whole ring, because their ordered scans read the
     * whole index whatever the key range.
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
            maxKeys = maxFilterThenSortKeysInRange();
            primaryKeys = materializeKeys(source, maxKeys);
            if (primaryKeys != null)
                primaryKeys = expandPartitionKeys(primaryKeys, maxKeys);
            if (primaryKeys != null && !primaryKeys.isEmpty())
            {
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
     * Returns the cap on the keys that a filter-then-sort of this query collects, or zero if it has none.
     */
    private int maxFilterThenSortKeysInRange()
    {
        return capsFilterThenSort()
               ? configuredMaxFilterThenSortKeys()
               : 0;
    }

    /**
     * Returns {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS}, or if it isn't set, the cap derived
     * from the maximum heap size and {@code concurrent_reads}.
     */
    private static int configuredMaxFilterThenSortKeys()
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

        PrimaryKey maxToken = primaryKeyFactory().createTokenOnly(mergeRange.right.getToken());
        boolean hasLimitingMaxToken = !maxToken.token().isMinimum() && maxToken.compareTo(source.getMaximum()) < 0;
        boolean filterMultiRange = ranges.size() > 1 && !coversFullRing;
        boolean monotonicRanges = filterMultiRange && canScanRangesMonotonically();
        int rangeIndex = 0;
        List<PrimaryKey> primaryKeys = new ArrayList<>();
        int seen = 0;
        while (source.hasNext())
        {
            PrimaryKey next = source.next();
            queryContext.checkpointPeriodically(++seen);
            if (hasLimitingMaxToken && next.compareTo(maxToken) > 0)
                break;
            if (filterMultiRange)
            {
                if (monotonicRanges)
                {
                    while (rangeIndex < ranges.size() && isPastRange(ranges.get(rangeIndex).keyRange(), next))
                        rangeIndex++;
                    if (rangeIndex >= ranges.size())
                        break;
                    if (!rangeContainsKey(ranges.get(rangeIndex).keyRange(), next))
                        continue;
                }
                else if (!isInQueryRanges(next))
                {
                    continue;
                }
            }
            if (maxKeys > 0 && primaryKeys.size() >= maxKeys)
                return null;
            primaryKeys.add(next);
        }
        return primaryKeys;
    }

    private boolean canScanRangesMonotonically()
    {
        PartitionPosition prevRight = null;
        for (DataRange range : ranges)
        {
            AbstractBounds<PartitionPosition> bounds = range.keyRange();
            if (bounds instanceof Range && ((Range<?>) bounds).isTrulyWrapAround())
                return false;
            if (!bounds.right.isMinimum() && bounds.left.compareTo(bounds.right) > 0)
                return false;
            if (prevRight != null && (prevRight.isMinimum() || bounds.left.compareTo(prevRight) < 0))
                return false;
            prevRight = bounds.right;
        }
        return true;
    }

    private static boolean isPastRange(AbstractBounds<PartitionPosition> bounds, PrimaryKey key)
    {
        PartitionPosition right = bounds.right;
        if (right.isMinimum())
            return false;
        int tokenCmp = key.token().compareTo(right.getToken());
        if (tokenCmp != 0)
            return tokenCmp > 0;
        int keyCmp = key.partitionKey().compareTo(right);
        return keyCmp > 0 || (keyCmp == 0 && !bounds.inclusiveRight());
    }

    private boolean isInQueryRanges(PrimaryKey key)
    {
        for (DataRange range : ranges)
        {
            if (rangeContainsKey(range.keyRange(), key))
                return true;
        }
        return false;
    }

    private static boolean rangeContainsKey(AbstractBounds<PartitionPosition> bounds, PrimaryKey key)
    {
        Token token = key.token();
        Token left = bounds.left.getToken();
        Token right = bounds.right.getToken();
        if ((!left.isMinimum() && token.equals(left)) || (!right.isMinimum() && token.equals(right)))
            return bounds.contains(key.partitionKey());
        if (bounds instanceof Range && ((Range<?>) bounds).isTrulyWrapAround())
            return token.compareTo(left) > 0 || token.compareTo(right) < 0;
        boolean afterLeft = left.isMinimum() || token.compareTo(left) > 0;
        boolean beforeRight = right.isMinimum() || token.compareTo(right) < 0;
        return afterLeft && beforeRight;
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
     * such a key by the keys of its rows that the command selects and that have a value for the ordered column in the
     * ordering index's memtables and sstables, or by the keys of all of those rows with NULLS FIRST or NULLS LAST. The
     * keys of a partition are adjacent, since they are sorted by partition first. The rows count against the cap on the
     * keys of a filter-then-sort: this stops reading them and returns null as soon as there are more than
     * {@code maxKeys} keys, if it is positive.
     */
    @Nullable
    private List<PrimaryKey> expandPartitionKeys(List<PrimaryKey> keys, int maxKeys)
    {
        TableMetadata table = cfs.metadata();
        List<ColumnMetadata> orderedColumns = orderedColumns();
        // Only row-aware keys of the static rows of a table with clustering columns lack a clustering, and only an
        // index on a static column or a partition key component gives them. (An index on a static column orders static
        // rows, so their keys are the ones it needs.)
        if (table.clusteringColumns().isEmpty()
            || !(table.hasStaticColumns() || table.hasDroppedStaticColumns())
            || orderedColumns.get(0).isStatic()
            || !command.rowFilter().hasPartitionLevelExpression())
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
            {
                queryContext.checkpointPeriodically(end);
                wholePartition |= !keys.get(end++).hasClustering();
            }

            // the row-aware indexes of a table whose version isn't row-aware any more: its keys can't tell the rows apart
            if (wholePartition && !indexFeatureSet.isRowAware())
                throw new FeatureNeedsIndexRebuildException(String.format(ORDERING_NEEDS_ROW_AWARE_INDEXES,
                                                                          orderer.getIndexName(),
                                                                          orderer.usesMultiColumnBM25Engine()
                                                                          ? Orderer.minimumBM25Version(orderer.bm25Options, orderer.isMultiColumnBM25())
                                                                          : Version.ROW_AWARE_EARLIEST));

            if (wholePartition && expanded == null)
            {
                expanded = new ArrayList<>(keys.subList(0, start));
                // every row has a value for a primary key column, which no cell holds
                if (selectsRowsWithoutCell(orderedColumns))
                {
                    columnFilter = ColumnFilter.all(table);
                }
                else
                {
                    RegularAndStaticColumns.Builder builder = RegularAndStaticColumns.builder();
                    for (int i = 0; i < orderedColumns.size(); i++)
                        builder.add(orderedColumns.get(i));
                    columnFilter = ColumnFilter.selection(builder.build());
                }
            }

            if (wholePartition)
            {
                if (!addRowKeys(partitionKey, orderedColumns, columnFilter, expanded, maxKeys))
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

    private List<ColumnMetadata> orderedColumns()
    {
        if (!orderer.isMultiColumnBM25())
            return List.of(orderer.context.getDefinition());
        List<IndexContext> contexts = orderer.bm25Contexts();
        List<ColumnMetadata> cols = new ArrayList<>(contexts.size());
        for (int i = 0; i < contexts.size(); i++)
            cols.add(contexts.get(i).getDefinition());
        return cols;
    }

    private boolean selectsRowsWithoutCell(List<ColumnMetadata> orderedColumns)
    {
        if (orderer.includesNulls())
            return true;
        for (int i = 0; i < orderedColumns.size(); i++)
        {
            if (orderedColumns.get(i).isPrimaryKeyColumn())
                return true;
        }
        return false;
    }

    /**
     * Adds the keys of the rows of the partition to {@code keys}, unless that makes more than {@code maxKeys} keys (if
     * it is positive).
     *
     * @return whether the keys were added
     */
    private boolean addRowKeys(DecoratedKey partitionKey, List<ColumnMetadata> orderedColumns, ColumnFilter columnFilter, List<PrimaryKey> keys, int maxKeys)
    {
        QueryView view = getOrderingQueryView();
        NavigableSet<Clustering<?>> clusterings = new TreeSet<>(cfs.metadata().comparator);
        int maxClusterings = maxKeys > 0 ? maxKeys - keys.size() : Integer.MAX_VALUE;
        List<ColumnMetadata> requiredColumns = selectsRowsWithoutCell(orderedColumns) ? null : orderedColumns;
        Slices slices = command.clusteringIndexFilter(partitionKey).getSlices(cfs.metadata());
        for (Memtable memtable : view.viewFragment.memtables)
            if (!addClusterings(memtable, partitionKey, slices, requiredColumns, columnFilter, clusterings, maxClusterings, queryContext))
                return false;
        for (SSTableReader sstable : view.viewFragment.sstables)
            if (!addClusterings(sstable, partitionKey, slices, requiredColumns, columnFilter, clusterings, maxClusterings, queryContext))
                return false;

        for (Clustering<?> clustering : clusterings)
            keys.add(primaryKeyFactory().create(partitionKey, clustering));
        return true;
    }

    /**
     * @param requiredColumns columns of which a row must have at least one cell, or null for all the rows
     * @return false if this made more than {@code maxClusterings} clusterings
     */
    private static boolean addClusterings(UnfilteredSource source,
                                          DecoratedKey partitionKey,
                                          Slices slices,
                                          @Nullable List<ColumnMetadata> requiredColumns,
                                          ColumnFilter columnFilter,
                                          NavigableSet<Clustering<?>> clusterings,
                                          int maxClusterings,
                                          QueryContext queryContext)
    {
        queryContext.checkpoint();
        try (UnfilteredRowIterator rows = source.rowIterator(partitionKey, slices, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
        {
            // a memtable returns null for a partition it doesn't have
            while (rows != null && rows.hasNext())
            {
                // reading a wide partition can take a while, so stop if the query timed out or was aborted
                queryContext.checkpoint();
                Unfiltered unfiltered = rows.next();
                if (!unfiltered.isRow())
                    continue;
                // Rows without a value for any ordered column in this source can't be ordered by it from this source.
                Row row = (Row) unfiltered;
                queryContext.countRead(row);
                if ((requiredColumns == null || hasAnyCell(row, requiredColumns))
                    && clusterings.add(row.clustering()) && clusterings.size() > maxClusterings)
                    return false;
            }
        }
        return true;
    }

    private static boolean hasAnyCell(Row row, List<ColumnMetadata> columns)
    {
        for (int i = 0; i < columns.size(); i++)
        {
            if (row.getCell(columns.get(i)) != null)
                return true;
        }
        return false;
    }

    /**
     * Sorts the given keys, which are sorted and no more than {@link #maxFilterThenSortKeys()}, with the configured {@link Orderer}.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(List<PrimaryKey> sourceKeys, int softLimit)
    {
        Tracing.logAndTrace(logger, "SAI predicates produced {} keys", sourceKeys.size());

        if (usesMultiColumnBM25Executor())
            return MultiColumnBM25Executor.execute(this, cfs, command, orderer, mergeRange, queryContext, executionController, softLimit, sourceKeys);

        List<PrimaryKey> keys = orderer.context.getDefinition().isStatic() ? toStaticRowKeys(sourceKeys) : sourceKeys;
        MemtableSearcher memtableSearcher = index -> List.of(index.orderResultsBy(queryContext,
                                                                                  keys,
                                                                                  orderer,
                                                                                  softLimit));
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderResultsBy(queryContext,
                                                                                     keys,
                                                                                     orderer,
                                                                                     softLimit,
                                                                                     totalRows);
        startAnnSearch(softLimit);
        return searchTopKRows(memtableSearcher, ssTableSearcher, keys);
    }

    /**
     * Decided once for all sources of the query, as {@link MultiColumnBM25Executor} gives other scores than the searchers
     * of a single column.
     */
    boolean usesMultiColumnBM25Executor()
    {
        if (usesMultiColumnBM25Executor == null)
            usesMultiColumnBM25Executor = Boolean.valueOf(orderer.usesMultiColumnBM25Engine()
                                                          || (orderer.isDisjunctiveBM25()
                                                              && MultiColumnBM25Executor.canScoreDirectly(orderer.context, getOrderingQueryView())));
        return usesMultiColumnBM25Executor.booleanValue();
    }

    QueryView getOrderingQueryView()
    {
        return getOrderingQueryView(orderer);
    }

    private QueryView getOrderingQueryView(Orderer ordering)
    {
        return getOrderingQueryView(ordering.context);
    }

    QueryView getOrderingQueryView(IndexContext context)
    {
        try
        {
            return getQueryView(context);
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            if (e.isDropped)
                throw invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
            else
                throw new IllegalStateException("Index not found but hasn't been dropped", e);
        }
    }

    private void validateBM25Support()
    {
        Version requiredVersion = Orderer.minimumBM25Version(orderer.bm25Options, orderer.isMultiColumnBM25());
        if (orderer.isMultiColumnBM25())
        {
            List<IndexContext> contexts = orderer.bm25Contexts();
            for (int i = 0; i < contexts.size(); i++)
                validateBM25Support(contexts.get(i), getOrderingQueryView(contexts.get(i)), requiredVersion);
        }
        else
        {
            validateBM25Support(orderer.context, getOrderingQueryView(), requiredVersion);
        }
    }

    private void validateBM25Support(IndexContext context, QueryView view, Version minVersion)
    {
        for (MemtableIndex index : view.memtableIndexes)
        {
            if (!index.version().onOrAfter(minVersion))
                throw bm25NeedsIndexRebuild(context, minVersion);
        }
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (!index.getVersion().onOrAfter(minVersion))
                throw bm25NeedsIndexRebuild(context, minVersion);
        }
    }

    public static String bm25VersionMessage(String indexName, Version minVersion)
    {
        if (minVersion.equals(Version.BM25_EARLIEST))
            return String.format(INDEX_VERSION_DOES_NOT_SUPPORT_BM25, indexName);
        return String.format("%s does not support BM25 scoring in SAI on-disk " +
                             "format versions older than %s. Select version %s or " +
                             "later, flush the table and run nodetool " +
                             "upgradesstables -a.",
                             indexName, minVersion, minVersion);
    }

    private FeatureNeedsIndexRebuildException bm25NeedsIndexRebuild(IndexContext context, Version minVersion)
    {
        return new FeatureNeedsIndexRebuildException(bm25VersionMessage(context.getIndexName(), minVersion));
    }

    /**
     * An index on a static column only has the static rows, so it looks up the keys of the static rows of the
     * partitions of the given sorted keys, without duplicates. The bounds of its sstable segments are static row keys
     * too.
     */
    private List<PrimaryKey> toStaticRowKeys(List<PrimaryKey> keys)
    {
        List<PrimaryKey> staticKeys = new ArrayList<>(keys.size());
        PrimaryKey last = null;
        for (int i = 0; i < keys.size(); i++)
        {
            queryContext.checkpointPeriodically(i);
            PrimaryKey key = keys.get(i);
            // the keys of a partition are consecutive
            if (last == null || !last.partitionKey().equals(key.partitionKey()))
            {
                last = key.forStaticRow();
                staticKeys.add(last);
            }
        }
        return staticKeys;
    }

    private void startAnnSearch(int softLimit)
    {
        // the soft limit is an estimate, which can be lower than the limit of the query
        if (orderer.isANN())
            queryContext.startAnnSearch(orderer, Math.max(softLimit, command.limits().count()));
    }

    private CloseableIterator<PrimaryKeyWithSortKey> searchTopKRows(MemtableSearcher memtableSearcher, SSTableSearcher ssTableSearcher,
                                                                              @Nullable List<PrimaryKey> candidates)
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> memtableResults = new ArrayList<>();
        try
        {
            QueryView view = getOrderingQueryView();
            if (orderer.isBM25())
            {
                if (orderer.isDisjunctiveBM25() && !orderer.getMultiColumnBM25Query().hasAnyMatchableField())
                    return CloseableIterator.emptyIterator();

                // Pre-calculate term expressions
                List<Pair<ByteBuffer, Expression>> termAndExpressions = new ArrayList<>();
                for (ByteBuffer term : orderer.getQueryTerms())
                {
                    Expression termExpression = new Expression(orderer.context)
                                                .add(Operator.ANALYZER_MATCHES, term);
                    termAndExpressions.add(Pair.create(term, termExpression));
                }

                DocBm25Stats stats = new DocBm25Stats();
                // If any sstable index was written before Version.ED it lacks a serialized totalTermCount,
                // so the global avgDocLength cannot be computed reliably. Flag this so that every segment
                // falls back to computing its own local average from the DOC_LENGTHS data.
                for (SSTableIndex index : view.sstableIndexes)
                {
                    if (!index.getVersion().onOrAfter(Version.ED))
                    {
                        stats.setHasOldFormatIndex();
                        break;
                    }
                }

                for (MemtableIndex index : view.memtableIndexes)
                    stats.add(index.getRowCount(),
                              index.getApproximateTermCount(),
                              termAndExpressions,
                              termExpression -> index.estimateMatchingRowsCount(termExpression));
                for (SSTableIndex index : view.sstableIndexes)
                    stats.add(index.getRowCount(),
                              index.getApproximateTermCount(),
                              termAndExpressions,
                              termExpression -> index.getMatchingRowsCount(termExpression, mergeRange, queryContext));
                // No documents indexed, the iterator will be empty
                if (stats.getDocCount() == 0)
                    return CloseableIterator.emptyIterator();
                orderer.bm25stats = stats;
            }

            for (MemtableIndex index : view.memtableIndexes)
                memtableResults.addAll(memtableSearcher.search(index));
            List<CloseableIterator<PrimaryKeyWithSortKey>> sstableScoredPrimaryKeyIterators = searchSSTables(view, ssTableSearcher);
            sstableScoredPrimaryKeyIterators.addAll(memtableResults);
            CloseableIterator<PrimaryKeyWithSortKey> sorted = MergeIterator.getNonReducingCloseable(sstableScoredPrimaryKeyIterators, orderer.getComparator());
            return orderer.includesNulls() && !whereClauseExcludesNulls() ? withNulls(sorted, candidates) : sorted;
        }
        catch (Throwable t)
        {
            if (!memtableResults.isEmpty())
                FileUtils.closeQuietly(memtableResults);
            throw t;
        }
    }

    /** Whether a restriction of the ordered column leaves out the rows without a value. */
    private boolean whereClauseExcludesNulls()
    {
        RowFilter.FilterElement root = command.rowFilter().root();
        if (root.isDisjunction())
            return false;

        for (RowFilter.Expression expression : root.expressions())
        {
            Operator operator = expression.operator();
            if (orderer.context.getDefinition().compareTo(expression.column()) == 0
                && !operator.isOrderBy() && !operator.selectsNulls())
                return true;
        }
        return false;
    }

    /** Open the primary key scan only when the ordered read asks for its first null. */
    private CloseableIterator<PrimaryKeyWithSortKey> withNulls(CloseableIterator<PrimaryKeyWithSortKey> sorted,
                                                                       @Nullable List<PrimaryKey> candidates)
    {
        return new CloseableIterator<>()
        {
            private KeyRangeIterator absent;

            private KeyRangeIterator absent()
            {
                if (absent == null)
                {
                    Expression predicate = new Expression(orderer.context).add(Operator.IS_NULL, orderer.term);
                    absent = buildIterator(predicate, Plan.DataScope.ALL);
                    if (candidates != null)
                    {
                        KeyRangeIterator keys = new KeyRangeCollectionIterator(candidates.get(0), candidates.get(candidates.size() - 1), candidates);
                        absent = KeyRangeIntersectionIterator.builder(List.of(keys, absent)).withTimeoutChecks(queryContext).build();
                    }
                }
                return absent;
            }

            public boolean hasNext()
            {
                return orderer.nullsFirst() ? absent().hasNext() || sorted.hasNext() : sorted.hasNext() || absent().hasNext();
            }

            public PrimaryKeyWithSortKey next()
            {
                if (orderer.nullsFirst() ? !absent().hasNext() : sorted.hasNext())
                    return sorted.next();
                return new PrimaryKeyWithByteComparable(orderer.context, absent().next());
            }

            public void close()
            {
                try
                {
                    sorted.close();
                }
                finally
                {
                    FileUtils.closeQuietly(absent);
                }
            }
        };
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
               clusteringIndexFilter(key.partitionKey()).selects(key.clustering());
    }

    private ClusteringIndexFilter clusteringIndexFilter(DecoratedKey key)
    {
        return pagingFilter != null && key.equals(mergeRange.left) ? pagingFilter : command.clusteringIndexFilter(key);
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
        ClusteringIndexFilter clusteringIndexFilter = clusteringIndexFilter(key.partitionKey());

        if (!key.hasClustering())
            return clusteringIndexFilter;
        else
            return new ClusteringIndexNamesFilter(FBUtilities.singleton(key.clustering(), cfs.metadata().comparator),
                                                  clusteringIndexFilter.isReversed());
    }

    ClusteringIndexFilter clusteringIndexFilter(List<PrimaryKey> keys)
    {
        return makeFilter(keys);
    }

    private ClusteringIndexFilter makeFilter(List<PrimaryKey> keys)
    {
        PrimaryKey firstKey = keys.get(0);

        assert !indexFeatureSet.isRowAware() ||
               !cfs.metadata().hasClustering() && !firstKey.hasClustering() ||
               cfs.metadata().hasClustering() && (firstKey.hasClustering() || cfs.metadata().hasStaticColumns() || cfs.metadata().hasDroppedStaticColumns()) :
        "PrimaryKey " + firstKey + " clustering does not match table. There should be a clustering of size " + cfs.metadata().comparator.size();

        ClusteringIndexFilter clusteringIndexFilter = clusteringIndexFilter(firstKey.partitionKey());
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
        closeKeyFilter();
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
        closeKeyFilter();
        closeQueryViews();
    }

    /**
     * The expressions of two indexes can be equal: a search for true of the indexes on the keys and on the values of a
     * map is a range with the same bounds.
     */
    private static Pair<IndexContext, Pair<Expression, Plan.DataScope>> keyIteratorsKey(Expression predicate, Plan.DataScope scope)
    {
        return Pair.create(predicate.context, Pair.create(predicate, scope));
    }

    private void closeKeyFilter()
    {
        FileUtils.closeQuietly(keyFilter);
        keyFilter = null;
    }

    private void closeUnusedIterators()
    {
        Iterator<Map.Entry<Pair<IndexContext, Pair<Expression, Plan.DataScope>>, KeyRangeIterator>> entries = keyIterators.entries().iterator();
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
        queryViewsClosed = true;
        try
        {
            queryContext.closePrefetches();
        }
        finally
        {
            Iterator<Map.Entry<IndexContext, QueryView>> entries = queryViews.entrySet().iterator();
            while (entries.hasNext())
            {
                entries.next().getValue().close();
                entries.remove();
            }
            replacedViews.forEach(QueryView::close);
            replacedViews.clear();
        }
    }

    /**
     * Returns the {@link DataRange} list covered by the specified {@link ReadCommand}.
     *
     * @param command a read command
     * @return the data ranges covered by {@code command}
     */
    public static List<DataRange> dataRanges(ReadCommand command)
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
        else if (command instanceof SortedReadCommand)
        {
            return ((SortedReadCommand) command).ranges();
        }
        else
        {
            throw new AssertionError("Unsupported read command type: " + command.getClass().getName());
        }
    }

    /**
     * Computes table-level metrics for query planning in a single pass over live SSTables.
     * Available rows include memtable row estimates and the in-range rows of each live SSTable
     * that overlaps any of the token ranges of the query. Only these SSTables are counted.
     */
    private Plan.TableMetrics computeTableMetrics()
    {
        long availableRows = 0;
        for (Memtable memtable : cfs.getAllMemtables())
            availableRows += scaleRowCount(Memtable.estimateRowCount(memtable), memtableRangeFraction);

        Collection<SSTableReader> liveSSTables = cfs.getLiveSSTables();
        long sstableRows = 0;
        long totalIntersectingRows = 0;
        long inRangeIntersectingRows = 0;
        long cells = 0;
        long totalLength = 0;
        int sstableCount = 0;
        for (SSTableReader sstable : liveSSTables)
        {
            long rows = sstable.getTotalRows();
            sstableRows += rows;
            cells += sstable.getEstimatedCellPerPartitionCount().mean() * sstable.getEstimatedCellPerPartitionCount().count();
            totalLength += sstable.uncompressedLength();
            if (!isInRanges(sstable))
                continue;
            sstableCount++;
            totalIntersectingRows += rows;
            long inRangeRows = scaleRowCount(rows, sstableRangeFraction(sstable));
            inRangeIntersectingRows += inRangeRows;
            availableRows += inRangeRows;
        }
        if (scaleByRange && totalIntersectingRows > 0)
            queryRangeFraction = Math.min(1.0, Math.max(1e-9, (double) inRangeIntersectingRows / totalIntersectingRows));
        else if (scaleByRange)
            queryRangeFraction = memtableRangeFraction;
        else
            queryRangeFraction = 1.0;
        float avgCellsPerRow = sstableRows == 0 ? 0.0f : ((float) cells) / sstableRows;
        float avgRowSizeInBytes = sstableRows == 0 ? 0.0f : ((float) totalLength) / sstableRows;
        return new Plan.TableMetrics(availableRows, avgCellsPerRow, avgRowSizeInBytes, sstableCount);
    }

    private boolean hasFormatJABm25SSTables(@Nullable Orderer ordering)
    {
        if (ordering == null || !ordering.isBM25())
            return false;
        boolean anyJA = false;
        for (SSTableIndex index : ordering.context.getView())
        {
            if (!indexInRange(index))
                continue;
            if (!index.getVersion().onOrAfter(Version.ED))
                return false;
            if (index.getVersion().onOrAfter(Version.JA))
                anyJA = true;
        }
        return anyJA;
    }

    private double sstableRangeFraction(SSTableReader sstable)
    {
        if (!scaleByRange || sstableRangeFractions == null)
            return 1.0;
        Double cached = sstableRangeFractions.get(sstable);
        if (cached != null)
            return cached.doubleValue();
        double fraction = computeSSTableRangeFraction(sstable);
        sstableRangeFractions.put(sstable, Double.valueOf(fraction));
        return fraction;
    }

    private double computeSSTableRangeFraction(SSTableReader sstable)
    {
        long totalRows = sstable.getTotalRows();
        if (totalRows <= 0L || sstable.first == null || sstable.last == null || normalizedTokenRanges == null)
            return 1.0;

        Token first = sstable.first.getToken();
        Token last = sstable.last.getToken();
        Token afterLast = last.nextValidToken();
        double sstableSpan = first.size(afterLast);
        if (sstableSpan <= 0.0)
            return 1.0;

        double coveredSpan = 0.0;
        for (Range<Token> range : normalizedTokenRanges)
        {
            if (!range.right.isMinimum() && range.right.compareTo(first) < 0)
                continue;
            if (!range.left.isMinimum() && range.left.compareTo(last) > 0)
                continue;
            Token rangeStart = range.left.isMinimum() || range.left.compareTo(first) <= 0 ? first : range.left;
            Token rangeEnd = range.right.isMinimum() || range.right.compareTo(last) >= 0
                             ? afterLast
                             : range.right.nextValidToken();
            if (rangeStart.equals(rangeEnd))
                continue;
            if (!rangeEnd.isMinimum() && rangeStart.compareTo(rangeEnd) >= 0)
                continue;
            coveredSpan += rangeStart.size(rangeEnd);
        }
        double minFraction = 1.0 / totalRows;
        return Math.min(1.0, Math.max(minFraction, coveredSpan / sstableSpan));
    }

    private static long scaleRowCount(long count, double fraction)
    {
        if (count <= 0L || fraction >= 1.0)
            return count;
        return Math.max(1L, Math.round(count * fraction));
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
            case GEO:
                if (usesTermStatistics() && hasTermsHistograms(predicate.context, scope))
                    return estimateMatchingRowCountUsingHistograms(predicate, scope);
                if (isPrefixlessAutomaton(predicate)
                    && !hasCachedKeyIterator(predicate, scope)
                    && allSSTablesSupportAutomatonSampling(getQueryView(predicate.context).forScope(scope)))
                    return estimatePrefixlessAutomatonRowCount(predicate, scope);
                return estimateMatchingRowCountUsingIndex(predicate, scope);
            default:
                return estimateMatchingRowCountUsingIndex(predicate, scope);
        }
    }

    private boolean hasTermsHistograms(IndexContext context, Plan.DataScope scope)
    {
        return indexFeatureSet.hasTermsHistogram() || getQueryView(context).forScope(scope).sstableIndexes.isEmpty();
    }

    private boolean allSSTablesSupportAutomatonSampling(QueryView queryView)
    {
        if (queryView.sstableIndexes.isEmpty())
            return false;
        for (SSTableIndex index : queryView.sstableIndexes)
        {
            if (index.getVersion() != Version.JA)
                return false;
            for (Segment segment : index.getSegments())
            {
                if (segment.intersects(mergeRange) && !(segment.getIndexSearcher() instanceof V10LiteralIndexSearcher))
                    return false;
            }
        }
        return true;
    }

    /**
     * Estimates matching rows for a prefixless automaton predicate across format JA literal segments by
     * sampling up to 4 leaf blocks per segment, avoiding a full-dictionary scan during planning.
     */
    private long estimatePrefixlessAutomatonRowCount(Expression predicate, Plan.DataScope scope)
    {
        return sumMatchingRows(predicate, scope, index -> estimateMemtableRows(predicate, index), index -> sampleMatchingRows(predicate, index));
    }

    private long sampleMatchingRows(Expression predicate, SSTableIndex index)
    {
        long sstableSampled = 0L;
        long intersectingSegRows = 0L;
        for (Segment segment : index.getSegments())
        {
            if (!segment.intersects(mergeRange))
                continue;
            intersectingSegRows += segment.metadata.numRows;
            V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) segment.getIndexSearcher();
            try
            {
                sstableSampled += searcher.sampleAutomatonSelectivity(predicate, queryContext);
            }
            catch (AbortedOperationException e)
            {
                throw e;
            }
            catch (IOException | RuntimeException | AssertionError e)
            {
                queryContext.addEstimateFailure();
                long allRows = segment.metadata.numRows;
                noSpamLogger.warn("Failed to estimate the number of rows of {} matching {}, assuming all its {} rows match",
                                  index, predicate, allRows, e);
                sstableSampled += allRows;
            }
        }
        return scaleRowCount(sstableSampled, intersectingSegmentRangeFraction(index.getSSTable(), intersectingSegRows));
    }

    /**
     * Adds up the rows that each memtable and sstable of the predicate's index is estimated to match, and records how
     * many of these the search merges: those with matches, but sstables whose keys don't overlap are read one after
     * another, like one.
     */
    long sumMatchingRows(Expression predicate, Plan.DataScope scope, ToLongFunction<MemtableIndex> memtableRows, ToLongFunction<SSTableIndex> sstableRows)
    {
        QueryView queryView = getQueryView(predicate.context).forScope(scope);
        long rowCount = 0;
        int memtables = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
        {
            long count = memtableRows.applyAsLong(index);
            rowCount += count;
            if (count > 0)
                memtables++;
        }

        List<SSTableIndex> sstables = new ArrayList<>();
        for (SSTableIndex index : queryView.sstableIndexes)
        {
            queryContext.checkpoint();
            long count = sstableRows.applyAsLong(index);
            rowCount += count;
            if (count > 0)
                sstables.add(index);
        }

        boolean isMerged = memtables > 0 || overlap(sstables);
        mergedKeySources.put(keyIteratorsKey(predicate, scope), isMerged ? memtables + sstables.size() : 1);
        return rowCount;
    }

    private static boolean overlap(List<SSTableIndex> indexes)
    {
        indexes.sort((a, b) -> a.getSegments().get(0).metadata.minKey.compareTo(b.getSegments().get(0).metadata.minKey));
        for (int i = 1; i < indexes.size(); i++)
        {
            List<Segment> previous = indexes.get(i - 1).getSegments();
            if (previous.get(previous.size() - 1).metadata.maxKey.compareTo(indexes.get(i).getSegments().get(0).metadata.minKey) >= 0)
                return true;
        }
        return false;
    }

    private double intersectingSegmentRangeFraction(SSTableReader sstable, long intersectingSegRows)
    {
        if (!scaleByRange || intersectingSegRows <= 0L)
            return 1.0;
        double inRangeRows = sstable.getTotalRows() * sstableRangeFraction(sstable);
        return Math.min(1.0, inRangeRows / intersectingSegRows);
    }

    @Override
    public long estimateDictionaryBytes(Expression predicate, Plan.DataScope scope)
    {
        if (queryViewsClosed || predicate == null || !predicate.context.isIndexed())
            return -1L;
        QueryView queryView;
        try
        {
            queryView = getQueryView(predicate.context).forScope(scope);
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            return -1L;
        }
        long bytes = 0L;
        for (SSTableIndex index : queryView.sstableIndexes)
        {
            queryContext.checkpoint();
            for (Segment segment : index.getSegments())
            {
                if (!segment.intersects(mergeRange))
                    continue;
                IndexSearcher searcher = segment.getIndexSearcher();
                if (searcher instanceof V10LiteralIndexSearcher)
                {
                    bytes += ((V10LiteralIndexSearcher) searcher).dictionaryBytes();
                }
                else
                {
                    SegmentMetadata.ComponentMetadata termsMeta = segment.metadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA);
                    if (termsMeta != null && termsMeta.length > 0L)
                        bytes += termsMeta.length;
                }
            }
        }
        return bytes > 0L ? bytes : -1L;
    }

    /**
     * Estimates the number of matching rows by consulting the terms histograms on the indexes.
     * This is faster but the histograms are not available on indexes before V6.
     */
    private long estimateMatchingRowCountUsingHistograms(Expression predicate, Plan.DataScope scope)
    {
        assert hasTermsHistograms(predicate.context, scope);

        List<Expression> ranges = predicate.searchedRanges();
        return sumMatchingRows(predicate, scope,
                               index -> sum(ranges, range -> estimateMemtableRows(range, index)),
                               index -> sum(ranges, range -> estimateSSTableRows(range, index)));
    }

    private static long sum(List<Expression> ranges, ToLongFunction<Expression> estimator)
    {
        long sum = 0;
        for (Expression range : ranges)
            sum += estimator.applyAsLong(range);
        return sum;
    }

    private long estimateMemtableRows(Expression predicate, MemtableIndex index)
    {
        long count = estimateOrAssumeAllRows(predicate, index, index::estimateMatchingRowsCount, index::getRowCount);
        return scaleRowCount(count, memtableRangeFraction);
    }

    private long estimateSSTableRows(Expression predicate, SSTableIndex index)
    {
        long count = estimateOrAssumeAllRows(predicate, index, e -> index.estimateMatchingRowsCount(e, queryContext, this::beforeSegmentEstimate), index::getRowCount);
        return scaleRowCount(count, sstableRangeFraction(index.getSSTable()));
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
        catch (AbortedOperationException e)
        {
            throw e;
        }
        catch (RuntimeException | AssertionError | FSReadError e)
        {
            return assumeAllRows(predicate, index, rowCount.getAsLong(), e);
        }
    }

    private long assumeAllRows(Object predicate, Object index, long allRows, Throwable failure)
    {
        queryContext.addEstimateFailure();
        noSpamLogger.warn("Failed to estimate the number of rows of {} matching {}, assuming all its {} rows match",
                          index, predicate, allRows, failure);
        return allRows;
    }

    /**
     * Legacy way of estimating predicate selectivity.
     * Runs the search on the index and returns the size of the iterator.
     * Caches the iterator for future use to avoid doing search twice.
     */
    private long estimateMatchingRowCountUsingIndex(Expression predicate, Plan.DataScope scope)
    {
        Pair<IndexContext, Pair<Expression, Plan.DataScope>> key = keyIteratorsKey(predicate, scope);

        // Reuse the iterator if we already built one, e.g. to detect unrepaired matches
        KeyRangeIterator iterator = Iterables.getFirst(keyIterators.get(key), null);
        if (iterator == null)
        {
            // For older indexes we don't have histograms, so we need to construct the iterator
            // and ask for the posting list size.
            iterator = buildIterator(predicate, scope);

            // We're not going to consume the iterator here, so memorize it for future uses.
            // It can be used when executing the plan.
            keyIterators.put(key, iterator);
        }

        mergedKeySources.put(key, iterator.mergedIterators());
        return scaleRowCount(iterator.getMaxKeys(), indexIteratorRangeFraction(predicate, scope));
    }

    private double indexIteratorRangeFraction(Expression predicate, Plan.DataScope scope)
    {
        if (!scaleByRange)
            return 1.0;
        QueryView queryView = getQueryView(predicate.context).forScope(scope);
        long intersectingTotal = 0L;
        long inRangeTotal = 0L;
        for (MemtableIndex index : queryView.memtableIndexes)
        {
            long rows = index.getRowCount();
            intersectingTotal += rows;
            inRangeTotal += rows;
        }
        for (SSTableIndex index : queryView.sstableIndexes)
        {
            long segRows = 0L;
            for (Segment segment : index.getSegments())
            {
                if (segment.intersects(mergeRange))
                    segRows += segment.metadata.numRows;
            }
            intersectingTotal += segRows;
            inRangeTotal += scaleRowCount(segRows, intersectingSegmentRangeFraction(index.getSSTable(), segRows));
        }
        return intersectingTotal > 0L ? Math.min(1.0, (double) inRangeTotal / intersectingTotal) : queryRangeFraction;
    }

    @Override
    public double estimateAnnSearchCost(Orderer orderer, int limit, long candidates)
    {
        Preconditions.checkArgument(limit > 0, "limit must be > 0");

        QueryView queryView = getOrderingQueryView();

        int memoryRerankK = orderer.rerankKFor(limit, VectorCompression.NO_COMPRESSION);
        double cost = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
        {
            // FIXME convert nodes visited to search cost
            int memtableCandidates = (int) Math.min(Integer.MAX_VALUE, candidates);
            cost += ((VectorMemtableIndex) index).estimateAnnNodesVisited(limit, memoryRerankK, memtableCandidates);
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
    public double estimateBM25Selectivity(Orderer ordering)
    {
        if (ordering == orderer && cachedBm25Selectivity >= 0.0)
            return cachedBm25Selectivity;

        long totalRows = planFactory.tableMetrics.rows;
        if (totalRows == 0 || queryViewsClosed)
            return 0.0;

        double result;
        if (ordering.usesMultiColumnBM25Engine() || ordering.isDisjunctiveBM25())
        {
            result = estimateMultiColumnBM25Selectivity(ordering, totalRows);
        }
        else
        {
            result = 1.0;
            for (ByteBuffer term : ordering.getQueryTerms())
                result *= estimateTermSelectivity(ordering.context, term, totalRows);
        }
        if (ordering == orderer)
            cachedBm25Selectivity = result;
        return result;
    }

    private boolean capsFilterThenSort()
    {
        if (orderer == null)
            return false;
        if (orderer.isANN())
            return true;
        if (orderer.isBM25())
            return !QueryView.Builder.isSingleKey(mergeRange);
        return ranges.size() == 1 && RangeUtil.coversFullRing(mergeRange);
    }

    private double estimateMultiColumnBM25Selectivity(Orderer orderer, long totalRows)
    {
        MultiColumnBM25Query query = orderer.getMultiColumnBM25Query();
        if (!query.hasAnyMatchableField())
            return 0.0;

        // Per-field scoring modes need enough words in one field, the others in all fields together.
        int fieldsTogether = query.isPerFieldMode() ? 1 : query.fieldCount();
        double missesAll = 1.0;
        for (int from = 0; from < query.fieldCount(); from += fieldsTogether)
        {
            if (!query.isFieldMatchable(from))
                continue;
            double[] words = new double[query.fieldWordCount(from)];
            for (int w = 0; w < words.length; w++)
            {
                double missesWord = 1.0;
                for (int f = from; f < from + fieldsTogether; f++)
                    missesWord *= 1.0 - estimateFormSelectivity(query.context(f), query.form(f, w), totalRows);
                words[w] = 1.0 - missesWord;
            }
            missesAll *= 1.0 - combineWordSelectivities(query, from, words);
        }
        return 1.0 - missesAll;
    }

    /**
     * Estimates the rows with enough of the words as if these were independent. If not all are needed, the estimate isn't
     * above the sum of those of the words, divided by how many a row needs.
     */
    private static double combineWordSelectivities(MultiColumnBM25Query query, int field, double[] words)
    {
        int minimum = query.fieldMinimumShouldMatch(field);
        boolean needsAll = minimum == query.typedWordCount(field);
        double hasAll = 1.0;
        double missesAll = 1.0;
        double sum = 0.0;
        for (int w = 0; w < words.length; w++)
        {
            hasAll *= words[w];
            missesAll *= 1.0 - words[w];
            sum += words[w] * query.multiplicity(field, w);
        }
        return needsAll ? hasAll : Math.min(1.0 - missesAll, sum / minimum);
    }

    /**
     * Estimates the rows with one of the terms of a word. For a pattern, these are the rows with a term that begins like
     * all of its matches, as only a search in the dictionary finds the matches.
     */
    private double estimateFormSelectivity(IndexContext context, @Nullable MultiColumnBM25Query.Form form, long totalRows)
    {
        if (form == null)
            return 0.0;
        if (form.hasPattern() && !form.pattern().isOneString())
            return estimatePrefixSelectivity(context, form.pattern().prefix(), totalRows);
        double missesAll = 1.0;
        List<ByteBuffer> terms = form.terms();
        for (int t = 0; t < terms.size(); t++)
            missesAll *= 1.0 - estimateTermSelectivity(context, terms.get(t), totalRows);
        return 1.0 - missesAll;
    }

    private double estimateTermSelectivity(IndexContext context, ByteBuffer term, long totalRows)
    {
        Expression expression = new Expression(context).add(Operator.ANALYZER_MATCHES, term);
        return Math.min(1.0, (double) estimateMatchingRowCount(expression, Plan.DataScope.ALL) / totalRows);
    }

    /**
     * Uses the terms histograms whatever {@code use_term_statistics} says, as the other way of estimating searches the
     * dictionary. Without histograms or a prefix, all rows are assumed to match.
     */
    private double estimatePrefixSelectivity(IndexContext context, byte[] prefix, long totalRows)
    {
        if (prefix.length == 0 || !hasTermsHistograms(context, Plan.DataScope.ALL))
            return 1.0;
        askForTermsDistributions(List.of(context));
        Expression expression = new Expression(context).add(Operator.LIKE_PREFIX, ByteBuffer.wrap(prefix));
        return Math.min(1.0, (double) estimateMatchingRowCountUsingHistograms(expression, Plan.DataScope.ALL) / totalRows);
    }

    @Override
    public int maxFilterThenSortKeys()
    {
        return capsFilterThenSort()
               ? configuredMaxFilterThenSortKeys()
               : Integer.MAX_VALUE;
    }

    @Override
    public boolean hasCompleteOrderIndex(Orderer ordering)
    {
        if (ordering.isANN() || ordering.isBM25() || ordering.context == null)
            return true;
        if (ordering == orderer && cachedCompleteOrderIndex != null)
            return cachedCompleteOrderIndex;
        boolean complete = !queryViewsClosed && !hasKnownIncompleteLiteralIndex(ordering.context);
        if (ordering == orderer)
            cachedCompleteOrderIndex = complete;
        return complete;
    }

    @Override
    public double queryRangeFraction()
    {
        return queryRangeFraction;
    }

    @Override
    public OrderedSSTables v10Bm25SSTables(Orderer ordering)
    {
        if (!ordering.isBM25() || QueryView.Builder.isSingleKey(mergeRange))
            return OrderedSSTables.NONE;
        if (ordering == orderer && cachedV10Bm25SSTables != null)
            return cachedV10Bm25SSTables;
        if (queryViewsClosed)
            return OrderedSSTables.NONE;
        QueryView view = getOrderingQueryView(ordering);
        int totalTables = view.sstableIndexes.size();
        int jaTables = 0;
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (!index.getVersion().onOrAfter(Version.ED))
            {
                jaTables = 0;
                break;
            }
            if (index.getVersion().onOrAfter(Version.JA))
                jaTables++;
        }
        OrderedSSTables counts = new OrderedSSTables(jaTables, totalTables);
        if (ordering == orderer)
            cachedV10Bm25SSTables = counts;
        return counts;
    }

    @Override
    public int mergedKeySources(Expression predicate, Plan.DataScope scope)
    {
        // null predicates, for example, have no estimate as they can match rows of all sstables
        return mergedKeySources.getOrDefault(keyIteratorsKey(predicate, scope), planFactory.tableMetrics.sstables);
    }

    @Override
    public OrderedSSTables v10FilteredOrderSSTables(Orderer ordering)
    {
        if (ordering.isANN() || ordering.isBM25() || ordering.isGeo())
            return OrderedSSTables.NONE;
        if (ordering == orderer && cachedV10OrderSSTables != null)
            return cachedV10OrderSSTables;
        if (queryViewsClosed)
            return OrderedSSTables.NONE;
        QueryView view = getOrderingQueryView(ordering);
        int totalTables = view.sstableIndexes.size();
        int jaTables = 0;
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (!index.getVersion().onOrAfter(Version.JA))
                continue;
            if (ordering.isLiteral() && !hasCompletePostings(ordering.context, index))
                continue;
            jaTables++;
        }
        OrderedSSTables counts = new OrderedSSTables(jaTables, totalTables);
        if (ordering == orderer)
            cachedV10OrderSSTables = counts;
        return counts;
    }

    private static boolean hasCompletePostings(IndexContext context, SSTableIndex index)
    {
        if (index.isEmpty())
            return true;
        List<Segment> segments = index.getSegments();
        if (segments.isEmpty())
            return false;
        for (Segment segment : segments)
        {
            if (!V10LiteralIndexSearcher.hasCompletePostings(context, segment.metadata))
                return false;
        }
        return true;
    }
}
