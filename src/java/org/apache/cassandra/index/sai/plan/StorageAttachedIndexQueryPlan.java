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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.V10CountingSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.CostCalculator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.DseReadGuard;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;

public class StorageAttachedIndexQueryPlan implements Index.CountingQueryPlan
{
    private static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexQueryPlan.class);
    private static final Comparator<SSTableIndex> SSTABLE_INDEX_ORDER =
        Comparator.comparing((SSTableIndex s) -> s.getSSTable().first)
                  .thenComparing(s -> s.getSSTable().last)
                  .thenComparing(s -> s.getSSTable().descriptor.id, SSTableIdFactory.COMPARATOR);

    public static final String UNSUPPORTED_NON_STRICT_OPERATOR =
    "Operator %s is only supported in intersections for reads that do not require replica reconciliation.";

    private final ColumnFamilyStore cfs;
    private final TableQueryMetrics queryMetrics;

    /**
     * postIndexFilter comprised by those expressions in the read command row filter that can't be handled by
     * {@link FilterTree#isSatisfiedBy(DecoratedKey, Unfiltered, Row)}. That includes expressions targeted
     * at {@link RowFilter.UserExpression}s like those used by RLAC.
     */
    private final RowFilter postIndexFilter;
    private final Set<Index> indexes;
    private final IndexFeatureSet indexFeatureSet;
    private final Orderer orderer;
    private final boolean usesIndexFiltering;
    // see Orderer#normalizingIndexes
    private final Set<IndexMetadata> normalizingIndexes;
    /** Of the custom expression, if there is one. */
    @Nullable
    private final KeyFilter.Source keyFilterSource;

    private StorageAttachedIndexQueryPlan(ColumnFamilyStore cfs,
                                          TableQueryMetrics queryMetrics,
                                          RowFilter filter,
                                          ImmutableSet<Index> indexes,
                                          @Nullable KeyFilter.Source keyFilterSource,
                                          IndexFeatureSet indexFeatureSet)
    {
        this.cfs = cfs;
        this.queryMetrics = queryMetrics;
        this.postIndexFilter = filter.restrict(RowFilter.Expression::isUserDefined);
        this.indexes = indexes;
        this.keyFilterSource = keyFilterSource;
        this.indexFeatureSet = indexFeatureSet;
        this.orderer = Orderer.from(cfs.getIndexManager(), filter);
        this.usesIndexFiltering = hasIndexFilters(filter, indexes);
        this.normalizingIndexes = normalizingIndexes(cfs, filter);
    }

    @Nullable
    public static StorageAttachedIndexQueryPlan create(ColumnFamilyStore cfs,
                                                       TableQueryMetrics queryMetrics,
                                                       Set<StorageAttachedIndex> allIndexes,
                                                       RowFilter rowFilter)
    {
        // collect the indexes that can be used with the provided row filter
        Set<StorageAttachedIndex> selectedIndexes = new HashSet<>();
        if (!selectedIndexes(rowFilter.root, allIndexes, selectedIndexes, rowFilter.indexHints, false))
            return null;

        // collect the features of the selected indexes, which include the version of the table
        IndexFeatureSet.Accumulator accumulator = new IndexFeatureSet.Accumulator();
        for (StorageAttachedIndex index : selectedIndexes)
            accumulator.accumulate(index.getIndexContext().indexFeatureSet());

        // the first index is the one that a message to a replica names, so it has to be one of this group
        ImmutableSet.Builder<Index> indexes = ImmutableSet.<Index>builder().addAll(selectedIndexes);
        Index ofExpression = rowFilter.customExpression == null ? null : cfs.indexManager.getIndex(rowFilter.customExpression.getTargetIndex());
        KeyFilter.Source keyFilterSource = ofExpression instanceof KeyFilter.Source ? (KeyFilter.Source) ofExpression : null;
        if (keyFilterSource != null)
            indexes.add(ofExpression);
        return new StorageAttachedIndexQueryPlan(cfs,
                                                 queryMetrics,
                                                 rowFilter,
                                                 indexes.build(),
                                                 keyFilterSource,
                                                 accumulator.complete());
    }

    @Override
    public CassandraException explainFailure(ReadFailureException failure, ReadCommand command)
    {
        return keyFilterSource == null ? failure : keyFilterSource.explainFailure(failure, command);
    }

    /**
     * Collects the indexes that can be used with the specified filtering tree without doing a full index scan.
     * </p>
     * The selected indexes are those that can satisfy at least one of the expressions of the filter, and that
     * aren't part of an OR operation that contains not indexed expressions, unless that OR operation is nested inside
     * an AND operation that has at least one indexed operation.
     * </p>
     * For example, for {@code x AND y} we can use any index in {@code x}, {@code y}, or both.
     * </p>
     * For {@code x OR y} we can't use a single index on {@code x} or {@code y} because we would need to do a full index
     * scan because of the unidexed expression. However, if both columns were indexed, we could use those two indexes.
     * </p>
     * For {@code (x OR y) AND z}, where {@code x} and {@code z} are indexed, we can use the index on {@code z}, even
     * though we will ignore the index on {@code x}.
     *
     * @param element a row filter tree node
     * @param allIndexes all the indexes in the index group
     * @param selectedIndexes the set of indexes where we'll add those indexes can be used with the specified expression
     * @param hints the user-provided index hints for the query, used to exclude indexes
     * @param isUnderOr whether the element is nested in an OR operation
     * @return {@code true} if this has collected any indexes, {@code false} otherwise
     */
    private static boolean selectedIndexes(RowFilter.FilterElement element,
                                           Set<StorageAttachedIndex> allIndexes,
                                           Set<StorageAttachedIndex> selectedIndexes,
                                           IndexHints hints,
                                           boolean isUnderOr)
    {
        if (element.isDisjunction()) // OR, all restrictions should have an index
        {
            Set<StorageAttachedIndex> orIndexes = new HashSet<>();
            for (RowFilter.Expression expression : element.expressions())
            {
                if (!selectedIndexes(Operation.Node.comparingWholeKeys(expression, true), allIndexes, orIndexes, hints))
                    return false;
            }
            for (RowFilter.FilterElement child : element.children())
            {
                if (!selectedIndexes(child, allIndexes, orIndexes, hints, true))
                    return false;
            }
            selectedIndexes.addAll(orIndexes);
            return !orIndexes.isEmpty();
        }
        else // AND, only one restriction needs to have an index
        {
            boolean hasIndex = false;
            for (RowFilter.Expression expression : element.expressions())
            {
                boolean matched = selectedIndexes(Operation.Node.comparingWholeKeys(expression, isUnderOr), allIndexes, selectedIndexes, hints);
                if (!matched && expression instanceof RowFilter.MultiColumnBm25Expression)
                    return false;
                hasIndex |= matched;
            }
            for (RowFilter.FilterElement child : element.children())
            {
                hasIndex |= selectedIndexes(child, allIndexes, selectedIndexes, hints, isUnderOr);
            }
            return hasIndex;
        }
    }

    /**
     * Collects the indexes that can be used with the specified expression.
     *
     * @param expression a row filter expression
     * @param allIndexes all the indexes in the index group
     * @param selectedIndexes the set of indexes where we'll add those indexes can be used with the specified expression
     * @param hints the user-provided index hints for the query, used to exclude indexes
     * @return {@code true} if this has collected any indexes, {@code false} otherwise
     */
    private static boolean selectedIndexes(RowFilter.Expression expression,
                                           Set<StorageAttachedIndex> allIndexes,
                                           Set<StorageAttachedIndex> selectedIndexes,
                                           IndexHints hints)
    {
        // we ignore user-defined expressions here because we don't have a way to translate their #isSatifiedBy
        // method, they will be included in the filter returned by QueryPlan#postIndexQueryFilter()
        if (expression.isUserDefined())
            return false;

        if (expression instanceof RowFilter.MultiColumnBm25Expression)
        {
            RowFilter.MultiColumnBm25Expression multi = (RowFilter.MultiColumnBm25Expression) expression;
            List<StorageAttachedIndex> found = new ArrayList<>(multi.columns().size());
            for (int i = 0; i < multi.columns().size(); i++)
            {
                ColumnMetadata col = multi.columns().get(i);
                Set<StorageAttachedIndex> colCandidates = new HashSet<>();
                for (StorageAttachedIndex index : allIndexes)
                {
                    if (index.supportsExpression(col, Operator.BM25))
                        colCandidates.add(index);
                }
                Optional<StorageAttachedIndex> best = hints.getBestIndexFor(colCandidates, p -> true, false);
                if (best.isEmpty())
                    return false;
                found.add(best.get());
            }
            selectedIndexes.addAll(found);
            return true;
        }

        // collect the indexes that support the specified expression
        Set<StorageAttachedIndex> candidates = new HashSet<>();
        for (StorageAttachedIndex index : allIndexes)
        {
            if (index.supportsExpression(expression))
            {
                candidates.add(index);
            }
        }

        // let the hints choose the best index from those supporting the expression
        Optional<StorageAttachedIndex> preferred = hints.getBestIndexFor(candidates, p -> true, expression.operator().prefersUnanalyzedIndex());
        preferred.ifPresent(selectedIndexes::add);

        return preferred.isPresent();
    }

    private static Set<IndexMetadata> normalizingIndexes(ColumnFamilyStore cfs, RowFilter filter)
    {
        for (RowFilter.Expression expression : filter.root.expressions())
        {
            if (!expression.tieBreakers().isEmpty())
                return Orderer.normalizingIndexes(cfs.getIndexManager(), expression, filter.indexHints);
        }
        return Collections.emptySet();
    }

    @Override
    public Set<Index> getIndexes()
    {
        return indexes;
    }

    @Override
    public boolean uses(IndexMetadata index)
    {
        return normalizingIndexes.contains(index) || Index.CountingQueryPlan.super.uses(index);
    }

    @Override
    public long getEstimatedResultRows()
    {
        return DatabaseDescriptor.getPrioritizeSAIOverLegacyIndex() ? Long.MIN_VALUE : Long.MAX_VALUE;
    }

    @Override
    public boolean supportsPartitionKeyIN()
    {
        return true;
    }

    @Override
    public boolean shouldEstimateInitialConcurrency()
    {
        return false;
    }

    /** A null consistency denotes internal execution, which reads only local data. */
    @Override
    public OptionalLong tryCount(PartitionRangeReadCommand command, @Nullable ReadExecutionController local,
                                 @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                 ToLongFunction<PartitionRangeReadCommand> read)
    {
        if (indexes.size() != 1 || isTopK() || !command.limits().isUnlimited()
            || command.dataRange().isPaging() || !command.dataRange().isUnrestricted(command.metadata())
            || command.metadata().hasStaticColumns() || command.metadata().rowPurger() != RowPurger.PURGE_EMPTY_ROWS)
            return OptionalLong.empty();

        StorageAttachedIndex index = (StorageAttachedIndex) getFirst();
        IndexContext context = index.getIndexContext();
        if (!V10OnDiskFormat.supportsCount(context) || cfs.metadata().getDroppedColumn(context.getDefinition().name.bytes) != null
            || cfs.indexManager.getIndex(index.getIndexMetadata()) != index || !allIndexesQueryable())
            return OptionalLong.empty();

        RowFilter.FilterElement filter = command.rowFilter().root;
        if (filter.isDisjunction() || !filter.children().isEmpty() || filter.expressions().isEmpty())
            return OptionalLong.empty();

        Expression expression = countExpression(filter.expressions(), context);
        if (expression == null || (consistency != null && !readsOnlyLocalData(command, consistency)))
            return OptionalLong.empty();

        try (ReadExecutionController controller = executionController(command, consistency))
        {
            return countLocal(command, expression, consistency, requestTime);
        }
    }

    /** An internal execution, which a read at NODE_LOCAL also is, already has a controller. */
    @Nullable
    static ReadExecutionController executionController(PartitionRangeReadCommand command, @Nullable ConsistencyLevel consistency)
    {
        return consistency == null || consistency == ConsistencyLevel.NODE_LOCAL ? null : command.executionController();
    }

    public static boolean readsOnlyLocalData(PartitionRangeReadCommand command, ConsistencyLevel consistency)
    {
        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return true;

        if (consistency.isSerialConsistency() || DatabaseDescriptor.getPartitionDenylistEnabled()
            || StorageProxy.queryTracker() != QueryInfoTracker.NOOP)
            return false;

        DseReadGuard.checkReadCommand(command);
        Iterator<ReplicaPlan.ForRangeRead> plans = RangeCommands.rangePlans(command, consistency);
        boolean sawAny = false;
        while (plans.hasNext())
        {
            sawAny = true;
            ReplicaPlan.ForRangeRead plan = plans.next();
            if (plan.contacts().size() != 1 || !plan.contacts().get(0).isSelf() || !plan.contacts().get(0).isFull())
                return false;
        }
        return sawAny;
    }

    /**
     * Returns the expression whose postings are exactly the rows that match all the predicates, or {@code null} if the
     * index can't tell.
     */
    @Nullable
    static Expression countExpression(List<RowFilter.Expression> predicates, IndexContext context)
    {
        Expression expression = new Expression(context);
        for (RowFilter.Expression predicate : predicates)
        {
            Operator op = predicate.operator();
            if (!(predicate instanceof RowFilter.SimpleExpression) || context.getDefinition().compareTo(predicate.column()) != 0
                || predicate.analyzer() != null || (op != Operator.EQ && (!op.isSlice() || context.isLiteral()))
                || !V10OnDiskFormat.hasExactOrder(context.getValidator(), predicate.getIndexValue()))
                return null;

            if (op == Operator.EQ)
                return predicates.size() == 1 ? expression.add(op, predicate.getIndexValue()) : null;

            boolean lower = op == Operator.GT || op == Operator.GTE;
            if (lower ? expression.lower != null : expression.upper != null)
                return null;
            expression.add(op, predicate.getIndexValue());
        }
        return expression;
    }

    private OptionalLong countLocal(PartitionRangeReadCommand command, Expression expression,
                                    @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime)
    {
        View view = cfs.getTracker().getView();
        if (!hasOnlySSTables(view))
            return OptionalLong.empty();

        // Flush and compaction publish the table and index views separately. Match the readers by identity.
        org.apache.cassandra.index.sai.view.View indexView = expression.context.getView();
        if (!indexView.reference())
            return OptionalLong.empty();
        try
        {
            List<SSTableIndex> ordered = exactIndexes(view, indexView);
            if (ordered == null)
                return OptionalLong.empty();

            RowCount count = new RowCount(ordered, expression);
            runCount(count, cfs, queryMetrics, command, consistency, requestTime);
            return OptionalLong.of(count.rows);
        }
        finally
        {
            indexView.release();
        }
    }

    static boolean hasOnlySSTables(View view)
    {
        for (Memtable memtable : view.getAllMemtables())
            if (!memtable.isClean())
                return false;

        return !view.liveSSTables().isEmpty() && !Guardrails.saiSSTableIndexesPerQuery.triggersOn(view.liveSSTables().size(), null);
    }

    /**
     * Returns the indexes of all the SSTables in token order, if no two of them can have the same partition, each row
     * is live and the postings are exactly the rows that have a value, or {@code null} otherwise.
     */
    @Nullable
    static List<SSTableIndex> exactIndexes(View view, org.apache.cassandra.index.sai.view.View indexView)
    {
        List<SSTableIndex> ordered = new ArrayList<>(indexView.getIndexes());
        if (ordered.size() != view.liveSSTables().size())
            return null;

        ordered.sort(SSTABLE_INDEX_ORDER);
        DecoratedKey last = null;
        for (SSTableIndex index : ordered)
        {
            SSTableReader reader = index.getSSTable();
            if (index.getVersion() != Version.JA || index.isEmpty() || view.getLiveSSTable(reader.getDataFile().name()) != reader
                || reader.openReason != SSTableReader.OpenReason.NORMAL || reader.getDataFileSliceDescriptor().exists()
                || reader.mayHaveTombstones() || reader.getMaxTTL() != Cell.NO_TTL
                || (last != null && last.compareTo(reader.first) >= 0))
                return null;
            last = reader.last;
            for (Segment segment : index.getSegments())
            {
                String exact = segment.metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).attributes.get(V10OnDiskFormat.EXACT_COUNT);
                if (!"1".equals(exact))
                    return null;
            }
        }
        return ordered;
    }

    /** A count from the indexes of SSTables. */
    public static abstract class IndexCount
    {
        /** The index that is being read, which an error names in the log. */
        SSTableIndex current;

        protected abstract void run(QueryContext context) throws IOException;

        protected boolean isComplete()
        {
            return true;
        }
    }

    private static class RowCount extends IndexCount
    {
        private final List<SSTableIndex> indexes;
        private final Expression expression;
        private long rows;

        private RowCount(List<SSTableIndex> indexes, Expression expression)
        {
            this.indexes = indexes;
            this.expression = expression;
        }

        @Override
        protected void run(QueryContext context) throws IOException
        {
            for (SSTableIndex index : indexes)
            {
                current = index;
                context.addSstablesHit(1);
                for (Segment segment : index.getSegments())
                {
                    context.addSegmentsHit(1);
                    rows += ((V10CountingSearcher) segment.getIndexSearcher()).count(expression, context);
                }
            }
        }
    }

    /**
     * Runs a count in place of the given read, with the timeout, metrics, sensors and errors of a range read.
     */
    public static void runCount(IndexCount count, ColumnFamilyStore cfs, @Nullable TableQueryMetrics queryMetrics, PartitionRangeReadCommand command,
                                @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime)
    {
        long startNanos = Clock.Global.nanoTime();
        if (consistency != null)
            command.setMonitoringTime(requestTime.baseTimeNanos(), false,
                                      DatabaseDescriptor.getAggregationRpcTimeout(TimeUnit.NANOSECONDS),
                                      DatabaseDescriptor.getSlowQueryTimeout(TimeUnit.NANOSECONDS));

        ClientRangeRequestMetrics rangeMetrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace).rangeMetrics;
        QueryContext context = new QueryContext(command);
        try
        {
            count.run(context);
            context.checkpoint();
            if (!count.isComplete())
                return;
            if (consistency != null)
            {
                command.complete();
                trackSensors(command, Clock.Global.nanoTime() - startNanos);
            }
            if (queryMetrics != null)
                queryMetrics.recordCountPushdown();
        }
        catch (Throwable t)
        {
            // the chunk cache wraps the failure of a read that another thread has begun
            if (Throwables.isCausedBy(t, AbortedOperationException.class))
            {
                if (consistency == null)
                    throw Throwables.throwAsUncheckedException(t);
                rangeMetrics.timeouts.mark();
                ReadTimeoutException timeout = new ReadTimeoutException(consistency);
                StorageProxy.logRequestException(timeout, Collections.singleton(command));
                throw timeout;
            }
            if (!Throwables.anyCauseMatches(t, c -> c instanceof IOException || c instanceof CorruptSSTableException || c instanceof FSReadError))
            {
                if (consistency != null && !count.isComplete())
                    rangeMetrics.failures.mark();
                throw Throwables.throwAsUncheckedException(t);
            }

            if (count.current == null)
                logger.error("Failed to count the rows of {}", command.metadata(), t);
            else
                logger.error(count.current.getIndexContext().logMessage("Failed to count the rows of the index of SSTable {}"),
                             count.current.getSSTable().getFilename(), t);
            JVMStabilityInspector.inspectThrowable(t);
            if (consistency == null)
                throw Throwables.throwAsUncheckedException(t);
            rangeMetrics.failures.mark();
            throw new ReadFailureException(consistency, 0, 1, false,
                                           Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.forException(t)));
        }
        finally
        {
            if (queryMetrics != null)
                queryMetrics.record(context, command);
            if (consistency != null && count.isComplete())
            {
                long latency = Clock.Global.nanoTime() - requestTime.startedAtNanos();
                rangeMetrics.executionTimeMetrics.addNano(latency);
                rangeMetrics.serviceTimeMetrics.addNano(latency);
                cfs.metric.coordinatorScanLatency.update(latency, TimeUnit.NANOSECONDS);
            }
        }
    }

    /** Sets the sensors that a range read has. The bytes read stay 0, as they are those of the rows. */
    private static void trackSensors(PartitionRangeReadCommand command, long executionTimeNanos)
    {
        RequestSensors sensors = StorageProxy.startRangeReadSensors(command);
        sensors.incrementSensor(Context.from(command), Type.READ_EXECUTION_TIME, executionTimeNanos);
        CostCalculator.populateCostSensors(sensors);
    }

    @Override
    public StorageAttachedIndexSearcher searcherFor(ReadCommand command)
    {
        if (!isOrderingSupported())
            throw new FeatureNeedsIndexRebuildException(orderingNotSupportedMessage());

        return new StorageAttachedIndexSearcher(cfs,
                                                queryMetrics,
                                                command,
                                                command instanceof SortedReadCommand ? orderer.after(((SortedReadCommand) command).after()) : orderer,
                                                indexFeatureSet);
    }

    @Override
    public SortedOrder sortedOrder()
    {
        return orderer.columnOrder();
    }

    /**
     * Called on coordinator after merging replica responses before returning to client
     */
    @Override
    public Function<PartitionIterator, PartitionIterator> postProcessor(ReadCommand command)
    {
        if (!isTopK())
            return partitions -> partitions;

        // in case of top-k query, filter out rows that are not actually global top-K
        return partitions -> {
            TopKProcessor topKProcessor;
            try
            {
                topKProcessor = new TopKProcessor(command);
            }
            catch (Throwable t)
            {
                // the index may have been dropped since the rows were read
                FileUtils.closeQuietly(partitions);
                throw t;
            }
            return topKProcessor.reorder(keyFilterSource == null ? partitions : keyFilterSource.explainFailures(partitions, command));
        };
    }

    /**
     * @return a filter with all the expressions that are user-defined
     */
    @Override
    public RowFilter postIndexQueryFilter()
    {
        return postIndexFilter;
    }

    @Override
    public boolean supportsMultiRangeReadCommand()
    {
        return true;
    }

    /**
     * Replicas relax the filtering of reads whose row filter isn't strict, unless they are top-K queries, which always
     * filter strictly (see {@code QueryController#usesStrictFiltering}).
     */
    @Override
    public boolean returnsCandidatesForNonStrictFilters()
    {
        return !isTopK();
    }

    @Override
    public boolean isTopK()
    {
        return orderer != null;
    }

    /**
     * Validates the command against the indexes, and rejects an ordering that the replicas would reject (see
     * {@link #isOrderingSupported}). This only sees the indexes of this node, so replicas check it too.
     * <p>
     * If an index isn't queryable (for example a vector index that couldn't be built with the current version), the
     * replicas report that instead, so we don't check it here.
     */
    @Override
    public void validate(ReadCommand command) throws InvalidRequestException
    {
        Index.CountingQueryPlan.super.validate(command);
        validatePatterns(command.rowFilter().root(), command.rowFilter().indexHints);

        if (!isOrderingSupported() && allIndexesQueryable())
            throw new InvalidRequestException(orderingNotSupportedMessage());

        // Analyzes the query, which refuses one with too many words or expansions.
        if (orderer != null && (orderer.usesMultiColumnBM25Engine() || orderer.isDisjunctiveBM25()))
            orderer.getMultiColumnBM25Query();
    }

    /**
     * Whether the rows can be ordered by the values of a column. Memtable and SSTable indexes that aren't row-aware
     * (on-disk format version {@link Version#AA}) only have partition keys, so in a table with clustering columns they
     * can't say which row of a partition has each value. One among those of the query is enough. {@link QueryController}
     * checks the scored orderings, which need more of the table's version.
     */
    private boolean isOrderingSupported()
    {
        if (orderer == null || orderer.isANN() || orderer.isBM25() || !cfs.metadata().hasClustering())
            return true;

        for (Index index : indexes)
        {
            if (((StorageAttachedIndex) index).getIndexContext().hasPartitionAwareIndex())
                return false;
        }
        return true;
    }

    private String orderingNotSupportedMessage()
    {
        return String.format(QueryController.ORDERING_NEEDS_ROW_AWARE_INDEXES, orderer.getIndexName(), Version.ROW_AWARE_EARLIEST);
    }

    private boolean allIndexesQueryable()
    {
        for (Index index : indexes)
        {
            if (!cfs.indexManager.isIndexQueryable(index))
                return false;
        }
        return true;
    }

    /**
     * Rejects a LIKE suffix or contains literal that the replicas search with an automaton, if the automaton can't be
     * compiled. Filtering compares the bytes of such a literal (see Expression#isSatisfiedBy), so the coordinator only
     * checks the LIKE patterns with inner wildcards (see LikeRestriction#addToRowFilter).
     */
    private void validatePatterns(RowFilter.FilterElement element, IndexHints hints)
    {
        if (element.isDisjunction() && !searchesIndexes(element, hints, true))
            return;

        for (RowFilter.Expression expression : element.expressions())
        {
            Operator operator = expression.operator() == null ? null : expression.operator().withoutNegation();
            if (operator != Operator.LIKE_SUFFIX && operator != Operator.LIKE_CONTAINS)
                continue;

            Optional<StorageAttachedIndex> index = cfs.indexManager.getBestIndexFor(expression, hints, StorageAttachedIndex.class);
            if (index.isEmpty())
                continue;

            ByteBuffer literal = Operation.analyzeLiteral(index.get().getIndexContext().getQueryAnalyzerFactory(), expression.getIndexValue());
            if (literal != null)
                LikePatterns.forPatternOperator(operator, literal, expression.column().name);
        }
        for (RowFilter.FilterElement child : element.children())
            validatePatterns(child, hints);
    }

    /**
     * Whether the replicas search the indexes of an element, as they decide it on the tree they build from it (see
     * Operation.Node#usesIndexes): a conjunction with an expression an index serves, or a disjunction whose expressions
     * an index all serve and whose nested operations all search the indexes. Unlike {@link #selectedIndexes}, an IN is
     * judged as the equalities to its elements, which is how the replicas search it.
     */
    private boolean searchesIndexes(RowFilter.FilterElement element, IndexHints hints, boolean isUnderOr)
    {
        if (element.isDisjunction())
        {
            if (element.expressions().isEmpty() && element.children().isEmpty())
                return false;
            for (RowFilter.Expression expression : element.expressions())
                if (!searchesIndex(Operation.Node.comparingWholeKeys(expression, true), hints))
                    return false;
            for (RowFilter.FilterElement child : element.children())
                if (!searchesIndexes(child, hints, true))
                    return false;
            return true;
        }

        for (RowFilter.Expression expression : element.expressions())
            if (searchesIndex(Operation.Node.comparingWholeKeys(expression, isUnderOr), hints))
                return true;
        for (RowFilter.FilterElement child : element.children())
            if (searchesIndexes(child, hints, isUnderOr))
                return true;
        return false;
    }

    private boolean searchesIndex(RowFilter.Expression expression, IndexHints hints)
    {
        if (expression.isUserDefined())
            return false;

        if (expression.operator() == Operator.IN)
        {
            // an IN without elements matches nothing, which needs no index
            expression = Operation.Node.firstInElement(expression);
            if (expression == null)
                return true;
        }
        return cfs.indexManager.getBestIndexFor(expression, hints, StorageAttachedIndex.class).isPresent();
    }

    @Override
    public boolean isBM25()
    {
        return orderer != null && orderer.isBM25();
    }

    @Override
    public boolean usesIndexFiltering()
    {
        return usesIndexFiltering;
    }

    public static boolean hasIndexFilters(RowFilter filter, Set<Index> indexes)
    {
        for (RowFilter.Expression e : filter.expressions())
        {
            for (Index index : indexes)
            {
                if (index.supportsExpression(e) && !Orderer.isFilterExpressionOrderer(e))
                    return true;
            }
        }
        return false;
    }
}
