/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.exceptions.ReadAbortException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.CostCalculator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.SensorsFactory;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.AggregationQueryPager;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Coordinator pass-through executor that serves pre-planned [TrieReadPlan.NativePlan] queries directly as
/// [ResultMessage.TrieRows], or as encoded [ResultMessage.Rows] for other clients, without materializing intermediate
/// `PartitionIterator` or `ResultSet` rows.
public final class TrieNativeReadExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(TrieNativeReadExecutor.class);

    private TrieNativeReadExecutor()
    {
    }

    /// Executes a pre-planned [TrieReadPlan.NativePlan] and returns [ResultMessage.TrieRows] or [ResultMessage.Rows].
    /// Returns `null` only if rare runtime contention or a rolling-schema drop mismatch requires legacy execution.
    @Nullable
    public static ResultMessage<?> execute(TrieReadPlan.NativePlan plan, Dispatcher.RequestTime requestTime)
    {
        if (plan.mode == TrieReadPlan.NativeMode.EMPTY)
        {
            return plan.returnsTrieRows
                   ? new ResultMessage.TrieRows(resultMetadata(plan), plan.projection.layout, Collections.emptyList())
                   : new ResultMessage.Rows(new ResultSet(resultMetadata(plan)));
        }

        TableMetadata table = plan.table;
        ConsistencyLevel cl = plan.consistencyLevel;
        ReadQuery query = plan.query;
        boolean isSingle = plan.isSingle;

        if (isSingle)
            StorageProxy.checkSinglePartitionReadGates((SinglePartitionReadCommand.Group) query, cl);
        else
            StorageProxy.checkRangeReadGates((PartitionRangeReadCommand) query);

        RequestSensors previousSensors = RequestTracker.instance.get();
        RequestSensors requestSensors = SensorsFactory.instance.createRequestSensors(Set.of(table.keyspace));
        Context tableContext = Context.from(table);
        requestSensors.registerSensor(tableContext, Type.READ_BYTES);
        requestSensors.registerSensor(tableContext, Type.READ_EXECUTION_TIME);
        Context requestContext = Context.from(requestSensors);
        requestSensors.registerSensor(requestContext, Type.READ_COST);
        requestSensors.registerSensor(requestContext, Type.TOTAL_COST);
        RequestTracker.instance.set(requestSensors);

        QueryInfoTracker.ReadTracker readTracker = isSingle
            ? StorageProxy.queryTracker().onRead(plan.state.getClientState(), table, ((SinglePartitionReadCommand.Group) query).queries, cl)
            : StorageProxy.queryTracker().onRangeRead(plan.state.getClientState(), table, (PartitionRangeReadCommand) query, cl);

        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(table.keyspace);
        long startNanos = Clock.Global.nanoTime();
        boolean fellBack = false;
        boolean errored = false;
        List<TrieReadResponse.TrieDataResponse> rawSegments = null;
        List<ResultMessage.TrieRows.Segment> wireSegments = null;
        boolean returnedTrieRows = false;
        try
        {
            int[] rowOrder = null;
            switch (plan.mode)
            {
                case TOP_K_SINGLE:
                {
                    TrieReadResult topK = TrieCoordinatorExecutor.executeSinglePartition(plan.topKSinglePlan, requestTime, readTracker);
                    rawSegments = topK == null ? null : topK.segments();
                    rowOrder = topK == null ? null : topK.rowOrder();
                    break;
                }
                case TOP_K_RANGE:
                {
                    TrieReadResult topK = TrieCoordinatorExecutor.executeTopKRange(plan.topKRangePlan, requestTime, readTracker);
                    rawSegments = topK == null ? null : topK.segments();
                    rowOrder = topK == null ? null : topK.rowOrder();
                    break;
                }
                case SINGLE_PARTITION_GROUP:
                case COUNT:
                    rawSegments = executeSinglePartitionGroup(plan, requestTime, readTracker);
                    break;
                case RANGE:
                    rawSegments = executeRange(plan, requestTime, readTracker);
                    break;
                default:
                    throw new IllegalStateException("Unexpected native read plan mode: " + plan.mode);
            }

            if (rawSegments == null)
            {
                fellBack = true;
                return null;
            }

            // Guard against lagging-replica pre-drop cells when coordinator has dropped columns: require schema match.
            UUID coordSchemaVer = TrieReadMergeResolver.tableSchemaVersion(table);
            if (!table.droppedColumns.isEmpty())
            {
                for (int i = 0; i < rawSegments.size(); i++)
                {
                    if (!coordSchemaVer.equals(rawSegments.get(i).tableSchemaVersion))
                    {
                        fellBack = true;
                        return null;
                    }
                }
            }

            if (plan.mode == TrieReadPlan.NativeMode.COUNT)
            {
                recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
                return countResult(plan, rawSegments.get(0));
            }

            if (readTracker != QueryInfoTracker.ReadTracker.NOOP)
                reportRows(plan, rawSegments, readTracker);

            int duplicateProjectionFactor = computeDuplicateProjectionFactor(plan.projection.columns);

            // Wire TRIE_ROWS segments share the bytes of the raw TrieDataResponse segments; ROWS are encoded from them.
            TrieRowsEncoder encoder = null;
            if (plan.returnsTrieRows)
                wireSegments = new ArrayList<>(rawSegments.size());
            else
                encoder = new TrieRowsEncoder(table, plan.projection.columns, plan.options.getProtocolVersion(), rowOrder != null);
            int totalRows = 0;
            long totalProjectedBytes = 0L;
            TrieReadResponse.TrieDataResponse lastWithRows = null;

            for (int i = 0; i < rawSegments.size(); i++)
            {
                TrieReadResponse.TrieDataResponse rsp = rawSegments.get(i);
                if (rsp.rowCount == 0)
                    continue;

                totalRows += rsp.rowCount;
                totalProjectedBytes += estimateProjectedSegmentBytes(rsp, duplicateProjectionFactor);
                lastWithRows = rsp;
                if (encoder == null)
                    wireSegments.add(buildWireSegment(plan.projection.columns, rsp, rowOrder));
                else
                    encoder.add(rsp);
            }

            if (encoder == null)
                enforceCoordinatorReadSize(table, plan.options, plan.restrictions, totalRows, totalProjectedBytes);

            ResultSet.ResultMetadata resultMetadata = resultMetadata(plan);
            if (plan.isPaging && lastWithRows != null)
            {
                int newRemaining = plan.userLimit == DataLimits.NO_LIMIT
                                   ? DataLimits.NO_LIMIT
                                   : Math.max(0, plan.remainingGlobal - totalRows);
                boolean hitPageLimit = plan.pageSize.getUnit() == PageSize.PageUnit.ROWS && totalRows >= plan.pageSize.getSize();
                if (hitPageLimit && newRemaining > 0)
                {
                    PagingState nextPaging = buildNextPagingState(table,
                                                                  query,
                                                                  lastWithRows,
                                                                  newRemaining,
                                                                  plan.userPerPartitionLimit,
                                                                  plan.incomingPaging,
                                                                  plan.options.getProtocolVersion());
                    if (nextPaging != null)
                        resultMetadata.setHasMorePages(nextPaging);
                }
            }

            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            ClientRequestSizeMetrics.recordReadResponseMetrics(totalRows, plan.restrictions, plan.selection);
            if (encoder != null)
                return new ResultMessage.Rows(new ResultSet(resultMetadata, encoder.build(rowOrder)));
            ResultMessage.TrieRows result = new ResultMessage.TrieRows(resultMetadata, plan.projection.layout, wireSegments);
            returnedTrieRows = true;
            return result;
        }
        catch (UnavailableException e)
        {
            if (isSingle)
            {
                metrics.readMetrics.unavailables.mark();
                metrics.readMetricsForLevel(cl).unavailables.mark();
                StorageProxy.logRequestException(e, ((SinglePartitionReadCommand.Group) query).queries);
            }
            else
            {
                metrics.rangeMetrics.unavailables.mark();
                StorageProxy.logRequestException(e, Collections.singleton((PartitionRangeReadCommand) query));
            }
            errored = true;
            readTracker.onError(e);
            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            throw e;
        }
        catch (ReadTimeoutException e)
        {
            if (isSingle)
            {
                metrics.readMetrics.timeouts.mark();
                metrics.readMetricsForLevel(cl).timeouts.mark();
                StorageProxy.logRequestException(e, ((SinglePartitionReadCommand.Group) query).queries);
            }
            else
            {
                metrics.rangeMetrics.timeouts.mark();
                StorageProxy.logRequestException(e, Collections.singleton((PartitionRangeReadCommand) query));
            }
            errored = true;
            readTracker.onError(e);
            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            throw e;
        }
        catch (ReadAbortException e)
        {
            if (isSingle)
                StorageProxy.recordReadRegularAbort(cl, e, metrics);
            else
                metrics.rangeMetrics.markAbort(e);
            errored = true;
            readTracker.onError(e);
            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            throw e;
        }
        catch (ReadFailureException e)
        {
            if (isSingle)
            {
                metrics.readMetrics.failures.mark();
                metrics.readMetricsForLevel(cl).failures.mark();
            }
            else
            {
                metrics.rangeMetrics.failures.mark();
            }
            errored = true;
            readTracker.onError(e);
            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            throw e;
        }
        finally
        {
            releaseDataResponses(rawSegments);
            if (!returnedTrieRows)
                releaseWireSegments(wireSegments);
            if (fellBack)
            {
                RequestTracker.instance.set(previousSensors);
                readTracker.onDone();
            }
            else if (errored)
            {
                CostCalculator.populateCostSensors(requestSensors);
            }
            else
            {
                try
                {
                    try
                    {
                        CostCalculator.populateCostSensors(requestSensors);
                    }
                    finally
                    {
                        readTracker.onDone();
                    }
                }
                catch (Throwable t)
                {
                    if (returnedTrieRows)
                        releaseWireSegments(wireSegments);
                    throw t;
                }
            }
        }
    }

    /// Decodes the partitions and rows in the given segments for the tracker, which wants them in the form of the existing read path.
    private static void reportRows(TrieReadPlan.NativePlan plan, List<TrieReadResponse.TrieDataResponse> segments, QueryInfoTracker.ReadTracker readTracker)
    {
        ReadCommand command = plan.isSingle ? ((SinglePartitionReadCommand.Group) plan.query).queries.get(0) : (PartitionRangeReadCommand) plan.query;
        for (int i = 0; i < segments.size(); i++)
            segments.get(i).retain();
        try (PartitionIterator rows = new TrieReadResult(command, plan.table, segments).toPartitionIterator(readTracker))
        {
            PartitionIterators.consume(PartitionIterators.filteredRowTrackingIterator(rows, readTracker::onFilteredPartition, readTracker::onFilteredRow, readTracker::onFilteredRow));
        }
    }

    /// Counts the rows of the partition that `query` reads, in pages like [AggregationQueryPager]. The replicas don't return the
    /// rows if a single one is read. Returns null if the query has to be executed in another way.
    @Nullable
    public static ResultMessage.Rows executeCount(TableMetadata table,
                                                  Selection selection,
                                                  StatementRestrictions restrictions,
                                                  ReadQuery query,
                                                  QueryState state,
                                                  QueryOptions options,
                                                  Dispatcher.RequestTime requestTime)
    {
        long timeoutNanos = DatabaseDescriptor.getAggregationRpcTimeout(TimeUnit.NANOSECONDS);
        long count = 0;
        PagingState paging = null;
        do
        {
            AggregationQueryPager.checkTimeout(requestTime.baseTimeNanos(), timeoutNanos, options.getConsistency());
            TrieReadPlan.NativePlan plan = TrieReadPlan.planCount(table, selection, restrictions, query, state, options, paging);
            ResultMessage.Rows page = plan == null ? null : (ResultMessage.Rows) execute(plan, Dispatcher.RequestTime.forImmediateExecution());
            if (page == null)
                return null;
            count += LongType.instance.compose(page.result.rows.get(0).get(0));
            paging = page.result.metadata.getPagingState();
        }
        while (paging != null);
        return new ResultMessage.Rows(countResultSet(selection, count));
    }

    /// The number of rows in the response, with the paging state to continue after them if there are more.
    private static ResultMessage.Rows countResult(TrieReadPlan.NativePlan plan, TrieReadResponse.TrieDataResponse rsp)
    {
        ResultSet result = countResultSet(plan.selection, rsp.rowCount);
        if (rsp.hasMoreData())
            result.metadata.setHasMorePages(buildNextPagingState(plan.table,
                                                                 plan.query,
                                                                 rsp,
                                                                 DataLimits.NO_LIMIT,
                                                                 DataLimits.NO_LIMIT,
                                                                 plan.incomingPaging,
                                                                 plan.options.getProtocolVersion()));
        return new ResultMessage.Rows(result);
    }

    private static ResultSet countResultSet(Selection selection, long count)
    {
        ResultSet result = new ResultSet(selection.getResultMetadata().copy());
        result.addRow(Collections.singletonList(LongType.instance.decompose(count)));
        return result;
    }

    @Nullable
    private static List<TrieReadResponse.TrieDataResponse> executeSinglePartitionGroup(TrieReadPlan.NativePlan plan,
                                                                                       Dispatcher.RequestTime requestTime,
                                                                                       QueryInfoTracker.ReadTracker readTracker)
    {
        List<TrieReadPlan.SinglePartitionPlan> spPlans = plan.singlePartitionPlans;
        int n = spPlans.size();
        if (n == 0)
            return Collections.emptyList();

        List<TrieReadResponse.TrieDataResponse> out = new ArrayList<>(n);
        if (n == 1)
        {
            TrieReadResult res = TrieCoordinatorExecutor.executeSinglePartition(spPlans.get(0), requestTime, readTracker);
            if (res == null)
                return null;
            out.addAll(res.segments());
            return out;
        }

        int remainingRows = plan.effectiveLimits.count();
        boolean unclustered = plan.table.comparator.size() == 0;
        int perPart = plan.userPerPartitionLimit;
        int idx = 0;

        try
        {
            while (idx < n && (remainingRows == DataLimits.NO_LIMIT || remainingRows > 0))
            {
                int batchSize = computeConcurrentPartitionBatchSize(n - idx, remainingRows, unclustered, perPart);
                if (batchSize <= 1)
                {
                    TrieReadPlan.SinglePartitionPlan sp = updateSingleLimitIfNeeded(spPlans.get(idx), remainingRows, plan.effectiveLimits.perPartitionCount(), idx == 0 && plan.incomingPaging != null);
                    TrieReadResult res = TrieCoordinatorExecutor.executeSinglePartition(sp, requestTime, readTracker);
                    if (res == null)
                    {
                        releaseDataResponses(out);
                        return null;
                    }
                    for (int s = 0; s < res.segments().size(); s++)
                    {
                        TrieReadResponse.TrieDataResponse seg = res.segments().get(s);
                        out.add(seg);
                        if (remainingRows != DataLimits.NO_LIMIT)
                            remainingRows -= seg.rowCount;
                    }
                    idx++;
                    continue;
                }

                TrieCoordinatorExecutor.AsyncSinglePartitionRead[] batch = new TrieCoordinatorExecutor.AsyncSinglePartitionRead[batchSize];
                try
                {
                    for (int b = 0; b < batchSize; b++)
                    {
                        TrieReadPlan.SinglePartitionPlan sp = updateSingleLimitIfNeeded(
                            spPlans.get(idx + b), remainingRows, plan.effectiveLimits.perPartitionCount(), (idx + b) == 0 && plan.incomingPaging != null);
                        batch[b] = TrieCoordinatorExecutor.startSinglePartition(sp, requestTime, readTracker, b == batchSize - 1);
                    }
                    for (int b = 0; b < batchSize; b++)
                        batch[b].maybeSpeculate();
                    for (int b = 0; b < batchSize; b++)
                    {
                        TrieDataResolver.ResolvedRead resolved = batch[b].awaitResolved(false);
                        if (resolved == null)
                        {
                            cancelSingleBatch(batch, b + 1);
                            releaseDataResponses(out);
                            return null;
                        }
                        out.add(resolved.response);
                        if (remainingRows != DataLimits.NO_LIMIT)
                            remainingRows -= resolved.response.rowCount;
                    }
                }
                catch (Throwable t)
                {
                    cancelSingleBatch(batch, 0);
                    throw t;
                }
                idx += batchSize;
            }
            return out;
        }
        catch (Throwable t)
        {
            releaseDataResponses(out);
            throw t;
        }
    }

    private static int computeConcurrentPartitionBatchSize(int remainingPartitions,
                                                           int remainingRows,
                                                           boolean unclustered,
                                                           int perPartLimit)
    {
        if (remainingPartitions <= 1)
            return remainingPartitions;
        if (remainingRows == DataLimits.NO_LIMIT)
            return remainingPartitions;
        if (unclustered)
            return Math.min(remainingPartitions, remainingRows);
        if (perPartLimit != DataLimits.NO_LIMIT && perPartLimit > 0)
            return Math.max(1, Math.min(remainingPartitions, remainingRows / perPartLimit));
        return 1;
    }

    private static TrieReadPlan.SinglePartitionPlan updateSingleLimitIfNeeded(TrieReadPlan.SinglePartitionPlan sp,
                                                                              int remainingRows,
                                                                              int perPartLimit,
                                                                              boolean isPagedFirst)
    {
        if (isPagedFirst || remainingRows == DataLimits.NO_LIMIT || remainingRows == sp.command.limits().count())
            return sp;
        DataLimits updated = DataLimits.cqlLimits(remainingRows, perPartLimit);
        SinglePartitionReadCommand cmd = sp.command.withUpdatedLimit(updated);
        if (sp.command.isTrackingWarnings())
            cmd.trackWarnings();
        return new TrieReadPlan.SinglePartitionPlan(cmd, sp.cfs, sp.retryPolicy, sp.replicaPlan, sp.consistencyLevel);
    }

    @Nullable
    private static List<TrieReadResponse.TrieDataResponse> executeRange(TrieReadPlan.NativePlan plan,
                                                                        Dispatcher.RequestTime requestTime,
                                                                        QueryInfoTracker.ReadTracker readTracker)
    {
        PartitionRangeReadCommand effectiveCmd = plan.effectiveRangeCommand;
        List<ReplicaPlan.ForRangeRead> rangePlans = plan.rangeReplicaPlans;
        int totalRanges = rangePlans.size();
        if (totalRanges == 0)
            return Collections.emptyList();

        DataLimits limits = plan.effectiveLimits;
        int remainingRows = limits.count();
        Keyspace keyspace = Keyspace.open(plan.table.keyspace);
        int maxConcurrency = RangeCommands.maxConcurrencyFactor(totalRanges);
        int concurrencyFactor = RangeCommands.initialConcurrencyFactor(effectiveCmd, keyspace, totalRanges);
        boolean trackWarnings = plan.query instanceof ReadCommand && ((ReadCommand) plan.query).isTrackingWarnings();

        List<TrieReadResponse.TrieDataResponse> out = new ArrayList<>();
        int idx = 0;

        try
        {
            while (idx < totalRanges && (remainingRows == DataLimits.NO_LIMIT || remainingRows > 0))
            {
                int batchSize = Math.min(concurrencyFactor, totalRanges - idx);
                if (batchSize <= 1)
                {
                    readTracker.onReplicaPlan(rangePlans.get(idx));
                    TrieReadPlan.RangeSubQueryPlan subPlan = buildSubRangePlan(effectiveCmd, rangePlans.get(idx), idx == 0, remainingRows, limits.perPartitionCount(), trackWarnings);
                    TrieReadResult res = TrieCoordinatorExecutor.executeRangeSubQuery(subPlan, requestTime);
                    if (res == null)
                    {
                        releaseDataResponses(out);
                        return null;
                    }
                    int batchRows = 0;
                    for (int s = 0; s < res.segments().size(); s++)
                    {
                        TrieReadResponse.TrieDataResponse seg = res.segments().get(s);
                        out.add(seg);
                        batchRows += seg.rowCount;
                    }
                    if (remainingRows != DataLimits.NO_LIMIT)
                        remainingRows -= batchRows;
                    idx++;
                    concurrencyFactor = updateRangeConcurrency(concurrencyFactor, maxConcurrency, batchSize, batchRows, remainingRows);
                    continue;
                }

                TrieCoordinatorExecutor.AsyncRangeRead[] batch = new TrieCoordinatorExecutor.AsyncRangeRead[batchSize];
                int batchRows = 0;
                int consumedSubRanges = batchSize;
                try
                {
                    for (int b = 0; b < batchSize; b++)
                    {
                        readTracker.onReplicaPlan(rangePlans.get(idx + b));
                        TrieReadPlan.RangeSubQueryPlan subPlan = buildSubRangePlan(effectiveCmd, rangePlans.get(idx + b), (idx + b) == 0, remainingRows, limits.perPartitionCount(), trackWarnings);
                        batch[b] = TrieCoordinatorExecutor.startRangeSubQuery(subPlan, requestTime, false);
                    }
                    for (int b = 0; b < batchSize; b++)
                    {
                        TrieReadResult res = batch[b].awaitResult();
                        if (res == null)
                        {
                            cancelRangeBatch(batch, b + 1);
                            releaseDataResponses(out);
                            return null;
                        }
                        int subRows = 0;
                        for (int s = 0; s < res.segments().size(); s++)
                            subRows += res.segments().get(s).rowCount;

                        if (remainingRows != DataLimits.NO_LIMIT && subRows > remainingRows)
                        {
                            // Boundary sub-range exceeded remaining page/query limit: release trailing results and re-read
                            // only this single boundary sub-range with the exact remaining row limit.
                            res.release();
                            cancelRangeBatch(batch, b + 1);
                            TrieReadPlan.RangeSubQueryPlan exactPlan = buildSubRangePlan(
                                effectiveCmd, rangePlans.get(idx + b), (idx + b) == 0, remainingRows, limits.perPartitionCount(), trackWarnings);
                            TrieReadResult exactRes = TrieCoordinatorExecutor.executeRangeSubQuery(exactPlan, requestTime);
                            if (exactRes == null)
                            {
                                releaseDataResponses(out);
                                return null;
                            }
                            int exactRows = 0;
                            for (int s = 0; s < exactRes.segments().size(); s++)
                            {
                                TrieReadResponse.TrieDataResponse seg = exactRes.segments().get(s);
                                out.add(seg);
                                exactRows += seg.rowCount;
                            }
                            batchRows += exactRows;
                            remainingRows = Math.max(0, remainingRows - exactRows);
                            consumedSubRanges = b + 1;
                            break;
                        }

                        for (int s = 0; s < res.segments().size(); s++)
                            out.add(res.segments().get(s));
                        batchRows += subRows;
                        if (remainingRows != DataLimits.NO_LIMIT)
                        {
                            remainingRows -= subRows;
                            if (remainingRows <= 0)
                            {
                                cancelRangeBatch(batch, b + 1);
                                consumedSubRanges = b + 1;
                                break;
                            }
                        }
                    }
                }
                catch (Throwable t)
                {
                    cancelRangeBatch(batch, 0);
                    throw t;
                }
                idx += consumedSubRanges;
                concurrencyFactor = updateRangeConcurrency(concurrencyFactor, maxConcurrency, consumedSubRanges, batchRows, remainingRows);
            }
            return out;
        }
        catch (Throwable t)
        {
            releaseDataResponses(out);
            throw t;
        }
    }

    private static TrieReadPlan.RangeSubQueryPlan buildSubRangePlan(PartitionRangeReadCommand effectiveCmd,
                                                                    ReplicaPlan.ForRangeRead rp,
                                                                    boolean isFirst,
                                                                    int remainingRows,
                                                                    int perPartLimit,
                                                                    boolean trackWarnings)
    {
        PartitionRangeReadCommand subCmd = effectiveCmd.forSubRange(rp.range(), isFirst);
        if (remainingRows != DataLimits.NO_LIMIT && remainingRows != subCmd.limits().count())
            subCmd = subCmd.withUpdatedLimit(DataLimits.cqlLimits(remainingRows, perPartLimit));
        if (trackWarnings)
            subCmd.trackWarnings();
        return new TrieReadPlan.RangeSubQueryPlan(subCmd, rp);
    }

    private static int updateRangeConcurrency(int current, int maxConcurrency, int batchRanges, int batchRows, int remainingRows)
    {
        if (remainingRows == DataLimits.NO_LIMIT)
            return maxConcurrency;
        if (remainingRows <= 0)
            return 1;
        if (batchRows <= 0)
            return Math.min(maxConcurrency, current * 2);
        float rowsPerRange = (float) batchRows / batchRanges;
        int needed = (int) Math.ceil(remainingRows / rowsPerRange);
        return Math.max(1, Math.min(maxConcurrency, needed));
    }

    private static ResultSet.ResultMetadata resultMetadata(TrieReadPlan.NativePlan plan)
    {
        ResultSet.ResultMetadata metadata = plan.selection.getResultMetadata();
        return plan.returnsTrieRows ? metadata.copyWithResultMetadataId(plan.projection.resultMetadataId) : metadata.copy();
    }

    private static void cancelSingleBatch(TrieCoordinatorExecutor.AsyncSinglePartitionRead[] batch, int fromIdx)
    {
        for (int i = fromIdx; i < batch.length; i++)
        {
            if (batch[i] != null)
                batch[i].cancel();
        }
    }

    private static void cancelRangeBatch(TrieCoordinatorExecutor.AsyncRangeRead[] batch, int fromIdx)
    {
        for (int i = fromIdx; i < batch.length; i++)
        {
            if (batch[i] != null)
                batch[i].cancel();
        }
    }

    private static void recordReadMetrics(boolean isSingle,
                                          ReadQuery query,
                                          ConsistencyLevel cl,
                                          ClientRequestsMetrics metrics,
                                          long startNanos,
                                          Dispatcher.RequestTime requestTime)
    {
        long endTime = Clock.Global.nanoTime();
        long latency = endTime - startNanos;
        long serviceLatency = endTime - requestTime.startedAtNanos();
        if (isSingle)
        {
            metrics.readMetrics.executionTimeMetrics.addNano(latency);
            metrics.readMetrics.serviceTimeMetrics.addNano(serviceLatency);
            metrics.readMetricsForLevel(cl).executionTimeMetrics.addNano(latency);
            metrics.readMetricsForLevel(cl).serviceTimeMetrics.addNano(serviceLatency);
            for (ReadCommand command : ((SinglePartitionReadCommand.Group) query).queries)
            {
                // the table may have been dropped during the read
                ColumnFamilyStore cfs = Keyspace.getStoreIfLoaded(command.metadata());
                if (cfs != null)
                    cfs.metric.coordinatorReadLatency.update(latency, TimeUnit.NANOSECONDS);
            }
        }
        else
        {
            metrics.rangeMetrics.executionTimeMetrics.addNano(latency);
            metrics.rangeMetrics.serviceTimeMetrics.addNano(serviceLatency);
        }
    }

    private static int computeDuplicateProjectionFactor(List<ColumnMetadata> projectedColumns)
    {
        int maxDup = 1;
        int n = projectedColumns.size();
        for (int i = 0; i < n; i++)
        {
            ColumnMetadata col = projectedColumns.get(i);
            if (!col.isStatic() && !col.isRegular())
                continue;
            int hits = 1;
            for (int j = i + 1; j < n; j++)
            {
                if (projectedColumns.get(j).equals(col))
                    hits++;
            }
            if (hits > maxDup)
                maxDup = hits;
        }
        return maxDup;
    }

    static int findTrieColId(ByteBuffer colName, int hintIdx, ByteBuffer[] names, int[] indexes)
    {
        if (hintIdx >= 0 && hintIdx < names.length && colName.equals(names[hintIdx]))
            return indexes[hintIdx];
        for (int i = 0; i < names.length; i++)
        {
            if (colName.equals(names[i]))
                return indexes[i];
        }
        return -1;
    }

    private static boolean hasStaticRootEntry(TrieReadResponse.TrieDataResponse rsp)
    {
        if (rsp.liveTrieLength() == 0 || rsp.liveTrieRootPos <= 0)
            return false;
        OnDiskTrie<Object> trie = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                                  OnDiskCursor.DataDeserializer.compact((in, len) -> null),
                                                  TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                  false,
                                                  rsp.liveTrieRootPos);
        try (Cursor<Object> cursor = trie.makeCursor(Direction.FORWARD))
        {
            long pos = cursor.advance();
            return !Cursor.isExhausted(pos) && Cursor.incomingTransition(pos) == TrieBackedPartition.STATIC_CLUSTERING_BYTE;
        }
    }

    private static ResultMessage.TrieRows.Segment buildWireSegment(List<ColumnMetadata> projectedColumns,
                                                                   TrieReadResponse.TrieDataResponse rsp,
                                                                   @Nullable int[] rowOrder)
    {
        int n = projectedColumns.size();
        int[] sTrieTmp = new int[n];
        int[] sSlotTmp = new int[n];
        int sCount = 0;
        int sProjectedOrdinal = 0;
        int[] rTrieTmp = new int[n];
        int[] rSlotTmp = new int[n];
        int rCount = 0;
        int rProjectedOrdinal = 0;
        boolean isIdentity = true;

        for (int slot = 0; slot < n; slot++)
        {
            ColumnMetadata col = projectedColumns.get(slot);
            if (col.isStatic())
            {
                int ordinal = sProjectedOrdinal++;
                int trieId = findTrieColId(col.name.bytes, ordinal, rsp.staticColumnNames, rsp.staticColumnIndexes);
                if (trieId >= 0)
                {
                    sTrieTmp[sCount] = trieId;
                    sSlotTmp[sCount] = slot;
                    sCount++;
                    if (trieId != ordinal)
                        isIdentity = false;
                }
                else
                {
                    isIdentity = false;
                }
            }
            else if (col.isRegular())
            {
                int ordinal = rProjectedOrdinal++;
                int trieId = findTrieColId(col.name.bytes, ordinal, rsp.regularColumnNames, rsp.regularColumnIndexes);
                if (trieId >= 0)
                {
                    rTrieTmp[rCount] = trieId;
                    rSlotTmp[rCount] = slot;
                    rCount++;
                    if (trieId != ordinal)
                        isIdentity = false;
                }
                else
                {
                    isIdentity = false;
                }
            }
        }

        byte segFlags = 0;
        if (rsp.isSinglePartition())
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_SINGLE_PARTITION;
        if (rsp.isReversed())
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_REVERSED;
        if (sCount > 0 && (!rsp.isSinglePartition() || hasStaticRootEntry(rsp)))
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW;
        if (rowOrder != null)
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER;
        if (!isIdentity)
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_HAS_COLUMN_REMAP;

        ResultMessage.TrieRows.Segment.Builder builder = ResultMessage.TrieRows.Segment.builder()
                                                                                       .flags(segFlags)
                                                                                       .rowCount(rsp.rowCount)
                                                                                       .singlePartitionKey(rsp.singlePartitionKey)
                                                                                       .liveTrie(rsp.retainLiveTrieBuffer())
                                                                                       .rowOrder(rowOrder);
        if (!isIdentity)
        {
            int[] sTrie = new int[sCount];
            int[] sSlots = new int[sCount];
            System.arraycopy(sTrieTmp, 0, sTrie, 0, sCount);
            System.arraycopy(sSlotTmp, 0, sSlots, 0, sCount);

            int[] rTrie = new int[rCount];
            int[] rSlots = new int[rCount];
            System.arraycopy(rTrieTmp, 0, rTrie, 0, rCount);
            System.arraycopy(rSlotTmp, 0, rSlots, 0, rCount);

            builder.staticColumnMap(sTrie, sSlots);
            builder.regularColumnMap(rTrie, rSlots);
        }
        return builder.build();
    }

    private static long estimateProjectedSegmentBytes(TrieReadResponse.TrieDataResponse rsp, int dupFactor)
    {
        long base = Math.max(rsp.logicalLiveDataSize, rsp.liveTrieLength());
        return base * Math.max(1, dupFactor);
    }

    private static void releaseDataResponses(@Nullable List<TrieReadResponse.TrieDataResponse> responses)
    {
        if (responses == null)
            return;
        for (int i = 0; i < responses.size(); i++)
            responses.get(i).release();
    }

    private static void releaseWireSegments(@Nullable List<ResultMessage.TrieRows.Segment> segments)
    {
        if (segments == null)
            return;
        for (int i = 0; i < segments.size(); i++)
            segments.get(i).release();
    }

    private static void enforceCoordinatorReadSize(TableMetadata table,
                                                   QueryOptions options,
                                                   StatementRestrictions restrictions,
                                                   int totalRows,
                                                   long projectedBytes)
    {
        if (!options.isReadThresholdsEnabled())
            return;

        ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(table.id);
        if (cfs != null)
            updateReadSizeMetrics(cfs.metric, restrictions, projectedBytes);

        long failThreshold = options.getCoordinatorReadSizeAbortThresholdBytes();
        if (failThreshold > 0 && projectedBytes > failThreshold && totalRows > 1)
        {
            String msg = String.format("Read on table %s has exceeded the size failure threshold of %,d bytes", table, failThreshold);
            ClientWarn.instance.warn(msg);
            logger.warn(msg);
            if (cfs != null)
                cfs.metric.coordinatorReadSizeAborts.mark();
            throw new ReadSizeAbortException(msg, options.getConsistency(), 0, 1, true,
                                             ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.READ_SIZE));
        }

        long warnThreshold = options.getCoordinatorReadSizeWarnThresholdBytes();
        if (warnThreshold > 0 && projectedBytes > warnThreshold)
        {
            String msg = String.format("Read on table %s has exceeded the size warning threshold of %,d bytes", table, warnThreshold);
            ClientWarn.instance.warn(msg);
            logger.warn(msg);
            if (cfs != null)
                cfs.metric.coordinatorReadSizeWarnings.mark();
        }
    }

    private static void updateReadSizeMetrics(TableMetrics metrics, StatementRestrictions restrictions, long rowsSize)
    {
        boolean isRangeQuery = restrictions.isKeyRange() || restrictions.isDisjunction();
        boolean isIndexQuery = restrictions.usesSecondaryIndexing();

        metrics.coordinatorReadSize.update(rowsSize);
        if (isRangeQuery)
        {
            metrics.coordinatorRangeReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorRangeReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorRangeReadSizeWithoutIndex.update(rowsSize);
        }
        else
        {
            metrics.coordinatorSingleReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorSingleReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorSingleReadSizeWithoutIndex.update(rowsSize);
        }
    }

    @Nullable
    private static PagingState buildNextPagingState(TableMetadata table,
                                                    ReadQuery query,
                                                    TrieReadResponse.TrieDataResponse lastSeg,
                                                    int newRemaining,
                                                    int userPerPartitionLimit,
                                                    @Nullable PagingState prevPaging,
                                                    ProtocolVersion protocolVersion)
    {
        ByteBuffer pk = lastSeg.isSinglePartition() ? lastSeg.singlePartitionKey : lastSeg.lastPartitionKey;
        if (pk == null)
            return null;

        PagingState.RowMark rowMark = null;
        byte[] lastClusteringPath = lastSeg.lastClusteringPath != null
                                    ? lastSeg.lastClusteringPath
                                    : lastSeg.readLastClusteringPath(table.partitioner);
        if (lastClusteringPath != null
            && !TrieBackedPartition.isStaticClusteringPath(lastClusteringPath, 0, lastClusteringPath.length))
        {
            Clustering<?> ck = table.comparator.clusteringFromByteComparable(
                ByteBufferAccessor.instance,
                v -> ByteSource.preencoded(lastClusteringPath, 0, lastClusteringPath.length),
                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            rowMark = PagingState.RowMark.create(table, ck, protocolVersion);
        }

        boolean singlePartitionQuery = query instanceof SinglePartitionReadCommand.Group
                                       && ((SinglePartitionReadCommand.Group) query).queries.size() == 1;
        int newRemInPart = DataLimits.NO_LIMIT;
        if (userPerPartitionLimit != DataLimits.NO_LIMIT)
        {
            boolean samePartition = prevPaging != null
                                    && (prevPaging.partitionKey == null ? singlePartitionQuery : pk.equals(prevPaging.partitionKey));
            int prevRem = samePartition ? prevPaging.remainingInPartition : userPerPartitionLimit;
            newRemInPart = Math.max(0, prevRem - lastSeg.rowCount);
        }

        boolean isPartitionDone = rowMark == null || table.comparator.size() == 0 || newRemInPart == 0;
        if (isPartitionDone && query instanceof SinglePartitionReadCommand.Group)
        {
            // Continue with the next partition, as MultiPartitionPager does.
            List<SinglePartitionReadCommand> queries = ((SinglePartitionReadCommand.Group) query).queries;
            int next = 1 + Iterables.indexOf(queries, q -> q.partitionKey().getKey().equals(pk));
            if (next == queries.size())
                return null;
            return new PagingState(queries.get(next).partitionKey().getKey(), null, newRemaining, userPerPartitionLimit);
        }

        ByteBuffer pagingPk = singlePartitionQuery ? null : pk;
        return new PagingState(pagingPk, rowMark, newRemaining, isPartitionDone ? 0 : newRemInPart);
    }
}
