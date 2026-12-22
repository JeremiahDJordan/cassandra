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
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.ReadAbortException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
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
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.transport.messages.TrieLayoutDescriptor;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Coordinator pass-through executor that serves eligible `SELECT` queries directly as [ResultMessage.TrieRows] on
/// connections that negotiated `TRIE_FORMAT=1` or `2`, passing resolved `liveTrieBytes` segments straight to the client
/// without materializing intermediate `PartitionIterator` or `ResultSet` rows. SAI `ORDER BY` reads need `TRIE_FORMAT=2`:
/// they are not paged and return one segment whose row order lists its rows by rank.
public final class TrieNativeReadExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(TrieNativeReadExecutor.class);

    private TrieNativeReadExecutor()
    {
    }

    /// Attempts to execute `query` and return [ResultMessage.TrieRows] directly. Returns `null` if the connection,
    /// query, table, or peers are ineligible so the caller falls back cleanly to standard [ResultMessage.Rows].
    @Nullable
    public static ResultMessage.TrieRows tryExecute(TableMetadata table,
                                                    Selection selection,
                                                    Selection.Selectors selectors,
                                                    StatementRestrictions restrictions,
                                                    ReadQuery query,
                                                    boolean needsPostQueryOrdering,
                                                    QueryState state,
                                                    QueryOptions options,
                                                    int userLimit,
                                                    int userPerPartitionLimit,
                                                    int userOffset,
                                                    Dispatcher.RequestTime requestTime)
    {
        if (!DatabaseDescriptor.isTrieNativeProtocolEnabled()
            || !DatabaseDescriptor.isTrieReadPathEnabled()
            || !state.getClientState().isTrieFormatEnabled())
        {
            return null;
        }
        if (!options.getProtocolVersion().isGreaterOrEqualTo(ProtocolVersion.V5))
            return null;
        ConsistencyLevel cl = options.getConsistency();
        if (cl == null || cl.isSerialConsistency())
            return null;
        if (SchemaConstants.isSystemKeyspace(table.keyspace) || table.isVirtual() || table.hasMaskedColumns())
            return null;
        if (selection.isJson() || selection.isAggregate())
            return null;
        if (userOffset > 0)
            return null;
        if (selectors.getColumnFilter().subSelections() != null)
            return null;
        List<ColumnMetadata> projectedColumns = selection.tryExtractPlainProjectedColumns();
        if (projectedColumns == null)
            return null;
        if (!TrieReadEligibility.isTableEligible(table) || !TrieReadEligibility.hasExactOss50KeyTypes(table))
            return null;
        boolean isSingle = query instanceof SinglePartitionReadCommand.Group;
        if (!isSingle && !(query instanceof PartitionRangeReadCommand))
            return null;

        boolean isTopK = isSingle
                         ? !((SinglePartitionReadCommand.Group) query).queries.isEmpty() && ((SinglePartitionReadCommand.Group) query).queries.get(0).isTopK()
                         : ((PartitionRangeReadCommand) query).isTopK();
        // Index ordering is done by the top-k read itself; any other post-query ordering is left to the legacy path.
        if (needsPostQueryOrdering && !isTopK)
            return null;
        PageSize pageSize = options.getPageSize();
        PagingState incomingPaging = options.getPagingState();
        boolean isPaging;
        if (isTopK)
        {
            // Top-k reads are never paged, as in SelectStatement#canSkipPaging, and return their rows in rank order.
            if (!state.getClientState().supportsOrderedTrieRows() || incomingPaging != null)
                return null;
            isPaging = false;
        }
        else
        {
            isPaging = pageSize != null && pageSize.isDefined();
            if (isPaging && pageSize.getUnit() == PageSize.PageUnit.BYTES)
                return null;
            if (incomingPaging != null && !isPaging)
                return null;
        }

        if (isSingle)
        {
            SinglePartitionReadCommand.Group group = (SinglePartitionReadCommand.Group) query;
            if (!TrieReadEligibility.isGroupEligible(group.queries))
                return null;
            for (int i = 0; i < group.queries.size(); i++)
            {
                if (!TrieReadEligibility.isCommandEligible(group.queries.get(i)))
                    return null;
            }
        }
        else
        {
            PartitionRangeReadCommand rangeCmd = (PartitionRangeReadCommand) query;
            if (!TrieReadEligibility.isCommandEligible(rangeCmd))
                return null;
            if (isPaging && userPerPartitionLimit != DataLimits.NO_LIMIT)
                return null;
            if (!table.staticColumns().isEmpty()
                && (incomingPaging != null || !restrictions.returnStaticContentOnPartitionWithNoRows()))
            {
                return null;
            }
        }

        TrieLayoutDescriptor layout = TrieLayoutDescriptor.from(table, projectedColumns);
        if (layout == null)
            return null;

        int remainingGlobal = incomingPaging != null ? Math.min(userLimit, incomingPaging.remaining) : userLimit;
        if (remainingGlobal <= 0)
            return new ResultMessage.TrieRows(selection.getResultMetadata().copy(), layout, Collections.emptyList());

        DataLimits baseLimits = query.limits();
        if (baseLimits.bytes() != DataLimits.NO_LIMIT)
            return null;
        DataLimits effectiveLimits = baseLimits;
        if (isPaging)
        {
            PageSize clamped = clampPageSize(pageSize, remainingGlobal);
            if (incomingPaging != null && !isSingle)
            {
                int remInPart = userPerPartitionLimit == DataLimits.NO_LIMIT
                                ? DataLimits.NO_LIMIT
                                : Math.min(userPerPartitionLimit, incomingPaging.remainingInPartition);
                effectiveLimits = baseLimits.forPaging(clamped, incomingPaging.partitionKey, remInPart);
            }
            else
            {
                effectiveLimits = baseLimits.forPaging(clamped);
            }
        }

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
            ? StorageProxy.queryTracker().onRead(state.getClientState(), table, ((SinglePartitionReadCommand.Group) query).queries, cl)
            : StorageProxy.queryTracker().onRangeRead(state.getClientState(), table, (PartitionRangeReadCommand) query, cl);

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
            if (isTopK)
            {
                TrieReadResult topK;
                if (isSingle)
                {
                    SinglePartitionReadCommand cmd = trimUnprojectedScoredSortColumn(
                        ((SinglePartitionReadCommand.Group) query).queries.get(0), projectedColumns);
                    topK = TrieCoordinatorExecutor.tryExecuteSinglePartition(cmd, cl, requestTime, readTracker);
                }
                else
                {
                    PartitionRangeReadCommand cmd = trimUnprojectedScoredSortColumn(
                        (PartitionRangeReadCommand) query, projectedColumns);
                    topK = TrieCoordinatorExecutor.tryExecuteTopKRange(cmd, cl, requestTime, readTracker);
                }
                rawSegments = topK == null ? null : topK.segments();
                rowOrder = topK == null ? null : topK.rowOrder();
            }
            else if (isSingle)
            {
                rawSegments = executeSinglePartitionGroup((SinglePartitionReadCommand.Group) query,
                                                          table,
                                                          baseLimits,
                                                          effectiveLimits,
                                                          isPaging,
                                                          pageSize,
                                                          remainingGlobal,
                                                          userPerPartitionLimit,
                                                          incomingPaging,
                                                          cl,
                                                          requestTime,
                                                          readTracker);
            }
            else
            {
                rawSegments = executeRange((PartitionRangeReadCommand) query,
                                           table,
                                           effectiveLimits,
                                           incomingPaging,
                                           cl,
                                           requestTime);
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

            // Convert raw TrieDataResponse segments into wire TRIE_ROWS segments without deserializing or copying trie bytes.
            boolean[] queriedStatics = new boolean[table.regularAndStaticColumns().statics.size()];
            boolean[] queriedRegulars = new boolean[table.regularAndStaticColumns().regulars.size()];
            int duplicateProjectionFactor = computeQueriedFlags(layout, queriedStatics, queriedRegulars);

            wireSegments = new ArrayList<>(rawSegments.size());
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

                ResultMessage.TrieRows.Segment seg = buildWireSegment(table, rsp, queriedStatics, queriedRegulars, rowOrder);
                if (seg == null)
                {
                    fellBack = true;
                    return null;
                }
                wireSegments.add(seg);
            }

            enforceCoordinatorReadSize(table, options, restrictions, totalRows, totalProjectedBytes);

            ResultSet.ResultMetadata resultMetadata = selection.getResultMetadata().copy();
            if (isPaging && lastWithRows != null)
            {
                int newRemaining = userLimit == DataLimits.NO_LIMIT
                                   ? DataLimits.NO_LIMIT
                                   : Math.max(0, remainingGlobal - totalRows);
                boolean hitPageLimit = pageSize.getUnit() == PageSize.PageUnit.ROWS && totalRows >= pageSize.getSize();
                if (hitPageLimit && newRemaining > 0)
                {
                    PagingState nextPaging = buildNextPagingState(table,
                                                                  query,
                                                                  lastWithRows,
                                                                  newRemaining,
                                                                  userPerPartitionLimit,
                                                                  incomingPaging,
                                                                  options.getProtocolVersion());
                    if (nextPaging != null)
                        resultMetadata.setHasMorePages(nextPaging);
                }
            }

            recordReadMetrics(isSingle, query, cl, metrics, startNanos, requestTime);
            ClientRequestSizeMetrics.recordReadResponseMetrics(totalRows, restrictions, selection);
            ResultMessage.TrieRows result = new ResultMessage.TrieRows(resultMetadata, layout, wireSegments);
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
                Keyspace.openAndGetStore(command.metadata()).metric.coordinatorReadLatency.update(latency, TimeUnit.NANOSECONDS);
        }
        else
        {
            metrics.rangeMetrics.executionTimeMetrics.addNano(latency);
            metrics.rangeMetrics.serviceTimeMetrics.addNano(serviceLatency);
        }
    }

    @Nullable
    private static ColumnFilter trimScoredSortColumnFilter(ReadCommand cmd, List<ColumnMetadata> projectedColumns)
    {
        Index.QueryPlan plan = cmd.indexQueryPlan();
        if (!(plan instanceof StorageAttachedIndexQueryPlan))
            return null;
        Orderer orderer = ((StorageAttachedIndexQueryPlan) plan).orderer();
        if (orderer == null || (!orderer.isANN() && !orderer.isBM25()))
            return null;
        ColumnMetadata sortCol = orderer.context.getDefinition();
        if (!sortCol.isRegular() || projectedColumns.contains(sortCol))
            return null;
        ColumnFilter cf = cmd.columnFilter();
        if (!cf.fetches(sortCol) || !cf.fetchedColumnIsQueried(sortCol))
            return null;

        RegularAndStaticColumns.Builder qb = RegularAndStaticColumns.builder();
        for (ColumnMetadata col : cf.queriedColumns().statics)
            qb.add(col);
        for (ColumnMetadata col : cf.queriedColumns().regulars)
        {
            if (!col.equals(sortCol))
                qb.add(col);
        }
        return ColumnFilter.selection(cmd.metadata(), qb.build(), cf.fetchesAllColumns(true));
    }

    private static SinglePartitionReadCommand trimUnprojectedScoredSortColumn(SinglePartitionReadCommand cmd,
                                                                              List<ColumnMetadata> projectedColumns)
    {
        ColumnFilter trimmed = trimScoredSortColumnFilter(cmd, projectedColumns);
        if (trimmed == null)
            return cmd;
        SinglePartitionReadCommand copy = SinglePartitionReadCommand.create(cmd.metadata(),
                                                                            cmd.nowInSec(),
                                                                            trimmed,
                                                                            cmd.rowFilter(),
                                                                            cmd.limits(),
                                                                            cmd.partitionKey(),
                                                                            cmd.clusteringIndexFilter(),
                                                                            cmd.indexQueryPlan());
        if (cmd.isTrackingWarnings())
            copy.trackWarnings();
        return copy;
    }

    private static PartitionRangeReadCommand trimUnprojectedScoredSortColumn(PartitionRangeReadCommand cmd,
                                                                             List<ColumnMetadata> projectedColumns)
    {
        ColumnFilter trimmed = trimScoredSortColumnFilter(cmd, projectedColumns);
        if (trimmed == null)
            return cmd;
        return PartitionRangeReadCommand.create(cmd.metadata(),
                                                cmd.nowInSec(),
                                                trimmed,
                                                cmd.rowFilter(),
                                                cmd.limits(),
                                                cmd.dataRange(),
                                                cmd.indexQueryPlan(),
                                                cmd.isTrackingWarnings());
    }

    @Nullable
    private static List<TrieReadResponse.TrieDataResponse> executeSinglePartitionGroup(SinglePartitionReadCommand.Group group,
                                                                                       TableMetadata table,
                                                                                       DataLimits baseLimits,
                                                                                       DataLimits defaultLimits,
                                                                                       boolean isPaging,
                                                                                       @Nullable PageSize pageSize,
                                                                                       int remainingGlobal,
                                                                                       int userPerPartitionLimit,
                                                                                       @Nullable PagingState incomingPaging,
                                                                                       ConsistencyLevel cl,
                                                                                       Dispatcher.RequestTime requestTime,
                                                                                       QueryInfoTracker.ReadTracker readTracker)
    {
        List<SinglePartitionReadCommand> commands = group.queries;
        List<TrieReadResponse.TrieDataResponse> out = new ArrayList<>(commands.size());

        int startIdx = 0;
        Clustering<?> pagingClustering = null;
        if (incomingPaging != null)
        {
            if (incomingPaging.partitionKey != null && commands.size() > 1)
            {
                startIdx = commands.size();
                for (int i = 0; i < commands.size(); i++)
                {
                    if (commands.get(i).partitionKey().getKey().equals(incomingPaging.partitionKey))
                    {
                        startIdx = i;
                        break;
                    }
                }
            }
            if (incomingPaging.rowMark != null)
                pagingClustering = incomingPaging.rowMark.clustering(table);
        }

        int remainingRows = defaultLimits.count();

        try
        {
            for (int i = startIdx; i < commands.size(); i++)
            {
                if (remainingRows <= 0)
                    break;

                SinglePartitionReadCommand origCmd = commands.get(i);
                SinglePartitionReadCommand cmd;
                if (i == startIdx && incomingPaging != null)
                {
                    int remInPart = userPerPartitionLimit == DataLimits.NO_LIMIT
                                    ? DataLimits.NO_LIMIT
                                    : Math.min(userPerPartitionLimit, incomingPaging.remainingInPartition);
                    if (pagingClustering == null || remInPart == 0)
                        continue;

                    PageSize clamped = clampPageSize(pageSize, remainingGlobal);
                    DataLimits pagedLimits = baseLimits.forPaging(clamped, origCmd.partitionKey().getKey(), remInPart);
                    ClusteringIndexFilter nextFilter = origCmd.clusteringIndexFilter().forPaging(table.comparator, pagingClustering, false);
                    cmd = SinglePartitionReadCommand.create(table,
                                                            origCmd.nowInSec(),
                                                            origCmd.columnFilter(),
                                                            origCmd.rowFilter(),
                                                            pagedLimits,
                                                            origCmd.partitionKey(),
                                                            nextFilter,
                                                            origCmd.indexQueryPlan());
                    if (origCmd.isTrackingWarnings())
                        cmd.trackWarnings();
                }
                else if (i > startIdx)
                {
                    DataLimits cmdLimits = DataLimits.cqlLimits(remainingRows, defaultLimits.perPartitionCount());
                    cmd = origCmd.withUpdatedLimit(cmdLimits);
                    if (origCmd.isTrackingWarnings())
                        cmd.trackWarnings();
                }
                else
                {
                    cmd = origCmd.withUpdatedLimit(defaultLimits);
                    if (origCmd.isTrackingWarnings())
                        cmd.trackWarnings();
                }

                TrieReadResult res = TrieCoordinatorExecutor.tryExecuteSinglePartition(cmd, cl, requestTime, readTracker);
                if (res == null)
                {
                    releaseDataResponses(out);
                    return null;
                }
                for (int s = 0; s < res.segments().size(); s++)
                {
                    TrieReadResponse.TrieDataResponse seg = res.segments().get(s);
                    out.add(seg);
                    remainingRows -= seg.rowCount;
                }
            }
            return out;
        }
        catch (Throwable t)
        {
            releaseDataResponses(out);
            throw t;
        }
    }

    @Nullable
    private static List<TrieReadResponse.TrieDataResponse> executeRange(PartitionRangeReadCommand command,
                                                                        TableMetadata table,
                                                                        DataLimits limits,
                                                                        @Nullable PagingState incomingPaging,
                                                                        ConsistencyLevel cl,
                                                                        Dispatcher.RequestTime requestTime)
    {
        PartitionRangeReadCommand effectiveCmd = command.withUpdatedLimit(limits);
        if (command.isTrackingWarnings())
            effectiveCmd.trackWarnings();
        if (incomingPaging != null && incomingPaging.partitionKey != null)
        {
            DecoratedKey lastDk = table.partitioner.decorateKey(incomingPaging.partitionKey);
            DataRange nextRange;
            if (incomingPaging.rowMark != null && incomingPaging.remainingInPartition != 0)
            {
                Clustering<?> lastCk = incomingPaging.rowMark.clustering(table);
                AbstractBounds<PartitionPosition> fromDk = inclusiveFromPartition(command.dataRange().keyRange(), lastDk);
                if (fromDk == null)
                    return Collections.emptyList();
                nextRange = command.dataRange().forPaging(fromDk, table.comparator, lastCk, false);
            }
            else
            {
                AbstractBounds<PartitionPosition> afterDk = strictlyAfterPartition(command.dataRange().keyRange(), lastDk);
                if (afterDk == null)
                    return Collections.emptyList();
                nextRange = command.dataRange().forSubRange(afterDk);
            }
            effectiveCmd = effectiveCmd.withUpdatedLimitsAndDataRange(limits, nextRange);
            if (command.isTrackingWarnings())
                effectiveCmd.trackWarnings();
        }

        Iterator<ReplicaPlan.ForRangeRead> rangePlans = RangeCommands.rangePlans(effectiveCmd, cl);
        List<TrieReadResponse.TrieDataResponse> out = new ArrayList<>();
        int remainingRows = limits.count();
        boolean firstRange = true;

        try
        {
            while (rangePlans.hasNext() && remainingRows > 0)
            {
                ReplicaPlan.ForRangeRead plan = rangePlans.next();
                PartitionRangeReadCommand subCmd = effectiveCmd.forSubRange(plan.range(), firstRange);
                firstRange = false;
                if (remainingRows != subCmd.limits().count())
                {
                    DataLimits subLimits = DataLimits.cqlLimits(remainingRows, limits.perPartitionCount());
                    subCmd = subCmd.withUpdatedLimit(subLimits);
                }
                if (command.isTrackingWarnings())
                    subCmd.trackWarnings();

                boolean trackRepaired = DatabaseDescriptor.getRepairedDataTrackingForRangeReadsEnabled()
                                        && plan.contacts().filter(Replica::isFull).size() > 1;
                TrieReadResult res = TrieCoordinatorExecutor.tryExecuteRangeSubQuery(subCmd, plan, trackRepaired, requestTime);
                if (res == null)
                {
                    releaseDataResponses(out);
                    return null;
                }
                for (int s = 0; s < res.segments().size(); s++)
                {
                    TrieReadResponse.TrieDataResponse seg = res.segments().get(s);
                    out.add(seg);
                    remainingRows -= seg.rowCount;
                }
            }
            return out;
        }
        catch (Throwable t)
        {
            releaseDataResponses(out);
            throw t;
        }
    }

    private static PageSize clampPageSize(PageSize pageSize, int remainingGlobal)
    {
        if (pageSize.getUnit() == PageSize.PageUnit.ROWS && remainingGlobal != DataLimits.NO_LIMIT && remainingGlobal < pageSize.getSize())
            return PageSize.inRows(remainingGlobal);
        return pageSize;
    }

    private static int computeQueriedFlags(TrieLayoutDescriptor layout,
                                           boolean[] queriedStatics,
                                           boolean[] queriedRegulars)
    {
        int[] staticHits = new int[queriedStatics.length];
        int[] regularHits = new int[queriedRegulars.length];
        int maxDup = 1;
        for (int i = 0; i < layout.projectionSlots.size(); i++)
        {
            TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
            if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_STATIC_SIMPLE
                || slot.sourceKind == TrieLayoutDescriptor.SOURCE_STATIC_COMPLEX)
            {
                if (slot.index >= 0 && slot.index < queriedStatics.length)
                {
                    queriedStatics[slot.index] = true;
                    maxDup = Math.max(maxDup, ++staticHits[slot.index]);
                }
            }
            else if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE
                     || slot.sourceKind == TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX)
            {
                if (slot.index >= 0 && slot.index < queriedRegulars.length)
                {
                    queriedRegulars[slot.index] = true;
                    maxDup = Math.max(maxDup, ++regularHits[slot.index]);
                }
            }
        }
        return maxDup;
    }

    private static boolean hasStaticRootEntry(TrieReadResponse.TrieDataResponse rsp)
    {
        if (rsp.liveTrieLength() == 0 || rsp.liveTrieRootPos <= 0)
            return false;
        OnDiskTrie<Object> trie = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                                  (in, len) -> null,
                                                  TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                  false,
                                                  rsp.liveTrieRootPos);
        try (Cursor<Object> cursor = trie.makeCursor(Direction.FORWARD))
        {
            long pos = cursor.advance();
            return !Cursor.isExhausted(pos) && Cursor.incomingTransition(pos) == TrieBackedPartition.STATIC_CLUSTERING_BYTE;
        }
    }

    @Nullable
    private static ResultMessage.TrieRows.Segment buildWireSegment(TableMetadata table,
                                                                   TrieReadResponse.TrieDataResponse rsp,
                                                                   boolean[] queriedStatics,
                                                                   boolean[] queriedRegulars,
                                                                   @Nullable int[] rowOrder)
    {
        Int2IntHashMap staticRemap = TrieReadMergeResolver.buildColumnIndexRemap(
            rsp.staticColumnNames, rsp.staticColumnIndexes, table.regularAndStaticColumns().statics);
        Int2IntHashMap regularRemap = TrieReadMergeResolver.buildColumnIndexRemap(
            rsp.regularColumnNames, rsp.regularColumnIndexes, table.regularAndStaticColumns().regulars);

        int[] sTrieTmp = new int[rsp.staticColumnIndexes.length];
        int[] sLayoutTmp = new int[rsp.staticColumnIndexes.length];
        int sCount = 0;
        for (int i = 0; i < rsp.staticColumnIndexes.length; i++)
        {
            int trieId = rsp.staticColumnIndexes[i];
            int layoutId = staticRemap == null ? trieId : staticRemap.get(trieId);
            if (layoutId >= 0 && layoutId < queriedStatics.length && queriedStatics[layoutId])
            {
                sTrieTmp[sCount] = trieId;
                sLayoutTmp[sCount] = layoutId;
                sCount++;
            }
        }

        int[] rTrieTmp = new int[rsp.regularColumnIndexes.length];
        int[] rLayoutTmp = new int[rsp.regularColumnIndexes.length];
        int rCount = 0;
        for (int i = 0; i < rsp.regularColumnIndexes.length; i++)
        {
            int trieId = rsp.regularColumnIndexes[i];
            int layoutId = regularRemap == null ? trieId : regularRemap.get(trieId);
            if (layoutId >= 0 && layoutId < queriedRegulars.length && queriedRegulars[layoutId])
            {
                rTrieTmp[rCount] = trieId;
                rLayoutTmp[rCount] = layoutId;
                rCount++;
            }
        }

        int[] sTrie = new int[sCount];
        int[] sLayout = new int[sCount];
        System.arraycopy(sTrieTmp, 0, sTrie, 0, sCount);
        System.arraycopy(sLayoutTmp, 0, sLayout, 0, sCount);

        int[] rTrie = new int[rCount];
        int[] rLayout = new int[rCount];
        System.arraycopy(rTrieTmp, 0, rTrie, 0, rCount);
        System.arraycopy(rLayoutTmp, 0, rLayout, 0, rCount);

        byte segFlags = 0;
        if (rsp.isSinglePartition())
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_SINGLE_PARTITION;
        if (rsp.isReversed())
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_REVERSED;
        if (sCount > 0 && (!rsp.isSinglePartition() || hasStaticRootEntry(rsp)))
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_HAS_STATIC_ROW;
        if (rowOrder != null)
            segFlags |= ResultMessage.TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER;

        return ResultMessage.TrieRows.Segment.builder()
                                             .flags(segFlags)
                                             .rowCount(rsp.rowCount)
                                             .singlePartitionKey(rsp.singlePartitionKey)
                                             .encodingStats(rsp.liveEncodingStats)
                                             .staticColumnMap(sTrie, sLayout)
                                             .regularColumnMap(rTrie, rLayout)
                                             .liveTrie(rsp.retainLiveTrieBuffer(), rsp.liveTrieRootPos)
                                             .rowOrder(rowOrder)
                                             .build();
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
        if (lastSeg.lastClusteringPath != null
            && !TrieBackedPartition.isStaticClusteringPath(lastSeg.lastClusteringPath, 0, lastSeg.lastClusteringPath.length))
        {
            Clustering<?> ck = table.comparator.clusteringFromByteComparable(
                ByteBufferAccessor.instance,
                v -> ByteSource.preencoded(lastSeg.lastClusteringPath, 0, lastSeg.lastClusteringPath.length),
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

        ByteBuffer pagingPk = singlePartitionQuery ? null : pk;
        return new PagingState(pagingPk, rowMark, newRemaining, newRemInPart);
    }

    @Nullable
    private static AbstractBounds<PartitionPosition> inclusiveFromPartition(AbstractBounds<PartitionPosition> orig, DecoratedKey pk)
    {
        PartitionPosition right = orig.right;
        boolean incRight = orig instanceof Bounds || orig instanceof Range;
        if (!right.isMinimum())
        {
            int cmp = pk.compareTo(right);
            if (incRight ? cmp > 0 : cmp >= 0)
                return null;
        }
        return incRight ? new Bounds<>(pk, right) : new IncludingExcludingBounds<>(pk, right);
    }

    @Nullable
    private static AbstractBounds<PartitionPosition> strictlyAfterPartition(AbstractBounds<PartitionPosition> orig, DecoratedKey lastPk)
    {
        PartitionPosition right = orig.right;
        if (!right.isMinimum() && lastPk.compareTo(right) >= 0)
            return null;
        boolean incRight = orig instanceof Bounds || orig instanceof Range;
        return incRight ? new Range<>(lastPk, right) : new ExcludingBounds<>(lastPk, right);
    }
}
