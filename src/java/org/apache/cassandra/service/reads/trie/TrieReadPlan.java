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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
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
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.DseReadGuard;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.range.FullRangeReplicaPlan;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.transport.ProtocolVersion;

/// Upfront eligibility planner for coordinator and native-protocol trie reads.
///
/// Computes replica plans and verifies all command, table, peer, and protocol constraints before any I/O starts
/// so ineligible queries fall through cleanly without partial execution.
public final class TrieReadPlan
{
    private TrieReadPlan()
    {
    }

    public static final class SinglePartitionPlan
    {
        public final SinglePartitionReadCommand command;
        public final ColumnFamilyStore cfs;
        public final SpeculativeRetryPolicy retryPolicy;
        public final ReplicaPlan.ForTokenRead replicaPlan;
        public final ConsistencyLevel consistencyLevel;
        /// Whether only the number of rows is used, not what is in them.
        final boolean countsRows;

        SinglePartitionPlan(SinglePartitionReadCommand command,
                            ColumnFamilyStore cfs,
                            SpeculativeRetryPolicy retryPolicy,
                            ReplicaPlan.ForTokenRead replicaPlan,
                            ConsistencyLevel consistencyLevel)
        {
            this(command, cfs, retryPolicy, replicaPlan, consistencyLevel, false);
        }

        private SinglePartitionPlan(SinglePartitionReadCommand command,
                                    ColumnFamilyStore cfs,
                                    SpeculativeRetryPolicy retryPolicy,
                                    ReplicaPlan.ForTokenRead replicaPlan,
                                    ConsistencyLevel consistencyLevel,
                                    boolean countsRows)
        {
            this.command = command;
            this.cfs = cfs;
            this.retryPolicy = retryPolicy;
            this.replicaPlan = replicaPlan;
            this.consistencyLevel = consistencyLevel;
            this.countsRows = countsRows;
        }

        private SinglePartitionPlan countingRows()
        {
            return new SinglePartitionPlan(command, cfs, retryPolicy, replicaPlan, consistencyLevel, true);
        }

        /// This plan, with the given column filter if it uses a single response as it is.
        private SinglePartitionPlan withFilterOfSingleResponse(ColumnFilter filter)
        {
            if (replicaPlan.readQuorum() != 1)
                return this;
            SinglePartitionReadCommand filtered = SinglePartitionReadCommand.create(command.metadata(),
                                                                                    command.nowInSec(),
                                                                                    filter,
                                                                                    command.rowFilter(),
                                                                                    command.limits(),
                                                                                    command.partitionKey(),
                                                                                    command.clusteringIndexFilter(),
                                                                                    command.indexQueryPlan());
            if (command.isTrackingWarnings())
                filtered.trackWarnings();
            return new SinglePartitionPlan(filtered, cfs, retryPolicy, replicaPlan, consistencyLevel);
        }
    }

    public static final class SinglePartitionGroupPlan
    {
        public final List<SinglePartitionPlan> plans;
        public final ConsistencyLevel consistencyLevel;

        SinglePartitionGroupPlan(List<SinglePartitionPlan> plans, ConsistencyLevel consistencyLevel)
        {
            this.plans = plans;
            this.consistencyLevel = consistencyLevel;
        }
    }

    public static final class RangeSubQueryPlan
    {
        public final PartitionRangeReadCommand command;
        public final ReplicaPlan.ForRangeRead replicaPlan;

        RangeSubQueryPlan(PartitionRangeReadCommand command, ReplicaPlan.ForRangeRead replicaPlan)
        {
            this.command = command;
            this.replicaPlan = replicaPlan;
        }
    }

    public static final class TopKRangePlan
    {
        public final PartitionRangeReadCommand command;
        public final FullRangeReplicaPlan replicaPlan;
        /// The command for each contact of the plan, in the same order (see [RangeCommands#scanAllRangesPlan]).
        public final List<ReadCommand> commands;
        public final ConsistencyLevel consistencyLevel;

        TopKRangePlan(PartitionRangeReadCommand command,
                      FullRangeReplicaPlan replicaPlan,
                      List<ReadCommand> commands,
                      ConsistencyLevel consistencyLevel)
        {
            this.command = command;
            this.replicaPlan = replicaPlan;
            this.commands = commands;
            this.consistencyLevel = consistencyLevel;
        }
    }

    public enum NativeMode
    {
        EMPTY,
        TOP_K_SINGLE,
        TOP_K_RANGE,
        SINGLE_PARTITION_GROUP,
        RANGE,
        COUNT
    }

    public static final class NativePlan
    {
        public final NativeMode mode;
        public final TableMetadata table;
        public final Selection selection;
        public final StatementRestrictions restrictions;
        public final ReadQuery query;
        public final QueryState state;
        public final QueryOptions options;
        public final ConsistencyLevel consistencyLevel;
        /// What is returned of the rows, or null if they are counted.
        @Nullable
        final TrieProjection projection;
        /// Whether to return `TRIE_ROWS`, or else `ROWS`.
        final boolean returnsTrieRows;
        public final boolean isSingle;
        public final boolean isPaging;
        @Nullable
        public final PageSize pageSize;
        @Nullable
        public final PagingState incomingPaging;
        public final int userLimit;
        public final int remainingGlobal;
        public final int userPerPartitionLimit;
        public final DataLimits effectiveLimits;

        @Nullable
        final SinglePartitionPlan topKSinglePlan;
        @Nullable
        final TopKRangePlan topKRangePlan;
        @Nullable
        final List<SinglePartitionPlan> singlePartitionPlans;
        @Nullable
        final PartitionRangeReadCommand effectiveRangeCommand;
        @Nullable
        final List<ReplicaPlan.ForRangeRead> rangeReplicaPlans;

        NativePlan(NativeMode mode,
                   TableMetadata table,
                   Selection selection,
                   StatementRestrictions restrictions,
                   ReadQuery query,
                   QueryState state,
                   QueryOptions options,
                   ConsistencyLevel consistencyLevel,
                   @Nullable TrieProjection projection,
                   boolean returnsTrieRows,
                   boolean isSingle,
                   boolean isPaging,
                   @Nullable PageSize pageSize,
                   @Nullable PagingState incomingPaging,
                   int userLimit,
                   int remainingGlobal,
                   int userPerPartitionLimit,
                   DataLimits effectiveLimits,
                   @Nullable SinglePartitionPlan topKSinglePlan,
                   @Nullable TopKRangePlan topKRangePlan,
                   @Nullable List<SinglePartitionPlan> singlePartitionPlans,
                   @Nullable PartitionRangeReadCommand effectiveRangeCommand,
                   @Nullable List<ReplicaPlan.ForRangeRead> rangeReplicaPlans)
        {
            this.mode = mode;
            this.table = table;
            this.selection = selection;
            this.restrictions = restrictions;
            this.query = query;
            this.state = state;
            this.options = options;
            this.consistencyLevel = consistencyLevel;
            this.projection = projection;
            this.returnsTrieRows = returnsTrieRows;
            this.isSingle = isSingle;
            this.isPaging = isPaging;
            this.pageSize = pageSize;
            this.incomingPaging = incomingPaging;
            this.userLimit = userLimit;
            this.remainingGlobal = remainingGlobal;
            this.userPerPartitionLimit = userPerPartitionLimit;
            this.effectiveLimits = effectiveLimits;
            this.topKSinglePlan = topKSinglePlan;
            this.topKRangePlan = topKRangePlan;
            this.singlePartitionPlans = singlePartitionPlans;
            this.effectiveRangeCommand = effectiveRangeCommand;
            this.rangeReplicaPlans = rangeReplicaPlans;
        }
    }

    @Nullable
    public static SinglePartitionPlan planSinglePartition(SinglePartitionReadCommand command,
                                                          ConsistencyLevel consistencyLevel)
    {
        return isEligible(command) ? planReplicas(command, consistencyLevel) : null;
    }

    private static boolean isEligible(ReadCommand command)
    {
        return DatabaseDescriptor.isTrieReadPathEnabled()
               && TrieReadEligibility.isCommandEligible(command)
               && TrieReadEligibility.isTableEligible(command.metadata());
    }

    /// Plans a read whose command and table are eligible.
    @Nullable
    private static SinglePartitionPlan planReplicas(SinglePartitionReadCommand command, ConsistencyLevel consistencyLevel)
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(command.metadata().id);
        SpeculativeRetryPolicy retryPolicy = cfs.metadata().params.speculativeRetry;
        ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forRead(keyspace,
                                                                    command.partitionKey().getToken(),
                                                                    command.indexQueryPlan(),
                                                                    consistencyLevel,
                                                                    retryPolicy);
        boolean trackRepaired = DatabaseDescriptor.getRepairedDataTrackingForPartitionReadsEnabled();
        if (!TrieReadEligibility.isReplicaPlanEligible(command, replicaPlan, trackRepaired))
            return null;
        return new SinglePartitionPlan(command, cfs, retryPolicy, replicaPlan, consistencyLevel);
    }

    @Nullable
    public static SinglePartitionGroupPlan planSinglePartitionGroup(List<SinglePartitionReadCommand> commands,
                                                                    ConsistencyLevel consistencyLevel)
    {
        int cmdCount = commands.size();
        // The commands of a group only have different keys.
        if (cmdCount == 0 || !TrieReadEligibility.isGroupEligible(commands) || !isEligible(commands.get(0)))
            return null;

        List<SinglePartitionPlan> plans = new ArrayList<>(cmdCount);
        for (int i = 0; i < cmdCount; i++)
        {
            SinglePartitionPlan plan = planReplicas(commands.get(i), consistencyLevel);
            if (plan == null)
                return null;
            plans.add(plan);
        }
        return new SinglePartitionGroupPlan(plans, consistencyLevel);
    }

    @Nullable
    public static RangeSubQueryPlan planRangeSubQuery(PartitionRangeReadCommand rangeCommand,
                                                      ReplicaPlan.ForRangeRead replicaPlan,
                                                      boolean trackRepairedStatus)
    {
        if (!DatabaseDescriptor.isTrieReadPathEnabled())
            return null;
        if (!TrieReadEligibility.isEligible(rangeCommand, replicaPlan, trackRepairedStatus))
            return null;
        return new RangeSubQueryPlan(rangeCommand, replicaPlan);
    }

    @Nullable
    public static TopKRangePlan planTopKRange(PartitionRangeReadCommand command,
                                              ConsistencyLevel consistencyLevel)
    {
        if (!command.isTopK() || !DatabaseDescriptor.isTrieReadPathEnabled())
            return null;
        RangeCommands.ScanAllRangesPlan plan = RangeCommands.scanAllRangesPlan(command, consistencyLevel);
        if (plan == null || !TrieReadEligibility.isEligible(command, plan.replicaPlan.get(), false))
            return null;
        return new TopKRangePlan(command, plan.replicaPlan, plan.commands, consistencyLevel);
    }

    /// The filter for reads that return only primary key columns and use a single response as it is, or null if other columns
    /// are needed. It fetches the other columns, which tell what rows exist, but doesn't query their values. If responses are
    /// merged, the columns have to be queried, or read repair would not send them.
    @Nullable
    private static ColumnFilter filterWithoutValues(TableMetadata table, TrieProjection projection, StatementRestrictions restrictions, ColumnFilter filter)
    {
        if (!filter.isWildcard())
            return null;
        for (ColumnMetadata column : projection.columns)
        {
            if (!column.isPrimaryKeyColumn())
                return null;
        }
        return ColumnFilter.selection(table, RegularAndStaticColumns.NONE, restrictions.returnStaticContentOnPartitionWithNoRows());
    }

    @Nullable
    public static NativePlan planNativeRead(TableMetadata table,
                                            Selection selection,
                                            Selection.Selectors selectors,
                                            StatementRestrictions restrictions,
                                            ReadQuery query,
                                            boolean needsPostQueryOrdering,
                                            QueryState state,
                                            QueryOptions options,
                                            int userLimit,
                                            int userPerPartitionLimit,
                                            boolean hasOffset)
    {
        if (!DatabaseDescriptor.isTrieReadPathEnabled())
            return null;
        ConsistencyLevel cl = options.getConsistency();
        if (cl == null || cl.isSerialConsistency())
            return null;
        if (SchemaConstants.isSystemKeyspace(table.keyspace) || table.isVirtual() || table.hasMaskedColumns())
            return null;
        if (selection.isJson() || selection.isAggregate() || hasOffset)
            return null;
        if (selectors.getColumnFilter().subSelections() != null)
            return null;
        TrieProjection projection = selection.trieProjection();
        if (projection == null)
            return null;
        if (!TrieReadEligibility.isTableEligible(table))
            return null;
        boolean returnsTrieRows = DatabaseDescriptor.isTrieNativeProtocolEnabled()
                                  && state.getClientState().isTrieFormatEnabled()
                                  && options.getProtocolVersion().isGreaterOrEqualTo(ProtocolVersion.V5)
                                  && projection.canReturnTrieRows();

        boolean isSingle = query instanceof SinglePartitionReadCommand.Group;
        if (!isSingle && !(query instanceof PartitionRangeReadCommand))
            return null;

        boolean isTopK = isSingle
                         ? !((SinglePartitionReadCommand.Group) query).queries.isEmpty() && ((SinglePartitionReadCommand.Group) query).queries.get(0).isTopK()
                         : ((PartitionRangeReadCommand) query).isTopK();
        if (needsPostQueryOrdering && !isTopK)
            return null;

        PageSize pageSize = options.getPageSize();
        PagingState incomingPaging = options.getPagingState();
        boolean isPaging;
        if (isTopK)
        {
            if (incomingPaging != null)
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
            // The commands of a group only have different keys.
            if (!group.queries.isEmpty() && !TrieReadEligibility.isCommandEligible(group.queries.get(0)))
                return null;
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

        DataLimits baseLimits = query.limits();
        if (baseLimits.bytes() != DataLimits.NO_LIMIT)
            return null;

        int remainingGlobal = incomingPaging != null ? Math.min(userLimit, incomingPaging.remaining) : userLimit;
        if (remainingGlobal <= 0)
        {
            return new NativePlan(NativeMode.EMPTY, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                  isSingle, isPaging, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                  baseLimits, null, null, null, null, null);
        }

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

        try
        {
            if (isTopK)
            {
                if (isSingle)
                {
                    SinglePartitionReadCommand.Group group = (SinglePartitionReadCommand.Group) query;
                    DseReadGuard.checkReadCommands(group.queries);
                    SinglePartitionReadCommand trimmed = trimUnprojectedScoredSortColumn(
                        group.queries.get(0), projection.columns);
                    SinglePartitionPlan sp = planSinglePartition(trimmed, cl);
                    if (sp == null)
                        return null;
                    return new NativePlan(NativeMode.TOP_K_SINGLE, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                          true, false, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                          effectiveLimits, sp, null, null, null, null);
                }
                PartitionRangeReadCommand rangeCmd = (PartitionRangeReadCommand) query;
                DseReadGuard.checkReadCommand(rangeCmd);
                PartitionRangeReadCommand trimmed = trimUnprojectedScoredSortColumn(rangeCmd, projection.columns);
                TopKRangePlan tp = planTopKRange(trimmed, cl);
                if (tp == null)
                    return null;
                return new NativePlan(NativeMode.TOP_K_RANGE, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                      false, false, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                      effectiveLimits, null, tp, null, null, null);
            }

            if (isSingle)
            {
                SinglePartitionReadCommand.Group group = (SinglePartitionReadCommand.Group) query;
                DseReadGuard.checkReadCommands(group.queries);
                List<SinglePartitionPlan> singlePlans = planNativeSinglePartitionGroup(
                    group, table, baseLimits, effectiveLimits,
                    pageSize, remainingGlobal, userPerPartitionLimit, incomingPaging, cl);
                if (singlePlans == null)
                    return null;
                ColumnFilter withoutValues = filterWithoutValues(table, projection, restrictions, selectors.getColumnFilter());
                if (withoutValues != null)
                {
                    for (int i = 0; i < singlePlans.size(); i++)
                        singlePlans.set(i, singlePlans.get(i).withFilterOfSingleResponse(withoutValues));
                }
                return new NativePlan(NativeMode.SINGLE_PARTITION_GROUP, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                      true, isPaging, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                      effectiveLimits, null, null, singlePlans, null, null);
            }

            PartitionRangeReadCommand effectiveRange = buildEffectiveRangeCommand((PartitionRangeReadCommand) query, table, effectiveLimits, incomingPaging);
            if (effectiveRange == null)
            {
                return new NativePlan(NativeMode.EMPTY, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                      false, isPaging, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                      effectiveLimits, null, null, null, null, null);
            }

            DseReadGuard.checkReadCommand(effectiveRange);
            Iterator<ReplicaPlan.ForRangeRead> planIter = RangeCommands.rangePlans(effectiveRange, cl);
            List<ReplicaPlan.ForRangeRead> rangePlans = new ArrayList<>();
            boolean trackRepairedCfg = DatabaseDescriptor.getRepairedDataTrackingForRangeReadsEnabled();
            boolean usesSingleResponses = true;
            while (planIter.hasNext())
            {
                ReplicaPlan.ForRangeRead rp = planIter.next();
                boolean trackRepaired = trackRepairedCfg && rp.contacts().filter(Replica::isFull).size() > 1;
                if (!TrieReadEligibility.isReplicaPlanEligible(effectiveRange, rp, trackRepaired))
                    return null;
                rangePlans.add(rp);
                usesSingleResponses &= rp.contacts().size() == 1;
            }
            ColumnFilter withoutValues = filterWithoutValues(table, projection, restrictions, selectors.getColumnFilter());
            if (usesSingleResponses && withoutValues != null)
                effectiveRange = PartitionRangeReadCommand.create(effectiveRange.metadata(),
                                                                  effectiveRange.nowInSec(),
                                                                  withoutValues,
                                                                  effectiveRange.rowFilter(),
                                                                  effectiveRange.limits(),
                                                                  effectiveRange.dataRange(),
                                                                  effectiveRange.indexQueryPlan(),
                                                                  effectiveRange.isTrackingWarnings());
            return new NativePlan(NativeMode.RANGE, table, selection, restrictions, query, state, options, cl, projection, returnsTrieRows,
                                  false, isPaging, pageSize, incomingPaging, userLimit, remainingGlobal, userPerPartitionLimit,
                                  effectiveLimits, null, null, null, effectiveRange, rangePlans);
        }
        catch (UnavailableException e)
        {
            // Defer to standard StorageProxy execution so unavailable metrics and logging run identically.
            return null;
        }
    }

    /// Plans the read of a partition whose rows are counted for `SELECT count(*)`, or returns null if native reads cannot count
    /// them. The plan has the read of the first page (see [#planCountAfter]).
    @Nullable
    public static NativePlan planCount(TableMetadata table,
                                       Selection selection,
                                       StatementRestrictions restrictions,
                                       ReadQuery query,
                                       QueryState state,
                                       QueryOptions options)
    {
        ConsistencyLevel cl = options.getConsistency();
        if (!DatabaseDescriptor.isTrieReadPathEnabled() || cl.isSerialConsistency() || options.getPagingState() != null)
            return null;
        // A tracker is told about the rows, which are not returned here.
        if (StorageProxy.queryTracker() != QueryInfoTracker.NOOP)
            return null;
        if (SchemaConstants.isSystemKeyspace(table.keyspace) || table.isVirtual() || !TrieReadEligibility.isTableEligible(table))
            return null;
        if (!(query instanceof SinglePartitionReadCommand.Group) || query.limits() != DataLimits.NONE)
            return null;
        SinglePartitionReadCommand.Group group = (SinglePartitionReadCommand.Group) query;
        if (group.queries.size() != 1 || group.queries.get(0).indexQueryPlan() != null || !TrieReadEligibility.isCommandEligible(group.queries.get(0)))
            return null;

        PageSize pageSize = DatabaseDescriptor.getAggregationSubPageSize();
        DataLimits limits = query.limits().forPaging(pageSize);
        DseReadGuard.checkReadCommands(group.queries);
        try
        {
            List<SinglePartitionPlan> plans = planNativeSinglePartitionGroup(group, table, query.limits(), limits, pageSize, DataLimits.NO_LIMIT,
                                                                             DataLimits.NO_LIMIT, null, cl);
            if (plans == null)
                return null;
            return new NativePlan(NativeMode.COUNT, table, selection, restrictions, query, state, options, cl, null, false,
                                  true, true, pageSize, null, DataLimits.NO_LIMIT, DataLimits.NO_LIMIT, DataLimits.NO_LIMIT,
                                  limits, null, null, List.of(plans.get(0).countingRows()), null, null);
        }
        catch (UnavailableException e)
        {
            return null;
        }
    }

    /// Plans the read of the page of a count that comes after the row with the given clustering, or returns null if native reads
    /// cannot count it.
    @Nullable
    static SinglePartitionPlan planCountAfter(NativePlan plan, Clustering<?> last)
    {
        SinglePartitionReadCommand command = ((SinglePartitionReadCommand.Group) plan.query).queries.get(0);
        DataLimits limits = plan.query.limits().forPaging(plan.pageSize, command.partitionKey().getKey(), DataLimits.NO_LIMIT);
        SinglePartitionReadCommand page = SinglePartitionReadCommand.create(plan.table,
                                                                            command.nowInSec(),
                                                                            command.columnFilter(),
                                                                            command.rowFilter(),
                                                                            limits,
                                                                            command.partitionKey(),
                                                                            command.clusteringIndexFilter().forPaging(plan.table.comparator, last, false));
        if (command.isTrackingWarnings())
            page.trackWarnings();
        try
        {
            SinglePartitionPlan next = planSinglePartition(page, plan.consistencyLevel);
            return next == null ? null : next.countingRows();
        }
        catch (UnavailableException e)
        {
            return null;
        }
    }

    @Nullable
    private static List<SinglePartitionPlan> planNativeSinglePartitionGroup(SinglePartitionReadCommand.Group group,
                                                                            TableMetadata table,
                                                                            DataLimits baseLimits,
                                                                            DataLimits defaultLimits,
                                                                            @Nullable PageSize pageSize,
                                                                            int remainingGlobal,
                                                                            int userPerPartitionLimit,
                                                                            @Nullable PagingState incomingPaging,
                                                                            ConsistencyLevel cl)
    {
        List<SinglePartitionReadCommand> commands = group.queries;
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

        if (startIdx >= commands.size())
            return Collections.emptyList();

        List<SinglePartitionPlan> planned = new ArrayList<>(commands.size() - startIdx);
        for (int i = startIdx; i < commands.size(); i++)
        {
            SinglePartitionReadCommand origCmd = commands.get(i);
            SinglePartitionReadCommand cmd;
            if (i == startIdx && incomingPaging != null && incomingPaging.remainingInPartition == 0)
                continue;
            if (i == startIdx && pagingClustering != null)
            {
                int remInPart = userPerPartitionLimit == DataLimits.NO_LIMIT
                                ? DataLimits.NO_LIMIT
                                : Math.min(userPerPartitionLimit, incomingPaging.remainingInPartition);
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
            else
            {
                cmd = origCmd.withUpdatedLimit(defaultLimits);
                if (origCmd.isTrackingWarnings())
                    cmd.trackWarnings();
            }

            SinglePartitionPlan sp = planReplicas(cmd, cl);
            if (sp == null)
                return null;
            planned.add(sp);
        }
        return planned;
    }

    @Nullable
    private static PartitionRangeReadCommand buildEffectiveRangeCommand(PartitionRangeReadCommand command,
                                                                        TableMetadata table,
                                                                        DataLimits limits,
                                                                        @Nullable PagingState incomingPaging)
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
                    return null;
                nextRange = command.dataRange().forPaging(fromDk, table.comparator, lastCk, false);
            }
            else
            {
                AbstractBounds<PartitionPosition> afterDk = strictlyAfterPartition(command.dataRange().keyRange(), lastDk);
                if (afterDk == null)
                    return null;
                nextRange = command.dataRange().forSubRange(afterDk);
            }
            effectiveCmd = effectiveCmd.withUpdatedLimitsAndDataRange(limits, nextRange);
            if (command.isTrackingWarnings())
                effectiveCmd.trackWarnings();
        }
        return effectiveCmd;
    }

    static PageSize clampPageSize(PageSize pageSize, int remainingGlobal)
    {
        if (pageSize.getUnit() == PageSize.PageUnit.ROWS && remainingGlobal != DataLimits.NO_LIMIT && remainingGlobal < pageSize.getSize())
            return PageSize.inRows(remainingGlobal);
        return pageSize;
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
        if (!sortCol.isRegular() || containsColumn(projectedColumns, sortCol))
            return null;
        ColumnFilter cf = cmd.columnFilter();
        if (!cf.fetches(sortCol) || !cf.fetchedColumnIsQueried(sortCol))
            return null;

        RegularAndStaticColumns.Builder qb = RegularAndStaticColumns.builder();
        for (ColumnMetadata col : cf.queriedColumns().statics)
            qb.add(col);
        for (ColumnMetadata col : cf.queriedColumns().regulars)
        {
            if (col.compareTo(sortCol) != 0)
                qb.add(col);
        }
        return ColumnFilter.selection(cmd.metadata(), qb.build(), cf.fetchesAllColumns(true));
    }

    private static boolean containsColumn(List<ColumnMetadata> columns, ColumnMetadata target)
    {
        for (int i = 0; i < columns.size(); i++)
        {
            if (columns.get(i).compareTo(target) == 0)
                return true;
        }
        return false;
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
