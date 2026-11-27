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

package org.apache.cassandra.service.reads;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableSet;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.collect.Iterables;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.Clusterable;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.service.reads.repair.PartitionIteratorMergeListener;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.btree.BTreeSet;

/**
 * Helper in charge of collecting additional queries to be done on the coordinator to protect against invalid results
 * being included due to replica-side filtering (secondary indexes or {@code ALLOW * FILTERING}).
 * <p>
 * When using replica-side filtering with CL > ONE, a replica can send a stale result satisfying the filter, while 
 * updated replicas won't send a corresponding tombstone to discard that result during reconciliation. This helper 
 * identifies the rows in a replica response that don't have a corresponding row in other replica responses (or don't
 * have corresponding cell values), and requests them by primary key on the "silent" replicas in a second fetch round.
 * 
 * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-8272">CASSANDRA-8272</a>
 * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-8273">CASSANDRA-8273</a>
 * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-15907">CASSANDRA-15907</a>
 * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-19018">CASSANDRA-19018</a>
 */
@NotThreadSafe
public class ReplicaFilteringProtection<E extends Endpoints<E>>
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaFilteringProtection.class);
    private static final NoSpamLogger oneMinuteLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private static final Function<UnfilteredRowIterator, EncodingStats> NULL_TO_NO_STATS =
        rowIterator -> rowIterator == null ? EncodingStats.NO_STATS : rowIterator.stats();

    private final ReadCoordinator coordinator;
    private final Keyspace keyspace;
    private final ReadCommand command;
    private final ConsistencyLevel consistency;
    private final Dispatcher.RequestTime requestTime;
    private final E sources;
    private final TableMetrics tableMetrics;

    /** The filter that the coordinator applies to the merged, completed rows. */
    private final UnaryOperator<PartitionIterator> coordinatorFilter;

    private final QueryMergeListener mergeListener;

    private final int cachedRowsWarnThreshold;
    private final int cachedRowsFailThreshold;

    /** Tracks whether or not we've already hit the failure threshold, which makes the warning redundant. */
    private boolean hitFailureThreshold = false;

    private int currentRowsCached = 0; // tracks the current number of cached rows
    private int maxRowsCached = 0; // tracks the high watermark for the number of cached rows

    /**
     * Per-source list of the pending partitions seen by the merge listener, to be merged with the extra fetched rows.
     */
    private final List<Queue<PartitionBuilder>> originalPartitions;

    /** Whether to consume entire partitions or not in {@link #queryProtectedPartitions}. */
    private final boolean consumeEntirePartitions;

    /** Tracks the current partitions when not consuming entire partitions in {@link #queryProtectedPartitions}. */
    private RowIterator currentRowIterator = null;

    /** Counts the first-phase rows that the second phase returns, unless the query has no limits. */
    @Nullable
    private final CompleteRows completeRows;

    ReplicaFilteringProtection(ReadCoordinator coordinator,
                               Keyspace keyspace,
                               ReadCommand command,
                               ConsistencyLevel consistency,
                               Dispatcher.RequestTime requestTime,
                               E sources,
                               UnaryOperator<PartitionIterator> coordinatorFilter,
                               int cachedRowsWarnThreshold,
                               int cachedRowsFailThreshold,
                               DataLimits.Counter firstPhaseCounter)
    {
        this.coordinator = coordinator;
        this.keyspace = keyspace;
        this.command = command;
        // When it doesn't consume entire partitions, it hands the partition over to the second phase in several pages,
        // each of which restarts the per-partition count of the second phase, so it can't do that if there is a
        // per-partition limit. The GROUP BY counter of the second phase can't take several pages either, as its
        // GroupMaker expects each partition key once.
        this.consumeEntirePartitions = command.limits().isUnlimited()
                                       || !command.isLimitedToOnePartition()
                                       || command.rowFilter().hasStaticExpression()
                                       || command.limits().perPartitionCount() != DataLimits.NO_LIMIT
                                       || command.limits().isGroupByLimit();
        this.consistency = consistency;
        this.requestTime = requestTime;
        this.sources = sources;
        this.coordinatorFilter = coordinatorFilter;
        this.originalPartitions = new ArrayList<>(sources.size());

        for (int i = 0; i < sources.size(); i++)
        {
            originalPartitions.add(new ArrayDeque<>());
        }

        tableMetrics = ColumnFamilyStore.metricsFor(command.metadata().id);

        this.cachedRowsWarnThreshold = cachedRowsWarnThreshold;
        this.cachedRowsFailThreshold = cachedRowsFailThreshold;

        mergeListener = new QueryMergeListener();

        completeRows = command.limits().isUnlimited() ? null : new CompleteRows(firstPhaseCounter, coordinatorFilter);
    }

    private ReadResponse executeReadCommand(ReadCommand cmd, Replica source, ReplicaPlan.Shared<EndpointsForToken, ReplicaPlan.ForTokenRead> replicaPlan)
    {
        @SuppressWarnings("unchecked")
        DataResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver =
            new DataResolver<>(coordinator, cmd, replicaPlan, (NoopReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead>) NoopReadRepair.instance, requestTime);

        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> handler = new ReadCallback<>(resolver, cmd, replicaPlan, requestTime);

        if (source.isSelf() && coordinator.localReadSupported())
        {
            Stage.READ.maybeExecuteImmediately(new StorageProxy.LocalReadRunnable(cmd, handler, requestTime));
        }
        else
        {
            if (source.isTransient())
                cmd = cmd.copyAsTransientQuery(source);
            cmd = coordinator.maybeAllowOutOfRangeReads(cmd, consistency);
            MessagingService.instance().sendWithCallback(cmd.createMessage(false, requestTime), source.endpoint(), handler);
        }

        // We don't call handler.get() because we want to preserve tombstones since we're still in the middle of merging node results.
        handler.awaitResults();
        assert resolver.getMessages().size() == 1;
        return resolver.getMessages().get(0).payload;
    }

    private class PartitionMergeListerner implements UnfilteredRowIterators.MergeListener
    {
        final DecoratedKey key;
        final List<PartitionBuilder> builders = new ArrayList<>(sources.size());
        final RegularAndStaticColumns columns;
        final EncodingStats stats;
        final boolean[] silentRowAt;
        final boolean[] silentColumnAt;
        Clustering<?> lastClustering;
        
        PartitionMergeListerner(DecoratedKey partitionKey, List<UnfilteredRowIterator> versions)
        {
            key = partitionKey;
            columns = PartitionIteratorMergeListener.columns(versions);
            stats = EncodingStats.merge(versions, NULL_TO_NO_STATS);

            for (int i = 0; i < sources.size(); i++)
                builders.add(i, new PartitionBuilder(partitionKey, sources.get(i), columns, stats));

            silentRowAt = new boolean[builders.size()];
            silentColumnAt = new boolean[builders.size()];
        }

        @Override
        public void onMergedPartitionLevelDeletion(DeletionTime mergedDeletion, DeletionTime[] versions)
        {
            // cache the deletion time versions to be able to regenerate the original row iterator
            for (int i = 0; i < versions.length; i++)
                builders.get(i).setDeletionTime(versions[i]);
        }

        @Override
        public void onMergedRows(Row merged, Row[] versions)
        {
            if (!merged.isStatic())
                lastClustering = merged.clustering();

            // Cache the row versions to be able to regenerate the original row iterator:
            for (int i = 0; i < versions.length; i++)
                builders.get(i).addRow(versions[i]);

            // If all versions are empty, there's no divergence to resolve:
            if (merged.isEmpty())
                return;

            Arrays.fill(silentRowAt, false);

            // Mark replicas silent if they provide no data for the row:
            for (int i = 0; i < versions.length; i++)
                if (versions[i] == null || (merged.isStatic() && versions[i].isEmpty()))
                    silentRowAt[i] = true;

            // Even if there are no completely missing rows, replicas may still be silent about individual
            // columns, so we need to check for divergence at the column level:
            for (ColumnMetadata column : merged.isStatic() ? columns.statics : columns.regulars)
            {
                Arrays.fill(silentColumnAt, false);
                boolean allSilent = true;

                for (int i = 0; i < versions.length; i++)
                {
                    // If the version at this replica is null, we've already marked it as silent:
                    if (versions[i] != null && versions[i].getColumnData(column) == null)
                        silentColumnAt[i] = true;
                    else
                        allSilent = false;
                }

                for (int i = 0; i < versions.length; i++)
                    // Mark the replica silent if it is silent about this column and there is actually 
                    // divergence between the replicas. (i.e. If all replicas are silent for this 
                    // column, there is nothing to fetch to complete the row anyway.)
                    silentRowAt[i] |= silentColumnAt[i] && !allSilent;
            }

            boolean complete = true;
            for (int i = 0; i < silentRowAt.length; i++)
            {
                if (silentRowAt[i])
                {
                    builders.get(i).addToFetch(merged);
                    complete = false;
                }
            }

            if (completeRows != null)
            {
                if (merged.isStatic())
                    completeRows.setStaticRow(complete ? merged : null);
                else
                    completeRows.add(merged, complete);
            }
        }

        @Override
        public void onMergedRangeTombstoneMarkers(RangeTombstoneMarker merged, RangeTombstoneMarker[] versions)
        {
            // cache the marker versions to be able to regenerate the original row iterator
            for (int i = 0; i < versions.length; i++)
                builders.get(i).addRangeTombstoneMarker(versions[i]);
        }

        @Override
        public void close() {}

        public void populate()
        {
            for (int i = 0; i < sources.size(); i++)
                builders.get(i).closeOpenMarker(lastClustering);

            fetchWhereOnlyStaticRowIsReturned();
            completeFetchedPartitions();

            for (int i = 0; i < sources.size(); i++)
                originalPartitions.get(i).add(builders.get(i));
        }

        /**
         * Fetches the entire partition from each replica that returned its static row but no rows while another
         * replica returned rows of it. A read that returns static candidates gets a partition without matching rows as
         * its static row alone from a replica whose static row satisfies the static expressions (see
         * ReadCommand#returnsStaticCandidates), and that replica can still have rows that match with the columns of
         * other replicas, which it would have been read for in full had it returned nothing.
         */
        private void fetchWhereOnlyStaticRowIsReturned()
        {
            if (!command.returnsStaticCandidates() || !Iterables.any(builders, builder -> builder.returnedRows))
                return;

            for (PartitionBuilder builder : builders)
                if (!builder.staticRow.isEmpty() && !builder.returnedRows)
                    builder.fetchEntirePartition();
        }

        /**
         * With an expression on a static column, the entire partition is fetched from the replicas that are silent
         * about the static row. That brings rows that no replica returned, and the other replicas left out of what
         * they returned every row that doesn't satisfy the filter on their own data, deleted rows included. So the
         * rows that the coordinator would select from what is known of the partition (the fetched partitions, and
         * what the other replicas returned) are fetched from each other replica that didn't return them.
         */
        private void completeFetchedPartitions()
        {
            if (!Iterables.any(builders, builder -> builder.unresolvedStatic))
                return;

            List<UnfilteredRowIterator> known = new ArrayList<>(builders.size());
            for (PartitionBuilder builder : builders)
                known.add(builder.knownPartition());

            List<Clustering<?>> selected = new ArrayList<>();
            UnfilteredPartitionIterator merged = new SingletonUnfilteredPartitionIterator(UnfilteredRowIterators.merge(known));
            try (PartitionIterator partitions = coordinatorFilter.apply(UnfilteredPartitionIterators.filter(merged, command.nowInSec())))
            {
                while (partitions.hasNext())
                {
                    // an index filter can return null for a partition that it rejects entirely
                    try (RowIterator rows = partitions.next())
                    {
                        while (rows != null && rows.hasNext())
                            selected.add(rows.next().clustering());
                    }
                }
            }

            for (PartitionBuilder builder : builders)
                if (!builder.unresolvedStatic)
                    builder.addToFetchUnlessReturned(selected);
        }
    }

    private class QueryMergeListener implements UnfilteredPartitionIterators.MergeListener
    {
        private PartitionMergeListerner currentListener;

        @Override
        public void close()
        {
            // If we hit the failure threshold before consuming a single partition, record the current rows cached.
            maxRowsCached = Math.max(currentRowsCached, maxRowsCached);
            tableMetrics.rfpRowsCachedPerQuery.update(maxRowsCached);

            // The warning threshold is checked here, at the end of the query, so that the warning names the high
            // watermark for the whole query, and so that one query produces at most one warning.
            if (!hitFailureThreshold && maxRowsCached > cachedRowsWarnThreshold)
            {
                String message = String.format("Replica filtering protection has cached up to %d rows during query %s, " +
                                               "which is over the warning threshold of %d rows defined by " +
                                               "'cached_replica_rows_warn_threshold' in cassandra.yaml.",
                                               maxRowsCached, command.toCQLString(), cachedRowsWarnThreshold);

                ClientWarn.instance.warn(message);
                oneMinuteLogger.warn(message);
                Tracing.trace(message);
            }
        }

        @Override
        public UnfilteredRowIterators.MergeListener getRowMergeListener(DecoratedKey partitionKey, List<UnfilteredRowIterator> versions)
        {
            if (currentListener == null || !currentListener.key.equals(partitionKey))
            {
                currentListener = new PartitionMergeListerner(partitionKey, versions);
                if (completeRows != null)
                    completeRows.startPartition(partitionKey);
            }

            return currentListener;
        }

        public void populate()
        {
            if (currentListener != null)
                currentListener.populate();
        }
    }

    /**
     * This listener tracks both the accepted data and the primary keys of the rows that may be incomplete.
     * That way, once the query results are merged using this listener, subsequent calls to
     * {@link #queryProtectedPartitions(PartitionIterator, int)} will use the collected data to return a copy of the
     * data originally collected from the specified replica, completed with the potentially outdated rows.
     */
    UnfilteredPartitionIterators.MergeListener mergeController()
    {
        return mergeListener;
    }

    private void incrementCachedRows()
    {
        currentRowsCached++;

        // The failure threshold is checked on every increment, so that the query aborts as soon as it is crossed.
        if (currentRowsCached == cachedRowsFailThreshold + 1)
        {
            hitFailureThreshold = true;

            String message = String.format("Replica filtering protection has cached %d rows during query %s, " +
                                           "which is over the failure threshold of %d rows defined by " +
                                           "'cached_replica_rows_fail_threshold' in cassandra.yaml.",
                                           currentRowsCached, command.toCQLString(), cachedRowsFailThreshold);

            logger.error(message);
            Tracing.trace(message);
            throw new OverloadedException(message);
        }
    }

    private void releaseCachedRows(int count)
    {
        maxRowsCached = Math.max(currentRowsCached, maxRowsCached);
        currentRowsCached -= count;
    }

    /**
     * Returns the protected results for the specified replica. These are generated fetching the extra rows and merging
     * them with the cached original filtered results for that replica.
     *
     * @param merged the first iteration partitions, that should have been read used with the {@link #mergeController()}
     * @param source the source
     * @return the protected results for the specified replica
     */
    UnfilteredPartitionIterator queryProtectedPartitions(PartitionIterator merged, int source)
    {
        return new UnfilteredPartitionIterator()
        {
            final Queue<PartitionBuilder> partitions = originalPartitions.get(source);

            @Override
            public TableMetadata metadata()
            {
                return command.metadata();
            }

            @Override
            public void close()
            {
                if (currentRowIterator != null)
                    currentRowIterator.close();
            }

            @Override
            public boolean hasNext()
            {
                // If there are no cached partition builders for this source, advance the first phase iterator, which
                // will force the RFP merge listener to load rows from the next protected partition.
                if (partitions.isEmpty())
                {
                    if (consumeEntirePartitions)
                    {
                        if (merged.hasNext())
                        {
                            try (RowIterator partition = merged.next())
                            {
                                while (partition.hasNext())
                                    partition.next();

                                mergeListener.populate();
                            }
                        }
                    }
                    else
                    {
                        if (currentRowIterator == null || !currentRowIterator.hasNext())
                        {
                            // If there is an iterator, it's done, so just close it.
                            if (currentRowIterator != null)
                            {
                                currentRowIterator.close();
                                currentRowIterator = null;
                            }

                            // Take the next filtered partition from the merged partition iterator.
                            if (merged.hasNext())
                                currentRowIterator = merged.next();
                        }

                        if (currentRowIterator != null)
                        {
                            // Bound each page by rows and bytes before short-read protection fetches more data.
                            DataLimits.Counter counter = DataLimits.cqlLimits(command.limits().count())
                                                                   .withBytesLimit(command.limits().bytes())
                                                                   .newCounter(command.nowInSec(), true, false, command.metadata().enforceStrictLiveness());
                            counter.applyToPartition(currentRowIterator.partitionKey(), currentRowIterator.staticRow());
                            while (!counter.isDone() && currentRowIterator.hasNext())
                                counter.applyToRow(currentRowIterator.next());

                            // If we actually consumed a row, checkpoint to populate the builders.
                            if (counter.rowsCounted() > 0)
                                mergeListener.populate();
                        }
                    }
                }

                return !partitions.isEmpty();
            }

            @Override
            public UnfilteredRowIterator next()
            {
                PartitionBuilder builder = partitions.poll();
                assert builder != null;
                return builder.protectedPartition();
            }
        };
    }

    /**
     * Counts the first-phase rows that no replica is silent about and that match the row filter. Nothing is fetched
     * to complete such a row, so the second phase merges the same versions of it, and returns it. The rows are counted
     * by the merged result counter of the first phase, which isn't applied to the first-phase rows, as they include
     * rows that the second phase filters out, but which short read protection checks: once it is done, or done for the
     * partition, the replicas aren't asked for more rows, as the rows merged so far already fill the limits.
     * <p>
     * The rows are counted one at a time as they come, after the start of their merged partition, for every kind of
     * limit, and so is the static row of a partition without merged rows, when the next partition starts. Each row is
     * filtered with the merged static row of its partition, as the second phase filters it. The rows of a partition
     * whose static row some replica is silent about aren't counted, as the static row that the second phase completes
     * can stop matching the filter.
     * <p>
     * A GROUP BY counter counts the groups of the rows, and closes a group when the next one starts, also when the next
     * partition starts. A group whose last row is the last row of a replica's response can tell short read protection
     * that the replica isn't needed (see DataLimits#isCompleteWithLastRowOf). The rows that it doesn't count, as some
     * replica is silent about them, can only make more groups, so the result has at least as many as it counts.
     */
    private class CompleteRows
    {
        private final DataLimits.Counter counter;
        private final UnaryOperator<PartitionIterator> rowFilter;

        private DecoratedKey partitionKey;
        // the merged static row of the partition, or null if some replica is silent about it
        private Row staticRow;
        // whether the second phase can return rows of the partition, instead of its static row alone
        private boolean mayHaveRows;
        // whether the second phase can return rows of the partition that aren't counted, which, with a per-partition
        // limit, take the place of the rows after them
        private boolean mayHaveUncountedRows;
        // whether a row of the partition is counted
        private boolean hasCountedRows;

        private CompleteRows(DataLimits.Counter counter, UnaryOperator<PartitionIterator> rowFilter)
        {
            this.counter = counter;
            this.rowFilter = rowFilter;
        }

        private void startPartition(DecoratedKey key)
        {
            // the second phase returns a partition without rows for its static row if the filter keeps it
            if (partitionKey != null && staticRow != null && !staticRow.isEmpty() && !mayHaveRows && !counter.isDone() && isKept(null))
                counter.countStaticRow(staticRow);

            partitionKey = key;
            staticRow = Rows.EMPTY_STATIC_ROW;
            mayHaveRows = false;
            mayHaveUncountedRows = false;
            hasCountedRows = false;
            if (!counter.isDone())
                counter.countPartitionStart(key);
        }

        /**
         * @param merged the merged static row, or {@code null} if some replica is silent about it
         */
        private void setStaticRow(@Nullable Row merged)
        {
            if (merged == null)
            {
                staticRow = null;
                return;
            }
            Row row = purge(merged);
            staticRow = row == null ? Rows.EMPTY_STATIC_ROW : row;
        }

        /**
         * @param complete whether no replica is silent about the row
         */
        private void add(Row merged, boolean complete)
        {
            mayHaveRows = true;
            mayHaveUncountedRows |= !complete;
            // an iteration with the counter applied doesn't go past the rows that fill the limits of the partition
            if (!complete || staticRow == null || counter.isDoneForPartition()
                || (mayHaveUncountedRows && command.limits().perPartitionCount() != DataLimits.NO_LIMIT))
                return;

            Row row = purge(merged);
            if (row != null && isKept(row))
            {
                // the static row's bytes are counted with the first row of the partition, as the second phase does
                if (!hasCountedRows && !staticRow.isEmpty())
                    counter.countStaticRow(staticRow);
                hasCountedRows = true;
                counter.countRow(row);
            }
        }

        // The second phase purges the merged rows before filtering them
        private Row purge(Row merged)
        {
            return merged.purge(DeletionPurger.PURGE_ALL, command.nowInSec(), command.metadata().enforceStrictLiveness());
        }

        /**
         * Whether the row filter of the second phase keeps the given row of the partition, or the partition without
         * rows if the row is {@code null}.
         */
        private boolean isKept(@Nullable Row row)
        {
            try (PartitionIterator partitions = rowFilter.apply(PartitionIterators.singletonIterator(partition(row))))
            {
                if (!partitions.hasNext())
                    return false;

                try (RowIterator partition = partitions.next())
                {
                    return partition != null && (row == null || partition.hasNext());
                }
            }
        }

        private RowIterator partition(@Nullable Row row)
        {
            Iterator<Row> partitionRows = row == null ? Collections.emptyIterator() : Collections.singletonList(row).iterator();
            return new RowIterator()
            {
                @Override
                public TableMetadata metadata()
                {
                    return command.metadata();
                }

                @Override
                public boolean isReverseOrder()
                {
                    return command.isReversed();
                }

                @Override
                public RegularAndStaticColumns columns()
                {
                    return command.metadata().regularAndStaticColumns();
                }

                @Override
                public DecoratedKey partitionKey()
                {
                    return partitionKey;
                }

                @Override
                public Row staticRow()
                {
                    return staticRow;
                }

                @Override
                public boolean hasNext()
                {
                    return partitionRows.hasNext();
                }

                @Override
                public Row next()
                {
                    return partitionRows.next();
                }

                @Override
                public void close()
                {
                }
            };
        }
    }

    private class PartitionBuilder
    {
        private final DecoratedKey key;
        private final Replica source;
        private final RegularAndStaticColumns columns;
        private final EncodingStats stats;

        private DeletionTime deletionTime;
        private Row staticRow = Rows.EMPTY_STATIC_ROW;
        private final Queue<Unfiltered> contents = new ArrayDeque<>();
        private DeletionTime openDeletion;
        private RangeTombstoneMarker reopenMarker;
        private BTreeSet.Builder<Clustering<?>> toFetch;
        private int partitionRowsCached;

        private boolean unresolvedStatic = false;
        private ReadResponse fetched;
        private boolean returnedRows;

        private PartitionBuilder(DecoratedKey key, Replica source, RegularAndStaticColumns columns, EncodingStats stats)
        {
            this.key = key;
            this.source = source;
            this.columns = columns;
            this.stats = stats;
        }

        private void setDeletionTime(DeletionTime deletionTime)
        {
            this.deletionTime = deletionTime;
        }

        private void addRow(Row row)
        {
            partitionRowsCached++;

            incrementCachedRows();

            // Note that even null rows are counted against the row caching limit. The assumption is that
            // a subsequent protection query will later fetch the row onto the heap anyway.
            if (row == null)
                return;

            if (row.isStatic())
            {
                staticRow = row;
            }
            else
            {
                returnedRows = true;
                addReopenMarker();
                contents.add(row);
            }
        }

        private void addRangeTombstoneMarker(RangeTombstoneMarker marker)
        {
            if (null == marker)
                return;

            boolean reversed = command.isReversed();
            addReopenMarker();
            openDeletion = marker.isOpen(reversed) ? marker.openDeletionTime(reversed) : null;
            contents.add(marker);
        }

        /**
         * Each page's protected partition must close the ranges it opens, as the next page is merged separately.
         * Close an open range after the last row of the page, and reopen it before this replica's next item.
         */
        private void closeOpenMarker(Clustering<?> lastClustering)
        {
            if (null == openDeletion)
                return;

            assert null != lastClustering : "open deletion with no merged row to anchor the close bound at";

            // A replica with nothing since the previous page still needs the range, to shadow other replicas' rows.
            addReopenMarker();
            boolean reversed = command.isReversed();
            contents.add(RangeTombstoneBoundMarker.inclusiveClose(reversed, lastClustering, openDeletion));
            reopenMarker = RangeTombstoneBoundMarker.exclusiveOpen(reversed, lastClustering, openDeletion);
        }

        private void addReopenMarker()
        {
            if (null == reopenMarker)
                return;

            contents.add(reopenMarker);
            reopenMarker = null;
        }

        /**
         * Adds the given clusterings, in the order of the query, to the rows to fetch, except those that this replica
         * returned: what it returned is already its version of the row.
         */
        private void addToFetchUnlessReturned(List<Clustering<?>> clusterings)
        {
            Comparator<Clusterable> comparator = command.isReversed() ? command.metadata().comparator.reversed()
                                                                      : command.metadata().comparator;
            Iterator<Unfiltered> returned = contents.iterator();
            Unfiltered next = returned.hasNext() ? returned.next() : null;
            for (Clustering<?> clustering : clusterings)
            {
                while (next != null && (!next.isRow() || comparator.compare(next, clustering) < 0))
                    next = returned.hasNext() ? returned.next() : null;

                if (next == null || comparator.compare(next, clustering) != 0)
                {
                    if (toFetch == null)
                        toFetch = BTreeSet.builder(command.metadata().comparator);
                    toFetch.add(clustering);
                }
            }
        }

        /**
         * What is known of this replica's partition before the rows to fetch by name are fetched: what the replica
         * returned, merged with its entire partition if the static row is unresolved. Unlike
         * {@link #protectedPartition()}, this doesn't consume what the replica returned.
         */
        private UnfilteredRowIterator knownPartition()
        {
            Iterator<Unfiltered> returned = contents.iterator();
            UnfilteredRowIterator original = new AbstractUnfilteredRowIterator(command.metadata(), key, deletionTime, columns,
                                                                               staticRow, command.isReversed(), stats)
            {
                @Override
                protected Unfiltered computeNext()
                {
                    return returned.hasNext() ? returned.next() : endOfData();
                }
            };

            return unresolvedStatic ? mergeFetched(original) : original;
        }

        private void fetchEntirePartition()
        {
            if (toFetch == null)
                toFetch = BTreeSet.builder(command.metadata().comparator);
            unresolvedStatic = true;
        }

        private void addToFetch(Row row)
        {
            if (toFetch == null)
                toFetch = BTreeSet.builder(command.metadata().comparator);

            if (row.isStatic())
                // If there is an expression on a static column, the static row must be marked unresolved and the 
                // partition fetched, as completing the static row could produce matches across the entire partition.
                // The static row itself will still be retrieved and completed if there is any unresolved non-static 
                // row, however, ensuring the latest static values are returned from the query.
                unresolvedStatic = command.rowFilter().hasStaticExpression();
            else
                toFetch.add(row.clustering());
        }

        private UnfilteredRowIterator originalPartition()
        {
            return new UnfilteredRowIterator()
            {
                @Override
                public DeletionTime partitionLevelDeletion()
                {
                    return deletionTime;
                }

                @Override
                public EncodingStats stats()
                {
                    return stats;
                }

                @Override
                public TableMetadata metadata()
                {
                    return command.metadata();
                }

                @Override
                public boolean isReverseOrder()
                {
                    return command.isReversed();
                }

                @Override
                public RegularAndStaticColumns columns()
                {
                    return columns;
                }

                @Override
                public DecoratedKey partitionKey()
                {
                    return key;
                }

                @Override
                public Row staticRow()
                {
                    return staticRow;
                }

                @Override
                public void close()
                {
                    releaseCachedRows(partitionRowsCached);
                    toFetch = null;
                    // TODO: the counters might not be accurate for the static row at this point?
                }

                @Override
                public boolean hasNext()
                {
                    return !contents.isEmpty();
                }

                @Override
                public Unfiltered next()
                {
                    return contents.poll();
                }
            };
        }

        private UnfilteredRowIterator protectedPartition()
        {
            UnfilteredRowIterator original = originalPartition();
            return toFetch == null ? original : mergeFetched(original);
        }

        /**
         * Merges the given rows of this replica with the rows to fetch from it. The entire partition of an unresolved
         * static row is only fetched once. Rows to fetch by name are fetched on every call: a partition read with a
         * limit is populated at several checkpoints, and each of them can add rows to fetch.
         */
        private UnfilteredRowIterator mergeFetched(UnfilteredRowIterator original)
        {
            ReadResponse response = fetched;
            if (response == null)
            {
                response = fetchFromSource();
                if (unresolvedStatic)
                    fetched = response;
            }

            try (UnfilteredPartitionIterator partitions = response.makeIterator(command))
            {
                if (partitions.hasNext())
                {
                    try (UnfilteredRowIterator fetchedRows = partitions.next())
                    {
                        return UnfilteredRowIterators.merge(Arrays.asList(original, fetchedRows));
                    }
                }
            }

            return original;
        }

        private ReadResponse fetchFromSource()
        {
            assert toFetch != null;

            NavigableSet<Clustering<?>> clusterings = toFetch.build();
            tableMetrics.replicaFilteringProtectionRequests.mark();

            if (logger.isTraceEnabled())
                logger.trace("Requesting rows {} in partition {} from {} for replica filtering protection",
                             clusterings, key, source);

            Tracing.trace("Requesting {} rows in partition {} from {} for replica filtering protection",
                          clusterings.size(), key, source);

            // If there is an unresolved static column, we must fetch the entire partition, as static column predicates
            // may produce row matches across the entire partition. If there are only non-static rows to complete, we
            // query the partition specifically for the corresponding cluterings by name. In either case, we do not
            // provide a limit. (In the unresolved static case, we have no way of knowing how many stale rows we might
            // read on a silent replica before finding a live one.)
            ClusteringIndexFilter filter = unresolvedStatic ? command.clusteringIndexFilter(key)
                                                            : new ClusteringIndexNamesFilter(clusterings, command.isReversed());

            SinglePartitionReadCommand cmd = SinglePartitionReadCommand.create(command.metadata(),
                                                                               command.nowInSec(),
                                                                               command.columnFilter(),
                                                                               RowFilter.none(),
                                                                               DataLimits.NONE,
                                                                               key,
                                                                               filter);

            ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forSingleReplicaRead(keyspace, key.getToken(), source);

            try
            {
                return executeReadCommand(cmd, source, ReplicaPlan.shared(replicaPlan));
            }
            catch (ReadTimeoutException e)
            {
                int blockFor = consistency.blockFor(replicaPlan.replicationStrategy());
                throw new ReadTimeoutException(consistency, blockFor - 1, blockFor, true);
            }
            catch (UnavailableException e)
            {
                int blockFor = consistency.blockFor(replicaPlan.replicationStrategy());
                throw UnavailableException.create(consistency, blockFor, blockFor - 1);
            }
        }
    }
}
