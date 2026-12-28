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

package org.apache.cassandra.index.sai;

import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;

import io.github.jbellis.jvector.util.Bits;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.disk.vector.RerankFloor;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * Tracks state relevant to the execution of a single query, including metrics and timeout monitoring.
 */
@NotThreadSafe // this should only be manipulated by the single thread running the query it belongs to
public class QueryContext
{
    public static final boolean DISABLE_TIMEOUT = CassandraRelevantProperties.TEST_SAI_DISABLE_TIMEOUT.getBoolean();

    /** How many steps of a loop {@link #checkpointPeriodically} lets pass between checks. Must be a power of two. */
    private static final int CHECKPOINT_INTERVAL = 1024;

    private final ReadCommand command;
    @Nullable
    private Prefetches vectorPrefetches;

    /** The thread ID that the query is running on, used to verify single-threaded access. */
    private final long owningThreadId = Thread.currentThread().getId();

    /** The query start time, in nanoseconds. Used to measure the query execution time. */
    private final long queryStartTimeNanos;

    /**
     * Whether the query has timed out, checked at {@link #checkpoint()}.
     */
    private boolean queryTimedOut = false;

    /** Number of sstables visited by the query. */
    private long sstablesHit = 0;

    /** Number of index segments having results for the query. */
    private long segmentsHit = 0;

    /**
     * Number of partition/row keys fetched from the indexes and that will be used to fetch rows from the base table.
     * They will be either partition keys in AA, or row keys in the later row-aware disk formats.
     */
    private long keysFetched = 0;

    /** Number of live partitions fetched from the storage engine, before post-filtering. */
    private long partitionsFetched = 0;

    /** Number of live partitions returned to the coordinator, after post-filtering. */
    private long partitionsReturned = 0;

    /** Number of deleted partitions that have been fetched. */
    private long partitionTombstonesFetched = 0;

    /** Number of live rows fetched from the storage engine, before post-filtering. */
    private long rowsFetched = 0;
    // the row count estimates that failed, for which the query planner assumed that all the rows of the index match
    private long estimatesFailed = 0;

    /** Number of live rows returned to the coordinator, after post-filtering. */
    private long rowsReturned = 0;

    /** Number of deleted individual rows or ranges of rows that have been fetched. */
    private long rowTombstonesFetched = 0;

    /** Number of cells fetched from the storage engine, regardless of liveness, before post-filtering. */
    private long cellsFetched = 0;

    /** Number of cells returned to the coordinator, regardless of liveness, after post-filtering. */
    private long cellsReturned = 0;

    /** Number of trie (literal or key) segments visited by the query. */
    private long trieSegmentsHit = 0;

    /** Number of times the query has jumped to the position of a row ID within a trie (literal or key) posting list. */
    private long triePostingsSkips = 0;

    /** Number of times the query has advanced into a trie (literal or key) posting list. */
    private long triePostingsDecodes = 0;

    /** Total capacity of all LazyMergePostingLists allocated during the query across all trie segments. */
    private long totalPostingListMergeQueueCapacity = 0;

    /** Maximum capacity of a LazyMergePostingList candidate queue observed during the query across all trie segments. */
    private long maxPostingListMergeQueueCapacity = 0;

    /** Number of merge queue allocations. */
    private long postingListMergeQueueAllocations = 0;

    /** Number of merge queue reallocations (resizes). */
    private long postingListMergeQueueReallocations = 0;

    /** Number of trie posting lists opened during the query. */
    private long triePostingListsOpened = 0;

    /** Number of trie posting lists closed during the query. */
    private long triePostingListsClosed = 0;

    /** Number of trie posting lists open now. */
    private long openTriePostingLists = 0;

    /** Maximum number of trie posting lists open at the same time during the query. */
    private long maxOpenTriePostingLists = 0;

    /** Number of BKD (numeric) segments visited by the query. */
    private long bkdSegmentsHit = 0;

    /** Number of BKD (numeric) merged posting lists visited by the query. */
    private long bkdPostingListsHit = 0;

    /** Number of times the query has jumped to the position of a row ID within a BKD (numeric) posting list. */
    private long bkdPostingsSkips = 0;

    /** Number of times the query has advanced into a BKD (numeric) posting list. */
    private long bkdPostingsDecodes = 0;

    /** Cumulative time spent searching ANN graph, in nanoseconds. */
    private long annGraphSearchLatency = 0;

    /** The ordering of an ANN query and the number of rows it wants from all indexes together. */
    @Nullable
    private Orderer annOrderer;
    private int annLimit;
    /** The rerank floors of an ANN query, as the approximate scores of segments with different compressions can't be compared. */
    @Nullable
    private Map<VectorCompression, RerankFloor> annRerankFloors;
    /** The same, for searches that switched to cosine for dot product, whose scores are on another scale. */
    @Nullable
    private Map<VectorCompression, RerankFloor> annCosineRerankFloors;

    private long postFilteringReadLatency = 0;

    // Determines the order of using indexes for filtering and sorting.
    // Null means the query execution order hasn't been decided yet.
    private FilterSortOrder filterSortOrder = null;

    /**
     * Estimates the number of rows (in all sstables and memtables) within the key range of the query, null if not
     * known. Set by the query controller before the indexes are searched, evaluated on first use only.
     */
    @Nullable
    private LongSupplier estimatedRowsInQueryRangeSupplier;

    /** The value of {@link #estimatedRowsInQueryRangeSupplier}, or -1 if not evaluated yet. */
    private long estimatedRowsInQueryRange = -1;

    /** Metrics about the query plan. */
    private PlanInfo queryPlanInfo;

    /**
     * Whether the local query found index matches in memtables or on unrepaired SSTables, computed only for a filter
     * that isn't strict. If not, the post-filtering can keep its intersections (see
     * QueryController#usesStrictFiltering).
     */
    private boolean hasUnrepairedMatches = false;

    @VisibleForTesting
    public QueryContext()
    {
        this(null);
    }

    public QueryContext(ReadCommand command)
    {
        this.command = command;
        this.queryStartTimeNanos = MonotonicClock.Global.approxTime.now();
    }

    /**
     * @return the maximum number of results the read command returns, {@code Integer.MAX_VALUE} if it is unlimited
     * or if there is no command
     */
    public int rowLimit()
    {
        return command == null ? Integer.MAX_VALUE : command.limits().count();
    }

    /**
     * @return estimated number of rows (in all sstables and memtables) within the key range of the query,
     * or -1 if not known
     */
    public long estimatedRowsInQueryRange()
    {
        long rows = estimatedRowsInQueryRange;
        if (rows < 0 && estimatedRowsInQueryRangeSupplier != null)
        {
            rows = estimatedRowsInQueryRangeSupplier.getAsLong();
            estimatedRowsInQueryRange = rows;
        }
        return rows;
    }

    public void setEstimatedRowsInQueryRange(LongSupplier rows)
    {
        this.estimatedRowsInQueryRangeSupplier = rows;
        this.estimatedRowsInQueryRange = -1;
    }

    /**
     * @return {@code true} if the local query found index matches in Memtable indexes or in indexes on unrepaired
     * SSTables, {@code false} otherwise
     */
    public boolean hasUnrepairedMatches()
    {
        return hasUnrepairedMatches;
    }

    /**
     * Records that the local query found index matches in Memtable indexes or in indexes on unrepaired SSTables.
     */
    public void markUnrepairedMatches()
    {
        hasUnrepairedMatches = true;
    }

    public long totalQueryTimeNs()
    {
        checkThreadOwnership();
        return MonotonicClock.Global.approxTime.now() - queryStartTimeNanos;
    }

    public void addSstablesHit(long val)
    {
        checkThreadOwnership();
        sstablesHit += val;
    }

    public void addSegmentsHit(long val)
    {
        checkThreadOwnership();
        segmentsHit += val;
    }

    public void addKeysFetched(long val)
    {
        checkThreadOwnership();
        keysFetched += val;
    }

    public void addPartitionsFetched(long val)
    {
        checkThreadOwnership();
        partitionsFetched += val;
    }

    public void addPartitionsReturned(long val)
    {
        checkThreadOwnership();
        partitionsReturned += val;
    }

    public void addPartitionTombstonesFetched(long val)
    {
        checkThreadOwnership();
        partitionTombstonesFetched += val;
    }

    public void addRowsFetched(long val)
    {
        checkThreadOwnership();
        rowsFetched += val;
    }

    public void addEstimateFailure()
    {
        checkThreadOwnership();
        estimatesFailed++;
    }

    public void addRowsReturned(long val)
    {
        checkThreadOwnership();
        rowsReturned += val;
    }

    public void addRowTombstonesFetched(long val)
    {
        checkThreadOwnership();
        rowTombstonesFetched += val;
    }

    public void addCellsFetched(long val)
    {
        checkThreadOwnership();
        cellsFetched += val;
    }

    public void addCellsReturned(long val)
    {
        checkThreadOwnership();
        cellsReturned += val;
    }

    public void addTrieSegmentsHit(long val)
    {
        checkThreadOwnership();
        trieSegmentsHit += val;
    }

    public void addTriePostingsSkips(long val)
    {
        checkThreadOwnership();
        triePostingsSkips += val;
    }

    public void addTriePostingsDecodes(long val)
    {
        checkThreadOwnership();
        triePostingsDecodes += val;
    }

    public void onPostingListMergeQueueCapacityChange(int oldCapacity, int newCapacity)
    {
        checkThreadOwnership();
        if (oldCapacity == 0)
            postingListMergeQueueAllocations++;
        else if (newCapacity > 0)
            postingListMergeQueueReallocations++;

        if (newCapacity > oldCapacity)
            totalPostingListMergeQueueCapacity += (newCapacity - oldCapacity);

        if (newCapacity > maxPostingListMergeQueueCapacity)
            maxPostingListMergeQueueCapacity = newCapacity;
    }

    public long maxPostingListMergeQueueCapacity()
    {
        return maxPostingListMergeQueueCapacity;
    }

    public void onTriePostingListOpen()
    {
        checkThreadOwnership();
        triePostingListsOpened++;
        openTriePostingLists++;
        if (openTriePostingLists > maxOpenTriePostingLists)
            maxOpenTriePostingLists = openTriePostingLists;
    }

    public void onTriePostingListClose()
    {
        checkThreadOwnership();
        triePostingListsClosed++;
        assert openTriePostingLists > 0 : "Open posting lists counter underflow";
        openTriePostingLists--;
    }

    public long totalPostingListMergeQueueCapacity()
    {
        return totalPostingListMergeQueueCapacity;
    }

    public long postingListMergeQueueAllocations()
    {
        return postingListMergeQueueAllocations;
    }

    public long postingListMergeQueueReallocations()
    {
        return postingListMergeQueueReallocations;
    }

    public long triePostingListsOpened()
    {
        return triePostingListsOpened;
    }

    public long triePostingListsClosed()
    {
        return triePostingListsClosed;
    }

    public long maxOpenTriePostingLists()
    {
        return maxOpenTriePostingLists;
    }

    public void addBkdSegmentsHit(long val)
    {
        checkThreadOwnership();
        bkdSegmentsHit += val;
    }

    public void addBkdPostingListsHit(long val)
    {
        checkThreadOwnership();
        bkdPostingListsHit += val;
    }

    public void addBkdPostingsSkips(long val)
    {
        checkThreadOwnership();
        bkdPostingsSkips += val;
    }

    public void addBkdPostingsDecodes(long val)
    {
        checkThreadOwnership();
        bkdPostingsDecodes += val;
    }

    /**
     * Lets a query count the nodes of a vector graph that are compared, and stop the search by an exception.
     *
     * @return the nodes that are accepted, which are asked for each one that is compared
     */
    public Bits limitAnnSearch(Bits acceptBits)
    {
        return acceptBits;
    }

    public void addAnnGraphSearchLatency(long val)
    {
        checkThreadOwnership();
        annGraphSearchLatency += val;
    }

    public void addPostFilteringReadLatency(long val)
    {
        checkThreadOwnership();
        postFilteringReadLatency += val;
    }

    /**
     * @return for the full vectors that the query compares next
     */
    public Prefetches vectorPrefetches()
    {
        if (vectorPrefetches == null)
            vectorPrefetches = new Prefetches();
        return vectorPrefetches;
    }

    public void closeVectorPrefetches()
    {
        if (vectorPrefetches != null)
            vectorPrefetches.close();
    }

    /**
     * Calls {@link #checkpoint()} once every {@link #CHECKPOINT_INTERVAL} calls of a loop, for loops whose steps are
     * too cheap to check each time.
     *
     * @param count the number of steps of the loop so far
     * @throws AbortedOperationException if the query has timed out
     */
    public void checkpointPeriodically(int count)
    {
        if ((count & (CHECKPOINT_INTERVAL - 1)) == 0)
            checkpoint();
    }

    /**
     * Checks if the query has exceeded its execution quota and aborts it if it has timed out.
     *
     * @throws AbortedOperationException if the query has timed out
     */
    public void checkpoint()
    {
        checkThreadOwnership();

        if (command != null && !DISABLE_TIMEOUT && command.isAborted())
        {
            queryTimedOut = true;
            throw new AbortedOperationException();
        }
    }

    /**
     * Starts an ANN search of all indexes, without the rerank floors of an earlier one.
     */
    public void startAnnSearch(Orderer orderer, int limit)
    {
        checkThreadOwnership();
        annOrderer = orderer;
        annLimit = limit;
        annRerankFloors = null;
        annCosineRerankFloors = null;
    }

    /**
     * @param compression the compression of the vectors of a segment
     * @return the floor from the segments with the same compression that were searched before, null outside of an ANN search
     */
    @Nullable
    public RerankFloor getAnnRerankFloor(VectorCompression compression, boolean switchedToCosine)
    {
        checkThreadOwnership();
        if (annOrderer == null)
            return null;
        Map<VectorCompression, RerankFloor> floors = switchedToCosine ? annCosineRerankFloors : annRerankFloors;
        if (floors == null)
        {
            floors = new HashMap<>();
            if (switchedToCosine)
                annCosineRerankFloors = floors;
            else
                annRerankFloors = floors;
        }
        return floors.computeIfAbsent(compression, c -> new RerankFloor(annLimit, annOrderer.rerankKFor(annLimit, c)));
    }

    public long getPostFilteringReadLatency()
    {
        checkThreadOwnership();
        return postFilteringReadLatency;
    }

    /**
     * Determines the order of filtering and sorting operations.
     * Currently used only by vector search.
     */
    public enum FilterSortOrder
    {
        /** First get the matching keys from the non-vector indexes, then use vector index to return the top K by similarity order */
        SEARCH_THEN_ORDER,

        /** First get the candidates in ANN order from the vector index, then fetch the rows and filter them until we find K matching the predicates */
        SCAN_THEN_FILTER
    }

    public void recordQueryPlan(Plan.RowsIteration originalPlan, Plan.RowsIteration optimizedPlan)
    {
        if (CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.getBoolean())
            this.queryPlanInfo = new PlanInfo(originalPlan, optimizedPlan);
    }

    /**
     * @return a {@link Snapshot} representing an immutable version of this query context.
     */
    public Snapshot snapshot()
    {
        checkThreadOwnership();
        return new Snapshot(this);
    }

    /**
     * Verifies that the current thread is the owning thread of this QueryContext.
     * This is used to enforce single-threaded access to the QueryContext.
     *
     * @throws AssertionError if assertions are enabled and the current thread is not the owning thread
     */
    private void checkThreadOwnership()
    {
        assert Thread.currentThread().getId() == owningThreadId
                : String.format("QueryContext accessed from wrong thread. Expected thread ID: %d, Actual thread: %s (ID: %d)",
                owningThreadId, Thread.currentThread().getName(), Thread.currentThread().getId());
    }

    /**
     * A snapshot of all relevant metrics in a {@link QueryContext} at a specific point in time.
     * This class memoizes the values of those metrics so that they can be reused by multiple metrics instances,
     * without calculating the same values once and again.
     * Also, this class should be more lightweight than the full {@link QueryContext}, in case of needing to retain it
     * for long-ish periods of time, as in the case of the slow query logger, which tracks the metrics of the slowest
     * queries over a fixed period of time.
     */
    public static class Snapshot
    {
        public final long totalQueryTimeNs;
        public final long sstablesHit;
        public final long segmentsHit;
        public final long keysFetched;
        public final long partitionsFetched;
        public final long partitionsReturned;
        public final long partitionTombstonesFetched;
        public final long rowsFetched;
        public final long estimatesFailed;
        public final long rowsReturned;
        public final long rowTombstonesFetched;
        public final long cellsFetched;
        public final long cellsReturned;
        public final long trieSegmentsHit;
        public final long triePostingsSkips;
        public final long triePostingsDecodes;
        public final long totalPostingListMergeQueueCapacity;
        public final long maxPostingListMergeQueueCapacity;
        public final long postingListMergeQueueAllocations;
        public final long postingListMergeQueueReallocations;
        public final long triePostingListsOpened;
        public final long triePostingListsClosed;
        public final long maxOpenTriePostingLists;
        public final long bkdSegmentsHit;
        public final long bkdPostingListsHit;
        public final long bkdPostingsSkips;
        public final long bkdPostingsDecodes;
        public final boolean queryTimedOut;
        public final long annGraphSearchLatency;
        public final long postFilteringReadLatency;
        public final FilterSortOrder filterSortOrder;

        @Nullable
        public final PlanInfo queryPlanInfo;

        /**
         * Creates a snapshot of all the metrics in the given {@link QueryContext}.
         *
         * @param context the query context to snapshot
         */
        private Snapshot(QueryContext context)
        {
            totalQueryTimeNs = context.totalQueryTimeNs();
            sstablesHit = context.sstablesHit;
            segmentsHit = context.segmentsHit;
            keysFetched = context.keysFetched;
            partitionsFetched = context.partitionsFetched;
            partitionsReturned = context.partitionsReturned;
            partitionTombstonesFetched = context.partitionTombstonesFetched;
            rowsFetched = context.rowsFetched;
            estimatesFailed = context.estimatesFailed;
            rowsReturned = context.rowsReturned;
            rowTombstonesFetched = context.rowTombstonesFetched;
            cellsFetched = context.cellsFetched;
            cellsReturned = context.cellsReturned;
            trieSegmentsHit = context.trieSegmentsHit;
            triePostingsSkips = context.triePostingsSkips;
            triePostingsDecodes = context.triePostingsDecodes;
            totalPostingListMergeQueueCapacity = context.totalPostingListMergeQueueCapacity;
            maxPostingListMergeQueueCapacity = context.maxPostingListMergeQueueCapacity;
            postingListMergeQueueAllocations = context.postingListMergeQueueAllocations;
            postingListMergeQueueReallocations = context.postingListMergeQueueReallocations;
            triePostingListsOpened = context.triePostingListsOpened;
            triePostingListsClosed = context.triePostingListsClosed;
            maxOpenTriePostingLists = context.maxOpenTriePostingLists;
            bkdSegmentsHit = context.bkdSegmentsHit;
            bkdPostingListsHit = context.bkdPostingListsHit;
            bkdPostingsSkips = context.bkdPostingsSkips;
            bkdPostingsDecodes = context.bkdPostingsDecodes;
            queryTimedOut = context.queryTimedOut;
            annGraphSearchLatency = context.annGraphSearchLatency;
            postFilteringReadLatency = context.postFilteringReadLatency;
            filterSortOrder = context.filterSortOrder;
            queryPlanInfo = context.queryPlanInfo;
        }

        /**
         * Appends the metrics of this snapshot to the given string builder, with each line indented by the specified prefix.
         *
         * @param sb the string builder
         * @param indent the indentation prefix for each line
         */
        public void appendMetrics(StringBuilder sb, String indent)
        {
            appendMetric(sb, indent, "sstablesHit", sstablesHit);
            appendMetric(sb, indent, "segmentsHit", segmentsHit);
            appendMetric(sb, indent, "keysFetched", keysFetched);
            appendMetric(sb, indent, "partitionsFetched", partitionsFetched);
            appendMetric(sb, indent, "partitionsReturned", partitionsReturned);
            appendMetric(sb, indent, "partitionTombstonesFetched", partitionTombstonesFetched);
            appendMetric(sb, indent, "rowsFetched", rowsFetched);
            appendMetric(sb, indent, "estimatesFailed", estimatesFailed);
            appendMetric(sb, indent, "rowsReturned", rowsReturned);
            appendMetric(sb, indent, "rowTombstonesFetched", rowTombstonesFetched);
            appendMetric(sb, indent, "cellsFetched", cellsFetched);
            appendMetric(sb, indent, "cellsReturned", cellsReturned);
            appendMetric(sb, indent, "trieSegmentsHit", trieSegmentsHit);
            appendMetric(sb, indent, "triePostingsSkips", triePostingsSkips);
            appendMetric(sb, indent, "triePostingsDecodes", triePostingsDecodes);
            appendMetric(sb, indent, "totalPostingListMergeQueueCapacity", totalPostingListMergeQueueCapacity);
            appendMetric(sb, indent, "maxPostingListMergeQueueCapacity", maxPostingListMergeQueueCapacity);
            appendMetric(sb, indent, "postingListMergeQueueAllocations", postingListMergeQueueAllocations);
            appendMetric(sb, indent, "postingListMergeQueueReallocations", postingListMergeQueueReallocations);
            appendMetric(sb, indent, "triePostingListsOpened", triePostingListsOpened);
            appendMetric(sb, indent, "triePostingListsClosed", triePostingListsClosed);
            appendMetric(sb, indent, "maxOpenTriePostingLists", maxOpenTriePostingLists);
            appendMetric(sb, indent, "bkdSegmentsHit", bkdSegmentsHit);
            appendMetric(sb, indent, "bkdPostingListsHit", bkdPostingListsHit);
            appendMetric(sb, indent, "bkdPostingsSkips", bkdPostingsSkips);
            appendMetric(sb, indent, "bkdPostingsDecodes", bkdPostingsDecodes);
            appendMetric(sb, indent, "annGraphSearchLatencyNanos", annGraphSearchLatency);
        }

        private static void appendMetric(StringBuilder sb, String indent, String name, Object value)
        {
            sb.append(indent).append(name).append(": ").append(value).append('\n');
        }

        /**
         * Returns a multi-line string containing all metrics with the given indentation.
         *
         * @param indent the indentation prefix for each line
         * @return the formatted metrics string
         */
        public String toLogString(String indent)
        {
            StringBuilder sb = new StringBuilder();
            appendMetrics(sb, indent);
            if (sb.length() > 0 && sb.charAt(sb.length() - 1) == '\n')
                sb.setLength(sb.length() - 1);
            return sb.toString();
        }
    }

    /**
     * Captures relevant information about a query plan, both original and optimized.
     */
    public static class PlanInfo
    {
        public final boolean searchExecutedBeforeOrder;
        public final boolean filterExecutedAfterOrderedScan;

        public final long costEstimated;
        public final long rowsToReturnEstimated;
        public final long rowsToFetchEstimated;
        public final long keysToIterateEstimated;
        public final int logSelectivityEstimated;

        public final int indexReferencesInQuery;
        public final int indexReferencesInPlan;

        public PlanInfo(@Nonnull Plan.RowsIteration originalPlan, @Nonnull Plan.RowsIteration optimizedPlan)
        {
            this.costEstimated = Math.round(optimizedPlan.fullCost());
            this.rowsToReturnEstimated = Math.round(optimizedPlan.expectedRows());
            this.rowsToFetchEstimated = Math.round(optimizedPlan.estimatedRowsToFetch());
            this.keysToIterateEstimated = Math.round(optimizedPlan.estimatedKeysToIterate());
            this.logSelectivityEstimated = Math.min(20, (int) Math.floor(-Math.log10(optimizedPlan.selectivity())));
            this.indexReferencesInQuery = originalPlan.referencedIndexCount();
            this.indexReferencesInPlan = optimizedPlan.referencedIndexCount();
            this.searchExecutedBeforeOrder = optimizedPlan.isSearchThenOrderHybrid();
            this.filterExecutedAfterOrderedScan = optimizedPlan.isOrderedScanThenFilterHybrid();
        }
    }
}
