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
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import com.google.common.base.Function;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.FilterTree;
import org.apache.cassandra.index.sai.plan.IndexedKeysQuery;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.btree.BTreeSet;

/// Replica-local trie read execution of commands planned by [StorageAttachedIndexQueryPlan].
///
/// The index query runs as in [org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher]; the candidate rows
/// are then reconciled from the memtable and sstable tries by [TrieLocalReadExecutor.IndexedReadSession], checked
/// against the filter tree and the index entry that produced them, and emitted with their deletions into a trie
/// response. `ORDER BY` reads return at most `LIMIT` rows in primary key order; ANN and BM25 reads also carry the
/// exact score of each row (see [TrieReadResponse#FLAG_HAS_ROW_SCORES]).
public final class TrieSaiReadExecutor
{
    private static final Comparator<byte[]> UNSIGNED = (a, b) -> FastByteOperations.compareUnsigned(a, 0, a.length, b, 0, b.length);

    private TrieSaiReadExecutor()
    {
    }

    public static TrieReadResponse.TrieDataResponse executeData(ReadCommand command,
                                                                ColumnFamilyStore cfs,
                                                                ReadExecutionController executionController)
    {
        return executeData(command, cfs, executionController, false);
    }

    public static TrieReadResponse.TrieDataResponse executeData(ReadCommand command,
                                                                ColumnFamilyStore cfs,
                                                                ReadExecutionController executionController,
                                                                boolean poolLiveTrieBuffer)
    {
        StorageAttachedIndexQueryPlan indexQueryPlan = (StorageAttachedIndexQueryPlan) command.indexQueryPlan();
        cfs.indexManager.checkQueryability(indexQueryPlan);
        IndexedKeysQuery query = IndexedKeysQuery.plan(command, indexQueryPlan);
        boolean finished = false;
        TrieReadResponse.TrieDataResponse response = null;
        try
        {
            if (query.ordering() != null)
                response = new OrderedRead(query, cfs, executionController, poolLiveTrieBuffer).execute();
            else
                response = new FilteredRead(query, cfs, executionController, poolLiveTrieBuffer).execute();
            query.queryContext().addRowsReturned(response.rowCount);
            finished = true;
            query.finish();
            return response;
        }
        catch (Throwable t)
        {
            if (response != null)
                response.release();
            throw t;
        }
        finally
        {
            if (!finished)
                query.abort();
        }
    }

    /// Returns the regular and static columns read by the filter tree and the ordering of `command`.
    static Set<ColumnMetadata> inspectedColumns(ReadCommand command)
    {
        Set<ColumnMetadata> columns = new LinkedHashSet<>();
        for (RowFilter.Expression expression : command.rowFilter().expressions())
        {
            ColumnMetadata column = expression.column();
            if (column.isRegular() || column.isStatic())
                columns.add(column);
        }
        return columns;
    }

    private static ClusteringIndexNamesFilter namesFilter(TableMetadata metadata, Clustering<?> clustering, boolean reversed)
    {
        return new ClusteringIndexNamesFilter(FBUtilities.singleton(clustering, metadata.comparator), reversed);
    }

    private abstract static class Read
    {
        final IndexedKeysQuery query;
        final ReadCommand command;
        final ColumnFamilyStore cfs;
        final TableMetadata metadata;
        final ReadExecutionController executionController;
        final QueryContext queryContext;
        final FilterTree filterTree;
        final long nowInSec;
        final boolean poolLiveTrieBuffer;
        @Nullable
        final ColumnMetadata orderOnlySortColumn;

        Read(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, boolean poolLiveTrieBuffer)
        {
            this.query = query;
            this.command = query.command();
            this.cfs = cfs;
            this.metadata = cfs.metadata();
            this.executionController = executionController;
            this.poolLiveTrieBuffer = poolLiveTrieBuffer;
            this.queryContext = query.queryContext();
            this.filterTree = query.filterTree();
            this.nowInSec = command.nowInSec();
            Orderer ord = query.orderer();
            ColumnMetadata sortCol = ord != null ? ord.context.getDefinition() : null;
            this.orderOnlySortColumn = (sortCol != null && sortCol.isRegular() && filterTree.hasOnlyOrderingFor(sortCol))
                                       ? sortCol
                                       : null;
        }

        abstract TrieReadResponse.TrieDataResponse execute();

        Row staticRow(TrieLocalReadExecutor.CandidatePartition partition)
        {
            if (!metadata.hasStaticColumns() || orderOnlySortColumn != null || filterTree.isAlwaysSatisfied())
                return Rows.EMPTY_STATIC_ROW;
            TrieLocalReadExecutor.CandidateRow row = partition.row(Clustering.STATIC_CLUSTERING);
            return row.isLive() ? row.toRow(nowInSec) : Rows.EMPTY_STATIC_ROW;
        }

        /// Returns the row of `partition` at `clustering` if it is live and satisfies the filter tree.
        @Nullable
        TrieLocalReadExecutor.CandidateRow matchingRow(TrieLocalReadExecutor.CandidatePartition partition,
                                                       Clustering<?> clustering,
                                                       Row staticRow)
        {
            return matchingRow(partition, clustering, staticRow, false, -1);
        }

        @Nullable
        TrieLocalReadExecutor.CandidateRow matchingRow(TrieLocalReadExecutor.CandidatePartition partition,
                                                       Clustering<?> clustering,
                                                       Row staticRow,
                                                       boolean collectForEmit,
                                                       int skipValueCopyColIdx)
        {
            TrieLocalReadExecutor.CandidateRow row = partition.row(clustering, collectForEmit, skipValueCopyColIdx);
            if (!row.isLive())
                return null;
            queryContext.addRowsFetched(1);
            if (filterTree.isAlwaysSatisfied())
                return row;
            if (orderOnlySortColumn != null)
            {
                CellData<?, ?> sortCell = row.cell(orderOnlySortColumn);
                return sortCell != null && sortCell.isLive(nowInSec) ? row : null;
            }
            return filterTree.isSatisfiedBy(partition.key, row.toRow(nowInSec), staticRow) ? row : null;
        }
    }

    /// Reads the rows of keys returned in primary key order, as `StorageAttachedIndexSearcher.ResultRetriever` does.
    private static final class FilteredRead extends Read
    {
        private final KeyRangeIterator keys;
        private final List<AbstractBounds<PartitionPosition>> keyRanges;
        private int keyRangeIndex;
        @Nullable
        private PrimaryKey lastKey;

        FilteredRead(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, boolean poolLiveTrieBuffer)
        {
            super(query, cfs, executionController, poolLiveTrieBuffer);
            this.keys = query.keys();
            this.keyRanges = query.keyRanges();
        }

        @Override
        TrieReadResponse.TrieDataResponse execute()
        {
            Function<View, Iterable<SSTableReader>> select = command instanceof SinglePartitionReadCommand
                                 ? View.select(SSTableSet.LIVE, ((SinglePartitionReadCommand) command).partitionKey())
                                 : View.selectLive(((PartitionRangeReadCommand) command).dataRange().keyRange());
            TrieReadResponse.TrieDataResponse response = null;
            try
            {
                try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(select);
                     TrieLocalReadExecutor.IndexedReadSession session =
                         new TrieLocalReadExecutor.IndexedReadSession(command, cfs, executionController, view, inspectedColumns(command), poolLiveTrieBuffer))
                {
                    if (command.isTopK())
                    {
                        response = executeUnorderedTopK(session);
                        return response;
                    }

                    keys.skipTo(query.firstPrimaryKey());
                    List<PrimaryKey> partitionKeys = new ArrayList<>();
                    while (!session.isLimitReached())
                    {
                        if (!nextPartitionKeys(partitionKeys))
                            break;
                        readPartition(session, partitionKeys);
                        queryContext.checkpoint();
                    }
                    response = session.buildResponse(null, null, false, null, null);
                    return response;
                }
            }
            catch (Throwable t)
            {
                if (response != null)
                    response.release();
                throw t;
            }
        }

        /// Fills `out` with the next selected keys of one partition, returning false when there are none.
        private boolean nextPartitionKeys(List<PrimaryKey> out)
        {
            out.clear();
            PrimaryKey first = nextKeyInRange();
            while (first != null && (!query.selects(first) || isEqualToLastKey(first)))
            {
                // Skipped keys aren't read, so nothing else checks the timeout.
                queryContext.checkpoint();
                first = nextKeyInRange();
            }
            if (first == null)
                return false;

            lastKey = first;
            out.add(first);
            // A key without a clustering reads its whole partition, so the other keys of the partition aren't needed.
            if (!first.hasClustering())
                return true;

            DecoratedKey partitionKey = first.partitionKey();
            while (keys.hasNext() && keys.peek().partitionKey().equals(partitionKey))
            {
                PrimaryKey key = keys.next();
                if (!query.selects(key) || isEqualToLastKey(key))
                    continue;
                out.add(key);
                lastKey = key;
            }
            return true;
        }

        @Nullable
        private PrimaryKey nextKeyInRange()
        {
            PrimaryKey key = keys.hasNext() ? keys.next() : null;
            while (key != null && !keyRanges.get(keyRangeIndex).contains(key.partitionKey()))
            {
                AbstractBounds<PartitionPosition> range = keyRanges.get(keyRangeIndex);
                if (!range.right.isMinimum() && range.right.compareTo(key.partitionKey()) <= 0)
                {
                    if (++keyRangeIndex >= keyRanges.size())
                        return null;
                }
                else
                {
                    if (range.left.getToken().compareTo(key.token()) > 0)
                        keys.skipTo(query.primaryKeyFactory().createTokenOnly(range.left.getToken()));
                    key = keys.hasNext() ? keys.next() : null;
                }
            }
            return key;
        }

        private boolean isEqualToLastKey(PrimaryKey key)
        {
            return lastKey != null
                   && Objects.equals(lastKey.partitionKey(), key.partitionKey())
                   && (!lastKey.hasClustering() || !key.hasClustering() || Objects.equals(lastKey.clustering(), key.clustering()));
        }

        private void readPartition(TrieLocalReadExecutor.IndexedReadSession session, List<PrimaryKey> partitionKeys)
        {
            ClusteringIndexFilter filter = query.clusteringIndexFilter(partitionKeys);
            DecoratedKey key = partitionKeys.get(0).partitionKey();
            queryContext.addKeysFetched(partitionKeys.size());
            try (TrieLocalReadExecutor.CandidatePartition partition = session.open(key, filter.getSlices(metadata)))
            {
                if (partition.isEmpty())
                    return;
                queryContext.addPartitionsFetched(1);

                Row staticRow = staticRow(partition);
                Iterable<Clustering<?>> clusterings = filter instanceof ClusteringIndexNamesFilter
                                                      ? (filter.isReversed()
                                                         ? ((ClusteringIndexNamesFilter) filter).requestedRows().descendingSet()
                                                         : ((ClusteringIndexNamesFilter) filter).requestedRows())
                                                      : partition.rowClusterings(filter);
                int remainingLimit = command.limits().count();
                int perPartLimit = command.limits().perPartitionCount();
                int maxForPartition = remainingLimit == DataLimits.NO_LIMIT
                                      ? perPartLimit
                                      : (perPartLimit == DataLimits.NO_LIMIT
                                         ? Math.max(1, remainingLimit - session.rowCount())
                                         : Math.min(Math.max(1, remainingLimit - session.rowCount()), perPartLimit));
                BTreeSet.Builder<Clustering<?>> accepted = BTreeSet.builder(metadata.comparator);
                int acceptedCount = 0;
                for (Clustering<?> clustering : clusterings)
                {
                    queryContext.checkpoint();
                    if (matchingRow(partition, clustering, staticRow) != null)
                    {
                        accepted.add(clustering);
                        acceptedCount++;
                        if (maxForPartition != DataLimits.NO_LIMIT && acceptedCount >= maxForPartition)
                            break;
                    }
                }
                if (acceptedCount == 0 && (!command.selectsFullPartition() || staticRow.isEmpty() || !filterTree.isSatisfiedBy(key, staticRow, staticRow)))
                    return;
                if (partition.emit(new ClusteringIndexNamesFilter(accepted.build(), filter.isReversed())) > 0)
                    queryContext.addPartitionsReturned(1);
            }
        }

        /// Top-k read whose plan returns keys in primary key order: every matching row is scored and the best are
        /// emitted while deletions for dead/rejected candidates are preserved.
        private TrieReadResponse.TrieDataResponse executeUnorderedTopK(TrieLocalReadExecutor.IndexedReadSession session)
        {
            Orderer orderer = query.orderer();
            assert orderer != null;
            if (orderer.isBM25())
                throw new IllegalStateException("BM25 ordering needs index scores, but the query plan does not use the BM25 index");
            ColumnMetadata sortColumn = orderer.context.getDefinition();
            int limit = command.limits().count();
            Comparator<Scored> bestFirst;
            if (orderer.isANN())
                bestFirst = (a, b) -> Float.compare(b.score, a.score);
            else if (orderer.isAscending())
                bestFirst = (a, b) -> orderer.context.getValidator().compare(a.value, b.value);
            else
                bestFirst = (a, b) -> orderer.context.getValidator().compare(b.value, a.value);
            bestFirst = bestFirst.thenComparing((a, b) -> a.partition.key.compareTo(b.partition.key))
                                 .thenComparing((a, b) -> metadata.comparator.compare(a.clustering, b.clustering));
            // Max-heap by worst-first so memory stays bounded to at most `limit` candidates.
            PriorityQueue<Scored> topK = new PriorityQueue<>(Math.max(1, Math.min(limit, 1024)), bestFirst.reversed());

            keys.skipTo(query.firstPrimaryKey());
            List<PrimaryKey> partitionKeys = new ArrayList<>();
            while (nextPartitionKeys(partitionKeys))
            {
                ClusteringIndexFilter filter = query.clusteringIndexFilter(partitionKeys);
                DecoratedKey key = partitionKeys.get(0).partitionKey();
                TrieLocalReadExecutor.CandidatePartition partition = session.open(key, filter.getSlices(metadata));
                try
                {
                    if (partition.isEmpty())
                        continue;
                    Row staticRow = staticRow(partition);
                    boolean isNamesFilter = filter instanceof ClusteringIndexNamesFilter;
                    Iterable<Clustering<?>> clusterings = isNamesFilter
                                                          ? ((ClusteringIndexNamesFilter) filter).requestedRows()
                                                          : partition.rowClusterings(filter);
                    boolean anyChecked = false;
                    for (Clustering<?> clustering : clusterings)
                    {
                        queryContext.checkpoint();
                        anyChecked = true;
                        TrieLocalReadExecutor.CandidateRow row = matchingRow(partition, clustering, staticRow);
                        CellData<?, ?> cell = row == null ? null : row.cell(sortColumn);
                        if (cell == null || !cell.isLive(nowInSec))
                        {
                            partition.emitDeletions(namesFilter(metadata, clustering, false));
                            continue;
                        }
                        ByteBuffer value = cell.buffer();
                        float score = orderer.isANN() ? orderer.score(value) : 0f;
                        Scored candidate = new Scored(partition, clustering, value, score, cell.timestamp());
                        if (limit <= 0)
                            continue;
                        if (topK.size() < limit)
                        {
                            topK.add(candidate);
                        }
                        else if (bestFirst.compare(candidate, topK.peek()) < 0)
                        {
                            topK.poll();
                            topK.add(candidate);
                        }
                    }
                    if (!isNamesFilter && !anyChecked)
                        partition.emitDeletions(filter);
                }
                finally
                {
                    partition.close();
                }
                queryContext.checkpoint();
            }

            List<Scored> selected = new ArrayList<>(topK);
            selected.sort(bestFirst);
            ScoreCollector scores = new ScoreCollector(orderer.isANN());
            Set<DecoratedKey> returnedPartitions = new HashSet<>();
            for (int i = 0; i < selected.size() && scores.size() < limit; i++)
            {
                Scored s = selected.get(i);
                if (s.partition.emit(namesFilter(metadata, s.clustering, false)) > 0)
                {
                    scores.add(session, s.score, s.timestamp);
                    if (returnedPartitions.add(s.partition.key))
                        queryContext.addPartitionsReturned(1);
                }
            }
            return scores.buildResponse(session);
        }
    }

    private static final class Scored
    {
        final TrieLocalReadExecutor.CandidatePartition partition;
        final Clustering<?> clustering;
        final ByteBuffer value;
        final float score;
        final long timestamp;

        Scored(TrieLocalReadExecutor.CandidatePartition partition, Clustering<?> clustering, ByteBuffer value, float score, long timestamp)
        {
            this.partition = partition;
            this.clustering = clustering;
            this.value = value;
            this.score = score;
            this.timestamp = timestamp;
        }
    }

    /// Reads the rows of keys returned in score or column order, as
    /// `StorageAttachedIndexSearcher.ScoreOrderedResultRetriever` and `TopKProcessor#filter` do.
    private static final class OrderedRead extends Read
    {
        private final Orderer orderer;
        private final ColumnMetadata sortColumn;
        private final List<AbstractBounds<PartitionPosition>> keyRanges;
        private final boolean coversFullRing;
        private final HashSet<PrimaryKey> processedKeys;
        private final HashSet<DecoratedKey> returnedPartitions = new HashSet<>();
        private final int limit;

        OrderedRead(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, boolean poolLiveTrieBuffer)
        {
            super(query, cfs, executionController, poolLiveTrieBuffer);
            this.orderer = query.ordering();
            this.sortColumn = orderer.context.getDefinition();
            if (!sortColumn.isRegular())
                throw new IllegalStateException("Trie reads only order by regular columns, not " + sortColumn);
            this.keyRanges = query.keyRanges();
            this.coversFullRing = keyRanges.size() == 1 && RangeUtil.coversFullRing(keyRanges.get(0));
            this.limit = command.limits().count();
            this.processedKeys = new HashSet<>(Math.min(limit, 1 << 16));
        }

        @Override
        TrieReadResponse.TrieDataResponse execute()
        {
            Set<ColumnMetadata> inspected = inspectedColumns(command);
            inspected.add(sortColumn);
            TrieReadResponse.TrieDataResponse response = null;
            try
            {
                try (TrieLocalReadExecutor.IndexedReadSession session =
                         new TrieLocalReadExecutor.IndexedReadSession(command, cfs, executionController, query.orderingView(), inspected, poolLiveTrieBuffer))
                {
                    ScoreCollector scores = new ScoreCollector(orderer.isANN() || orderer.isBM25());
                    int matched = 0;
                    while (matched < limit)
                    {
                        Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys = new HashMap<>();
                        PriorityQueue<PrimaryKey> keyQueue = new PriorityQueue<>();
                        fillKeys(groupedKeys, Math.max(1, limit - matched), keyQueue);
                        if (groupedKeys.isEmpty())
                            break;
                        while (!keyQueue.isEmpty() && matched < limit)
                        {
                            PrimaryKey key = keyQueue.poll();
                            List<PrimaryKeyWithSortKey> sourceKeys = groupedKeys.remove(key);
                            int emitted = readAndValidate(session, key, sourceKeys, scores, limit - matched);
                            if (emitted > 0)
                                matched += emitted;
                            else
                                fillKeys(groupedKeys, 1, keyQueue);
                        }
                    }
                    response = scores.buildResponse(session);
                    return response;
                }
            }
            catch (Throwable t)
            {
                if (response != null)
                    response.release();
                throw t;
            }
        }

        private void fillKeys(Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys, int count, PriorityQueue<PrimaryKey> keyQueue)
        {
            int initialSize = groupedKeys.size();
            while (groupedKeys.size() - initialSize < count)
            {
                PrimaryKeyWithSortKey keyWithSortKey = nextSelectedKeyInRange();
                if (keyWithSortKey == null)
                    return;
                PrimaryKey key = keyWithSortKey.primaryKey();
                List<PrimaryKeyWithSortKey> sourceKeys = groupedKeys.get(key);
                if (sourceKeys == null)
                {
                    sourceKeys = new ArrayList<>(2);
                    groupedKeys.put(key, sourceKeys);
                    keyQueue.add(key);
                }
                sourceKeys.add(keyWithSortKey);
            }
        }

        @Nullable
        private PrimaryKeyWithSortKey nextSelectedKeyInRange()
        {
            while (query.orderedKeys().hasNext())
            {
                PrimaryKeyWithSortKey key = query.orderedKeys().next();
                if (isInRange(key.partitionKey()) && query.selects(key))
                    return key;
                queryContext.checkpoint();
            }
            return null;
        }

        private boolean isInRange(DecoratedKey key)
        {
            if (coversFullRing)
                return true;
            for (int i = 0; i < keyRanges.size(); i++)
            {
                if (keyRanges.get(i).contains(key))
                    return true;
            }
            return false;
        }

        /// Reads the row(s) of `key`, emitting each row that still matches the query and one of `sourceKeys`, and
        /// only its deletions otherwise so that replicas holding older versions cannot resurrect it.
        private int readAndValidate(TrieLocalReadExecutor.IndexedReadSession session,
                                    PrimaryKey key,
                                    List<PrimaryKeyWithSortKey> sourceKeys,
                                    ScoreCollector scores,
                                    int remaining)
        {
            if (processedKeys.contains(key) || remaining <= 0)
                return 0;

            queryContext.checkpoint();
            queryContext.addKeysFetched(sourceKeys.size());
            DecoratedKey partitionKey = key.partitionKey();
            Clustering<?> clustering = key.hasClustering() ? key.clustering() : (metadata.comparator.size() == 0 ? Clustering.EMPTY : null);
            boolean hasExactClustering = clustering != null && clustering != Clustering.STATIC_CLUSTERING;
            ClusteringIndexFilter readFilter = hasExactClustering
                                               ? namesFilter(metadata, clustering, false)
                                               : command.clusteringIndexFilter(partitionKey);
            try (TrieLocalReadExecutor.CandidatePartition partition = session.open(partitionKey, readFilter.getSlices(metadata)))
            {
                if (partition.isEmpty())
                    return 0;
                queryContext.addPartitionsFetched(1);

                Row staticRow = staticRow(partition);
                if (hasExactClustering)
                {
                    int skipValueCopyColIdx = -1;
                    if (partition.isSingleSource() && orderOnlySortColumn != null && allExactScoreKeys(sourceKeys))
                    {
                        int sortColIdx = session.columnIndex(sortColumn);
                        if (sortColIdx >= 0 && !session.isRegularColumnQueried(sortColIdx))
                            skipValueCopyColIdx = sortColIdx;
                    }
                    TrieLocalReadExecutor.CandidateRow row = matchingRow(partition, clustering, staticRow, true, skipValueCopyColIdx);
                    if (row == null)
                    {
                        partition.emitDeletions(readFilter);
                        return 0;
                    }
                    CellData<?, ?> cell = row.cell(sortColumn);
                    PrimaryKeyWithSortKey validKey = cell == null ? null : validSourceKey(partition, row, cell, sourceKeys);
                    if (validKey == null)
                    {
                        partition.emitDeletions(namesFilter(metadata, row.clustering, false));
                        return 0;
                    }
                    processedKeys.add(key);
                    if (partition.emitCollectedOrFallback(row, namesFilter(metadata, row.clustering, false)) > 0)
                    {
                        scores.add(session, exactScore(validKey, cell), cell.timestamp());
                        if (returnedPartitions.add(partitionKey))
                            queryContext.addPartitionsReturned(1);
                        return 1;
                    }
                    return 0;
                }

                // Partition-only index key (e.g. non-row-aware index): scan all matching clusterings in readFilter,
                // deduplicating validated rows per (partitionKey, clustering) without suppressing unvalidated rows.
                Iterable<Clustering<?>> clusterings = readFilter instanceof ClusteringIndexNamesFilter
                                                      ? ((ClusteringIndexNamesFilter) readFilter).requestedRows()
                                                      : partition.rowClusterings(readFilter);
                int emittedCount = 0;
                boolean anyChecked = false;
                for (Clustering<?> c : clusterings)
                {
                    queryContext.checkpoint();
                    anyChecked = true;
                    PrimaryKey rowKey = query.primaryKeyFactory().create(partitionKey, c);
                    if (processedKeys.contains(rowKey))
                        continue;
                    TrieLocalReadExecutor.CandidateRow row = matchingRow(partition, c, staticRow);
                    if (row == null)
                    {
                        partition.emitDeletions(namesFilter(metadata, c, false));
                        continue;
                    }
                    CellData<?, ?> cell = row.cell(sortColumn);
                    PrimaryKeyWithSortKey validKey = cell == null ? null : validSourceKey(partition, row, cell, sourceKeys);
                    if (validKey == null)
                    {
                        partition.emitDeletions(namesFilter(metadata, row.clustering, false));
                        continue;
                    }
                    processedKeys.add(rowKey);
                    if (partition.emit(namesFilter(metadata, row.clustering, false)) > 0)
                    {
                        scores.add(session, exactScore(validKey, cell), cell.timestamp());
                        if (returnedPartitions.add(partitionKey))
                            queryContext.addPartitionsReturned(1);
                        emittedCount++;
                        if (emittedCount >= remaining)
                            break;
                    }
                }
                if (!anyChecked)
                    partition.emitDeletions(readFilter);
                return emittedCount;
            }
        }

        private static boolean allExactScoreKeys(List<PrimaryKeyWithSortKey> sourceKeys)
        {
            if (sourceKeys.isEmpty())
                return false;
            for (int i = 0; i < sourceKeys.size(); i++)
            {
                PrimaryKeyWithSortKey k = sourceKeys.get(i);
                if (!(k instanceof PrimaryKeyWithScore) || ((PrimaryKeyWithScore) k).isScoreApproximate)
                    return false;
            }
            return true;
        }

        @Nullable
        private PrimaryKeyWithSortKey validSourceKey(TrieLocalReadExecutor.CandidatePartition partition,
                                                     TrieLocalReadExecutor.CandidateRow row,
                                                     CellData<?, ?> cell,
                                                     List<PrimaryKeyWithSortKey> sourceKeys)
        {
            List<Object> cellSources = partition.sourcesOf(row, sortColumn, cell);
            for (int i = 0; i < sourceKeys.size(); i++)
            {
                PrimaryKeyWithSortKey sourceKey = sourceKeys.get(i);
                if (cellSources.isEmpty())
                {
                    if (sourceKey.isIndexDataValid(false, cell, null, nowInSec))
                        return sourceKey;
                    continue;
                }
                for (int j = 0; j < cellSources.size(); j++)
                {
                    if (sourceKey.isIndexDataValid(false, cell, cellSources.get(j), nowInSec))
                        return sourceKey;
                }
            }
            return null;
        }

        private float exactScore(PrimaryKeyWithSortKey key, CellData<?, ?> cell)
        {
            if (!(key instanceof PrimaryKeyWithScore))
                return 0f;
            PrimaryKeyWithScore scored = (PrimaryKeyWithScore) key;
            return scored.isScoreApproximate ? orderer.score(cell.buffer()) : scored.indexScore;
        }
    }

    /// Collects the score of each emitted row by its response key, to return them in key order.
    private static final class ScoreCollector
    {
        private final boolean hasScores;
        private final TreeMap<byte[], long[]> byPath = new TreeMap<>(UNSIGNED);
        @Nullable
        private DecoratedKey lastKey;
        @Nullable
        private byte[] lastClustering;
        @Nullable
        private byte[] lastPath;
        private int size;

        ScoreCollector(boolean hasScores)
        {
            this.hasScores = hasScores;
        }

        int size()
        {
            return size;
        }

        void add(TrieLocalReadExecutor.IndexedReadSession session, float score, long timestamp)
        {
            size++;
            byte[] path = session.lastEmittedPath();
            if (hasScores)
                byPath.put(path, new long[]{ Float.floatToRawIntBits(score), timestamp });
            if (lastPath == null || UNSIGNED.compare(path, lastPath) > 0)
            {
                lastPath = path;
                lastKey = session.lastEmittedKey();
                lastClustering = session.lastEmittedClustering();
            }
        }

        TrieReadResponse.TrieDataResponse buildResponse(TrieLocalReadExecutor.IndexedReadSession session)
        {
            float[] scores = null;
            long[] timestamps = null;
            if (hasScores)
            {
                scores = new float[byPath.size()];
                timestamps = new long[byPath.size()];
                int i = 0;
                for (long[] entry : byPath.values())
                {
                    scores[i] = Float.intBitsToFloat((int) entry[0]);
                    timestamps[i] = entry[1];
                    i++;
                }
                assert i == session.rowCount() : "Scored " + i + " rows but emitted " + session.rowCount() + " for " + Arrays.toString(scores);
            }
            return session.buildResponse(scores, timestamps, true, lastKey, lastClustering);
        }
    }
}
