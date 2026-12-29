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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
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
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.FilterTree;
import org.apache.cassandra.index.sai.plan.FilteredCandidates;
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
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.btree.BTreeSet;

/// Replica-local trie read execution of commands planned by [StorageAttachedIndexQueryPlan].
///
/// The index query runs as in [org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher]; the candidate rows
/// are then reconciled from the memtable and sstable tries by [TrieSaiLocalReadExecutor.IndexedReadSession], checked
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
                                                                ReadExecutionController executionController,
                                                                UUID schemaVersion)
    {
        StorageAttachedIndexQueryPlan indexQueryPlan = (StorageAttachedIndexQueryPlan) command.indexQueryPlan();
        cfs.indexManager.checkQueryability(indexQueryPlan);
        IndexedKeysQuery query = IndexedKeysQuery.plan(command, indexQueryPlan);
        boolean finished = false;
        TrieReadResponse.TrieDataResponse response = null;
        try
        {
            if (query.ordering() != null)
                response = new OrderedRead(query, cfs, executionController, schemaVersion).execute();
            else
                response = new FilteredRead(query, cfs, executionController, schemaVersion).execute();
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
    static Set<ColumnMetadata> inspectedColumns(ReadCommand command, ColumnFamilyStore cfs)
    {
        Set<ColumnMetadata> columns = new LinkedHashSet<>();
        for (RowFilter.Expression expression : command.rowFilter().expressions())
        {
            ColumnMetadata column = expression.column();
            if (column.isRegular() || column.isStatic())
                columns.add(column);
        }
        RowFilter.CustomExpression custom = command.rowFilter().customExpression;
        if (custom != null)
        {
            Index index = cfs.indexManager.getIndex(custom.getTargetIndex());
            if (index != null)
            {
                for (ColumnMetadata column : cfs.metadata().regularAndStaticColumns())
                {
                    if (index.dependsOn(column))
                        columns.add(column);
                }
            }
        }
        return columns;
    }

    private abstract static class Read
    {
        final IndexedKeysQuery query;
        final ReadCommand command;
        final ColumnFamilyStore cfs;
        final TableMetadata metadata;
        final ReadExecutionController executionController;
        final UUID schemaVersion;
        final QueryContext queryContext;
        final FilterTree filterTree;
        final long nowInSec;
        /// Whether a value of the column to order by, which is a regular one, is all there is to check of a row.
        final boolean isOrderOnly;

        Read(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, UUID schemaVersion)
        {
            this.query = query;
            this.command = query.command();
            this.cfs = cfs;
            this.metadata = cfs.metadata();
            this.executionController = executionController;
            this.schemaVersion = schemaVersion;
            this.queryContext = query.queryContext();
            this.filterTree = query.filterTree();
            this.nowInSec = command.nowInSec();
            Orderer ord = query.orderer();
            ColumnMetadata sortCol = ord != null ? ord.context.getDefinition() : null;
            this.isOrderOnly = sortCol != null && sortCol.isRegular() && filterTree.hasOnlyOrderingFor(sortCol);
        }

        abstract TrieReadResponse.TrieDataResponse execute();

        /// The static row as the filter needs it.
        static Row toFilteredRow(@Nullable TrieSaiLocalReadExecutor.CandidateRow staticRow)
        {
            return staticRow == null || !staticRow.isLive() ? Rows.EMPTY_STATIC_ROW : staticRow.toRow();
        }

        /// Whether `row` is live and satisfies the filter tree. `sortColumn` is the index of the column to order by, if there is one.
        boolean matches(DecoratedKey key, @Nullable TrieSaiLocalReadExecutor.CandidateRow row, Row staticRow, int sortColumn)
        {
            if (row == null || !row.isLive())
                return false;
            queryContext.addRowsFetched(1);
            if (filterTree.isAlwaysSatisfied())
                return true;
            if (isOrderOnly)
                return row.cell(sortColumn) != null;
            return filterTree.isSatisfiedBy(key, row.toRow(), staticRow);
        }

        /// A filter for the rows with the given clusterings, which can have been added in any order and several times.
        ClusteringIndexNamesFilter namesFilter(List<Clustering<?>> clusterings)
        {
            BTreeSet.Builder<Clustering<?>> builder = BTreeSet.builder(metadata.comparator);
            for (int i = 0; i < clusterings.size(); i++)
                builder.add(clusterings.get(i));
            return new ClusteringIndexNamesFilter(builder.build(), false);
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

        FilteredRead(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, UUID schemaVersion)
        {
            super(query, cfs, executionController, schemaVersion);
            this.keys = query.keys();
            this.keyRanges = query.keyRanges();
        }

        @Override
        TrieReadResponse.TrieDataResponse execute()
        {
            Function<View, Iterable<SSTableReader>> select = command instanceof SinglePartitionReadCommand
                                 ? View.select(SSTableSet.LIVE, ((SinglePartitionReadCommand) command).partitionKey())
                                 : View.selectLive(((PartitionRangeReadCommand) command).dataRange().keyRange());
            // Only top-k reads merge the responses of several replicas (see TrieReadEligibility#isEligible).
            ResponseUse use = command.isTopK() ? ResponseUse.MERGED : ResponseUse.SINGLE;
            TrieReadResponse.TrieDataResponse response = null;
            try
            {
                try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(select);
                     TrieSaiLocalReadExecutor.IndexedReadSession session =
                         new TrieSaiLocalReadExecutor.IndexedReadSession(command, cfs, executionController, view, inspectedColumns(command, cfs),
                                                                         use, !command.isTopK(), false, schemaVersion))
                {
                    keys.skipTo(query.firstSkipTarget());
                    response = command.isTopK() ? executeUnorderedTopK(session) : executeInKeyOrder(session);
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

        private TrieReadResponse.TrieDataResponse executeInKeyOrder(TrieSaiLocalReadExecutor.IndexedReadSession session)
        {
            assert !command.isReversed();
            int batchSize = query.partitionRowBatchSize();
            List<PrimaryKey> batch = new ArrayList<>();
            PartitionRead partition = null;
            while (!session.isLimitReached() && nextKeys(batch, batchSize))
            {
                DecoratedKey key = batch.get(0).partitionKey();
                if (partition == null || !partition.key.equals(key))
                {
                    if (partition != null)
                        partition.finish();
                    if (session.isLimitReached())
                    {
                        partition = null;
                        break;
                    }
                    partition = new PartitionRead(session, key);
                }
                partition.read(batch);
                if (partition.output.isLimitReached() && !session.isLimitReached())
                    skipPartition(key);
                queryContext.checkpoint();
            }
            if (partition != null)
                partition.finish();
            return session.buildResponse();
        }

        /// A partition whose rows are read in batches of the keys that the index has.
        private final class PartitionRead
        {
            final TrieSaiLocalReadExecutor.IndexedReadSession session;
            final DecoratedKey key;
            final TrieSaiLocalReadExecutor.PartitionOutput output;
            private boolean isOpened;
            @Nullable
            private TrieSaiLocalReadExecutor.CandidateRow staticRow;
            private Row filteredStaticRow = Rows.EMPTY_STATIC_ROW;

            PartitionRead(TrieSaiLocalReadExecutor.IndexedReadSession session, DecoratedKey key)
            {
                this.session = session;
                this.key = key;
                this.output = session.newOutput(key);
            }

            void read(List<PrimaryKey> keys)
            {
                queryContext.addKeysFetched(keys.size());
                try (TrieSaiLocalReadExecutor.CandidatePartition partition = session.open(output, query.clusteringIndexFilter(keys)))
                {
                    if (partition.isEmpty())
                        return;
                    if (!isOpened)
                    {
                        isOpened = true;
                        queryContext.addPartitionsFetched(1);
                        staticRow = partition.staticRow(true);
                        filteredStaticRow = toFilteredRow(staticRow);
                    }
                    try (TrieSaiLocalReadExecutor.CandidateRows rows = partition.rows(true))
                    {
                        while (!output.isLimitReached())
                        {
                            queryContext.checkpoint();
                            TrieSaiLocalReadExecutor.CandidateRow row = rows.next();
                            if (row == null)
                                break;
                            if (matches(key, row, filteredStaticRow, -1))
                                output.emit(row, staticRow);
                        }
                    }
                }
                catch (Throwable t)
                {
                    session.throwIfDamaged(key, t);
                    throw t;
                }
            }

            /// To be called when all rows of the partition were read or a limit was reached.
            void finish()
            {
                if (output.rows() == 0 && !session.isLimitReached() && staticRow != null && staticRow.isLive()
                    && command.selectsFullPartition() && filterTree.isSatisfiedByStaticRow(key, filteredStaticRow))
                {
                    if (output.emitWithoutRows(staticRow))
                        queryContext.addPartitionsReturned(1);
                }
                if (output.rows() > 0)
                {
                    queryContext.addPartitionsReturned(1);
                    cfs.metric.topReadPartitionRowCount.addSample(key.getKey(), output.rows());
                }
            }
        }

        /// Fills `out` with the next selected keys of one partition, up to `count` of them, and returns false when there are none.
        private boolean nextKeys(List<PrimaryKey> out, int count)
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
            while (out.size() < count && keys.hasNext() && keys.peek().partitionKey().equals(partitionKey))
            {
                queryContext.checkpoint();
                PrimaryKey key = keys.next();
                if (!query.selects(key) || isEqualToLastKey(key))
                    continue;
                out.add(key);
                lastKey = key;
            }
            return true;
        }

        private void skipPartition(DecoratedKey key)
        {
            while (keys.hasNext() && keys.peek().partitionKey().equals(key))
            {
                queryContext.checkpoint();
                keys.next();
            }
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

        /// Top-k read whose plan returns keys in primary key order: every matching row is scored and the best are
        /// emitted while deletions for dead/rejected candidates are preserved.
        private TrieReadResponse.TrieDataResponse executeUnorderedTopK(TrieSaiLocalReadExecutor.IndexedReadSession session)
        {
            Orderer orderer = query.orderer();
            assert orderer != null;
            if (orderer.isBM25())
                throw new IllegalStateException("BM25 ordering needs index scores, but the query plan does not use the BM25 index");
            int sortColumn = session.columnIndex(orderer.context.getDefinition());
            int limit = command.limits().count();
            Comparator<Scored> bestFirst;
            if (orderer.isANN())
                bestFirst = (a, b) -> Float.compare(b.score, a.score);
            else if (orderer.isAscending())
                bestFirst = (a, b) -> orderer.context.getValidator().compare(a.value, b.value);
            else
                bestFirst = (a, b) -> orderer.context.getValidator().compare(b.value, a.value);
            bestFirst = bestFirst.thenComparing((a, b) -> a.key.compareTo(b.key))
                                 .thenComparing((a, b) -> metadata.comparator.compare(a.clustering, b.clustering));
            // Max-heap by worst-first so memory stays bounded to at most `limit` candidates.
            PriorityQueue<Scored> topK = new PriorityQueue<>(Math.max(1, Math.min(limit, 1024)), bestFirst.reversed());

            List<PrimaryKey> partitionKeys = new ArrayList<>();
            while (nextKeys(partitionKeys, Integer.MAX_VALUE))
            {
                ClusteringIndexFilter filter = query.clusteringIndexFilter(partitionKeys);
                DecoratedKey key = partitionKeys.get(0).partitionKey();
                // Keys without a clustering don't tell which rows are deleted.
                boolean recordsAllDeletions = !(filter instanceof ClusteringIndexNamesFilter) && metadata.comparator.size() > 0;
                try (TrieSaiLocalReadExecutor.CandidatePartition partition = session.open(session.newOutput(key), filter))
                {
                    if (partition.isEmpty())
                        continue;
                    Row staticRow = toFilteredRow(partition.staticRow(false));
                    List<Clustering<?>> accepted = new ArrayList<>();
                    try (TrieSaiLocalReadExecutor.CandidateRows rows = partition.rows(false))
                    {
                        for (TrieSaiLocalReadExecutor.CandidateRow row = rows.next(); row != null; row = rows.next())
                        {
                            queryContext.checkpoint();
                            CellData<?, ?> cell = matches(key, row, staticRow, sortColumn) ? row.cell(sortColumn) : null;
                            if (cell == null)
                                continue;
                            accepted.add(row.clustering());
                            ByteBuffer value = orderer.context.sortKey(cell.buffer());
                            float score = orderer.isANN() ? orderer.score(value) : 0f;
                            Scored candidate = new Scored(key, row.clustering(), value, score, recordsAllDeletions);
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
                    }
                    if (filter instanceof ClusteringIndexNamesFilter)
                    {
                        List<Clustering<?>> rejected = clusteringsWithout(((ClusteringIndexNamesFilter) filter).requestedRows(), accepted);
                        if (!rejected.isEmpty())
                            partition.recordDeletions(namesFilter(rejected));
                    }
                    else if (accepted.isEmpty() || recordsAllDeletions)
                    {
                        partition.recordDeletions(filter);
                    }
                }
                catch (Throwable t)
                {
                    session.throwIfDamaged(key, t);
                    throw t;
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
                ClusteringIndexFilter rowFilter = namesFilter(Collections.singletonList(s.clustering));
                try (TrieSaiLocalReadExecutor.CandidatePartition partition = session.open(session.newOutput(s.key), rowFilter))
                {
                    TrieSaiLocalReadExecutor.CandidateRow row = partition.row(s.clustering, true, -1);
                    if (row != null && partition.output.emit(row, partition.staticRow(true)))
                    {
                        if (!s.deletionsRecorded)
                            partition.recordDeletions(rowFilter);
                        scores.add(session, s.score);
                        if (returnedPartitions.add(s.key))
                            queryContext.addPartitionsReturned(1);
                    }
                }
            }
            return scores.buildResponse(session);
        }

        /// The clusterings of `all` that are not in `some`, both of which are in order.
        private List<Clustering<?>> clusteringsWithout(NavigableSet<Clustering<?>> all, List<Clustering<?>> some)
        {
            List<Clustering<?>> others = new ArrayList<>();
            int next = 0;
            for (Clustering<?> clustering : all)
            {
                if (next < some.size() && metadata.comparator.compare(clustering, some.get(next)) == 0)
                    ++next;
                else
                    others.add(clustering);
            }
            return others;
        }
    }

    private static final class Scored
    {
        final DecoratedKey key;
        final Clustering<?> clustering;
        final ByteBuffer value;
        final float score;
        /// Whether the deletions of the row were recorded with those of its partition.
        final boolean deletionsRecorded;

        Scored(DecoratedKey key, Clustering<?> clustering, ByteBuffer value, float score, boolean deletionsRecorded)
        {
            this.key = key;
            this.clustering = clustering;
            this.value = value;
            this.score = score;
            this.deletionsRecorded = deletionsRecorded;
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
        /// The partitions whose deletions were recorded for all that the command selects of them.
        private final Set<DecoratedKey> partitionsWithDeletions = new HashSet<>();
        private final int limit;
        private final FilteredCandidates candidates;

        OrderedRead(IndexedKeysQuery query, ColumnFamilyStore cfs, ReadExecutionController executionController, UUID schemaVersion)
        {
            super(query, cfs, executionController, schemaVersion);
            this.orderer = query.ordering();
            this.sortColumn = orderer.context.getDefinition();
            if (!sortColumn.isRegular())
                throw new IllegalStateException("Trie reads only order by regular columns, not " + sortColumn);
            this.keyRanges = query.keyRanges();
            this.coversFullRing = keyRanges.size() == 1 && RangeUtil.coversFullRing(keyRanges.get(0));
            this.limit = command.limits().count();
            this.processedKeys = new HashSet<>(Math.min(limit, 1 << 16));
            this.candidates = query.filteredCandidates(this::nextSelectedKeyInRange, limit);
        }

        @Override
        TrieReadResponse.TrieDataResponse execute()
        {
            Set<ColumnMetadata> inspected = inspectedColumns(command, cfs);
            inspected.add(sortColumn);
            TrieReadResponse.TrieDataResponse response = null;
            try
            {
                try (TrieSaiLocalReadExecutor.IndexedReadSession session =
                         new TrieSaiLocalReadExecutor.IndexedReadSession(command, cfs, executionController, query.orderingView(), inspected, ResponseUse.MERGED, false, true, schemaVersion))
                {
                    ScoreCollector scores = new ScoreCollector(orderer.isANN() || orderer.isBM25());
                    int matched = 0;
                    List<PrimaryKey> partitionBatch = new ArrayList<>(4);
                    while (matched < limit)
                    {
                        Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys = new HashMap<>();
                        PriorityQueue<PrimaryKey> keyQueue = new PriorityQueue<>();
                        fillKeys(groupedKeys, Math.max(1, limit - matched), keyQueue);
                        if (groupedKeys.isEmpty())
                            break;
                        while (!keyQueue.isEmpty() && matched < limit)
                        {
                            partitionBatch.clear();
                            PrimaryKey first = keyQueue.poll();
                            DecoratedKey partitionKey = first.partitionKey();
                            if (!processedKeys.contains(first))
                                partitionBatch.add(first);
                            else
                            {
                                groupedKeys.remove(first);
                                fillKeys(groupedKeys, 1, keyQueue);
                            }
                            while (!keyQueue.isEmpty() && keyQueue.peek().partitionKey().equals(partitionKey))
                            {
                                PrimaryKey next = keyQueue.poll();
                                if (!processedKeys.contains(next))
                                    partitionBatch.add(next);
                                else
                                {
                                    groupedKeys.remove(next);
                                    fillKeys(groupedKeys, 1, keyQueue);
                                }
                            }
                            if (partitionBatch.isEmpty())
                                continue;
                            matched += readAndValidatePartition(session, partitionKey, partitionBatch, groupedKeys, keyQueue, scores, limit - matched);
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
                PrimaryKeyWithSortKey keyWithSortKey = candidates.next();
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

        /// Opens `partitionKey` once for all consecutive candidate keys in `partitionBatch`, validating and emitting
        /// each matching row and emitting deletions for stale/dead candidates so older replicas cannot resurrect them.
        private int readAndValidatePartition(TrieSaiLocalReadExecutor.IndexedReadSession session,
                                             DecoratedKey partitionKey,
                                             List<PrimaryKey> partitionBatch,
                                             Map<PrimaryKey, List<PrimaryKeyWithSortKey>> groupedKeys,
                                             PriorityQueue<PrimaryKey> keyQueue,
                                             ScoreCollector scores,
                                             int remaining)
        {
            if (remaining <= 0)
                return 0;

            List<Clustering<?>> clusterings = new ArrayList<>(partitionBatch.size());
            for (int i = 0; i < partitionBatch.size(); i++)
            {
                Clustering<?> clustering = exactClusteringOf(partitionBatch.get(i));
                if (clustering != null)
                    clusterings.add(clustering);
            }
            boolean areExact = clusterings.size() == partitionBatch.size() && metadata.comparator.size() > 0;
            ClusteringIndexFilter filter = areExact ? namesFilter(clusterings) : command.clusteringIndexFilter(partitionKey);

            try (TrieSaiLocalReadExecutor.CandidatePartition partition = session.open(session.newOutput(partitionKey), filter))
            {
                if (partition.isEmpty())
                {
                    for (int i = 0; i < partitionBatch.size(); i++)
                    {
                        List<PrimaryKeyWithSortKey> sourceKeys = groupedKeys.remove(partitionBatch.get(i));
                        if (sourceKeys != null)
                        {
                            queryContext.addKeysFetched(sourceKeys.size());
                            fillKeys(groupedKeys, 1, keyQueue);
                        }
                    }
                    return 0;
                }
                queryContext.addPartitionsFetched(1);
                TrieSaiLocalReadExecutor.CandidateRow staticRow = partition.staticRow(true);
                List<Clustering<?>> checked = new ArrayList<>(partitionBatch.size());

                int totalEmitted = 0;
                for (int i = 0; i < partitionBatch.size() && totalEmitted < remaining; i++)
                {
                    PrimaryKey key = partitionBatch.get(i);
                    List<PrimaryKeyWithSortKey> sourceKeys = groupedKeys.remove(key);
                    if (sourceKeys == null || processedKeys.contains(key))
                        continue;
                    int emitted = validateKeyInPartition(session, partition, staticRow, key, sourceKeys, scores, remaining - totalEmitted, checked);
                    if (emitted > 0)
                        totalEmitted += emitted;
                    else
                        fillKeys(groupedKeys, 1, keyQueue);
                }
                // Older replicas must not bring back what is deleted here, also in rows that are not returned. Keys without a
                // clustering don't tell which rows are deleted.
                if (clusterings.size() < partitionBatch.size())
                {
                    if (partitionsWithDeletions.add(partitionKey))
                        partition.recordDeletions(filter);
                }
                else if (!checked.isEmpty())
                {
                    partition.recordDeletions(namesFilter(checked));
                }
                return totalEmitted;
            }
            catch (Throwable t)
            {
                session.throwIfDamaged(partitionKey, t);
                throw t;
            }
        }

        @Nullable
        private Clustering<?> exactClusteringOf(PrimaryKey key)
        {
            Clustering<?> clustering = key.hasClustering() ? key.clustering() : (metadata.comparator.size() == 0 ? Clustering.EMPTY : null);
            return (clustering != null && clustering != Clustering.STATIC_CLUSTERING) ? clustering : null;
        }

        private int validateKeyInPartition(TrieSaiLocalReadExecutor.IndexedReadSession session,
                                           TrieSaiLocalReadExecutor.CandidatePartition partition,
                                           @Nullable TrieSaiLocalReadExecutor.CandidateRow staticRow,
                                           PrimaryKey key,
                                           List<PrimaryKeyWithSortKey> sourceKeys,
                                           ScoreCollector scores,
                                           int remaining,
                                           List<Clustering<?>> checked)
        {
            queryContext.checkpoint();
            queryContext.addKeysFetched(sourceKeys.size());
            int sortColumnIndex = session.columnIndex(sortColumn);
            Row filteredStaticRow = toFilteredRow(staticRow);
            Clustering<?> clustering = exactClusteringOf(key);
            if (clustering != null)
            {
                checked.add(clustering);
                int skippedValue = partition.hasSingleSource() && isOrderOnly && !session.isRegularColumnQueried(sortColumnIndex) && allExactScoreKeys(sourceKeys) ? sortColumnIndex : -1;
                TrieSaiLocalReadExecutor.CandidateRow row = partition.row(clustering, true, skippedValue);
                return emitIfValid(session, partition, staticRow, filteredStaticRow, row, sortColumnIndex, key, sourceKeys, scores) ? 1 : 0;
            }

            // Partition-only index key (e.g. non-row-aware index): scan all matching clusterings, deduplicating validated rows per
            // (partitionKey, clustering) without suppressing unvalidated rows.
            int emittedCount = 0;
            try (TrieSaiLocalReadExecutor.CandidateRows rows = partition.rows(true))
            {
                while (emittedCount < remaining)
                {
                    queryContext.checkpoint();
                    TrieSaiLocalReadExecutor.CandidateRow row = rows.next();
                    if (row == null)
                        break;
                    PrimaryKey rowKey = query.primaryKeyFactory().create(key.partitionKey(), row.clustering());
                    if (processedKeys.contains(rowKey))
                        continue;
                    if (emitIfValid(session, partition, staticRow, filteredStaticRow, row, sortColumnIndex, rowKey, sourceKeys, scores))
                        ++emittedCount;
                }
            }
            return emittedCount;
        }

        /// Emits `row` if it matches and what one of `sourceKeys` was indexed for is still its value of the sort column.
        private boolean emitIfValid(TrieSaiLocalReadExecutor.IndexedReadSession session,
                                    TrieSaiLocalReadExecutor.CandidatePartition partition,
                                    @Nullable TrieSaiLocalReadExecutor.CandidateRow staticRow,
                                    Row filteredStaticRow,
                                    @Nullable TrieSaiLocalReadExecutor.CandidateRow row,
                                    int sortColumnIndex,
                                    PrimaryKey rowKey,
                                    List<PrimaryKeyWithSortKey> sourceKeys,
                                    ScoreCollector scores)
        {
            DecoratedKey partitionKey = partition.output.key;
            if (!matches(partitionKey, row, filteredStaticRow, sortColumnIndex))
                return false;
            CellData<?, ?> cell = row.cell(sortColumnIndex);
            PrimaryKeyWithSortKey validKey = cell == null ? null : validSourceKey(partition, row, sortColumnIndex, cell, sourceKeys);
            if (validKey == null)
                return false;
            processedKeys.add(rowKey);
            if (!partition.output.emit(row, staticRow))
                return false;
            scores.add(session, exactScore(validKey, cell));
            if (returnedPartitions.add(partitionKey))
                queryContext.addPartitionsReturned(1);
            return true;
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
        private PrimaryKeyWithSortKey validSourceKey(TrieSaiLocalReadExecutor.CandidatePartition partition,
                                                     TrieSaiLocalReadExecutor.CandidateRow row,
                                                     int sortColumnIndex,
                                                     CellData<?, ?> cell,
                                                     List<PrimaryKeyWithSortKey> sourceKeys)
        {
            for (int i = 0; i < sourceKeys.size(); i++)
            {
                PrimaryKeyWithSortKey sourceKey = sourceKeys.get(i);
                if (partition.isFrom(sourceKey.sourceTable(), row, sortColumnIndex, cell)
                    && sourceKey.isIndexDataValid(false, cell, sourceKey.sourceTable(), nowInSec))
                    return sourceKey;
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
        private final TreeMap<byte[], Float> byPath = new TreeMap<>(UNSIGNED);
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

        void add(TrieSaiLocalReadExecutor.IndexedReadSession session, float score)
        {
            size++;
            byte[] path = session.lastEmittedPath();
            if (hasScores)
                byPath.put(path, score);
            if (lastPath == null || UNSIGNED.compare(path, lastPath) > 0)
            {
                lastPath = path;
                lastKey = session.lastEmittedKey();
                lastClustering = session.lastEmittedClustering();
            }
        }

        TrieReadResponse.TrieDataResponse buildResponse(TrieSaiLocalReadExecutor.IndexedReadSession session)
        {
            float[] scores = null;
            if (hasScores)
            {
                scores = new float[byPath.size()];
                int i = 0;
                for (float score : byPath.values())
                    scores[i++] = score;
                assert i == session.rowCount() : "Scored " + i + " rows but emitted " + session.rowCount() + " for " + Arrays.toString(scores);
            }
            return session.buildTopKResponse(scores, lastKey, lastClustering);
        }
    }
}
