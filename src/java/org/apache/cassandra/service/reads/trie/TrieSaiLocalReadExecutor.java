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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.memory.HeapCloner;

/// Replica-local candidate row inspection and emission session for SAI queries on the trie read path.
final class TrieSaiLocalReadExecutor
{
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] STATIC_CLUSTERING_BYTES = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };

    private TrieSaiLocalReadExecutor()
    {
    }

    static final class IndexedReadSession implements AutoCloseable
    {
        private final ReadCommand command;
        private final TableMetadata metadata;
        private final ColumnFamilyStore.ViewFragment view;
        private final TrieLocalReadExecutor.ExecutionContext ctx;
        private final boolean[] inspectedStatics;
        private final boolean[] inspectedRegulars;

        IndexedReadSession(ReadCommand command,
                           ColumnFamilyStore cfs,
                           ReadExecutionController controller,
                           ColumnFamilyStore.ViewFragment view,
                           Iterable<ColumnMetadata> inspectedColumns)
        {
            this.command = command;
            this.metadata = cfs.metadata();
            this.view = view;
            boolean singlePartition = command instanceof SinglePartitionReadCommand;
            DecoratedKey key = singlePartition ? ((SinglePartitionReadCommand) command).partitionKey() : null;
            this.ctx = new TrieLocalReadExecutor.ExecutionContext(command, cfs, controller, metadata,
                                                                  TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN,
                                                                  cfs.getTrieTruncateGeneration(),
                                                                  singlePartition, key, null, view, null, false, false, TrieReadRequest.ResponseUse.MERGED);
            this.inspectedStatics = new boolean[ctx.staticByIdx.length];
            this.inspectedRegulars = new boolean[ctx.regularByIdx.length];
            for (ColumnMetadata column : inspectedColumns)
            {
                int idx = columnIndex(column);
                if (idx >= 0)
                    (column.isStatic() ? inspectedStatics : inspectedRegulars)[idx] = true;
            }
        }

        @Override
        public void close()
        {
            ctx.close();
        }

        int columnIndex(ColumnMetadata column)
        {
            ColumnMetadata[] byIdx = column.isStatic() ? ctx.staticByIdx : ctx.regularByIdx;
            for (int i = 0; i < byIdx.length; i++)
            {
                if (byIdx[i].equals(column))
                    return i;
            }
            return -1;
        }

        CandidatePartition open(DecoratedKey key, Slices slices)
        {
            List<TrieSourceCollector.PartitionSource> sources = TrieSourceCollector.collectPartitionSources(
                key, slices, ColumnFilter.all(metadata), null, null, view, metadata, true, true);
            ctx.cfs.metric.updateSSTableIterated(TrieSourceCollector.countSSTables(sources), 0, 0L);
            byte[] pkPrefix = ctx.singlePartition ? EMPTY_BYTES : TrieReadMergeResolver.toOss50Bytes(key);
            return new CandidatePartition(this, key, pkPrefix, sources);
        }

        /// See [TrieSourceCollector#throwIfDamaged].
        void throwIfDamaged(DecoratedKey key, Throwable failure)
        {
            TrieSourceCollector.throwIfDamaged(key, view, failure);
        }

        boolean isRegularColumnQueried(int colIdx)
        {
            return colIdx >= 0 && colIdx < ctx.queriedRegularIdx.length && ctx.queriedRegularIdx[colIdx];
        }

        boolean isLimitReached()
        {
            return ctx.limitTracker.stopAll;
        }

        int rowCount()
        {
            return ctx.limitTracker.rowCount;
        }

        DecoratedKey lastEmittedKey()
        {
            return ctx.limitTracker.lastPartitionKey;
        }

        byte[] lastEmittedClustering()
        {
            return ctx.limitTracker.lastCkLen > 0
                   ? Arrays.copyOf(ctx.limitTracker.lastCkBuf, ctx.limitTracker.lastCkLen)
                   : EMPTY_BYTES;
        }

        byte[] lastEmittedPath()
        {
            byte[] lastCk = lastEmittedClustering();
            return ctx.singlePartition
                   ? lastCk
                   : TrieReadMergeResolver.concat(TrieReadMergeResolver.toOss50Bytes(ctx.limitTracker.lastPartitionKey), lastCk);
        }

        TrieReadResponse.TrieDataResponse buildResponse(@Nullable float[] rowScores,
                                                        @Nullable long[] rowScoreTimestamps,
                                                        boolean complete,
                                                        @Nullable DecoratedKey lastKey,
                                                        @Nullable byte[] lastClustering)
        {
            try
            {
                if (complete)
                {
                    ctx.limitTracker.hasMoreData = false;
                    ctx.limitTracker.stopAll = true;
                    ctx.limitTracker.truncatedPartitions.clear();
                    if (lastKey != null)
                    {
                        if (lastClustering != null)
                            ctx.limitTracker.setLastClustering(lastKey, lastClustering, lastClustering.length);
                        else
                        {
                            ctx.limitTracker.lastPartitionKey = lastKey;
                            ctx.limitTracker.lastCkLen = 0;
                        }
                    }
                }
                return ctx.buildDataResponse(rowScores, rowScoreTimestamps);
            }
            finally
            {
                ctx.limitTracker.recordLocalReadSizeMetric();
            }
        }
    }

    static final class CandidatePartition implements AutoCloseable
    {
        private final IndexedReadSession session;
        final DecoratedKey key;
        private final byte[] pkPrefix;
        private final List<TrieSourceCollector.PartitionSource> sources;
        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> merged;
        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> mergedReverse;
        private final int[] colEnd = new int[1];

        private CandidatePartition(IndexedReadSession session,
                                   DecoratedKey key,
                                   byte[] pkPrefix,
                                   List<TrieSourceCollector.PartitionSource> sources)
        {
            this.session = session;
            this.key = key;
            this.pkPrefix = pkPrefix;
            this.sources = sources;
        }

        boolean isEmpty()
        {
            return sources.isEmpty();
        }

        boolean isSingleSource()
        {
            return sources.size() == 1;
        }

        @Override
        public void close()
        {
            TrieSourceCollector.closeSources(sources);
        }

        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> merged()
        {
            return merged(Direction.FORWARD);
        }

        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> merged(Direction dir)
        {
            if (sources.isEmpty())
                return null;
            if (sources.size() == 1)
                return sources.get(0).trie;
            if (dir.isForward())
            {
                if (merged == null)
                    merged = mergeSources(dir);
                return merged;
            }
            if (mergedReverse == null)
                mergedReverse = mergeSources(dir);
            return mergedReverse;
        }

        private DeletionAwareTrie<Object, TrieTombstoneMarker> mergeSources(Direction dir)
        {
            List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>(sources.size());
            for (int i = 0; i < sources.size(); i++)
                tries.add(sources.get(i).trie);
            return DeletionAwareTrie.merge(tries, TrieReadMergeResolver.of(dir));
        }

        CandidateRow row(Clustering<?> clustering)
        {
            return row(clustering, false, -1);
        }

        CandidateRow row(Clustering<?> clustering, boolean collectForEmit, int skipValueCopyColIdx)
        {
            boolean isStatic = clustering == Clustering.STATIC_CLUSTERING;
            byte[] rowPath = isStatic
                             ? STATIC_CLUSTERING_BYTES
                             : TrieReadMergeResolver.toOss50Bytes(session.metadata.comparator.asByteComparable(clustering));
            CandidateRow row = new CandidateRow(clustering, isStatic, rowPath, isStatic ? session.ctx.staticByIdx : session.ctx.regularByIdx);
            if (sources.isEmpty())
                return row;

            boolean[] inspected = isStatic ? session.inspectedStatics : session.inspectedRegulars;
            if (!isStatic && sources.size() == 1 && !sources.get(0).trie.hasDeletionBranchAtRoot())
            {
                TrieSourceCollector.PartitionSource sole = sources.get(0);
                boolean canCollectEmit = collectForEmit && !session.metadata.hasStaticColumns();
                readSingleSourceRow(sole, rowPath, row, inspected, canCollectEmit, skipValueCopyColIdx);
                return row;
            }

            DeletionAwareTrie<Object, TrieTombstoneMarker> trie = merged();
            if (trie != null)
                readRow(trie, rowPath, row, inspected);
            return row;
        }

        private void readSingleSourceRow(TrieSourceCollector.PartitionSource sole,
                                         byte[] rowPath,
                                         CandidateRow row,
                                         boolean[] inspected,
                                         boolean collectForEmit,
                                         int skipValueCopyColIdx)
        {
            long nowInSec = session.ctx.nowInSec;
            boolean[] fetched = session.ctx.fetchedRegularIdx;
            boolean[] queried = session.ctx.queriedRegularIdx;
            List<TrieLocalReadExecutor.PendingCell> emitCells = collectForEmit ? new ArrayList<>() : null;
            long emitCellBytes = 0L;

            DeletionAwareCursor<Object, TrieTombstoneMarker> claimed = sole.claimForwardCursor();
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor =
                     claimed != null ? claimed : sole.trie.cursor(Direction.FORWARD))
            {
                long pos = cursor.getPositionAndAssertFresh();
                for (int i = 0; i < rowPath.length; i++)
                {
                    long nextPos = Cursor.positionForDescentWithByte(pos, rowPath[i] & 0xFF);
                    pos = cursor.skipTo(nextPos);
                    if (Cursor.compare(pos, nextPos) != 0)
                        return;
                }

                int rowDepth = Cursor.depth(pos);
                TriePathReconstructor path = new TriePathReconstructor();
                while (true)
                {
                    int depth = Cursor.depth(pos);
                    if (depth < rowDepth)
                        break;

                    Object content = BasicCursor.content(cursor, pos);
                    if (depth == rowDepth && content instanceof LivenessInfo)
                    {
                        LivenessInfo liveness = (LivenessInfo) content;
                        row.exists = true;
                        if (!liveness.isEmpty())
                        {
                            if (liveness.isLive(nowInSec))
                            {
                                row.liveness = liveness;
                                row.hasLiveData = true;
                            }
                            else
                            {
                                emitCells = null;
                            }
                        }
                    }
                    else if (depth > rowDepth && content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        row.exists = true;
                        boolean live = cell.isLive(nowInSec);
                        if (live)
                            row.hasLiveData = true;
                        else
                            emitCells = null;

                        int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 0, path.keyPos, colEnd);
                        boolean isInspected = colIdx >= 0 && colIdx < inspected.length && inspected[colIdx];
                        boolean isFetched = emitCells != null && colIdx >= 0 && colIdx < fetched.length && fetched[colIdx];
                        if (isInspected || isFetched)
                        {
                            ColumnMetadata col = row.byIdx[colIdx];
                            CellData<?, ?> cloned = null;
                            if (isInspected)
                            {
                                CellPath cellPath = null;
                                if (col.isComplex() && colEnd[0] < path.keyPos)
                                    cellPath = TrieBackedRow.cellPath(col, ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEnd[0], path.keyPos - colEnd[0])));
                                CellData<?, ?> stored;
                                if (!col.isComplex() && colIdx == skipValueCopyColIdx)
                                {
                                    stored = cell.withSkippedValue();
                                }
                                else if (cell.buffer().isDirect() || sole.fromMemtable)
                                {
                                    cloned = cell.clone(HeapCloner.instance);
                                    stored = cloned;
                                }
                                else
                                {
                                    stored = cell;
                                }
                                row.add(colIdx, cellPath, stored);
                            }
                            if (isFetched && live)
                            {
                                if (col.isComplex())
                                {
                                    emitCells = null;
                                }
                                else
                                {
                                    CellData<?, ?> toEmit;
                                    if (!queried[colIdx])
                                        toEmit = cell.withSkippedValue();
                                    else if (cloned != null)
                                        toEmit = cloned;
                                    else if (cell.buffer().isDirect() || sole.fromMemtable)
                                        toEmit = cell.clone(HeapCloner.instance);
                                    else
                                        toEmit = cell;
                                    emitCellBytes += toEmit.dataSizeWithoutPath();
                                    emitCells.add(new TrieLocalReadExecutor.PendingCell(Arrays.copyOf(path.keyBytes, path.keyPos), toEmit, null));
                                }
                            }
                        }
                    }

                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    int nextDepth = Cursor.depth(next);
                    if (nextDepth <= rowDepth)
                        break;
                    if (nextDepth <= depth)
                        path.resetPathLength(nextDepth - rowDepth - 1);
                    path.addPathByte(Cursor.incomingTransition(next));
                    pos = next;
                }
            }
            if (emitCells != null)
            {
                row.emitCells = emitCells;
                row.emitCellBytes = emitCellBytes;
            }
        }

        private void readRow(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                             byte[] rowPath,
                             CandidateRow row,
                             boolean[] inspected)
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> tail = trie.tailTrie(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, rowPath), false);
            if (tail == null)
                return;
            long nowInSec = session.ctx.nowInSec;
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = tail.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    if (path.keyPos == 0 && content instanceof LivenessInfo)
                    {
                        LivenessInfo liveness = (LivenessInfo) content;
                        row.exists = true;
                        if (!liveness.isEmpty() && liveness.isLive(nowInSec))
                        {
                            row.liveness = liveness;
                            row.hasLiveData = true;
                        }
                    }
                    else if (path.keyPos > 0 && content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        row.exists = true;
                        if (cell.isLive(nowInSec))
                            row.hasLiveData = true;
                        int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 0, path.keyPos, colEnd);
                        if (colIdx >= 0 && colIdx < inspected.length && inspected[colIdx])
                        {
                            ColumnMetadata col = row.byIdx[colIdx];
                            CellPath cellPath = null;
                            if (col.isComplex() && colEnd[0] < path.keyPos)
                                cellPath = TrieBackedRow.cellPath(col, ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEnd[0], path.keyPos - colEnd[0])));
                            CellData<?, ?> stored = cell.buffer().isDirect() ? cell.clone(HeapCloner.instance) : cell;
                            row.add(colIdx, cellPath, stored);
                        }
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
        }

        List<Object> sourcesOf(CandidateRow row, ColumnMetadata column, CellData<?, ?> cell)
        {
            if (sources.size() == 1)
            {
                Object sid = sources.get(0).sourceId;
                return sid != null ? Collections.singletonList(sid) : Collections.emptyList();
            }
            int target = session.columnIndex(column);
            List<Object> out = new ArrayList<>(1);
            for (int i = 0; i < sources.size(); i++)
            {
                TrieSourceCollector.PartitionSource ps = sources.get(i);
                if (ps.sourceId == null)
                    continue;
                CandidateRow own = new CandidateRow(row.clustering, row.isStatic, row.rowPath, row.byIdx);
                boolean[] only = new boolean[row.byIdx.length];
                only[target] = true;
                readRow(ps.trie, row.rowPath, own, only);
                CellData<?, ?> c = own.cell(target);
                if (c != null && c.timestamp() == cell.timestamp() && c.buffer().equals(cell.buffer()))
                    out.add(ps.sourceId);
            }
            return out;
        }

        List<Clustering<?>> rowClusterings(ClusteringIndexFilter filter)
        {
            List<Clustering<?>> out = new ArrayList<>();
            Direction dir = filter.isReversed() ? Direction.REVERSE : Direction.FORWARD;
            DeletionAwareTrie<Object, TrieTombstoneMarker> trie = merged(dir);
            if (trie == null)
                return out;
            TableMetadata metadata = session.metadata;
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = trie.cursor(dir))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    if (content instanceof LivenessInfo && path.keyPos > 0)
                    {
                        if (!TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                        {
                            byte[] ckBytes = Arrays.copyOf(path.keyBytes, path.keyPos);
                            Clustering<?> clustering = metadata.comparator.clusteringFromByteComparable(
                                ByteBufferAccessor.instance,
                                v -> ByteSource.preencoded(ckBytes, 0, ckBytes.length),
                                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                            if (filter.selects(clustering))
                                out.add(clustering);
                        }
                        long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                        if (Cursor.isExhausted(next))
                            break;
                        TrieReadMergeResolver.advancePath(path, pos, next);
                        pos = next;
                        continue;
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
            return out;
        }

        int emitCollectedOrFallback(CandidateRow row, ClusteringIndexFilter fallbackFilter)
        {
            if (row.emitCells == null || sources.size() != 1 || sources.get(0).trie.hasDeletionBranchAtRoot() || session.metadata.hasStaticColumns())
                return emit(fallbackFilter);
            if (row.liveness.isEmpty() && row.emitCells.isEmpty())
                return 0;

            TrieLocalReadExecutor.ExecutionContext ctx = session.ctx;
            TrieReadLimitTracker lt = ctx.limitTracker;
            ctx.maybeDelayForTesting();
            lt.currentPartitionKey = key;
            if (lt.trackLocalReadSize)
                lt.addLocalReadSize(ObjectSizes.sizeOnHeapOf(key.getKey()));
            int perPartitionAllowed = lt.limits.perPartitionRemainingFor(key);
            if (perPartitionAllowed <= 0 || !lt.admitsRow(key, 0, perPartitionAllowed, false))
                return 0;
            ctx.maybeDelayForTesting();

            ctx.sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
            byte[] rowFullPrefix = ctx.singlePartition ? row.rowPath : TrieReadMergeResolver.concat(pkPrefix, row.rowPath);
            ctx.sink.put(null, rowFullPrefix, rowFullPrefix.length, row.liveness, false);
            ctx.emitPendingCells(rowFullPrefix, row.emitCells, false);

            long rowLogicalBytes = lt.clusteringDataSize(row.rowPath, row.rowPath.length) + row.liveness.dataSize() + row.emitCellBytes;
            lt.rowCount++;
            lt.logicalLiveDataSize += rowLogicalBytes;
            lt.addLocalReadSize(rowLogicalBytes);
            lt.setLastClustering(key, row.rowPath, row.rowPath.length);
            lt.limitReachedAfterRow(key, 1, perPartitionAllowed);
            return 1;
        }

        int emit(ClusteringIndexFilter filter)
        {
            int before = session.ctx.limitTracker.rowCount;
            if (!sources.isEmpty())
                session.ctx.processPartition(key, pkPrefix, filter, sources);
            return session.ctx.limitTracker.rowCount - before;
        }

        void emitDeletions(ClusteringIndexFilter filter)
        {
            if (sources.isEmpty())
                return;
            if (sources.size() == 1 && !sources.get(0).trie.hasDeletionBranchAtRoot() && !sources.get(0).currentHasDeletionOrExpiring())
                return;
            TrieLocalReadExecutor.ExecutionContext ctx = session.ctx;
            TrieReadLimitTracker lt = ctx.limitTracker;
            int rowCount = lt.rowCount;
            long logicalLiveDataSize = lt.logicalLiveDataSize;
            long localReadSizeBytes = lt.localReadSizeBytes;
            boolean hasMoreData = lt.hasMoreData;
            boolean stopAll = lt.stopAll;
            DecoratedKey lastPartitionKey = lt.lastPartitionKey;
            byte[] savedLastCk = lt.lastCkLen > 0 ? Arrays.copyOf(lt.lastCkBuf, lt.lastCkLen) : null;
            int truncated = lt.truncatedPartitions.size();
            ctx.sink.suppressed = true;
            lt.rowCount = 0;
            lt.logicalLiveDataSize = 0L;
            lt.hasMoreData = false;
            lt.stopAll = false;
            try
            {
                ctx.processPartition(key, pkPrefix, filter, sources);
            }
            finally
            {
                ctx.sink.suppressed = false;
                lt.rowCount = rowCount;
                lt.logicalLiveDataSize = logicalLiveDataSize;
                lt.localReadSizeBytes = localReadSizeBytes;
                lt.hasMoreData = hasMoreData;
                lt.stopAll = stopAll;
                if (savedLastCk != null)
                {
                    lt.setLastClustering(lastPartitionKey, savedLastCk, savedLastCk.length);
                }
                else
                {
                    lt.lastPartitionKey = lastPartitionKey;
                    lt.lastCkLen = 0;
                }
                while (lt.truncatedPartitions.size() > truncated)
                    lt.truncatedPartitions.remove(lt.truncatedPartitions.size() - 1);
            }
        }
    }

    static final class CandidateRow
    {
        final Clustering<?> clustering;
        final boolean isStatic;
        final byte[] rowPath;
        private final ColumnMetadata[] byIdx;
        private boolean exists;
        private boolean hasLiveData;
        private LivenessInfo liveness = LivenessInfo.EMPTY;
        private final List<InspectedCell> cells = new ArrayList<>();
        @Nullable
        private List<TrieLocalReadExecutor.PendingCell> emitCells;
        private long emitCellBytes;

        private CandidateRow(Clustering<?> clustering, boolean isStatic, byte[] rowPath, ColumnMetadata[] byIdx)
        {
            this.clustering = clustering;
            this.isStatic = isStatic;
            this.rowPath = rowPath;
            this.byIdx = byIdx;
        }

        private void add(int colIdx, @Nullable CellPath path, CellData<?, ?> cell)
        {
            cells.add(new InspectedCell(colIdx, path, cell));
        }

        boolean exists()
        {
            return exists;
        }

        boolean isLive()
        {
            return hasLiveData;
        }

        @Nullable
        private CellData<?, ?> cell(int colIdx)
        {
            for (int i = 0; i < cells.size(); i++)
            {
                InspectedCell c = cells.get(i);
                if (c.colIdx == colIdx && c.path == null)
                    return c.cell;
            }
            return null;
        }

        @Nullable
        CellData<?, ?> cell(ColumnMetadata column)
        {
            for (int i = 0; i < byIdx.length; i++)
            {
                if (byIdx[i].equals(column))
                    return cell(i);
            }
            return null;
        }

        Row toRow(long nowInSec)
        {
            Row.Builder builder = BTreeRow.unsortedBuilder();
            builder.newRow(clustering);
            if (!liveness.isEmpty())
                builder.addPrimaryKeyLivenessInfo(liveness);
            for (int i = 0; i < cells.size(); i++)
            {
                InspectedCell c = cells.get(i);
                if (!c.cell.isLive(nowInSec))
                    continue;
                builder.addCell(c.cell instanceof Cell ? (Cell<?>) c.cell : c.cell.toCell(byIdx[c.colIdx], c.path));
            }
            return builder.build();
        }
    }

    private static final class InspectedCell
    {
        final int colIdx;
        @Nullable
        final CellPath path;
        final CellData<?, ?> cell;

        InspectedCell(int colIdx, @Nullable CellPath path, CellData<?, ?> cell)
        {
            this.colIdx = colIdx;
            this.path = path;
            this.cell = cell;
        }
    }
}
