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
import java.util.List;
import java.util.NavigableSet;
import java.util.UUID;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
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
        /// Has the columns that are returned and those that are inspected.
        private final ColumnFilter columnFilter;
        private final boolean recordsSourceIds;
        private final boolean[] inspectedStatics;
        private final boolean[] inspectedRegulars;
        private final boolean readsStatics;

        /// @param returnsInOrder   whether the rows are emitted in the order of their keys
        /// @param recordsSourceIds whether [CandidatePartition#isFrom] is needed
        /// @param schemaVersion    the version of the schema that the coordinator reads the response with
        IndexedReadSession(ReadCommand command,
                           ColumnFamilyStore cfs,
                           ReadExecutionController controller,
                           ColumnFamilyStore.ViewFragment view,
                           Iterable<ColumnMetadata> inspectedColumns,
                           ResponseUse use,
                           boolean returnsInOrder,
                           boolean recordsSourceIds,
                           UUID schemaVersion)
        {
            this.command = command;
            this.metadata = cfs.metadata();
            List<SSTableReader> sstables = new ArrayList<>(view.sstables);
            if (sstables.size() > 1)
                sstables.sort(SSTableReader.maxTimestampDescending);
            this.view = new ColumnFamilyStore.ViewFragment(sstables, view.memtables);
            this.recordsSourceIds = recordsSourceIds;
            boolean singlePartition = command instanceof SinglePartitionReadCommand;
            DecoratedKey key = singlePartition ? ((SinglePartitionReadCommand) command).partitionKey() : null;
            this.ctx = new TrieLocalReadExecutor.ExecutionContext(command, cfs, controller, metadata,
                                                                  TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN,
                                                                  cfs.getTrieTruncateGeneration(),
                                                                  singlePartition, key, null, this.view, null, false, returnsInOrder, use, schemaVersion);
            this.inspectedStatics = new boolean[ctx.staticByIdx.length];
            this.inspectedRegulars = new boolean[ctx.regularByIdx.length];
            boolean areInspectedQueried = true;
            boolean inspectsStatics = false;
            for (ColumnMetadata column : inspectedColumns)
            {
                int idx = columnIndex(column);
                if (idx < 0)
                    continue;
                (column.isStatic() ? inspectedStatics : inspectedRegulars)[idx] = true;
                inspectsStatics |= column.isStatic();
                // The values of columns that are fetched but not queried are skipped when an sstable is read.
                areInspectedQueried &= command.columnFilter().fetches(column) && command.columnFilter().fetchedColumnIsQueried(column)
                                       && command.columnFilter().newTester(column) == null;
            }
            this.columnFilter = areInspectedQueried ? command.columnFilter() : ColumnFilter.all(metadata);
            this.readsStatics = inspectsStatics || !ctx.fetchedStatics.isEmpty();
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
                if (byIdx[i].compareTo(column) == 0)
                    return i;
            }
            return -1;
        }

        PartitionOutput newOutput(DecoratedKey key)
        {
            return new PartitionOutput(this, key);
        }

        /// Opens what `filter` selects of the partition of `output`.
        CandidatePartition open(PartitionOutput output, ClusteringIndexFilter filter)
        {
            ctx.maybeDelayForTesting();
            // Without clustering columns any slice is all of the partition.
            boolean hasClustering = metadata.comparator.size() > 0;
            Slices slices = hasClustering ? filter.getSlices(metadata) : Slices.ALL;
            RequestedRows requestedRows = null;
            byte[][] rowPaths = null;
            if (hasClustering && filter instanceof ClusteringIndexNamesFilter)
            {
                NavigableSet<Clustering<?>> clusterings = ((ClusteringIndexNamesFilter) filter).requestedRows();
                if (!clusterings.isEmpty())
                    requestedRows = new RequestedRows(clusterings, columnFilter, ctx.nowInSec, metadata, true);
                rowPaths = requestedRows == null ? new byte[0][] : requestedRows.paths();
            }
            List<TrieSourceCollector.PartitionSource> sources = TrieSourceCollector.collectPartitionSources(
                output.key, slices, columnFilter, command, requestedRows, view, metadata, true, recordsSourceIds, true);
            ctx.cfs.metric.updateSSTableIterated(TrieSourceCollector.countSSTables(sources), 0, 0L);
            return new CandidatePartition(this, output, slices, rowPaths, sources);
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

        /// Returns the response with the rows emitted so far.
        TrieReadResponse.TrieDataResponse buildResponse()
        {
            try
            {
                return ctx.buildDataResponse(null);
            }
            finally
            {
                ctx.limitTracker.recordLocalReadSizeMetric();
            }
        }

        /// Returns the response of a top-k read, which has no more rows than those emitted.
        TrieReadResponse.TrieDataResponse buildTopKResponse(@Nullable float[] rowScores, @Nullable DecoratedKey lastKey, @Nullable byte[] lastClustering)
        {
            ctx.limitTracker.hasMoreData = false;
            ctx.limitTracker.truncatedPartitions.clear();
            if (lastKey != null)
                ctx.limitTracker.setLastClustering(lastKey, lastClustering, lastClustering.length);
            try
            {
                return ctx.buildDataResponse(rowScores);
            }
            finally
            {
                ctx.limitTracker.recordLocalReadSizeMetric();
            }
        }
    }

    /// Emits the rows of a partition, which can be read in several steps.
    static final class PartitionOutput
    {
        private final TrieLocalReadExecutor.ExecutionContext ctx;
        final DecoratedKey key;
        private final byte[] pkPrefix;
        private final int perPartitionAllowed;
        private boolean isStarted;
        private int rows;

        private PartitionOutput(IndexedReadSession session, DecoratedKey key)
        {
            this.ctx = session.ctx;
            this.key = key;
            this.pkPrefix = ctx.singlePartition ? EMPTY_BYTES : TrieReadMergeResolver.toOss50Bytes(key);
            this.perPartitionAllowed = ctx.limitTracker.limits.perPartitionRemainingFor(key);
        }

        int rows()
        {
            return rows;
        }

        boolean isLimitReached()
        {
            return ctx.limitTracker.stopAll || rows >= perPartitionAllowed;
        }

        /// Emits a row that was collected, after the static row if this is the first one. Returns false if it has nothing that the
        /// read returns or a limit is reached.
        boolean emit(CandidateRow row, @Nullable CandidateRow staticRow)
        {
            TrieReadLimitTracker limitTracker = ctx.limitTracker;
            if (row.liveness.isEmpty() && row.collected.isEmpty())
                return false;
            if (!limitTracker.admitsRow(key, rows, perPartitionAllowed))
                return false;
            start(staticRow);
            put(row);
            limitTracker.countRow(key, row.path, row.path.length, row.liveness.dataSize() + row.collectedSize, 0);
            limitTracker.limitReachedAfterRow(key, ++rows, perPartitionAllowed);
            return true;
        }

        /// Emits a partition without rows for its static row. Returns false if such partitions are not returned.
        boolean emitWithoutRows(CandidateRow staticRow)
        {
            if (perPartitionAllowed <= 0 || staticRow.collected.isEmpty() || !ctx.countPartitionWithoutRows(key, staticRow.collectedSize))
                return false;
            start(staticRow);
            return true;
        }

        private void start(@Nullable CandidateRow staticRow)
        {
            if (isStarted)
                return;
            isStarted = true;
            ctx.limitTracker.currentPartitionKey = key;
            if (ctx.limitTracker.trackLocalReadSize)
                ctx.limitTracker.addLocalReadSize(ObjectSizes.sizeOnHeapOf(key.getKey()));
            ctx.sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
            if (staticRow == null || staticRow.collected.isEmpty())
                return;
            ctx.hasStaticRow = true;
            ctx.limitTracker.addLocalReadSize(staticRow.collectedSize);
            put(staticRow);
        }

        private void put(CandidateRow row)
        {
            for (int i = 0; i < row.uncountedTombstones; i++)
                ctx.limitTracker.countVisitedTombstone();
            byte[] rowKey = ctx.singlePartition ? row.path : TrieReadMergeResolver.concat(pkPrefix, row.path);
            ctx.sink.put(null, rowKey, rowKey.length, row.liveness, false);
            ctx.emitPendingCells(rowKey, row.collected, false);
        }
    }

    static final class CandidatePartition implements AutoCloseable
    {
        private final IndexedReadSession session;
        final PartitionOutput output;
        private final Slices slices;
        /// The paths of the selected rows if they are selected by their clusterings.
        @Nullable
        private final byte[][] rowPaths;
        private final List<TrieSourceCollector.PartitionSource> sources;
        private final boolean hasMemtableSource;
        private final int[] colEnd = new int[1];
        private final TrieLocalReadExecutor.ExecutionContext.CellFilterState cellFilter = new TrieLocalReadExecutor.ExecutionContext.CellFilterState();

        private CandidatePartition(IndexedReadSession session,
                                   PartitionOutput output,
                                   Slices slices,
                                   @Nullable byte[][] rowPaths,
                                   List<TrieSourceCollector.PartitionSource> sources)
        {
            this.session = session;
            this.output = output;
            this.slices = slices;
            this.rowPaths = rowPaths;
            this.sources = sources;
            boolean hasMemtableSource = false;
            for (int i = 0; i < sources.size(); i++)
                hasMemtableSource |= sources.get(i).fromMemtable;
            this.hasMemtableSource = hasMemtableSource;
        }

        boolean isEmpty()
        {
            return sources.isEmpty();
        }

        boolean hasSingleSource()
        {
            return sources.size() == 1;
        }

        @Override
        public void close()
        {
            TrieSourceCollector.closeSources(sources);
        }

        /// The selected rows that the partition has something for, in the order of their clusterings.
        ///
        /// @param collects whether to collect what is emitted of them
        CandidateRows rows(boolean collects)
        {
            return new CandidateRows(this, null, slices, rowPaths, collects, -1);
        }

        /// The row with the given clustering, or null if the partition has nothing for it. It is without the value of the regular
        /// column with the index `skippedValue`, unless that is negative.
        @Nullable
        CandidateRow row(Clustering<?> clustering, boolean collects, int skippedValue)
        {
            byte[] path = TrieReadMergeResolver.toOss50Bytes(session.metadata.comparator.asByteComparable(clustering));
            Slices rowSlices = session.metadata.comparator.size() == 0 ? Slices.ALL : Slices.with(session.metadata.comparator, Slice.make(clustering));
            try (CandidateRows rows = new CandidateRows(this, clustering, rowSlices, new byte[][]{ path }, collects, skippedValue))
            {
                return rows.next();
            }
        }

        /// The static row if the read needs it and the partition has something for it, otherwise null.
        @Nullable
        CandidateRow staticRow(boolean collects)
        {
            if (!session.readsStatics || sources.isEmpty())
                return null;
            try (CandidateRows rows = new CandidateRows(this, Clustering.STATIC_CLUSTERING, Slices.ALL, new byte[][]{ STATIC_CLUSTERING_BYTES }, collects, -1))
            {
                return rows.next();
            }
        }

        /// Whether the source with the given id has `cell`, which is what the row has in the regular column with the given index.
        boolean isFrom(Object sourceId, CandidateRow row, int column, CellData<?, ?> cell)
        {
            for (int i = 0; i < sources.size(); i++)
            {
                if (sourceId.equals(sources.get(i).sourceId))
                    return sources.size() == 1 || hasCell(sources.get(i), row, column, cell);
            }
            return false;
        }

        private static boolean hasCell(TrieSourceCollector.PartitionSource source, CandidateRow row, int column, CellData<?, ?> cell)
        {
            byte[] path = TrieReadMergeResolver.concat(row.path, TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(column)));
            try (Cursor<Object> cursor = source.trie.cursor(Direction.FORWARD))
            {
                Object found = cursor.descendAlong(ByteSource.preencoded(path)) ? cursor.content() : null;
                return found instanceof CellData
                       && ((CellData<?, ?>) found).timestamp() == cell.timestamp()
                       && ((CellData<?, ?>) found).buffer().equals(cell.buffer());
            }
        }

        /// Adds the deletions of what `filter` selects to the summary of the response.
        void recordDeletions(ClusteringIndexFilter filter)
        {
            boolean hasDeletions = false;
            for (int i = 0; i < sources.size(); i++)
                hasDeletions |= sources.get(i).mayHaveDeletionBranch() || sources.get(i).currentHasDeletionOrExpiring();
            if (!hasDeletions)
                return;
            boolean hasClustering = session.metadata.comparator.size() > 0;
            byte[][] paths = null;
            if (hasClustering && filter instanceof ClusteringIndexNamesFilter)
            {
                NavigableSet<Clustering<?>> clusterings = ((ClusteringIndexNamesFilter) filter).requestedRows();
                paths = new byte[clusterings.size()][];
                int i = 0;
                for (Clustering<?> clustering : clusterings)
                    paths[i++] = TrieReadMergeResolver.toOss50Bytes(session.metadata.comparator.asByteComparable(clustering));
            }
            session.ctx.recordDeletions(output.key, output.pkPrefix, hasClustering ? filter.getSlices(session.metadata) : Slices.ALL, paths, sources);
        }
    }

    /// Goes through rows of a partition. Each is read when it is returned.
    static final class CandidateRows implements AutoCloseable
    {
        private final CandidatePartition partition;
        private final TrieLocalReadExecutor.ExecutionContext ctx;
        /// The clustering if there is only one row, otherwise null.
        @Nullable
        private final Clustering<?> clustering;
        private final boolean isStatic;
        private final boolean collects;
        private final int skippedValue;
        private final Cursor<Object> cursor;
        private final TriePathReconstructor path = new TriePathReconstructor();
        private long position;

        private CandidateRows(CandidatePartition partition,
                              @Nullable Clustering<?> clustering,
                              Slices slices,
                              @Nullable byte[][] rowPaths,
                              boolean collects,
                              int skippedValue)
        {
            this.partition = partition;
            this.ctx = partition.session.ctx;
            this.clustering = clustering;
            this.isStatic = clustering == Clustering.STATIC_CLUSTERING;
            this.collects = collects;
            this.skippedValue = skippedValue;
            this.cursor = partition.isEmpty() ? null : ctx.openLiveContent(partition.sources, slices, rowPaths);
            this.position = cursor == null ? Cursor.exhaustedPosition(Direction.FORWARD) : cursor.getPositionAndAssertFresh();
        }

        /// The next row, or null if there are no more.
        @Nullable
        CandidateRow next()
        {
            while (!Cursor.isExhausted(position))
            {
                Object content = BasicCursor.content(cursor, position);
                if (!(content instanceof LivenessInfo) || path.keyPos == 0)
                {
                    moveTo(cursor.advanceMultiple(path));
                    continue;
                }
                ctx.maybeDelayForTesting();
                if (isStatic || !TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                    return readRow((LivenessInfo) content);
                moveTo(cursor.skipTo(Cursor.positionForSkippingBranch(position)));
            }
            return null;
        }

        private void moveTo(long next)
        {
            if (!Cursor.isExhausted(next))
                path.advanceTo(position, next);
            position = next;
        }

        private CandidateRow readRow(LivenessInfo liveness)
        {
            CandidateRow row = new CandidateRow(partition.session.metadata, clustering, Arrays.copyOf(path.keyBytes, path.keyPos), isStatic ? ctx.staticByIdx : ctx.regularByIdx);
            if (!liveness.isEmpty())
            {
                if (liveness.isLive(ctx.nowInSec))
                    row.liveness = liveness;
                else
                    ++row.uncountedTombstones;
            }
            partition.cellFilter.reset();
            int rowDepth = Cursor.depth(position);
            while (true)
            {
                moveTo(cursor.advanceMultiple(path));
                if (Cursor.isExhausted(position) || Cursor.depth(position) <= rowDepth)
                    break;
                Object content = BasicCursor.content(cursor, position);
                if (content instanceof CellData)
                    readCell(row, (CellData<?, ?>) content);
            }
            if (ctx.listsDeletions())
                row.uncountedTombstones = 0;
            return row;
        }

        private void readCell(CandidateRow row, CellData<?, ?> cell)
        {
            if (!cell.isLive(ctx.nowInSec))
            {
                ++row.uncountedTombstones;
                return;
            }
            row.hasLiveCells = true;
            CellData<?, ?> collected = null;
            if (collects)
            {
                int before = row.collected.size();
                row.collectedSize += ctx.collectCell(isStatic, cell, path.keyBytes, row.path.length, path.keyPos, EMPTY_BYTES, partition.hasMemtableSource,
                                                     before > 0 || !row.liveness.isEmpty(), partition.cellFilter, row.collected);
                if (row.collected.size() > before)
                    collected = row.collected.get(before).cell;
            }

            int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, row.path.length, path.keyPos, partition.colEnd);
            boolean[] inspected = isStatic ? partition.session.inspectedStatics : partition.session.inspectedRegulars;
            if (index < 0 || index >= inspected.length || !inspected[index])
                return;
            ColumnMetadata column = row.byIdx[index];
            CellPath cellPath = null;
            int columnEnd = partition.colEnd[0];
            if (column.isComplex() && columnEnd < path.keyPos)
                cellPath = TrieBackedRow.cellPath(column, ByteSource.peekable(ByteSource.preencoded(path.keyBytes, columnEnd, path.keyPos - columnEnd)));
            CellData<?, ?> kept;
            if (index == skippedValue && !isStatic)
                kept = cell.withSkippedValue();
            else if (collected != null && collected.valueSize() == cell.valueSize())
                kept = collected;
            else
                kept = partition.hasMemtableSource || cell.buffer().isDirect() ? cell.clone(HeapCloner.instance) : cell;
            row.inspected.add(new InspectedCell(index, cellPath, kept));
        }

        @Override
        public void close()
        {
            if (cursor != null)
                cursor.close();
        }
    }

    static final class CandidateRow
    {
        final byte[] path;
        private final TableMetadata metadata;
        @Nullable
        private Clustering<?> clustering;
        private final ColumnMetadata[] byIdx;
        private boolean hasLiveCells;
        /// The live one or [LivenessInfo#EMPTY].
        private LivenessInfo liveness = LivenessInfo.EMPTY;
        /// The live cells of the columns that the filter and the ordering need.
        private final List<InspectedCell> inspected = new ArrayList<>(2);
        /// The cells to emit.
        private final List<TrieLocalReadExecutor.PendingCell> collected = new ArrayList<>();
        private long collectedSize;
        /// What is deleted or expired in the row, if that is not counted with the deletions of the response.
        private int uncountedTombstones;

        private CandidateRow(TableMetadata metadata, @Nullable Clustering<?> clustering, byte[] path, ColumnMetadata[] byIdx)
        {
            this.metadata = metadata;
            this.clustering = clustering;
            this.path = path;
            this.byIdx = byIdx;
        }

        Clustering<?> clustering()
        {
            if (clustering == null)
                clustering = metadata.comparator.clusteringFromByteComparable(
                    ByteBufferAccessor.instance,
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path),
                    TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            return clustering;
        }

        boolean isLive()
        {
            return hasLiveCells || !liveness.isEmpty();
        }

        /// The live cell of a simple column that is inspected, or null.
        @Nullable
        CellData<?, ?> cell(int column)
        {
            for (int i = 0; i < inspected.size(); i++)
            {
                if (inspected.get(i).column == column)
                    return inspected.get(i).cell;
            }
            return null;
        }

        /// The liveness and the inspected cells, for the filter.
        Row toRow()
        {
            Row.Builder builder = BTreeRow.unsortedBuilder();
            builder.newRow(clustering());
            if (!liveness.isEmpty())
                builder.addPrimaryKeyLivenessInfo(liveness);
            for (int i = 0; i < inspected.size(); i++)
            {
                InspectedCell c = inspected.get(i);
                builder.addCell(c.cell instanceof Cell ? (Cell<?>) c.cell : c.cell.toCell(byIdx[c.column], c.path));
            }
            return builder.build();
        }
    }

    private static final class InspectedCell
    {
        final int column;
        @Nullable
        final CellPath path;
        final CellData<?, ?> cell;

        InspectedCell(int column, @Nullable CellPath path, CellData<?, ?> cell)
        {
            this.column = column;
            this.path = path;
            this.cell = cell;
        }
    }
}
