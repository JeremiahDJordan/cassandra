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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.UUID;
import javax.annotation.Nullable;

import com.dynatrace.hash4j.hashing.HashValue128;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.PackedCellsBuilder;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.LiveSummary;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.memory.HeapCloner;

/// Replica-local trie read execution engine for [SinglePartitionReadCommand] and [PartitionRangeReadCommand].
///
/// Orchestrates [TrieSourceCollector], [TrieLiveSink], [TrieReadLimitTracker], and [TrieDeletionSummaryBuilder]
/// to read directly from [TrieMemtable] and `TrieTableReader` tries without materializing `Row` / `BTreeRow` objects.
public final class TrieLocalReadExecutor
{
    private static final byte[] EMPTY_BYTES = new byte[0];
    /// What the liveness of a row that is not decoded counts towards the size of the read.
    private static final long LIVENESS_DATA_SIZE = 8L;
    private static final byte[] STATIC_CLUSTERING_BYTES = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };
    private static final ByteBuffer RAW_COMPLEX_MARKER = ByteBuffer.wrap(new byte[]{ (byte) TrieCellCodec.TYPE_COMPLEX_MARKER });
    private static final ByteBuffer RAW_EMPTY_LIVENESS = ByteBuffer.wrap(new byte[]{ (byte) TrieCellCodec.TYPE_EMPTY_LIVENESS });

    private TrieLocalReadExecutor()
    {
    }

    /// Executes `command` for a response that is merged, as a coordinator does that has the schema of the command.
    @VisibleForTesting
    public static TrieReadResponse execute(ReadCommand command,
                                           ColumnFamilyStore cfs,
                                           ReadExecutionController controller)
    {
        return execute(command, cfs, controller, ResponseUse.MERGED, TrieReadMergeResolver.tableSchemaVersion(command.metadata()));
    }

    /// Executes `command`, answering a digest query with a [TrieReadResponse.TrieDigestResponse] computed on the fly.
    /// Returned data responses own a pooled off-heap [RefCountedTrieBuffer] and must be released by the caller.
    ///
    /// @param schemaVersion the version of the schema that the coordinator reads the response with
    static TrieReadResponse execute(ReadCommand command,
                                    ColumnFamilyStore cfs,
                                    ReadExecutionController controller,
                                    ResponseUse use,
                                    UUID schemaVersion)
    {
        boolean digestOnly = command.isDigestQuery() && (use == ResponseUse.MERGED || use == ResponseUse.COMPARED);
        return execute(command, cfs, controller, digestOnly, use, schemaVersion);
    }

    /// Test convenience returning an unpooled heap-backed data response that requires no release.
    public static TrieReadResponse.TrieDataResponse executeData(ReadCommand command,
                                                                ColumnFamilyStore cfs,
                                                                ReadExecutionController controller)
    {
        TrieReadResponse.TrieDataResponse pooled = (TrieReadResponse.TrieDataResponse) execute(
            command, cfs, controller, false, ResponseUse.MERGED, TrieReadMergeResolver.tableSchemaVersion(command.metadata()));
        try
        {
            return pooled.toBuilder().liveTrie(pooled.liveTrieBytesCopy(), pooled.liveTrieRootPos).build();
        }
        finally
        {
            pooled.release();
        }
    }

    private static TrieReadResponse execute(ReadCommand command,
                                            ColumnFamilyStore cfs,
                                            ReadExecutionController controller,
                                            boolean digestOnly,
                                            ResponseUse use,
                                            UUID schemaVersion)
    {
        assert controller != null;
        boolean isSinglePartition = command instanceof SinglePartitionReadCommand;
        (isSinglePartition ? cfs.metric.readRequests : cfs.metric.rangeRequests).inc();
        long startNanos = Clock.Global.nanoTime();
        try
        {
            return executeUnrecorded(command, cfs, controller, digestOnly, use, schemaVersion, startNanos);
        }
        finally
        {
            (isSinglePartition ? cfs.metric.readLatency : cfs.metric.rangeLatency).addNano(Clock.Global.nanoTime() - startNanos);
        }
    }

    private static TrieReadResponse executeUnrecorded(ReadCommand command,
                                                      ColumnFamilyStore cfs,
                                                      ReadExecutionController controller,
                                                      boolean digestOnly,
                                                      ResponseUse use,
                                                      UUID schemaVersion,
                                                      long startNanos)
    {
        if (command.indexQueryPlan() instanceof StorageAttachedIndexQueryPlan)
        {
            TrieReadResponse.TrieDataResponse rsp = TrieSaiReadExecutor.executeData(command, cfs, controller, schemaVersion);
            if (!digestOnly)
                return rsp;
            try
            {
                return rsp.toDigestResponse();
            }
            finally
            {
                rsp.release();
            }
        }
        if (command instanceof SinglePartitionReadCommand)
            return executeSinglePartition((SinglePartitionReadCommand) command, cfs, controller, digestOnly, use, schemaVersion, startNanos);
        if (command instanceof PartitionRangeReadCommand)
            return executeRange((PartitionRangeReadCommand) command, cfs, controller, digestOnly, use, schemaVersion);
        throw new UnsupportedOperationException("Unsupported read command for trie read path: " + command.getClass().getName());
    }

    private static TrieReadResponse executeSinglePartition(SinglePartitionReadCommand command,
                                                           ColumnFamilyStore cfs,
                                                           ReadExecutionController controller,
                                                           boolean digestOnly,
                                                           ResponseUse use,
                                                           UUID schemaVersion,
                                                           long startNanos)
    {
        DecoratedKey key = command.partitionKey();
        TableMetadata currentMeta = cfs.metadata();
        Slices forwardSlices = command.clusteringIndexFilter().getSlices(currentMeta);

        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.select(SSTableSet.LIVE, key)))
        {
            long tokenBefore = viewToken(cfs, view, key, use);
            long truncGen = cfs.getTrieTruncateGeneration();
            RequestedRows requestedRows = RequestedRows.of(command, currentMeta, use == ResponseUse.MERGED || use == ResponseUse.COMPARED);
            List<TrieSourceCollector.PartitionSource> sources = TrieSourceCollector.collectPartitionSources(
                key, forwardSlices, command.columnFilter(), command, requestedRows, view, currentMeta, !command.isReversed(), false);
            try (ExecutionContext ctx = new ExecutionContext(command, cfs, controller, currentMeta, tokenBefore, truncGen,
                                                             true, key, requestedRows, view, sources, digestOnly, true, use, schemaVersion))
            {
                try
                {
                    int sstablesRead = TrieSourceCollector.countSSTables(sources);
                    if (!sources.isEmpty())
                    {
                        cfs.metric.topReadPartitionFrequency.addSample(key.getKey(), 1);
                        cfs.metric.topReadPartitionSSTableCount.addSample(key.getKey(), sstablesRead);
                        ctx.processPartition(key, EMPTY_BYTES, command.clusteringIndexFilter(), sources);
                    }
                    cfs.metric.updateSSTableIterated(sstablesRead, view.sstables.size(), Clock.Global.nanoTime() - startNanos);
                    controller.updateSstablesIteratedPerRow(sstablesRead);
                    long tokenAfter = viewToken(cfs, view, key, use);
                    if (tokenBefore == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                        || tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                        || tokenBefore != tokenAfter)
                    {
                        ctx.markViewTokenUnstable();
                    }
                    return ctx.buildResponse();
                }
                finally
                {
                    ctx.limitTracker.recordLocalReadSizeMetric();
                }
            }
            finally
            {
                TrieSourceCollector.closeSources(sources);
            }
        }
    }

    /// The token that shows whether a later read sees the same data (see [TrieReadMergeResolver#computeViewToken]). It is
    /// only of use if the response is merged.
    private static long viewToken(ColumnFamilyStore cfs,
                                  ColumnFamilyStore.ViewFragment view,
                                  @Nullable DecoratedKey key,
                                  ResponseUse use)
    {
        return use == ResponseUse.MERGED ? TrieReadMergeResolver.computeViewToken(cfs, view, key) : TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN;
    }

    private static TrieReadResponse executeRange(PartitionRangeReadCommand command,
                                                 ColumnFamilyStore cfs,
                                                 ReadExecutionController controller,
                                                 boolean digestOnly,
                                                 ResponseUse use,
                                                 UUID schemaVersion)
    {
        DataRange dataRange = command.dataRange();
        AbstractBounds<PartitionPosition> keyRange = dataRange.keyRange();
        TableMetadata currentMeta = cfs.metadata();

        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.selectLive(keyRange)))
        {
            long tokenBefore = viewToken(cfs, view, null, use);
            long truncGen = cfs.getTrieTruncateGeneration();
            try (ExecutionContext ctx = new ExecutionContext(command, cfs, controller, currentMeta, tokenBefore, truncGen,
                                                             false, null, null, view, null, digestOnly, true, use, schemaVersion))
            {
                List<TrieSourceCollector.RangeSourceCursor> cursors = TrieSourceCollector.openRangeSourceCursors(command, keyRange, view, currentMeta);
                cfs.metric.updateSSTableIteratedInRangeRead(cursors.size() - Iterables.size(view.memtables));
                Throwable closeError = null;
                try
                {
                    PriorityQueue<TrieSourceCollector.RangeSourceCursor> heap = new PriorityQueue<>(
                        Math.max(1, cursors.size()),
                        Comparator.comparing(TrieSourceCollector.RangeSourceCursor::currentKey));

                    for (int i = 0; i < cursors.size(); i++)
                    {
                        TrieSourceCollector.RangeSourceCursor rc = cursors.get(i);
                        if (rc.advanceToNext())
                            heap.add(rc);
                    }

                    List<TrieSourceCollector.RangeSourceCursor> matching = new ArrayList<>(cursors.size());
                    List<TrieSourceCollector.PartitionSource> sources = new ArrayList<>(cursors.size());
                    int partitionsVisited = 0;

                    while (!heap.isEmpty() && !ctx.limitTracker.stopAll)
                    {
                        if ((++partitionsVisited & 0xFF) == 0)
                            controller.checkForCancellation();

                        TrieSourceCollector.RangeSourceCursor first = heap.poll();
                        DecoratedKey dk = first.currentKey();
                        matching.clear();
                        matching.add(first);
                        while (!heap.isEmpty() && heap.peek().currentKey().equals(dk))
                            matching.add(heap.poll());

                        sources.clear();
                        for (int i = 0; i < matching.size(); i++)
                        {
                            TrieSourceCollector.PartitionSource ps = matching.get(i).currentPartitionSource(currentMeta);
                            if (ps != null)
                                sources.add(ps);
                        }

                        if (!sources.isEmpty())
                        {
                            ClusteringIndexFilter filter = dataRange.clusteringIndexFilter(dk);
                            byte[] pkOss50 = TrieReadMergeResolver.toOss50Bytes(dk);
                            ctx.processPartition(dk, pkOss50, filter, sources);
                        }

                        for (int i = 0; i < matching.size(); i++)
                        {
                            TrieSourceCollector.RangeSourceCursor rc = matching.get(i);
                            if (rc.advanceToNext())
                                heap.add(rc);
                        }
                    }

                    long tokenAfter = viewToken(cfs, view, null, use);
                    if (tokenBefore == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                        || tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                        || tokenBefore != tokenAfter)
                    {
                        ctx.markViewTokenUnstable();
                    }
                    return ctx.buildResponse();
                }
                catch (Throwable t)
                {
                    closeError = t;
                    throw t;
                }
                finally
                {
                    for (int i = 0; i < cursors.size(); i++)
                    {
                        try
                        {
                            cursors.get(i).close();
                        }
                        catch (Throwable t)
                        {
                            if (closeError != null)
                                closeError.addSuppressed(t);
                            else
                                closeError = t;
                        }
                    }
                    ctx.limitTracker.recordLocalReadSizeMetric();
                }
            }
        }
    }

    static final class PendingCell
    {
        final byte[] relPath;
        final CellData<?, ?> cell;
        @Nullable
        final byte[] complexColPath;

        PendingCell(byte[] relPath, CellData<?, ?> cell, @Nullable byte[] complexColPath)
        {
            this.relPath = relPath;
            this.cell = cell;
            this.complexColPath = complexColPath;
        }
    }

    private static final class RowEntry
    {
        final LivenessInfo liveness;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie;
        final byte[] clusteringBytes;

        RowEntry(LivenessInfo liveness, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] clusteringBytes)
        {
            this.liveness = liveness;
            this.tailTrie = tailTrie;
            this.clusteringBytes = clusteringBytes;
        }
    }

    static final class ExecutionContext implements AutoCloseable
    {
        final ReadCommand command;
        final ColumnFamilyStore cfs;
        final ReadExecutionController controller;
        final TableMetadata currentMeta;
        private final ColumnFamilyStore.ViewFragment view;
        long viewGen;
        final long truncGen;
        final boolean singlePartition;
        @Nullable
        final DecoratedKey singlePartitionKey;
        @Nullable
        private final RequestedRows requestedRows;
        final long nowInSec;
        final long purgeBefore;
        final boolean digestOnly;

        final ColumnFilter columnFilter;
        final Columns fetchedStatics;
        final Columns fetchedRegulars;
        final ColumnMetadata[] staticByIdx;
        final boolean[] fetchedStaticIdx;
        final boolean[] queriedStaticIdx;
        final ColumnMetadata[] regularByIdx;
        final boolean[] fetchedRegularIdx;
        final boolean[] queriedRegularIdx;
        /// Whether columns are only selected whole.
        final boolean onlyWholeColumns;
        final boolean allFetchedQueriedAndWholeColumns;
        /// Whether the cells of a complex column are returned without their values.
        private final boolean skipsValuesOfComplexColumns;
        /// Whether a row is returned without the columns that are only fetched if something else of it is returned. Those
        /// matter if the response is merged, and to the size of the read.
        private final boolean omitsUnqueriedColumns;
        private final boolean describesDeletions;
        /// Whether the deletions of what is not queried are part of the response, if it has any.
        private final boolean listsUnqueriedDeletions;
        /// Whether only the number of rows is used, so that no column matters once a row is known to exist.
        private final boolean countsRows;
        /// The least that a row counts towards the size of the read, to stand for the columns a count leaves out.
        private final long minRowSize;
        /// The parts of the static row to look for once something of it is returned, or null if that is all that follows.
        @Nullable
        private final QueriedPaths queriedStatics;
        /// Like `queriedStatics`, for the other rows.
        @Nullable
        private final QueriedPaths queriedRegulars;

        /// Whether the coordinator has the schema of this node.
        private final boolean isSchemaMatched;
        /// Whether the live trie has a static row.
        boolean hasStaticRow;

        final TrieReadLimitTracker limitTracker;
        final TrieLiveSink sink;
        final TrieDeletionSummaryBuilder deletionSummaryBuilder;

        /// The deletions of the current partition, or only of its requested rows, or null if they are not listed, for example
        /// as there are too many.
        @Nullable
        private PartitionDeletions deletions;
        private int pkPrefixLength;
        @Nullable
        private PackedCellsBuilder selectedCells;

        final int[] colEndScratch = new int[1];
        byte[] curRowCkBuf = new byte[128];

        ExecutionContext(ReadCommand command,
                         ColumnFamilyStore cfs,
                         ReadExecutionController controller,
                         TableMetadata currentMeta,
                         long viewGen,
                         long truncGen,
                         boolean singlePartition,
                         @Nullable DecoratedKey singlePartitionKey,
                         @Nullable RequestedRows requestedRows,
                         ColumnFamilyStore.ViewFragment view,
                         @Nullable List<TrieSourceCollector.PartitionSource> singlePartitionSources,
                         boolean digestOnly,
                         boolean allowStreaming,
                         ResponseUse use,
                         UUID schemaVersion)
        {
            this.command = command;
            this.cfs = cfs;
            this.controller = controller;
            this.currentMeta = currentMeta;
            this.view = view;
            this.viewGen = viewGen;
            this.truncGen = truncGen;
            this.singlePartition = singlePartition;
            this.singlePartitionKey = singlePartitionKey;
            this.requestedRows = requestedRows;
            this.nowInSec = command.nowInSec();
            this.purgeBefore = ReadExecutionController.purgeBefore(cfs, view, nowInSec);
            this.digestOnly = digestOnly;

            this.columnFilter = command.columnFilter();
            this.fetchedStatics = columnFilter.fetchedColumns().statics;
            this.fetchedRegulars = columnFilter.fetchedColumns().regulars;

            Columns allStatics = currentMeta.regularAndStaticColumns().statics;
            this.staticByIdx = new ColumnMetadata[allStatics.size()];
            this.fetchedStaticIdx = new boolean[allStatics.size()];
            this.queriedStaticIdx = new boolean[allStatics.size()];
            boolean allQueried = true;
            boolean allComplexQueried = true;
            boolean allWhole = true;
            int sIdx = 0;
            for (ColumnMetadata col : allStatics)
            {
                staticByIdx[sIdx] = col;
                fetchedStaticIdx[sIdx] = columnFilter.fetches(col);
                queriedStaticIdx[sIdx] = columnFilter.fetchedColumnIsQueried(col);
                allQueried &= queriedStaticIdx[sIdx] || !fetchedStaticIdx[sIdx];
                allComplexQueried &= queriedStaticIdx[sIdx] || !fetchedStaticIdx[sIdx] || !col.isComplex();
                allWhole &= !fetchedStaticIdx[sIdx] || !col.isComplex() || columnFilter.newTester(col) == null;
                sIdx++;
            }

            Columns allRegulars = currentMeta.regularAndStaticColumns().regulars;
            this.regularByIdx = new ColumnMetadata[allRegulars.size()];
            this.fetchedRegularIdx = new boolean[allRegulars.size()];
            this.queriedRegularIdx = new boolean[allRegulars.size()];
            int rIdx = 0;
            for (ColumnMetadata col : allRegulars)
            {
                regularByIdx[rIdx] = col;
                fetchedRegularIdx[rIdx] = columnFilter.fetches(col);
                queriedRegularIdx[rIdx] = columnFilter.fetchedColumnIsQueried(col);
                allQueried &= queriedRegularIdx[rIdx] || !fetchedRegularIdx[rIdx];
                allComplexQueried &= queriedRegularIdx[rIdx] || !fetchedRegularIdx[rIdx] || !col.isComplex();
                allWhole &= !fetchedRegularIdx[rIdx] || !col.isComplex() || columnFilter.newTester(col) == null;
                rIdx++;
            }
            this.onlyWholeColumns = allWhole;
            this.allFetchedQueriedAndWholeColumns = allQueried && allWhole;
            this.skipsValuesOfComplexColumns = !allComplexQueried;

            this.isSchemaMatched = schemaVersion.equals(TrieReadMergeResolver.tableSchemaVersion(currentMeta));
            this.limitTracker = new TrieReadLimitTracker(command, cfs, currentMeta, singlePartition);
            EncodingStats streamStats = allowStreaming && !digestOnly
                                        ? TrieSourceCollector.streamingStatsLowerBound(view, singlePartitionSources)
                                        : EncodingStats.NO_STATS;
            this.countsRows = use == ResponseUse.COUNT;
            this.sink = countsRows ? new TrieLiveSink.EmptySink()
                                   : TrieLiveSink.create(command, currentMeta, singlePartition, digestOnly, allowStreaming, streamStats);
            this.minRowSize = countsRows ? averageRowSize(view) : 0;
            this.describesDeletions = use == ResponseUse.MERGED || use == ResponseUse.COMPARED;
            this.listsUnqueriedDeletions = use != ResponseUse.COMPARED;
            // Whether a projected response leaves them out must not depend on the settings of this node.
            this.omitsUnqueriedColumns = use == ResponseUse.COMPARED
                                         || (!describesDeletions
                                             && (limitTracker.bytesLimit == DataLimits.NO_LIMIT || minRowSize > 0)
                                             && !limitTracker.trackLocalReadSize);
            if (countsRows && omitsUnqueriedColumns)
                Arrays.fill(queriedRegularIdx, false);
            this.queriedStatics = omitsUnqueriedColumns ? QueriedPaths.of(staticByIdx, queriedStaticIdx, columnFilter) : null;
            this.queriedRegulars = omitsUnqueriedColumns ? QueriedPaths.of(regularByIdx, queriedRegularIdx, columnFilter) : null;
            this.deletionSummaryBuilder = new TrieDeletionSummaryBuilder(currentMeta, singlePartition, purgeBefore,
                                                                         fetchedStatics,
                                                                         listsUnqueriedDeletions ? this::isPathFetched : this::isPathQueried,
                                                                         limitTracker, describesDeletions);
        }

        @Override
        public void close()
        {
            sink.close();
        }

        /// Whether the response tells what is deleted.
        boolean listsDeletions()
        {
            return describesDeletions;
        }

        void markViewTokenUnstable()
        {
            this.viewGen = TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN;
        }

        /// The average size of the rows in the sstables, or 0 if there are none.
        private static long averageRowSize(ColumnFamilyStore.ViewFragment view)
        {
            long length = 0;
            long rows = 0;
            for (SSTableReader sstable : view.sstables)
            {
                length += sstable.uncompressedLength();
                rows += sstable.getTotalRows();
            }
            return rows > 0 ? length / rows : 0;
        }

        void processPartition(DecoratedKey dk,
                              byte[] pkPrefix,
                              ClusteringIndexFilter clusteringFilter,
                              List<TrieSourceCollector.PartitionSource> sources)
        {
            int rowsBefore = limitTracker.rowCount;
            int tombstonesBefore = limitTracker.visitedTombstones;
            try
            {
                readPartition(dk, pkPrefix, clusteringFilter, sources);
            }
            catch (Throwable t)
            {
                TrieSourceCollector.throwIfDamaged(dk, view, t);
                throw t;
            }
            finally
            {
                closeDeletions();
            }
            if (limitTracker.rowCount > rowsBefore)
                cfs.metric.topReadPartitionRowCount.addSample(dk.getKey(), limitTracker.rowCount - rowsBefore);
            if (limitTracker.visitedTombstones > tombstonesBefore)
                cfs.metric.topReadPartitionTombstoneCount.addSample(dk.getKey(), limitTracker.visitedTombstones - tombstonesBefore);
        }

        private void closeDeletions()
        {
            if (deletions != null)
                deletions.close();
            deletions = null;
        }

        /// To be called for each row that is read, with the number of those up to it.
        private void onRow(int rowsScanned)
        {
            maybeDelayForTesting();
            if ((rowsScanned & 0xFF) == 0)
                controller.checkForCancellation();
        }

        /// To be called for each partition and row that is read.
        void maybeDelayForTesting()
        {
            if (command.maybeDelayForTesting())
                controller.checkForCancellation();
        }

        private void readPartition(DecoratedKey dk,
                                   byte[] pkPrefix,
                                   ClusteringIndexFilter clusteringFilter,
                                   List<TrieSourceCollector.PartitionSource> sources)
        {
            maybeDelayForTesting();
            limitTracker.currentPartitionKey = dk;
            Slices slices = clusteringFilter.getSlices(currentMeta);
            // Without clustering columns any slice is all of the partition.
            if (currentMeta.comparator.size() == 0 && !slices.isEmpty())
                slices = Slices.ALL;

            if (canCopyPartition(sources, clusteringFilter, slices))
            {
                copyPartition(dk, pkPrefix, sources.get(0));
                return;
            }

            if (canUseRawPassThrough(sources, clusteringFilter))
            {
                processPartitionRaw(dk, pkPrefix, slices, sources.get(0));
                return;
            }

            // Step A: Partition-level maxTimestamp skip (O(1) per source).
            long maxPartDelTs = Long.MIN_VALUE;
            int maxPartDelSourceIdx = -1;
            for (int i = 0; i < sources.size(); i++)
            {
                long partDelTs = sources.get(i).partitionDeletionTimestamp();
                if (partDelTs > maxPartDelTs)
                {
                    maxPartDelTs = partDelTs;
                    maxPartDelSourceIdx = i;
                }
            }
            boolean hasPartDel = maxPartDelSourceIdx >= 0;

            List<TrieSourceCollector.PartitionSource> liveCandidates = new ArrayList<>(sources.size());
            for (int i = 0; i < sources.size(); i++)
            {
                TrieSourceCollector.PartitionSource ps = sources.get(i);
                if (hasPartDel && i != maxPartDelSourceIdx && ps.maxTimestamp != Long.MAX_VALUE && maxPartDelTs >= ps.maxTimestamp)
                    continue;
                liveCandidates.add(ps);
            }
            if (hasPartDel && liveCandidates.size() == 1)
            {
                TrieSourceCollector.PartitionSource only = liveCandidates.get(0);
                if (only == sources.get(maxPartDelSourceIdx) && only.maxTimestamp != Long.MAX_VALUE && maxPartDelTs >= only.maxTimestamp)
                    liveCandidates.clear();
            }

            Direction dir = clusteringFilter.isReversed() ? Direction.REVERSE : Direction.FORWARD;
            TrieReadMergeResolver resolver = TrieReadMergeResolver.of(dir);

            boolean mergeByPath = dir == Direction.FORWARD && liveCandidates.size() > 1;
            pkPrefixLength = pkPrefix.length;
            if (deletionSummaryBuilder.admitsListOfDeletions(sources))
            {
                // A merge by path reads the list as far as it gets. Otherwise only the part that was read is listed after it,
                // unless cells that are found in the merge have to be dropped from the list.
                if (mergeByPath || describesDeletions)
                    deletions = PartitionDeletions.of(openDeletions(sources, null));
                if (!mergeByPath && deletions != null && liveCandidates.size() > 1)
                    deletions.readAll();
            }
            else if (requestedRows != null)
            {
                deletions = deletionSummaryBuilder.readDeletionsOfRows(sources, slices);
            }
            // Step B: Range-level maxTimestamp skip for older sources shadowed by newer deletion branches. A merge by path does
            // this on its own.
            byte[][] rows = requestedRows != null && dir == Direction.FORWARD ? requestedRows.paths() : null;
            List<DeletionAwareTrie<Object, TrieTombstoneMarker>> liveTries = new ArrayList<>(liveCandidates.size());
            for (int i = 0; i < liveCandidates.size(); i++)
            {
                TrieSourceCollector.PartitionSource ps = liveCandidates.get(i);
                DeletionAwareTrie<Object, TrieTombstoneMarker> trie = ps.trie;
                if (ps.maxTimestamp != Long.MAX_VALUE && sources.size() > 1 && !mergeByPath)
                {
                    RangeTrie<TrieTombstoneMarker> newerDels = collectNewerDeletionBranches(sources, ps, ps.maxTimestamp);
                    if (newerDels != null)
                    {
                        final long sourceMaxTs = ps.maxTimestamp;
                        trie = trie.skipCoveredBy(newerDels,
                                                  state -> coversAtLeast(state, sourceMaxTs),
                                                  resolver::applyMarker);
                    }
                }
                liveTries.add(trie);
            }

            boolean emittedPartitionMarker = false;
            boolean hasLiveStaticRow = false;
            long staticRowLogicalBytes = 0L;
            List<PendingCell> deferredReverseStaticCells = null;
            boolean deferStaticForReverse = sink.isReverseStreaming();
            boolean emitStaticLive = !limitTracker.isGlobalLimitReached();

            if (limitTracker.trackLocalReadSize)
                limitTracker.addLocalReadSize(ObjectSizes.sizeOnHeapOf(dk.getKey()));
            int rowsInPartition = 0;
            boolean truncatedByLimit = false;
            int perPartitionAllowed = limitTracker.limits.perPartitionRemainingFor(dk);
            boolean isContinuation = limitTracker.limits.isContinuationPartition(dk);

            boolean hasMemtableSource = false;
            for (int i = 0; i < liveCandidates.size(); i++)
            {
                if (liveCandidates.get(i).fromMemtable)
                {
                    hasMemtableSource = true;
                    break;
                }
            }

            boolean readStaticInline = !liveTries.isEmpty()
                                       && !fetchedStatics.isEmpty()
                                       && !slices.isEmpty()
                                       && perPartitionAllowed > 0
                                       && !clusteringFilter.isReversed()
                                       && slices == Slices.ALL;

            // Step C: Static row.
            if (!readStaticInline && !liveTries.isEmpty() && !fetchedStatics.isEmpty() && (perPartitionAllowed > 0 || (command.selectsFullPartition() && !isContinuation)))
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> staticTail =
                    mergeTries(liveTries, resolver).tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH, false);
                if (staticTail != null)
                {
                    // The cells found here can replace tombstones in the list.
                    if (deletions != null)
                        deletions.readTo(TrieDeletionSummaryBuilder.STATIC_ROW_END);
                    List<PendingCell> staticCells = new ArrayList<>();
                    long[] bytesAcc = new long[1];
                    byte[] staticFullPrefix = singlePartition ? STATIC_CLUSTERING_BYTES : TrieReadMergeResolver.concat(pkPrefix, STATIC_CLUSTERING_BYTES);
                    collectRowCells(staticTail, staticFullPrefix, true, false, hasMemtableSource, staticCells, bytesAcc);
                    if (!staticCells.isEmpty())
                    {
                        hasLiveStaticRow = true;
                        staticRowLogicalBytes = bytesAcc[0];
                        if (emitStaticLive)
                        {
                            hasStaticRow = true;
                            if (deferStaticForReverse)
                            {
                                deferredReverseStaticCells = staticCells;
                            }
                            else
                            {
                                if (!emittedPartitionMarker)
                                {
                                    sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
                                    emittedPartitionMarker = true;
                                }
                                sink.put(null, staticFullPrefix, staticFullPrefix.length, LivenessInfo.EMPTY, false);
                                emitPendingCells(staticFullPrefix, staticCells, false);
                            }
                            limitTracker.addLocalReadSize(staticRowLogicalBytes);
                        }
                    }
                }
            }

            // Step D: Regular rows in query direction.
            if (!liveTries.isEmpty() && !slices.isEmpty() && perPartitionAllowed > 0)
            {
                TrieSet sliceSet = (dir == Direction.FORWARD && slices == Slices.ALL)
                                   ? null
                                   : TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                    TrieReadMergeResolver.slicesToBounds(currentMeta, slices));

                if (dir == Direction.FORWARD)
                {
                    ForwardPartitionState fwd = new ForwardPartitionState(emittedPartitionMarker, hasLiveStaticRow, staticRowLogicalBytes,
                                                                          rowsInPartition, truncatedByLimit);
                    Cursor<Object> cursor = mergeByPath
                                            ? mergeByPath(liveTries, liveCandidates, sliceSet, rows, deletions != null ? deletions.walk() : PartitionDeletions.walk(openDeletions(sources, sliceSet)))
                                            : openForward(liveTries.get(0), liveCandidates.get(0), sliceSet, rows, true);
                    scanForwardPartition(dk, pkPrefix, cursor, hasMemtableSource, readStaticInline, perPartitionAllowed, fwd);
                    emittedPartitionMarker = fwd.emittedPartitionMarker;
                    hasLiveStaticRow = fwd.hasLiveStaticRow;
                    staticRowLogicalBytes = fwd.staticRowLogicalBytes;
                    rowsInPartition = fwd.rowsInPartition;
                    truncatedByLimit = fwd.truncatedByLimit;
                }
                else
                {
                    List<PendingCell> rowCells = new ArrayList<>();
                    long[] bytesAcc = new long[1];
                    try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, RowEntry> rowIter =
                             new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(mergeTries(liveTries, resolver).intersect(sliceSet), dir, content -> content instanceof LivenessInfo)
                             {
                                 @Override
                                 protected RowEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                                 {
                                     return new RowEntry((LivenessInfo) content, tailTrie, Arrays.copyOf(bytes, byteLength));
                                 }
                             })
                    {
                        int rowsScanned = 0;
                        while (rowIter.hasNext())
                        {
                            onRow(++rowsScanned);

                            RowEntry entry = rowIter.next();
                            if (TrieBackedPartition.isStaticClusteringPath(entry.clusteringBytes, 0, entry.clusteringBytes.length))
                                continue;

                            byte[] rowFullPrefix = singlePartition
                                                   ? entry.clusteringBytes
                                                   : TrieReadMergeResolver.concat(pkPrefix, entry.clusteringBytes);

                            LivenessInfo emittedLiveness = evaluateLiveness(entry.liveness, rowFullPrefix);
                            rowCells.clear();
                            bytesAcc[0] = 0L;
                            collectRowCells(entry.tailTrie, rowFullPrefix, false, !emittedLiveness.isEmpty(), hasMemtableSource, rowCells, bytesAcc);

                            if (emittedLiveness.isEmpty() && rowCells.isEmpty())
                                continue;

                            if (!limitTracker.admitsRow(dk, rowsInPartition, perPartitionAllowed))
                                break;

                            if (deferStaticForReverse)
                            {
                                // Descending order: cells high-to-low, then row liveness (prefix of cells).
                                sink.startRow(emittedLiveness);
                                emitPendingCells(rowFullPrefix, rowCells, true);
                                sink.put(null, rowFullPrefix, rowFullPrefix.length, emittedLiveness, false);
                                emittedPartitionMarker = true;
                            }
                            else
                            {
                                if (!emittedPartitionMarker)
                                {
                                    sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
                                    emittedPartitionMarker = true;
                                }
                                sink.put(null, rowFullPrefix, rowFullPrefix.length, emittedLiveness, false);
                                emitPendingCells(rowFullPrefix, rowCells, false);
                            }

                            if (countRow(dk, entry.clusteringBytes, entry.clusteringBytes.length, emittedLiveness.dataSize() + bytesAcc[0], ++rowsInPartition, perPartitionAllowed))
                            {
                                truncatedByLimit = true;
                                break;
                            }
                        }
                    }
                }
            }

            // Finish descending single-partition stream: static row (0x18 < regular clusterings), then partition marker ("").
            if (deferStaticForReverse)
            {
                if (deferredReverseStaticCells != null)
                {
                    sink.startRow(LivenessInfo.EMPTY);
                    emitPendingCells(STATIC_CLUSTERING_BYTES, deferredReverseStaticCells, true);
                    sink.put(null, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length, LivenessInfo.EMPTY, false);
                    emittedPartitionMarker = true;
                }
                if (emittedPartitionMarker)
                    sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
            }

            // Step E: Static-only partition counting rule.
            if (hasLiveStaticRow && rowsInPartition == 0 && perPartitionAllowed > 0)
                countPartitionWithoutRows(dk, staticRowLogicalBytes);

            // Step F: Record deletion summary.
            Slices delSlices = slices;
            if (truncatedByLimit && rowsInPartition > 0 && currentMeta.comparator.size() > 0)
            {
                final byte[] lastCkBytes = Arrays.copyOf(limitTracker.lastCkBuf, limitTracker.lastCkLen);
                Clustering<?> lastCk = currentMeta.comparator.clusteringFromByteComparable(
                    ByteBufferAccessor.instance,
                    v -> ByteSource.preencoded(lastCkBytes, 0, lastCkBytes.length),
                    TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                delSlices = slices.forPaging(currentMeta.comparator, lastCk, true, !clusteringFilter.isReversed());
            }
            deletionSummaryBuilder.recordPartitionDeletions(pkPrefix, delSlices, sources, deletions, requestedRows);
        }

        private static DeletionAwareTrie<Object, TrieTombstoneMarker> mergeTries(List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries,
                                                                                 TrieReadMergeResolver resolver)
        {
            return tries.size() == 1 ? tries.get(0) : DeletionAwareTrie.merge(tries, resolver);
        }

        /// Opens a forward cursor over the given slices of a trie, or if those are single rows, over the rows with the given
        /// paths. If it is the trie of `source`, this uses the cursor that is already positioned there, which gives
        /// [PackedCells] if `isPacked` is set.
        private static Cursor<Object> openForward(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                                  TrieSourceCollector.PartitionSource source,
                                                  @Nullable TrieSet slices,
                                                  @Nullable byte[][] rows,
                                                  boolean isPacked)
        {
            boolean isSource = trie == source.trie;
            if (slices != null && rows == null)
                return (isPacked && isSource ? source.packedTrie() : trie).intersect(slices).cursor(Direction.FORWARD);
            Cursor<Object> partition = !isSource ? null : isPacked ? source.openPackedForwardCursor() : source.claimForwardCursor();
            if (partition == null)
                partition = trie.cursor(Direction.FORWARD);
            return rows != null ? new BranchCursor<>(partition, rows) : partition;
        }

        private static Cursor<Object> mergeByPath(List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries,
                                                  List<TrieSourceCollector.PartitionSource> sources,
                                                  @Nullable TrieSet slices,
                                                  @Nullable byte[][] rows,
                                                  PartitionDeletions.Walk deletions)
        {
            List<Cursor<Object>> cursors = new ArrayList<>(tries.size());
            long[] maxTimestamps = new long[tries.size()];
            try
            {
                for (int i = 0; i < tries.size(); i++)
                {
                    cursors.add(openForward(tries.get(i), sources.get(i), slices, rows, false));
                    maxTimestamps[i] = sources.get(i).maxTimestamp;
                }
                return new PartitionMergeCursor(cursors, maxTimestamps, deletions);
            }
            catch (Throwable t)
            {
                Throwables.close(Throwables.close(t, cursors), deletions);
                throw t;
            }
        }

        /// Whether the column or cell at a path in a partition is fetched.
        private boolean isPathFetched(byte[] path)
        {
            return isPathSelected(path, false);
        }

        /// Whether the column or cell at a path in a partition is queried. A column is if any of its cells are.
        private boolean isPathQueried(byte[] path)
        {
            return isPathSelected(path, true);
        }

        private boolean isPathSelected(byte[] path, boolean mustBeQueried)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(path, 0, path.length);
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(path, path.length, currentMeta);
            if (rowEnd <= 0 || rowEnd >= path.length)
                return true;
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path, rowEnd, path.length, colEndScratch);
            boolean[] fetched = isStatic ? fetchedStaticIdx : fetchedRegularIdx;
            if (colIdx < 0 || colIdx >= fetched.length || !fetched[colIdx])
                return false;
            if (mustBeQueried && !(isStatic ? queriedStaticIdx : queriedRegularIdx)[colIdx])
                return false;
            ColumnMetadata col = (isStatic ? staticByIdx : regularByIdx)[colIdx];
            if (onlyWholeColumns || !col.isComplex() || colEndScratch[0] >= path.length)
                return true;
            ColumnFilter.Tester tester = columnFilter.newTester(col);
            if (tester == null)
                return true;
            CellPath cellPath = decodeCellPath(col, path, path.length);
            return tester.fetches(cellPath) && (!mustBeQueried || tester.fetchedCellIsQueried(cellPath));
        }

        /// The path of the cell at a path whose column ends where the last call to
        /// [TrieSchemaNormalizer#decodeColumnIndexAndEnd] found.
        private CellPath decodeCellPath(ColumnMetadata col, byte[] keyBytes, int keyLen)
        {
            return TrieBackedRow.cellPath(col, ByteSource.peekable(ByteSource.preencoded(keyBytes, colEndScratch[0], keyLen - colEndScratch[0])));
        }

        /// Whether the partition can be returned as it is in its sstable: that is the only source, all of the partition
        /// is requested and live, and no limit is reached in it.
        private boolean canCopyPartition(List<TrieSourceCollector.PartitionSource> sources,
                                         ClusteringIndexFilter clusteringFilter,
                                         Slices slices)
        {
            if (sources.size() != 1 || clusteringFilter.isReversed() || slices != Slices.ALL || command.isSlowedDownForTesting())
                return false;
            TrieSourceCollector.PartitionSource source = sources.get(0);
            return canCopyRows(source)
                   && sink.supportsRawPassThrough()
                   && (countsRows || limitTracker.admitsWholePartition(source.liveSummary.rowCount,
                                                                       limitTracker.limits.perPartitionRemainingFor(limitTracker.currentPartitionKey)));
        }

        /// Whether the rows of a partition can be returned as they are in its sstable. No value of a partition below
        /// `max_value_size` can be longer than that.
        private boolean canCopyRows(TrieSourceCollector.PartitionSource source)
        {
            LiveSummary summary = source.liveSummary;
            return summary != null
                   && summary.isAllLiveAt(nowInSec)
                   && summary.dataSize + summary.staticDataSize <= DatabaseDescriptor.getMaxValueSize()
                   && allFetchedQueriedAndWholeColumns
                   && !currentMeta.isCounter()
                   && source.sstable.hasOnlyColumnsOf(columnFilter.fetchedColumns(), currentMeta);
        }

        private void copyPartition(DecoratedKey dk, byte[] pkPrefix, TrieSourceCollector.PartitionSource source)
        {
            try
            {
                ByteBuffer root = TrieTableSerDe.rawPartitionRoot(source.sstableEncodingStats);
                source.sstable.copyLivePartition(source.trie, source.openedPartition, copy -> sink.copyPartition(pkPrefix, root, copy));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            if (limitTracker.trackLocalReadSize)
                limitTracker.addLocalReadSize(ObjectSizes.sizeOnHeapOf(dk.getKey()));
            hasStaticRow |= source.liveSummary.hasStaticRow;
            limitTracker.addWholePartition(dk, source.liveSummary);
        }

        /// Whether the partition has only live data from a single sstable, whose cells can be returned as they are encoded.
        private boolean canUseRawPassThrough(List<TrieSourceCollector.PartitionSource> sources, ClusteringIndexFilter clusteringFilter)
        {
            if (sources.size() != 1 || clusteringFilter.isReversed())
                return false;
            if (!sink.supportsRawPassThrough() || !onlyWholeColumns || skipsValuesOfComplexColumns || currentMeta.isCounter())
                return false;
            TrieSourceCollector.PartitionSource sole = sources.get(0);
            if (sole.sstableEncodingStats == null)
                return false;
            return sole.liveSummary != null
                   ? sole.liveSummary.isAllLiveAt(nowInSec)
                   : !sole.hasDeletionOrExpiring && (sole.deletionFlags & TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH) == 0;
        }

        /// Returns the requested rows of a partition that passes [#canUseRawPassThrough] without decoding them. If all
        /// that the rows hold is requested, each is copied whole, otherwise the payloads of the requested cells are.
        private void processPartitionRaw(DecoratedKey dk, byte[] pkPrefix, Slices slices, TrieSourceCollector.PartitionSource sole)
        {
            if (limitTracker.trackLocalReadSize)
                limitTracker.addLocalReadSize(ObjectSizes.sizeOnHeapOf(dk.getKey()));

            // The size of a row that is copied is not known, so the average of the partition stands for it, unless the
            // read has a limit that it counts towards.
            boolean copyRows = canCopyRows(sole) && (countsRows || limitTracker.bytesLimit == DataLimits.NO_LIMIT) && !limitTracker.trackLocalReadSize;
            long averageRowSize = copyRows ? sole.liveSummary.dataSize / sole.liveSummary.rowCount : 0L;

            int perPartitionAllowed = limitTracker.limits.perPartitionRemainingFor(dk);
            boolean isContinuation = limitTracker.limits.isContinuationPartition(dk);
            boolean emittedPartitionMarker = false;
            boolean hasLiveStaticRow = false;
            long staticRowLogicalBytes = 0L;
            int rowsInPartition = 0;
            byte[] prefix = singlePartition ? null : pkPrefix;

            OnDiskCursor<ByteBuffer> source = sole.claimRawForwardCursor();
            if (source == null)
                return;
            try (Cursor<ByteBuffer> cursor = slices == Slices.ALL ? source : slicedWithStatic(source, slices))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                int curRowDepth = -1;
                int curRowCkLen = 0;
                boolean curRowStreaming = false;
                ByteBuffer curRowPayload = null;
                long curRowCellBytes = 0L;
                int lastComplexColIdx = -1;
                int rowsScanned = 0;

                while (true)
                {
                    int depth = Cursor.depth(pos);
                    if (curRowDepth >= 0 && depth <= curRowDepth)
                    {
                        boolean stopRowLoop = false;
                        if (curRowStreaming)
                            stopRowLoop = countRow(dk, curRowCkLen, LIVENESS_DATA_SIZE + curRowCellBytes, ++rowsInPartition, perPartitionAllowed);
                        curRowDepth = -1;
                        curRowStreaming = false;
                        if (stopRowLoop)
                            break;
                    }

                    if (curRowDepth < 0 && path.keyPos >= 1 && (path.keyBytes[0] & 0xFF) == TrieBackedPartition.STATIC_CLUSTERING_BYTE)
                    {
                        if (fetchedStatics.isEmpty() || (perPartitionAllowed <= 0 && (!command.selectsFullPartition() || isContinuation)))
                        {
                            long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                            continue;
                        }
                        boolean emitStaticLive = !limitTracker.isGlobalLimitReached();
                        boolean emittedStaticHeader = false;
                        ByteBuffer staticRowPayload = null;
                        int staticLastComplexColIdx = -1;
                        if (queriedStatics != null)
                            queriedStatics.startRow();
                        while (!Cursor.isExhausted(pos) && path.keyPos >= 1 && (path.keyBytes[0] & 0xFF) == TrieBackedPartition.STATIC_CLUSTERING_BYTE)
                        {
                            ByteBuffer raw = BasicCursor.content(cursor, pos);
                            if (path.keyPos == 1)
                            {
                                staticRowPayload = copyRowPayload(raw);
                            }
                            else
                            {
                                if (raw != null && raw.hasRemaining() && isCellOrCells(TrieCellCodec.type(raw)))
                                {
                                    int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 1, path.keyPos, colEndScratch);
                                    if (colIdx >= 0 && colIdx < staticByIdx.length && fetchedStaticIdx[colIdx]
                                        && (queriedStaticIdx[colIdx] || !hasLiveStaticRow || !omitsUnqueriedColumns))
                                    {
                                        ColumnMetadata col = staticByIdx[colIdx];
                                        hasLiveStaticRow = true;
                                        if (!queriedStaticIdx[colIdx])
                                            dropValue(raw);
                                        staticRowLogicalBytes += rawCellLogicalBytes(raw, col, path.keyBytes, colEndScratch[0], path.keyPos);
                                        if (emitStaticLive)
                                        {
                                            if (!emittedStaticHeader)
                                            {
                                                if (!emittedPartitionMarker)
                                                {
                                                    sink.putRaw(null, pkPrefix, pkPrefix.length, TrieTableSerDe.rawPartitionRoot(sole.sstableEncodingStats), false);
                                                    emittedPartitionMarker = true;
                                                }
                                                sink.putRaw(prefix, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length, staticRowPayload, false);
                                                emittedStaticHeader = true;
                                                hasStaticRow = true;
                                            }
                                            if (colEndScratch[0] < path.keyPos && colIdx != staticLastComplexColIdx)
                                            {
                                                sink.putRaw(prefix, path.keyBytes, colEndScratch[0], RAW_COMPLEX_MARKER, false);
                                                staticLastComplexColIdx = colIdx;
                                            }
                                            sink.putRaw(prefix, path.keyBytes, path.keyPos, raw, true);
                                        }
                                    }
                                }
                            }
                            long next = hasLiveStaticRow && queriedStatics != null
                                        ? queriedStatics.advance(cursor, path, pos, raw != null, 1)
                                        : cursor.advanceMultiple(path);
                            if (Cursor.isExhausted(next))
                            {
                                pos = next;
                                break;
                            }
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                        }
                        if (hasLiveStaticRow && emitStaticLive)
                            limitTracker.addLocalReadSize(staticRowLogicalBytes);
                        if (Cursor.isExhausted(pos))
                            break;
                        continue;
                    }

                    if (perPartitionAllowed <= 0)
                        break;

                    ByteBuffer raw = BasicCursor.content(cursor, pos);
                    if (raw != null && raw.hasRemaining())
                    {
                        int tag = TrieCellCodec.type(raw);
                        if (copyRows && path.keyPos > 0 && (tag == TrieCellCodec.TYPE_LIVENESS || tag == TrieCellCodec.TYPE_EMPTY_LIVENESS))
                        {
                            onRow(++rowsScanned);
                            if (!limitTracker.admitsRow(dk, rowsInPartition, perPartitionAllowed))
                                break;
                            if (!emittedPartitionMarker)
                            {
                                sink.putRaw(null, pkPrefix, pkPrefix.length, TrieTableSerDe.rawPartitionRoot(sole.sstableEncodingStats), false);
                                emittedPartitionMarker = true;
                            }
                            sink.copyRow(prefix, path.keyBytes, path.keyPos, source);
                            limitTracker.rowCount++;
                            rowsInPartition++;
                            limitTracker.logicalLiveDataSize += averageRowSize;
                            limitTracker.setLastClustering(dk, path.keyBytes, path.keyPos);
                            if (limitTracker.limitReachedAfterRow(dk, rowsInPartition, perPartitionAllowed))
                                break;

                            long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                            continue;
                        }
                        if (curRowDepth < 0 && path.keyPos > 0 && (tag == TrieCellCodec.TYPE_LIVENESS || tag == TrieCellCodec.TYPE_EMPTY_LIVENESS))
                        {
                            onRow(++rowsScanned);

                            curRowDepth = depth;
                            curRowCkLen = path.keyPos;
                            if (queriedRegulars != null)
                                queriedRegulars.startRow();
                            if (curRowCkBuf.length < curRowCkLen)
                                curRowCkBuf = new byte[Math.max(curRowCkLen, curRowCkBuf.length * 2)];
                            System.arraycopy(path.keyBytes, 0, curRowCkBuf, 0, curRowCkLen);
                            curRowCellBytes = 0L;
                            lastComplexColIdx = -1;

                            if (tag == TrieCellCodec.TYPE_LIVENESS)
                            {
                                if (!limitTracker.admitsRow(dk, rowsInPartition, perPartitionAllowed))
                                {
                                    curRowDepth = -1;
                                    break;
                                }
                                if (!emittedPartitionMarker)
                                {
                                    sink.putRaw(null, pkPrefix, pkPrefix.length, TrieTableSerDe.rawPartitionRoot(sole.sstableEncodingStats), false);
                                    emittedPartitionMarker = true;
                                }
                                sink.putRaw(prefix, path.keyBytes, path.keyPos, raw, false);
                                curRowStreaming = true;
                            }
                            else
                            {
                                curRowStreaming = false;
                                curRowPayload = copyRowPayload(raw);
                            }
                        }
                        else if (curRowDepth >= 0 && depth > curRowDepth && isCellOrCells(tag))
                        {
                            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, curRowDepth, path.keyPos, colEndScratch);
                            if (colIdx >= 0 && colIdx < regularByIdx.length && fetchedRegularIdx[colIdx]
                                && (queriedRegularIdx[colIdx] || !curRowStreaming || !omitsUnqueriedColumns))
                            {
                                if (!curRowStreaming)
                                {
                                    if (!limitTracker.admitsRow(dk, rowsInPartition, perPartitionAllowed))
                                    {
                                        curRowDepth = -1;
                                        break;
                                    }
                                    if (!emittedPartitionMarker)
                                    {
                                        sink.putRaw(null, pkPrefix, pkPrefix.length, TrieTableSerDe.rawPartitionRoot(sole.sstableEncodingStats), false);
                                        emittedPartitionMarker = true;
                                    }
                                    sink.putRaw(prefix, curRowCkBuf, curRowCkLen, curRowPayload, false);
                                    curRowStreaming = true;
                                }
                                ColumnMetadata col = regularByIdx[colIdx];
                                if (!queriedRegularIdx[colIdx] && tag != TrieCellCodec.TYPE_PACKED_CELLS)
                                    dropValue(raw);
                                curRowCellBytes += rawCellLogicalBytes(raw, col, path.keyBytes, colEndScratch[0], path.keyPos);
                                if (colEndScratch[0] < path.keyPos && colIdx != lastComplexColIdx)
                                {
                                    sink.putRaw(prefix, path.keyBytes, colEndScratch[0], RAW_COMPLEX_MARKER, false);
                                    lastComplexColIdx = colIdx;
                                }
                                sink.putRaw(prefix, path.keyBytes, path.keyPos, raw, true);
                            }
                        }
                    }

                    long next = curRowStreaming && queriedRegulars != null
                                ? queriedRegulars.advance(cursor, path, pos, raw != null, curRowCkLen)
                                : cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }

                if (curRowDepth >= 0 && curRowStreaming)
                    countRow(dk, curRowCkLen, LIVENESS_DATA_SIZE + curRowCellBytes, ++rowsInPartition, perPartitionAllowed);
            }

            if (hasLiveStaticRow && rowsInPartition == 0 && perPartitionAllowed > 0)
                countPartitionWithoutRows(dk, staticRowLogicalBytes);
        }

        /// The live content of `source` in the given slices and the static row.
        private Cursor<ByteBuffer> slicedWithStatic(Cursor<ByteBuffer> source, Slices slices)
        {
            ByteComparable[] sliceBounds = TrieReadMergeResolver.slicesToBounds(currentMeta, slices);
            ByteComparable[] bounds = new ByteComparable[sliceBounds.length + 2];
            bounds[0] = TrieBackedPartition.STATIC_CLUSTERING_PATH;
            bounds[1] = v -> ByteSource.oneByte(TrieBackedPartition.STATIC_CLUSTERING_BYTE + 1);
            System.arraycopy(sliceBounds, 0, bounds, 2, sliceBounds.length);
            Trie<ByteBuffer> trie = dir -> source;
            return trie.intersect(TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bounds)).cursor(Direction.FORWARD);
        }

        /// Copies the payload of a row, which most rows without a liveness have in common.
        private static ByteBuffer copyRowPayload(ByteBuffer raw)
        {
            return RAW_EMPTY_LIVENESS.equals(raw) ? RAW_EMPTY_LIVENESS : ByteBufferUtil.clone(raw);
        }

        private static boolean isCellOrCells(int type)
        {
            return type == TrieCellCodec.TYPE_CELL || type == TrieCellCodec.TYPE_PACKED_CELLS;
        }

        private static void dropValue(ByteBuffer rawCell)
        {
            rawCell.limit(rawCell.position() + rawCellHeaderLength(rawCell));
        }

        /// The number of bytes before the value in the payload of a cell.
        private static int rawCellHeaderLength(ByteBuffer raw)
        {
            try
            {
                return TrieCellCodec.cellHeaderLength(raw);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private long rawCellLogicalBytes(ByteBuffer raw, ColumnMetadata col, byte[] keyBytes, int colEnd, int keyPos)
        {
            if (TrieCellCodec.type(raw) == TrieCellCodec.TYPE_PACKED_CELLS)
            {
                try
                {
                    return PackedCells.dataSize(raw);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }
            int valLen = raw.remaining() - rawCellHeaderLength(raw);
            int maxValueSize = DatabaseDescriptor.getMaxValueSize();
            if (valLen > maxValueSize)
                throw new UncheckedIOException(new IOException("Cell value size " + valLen + " exceeds max_value_size " + maxValueSize));
            long pathBytes = 0L;
            if (col.isComplex() && colEnd < keyPos)
            {
                CellPath cp = TrieBackedRow.cellPath(col, ByteSource.peekable(ByteSource.preencoded(keyBytes, colEnd, keyPos - colEnd)));
                pathBytes = cp.dataSize();
            }
            return 20L + valLen + pathBytes;
        }

        private static final class ForwardPartitionState
        {
            boolean emittedPartitionMarker;
            boolean hasLiveStaticRow;
            long staticRowLogicalBytes;
            int rowsInPartition;
            boolean truncatedByLimit;

            ForwardPartitionState(boolean emittedPartitionMarker, boolean hasLiveStaticRow, long staticRowLogicalBytes,
                                  int rowsInPartition, boolean truncatedByLimit)
            {
                this.emittedPartitionMarker = emittedPartitionMarker;
                this.hasLiveStaticRow = hasLiveStaticRow;
                this.staticRowLogicalBytes = staticRowLogicalBytes;
                this.rowsInPartition = rowsInPartition;
                this.truncatedByLimit = truncatedByLimit;
            }
        }

        private void scanForwardPartition(DecoratedKey dk,
                                          byte[] pkPrefix,
                                          Cursor<Object> partition,
                                          boolean hasMemtableSource,
                                          boolean readStaticInline,
                                          int perPartitionAllowed,
                                          ForwardPartitionState st)
        {
            byte[] prefix = singlePartition ? null : pkPrefix;
            CellFilterState cellFilter = new CellFilterState();

            try (Cursor<Object> cursor = partition)
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                int curRowDepth = -1;
                int curRowCkLen = 0;
                LivenessInfo curRowEmittedLiveness = LivenessInfo.EMPTY;
                boolean curRowStreaming = false;
                long curRowCellBytes = 0L;
                int lastComplexColIdx = -1;
                int rowsScanned = 0;

                while (true)
                {
                    int depth = Cursor.depth(pos);
                    if (curRowDepth >= 0 && depth <= curRowDepth)
                    {
                        boolean stopRowLoop = false;
                        if (curRowStreaming)
                        {
                            stopRowLoop = countRow(dk, curRowCkLen, curRowEmittedLiveness.dataSize() + curRowCellBytes, ++st.rowsInPartition, perPartitionAllowed);
                            st.truncatedByLimit |= stopRowLoop;
                        }
                        curRowDepth = -1;
                        curRowStreaming = false;
                        if (stopRowLoop)
                            break;
                    }

                    if (curRowDepth < 0 && path.keyPos >= 1 && (path.keyBytes[0] & 0xFF) == TrieBackedPartition.STATIC_CLUSTERING_BYTE)
                    {
                        if (!readStaticInline)
                        {
                            long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                            continue;
                        }

                        boolean emitStaticLive = !limitTracker.isGlobalLimitReached();
                        boolean emittedStaticHeader = false;
                        int staticLastComplexColIdx = -1;
                        cellFilter.reset();
                        if (queriedStatics != null)
                            queriedStatics.startRow();

                        while (!Cursor.isExhausted(pos) && path.keyPos >= 1 && (path.keyBytes[0] & 0xFF) == TrieBackedPartition.STATIC_CLUSTERING_BYTE)
                        {
                            Object staticContent = BasicCursor.content(cursor, pos);
                            if (path.keyPos > 1)
                            {
                                if (staticContent instanceof CellData || staticContent instanceof PackedCells)
                                {
                                    Object toEmit = evaluateContent(true, staticContent, path.keyBytes, 1, path.keyPos,
                                                                    pkPrefix, hasMemtableSource, sink.retainsLiveObjects(), st.hasLiveStaticRow, cellFilter);
                                    if (toEmit != null)
                                    {
                                        st.hasLiveStaticRow = true;
                                        st.staticRowLogicalBytes += cellFilter.lastDataSize;
                                        if (emitStaticLive)
                                        {
                                            if (!emittedStaticHeader)
                                            {
                                                if (!st.emittedPartitionMarker)
                                                {
                                                    sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
                                                    st.emittedPartitionMarker = true;
                                                }
                                                sink.put(prefix, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length, LivenessInfo.EMPTY, false);
                                                emittedStaticHeader = true;
                                                hasStaticRow = true;
                                            }
                                            if (toEmit instanceof CellData && cellFilter.lastCol.isComplex() && cellFilter.lastColIdx != staticLastComplexColIdx)
                                            {
                                                sink.put(prefix, path.keyBytes, colEndScratch[0], TrieBackedRow.COMPLEX_COLUMN_MARKER, false);
                                                staticLastComplexColIdx = cellFilter.lastColIdx;
                                            }
                                            putCellOrCells(prefix, path.keyBytes, path.keyPos, toEmit, cellFilter.lastCol);
                                        }
                                    }
                                }
                            }
                            long next = st.hasLiveStaticRow && queriedStatics != null
                                        ? queriedStatics.advance(cursor, path, pos, staticContent != null, 1)
                                        : cursor.advanceMultiple(path);
                            if (Cursor.isExhausted(next))
                            {
                                pos = next;
                                break;
                            }
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                        }
                        if (st.hasLiveStaticRow && emitStaticLive)
                            limitTracker.addLocalReadSize(st.staticRowLogicalBytes);
                        if (Cursor.isExhausted(pos))
                            break;
                        continue;
                    }

                    Object content = BasicCursor.content(cursor, pos);
                    if (curRowDepth < 0 && content instanceof LivenessInfo && path.keyPos > 0)
                    {
                        onRow(++rowsScanned);

                        if (TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                        {
                            long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                            continue;
                        }

                        curRowDepth = depth;
                        curRowCkLen = path.keyPos;
                        if (queriedRegulars != null)
                            queriedRegulars.startRow();
                        if (curRowCkBuf.length < curRowCkLen)
                            curRowCkBuf = new byte[Math.max(curRowCkLen, curRowCkBuf.length * 2)];
                        System.arraycopy(path.keyBytes, 0, curRowCkBuf, 0, curRowCkLen);
                        curRowCellBytes = 0L;
                        lastComplexColIdx = -1;
                        cellFilter.reset();

                        LivenessInfo liveness = (LivenessInfo) content;
                        curRowEmittedLiveness = LivenessInfo.EMPTY;
                        if (!liveness.isEmpty())
                        {
                            if (liveness.isLive(nowInSec))
                            {
                                curRowEmittedLiveness = liveness;
                            }
                            else
                            {
                                deletionSummaryBuilder.recordOmittedLiveness(pkPrefix, curRowCkBuf, curRowCkLen, liveness);
                            }
                        }

                        if (!curRowEmittedLiveness.isEmpty())
                        {
                            if (!limitTracker.admitsRow(dk, st.rowsInPartition, perPartitionAllowed))
                            {
                                curRowDepth = -1;
                                break;
                            }
                            if (!st.emittedPartitionMarker)
                            {
                                sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
                                st.emittedPartitionMarker = true;
                            }
                            sink.put(prefix, path.keyBytes, path.keyPos, curRowEmittedLiveness, false);
                            curRowStreaming = true;
                        }
                        else
                        {
                            curRowStreaming = false;
                        }
                    }
                    else if (curRowDepth >= 0 && depth > curRowDepth && (content instanceof CellData || content instanceof PackedCells))
                    {
                        Object toEmit = evaluateContent(false, content, path.keyBytes, curRowDepth, path.keyPos,
                                                        pkPrefix, hasMemtableSource, sink.retainsLiveObjects(), curRowStreaming, cellFilter);
                        if (toEmit != null)
                        {
                            if (!curRowStreaming)
                            {
                                if (!limitTracker.admitsRow(dk, st.rowsInPartition, perPartitionAllowed))
                                {
                                    curRowDepth = -1;
                                    break;
                                }
                                if (!st.emittedPartitionMarker)
                                {
                                    sink.put(null, pkPrefix, pkPrefix.length, TrieBackedPartition.PARTITION_MARKER, false);
                                    st.emittedPartitionMarker = true;
                                }
                                sink.put(prefix, curRowCkBuf, curRowCkLen, LivenessInfo.EMPTY, false);
                                curRowStreaming = true;
                            }
                            curRowCellBytes += cellFilter.lastDataSize;
                            if (toEmit instanceof CellData && cellFilter.lastCol.isComplex() && cellFilter.lastColIdx != lastComplexColIdx)
                            {
                                sink.put(prefix, path.keyBytes, colEndScratch[0], TrieBackedRow.COMPLEX_COLUMN_MARKER, false);
                                lastComplexColIdx = cellFilter.lastColIdx;
                            }
                            putCellOrCells(prefix, path.keyBytes, path.keyPos, toEmit, cellFilter.lastCol);
                        }
                    }

                    long next = curRowStreaming && queriedRegulars != null
                                ? queriedRegulars.advance(cursor, path, pos, content != null, curRowCkLen)
                                : cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }

                if (curRowDepth >= 0 && curRowStreaming)
                    st.truncatedByLimit |= countRow(dk, curRowCkLen, curRowEmittedLiveness.dataSize() + curRowCellBytes, ++st.rowsInPartition, perPartitionAllowed);
            }
        }

        /// Counts a row that was returned, whose clustering is the first `clusteringLength` bytes of `curRowCkBuf`. Returns whether
        /// that reaches a limit.
        private boolean countRow(DecoratedKey dk, int clusteringLength, long contentSize, int rowsInPartition, int perPartitionAllowed)
        {
            return countRow(dk, curRowCkBuf, clusteringLength, contentSize, rowsInPartition, perPartitionAllowed);
        }

        private boolean countRow(DecoratedKey dk, byte[] clustering, int clusteringLength, long contentSize, int rowsInPartition, int perPartitionAllowed)
        {
            limitTracker.countRow(dk, clustering, clusteringLength, contentSize, minRowSize);
            return limitTracker.limitReachedAfterRow(dk, rowsInPartition, perPartitionAllowed);
        }

        /// Counts a partition that has a live static row and no others, if the read selects whole partitions. Returns whether it was
        /// counted.
        boolean countPartitionWithoutRows(DecoratedKey dk, long staticRowSize)
        {
            if (!command.selectsFullPartition() || limitTracker.limits.isContinuationPartition(dk))
                return false;
            boolean isCounted = !limitTracker.isGlobalLimitReached();
            if (isCounted)
            {
                limitTracker.rowCount++;
                limitTracker.logicalLiveDataSize += staticRowSize;
                limitTracker.setLastClustering(dk, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length);
            }
            if (limitTracker.isGlobalLimitReached())
            {
                limitTracker.hasMoreData = true;
                limitTracker.stopAll = true;
            }
            return isCounted;
        }

        private LivenessInfo evaluateLiveness(LivenessInfo liveness, byte[] rowFullPrefix)
        {
            if (liveness.isEmpty())
                return LivenessInfo.EMPTY;
            if (liveness.isLive(nowInSec))
                return liveness;
            deletionSummaryBuilder.recordOmittedLiveness(EMPTY_BYTES, rowFullPrefix, rowFullPrefix.length, liveness);
            return LivenessInfo.EMPTY;
        }

        static final class CellFilterState
        {
            int activeTesterColIdx = -1;
            @Nullable
            ColumnFilter.Tester activeTester;
            int lastColIdx;
            ColumnMetadata lastCol;
            long lastPathBytes;
            /// The size of the last content of [#evaluateContent].
            long lastDataSize;

            void reset()
            {
                activeTesterColIdx = -1;
                activeTester = null;
            }
        }

        private void putCellOrCells(@Nullable byte[] prefix, byte[] path, int length, Object content, ColumnMetadata column)
        {
            if (content instanceof CellData)
                sink.put(prefix, path, length, content, true);
            else
                sink.putPackedCells(prefix, path, length, (PackedCells) content, column);
        }

        /// [#evaluateCell] for a cell, or for each of the cells of a column if they are packed.
        @Nullable
        private Object evaluateContent(boolean isStatic,
                                       Object content,
                                       byte[] keyBytes,
                                       int colStart,
                                       int keyLen,
                                       byte[] omittedPrefix,
                                       boolean hasMemtableSource,
                                       boolean mustCloneIfBorrowed,
                                       boolean isRowReturned,
                                       CellFilterState state)
        {
            if (content instanceof PackedCells)
                return evaluatePackedCells(isStatic, (PackedCells) content, keyBytes, colStart, keyLen, omittedPrefix, isRowReturned, state);
            CellData<?, ?> toEmit = evaluateCell(isStatic, (CellData<?, ?>) content, keyBytes, colStart, keyLen, omittedPrefix,
                                                 hasMemtableSource, mustCloneIfBorrowed, isRowReturned, state);
            if (toEmit != null)
                state.lastDataSize = toEmit.dataSizeWithoutPath() + state.lastPathBytes;
            return toEmit;
        }

        /// Returns the cells to emit, which are the given ones if all of them are, or null if there are none.
        @Nullable
        private PackedCells evaluatePackedCells(boolean isStatic,
                                                PackedCells cells,
                                                byte[] keyBytes,
                                                int colStart,
                                                int keyLen,
                                                byte[] omittedPrefix,
                                                boolean isRowReturned,
                                                CellFilterState state)
        {
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(keyBytes, colStart, keyLen, colEndScratch);
            ColumnMetadata[] byIdx = isStatic ? staticByIdx : regularByIdx;
            if (colIdx < 0 || colIdx >= byIdx.length || !(isStatic ? fetchedStaticIdx : fetchedRegularIdx)[colIdx])
                return null;

            ColumnMetadata col = byIdx[colIdx];
            boolean isColumnQueried = (isStatic ? queriedStaticIdx : queriedRegularIdx)[colIdx];
            // Of the other cells, those up to the first live one tell whether there is a row.
            boolean omitsUnqueried = isRowReturned && omitsUnqueriedColumns;
            if (!isColumnQueried && omitsUnqueried)
                return null;
            state.lastColIdx = colIdx;
            state.lastCol = col;
            state.lastDataSize = 0;
            ColumnFilter.Tester tester = onlyWholeColumns ? null : columnFilter.newTester(col);
            boolean hasCellDeletions = deletions != null && deletions.hasCellDeletions();

            boolean isWhole = tester == null && isColumnQueried;
            PackedCellsBuilder selected = null;
            int read = 0;
            for (PackedCells.Reader cell = cells.reader(); cell.next(); read++)
            {
                boolean isFetched = true;
                boolean isQueried = isColumnQueried;
                if (tester != null)
                {
                    CellPath cellPath = CellPath.create(cell.path());
                    isFetched = tester.fetches(cellPath);
                    isQueried = isFetched && tester.fetchedCellIsQueried(cellPath);
                }
                if (!isFetched || !isQueried && omitsUnqueried)
                {
                    if (omitsUnqueried && (!isColumnQueried || tester.isExhausted()))
                        break;
                    continue;
                }

                boolean isLive = cell.localDeletionTime == CellData.NO_DELETION_TIME || !cell.isTombstone && nowInSec < cell.localDeletionTime;
                if (hasCellDeletions || !isLive)
                {
                    boolean isListed = !isLive && deletionSummaryBuilder.countOmittedCell(cell.localDeletionTime, isQueried || listsUnqueriedDeletions);
                    if (hasCellDeletions || isListed)
                    {
                        byte[] cellPath = TrieReadMergeResolver.concat(keyBytes, keyLen, PackedCells.triePath(col, cell.pathSlice()));
                        dropCellDeletion(omittedPrefix, cellPath, cellPath.length);
                        if (isListed)
                            deletionSummaryBuilder.addOmittedCell(omittedPrefix, cellPath, cellPath.length, cell.cell());
                    }
                    if (!isLive)
                    {
                        if (isWhole)
                        {
                            isWhole = false;
                            selected = firstCells(cells, read);
                        }
                        continue;
                    }
                }
                state.lastDataSize += isQueried ? cell.dataSize() : cell.dataSize() - cell.valueLength;
                if (isWhole)
                    continue;
                if (selected == null)
                    selected = clearedCells();
                if (isQueried)
                    selected.add(cell);
                else
                    selected.add(cell.path(), cell.cell().withSkippedValue());
                omitsUnqueried = omitsUnqueriedColumns;
            }
            // the deletion of the column is recorded with the others of the partition
            if (isWhole)
                return read > 0 ? cells.withoutDeletion() : null;
            return selected == null || selected.isEmpty() ? null : PackedCells.of(selected);
        }

        private PackedCellsBuilder clearedCells()
        {
            if (selectedCells == null)
                selectedCells = new PackedCellsBuilder();
            selectedCells.clear();
            return selectedCells;
        }

        private PackedCellsBuilder firstCells(PackedCells cells, int count)
        {
            PackedCellsBuilder first = clearedCells();
            PackedCells.Reader cell = cells.reader();
            for (int i = 0; i < count && cell.next(); i++)
                first.add(cell);
            return first;
        }

        /// Unified cell filter, liveness check, cloning, and omitted-entry recording used by all read paths.
        /// Returns the cell to emit if fetched and live, or `null` otherwise (recording any omitted tombstone/expired cell).
        /// `isRowReturned` tells whether something of the row was emitted already.
        @Nullable
        private CellData<?, ?> evaluateCell(boolean isStatic,
                                            CellData<?, ?> cell,
                                            byte[] keyBytes,
                                            int colStart,
                                            int keyLen,
                                            byte[] omittedPrefix,
                                            boolean hasMemtableSource,
                                            boolean mustCloneIfBorrowed,
                                            boolean isRowReturned,
                                            CellFilterState state)
        {
            ColumnMetadata[] byIdx = isStatic ? staticByIdx : regularByIdx;
            boolean[] fetched = isStatic ? fetchedStaticIdx : fetchedRegularIdx;
            boolean[] queried = isStatic ? queriedStaticIdx : queriedRegularIdx;

            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(keyBytes, colStart, keyLen, colEndScratch);
            if (colIdx < 0 || colIdx >= byIdx.length || !fetched[colIdx])
                return null;

            ColumnMetadata col = byIdx[colIdx];
            boolean cellFetched = true;
            boolean cellQueried = queried[colIdx];
            CellPath decodedCellPath = null;
            if (col.isComplex() && colEndScratch[0] < keyLen)
            {
                if (colIdx != state.activeTesterColIdx)
                {
                    state.activeTesterColIdx = colIdx;
                    state.activeTester = columnFilter.newTester(col);
                }
                decodedCellPath = decodeCellPath(col, keyBytes, keyLen);
                if (state.activeTester != null)
                {
                    cellFetched = state.activeTester.fetches(decodedCellPath);
                    cellQueried = cellFetched && state.activeTester.fetchedCellIsQueried(decodedCellPath);
                }
            }
            if (!cellFetched || (!cellQueried && isRowReturned && omitsUnqueriedColumns))
                return null;

            dropCellDeletion(omittedPrefix, keyBytes, keyLen);

            if (cell.isLive(nowInSec))
            {
                boolean cloneCell = mustCloneIfBorrowed && (hasMemtableSource || cell.buffer().isDirect());
                CellData<?, ?> toEmit = cellQueried
                                       ? (cloneCell ? cell.clone(HeapCloner.instance) : cell)
                                       : (cloneCell ? cell.withSkippedValue().clone(HeapCloner.instance) : cell.withSkippedValue());
                state.lastColIdx = colIdx;
                state.lastCol = col;
                state.lastPathBytes = decodedCellPath != null ? decodedCellPath.dataSize() : 0L;
                return toEmit;
            }

            if (deletionSummaryBuilder.countOmittedCell(cell.localDeletionTime(), cellQueried || listsUnqueriedDeletions))
                deletionSummaryBuilder.addOmittedCell(omittedPrefix, keyBytes, keyLen, cell);
            return null;
        }

        /// Drops the deletion of the cell with the key `prefix || key[0, length)` from those that are listed, if it is there.
        private void dropCellDeletion(byte[] prefix, byte[] key, int length)
        {
            if (deletions == null || !deletions.hasCellDeletions())
                return;
            if (prefix.length == pkPrefixLength)
            {
                deletions.dropCellDeletion(key, 0, length);
                return;
            }
            byte[] path = TrieReadMergeResolver.concat(prefix, key, length);
            deletions.dropCellDeletion(path, pkPrefixLength, path.length - pkPrefixLength);
        }

        /// Adds the cells to emit of a row. `isLive` tells whether it is returned even if there are none.
        private void collectRowCells(DeletionAwareTrie<Object, TrieTombstoneMarker> rowTailTrie,
                                     byte[] rowFullPrefix,
                                     boolean isStatic,
                                     boolean isLive,
                                     boolean hasMemtableSource,
                                     List<PendingCell> outCells,
                                     long[] bytesAcc)
        {
            CellFilterState cellFilter = new CellFilterState();
            QueriedPaths queried = isStatic ? queriedStatics : queriedRegulars;
            if (queried != null)
                queried.startRow();
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = rowTailTrie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    if (content instanceof CellData && path.keyPos > 0)
                    {
                        bytesAcc[0] += collectCell(isStatic, (CellData<?, ?>) content, path.keyBytes, 0, path.keyPos, rowFullPrefix,
                                                   hasMemtableSource, isLive || !outCells.isEmpty(), cellFilter, outCells);
                    }
                    long next = queried != null && (isLive || !outCells.isEmpty())
                                ? queried.advance(cursor, path, pos, content != null, 0)
                                : cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
        }

        /// Adds a cell whose path in the row is `key[rowLength, keyLength)` to those to emit, if it is live and fetched. Returns the
        /// size that it counts for.
        long collectCell(boolean isStatic,
                         CellData<?, ?> cell,
                         byte[] key,
                         int rowLength,
                         int keyLength,
                         byte[] omittedPrefix,
                         boolean hasMemtableSource,
                         boolean isRowReturned,
                         CellFilterState cellFilter,
                         List<PendingCell> outCells)
        {
            CellData<?, ?> toEmit = evaluateCell(isStatic, cell, key, rowLength, keyLength, omittedPrefix, hasMemtableSource, true, isRowReturned, cellFilter);
            if (toEmit == null)
                return 0;
            byte[] complexPath = cellFilter.lastCol.isComplex() ? Arrays.copyOfRange(key, rowLength, colEndScratch[0]) : null;
            outCells.add(new PendingCell(Arrays.copyOfRange(key, rowLength, keyLength), toEmit, complexPath));
            return toEmit.dataSizeWithoutPath() + cellFilter.lastPathBytes;
        }

        /// Adds what is deleted or expired in the given slices of a partition to the summary, without returning what is live. `rows`
        /// has the paths of the rows if the slices are single rows, or is null.
        void recordDeletions(DecoratedKey dk, byte[] pkPrefix, Slices slices, @Nullable byte[][] rows, List<TrieSourceCollector.PartitionSource> sources)
        {
            limitTracker.currentPartitionKey = dk;
            pkPrefixLength = pkPrefix.length;
            try
            {
                if (deletionSummaryBuilder.admitsListOfDeletions(sources))
                {
                    deletions = PartitionDeletions.of(openDeletions(sources, null));
                    // The cells found below can replace some of them.
                    deletions.readAll();
                }
                if (!fetchedStatics.isEmpty())
                    recordDeletedContent(pkPrefix, true, Slices.ALL, new byte[][]{ STATIC_CLUSTERING_BYTES }, sources);
                recordDeletedContent(pkPrefix, false, slices, rows, sources);
                deletionSummaryBuilder.recordPartitionDeletions(pkPrefix, slices, sources, deletions, null);
            }
            finally
            {
                closeDeletions();
            }
        }

        private void recordDeletedContent(byte[] pkPrefix, boolean isStatic, Slices slices, @Nullable byte[][] rows, List<TrieSourceCollector.PartitionSource> sources)
        {
            CellFilterState cellFilter = new CellFilterState();
            try (Cursor<Object> cursor = openLiveContent(sources, slices, rows))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                int rowLength = 0;
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    boolean isSkipped = !isStatic && content instanceof LivenessInfo && TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos);
                    if (!isSkipped && content instanceof LivenessInfo && path.keyPos > 0)
                    {
                        rowLength = path.keyPos;
                        cellFilter.reset();
                        LivenessInfo liveness = (LivenessInfo) content;
                        if (!liveness.isEmpty() && !liveness.isLive(nowInSec))
                            deletionSummaryBuilder.recordOmittedLiveness(pkPrefix, path.keyBytes, path.keyPos, liveness);
                    }
                    else if (rowLength > 0 && content instanceof CellData)
                    {
                        evaluateCell(isStatic, (CellData<?, ?>) content, path.keyBytes, rowLength, path.keyPos, pkPrefix, false, false, false, cellFilter);
                    }
                    long next = isSkipped ? cursor.skipTo(Cursor.positionForSkippingBranch(pos)) : cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }
            }
        }

        /// Opens a forward cursor over what is live or expired in the given slices of a partition, or if `rows` is not null, in the
        /// rows with these paths, which the slices are.
        Cursor<Object> openLiveContent(List<TrieSourceCollector.PartitionSource> sources, Slices slices, @Nullable byte[][] rows)
        {
            TrieSet sliceSet = slices == Slices.ALL ? null : TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                            TrieReadMergeResolver.slicesToBounds(currentMeta, slices));
            if (sources.size() == 1)
                return openForward(sources.get(0).trie, sources.get(0), sliceSet, rows, false);
            List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>(sources.size());
            for (int i = 0; i < sources.size(); i++)
                tries.add(sources.get(i).trie);
            return mergeByPath(tries, sources, sliceSet, rows, PartitionDeletions.walk(openDeletions(sources, sliceSet)));
        }

        void emitPendingCells(byte[] rowFullPrefix, List<PendingCell> cells, boolean reverseOrder)
        {
            if (reverseOrder)
            {
                byte[] activeComplex = null;
                for (int i = cells.size() - 1; i >= 0; i--)
                {
                    PendingCell pc = cells.get(i);
                    if (activeComplex != null && !Arrays.equals(activeComplex, pc.complexColPath))
                    {
                        sink.put(rowFullPrefix, activeComplex, activeComplex.length, TrieBackedRow.COMPLEX_COLUMN_MARKER, false);
                        activeComplex = null;
                    }
                    if (pc.complexColPath != null)
                        activeComplex = pc.complexColPath;
                    sink.put(rowFullPrefix, pc.relPath, pc.relPath.length, pc.cell, true);
                }
                if (activeComplex != null)
                {
                    sink.put(rowFullPrefix, activeComplex, activeComplex.length, TrieBackedRow.COMPLEX_COLUMN_MARKER, false);
                }
                return;
            }

            byte[] lastComplex = null;
            for (int i = 0; i < cells.size(); i++)
            {
                PendingCell pc = cells.get(i);
                if (pc.complexColPath != null && !Arrays.equals(lastComplex, pc.complexColPath))
                {
                    sink.put(rowFullPrefix, pc.complexColPath, pc.complexColPath.length, TrieBackedRow.COMPLEX_COLUMN_MARKER, false);
                    lastComplex = pc.complexColPath;
                }
                sink.put(rowFullPrefix, pc.relPath, pc.relPath.length, pc.cell, true);
            }
        }

        TrieReadResponse buildResponse()
        {
            if (digestOnly)
            {
                limitTracker.recordMetricsAndWarnings();
                TrieReadResponse.DeletionSummary summary = deletionSummaryBuilder.build();
                HashValue128 digest = sink.finishDigest(TrieReadMergeResolver.tableSchemaVersion(currentMeta),
                                                        limitTracker.hasMoreData,
                                                        limitTracker.rowCount,
                                                        summary);
                return new TrieReadResponse.TrieDigestResponse(summary.mode, limitTracker.hasMoreData, digest);
            }
            return buildDataResponse(null);
        }

        TrieReadResponse.TrieDataResponse buildDataResponse(@Nullable float[] rowScores)
        {
            limitTracker.recordMetricsAndWarnings();
            TrieLiveSink.FinishedTrie finished = sink.finishData();
            try
            {
                TrieReadResponse.DeletionSummary summary = deletionSummaryBuilder.build();
                int flags = 0;
                if (singlePartition)
                    flags |= TrieReadResponse.FLAG_SINGLE_PARTITION;
                if (command.isReversed())
                    flags |= TrieReadResponse.FLAG_REVERSED;
                if (limitTracker.hasMoreData)
                    flags |= TrieReadResponse.FLAG_HAS_MORE_DATA;
                if (summary.mode == TrieSummaryMode.EXACT)
                    flags |= TrieReadResponse.FLAG_SUMMARY_IS_EXACT;
                if (rowScores != null)
                    flags |= TrieReadResponse.FLAG_HAS_ROW_SCORES;
                if (hasStaticRow)
                    flags |= TrieReadResponse.FLAG_HAS_STATIC_ROW;

                TrieReadResponse.TrieDataResponse.Builder builder = TrieReadResponse.TrieDataResponse.builder();
                if (isSchemaMatched)
                    flags |= TrieReadResponse.FLAG_SCHEMA_MATCHED;
                else
                    describeColumns(builder);
                return builder.flags(flags)
                              .tableSchemaVersion(TrieReadMergeResolver.tableSchemaVersion(currentMeta))
                              .generations(viewGen, truncGen)
                              .rowCount(limitTracker.rowCount)
                              .logicalLiveDataSize(limitTracker.logicalLiveDataSize)
                              .singlePartitionKey(singlePartition && singlePartitionKey != null ? singlePartitionKey.getKey() : null)
                              .lastRow(!singlePartition && limitTracker.rowCount > 0 && limitTracker.lastPartitionKey != null ? limitTracker.lastPartitionKey.getKey() : null,
                                       limitTracker.lastClusteringPath())
                              .truncatedPartitions(limitTracker.truncatedPartitions)
                              .liveEncodingStats(finished.encodingStats)
                              .liveTrie(finished.buffer, finished.rootPos)
                              .deletionSummary(summary)
                              .rowScores(rowScores)
                              .metadata(currentMeta)
                              .build();
            }
            catch (Throwable t)
            {
                finished.buffer.release();
                throw t;
            }
        }

        private void describeColumns(TrieReadResponse.TrieDataResponse.Builder builder)
        {
            int[] staticIndexes = indexesOf(fetchedStaticIdx);
            int[] regularIndexes = indexesOf(fetchedRegularIdx);
            builder.staticColumns(namesOf(staticByIdx, staticIndexes), staticIndexes)
                   .regularColumns(namesOf(regularByIdx, regularIndexes), regularIndexes);
        }

        private static int[] indexesOf(boolean[] fetched)
        {
            int count = 0;
            int[] indexes = new int[fetched.length];
            for (int i = 0; i < fetched.length; i++)
            {
                if (fetched[i])
                    indexes[count++] = i;
            }
            return Arrays.copyOf(indexes, count);
        }

        private static ByteBuffer[] namesOf(ColumnMetadata[] columns, int[] indexes)
        {
            ByteBuffer[] names = new ByteBuffer[indexes.length];
            for (int i = 0; i < indexes.length; i++)
                names[i] = columns[indexes[i]].name.bytes;
            return names;
        }
    }

    /// Opens a cursor over the deletions in the given slices, or all if they are null, for each source that has some.
    static List<RangeCursor<TrieTombstoneMarker>> openDeletions(List<TrieSourceCollector.PartitionSource> sources, @Nullable TrieSet slices)
    {
        List<RangeCursor<TrieTombstoneMarker>> cursors = new ArrayList<>(sources.size());
        try
        {
            for (int i = 0; i < sources.size(); i++)
            {
                RangeCursor<TrieTombstoneMarker> cursor = sources.get(i).openDeletions(slices);
                if (cursor != null)
                    cursors.add(cursor);
            }
        }
        catch (Throwable t)
        {
            Throwables.close(t, cursors);
            throw t;
        }
        return cursors;
    }

    private static boolean coversAtLeast(@Nullable TrieTombstoneMarker state, long sourceMaxTs)
    {
        if (state == null)
            return false;
        TrieTombstoneMarker.Covering cov = state.rightDeletion();
        if (cov == null)
            return false;
        return cov.markedForDeleteAt() >= sourceMaxTs;
    }

    @Nullable
    private static RangeTrie<TrieTombstoneMarker> collectNewerDeletionBranches(List<TrieSourceCollector.PartitionSource> allSources,
                                                                               TrieSourceCollector.PartitionSource target,
                                                                               long targetMaxTs)
    {
        List<RangeTrie<TrieTombstoneMarker>> newer = null;
        for (int i = 0; i < allSources.size(); i++)
        {
            TrieSourceCollector.PartitionSource other = allSources.get(i);
            if (other == target)
                continue;
            if (!other.hasDeletionOrExpiring || other.maxDeletionOrExpiringTs < targetMaxTs)
                continue;
            if (!other.trie.hasDeletionBranchAtRoot())
                continue;
            RangeTrie<TrieTombstoneMarker> del = other.trie.deletionBranchAtRoot();
            if (del != null)
            {
                if (newer == null)
                    newer = new ArrayList<>(allSources.size());
                newer.add(del);
            }
        }
        if (newer == null || newer.isEmpty())
            return null;
        return newer.size() == 1
               ? newer.get(0)
               : RangeTrie.merge(newer, TrieTombstoneMarker::merge);
    }
}
