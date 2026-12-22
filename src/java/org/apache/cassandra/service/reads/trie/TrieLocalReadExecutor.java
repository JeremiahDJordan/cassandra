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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.UUID;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.LocalReadSizeTooLargeException;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.memory.HeapCloner;

/// Replica-local trie read execution engine for [SinglePartitionReadCommand] and [PartitionRangeReadCommand].
///
/// Reads directly from [TrieMemtable] and [TrieTableReader] tries without materializing intermediate `Row` /
/// `BTreeRow` objects, skips older sources shadowed by newer covering deletions via `maxTimestamp`, enforces
/// [DataLimits] (row, per-partition, paging continuation, and logical live byte limits), and produces a
/// [TrieReadResponse] whose [TrieReadResponse.DeletionSummary] stays within hard entry and byte budgets by
/// switching losslessly from `EXACT` to `SUMMARIZED`.
public final class TrieLocalReadExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(TrieLocalReadExecutor.class);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] STATIC_CLUSTERING_BYTES = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };
    private static final byte[] MAX_SUFFIX_BYTE = new byte[]{ (byte) 0xFF };
    private static final int ESTIMATED_MARKER_WIRE_BYTES = 32;

    private TrieLocalReadExecutor()
    {
    }

    /// Executes `command`, answering a digest query with a [TrieReadResponse.TrieDigestResponse] whose digest is
    /// computed as the live entries are read, without serializing them. Returned data responses own a pooled off-heap
    /// [RefCountedTrieBuffer] and must be released by the caller.
    public static TrieReadResponse execute(ReadCommand command,
                                           ColumnFamilyStore cfs,
                                           ReadExecutionController controller)
    {
        return execute(command, cfs, controller, command.isDigestQuery());
    }

    /// Test convenience returning an unpooled heap-backed data response that requires no release.
    public static TrieReadResponse.TrieDataResponse executeData(ReadCommand command,
                                                                ColumnFamilyStore cfs,
                                                                ReadExecutionController controller)
    {
        TrieReadResponse.TrieDataResponse pooled = (TrieReadResponse.TrieDataResponse) execute(command, cfs, controller, false);
        try
        {
            byte[] copy = pooled.liveTrieBytesCopy();
            return TrieReadResponse.TrieDataResponse.builder()
                                                    .flags(pooled.flags)
                                                    .tableSchemaVersion(pooled.tableSchemaVersion)
                                                    .generations(pooled.viewGeneration, pooled.truncateGeneration)
                                                    .rowCount(pooled.rowCount)
                                                    .logicalLiveDataSize(pooled.logicalLiveDataSize)
                                                    .singlePartitionKey(pooled.singlePartitionKey)
                                                    .lastRow(pooled.lastPartitionKey, pooled.lastClusteringPath)
                                                    .truncatedPartitions(pooled.truncatedPartitions)
                                                    .liveEncodingStats(pooled.liveEncodingStats)
                                                    .staticColumns(pooled.staticColumnNames, pooled.staticColumnIndexes)
                                                    .regularColumns(pooled.regularColumnNames, pooled.regularColumnIndexes)
                                                    .liveTrie(copy, pooled.liveTrieRootPos)
                                                    .deletionSummary(pooled.deletionSummary)
                                                    .rowScores(pooled.rowScores, pooled.rowScoreTimestamps)
                                                    .build();
        }
        finally
        {
            pooled.release();
        }
    }

    private static TrieReadResponse execute(ReadCommand command,
                                            ColumnFamilyStore cfs,
                                            ReadExecutionController controller,
                                            boolean digestOnly)
    {
        assert controller != null;
        if (command.indexQueryPlan() instanceof StorageAttachedIndexQueryPlan)
        {
            TrieReadResponse.TrieDataResponse rsp = TrieSaiReadExecutor.executeData(command, cfs, controller);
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
            return executeSinglePartition((SinglePartitionReadCommand) command, cfs, controller, digestOnly);
        if (command instanceof PartitionRangeReadCommand)
            return executeRange((PartitionRangeReadCommand) command, cfs, controller, digestOnly);
        throw new UnsupportedOperationException("Unsupported read command for trie read path: " + command.getClass().getName());
    }

    private static TrieReadResponse executeSinglePartition(SinglePartitionReadCommand command,
                                                           ColumnFamilyStore cfs,
                                                           ReadExecutionController controller,
                                                           boolean digestOnly)
    {
        DecoratedKey key = command.partitionKey();
        TableMetadata currentMeta = cfs.metadata();

        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.select(SSTableSet.LIVE, key)))
        {
            long tokenBefore = TrieReadMergeResolver.computeViewToken(cfs, view, key);
            long truncGen = cfs.getTrieTruncateGeneration();
            try (ExecutionContext ctx = new ExecutionContext(command, cfs, controller, currentMeta, tokenBefore, truncGen,
                                                             true, key, view, digestOnly))
            {
                List<PartitionSource> sources = null;
                try
                {
                    sources = collectSinglePartitionSources(key, command, view, currentMeta, ctx);
                    if (!sources.isEmpty())
                        ctx.processPartition(key, EMPTY_BYTES, command.clusteringIndexFilter(), sources);
                    long tokenAfter = TrieReadMergeResolver.computeViewToken(cfs, view, key);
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
                    closeSources(sources);
                    ctx.recordLocalReadSizeMetric();
                }
            }
        }
    }

    private static TrieReadResponse executeRange(PartitionRangeReadCommand command,
                                                 ColumnFamilyStore cfs,
                                                 ReadExecutionController controller,
                                                 boolean digestOnly)
    {
        DataRange dataRange = command.dataRange();
        AbstractBounds<PartitionPosition> keyRange = dataRange.keyRange();
        TableMetadata currentMeta = cfs.metadata();

        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.selectLive(keyRange)))
        {
            long tokenBefore = TrieReadMergeResolver.computeViewToken(cfs, view, null);
            long truncGen = cfs.getTrieTruncateGeneration();
            try (ExecutionContext ctx = new ExecutionContext(command, cfs, controller, currentMeta, tokenBefore, truncGen,
                                                             false, null, view, digestOnly))
            {
                List<RangeSourceCursor> cursors = openRangeSourceCursors(command, keyRange, view, currentMeta, ctx);
                Throwable closeError = null;
                try
                {
                    PriorityQueue<RangeSourceCursor> heap = new PriorityQueue<>(
                        Math.max(1, cursors.size()),
                        Comparator.comparing(RangeSourceCursor::currentKey));

                    for (RangeSourceCursor rc : cursors)
                    {
                        if (rc.advanceToNext())
                            heap.add(rc);
                    }

                    List<RangeSourceCursor> matching = new ArrayList<>(cursors.size());
                    List<PartitionSource> sources = new ArrayList<>(cursors.size());
                    int partitionsVisited = 0;

                    while (!heap.isEmpty() && !ctx.stopAll)
                    {
                        if ((++partitionsVisited & 0xFF) == 0)
                            controller.checkForCancellation();

                        RangeSourceCursor first = heap.poll();
                        DecoratedKey dk = first.currentKey();
                        matching.clear();
                        matching.add(first);
                        while (!heap.isEmpty() && heap.peek().currentKey().equals(dk))
                            matching.add(heap.poll());

                        sources.clear();
                        for (int i = 0; i < matching.size(); i++)
                        {
                            PartitionSource ps = matching.get(i).currentPartitionSource(currentMeta);
                            if (ps != null)
                                sources.add(ps);
                        }

                        if (!sources.isEmpty())
                        {
                            ClusteringIndexFilter filter = dataRange.clusteringIndexFilter(dk);
                            byte[] pkOss50 = TrieReadMergeResolver.toOss50Bytes(dk);
                            ctx.processPartition(dk, pkOss50, filter, sources);
                        }

                        if (!ctx.stopAll)
                        {
                            for (int i = 0; i < matching.size(); i++)
                            {
                                RangeSourceCursor rc = matching.get(i);
                                if (rc.advanceToNext())
                                    heap.add(rc);
                            }
                        }
                    }
                }
                catch (Throwable t)
                {
                    closeError = t;
                    throw t;
                }
                finally
                {
                    ctx.recordLocalReadSizeMetric();
                    Throwable cursorCloseErr = null;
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
                            else if (cursorCloseErr == null)
                                cursorCloseErr = t;
                            else
                                cursorCloseErr.addSuppressed(t);
                        }
                    }
                    if (closeError == null && cursorCloseErr != null)
                    {
                        if (cursorCloseErr instanceof RuntimeException)
                            throw (RuntimeException) cursorCloseErr;
                        if (cursorCloseErr instanceof Error)
                            throw (Error) cursorCloseErr;
                        throw new RuntimeException(cursorCloseErr);
                    }
                }

                long tokenAfter = TrieReadMergeResolver.computeViewToken(cfs, view, null);
                if (tokenBefore == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                    || tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
                    || tokenBefore != tokenAfter)
                {
                    ctx.markViewTokenUnstable();
                }

                return ctx.buildResponse();
            }
        }
    }

    private static List<PartitionSource> collectSinglePartitionSources(DecoratedKey key,
                                                                       SinglePartitionReadCommand command,
                                                                       ColumnFamilyStore.ViewFragment view,
                                                                       TableMetadata currentMeta,
                                                                       ExecutionContext ctx)
    {
        List<PartitionSource> sources = new ArrayList<>();
        Slices forwardSlices = command.clusteringIndexFilter().getSlices(currentMeta);

        try
        {
            for (Memtable memtable : view.memtables)
            {
                if (memtable instanceof TrieMemtable)
                {
                    TrieMemtable tm = (TrieMemtable) memtable;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> raw = tm.partitionTrie(key);
                    if (raw == null)
                        continue;
                    PartitionSource ps = wrapTrieMemtablePartition(tm, raw, currentMeta);
                    if (ps != null)
                        sources.add(ps);
                }
                else
                {
                    UnfilteredRowIterator iter = memtable.rowIterator(key, forwardSlices, command.columnFilter(), false, SSTableReadsListener.NOOP_LISTENER);
                    LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(iter, currentMeta);
                    if (conv != null)
                    {
                        sources.add(new PartitionSource(conv.trie, null, true, Long.MAX_VALUE,
                                                        conv.hasDeletionOrExpiring, conv.maxDeletionOrExpiringTs,
                                                        conv.estimatedDeletionBranchMarkers, conv.deletionFlags));
                    }
                }
            }

            for (SSTableReader sstable : view.sstables)
            {
                if (sstable instanceof TrieTableReader)
                {
                    TrieTableReader ttr = (TrieTableReader) sstable;
                    if (!ttr.mayContain(key))
                        continue;
                    if (!sstableIntersectsCommand(ttr, forwardSlices, command))
                        continue;
                    TrieTableReader.OpenedPartition opened = ttr.openPartitionForRead(key, currentMeta, !command.isReversed());
                    if (opened == null)
                        continue;
                    sources.add(wrapTrieTablePartition(ttr, opened));
                }
                else
                {
                    if (!sstableIntersectsCommand(sstable, forwardSlices, command))
                        continue;
                    UnfilteredRowIterator iter = sstable.rowIterator(key, forwardSlices, command.columnFilter(), false, SSTableReadsListener.NOOP_LISTENER);
                    LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(iter, currentMeta);
                    if (conv != null)
                    {
                        sources.add(new PartitionSource(conv.trie, null, false, sstable.getMaxTimestamp(),
                                                        conv.hasDeletionOrExpiring, conv.maxDeletionOrExpiringTs,
                                                        conv.estimatedDeletionBranchMarkers, conv.deletionFlags));
                    }
                }
            }
            return sources;
        }
        catch (Throwable t)
        {
            closeSources(sources);
            throw t;
        }
    }

    private static boolean sstableIntersectsCommand(SSTableReader sstable, Slices slices, ReadCommand command)
    {
        if (sstable.getSSTableMetadata().hasPartitionLevelDeletions)
            return true;
        if (!command.columnFilter().fetchedColumns().statics.isEmpty() && !sstable.header.columns().statics.isEmpty())
            return true;
        return slices.intersects(sstable.getSSTableMetadata().coveredClustering);
    }

    @Nullable
    private static PartitionSource wrapTrieMemtablePartition(TrieMemtable tm,
                                                             DeletionAwareTrie<Object, TrieTombstoneMarker> rawTail,
                                                             TableMetadata currentMeta)
    {
        Object rootObj = rawTail.get(ByteComparable.EMPTY);
        TrieMemtable.PartitionData pd = rootObj instanceof TrieMemtable.PartitionData ? (TrieMemtable.PartitionData) rootObj : null;

        TableMetadata memMeta = tm.actualMetadata();
        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = rawTail;
        if (!memMeta.regularAndStaticColumns().equals(currentMeta.regularAndStaticColumns())
            || TrieSchemaNormalizer.mayHoldDroppedData(currentMeta, memMeta.regularAndStaticColumns(), tm.getMinTimestamp()))
        {
            int[] staticIdx = TrieSchemaNormalizer.staticColumnIndexesFor(memMeta, memMeta.regularAndStaticColumns().statics);
            int[] regularIdx = TrieSchemaNormalizer.regularColumnIndexesFor(memMeta, memMeta.regularAndStaticColumns().regulars);
            normalized = TrieSchemaNormalizer.normalizePartition(rawTail,
                                                                 memMeta.regularAndStaticColumns(),
                                                                 staticIdx,
                                                                 regularIdx,
                                                                 tm.getMinTimestamp(),
                                                                 currentMeta);
        }

        boolean hasDel = pd != null ? pd.hasMaxDeletionOrExpiringTimestamp() : tm.hasDeletionOrExpiringTimestamp();
        long maxDelTs = pd != null ? pd.maxDeletionOrExpiringTimestamp() : tm.maxDeletionOrExpiringTimestamp();
        int estMarkers = pd != null ? pd.totalDeletionBranchMarkers() : Integer.MAX_VALUE;
        int flags = pd != null ? pd.deletionFlags()
                               : (TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                                  | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                                  | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION);

        return new PartitionSource(normalized, pd, true, Long.MAX_VALUE, hasDel, maxDelTs, estMarkers, flags);
    }

    private static PartitionSource wrapTrieTablePartition(TrieTableReader ttr,
                                                          TrieTableReader.OpenedPartition opened)
    {
        return wrapTrieTablePartition(ttr, opened.trie, opened.rootContent, opened);
    }

    private static PartitionSource wrapTrieTablePartition(TrieTableReader ttr,
                                                          DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedTail)
    {
        return wrapTrieTablePartition(ttr, normalizedTail, normalizedTail.get(ByteComparable.EMPTY), null);
    }

    private static PartitionSource wrapTrieTablePartition(TrieTableReader ttr,
                                                          DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedTail,
                                                          @Nullable Object rootObj,
                                                          @Nullable TrieTableReader.OpenedPartition opened)
    {
        TrieTablePartitionData tpd = rootObj instanceof TrieTablePartitionData ? (TrieTablePartitionData) rootObj : null;

        boolean hasDel = tpd != null ? tpd.hasMaxDeletionOrExpiringTimestamp() : ttr.hasMaxDeletionOrExpiringTimestamp();
        long maxDelTs = tpd != null ? tpd.maxDeletionOrExpiringTimestamp : ttr.maxDeletionOrExpiringTimestamp();
        int estMarkers = tpd != null ? tpd.totalDeletionBranchMarkers : Integer.MAX_VALUE;
        int flags = tpd != null
                    ? tpd.flags
                    : (hasDel
                       ? (TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH
                          | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING
                          | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS
                          | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION)
                       : 0);

        PartitionSource ps = new PartitionSource(normalizedTail, null, false, ttr.getMaxTimestamp(), hasDel, maxDelTs, estMarkers, flags);
        ps.openedPartition = opened;
        return ps;
    }

    private static void closeSources(@Nullable List<PartitionSource> sources)
    {
        if (sources == null)
            return;
        for (int i = 0; i < sources.size(); i++)
            sources.get(i).close();
    }

    private static List<RangeSourceCursor> openRangeSourceCursors(PartitionRangeReadCommand command,
                                                                  AbstractBounds<PartitionPosition> keyRange,
                                                                  ColumnFamilyStore.ViewFragment view,
                                                                  TableMetadata currentMeta,
                                                                  ExecutionContext ctx)
    {
        List<RangeSourceCursor> cursors = new ArrayList<>();
        boolean isPaging = command.dataRange().isPaging();
        Slices requestedSlices = (isPaging || command.dataRange().isReversed())
                                 ? Slices.ALL
                                 : command.dataRange().clusteringIndexFilter(command.metadata().partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER)).getSlices(currentMeta);
        DataRange forwardRange = command.isReversed()
                                 ? new DataRange(keyRange, new ClusteringIndexSliceFilter(
                                     isPaging
                                     ? Slices.ALL
                                     : command.dataRange().clusteringIndexFilter(command.metadata().partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER)).getSlices(currentMeta),
                                     false))
                                 : command.dataRange();

        try
        {
            for (Memtable memtable : view.memtables)
            {
                if (memtable instanceof TrieMemtable)
                {
                    TrieMemtable tm = (TrieMemtable) memtable;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> sub = tm.mergedSubtrie(keyRange);
                    cursors.add(new TrieMemtableRangeCursor(tm, sub, currentMeta));
                }
                else
                {
                    UnfilteredPartitionIterator it = memtable.partitionIterator(command.columnFilter(), forwardRange, SSTableReadsListener.NOOP_LISTENER);
                    cursors.add(new LegacyRangeCursor(it, true, Long.MAX_VALUE, currentMeta));
                }
            }

            for (SSTableReader sstable : view.sstables)
            {
                if (sstable instanceof TrieTableReader)
                {
                    TrieTableReader ttr = (TrieTableReader) sstable;
                    if (!sstableIntersectsCommand(ttr, requestedSlices, command))
                        continue;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> sub = !command.isReversed()
                                                                         ? ttr.subtrieForKeyRangeForStreamingRead(keyRange, currentMeta)
                                                                         : ttr.subtrieForKeyRange(keyRange);
                    if (sub == null)
                        continue;
                    cursors.add(new TrieTableRangeCursor(ttr, sub, currentMeta));
                }
                else
                {
                    if (!sstableIntersectsCommand(sstable, requestedSlices, command))
                        continue;
                    UnfilteredPartitionIterator it = sstable.partitionIterator(command.columnFilter(), forwardRange, SSTableReadsListener.NOOP_LISTENER);
                    cursors.add(new LegacyRangeCursor(it, false, sstable.getMaxTimestamp(), currentMeta));
                }
            }
            return cursors;
        }
        catch (Throwable t)
        {
            for (RangeSourceCursor rc : cursors)
            {
                try
                {
                    rc.close();
                }
                catch (Throwable suppressed)
                {
                    t.addSuppressed(suppressed);
                }
            }
            throw t;
        }
    }

    private static final class PartitionSource
    {
        final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        final TrieMemtable.PartitionData memtablePartitionData;
        final boolean fromMemtable;
        final long maxTimestamp;
        final boolean hasDeletionOrExpiring;
        final long maxDeletionOrExpiringTs;
        final int estimatedDeletionBranchMarkers;
        final int deletionFlags;
        // The Memtable or SSTableId the data comes from, when known; used to validate SAI index entries.
        @Nullable
        Object sourceId;
        // Optional open SSTable partition handle carrying a positioned cursor whose active buffer can be reused once.
        @Nullable
        TrieTableReader.OpenedPartition openedPartition;

        PartitionSource(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable TrieMemtable.PartitionData memtablePartitionData,
                        boolean fromMemtable,
                        long maxTimestamp,
                        boolean hasDeletionOrExpiring,
                        long maxDeletionOrExpiringTs,
                        int estimatedDeletionBranchMarkers,
                        int deletionFlags)
        {
            this.trie = trie;
            this.memtablePartitionData = memtablePartitionData;
            this.fromMemtable = fromMemtable;
            this.maxTimestamp = maxTimestamp;
            this.hasDeletionOrExpiring = hasDeletionOrExpiring;
            this.maxDeletionOrExpiringTs = maxDeletionOrExpiringTs;
            this.estimatedDeletionBranchMarkers = estimatedDeletionBranchMarkers;
            this.deletionFlags = deletionFlags;
        }

        boolean currentHasDeletionOrExpiring()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.hasMaxDeletionOrExpiringTimestamp();
            return hasDeletionOrExpiring;
        }

        long currentMaxDeletionOrExpiringTs()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.maxDeletionOrExpiringTimestamp();
            return maxDeletionOrExpiringTs;
        }

        int currentDeletionFlags()
        {
            if (memtablePartitionData != null)
                return memtablePartitionData.deletionFlags();
            return deletionFlags;
        }

        @Nullable
        DeletionAwareCursor<Object, TrieTombstoneMarker> claimForwardCursor()
        {
            TrieTableReader.OpenedPartition op = this.openedPartition;
            if (op == null)
                return null;
            this.openedPartition = null;
            return op.claimForwardCursor();
        }

        void close()
        {
            TrieTableReader.OpenedPartition op = this.openedPartition;
            if (op != null)
            {
                this.openedPartition = null;
                op.close();
            }
        }
    }

    private interface RangeSourceCursor extends AutoCloseable
    {
        boolean advanceToNext();

        DecoratedKey currentKey();

        @Nullable
        PartitionSource currentPartitionSource(TableMetadata targetMeta);

        @Override
        void close();
    }

    private static final class TriePartitionEntry
    {
        final DecoratedKey key;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie;

        TriePartitionEntry(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie)
        {
            this.key = key;
            this.tailTrie = tailTrie;
        }
    }

    private static final class TrieMemtableRangeCursor implements RangeSourceCursor
    {
        private final TrieMemtable memtable;
        private final TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TriePartitionEntry> iterator;
        private TriePartitionEntry current;

        TrieMemtableRangeCursor(TrieMemtable memtable,
                                DeletionAwareTrie<Object, TrieTombstoneMarker> subTrie,
                                TableMetadata currentMeta)
        {
            this.memtable = memtable;
            this.iterator = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(subTrie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
            {
                @Override
                protected TriePartitionEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                {
                    DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(bytes, byteLength)),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        currentMeta.partitioner);
                    return new TriePartitionEntry(dk, tailTrie);
                }
            };
        }

        @Override
        public boolean advanceToNext()
        {
            if (!iterator.hasNext())
            {
                current = null;
                return false;
            }
            current = iterator.next();
            return true;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return current.key;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            return wrapTrieMemtablePartition(memtable, current.tailTrie, targetMeta);
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static final class TrieTableRangeCursor implements RangeSourceCursor
    {
        private final TrieTableReader reader;
        private final TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TriePartitionEntry> iterator;
        private TriePartitionEntry current;

        TrieTableRangeCursor(TrieTableReader reader,
                             DeletionAwareTrie<Object, TrieTombstoneMarker> subTrie,
                             TableMetadata currentMeta)
        {
            this.reader = reader;
            this.iterator = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(subTrie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
            {
                @Override
                protected TriePartitionEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                {
                    DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(bytes, byteLength)),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        currentMeta.partitioner);
                    return new TriePartitionEntry(dk, tailTrie);
                }
            };
        }

        @Override
        public boolean advanceToNext()
        {
            if (!iterator.hasNext())
            {
                current = null;
                return false;
            }
            current = iterator.next();
            return true;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return current.key;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> norm = reader.normalizePartitionTrie(current.tailTrie, targetMeta);
            return wrapTrieTablePartition(reader, norm);
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static final class LegacyRangeCursor implements RangeSourceCursor
    {
        private final UnfilteredPartitionIterator iterator;
        private final boolean fromMemtable;
        private final long maxTimestamp;
        private final TableMetadata targetMeta;
        private DecoratedKey currentKey;
        private PartitionSource currentSource;

        LegacyRangeCursor(UnfilteredPartitionIterator iterator, boolean fromMemtable, long maxTimestamp, TableMetadata targetMeta)
        {
            this.iterator = iterator;
            this.fromMemtable = fromMemtable;
            this.maxTimestamp = maxTimestamp;
            this.targetMeta = targetMeta;
        }

        @Override
        public boolean advanceToNext()
        {
            while (iterator.hasNext())
            {
                UnfilteredRowIterator rowIter = iterator.next();
                DecoratedKey dk = rowIter.partitionKey();
                LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(rowIter, targetMeta);
                if (conv != null)
                {
                    currentKey = dk;
                    currentSource = new PartitionSource(conv.trie, null, fromMemtable, maxTimestamp,
                                                        conv.hasDeletionOrExpiring, conv.maxDeletionOrExpiringTs,
                                                        conv.estimatedDeletionBranchMarkers, conv.deletionFlags);
                    return true;
                }
            }
            currentKey = null;
            currentSource = null;
            return false;
        }

        @Override
        public DecoratedKey currentKey()
        {
            return currentKey;
        }

        @Override
        public PartitionSource currentPartitionSource(TableMetadata targetMeta)
        {
            return currentSource;
        }

        @Override
        public void close()
        {
            iterator.close();
        }
    }

    private static final class PendingCell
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

    private static final class ExecutionContext implements AutoCloseable
    {
        final ReadCommand command;
        final ColumnFamilyStore cfs;
        final ReadExecutionController controller;
        final TableMetadata currentMeta;
        long viewGen;
        final long truncGen;
        final boolean singlePartition;
        @Nullable
        final DecoratedKey singlePartitionKey;
        final long nowInSec;
        final long purgeBefore;
        final DataLimits limits;
        final int rowLimit;
        final int bytesLimit;
        final int exactMaxEntries;
        final int exactMaxBytes;

        final ColumnFilter columnFilter;
        final Columns fetchedStatics;
        final Columns fetchedRegulars;
        final ColumnMetadata[] staticByIdx;
        final boolean[] fetchedStaticIdx;
        final boolean[] queriedStaticIdx;
        final ColumnMetadata[] regularByIdx;
        final boolean[] fetchedRegularIdx;
        final boolean[] queriedRegularIdx;

        final ByteBuffer[] staticColNames;
        final int[] staticColIndexes;
        final ByteBuffer[] regularColNames;
        final int[] regularColIndexes;

        // The live entries go to exactly one of the following. A forward read streams them in key order to
        // liveDigest for a digest query, or to forwardWriter, encoded against lower bounds of the timestamps and
        // deletion times of the sources read (streamingStats); an entry below those bounds moves what was written so
        // far and the rest of the entries to liveOutTrie, which a reversed read uses from the start.
        final boolean digestOnly;
        @Nullable
        final TrieReadResponse.LiveDigestAccumulator liveDigest;
        @Nullable
        ForwardOnDiskTrieWriter<Object> forwardWriter;
        @Nullable
        PooledDirectDataOutputBuffer forwardOut;
        @Nullable
        TrieTableSerDe.ContentSerDe forwardSerDe;
        final EncodingStats streamingStats;
        @Nullable
        InMemoryTrie<Object> liveOutTrie;
        byte[] streamKeyBuf = new byte[128];
        final ReusableKeyByteComparable reusableKey = new ReusableKeyByteComparable();
        final int[] colEndScratch = new int[1];
        byte[] curRowCkBuf = new byte[128];
        final EncodingStats.Collector liveStats = new EncodingStats.Collector();
        boolean hasAnyLiveOutput;
        // Set while only the deletions of a partition are recorded (see CandidatePartition#emitDeletions).
        boolean suppressLiveOutput;

        int rowCount;
        long logicalLiveDataSize;
        long localReadSizeBytes;
        boolean hasMoreData;
        boolean stopAll;
        @Nullable
        DecoratedKey lastPartitionKey;
        byte[] lastCkBuf = new byte[128];
        int lastCkLen;
        final List<TrieReadResponse.TruncatedPartition> truncatedPartitions = new ArrayList<>();

        // Deletion summary tracking (starts EXACT, switches losslessly to SUMMARIZED on budget breach).
        boolean exactMode = true;
        int exactEntryCount;
        int exactEstimatedBytes;
        @Nullable
        InMemoryRangeTrie<TrieTombstoneMarker> exactDelTrie;
        final List<TrieReadResponse.OmittedLiveEntry> exactOmittedEntries = new ArrayList<>();
        final List<TrieReadResponse.PotentiallyDeletedSpan> summarizedSpans = new ArrayList<>();
        int summarizedSpanBytes;

        final Threshold.GuardedCounter tombstoneCounter;
        final boolean trackLocalReadSize;
        final long localReadSizeWarnBytes;
        final long localReadSizeFailBytes;
        @Nullable
        final DataStorageSpec.LongBytesBound localReadSizeFailThreshold;
        int visitedTombstones;
        @Nullable
        DecoratedKey currentPartitionKey;

        ExecutionContext(ReadCommand command,
                         ColumnFamilyStore cfs,
                         ReadExecutionController controller,
                         TableMetadata currentMeta,
                         long viewGen,
                         long truncGen,
                         boolean singlePartition,
                         @Nullable DecoratedKey singlePartitionKey,
                         ColumnFamilyStore.ViewFragment view,
                         boolean digestOnly)
        {
            this(command, cfs, controller, currentMeta, viewGen, truncGen, singlePartition, singlePartitionKey, view, digestOnly, true);
        }

        ExecutionContext(ReadCommand command,
                         ColumnFamilyStore cfs,
                         ReadExecutionController controller,
                         TableMetadata currentMeta,
                         long viewGen,
                         long truncGen,
                         boolean singlePartition,
                         @Nullable DecoratedKey singlePartitionKey,
                         ColumnFamilyStore.ViewFragment view,
                         boolean digestOnly,
                         boolean allowStreaming)
        {
            this.command = command;
            this.cfs = cfs;
            this.controller = controller;
            this.currentMeta = currentMeta;
            this.viewGen = viewGen;
            this.truncGen = truncGen;
            this.singlePartition = singlePartition;
            this.singlePartitionKey = singlePartitionKey;
            this.nowInSec = command.nowInSec();
            long gcBefore = cfs.gcBefore(nowInSec);
            long oldestUnrepaired = computeOldestUnrepaired(cfs, view);
            this.purgeBefore = cfs.onlyPurgeRepairedTombstones() ? Math.min(gcBefore, oldestUnrepaired) : gcBefore;
            this.limits = command.limits();
            this.rowLimit = limits.count();
            this.bytesLimit = limits.bytes();
            this.exactMaxEntries = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
            this.exactMaxBytes = DatabaseDescriptor.getTrieReadExactDeletionByteBudget();
            Threshold tombstoneGuardrail = !SchemaConstants.isLocalSystemKeyspace(currentMeta.keyspace)
                                           ? Guardrails.scannedTombstones
                                           : Threshold.NEVER_TRIGGERED;
            this.tombstoneCounter = tombstoneGuardrail.newCounter(() -> command.toCQLString(Redaction.REDACT), false, null);
            DataStorageSpec.LongBytesBound warnSize = DatabaseDescriptor.getLocalReadSizeWarnThreshold();
            DataStorageSpec.LongBytesBound failSize = DatabaseDescriptor.getLocalReadSizeFailThreshold();
            this.trackLocalReadSize = command.isTrackingWarnings()
                                      && !SchemaConstants.isSystemKeyspace(currentMeta.keyspace)
                                      && (warnSize != null || failSize != null);
            this.localReadSizeWarnBytes = warnSize == null ? -1L : warnSize.toBytes();
            this.localReadSizeFailBytes = failSize == null ? -1L : failSize.toBytes();
            this.localReadSizeFailThreshold = failSize;

            this.columnFilter = command.columnFilter();
            this.fetchedStatics = columnFilter.fetchedColumns().statics;
            this.fetchedRegulars = columnFilter.fetchedColumns().regulars;

            Columns allStatics = currentMeta.regularAndStaticColumns().statics;
            this.staticByIdx = new ColumnMetadata[allStatics.size()];
            this.fetchedStaticIdx = new boolean[allStatics.size()];
            this.queriedStaticIdx = new boolean[allStatics.size()];
            int sIdx = 0;
            for (ColumnMetadata col : allStatics)
            {
                staticByIdx[sIdx] = col;
                fetchedStaticIdx[sIdx] = columnFilter.fetches(col);
                queriedStaticIdx[sIdx] = columnFilter.fetchedColumnIsQueried(col);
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
                rIdx++;
            }

            // Synthetic columns such as the SAI score are fetched but have no trie column index.
            this.staticColNames = new ByteBuffer[countFetched(fetchedStaticIdx)];
            this.staticColIndexes = new int[staticColNames.length];
            int outS = 0;
            for (int i = 0; i < staticByIdx.length; i++)
            {
                if (fetchedStaticIdx[i])
                {
                    staticColNames[outS] = staticByIdx[i].name.bytes;
                    staticColIndexes[outS] = i;
                    outS++;
                }
            }

            this.regularColNames = new ByteBuffer[countFetched(fetchedRegularIdx)];
            this.regularColIndexes = new int[regularColNames.length];
            int outR = 0;
            for (int i = 0; i < regularByIdx.length; i++)
            {
                if (fetchedRegularIdx[i])
                {
                    regularColNames[outR] = regularByIdx[i].name.bytes;
                    regularColIndexes[outR] = i;
                    outR++;
                }
            }

            this.digestOnly = digestOnly;
            boolean streaming = allowStreaming && !command.isReversed();
            this.liveDigest = digestOnly && streaming ? new TrieReadResponse.LiveDigestAccumulator() : null;
            this.streamingStats = streaming && !digestOnly ? streamingStatsLowerBound(view) : EncodingStats.NO_STATS;
            if (streaming && !digestOnly)
            {
                SerializationHeader header = new SerializationHeader(false, currentMeta, currentMeta.regularAndStaticColumns(), streamingStats);
                this.forwardSerDe = new TrieTableSerDe.ContentSerDe(header);
                this.forwardOut = new PooledDirectDataOutputBuffer(4096);
                try
                {
                    this.forwardWriter = new ForwardOnDiskTrieWriter<>(forwardOut, forwardSerDe);
                }
                catch (Throwable t)
                {
                    this.forwardOut.close();
                    this.forwardOut = null;
                    throw t;
                }
            }
            else if (!streaming)
            {
                this.liveOutTrie = InMemoryTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION, BufferType.ON_HEAP);
            }
        }

        @Override
        public void close()
        {
            if (forwardWriter != null)
            {
                forwardWriter.close();
                forwardWriter = null;
            }
            if (forwardOut != null)
            {
                forwardOut.close();
                forwardOut = null;
            }
            if (liveOutTrie != null)
            {
                liveOutTrie.discardBuffers();
                liveOutTrie = null;
            }
            if (exactDelTrie != null)
            {
                exactDelTrie.discardBuffers();
                exactDelTrie = null;
            }
        }

        /// Lower bounds of the timestamps and local deletion times of everything the sources of `view` hold, from the
        /// minimums their stats track. TTLs are bounded by 0.
        private static EncodingStats streamingStatsLowerBound(ColumnFamilyStore.ViewFragment view)
        {
            EncodingStats.Collector collector = new EncodingStats.Collector();
            for (Memtable m : view.memtables)
            {
                long minTimestamp = m.getMinTimestamp();
                if (minTimestamp != Memtable.NO_MIN_TIMESTAMP)
                    collector.updateTimestamp(minTimestamp);
                long minLocalDeletionTime = m.getMinLocalDeletionTime();
                if (minLocalDeletionTime != Long.MAX_VALUE)
                    collector.updateLocalDeletionTime(minLocalDeletionTime);
            }
            for (SSTableReader s : view.sstables)
            {
                EncodingStats stats = s.stats();
                if (stats.minTimestamp != EncodingStats.NO_STATS.minTimestamp)
                    collector.updateTimestamp(stats.minTimestamp);
                if (stats.minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime)
                    collector.updateLocalDeletionTime(stats.minLocalDeletionTime);
            }
            EncodingStats stats = collector.get();
            return new EncodingStats(stats.minTimestamp, stats.minLocalDeletionTime, 0);
        }

        /// Whether the live entries are kept as objects until the response is built.
        boolean retainsLiveEntries()
        {
            return liveOutTrie != null;
        }

        private static int countFetched(boolean[] fetched)
        {
            int count = 0;
            for (boolean f : fetched)
            {
                if (f)
                    count++;
            }
            return count;
        }

        private static long computeOldestUnrepaired(ColumnFamilyStore cfs, ColumnFamilyStore.ViewFragment view)
        {
            if (!cfs.onlyPurgeRepairedTombstones())
                return Long.MAX_VALUE;
            long oldest = Long.MAX_VALUE;
            for (Memtable m : view.memtables)
                oldest = Math.min(oldest, m.getMinLocalDeletionTime());
            for (SSTableReader s : view.sstables)
            {
                if (!s.isRepaired())
                    oldest = Math.min(oldest, s.getMinLocalDeletionTime());
            }
            return oldest;
        }

        void markViewTokenUnstable()
        {
            this.viewGen = TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN;
        }

        private void addLocalReadSize(long delta)
        {
            if (!trackLocalReadSize)
                return;
            localReadSizeBytes += delta;
            checkLocalReadSize(localReadSizeBytes);
        }

        void recordLocalReadSizeMetric()
        {
            if (trackLocalReadSize)
                cfs.metric.localReadSize.update(localReadSizeBytes);
        }

        private void checkLocalReadSize(long bytes)
        {
            if (!trackLocalReadSize)
                return;
            if (localReadSizeFailBytes != -1L && bytes >= localReadSizeFailBytes)
            {
                String msg = String.format("Query %s attempted to read %d bytes but max allowed is %s; query aborted (see local_read_size_fail_threshold)",
                                           command.toCQLString(Redaction.REDACT), bytes, localReadSizeFailThreshold);
                Tracing.trace(msg);
                MessageParams.remove(ParamType.LOCAL_READ_SIZE_WARN);
                MessageParams.add(ParamType.LOCAL_READ_SIZE_FAIL, bytes);
                throw new LocalReadSizeTooLargeException(msg);
            }
            else if (localReadSizeWarnBytes != -1L && bytes >= localReadSizeWarnBytes)
            {
                MessageParams.add(ParamType.LOCAL_READ_SIZE_WARN, bytes);
            }
        }

        private void countVisitedTombstone()
        {
            visitedTombstones++;
            try
            {
                tombstoneCounter.add(1);
            }
            catch (InvalidRequestException e)
            {
                cfs.metric.tombstoneFailures.inc();
                DecoratedKey errKey = currentPartitionKey != null ? currentPartitionKey : lastPartitionKey;
                if (errKey == null)
                    errKey = currentMeta.partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER);
                throw new TombstoneOverwhelmingException(visitedTombstones,
                                                         command.toCQLString(Redaction.REDACT),
                                                         currentMeta,
                                                         errKey,
                                                         Clustering.EMPTY);
            }
        }

        void processPartition(DecoratedKey dk,
                              byte[] pkPrefix,
                              ClusteringIndexFilter clusteringFilter,
                              List<PartitionSource> sources)
        {
            currentPartitionKey = dk;

            // Step A: Partition-level maxTimestamp skip (O(1) per source).
            // Never drop the source carrying the winning partition deletion while another source survives,
            // otherwise older live data in a memtable or higher-maxTimestamp SSTable would bypass the deletion.
            long maxPartDelTs = Long.MIN_VALUE;
            boolean hasPartDel = false;
            int maxPartDelSourceIdx = -1;
            for (int i = 0; i < sources.size(); i++)
            {
                PartitionSource ps = sources.get(i);
                if (!ps.trie.hasDeletionBranchAtRoot())
                    continue;
                DeletionTime pDel = TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(ps.trie);
                if (!pDel.isLive() && (!hasPartDel || pDel.markedForDeleteAt() > maxPartDelTs))
                {
                    maxPartDelTs = pDel.markedForDeleteAt();
                    hasPartDel = true;
                    maxPartDelSourceIdx = i;
                }
            }

            List<PartitionSource> liveCandidates = new ArrayList<>(sources.size());
            for (int i = 0; i < sources.size(); i++)
            {
                PartitionSource ps = sources.get(i);
                if (hasPartDel && i != maxPartDelSourceIdx && ps.maxTimestamp != Long.MAX_VALUE && maxPartDelTs >= ps.maxTimestamp)
                    continue;
                liveCandidates.add(ps);
            }
            if (hasPartDel && liveCandidates.size() == 1)
            {
                PartitionSource only = liveCandidates.get(0);
                if (only == sources.get(maxPartDelSourceIdx) && only.maxTimestamp != Long.MAX_VALUE && maxPartDelTs >= only.maxTimestamp)
                    liveCandidates.clear();
            }

            Direction dir = clusteringFilter.isReversed() ? Direction.REVERSE : Direction.FORWARD;
            TrieReadMergeResolver resolver = TrieReadMergeResolver.of(dir);

            // Step B: Range-level maxTimestamp skip for older sources shadowed by newer deletion branches.
            List<DeletionAwareTrie<Object, TrieTombstoneMarker>> liveTries = new ArrayList<>(liveCandidates.size());
            for (int i = 0; i < liveCandidates.size(); i++)
            {
                PartitionSource ps = liveCandidates.get(i);
                DeletionAwareTrie<Object, TrieTombstoneMarker> trie = ps.trie;
                if (ps.maxTimestamp != Long.MAX_VALUE && sources.size() > 1)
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

            DeletionAwareTrie<Object, TrieTombstoneMarker> merged = liveTries.isEmpty()
                                                                    ? null
                                                                    : (liveTries.size() == 1
                                                                       ? liveTries.get(0)
                                                                       : DeletionAwareTrie.merge(liveTries, resolver));

            boolean emittedPartitionMarker = false;
            boolean hasLiveStaticRow = false;
            long staticRowLogicalBytes = 0L;
            if (trackLocalReadSize)
                addLocalReadSize(ObjectSizes.sizeOnHeapOf(dk.getKey()));
            int rowsInPartition = 0;
            boolean hasRowInPartition = false;
            boolean truncatedByLimit = false;
            int perPartitionAllowed = limits.perPartitionRemainingFor(dk);
            boolean isContinuation = limits.isContinuationPartition(dk);

            boolean hasMemtableSource = false;
            for (int i = 0; i < liveCandidates.size(); i++)
            {
                if (liveCandidates.get(i).fromMemtable)
                {
                    hasMemtableSource = true;
                    break;
                }
            }

            Slices slices = clusteringFilter.getSlices(currentMeta);
            boolean readStaticInline = merged != null
                                       && !fetchedStatics.isEmpty()
                                       && !slices.isEmpty()
                                       && perPartitionAllowed > 0
                                       && !clusteringFilter.isReversed()
                                       && slices == Slices.ALL;

            // Step C: Static row (always read first, even for REVERSED queries, and preserved for reconciliation).
            // Forward full-partition scans read the static branch inline on the same cursor in Step D.
            if (!readStaticInline && merged != null && !fetchedStatics.isEmpty() && (perPartitionAllowed > 0 || (command.selectsFullPartition() && !isContinuation)))
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> staticTail =
                    merged.tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH, false);
                if (staticTail != null)
                {
                    List<PendingCell> staticCells = new ArrayList<>();
                    long[] bytesAcc = new long[1];
                    byte[] staticFullPrefix = singlePartition ? STATIC_CLUSTERING_BYTES : TrieReadMergeResolver.concat(pkPrefix, STATIC_CLUSTERING_BYTES);
                    collectRowCells(staticTail, staticFullPrefix, true, hasMemtableSource, staticCells, bytesAcc);
                    if (!staticCells.isEmpty())
                    {
                        hasLiveStaticRow = true;
                        staticRowLogicalBytes = bytesAcc[0];
                        if (!isGlobalLimitReached())
                        {
                            if (!emittedPartitionMarker)
                            {
                                putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
                                emittedPartitionMarker = true;
                            }
                            putLiveEntry(staticFullPrefix, LivenessInfo.EMPTY);
                            emitPendingCells(staticFullPrefix, staticCells);
                            addLocalReadSize(staticRowLogicalBytes);
                        }
                    }
                }
            }

            // Step D: Regular rows in query direction.
            if (merged != null && !slices.isEmpty() && perPartitionAllowed > 0)
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> sliced =
                    (dir == Direction.FORWARD && slices == Slices.ALL)
                    ? merged
                    : merged.intersect(TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                      TrieReadMergeResolver.slicesToBounds(currentMeta, slices)));

                if (dir == Direction.FORWARD)
                {
                    // Single-pass forward cursor over the partition trie: avoids per-row snapshotTailTrie() and per-row
                    // OnDiskCursor/ChunkCache opens, and gives the live entries in key order. A row without live
                    // primary key liveness is emitted from its first live cell on.
                    DeletionAwareCursor<Object, TrieTombstoneMarker> claimed =
                        (liveTries.size() == 1 && liveCandidates.size() == 1 && sliced == liveCandidates.get(0).trie)
                        ? liveCandidates.get(0).claimForwardCursor()
                        : null;
                    try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor =
                             claimed != null ? claimed : sliced.cursor(Direction.FORWARD))
                    {
                        TriePathReconstructor path = new TriePathReconstructor();
                        long pos = cursor.getPositionAndAssertFresh();
                        int curRowDepth = -1;
                        int curRowCkLen = 0;
                        LivenessInfo curRowEmittedLiveness = LivenessInfo.EMPTY;
                        boolean curRowStreaming = false;
                        long curRowCellBytes = 0L;
                        int lastComplexColIdx = -1;
                        int activeTesterColIdx = -1;
                        ColumnFilter.Tester activeTester = null;
                        int rowsScanned = 0;

                        while (true)
                        {
                            int depth = Cursor.depth(pos);
                            if (curRowDepth >= 0 && depth <= curRowDepth)
                            {
                                boolean stopRowLoop = false;
                                if (curRowStreaming)
                                {
                                    long rowLogicalBytes = clusteringDataSize(curRowCkBuf, curRowCkLen) + curRowEmittedLiveness.dataSize() + curRowCellBytes;
                                    rowCount++;
                                    rowsInPartition++;
                                    logicalLiveDataSize += rowLogicalBytes;
                                    addLocalReadSize(rowLogicalBytes);
                                    setLastClustering(dk, curRowCkBuf, curRowCkLen);
                                    hasRowInPartition = true;
                                    if (limitReachedAfterRow(dk, rowsInPartition, perPartitionAllowed))
                                    {
                                        truncatedByLimit = true;
                                        stopRowLoop = true;
                                    }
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

                                boolean emitStaticLive = !isGlobalLimitReached();
                                boolean emittedStaticHeader = false;
                                int staticLastComplexColIdx = -1;
                                int staticActiveTesterColIdx = -1;
                                ColumnFilter.Tester staticActiveTester = null;

                                while (!Cursor.isExhausted(pos) && path.keyPos >= 1 && (path.keyBytes[0] & 0xFF) == TrieBackedPartition.STATIC_CLUSTERING_BYTE)
                                {
                                    if (path.keyPos > 1)
                                    {
                                        Object staticContent = BasicCursor.content(cursor, pos);
                                        if (staticContent instanceof CellData)
                                        {
                                            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 1, path.keyPos, colEndScratch);
                                            if (colIdx >= 0 && colIdx < staticByIdx.length && fetchedStaticIdx[colIdx])
                                            {
                                                ColumnMetadata col = staticByIdx[colIdx];
                                                boolean cellFetched = true;
                                                boolean cellQueried = queriedStaticIdx[colIdx];
                                                CellPath decodedCellPath = null;
                                                if (col.isComplex() && colEndScratch[0] < path.keyPos)
                                                {
                                                    if (colIdx != staticActiveTesterColIdx)
                                                    {
                                                        staticActiveTesterColIdx = colIdx;
                                                        staticActiveTester = columnFilter.newTester(col);
                                                    }
                                                    decodedCellPath = TrieBackedRow.cellPath(
                                                        col,
                                                        ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEndScratch[0], path.keyPos - colEndScratch[0])));
                                                    if (staticActiveTester != null)
                                                    {
                                                        cellFetched = staticActiveTester.fetches(decodedCellPath);
                                                        cellQueried = cellFetched && staticActiveTester.fetchedCellIsQueried(decodedCellPath);
                                                    }
                                                }

                                                if (cellFetched)
                                                {
                                                    CellData<?, ?> cell = (CellData<?, ?>) staticContent;
                                                    if (cell.isLive(nowInSec))
                                                    {
                                                        boolean cloneCell = retainsLiveEntries() && (hasMemtableSource || cell.buffer().isDirect());
                                                        CellData<?, ?> toEmit = cellQueried
                                                                               ? (cloneCell ? cell.clone(HeapCloner.instance) : cell)
                                                                               : (cloneCell ? cell.withSkippedValue().clone(HeapCloner.instance) : cell.withSkippedValue());
                                                        long pathBytes = decodedCellPath != null ? decodedCellPath.dataSize() : 0L;
                                                        hasLiveStaticRow = true;
                                                        staticRowLogicalBytes += toEmit.dataSizeWithoutPath() + pathBytes;
                                                        if (emitStaticLive)
                                                        {
                                                            if (!emittedStaticHeader)
                                                            {
                                                                if (!emittedPartitionMarker)
                                                                {
                                                                    putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
                                                                    emittedPartitionMarker = true;
                                                                }
                                                                putLiveEntryMaybePrefixed(pkPrefix, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length, LivenessInfo.EMPTY);
                                                                emittedStaticHeader = true;
                                                            }
                                                            if (col.isComplex() && colIdx != staticLastComplexColIdx)
                                                            {
                                                                putLiveEntryMaybePrefixed(pkPrefix, path.keyBytes, colEndScratch[0], TrieBackedRow.COMPLEX_COLUMN_MARKER);
                                                                staticLastComplexColIdx = colIdx;
                                                            }
                                                            putLiveEntryMaybePrefixed(pkPrefix, path.keyBytes, path.keyPos, toEmit);
                                                            liveStats.update(toEmit);
                                                        }
                                                    }
                                                    else
                                                    {
                                                        countVisitedTombstone();
                                                        long ldt = cell.localDeletionTime();
                                                        if (ldt >= purgeBefore)
                                                        {
                                                            byte[] fullCellPath = singlePartition
                                                                                  ? Arrays.copyOf(path.keyBytes, path.keyPos)
                                                                                  : TrieReadMergeResolver.concat(pkPrefix, path.keyBytes, path.keyPos);
                                                            if (cell.isTombstone())
                                                            {
                                                                recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                                    fullCellPath,
                                                                    TrieReadResponse.OMITTED_CELL_TOMBSTONE,
                                                                    cell.timestamp(),
                                                                    ldt,
                                                                    CellData.NO_TTL,
                                                                    null));
                                                            }
                                                            else
                                                            {
                                                                recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                                    fullCellPath,
                                                                    TrieReadResponse.OMITTED_EXPIRED_CELL,
                                                                    cell.timestamp(),
                                                                    ldt,
                                                                    cell.ttl(),
                                                                    ByteBufferUtil.clone(cell.buffer())));
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    long next = cursor.advanceMultiple(path);
                                    if (Cursor.isExhausted(next))
                                    {
                                        pos = next;
                                        break;
                                    }
                                    TrieReadMergeResolver.advancePath(path, pos, next);
                                    pos = next;
                                }

                                if (hasLiveStaticRow && emitStaticLive)
                                    addLocalReadSize(staticRowLogicalBytes);
                                if (Cursor.isExhausted(pos))
                                    break;
                                continue;
                            }

                            Object content = BasicCursor.content(cursor, pos);
                            if (curRowDepth < 0 && content instanceof LivenessInfo && path.keyPos > 0)
                            {
                                if ((++rowsScanned & 0xFF) == 0)
                                    controller.checkForCancellation();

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
                                if (curRowCkBuf.length < curRowCkLen)
                                    curRowCkBuf = new byte[Math.max(curRowCkLen, curRowCkBuf.length * 2)];
                                System.arraycopy(path.keyBytes, 0, curRowCkBuf, 0, curRowCkLen);
                                curRowCellBytes = 0L;
                                lastComplexColIdx = -1;
                                activeTesterColIdx = -1;
                                activeTester = null;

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
                                        countVisitedTombstone();
                                        if (liveness.localExpirationTime() >= purgeBefore)
                                        {
                                            byte[] ckCopy = Arrays.copyOf(curRowCkBuf, curRowCkLen);
                                            byte[] rowFullPrefix = singlePartition ? ckCopy : TrieReadMergeResolver.concat(pkPrefix, ckCopy);
                                            recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                rowFullPrefix,
                                                TrieReadResponse.OMITTED_EXPIRED_LIVENESS,
                                                liveness.timestamp(),
                                                liveness.localExpirationTime(),
                                                liveness.ttl(),
                                                null));
                                        }
                                    }
                                }

                                if (!curRowEmittedLiveness.isEmpty())
                                {
                                    if (!admitsRow(dk, rowsInPartition, perPartitionAllowed, hasRowInPartition))
                                    {
                                        curRowDepth = -1;
                                        break;
                                    }
                                    if (!emittedPartitionMarker)
                                    {
                                        putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
                                        emittedPartitionMarker = true;
                                    }
                                    putLiveEntryMaybePrefixed(pkPrefix, path.keyBytes, path.keyPos, curRowEmittedLiveness);
                                    liveStats.update(curRowEmittedLiveness);
                                    curRowStreaming = true;
                                }
                                else
                                {
                                    curRowStreaming = false;
                                }
                            }
                            else if (curRowDepth >= 0 && depth > curRowDepth && content instanceof CellData)
                            {
                                int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, curRowDepth, path.keyPos, colEndScratch);
                                if (colIdx >= 0 && colIdx < regularByIdx.length && fetchedRegularIdx[colIdx])
                                {
                                    ColumnMetadata col = regularByIdx[colIdx];
                                    boolean cellFetched = true;
                                    boolean cellQueried = queriedRegularIdx[colIdx];
                                    CellPath decodedCellPath = null;
                                    if (col.isComplex() && colEndScratch[0] < path.keyPos)
                                    {
                                        if (colIdx != activeTesterColIdx)
                                        {
                                            activeTesterColIdx = colIdx;
                                            activeTester = columnFilter.newTester(col);
                                        }
                                        decodedCellPath = TrieBackedRow.cellPath(
                                            col,
                                            ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEndScratch[0], path.keyPos - colEndScratch[0])));
                                        if (activeTester != null)
                                        {
                                            cellFetched = activeTester.fetches(decodedCellPath);
                                            cellQueried = cellFetched && activeTester.fetchedCellIsQueried(decodedCellPath);
                                        }
                                    }

                                    if (cellFetched)
                                    {
                                        CellData<?, ?> cell = (CellData<?, ?>) content;
                                        if (cell.isLive(nowInSec))
                                        {
                                            if (!curRowStreaming)
                                            {
                                                if (!admitsRow(dk, rowsInPartition, perPartitionAllowed, hasRowInPartition))
                                                {
                                                    curRowDepth = -1;
                                                    break;
                                                }
                                                if (!emittedPartitionMarker)
                                                {
                                                    putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
                                                    emittedPartitionMarker = true;
                                                }
                                                putLiveEntryMaybePrefixed(pkPrefix, curRowCkBuf, curRowCkLen, LivenessInfo.EMPTY);
                                                curRowStreaming = true;
                                            }
                                            // Memtable and zero-copy SSTable cells only need a copy when retained as objects.
                                            boolean cloneCell = retainsLiveEntries() && (hasMemtableSource || cell.buffer().isDirect());
                                            CellData<?, ?> toEmit = cellQueried
                                                                   ? (cloneCell ? cell.clone(HeapCloner.instance) : cell)
                                                                   : (cloneCell ? cell.withSkippedValue().clone(HeapCloner.instance) : cell.withSkippedValue());
                                            long pathBytes = decodedCellPath != null ? decodedCellPath.dataSize() : 0L;
                                            curRowCellBytes += toEmit.dataSizeWithoutPath() + pathBytes;
                                            if (col.isComplex() && colIdx != lastComplexColIdx)
                                            {
                                                putLiveEntryMaybePrefixed(pkPrefix, path.keyBytes, colEndScratch[0], TrieBackedRow.COMPLEX_COLUMN_MARKER);
                                                lastComplexColIdx = colIdx;
                                            }
                                            putLiveEntryMaybePrefixed(pkPrefix, path.keyBytes, path.keyPos, toEmit);
                                            liveStats.update(toEmit);
                                        }
                                        else
                                        {
                                            countVisitedTombstone();
                                            long ldt = cell.localDeletionTime();
                                            if (ldt >= purgeBefore)
                                            {
                                                byte[] fullCellPath = singlePartition
                                                                      ? Arrays.copyOf(path.keyBytes, path.keyPos)
                                                                      : TrieReadMergeResolver.concat(pkPrefix, path.keyBytes, path.keyPos);
                                                if (cell.isTombstone())
                                                {
                                                    recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                        fullCellPath,
                                                        TrieReadResponse.OMITTED_CELL_TOMBSTONE,
                                                        cell.timestamp(),
                                                        ldt,
                                                        CellData.NO_TTL,
                                                        null));
                                                }
                                                else
                                                {
                                                    recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                        fullCellPath,
                                                        TrieReadResponse.OMITTED_EXPIRED_CELL,
                                                        cell.timestamp(),
                                                        ldt,
                                                        cell.ttl(),
                                                        ByteBufferUtil.clone(cell.buffer())));
                                                }
                                            }
                                        }
                                    }
                                }
                            }

                            long next = cursor.advanceMultiple(path);
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                        }

                        if (curRowDepth >= 0 && curRowStreaming)
                        {
                            long rowLogicalBytes = clusteringDataSize(curRowCkBuf, curRowCkLen) + curRowEmittedLiveness.dataSize() + curRowCellBytes;
                            rowCount++;
                            rowsInPartition++;
                            logicalLiveDataSize += rowLogicalBytes;
                            addLocalReadSize(rowLogicalBytes);
                            setLastClustering(dk, curRowCkBuf, curRowCkLen);
                            hasRowInPartition = true;
                            if (limitReachedAfterRow(dk, rowsInPartition, perPartitionAllowed))
                                truncatedByLimit = true;
                        }
                    }
                }
                else
                {
                    List<PendingCell> rowCells = new ArrayList<>();
                    long[] bytesAcc = new long[1];
                    try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, RowEntry> rowIter =
                             new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sliced, dir, content -> content instanceof LivenessInfo)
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
                            if ((++rowsScanned & 0xFF) == 0)
                                controller.checkForCancellation();

                            RowEntry entry = rowIter.next();
                            // Static row (0x18) was already handled above; slices start at >= 0x20, guard defensively.
                            if (TrieBackedPartition.isStaticClusteringPath(entry.clusteringBytes, 0, entry.clusteringBytes.length))
                                continue;

                            byte[] rowFullPrefix = singlePartition
                                                   ? entry.clusteringBytes
                                                   : TrieReadMergeResolver.concat(pkPrefix, entry.clusteringBytes);

                            LivenessInfo emittedLiveness = LivenessInfo.EMPTY;
                            if (!entry.liveness.isEmpty())
                            {
                                if (entry.liveness.isLive(nowInSec))
                                {
                                    emittedLiveness = entry.liveness;
                                }
                                else
                                {
                                    countVisitedTombstone();
                                    if (entry.liveness.localExpirationTime() >= purgeBefore)
                                    {
                                        recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                            rowFullPrefix,
                                            TrieReadResponse.OMITTED_EXPIRED_LIVENESS,
                                            entry.liveness.timestamp(),
                                            entry.liveness.localExpirationTime(),
                                            entry.liveness.ttl(),
                                            null));
                                    }
                                }
                            }

                            rowCells.clear();
                            bytesAcc[0] = 0L;
                            collectRowCells(entry.tailTrie, rowFullPrefix, false, hasMemtableSource, rowCells, bytesAcc);

                            if (emittedLiveness.isEmpty() && rowCells.isEmpty())
                                continue;

                            // This row is live. Check limits before emitting.
                            if (!admitsRow(dk, rowsInPartition, perPartitionAllowed, hasRowInPartition))
                                break;

                            if (!emittedPartitionMarker)
                            {
                                putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
                                emittedPartitionMarker = true;
                            }
                            putLiveEntry(rowFullPrefix, emittedLiveness);
                            if (!emittedLiveness.isEmpty())
                                liveStats.update(emittedLiveness);
                            emitPendingCells(rowFullPrefix, rowCells);

                            long rowLogicalBytes = clusteringDataSize(entry.clusteringBytes, entry.clusteringBytes.length) + emittedLiveness.dataSize() + bytesAcc[0];
                            rowCount++;
                            rowsInPartition++;
                            logicalLiveDataSize += rowLogicalBytes;
                            addLocalReadSize(rowLogicalBytes);
                            setLastClustering(dk, entry.clusteringBytes, entry.clusteringBytes.length);
                            hasRowInPartition = true;

                            if (limitReachedAfterRow(dk, rowsInPartition, perPartitionAllowed))
                            {
                                truncatedByLimit = true;
                                break;
                            }
                        }
                    }
                }
            }

            // Step E: Static-only partition counting rule.
            if (hasLiveStaticRow && rowsInPartition == 0 && command.selectsFullPartition() && !isContinuation && perPartitionAllowed > 0)
            {
                if (isGlobalLimitReached())
                {
                    hasMoreData = true;
                    stopAll = true;
                }
                else
                {
                    rowCount++;
                    rowsInPartition++;
                    logicalLiveDataSize += staticRowLogicalBytes;
                    setLastClustering(dk, STATIC_CLUSTERING_BYTES, STATIC_CLUSTERING_BYTES.length);
                    if (isGlobalLimitReached())
                    {
                        hasMoreData = true;
                        stopAll = true;
                    }
                }
            }

            // Step F: Record deletion summary for this partition (always record lightweight span for lossless fallback).
            Slices delSlices = slices;
            if (truncatedByLimit && hasRowInPartition && currentMeta.comparator.size() > 0)
            {
                final byte[] lastCkBytes = Arrays.copyOf(lastCkBuf, lastCkLen);
                Clustering<?> lastCk = currentMeta.comparator.clusteringFromByteComparable(
                    ByteBufferAccessor.instance,
                    v -> ByteSource.preencoded(lastCkBytes, 0, lastCkBytes.length),
                    TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                delSlices = slices.forPaging(currentMeta.comparator, lastCk, true, !clusteringFilter.isReversed());
            }
            recordPartitionDeletions(pkPrefix, delSlices, sources);
        }

        private boolean isGlobalLimitReached()
        {
            return rowCount >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && logicalLiveDataSize >= bytesLimit);
        }

        /// Whether the limits admit another live row of partition `dk`. If not, records where the read stops.
        private boolean admitsRow(DecoratedKey dk, int rowsInPartition, int perPartitionAllowed, boolean hasRowInPartition)
        {
            if (isGlobalLimitReached())
            {
                hasMoreData = true;
                stopAll = true;
                return false;
            }
            if (rowsInPartition >= perPartitionAllowed)
            {
                if (singlePartition)
                {
                    hasMoreData = true;
                    stopAll = true;
                }
                else if (hasRowInPartition)
                {
                    truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(dk.getKey(), Arrays.copyOf(lastCkBuf, lastCkLen)));
                }
                return false;
            }
            return true;
        }

        /// Whether the row just counted for partition `dk` reached a limit, in which case this records where the read
        /// stops.
        private boolean limitReachedAfterRow(DecoratedKey dk, int rowsInPartition, int perPartitionAllowed)
        {
            if (isGlobalLimitReached())
            {
                hasMoreData = true;
                stopAll = true;
                return true;
            }
            if (rowsInPartition >= perPartitionAllowed)
            {
                if (singlePartition)
                {
                    hasMoreData = true;
                    stopAll = true;
                }
                else
                {
                    truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(dk.getKey(), Arrays.copyOf(lastCkBuf, lastCkLen)));
                }
                return true;
            }
            return false;
        }

        private void setLastClustering(DecoratedKey dk, byte[] clustering, int length)
        {
            lastPartitionKey = dk;
            if (lastCkBuf.length < length)
                lastCkBuf = new byte[Math.max(length, lastCkBuf.length * 2)];
            System.arraycopy(clustering, 0, lastCkBuf, 0, length);
            lastCkLen = length;
        }

        private long clusteringDataSize(byte[] clustering, int length)
        {
            if (bytesLimit == DataLimits.NO_LIMIT)
                return length;
            return currentMeta.comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                       v -> ByteSource.preencoded(clustering, 0, length),
                                                                       TrieBackedPartition.BYTE_COMPARABLE_VERSION).dataSize();
        }

        private void collectRowCells(DeletionAwareTrie<Object, TrieTombstoneMarker> rowTailTrie,
                                     byte[] rowFullPrefix,
                                     boolean isStatic,
                                     boolean hasMemtableSource,
                                     List<PendingCell> outCells,
                                     long[] bytesAcc)
        {
            ColumnMetadata[] byIdx = isStatic ? staticByIdx : regularByIdx;
            boolean[] fetched = isStatic ? fetchedStaticIdx : fetchedRegularIdx;
            boolean[] queried = isStatic ? queriedStaticIdx : queriedRegularIdx;

            int activeTesterColIdx = -1;
            ColumnFilter.Tester activeTester = null;

            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = rowTailTrie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    if (content instanceof CellData && path.keyPos > 0)
                    {
                        int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, 0, path.keyPos, colEndScratch);
                        if (colIdx >= 0 && colIdx < byIdx.length && fetched[colIdx])
                        {
                            ColumnMetadata col = byIdx[colIdx];
                            boolean cellFetched = true;
                            boolean cellQueried = queried[colIdx];
                            CellPath decodedCellPath = null;
                            if (col.isComplex() && colEndScratch[0] < path.keyPos)
                            {
                                if (colIdx != activeTesterColIdx)
                                {
                                    activeTesterColIdx = colIdx;
                                    activeTester = columnFilter.newTester(col);
                                }
                                decodedCellPath = TrieBackedRow.cellPath(
                                    col,
                                    ByteSource.peekable(ByteSource.preencoded(path.keyBytes, colEndScratch[0], path.keyPos - colEndScratch[0])));
                                if (activeTester != null)
                                {
                                    cellFetched = activeTester.fetches(decodedCellPath);
                                    cellQueried = cellFetched && activeTester.fetchedCellIsQueried(decodedCellPath);
                                }
                            }

                            if (cellFetched)
                            {
                                CellData<?, ?> cell = (CellData<?, ?>) content;
                                byte[] relPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                                if (cell.isLive(nowInSec))
                                {
                                    boolean clonePending = hasMemtableSource || cell.buffer().isDirect();
                                    CellData<?, ?> toEmit = cellQueried
                                                           ? (clonePending ? cell.clone(HeapCloner.instance) : cell)
                                                           : (clonePending ? cell.withSkippedValue().clone(HeapCloner.instance) : cell.withSkippedValue());
                                    byte[] complexPath = col.isComplex() ? Arrays.copyOf(path.keyBytes, colEndScratch[0]) : null;
                                    outCells.add(new PendingCell(relPath, toEmit, complexPath));
                                    long pathBytes = decodedCellPath != null ? decodedCellPath.dataSize() : 0L;
                                    bytesAcc[0] += toEmit.dataSizeWithoutPath() + pathBytes;
                                }
                                else
                                {
                                    countVisitedTombstone();
                                    long ldt = cell.localDeletionTime();
                                    if (ldt >= purgeBefore)
                                    {
                                        byte[] fullCellPath = TrieReadMergeResolver.concat(rowFullPrefix, relPath);
                                        if (cell.isTombstone())
                                        {
                                            recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                fullCellPath,
                                                TrieReadResponse.OMITTED_CELL_TOMBSTONE,
                                                cell.timestamp(),
                                                ldt,
                                                CellData.NO_TTL,
                                                null));
                                        }
                                        else
                                        {
                                            recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
                                                fullCellPath,
                                                TrieReadResponse.OMITTED_EXPIRED_CELL,
                                                cell.timestamp(),
                                                ldt,
                                                cell.ttl(),
                                                ByteBufferUtil.clone(cell.buffer())));
                                        }
                                    }
                                }
                            }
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

        private void emitPendingCells(byte[] rowFullPrefix, List<PendingCell> cells)
        {
            byte[] lastComplex = null;
            for (int i = 0; i < cells.size(); i++)
            {
                PendingCell pc = cells.get(i);
                if (pc.complexColPath != null && !Arrays.equals(lastComplex, pc.complexColPath))
                {
                    putLiveEntry(TrieReadMergeResolver.concat(rowFullPrefix, pc.complexColPath), TrieBackedRow.COMPLEX_COLUMN_MARKER);
                    lastComplex = pc.complexColPath;
                }
                putLiveEntry(TrieReadMergeResolver.concat(rowFullPrefix, pc.relPath), pc.cell);
                liveStats.update(pc.cell);
            }
        }

        private void putLiveEntry(byte[] keyBytes, Object value)
        {
            putLiveEntrySlice(null, keyBytes, keyBytes.length, value);
        }

        private void putLiveEntryMaybePrefixed(byte[] pkPrefix, byte[] keyBytes, int keyLen, Object value)
        {
            putLiveEntrySlice(singlePartition ? null : pkPrefix, keyBytes, keyLen, value);
        }

        private void putLiveEntrySlice(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value)
        {
            if (suppressLiveOutput)
                return;
            hasAnyLiveOutput = true;
            if (liveDigest != null)
            {
                liveDigest.add(prefix, keyBytes, keyLen, value);
                return;
            }
            if (forwardWriter != null)
            {
                if (fitsStreamingStats(value))
                {
                    writeForward(prefix, keyBytes, keyLen, value);
                    return;
                }
                moveStreamedEntriesToTrie();
                // The caller did not copy a memtable or zero-copy SSTable cell for a writer that serializes it at once.
                if (value instanceof CellData)
                    value = ((CellData<?, ?>) value).clone(HeapCloner.instance);
            }
            reusableKey.reset(prefix, keyBytes, keyLen);
            try
            {
                liveOutTrie.putSingleton(reusableKey, value, (a, b) -> b);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new IllegalStateException("Live trie response exceeded in-memory trie capacity", e);
            }
        }

        private void writeForward(@Nullable byte[] prefix, byte[] keyBytes, int keyLen, Object value)
        {
            byte[] key = keyBytes;
            int length = keyLen;
            if (prefix != null && prefix.length > 0)
            {
                length = prefix.length + keyLen;
                if (streamKeyBuf.length < length)
                    streamKeyBuf = new byte[Math.max(length, streamKeyBuf.length * 2)];
                System.arraycopy(prefix, 0, streamKeyBuf, 0, prefix.length);
                System.arraycopy(keyBytes, 0, streamKeyBuf, prefix.length, keyLen);
                key = streamKeyBuf;
            }
            try
            {
                forwardWriter.add(key, length, value);
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize live trie response", e);
            }
        }

        private boolean fitsStreamingStats(Object value)
        {
            if (value instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) value;
                if (cell.timestamp() < streamingStats.minTimestamp)
                    return false;
                if (cell.isExpiring() || cell.isTombstone())
                    return fitsStreamingDeletionTime(cell.localDeletionTime());
                return true;
            }
            if (value instanceof LivenessInfo)
            {
                LivenessInfo info = (LivenessInfo) value;
                if (info.isEmpty())
                    return true;
                if (info.timestamp() < streamingStats.minTimestamp)
                    return false;
                return !info.isExpiring() || fitsStreamingDeletionTime(info.localExpirationTime());
            }
            return true;
        }

        private boolean fitsStreamingDeletionTime(long localDeletionTime)
        {
            long delta = localDeletionTime - streamingStats.minLocalDeletionTime;
            return delta >= 0 && delta <= Integer.MAX_VALUE;
        }

        /// Moves the entries written by [#forwardWriter] to [#liveOutTrie], which takes the rest of the entries.
        private void moveStreamedEntriesToTrie()
        {
            ForwardOnDiskTrieWriter<Object> writer = forwardWriter;
            PooledDirectDataOutputBuffer out = forwardOut;
            forwardWriter = null;
            forwardOut = null;
            try (ForwardOnDiskTrieWriter<Object> w = writer; PooledDirectDataOutputBuffer o = out)
            {
                liveOutTrie = InMemoryTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION, BufferType.ON_HEAP);
                long root = w.finish();
                if (root > 0)
                {
                    OnDiskTrie<Object> written = OnDiskTrie.open(o.buffer(),
                                                                 forwardSerDe,
                                                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                 false,
                                                                 root);
                    for (Map.Entry<ByteComparable.Preencoded, Object> entry : written.entrySet())
                        liveOutTrie.putSingleton(entry.getKey(), entry.getValue(), (a, b) -> b);
                }
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize live trie response", e);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new IllegalStateException("Live trie response exceeded in-memory trie capacity", e);
            }
        }

        private static final class ReusableKeyByteComparable implements ByteComparable, ByteSource
        {
            @Nullable
            private byte[] prefix;
            private byte[] body;
            private int bodyLen;
            private int pos;
            private boolean inPrefix;

            void reset(@Nullable byte[] prefix, byte[] body, int bodyLen)
            {
                this.prefix = prefix;
                this.body = body;
                this.bodyLen = bodyLen;
                this.pos = 0;
                this.inPrefix = prefix != null && prefix.length > 0;
            }

            @Override
            public ByteSource asComparableBytes(Version version)
            {
                this.pos = 0;
                this.inPrefix = prefix != null && prefix.length > 0;
                return this;
            }

            @Override
            public int next()
            {
                if (inPrefix)
                {
                    if (pos < prefix.length)
                        return prefix[pos++] & 0xFF;
                    inPrefix = false;
                    pos = 0;
                }
                if (pos < bodyLen)
                    return body[pos++] & 0xFF;
                return END_OF_STREAM;
            }
        }

        private void recordOmittedEntry(TrieReadResponse.OmittedLiveEntry entry)
        {
            if (!exactMode)
                return;
            int estBytes = 24 + entry.keyPath.length + (entry.valueBytes != null ? entry.valueBytes.remaining() : 0);
            if (exactEntryCount + 1 > exactMaxEntries || exactEstimatedBytes + estBytes > exactMaxBytes)
            {
                switchToSummarized();
                return;
            }
            exactOmittedEntries.add(entry);
            exactEntryCount++;
            exactEstimatedBytes += estBytes;
        }

        private void recordPartitionDeletions(byte[] pkPrefix, Slices slices, List<PartitionSource> sources)
        {
            // Read volatile PartitionData deletion metadata AFTER live walk (acquire fence).
            boolean anyHasDel = false;
            long maxDelTs = Long.MIN_VALUE;
            int unionFlags = 0;
            long totalEstBranchMarkers = 0L;

            for (int i = 0; i < sources.size(); i++)
            {
                PartitionSource ps = sources.get(i);
                if (ps.currentHasDeletionOrExpiring())
                {
                    long ts = ps.currentMaxDeletionOrExpiringTs();
                    if (!anyHasDel || ts > maxDelTs)
                        maxDelTs = ts;
                    anyHasDel = true;
                }
                unionFlags |= ps.currentDeletionFlags();
                if (ps.estimatedDeletionBranchMarkers == Integer.MAX_VALUE)
                    totalEstBranchMarkers = Long.MAX_VALUE;
                else if (totalEstBranchMarkers != Long.MAX_VALUE)
                    totalEstBranchMarkers += ps.estimatedDeletionBranchMarkers;
            }

            if (anyHasDel)
            {
                byte spanFlags = 0;
                if (!fetchedStatics.isEmpty()
                    && (unionFlags & (TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION
                                      | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING)) != 0)
                {
                    spanFlags |= TrieReadResponse.SPAN_FLAG_STATIC_OR_PARTITION;
                }
                if ((unionFlags & TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING) != 0)
                    spanFlags |= TrieReadResponse.SPAN_FLAG_HAS_CELL_OR_EXPIRING;

                byte[] spanStart = singlePartition ? EMPTY_BYTES : pkPrefix;
                byte[] spanEnd = singlePartition ? MAX_SUFFIX_BYTE : TrieReadMergeResolver.concat(pkPrefix, MAX_SUFFIX_BYTE);
                addSummarizedSpan(new TrieReadResponse.PotentiallyDeletedSpan(spanStart, spanEnd, maxDelTs, spanFlags));
            }

            if (!exactMode)
                return;

            // Check estimated branch marker count before opening deletion cursors.
            if (totalEstBranchMarkers > exactMaxEntries || exactEntryCount + totalEstBranchMarkers > exactMaxEntries)
            {
                switchToSummarized();
                return;
            }

            // Build slice intersection covering static row (if fetched) + queried regular slices.
            RangeTrie<TrieTombstoneMarker> combinedDel = mergePartitionDeletionBranches(sources);
            if (combinedDel == null)
                return;

            // Handle partition-level deletion explicitly so slicing never loses it.
            TrieTombstoneMarker.Covering rootPartDel = null;
            for (int i = 0; i < sources.size(); i++)
            {
                DeletionTime dt = TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(sources.get(i).trie);
                if (!dt.isLive() && dt.localDeletionTime() >= purgeBefore)
                {
                    if (rootPartDel == null || dt.supersedes(rootPartDel))
                        rootPartDel = TrieTombstoneMarker.covering(dt.markedForDeleteAt(), dt.localDeletionTime(), TrieTombstoneMarker.Kind.PARTITION);
                }
            }
            if (rootPartDel != null)
            {
                countVisitedTombstone();
                if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + pkPrefix.length))
                    return;
                if (exactDelTrie == null)
                    exactDelTrie = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                try
                {
                    exactDelTrie.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse())
                                .apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkPrefix),
                                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                        rootPartDel));
                }
                catch (TrieSpaceExhaustedException e)
                {
                    switchToSummarized();
                    return;
                }
            }

            ByteComparable[] delBounds = buildDeletionSliceBounds(slices);
            RangeTrie<TrieTombstoneMarker> slicedDel = delBounds == null
                                                       ? combinedDel
                                                       : combinedDel.intersect(TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION, delBounds));

            collectExactDeletionMarkers(pkPrefix, slicedDel);
        }

        @Nullable
        private ByteComparable[] buildDeletionSliceBounds(Slices slices)
        {
            if (slices.isEmpty() && fetchedStatics.isEmpty())
                return new ByteComparable[0];
            if (!fetchedStatics.isEmpty() && !slices.hasLowerBound() && !slices.hasUpperBound() && slices.size() == 1)
                return null; // Full partition including static row.

            int extra = fetchedStatics.isEmpty() ? 0 : 2;
            ByteComparable[] bounds = new ByteComparable[extra + slices.size() * 2];
            int idx = 0;
            if (!fetchedStatics.isEmpty())
            {
                bounds[idx++] = TrieBackedPartition.STATIC_CLUSTERING_PATH;
                bounds[idx++] = TrieBackedPartition.BOTTOM_PATH;
            }
            for (int i = 0; i < slices.size(); i++)
            {
                bounds[idx++] = currentMeta.comparator.asByteComparable(slices.get(i).start());
                bounds[idx++] = currentMeta.comparator.asByteComparable(slices.get(i).end());
            }
            return bounds;
        }

        private void collectExactDeletionMarkers(byte[] pkPrefix, RangeTrie<TrieTombstoneMarker> slicedDel)
        {
            if (exactDelTrie == null)
                exactDelTrie = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);

            InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> delMutator =
                exactDelTrie.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());

            TrieTombstoneMarker.Covering activeRange = null;
            byte[] activeRangeStart = null;
            List<byte[]> cellPointPaths = new ArrayList<>();
            List<TrieTombstoneMarker.Covering> cellPointCoverings = new ArrayList<>();

            try (RangeCursor<TrieTombstoneMarker> cursor = slicedDel.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker marker = BasicCursor.content(cursor, pos);
                    if (marker != null)
                    {
                        boolean isReturn = Cursor.isOnReturnPath(pos);
                        byte[] relPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                        byte[] fullPath = singlePartition ? relPath : TrieReadMergeResolver.concat(pkPrefix, relPath);

                        // 1. Point deletions (Kind.CELL or Point(ROW)).
                        TrieTombstoneMarker.Covering pt = marker.pointDeletion();
                        if (pt != null && !isReturn)
                        {
                            boolean fetchedTarget = pt.deletionKind() != TrieTombstoneMarker.Kind.CELL || isColumnPathFetched(relPath);
                            if (fetchedTarget)
                            {
                                countVisitedTombstone();
                                if (pt.localDeletionTime() >= purgeBefore)
                                {
                                    if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + fullPath.length))
                                        return;
                                    if (pt.deletionKind() == TrieTombstoneMarker.Kind.CELL)
                                    {
                                        cellPointPaths.add(fullPath);
                                        cellPointCoverings.add(pt);
                                    }
                                    else
                                    {
                                        delMutator.apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, fullPath),
                                                                          TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                          pt));
                                    }
                                }
                            }
                        }

                        // 2. Partition / range / row / complex-column branch boundaries.
                        TrieTombstoneMarker.Covering rawRight = marker.rightDeletion();
                        TrieTombstoneMarker.Covering rawLeft = marker.leftDeletion();
                        TrieTombstoneMarker.Covering right = purgeCovering(rawRight);
                        TrieTombstoneMarker.Covering left = purgeCovering(rawLeft);

                        if (!isReturn && rawRight != null)
                        {
                            TrieTombstoneMarker.Kind rk = rawRight.deletionKind();
                            if (rk == TrieTombstoneMarker.Kind.PARTITION && path.keyPos == 0)
                            {
                                countVisitedTombstone();
                                if (right != null)
                                {
                                    if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + pkPrefix.length))
                                        return;
                                    delMutator.apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkPrefix),
                                                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                      right));
                                }
                            }
                            else if (rk == TrieTombstoneMarker.Kind.ROW
                                     && pt == null
                                     && !Objects.equals(rawLeft, rawRight)
                                     && !marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                            {
                                countVisitedTombstone();
                                if (right != null)
                                {
                                    if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + fullPath.length))
                                        return;
                                    delMutator.apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, fullPath),
                                                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                      right));
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator, fullPath, TrieTombstoneMarker.LevelMarker.ROW);
                                }
                            }
                            else if (rk == TrieTombstoneMarker.Kind.COLUMN
                                     && pt == null
                                     && !Objects.equals(rawLeft, rawRight))
                            {
                                if (isColumnPathFetched(relPath))
                                {
                                    countVisitedTombstone();
                                    if (right != null)
                                    {
                                        if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + fullPath.length))
                                            return;
                                        delMutator.apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, fullPath),
                                                                          TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                          right));
                                        TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator, fullPath, TrieTombstoneMarker.LevelMarker.COLUMN);
                                    }
                                }
                            }
                            else if (rk == TrieTombstoneMarker.Kind.RANGE && TrieReadMergeResolver.isTrueRangeBoundary(marker, path.keyPos))
                            {
                                countVisitedTombstone();
                            }
                        }

                        // Track RANGE spans only at true clustering-level range boundaries so nested ROW/COLUMN/CELL
                        // markers never split an enclosing RANGE span onto invalid non-bound paths.
                        if (TrieReadMergeResolver.isTrueRangeBoundary(marker, path.keyPos))
                        {
                            TrieTombstoneMarker.Covering rangeBefore = (left != null && left.deletionKind() == TrieTombstoneMarker.Kind.RANGE) ? left : null;
                            TrieTombstoneMarker.Covering rangeAfter = (right != null && right.deletionKind() == TrieTombstoneMarker.Kind.RANGE) ? right : null;
                            if (activeRange != null && !Objects.equals(activeRange, rangeAfter))
                            {
                                if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + activeRangeStart.length + fullPath.length))
                                    return;
                                delMutator.apply(RangeTrie.range(
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, activeRangeStart), true,
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, fullPath), false,
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                    activeRange));
                                activeRange = null;
                                activeRangeStart = null;
                            }
                            if (rangeAfter != null && activeRange == null)
                            {
                                activeRange = rangeAfter;
                                activeRangeStart = fullPath;
                            }
                            else if (rangeBefore != null && rangeAfter == null && activeRange != null)
                            {
                                if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + activeRangeStart.length + fullPath.length))
                                    return;
                                delMutator.apply(RangeTrie.range(
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, activeRangeStart), true,
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, fullPath), false,
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                    activeRange));
                                activeRange = null;
                                activeRangeStart = null;
                            }
                        }
                    }

                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    TrieReadMergeResolver.advancePath(path, pos, next);
                    pos = next;
                }

                // Close any trailing open RANGE span using a valid OSS50 TOP clustering bound.
                if (activeRange != null && activeRangeStart != null)
                {
                    byte[] topRel = TrieReadMergeResolver.toOss50Bytes(currentMeta.comparator.asByteComparable(ClusteringBound.TOP));
                    byte[] endBound = singlePartition ? topRel : TrieReadMergeResolver.concat(pkPrefix, topRel);
                    if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + activeRangeStart.length + endBound.length))
                        return;
                    delMutator.apply(RangeTrie.range(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, activeRangeStart), true,
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, endBound), false,
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        activeRange));
                }

                // Apply surviving CELL point markers last so enclosing coverings remain intact.
                for (int i = 0; i < cellPointPaths.size(); i++)
                {
                    byte[] cellPath = cellPointPaths.get(i);
                    TrieTombstoneMarker.Covering cov = cellPointCoverings.get(i);
                    delMutator.apply(RangeTrie.point(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cellPath),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        true,
                        TrieTombstoneMarker.point(cov.markedForDeleteAt(), cov.localDeletionTime(), TrieTombstoneMarker.Kind.CELL)));
                }
            }
            catch (TrieSpaceExhaustedException e)
            {
                switchToSummarized();
            }
        }

        private boolean consumeExactBudget(int estBytes)
        {
            if (exactEntryCount + 1 > exactMaxEntries || exactEstimatedBytes + estBytes > exactMaxBytes)
            {
                switchToSummarized();
                return false;
            }
            exactEntryCount++;
            exactEstimatedBytes += estBytes;
            return true;
        }

        private void switchToSummarized()
        {
            exactMode = false;
            exactDelTrie = null;
            exactOmittedEntries.clear();
        }

        private boolean isColumnPathFetched(byte[] relPath)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(relPath, 0, relPath.length);
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(relPath, relPath.length, currentMeta);
            if (rowEnd <= 0 || rowEnd >= relPath.length)
                return true;
            int[] colEnd = new int[1];
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(relPath, rowEnd, relPath.length, colEnd);
            boolean[] fetched = isStatic ? fetchedStaticIdx : fetchedRegularIdx;
            return colIdx >= 0 && colIdx < fetched.length && fetched[colIdx];
        }

        private void addSummarizedSpan(TrieReadResponse.PotentiallyDeletedSpan span)
        {
            int spanEstBytes = 16 + span.startKey.length + span.endKey.length;
            if (summarizedSpans.size() < exactMaxEntries && summarizedSpanBytes + spanEstBytes <= exactMaxBytes)
            {
                summarizedSpans.add(span);
                summarizedSpanBytes += spanEstBytes;
                return;
            }
            if (!summarizedSpans.isEmpty())
            {
                int lastIdx = summarizedSpans.size() - 1;
                TrieReadResponse.PotentiallyDeletedSpan prev = summarizedSpans.get(lastIdx);
                byte[] mergedEnd = ByteComparable.compare(
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, prev.endKey),
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, span.endKey),
                    TrieBackedPartition.BYTE_COMPARABLE_VERSION) >= 0 ? prev.endKey : span.endKey;
                int delta = mergedEnd.length - prev.endKey.length;
                if (summarizedSpanBytes + delta <= exactMaxBytes)
                {
                    summarizedSpanBytes += delta;
                    summarizedSpans.set(lastIdx, new TrieReadResponse.PotentiallyDeletedSpan(
                        prev.startKey,
                        mergedEnd,
                        Math.max(prev.maxDeletionOrExpiringTs, span.maxDeletionOrExpiringTs),
                        (byte) (prev.spanFlags | span.spanFlags)));
                    return;
                }
            }
            // Collapse into a single minimal catch-all span so summarized spans never exceed exactMaxBytes.
            long maxTs = span.maxDeletionOrExpiringTs;
            byte unionFlags = span.spanFlags;
            for (int i = 0; i < summarizedSpans.size(); i++)
            {
                TrieReadResponse.PotentiallyDeletedSpan s = summarizedSpans.get(i);
                maxTs = Math.max(maxTs, s.maxDeletionOrExpiringTs);
                unionFlags |= s.spanFlags;
            }
            summarizedSpans.clear();
            summarizedSpans.add(new TrieReadResponse.PotentiallyDeletedSpan(EMPTY_BYTES, MAX_SUFFIX_BYTE, maxTs, unionFlags));
            summarizedSpanBytes = 16 + MAX_SUFFIX_BYTE.length;
        }

        @Nullable
        private TrieTombstoneMarker.Covering purgeCovering(@Nullable TrieTombstoneMarker.Covering c)
        {
            if (c == null)
                return null;
            return c.localDeletionTime() < purgeBefore ? null : c;
        }

        TrieReadResponse buildResponse()
        {
            if (digestOnly)
            {
                recordMetricsAndWarnings();
                return buildDigestResponse();
            }
            return buildDataResponse(null, null);
        }

        private void recordMetricsAndWarnings()
        {
            // Record read metrics for live rows and actually-visited tombstones.
            cfs.metric.liveScannedHistogram.update(rowCount);
            cfs.metric.tombstoneScannedHistogram.update(visitedTombstones);
            if (tombstoneCounter.checkAndTriggerWarning())
            {
                cfs.metric.tombstoneWarnings.inc();
                MessageParams.add(ParamType.TOMBSTONE_WARNING, visitedTombstones);
                logger.warn("Read {} live rows and {} tombstone cells for query {}",
                            rowCount, visitedTombstones, command.toCQLString(Redaction.REDACT));
            }
        }

        TrieReadResponse.TrieDataResponse buildDataResponse(@Nullable float[] rowScores, @Nullable long[] rowScoreTimestamps)
        {
            recordMetricsAndWarnings();

            EncodingStats liveEncodingStats = hasAnyLiveOutput ? liveStats.get() : EncodingStats.NO_STATS;
            RefCountedTrieBuffer liveTrieBuf = RefCountedTrieBuffer.EMPTY;
            long liveTrieRoot = 0L;

            if (forwardWriter != null)
            {
                if (hasAnyLiveOutput)
                {
                    liveEncodingStats = streamingStats;
                    try
                    {
                        liveTrieRoot = forwardWriter.finish();
                    }
                    catch (IOException e)
                    {
                        throw new IllegalStateException("Failed to serialize live trie response", e);
                    }
                    if (forwardOut.getLength() > 0)
                        liveTrieBuf = RefCountedTrieBuffer.wrapPooled(forwardOut.detach());
                }
            }
            else if (hasAnyLiveOutput)
            {
                SerializationHeader liveHeader = new SerializationHeader(false,
                                                                         currentMeta,
                                                                         currentMeta.regularAndStaticColumns(),
                                                                         liveEncodingStats);
                DeserializationHelper dummyDes = new DeserializationHelper(currentMeta, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
                TrieTableSerDe.ContentSerDe contentSerDe = new TrieTableSerDe.ContentSerDe(liveHeader, dummyDes, false);
                try (PooledDirectDataOutputBuffer out = new PooledDirectDataOutputBuffer(4096))
                {
                    liveTrieRoot = OnDiskTrieWriter.write(liveOutTrie, false, contentSerDe, out);
                    if (out.getLength() > 0)
                        liveTrieBuf = RefCountedTrieBuffer.wrapPooled(out.detach());
                }
                catch (IOException e)
                {
                    throw new IllegalStateException("Failed to serialize live trie response", e);
                }
            }

            try
            {
                TrieReadResponse.DeletionSummary summary = buildDeletionSummary();

                int flags = 0;
                if (singlePartition)
                    flags |= TrieReadResponse.FLAG_SINGLE_PARTITION;
                if (command.isReversed())
                    flags |= TrieReadResponse.FLAG_REVERSED;
                if (hasMoreData)
                    flags |= TrieReadResponse.FLAG_HAS_MORE_DATA;
                if (summary.mode == TrieSummaryMode.EXACT)
                    flags |= TrieReadResponse.FLAG_SUMMARY_IS_EXACT;
                if (rowScores != null)
                    flags |= TrieReadResponse.FLAG_HAS_ROW_SCORES;

                UUID schemaVersion = TrieReadMergeResolver.tableSchemaVersion(currentMeta);
                return TrieReadResponse.TrieDataResponse.builder()
                                                        .flags(flags)
                                                        .tableSchemaVersion(schemaVersion)
                                                        .generations(viewGen, truncGen)
                                                        .rowCount(rowCount)
                                                        .logicalLiveDataSize(logicalLiveDataSize)
                                                        .singlePartitionKey(singlePartition && singlePartitionKey != null ? singlePartitionKey.getKey() : null)
                                                        .lastRow(!singlePartition && rowCount > 0 && lastPartitionKey != null ? lastPartitionKey.getKey() : null,
                                                                 rowCount > 0 ? Arrays.copyOf(lastCkBuf, lastCkLen) : null)
                                                        .truncatedPartitions(truncatedPartitions)
                                                        .liveEncodingStats(liveEncodingStats)
                                                        .staticColumns(staticColNames, staticColIndexes)
                                                        .regularColumns(regularColNames, regularColIndexes)
                                                        .liveTrie(liveTrieBuf, liveTrieRoot)
                                                        .deletionSummary(summary)
                                                        .rowScores(rowScores, rowScoreTimestamps)
                                                        .build();
            }
            catch (Throwable t)
            {
                liveTrieBuf.release();
                throw t;
            }
        }

        private TrieReadResponse.TrieDigestResponse buildDigestResponse()
        {
            TrieReadResponse.LiveDigestAccumulator digest = liveDigest;
            if (digest == null)
            {
                digest = new TrieReadResponse.LiveDigestAccumulator();
                if (hasAnyLiveOutput)
                {
                    for (Map.Entry<ByteComparable.Preencoded, Object> entry : liveOutTrie.entrySet())
                    {
                        byte[] key = entry.getKey().asByteComparableArray(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                        digest.add(null, key, key.length, entry.getValue());
                    }
                }
            }
            TrieReadResponse.DeletionSummary summary = buildDeletionSummary();
            ByteBuffer digestBytes = digest.finish(TrieReadMergeResolver.tableSchemaVersion(currentMeta),
                                                   hasMoreData,
                                                   rowCount,
                                                   staticColNames,
                                                   staticColIndexes,
                                                   regularColNames,
                                                   regularColIndexes,
                                                   summary);
            return new TrieReadResponse.TrieDigestResponse(summary.mode, hasMoreData, digestBytes);
        }

        private TrieReadResponse.DeletionSummary buildDeletionSummary()
        {
            if (!exactMode)
                return TrieReadResponse.DeletionSummary.summarized(summarizedSpans);

            EncodingStats.Collector delStatsCollector = new EncodingStats.Collector();
            boolean hasDelMarkers = false;
            if (exactDelTrie != null && !exactDelTrie.isEmpty())
            {
                try (RangeCursor<TrieTombstoneMarker> c = exactDelTrie.cursor(Direction.FORWARD))
                {
                    long pos = c.getPositionAndAssertFresh();
                    while (true)
                    {
                        TrieTombstoneMarker m = BasicCursor.content(c, pos);
                        if (m != null)
                        {
                            hasDelMarkers = true;
                            updateDelStats(delStatsCollector, m.leftDeletion());
                            updateDelStats(delStatsCollector, m.rightDeletion());
                            updateDelStats(delStatsCollector, m.pointDeletion());
                        }
                        long next = c.advance();
                        if (Cursor.isExhausted(next))
                            break;
                        pos = next;
                    }
                }
            }
            for (int i = 0; i < exactOmittedEntries.size(); i++)
            {
                TrieReadResponse.OmittedLiveEntry e = exactOmittedEntries.get(i);
                delStatsCollector.updateTimestamp(e.timestamp);
                if (e.localDeletionTime != CellData.NO_DELETION_TIME)
                    delStatsCollector.updateLocalDeletionTime(e.localDeletionTime);
                if (e.ttl != CellData.NO_TTL)
                    delStatsCollector.updateTTL(e.ttl);
            }

            EncodingStats delStats = delStatsCollector.get();
            byte[] delTrieBytes = EMPTY_BYTES;
            long delTrieRoot = 0L;
            if (hasDelMarkers)
            {
                SerializationHeader delHeader = new SerializationHeader(false,
                                                                        currentMeta,
                                                                        currentMeta.regularAndStaticColumns(),
                                                                        delStats);
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    delTrieRoot = OnDiskTrieWriter.write(exactDelTrie, new TrieTableSerDe.MarkerSerDe(delHeader), out);
                    delTrieBytes = out.toByteArray();
                }
                catch (IOException e)
                {
                    throw new IllegalStateException("Failed to serialize exact deletion trie", e);
                }
            }

            byte[] omittedBytes;
            try
            {
                omittedBytes = TrieReadResponse.OmittedLiveEntry.encodeAll(exactOmittedEntries, delStats);
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize omitted live entries", e);
            }

            if (delTrieBytes.length + omittedBytes.length > exactMaxBytes)
                return TrieReadResponse.DeletionSummary.summarized(summarizedSpans);

            return TrieReadResponse.DeletionSummary.exact(delStats, delTrieBytes, delTrieRoot, omittedBytes);
        }

        private static void updateDelStats(EncodingStats.Collector collector, @Nullable TrieTombstoneMarker.Covering c)
        {
            if (c == null)
                return;
            collector.updateTimestamp(c.markedForDeleteAt());
            collector.updateLocalDeletionTime(c.localDeletionTime());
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

    private static boolean coversAtLeast(@Nullable TrieTombstoneMarker state, long sourceMaxTs)
    {
        if (state == null)
            return false;
        TrieTombstoneMarker.Covering c = state.applicableToPointForward();
        return c != null && c.markedForDeleteAt() >= sourceMaxTs;
    }

    @Nullable
    private static RangeTrie<TrieTombstoneMarker> collectNewerDeletionBranches(List<PartitionSource> allSources,
                                                                               PartitionSource target,
                                                                               long targetMaxTs)
    {
        List<RangeTrie<TrieTombstoneMarker>> branches = null;
        for (int i = 0; i < allSources.size(); i++)
        {
            PartitionSource other = allSources.get(i);
            if (other == target)
                continue;
            if (!other.currentHasDeletionOrExpiring() || other.currentMaxDeletionOrExpiringTs() < targetMaxTs)
                continue;
            RangeTrie<TrieTombstoneMarker> branch = TrieReadMergeResolver.partitionDeletionBranch(other.trie);
            if (branch != null)
            {
                if (branches == null)
                    branches = new ArrayList<>(allSources.size());
                branches.add(branch);
            }
        }
        if (branches == null)
            return null;
        return branches.size() == 1
               ? branches.get(0)
               : RangeTrie.merge(branches, TrieTombstoneMarker::merge);
    }

    @Nullable
    private static RangeTrie<TrieTombstoneMarker> mergePartitionDeletionBranches(List<PartitionSource> sources)
    {
        List<RangeTrie<TrieTombstoneMarker>> branches = null;
        for (int i = 0; i < sources.size(); i++)
        {
            PartitionSource ps = sources.get(i);
            if (!ps.trie.hasDeletionBranchAtRoot())
                continue;
            RangeTrie<TrieTombstoneMarker> branch = TrieReadMergeResolver.partitionDeletionBranch(ps.trie);
            if (branch != null)
            {
                if (branches == null)
                    branches = new ArrayList<>(sources.size());
                branches.add(branch);
            }
        }
        if (branches == null)
            return null;
        return branches.size() == 1
               ? branches.get(0)
               : RangeTrie.merge(branches, TrieTombstoneMarker::merge);
    }

    /// Reads the rows of SAI candidate keys into one [TrieReadResponse.TrieDataResponse]. The caller opens each
    /// candidate partition, inspects its reconciled rows, then emits the accepted rows, or only the deletions of the
    /// rejected ones, through the same path as [#executeData].
    public static final class IndexedReadSession implements AutoCloseable
    {
        private final ReadCommand command;
        private final TableMetadata metadata;
        private final ColumnFamilyStore.ViewFragment view;
        private final ExecutionContext ctx;
        private final boolean[] inspectedStatics;
        private final boolean[] inspectedRegulars;

        /// @param view the memtables and sstables to read, referenced by the caller for the whole session
        /// @param inspectedColumns the columns [CandidateRow] keeps cells for, in addition to the row liveness
        public IndexedReadSession(ReadCommand command,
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
            this.ctx = new ExecutionContext(command, cfs, controller, metadata, TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN,
                                            cfs.getTrieTruncateGeneration(), singlePartition, key, view, false, false);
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

        /// Returns the index of `column` in the trie column numbering, or -1 if it is not a static or regular column.
        public int columnIndex(ColumnMetadata column)
        {
            ColumnMetadata[] byIdx = column.isStatic() ? ctx.staticByIdx : ctx.regularByIdx;
            for (int i = 0; i < byIdx.length; i++)
            {
                if (byIdx[i].equals(column))
                    return i;
            }
            return -1;
        }

        /// Collects the sources holding `key`, restricted to `slices` for sources that are not tries.
        public CandidatePartition open(DecoratedKey key, Slices slices)
        {
            List<PartitionSource> sources = new ArrayList<>();
            ColumnFilter allColumns = ColumnFilter.all(metadata);
            try
            {
                for (Memtable memtable : view.memtables)
                {
                    PartitionSource ps;
                    if (memtable instanceof TrieMemtable)
                    {
                        TrieMemtable tm = (TrieMemtable) memtable;
                        DeletionAwareTrie<Object, TrieTombstoneMarker> raw = tm.partitionTrie(key);
                        ps = raw == null ? null : wrapTrieMemtablePartition(tm, raw, metadata);
                    }
                    else
                    {
                        UnfilteredRowIterator iter = memtable.rowIterator(key, slices, allColumns, false, SSTableReadsListener.NOOP_LISTENER);
                        ps = fromConverted(LegacySourceToTrieAdapter.convertSinglePartition(iter, metadata), true, Long.MAX_VALUE);
                    }
                    if (ps != null)
                    {
                        ps.sourceId = memtable;
                        sources.add(ps);
                    }
                }

                for (SSTableReader sstable : view.sstables)
                {
                    PartitionSource ps;
                    if (sstable instanceof TrieTableReader)
                    {
                        TrieTableReader ttr = (TrieTableReader) sstable;
                        if (!ttr.mayContain(key))
                            continue;
                        TrieTableReader.OpenedPartition opened = ttr.openPartitionForRead(key, metadata, true);
                        ps = opened == null ? null : wrapTrieTablePartition(ttr, opened);
                    }
                    else
                    {
                        UnfilteredRowIterator iter = sstable.rowIterator(key, slices, allColumns, false, SSTableReadsListener.NOOP_LISTENER);
                        ps = fromConverted(LegacySourceToTrieAdapter.convertSinglePartition(iter, metadata), false, sstable.getMaxTimestamp());
                    }
                    if (ps != null)
                    {
                        ps.sourceId = sstable.descriptor.id;
                        sources.add(ps);
                    }
                }
                byte[] pkPrefix = ctx.singlePartition ? EMPTY_BYTES : TrieReadMergeResolver.toOss50Bytes(key);
                return new CandidatePartition(this, key, pkPrefix, sources);
            }
            catch (Throwable t)
            {
                closeSources(sources);
                throw t;
            }
        }

        public boolean isRegularColumnQueried(int colIdx)
        {
            return colIdx >= 0 && colIdx < ctx.queriedRegularIdx.length && ctx.queriedRegularIdx[colIdx];
        }

        @Nullable
        private static PartitionSource fromConverted(@Nullable LegacySourceToTrieAdapter.ConvertedPartition conv, boolean fromMemtable, long maxTimestamp)
        {
            if (conv == null)
                return null;
            return new PartitionSource(conv.trie, null, fromMemtable, maxTimestamp, conv.hasDeletionOrExpiring,
                                       conv.maxDeletionOrExpiringTs, conv.estimatedDeletionBranchMarkers, conv.deletionFlags);
        }

        /// Whether the command's row limit has been reached by the emitted rows.
        public boolean isLimitReached()
        {
            return ctx.stopAll;
        }

        /// The number of CQL rows emitted so far.
        public int rowCount()
        {
            return ctx.rowCount;
        }

        /// The partition key of the last emitted row.
        public DecoratedKey lastEmittedKey()
        {
            return ctx.lastPartitionKey;
        }

        /// The clustering path of the last emitted row (the static clustering byte for a static-only row).
        public byte[] lastEmittedClustering()
        {
            return ctx.lastCkLen > 0 ? Arrays.copyOf(ctx.lastCkBuf, ctx.lastCkLen) : EMPTY_BYTES;
        }

        /// The response key of the last emitted row.
        public byte[] lastEmittedPath()
        {
            byte[] lastCk = lastEmittedClustering();
            return ctx.singlePartition
                   ? lastCk
                   : TrieReadMergeResolver.concat(TrieReadMergeResolver.toOss50Bytes(ctx.lastPartitionKey), lastCk);
        }

        /// Builds the response. With `complete`, the response never reports more data, as for a top-k read whose
        /// rows were emitted out of key order, and `lastKey`/`lastClustering` name its last row in key order.
        public TrieReadResponse.TrieDataResponse buildResponse(@Nullable float[] rowScores,
                                                               @Nullable long[] rowScoreTimestamps,
                                                               boolean complete,
                                                               @Nullable DecoratedKey lastKey,
                                                               @Nullable byte[] lastClustering)
        {
            try
            {
                if (complete)
                {
                    ctx.hasMoreData = false;
                    ctx.stopAll = true;
                    ctx.truncatedPartitions.clear();
                    if (lastKey != null)
                    {
                        if (lastClustering != null)
                            ctx.setLastClustering(lastKey, lastClustering, lastClustering.length);
                        else
                        {
                            ctx.lastPartitionKey = lastKey;
                            ctx.lastCkLen = 0;
                        }
                    }
                }
                return ctx.buildDataResponse(rowScores, rowScoreTimestamps);
            }
            finally
            {
                ctx.recordLocalReadSizeMetric();
            }
        }
    }

    /// The sources of one candidate partition and their reconciled content.
    public static final class CandidatePartition implements AutoCloseable
    {
        private final IndexedReadSession session;
        public final DecoratedKey key;
        private final byte[] pkPrefix;
        private final List<PartitionSource> sources;
        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> merged;
        @Nullable
        private DeletionAwareTrie<Object, TrieTombstoneMarker> mergedReverse;
        private final int[] colEnd = new int[1];

        private CandidatePartition(IndexedReadSession session, DecoratedKey key, byte[] pkPrefix, List<PartitionSource> sources)
        {
            this.session = session;
            this.key = key;
            this.pkPrefix = pkPrefix;
            this.sources = sources;
        }

        public boolean isEmpty()
        {
            return sources.isEmpty();
        }

        public boolean isSingleSource()
        {
            return sources.size() == 1;
        }

        /// Releases any retained open cursor while keeping the partition's [DeletionAwareTrie] sources usable.
        @Override
        public void close()
        {
            closeSources(sources);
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
            DeletionAwareTrie<Object, TrieTombstoneMarker> cached = dir.isForward() ? merged : mergedReverse;
            if (cached != null)
                return cached;
            DeletionAwareTrie<Object, TrieTombstoneMarker> built;
            if (sources.size() == 1)
            {
                built = sources.get(0).trie;
            }
            else
            {
                List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>(sources.size());
                for (int i = 0; i < sources.size(); i++)
                    tries.add(sources.get(i).trie);
                built = DeletionAwareTrie.merge(tries, TrieReadMergeResolver.of(dir));
            }
            if (dir.isForward())
                merged = built;
            else
                mergedReverse = built;
            return built;
        }

        /// Returns the reconciled row at `clustering` ([Clustering#STATIC_CLUSTERING] for the static row), keeping
        /// cells of the session's inspected columns only.
        public CandidateRow row(Clustering<?> clustering)
        {
            return row(clustering, false, -1);
        }

        /// Returns the reconciled row at `clustering`, optionally collecting simple projected cells in the same single
        /// cursor pass (reusing the positioned SSTable cursor when possible) so [#emitCollectedOrFallback] can emit
        /// the row without re-opening or re-scanning the partition.
        public CandidateRow row(Clustering<?> clustering, boolean collectForEmit, int skipValueCopyColIdx)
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
                PartitionSource sole = sources.get(0);
                boolean canCollectEmit = collectForEmit && !session.metadata.hasStaticColumns();
                readSingleSourceRow(sole, rowPath, row, inspected, canCollectEmit, skipValueCopyColIdx);
                return row;
            }

            DeletionAwareTrie<Object, TrieTombstoneMarker> trie = merged();
            if (trie != null)
                readRow(trie, rowPath, row, inspected);
            return row;
        }

        private void readSingleSourceRow(PartitionSource sole,
                                         byte[] rowPath,
                                         CandidateRow row,
                                         boolean[] inspected,
                                         boolean collectForEmit,
                                         int skipValueCopyColIdx)
        {
            long nowInSec = session.ctx.nowInSec;
            boolean[] fetched = session.ctx.fetchedRegularIdx;
            boolean[] queried = session.ctx.queriedRegularIdx;
            List<PendingCell> emitCells = collectForEmit ? new ArrayList<>() : null;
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
                                    emitCells.add(new PendingCell(Arrays.copyOf(path.keyBytes, path.keyPos), toEmit, null));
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

        /// Returns the sources whose own copy of the simple column `column` of `row` is `cell`.
        public List<Object> sourcesOf(CandidateRow row, ColumnMetadata column, CellData<?, ?> cell)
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
                PartitionSource ps = sources.get(i);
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

        /// Returns the clusterings of the rows selected by `filter`, in query direction.
        public List<Clustering<?>> rowClusterings(ClusteringIndexFilter filter)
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

        /// Emits `row` directly using cells already collected during [#row(Clustering, boolean, int)] when eligible,
        /// avoiding a second cursor open and row scan; otherwise falls back to [#emit(ClusteringIndexFilter)].
        public int emitCollectedOrFallback(CandidateRow row, ClusteringIndexFilter fallbackFilter)
        {
            if (row.emitCells == null || sources.size() != 1 || sources.get(0).trie.hasDeletionBranchAtRoot() || session.metadata.hasStaticColumns())
                return emit(fallbackFilter);
            if (row.liveness.isEmpty() && row.emitCells.isEmpty())
                return 0;

            ExecutionContext ctx = session.ctx;
            ctx.currentPartitionKey = key;
            if (ctx.trackLocalReadSize)
                ctx.addLocalReadSize(ObjectSizes.sizeOnHeapOf(key.getKey()));
            int perPartitionAllowed = ctx.limits.perPartitionRemainingFor(key);
            if (perPartitionAllowed <= 0 || !ctx.admitsRow(key, 0, perPartitionAllowed, false))
                return 0;

            ctx.putLiveEntry(pkPrefix, TrieBackedPartition.PARTITION_MARKER);
            byte[] rowFullPrefix = ctx.singlePartition ? row.rowPath : TrieReadMergeResolver.concat(pkPrefix, row.rowPath);
            ctx.putLiveEntry(rowFullPrefix, row.liveness);
            if (!row.liveness.isEmpty())
                ctx.liveStats.update(row.liveness);
            ctx.emitPendingCells(rowFullPrefix, row.emitCells);

            long rowLogicalBytes = ctx.clusteringDataSize(row.rowPath, row.rowPath.length) + row.liveness.dataSize() + row.emitCellBytes;
            ctx.rowCount++;
            ctx.logicalLiveDataSize += rowLogicalBytes;
            ctx.addLocalReadSize(rowLogicalBytes);
            ctx.setLastClustering(key, row.rowPath, row.rowPath.length);
            ctx.limitReachedAfterRow(key, 1, perPartitionAllowed);
            return 1;
        }

        /// Emits the live rows and deletions of this partition selected by `filter`, returning the number of CQL rows
        /// added to the response.
        public int emit(ClusteringIndexFilter filter)
        {
            int before = session.ctx.rowCount;
            if (!sources.isEmpty())
                session.ctx.processPartition(key, pkPrefix, filter, sources);
            return session.ctx.rowCount - before;
        }

        /// Records the deletions of the part of this partition selected by `filter` without emitting its live rows.
        public void emitDeletions(ClusteringIndexFilter filter)
        {
            if (sources.isEmpty())
                return;
            if (sources.size() == 1 && !sources.get(0).trie.hasDeletionBranchAtRoot() && !sources.get(0).currentHasDeletionOrExpiring())
                return;
            ExecutionContext ctx = session.ctx;
            int rowCount = ctx.rowCount;
            long logicalLiveDataSize = ctx.logicalLiveDataSize;
            long localReadSizeBytes = ctx.localReadSizeBytes;
            boolean hasMoreData = ctx.hasMoreData;
            boolean stopAll = ctx.stopAll;
            DecoratedKey lastPartitionKey = ctx.lastPartitionKey;
            byte[] savedLastCk = ctx.lastCkLen > 0 ? Arrays.copyOf(ctx.lastCkBuf, ctx.lastCkLen) : null;
            int truncated = ctx.truncatedPartitions.size();
            ctx.suppressLiveOutput = true;
            ctx.rowCount = 0;
            ctx.logicalLiveDataSize = 0L;
            ctx.hasMoreData = false;
            ctx.stopAll = false;
            try
            {
                ctx.processPartition(key, pkPrefix, filter, sources);
            }
            finally
            {
                ctx.suppressLiveOutput = false;
                ctx.rowCount = rowCount;
                ctx.logicalLiveDataSize = logicalLiveDataSize;
                ctx.localReadSizeBytes = localReadSizeBytes;
                ctx.hasMoreData = hasMoreData;
                ctx.stopAll = stopAll;
                if (savedLastCk != null)
                {
                    ctx.setLastClustering(lastPartitionKey, savedLastCk, savedLastCk.length);
                }
                else
                {
                    ctx.lastPartitionKey = lastPartitionKey;
                    ctx.lastCkLen = 0;
                }
                while (ctx.truncatedPartitions.size() > truncated)
                    ctx.truncatedPartitions.remove(ctx.truncatedPartitions.size() - 1);
            }
        }
    }

    /// A reconciled row of a [CandidatePartition], holding the cells of the session's inspected columns only.
    public static final class CandidateRow
    {
        public final Clustering<?> clustering;
        public final boolean isStatic;
        /// The byte-comparable clustering of the row (the static clustering byte for the static row).
        public final byte[] rowPath;
        private final ColumnMetadata[] byIdx;
        private boolean exists;
        private boolean hasLiveData;
        private LivenessInfo liveness = LivenessInfo.EMPTY;
        private final List<InspectedCell> cells = new ArrayList<>();
        @Nullable
        private List<PendingCell> emitCells;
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

        /// Whether the sources hold anything at this row, live or not.
        public boolean exists()
        {
            return exists;
        }

        /// Whether the row has live liveness info or any live cell, of any column.
        public boolean isLive()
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

        /// Returns the reconciled cell of the simple inspected `column`, live or not, or null if there is none.
        @Nullable
        public CellData<?, ?> cell(ColumnMetadata column)
        {
            for (int i = 0; i < byIdx.length; i++)
            {
                if (byIdx[i].equals(column))
                    return cell(i);
            }
            return null;
        }

        /// Builds a row with the liveness info and the live cells of the inspected columns.
        public Row toRow(long nowInSec)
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
                // Memtable and converted sources may hold the cells themselves.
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
