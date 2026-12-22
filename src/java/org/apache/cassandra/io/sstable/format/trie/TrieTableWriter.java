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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskPrewrittenTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.OpenReason;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.CompactionMetadata;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.MmappedRegionsCache;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.concurrent.Transactional;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.cassandra.io.util.FileHandle.Builder.NO_LENGTH_OVERRIDE;

/// Writes SSTables in [TrieTableFormat] (`trie`, version `aa`).
///
/// Supports three zero-or-low-overhead ingestion modes:
/// 1. Direct single-pass reverse flush from a [TrieMemtable] subtrie via [#writeTrie], writing directly into
///    `Data.db` with [OnDiskDeletionAwareTrieWriter] and [OnDiskNodeWriter.Type#PAGE_AWARE].
/// 2. Forward partition-trie ingestion via [#writePartitionTrie] (used by trie compaction), writing each partition
///    subtree as it is merged and stitching the upper partition-prefix trie at finish via [OnDiskPrewrittenTrieWriter].
/// 3. Standard [SSTableWriter#append(UnfilteredRowIterator)] and [org.apache.cassandra.db.compaction.writers.SSTableDataSink]
///    streaming/legacy ingestion.
public class TrieTableWriter extends SSTableWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableWriter.class);

    private final SequentialWriter dataWriter;
    private final FileHandle.Builder dataFileBuilder = StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA);
    private final Supplier<Double> crcCheckChanceSupplier;
    @Nullable
    private final ChunkCache chunkCache;
    private final OnDiskDeletionAwareTrieWriter<Object, TrieTombstoneMarker> partitionTrieWriter;
    private final PartitionRootBuffer rootBuffer;
    private IFilter bloomFilter;

    private int[] staticIndexes;
    private int[] regularIndexes;
    private int formatFlags;
    private boolean hasMaxDeletionOrExpiringTs;
    private long maxDeletionOrExpiringTs = Long.MIN_VALUE;
    private long partitionCount;
    /// The content size of each partition [#collectDirectTrieMetadata] finds, in order, which [#writeTrie] scales to
    /// the bytes it writes.
    private int[] directPartitionSizes;
    private boolean wroteDirectTrie;
    private long directRootPosition;
    private boolean footerWritten;
    private TrieTableFooter writtenFooter;
    private boolean observerFailed;

    // Active state for incremental SSTableDataSink calls (startPartition / addUnfiltered / endPartition).
    private DecoratedKey activeKey;
    private DeletionTime activePartitionDeletion;
    private TrieBackedPartition.ContentBuilder activeBuilder;
    private int activeFlags;
    private boolean activeHasMaxDelTs;
    private long activeMaxDelTs = Long.MIN_VALUE;

    // Mark state for resetAndTruncate().
    private DataPosition dataMark;
    private int rootBufferMarkCount;
    private long markedPartitionCount;
    private DecoratedKey markedFirst;
    private DecoratedKey markedLast;
    private boolean markedHasMaxDelTs;
    private long markedMaxDelTs = Long.MIN_VALUE;
    private int markedFormatFlags;

    public TrieTableWriter(Builder builder, LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
    {
        super(builder, lifecycleNewTracker, owner);

        // Version AA of storage-attached indexes and SASI locate rows by their position in the data file.
        for (SSTableFlushObserver observer : observers)
        {
            if (!(observer instanceof StorageAttachedIndexWriter) || Version.AA.equals(((StorageAttachedIndexWriter) observer).version()))
            {
                UnsupportedOperationException ex = new UnsupportedOperationException(
                    "TrieTable SSTable format only supports storage-attached indexes of version " + Version.BA + " or later on " + metadata.getLocal());
                handleConstructionFailure(ex);
                throw ex;
            }
        }

        TableMetadataRef ref = builder.getTableMetadataRef();
        this.crcCheckChanceSupplier = () -> ref.getLocal().params.crcCheckChance;
        this.chunkCache = builder.getChunkCache();
        TableMetadata localMeta = ref.getLocal();

        OperationType opType = builder.operationType != null
                               ? builder.operationType
                               : (lifecycleNewTracker != null ? lifecycleNewTracker.opType() : OperationType.WRITE);
        SequentialWriter dw = null;
        IFilter bf = null;
        PartitionRootBuffer rb = null;
        try
        {
            this.staticIndexes = TrieSchemaNormalizer.staticColumnIndexesFor(localMeta, header.columns().statics);
            this.regularIndexes = TrieSchemaNormalizer.regularColumnIndexesFor(localMeta, header.columns().regulars);
            dw = DataComponent.buildWriter(descriptor,
                                           builder.getCompressionParams(),
                                           ioOptions.writerOptions,
                                           metadataCollector,
                                           opType);
            checkNotNull(dw);
            bf = FilterFactory.getFilterForWrite(Math.max(1L, keyCount), localMeta.params.bloomFilterFpChance, opType);
            rb = new PartitionRootBuffer(descriptor);
            this.dataWriter = dw;
            this.bloomFilter = bf;
            this.rootBuffer = rb;
            this.partitionTrieWriter = OnDiskDeletionAwareTrieWriter.create(
                new TrieTableSerDe.ContentSerDe(header),
                new TrieTableSerDe.MarkerSerDe(header),
                dataWriter,
                OnDiskNodeWriter.Type.PAGE_AWARE,
                null);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, bf, rb, dw);
            handleConstructionFailure(ex);
            throw ex;
        }
    }

    public void setHasOnDiskCellMarkers()
    {
        this.formatFlags |= TrieTableFooter.FLAG_HAS_ON_DISK_CELL_MARKERS;
    }

    public MetadataCollector metadataCollectorForCompaction()
    {
        return metadataCollector;
    }

    public void recordMaxDeletionOrExpiringTimestamp(long ts)
    {
        if (!hasMaxDeletionOrExpiringTs || ts > maxDeletionOrExpiringTs)
        {
            maxDeletionOrExpiringTs = ts;
            hasMaxDeletionOrExpiringTs = true;
        }
    }

    /// Whether [#writeTrie] can be used, which gives the observers only the primary keys of the rows written.
    public boolean supportsTrieWrite()
    {
        for (SSTableFlushObserver observer : observers)
        {
            if (!observer.acceptsPrimaryKeyOnlyNotifications())
                return false;
        }
        return true;
    }

    /// Whether an observer failed while given the rows of a partition written by [#append] or [#endPartition].
    public boolean observerFailed()
    {
        return observerFailed;
    }

    /// Directly flushes a multi-partition deletion-aware trie (e.g. a [TrieMemtable] subtrie) into `Data.db` in a
    /// single reverse pass without converting partitions or rows to [UnfilteredRowIterator].
    public long writeTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie, TableMetadata sourceMetadata)
    {
        checkState(partitionCount == 0 && !wroteDirectTrie, "writeTrie must be called on an empty TrieTableWriter");
        checkState(supportsTrieWrite(), "writeTrie requires observers that accept primary keys only");
        this.staticIndexes = TrieSchemaNormalizer.staticColumnIndexesFor(sourceMetadata, header.columns().statics);
        this.regularIndexes = TrieSchemaNormalizer.regularColumnIndexesFor(sourceMetadata, header.columns().regulars);

        try
        {
            // Collect stats, Bloom filter, first/last keys, and partition count in one lightweight cursor pass,
            // then stream the trie directly through OnDiskDeletionAwareTrieWriter in reverse order.
            collectDirectTrieMetadata(sourceTrie, sourceMetadata);
            if (partitionCount == 0)
            {
                wroteDirectTrie = true;
                directRootPosition = 0L;
                return 0L;
            }
            long startPos = dataWriter.position();
            directRootPosition = partitionTrieWriter.writeFrom(sourceTrie);
            addDirectPartitionSizes(Math.max(1L, dataWriter.position() - startPos));
            if (!observers.isEmpty())
                notifyObserversOfPrimaryKeys(sourceTrie, sourceMetadata);
            wroteDirectTrie = true;
            return directRootPosition;
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// The trie is written in one pass, with nodes packed in pages across partitions, so the bytes of each partition
    /// are not known. Each partition is given the share of the written bytes its content size has of the total.
    private void addDirectPartitionSizes(long totalBytes)
    {
        int count = (int) partitionCount;
        long totalContent = 0;
        for (int i = 0; i < count; i++)
            totalContent += directPartitionSizes[i];
        double scale = (double) totalBytes / Math.max(1L, totalContent);
        for (int i = 0; i < count; i++)
            metadataCollector.addPartitionSizeInBytes(Math.max(1L, Math.round(directPartitionSizes[i] * scale)));
        directPartitionSizes = null;
    }

    private void recordDirectPartitionSize(long size)
    {
        int index = (int) partitionCount - 1;
        if (directPartitionSizes == null)
            directPartitionSizes = new int[64];
        if (index >= directPartitionSizes.length)
            directPartitionSizes = Arrays.copyOf(directPartitionSizes, Math.max(index + 1, directPartitionSizes.length * 2));
        directPartitionSizes[index] = (int) Math.min(Integer.MAX_VALUE, size);
    }

    private void notifyObserversOfPrimaryKeys(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie, TableMetadata sourceMetadata)
    {
        new TrieBackedPartition.RowWalker()
        {
            private DecoratedKey key;

            @Override
            protected void onPartition(byte[] path, int keyLength)
            {
                key = BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path, 0, keyLength),
                                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                            sourceMetadata.partitioner);
                for (SSTableFlushObserver observer : observers)
                    observer.startPartition(key, 0L, 0L);
            }

            @Override
            protected void onRow(byte[] path, int rowStart, int rowEnd)
            {
                Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(sourceMetadata.comparator, path, rowStart, rowEnd);
                for (SSTableFlushObserver observer : observers)
                    observer.addPrimaryKey(key, clustering);
            }
        }.walk(sourceTrie);
    }

    /// Gives the observers the rows of a written partition, as [TrieBackedPartition.RowWalker] finds them in its trie.
    private void notifyObserversOfRows(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
    {
        TableMetadata tableMetadata = metadata();
        try
        {
            for (SSTableFlushObserver observer : observers)
                observer.startPartition(key, 0L, 0L);
            new TrieBackedPartition.RowWalker()
            {
                @Override
                protected void onPartition(byte[] path, int keyLength)
                {
                }

                @Override
                protected void onRow(byte[] path, int rowStart, int rowEnd)
                {
                    Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(tableMetadata.comparator, path, rowStart, rowEnd);
                    Row row = TrieBackedRow.create(tableMetadata, clustering, rowTrie());
                    for (SSTableFlushObserver observer : observers)
                        notifyRow(observer, row);
                }
            }.walk(partitionTrie);
        }
        catch (Throwable t)
        {
            observerFailed = true;
            throw t;
        }
    }

    /// Gives a row found by [TrieBackedPartition.RowWalker] to an observer. Every such row is given, even one that has
    /// become empty (e.g. after its columns were dropped), so that each is numbered as it was when the sstable was written.
    public static void notifyRow(SSTableFlushObserver observer, Row row)
    {
        if (row.isStatic() && !row.isEmpty())
            observer.staticRow(row);
        else
            observer.nextUnfilteredCluster(row);
    }

    private void collectDirectTrieMetadata(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie,
                                           TableMetadata sourceMetadata)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = sourceTrie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            int currentPkLen = -1;
            int currentRowEnd = -1;
            long currentRowColumnCount = 0;
            long currentPartitionSize = 0;

            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (content != null && !Cursor.isOnReturnPath(pos))
                {
                    if (TrieBackedPartition.isPartitionBoundary(content))
                    {
                        if (currentRowEnd >= 0)
                        {
                            metadataCollector.updateColumnSetPerRow(currentRowColumnCount);
                            currentRowColumnCount = 0;
                        }
                        if (currentPkLen >= 0)
                        {
                            metadataCollector.addCellPerPartitionCount();
                            recordDirectPartitionSize(currentPartitionSize);
                        }
                        currentPkLen = path.keyPos;
                        currentPartitionSize = currentPkLen;
                        currentRowEnd = -1;
                        DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                            ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path.keyBytes, 0, currentPkLen),
                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                            sourceMetadata.partitioner);
                        if (first == null)
                            first = dk;
                        last = dk;
                        bloomFilter.add(dk);
                        metadataCollector.addKey(dk.getKey());
                        ++partitionCount;

                        if (content instanceof TrieMemtable.PartitionData)
                        {
                            TrieMemtable.PartitionData pd = (TrieMemtable.PartitionData) content;
                            if (pd.hasMaxDeletionOrExpiringTimestamp())
                                recordMaxDeletionOrExpiringTimestamp(pd.maxDeletionOrExpiringTimestamp());
                        }
                        else if (content instanceof TrieTablePartitionData)
                        {
                            TrieTablePartitionData pd = (TrieTablePartitionData) content;
                            if (pd.hasMaxDeletionOrExpiringTimestamp())
                                recordMaxDeletionOrExpiringTimestamp(pd.maxDeletionOrExpiringTimestamp);
                        }

                        // Inspect partition deletion branch for MetadataCollector stats & clustering bounds.
                        try (RangeCursor<TrieTombstoneMarker> delBranch = DeletionAwareCursor.deletionBranchCursor(cursor, pos))
                        {
                            if (delBranch != null)
                                currentPartitionSize += collectDeletionBranchStats(delBranch, sourceMetadata);
                        }
                    }
                    else if (content instanceof LivenessInfo)
                    {
                        if (currentRowEnd >= 0)
                            metadataCollector.updateColumnSetPerRow(currentRowColumnCount);
                        currentRowColumnCount = 0;
                        currentRowEnd = path.keyPos;
                        currentPartitionSize += currentRowEnd - currentPkLen;
                        LivenessInfo liveness = (LivenessInfo) content;
                        if (!liveness.isEmpty())
                        {
                            metadataCollector.update(liveness);
                            if (liveness.isExpiring())
                                recordMaxDeletionOrExpiringTimestamp(liveness.timestamp());
                        }
                        if (currentPkLen >= 0 && currentRowEnd > currentPkLen)
                        {
                            boolean isStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes,
                                                                                                 currentPkLen,
                                                                                                 currentRowEnd - currentPkLen);
                            if (!isStatic)
                            {
                                Clustering<?> clustering = sourceMetadata.comparator.size() == 0
                                    ? Clustering.EMPTY
                                    : sourceMetadata.comparator.clusteringFromByteComparable(
                                        ByteBufferAccessor.instance,
                                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                  path.keyBytes, currentPkLen, currentRowEnd - currentPkLen),
                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                                metadataCollector.updateClusteringValues(clustering);
                            }
                        }
                    }
                    else if (content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        metadataCollector.update(cell);
                        if (cell.isTombstone() || cell.isExpiring())
                            recordMaxDeletionOrExpiringTimestamp(cell.timestamp());
                        ++currentRowColumnCount;
                        currentPartitionSize += cell.dataSizeWithoutPath() + path.keyPos - currentRowEnd;
                    }
                }

                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                if (Cursor.ascended(next, pos))
                {
                    int depth = Cursor.depth(next);
                    if (depth > 0)
                    {
                        path.resetPathLength(depth - 1);
                        path.addPathByte(Cursor.incomingTransition(next));
                    }
                    else
                        path.resetPathLength(0);
                }
                else
                {
                    path.addPathByte(Cursor.incomingTransition(next));
                }
                pos = next;
            }
            if (currentRowEnd >= 0)
                metadataCollector.updateColumnSetPerRow(currentRowColumnCount);
            if (currentPkLen >= 0)
            {
                metadataCollector.addCellPerPartitionCount();
                recordDirectPartitionSize(currentPartitionSize);
            }
        }
    }

    /// Returns the size of the branch's deletion markers.
    private long collectDeletionBranchStats(RangeCursor<TrieTombstoneMarker> delBranch, TableMetadata tableMeta)
    {
        TriePathReconstructor dpath = new TriePathReconstructor();
        long dpos = delBranch.getPositionAndAssertFresh();
        long size = 0;
        while (true)
        {
            TrieTombstoneMarker marker = BasicCursor.content(delBranch, dpos);
            if (marker != null)
            {
                size += dpath.keyPos + TypeSizes.LONG_SIZE + TypeSizes.INT_SIZE;
                if (!Cursor.isOnReturnPath(dpos))
                {
                    collectCoveringStats(marker.rightDeletion());
                    collectCoveringStats(marker.pointDeletion());
                }

                if (dpath.keyPos > 0
                    && !TrieBackedPartition.isStaticClusteringPath(dpath.keyBytes, 0, dpath.keyPos))
                {
                    if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW)
                        || (marker.pointDeletion() != null && marker.pointDeletion().deletionKind() == TrieTombstoneMarker.Kind.ROW))
                    {
                        Clustering<?> clustering = tableMeta.comparator.size() == 0
                            ? Clustering.EMPTY
                            : tableMeta.comparator.clusteringFromByteComparable(
                                ByteBufferAccessor.instance,
                                ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, dpath.keyBytes, 0, dpath.keyPos),
                                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                        metadataCollector.updateClusteringValues(clustering);
                    }
                    else if (tableMeta.comparator.size() > 0
                             && !isSubRowDeletionMarker(marker)
                             && !Objects.equals(marker.leftDeletion(), marker.rightDeletion()))
                    {
                        boolean hasRange = (marker.leftDeletion() != null && marker.leftDeletion().deletionKind() == TrieTombstoneMarker.Kind.RANGE)
                                           || (marker.rightDeletion() != null && marker.rightDeletion().deletionKind() == TrieTombstoneMarker.Kind.RANGE);
                        if (hasRange)
                        {
                            RangeTombstoneMarker rtm = marker.toRangeTombstoneMarker(
                                ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, dpath.keyBytes, 0, dpath.keyPos),
                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                tableMeta.comparator);
                            if (rtm != null)
                                metadataCollector.updateClusteringValuesByBoundOrBoundary(rtm.clustering());
                        }
                    }
                }
            }
            long next = delBranch.advanceMultiple(dpath);
            if (Cursor.isExhausted(next))
                break;
            if (Cursor.ascended(next, dpos))
            {
                int depth = Cursor.depth(next);
                if (depth > 0)
                {
                    dpath.resetPathLength(depth - 1);
                    dpath.addPathByte(Cursor.incomingTransition(next));
                }
                else
                    dpath.resetPathLength(0);
            }
            else
            {
                dpath.addPathByte(Cursor.incomingTransition(next));
            }
            dpos = next;
        }
        return size;
    }

    private static boolean isSubRowDeletionMarker(TrieTombstoneMarker marker)
    {
        if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            return true;
        return isSubRowCovering(marker.leftDeletion())
               || isSubRowCovering(marker.rightDeletion())
               || isSubRowCovering(marker.pointDeletion());
    }

    private static boolean isSubRowCovering(@Nullable TrieTombstoneMarker.Covering covering)
    {
        if (covering == null)
            return false;
        TrieTombstoneMarker.Kind kind = covering.deletionKind();
        return kind == TrieTombstoneMarker.Kind.ROW
               || kind == TrieTombstoneMarker.Kind.COLUMN
               || kind == TrieTombstoneMarker.Kind.CELL;
    }

    private void collectCoveringStats(@Nullable TrieTombstoneMarker.Covering covering)
    {
        if (covering == null)
            return;
        if (covering.deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
            metadataCollector.updatePartitionDeletion(covering);
        else
            metadataCollector.update(covering);
        recordMaxDeletionOrExpiringTimestamp(covering.markedForDeleteAt());
    }

    /// Writes a single pre-merged partition trie in ascending partition key order (used by trie compaction).
    /// Pass `DeletionTime.LIVE` if the caller has already reported partition stats to `metadataCollector`, or pass
    /// `collectStats = true` via [#writeCompactedPartitionTrie] to collect per-partition stats directly into this
    /// writer's [org.apache.cassandra.io.sstable.metadata.MetadataCollector].
    public AbstractRowIndexEntry writeCompactedPartitionTrie(DecoratedKey key,
                                                             byte[] pkPath,
                                                             int pkPathLen,
                                                             DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                                             TrieTablePartitionData partData,
                                                             TableMetadata sourceMetadata)
    {
        checkState(observers.isEmpty(), "Partition tries cannot be written with SSTable flush observers");
        if (partitionCount == 0)
        {
            this.staticIndexes = TrieSchemaNormalizer.staticColumnIndexesFor(sourceMetadata, header.columns().statics);
            this.regularIndexes = TrieSchemaNormalizer.regularColumnIndexesFor(sourceMetadata, header.columns().regulars);
        }
        collectSinglePartitionStats(partitionTrie, sourceMetadata);
        return writePartitionTrie(key, pkPath, pkPathLen, partitionTrie, partData, DeletionTime.LIVE);
    }

    private void collectSinglePartitionStats(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                             TableMetadata tableMeta)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitionTrie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            boolean inRow = false;
            long rowColumnCount = 0;
            while (true)
            {
                Object content = BasicCursor.content(cursor, pos);
                if (content != null && !Cursor.isOnReturnPath(pos))
                {
                    if (TrieBackedPartition.isPartitionBoundary(content))
                    {
                        try (RangeCursor<TrieTombstoneMarker> delBranch = DeletionAwareCursor.deletionBranchCursor(cursor, pos))
                        {
                            if (delBranch != null)
                                collectDeletionBranchStats(delBranch, tableMeta);
                        }
                    }
                    else if (content instanceof LivenessInfo)
                    {
                        if (inRow)
                            metadataCollector.updateColumnSetPerRow(rowColumnCount);
                        inRow = true;
                        rowColumnCount = 0;
                        LivenessInfo liveness = (LivenessInfo) content;
                        if (!liveness.isEmpty())
                        {
                            metadataCollector.update(liveness);
                            if (liveness.isExpiring())
                                recordMaxDeletionOrExpiringTimestamp(liveness.timestamp());
                        }
                        if (path.keyPos > 0)
                        {
                            boolean isStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos);
                            if (!isStatic)
                            {
                                Clustering<?> clustering = tableMeta.comparator.size() == 0
                                    ? Clustering.EMPTY
                                    : tableMeta.comparator.clusteringFromByteComparable(
                                        ByteBufferAccessor.instance,
                                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path.keyBytes, 0, path.keyPos),
                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                                metadataCollector.updateClusteringValues(clustering);
                            }
                        }
                    }
                    else if (content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        metadataCollector.update(cell);
                        if (cell.isTombstone() || cell.isExpiring())
                            recordMaxDeletionOrExpiringTimestamp(cell.timestamp());
                        ++rowColumnCount;
                    }
                }
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                if (Cursor.ascended(next, pos))
                {
                    int depth = Cursor.depth(next);
                    if (depth > 0)
                    {
                        path.resetPathLength(depth - 1);
                        path.addPathByte(Cursor.incomingTransition(next));
                    }
                    else
                        path.resetPathLength(0);
                }
                else
                {
                    path.addPathByte(Cursor.incomingTransition(next));
                }
                pos = next;
            }
            if (inRow)
                metadataCollector.updateColumnSetPerRow(rowColumnCount);
        }
    }

    /// Writes a single pre-merged partition trie in ascending partition key order.
    public AbstractRowIndexEntry writePartitionTrie(DecoratedKey key,
                                                    byte[] pkPath,
                                                    int pkPathLen,
                                                    DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                                    TrieTablePartitionData partData,
                                                    DeletionTime partitionDeletionForStats)
    {
        checkState(!wroteDirectTrie, "Cannot mix writeTrie and forward partition writes");
        if (last != null && last.compareTo(key) >= 0)
            throw new AssertionError("Partitions must be written in strictly ascending order: last=" + last + ", current=" + key);

        try
        {
            long startPos = dataWriter.position();
            if (partitionDeletionForStats != null && !partitionDeletionForStats.isLive())
                metadataCollector.updatePartitionDeletion(partitionDeletionForStats);
            if (partData.hasMaxDeletionOrExpiringTimestamp())
                recordMaxDeletionOrExpiringTimestamp(partData.maxDeletionOrExpiringTimestamp);

            long partRootPos = partitionTrieWriter.writeFrom(partitionTrie);
            if (partRootPos <= 0)
                return null;

            long partSize = dataWriter.position() - startPos;
            rootBuffer.add(pkPath, 0, pkPathLen, partRootPos);
            bloomFilter.add(key);
            metadataCollector.addPartitionSizeInBytes(partSize);
            metadataCollector.addKey(key.getKey());
            metadataCollector.addCellPerPartitionCount();

            if (first == null)
                first = key;
            last = key;
            ++partitionCount;
            return new TrieTableReader.TrieRowIndexEntry(partRootPos);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    @Override
    public AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        if (partition.isEmpty())
            return null;
        try
        {
            if (!startPartition(partition.partitionKey(), partition.partitionLevelDeletion()))
                return null;
            if (header.hasStatic() && !partition.staticRow().isEmpty())
                addUnfiltered(partition.staticRow());
            while (partition.hasNext())
                addUnfiltered(partition.next());
            return endPartition();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    @Override
    public boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion) throws IOException
    {
        checkState(!wroteDirectTrie, "Cannot mix writeTrie and append/startPartition");
        if (key.getKey().remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
        {
            logger.error("Key size {} exceeds maximum of {}, skipping row", key.getKey().remaining(), FBUtilities.MAX_UNSIGNED_SHORT);
            return false;
        }
        if (last != null && last.compareTo(key) >= 0)
            throw new AssertionError("Last written key " + last + " >= current key " + key + " writing into " + getDataFile());

        this.activeKey = key;
        this.activePartitionDeletion = partitionLevelDeletion;
        this.activeBuilder = new TrieBackedPartition.ContentBuilder(metadata(), partitionLevelDeletion, false, false);
        this.activeFlags = 0;
        this.activeHasMaxDelTs = false;
        this.activeMaxDelTs = Long.MIN_VALUE;

        metadataCollector.updatePartitionDeletion(partitionLevelDeletion);
        if (!partitionLevelDeletion.isLive())
        {
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            recordActiveDeletionTs(partitionLevelDeletion.markedForDeleteAt());
        }
        return true;
    }

    @Override
    public void addUnfiltered(Unfiltered unfiltered)
    {
        checkNotNull(activeBuilder, "addUnfiltered called without startPartition");
        if (unfiltered.isRow())
        {
            Row row = (Row) unfiltered;
            if (row.isStatic())
            {
                if (!row.isEmpty())
                {
                    activeBuilder.addStatic(row);
                    collectAndTrackRow(row, true);
                }
            }
            else
            {
                activeBuilder.addRow(row);
                metadataCollector.updateClusteringValues(row.clustering());
                collectAndTrackRow(row, false);
            }
        }
        else
        {
            RangeTombstoneMarker marker = (RangeTombstoneMarker) unfiltered;
            activeBuilder.addRangeTombstoneMarker(marker);
            metadataCollector.updateClusteringValuesByBoundOrBoundary(marker.clustering());
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
            if (marker.isBoundary())
            {
                RangeTombstoneBoundaryMarker bm = (RangeTombstoneBoundaryMarker) marker;
                metadataCollector.update(bm.endDeletionTime());
                metadataCollector.update(bm.startDeletionTime());
                recordActiveDeletionTs(bm.endDeletionTime().markedForDeleteAt());
                recordActiveDeletionTs(bm.startDeletionTime().markedForDeleteAt());
            }
            else
            {
                DeletionTime dt = ((RangeTombstoneBoundMarker) marker).deletionTime();
                metadataCollector.update(dt);
                recordActiveDeletionTs(dt.markedForDeleteAt());
            }
        }
    }

    private void collectAndTrackRow(Row row, boolean isStatic)
    {
        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        metadataCollector.update(liveness);
        if (liveness.isExpiring())
        {
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
            if (isStatic)
                activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            recordActiveDeletionTs(liveness.timestamp());
        }
        if (!row.deletion().isLive())
        {
            DeletionTime del = row.deletion().time();
            metadataCollector.update(del);
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
            if (isStatic)
                activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            recordActiveDeletionTs(del.markedForDeleteAt());
        }
        boolean hasLegacyCounterShards = false;
        long colCount = 0;
        for (ColumnData cd : row)
        {
            if (cd.column().isSimple())
            {
                ++colCount;
                Cell<?> cell = (Cell<?>) cd;
                metadataCollector.update(cell);
                if (cell.isCounterCell())
                    hasLegacyCounterShards = hasLegacyCounterShards || hasLegacyCounterShards(cell);
                if (cell.isTombstone() || cell.isExpiring())
                {
                    activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                    if (isStatic)
                        activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                    recordActiveDeletionTs(cell.timestamp());
                }
            }
            else
            {
                ComplexColumnData ccd = (ComplexColumnData) cd;
                if (ccd.cellsCount() > 0)
                    ++colCount;
                DeletionTime cdel = ccd.complexDeletion();
                metadataCollector.update(cdel);
                if (!cdel.isLive())
                {
                    activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
                    if (isStatic)
                        activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                    recordActiveDeletionTs(cdel.markedForDeleteAt());
                }
                for (Cell<?> cell : ccd)
                {
                    metadataCollector.update(cell);
                    if (cell.isCounterCell())
                        hasLegacyCounterShards = hasLegacyCounterShards || hasLegacyCounterShards(cell);
                    if (cell.isTombstone() || cell.isExpiring())
                    {
                        activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                        if (isStatic)
                            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                        recordActiveDeletionTs(cell.timestamp());
                    }
                }
            }
        }
        metadataCollector.updateColumnSetPerRow(colCount);
        metadataCollector.updateHasLegacyCounterShards(hasLegacyCounterShards);
    }

    private static <V> boolean hasLegacyCounterShards(Cell<V> cell)
    {
        return CounterContext.instance().hasLegacyShards(cell.value(), cell.accessor());
    }

    private void recordActiveDeletionTs(long ts)
    {
        if (!activeHasMaxDelTs || ts > activeMaxDelTs)
        {
            activeMaxDelTs = ts;
            activeHasMaxDelTs = true;
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
        }
    }

    @Override
    public AbstractRowIndexEntry endPartition()
    {
        checkNotNull(activeBuilder, "endPartition called without startPartition");
        DecoratedKey key = this.activeKey;
        DeletionTime partDel = this.activePartitionDeletion;
        TrieBackedPartition.ContentBuilder builder = this.activeBuilder;
        this.activeKey = null;
        this.activePartitionDeletion = null;
        this.activeBuilder = null;

        builder.complete();
        int delBranchMarkers = countDeletionBranchMarkers(builder.trie());
        TrieTablePartitionData pd = new TrieTablePartitionData(activeFlags,
                                                               builder.rowCountIncludingStatic(),
                                                               builder.tombstoneCount(),
                                                               delBranchMarkers,
                                                               activeMaxDelTs);
        try
        {
            builder.trie().putSingleton(ByteComparable.EMPTY, pd, (a, b) -> b);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("Partition " + key + " exceeds maximum TrieTable partition size", e);
        }

        byte[] pkPath = ByteSourceInverse.readBytes(key.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
        AbstractRowIndexEntry entry = writePartitionTrie(key, pkPath, pkPath.length, builder.trie(), pd, DeletionTime.LIVE);
        // Observers only see partitions once written, so that resetAndTruncate() never leaves them rows it removed.
        if (entry != null && !observers.isEmpty())
            notifyObserversOfRows(key, builder.trie());
        return entry;
    }

    private static int countDeletionBranchMarkers(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
    {
        int count = 0;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> c = partitionTrie.cursor(Direction.FORWARD))
        {
            long pos = c.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> del = DeletionAwareCursor.deletionBranchCursor(c, pos))
            {
                if (del != null)
                {
                    long dpos = del.getPositionAndAssertFresh();
                    while (true)
                    {
                        TrieTombstoneMarker m = BasicCursor.content(del, dpos);
                        if (m != null && m.isBoundary())
                            ++count;
                        dpos = del.advance();
                        if (Cursor.isExhausted(dpos))
                            break;
                    }
                }
            }
        }
        return count;
    }

    @Override
    public void mark()
    {
        checkState(!wroteDirectTrie, "mark() is not supported after writeTrie()");
        dataMark = dataWriter.mark();
        rootBufferMarkCount = rootBuffer.size();
        rootBuffer.mark();
        markedPartitionCount = partitionCount;
        markedFirst = first;
        markedLast = last;
        markedHasMaxDelTs = hasMaxDeletionOrExpiringTs;
        markedMaxDelTs = maxDeletionOrExpiringTs;
        markedFormatFlags = formatFlags;
    }

    @Override
    public void resetAndTruncate()
    {
        dataWriter.resetAndTruncate(dataMark);
        rootBuffer.truncateTo(rootBufferMarkCount);
        partitionCount = markedPartitionCount;
        first = markedFirst;
        last = markedLast;
        hasMaxDeletionOrExpiringTs = markedHasMaxDelTs;
        maxDeletionOrExpiringTs = markedMaxDelTs;
        formatFlags = markedFormatFlags;
        activeKey = null;
        activePartitionDeletion = null;
        activeBuilder = null;
    }

    @Override
    public long getFilePointer()
    {
        return dataWriter.position();
    }

    @Override
    public long getOnDiskFilePointer()
    {
        return dataWriter.getOnDiskFilePointer();
    }

    @Override
    public long getEstimatedOnDiskBytesWritten()
    {
        return dataWriter.getEstimatedOnDiskBytesWritten();
    }

    @Override
    protected CompressionParams dataCompressionParams()
    {
        if (!compression)
            return CompressionParams.noCompression();
        checkState(dataWriter instanceof CompressedSequentialWriter);
        return ((CompressedSequentialWriter) dataWriter).parameters();
    }

    @Override
    public void openEarly(Consumer<SSTableReader> doWhenReady)
    {
        // TrieTable emits its combined upper partition-prefix trie at finish(), so early open is intentionally a no-op.
    }

    @Override
    public SSTableReader openFinalEarly()
    {
        finishDataFileIfNeeded();
        dataWriter.sync();
        return openFinal(OpenReason.EARLY);
    }

    @Override
    public void openResult(@Nullable StorageHandler storageHandler)
    {
        txnProxy.openResult(storageHandler);
    }

    private void finishDataFileIfNeeded()
    {
        if (footerWritten)
            return;
        try
        {
            long rootPosition;
            if (wroteDirectTrie)
            {
                rootPosition = directRootPosition;
            }
            else if (rootBuffer.size() == 0)
            {
                rootPosition = 0L;
            }
            else
            {
                OnDiskPrewrittenTrieWriter indexWriter = new OnDiskPrewrittenTrieWriter(dataWriter);
                rootBuffer.feedReverse(indexWriter);
                rootPosition = indexWriter.finish();
            }

            writtenFooter = TrieTableFooter.write(dataWriter,
                                                  rootPosition,
                                                  formatFlags,
                                                  staticIndexes,
                                                  regularIndexes,
                                                  hasMaxDeletionOrExpiringTs,
                                                  maxDeletionOrExpiringTs,
                                                  partitionCount,
                                                  first != null ? first.getKey() : null,
                                                  last != null ? last.getKey() : null);
            footerWritten = true;
            if (bloomFilter != null && bloomFilter != FilterFactory.AlwaysPresent && components().contains(Components.FILTER))
                FilterComponent.save(bloomFilter, descriptor, false);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    @Override
    protected SSTableReader openFinal(OpenReason openReason)
    {
        if (maxDataAge < 0)
            maxDataAge = Clock.Global.currentTimeMillis();

        finishDataFileIfNeeded();

        IFilter filterCopy = null;
        FileHandle dataFile = null;
        try
        {
            TrieTableReader.Builder builder = unbuildTo(new TrieTableReader.Builder(descriptor), true)
                                              .setMaxDataAge(maxDataAge)
                                              .setSerializationHeader(header)
                                              .setOpenReason(openReason)
                                              .setFooter(writtenFooter);
            Map<MetadataType, MetadataComponent> finalMetadata = finalizeMetadata();
            StatsMetadata statsMetadata = (StatsMetadata) finalMetadata.get(MetadataType.STATS);
            builder.setStatsMetadata(statsMetadata);
            builder.setCompactionMetadata(Optional.ofNullable((CompactionMetadata) finalMetadata.get(MetadataType.COMPACTION)));

            dataFile = openDataFile(statsMetadata);
            filterCopy = bloomFilter != null ? bloomFilter.sharedCopy() : FilterFactory.AlwaysPresent;

            return builder.setFirst(first)
                          .setLast(last)
                          .setDataFile(dataFile)
                          .setFilter(filterCopy)
                          .build(owner().orElse(null), true, true);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, filterCopy, dataFile);
            JVMStabilityInspector.inspectThrowable(ex);
            throw ex;
        }
    }

    private FileHandle openDataFile(StatsMetadata statsMetadata)
    {
        int dataBufferSize = ioOptions.diskOptimizationStrategy.bufferSize(
            statsMetadata.estimatedPartitionSize.percentile(ioOptions.diskOptimizationEstimatePercentile));
        CompressionMetadata compressionMetadata = null;
        if (compression)
            compressionMetadata = ((CompressedSequentialWriter) dataWriter).open(NO_LENGTH_OVERRIDE);
        try
        {
            FileHandle.Builder b = dataFileBuilder.mmapped(ioOptions.defaultDiskAccessMode)
                                                  .withMmappedRegionsCache(mmappedRegionsCache)
                                                  .withChunkCache(chunkCache != null ? chunkCache : ChunkCache.instance)
                                                  .bufferSize(dataBufferSize)
                                                  .withCrcCheckChance(crcCheckChanceSupplier)
                                                  .withLengthOverride(NO_LENGTH_OVERRIDE);
            if (compressionMetadata != null)
                b.withCompressionMetadata(compressionMetadata);
            return b.complete();
        }
        finally
        {
            if (compressionMetadata != null)
            {
                try
                {
                    compressionMetadata.close();
                }
                catch (Exception ignored)
                {
                }
            }
        }
    }

    @Override
    protected TransactionalProxy txnProxy()
    {
        return new TrieTransactionalProxy(() -> FBUtilities.immutableListWithFilteredNulls(dataWriter));
    }

    private final class TrieTransactionalProxy extends SSTableWriter.TransactionalProxy
    {
        TrieTransactionalProxy(Supplier<ImmutableList<Transactional>> transactionals)
        {
            super(transactionals);
        }

        @Override
        protected void doPrepare()
        {
            finishDataFileIfNeeded();
            super.doPrepare();
        }

        @Override
        protected Throwable doPostCleanup(Throwable accumulate)
        {
            accumulate = Throwables.close(accumulate, rootBuffer, bloomFilter);
            bloomFilter = null;
            return super.doPostCleanup(accumulate);
        }
    }

    /// Bounded append-only buffer recording `(pkPathBytes, partitionRootPosition)` pairs in ascending order for
    /// reverse emission into [OnDiskPrewrittenTrieWriter] at SSTable finish. Keeps entries in direct slabs up to
    /// [MAX_IN_MEMORY_BYTES] and spills to a temporary file next to the SSTable when exceeded so large SSTables
    /// build their top-level trie in bounded memory.
    private static final class PartitionRootBuffer implements AutoCloseable
    {
        private static final int SLAB_SIZE = 1024 * 1024; // 1 MiB direct slabs
        private final long maxInMemoryBytes;

        private final Descriptor descriptor;
        private final List<ByteBuffer> slabs = new ArrayList<>();
        // Record metadata for the in-memory fast path: slab index, offset inside slab, key length, root position.
        private int[] recordSlab = new int[256];
        private int[] recordOffset = new int[256];
        private int[] recordKeyLen = new int[256];
        private long[] recordPos = new long[256];
        private int count = 0;
        private long inMemoryBytes = 0L;

        private ByteBuffer currentSlab;
        private int currentSlabIdx = -1;

        // Spill-file state (created lazily only when inMemoryBytes exceeds maxInMemoryBytes).
        // Each spilled record is: [long rootPos (8B)][byte[keyLen] keyBytes][int keyLen (4B)].
        private File spillFile;
        private FileChannel spillChannel;
        private long spillFileLength;
        private int markedCount = -1;
        private long markedSpillFileLength;

        PartitionRootBuffer(Descriptor descriptor)
        {
            this.descriptor = descriptor;
            long fileCacheBytes = Math.max(0L, (long) DatabaseDescriptor.getFileCacheSizeInMiB() << 20);
            this.maxInMemoryBytes = Math.max(SLAB_SIZE, fileCacheBytes / 16);
        }

        void add(byte[] key, int offset, int length, long rootPos) throws IOException
        {
            if (spillChannel == null && inMemoryBytes + length > maxInMemoryBytes)
                spillToDisk();

            if (spillChannel != null)
            {
                writeSpillRecord(key, offset, length, rootPos);
                ++count;
                return;
            }

            if (currentSlab == null || currentSlab.remaining() < length)
            {
                int allocSize = Math.max(SLAB_SIZE, length);
                currentSlab = ByteBuffer.allocateDirect(allocSize);
                slabs.add(currentSlab);
                currentSlabIdx = slabs.size() - 1;
            }
            int slabOffset = currentSlab.position();
            currentSlab.put(key, offset, length);
            inMemoryBytes += length;

            if (count == recordSlab.length)
            {
                int newCap = count * 2;
                recordSlab = Arrays.copyOf(recordSlab, newCap);
                recordOffset = Arrays.copyOf(recordOffset, newCap);
                recordKeyLen = Arrays.copyOf(recordKeyLen, newCap);
                recordPos = Arrays.copyOf(recordPos, newCap);
            }
            recordSlab[count] = currentSlabIdx;
            recordOffset[count] = slabOffset;
            recordKeyLen[count] = length;
            recordPos[count] = rootPos;
            ++count;
        }

        private void spillToDisk() throws IOException
        {
            spillFile = FileUtils.createTempFile(descriptor.id.toString() + "-roots-", ".tmp", descriptor.directory);
            spillChannel = spillFile.newReadWriteChannel();
            spillFileLength = 0L;
            byte[] scratch = new byte[128];
            for (int i = 0; i < count; i++)
            {
                if (i == markedCount)
                    markedSpillFileLength = spillFileLength;
                int len = recordKeyLen[i];
                if (scratch.length < len)
                    scratch = new byte[Math.max(len, scratch.length * 2)];
                ByteBuffer slab = slabs.get(recordSlab[i]).duplicate();
                slab.position(recordOffset[i]);
                slab.get(scratch, 0, len);
                writeSpillRecord(scratch, 0, len, recordPos[i]);
            }
            if (count == markedCount)
                markedSpillFileLength = spillFileLength;
            cleanSlabs();
            recordSlab = new int[0];
            recordOffset = new int[0];
            recordKeyLen = new int[0];
            recordPos = new long[0];
            inMemoryBytes = 0L;
        }

        private void writeSpillRecord(byte[] key, int offset, int length, long rootPos) throws IOException
        {
            ByteBuffer rec = ByteBuffer.allocate(8 + length + 4);
            rec.putLong(rootPos);
            rec.put(key, offset, length);
            rec.putInt(length);
            rec.flip();
            long pos = spillFileLength;
            while (rec.hasRemaining())
                pos += spillChannel.write(rec, pos);
            spillFileLength = pos;
        }

        private static void readFully(FileChannel ch, ByteBuffer buf, long pos) throws IOException
        {
            while (buf.hasRemaining())
            {
                int n = ch.read(buf, pos);
                if (n < 0)
                    throw new IOException("Unexpected EOF reading TrieTable partition root spill file");
                pos += n;
            }
        }

        private void cleanSlabs()
        {
            for (ByteBuffer slab : slabs)
                FileUtils.clean(slab);
            slabs.clear();
            currentSlab = null;
            currentSlabIdx = -1;
        }

        int size()
        {
            return count;
        }

        void mark()
        {
            markedCount = count;
            markedSpillFileLength = spillFileLength;
        }

        void truncateTo(int targetCount)
        {
            if (targetCount >= count)
                return;
            count = targetCount;
            if (spillChannel != null)
            {
                try
                {
                    spillFileLength = targetCount == 0 ? 0L : markedSpillFileLength;
                    spillChannel.truncate(spillFileLength);
                }
                catch (IOException e)
                {
                    throw new FSWriteError(e, spillFile);
                }
                return;
            }
            if (count == 0)
            {
                cleanSlabs();
                inMemoryBytes = 0L;
            }
            else
            {
                int lastSlab = recordSlab[count - 1];
                while (slabs.size() > lastSlab + 1)
                    FileUtils.clean(slabs.remove(slabs.size() - 1));
                currentSlabIdx = lastSlab;
                currentSlab = slabs.get(lastSlab);
                currentSlab.position(recordOffset[count - 1] + recordKeyLen[count - 1]);
            }
        }

        void feedReverse(OnDiskPrewrittenTrieWriter writer) throws IOException
        {
            byte[] scratch = new byte[128];
            if (spillChannel != null)
            {
                ByteBuffer intBuf = ByteBuffer.allocate(4);
                ByteBuffer longBuf = ByteBuffer.allocate(8);
                long cursor = spillFileLength;
                for (int i = count - 1; i >= 0; i--)
                {
                    intBuf.clear();
                    readFully(spillChannel, intBuf, cursor - 4L);
                    intBuf.flip();
                    int len = intBuf.getInt();
                    long recStart = cursor - 4L - len - 8L;
                    longBuf.clear();
                    readFully(spillChannel, longBuf, recStart);
                    longBuf.flip();
                    long rootPos = longBuf.getLong();
                    if (scratch.length < len)
                        scratch = new byte[Math.max(len, scratch.length * 2)];
                    ByteBuffer keyBuf = ByteBuffer.wrap(scratch, 0, len);
                    readFully(spillChannel, keyBuf, recStart + 8L);
                    writer.addReverse(scratch, 0, len, rootPos);
                    cursor = recStart;
                }
                return;
            }
            for (int i = count - 1; i >= 0; i--)
            {
                int len = recordKeyLen[i];
                if (scratch.length < len)
                    scratch = new byte[Math.max(len, scratch.length * 2)];
                ByteBuffer slab = slabs.get(recordSlab[i]).duplicate();
                slab.position(recordOffset[i]);
                slab.get(scratch, 0, len);
                writer.addReverse(scratch, 0, len, recordPos[i]);
            }
        }

        @Override
        public void close()
        {
            cleanSlabs();
            inMemoryBytes = 0L;
            count = 0;
            if (spillChannel != null)
            {
                try
                {
                    spillChannel.close();
                }
                catch (IOException ignored)
                {
                }
                spillChannel = null;
            }
            if (spillFile != null)
            {
                spillFile.deleteIfExists();
                spillFile = null;
            }
            spillFileLength = 0L;
        }
    }

    public static class Builder extends SSTableWriter.Builder<TrieTableWriter, Builder>
    {
        private MmappedRegionsCache mmappedRegionsCache;
        private ChunkCache chunkCache;
        private OperationType operationType;

        public Builder(Descriptor descriptor)
        {
            super(descriptor);
        }

        public Builder setMmappedRegionsCache(MmappedRegionsCache mmappedRegionsCache)
        {
            this.mmappedRegionsCache = mmappedRegionsCache;
            return this;
        }

        @Override
        public MmappedRegionsCache getMmappedRegionsCache()
        {
            return mmappedRegionsCache;
        }

        public Builder setChunkCache(ChunkCache chunkCache)
        {
            this.chunkCache = chunkCache;
            return this;
        }

        public ChunkCache getChunkCache()
        {
            return chunkCache;
        }

        public Builder setOperationType(OperationType operationType)
        {
            this.operationType = operationType;
            return this;
        }

        @Override
        public Builder addDefaultComponents(Collection<Index.Group> indexGroups)
        {
            super.addDefaultComponents(indexGroups);
            if (getTableMetadataRef().getLocal().params.bloomFilterFpChance < 1.0)
                addComponents(ImmutableList.of(Components.FILTER));
            return this;
        }

        @Override
        protected TrieTableWriter buildInternal(LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
        {
            return new TrieTableWriter(this, lifecycleNewTracker, owner);
        }
    }
}
