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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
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
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.compress.EncryptedSequentialWriter;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.IndexComponent;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.OpenReason;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.CompactionMetadata;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.MmappedRegionsCache;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.concurrent.Transactional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.cassandra.io.util.FileHandle.Builder.NO_LENGTH_OVERRIDE;

/// Writes SSTables in [TrieTableFormat] (`trie`, version `aa`).
///
/// Partitions are written in ascending key order, each as a contiguous frame in `Data.db` (see
/// [TrieTablePartitionIndex]), and added to the partition index in `Partitions.db` as soon as they are finished. There
/// are three ways to give the partitions:
/// 1. [#writeTrie] flushes the partitions of a deletion-aware trie (e.g. a [TrieMemtable] subtrie) one after the other.
/// 2. Trie compaction gives the content of each partition in order with [#startCompactedPartition] and the methods
///    that follow it, or has a partition of an input copied as it is with [#copyPartition].
/// 3. [SSTableWriter#append(UnfilteredRowIterator)] and the [org.apache.cassandra.db.compaction.writers.SSTableDataSink]
///    methods take rows and range tombstone markers.
///
/// None of them holds a partition's data in memory except for its deletions. The observers are given the rows of a
/// partition once it is finished, as they cannot take back the ones of a partition that is truncated: the third way
/// holds the rows of a small partition until then, and reads the ones of a larger partition back.
///
/// The writer uses the table metadata as it is when the writer is created for all it writes, as it numbers the
/// columns in the footer with it.
public class TrieTableWriter extends SSTableWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableWriter.class);

    /// How much of a partition is flushed when its rows are no longer held for the observers.
    @VisibleForTesting
    static final int MAX_HELD_ROWS_BYTES = 1 << 20;

    private final TableMetadata writeMetadata;
    private final boolean isInternalKeyspace;
    private final SequentialWriter dataWriter;
    private final TrieTableOutput dataOut;
    private final FrameTrailer frameTrailer;
    private final FileHandle.Builder dataFileBuilder = StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA);
    private final SequentialWriter partitionsWriter;
    /// The metadata [#partitionsFileBuilder] opens `Partitions.db` with if it is encrypted.
    @Nullable
    private final CompressionMetadata partitionsEncryption;
    private final FileHandle.Builder partitionsFileBuilder;
    private final TrieTablePartitionIndex.Writer partitionIndex;
    private final OnDiskDeletionAwareTrieWriter<Object, TrieTombstoneMarker> trieWriter;
    private final TrieTablePartitionWriter partitionWriter;
    private final Supplier<Double> crcCheckChanceSupplier;
    private final LiveStats liveStats = new LiveStats();
    private final LiveSummary.Collector liveSummary = new LiveSummary.Collector();
    private EncodingStats partitionEncodingStats;
    private final TrieTableSerDe.ContentSerDe contentSerDe;
    private final TrieTableSerDe.MarkerSerDe markerSerDe;
    /// The ones for the partition being written, which has stats of its own.
    private TrieTableSerDe.ContentSerDe partitionSerDe;
    private TrieTableSerDe.MarkerSerDe partitionMarkerSerDe;
    /// The partition data [#writeTrie] gives the root of the partition it is writing.
    private TrieTablePartitionData flushedPartitionData;
    private IFilter bloomFilter;

    private int[] staticIndexes;
    private int[] regularIndexes;
    private int formatFlags = TrieTableFooter.FLAG_FORWARD_PARTITION_ORDER;
    private boolean hasMaxDeletionOrExpiringTs;
    private long maxDeletionOrExpiringTs = Long.MIN_VALUE;
    private long partitionCount;
    /// Where the frame of the last partition written ends.
    private long dataLength;
    private boolean footerWritten;
    private TrieTableFooter writtenFooter;

    // The partition being written through startPartition/addUnfiltered/endPartition or startCompactedPartition.
    private DecoratedKey activeKey;
    private long activeFrameStart = -1;
    private DataPosition activeFrameMark;
    private int activeFlags;
    private boolean activeHasMaxDelTs;
    private long activeMaxDelTs = Long.MIN_VALUE;
    private int activeTombstoneCount;
    private RangeTombstoneMarker activeOpenMarker;
    /// The rows of the partition being appended, for the observers. Null if there are none or the partition is too large.
    @Nullable
    private List<Row> activeObserverRows;
    /// For [#copyPartition].
    private byte[] copyBuffer = new byte[0];
    /// The partitions written by a trie compaction whose rows the observers have not been given yet.
    private final List<WrittenPartition> unobservedPartitions = new ArrayList<>();

    // Mark state for resetAndTruncate().
    private DataPosition dataMark;
    private TrieTablePartitionIndex.Mark partitionsMark;
    private long markedPartitionCount;
    private long markedDataLength;
    private DecoratedKey markedFirst;
    private DecoratedKey markedLast;
    private boolean markedHasMaxDelTs;
    private long markedMaxDelTs = Long.MIN_VALUE;
    private int markedFormatFlags;

    // Early open: the flushed length of the data file, and the open waiting for it.
    private long dataFlushedTo;
    private EarlyOpen pendingEarlyOpen;
    private long lastEarlyOpenCount;
    private long lastEarlyOpenDataLength;
    private long lastEarlyOpenPartitionsLength;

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
        // Data of dropped columns that is newer than the drop is kept, as other formats do.
        this.writeMetadata = TrieBackedPartition.withDroppedColumns(ref.getLocal(), header.columns());
        this.isInternalKeyspace = SchemaConstants.isInternalKeyspace(writeMetadata.keyspace);
        this.crcCheckChanceSupplier = () -> ref.getLocal().params.crcCheckChance;

        OperationType opType = builder.operationType != null
                               ? builder.operationType
                               : (lifecycleNewTracker != null ? lifecycleNewTracker.opType() : OperationType.WRITE);
        SequentialWriter dw = null;
        CompressionMetadata pe = null;
        SequentialWriter pw = null;
        IFilter bf = null;
        TrieTablePartitionIndex.Writer pi = null;
        TrieTablePartitionWriter partWriter = null;
        try
        {
            this.staticIndexes = TrieSchemaNormalizer.staticColumnIndexesFor(writeMetadata, header.columns().statics);
            this.regularIndexes = TrieSchemaNormalizer.regularColumnIndexesFor(writeMetadata, header.columns().regulars);
            dw = builder.buildDataWriter(ioOptions.writerOptions, opType);
            checkNotNull(dw);
            // Encrypted as the data file is, whose parameters are the ones stored in the compression info file.
            CompressionParams params = dw instanceof CompressedSequentialWriter ? ((CompressedSequentialWriter) dw).parameters()
                                                                                : CompressionParams.noCompression();
            ICompressor encryptor = params.getSstableCompressor() != null ? params.getSstableCompressor().encryptionOnly() : null;
            File partitionsPath = descriptor.fileFor(Components.PARTITION_INDEX);
            if (encryptor != null)
            {
                pe = CompressionMetadata.encryptedOnly(params);
                pw = new EncryptedSequentialWriter(partitionsPath, ioOptions.writerOptions, encryptor);
            }
            else
            {
                pw = new SequentialWriter(partitionsPath, ioOptions.writerOptions);
            }
            this.partitionsFileBuilder = BtiTableReaderLoadingBuilder.withIndexEncryption(IndexComponent.fileBuilder(Components.PARTITION_INDEX, builder, opType)
                                                                                                        .withMmappedRegionsCache(builder.getMmappedRegionsCache()),
                                                                                          descriptor,
                                                                                          pe);
            bf = FilterFactory.getFilterForWrite(Math.max(1L, keyCount), writeMetadata.params.bloomFilterFpChance, opType);
            pi = new TrieTablePartitionIndex.Writer(pw, writeMetadata.params.minIndexInterval);
            this.dataWriter = dw;
            this.partitionsWriter = pw;
            this.partitionsEncryption = pe;
            this.bloomFilter = bf;
            this.partitionIndex = pi;
            this.frameTrailer = FrameTrailer.of(dw instanceof CompressedSequentialWriter);
            this.dataOut = new TrieTableOutput(dw, TrieTablePartitionIndex.PageLayout.PLAIN, 0, frameTrailer.hasChecksum);
            this.contentSerDe = new TrieTableSerDe.ContentSerDe(header);
            OnDiskTrieWriter.DataSerializer<Object> contentSerializer = new OnDiskTrieWriter.DataSerializer<>()
            {
                @Override
                public boolean startBranch(Object content)
                {
                    return partitionSerDe.startBranch(content);
                }

                @Override
                public void serialize(DataOutputPlus out, Object content) throws IOException
                {
                    partitionSerDe.serialize(out, content);
                }

                @Override
                public boolean isCompact()
                {
                    return true;
                }

                @Override
                public boolean serializeLeaf(DataOutputPlus out, Object content) throws IOException
                {
                    return partitionSerDe.serializeLeaf(out, content);
                }
            };
            this.markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
            OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer = OnDiskTrieWriter.DataSerializer.compact((out, marker) -> partitionMarkerSerDe.serialize(out, marker));
            this.trieWriter = OnDiskDeletionAwareTrieWriter.create(contentSerializer, markerSerializer, dataOut, OnDiskNodeWriter.Type.IMMEDIATE,
                                                                   (content, path, length) -> length == 0 ? flushedPartitionData : content);
            partWriter = new TrieTablePartitionWriter(dataOut, contentSerializer, markerSerializer, liveSummary, writeMetadata, columnsByIndex());
            this.partitionWriter = partWriter;
            dw.setPostFlushListener(position -> {
                dataFlushedTo = position;
                maybeCompleteEarlyOpen();
            });
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, partWriter, pi, bf, pw, pe, dw);
            handleConstructionFailure(ex);
            throw ex;
        }
    }

    private ColumnsByIndex columnsByIndex()
    {
        return ColumnsByIndex.of(header.columns(), staticIndexes, regularIndexes);
    }

    private void encodeAgainst(DecoratedKey key, EncodingStats encodingStats)
    {
        partitionEncodingStats = encodingStats;
        partitionSerDe = contentSerDe.forPartition(key.getKey(), encodingStats);
        partitionMarkerSerDe = markerSerDe.forPartition(encodingStats);
    }

    public void setHasOnDiskCellMarkers()
    {
        this.formatFlags |= TrieTableFooter.FLAG_HAS_ON_DISK_CELL_MARKERS;
    }

    /// The table metadata this writer encodes with, as it was when the writer was created.
    public TableMetadata writeMetadata()
    {
        return writeMetadata;
    }

    private void recordMaxDeletionOrExpiringTimestamp(long ts)
    {
        if (!hasMaxDeletionOrExpiringTs || ts > maxDeletionOrExpiringTs)
        {
            maxDeletionOrExpiringTs = ts;
            hasMaxDeletionOrExpiringTs = true;
        }
    }

    /// Whether [#writeTrie] can be used, which gives the observers only the primary keys of the rows written.
    @Override
    public boolean supportsTrieWrite()
    {
        for (SSTableFlushObserver observer : observers)
        {
            if (!observer.acceptsPrimaryKeyOnlyNotifications())
                return false;
        }
        return true;
    }

    /// Writes the partitions of a multi-partition deletion-aware trie (e.g. a [TrieMemtable] subtrie) without converting
    /// them to rows. Returns the number of partitions written.
    public long writeTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie, TableMetadata sourceMetadata)
    {
        return writeTrie(sourceTrie, sourceMetadata, () -> false);
    }

    /// Variant of [#writeTrie] that stops between partitions when `isAborting` returns true.
    @Override
    public long writeTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> sourceTrie, TableMetadata sourceMetadata, BooleanSupplier isAborting)
    {
        checkState(partitionCount == 0, "writeTrie must be called on an empty TrieTableWriter");
        checkState(supportsTrieWrite(), "writeTrie requires observers that accept primary keys only");
        // The trie's columns are numbered as in the metadata it was built with.
        this.staticIndexes = TrieSchemaNormalizer.staticColumnIndexesFor(sourceMetadata, header.columns().statics);
        this.regularIndexes = TrieSchemaNormalizer.regularColumnIndexesFor(sourceMetadata, header.columns().regulars);
        ColumnsByIndex columns = columnsByIndex();
        partitionWriter.setColumns(sourceMetadata, columns);

        long written = 0;
        try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, SourcePartition> partitions =
                 new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sourceTrie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                 {
                     @Override
                     protected SourcePartition mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                     {
                         DecoratedKey key = BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                                                                  TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                  sourceMetadata.partitioner);
                         return new SourcePartition(key, content, tailTrie);
                     }
                 })
        {
            while (partitions.hasNext())
            {
                if (isAborting.getAsBoolean())
                    break;
                SourcePartition partition = partitions.next();
                DecoratedKey key = partition.key;
                checkKeyOrder(key);
                long frameStart = beginFrame();
                collectPartitionStats(partition.trie, sourceMetadata.comparator);
                encodeAgainst(key, liveSummary.encodingStats());
                flushedPartitionData = TrieTablePartitionData.of(partition.content);
                long root;
                if (columns.hasComplex())
                {
                    root = writePartition(partition.trie);
                }
                else
                {
                    // The number of rows of a memtable can be off after a write to it failed.
                    LiveSummary summary = liveSummary.finish(liveSummary.encodingStats());
                    flushedPartitionData = flushedPartitionData.withContent(liveSummary.rowCountIncludingStatic(), false, partition.trie.hasDeletionBranchAtRoot(), 0)
                                                               .withLiveSummary(summary);
                    root = trieWriter.writeFrom(partition.trie);
                }
                endFrame(key, frameStart, root, flushedPartitionData);
                if (!observers.isEmpty())
                    notifyObserversOfPrimaryKeys(key, partition.trie, sourceMetadata);
                ++written;
            }
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
        return written;
    }

    /// Writes a partition that may have complex columns. Where what is deleted of them is written depends on the row, see
    /// [TrieTablePartitionWriter#startRow]. The summary is only complete after that.
    private long writePartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie) throws IOException
    {
        RangeTrie<TrieTombstoneMarker> deletionBranch = trie.hasDeletionBranchAtRoot() ? trie.deletionBranchAtRoot() : null;
        deletionBranch = partitionWriter.addLive(ByteArrayUtil.EMPTY_BYTE_ARRAY, 0, trie.contentOnlyTrie(), deletionBranch, false);
        if (partitionWriter.deletions() != null)
        {
            if (deletionBranch != null)
                partitionWriter.addDeletion(deletionBranch);
            deletionBranch = partitionWriter.deletions();
        }
        // the memtable counts all deletions of columns
        flushedPartitionData = flushedPartitionData.withContent(partitionWriter.rowCount(),
                                                                partitionWriter.columnDeletionCount() > 0,
                                                                deletionBranch != null,
                                                                0)
                                                   .withLiveSummary(liveSummary.finish(liveSummary.encodingStats()));
        return partitionWriter.finish(flushedPartitionData, deletionBranch);
    }

    private static final class SourcePartition
    {
        final DecoratedKey key;
        final Object content;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;

        SourcePartition(DecoratedKey key, Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            this.key = key;
            this.content = content;
            this.trie = trie;
        }
    }

    private void notifyObserversOfPrimaryKeys(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie, TableMetadata sourceMetadata)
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
                Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(sourceMetadata.comparator, path, rowStart, rowEnd);
                for (SSTableFlushObserver observer : observers)
                    observer.addPrimaryKey(key, clustering);
            }
        }.walk(partitionTrie);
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

    private void checkKeyOrder(DecoratedKey key)
    {
        if (last != null && last.compareTo(key) >= 0)
            throw new AssertionError("Partitions must be written in strictly ascending order: last=" + last + ", current=" + key + " writing into " + getDataFile());
    }

    /// Starts a frame and returns its position.
    private long beginFrame()
    {
        long start = dataWriter.position();
        dataOut.resetChecksum();
        liveStats.start();
        liveSummary.start();
        return start;
    }

    /// Writes the trailer of the frame of the partition `key`, whose root has just been written, and adds the
    /// partition to the index and statistics.
    private void endFrame(DecoratedKey key, long frameStart, long root, TrieTablePartitionData partitionData) throws IOException
    {
        frameTrailer.write(dataWriter, root - frameStart, dataOut.checksum());
        addPartition(key, frameStart, root, partitionData);
    }

    /// Adds the partition `key`, whose frame is written up to the position of the output, to the index and the
    /// statistics.
    private void addPartition(DecoratedKey key, long frameStart, long root, TrieTablePartitionData partitionData) throws IOException
    {
        long frameEnd = dataWriter.position();
        liveStats.finish();
        if (partitionData.hasMaxDeletionOrExpiringTimestamp())
            recordMaxDeletionOrExpiringTimestamp(partitionData.maxDeletionOrExpiringTimestamp);
        long size = frameEnd - frameStart;
        guardPartitionThreshold(Guardrails.partitionSize, key, size);
        guardPartitionThreshold(Guardrails.partitionTombstones, key, metadataCollector.totalTombstones);
        metadataCollector.addPartitionSizeInBytes(size);
        metadataCollector.addKey(key.getKey());
        metadataCollector.addCellPerPartitionCount();
        bloomFilter.add(key);

        partitionIndex.add(key, root, frameStart);
        dataLength = frameEnd;
        if (first == null)
            first = key;
        last = key;
        ++partitionCount;
    }

    private void guardPartitionThreshold(Threshold guardrail, DecoratedKey key, long size)
    {
        if (isInternalKeyspace)
            return;

        if (guardrail.triggersOn(size, null))
        {
            String message = String.format("%s.%s:%s on sstable %s",
                                           writeMetadata.keyspace,
                                           writeMetadata.name,
                                           writeMetadata.partitionKeyType.getString(key.getKey()),
                                           getFilename());
            guardrail.guard(size, message, true, null);
        }
    }

    /// Collects the statistics of the content of a partition given in order of paths: rows, complex column markers and
    /// cells. A complex column with cells counts as one column, like a simple one, and only rows with live content
    /// are counted.
    private final class LiveStats
    {
        private boolean inRow;
        private long rowColumns;
        /// Whether the column started with [#startColumn] has any.
        private boolean hasElement;
        private byte[] complexPath = new byte[32];
        private int complexPathLength = -1;
        private boolean hasLegacyCounterShards;
        /// The path of the last regular row, or none while the length is -1. Only the first and the last one can extend the
        /// bounds of the clusterings.
        private byte[] lastRowPath = new byte[32];
        private int lastRowPathLength = -1;
        private boolean hasSeveralRows;
        private ClusteringComparator comparator;

        void start()
        {
            lastRowPathLength = -1;
            hasSeveralRows = false;
            inRow = false;
            rowColumns = 0;
            complexPathLength = -1;
            hasLegacyCounterShards = false;
        }

        void add(byte[] path, int length, Object content, ClusteringComparator comparator)
        {
            if (content instanceof LivenessInfo)
            {
                if (inRow)
                    metadataCollector.updateColumnSetPerRow(rowColumns);
                inRow = true;
                rowColumns = 0;
                complexPathLength = -1;
                LivenessInfo liveness = (LivenessInfo) content;
                if (!liveness.isEmpty())
                {
                    metadataCollector.update(liveness);
                    if (liveness.isExpiring())
                        recordMaxDeletionOrExpiringTimestamp(liveness.timestamp());
                }
                if (length > 0 && !TrieBackedPartition.isExactStaticClusteringPath(path, 0, length))
                {
                    hasSeveralRows = lastRowPathLength >= 0;
                    if (!hasSeveralRows)
                        metadataCollector.updateClusteringValues(clusteringOf(comparator, path, length));
                    if (lastRowPath.length < length)
                        lastRowPath = new byte[Math.max(length, lastRowPath.length * 2)];
                    System.arraycopy(path, 0, lastRowPath, 0, length);
                    lastRowPathLength = length;
                    this.comparator = comparator;
                }
            }
            else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                ++rowColumns;
                if (complexPath.length < length)
                    complexPath = Arrays.copyOf(complexPath, Math.max(length, complexPath.length * 2));
                System.arraycopy(path, 0, complexPath, 0, length);
                complexPathLength = length;
            }
            else if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                metadataCollector.update(cell);
                if (cell.isTombstone() || cell.isExpiring())
                    recordMaxDeletionOrExpiringTimestamp(cell.timestamp());
                if (cell.isCounterCell() && !hasLegacyCounterShards)
                    hasLegacyCounterShards = hasLegacyCounterShards(cell);
                if (!isInComplexColumn(path, length))
                    ++rowColumns;
            }
        }

        /// Adds a regular row with cells that have its times.
        void addRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells, ClusteringComparator comparator)
        {
            add(path, length, liveness, comparator);
            metadataCollector.updateCells(liveness, cells.cellCount());
            rowColumns += cells.columnCount();
            for (DeletionTime deletion : cells.columnDeletions())
                addColumnDeletion(deletion);
        }

        /// Adds the content of the node of a complex column.
        void addPackedCells(PackedCells cells)
        {
            startColumn(cells.deletion());
            LivenessInfo times = cells.onlyRowTimes();
            if (times == null || cells.count() == 0)
            {
                for (PackedCells.Reader cell = cells.reader(); cell.next(); )
                    addElement(cell.cell());
                return;
            }
            hasElement = true;
            ++rowColumns;
            metadataCollector.updateCells(times, cells.count());
            if (times.isExpiring())
                recordMaxDeletionOrExpiringTimestamp(times.timestamp());
        }

        /// Starts a complex column whose elements are given to [#addElement].
        void startColumn(DeletionTime deletion)
        {
            hasElement = false;
            addColumnDeletion(deletion);
        }

        void addElement(CellData<?, ?> cell)
        {
            if (!hasElement)
                ++rowColumns;
            hasElement = true;
            metadataCollector.update(cell);
            if (cell.isTombstone() || cell.isExpiring())
                recordMaxDeletionOrExpiringTimestamp(cell.timestamp());
        }

        /// Adds elements that have the times of their row.
        void addElements(LiveRowCopy cells)
        {
            if (!hasElement)
                ++rowColumns;
            hasElement = true;
            metadataCollector.updateCells(cells.times(), cells.cellCount());
        }

        private void addColumnDeletion(DeletionTime deletion)
        {
            if (deletion.isLive())
                return;
            metadataCollector.update(deletion);
            recordMaxDeletionOrExpiringTimestamp(deletion.markedForDeleteAt());
        }

        private boolean isInComplexColumn(byte[] path, int length)
        {
            if (complexPathLength < 0 || length <= complexPathLength)
                return false;
            return Arrays.equals(path, 0, complexPathLength, complexPath, 0, complexPathLength);
        }

        void finish()
        {
            if (inRow)
                metadataCollector.updateColumnSetPerRow(rowColumns);
            inRow = false;
            if (hasSeveralRows)
                metadataCollector.updateClusteringValues(clusteringOf(comparator, lastRowPath, lastRowPathLength));
            metadataCollector.updateHasLegacyCounterShards(hasLegacyCounterShards);
        }
    }

    private static Clustering<?> clusteringOf(ClusteringComparator comparator, byte[] path, int length)
    {
        if (comparator.size() == 0)
            return Clustering.EMPTY;
        return comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                       ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path, 0, length),
                                                       TrieBackedPartition.BYTE_COMPARABLE_VERSION);
    }

    private static <V> boolean hasLegacyCounterShards(CellData<V, ?> cell)
    {
        return CounterContext.instance().hasLegacyShards(cell.value(), cell.accessor());
    }

    /// Collects the statistics of the partition trie `partitionTrie`, rooted at the partition.
    private void collectPartitionStats(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie, ClusteringComparator comparator)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitionTrie.cursor(Direction.FORWARD))
        {
            long position = cursor.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> deletionBranch = DeletionAwareCursor.deletionBranchCursor(cursor, position))
            {
                if (deletionBranch != null)
                {
                    liveSummary.addDeletions();
                    collectDeletionBranchStats(deletionBranch, comparator);
                }
            }
            TriePathReconstructor path = new TriePathReconstructor();
            Object content = BasicCursor.content(cursor, position);
            while (true)
            {
                if (content instanceof PackedCells)
                {
                    liveStats.addPackedCells((PackedCells) content);
                    liveSummary.addPackedCells((PackedCells) content);
                }
                else if (content != null && !TrieBackedPartition.isPartitionBoundary(content))
                {
                    liveStats.add(path.keyBytes, path.keyPos, content, comparator);
                    liveSummary.add(path.keyBytes, path.keyPos, content);
                }
                content = cursor.advanceToContent(path);
                if (content == null)
                    break;
            }
        }
    }

    private void collectDeletionBranchStats(RangeCursor<TrieTombstoneMarker> delBranch, ClusteringComparator comparator)
    {
        TriePathReconstructor dpath = new TriePathReconstructor();
        long dpos = delBranch.getPositionAndAssertFresh();
        while (true)
        {
            TrieTombstoneMarker marker = BasicCursor.content(delBranch, dpos);
            if (marker != null)
            {
                if (!Cursor.isOnReturnPath(dpos))
                {
                    collectBoundaryStats(marker.leftDeletion(), marker.rightDeletion(), dpath.keyPos == 0);
                    collectCoveringStats(marker.pointDeletion());
                }

                if (dpath.keyPos > 0
                    && !TrieBackedPartition.isStaticClusteringPath(dpath.keyBytes, 0, dpath.keyPos))
                {
                    if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW)
                        || (marker.pointDeletion() != null && marker.pointDeletion().deletionKind() == TrieTombstoneMarker.Kind.ROW))
                    {
                        metadataCollector.updateClusteringValues(clusteringOf(comparator, dpath.keyBytes, dpath.keyPos));
                    }
                    else if (comparator.size() > 0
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
                                comparator);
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

    /// Counts the deletions that start at a position with these around it, and as other formats have a marker for each end of
    /// a range, the ranges that end there.
    private void collectBoundaryStats(@Nullable TrieTombstoneMarker.Covering left, @Nullable TrieTombstoneMarker.Covering right, boolean isRoot)
    {
        if (Objects.equals(left, right))
            return;
        boolean startsInside = isSubRowCovering(right);
        if (left != null && left.deletionKind() == TrieTombstoneMarker.Kind.RANGE && !startsInside)
            collectCoveringStats(left);
        // after a range the partition deletion goes on
        if (right != null && (right.deletionKind() != TrieTombstoneMarker.Kind.PARTITION || isRoot))
            collectCoveringStats(right);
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

    /// What collects the statistics of the content of a trie compaction.
    private final TrieTablePartitionWriter.ContentStats compactedStats = new TrieTablePartitionWriter.ContentStats()
    {
        @Override
        public void addRow(byte[] path, int length, LivenessInfo liveness)
        {
            liveStats.add(path, length, liveness, writeMetadata.comparator);
            liveSummary.add(path, length, liveness);
        }

        @Override
        public void addSimpleCell(byte[] path, int length, CellData<?, ?> cell)
        {
            liveStats.add(path, length, cell, writeMetadata.comparator);
            liveSummary.add(path, length, cell);
        }

        @Override
        public void startColumn(DeletionTime deletion)
        {
            liveStats.startColumn(deletion);
            liveSummary.startColumn(deletion);
        }

        @Override
        public void addElement(CellData<?, ?> cell)
        {
            liveStats.addElement(cell);
            liveSummary.addElement(cell);
        }

        @Override
        public void addElements(LiveRowCopy cells)
        {
            liveStats.addElements(cells);
            liveSummary.addElements(cells);
        }

        @Override
        public void addPackedCells(PackedCells cells)
        {
            liveStats.addPackedCells(cells);
            liveSummary.addPackedCells(cells);
        }
    };

    /// Starts a partition of a trie compaction. Its content is then given in order of paths with the methods below, and the
    /// partition is completed with [#finishCompactedPartition] or dropped with [#abortCompactedPartition]. The content must
    /// be numbered as in [#writeMetadata]. It is encoded against `encodingStats`, which should be close to the minimums of its
    /// timestamps, deletion times and TTLs.
    public void startCompactedPartition(DecoratedKey key, EncodingStats encodingStats)
    {
        checkState(activeKey == null, "A partition is already being written");
        checkKeyOrder(key);
        activeFrameMark = dataWriter.mark();
        activeKey = key;
        activeFrameStart = beginFrame();
        encodeAgainst(key, encodingStats);
        partitionWriter.startCompactedPartition(compactedStats);
    }

    /// Starts a row. If it has no liveness and no live cell follows, what is deleted of its complex columns goes to the deletion
    /// branch.
    public void startCompactedRow(byte[] path, int length, LivenessInfo liveness)
    {
        try
        {
            partitionWriter.startRow(path, length, liveness);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Adds the cell of a simple column of the last row.
    public void addCompactedCell(byte[] path, int length, CellData<?, ?> cell)
    {
        try
        {
            partitionWriter.addSimpleCell(path, length, cell);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Adds a complex column of the last row with `cells`, which all must have the times of the row.
    public void addCompactedCells(byte[] path, int length, PackedCells cells)
    {
        try
        {
            partitionWriter.addPackedCells(path, length, cells);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Starts a complex column of the last row. Its elements are then added with the methods below in the order of their paths, and
    /// must be newer than `deletion`.
    public void startCompactedColumn(byte[] path, int length, DeletionTime deletion)
    {
        try
        {
            partitionWriter.startColumn(path, length, deletion);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    public void addCompactedElement(PackedCells.Reader cell)
    {
        try
        {
            partitionWriter.addElement(cell);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Adds an element with a serialized path.
    public void addCompactedElement(ByteBuffer path, CellData<?, ?> cell)
    {
        try
        {
            partitionWriter.addElement(path, cell);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Adds an element that is at `path[0, length)` in the trie.
    public void addCompactedElement(byte[] path, int length, CellData<?, ?> cell)
    {
        try
        {
            partitionWriter.addElement(path, length, cell);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Whether elements can be added to the last column with [#addCompactedElements].
    public boolean canAddCompactedElements()
    {
        return partitionWriter.canAddElements();
    }

    /// Adds the elements that `cells` copies from an sstable that passes [#canCopyPartitionsOf], which are all those below
    /// `path[0, length)`.
    public void addCompactedElements(byte[] path, int length, LiveRowCopy cells)
    {
        try
        {
            partitionWriter.addElements(path, length, cells);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Adds a row to the partition started with [#startCompactedPartition], with the cells that `cells` copies from an sstable
    /// that passes [#canCopyPartitionsOf].
    public void addCompactedRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells)
    {
        try
        {
            partitionWriter.completeRow();
            liveStats.addRow(path, length, liveness, cells, writeMetadata.comparator);
            partitionWriter.addLiveRow(path, length, liveness, cells);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Completes the last row of the partition started with [#startCompactedPartition], after which [#compactedRowCount] and
    /// [#compactedDeletions] have all of it.
    public void completeCompactedRows()
    {
        try
        {
            partitionWriter.completeRow();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    public int compactedRowCount()
    {
        return partitionWriter.rowCount();
    }

    /// What was added to the deletion branch of the partition started with [#startCompactedPartition], or null if nothing was.
    @Nullable
    public RangeTrie<TrieTombstoneMarker> compactedDeletions()
    {
        return partitionWriter.deletions();
    }

    /// What adds deletions to the partition started with [#startCompactedPartition].
    public InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> compactedDeletionMutator()
    {
        return partitionWriter.deletionMutator();
    }

    /// Completes the partition started with [#startCompactedPartition] with the given root content and deletion
    /// branch.
    public void finishCompactedPartition(TrieTablePartitionData partitionData,
                                         @Nullable RangeTrie<TrieTombstoneMarker> deletionBranch,
                                         boolean hasOnDiskCellMarkers)
    {
        checkState(activeKey != null, "No partition is being written");
        try
        {
            if (deletionBranch != null)
            {
                try (RangeCursor<TrieTombstoneMarker> cursor = deletionBranch.cursor(Direction.FORWARD))
                {
                    collectDeletionBranchStats(cursor, writeMetadata.comparator);
                }
            }
            if (hasOnDiskCellMarkers)
                setHasOnDiskCellMarkers();
            DecoratedKey key = activeKey;
            long frameStart = activeFrameStart;
            long root = finishPartition(partitionData, deletionBranch);
            clearActive();
            maybeCompleteEarlyOpen();
            observeLater(key, frameStart, root);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Returns the position of the root of the partition.
    private long finishPartition(TrieTablePartitionData partitionData, @Nullable RangeTrie<TrieTombstoneMarker> deletionBranch) throws IOException
    {
        partitionWriter.completeRow();
        boolean hasDeletionBranch = deletionBranch != null || partitionWriter.deletions() != null;
        int columnDeletions = partitionWriter.columnDeletionCount();
        if (hasDeletionBranch || columnDeletions > 0)
            liveSummary.addDeletions();
        if (partitionWriter.hasMovedElements())
            setHasOnDiskCellMarkers();
        partitionData = partitionData.withContent(partitionWriter.rowCount(), columnDeletions > 0, hasDeletionBranch, 2 * columnDeletions);
        TrieTablePartitionData summarized = partitionData.withLiveSummary(liveSummary.finish(partitionEncodingStats));
        long root = partitionWriter.finish(summarized, deletionBranch);
        endFrame(activeKey, activeFrameStart, root, summarized);
        return root;
    }

    /// Whether a partition is started and not yet finished or aborted.
    public boolean isWritingPartition()
    {
        return activeKey != null;
    }

    /// Drops the partition started with [#startCompactedPartition].
    public void abortCompactedPartition()
    {
        checkState(activeKey != null, "No partition is being written");
        partitionWriter.abort();
        long dataFlushed = dataWriter.getLastFlushOffset();
        dataWriter.resetAndTruncate(activeFrameMark);
        afterTruncation(dataFlushed, partitionsWriter.getLastFlushOffset());
        liveStats.start();
        clearActive();
        maybeCompleteEarlyOpen();
    }

    /// Brings the flushed length of `Data.db` back to that of the truncated file. If a file was truncated below what was flushed,
    /// a reader opened early may have cached the part that is rewritten, so the handles opened from now on use a fresh
    /// id in the chunk cache, as [org.apache.cassandra.io.sstable.format.bti.BtiTableWriter] does.
    private void afterTruncation(long dataFlushedBefore, long partitionsFlushedBefore)
    {
        dataFlushedTo = dataWriter.getLastFlushOffset();
        if (dataFlushedTo < dataFlushedBefore)
        {
            invalidateChunkCache(Components.DATA);
            lastEarlyOpenDataLength = 0;
        }
        if (partitionsWriter.getLastFlushOffset() < partitionsFlushedBefore)
        {
            invalidateChunkCache(Components.PARTITION_INDEX);
            lastEarlyOpenPartitionsLength = 0;
        }
    }

    /// Makes the handles of `component` opened from now on use a fresh id in the chunk cache. The handles already open
    /// keep theirs.
    private void invalidateChunkCache(Component component)
    {
        if (chunkCache != null)
            chunkCache.invalidateFile(descriptor.fileFor(component));
    }

    private void clearActive()
    {
        activeKey = null;
        activeFrameStart = -1;
        activeFrameMark = null;
        activeOpenMarker = null;
        activeObserverRows = null;
    }

    /// Whether [#copyPartition] can copy the partitions of `source`: their content is numbered as this writer's.
    public boolean canCopyPartitionsOf(TrieTableReader source)
    {
        return !source.needsSchemaNormalization(writeMetadata)
               && source.header.columns().equals(header.columns())
               && Arrays.equals(source.footer().staticIndexes, staticIndexes)
               && Arrays.equals(source.footer().regularIndexes, regularIndexes);
    }

    /// Copies what is below the root of the partition `key` of the sstable `scan` reads, whose root is at `sourceRoot` and has
    /// its children at `sourceChildrenEnd`, and writes a new root, whose stats are encoded against those of this sstable. The
    /// sstable must pass [#canCopyPartitionsOf], and the partition must have a [LiveSummary] and nothing to purge. The
    /// frame is checked as it is copied, for which the scan must be a [verifying][TrieTableReader#openVerifyingScan] one.
    public void copyPartition(DecoratedKey key, TrieTableReader.Scan scan, long sourceRoot, long sourceChildrenEnd,
                              DeletionAwareTrie<Object, TrieTombstoneMarker> sourcePartition, TrieTablePartitionData partitionData)
    {
        checkState(activeKey == null, "A partition is being written");
        checkArgument(scan.isVerifying(), "The scan does not check all that it reads");
        checkKeyOrder(key);
        TrieTableReader source = scan.reader();
        if (sourceRoot <= 0)
            throw source.corrupt(new CorruptSSTableException(new IOException("Invalid TrieTable partition root position " + sourceRoot),
                                                             source.dataFileHandle().path()));
        long frameStart = beginFrame();
        FrameTrailer sourceTrailer = FrameTrailer.of(source.dataFileHandle());
        CRC32C checksum = sourceTrailer.hasChecksum ? new CRC32C() : null;
        try (FileDataInput in = scan.data().createReader())
        {
            collectCopiedPartitionStats(sourcePartition, partitionData.liveSummary, partitionData.encodingStats);
            in.seek(sourceRoot);
            long sourceStart = sourceTrailer.readStart(in, sourceRoot);
            long frameLength = sourceRoot - sourceStart;
            long branchLength = sourceChildrenEnd - sourceStart;
            if (branchLength <= 0 || branchLength >= frameLength)
                throw new IOException("Invalid TrieTable partition frame trailer at " + sourceRoot);
            in.seek(sourceStart);
            int bufferLength = (int) Math.min(frameLength, 1 << 16);
            if (copyBuffer.length < bufferLength)
                copyBuffer = new byte[Math.min(bufferLength * 2, 1 << 16)];
            byte[] buffer = copyBuffer;
            for (long copied = 0; copied < frameLength; )
            {
                int chunk = (int) Math.min(frameLength - copied, bufferLength);
                in.readFully(buffer, 0, chunk);
                if (checksum != null)
                    checksum.update(buffer, 0, chunk);
                if (copied < branchLength)
                    writeCopied(buffer, (int) Math.min(chunk, branchLength - copied));
                copied += chunk;
            }
            sourceTrailer.check(in, sourceStart, sourceRoot, checksum);
        }
        catch (IOException | CorruptSSTableException e)
        {
            throw source.corrupt(e);
        }
        try
        {
            encodeAgainst(key, partitionData.encodingStats);
            long root = partitionWriter.writeRootOfCopy(partitionData);
            endFrame(key, frameStart, root, partitionData);
            observeLater(key, frameStart, root);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Collects the statistics of a partition from its summary where that has them.
    private void collectCopiedPartitionStats(DeletionAwareTrie<Object, TrieTombstoneMarker> partition, LiveSummary summary, EncodingStats encodingStats)
    {
        if (summary.hasExpiring())
        {
            collectPartitionStats(partition, writeMetadata.comparator);
            return;
        }
        metadataCollector.updateLivePartition(encodingStats.minTimestamp,
                                              summary.maxTimestamp,
                                              summary.cellCount,
                                              summary.columnCount,
                                              summary.rowCountIncludingStatic());
        if (writeMetadata.comparator.size() == 0)
        {
            metadataCollector.updateClusteringValues(Clustering.EMPTY);
            return;
        }
        // The first or the last regular row can be the only one that extends the bounds.
        metadataCollector.updateClusteringValues(clusteringOfFirstRow(partition, Direction.FORWARD));
        if (summary.rowCount > 1)
            metadataCollector.updateClusteringValues(clusteringOfFirstRow(partition, Direction.REVERSE));
    }

    private Clustering<?> clusteringOfFirstRow(DeletionAwareTrie<Object, TrieTombstoneMarker> partition, Direction direction)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partition.cursor(direction))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            Object content = cursor.advanceToContent(path);
            while (content != null)
            {
                if (content instanceof LivenessInfo && !TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos))
                    return clusteringOf(writeMetadata.comparator, path.keyBytes, path.keyPos);
                content = cursor.advanceToContent(path);
            }
        }
        throw new IllegalStateException("No row in a partition with a summary");
    }

    private void writeCopied(byte[] buffer, int length)
    {
        try
        {
            dataOut.write(buffer, 0, length);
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
            if (!startPartition(partition.partitionKey(), partition.partitionLevelDeletion(), partition.stats()))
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
        catch (RuntimeException | Error e)
        {
            if (activeKey != null)
                abortCompactedPartition();
            throw e;
        }
    }

    @Override
    public boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion) throws IOException
    {
        return startPartition(key, partitionLevelDeletion, header.stats());
    }

    private boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion, EncodingStats encodingStats) throws IOException
    {
        checkState(activeKey == null, "A partition is already being written");
        if (key.getKey().remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
        {
            logger.error("Key size {} exceeds maximum of {}, skipping row", key.getKey().remaining(), FBUtilities.MAX_UNSIGNED_SHORT);
            return false;
        }
        checkKeyOrder(key);
        notifyObserversOfWrittenPartitions();

        activeFrameMark = dataWriter.mark();
        activeKey = key;
        activeFrameStart = beginFrame();
        encodeAgainst(key, encodingStats);
        activeFlags = 0;
        activeHasMaxDelTs = false;
        activeMaxDelTs = Long.MIN_VALUE;
        activeTombstoneCount = 0;
        activeOpenMarker = null;
        activeObserverRows = observers.isEmpty() ? null : new ArrayList<>();

        metadataCollector.updatePartitionDeletion(partitionLevelDeletion);
        if (!partitionLevelDeletion.isLive())
        {
            activeFlags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            recordActiveDeletionTs(partitionLevelDeletion.markedForDeleteAt());
            partitionWriter.addDeletion(RangeTrie.branch(ByteComparable.EMPTY,
                                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                         TrieTombstoneMarker.covering(partitionLevelDeletion, TrieTombstoneMarker.Kind.PARTITION)));
            ++activeTombstoneCount;
        }
        return true;
    }

    @Override
    public void addUnfiltered(Unfiltered unfiltered) throws IOException
    {
        checkNotNull(activeKey, "addUnfiltered called without startPartition");
        if (unfiltered.isRow())
        {
            Row row = (Row) unfiltered;
            if (row.isStatic())
            {
                if (!row.isEmpty())
                    collectAndTrackRow(row, true, addRow(row));
            }
            else
            {
                boolean hasLiveContent = addRow(row);
                metadataCollector.updateClusteringValues(row.clustering());
                collectAndTrackRow(row, false, hasLiveContent);
            }
        }
        else
        {
            RangeTombstoneMarker marker = (RangeTombstoneMarker) unfiltered;
            addRangeTombstoneMarker(marker);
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

    /// Writes the row and returns whether it is in the live trie, i.e. it is not only a deletion.
    private boolean addRow(Row row) throws IOException
    {
        TrieBackedRow trieRow;
        if (row instanceof TrieBackedRow
            && ((TrieBackedRow) row).usesColumnIdsOf(writeMetadata)
            && !((TrieBackedRow) row).hasOnDiskCellOrColumnMarkers())
            trieRow = (TrieBackedRow) row;
        else
            trieRow = TrieBackedRow.from(writeMetadata, row);

        DeletionAwareTrie<Object, TrieTombstoneMarker> rowTrie = trieRow.trie();
        byte[] clustering = ByteSourceInverse.readBytes(writeMetadata.comparator.asByteComparable(row.clustering())
                                                                               .asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
        // The deletions of a row are at its root.
        RangeTrie<TrieTombstoneMarker> deletionBranch = null;
        if (rowTrie.hasDeletionBranchAtRoot())
            deletionBranch = rowTrie.deletionBranchAtRoot().prefixedBy(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, clustering));
        int rowsBefore = partitionWriter.rowCount();
        deletionBranch = partitionWriter.addLive(clustering, clustering.length, rowTrie.contentOnlyTrie(), deletionBranch, true);
        if (deletionBranch != null)
            partitionWriter.addDeletion(deletionBranch);
        if (!row.deletion().isLive())
            ++activeTombstoneCount;

        if (activeObserverRows != null)
        {
            Clustering<?> rowClustering = row.clustering();
            new TrieBackedPartition.RowWalker()
            {
                @Override
                protected void onPartition(byte[] path, int keyLength)
                {
                }

                @Override
                protected void onRow(byte[] path, int rowStart, int rowEnd)
                {
                    activeObserverRows.add(TrieBackedRow.create(writeMetadata, rowClustering, rowTrie()));
                }
            }.walk(rowTrie);
            if (dataWriter.getLastFlushOffset() - activeFrameStart > MAX_HELD_ROWS_BYTES)
                activeObserverRows = null;
        }
        return partitionWriter.rowCount() > rowsBefore;
    }

    private void addRangeTombstoneMarker(RangeTombstoneMarker marker)
    {
        if (activeOpenMarker != null)
        {
            DeletionTime deletionTime = activeOpenMarker.openDeletionTime(false);
            assert deletionTime.equals(marker.closeDeletionTime(false));
            ByteComparable start = writeMetadata.comparator.asByteComparable(activeOpenMarker.clustering());
            ByteComparable end = writeMetadata.comparator.asByteComparable(marker.clustering());
            partitionWriter.addDeletion(RangeTrie.range(start, true, end, false,
                                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                        TrieTombstoneMarker.covering(deletionTime, TrieTombstoneMarker.Kind.RANGE)));
            // Only one side of a range is counted, to match DeletionInfo.rangeCount.
            ++activeTombstoneCount;
            activeOpenMarker = marker.isOpen(false) ? marker : null;
        }
        else
        {
            assert marker.isOpen(false);
            activeOpenMarker = marker;
        }
    }

    /// Collects the statistics of a row. Like the other ways of writing, only rows with live content are counted.
    private void collectAndTrackRow(Row row, boolean isStatic, boolean countRow)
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
                if (cdel.markedForDeleteAt() != Long.MIN_VALUE)
                {
                    metadataCollector.update(cdel);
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
        if (countRow)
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
    public AbstractRowIndexEntry endPartition() throws IOException
    {
        checkNotNull(activeKey, "endPartition called without startPartition");
        checkState(activeOpenMarker == null, "Range tombstone left open at the end of partition %s", activeKey);
        DecoratedKey key = activeKey;
        long frameStart = activeFrameStart;
        List<Row> observerRows = activeObserverRows;
        TrieTablePartitionData partitionData = new TrieTablePartitionData(activeFlags,
                                                                          partitionWriter.rowCount(),
                                                                          activeTombstoneCount,
                                                                          partitionWriter.deletionBoundaryCount(),
                                                                          activeMaxDelTs);
        long root = finishPartition(partitionData, null);
        clearActive();
        maybeCompleteEarlyOpen();

        // Observers only see partitions once written, so that resetAndTruncate() never leaves them rows it removed.
        if (!observers.isEmpty())
        {
            if (observerRows != null)
            {
                notifyObserversOfPartition(key, frameStart);
                for (Row row : observerRows)
                    notifyObservers(row);
            }
            else
            {
                notifyObserversOfWrittenRows(Collections.singletonList(new WrittenPartition(key, frameStart, root)));
            }
        }
        return new TrieTableReader.TrieRowIndexEntry(frameStart);
    }

    /// A partition for the observers.
    private static final class WrittenPartition
    {
        private final DecoratedKey key;
        private final long frameStart;
        private final long root;

        private WrittenPartition(DecoratedKey key, long frameStart, long root)
        {
            this.key = key;
            this.frameStart = frameStart;
            this.root = root;
        }
    }

    /// Has the rows of a partition that is written given to the observers, with those of others once there is enough to read
    /// back.
    private void observeLater(DecoratedKey key, long frameStart, long root)
    {
        if (observers.isEmpty())
            return;
        unobservedPartitions.add(new WrittenPartition(key, frameStart, root));
        if (dataWriter.position() - unobservedPartitions.get(0).frameStart >= MAX_HELD_ROWS_BYTES)
            notifyObserversOfWrittenPartitions();
    }

    /// Gives the observers the rows of the partitions that [#observeLater] has kept.
    private void notifyObserversOfWrittenPartitions()
    {
        if (unobservedPartitions.isEmpty())
            return;
        try
        {
            notifyObserversOfWrittenRows(unobservedPartitions);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, getFilename());
        }
        finally
        {
            unobservedPartitions.clear();
        }
    }

    @Override
    public void onSSTableWriterSwitched()
    {
        notifyObserversOfWrittenPartitions();
        super.onSSTableWriterSwitched();
    }

    private void notifyObservers(Row row)
    {
        for (SSTableFlushObserver observer : observers)
            notifyRow(observer, row);
    }

    private void notifyObserversOfPartition(DecoratedKey key, long frameStart)
    {
        for (SSTableFlushObserver observer : observers)
            observer.startPartition(key, frameStart, frameStart);
    }

    /// Gives the observers `partitions` and their rows, reading them back from what is written.
    private void notifyObserversOfWrittenRows(List<WrittenPartition> partitions) throws IOException
    {
        ByteBuffer unflushed = dataWriter.unflushedContent();
        long flushedLength = dataWriter.position() - unflushed.remaining();
        // Nothing can be opened before the first flush.
        boolean isFlushed = flushedLength > 0;
        try (CompressionMetadata compressionMetadata = isFlushed && compression ? ((CompressedSequentialWriter) dataWriter).open(flushedLength) : null;
             FileHandle flushed = !isFlushed ? null
                                             : StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA)
                                                                       .withCompressionMetadata(compressionMetadata)
                                                                       .withCrcCheckChance(crcCheckChanceSupplier)
                                                                       .bufferSize(WrittenDataRebufferer.BLOCK_SIZE)
                                                                       .withLengthOverride(flushedLength)
                                                                       .complete();
             RandomAccessReader reader = isFlushed ? flushed.createReader() : null)
        {
            WrittenDataRebufferer written = new WrittenDataRebufferer(reader, flushedLength, unflushed);
            for (WrittenPartition partition : partitions)
            {
                notifyObserversOfPartition(partition.key, partition.frameStart);
                new TrieBackedPartition.RowWalker()
                {
                    @Override
                    protected void onPartition(byte[] path, int keyLength)
                    {
                    }

                    @Override
                    protected void onRow(byte[] path, int rowStart, int rowEnd)
                    {
                        Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(writeMetadata.comparator, path, rowStart, rowEnd);
                        notifyObservers(TrieBackedRow.toBTreeRow(writeMetadata, clustering, rowTrie(), null));
                    }
                }.walk(TrieTableReader.openPartitionTrie(written, partition.root, header, writeMetadata, descriptor));
            }
        }
    }

    @Override
    public void mark()
    {
        checkState(activeKey == null, "mark() cannot be called while a partition is being written");
        notifyObserversOfWrittenPartitions();
        dataMark = dataWriter.mark();
        partitionsMark = partitionIndex.mark();
        markedPartitionCount = partitionCount;
        markedDataLength = dataLength;
        markedFirst = first;
        markedLast = last;
        markedHasMaxDelTs = hasMaxDeletionOrExpiringTs;
        markedMaxDelTs = maxDeletionOrExpiringTs;
        markedFormatFlags = formatFlags;
    }

    @Override
    public void resetAndTruncate()
    {
        if (activeKey != null)
            partitionWriter.abort();
        // Before truncating, which flushes what is buffered and could complete the open.
        if (pendingEarlyOpen != null && pendingEarlyOpen.partitionCount > markedPartitionCount)
            pendingEarlyOpen = null;
        long dataFlushed = dataWriter.getLastFlushOffset();
        long partitionsFlushed = partitionsWriter.getLastFlushOffset();
        dataWriter.resetAndTruncate(dataMark);
        partitionIndex.resetAndTruncate(partitionsMark);
        unobservedPartitions.clear();
        afterTruncation(dataFlushed, partitionsFlushed);
        if (activeKey != null)
            clearActive();
        lastEarlyOpenCount = Math.min(lastEarlyOpenCount, markedPartitionCount);
        partitionCount = markedPartitionCount;
        dataLength = markedDataLength;
        first = markedFirst;
        last = markedLast;
        hasMaxDeletionOrExpiringTs = markedHasMaxDelTs;
        maxDeletionOrExpiringTs = markedMaxDelTs;
        formatFlags = markedFormatFlags;
        liveStats.start();
        maybeCompleteEarlyOpen();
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

    /// An early open waiting for `Data.db` to be flushed up to the length it needs.
    private static final class EarlyOpen
    {
        final Consumer<SSTableReader> callWhenReady;
        final long root;
        final ByteBuffer partitionsTail;
        final long partitionsCutoff;
        final long dataLength;
        final long partitionCount;
        final DecoratedKey last;
        final TrieTablePartitionIndex.Samples samples;

        EarlyOpen(Consumer<SSTableReader> callWhenReady, long root, ByteBuffer partitionsTail, long partitionsCutoff,
                  long dataLength, long partitionCount, DecoratedKey last, TrieTablePartitionIndex.Samples samples)
        {
            this.callWhenReady = callWhenReady;
            this.root = root;
            this.partitionsTail = partitionsTail;
            this.partitionsCutoff = partitionsCutoff;
            this.dataLength = dataLength;
            this.partitionCount = partitionCount;
            this.last = last;
            this.samples = samples;
        }
    }

    /// Opens a reader of the partitions written so far once `Data.db` is flushed far enough. The part of the index that
    /// is not written yet is given to the reader from memory.
    @Override
    public void openEarly(Consumer<SSTableReader> doWhenReady)
    {
        if (footerWritten || activeKey != null || pendingEarlyOpen != null)
            return;
        long count = partitionIndex.count();
        if (count == 0 || count == lastEarlyOpenCount)
            return;
        try (DataOutputBuffer tail = new DataOutputBuffer())
        {
            long root = partitionIndex.writeTail(tail);
            pendingEarlyOpen = new EarlyOpen(doWhenReady,
                                             root,
                                             tail.asNewBuffer(),
                                             partitionIndex.flushedPosition(),
                                             dataLength,
                                             count,
                                             last,
                                             partitionIndex.samplesSoFar());
            lastEarlyOpenCount = count;
        }
        catch (IOException e)
        {
            // The tail is written to memory.
            throw new AssertionError(e);
        }
        maybeCompleteEarlyOpen();
    }

    private void maybeCompleteEarlyOpen()
    {
        EarlyOpen open = pendingEarlyOpen;
        // Complete only between partitions so a compressed chunk covered by the early reader cannot be truncated if
        // the next partition aborts.
        if (open == null || activeKey != null || dataFlushedTo < open.dataLength)
            return;
        pendingEarlyOpen = null;
        TrieTableFooter footer = footerBuilder().rootPosition(open.root)
                                                .partitionCount(open.partitionCount)
                                                .dataLength(open.dataLength)
                                                .keys(first.getKey(), open.last.getKey())
                                                .build();
        // Data.db is opened up to where it is flushed rather than where the last partition ends: compressed, that is
        // the end of a chunk, which a reader then never caches cut at its length.
        SSTableReader reader = openReader(OpenReason.EARLY, dataFlushedTo, footer, open.samples, open.partitionsTail, open.partitionsCutoff, first, open.last);
        open.callWhenReady.accept(reader);
    }

    @Override
    public SSTableReader openFinalEarly()
    {
        finishFilesIfNeeded();
        dataWriter.sync();
        return openFinal(OpenReason.EARLY);
    }

    @Override
    public void openResult(@Nullable StorageHandler storageHandler)
    {
        txnProxy.openResult(storageHandler);
    }

    private TrieTableFooter.Builder footerBuilder()
    {
        return TrieTableFooter.builder()
                              .formatFlags(formatFlags)
                              .columnIndexes(staticIndexes, regularIndexes)
                              .maxDeletionOrExpiringTimestamp(hasMaxDeletionOrExpiringTs, maxDeletionOrExpiringTs);
    }

    private void finishFilesIfNeeded()
    {
        if (footerWritten)
            return;
        checkState(activeKey == null, "A partition is still being written");
        notifyObserversOfWrittenPartitions();
        pendingEarlyOpen = null;
        try
        {
            writtenFooter = partitionIndex.complete(footerBuilder().dataLength(dataLength)
                                                                   .keys(first != null ? first.getKey() : null,
                                                                         last != null ? last.getKey() : null));
            partitionsWriter.sync();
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

        finishFilesIfNeeded();
        TrieTablePartitionIndex.Samples samples = partitionIndex.samplesSoFar();
        return openReader(openReason, NO_LENGTH_OVERRIDE, writtenFooter, samples, null, 0, first, last);
    }

    private SSTableReader openReader(OpenReason openReason,
                                     long dataLengthOverride,
                                     TrieTableFooter footer,
                                     TrieTablePartitionIndex.Samples samples,
                                     @Nullable ByteBuffer partitionsTail,
                                     long partitionsCutoff,
                                     DecoratedKey firstKey,
                                     DecoratedKey lastKey)
    {
        if (maxDataAge < 0)
            maxDataAge = Clock.Global.currentTimeMillis();

        IFilter filterCopy = null;
        FileHandle dataFile = null;
        FileHandle partitionsFile = null;
        try
        {
            TrieTableReader.Builder builder = unbuildTo(new TrieTableReader.Builder(descriptor), true)
                                              .setMaxDataAge(maxDataAge)
                                              .setSerializationHeader(header)
                                              .setOpenReason(openReason)
                                              .setFooter(footer)
                                              .setSamples(samples)
                                              .setPartitionsTail(partitionsTail, partitionsCutoff);
            Map<MetadataType, MetadataComponent> finalMetadata = finalizeMetadata();
            StatsMetadata statsMetadata = (StatsMetadata) finalMetadata.get(MetadataType.STATS);
            builder.setStatsMetadata(statsMetadata);
            builder.setCompactionMetadata(Optional.ofNullable((CompactionMetadata) finalMetadata.get(MetadataType.COMPACTION)));

            dataFile = openDataFile(dataLengthOverride, statsMetadata);
            partitionsFile = openPartitionsFile();
            if (dataLengthOverride != NO_LENGTH_OVERRIDE)
            {
                isolateIfLastChunkPartial(dataFile, Components.DATA);
                isolateIfLastChunkPartial(partitionsFile, Components.PARTITION_INDEX);
            }
            filterCopy = bloomFilter != null ? bloomFilter.sharedCopy() : FilterFactory.AlwaysPresent;

            return builder.setFirst(firstKey)
                          .setLast(lastKey)
                          .setDataFile(dataFile)
                          .setPartitionsFile(partitionsFile)
                          .setFilter(filterCopy)
                          .build(owner().orElse(null), true, true);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, filterCopy, dataFile, partitionsFile);
            JVMStabilityInspector.inspectThrowable(ex);
            throw ex;
        }
    }

    /// Makes the handles opened after `file`, a handle of a reader opened early, use a fresh id in the chunk cache if
    /// the last chunk of `file` is partial: that reader can cache the chunk cut at its length at any time, also after
    /// a handle opened later invalidated it.
    private void isolateIfLastChunkPartial(FileHandle file, Component component)
    {
        int chunkSize = file.rebuffererFactory().chunkSize();
        if (chunkSize > 0 && file.dataLength() % chunkSize != 0)
            invalidateChunkCache(component);
    }

    private FileHandle openPartitionsFile()
    {
        partitionsFileBuilder.withLengthOverride(partitionsWriter.getLastFlushOffset());
        FileHandle partitionsFile = partitionsFileBuilder.complete();
        try
        {
            // A chunk read by an earlier early-open reader may have been cached while partly written.
            if (lastEarlyOpenPartitionsLength != 0 && partitionsFile.dataLength() > lastEarlyOpenPartitionsLength)
                partitionsFile.rebuffererFactory().invalidateIfCached(lastEarlyOpenPartitionsLength);
            lastEarlyOpenPartitionsLength = partitionsFile.dataLength();
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, partitionsFile);
            throw ex;
        }
        return partitionsFile;
    }

    private FileHandle openDataFile(long lengthOverride, StatsMetadata statsMetadata)
    {
        int dataBufferSize = ioOptions.diskOptimizationStrategy.bufferSize(
            statsMetadata.estimatedPartitionSize.percentile(ioOptions.diskOptimizationEstimatePercentile));
        CompressionMetadata compressionMetadata = null;
        if (compression)
            compressionMetadata = ((CompressedSequentialWriter) dataWriter).open(lengthOverride);
        FileHandle dataFile;
        try
        {
            FileHandle.Builder b = dataFileBuilder.mmapped(ioOptions.defaultDiskAccessMode)
                                                  .withMmappedRegionsCache(mmappedRegionsCache)
                                                  .withChunkCache(chunkCache)
                                                  .bufferSize(dataBufferSize)
                                                  .withCrcCheckChance(crcCheckChanceSupplier)
                                                  .withLengthOverride(lengthOverride);
            if (compressionMetadata != null)
                b.withCompressionMetadata(compressionMetadata);
            else
                b.withCrcFile(DataComponent.completeCrcFile(dataWriter));
            dataFile = b.complete();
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
        try
        {
            // A chunk read by an earlier early-open reader may have been cached while partly written.
            if (lastEarlyOpenDataLength != 0 && dataFile.dataLength() > lastEarlyOpenDataLength)
                dataFile.rebuffererFactory().invalidateIfCached(lastEarlyOpenDataLength);
            lastEarlyOpenDataLength = dataFile.dataLength();
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, dataFile);
            throw ex;
        }
        return dataFile;
    }

    @Override
    protected TransactionalProxy txnProxy()
    {
        return new TrieTransactionalProxy(() -> FBUtilities.immutableListWithFilteredNulls(partitionsWriter, dataWriter));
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
            finishFilesIfNeeded();
            super.doPrepare();
        }

        @Override
        protected Throwable doPostCleanup(Throwable accumulate)
        {
            accumulate = Throwables.close(accumulate, partitionWriter, partitionIndex, bloomFilter, partitionsEncryption);
            bloomFilter = null;
            return super.doPostCleanup(accumulate);
        }
    }

    public static class Builder extends SSTableWriter.Builder<TrieTableWriter, Builder>
    {
        private MmappedRegionsCache mmappedRegionsCache;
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

        public Builder setOperationType(OperationType operationType)
        {
            this.operationType = operationType;
            return this;
        }

        @Override
        public Builder addDefaultComponents(Collection<Index.Group> indexGroups)
        {
            super.addDefaultComponents(indexGroups);
            addComponents(ImmutableSet.of(Components.PARTITION_INDEX));
            if (getTableMetadataRef().getLocal().params.bloomFilterFpChance < 1.0)
                addComponents(ImmutableList.of(Components.FILTER));
            return this;
        }

        @Override
        protected TrieTableWriter buildInternal(LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
        {
            // The partition index is part of every TrieTable sstable.
            if (!getComponents().contains(Components.PARTITION_INDEX))
                addComponents(ImmutableSet.of(Components.PARTITION_INDEX));
            return new TrieTableWriter(this, lifecycleNewTracker, owner);
        }
    }
}
