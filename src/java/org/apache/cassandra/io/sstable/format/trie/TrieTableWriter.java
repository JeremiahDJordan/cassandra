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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.PackedCells;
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
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.index.Index;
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
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.File;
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
/// 1. [#appendTrie(TrieBackedPartition)] flushes the partitions of a [TrieMemtable] one after the other.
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
/// columns in the footer with it. Only a trie whose columns have other numbers changes that, if it is written first.
public class TrieTableWriter extends SSTableWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableWriter.class);

    /// How much of a partition is flushed when its rows are no longer held for the observers.
    @VisibleForTesting
    static final int MAX_HELD_ROWS_BYTES = 1 << 20;

    /// How much of the data whose rows the observers have not been given yet is held. A partition that is larger is read back.
    private static final int MAX_UNOBSERVED_BYTES = 16 * MAX_HELD_ROWS_BYTES;

    private TableMetadata writeMetadata;
    private final boolean isInternalKeyspace;
    private final SequentialWriter dataWriter;
    private final FileHandle.Builder dataFileBuilder = StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA);
    private final SequentialWriter partitionsWriter;
    /// The metadata [#partitionsFileBuilder] opens `Partitions.db` with if it is encrypted.
    @Nullable
    private final CompressionMetadata partitionsEncryption;
    private final FileHandle.Builder partitionsFileBuilder;
    private final TrieTablePartitionIndex.Writer partitionIndex;
    private final TrieTablePartitionWriter partitionWriter;
    private final Supplier<Double> crcCheckChanceSupplier;
    private final LiveStats liveStats = new LiveStats();
    private final TrieTableSerDe.ContentSerDe contentSerDe;
    private final TrieTableSerDe.MarkerSerDe markerSerDe;
    /// The table of the last partition given to [#appendTrie(TrieBackedPartition)], and whether its columns have the numbers that they have
    /// in this sstable.
    @Nullable
    private TableMetadata trieMetadata;
    private boolean isNumberedAsTrie;
    /// The last header given to [#hasColumnsOf], and whether this sstable has its columns.
    @Nullable
    private SerializationHeader comparedHeader;
    private boolean hasComparedColumns;
    private IFilter bloomFilter;

    private int[] staticIndexes;
    private int[] regularIndexes;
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
    private DeletionTime activePartitionDeletion = DeletionTime.LIVE;
    private RangeTombstoneMarker activeOpenMarker;
    private boolean lastPartitionHadRangeTombstone;
    /// The rows of the partition being appended, for the observers. Null if there are none or the partition is too large.
    @Nullable
    private List<Row> activeObserverRows;
    /// The partitions written by a trie compaction whose rows the observers have not been given yet.
    private final List<WrittenPartition> unobservedPartitions = new ArrayList<>();
    /// What was flushed of the data that these partitions and the one being written are in, or -1 as its start if some of it was
    /// not kept.
    private final DataOutputBuffer unobservedData = new DataOutputBuffer(0);
    private long unobservedDataStart;
    /// Whether the observers will need the partition being written.
    private boolean keepsFrame;

    // Mark state for resetAndTruncate().
    private DataPosition dataMark;
    private TrieTablePartitionIndex.Mark partitionsMark;
    private long markedPartitionCount;
    private long markedDataLength;
    private DecoratedKey markedFirst;
    private DecoratedKey markedLast;
    private boolean markedHasMaxDelTs;
    private long markedMaxDelTs = Long.MIN_VALUE;

    // Early open: the flushed length of the data file, and the open waiting for it.
    private long dataFlushedTo;
    private EarlyOpen pendingEarlyOpen;
    private long lastEarlyOpenCount;
    private long lastEarlyOpenDataLength;
    private long lastEarlyOpenPartitionsLength;

    public TrieTableWriter(Builder builder, LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
    {
        super(builder, lifecycleNewTracker, owner);

        // Observers that locate rows by their position in the data file cannot be used with trie SSTables.
        for (SSTableFlushObserver observer : observers)
        {
            if (observer.requiresDataFilePosition())
            {
                UnsupportedOperationException ex = new UnsupportedOperationException(
                    "TrieTable SSTable format does not support flush observer " + observer.getClass().getSimpleName() + " on " + metadata.getLocal());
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
            pi = new TrieTablePartitionIndex.Writer(pw);
            this.dataWriter = dw;
            this.partitionsWriter = pw;
            this.partitionsEncryption = pe;
            this.bloomFilter = bf;
            this.partitionIndex = pi;
            this.contentSerDe = new TrieTableSerDe.ContentSerDe(header);
            this.markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
            // The live content of a partition is written first, and has what its deletions are encoded against.
            OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer =
                OnDiskTrieWriter.DataSerializer.compact((out, marker) -> markerSerDe.serialize(out, marker, contentSerDe.partitionStats()));
            partWriter = new TrieTablePartitionWriter(dw, contentSerDe, markerSerializer, liveStats, writeMetadata, columnsByIndex());
            this.partitionWriter = partWriter;
            dw.setPostFlushListener(position -> {
                dataFlushedTo = position;
                keepUnobservedData(position);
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

    /// The table metadata this writer encodes with, as it was when the writer was created unless [#appendTrie(TrieBackedPartition)]
    /// changed it.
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

    /// Whether [#appendTrie(TrieBackedPartition)] can be used, which gives the observers only the primary keys of the rows written.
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

    /// Writes a partition from its trie without converting it to rows, if the observers and the numbers of its columns allow that.
    @Override
    public void appendTrie(TrieBackedPartition partition)
    {
        checkState(activeKey == null, "A partition is already being written");
        TableMetadata metadata = partition.metadata();
        if (!isNumberedAs(metadata) && partitionCount == 0)
            numberColumnsAs(metadata);
        if (!isNumberedAs(metadata) || !supportsTrieWrite())
        {
            super.appendTrie(partition);
            return;
        }
        notifyObserversOfWrittenPartitions();
        DecoratedKey key = partition.partitionKey();
        checkKeyOrder(key);
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie = partition.trie();
        RangeTrie<TrieTombstoneMarker> deletionBranch = trie.hasDeletionBranchAtRoot() ? trie.deletionBranchAtRoot() : null;
        // Rows can also only have deletions.
        boolean notifiesRowsAsWritten = deletionBranch == null && !observers.isEmpty();
        try
        {
            activeKey = key;
            activeFrameStart = beginFrame(key);
            keepsFrame = false;
            if (notifiesRowsAsWritten)
            {
                notifyObserversOfPartition(key, 0, DeletionTime.LIVE);
                liveStats.keyToNotify = key;
            }
            RangeTrie<TrieTombstoneMarker> remaining = partitionWriter.addLive(ByteArrayUtil.EMPTY_BYTE_ARRAY, 0, trie.contentOnlyTrie(), deletionBranch);
            if (remaining != null && partitionWriter.deletions() != null)
            {
                partitionWriter.addDeletion(remaining);
                remaining = null;
            }
            if (partitionWriter.rowCount() == 0 && remaining == null && partitionWriter.deletions() == null)
            {
                // All of its data was of columns that the table does not have any more.
                partitionWriter.abort();
                liveStats.start();
                clearActive();
                return;
            }
            finishPartition(remaining);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
        finally
        {
            liveStats.keyToNotify = null;
        }
        if (!observers.isEmpty() && !notifiesRowsAsWritten)
            notifyObserversOfPrimaryKeys(key, trie, metadata, lastPartitionHadRangeTombstone);
        clearActive();
    }

    /// Whether the columns of `metadata` have the same numbers in this sstable.
    private boolean isNumberedAs(TableMetadata metadata)
    {
        if (metadata != trieMetadata)
        {
            trieMetadata = metadata;
            isNumberedAsTrie = Arrays.equals(staticIndexes, TrieSchemaNormalizer.staticColumnIndexesFor(metadata, header.columns().statics))
                               && Arrays.equals(regularIndexes, TrieSchemaNormalizer.regularColumnIndexesFor(metadata, header.columns().regulars));
        }
        return isNumberedAsTrie;
    }

    /// Numbers the columns as `metadata` does if that has all of them. A memtable also has numbers for dropped columns.
    private void numberColumnsAs(TableMetadata metadata)
    {
        int[] statics = TrieSchemaNormalizer.staticColumnIndexesFor(metadata, header.columns().statics);
        int[] regulars = TrieSchemaNormalizer.regularColumnIndexesFor(metadata, header.columns().regulars);
        if (Ints.contains(statics, TrieSchemaNormalizer.MISSING_COLUMN_INDEX) || Ints.contains(regulars, TrieSchemaNormalizer.MISSING_COLUMN_INDEX))
            return;
        writeMetadata = metadata;
        staticIndexes = statics;
        regularIndexes = regulars;
        partitionWriter.setColumns(metadata, columnsByIndex());
        isNumberedAsTrie = true;
    }

    private void notifyObserversOfPrimaryKeys(DecoratedKey key,
                                              DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie,
                                              TableMetadata sourceMetadata,
                                              boolean hadRangeTombstone)
    {
        DeletionTime partitionDeletion = partitionTrie.hasDeletionBranchAtRoot()
                                         ? TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(partitionTrie)
                                         : DeletionTime.LIVE;
        notifyObserversOfPartition(key, 0, partitionDeletion);
        if (hadRangeTombstone)
            notifyObserversOfRangeTombstone();
        new TrieBackedPartition.RowWalker()
        {
            @Override
            protected void onPartition(byte[] path, int keyLength)
            {
            }

            @Override
            protected void onRow(byte[] path, int rowStart, int rowEnd)
            {
                notifyObserversOfPrimaryKey(key, sourceMetadata.comparator, path, rowStart, rowEnd - rowStart);
            }
        }.walk(partitionTrie);
    }

    private void notifyObserversOfPrimaryKey(DecoratedKey key, ClusteringComparator comparator, byte[] path, int offset, int length)
    {
        Clustering<?> decoded = null;
        for (SSTableFlushObserver observer : observers)
        {
            if (observer.acceptsEncodedClusteringPath())
            {
                observer.addPrimaryKey(key, path, offset, length);
            }
            else
            {
                if (decoded == null)
                    decoded = TrieBackedPartition.clusteringFromPath(comparator, path, offset, offset + length);
                observer.addPrimaryKey(key, decoded);
            }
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

    private void checkKeyOrder(DecoratedKey key)
    {
        if (last != null && last.compareTo(key) >= 0)
            throw new AssertionError("Partitions must be written in strictly ascending order: last=" + last + ", current=" + key + " writing into " + getDataFile());
    }

    /// Starts the frame of the partition `key` and returns its position.
    private long beginFrame(DecoratedKey key)
    {
        contentSerDe.startPartition(key.getKey());
        liveStats.start();
        if (unobservedPartitions.isEmpty())
            clearUnobservedData();
        keepsFrame = !observers.isEmpty();
        return dataWriter.position();
    }

    /// Writes the trailer of the frame of the partition `key`, whose root has just been written, and adds the
    /// partition to the index and statistics.
    private void endFrame(DecoratedKey key, long frameStart, long root, TrieTablePartitionData partitionData) throws IOException
    {
        FrameTrailer.write(dataWriter, root - frameStart);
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

        partitionIndex.add(key, root);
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
    /// are counted. Also collects what the partition data has about the live content.
    private final class LiveStats implements TrieTablePartitionWriter.ContentStats
    {
        private final LiveSummary.Collector summary = new LiveSummary.Collector();
        private boolean inStaticRow;
        /// The flags of the partition data, and the maximum timestamp of what is deleted or expires.
        private int flags;
        private long maxDeletionOrExpiringTimestamp;
        /// The key of the partition whose rows the observers are told of as they are written, or null.
        @Nullable
        private DecoratedKey keyToNotify;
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
            inStaticRow = false;
            flags = 0;
            maxDeletionOrExpiringTimestamp = Long.MIN_VALUE;
            summary.start();
        }

        private void addDeletedOrExpiring(long timestamp, int flag)
        {
            flags |= flag | TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
            if (inStaticRow)
                flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            maxDeletionOrExpiringTimestamp = Math.max(maxDeletionOrExpiringTimestamp, timestamp);
        }

        private void addCell(CellData<?, ?> cell)
        {
            metadataCollector.update(cell);
            if (cell.isTombstone() || cell.isExpiring())
                addDeletedOrExpiring(cell.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING);
        }

        private void addCells(LivenessInfo times, int count)
        {
            metadataCollector.updateCells(times, count);
            if (times.isExpiring())
                addDeletedOrExpiring(times.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING);
        }

        void add(byte[] path, int length, Object content, ClusteringComparator comparator)
        {
            summary.add(path, length, content);
            if (content instanceof LivenessInfo)
            {
                if (inRow)
                    metadataCollector.updateColumnSetPerRow(rowColumns);
                inRow = true;
                inStaticRow = TrieBackedPartition.isExactStaticClusteringPath(path, 0, length);
                rowColumns = 0;
                complexPathLength = -1;
                LivenessInfo liveness = (LivenessInfo) content;
                if (!liveness.isEmpty())
                {
                    metadataCollector.update(liveness);
                    if (liveness.isExpiring())
                        addDeletedOrExpiring(liveness.timestamp(), TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING);
                }
                if (length > 0 && !inStaticRow)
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
                addCell(cell);
                if (cell.isCounterCell() && !hasLegacyCounterShards)
                    hasLegacyCounterShards = hasLegacyCounterShards(cell);
                if (!isInComplexColumn(path, length))
                    ++rowColumns;
            }
        }

        @Override
        public void addRow(byte[] path, int length, LivenessInfo liveness)
        {
            add(path, length, liveness, writeMetadata.comparator);
            if (keyToNotify != null)
                notifyObserversOfPrimaryKey(keyToNotify, writeMetadata.comparator, path, 0, length);
        }

        @Override
        public void addRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells)
        {
            addRow(path, length, liveness);
            summary.addCells(cells);
            addCells(liveness, cells.cellCount());
            rowColumns += cells.columnCount();
            for (DeletionTime deletion : cells.columnDeletions())
                addColumnDeletion(deletion);
        }

        @Override
        public void addSimpleCell(byte[] path, int length, CellData<?, ?> cell)
        {
            add(path, length, cell, writeMetadata.comparator);
        }

        /// Adds the content of the node of a complex column.
        @Override
        public void addPackedCells(PackedCells cells)
        {
            summary.addPackedCells(cells);
            addColumnDeletion(cells.deletion());
            LivenessInfo times = cells.onlyRowTimes();
            if (times != null && cells.count() > 0)
            {
                hasElement = true;
                ++rowColumns;
                addCells(times, cells.count());
                return;
            }
            hasElement = false;
            for (PackedCells.Reader cell = cells.reader(); cell.next(); )
                countElement(cell.cell());
        }

        /// Starts a complex column whose elements are given to [#addElement].
        @Override
        public void startColumn(DeletionTime deletion)
        {
            hasElement = false;
            summary.startColumn(deletion);
            addColumnDeletion(deletion);
        }

        @Override
        public void addElement(CellData<?, ?> cell)
        {
            summary.addElement(cell);
            countElement(cell);
        }

        private void countElement(CellData<?, ?> cell)
        {
            if (!hasElement)
                ++rowColumns;
            hasElement = true;
            addCell(cell);
        }

        @Override
        public void addElements(LiveRowCopy cells)
        {
            summary.addElements(cells);
            if (!hasElement)
                ++rowColumns;
            hasElement = true;
            addCells(cells.times(), cells.cellCount());
        }

        @Override
        public void addPathSize(long size, boolean isStaticRow)
        {
            summary.addPathSize(size, isStaticRow);
        }

        private void addColumnDeletion(DeletionTime deletion)
        {
            if (deletion.isLive())
                return;
            metadataCollector.update(deletion);
            addDeletedOrExpiring(deletion.markedForDeleteAt(), 0);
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

    /// Collects the statistics of the partition trie `partitionTrie`, rooted at the partition, which has no deletion branch.
    private void collectPartitionStats(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie, ClusteringComparator comparator)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitionTrie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            for (Object content = cursor.advanceToContent(path); content != null; content = cursor.advanceToContent(path))
            {
                if (content instanceof PackedCells)
                    liveStats.addPackedCells((PackedCells) content);
                else
                    liveStats.add(path.keyBytes, path.keyPos, content, comparator);
            }
        }
    }

    /// Collects the statistics of the deletion branch of a partition, and returns what the partition data has about it.
    private DeletionBranchStats collectDeletionBranchStats(RangeCursor<TrieTombstoneMarker> delBranch, ClusteringComparator comparator)
    {
        DeletionBranchStats branchStats = new DeletionBranchStats();
        TriePathReconstructor dpath = new TriePathReconstructor();
        long dpos = delBranch.getPositionAndAssertFresh();
        while (true)
        {
            TrieTombstoneMarker marker = BasicCursor.content(delBranch, dpos);
            if (marker != null)
            {
                branchStats.add(marker, dpath, Cursor.isOnReturnPath(dpos));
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
            dpath.advanceTo(dpos, next);
            dpos = next;
        }
        return branchStats;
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
    }

    /// Starts a partition of a trie compaction. Its content is then given in order of paths with the methods below, and the
    /// partition is completed with [#finishCompactedPartition] or dropped with [#abortCompactedPartition]. The content must
    /// be numbered as in [#writeMetadata].
    public void startCompactedPartition(DecoratedKey key)
    {
        checkState(activeKey == null, "A partition is already being written");
        checkKeyOrder(key);
        activeFrameMark = dataWriter.mark();
        activeKey = key;
        activeFrameStart = beginFrame(key);
        partitionWriter.startCompactedPartition();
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
            partitionWriter.addLiveRow(path, length, liveness, cells);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Completes the last row of the partition started with [#startCompactedPartition], after which [#compactedDeletions] has all of
    /// it. Returns the number of rows written.
    public int completeCompactedRows()
    {
        try
        {
            partitionWriter.completeRow();
            return partitionWriter.rowCount();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// What was added to the deletion branch of the partition started with [#startCompactedPartition], or null if nothing was.
    @Nullable
    public RangeTrie<TrieTombstoneMarker> compactedDeletions()
    {
        return partitionWriter.deletions();
    }

    /// Whether more deletions of cells can be added to the deletion branch. If not, they must be added as cells.
    public boolean hasSpaceForCompactedDeletions()
    {
        return partitionWriter.hasSpaceForDeletions();
    }

    /// What adds deletions to the partition started with [#startCompactedPartition].
    public InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> compactedDeletionMutator()
    {
        return partitionWriter.deletionMutator();
    }

    /// Completes the partition started with [#startCompactedPartition] with the given deletion branch, or the one that was added if
    /// that is null.
    public void finishCompactedPartition(@Nullable RangeTrie<TrieTombstoneMarker> deletionBranch)
    {
        checkState(activeKey != null, "No partition is being written");
        try
        {
            DecoratedKey key = activeKey;
            long frameStart = activeFrameStart;
            long root = finishPartition(deletionBranch);
            boolean hadRangeTombstone = lastPartitionHadRangeTombstone;
            clearActive();
            maybeCompleteEarlyOpen();
            observeLater(key, frameStart, root, hadRangeTombstone);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Writes what is left of the partition, with the given deletion branch or the one that was added if that is null. Returns the
    /// position of its root.
    private long finishPartition(@Nullable RangeTrie<TrieTombstoneMarker> deletionBranch) throws IOException
    {
        partitionWriter.completeRow();
        RangeTrie<TrieTombstoneMarker> branch = deletionBranch != null ? deletionBranch : partitionWriter.deletions();
        DeletionBranchStats branchStats = new DeletionBranchStats();
        if (branch != null)
        {
            try (RangeCursor<TrieTombstoneMarker> cursor = branch.cursor(Direction.FORWARD))
            {
                branchStats = collectDeletionBranchStats(cursor, writeMetadata.comparator);
            }
        }
        lastPartitionHadRangeTombstone = branchStats.hasRangeTombstone;
        int columnDeletions = partitionWriter.columnDeletionCount();
        if (branch != null || columnDeletions > 0)
            liveStats.summary.addDeletions();
        LiveSummary summary = liveStats.summary.finish();
        TrieTablePartitionData partitionData = new TrieTablePartitionData(liveStats.flags | branchStats.flags,
                                                                          partitionWriter.rowCount(),
                                                                          branchStats.tombstoneCount,
                                                                          branchStats.boundaryCount + 2 * columnDeletions,
                                                                          Math.max(liveStats.maxDeletionOrExpiringTimestamp, branchStats.maxTimestamp));
        partitionData = partitionData.withContent(columnDeletions > 0, branch != null, summary);
        long root = partitionWriter.finish(partitionData, branch);
        endFrame(activeKey, activeFrameStart, root, partitionData);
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
            unobservedDataStart = -1;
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
        activePartitionDeletion = DeletionTime.LIVE;
        activeOpenMarker = null;
        activeObserverRows = null;
        keepsFrame = false;
    }

    /// Whether [#copyPartition] can copy the partitions of `source`. Their columns must be numbered as in [#writeMetadata], and this
    /// sstable must have them all, with the same types.
    public boolean canCopyPartitionsOf(TrieTableReader source)
    {
        return !source.needsSchemaNormalization(writeMetadata) && hasColumnsOf(source.header);
    }

    /// The partitions of a stream all have the same header.
    private boolean hasColumnsOf(SerializationHeader sourceHeader)
    {
        if (sourceHeader != comparedHeader)
        {
            hasComparedColumns = Sets.newHashSet(header.columns()).containsAll(Sets.newHashSet(sourceHeader.columns()));
            comparedHeader = sourceHeader;
        }
        return hasComparedColumns;
    }

    /// Copies what is below the root of the partition `key` of the sstable `scan` reads, whose root is at `sourceRoot` and has
    /// its children at `sourceChildrenEnd`, and writes a new root, whose stats are encoded against those of this sstable. The
    /// sstable must pass [#canCopyPartitionsOf], and the partition must have a [LiveSummary] and nothing to purge. What
    /// is copied is checked, for which the scan must be a [verifying][TrieTableReader#openVerifyingScan] one.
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
        long sourceStart;
        try
        {
            sourceStart = scan.frameStart(sourceRoot);
            if (sourceChildrenEnd <= sourceStart || sourceChildrenEnd >= sourceRoot)
                throw new IOException("Invalid TrieTable partition frame trailer at " + sourceRoot);
        }
        catch (IOException | CorruptSSTableException e)
        {
            throw source.corrupt(e);
        }
        long frameStart = beginFrame(key);
        try
        {
            collectCopiedPartitionStats(sourcePartition, partitionData.liveSummary);
        }
        catch (CorruptSSTableException | UncheckedIOException e)
        {
            throw source.corrupt(e);
        }
        writeCopy(key, frameStart, partitionData, out -> {
            try
            {
                scan.copyTo(sourceStart, sourceChildrenEnd, out);
            }
            catch (CorruptSSTableException | UncheckedIOException e)
            {
                throw source.corrupt(e);
            }
        });
    }

    /// Writes a partition of an sstable of another node, copying what is below its root if possible.
    @Override
    public void appendFrame(TrieTablePartitionFrame frame)
    {
        checkState(activeKey == null, "A partition is being written");
        TrieBackedPartition partition = frame.partition();
        if (frame.childrenEnd == OnDiskCursor.NO_CHILD || writeMetadata.isCounter() || !isNumberedAs(partition.metadata()) || !hasColumnsOf(frame.header))
        {
            appendTrie(partition);
            return;
        }
        checkKeyOrder(partition.partitionKey());
        ByteBuffer children = frame.data.duplicate();
        children.limit(children.position() + (int) frame.childrenEnd);
        long frameStart = beginFrame(partition.partitionKey());
        collectCopiedPartitionStats(partition.trie(), frame.partitionData.liveSummary);
        writeCopy(partition.partitionKey(), frameStart, frame.partitionData, out -> out.write(children));
    }

    /// Writes the partition `key`, whose frame starts at `frameStart`, with what `children` writes below a new root.
    private void writeCopy(DecoratedKey key,
                           long frameStart,
                           TrieTablePartitionData partitionData,
                           ForwardOnDiskTrieWriter.BranchWriter children)
    {
        try
        {
            children.writeTo(dataWriter);
            contentSerDe.startPartition(key.getKey(), partitionData.encodingStats);
            long root = partitionWriter.writeRootOfCopy(partitionData);
            endFrame(key, frameStart, root, partitionData);
            observeLater(key, frameStart, root, partitionData.hasDeletionBranch());
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFilename());
        }
    }

    /// Collects the statistics of a partition from its summary where that has them.
    private void collectCopiedPartitionStats(DeletionAwareTrie<Object, TrieTombstoneMarker> partition, LiveSummary summary)
    {
        if (summary.hasExpiring())
        {
            collectPartitionStats(partition, writeMetadata.comparator);
            return;
        }
        metadataCollector.updateLivePartition(summary.minTimestamp,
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
        activeFrameStart = beginFrame(key);
        activePartitionDeletion = partitionLevelDeletion;
        activeOpenMarker = null;
        activeObserverRows = observers.isEmpty() ? null : new ArrayList<>();
        if (!partitionLevelDeletion.isLive())
        {
            partitionWriter.addDeletion(RangeTrie.branch(ByteComparable.EMPTY,
                                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                         TrieTombstoneMarker.covering(partitionLevelDeletion, TrieTombstoneMarker.Kind.PARTITION)));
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
            if (!row.isStatic() || !row.isEmpty())
                addRow(row);
        }
        else
        {
            addRangeTombstoneMarker((RangeTombstoneMarker) unfiltered);
        }
    }

    private void addRow(Row row) throws IOException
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
        deletionBranch = partitionWriter.addLive(clustering, clustering.length, rowTrie.contentOnlyTrie(), deletionBranch);
        if (deletionBranch != null)
            partitionWriter.addDeletion(deletionBranch);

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
            activeOpenMarker = marker.isOpen(false) ? marker : null;
        }
        else
        {
            assert marker.isOpen(false);
            activeOpenMarker = marker;
        }
    }

    @Override
    public AbstractRowIndexEntry endPartition() throws IOException
    {
        checkNotNull(activeKey, "endPartition called without startPartition");
        checkState(activeOpenMarker == null, "Range tombstone left open at the end of partition %s", activeKey);
        DecoratedKey key = activeKey;
        long frameStart = activeFrameStart;
        DeletionTime partitionDeletion = activePartitionDeletion;
        List<Row> observerRows = activeObserverRows;
        long root = finishPartition(null);
        boolean hadRangeTombstone = lastPartitionHadRangeTombstone;
        clearActive();
        maybeCompleteEarlyOpen();

        // Observers only see partitions once written, so that resetAndTruncate() never leaves them rows it removed.
        if (!observers.isEmpty())
        {
            if (observerRows != null)
            {
                notifyObserversOfPartition(key, frameStart, partitionDeletion);
                if (hadRangeTombstone)
                    notifyObserversOfRangeTombstone();
                for (Row row : observerRows)
                    notifyObservers(row);
            }
            else
            {
                notifyObserversOfWrittenRows(Collections.singletonList(new WrittenPartition(key, frameStart, root, hadRangeTombstone)));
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
        private final boolean hadRangeTombstone;

        private WrittenPartition(DecoratedKey key, long frameStart, long root, boolean hadRangeTombstone)
        {
            this.key = key;
            this.frameStart = frameStart;
            this.root = root;
            this.hadRangeTombstone = hadRangeTombstone;
        }
    }

    /// Has the rows of a partition that is written given to the observers, with those of others once there is enough to read
    /// back.
    private void observeLater(DecoratedKey key, long frameStart, long root, boolean hadRangeTombstone)
    {
        if (observers.isEmpty())
            return;
        unobservedPartitions.add(new WrittenPartition(key, frameStart, root, hadRangeTombstone));
        keepsFrame = false;
        if (dataWriter.position() - unobservedPartitions.get(0).frameStart >= MAX_HELD_ROWS_BYTES)
            notifyObserversOfWrittenPartitions();
    }

    /// Keeps the content of the buffer of the data file, which was just flushed up to `position`, if the observers have not been
    /// given all the partitions in it.
    private void keepUnobservedData(long position)
    {
        if (!keepsFrame && unobservedPartitions.isEmpty() || unobservedDataStart < 0)
            return;
        ByteBuffer flushed = dataWriter.unflushedContent();
        if (unobservedData.getLength() + flushed.remaining() > MAX_UNOBSERVED_BYTES)
        {
            unobservedDataStart = -1;
            unobservedData.clear();
            return;
        }
        if (unobservedData.getLength() == 0)
            unobservedDataStart = position - flushed.remaining();
        try
        {
            unobservedData.write(flushed);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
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

    private void notifyObserversOfPartition(DecoratedKey key, long frameStart, DeletionTime partitionDeletion)
    {
        for (SSTableFlushObserver observer : observers)
        {
            observer.startPartition(key, frameStart, frameStart);
            if (!partitionDeletion.isLive())
                observer.partitionLevelDeletion(partitionDeletion);
        }
    }

    private void notifyObserversOfRangeTombstone()
    {
        for (SSTableFlushObserver observer : observers)
            observer.rangeTombstone();
    }

    private void clearUnobservedData()
    {
        unobservedData.clear();
        unobservedDataStart = 0;
    }

    /// Gives the observers `partitions` and their rows, all that there are, from what is held of the data or else the file.
    private void notifyObserversOfWrittenRows(List<WrittenPartition> partitions) throws IOException
    {
        ByteBuffer unflushed = dataWriter.unflushedContent();
        long flushedLength = dataWriter.position() - unflushed.remaining();
        try
        {
            if (unobservedDataStart >= 0)
            {
                // What is not flushed is kept again once it is.
                long start = unobservedData.getLength() > 0 ? unobservedDataStart : flushedLength;
                unobservedData.write(unflushed);
                notifyObserversOfWrittenRows(partitions, new WrittenDataRebufferer(null, start, unobservedData.unsafeGetBufferAndFlip()));
            }
            else
            {
                readBackWrittenRows(partitions, flushedLength, unflushed);
            }
        }
        finally
        {
            clearUnobservedData();
        }
    }

    private void readBackWrittenRows(List<WrittenPartition> partitions, long flushedLength, ByteBuffer unflushed) throws IOException
    {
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
            notifyObserversOfWrittenRows(partitions, new WrittenDataRebufferer(reader, flushedLength, unflushed));
        }
    }

    private void notifyObserversOfWrittenRows(List<WrittenPartition> partitions, WrittenDataRebufferer written)
    {
        for (WrittenPartition partition : partitions)
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie =
                TrieTableReader.openPartitionTrie(written, partition.root, header, writeMetadata, descriptor);
            DeletionTime partitionDeletion = partitionTrie.hasDeletionBranchAtRoot()
                                             ? TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(partitionTrie)
                                             : DeletionTime.LIVE;
            notifyObserversOfPartition(partition.key, partition.frameStart, partitionDeletion);
            if (partition.hadRangeTombstone)
                notifyObserversOfRangeTombstone();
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
                    Row row = TrieBackedRow.toBTreeRow(writeMetadata, clustering, rowTrie(), null);
                    int length = rowEnd - rowStart;
                    for (SSTableFlushObserver observer : observers)
                        observer.nextRow(row, path, rowStart, length);
                }
            }.walk(partitionTrie);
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
        clearUnobservedData();
        if (activeKey != null)
            clearActive();
        lastEarlyOpenCount = Math.min(lastEarlyOpenCount, markedPartitionCount);
        partitionCount = markedPartitionCount;
        dataLength = markedDataLength;
        first = markedFirst;
        last = markedLast;
        hasMaxDeletionOrExpiringTs = markedHasMaxDelTs;
        maxDeletionOrExpiringTs = markedMaxDelTs;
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

        EarlyOpen(Consumer<SSTableReader> callWhenReady, long root, ByteBuffer partitionsTail, long partitionsCutoff,
                  long dataLength, long partitionCount, DecoratedKey last)
        {
            this.callWhenReady = callWhenReady;
            this.root = root;
            this.partitionsTail = partitionsTail;
            this.partitionsCutoff = partitionsCutoff;
            this.dataLength = dataLength;
            this.partitionCount = partitionCount;
            this.last = last;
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
                                             last);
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
        SSTableReader reader = openReader(OpenReason.EARLY, dataFlushedTo, footer, open.partitionsTail, open.partitionsCutoff, first, open.last);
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
        return openReader(openReason, NO_LENGTH_OVERRIDE, writtenFooter, null, 0, first, last);
    }

    private SSTableReader openReader(OpenReason openReason,
                                     long dataLengthOverride,
                                     TrieTableFooter footer,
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
                b.withCrcFile(DataComponent.completeCrcFile(descriptor, dataWriter, chunkCache));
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
