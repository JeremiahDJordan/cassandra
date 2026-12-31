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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.UnpackedCellsTrie;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IKeyFetcher;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableReadsListener.SelectionReason;
import org.apache.cassandra.io.sstable.SSTableReadsListener.SkippingReason;
import org.apache.cassandra.io.sstable.format.CellReader;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.ChunkReader;
import org.apache.cassandra.io.util.ChunkWindow;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.Ref;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.utils.concurrent.SharedCloseable.sharedCopyOrNull;

/// Reader for [TrieTableFormat] SSTables. Each partition in `Data.db` is an [OnDiskDeletionAwareTrie], found through the
/// index in `Partitions.db` (see [TrieTablePartitionIndex]).
///
/// Supports both standard [SSTableReader] / [org.apache.cassandra.db.UnfilteredSource] reads and direct zero-conversion
/// access to the tries of the partitions ([#openPartitionForRead], [#partitions]).
public class TrieTableReader extends SSTableReaderWithFilter
{
    private final TrieTableFooter footer;
    private final FileHandle partitionsFile;
    @Nullable
    private final ByteBuffer partitionsTail;
    private final long partitionsCutoff;
    /// Why the index cannot be read, if the sstable was opened without it; see [Builder#setUnreadableIndex].
    @Nullable
    private final Throwable unreadableIndexCause;
    private final OnDiskTrie<TrieTablePartitionIndex.Entry> indexTrie;
    private final TrieTableSerDe.ContentSerDe contentSerDe;
    /// Like [#contentSerDe], for reads that can use the values where they are in the buffers of the file.
    private final TrieTableSerDe.ContentSerDe zeroCopyContentSerDe;
    /// Like [#contentSerDe], for iterators of rows, which are done with a cell before they move on.
    private final TrieTableSerDe.ContentSerDe rowContentSerDe;
    private final TrieTableSerDe.MarkerSerDe markerSerDe;
    @Nullable
    private volatile TrieSchemaNormalizer.Remapping lastRemapping;

    public TrieTableReader(Builder builder, SSTable.Owner owner)
    {
        super(builder, owner);
        this.footer = checkNotNull(builder.getFooter(), "TrieTableFooter must be set");
        this.partitionsFile = checkNotNull(builder.getPartitionsFile(), "Partitions.db must be set");
        this.partitionsTail = builder.partitionsTail;
        this.partitionsCutoff = builder.partitionsCutoff;
        this.unreadableIndexCause = builder.unreadableIndexCause;
        this.indexTrie = TrieTablePartitionIndex.openTrie(partitionsFactory(), footer.rootPosition);
        this.contentSerDe = contentSerDe(header, metadata(), descriptor, false);
        this.zeroCopyContentSerDe = contentSerDe(header, metadata(), descriptor, true);
        this.rowContentSerDe = contentSerDe.withReusedCell();
        this.markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
        this.approximateBloomFilterMemorySize = isBloomFilterLoaded() ? filter.offHeapSize() : computeExpectedBloomFilterMemorySize();
    }

    private RebuffererFactory partitionsFactory()
    {
        RebuffererFactory file = TrieTablePartitionIndex.contentOf(partitionsFile);
        if (unreadableIndexCause != null)
            return new TrieTablePartitionIndex.UnreadableRebuffererFactory(file, unreadableIndexCause);
        return partitionsTail == null ? file : new TrieTablePartitionIndex.TailRebuffererFactory(file, partitionsTail, partitionsCutoff);
    }

    @Override
    protected List<AutoCloseable> setupInstance(boolean trackHotness)
    {
        List<AutoCloseable> closeables = new ArrayList<>(super.setupInstance(trackHotness));
        closeables.add(partitionsFile);
        return closeables;
    }

    public CorruptSSTableException corrupt(Throwable t)
    {
        markSuspect();
        if (t instanceof CorruptSSTableException)
            return (CorruptSSTableException) t;
        Throwable cause = t instanceof UncheckedIOException && t.getCause() != null ? t.getCause() : t;
        if (cause instanceof CorruptSSTableException)
            return (CorruptSSTableException) cause;
        return new CorruptSSTableException(cause, dfile.path());
    }

    /// If what this sstable has for the partition `key` is damaged, marks it as suspect and returns the exception to
    /// report for a read of the partition that ended with `failure`, otherwise returns null.
    ///
    /// Data is not always verified when it is read, by `crc_check_chance`. A read can fail with any exception on what it makes of
    /// damaged data, and one of several sstables does not learn from that which of them is damaged.
    @Nullable
    public CorruptSSTableException findDamage(DecoratedKey key, Throwable failure)
    {
        try
        {
            long root = TrieTablePartitionIndex.find(indexTrie, key);
            if (root >= 0)
                verifyFrame(root);
            return null;
        }
        catch (RuntimeException | AssertionError e)
        {
            return corrupt(failure);
        }
    }

    private static TrieTableSerDe.ContentSerDe contentSerDe(SerializationHeader header, TableMetadata metadata, Descriptor descriptor, boolean zeroCopyValueSlices)
    {
        DeserializationHelper helper = new DeserializationHelper(metadata, descriptor.version.correspondingMessagingVersion(), DeserializationHelper.Flag.LOCAL);
        return new TrieTableSerDe.ContentSerDe(header, helper, metadata.isCounter(), zeroCopyValueSlices);
    }

    /// The trie of the partition whose root is at `root` in the `Data.db` read through `dataFile`.
    static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> openPartitionTrie(RebuffererFactory dataFile,
                                                                                  long root,
                                                                                  SerializationHeader header,
                                                                                  TableMetadata metadata,
                                                                                  Descriptor descriptor)
    {
        return OnDiskDeletionAwareTrie.open(dataFile,
                                            contentSerDe(header, metadata, descriptor, false),
                                            new TrieTableSerDe.MarkerSerDe(header),
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            root);
    }

    /// The trie of the partition whose root is at `root` in the `Data.db` read through `dataFile`.
    OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrieAt(RebuffererFactory dataFile, long root)
    {
        return partitionTrieAt(dataFile, root, contentSerDe);
    }

    private OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrieAt(RebuffererFactory dataFile, long root, TrieTableSerDe.ContentSerDe contentSerDe)
    {
        return OnDiskDeletionAwareTrie.open(dataFile,
                                            contentSerDe,
                                            markerSerDe,
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            root);
    }

    /// Checks that the partition in the frame from `start` to the root at `root` can be walked without leaving the frame, that
    /// its paths are in order, and that all its content is valid and where the trie of a partition has it. `dataFile` must
    /// be a window that [checks content][ChunkWindow#checkingContent]. See [TrieTablePartitionChecker] for `stats`.
    void validatePartition(ChunkWindow dataFile, long start, long root, @Nullable StatsMetadata stats) throws IOException
    {
        TrieTablePartitionChecker checker = new TrieTablePartitionChecker(metadata().comparator, header.columns(), footer, stats);
        partitionTrieAt(new FrameRebufferer(dataFile, start, root), root).validate(checker, root - start);
        checker.checkComplete();
    }

    /// The key of the partition whose root is at `root` in the `Data.db` read through `dataFile`.
    static ByteBuffer partitionKeyAt(RebuffererFactory dataFile, long root)
    {
        try (OnDiskCursor<ByteBuffer> cursor = new OnDiskCursor<>(OnDiskCursor.DataDeserializer.compact(TrieTableSerDe::deserializePartitionKey),
                                                                  dataFile,
                                                                  TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                  Direction.FORWARD,
                                                                  OnDiskCursor.ContentStyle.ALTERNATE_BRANCH,
                                                                  root))
        {
            ByteBuffer key = cursor.content();
            if (key == null)
                throw new UncheckedIOException(new IOException("No TrieTable partition at " + root));
            return key;
        }
    }

    /// What the cursors that read a partition share its chunks through, or null if they share them anyway, in the chunk cache
    /// or a mapped region. Without either, each cursor would read and decompress them again.
    @Nullable
    private ChunkWindow newPartitionWindow()
    {
        RebuffererFactory dataFile = dfile.rebuffererFactory();
        return dataFile instanceof ChunkReader ? new ChunkWindow(dataFile) : null;
    }

    /// Opens the partition `key` at its root, or returns null if this sstable does not have it. If `window` is given, the
    /// trie reads through it.
    @Nullable
    private OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> openPartition(DecoratedKey key,
                                                                                              @Nullable ChunkWindow window,
                                                                                              TrieTableSerDe.ContentSerDe contentSerDe)
    {
        if (filterFirst() && getFirst() != null && key.compareTo(getFirst()) < 0)
            return null;
        long root = TrieTablePartitionIndex.find(indexTrie, key);
        if (root < 0)
            return null;
        OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> partition = partitionTrieAt(window != null ? window : dfile.rebuffererFactory(), root, contentSerDe).openAtRoot();
        boolean isFound = false;
        try
        {
            isFound = TrieTablePartitions.partitionData(partition.rootContent, root).key.equals(key.getKey());
            return isFound ? partition : null;
        }
        finally
        {
            if (!isFound)
                partition.close();
        }
    }

    /// The partitions of this sstable in `bounds`, or all of them if that is null. If `zeroCopyValueSlices` is set, the
    /// values of their cells can only be used while the cursor that gives them is where they are.
    public TrieTablePartitions partitions(@Nullable AbstractBounds<PartitionPosition> bounds, boolean zeroCopyValueSlices)
    {
        return partitions(bounds, zeroCopyValueSlices ? zeroCopyContentSerDe : contentSerDe);
    }

    /// The partitions of this sstable in `bounds`, to iterate over the rows of each with `targetMetadata`.
    TrieTablePartitions partitionsForRows(@Nullable AbstractBounds<PartitionPosition> bounds, TableMetadata targetMetadata)
    {
        return partitions(bounds, rowContentSerDe(targetMetadata));
    }

    private TrieTablePartitions partitions(@Nullable AbstractBounds<PartitionPosition> bounds, TrieTableSerDe.ContentSerDe contentSerDe)
    {
        try
        {
            return partitions(indexTrie, dfile.rebuffererFactory(), bounds, contentSerDe);
        }
        catch (RuntimeException | AssertionError e)
        {
            throw corrupt(e);
        }
    }

    /// The normalization of an sstable to another schema can keep cells.
    private TrieTableSerDe.ContentSerDe rowContentSerDe(TableMetadata targetMetadata)
    {
        return needsSchemaNormalization(targetMetadata) ? contentSerDe : rowContentSerDe;
    }

    private TrieTablePartitions partitions(OnDiskTrie<TrieTablePartitionIndex.Entry> index,
                                           RebuffererFactory dataFile,
                                           @Nullable AbstractBounds<PartitionPosition> bounds,
                                           TrieTableSerDe.ContentSerDe contentSerDe)
    {
        if (bounds == null)
            return partitions(index, dataFile, null, false, null, false, contentSerDe);
        return partitions(index, dataFile, bounds.left, bounds.inclusiveLeft(), bounds.right, bounds.inclusiveRight(), contentSerDe);
    }

    private TrieTablePartitions partitions(OnDiskTrie<TrieTablePartitionIndex.Entry> index,
                                           RebuffererFactory dataFile,
                                           @Nullable PartitionPosition left,
                                           boolean inclusiveLeft,
                                           @Nullable PartitionPosition right,
                                           boolean inclusiveRight,
                                           TrieTableSerDe.ContentSerDe contentSerDe)
    {
        if (left != null && left.isMinimum())
            left = null;
        if (right != null && right.isMinimum())
            right = null;
        if (filterFirst() && getFirst() != null && (left == null || left.compareTo(getFirst()) < 0))
        {
            left = getFirst();
            inclusiveLeft = true;
        }
        return new TrieTablePartitions(index, rootReader(dataFile, contentSerDe, markerSerDe), getPartitioner(), left, inclusiveLeft, right, inclusiveRight);
    }

    private static OnDiskDeletionAwareTrie.RootReader<Object, TrieTombstoneMarker> rootReader(RebuffererFactory dataFile,
                                                                                              TrieTableSerDe.ContentSerDe contentSerDe,
                                                                                              TrieTableSerDe.MarkerSerDe markerSerDe)
    {
        return new OnDiskDeletionAwareTrie.RootReader<>(dataFile, contentSerDe, markerSerDe, TrieBackedPartition.BYTE_COMPARABLE_VERSION);
    }

    /// The partitions from the first one after `position`, or also at it if `inclusive`.
    private TrieTablePartitions partitionsFrom(PartitionPosition position, boolean inclusive, ChunkWindow data)
    {
        return partitions(indexTrie, data, position, inclusive, null, false, contentSerDe);
    }

    /// A reference that keeps the files open while a read consumes what it was given lazily, or null if this instance
    /// is released. An instance replaced by an early open or a moved start is released while the reads that selected
    /// it can still run; the read barrier keeps the files open for those.
    @Nullable
    Ref<SSTableReader> refForRead()
    {
        return tryRef();
    }

    public TrieTableFooter footer()
    {
        return footer;
    }

    FileHandle dataFileHandle()
    {
        return dfile;
    }

    FileHandle partitionsFileHandle()
    {
        return partitionsFile;
    }

    /// Why the index cannot be read, or null if it can.
    @Nullable
    Throwable unreadableIndexCause()
    {
        return unreadableIndexCause;
    }

    /// The position in `Data.db` of the frame of the partition whose root is at `root`, read from the frame's trailer.
    public long frameStart(long root)
    {
        return frameStart(dfile, root);
    }

    static long frameStart(FileHandle dataFile, long root)
    {
        if (root <= 0)
            throw new CorruptSSTableException(new IOException("Invalid TrieTable partition root position " + root), dataFile.path());
        try (FileDataInput in = dataFile.createUncachedReader(root))
        {
            return FrameTrailer.readStart(in, root);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, dataFile.path());
        }
    }

    /// The position in `Data.db` where the frame ends that starts at `start` and has its root at `root`.
    long frameEnd(long start, long root)
    {
        return root + FrameTrailer.size(root - start);
    }

    /// Checks the frame of the partition whose root is at `root` with the checksums of the chunks it is in. Returns where the frame
    /// starts.
    public long verifyFrame(long root)
    {
        try (ChunkWindow data = new ChunkWindow(dfile.rebuffererFactory().verifying()))
        {
            return verifyFrame(data, root);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, dfile.path());
        }
    }

    private static long frameStart(ChunkWindow data, long root) throws IOException
    {
        if (root <= 0)
            throw new IOException("Invalid TrieTable partition root position " + root);
        try (FileDataInput in = data.createReader())
        {
            in.seek(root);
            return FrameTrailer.readStart(in, root);
        }
    }

    /// As above, for the frame in `data`, which reads through [RebuffererFactory#verifying].
    static long verifyFrame(ChunkWindow data, long root) throws IOException
    {
        long start = frameStart(data, root);
        for (long position = start; position < root; )
        {
            Rebufferer.BufferHolder chunk = data.rebuffer(position);
            try
            {
                position = chunk.offset() + chunk.buffer().limit();
            }
            finally
            {
                chunk.release();
            }
        }
        return start;
    }

    /// A view of this sstable for a sequential scan by one thread, such as a compaction or an index build. It bypasses
    /// the chunk cache, and the cursors of the scan share the chunks they read. The partitions taken from it can still
    /// be read after it is closed.
    public final class Scan implements AutoCloseable
    {
        private final ChunkWindow data;
        private final boolean isVerifying;
        private final ChunkWindow index = new ChunkWindow(partitionsFactory());
        private final OnDiskTrie<TrieTablePartitionIndex.Entry> indexTrie = TrieTablePartitionIndex.openTrie(index, footer.rootPosition);

        private Scan(boolean isVerifying)
        {
            this.isVerifying = isVerifying;
            this.data = isVerifying ? ChunkWindow.checkingContent(dfile.rebuffererFactory().verifying())
                                    : new ChunkWindow(dfile.rebuffererFactory());
        }

        public TrieTableReader reader()
        {
            return TrieTableReader.this;
        }

        /// Like [TrieTableReader#partitions].
        public TrieTablePartitions partitions(@Nullable AbstractBounds<PartitionPosition> bounds)
        {
            return TrieTableReader.this.partitions(indexTrie, data, bounds, contentSerDe);
        }

        /// Like [#partitions], for a merge that is done with a cell when the cursor it is from moves on, see
        /// [org.apache.cassandra.db.rows.CurrentCellData].
        public TrieTablePartitions partitionsForMerge(@Nullable AbstractBounds<PartitionPosition> bounds)
        {
            return TrieTableReader.this.partitions(indexTrie, data, bounds, rowContentSerDe);
        }

        /// All the partitions in the files, including the ones before the start of this sstable.
        private TrieTablePartitions allPartitions()
        {
            return new TrieTablePartitions(indexTrie, rootReader(data, contentSerDe, markerSerDe), getPartitioner(), null, false, null, false);
        }

        OnDiskTrie<TrieTablePartitionIndex.Entry> indexTrie()
        {
            return indexTrie;
        }

        /// Reads from the frame of the partition whose root is at `root` where it starts.
        public long frameStart(long root) throws IOException
        {
            return TrieTableReader.frameStart(data, root);
        }

        /// Writes the data from `start` to `end`.
        public void copyTo(long start, long end, DataOutputPlus out) throws IOException
        {
            data.copyTo(start, end, out);
        }

        /// The current one of `partitions` with the columns of `metadata`, which must be [#storedMetadata].
        public TrieBackedPartition partition(TrieTablePartitions partitions, TableMetadata metadata)
        {
            return wrapPartitionTrie(partitions.key(), partitions.partitionData(), partitions.trie(), metadata);
        }

        /// The chunks of `Data.db`.
        ChunkWindow data()
        {
            return data;
        }

        /// Whether the checksums of all chunks of `Data.db` are checked. Without compression, they can only be if `CRC.db` has them.
        public boolean isVerifying()
        {
            return isVerifying && data.getCrcCheckChance() >= 1;
        }

        @Override
        public void close()
        {
            Throwables.maybeFail(Throwables.close(null, data, index));
        }
    }

    public Scan openScan()
    {
        return new Scan(false);
    }

    /// A scan that checks the checksums of all chunks it reads that have one, whatever `crc_check_chance` is, as
    /// [TrieTableWriter#copyPartition] needs, and also the content of the chunks.
    public Scan openVerifyingScan()
    {
        return new Scan(true);
    }

    public boolean hasMaxDeletionOrExpiringTimestamp()
    {
        return footer.hasMaxDeletionOrExpiringTimestamp;
    }

    public long maxDeletionOrExpiringTimestamp()
    {
        return footer.maxDeletionOrExpiringTimestamp;
    }

    public boolean needsSchemaNormalization(TableMetadata targetMetadata)
    {
        return !remapping(targetMetadata).isIdentity();
    }

    public DeletionAwareTrie<Object, TrieTombstoneMarker> normalizePartitionTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> tail,
                                                                                 TableMetadata targetMetadata)
    {
        return tail == null ? null : remapping(targetMetadata).apply(tail);
    }

    /// The partition with a branch for each of its [org.apache.cassandra.db.rows.PackedCells].
    public DeletionAwareTrie<Object, TrieTombstoneMarker> unpack(DeletionAwareTrie<Object, TrieTombstoneMarker> normalized, TableMetadata targetMetadata)
    {
        return UnpackedCellsTrie.of(normalized, remapping(targetMetadata).targetColumns());
    }

    /// The metadata to read all data of this sstable with, to write it to another or to compare it with a replica's: it has
    /// the dropped columns of the sstable, whose data is kept if it is newer than the drop.
    public TableMetadata storedMetadata()
    {
        return TrieBackedPartition.withDroppedColumns(metadata(), header.columns());
    }

    /// The remapping of the partitions of this sstable to `targetMetadata`. The minimum timestamp is the one of the
    /// sstable's statistics, which bounds its data; the one of its serialization header is only an encoding base.
    public TrieSchemaNormalizer.Remapping remapping(TableMetadata targetMetadata)
    {
        TrieSchemaNormalizer.Remapping last = lastRemapping;
        if (last != null && last.target() == targetMetadata)
            return last;
        last = TrieSchemaNormalizer.remapping(targetMetadata,
                                              header.columns(),
                                              footer.staticIndexes,
                                              footer.regularIndexes,
                                              getMinTimestamp());
        lastRemapping = last;
        return last;
    }

    /// Returns the partition's deletion-aware trie, without packed cells, normalized to `targetMetadata` (or the raw on-disk
    /// tail trie on the fast path when column numbering matches and no dropped column data can be present).
    /// Callers must hold a [Ref] to this [TrieTableReader] for as long as the returned trie is walked.
    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedPartitionTrie(DecoratedKey key, TableMetadata targetMetadata)
    {
        try (OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> partition = openPartition(key, null, contentSerDe))
        {
            return partition == null ? null : unpack(normalizePartitionTrie(partition.tailTrie, targetMetadata), targetMetadata);
        }
    }

    /// Single-descent partition lookup result holding the normalized partition trie, its root metadata content, and
    /// an optional still-positioned cursor whose active buffer can be reused directly for a forward scan.
    public static final class OpenedPartition implements AutoCloseable
    {
        public final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        public final Object rootContent;
        @Nullable
        private OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail;
        @Nullable
        private final ChunkWindow window;

        OpenedPartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable Object rootContent,
                        @Nullable OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail,
                        @Nullable ChunkWindow window)
        {
            this.trie = trie;
            this.rootContent = rootContent;
            this.positionedTail = positionedTail;
            this.window = window;
        }

        @Nullable
        public DeletionAwareCursor<Object, TrieTombstoneMarker> claimForwardCursor()
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> tail = this.positionedTail;
            if (tail == null)
                return null;
            this.positionedTail = null;
            return tail.claimForwardCursor();
        }

        @Nullable
        public OnDiskCursor<ByteBuffer> claimRawForwardCursor()
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> tail = this.positionedTail;
            if (tail == null)
                return null;
            this.positionedTail = null;
            return tail.claimRawForwardCursor(TrieCellCodec.maxPayloadLength());
        }

        /// The open cursor at the root of the partition, which remains owned by this object, or `null` if unavailable.
        @Nullable
        OnDiskCursor<Object> rootCursor()
        {
            return positionedTail != null ? positionedTail.cursor() : null;
        }

        /// A forward cursor over the deletions of the partition, which the caller must close.
        public RangeCursor<TrieTombstoneMarker> deletions()
        {
            return positionedTail != null ? positionedTail.deletions() : trie.deletionBranchAtRoot().cursor(Direction.FORWARD);
        }

        @Override
        public void close()
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> tail = this.positionedTail;
            this.positionedTail = null;
            Throwables.maybeFail(Throwables.close(null, tail, window));
        }
    }

    /// Whether `columns` include all the columns of this sstable, and its content is as it was written, i.e. it needs
    /// no normalization to the given metadata.
    public boolean hasOnlyColumnsOf(RegularAndStaticColumns columns, TableMetadata targetMetadata)
    {
        return columns.includes(header.columns()) && !needsSchemaNormalization(targetMetadata);
    }

    /// Opens a partition of this sstable for a copy, which the consumer is given while the partition is open. The partition
    /// must have a [LiveSummary] and no schema normalization. `opened` is null if the partition was not found with
    /// [#openPartitionForRead].
    public void copyLivePartition(DeletionAwareTrie<Object, TrieTombstoneMarker> partition,
                                  @Nullable OpenedPartition opened,
                                  LivePartitionCopy.Consumer consumer) throws IOException
    {
        OnDiskCursor<Object> rootCursor = opened != null ? opened.rootCursor() : null;
        if (rootCursor != null)
        {
            consumer.accept(new LivePartitionCopy(this, rootCursor));
            return;
        }
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = UnpackedCellsTrie.packed(partition).cursor(Direction.FORWARD))
        {
            consumer.accept(new LivePartitionCopy(this, (OnDiskCursor<?>) cursor));
        }
    }

    /// Looks `key` up, returning the partition trie, its root content, and an optional reusable forward cursor.
    /// Callers must close the returned [OpenedPartition], also if its cursor was claimed, which they must close separately.
    @Nullable
    public OpenedPartition openPartitionForRead(DecoratedKey key,
                                                TableMetadata targetMetadata,
                                                boolean zeroCopyValueSlices,
                                                SSTableReadsListener listener)
    {
        boolean needsNorm = needsSchemaNormalization(targetMetadata);
        listener.onSSTablePartitionIndexAccessed(this);
        ChunkWindow window = newPartitionWindow();
        OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positioned = null;
        try
        {
            positioned = openPartition(key, window, zeroCopyValueSlices && !needsNorm ? zeroCopyContentSerDe : contentSerDe);
            if (positioned == null)
            {
                if (window != null)
                    window.close();
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, Operator.EQ, true);
                return null;
            }
            notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, Operator.EQ, true, new TrieRowIndexEntry(OnDiskDeletionAwareTrie.rootOfTail(positioned.tailTrie)));
            if (!needsNorm)
                return new OpenedPartition(positioned.tailTrie, positioned.rootContent, positioned, window);

            DeletionAwareTrie<Object, TrieTombstoneMarker> norm = normalizePartitionTrie(positioned.tailTrie, targetMetadata);
            Object rootContent = norm.get(ByteComparable.EMPTY);
            positioned.close();
            positioned = null;
            return new OpenedPartition(norm, rootContent, null, window);
        }
        catch (Throwable t)
        {
            Throwables.close(t, positioned, window);
            throw t;
        }
    }

    public boolean mayContain(DecoratedKey key)
    {
        if (footer.partitionCount == 0)
            return false;
        if (getFirst() != null && key.compareTo(getFirst()) < 0)
            return false;
        if (getLast() != null && key.compareTo(getLast()) > 0)
            return false;
        if (inBloomFilter(key))
            return true;
        notifySkipped(SkippingReason.BLOOM_FILTER, SSTableReadsListener.NOOP_LISTENER, Operator.EQ, true);
        return false;
    }

    public boolean filterFirst()
    {
        return openReason == OpenReason.MOVED_START;
    }

    TrieBackedPartition wrapPartitionTrie(DecoratedKey key,
                                          @Nullable Object rootContent,
                                          DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                          TableMetadata targetMetadata)
    {
        return wrapPartitionTrie(key, rootContent, tailTrie, header, remapping(targetMetadata));
    }

    /// The partition `key` of an sstable that was written with `header`, whose columns `remapping` renumbers.
    static TrieBackedPartition wrapPartitionTrie(DecoratedKey key,
                                                 @Nullable Object rootContent,
                                                 DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                                 SerializationHeader header,
                                                 TrieSchemaNormalizer.Remapping remapping)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = remapping.apply(tailTrie);
        Object normalizedRoot = normalized == tailTrie ? rootContent : normalized.get(ByteComparable.EMPTY);
        if (!(normalizedRoot instanceof TrieTablePartitionData))
            throw new UncheckedIOException(new IOException("No TrieTable partition for " + key));
        TrieTablePartitionData partition = (TrieTablePartitionData) normalizedRoot;
        return TrieBackedPartition.create(key,
                                          header.stats(),
                                          partition.rowCountIncludingStatic,
                                          partition.tombstoneCount,
                                          partition.hasDeletionBranch() ? TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(normalized) : DeletionTime.LIVE,
                                          partition.hasDeletionBranch(),
                                          !header.columns().statics.isEmpty(),
                                          normalized,
                                          remapping.target());
    }

    public final Builder unbuildTo(Builder builder, boolean sharedCopy)
    {
        Builder b = super.unbuildTo(builder, sharedCopy);
        if (builder.getFooter() == null)
            b.setFooter(footer);
        if (builder.getPartitionsFile() == null)
            b.setPartitionsFile(sharedCopy ? sharedCopyOrNull(partitionsFile) : partitionsFile);
        if (builder.partitionsTail == null)
            b.setPartitionsTail(partitionsTail, partitionsCutoff);
        if (builder.unreadableIndexCause == null)
            b.setUnreadableIndex(unreadableIndexCause);
        return b;
    }

    @Override
    public TrieTableReader cloneAndReplace(IFilter filter)
    {
        TrieTableReader replacement = unbuildTo(new Builder(descriptor).setFilter(filter), true).build(owner().orElse(null), true, true);
        replacement.approximateBloomFilterMemorySize = approximateBloomFilterMemorySize;
        return replacement;
    }

    @Override
    public SSTableReader cloneWithRestoredStart(DecoratedKey restoredStart)
    {
        return runWithLock(d -> {
            Builder builder = unbuildTo(new Builder(descriptor), true)
                              .setFirst(restoredStart)
                              .setOpenReason(OpenReason.NORMAL);
            return builder.build(owner().orElse(null), true, true);
        });
    }

    @Override
    public SSTableReader cloneWithNewStart(DecoratedKey newStart)
    {
        return runWithLock(d -> {
            assert openReason != OpenReason.EARLY;
            if (newStart.compareTo(getFirst()) > 0)
            {
                final long dataStart = getPosition(newStart, Operator.EQ);
                if (dataStart > 0)
                    runOnClose(() -> dfile.dropPageCache(dataStart));
                Builder builder = unbuildTo(new Builder(descriptor), true)
                                  .setFirst(newStart)
                                  .setOpenReason(OpenReason.MOVED_START);
                return builder.build(owner().orElse(null), true, true);
            }
            return this;
        });
    }

    @Override
    public void releaseInMemoryComponents()
    {
    }

    @Override
    public long estimatedKeys()
    {
        return footer.partitionCount;
    }

    @Override
    public long estimatedKeysForRanges(Collection<Range<Token>> ranges)
    {
        if (footer.partitionCount == 0 || getFirst() == null || getLast() == null)
            return 0L;
        if (rangesCoverEntireTable(ranges))
            return footer.partitionCount;
        // From the size of the partitions in the ranges, as BtiTableReader does.
        return Math.min(Math.round((double) lengthOf(ranges) * footer.partitionCount / footer.dataLength), footer.partitionCount);
    }

    @Override
    public boolean isEstimationInformative()
    {
        return true;
    }

    /// There are none, as this would have to read the index. The callers can do without.
    @Override
    public Iterable<DecoratedKey> getKeySamples(Range<Token> range)
    {
        return Collections.emptyList();
    }

    private boolean rangesCoverEntireTable(Collection<Range<Token>> ranges)
    {
        if (filterFirst() || getFirst() == null || getLast() == null)
            return false;
        Token firstToken = getFirst().getToken();
        Token lastToken = getLast().getToken();
        for (Range<Token> r : ranges)
        {
            if (r.contains(firstToken) && r.contains(lastToken))
            {
                if (!r.isWrapAround() || firstToken.compareTo(lastToken) <= 0 && (r.left.compareTo(firstToken) < 0 || lastToken.compareTo(r.right) <= 0))
                    return true;
            }
        }
        return false;
    }

    /// The position of an entry is where the frame of its partition starts. The data read to compare keys is not cached.
    @Override
    protected AbstractRowIndexEntry getRowIndexEntry(PartitionPosition key,
                                                     Operator operator,
                                                     boolean updateStats,
                                                     SSTableReadsListener listener)
    {
        if (footer.partitionCount == 0)
        {
            notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
            return null;
        }
        try (ChunkWindow data = new ChunkWindow(dfile.rebuffererFactory()))
        {
            if (operator == Operator.EQ)
            {
                if (!(key instanceof DecoratedKey))
                {
                    notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
                    return null;
                }
                DecoratedKey dk = (DecoratedKey) key;
                if (filterFirst() && getFirst() != null && dk.compareTo(getFirst()) < 0)
                {
                    notifySkipped(SkippingReason.MIN_MAX_KEYS, listener, operator, updateStats);
                    return null;
                }
                if (!inBloomFilter(dk))
                {
                    notifySkipped(SkippingReason.BLOOM_FILTER, listener, operator, updateStats);
                    return null;
                }
                listener.onSSTablePartitionIndexAccessed(this);
                long root = TrieTablePartitionIndex.find(indexTrie, dk);
                if (root > 0 && partitionKeyAt(data, root).equals(dk.getKey()))
                {
                    TrieRowIndexEntry entry = new TrieRowIndexEntry(frameStart(root));
                    notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, operator, updateStats, entry);
                    return entry;
                }
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
                return null;
            }
            if (operator == Operator.GE || operator == Operator.GT)
            {
                try (TrieTablePartitions partitions = partitionsFrom(key, operator == Operator.GE, data))
                {
                    if (partitions.advance())
                    {
                        TrieRowIndexEntry entry = new TrieRowIndexEntry(frameStart(partitions.root()));
                        notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, operator, updateStats, entry);
                        return entry;
                    }
                }
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
                return null;
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError | CorruptSSTableException e)
        {
            throw corrupt(e);
        }
        throw new IllegalArgumentException("Invalid operator: " + operator);
    }

    @Override
    public UnfilteredRowIterator simpleIterator(FileDataInput file, DecoratedKey key, long dataPosition, boolean tombstoneOnly)
    {
        UnfilteredRowIterator iter = rowIterator(key, Slices.ALL, ColumnFilter.all(metadata()), false, SSTableReadsListener.NOOP_LISTENER);
        if (!tombstoneOnly)
            return iter;
        Row.CellTransformer tombstoneOnlyCells = new Row.CellTransformer()
        {
            @Override
            public <C extends CellData<?, C>> C apply(C cell)
            {
                return cell.isTombstone() ? cell : null;
            }
        };
        try
        {
            return Transformation.apply(iter, new Transformation<UnfilteredRowIterator>()
            {
                @Override
                protected Row applyToStatic(Row row)
                {
                    if (row.isEmpty())
                        return Rows.EMPTY_STATIC_ROW;
                    Row stripped = row.transformAndFilter(l -> LivenessInfo.EMPTY, tombstoneOnlyCells);
                    return stripped == null || stripped.isEmpty() ? Rows.EMPTY_STATIC_ROW : stripped;
                }

                @Override
                protected Row applyToRow(Row row)
                {
                    Row stripped = row.transformAndFilter(l -> LivenessInfo.EMPTY, tombstoneOnlyCells);
                    return stripped == null || stripped.isEmpty() ? null : stripped;
                }
            });
        }
        catch (Throwable t)
        {
            Throwables.close(t, iter);
            throw t;
        }
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key,
                                             Slices slices,
                                             ColumnFilter selectedColumns,
                                             boolean reversed,
                                             SSTableReadsListener listener)
    {
        if (footer.partitionCount == 0)
        {
            notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, Operator.EQ, true);
            return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
        }
        if (getFirst() != null && key.compareTo(getFirst()) < 0)
        {
            notifySkipped(SkippingReason.MIN_MAX_KEYS, listener, Operator.EQ, true);
            return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
        }
        if (getLast() != null && key.compareTo(getLast()) > 0)
        {
            notifySkipped(SkippingReason.MIN_MAX_KEYS, listener, Operator.EQ, true);
            return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
        }
        if (!inBloomFilter(key))
        {
            notifySkipped(SkippingReason.BLOOM_FILTER, listener, Operator.EQ, true);
            return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
        }

        // Both the deserializer and the normalization depend on it, so it must not change in between.
        TableMetadata metadata = metadata();
        listener.onSSTablePartitionIndexAccessed(this);
        Ref<SSTableReader> ref = refForRead();
        ChunkWindow window = newPartitionWindow();
        try
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> found = openPartition(key, window, rowContentSerDe(metadata));
            if (found == null)
            {
                if (window != null)
                    window.close();
                Ref<SSTableReader> toRelease = ref;
                ref = null;
                if (toRelease != null)
                    toRelease.release();
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, Operator.EQ, true);
                return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
            }
            found.close();
            notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, Operator.EQ, true, new TrieRowIndexEntry(OnDiskDeletionAwareTrie.rootOfTail(found.tailTrie)));
            TrieBackedPartition partition = wrapPartitionTrie(key, found.rootContent, found.tailTrie, metadata);
            UnfilteredRowIterator delegate = partition.unfilteredIterator(selectedColumns, slices, reversed);
            return new RefHoldingRowIterator(this, delegate, window, ref);
        }
        catch (Throwable t)
        {
            Throwables.close(t, window);
            if (ref != null)
                ref.release();
            if (t instanceof UncheckedIOException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError || t instanceof CorruptSSTableException)
                throw corrupt(t);
            throw t;
        }
    }

    @Override
    public CellReader cellReader(ColumnMetadata column)
    {
        TableMetadata metadata = metadata();
        if (!metadata.regularColumns().contains(column) || column.isComplex() || needsSchemaNormalization(metadata))
            return super.cellReader(column);
        return new TrieCellReader(column, metadata);
    }

    /// Goes to each cell by its path.
    private final class TrieCellReader implements CellReader
    {
        private final ColumnMetadata column;
        private final TableMetadata metadata;
        private final OnDiskDeletionAwareTrie.RootReader<Object, TrieTombstoneMarker> partitions = rootReader(dfile.rebuffererFactory(), contentSerDe, markerSerDe);

        private TrieCellReader(ColumnMetadata column, TableMetadata metadata)
        {
            this.column = column;
            this.metadata = metadata;
        }

        @Override
        public Cell<?> read(DecoratedKey key, Clustering<?> clustering)
        {
            if (!mayContain(key))
                return null;
            try
            {
                long root = TrieTablePartitionIndex.find(indexTrie, key);
                if (root < 0)
                    return null;
                partitions.moveTo(root);
                TrieTablePartitionData partition = TrieTablePartitions.partitionData(partitions.rootContent(), root);
                if (!partition.key.equals(key.getKey()))
                    return null;

                ByteComparable path = v -> ByteSource.concat(metadata.comparator.asByteComparable(clustering).asComparableBytes(v),
                                                             TrieBackedRow.columnKey(metadata.regularColumns(), column));
                Object cell = partitions.get(path);
                if (cell == null && partition.hasDeletionBranch())
                {
                    // Compacted sstables have the tombstones of cells there.
                    partitions.moveTo(root);
                    cell = TrieBackedRow.cellTombstoneFromMarker(partitions.trie().deletionBranchAtRoot().get(path));
                }
                return cell != null ? ((CellData<?, ?>) cell).toCell(column, null) : null;
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError | CorruptSSTableException e)
            {
                throw corrupt(e);
            }
        }

        @Override
        public void close()
        {
            partitions.close();
        }
    }

    @Override
    public ISSTableScanner getScanner()
    {
        TableMetadata metadata = storedMetadata();
        return getScanner(metadata, ColumnFilter.all(metadata), null, SSTableReadsListener.NOOP_LISTENER, true);
    }

    public ISSTableScanner getScanner(ColumnFilter columns, DataRange dataRange, SSTableReadsListener listener)
    {
        return getScanner(metadata(), columns, dataRange, listener, false);
    }

    private ISSTableScanner getScanner(TableMetadata metadata, ColumnFilter columns, DataRange dataRange, SSTableReadsListener listener, boolean isSimpleScanner)
    {
        List<AbstractBounds<PartitionPosition>> boundsList;
        if (dataRange != null)
        {
            boundsList = new ArrayList<>(dataRange.keyRange().unwrap());
            if (boundsList.size() > 1)
                boundsList.sort(Comparator.comparing(b -> b.left));
        }
        else if (getFirst() != null && getLast() != null)
        {
            boundsList = Collections.singletonList(new Bounds<>(getFirst(), getLast()));
        }
        else
        {
            boundsList = Collections.emptyList();
        }
        return new TrieTableScanner(this, metadata, columns, dataRange, boundsList.iterator(), listener, uncompressedLength(), isSimpleScanner);
    }

    @Override
    public UnfilteredPartitionIterator partitionIterator(ColumnFilter columnFilter,
                                                         DataRange dataRange,
                                                         SSTableReadsListener listener)
    {
        return getScanner(metadata(), columnFilter, dataRange, listener, false);
    }

    @Override
    public ISSTableScanner getScanner(Collection<Range<Token>> ranges)
    {
        if (ranges == null)
            return getScanner();
        return getScanner(ranges, storedMetadata());
    }

    /// A scanner of the partitions in `ranges` that presents them with `metadata` until it is closed, whatever the
    /// schema changes to.
    public ISSTableScanner getScanner(Collection<Range<Token>> ranges, TableMetadata metadata)
    {
        List<AbstractBounds<PartitionPosition>> keyRanges = new ArrayList<>(ranges.size());
        for (Range<Token> r : Range.normalize(ranges))
            keyRanges.add(Range.makeRowRange(r));
        return new TrieTableScanner(this, metadata, ColumnFilter.all(metadata), null, keyRanges.iterator(), SSTableReadsListener.NOOP_LISTENER, lengthOf(ranges), true);
    }

    @Override
    public ISSTableScanner getScanner(Iterator<AbstractBounds<PartitionPosition>> rangeIterator)
    {
        TableMetadata metadata = storedMetadata();
        return new TrieTableScanner(this, metadata, ColumnFilter.all(metadata), null, rangeIterator, SSTableReadsListener.NOOP_LISTENER, uncompressedLength(), true);
    }

    /// The length of the partitions in `ranges` in the uncompressed data.
    private long lengthOf(Collection<Range<Token>> ranges)
    {
        long length = 0;
        for (PartitionPositionBounds bounds : getPositionsForRanges(ranges))
            length += bounds.upperPosition - bounds.lowerPosition;
        return length;
    }

    @Override
    public KeyReader keyReader() throws IOException
    {
        Scan scan = openScan();
        return new TrieKeyReader(() -> scan.partitions(null), dfile, refForRead(), scan);
    }

    /// A key reader of an sstable that is not open, which closes the given files.
    static KeyReader openStandaloneKeyReader(FileHandle ownedDataFile,
                                             FileHandle ownedPartitionsFile,
                                             TrieTableFooter footer,
                                             SerializationHeader header,
                                             TableMetadata metadata,
                                             Descriptor descriptor)
    {
        ChunkWindow data = new ChunkWindow(ownedDataFile.rebuffererFactory());
        ChunkWindow partitions = new ChunkWindow(TrieTablePartitionIndex.contentOf(ownedPartitionsFile));
        OnDiskTrie<TrieTablePartitionIndex.Entry> index = TrieTablePartitionIndex.openTrie(partitions, footer.rootPosition);
        TrieTableSerDe.ContentSerDe contentSerDe = contentSerDe(header, metadata, descriptor, false);
        TrieTableSerDe.MarkerSerDe markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
        return new TrieKeyReader(() -> new TrieTablePartitions(index, rootReader(data, contentSerDe, markerSerDe), metadata.partitioner, null, false, null, false),
                                 ownedDataFile,
                                 null,
                                 data, partitions, ownedDataFile, ownedPartitionsFile);
    }

    @Override
    public DecoratedKey firstKeyBeyond(PartitionPosition token)
    {
        if (footer.partitionCount == 0)
            return null;
        try (ChunkWindow data = new ChunkWindow(dfile.rebuffererFactory());
             TrieTablePartitions partitions = partitionsFrom(token, false, data))
        {
            return partitions.advance() ? partitions.key() : null;
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw corrupt(e);
        }
    }

    @Override
    public IKeyFetcher openKeyFetcher(boolean isForSASI)
    {
        throw new UnsupportedOperationException("TrieTable SSTables do not support SASI/SAI key fetchers");
    }

    /// Receives the partitions and rows of [#scanRowsForIndexBuild].
    public interface IndexBuildConsumer
    {
        /// @param position an estimate of the position of the partition in the uncompressed data file, from the number
        ///                 of partitions given so far
        void startPartition(DecoratedKey key, long position);

        /// Called after [#startPartition] and before any rows when the partition has a non-live partition-level deletion.
        default void partitionLevelDeletion(DeletionTime deletionTime) {}

        /// Called after [#startPartition] when the partition has a range tombstone.
        default void rangeTombstone() {}

        void row(Row row);

        /// Called with the row and its pre-encoded OSS50 clustering byte path.
        /// The byte array may be reused by the caller after this method returns.
        default void row(Row row, byte[] clusteringPath, int offset, int length)
        {
            row(row);
        }
    }

    /// Gives every partition of this sstable and the rows [TrieBackedPartition.RowWalker] finds in it, in the order
    /// [TrieTableWriter] gave them to its observers. Cells of columns dropped from `targetMetadata` are left out, and a
    /// row that only held such cells is given as an empty row, so that index builds number rows as the writer did.
    /// Callers must hold a [Ref] to this reader.
    public void scanRowsForIndexBuild(TableMetadata targetMetadata, IndexBuildConsumer consumer)
    {
        // Includes the partitions before a moved start, so that row IDs match shared per-SSTable components.
        try (Scan scan = openScan();
             TrieTablePartitions partitions = scan.allPartitions())
        {
            long length = uncompressedLength();
            long estimatedKeys = estimatedKeys();
            long partitionsGiven = 0;
            boolean needsNormalization = needsSchemaNormalization(targetMetadata);
            while (partitions.advance())
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> packed = partitions.trie();
                DeletionAwareTrie<Object, TrieTombstoneMarker> partition = needsNormalization ? packed : unpack(packed, targetMetadata);
                long position = (long) ((double) length * partitionsGiven / Math.max(estimatedKeys, partitionsGiven + 1));
                consumer.startPartition(partitions.key(), position);
                if (partitions.partitionData().hasDeletionBranch())
                {
                    DeletionTime partitionDeletion = TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(packed);
                    if (!partitionDeletion.isLive())
                        consumer.partitionLevelDeletion(partitionDeletion);
                    if (hasRangeTombstone(packed.deletionBranchAtRoot()))
                        consumer.rangeTombstone();
                }
                ++partitionsGiven;
                DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = needsNormalization
                                                                            ? unpack(normalizePartitionTrie(packed, targetMetadata), targetMetadata)
                                                                            : partition;
                new TrieBackedPartition.RowWalker()
                {
                    @Override
                    protected void onPartition(byte[] path, int keyLength)
                    {
                    }

                    @Override
                    protected void onRow(byte[] path, int rowStart, int rowEnd)
                    {
                        Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(targetMetadata.comparator, path, rowStart, rowEnd);
                        DeletionAwareTrie<Object, TrieTombstoneMarker> rowTrie =
                            normalized == partition
                            ? rowTrie()
                            : normalized.tailTrie(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path, rowStart, rowEnd - rowStart), false);
                        consumer.row(rowTrie != null ? TrieBackedRow.create(targetMetadata, clustering, rowTrie) : BTreeRow.emptyRow(clustering),
                                     path, rowStart, rowEnd - rowStart);
                    }
                }.walk(partition);
            }
        }
        catch (CorruptSSTableException e)
        {
            // The consumer can throw one for another file.
            if (dfile.file().equals(e.file) || partitionsFile.file().equals(e.file))
                throw corrupt(e);
            throw e;
        }
    }

    private static boolean hasRangeTombstone(@Nullable RangeTrie<TrieTombstoneMarker> branch)
    {
        if (branch == null)
            return false;
        try (RangeCursor<TrieTombstoneMarker> cursor = branch.cursor(Direction.FORWARD))
        {
            long pos = cursor.getPositionAndAssertFresh();
            while (!Cursor.isExhausted(pos))
            {
                TrieTombstoneMarker marker = BasicCursor.content(cursor, pos);
                if (marker != null && DeletionBranchStats.isOfRange(marker))
                    return true;
                pos = cursor.advance();
            }
            return false;
        }
    }

    @Override
    public IVerifier getVerifier(ColumnFamilyStore cfs, OutputHandler outputHandler, boolean isOffline, IVerifier.Options options)
    {
        return new TrieTableVerifier(cfs, this, outputHandler, isOffline, options);
    }

    private static final class RefHoldingRowIterator implements WrappingUnfilteredRowIterator
    {
        private final TrieTableReader sstable;
        private final UnfilteredRowIterator wrapped;
        @Nullable
        private final ChunkWindow window;
        @Nullable
        private final Ref<SSTableReader> ref;
        private boolean closed;

        RefHoldingRowIterator(TrieTableReader sstable, UnfilteredRowIterator wrapped, @Nullable ChunkWindow window, @Nullable Ref<SSTableReader> ref)
        {
            this.sstable = sstable;
            this.wrapped = wrapped;
            this.window = window;
            this.ref = ref;
            try
            {
                DeletionTime pdel = wrapped.partitionLevelDeletion();
                if (pdel != null && !pdel.validate())
                    UnfilteredValidation.handleInvalid(sstable.metadata(), wrapped.partitionKey(), sstable, pdel.toString());
                Row staticRow = wrapped.staticRow();
                if (staticRow != null && !staticRow.isEmpty())
                    UnfilteredValidation.maybeValidateUnfiltered(staticRow, sstable.metadata(), wrapped.partitionKey(), sstable);
            }
            catch (Throwable t)
            {
                Throwables.close(t, wrapped);
                throw t;
            }
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return wrapped;
        }

        @Override
        public boolean hasNext()
        {
            try
            {
                boolean hasNext = wrapped.hasNext();
                if (!hasNext)
                    close();
                return hasNext;
            }
            catch (Throwable t)
            {
                Throwables.close(t, this);
                if (t instanceof UncheckedIOException || t instanceof CorruptSSTableException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError)
                    throw sstable.corrupt(t);
                throw t;
            }
        }

        @Override
        public Unfiltered next()
        {
            try
            {
                Unfiltered u = wrapped.next();
                UnfilteredValidation.maybeValidateUnfiltered(u, sstable.metadata(), wrapped.partitionKey(), sstable);
                return u;
            }
            catch (Throwable t)
            {
                Throwables.close(t, this);
                if (t instanceof UncheckedIOException || t instanceof CorruptSSTableException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError)
                    throw sstable.corrupt(t);
                throw t;
            }
        }

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                try
                {
                    Throwables.maybeFail(Throwables.close(null, wrapped, window));
                }
                finally
                {
                    if (ref != null)
                        ref.release();
                }
            }
        }
    }

    private static final class TrieKeyReader implements KeyReader
    {
        private final Supplier<TrieTablePartitions> source;
        private final FileHandle dataFile;
        @Nullable
        private final Ref<SSTableReader> ref;
        private final AutoCloseable[] resources;

        @Nullable
        private TrieTablePartitions partitions;
        private long currentDataPosition;
        private boolean closed;

        /// Closes `resources` when this is closed.
        TrieKeyReader(Supplier<TrieTablePartitions> source, FileHandle dataFile, @Nullable Ref<SSTableReader> ref, AutoCloseable... resources)
        {
            this.source = source;
            this.dataFile = dataFile;
            this.ref = ref;
            this.resources = resources;
            try
            {
                reset();
            }
            catch (Throwable t)
            {
                close();
                throw t;
            }
        }

        @Override
        public ByteBuffer key()
        {
            return isExhausted() ? null : partitions.key().getKey();
        }

        @Override
        public long keyPositionForSecondaryIndex()
        {
            return dataPosition();
        }

        @Override
        public long dataPosition()
        {
            if (isExhausted())
                return -1;
            if (currentDataPosition < 0)
                currentDataPosition = frameStart(dataFile, partitions.root());
            return currentDataPosition;
        }

        @Override
        public boolean advance()
        {
            currentDataPosition = -1;
            return partitions != null && partitions.advance();
        }

        @Override
        public boolean isExhausted()
        {
            return partitions == null || partitions.key() == null;
        }

        @Override
        public void reset()
        {
            closePartitions();
            partitions = source.get();
            advance();
        }

        private void closePartitions()
        {
            if (partitions != null)
            {
                partitions.close();
                partitions = null;
            }
        }

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                Throwable err = Throwables.perform((Throwable) null, this::closePartitions);
                if (ref != null)
                    err = Throwables.perform(err, ref::release);
                Throwables.maybeFail(Throwables.close(err, resources));
            }
        }
    }

    static final class TrieRowIndexEntry extends AbstractRowIndexEntry
    {
        private static final long HEAP_SIZE = ObjectSizes.measure(new TrieRowIndexEntry(0L));

        TrieRowIndexEntry(long position)
        {
            super(position);
        }

        @Override
        public SSTableFormat<?, ?> getSSTableFormat()
        {
            return TrieTableFormat.getInstance();
        }

        @Override
        public void serializeForCache(DataOutputPlus out) throws IOException
        {
            throw new UnsupportedOperationException("TrieTable does not use key cache");
        }

        @Override
        public long unsharedHeapSize()
        {
            return HEAP_SIZE;
        }
    }

    public static class Builder extends SSTableReaderWithFilter.Builder<TrieTableReader, Builder>
    {
        private TrieTableFooter footer;
        private FileHandle partitionsFile;
        private ByteBuffer partitionsTail;
        private long partitionsCutoff;
        private Throwable unreadableIndexCause;

        public Builder(Descriptor descriptor)
        {
            super(descriptor);
        }

        public Builder setFooter(TrieTableFooter footer)
        {
            this.footer = footer;
            return this;
        }

        public TrieTableFooter getFooter()
        {
            return footer;
        }

        public Builder setPartitionsFile(FileHandle partitionsFile)
        {
            this.partitionsFile = partitionsFile;
            return this;
        }

        public FileHandle getPartitionsFile()
        {
            return partitionsFile;
        }

        /// For an sstable opened early, the part of the index not yet written to `Partitions.db`, which is placed at
        /// `cutoff`.
        public Builder setPartitionsTail(@Nullable ByteBuffer tail, long cutoff)
        {
            this.partitionsTail = tail;
            this.partitionsCutoff = cutoff;
            return this;
        }

        /// Opens the sstable without its index, which cannot be read for `cause`: every read through the index fails,
        /// and only the frames of `Data.db` can be read, as a scrub does.
        public Builder setUnreadableIndex(@Nullable Throwable cause)
        {
            this.unreadableIndexCause = cause;
            return this;
        }

        @Override
        protected TrieTableReader buildInternal(Owner owner)
        {
            return new TrieTableReader(this, owner);
        }
    }
}
