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
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.IncludingExcludingBounds;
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
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Ref;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.cassandra.utils.concurrent.SharedCloseable.sharedCopyOrNull;

/// Reader for [TrieTableFormat] SSTables. The partitions in `Data.db` and their index in `Partitions.db` are read as a
/// single [OnDiskDeletionAwareTrie] (see [TrieTablePartitionIndex]), and the index alone as the trie of the partition
/// keys.
///
/// Supports both standard [SSTableReader] / [org.apache.cassandra.db.UnfilteredSource] reads and direct zero-conversion
/// trie access ([rawTrie], [normalizedPartitionTrie]).
public class TrieTableReader extends SSTableReaderWithFilter
{
    private final TrieTableFooter footer;
    private final FileHandle partitionsFile;
    @Nullable
    private final ByteBuffer partitionsTail;
    private final long partitionsCutoff;
    private final TrieTablePartitionIndex.Samples samples;
    /// Why the index cannot be read, if the sstable was opened without it; see [Builder#setUnreadableIndex].
    @Nullable
    private final Throwable unreadableIndexCause;
    @Nullable
    private final OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie;
    private final RebuffererFactory scanCombined;
    @Nullable
    private final OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> scanRawTrie;
    @Nullable
    private final OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> streamingRawTrie;
    private final OnDiskTrie<Long> indexTrie;
    @Nullable
    private volatile TrieSchemaNormalizer.Remapping lastRemapping;

    public TrieTableReader(Builder builder, SSTable.Owner owner)
    {
        super(builder, owner);
        this.footer = checkNotNull(builder.getFooter(), "TrieTableFooter must be set");
        this.partitionsFile = checkNotNull(builder.getPartitionsFile(), "Partitions.db must be set");
        this.partitionsTail = builder.partitionsTail;
        this.partitionsCutoff = builder.partitionsCutoff;
        this.samples = builder.samples != null ? builder.samples : TrieTablePartitionIndex.Samples.EMPTY;
        this.unreadableIndexCause = builder.unreadableIndexCause;
        RebuffererFactory partitions = unreadableIndexCause != null
                                       ? new TrieTablePartitionIndex.UnreadableRebuffererFactory(partitionsFile.rebuffererFactory(), unreadableIndexCause)
                                       : partitionsFactory(partitionsFile, partitionsTail, partitionsCutoff);
        RebuffererFactory combined = new TrieTablePartitionIndex.CombinedRebuffererFactory(dfile.rebuffererFactory(), partitions);
        this.scanCombined = new TrieTablePartitionIndex.CombinedRebuffererFactory(dfile.rebuffererFactory(), partitions, true);
        this.rawTrie = openRawTrie(combined, footer, header, metadata(), descriptor.version.correspondingMessagingVersion(), false);
        this.scanRawTrie = openRawTrie(scanCombined, footer, header, metadata(), descriptor.version.correspondingMessagingVersion(), false);
        this.streamingRawTrie = openRawTrie(combined, footer, header, metadata(), descriptor.version.correspondingMessagingVersion(), true);
        this.indexTrie = TrieTablePartitionIndex.indexTrie(partitions, footer.rootPosition);
        this.approximateBloomFilterMemorySize = isBloomFilterLoaded() ? filter.offHeapSize() : computeExpectedBloomFilterMemorySize();
    }

    private static RebuffererFactory partitionsFactory(FileHandle partitionsFile, @Nullable ByteBuffer tail, long cutoff)
    {
        RebuffererFactory file = TrieTablePartitionIndex.contentOf(partitionsFile);
        return tail == null ? file : new TrieTablePartitionIndex.TailRebuffererFactory(file, tail, cutoff);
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

    @Nullable
    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> openRawTrie(RebuffererFactory rebuffererFactory,
                                                                                    TrieTableFooter footer,
                                                                                    SerializationHeader header,
                                                                                    TableMetadata metadata,
                                                                                    int messagingVersion,
                                                                                    boolean zeroCopyValueSlices)
    {
        if (footer.rootPosition <= 0)
            return null;
        return openTrie(rebuffererFactory, footer.rootPosition, header, metadata, messagingVersion, zeroCopyValueSlices);
    }

    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> openTrie(RebuffererFactory rebuffererFactory,
                                                                                 long root,
                                                                                 SerializationHeader header,
                                                                                 TableMetadata metadata,
                                                                                 int messagingVersion,
                                                                                 boolean zeroCopyValueSlices)
    {
        DeserializationHelper desHelper = new DeserializationHelper(metadata, messagingVersion, DeserializationHelper.Flag.LOCAL);
        TrieTableSerDe.ContentSerDe contentSerDe = new TrieTableSerDe.ContentSerDe(header, desHelper, metadata.isCounter(), zeroCopyValueSlices);
        TrieTableSerDe.MarkerSerDe markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
        return OnDiskDeletionAwareTrie.open(rebuffererFactory,
                                            contentSerDe,
                                            markerSerDe,
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            root);
    }

    /// The trie of the partition whose root is at `root` in `Data.db`, read from `Data.db` alone.
    DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrieAt(long root)
    {
        return openTrie(dfile.rebuffererFactory(), root, header, metadata(), descriptor.version.correspondingMessagingVersion(), false);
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

    public TrieTablePartitionIndex.Samples samples()
    {
        return samples;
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
            return readFrameStart(in, dataFile, root);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, dataFile.path());
        }
    }

    static long readFrameStart(FileDataInput in, FileHandle dataFile, long root) throws IOException
    {
        long frameLength = in.readLong();
        in.readInt();
        int magic = in.readInt();
        if (magic != TrieTablePartitionIndex.FRAME_END_MAGIC || frameLength <= 0 || frameLength > root)
            throw new CorruptSSTableException(new IOException(String.format("Invalid TrieTable partition frame trailer at %d: magic=0x%08x length=%d",
                                                                            root, magic, frameLength)),
                                              dataFile.path());
        return root - frameLength;
    }

    /// Checks the header and checksum of the frame of the partition whose root is at `root`, and returns where the
    /// frame starts.
    public long verifyFrame(long root, ByteBuffer expectedKey)
    {
        if (root <= 0)
            throw new CorruptSSTableException(new IOException("Invalid TrieTable partition root position " + root), dfile.path());
        try (FileDataInput in = dfile.createUncachedReader(root))
        {
            long start = readFrameStart(in, dfile, root);
            in.seek(start);
            CRC32C crc = new CRC32C();
            byte[] buffer = new byte[(int) Math.min(root - start, 1 << 16)];
            long remaining = root - start;
            byte[] header = new byte[(int) Math.min(remaining, TrieTablePartitionIndex.frameHeaderSize(expectedKey.remaining()))];
            int headerRead = 0;
            while (remaining > 0)
            {
                int chunk = (int) Math.min(remaining, buffer.length);
                in.readFully(buffer, 0, chunk);
                crc.update(buffer, 0, chunk);
                if (headerRead < header.length)
                {
                    int length = Math.min(chunk, header.length - headerRead);
                    System.arraycopy(buffer, 0, header, headerRead, length);
                    headerRead += length;
                }
                remaining -= chunk;
            }
            long frameLength = in.readLong();
            int storedCrc = in.readInt();
            if ((int) crc.getValue() != storedCrc)
                throw new IOException(String.format("TrieTable partition frame at %d has checksum 0x%08x, expected 0x%08x",
                                                    start, (int) crc.getValue(), storedCrc));
            ByteBuffer headerBuffer = ByteBuffer.wrap(header);
            if (header.length < 6 || headerBuffer.getInt() != TrieTablePartitionIndex.FRAME_MAGIC
                || (headerBuffer.getShort() & 0xFFFF) != expectedKey.remaining()
                || !headerBuffer.slice().equals(expectedKey))
                throw new IOException("TrieTable partition frame at " + start + " does not hold the key it is indexed with");
            assert frameLength == root - start;
            return start;
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, dfile.path());
        }
    }

    /// The trie of the partition keys, whose entries are the positions of the roots of the partitions.
    public OnDiskTrie<Long> indexTrie()
    {
        return indexTrie;
    }

    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie()
    {
        return rawTrie;
    }

    /// Like [#rawTrie()], bypassing the chunk cache for sequential scans such as compaction.
    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> scanRawTrie()
    {
        return scanRawTrie;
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

    /// The metadata to read all data of this sstable with, to write it to another or to compare it with a replica's: it has
    /// the dropped columns of the sstable, whose data is kept if it is newer than the drop.
    public TableMetadata storedMetadata()
    {
        return TrieMemtable.withDroppedColumns(metadata(), header.columns());
    }

    /// The remapping of the partitions of this sstable to `targetMetadata`. The minimum timestamp is the one of the
    /// sstable's statistics, which bounds its data; the one of its serialization header is only an encoding base.
    TrieSchemaNormalizer.Remapping remapping(TableMetadata targetMetadata)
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

    /// Returns the partition's deletion-aware trie normalized to `targetMetadata` (or the raw on-disk tail trie on the
    /// fast path when column numbering matches and no dropped column data can be present).
    /// Callers must hold a [Ref] to this [TrieTableReader] for as long as the returned trie is walked.
    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedPartitionTrie(DecoratedKey key, TableMetadata targetMetadata)
    {
        return normalizedPartitionTrie(key, targetMetadata, false);
    }

    /// Variant of [#normalizedPartitionTrie] whose cell values are zero-copy off-heap slices when no schema
    /// normalization is needed. Safe only for single-pass streaming readers.
    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedPartitionTrieForStreamingRead(DecoratedKey key, TableMetadata targetMetadata)
    {
        return normalizedPartitionTrie(key, targetMetadata, true);
    }

    /// Single-descent partition lookup result holding the normalized partition trie, its root metadata content, and
    /// an optional still-positioned cursor whose active buffer can be reused directly for a forward scan.
    public static final class OpenedPartition implements AutoCloseable
    {
        public final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        public final Object rootContent;
        @Nullable
        public final EncodingStats encodingStats;
        @Nullable
        private OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail;

        OpenedPartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable Object rootContent,
                        @Nullable EncodingStats encodingStats,
                        @Nullable OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail)
        {
            this.trie = trie;
            this.rootContent = rootContent;
            this.encodingStats = encodingStats;
            this.positionedTail = positionedTail;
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
        public Cursor<ByteBuffer> claimRawForwardCursor()
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> tail = this.positionedTail;
            if (tail == null)
                return null;
            this.positionedTail = null;
            return tail.claimRawForwardCursor(TrieCellCodec.maxPayloadLength());
        }

        @Override
        public void close()
        {
            OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> tail = this.positionedTail;
            if (tail != null)
            {
                this.positionedTail = null;
                tail.close();
            }
        }
    }

    /// Descends once to `key`, returning the partition trie, its root content, and an optional reusable forward cursor.
    /// Callers must close the returned [OpenedPartition] (unless its cursor was claimed and closed separately).
    @Nullable
    public OpenedPartition openPartitionForRead(DecoratedKey key,
                                                TableMetadata targetMetadata,
                                                boolean zeroCopyValueSlices)
    {
        boolean needsNorm = needsSchemaNormalization(targetMetadata);
        boolean useZeroCopy = zeroCopyValueSlices && !needsNorm;
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> base = useZeroCopy ? streamingRawTrie : rawTrie;
        if (base == null)
            return null;
        if (filterFirst() && getFirst() != null && key.compareTo(getFirst()) < 0)
            return null;

        OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positioned = base.openTailForRead(key);
        if (positioned == null)
            return null;
        if (!needsNorm)
            return new OpenedPartition(positioned.tailTrie, positioned.rootContent, header.stats(), positioned);

        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> norm = normalizePartitionTrie(positioned.tailTrie, targetMetadata);
            return new OpenedPartition(norm, norm.get(ByteComparable.EMPTY), null, null);
        }
        finally
        {
            positioned.close();
        }
    }

    @Nullable
    private DeletionAwareTrie<Object, TrieTombstoneMarker> normalizedPartitionTrie(DecoratedKey key,
                                                                                   TableMetadata targetMetadata,
                                                                                   boolean zeroCopyValueSlices)
    {
        boolean needsNorm = needsSchemaNormalization(targetMetadata);
        boolean useZeroCopy = zeroCopyValueSlices && !needsNorm;
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> base = useZeroCopy ? streamingRawTrie : rawTrie;
        if (base == null)
            return null;
        if (filterFirst() && getFirst() != null && key.compareTo(getFirst()) < 0)
            return null;
        DeletionAwareTrie<Object, TrieTombstoneMarker> partTrie = base.tailTrie(key);
        if (partTrie == null)
            return null;
        return needsNorm ? normalizePartitionTrie(partTrie, targetMetadata) : partTrie;
    }

    public boolean mayContain(DecoratedKey key)
    {
        if (rawTrie == null)
            return false;
        if (getFirst() != null && key.compareTo(getFirst()) < 0)
            return false;
        if (getLast() != null && key.compareTo(getLast()) > 0)
            return false;
        return inBloomFilter(key);
    }

    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> subtrieForKeyRange(AbstractBounds<PartitionPosition> keyRange)
    {
        return subtrieForKeyRange(keyRange, rawTrie);
    }

    /// Variant of [#subtrieForKeyRange] whose cell values are zero-copy off-heap slices when no schema normalization
    /// is needed. Safe only for single-pass streaming readers.
    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> subtrieForKeyRangeForStreamingRead(AbstractBounds<PartitionPosition> keyRange,
                                                                                             TableMetadata targetMetadata)
    {
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> base =
            !needsSchemaNormalization(targetMetadata) ? streamingRawTrie : rawTrie;
        return subtrieForKeyRange(keyRange, base);
    }

    @Nullable
    private DeletionAwareTrie<Object, TrieTombstoneMarker> subtrieForKeyRange(AbstractBounds<PartitionPosition> keyRange,
                                                                              @Nullable OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> base)
    {
        if (base == null)
            return null;
        PartitionPosition left = keyRange.left;
        PartitionPosition right = keyRange.right;
        boolean inclusiveLeft = keyRange instanceof Bounds || keyRange instanceof IncludingExcludingBounds;
        boolean inclusiveRight = keyRange instanceof Bounds || keyRange instanceof Range;
        if (filterFirst() && getFirst() != null)
        {
            int cmp = left.compareTo(getFirst());
            if (cmp < 0)
            {
                left = getFirst();
                inclusiveLeft = true;
            }
        }
        if (right != null && !right.isMinimum() && left.compareTo(right) > 0)
            return null;
        if (right != null && !right.isMinimum() && left.compareTo(right) == 0 && !(inclusiveLeft && inclusiveRight))
            return null;
        ByteComparable leftBound = left.isMinimum() ? null : left.asComparableBound(inclusiveLeft);
        ByteComparable rightBound = (right == null || right.isMinimum()) ? null : right.asComparableBound(!inclusiveRight);
        return base.subtrie(leftBound, rightBound);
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
        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = normalizePartitionTrie(tailTrie, targetMetadata);
        Object normalizedRoot = normalized == tailTrie ? rootContent : normalized.get(ByteComparable.EMPTY);
        int rowCount = 0;
        int tombstoneCount = 0;
        if (normalizedRoot instanceof TrieTablePartitionData)
        {
            TrieTablePartitionData pd = (TrieTablePartitionData) normalizedRoot;
            rowCount = pd.rowCountIncludingStatic;
            tombstoneCount = pd.tombstoneCount;
        }
        return TrieBackedPartition.create(key,
                                          targetMetadata.regularAndStaticColumns(),
                                          header.stats(),
                                          rowCount,
                                          tombstoneCount,
                                          normalized,
                                          targetMetadata,
                                          targetMetadata,
                                          false,
                                          false);
    }

    public final Builder unbuildTo(Builder builder, boolean sharedCopy)
    {
        Builder b = super.unbuildTo(builder, sharedCopy);
        if (builder.getFooter() == null)
            b.setFooter(footer);
        if (builder.getPartitionsFile() == null)
            b.setPartitionsFile(sharedCopy ? sharedCopyOrNull(partitionsFile) : partitionsFile);
        if (builder.samples == null)
            b.setSamples(samples);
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
        // The samples are kept: the reader is not usable without them.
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
        long count = 0;
        for (Range<Token> r : Range.normalize(ranges))
        {
            Range<PartitionPosition> bounds = Range.makeRowRange(r);
            if (!intersectsKeys(bounds))
                continue;
            // The partitions between the samples around each bound are counted as half the interval.
            long left = estimatedOrdinal(bounds.left, true);
            long right = bounds.right.isMinimum() ? footer.partitionCount : estimatedOrdinal(bounds.right, true);
            count += Math.max(1L, right - left);
        }
        return Math.min(count, footer.partitionCount);
    }

    private boolean intersectsKeys(AbstractBounds<PartitionPosition> bounds)
    {
        PartitionPosition first = getFirst();
        PartitionPosition last = getLast();
        boolean afterLeft = bounds.left.isMinimum() || (bounds.inclusiveLeft() ? last.compareTo(bounds.left) >= 0 : last.compareTo(bounds.left) > 0);
        boolean beforeRight = bounds.right.isMinimum() || (bounds.inclusiveRight() ? first.compareTo(bounds.right) <= 0 : first.compareTo(bounds.right) < 0);
        return afterLeft && beforeRight;
    }

    /// The estimated number of partitions before `position` (or also equal to it if `inclusive`).
    private long estimatedOrdinal(PartitionPosition position, boolean inclusive)
    {
        int before = samples.countBefore(position, inclusive, metadata().partitioner);
        if (before == 0)
            return 0;
        long next = before < samples.size() ? samples.ordinal(before) : footer.partitionCount;
        return (samples.ordinal(before - 1) + next + 1) / 2;
    }

    @Override
    public boolean isEstimationInformative()
    {
        return true;
    }

    @Override
    public Iterable<DecoratedKey> getKeySamples(Range<Token> range)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (Range<Token> unwrapped : range.unwrap())
        {
            Range<PartitionPosition> bounds = Range.makeRowRange(unwrapped);
            int from = samples.countBefore(bounds.left, true, metadata().partitioner);
            int to = bounds.right.isMinimum() ? samples.size() : samples.countBefore(bounds.right, true, metadata().partitioner);
            for (int i = from; i < to; ++i)
            {
                DecoratedKey key = samples.decoratedKey(i, metadata().partitioner);
                if (!filterFirst() || key.compareTo(getFirst()) >= 0)
                    keys.add(key);
            }
        }
        return keys;
    }

    /// Positions that cover the partitions in `bounds`, found from the samples without reading the index or the data.
    @Override
    public PartitionPositionBounds getApproximatePositionsForBounds(AbstractBounds<PartitionPosition> bounds)
    {
        if (footer.partitionCount == 0 || getFirst() == null || getLast() == null)
            return null;
        PartitionPosition left = bounds.left;
        if (filterFirst() && (left.isMinimum() || left.compareTo(getFirst()) < 0))
            left = getFirst();
        if (!intersectsKeys(bounds))
            return null;
        IPartitioner partitioner = metadata().partitioner;
        int before = left.isMinimum() ? 0 : samples.countBefore(left, false, partitioner);
        long lower = before == 0 ? 0L : samples.position(before - 1);
        long upper = uncompressedLength();
        if (!bounds.right.isMinimum())
        {
            int after = samples.countBefore(bounds.right, true, partitioner);
            if (after < samples.size())
                upper = samples.position(after);
        }
        return lower < upper ? new PartitionPositionBounds(lower, upper) : null;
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

    /// Looks the key up in the index alone; the position of an entry is where the frame of its partition starts.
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
        try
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
                Long root = indexTrie.get(dk);
                if (root != null)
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
                PartitionPosition searchKey = key;
                boolean inclusive = operator == Operator.GE;
                if (filterFirst() && getFirst() != null && searchKey.compareTo(getFirst()) < 0)
                {
                    searchKey = getFirst();
                    inclusive = true;
                }
                ByteComparable left = searchKey.isMinimum() ? null : searchKey.asComparableBound(inclusive);
                long[] found = { -1L };
                TrieTablePartitionIndex.walk(indexTrie.subtrie(left, null), Direction.FORWARD, (path, length, root) -> {
                    found[0] = root;
                    return false;
                });
                if (found[0] > 0)
                {
                    TrieRowIndexEntry entry = new TrieRowIndexEntry(frameStart(found[0]));
                    notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, operator, updateStats, entry);
                    return entry;
                }
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
                return null;
            }
        }
        catch (IOException | UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError | CorruptSSTableException e)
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

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key,
                                             Slices slices,
                                             ColumnFilter selectedColumns,
                                             boolean reversed,
                                             SSTableReadsListener listener)
    {
        if (rawTrie == null)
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

        listener.onSSTablePartitionIndexAccessed(this);
        Ref<SSTableReader> ref = refForRead();
        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> tail = rawTrie.tailTrie(key);
            if (tail == null)
            {
                Ref<SSTableReader> toRelease = ref;
                ref = null;
                if (toRelease != null)
                    toRelease.release();
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, Operator.EQ, true);
                return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
            }
            notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, Operator.EQ, true, new TrieRowIndexEntry(OnDiskDeletionAwareTrie.tailRootNodePosition(tail)));
            Object rootContent = tail.get(ByteComparable.EMPTY);
            TrieBackedPartition partition = wrapPartitionTrie(key, rootContent, tail, metadata());
            UnfilteredRowIterator delegate = partition.unfilteredIterator(selectedColumns, slices, reversed);
            return new RefHoldingRowIterator(this, delegate, ref);
        }
        catch (Throwable t)
        {
            if (ref != null)
                ref.release();
            if (t instanceof UncheckedIOException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError || t instanceof CorruptSSTableException)
                throw corrupt(t);
            throw t;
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
        long length = computeLengthForBounds(boundsList);
        return new TrieTableScanner(this, metadata, columns, dataRange, boundsList.iterator(), listener, length, isSimpleScanner);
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
        long length = computeLengthForBounds(keyRanges);
        return new TrieTableScanner(this, metadata, ColumnFilter.all(metadata), null, keyRanges.iterator(), SSTableReadsListener.NOOP_LISTENER, length, true);
    }

    @Override
    public ISSTableScanner getScanner(Iterator<AbstractBounds<PartitionPosition>> rangeIterator)
    {
        TableMetadata metadata = storedMetadata();
        return new TrieTableScanner(this, metadata, ColumnFilter.all(metadata), null, rangeIterator, SSTableReadsListener.NOOP_LISTENER, uncompressedLength(), true);
    }

    private long computeLengthForBounds(List<AbstractBounds<PartitionPosition>> boundsList)
    {
        long total = 0L;
        for (AbstractBounds<PartitionPosition> b : boundsList)
        {
            PartitionPositionBounds pb = getApproximatePositionsForBounds(b);
            if (pb != null)
                total += Math.max(0L, pb.upperPosition - pb.lowerPosition);
        }
        return total;
    }

    @Override
    public KeyReader keyReader() throws IOException
    {
        Trie<Long> view = indexTrie;
        if (filterFirst() && getFirst() != null)
            view = view.subtrie(getFirst().asComparableBound(true), null);
        return new TrieKeyReader(view, dfile, metadata(), refForRead(), null);
    }

    /// A key reader that reads the index alone, and the data file only for [KeyReader#dataPosition].
    static KeyReader openStandaloneKeyReader(FileHandle ownedDataFile, FileHandle ownedPartitionsFile, TrieTableFooter footer, TableMetadata metadata)
    {
        OnDiskTrie<Long> index = TrieTablePartitionIndex.indexTrie(TrieTablePartitionIndex.contentOf(ownedPartitionsFile), footer.rootPosition);
        return new TrieKeyReader(index, ownedDataFile, metadata, null, new FileHandle[]{ ownedDataFile, ownedPartitionsFile });
    }

    @Override
    public DecoratedKey firstKeyBeyond(PartitionPosition token)
    {
        if (footer.partitionCount == 0)
            return null;
        PartitionPosition searchKey = token;
        boolean inclusive = false;
        if (filterFirst() && getFirst() != null && searchKey.compareTo(getFirst()) < 0)
        {
            searchKey = getFirst();
            inclusive = true;
        }
        try
        {
            ByteComparable left = searchKey.isMinimum() ? null : searchKey.asComparableBound(inclusive);
            DecoratedKey[] found = { null };
            TrieTablePartitionIndex.walk(indexTrie.subtrie(left, null), Direction.FORWARD, (path, length, root) -> {
                found[0] = decorate(path, length, metadata());
                return false;
            });
            return found[0];
        }
        catch (IOException | UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw corrupt(e);
        }
    }

    private static DecoratedKey decorate(byte[] path, int length, TableMetadata metadata)
    {
        return BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path, 0, length),
                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                     metadata.partitioner);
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

        void row(Row row);
    }

    /// Gives every partition of this sstable and the rows [TrieBackedPartition.RowWalker] finds in it, in the order
    /// [TrieTableWriter] gave them to its observers. Cells of columns dropped from `targetMetadata` are left out, and a
    /// row that only held such cells is given as an empty row, so that index builds number rows as the writer did.
    /// Callers must hold a [Ref] to this reader.
    public void scanRowsForIndexBuild(TableMetadata targetMetadata, IndexBuildConsumer consumer)
    {
        // Always walk the full rawTrie (ignoring MOVED_START) so row IDs match shared per-SSTable components.
        try (ScanTrieSession scan = openScanRawTrie())
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> view = scan.trie();
            if (view == null)
                return;

            try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, PartitionTail> partitions =
                     new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(view, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                     {
                         @Override
                         protected PartitionTail mapContent(Object content,
                                                            DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                                            byte[] bytes,
                                                            int byteLength)
                         {
                             DecoratedKey key = BufferDecoratedKey.fromByteComparable(
                                 ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                 metadata().partitioner);
                             return new PartitionTail(key, tailTrie);
                         }
                     })
            {
                long length = uncompressedLength();
                long estimatedKeys = estimatedKeys();
                long partitionsGiven = 0;
                while (partitions.hasNext())
                {
                    PartitionTail partition = partitions.next();
                    long position = (long) ((double) length * partitionsGiven / Math.max(estimatedKeys, partitionsGiven + 1));
                    consumer.startPartition(partition.key, position);
                    ++partitionsGiven;
                    DeletionAwareTrie<Object, TrieTombstoneMarker> normalized = normalizePartitionTrie(partition.trie, targetMetadata);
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
                                normalized == partition.trie
                                ? rowTrie()
                                : normalized.tailTrie(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                path, rowStart, rowEnd - rowStart),
                                                      false);
                            consumer.row(rowTrie != null ? TrieBackedRow.create(targetMetadata, clustering, rowTrie) : BTreeRow.emptyRow(clustering));
                        }
                    }.walk(partition.trie);
                }
            }
        }
    }

    ScanTrieSession openScanRawTrie()
    {
        if (scanRawTrie == null)
            return ScanTrieSession.EMPTY;
        if (scanCombined.supportsConcurrentHolders(true))
            return new ScanTrieSession(scanRawTrie, null);
        TrieTablePartitionIndex.ScanChunkCache cache = new TrieTablePartitionIndex.ScanChunkCache(scanCombined);
        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> trie = openRawTrie(cache,
                                                                              footer,
                                                                              header,
                                                                              metadata(),
                                                                              descriptor.version.correspondingMessagingVersion(),
                                                                              false);
            return new ScanTrieSession(trie, cache);
        }
        catch (Throwable t)
        {
            Throwables.perform(t, cache::close);
            throw t;
        }
    }

    static final class ScanTrieSession implements AutoCloseable
    {
        static final ScanTrieSession EMPTY = new ScanTrieSession(null, null);

        @Nullable
        private final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        @Nullable
        private final TrieTablePartitionIndex.ScanChunkCache cache;

        ScanTrieSession(@Nullable DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable TrieTablePartitionIndex.ScanChunkCache cache)
        {
            this.trie = trie;
            this.cache = cache;
        }

        @Nullable
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie()
        {
            return trie;
        }

        @Override
        public void close()
        {
            if (cache != null)
                cache.close();
        }
    }

    private static final class PartitionTail
    {
        final DecoratedKey key;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;

        PartitionTail(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            this.key = key;
            this.trie = trie;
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
        private final Ref<SSTableReader> ref;
        private boolean closed;

        RefHoldingRowIterator(TrieTableReader sstable, UnfilteredRowIterator wrapped, @Nullable Ref<SSTableReader> ref)
        {
            this.sstable = sstable;
            this.wrapped = wrapped;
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
                wrapped.close();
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
                return wrapped.hasNext();
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                throw sstable.corrupt(e);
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
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                throw sstable.corrupt(e);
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
                    wrapped.close();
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
        private final Trie<Long> index;
        private final FileHandle dataFile;
        private final TableMetadata metadata;
        @Nullable
        private final Ref<SSTableReader> ref;
        @Nullable
        private final FileHandle[] ownedFiles;

        @Nullable
        private Cursor<Long> cursor;
        private final TriePathReconstructor path = new TriePathReconstructor();
        private DecoratedKey current;
        private long currentRoot;
        private long currentDataPosition = -1;
        private boolean closed;

        TrieKeyReader(Trie<Long> index,
                      FileHandle dataFile,
                      TableMetadata metadata,
                      @Nullable Ref<SSTableReader> ref,
                      @Nullable FileHandle[] ownedFiles)
        {
            this.index = index;
            this.dataFile = dataFile;
            this.metadata = metadata;
            this.ref = ref;
            this.ownedFiles = ownedFiles;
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
            return current != null ? current.getKey() : null;
        }

        @Override
        public long keyPositionForSecondaryIndex()
        {
            return dataPosition();
        }

        @Override
        public long dataPosition()
        {
            if (current == null)
                return -1;
            if (currentDataPosition < 0)
                currentDataPosition = frameStart(dataFile, currentRoot);
            return currentDataPosition;
        }

        @Override
        public boolean advance()
        {
            Long root = cursor != null ? cursor.advanceToContent(path) : null;
            return setCurrent(root);
        }

        private boolean setCurrent(@Nullable Long root)
        {
            currentDataPosition = -1;
            if (root == null)
            {
                current = null;
                closeCursor();
                return false;
            }
            current = decorate(path.keyBytes, path.keyPos, metadata);
            currentRoot = root;
            return true;
        }

        @Override
        public boolean isExhausted()
        {
            return current == null;
        }

        @Override
        public void reset()
        {
            closeCursor();
            path.resetPathLength(0);
            cursor = index.cursor(Direction.FORWARD);
            Long root = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            if (root == null)
                advance();
            else
                setCurrent(root);
        }

        private void closeCursor()
        {
            if (cursor != null)
            {
                cursor.close();
                cursor = null;
            }
        }

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                current = null;
                Throwable err = Throwables.perform((Throwable) null, this::closeCursor);
                if (ref != null)
                    err = Throwables.perform(err, ref::release);
                if (ownedFiles != null)
                    err = Throwables.close(err, Arrays.asList(ownedFiles));
                Throwables.maybeFail(err);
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
        private TrieTablePartitionIndex.Samples samples;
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

        public Builder setSamples(TrieTablePartitionIndex.Samples samples)
        {
            this.samples = samples;
            return this;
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
