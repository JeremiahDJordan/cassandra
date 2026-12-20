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
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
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
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Ref;

import static com.google.common.base.Preconditions.checkNotNull;

/// Reader for [TrieTableFormat] SSTables backed directly by an [OnDiskDeletionAwareTrie] over `dfile.rebuffererFactory()`.
///
/// Supports both standard [SSTableReader] / [org.apache.cassandra.db.UnfilteredSource] reads and direct zero-conversion
/// trie access ([rawTrie], [normalizedPartitionTrie]).
public class TrieTableReader extends SSTableReaderWithFilter
{
    private final TrieTableFooter footer;
    private final RebuffererFactory trieRebufferer;
    @Nullable
    private final OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie;
    @Nullable
    private final OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> streamingRawTrie;
    private final boolean reverseOrderPositions;

    public TrieTableReader(Builder builder, SSTable.Owner owner)
    {
        super(builder, owner);
        this.footer = checkNotNull(builder.getFooter(), "TrieTableFooter must be set");
        this.trieRebufferer = TrieIndexChunkCache.maybeWrap(dfile);
        this.rawTrie = openRawTrie(trieRebufferer, footer, header, metadata(), descriptor.version.correspondingMessagingVersion(), false);
        this.streamingRawTrie = openRawTrie(trieRebufferer, footer, header, metadata(), descriptor.version.correspondingMessagingVersion(), true);
        this.reverseOrderPositions = detectReverseOrderPositions(rawTrie, getFirst(), getLast());
        this.approximateBloomFilterMemorySize = isBloomFilterLoaded() ? filter.offHeapSize() : computeExpectedBloomFilterMemorySize();
    }

    @Override
    protected List<AutoCloseable> setupInstance(boolean trackHotness)
    {
        List<AutoCloseable> closeables = super.setupInstance(trackHotness);
        AutoCloseable cacheEvictor = TrieIndexChunkCache.evictionCloseable(trieRebufferer);
        if (cacheEvictor == null)
            return closeables;
        List<AutoCloseable> result = new ArrayList<>(closeables.size() + 1);
        result.addAll(closeables);
        result.add(cacheEvictor);
        return result;
    }

    private static boolean detectReverseOrderPositions(@Nullable OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                                       @Nullable DecoratedKey firstKey,
                                                       @Nullable DecoratedKey lastKey)
    {
        if (trie == null || firstKey == null || lastKey == null || firstKey.equals(lastKey))
            return false;
        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> firstTail = trie.tailTrie(firstKey);
            DeletionAwareTrie<Object, TrieTombstoneMarker> lastTail = trie.tailTrie(lastKey);
            long firstPos = OnDiskDeletionAwareTrie.tailRootNodePosition(firstTail);
            long lastPos = OnDiskDeletionAwareTrie.tailRootNodePosition(lastTail);
            return firstPos > 0 && lastPos > 0 && firstPos > lastPos;
        }
        catch (Throwable ignored)
        {
            return false;
        }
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

    private long normalizeNodePosition(@Nullable DecoratedKey key, long rawNodePos)
    {
        if (!filterFirst() && getFirst() != null && key != null && key.equals(getFirst()))
            return 0L;
        long len = uncompressedLength();
        if (len <= 1L)
            return 0L;
        long pos = rawNodePos;
        if (pos < 0L)
            return 0L;
        if (reverseOrderPositions && footer.rootPosition > 0)
            pos = footer.rootPosition - pos;
        if (pos <= 0L)
            return 1L;
        return Math.min(pos, len - 1L);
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
        DeserializationHelper desHelper = new DeserializationHelper(metadata, messagingVersion, DeserializationHelper.Flag.LOCAL);
        TrieTableSerDe.ContentSerDe contentSerDe = new TrieTableSerDe.ContentSerDe(header, desHelper, metadata.isCounter(), zeroCopyValueSlices);
        TrieTableSerDe.MarkerSerDe markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
        return OnDiskDeletionAwareTrie.open(rebuffererFactory,
                                            contentSerDe,
                                            markerSerDe,
                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                            footer.rootPosition);
    }

    public TrieTableFooter footer()
    {
        return footer;
    }

    FileHandle dataFileHandle()
    {
        return dfile;
    }

    @Nullable
    public DeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie()
    {
        return rawTrie;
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
        return TrieSchemaNormalizer.needsNormalization(targetMetadata,
                                                       header.columns(),
                                                       footer.staticIndexes,
                                                       footer.regularIndexes,
                                                       header.stats().minTimestamp);
    }

    public DeletionAwareTrie<Object, TrieTombstoneMarker> normalizePartitionTrie(DeletionAwareTrie<Object, TrieTombstoneMarker> tail,
                                                                                 TableMetadata targetMetadata)
    {
        return TrieSchemaNormalizer.normalizePartition(tail,
                                                       header.columns(),
                                                       footer.staticIndexes,
                                                       footer.regularIndexes,
                                                       header.stats().minTimestamp,
                                                       targetMetadata);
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
        private OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail;

        OpenedPartition(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                        @Nullable Object rootContent,
                        @Nullable OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positionedTail)
        {
            this.trie = trie;
            this.rootContent = rootContent;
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

    /// Descends once to `key`, recording internal partition-index chunks in [TrieIndexChunkCache] when active, and
    /// returns both the partition trie, its root content, and an optional reusable forward cursor.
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

        boolean prevRecording = TrieIndexChunkCache.beginIndexDescent();
        OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> positioned = null;
        try
        {
            positioned = base.openTailForRead(key);
        }
        finally
        {
            TrieIndexChunkCache.endIndexDescent(prevRecording, positioned != null ? positioned.activeRebufferer() : null);
        }
        if (positioned == null)
            return null;
        if (!needsNorm)
            return new OpenedPartition(positioned.tailTrie, positioned.rootContent, positioned);

        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> norm = normalizePartitionTrie(positioned.tailTrie, targetMetadata);
            return new OpenedPartition(norm, norm.get(ByteComparable.EMPTY), null);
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
        boolean prevRecording = TrieIndexChunkCache.beginIndexDescent();
        DeletionAwareTrie<Object, TrieTombstoneMarker> partTrie;
        try
        {
            partTrie = base.tailTrie(key);
        }
        finally
        {
            TrieIndexChunkCache.endIndexDescent(prevRecording, null);
        }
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
        DeletionAwareTrie<Object, TrieTombstoneMarker> normalized =
            TrieSchemaNormalizer.normalizePartition(tailTrie,
                                                    header.columns(),
                                                    footer.staticIndexes,
                                                    footer.regularIndexes,
                                                    header.stats().minTimestamp,
                                                    targetMetadata);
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
                if (!reverseOrderPositions && dataStart > 0)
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
        // TrieTableReader keeps no separate in-memory index structures beyond the small footer and Bloom filter.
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
        // Count partitions matching the requested ranges via fast partition-root skip walk.
        long count = 0;
        if (rawTrie == null)
            return 0L;
        try
        {
            for (Range<Token> r : Range.normalize(ranges))
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> sub = subtrieForTokenRange(r);
                if (sub == null)
                    continue;
                try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, Boolean> it =
                         new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                         {
                             @Override
                             protected Boolean mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                             {
                                 return Boolean.TRUE;
                             }
                         })
                {
                    while (it.hasNext())
                    {
                        it.next();
                        ++count;
                    }
                }
            }
            return count;
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw corrupt(e);
        }
    }

    @Nullable
    private DeletionAwareTrie<Object, TrieTombstoneMarker> subtrieForTokenRange(Range<Token> nonWrappingRange)
    {
        if (rawTrie == null)
            return null;
        Range<PartitionPosition> pr = Range.makeRowRange(nonWrappingRange);
        PartitionPosition leftPos = pr.left;
        boolean includeLeft = false;
        if (filterFirst() && getFirst() != null && (leftPos.isMinimum() || leftPos.compareTo(getFirst()) < 0))
        {
            leftPos = getFirst();
            includeLeft = true;
        }
        PartitionPosition rightPos = pr.right;
        if (!rightPos.isMinimum() && !leftPos.isMinimum())
        {
            int cmp = leftPos.compareTo(rightPos);
            if (cmp > 0 || (cmp == 0 && !includeLeft))
                return null;
        }
        ByteComparable left = leftPos.isMinimum() ? null : leftPos.asComparableBound(includeLeft);
        ByteComparable right = rightPos.isMinimum() ? null : rightPos.asComparableBound(false);
        return rawTrie.subtrie(left, right);
    }

    @Override
    public boolean isEstimationInformative()
    {
        return true;
    }

    @Override
    public Iterable<DecoratedKey> getKeySamples(Range<Token> range)
    {
        List<DecoratedKey> samples = new ArrayList<>();
        if (rawTrie == null)
            return samples;
        int i = 0;
        try
        {
            for (Range<Token> unwrapped : range.unwrap())
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> sub = subtrieForTokenRange(unwrapped);
                if (sub == null)
                    continue;
                try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, DecoratedKey> it =
                         new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                         {
                             @Override
                             protected DecoratedKey mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                             {
                                 return BufferDecoratedKey.fromByteComparable(
                                     ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                     metadata().partitioner);
                             }
                         })
                {
                    while (it.hasNext())
                    {
                        DecoratedKey k = it.next();
                        if ((i++ & 127) == 0)
                            samples.add(k);
                    }
                }
            }
            return samples;
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw corrupt(e);
        }
    }

    @Override
    public List<PartitionPositionBounds> getPositionsForRanges(Collection<Range<Token>> ranges)
    {
        if (rawTrie == null || getFirst() == null || getLast() == null)
            return Collections.emptyList();

        List<Range<Token>> normalized = Range.normalize(ranges);
        if (normalized.isEmpty())
            return Collections.emptyList();

        if (rangesCoverEntireTable(normalized))
            return Collections.singletonList(new PartitionPositionBounds(0L, uncompressedLength()));

        long matchedKeys = estimatedKeysForRanges(normalized);
        if (matchedKeys <= 0L)
            return Collections.emptyList();

        long len = uncompressedLength();
        long totalKeys = Math.max(1L, footer.partitionCount);
        long estBytes = Math.max(1L, (long) (((double) len * matchedKeys) / totalKeys));
        if (len > 1L && estBytes >= len)
            estBytes = len - 1L;
        return Collections.singletonList(new PartitionPositionBounds(0L, Math.min(estBytes, len)));
    }

    @Override
    public PartitionPositionBounds getPositionsForBounds(AbstractBounds<PartitionPosition> bounds)
    {
        if (rawTrie == null || getFirst() == null || getLast() == null)
            return null;

        long len = uncompressedLength();
        if (!filterFirst() && boundsCoverEntireTable(bounds))
            return new PartitionPositionBounds(0L, len);

        // O(1) trie existence check: stop at the very first matching partition instead of walking the entire range.
        boolean hasMatch = false;
        try
        {
            for (AbstractBounds<PartitionPosition> unwrapped : bounds.unwrap())
            {
                PartitionPosition leftPos = unwrapped.left;
                boolean includeLeft = unwrapped.inclusiveLeft();
                if (filterFirst() && (leftPos.isMinimum() || leftPos.compareTo(getFirst()) < 0))
                {
                    leftPos = getFirst();
                    includeLeft = true;
                }
                PartitionPosition rightPos = unwrapped.right;
                boolean includeRight = unwrapped.inclusiveRight();
                if (!rightPos.isMinimum() && !leftPos.isMinimum())
                {
                    int cmp = leftPos.compareTo(rightPos);
                    if (cmp > 0 || (cmp == 0 && !(includeLeft && includeRight)))
                        continue;
                }
                ByteComparable left = leftPos.isMinimum() ? null : leftPos.asComparableBound(includeLeft);
                ByteComparable right = rightPos.isMinimum() ? null : rightPos.asComparableBound(!includeRight);
                DeletionAwareTrie<Object, TrieTombstoneMarker> sub = rawTrie.subtrie(left, right);
                try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, Boolean> it =
                         new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                         {
                             @Override
                             protected Boolean mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                             {
                                 return Boolean.TRUE;
                             }
                         })
                {
                    if (it.hasNext())
                    {
                        hasMatch = true;
                        break;
                    }
                }
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw corrupt(e);
        }

        if (!hasMatch)
            return null;

        long left = getPosition(bounds.left, bounds.inclusiveLeft() ? Operator.GE : Operator.GT);
        long right = bounds.right.isMinimum()
                     ? len
                     : getPosition(bounds.right, bounds.inclusiveRight() ? Operator.GT : Operator.GE);
        if (right < 0L)
            right = len;
        if (left >= 0L && left < right)
            return new PartitionPositionBounds(left, Math.min(right, len));
        long estEnd = len > 1L ? len - 1L : len;
        return new PartitionPositionBounds(0L, Math.max(1L, estEnd));
    }

    private boolean boundsCoverEntireTable(AbstractBounds<PartitionPosition> bounds)
    {
        if (filterFirst() || getFirst() == null || getLast() == null)
            return false;
        for (AbstractBounds<PartitionPosition> unwrapped : bounds.unwrap())
        {
            boolean coversFirst = unwrapped.left.isMinimum()
                                  || (unwrapped.inclusiveLeft() ? unwrapped.left.compareTo(getFirst()) <= 0 : unwrapped.left.compareTo(getFirst()) < 0);
            boolean coversLast = unwrapped.right.isMinimum()
                                 || (unwrapped.inclusiveRight() ? unwrapped.right.compareTo(getLast()) >= 0 : unwrapped.right.compareTo(getLast()) > 0);
            if (coversFirst && coversLast)
                return true;
        }
        return false;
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

    @Override
    protected AbstractRowIndexEntry getRowIndexEntry(PartitionPosition key,
                                                     Operator operator,
                                                     boolean updateStats,
                                                     SSTableReadsListener listener)
    {
        if (rawTrie == null)
        {
            notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
            return null;
        }
        try
        {
            if (operator == Operator.EQ)
            {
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
                DeletionAwareTrie<Object, TrieTombstoneMarker> tail = rawTrie.tailTrie(dk);
                if (tail != null && tail.get(ByteComparable.EMPTY) != null)
                {
                    long pos = normalizeNodePosition(dk, OnDiskDeletionAwareTrie.tailRootNodePosition(tail));
                    TrieRowIndexEntry entry = new TrieRowIndexEntry(pos);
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
                DeletionAwareTrie<Object, TrieTombstoneMarker> sub = rawTrie.subtrie(left, null);
                try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TrieRowIndexEntry> it =
                         new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                         {
                             @Override
                             protected TrieRowIndexEntry mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                             {
                                 DecoratedKey matchedKey = BufferDecoratedKey.fromByteComparable(
                                     ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                     metadata().partitioner);
                                 long nodePos = OnDiskDeletionAwareTrie.tailRootNodePosition(tailTrie);
                                 if (nodePos < 0L)
                                     nodePos = OnDiskDeletionAwareTrie.tailRootNodePosition(rawTrie.tailTrie(matchedKey));
                                 return new TrieRowIndexEntry(normalizeNodePosition(matchedKey, nodePos));
                             }
                         })
                {
                    if (it.hasNext())
                    {
                        TrieRowIndexEntry entry = it.next();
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
        if (filterFirst() && getFirst() != null && key.compareTo(getFirst()) < 0)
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

        Ref<SSTableReader> ref = ref();
        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> tail = rawTrie.tailTrie(key);
            if (tail == null)
            {
                ref.release();
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, Operator.EQ, true);
                return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);
            }
            notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, Operator.EQ, true, new TrieRowIndexEntry(normalizeNodePosition(key, OnDiskDeletionAwareTrie.tailRootNodePosition(tail))));
            Object rootContent = tail.get(ByteComparable.EMPTY);
            TrieBackedPartition partition = wrapPartitionTrie(key, rootContent, tail, metadata());
            UnfilteredRowIterator delegate = partition.unfilteredIterator(selectedColumns, slices, reversed);
            return new RefHoldingRowIterator(this, delegate, ref);
        }
        catch (Throwable t)
        {
            ref.release();
            if (t instanceof UncheckedIOException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError || t instanceof CorruptSSTableException)
                throw corrupt(t);
            throw t;
        }
    }

    @Override
    public ISSTableScanner getScanner()
    {
        return getScanner(ColumnFilter.all(metadata()), null, SSTableReadsListener.NOOP_LISTENER, true);
    }

    public ISSTableScanner getScanner(ColumnFilter columns, DataRange dataRange, SSTableReadsListener listener)
    {
        return getScanner(columns, dataRange, listener, false);
    }

    private ISSTableScanner getScanner(ColumnFilter columns, DataRange dataRange, SSTableReadsListener listener, boolean isSimpleScanner)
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
        return new TrieTableScanner(this, columns, dataRange, boundsList.iterator(), listener, length, isSimpleScanner);
    }

    @Override
    public UnfilteredPartitionIterator partitionIterator(ColumnFilter columnFilter,
                                                         DataRange dataRange,
                                                         SSTableReadsListener listener)
    {
        return getScanner(columnFilter, dataRange, listener, false);
    }

    @Override
    public ISSTableScanner getScanner(Collection<Range<Token>> ranges)
    {
        if (ranges == null)
            return getScanner();
        List<AbstractBounds<PartitionPosition>> keyRanges = new ArrayList<>(ranges.size());
        for (Range<Token> r : Range.normalize(ranges))
            keyRanges.add(Range.makeRowRange(r));
        long length = computeLengthForBounds(keyRanges);
        return new TrieTableScanner(this, ColumnFilter.all(metadata()), null, keyRanges.iterator(), SSTableReadsListener.NOOP_LISTENER, length, true);
    }

    @Override
    public ISSTableScanner getScanner(Iterator<AbstractBounds<PartitionPosition>> rangeIterator)
    {
        return new TrieTableScanner(this, ColumnFilter.all(metadata()), null, rangeIterator, SSTableReadsListener.NOOP_LISTENER, uncompressedLength(), true);
    }

    private long computeLengthForBounds(List<AbstractBounds<PartitionPosition>> boundsList)
    {
        long total = 0L;
        for (AbstractBounds<PartitionPosition> b : boundsList)
        {
            PartitionPositionBounds pb = getPositionsForBounds(b);
            if (pb != null)
                total += Math.max(0L, pb.upperPosition - pb.lowerPosition);
        }
        return total;
    }

    @Override
    public KeyReader keyReader() throws IOException
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> view = rawTrie;
        if (view != null && filterFirst() && getFirst() != null)
            view = view.subtrie(getFirst().asComparableBound(true), null);
        return new TrieKeyReader(view, metadata(), ref(), null);
    }

    static KeyReader openStandaloneKeyReader(FileHandle ownedDataFile,
                                             TrieTableFooter footer,
                                             SerializationHeader header,
                                             TableMetadata metadata,
                                             int messagingVersion)
    {
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> trie = openRawTrie(ownedDataFile.rebuffererFactory(), footer, header, metadata, messagingVersion, false);
        return new TrieKeyReader(trie, metadata, null, ownedDataFile);
    }

    @Override
    public DecoratedKey firstKeyBeyond(PartitionPosition token)
    {
        if (rawTrie == null)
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
            DeletionAwareTrie<Object, TrieTombstoneMarker> sub = rawTrie.subtrie(left, null);
            try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, DecoratedKey> it =
                     new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                     {
                         @Override
                         protected DecoratedKey mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                         {
                             return BufferDecoratedKey.fromByteComparable(
                                 ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                 metadata().partitioner);
                         }
                     })
            {
                return it.hasNext() ? it.next() : null;
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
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

        void row(Row row);
    }

    /// Gives every partition of this sstable and the rows [TrieBackedPartition.RowWalker] finds in it, in the order
    /// [TrieTableWriter] gave them to its observers. Cells of columns dropped from `targetMetadata` are left out, and a
    /// row that only held such cells is given as an empty row, so that index builds number rows as the writer did.
    /// Callers must hold a [Ref] to this reader.
    public void scanRowsForIndexBuild(TableMetadata targetMetadata, IndexBuildConsumer consumer)
    {
        // Always walk the full rawTrie (ignoring MOVED_START) so row IDs match shared per-SSTable components.
        DeletionAwareTrie<Object, TrieTombstoneMarker> view = rawTrie;
        if (view == null)
            return;

        try (TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, PartitionTail> partitions =
                 new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(view, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                 {
                     @Override
                     protected PartitionTail mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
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
                            : normalized.tailTrie(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path, rowStart, rowEnd - rowStart), false);
                        consumer.row(rowTrie != null ? TrieBackedRow.create(targetMetadata, clustering, rowTrie) : BTreeRow.emptyRow(clustering));
                    }
                }.walk(partition.trie);
            }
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
        private final Ref<SSTableReader> ref;
        private boolean closed;

        RefHoldingRowIterator(TrieTableReader sstable, UnfilteredRowIterator wrapped, Ref<SSTableReader> ref)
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
                    ref.release();
                }
            }
        }
    }

    private static final class TrieKeyReader implements KeyReader
    {
        @Nullable
        private final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        private final TableMetadata metadata;
        @Nullable
        private final Ref<SSTableReader> ref;
        @Nullable
        private final FileHandle ownedDataFile;

        @Nullable
        private TrieTailsIterator<Object, DecoratedKey, ?> iter;
        private DecoratedKey current;
        private boolean closed;

        TrieKeyReader(@Nullable DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                      TableMetadata metadata,
                      @Nullable Ref<SSTableReader> ref,
                      @Nullable FileHandle ownedDataFile)
        {
            this.trie = trie;
            this.metadata = metadata;
            this.ref = ref;
            this.ownedDataFile = ownedDataFile;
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
            return 0L;
        }

        @Override
        public long dataPosition()
        {
            return 0L;
        }

        @Override
        public boolean advance()
        {
            if (iter != null && iter.hasNext())
            {
                current = iter.next();
                return true;
            }
            current = null;
            return false;
        }

        @Override
        public boolean isExhausted()
        {
            return current == null;
        }

        @Override
        public void reset()
        {
            closeIter();
            if (trie == null)
            {
                current = null;
                return;
            }
            iter = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(trie, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
            {
                @Override
                protected DecoratedKey mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
                {
                    return BufferDecoratedKey.fromByteComparable(
                        ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                        metadata.partitioner);
                }
            };
            advance();
        }

        private void closeIter()
        {
            if (iter != null)
            {
                iter.close();
                iter = null;
            }
        }

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                closeIter();
                current = null;
                if (ref != null)
                    ref.release();
                if (ownedDataFile != null)
                    ownedDataFile.close();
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

        @Override
        protected TrieTableReader buildInternal(Owner owner)
        {
            return new TrieTableReader(this, owner);
        }
    }
}
