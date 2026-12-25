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

package org.apache.cassandra.db.compaction;

import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.PurgeFunction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.ColumnsByIndex;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnpackedCellsTrie;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeState;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.RecordedRangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.LiveRowCopy;
import org.apache.cassandra.io.sstable.format.trie.LiveSummary;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableWriter;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/// Ascending partition-ordered multi-way trie compactor for [TrieTableReader] inputs.
///
/// Walks partitions in strictly ascending [DecoratedKey] order so [CompactionController#getPurgeEvaluator(DecoratedKey)]
/// (and its forward-only `OverlapIterator`) runs with exact `PurgeFunction` semantics:
/// - `gcBefore` grace-period check (`localDeletionTime < gcBefore || ignoreGcGrace`)
/// - `onlyPurgeRepairedTombstones` / `oldestUnrepairedTombstone` check
/// - `controller.getPurgeEvaluator(dk)` overlap check (computed lazily per partition)
/// - Independent purging of left, right, and point deletion bounds on every range marker
/// - Expired cell conversion to tombstones (matching `CellData.purge`), moving unpurgeable dead/expired cells into
///   `TrieTable`'s on-disk deletion branch as [TrieTombstoneMarker.Kind#CELL] point markers
/// - Dropping empty post-purge partitions and invalidating row cache via `realm.invalidateCachedPartition(dk)`
public final class TrieCompactionMerger implements AutoCloseable
{
    private static final DeletionAwareTrie.CollectionMergeResolver<Object, TrieTombstoneMarker> MERGE_RESOLVER =
        new DeletionAwareTrie.CollectionMergeResolver<>()
        {
            @Override
            public Object resolve(Object c1, Object c2)
            {
                return mergeContentPair(c1, c2);
            }

            @Override
            public Object resolve(Collection<Object> contents)
            {
                Object acc = null;
                for (Object c : contents)
                    acc = acc == null ? c : mergeContentPair(acc, c);
                return acc;
            }

            @Override
            public TrieTombstoneMarker resolveMarkers(Collection<TrieTombstoneMarker> markers)
            {
                return TrieTombstoneMarker.merge(markers);
            }

            @Override
            public TrieTombstoneMarker resolveMarkers(TrieTombstoneMarker c1, TrieTombstoneMarker c2)
            {
                return c2.mergeWith(c1);
            }

            @Override
            public Object applyMarker(TrieTombstoneMarker marker, Object content)
            {
                return applyDeletionToContent(marker, content);
            }

            @Override
            public boolean deletionsAtFixedPoints()
            {
                return true;
            }
        };

    private final CompactionController controller;
    private final TableMetadata metadata;
    private final long nowInSec;
    private final long gcBefore;
    private final long oldestUnrepairedTombstone;
    private final boolean onlyPurgeRepairedTombstones;
    private final OperationType operationType;
    private final long totalUncompressedBytes;
    private final long totalCompressedBytes;

    private final List<SourceReader> sources;
    private final PriorityQueue<SourceReader> heap;
    private final long totalEstimatedKeys;
    private long partitionsRead;
    private long partitionsWritten;
    private long estimatedBytesRead;

    // reused for all partitions
    private final List<SourceReader> currentSources = new ArrayList<>();
    private final TriePathReconstructor path = new TriePathReconstructor();
    private final RecordedRangeTrie<TrieTombstoneMarker> recordedDeletions = new RecordedRangeTrie<>(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
    private final PathBuffer rowPath = new PathBuffer();
    private final PathBuffer complexColumnPath = new PathBuffer();
    private final int[] columnEnd = new int[1];
    private final LiveRowCopy rowCopy = new LiveRowCopy();
    /// The last sstable written to, and whether rows can be copied to it as they are encoded.
    private TrieTableWriter currentWriter;
    private ColumnsByIndex currentColumns;
    private boolean canCopyRows;

    public TrieCompactionMerger(OperationType operationType,
                                Collection<SSTableReader> sstables,
                                @Nullable Range<Token> tokenRange,
                                CompactionController controller,
                                long nowInSec)
    {
        this.operationType = operationType;
        this.controller = controller;
        this.metadata = controller.realm.metadata();
        this.nowInSec = nowInSec;
        this.gcBefore = controller.gcBefore;
        this.onlyPurgeRepairedTombstones = controller.realm.onlyPurgeRepairedTombstones();
        this.oldestUnrepairedTombstone = computeOldestUnrepairedTombstone(sstables);

        long uncompressed = 0L;
        long compressed = 0L;
        long estimatedKeys = 0L;
        this.sources = new ArrayList<>(sstables.size());
        this.heap = new PriorityQueue<>(Math.max(1, sstables.size()));
        try
        {
            for (SSTableReader reader : sstables)
            {
                TrieTableReader trieReader = (TrieTableReader) reader;
                uncompressed += trieReader.uncompressedLength();
                compressed += trieReader.onDiskLength();
                estimatedKeys += Math.max(1L, trieReader.estimatedKeys());
                SourceReader src = new SourceReader(trieReader, tokenRange);
                sources.add(src);
                if (src.hasCurrent())
                    heap.add(src);
            }
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
        this.totalUncompressedBytes = uncompressed;
        this.totalCompressedBytes = compressed;
        this.totalEstimatedKeys = estimatedKeys;
    }

    private static long computeOldestUnrepairedTombstone(Collection<SSTableReader> sstables)
    {
        long oldest = Long.MAX_VALUE;
        for (SSTableReader sstable : sstables)
        {
            if (!sstable.isRepaired())
                oldest = Math.min(oldest, sstable.getMinLocalDeletionTime());
        }
        return oldest;
    }

    public boolean hasNext()
    {
        return !heap.isEmpty();
    }

    /// Merges, purges, and writes the next partition in ascending key order. Returns true if a non-empty partition
    /// was written.
    public boolean compactNextPartition(CompactionAwareWriter writer)
    {
        if (heap.isEmpty())
            return false;

        // The output sstable numbers the columns as the table was when its writer was created, which a schema change
        // during the compaction can make differ from the writers before it.
        TrieTableWriter trieWriter = (TrieTableWriter) writer.trieWriterFor(heap.peek().currentKey);
        TableMetadata target = trieWriter.writeMetadata();
        if (trieWriter != currentWriter)
        {
            currentWriter = trieWriter;
            currentColumns = ColumnsByIndex.of(target.regularAndStaticColumns());
            canCopyRows = canCopyRowsTo(trieWriter);
        }

        // The sources move on after the partition is written, as it is walked with their cursors.
        currentSources.clear();
        SourceReader first = heap.poll();
        currentSources.add(first);
        DecoratedKey key = first.currentKey;
        while (!heap.isEmpty() && heap.peek().currentKey.equals(key))
            currentSources.add(heap.poll());

        boolean isWritten = compactPartition(key, writer, trieWriter, target);
        for (SourceReader source : currentSources)
            advanceAndReheap(source);
        if (isWritten)
            ++partitionsWritten;
        return isWritten;
    }

    private boolean canCopyRowsTo(TrieTableWriter writer)
    {
        if (writer.writeMetadata().isCounter())
            return false;
        for (SourceReader source : sources)
        {
            if (!writer.canCopyPartitionsOf(source.sstable))
                return false;
        }
        return true;
    }

    /// Merges, purges and writes the partition that `currentSources` are at. Returns false if nothing of it is left.
    private boolean compactPartition(DecoratedKey key, CompactionAwareWriter writer, TrieTableWriter trieWriter, TableMetadata target)
    {
        partitionsRead += currentSources.size();
        // Update progress estimate monotonically.
        estimatedBytesRead = Math.min(totalUncompressedBytes,
                                      (long) (((double) totalUncompressedBytes * partitionsRead) / Math.max(totalEstimatedKeys, partitionsRead)));

        SourceReader first = currentSources.get(0);
        if (currentSources.size() == 1 && copyAsIs(first, trieWriter))
            return true;

        List<TrieTableReader> inputReaders = new ArrayList<>(currentSources.size());
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs = new ArrayList<>(currentSources.size());
        EncodingStats encodingStats = first.currentData.encodingStats;
        boolean hasDeletions = false;
        boolean validateDeletions = DatabaseDescriptor.getCorruptedTombstoneStrategy() != Config.CorruptedTombstoneStrategy.disabled;
        for (SourceReader source : currentSources)
        {
            if (source != first)
                encodingStats = encodingStats.mergeWith(source.currentData.encodingStats);
            if (validateDeletions)
                validateDeletionBranch(key, source, target);
            try
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> partition = source.partitions.trieForWalk(source.deletedBy);
                hasDeletions |= partition.hasDeletionBranchAtRoot();
                inputReaders.add(source.sstable);
                inputs.add(source.sstable.normalizePartitionTrie(partition, target));
            }
            catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                throw source.sstable.corrupt(e);
            }
        }

        DeletionAwareTrie<Object, TrieTombstoneMarker> mergedView =
            inputs.size() == 1 ? inputs.get(0) : DeletionAwareTrie.merge(inputs, MERGE_RESOLVER);

        boolean written;
        try
        {
            written = mergeAndPurge(key, inputReaders, inputs, mergedView, hasDeletions, validateDeletions, encodingStats, trieWriter);
        }
        catch (TrieSpaceExhaustedException e)
        {
            // The deletions of the partition exceeded in-memory trie capacity; fall back to row-by-row purge and append.
            if (trieWriter.isWritingPartition())
                trieWriter.abortCompactedPartition();
            return compactLargePartitionFallback(key, inputReaders, inputs, writer, target);
        }
        catch (Throwable t)
        {
            if (trieWriter.isWritingPartition())
                trieWriter.abortCompactedPartition();
            throw t;
        }

        if (!written)
        {
            if (operationType == OperationType.COMPACTION)
                controller.realm.invalidateCachedPartition(key);
            return false;
        }
        return true;
    }

    /// Copies the partition of a single input as it is when it has nothing that compaction could change: no deletions or
    /// tombstone cells, and nothing that has expired.
    private boolean copyAsIs(SourceReader source, TrieTableWriter writer)
    {
        TrieTablePartitionData partitionData = source.currentData;
        if (partitionData.liveSummary == null
            || !partitionData.liveSummary.isAllLiveAt(nowInSec)
            || !writer.canCopyPartitionsOf(source.sstable))
            return false;
        writer.copyPartition(source.currentKey, source.scan, source.currentRoot, source.partitions.rootChildrenEnd(), source.partitions.trie(), partitionData);
        return true;
    }

    private boolean compactLargePartitionFallback(DecoratedKey key,
                                                  List<TrieTableReader> inputReaders,
                                                  List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs,
                                                  CompactionAwareWriter writer,
                                                  TableMetadata target)
    {
        try
        {
            List<DeletionAwareTrie<Object, TrieTombstoneMarker>> unpacked = unpacked(inputs);
            TrieBackedPartition partition = TrieBackedPartition.create(key,
                                                                       target.regularAndStaticColumns(),
                                                                       EncodingStats.NO_STATS,
                                                                       0,
                                                                       0,
                                                                       unpacked.size() == 1 ? unpacked.get(0) : DeletionAwareTrie.merge(unpacked, MERGE_RESOLVER),
                                                                       target,
                                                                       target,
                                                                       false,
                                                                       false);
            class SinglePartitionPurger extends PurgeFunction
            {
                SinglePartitionPurger()
                {
                    super(nowInSec,
                          gcBefore,
                          oldestUnrepairedTombstone,
                          onlyPurgeRepairedTombstones,
                          target.enforceStrictLiveness());
                }

                @Override
                protected LongPredicate getPurgeEvaluator()
                {
                    return controller.getPurgeEvaluator(key);
                }

                @Override
                protected boolean shouldIgnoreGcGrace()
                {
                    return controller.realm.shouldIgnoreGcGraceForKey(key);
                }

                UnfilteredRowIterator purgePartition(UnfilteredRowIterator raw)
                {
                    return applyToPartition(raw);
                }
            }
            try (UnfilteredRowIterator raw = partition.unfilteredIterator();
                 UnfilteredRowIterator purged = new SinglePartitionPurger().purgePartition(raw))
            {
                if (purged == null || purged.isEmpty())
                {
                    if (operationType == OperationType.COMPACTION)
                        controller.realm.invalidateCachedPartition(key);
                    return false;
                }
                return writer.append(purged) != null;
            }
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }
    }

    private List<DeletionAwareTrie<Object, TrieTombstoneMarker>> unpacked(List<DeletionAwareTrie<Object, TrieTombstoneMarker>> partitions)
    {
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> unpacked = new ArrayList<>(partitions.size());
        for (DeletionAwareTrie<Object, TrieTombstoneMarker> partition : partitions)
            unpacked.add(UnpackedCellsTrie.of(partition, currentColumns));
        return unpacked;
    }

    private void advanceAndReheap(SourceReader src)
    {
        src.advance();
        if (src.hasCurrent())
            heap.add(src);
    }

    public long bytesRead()
    {
        return estimatedBytesRead;
    }

    public long totalCompressedSize()
    {
        return totalCompressedBytes;
    }

    public long partitionsRead()
    {
        return partitionsRead;
    }

    public long partitionsWritten()
    {
        return partitionsWritten;
    }

    @Override
    public void close()
    {
        for (SourceReader src : sources)
            src.close();
        heap.clear();
        sources.clear();
    }

    /// Gives the live content of a merged partition to the writer, starting the partition when there is some.
    private static final class PartitionEmitter
    {
        final TrieTableWriter writer;
        final DecoratedKey key;
        final EncodingStats encodingStats;
        boolean started;

        PartitionEmitter(TrieTableWriter writer, DecoratedKey key, EncodingStats encodingStats)
        {
            this.encodingStats = encodingStats;
            this.writer = writer;
            this.key = key;
        }

        void emitCell(byte[] path, int length, CellData<?, ?> cell)
        {
            start();
            writer.addCompactedCell(path, length, cell);
        }

        void emitRow(byte[] path, int length, LivenessInfo liveness)
        {
            start();
            writer.startCompactedRow(path, length, liveness);
        }

        void emitCells(byte[] path, int length, PackedCells cells)
        {
            start();
            writer.addCompactedCells(path, length, cells);
        }

        void emitRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells)
        {
            start();
            writer.addCompactedRow(path, length, liveness, cells);
        }

        /// What adds deletions that are kept to the deletion branch.
        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> deletionMutator()
        {
            start();
            return writer.compactedDeletionMutator();
        }

        void start()
        {
            if (!started)
            {
                writer.startCompactedPartition(key, encodingStats);
                started = true;
            }
        }
    }

    /// The path of a row or column whose content is being walked.
    private static final class PathBuffer
    {
        byte[] bytes = new byte[64];
        int length = -1;

        void set(TriePathReconstructor path)
        {
            set(path, path.keyPos);
        }

        void set(TriePathReconstructor path, int length)
        {
            if (bytes.length < length)
                bytes = new byte[Math.max(length, bytes.length * 2)];
            System.arraycopy(path.keyBytes, 0, bytes, 0, length);
            this.length = length;
        }

        void clear()
        {
            length = -1;
        }

        boolean isSet()
        {
            return length >= 0;
        }

        boolean isProperPrefixOf(TriePathReconstructor path)
        {
            return isProperPrefixOf(path.keyBytes, path.keyPos);
        }

        boolean isProperPrefixOf(byte[] path, int pathLength)
        {
            return isSet() && length < pathLength && Arrays.equals(bytes, 0, length, path, 0, length);
        }

        byte[] append(byte[] suffix)
        {
            byte[] path = Arrays.copyOf(bytes, length + suffix.length);
            System.arraycopy(suffix, 0, path, length, suffix.length);
            return path;
        }

        byte[] copy()
        {
            return Arrays.copyOf(bytes, length);
        }
    }

    /// What the partition data has about the deletions of a partition.
    private static final class DeletionSummary
    {
        int boundaryCount;
        int tombstoneCount;
        int flags;
        long maxTimestamp = Long.MIN_VALUE;
        /// Whether there is a marker of a row or column without deletions of its own, as when a newer deletion covers them.
        boolean hasEmptyLevel;
        private boolean isInRow;
        private boolean isRowEmpty;
        private boolean isInColumn;
        private boolean isColumnEmpty;

        boolean isEmpty()
        {
            return flags == 0;
        }

        void add(TrieTombstoneMarker marker, TriePathReconstructor path, boolean isReturn)
        {
            flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
            if (marker.isBoundary())
                ++boundaryCount;
            if (!isReturn && startsRowOrAboveDeletion(marker, path.keyPos == 0))
                ++tombstoneCount;
            if (isPartitionOrStatic(marker, TrieBackedPartition.isStaticClusteringPath(path.keyBytes, 0, path.keyPos)))
                flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            maxTimestamp = Math.max(maxTimestamp, maxTimestampOf(marker));
            checkLevels(marker, isReturn);
        }

        private void checkLevels(TrieTombstoneMarker marker, boolean isReturn)
        {
            if (!isReturn && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
            {
                isInRow = true;
                isRowEmpty = true;
            }
            if (!isReturn && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            {
                isInColumn = true;
                isColumnEmpty = true;
            }
            // The marker of a column in a deleted row has the deletion of the row on both sides.
            if (marker.pointDeletion() != null || !isReturn && isColumn(marker.rightDeletion()))
            {
                isRowEmpty = false;
                isColumnEmpty = false;
            }
            else if (!isReturn && isRowOrColumn(marker.rightDeletion()))
            {
                isRowEmpty = false;
            }
            if (isReturn && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            {
                hasEmptyLevel |= isInColumn && isColumnEmpty;
                isInColumn = false;
            }
            if (isReturn && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
            {
                hasEmptyLevel |= isInRow && isRowEmpty;
                isInRow = false;
            }
        }

        void addAll(RangeTrie<TrieTombstoneMarker> deletions, TriePathReconstructor path)
        {
            path.resetPathLength(0);
            try (RangeCursor<TrieTombstoneMarker> cursor = deletions.cursor(Direction.FORWARD))
            {
                long position = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker marker = BasicCursor.content(cursor, position);
                    if (marker != null)
                        add(marker, path, Cursor.isOnReturnPath(position));
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    advancePath(path, position, next);
                    position = next;
                }
            }
        }
    }

    /// Goes through the deletions of cells and of complex columns among the merged deletions of a partition, in the order of
    /// their paths.
    private static final class DeletionWalk implements AutoCloseable
    {
        final TriePathReconstructor path = new TriePathReconstructor();
        private RangeCursor<TrieTombstoneMarker> cursor;
        private long position;
        /// The current one, or null if there are no more.
        @Nullable
        TrieTombstoneMarker.Covering current;
        /// The number of the ones before it.
        int index = -1;
        /// The numbers of those that [LiveOutput] has merged with the live content.
        final BitSet taken = new BitSet(0);

        void open(RangeTrie<TrieTombstoneMarker> mergedDeletions)
        {
            cursor = mergedDeletions.cursor(Direction.FORWARD);
            position = cursor.getPositionAndAssertFresh();
            advance();
        }

        void advance()
        {
            do
            {
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                {
                    current = null;
                    return;
                }
                advancePath(path, position, next);
                position = next;
                current = cellOrColumnDeletionOf(BasicCursor.content(cursor, position), Cursor.isOnReturnPath(position));
            }
            while (current == null);
            ++index;
        }

        /// Moves on, and leaves the current one out of the deletion branch.
        void take()
        {
            taken.set(index);
            advance();
        }

        int comparePath(byte[] other, int length)
        {
            return Arrays.compareUnsigned(path.keyBytes, 0, path.keyPos, other, 0, length);
        }

        @Override
        public void close()
        {
            if (cursor != null)
                cursor.close();
        }
    }

    /// The deletion of a cell or complex column that `marker` starts, or null if it does not.
    @Nullable
    private static TrieTombstoneMarker.Covering cellOrColumnDeletionOf(@Nullable TrieTombstoneMarker marker, boolean isReturn)
    {
        if (marker == null || isReturn)
            return null;
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        if (point != null)
            return point.deletionKind() == TrieTombstoneMarker.Kind.CELL ? point : null;
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        return isColumn(right) && !right.equals(marker.leftDeletion()) ? right : null;
    }

    /// Merges and purges the partition `key`, streaming its live content to `writer`. Returns false if nothing is left
    /// of it, in which case nothing is written. `hasDeletions` must be true if any of `inputs` has a deletion branch.
    private boolean mergeAndPurge(DecoratedKey key,
                                  List<TrieTableReader> inputReaders,
                                  List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs,
                                  DeletionAwareTrie<Object, TrieTombstoneMarker> mergedView,
                                  boolean hasDeletions,
                                  boolean validateDeletions,
                                  EncodingStats encodingStats,
                                  TrieTableWriter writer)
    throws TrieSpaceExhaustedException
    {
        boolean ignoreGcGrace = controller.realm.shouldIgnoreGcGraceForKey(key);
        LazyPurger purger = new LazyPurger(key, ignoreGcGrace);

        // One cursor walks the partition: its deletion branch first, which hangs off the root, and then its live content.
        // Step 1: Look for what the merge and purge change in the deletions. If nothing, they are written as they are merged.
        DeletionSummary deletions = new DeletionSummary();
        RangeTrie<TrieTombstoneMarker> mergedDeletions = null;
        boolean hasCellDeletions = false;
        boolean hasCellOrColumnDeletions = false;
        boolean changesDeletions = false;

        LiveOutput live;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = mergedView.cursor(Direction.FORWARD);
             DeletionWalk deletionWalk = new DeletionWalk())
        {
            long rootPos = rootCursor.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> delCursor = hasDeletions ? DeletionAwareCursor.deletionBranchCursor(rootCursor, rootPos) : null)
            {
                if (delCursor != null)
                {
                    path.resetPathLength(0);
                    recordedDeletions.clear();
                    long position = delCursor.getPositionAndAssertFresh();
                    while (true)
                    {
                        recordedDeletions.add(delCursor, position);
                        TrieTombstoneMarker marker = BasicCursor.content(delCursor, position);
                        if (marker != null)
                        {
                            boolean isReturn = Cursor.isOnReturnPath(position);
                            TrieTombstoneMarker.Covering right = marker.rightDeletion();
                            if (right != null && !right.equals(marker.leftDeletion()))
                                changesDeletions |= purgeCovering(right, purger) == null;
                            TrieTombstoneMarker.Covering point = marker.pointDeletion();
                            if (point != null)
                                changesDeletions |= purgeCovering(point, purger) == null;
                            TrieTombstoneMarker.Covering cellOrColumn = cellOrColumnDeletionOf(marker, isReturn);
                            hasCellOrColumnDeletions |= cellOrColumn != null;
                            hasCellDeletions |= cellOrColumn != null && point != null;
                            deletions.add(marker, path, isReturn);
                        }
                        long next = delCursor.advance();
                        if (Cursor.isExhausted(next))
                        {
                            recordedDeletions.add(delCursor, next);
                            break;
                        }
                        advancePath(path, position, next);
                        position = next;
                    }
                    changesDeletions |= deletions.hasEmptyLevel;
                    mergedDeletions = recordedDeletions.isComplete() ? recordedDeletions : mergedView.deletionBranchAtRoot();
                }
            }
            if (hasCellOrColumnDeletions)
                deletionWalk.open(mergedDeletions);

            // Step 2: Walk merged live entries lazily, purge/convert expired & dead cells, and emit surviving live rows.
            live = new LiveOutput(key, inputReaders, inputs, new PartitionEmitter(writer, key, encodingStats), purger, deletionWalk, validateDeletions);
            path.resetPathLength(0);
            rowPath.clear();
            complexColumnPath.clear();
            long pos = rootPos;
            while (true)
            {
                boolean isCopied = false;
                Object content = BasicCursor.content(rootCursor, pos);
                if (content != null && !Cursor.isOnReturnPath(pos))
                    isCopied = live.add(content, rootCursor);
                else if (content == null)
                    isCopied = live.copyElements(rootCursor);

                long next = isCopied ? rootCursor.followBranchSource()
                                     : live.branchDeletion != null ? rootCursor.advanceUnderDeletion(live.branchDeletion, path)
                                                                   : rootCursor.advanceMultiple(path);
                live.branchDeletion = null;
                if (Cursor.isExhausted(next))
                    break;
                advancePath(path, pos, next);
                pos = next;
            }
            live.finishRow();
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }

        int flags = live.flags;
        boolean hasMaxDelTs = live.hasMaxDeletionTimestamp;
        long maxDelTs = live.maxDeletionTimestamp;
        boolean hasOnDiskCellMarkers = live.hasOnDiskCellMarkers;
        if (live.out.started)
            writer.completeCompactedRows();
        int liveRows = live.out.started ? writer.compactedRowCount() : 0;
        changesDeletions |= !live.deletions.taken.isEmpty() || live.out.started && writer.compactedDeletions() != null;
        RangeTrie<TrieTombstoneMarker> deletionBranch = null;
        if (!deletions.isEmpty() && !changesDeletions)
        {
            deletionBranch = mergedDeletions;
            hasOnDiskCellMarkers = hasCellDeletions;
        }
        else
        {
            if (!deletions.isEmpty())
                hasOnDiskCellMarkers |= purgeDeletions(mergedDeletions, purger, live.deletions.taken, live.out, inputReaders, inputs);
            deletions = new DeletionSummary();
            deletionBranch = live.out.started ? writer.compactedDeletions() : null;
            if (deletionBranch != null)
                deletions.addAll(deletionBranch, path);
        }

        if (liveRows == 0 && deletionBranch == null)
            return false;

        flags |= deletions.flags;
        if (deletions.maxTimestamp != Long.MIN_VALUE && (!hasMaxDelTs || deletions.maxTimestamp > maxDelTs))
        {
            maxDelTs = deletions.maxTimestamp;
            flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
        }

        TrieTablePartitionData pd = new TrieTablePartitionData(flags, liveRows, deletions.tombstoneCount, deletions.boundaryCount, maxDelTs);
        live.out.start();
        writer.finishCompactedPartition(pd, deletionBranch, hasOnDiskCellMarkers);
        return true;
    }

    /// Purges the merged live content of a partition as the walk gets to it, and gives what is left to the writer.
    private final class LiveOutput
    {
        private static final long PURGED = Long.MIN_VALUE;

        private final DecoratedKey key;
        private final List<TrieTableReader> inputReaders;
        private final List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs;
        final PartitionEmitter out;
        private final LazyPurger purger;
        /// The deletions in the deletion branch. Those of the complex columns in rows that are in the live trie are merged with
        /// what is there, and the writer decides again where they go.
        final DeletionWalk deletions;
        private final boolean validateDeletions;

        int flags;
        boolean hasMaxDeletionTimestamp;
        long maxDeletionTimestamp = Long.MIN_VALUE;
        boolean hasOnDiskCellMarkers;

        private boolean isStaticRow;
        private LivenessInfo rowLiveness = LivenessInfo.EMPTY;
        private boolean isRowEmitted;
        /// Whether elements that have the times of the current row can be copied.
        private boolean canCopyElements;
        /// Whether the deletions of cells of simple columns that are kept have the markers of the current row.
        private boolean isRowMarked;

        /// The newest deletion that the sources have of the current complex column. The merge does not apply it to the cells
        /// of the others.
        private DeletionTime columnDeletion = DeletionTime.LIVE;
        /// The same unless it can be purged.
        private DeletionTime keptColumnDeletion = DeletionTime.LIVE;
        /// The deletion of the column while the walk is at one that has a branch, for the merge to skip the sources it deletes.
        @Nullable
        private TrieTombstoneMarker.Covering branchDeletion;
        private boolean isColumnEmitted;
        /// The cells of the current column that are packed in some sources and still to be merged with the branches that others
        /// have, and the first of them that is.
        @Nullable
        private PackedCellsMerge.Walk packedCells;
        @Nullable
        private PackedCells.Reader packedCell;
        private final TriePathReconstructor packedCellPath = new TriePathReconstructor();
        private ColumnMetadata currentColumn;
        /// The deletion in the deletion branch of the next element of the current column that has one there, as a cell.
        @Nullable
        private CellData<?, ?> deletedElement;

        LiveOutput(DecoratedKey key,
                   List<TrieTableReader> inputReaders,
                   List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs,
                   PartitionEmitter out,
                   LazyPurger purger,
                   DeletionWalk deletions,
                   boolean validateDeletions)
        {
            this.key = key;
            this.inputReaders = inputReaders;
            this.inputs = inputs;
            this.out = out;
            this.purger = purger;
            this.deletions = deletions;
            this.validateDeletions = validateDeletions;
        }

        /// Adds the content at [#path], where `cursor` is. Returns whether the row there was copied with all that is in it.
        boolean add(Object content, DeletionAwareCursor<Object, TrieTombstoneMarker> cursor) throws TrieSpaceExhaustedException
        {
            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                if (complexColumnPath.isProperPrefixOf(path))
                {
                    addElementOfBranch(cell);
                    return false;
                }
                finishColumn();
                addDeletedColumnsBefore(path.keyBytes, path.keyPos);
                addSimpleCell(path.keyBytes, path.keyPos, cell);
                return false;
            }
            finishColumn();
            if (content instanceof LivenessInfo)
                return addRow((LivenessInfo) content, cursor);
            if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER || PackedCellsMerge.isPacked(content))
            {
                addDeletedColumnsBefore(path.keyBytes, path.keyPos);
                complexColumnPath.set(path);
                addColumn(PackedCellsMerge.isPacked(content) ? PackedCellsMerge.of(content) : null);
            }
            return false;
        }

        private boolean addRow(LivenessInfo info, DeletionAwareCursor<Object, TrieTombstoneMarker> cursor)
        {
            finishRow();
            rowPath.set(path);
            isRowMarked = false;
            isStaticRow = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos);
            isRowEmitted = false;
            canCopyElements = false;

            if (validateDeletions && info.isExpiring()
                && (info.ttl() < 0 || info.localExpirationTime() < 0 || info.localExpirationTime() > CellData.MAX_DELETION_TIME))
            {
                TrieTableReader offending = findOffendingReader(inputReaders, inputs, rowPath.copy());
                UnfilteredValidation.handleInvalid(metadata, key, offending, info.toString());
            }
            boolean isExpired = info.isExpiring() && !info.isLive(nowInSec);
            if (isExpired)
            {
                if (purger.shouldPurge(info.timestamp(), info.localExpirationTime()))
                    info = LivenessInfo.EMPTY;
            }
            rowLiveness = info;
            if (info.isEmpty())
                return false;

            // What only this source has in its deletion branch of a row that is copied stays there.
            boolean isCopied = canCopyRows && !isExpired && !isStaticRow && rowCopy.moveOverRow(cursor, info, purger::isPurgeable);
            if (isCopied)
            {
                out.emitRow(path.keyBytes, path.keyPos, info, rowCopy);
                for (DeletionTime deletion : rowCopy.columnDeletions())
                    addColumnDeletion(deletion);
                rowPath.clear();
            }
            else
                out.emitRow(path.keyBytes, path.keyPos, info);
            isRowEmitted = true;
            canCopyElements = canCopyRows && !isExpired && LiveSummary.isLiveOrExpiring(info);
            if (info.isExpiring())
                addExpiring(info.timestamp());
            return isCopied;
        }

        /// Adds what is left of the current row.
        void finishRow()
        {
            finishColumn();
            addDeletedColumnsBefore(null, 0);
        }

        private void addExpiring(long timestamp)
        {
            flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
            if (isStaticRow)
                flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            addDeletionTimestamp(timestamp);
        }

        private void addDeletionTimestamp(long timestamp)
        {
            if (!hasMaxDeletionTimestamp || timestamp > maxDeletionTimestamp)
            {
                maxDeletionTimestamp = timestamp;
                hasMaxDeletionTimestamp = true;
                flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
            }
        }

        private void addColumnDeletion(DeletionTime deletion)
        {
            if (deletion.isLive())
                return;
            if (isStaticRow)
                flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
            addDeletionTimestamp(deletion.markedForDeleteAt());
        }

        /// Adds the complex columns of the current row that only the deletion branch has something of and that come before
        /// `next[0, length)`, or all if that is null.
        private void addDeletedColumnsBefore(@Nullable byte[] next, int length)
        {
            while (deletions.current != null && rowPath.isSet())
            {
                if (next != null && deletions.comparePath(next, length) >= 0)
                    return;
                if (!rowPath.isProperPrefixOf(deletions.path))
                {
                    if (deletions.comparePath(rowPath.bytes, rowPath.length) > 0)
                        return;
                    deletions.advance();
                    continue;
                }
                TrieSchemaNormalizer.decodeColumnIndexAndEnd(deletions.path.keyBytes, rowPath.length, deletions.path.keyPos, columnEnd);
                if (columnEnd[0] == deletions.path.keyPos && !isColumn(deletions.current))
                {
                    // of a simple column
                    deletions.advance();
                    continue;
                }
                complexColumnPath.set(deletions.path, columnEnd[0]);
                addColumn(null);
                finishColumn();
            }
        }

        /// Adds the complex column at [#complexColumnPath] with what is deleted of it in the deletion branch, and with the cells
        /// that are packed in all sources that have it, if any.
        private void addColumn(@Nullable PackedCellsMerge cells)
        {
            isColumnEmitted = false;
            columnDeletion = cells != null ? cells.deletion : DeletionTime.LIVE;
            if (validateDeletions && !columnDeletion.isLive() && !columnDeletion.validate())
                UnfilteredValidation.handleInvalid(metadata, key, findOffendingReader(inputReaders, inputs, complexColumnPath.copy()), columnDeletion.toString());
            if (deletions.current != null && deletions.comparePath(complexColumnPath.bytes, complexColumnPath.length) == 0)
            {
                columnDeletion = DeletionTime.merge(columnDeletion, deletions.current);
                deletions.take();
            }
            keptColumnDeletion = !columnDeletion.isLive() && purger.isPurgeable(columnDeletion) ? DeletionTime.LIVE : columnDeletion;
            findDeletedElement();

            PackedCells onlySource = cells != null && deletedElement == null ? cells.onlySourceWithRowTimes() : null;
            if (onlySource != null && keptColumnDeletion == cells.deletion && !mustCheckExpiration(onlySource.onlyRowTimes()))
            {
                emitRowOfCell();
                out.emitCells(complexColumnPath.bytes, complexColumnPath.length, onlySource);
                addColumnDeletion(keptColumnDeletion);
                if (onlySource.onlyRowTimes().isExpiring())
                    addExpiring(onlySource.onlyRowTimes().timestamp());
                return;
            }

            if (!keptColumnDeletion.isLive())
                emitColumn();
            if (cells == null)
                return;
            currentColumn = columnAt(complexColumnPath);
            packedCells = cells.walk(currentColumn);
            if (cells.hasBranch || deletedElement != null)
            {
                if (cells.hasBranch && !columnDeletion.isLive())
                    branchDeletion = TrieTombstoneMarker.covering(columnDeletion, TrieTombstoneMarker.Kind.COLUMN);
                packedCellPath.resetPathLength(0);
                packedCellPath.addPathBytes(ByteBuffer.wrap(complexColumnPath.bytes), 0, complexColumnPath.length);
                nextPackedCell();
                return;
            }
            for (PackedCells.Reader cell = packedCells.next(); cell != null; cell = packedCells.next())
                addPackedElement(cell);
        }

        private void emitColumn()
        {
            if (isColumnEmitted)
                return;
            emitRowOfCell();
            out.writer.startCompactedColumn(complexColumnPath.bytes, complexColumnPath.length, keptColumnDeletion);
            addColumnDeletion(keptColumnDeletion);
            isColumnEmitted = true;
        }

        private void addPackedElement(PackedCells.Reader cell)
        {
            if (cell.localDeletionTime == CellData.NO_DELETION_TIME)
            {
                emitColumn();
                out.writer.addCompactedElement(cell);
                return;
            }
            CellData<?, ?> data = cell.cell();
            if (validateDeletions && data.hasInvalidDeletions())
                validate(data, complexColumnPath.append(PackedCells.triePath(currentColumn, cell.pathSlice())));
            data = purgeElement(data);
            if (data == null)
                return;
            emitColumn();
            out.writer.addCompactedElement(cell.path(), data);
        }

        /// Adds an element of the current complex column that is at `elementPath` in the trie.
        private void addElement(TriePathReconstructor elementPath, CellData<?, ?> cell)
        {
            if (cell.isTombstone() || cell.isExpiring())
            {
                if (validateDeletions && cell.hasInvalidDeletions())
                    validate(cell, Arrays.copyOf(elementPath.keyBytes, elementPath.keyPos));
                cell = purgeElement(cell);
                if (cell == null)
                    return;
            }
            emitColumn();
            out.writer.addCompactedElement(elementPath.keyBytes, elementPath.keyPos, cell);
        }

        /// What is left of an element that is deleted or expires, or null if it can be purged.
        @Nullable
        private CellData<?, ?> purgeElement(CellData<?, ?> cell)
        {
            if (isDead(cell))
            {
                long localDeletionTime = purge(cell);
                if (localDeletionTime == PURGED)
                    return null;
                if (!cell.isTombstone())
                    cell = tombstone(cell.timestamp(), localDeletionTime);
            }
            addExpiring(cell.timestamp());
            return cell;
        }

        private CellData<?, ?> tombstone(long timestamp, long localDeletionTime)
        {
            return new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, localDeletionTime, CellData.NO_TTL, false);
        }

        private boolean isDead(CellData<?, ?> cell)
        {
            return cell.isTombstone() || cell.isExpiring() && cell.localDeletionTime() <= nowInSec;
        }

        /// Adds the elements that come before the cell at [#path], and that cell reconciled with the packed one of the same path and
        /// with its deletion.
        private void addElementOfBranch(CellData<?, ?> cell)
        {
            addElementsBefore(path);
            CellData<?, ?> newest = !columnDeletion.isLive() && columnDeletion.deletes(cell) ? null : cell;
            boolean isPacked = packedCell != null && comparePaths(packedCellPath, path) == 0;
            if (isPacked)
                newest = newest == null ? packedCell.cell() : Cells.<CellData>reconcile(packedCell.cell(), newest);
            boolean isDeleted = deletedElement != null && comparePaths(deletions.path, path) == 0;
            if (isDeleted)
                newest = newest == null ? deletedElement : Cells.<CellData>reconcile(deletedElement, newest);
            if (newest != null)
                addElement(path, newest);
            if (isPacked)
                nextPackedCell();
            if (isDeleted)
                nextDeletedElement();
        }

        /// Copies the elements of the current column below [#path], where `cursor` is, if only one source has any there and all of
        /// them have the times of the row. Returns whether it did.
        boolean copyElements(DeletionAwareCursor<Object, TrieTombstoneMarker> cursor)
        {
            // The writer only has the current column once that is emitted.
            if (!canCopyElements
                || !isColumnEmitted
                || !complexColumnPath.isProperPrefixOf(path)
                || !out.writer.canAddCompactedElements()
                || columnDeletion.deletes(rowLiveness.timestamp())
                || !rowCopy.isAtElements(cursor, rowLiveness))
                return false;
            addElementsBefore(path);
            if (packedCell != null && isBelowPath(packedCellPath) || deletedElement != null && isBelowPath(deletions.path))
                return false;
            if (!rowCopy.moveOverElements(path.keyPos - complexColumnPath.length))
                return false;
            out.writer.addCompactedElements(path.keyBytes, path.keyPos, rowCopy);
            return true;
        }

        private boolean isBelowPath(TriePathReconstructor elementPath)
        {
            return elementPath.keyPos >= path.keyPos
                   && Arrays.equals(elementPath.keyBytes, 0, path.keyPos, path.keyBytes, 0, path.keyPos);
        }

        /// Adds the elements of the current column that are packed or deleted in the deletion branch and come before the one at
        /// `next`, or all if that is null.
        private void addElementsBefore(@Nullable TriePathReconstructor next)
        {
            while (packedCell != null || deletedElement != null)
            {
                int comparison = packedCell == null ? 1 : deletedElement == null ? -1 : comparePaths(packedCellPath, deletions.path);
                if (next != null && comparePaths(comparison <= 0 ? packedCellPath : deletions.path, next) >= 0)
                    return;
                if (comparison < 0 || comparison == 0 && Cells.<CellData>reconcile(deletedElement, packedCell.cell()) != deletedElement)
                    addPackedElement(packedCell);
                else
                    addElement(deletions.path, deletedElement);
                if (comparison <= 0)
                    nextPackedCell();
                if (comparison >= 0)
                    nextDeletedElement();
            }
        }

        private int comparePaths(TriePathReconstructor a, TriePathReconstructor b)
        {
            return Arrays.compareUnsigned(a.keyBytes, 0, a.keyPos, b.keyBytes, 0, b.keyPos);
        }

        private void nextPackedCell()
        {
            packedCell = packedCells.next();
            if (packedCell == null)
                return;
            packedCellPath.resetPathLength(complexColumnPath.length);
            PackedCells.addTriePath(currentColumn, packedCell.path(), packedCellPath);
        }

        private void nextDeletedElement()
        {
            deletions.take();
            findDeletedElement();
        }

        /// Sets [#deletedElement] to the current deletion if it is of an element of the current column. Those that are not newer
        /// than the deletion of the column are left out.
        private void findDeletedElement()
        {
            deletedElement = null;
            while (deletions.current != null && complexColumnPath.isProperPrefixOf(deletions.path))
            {
                if (columnDeletion.isLive() || !columnDeletion.deletes(deletions.current.markedForDeleteAt()))
                {
                    deletedElement = tombstone(deletions.current.markedForDeleteAt(), deletions.current.localDeletionTime());
                    return;
                }
                deletions.take();
            }
        }

        /// Adds the elements of the current column that come after those of its branch.
        void finishColumn()
        {
            addElementsBefore(null);
            complexColumnPath.clear();
            columnDeletion = DeletionTime.LIVE;
            keptColumnDeletion = DeletionTime.LIVE;
        }

        /// Whether cells with the given times must be looked at one by one.
        private boolean mustCheckExpiration(LivenessInfo times)
        {
            return times.isExpiring()
                   && (times.ttl() < 0 || times.localExpirationTime() <= nowInSec || times.localExpirationTime() > CellData.MAX_DELETION_TIME);
        }

        private ColumnMetadata columnAt(PathBuffer columnPath)
        {
            ByteSource source = ByteSource.preencoded(columnPath.bytes, rowPath.length, columnPath.length - rowPath.length);
            return currentColumns.complex(isStaticRow, (int) ByteSourceInverse.getVariableLengthUnsignedInteger(source));
        }

        private void validate(CellData<?, ?> cell, byte[] cellPath)
        {
            TrieTableReader offending = findOffendingReader(inputReaders, inputs, cellPath);
            UnfilteredValidation.handleInvalid(metadata, key, offending, cell.toString());
        }

        /// Adds the merged cell of a simple column at `cellPath[0, length)`.
        private void addSimpleCell(byte[] cellPath, int length, CellData<?, ?> cell) throws TrieSpaceExhaustedException
        {
            if (validateDeletions && cell.hasInvalidDeletions())
                validate(cell, Arrays.copyOf(cellPath, length));

            if (isDead(cell))
            {
                purgeCell(Arrays.copyOf(cellPath, length), cell);
                return;
            }
            if (deletions.current != null && deletions.comparePath(cellPath, length) == 0)
                deletions.take();
            emitRowOfCell();
            out.emitCell(cellPath, length, cell);
            if (cell.isExpiring())
                addExpiring(cell.timestamp());
        }

        private void emitRowOfCell()
        {
            if (isRowEmitted || !rowPath.isSet())
                return;
            out.emitRow(rowPath.bytes, rowPath.length, rowLiveness);
            isRowEmitted = true;
        }

        /// Keeps the deletion of a cell that is deleted or expired, unless it can be purged.
        private void purgeCell(byte[] cellPath, CellData<?, ?> cell) throws TrieSpaceExhaustedException
        {
            long localDeletionTime = purge(cell);
            if (localDeletionTime != PURGED)
                keepCellDeletion(cellPath, cell.timestamp(), localDeletionTime);
        }

        /// The local deletion time of the tombstone that is left of a cell that is deleted or expired, or [#PURGED].
        private long purge(CellData<?, ?> cell)
        {
            long localDeletionTime = cell.localDeletionTime();
            if (purger.shouldPurge(cell.timestamp(), localDeletionTime))
                return PURGED;
            if (cell.isTombstone())
                return localDeletionTime;
            // Match AbstractBufferCellData.purge: convert expired cell to tombstone at write time
            // (localDeletionTime - ttl) and re-check purgeability.
            localDeletionTime -= cell.ttl();
            return purger.shouldPurge(cell.timestamp(), localDeletionTime) ? PURGED : localDeletionTime;
        }

        private void keepCellDeletion(byte[] cellPath, long ts, long ldt) throws TrieSpaceExhaustedException
        {
            // Move unpurgeable dead/expired cell into the on-disk deletion branch as Kind.CELL
            // with range-aware reconciliation and structural ROW parent markers.
            TrieTombstoneMarker.Covering cov = TrieTombstoneMarker.covering(ts, ldt, TrieTombstoneMarker.Kind.CELL);
            ByteComparable cellKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cellPath);
            out.deletionMutator().apply(RangeTrie.point(cellKey,
                                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                        true,
                                                        TrieTombstoneMarker.point(cov, TrieTombstoneMarker.Kind.CELL)));
            markRow();
            hasOnDiskCellMarkers = true;
        }

        private void markRow() throws TrieSpaceExhaustedException
        {
            if (!rowPath.isSet() || isRowMarked)
                return;
            TrieSchemaNormalizer.applyLevelMarkerBothSides(out.deletionMutator(), rowPath.copy(), TrieTombstoneMarker.LevelMarker.ROW);
            isRowMarked = true;
        }
    }

    /// Adds the merged deletions that are not purged to the ones that `out` has. The merge leaves out the ones shadowed by a newer deletion
    /// that covers them. A range or partition deletion is added over its whole span, so that purging the newer deletion of a
    /// row or column in it does not punch a hole in it. The deletions of cells and columns that are `taken` are left
    /// out, see [DeletionWalk]. Returns whether any deletion of a cell is kept.
    private boolean purgeDeletions(RangeTrie<TrieTombstoneMarker> mergedDeletions,
                                   LazyPurger purger,
                                   BitSet taken,
                                   PartitionEmitter out,
                                   List<TrieTableReader> inputReaders,
                                   List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs)
    throws TrieSpaceExhaustedException
    {
        boolean keepsCellDeletions = false;
        int cellOrColumnIndex = 0;
        try (RangeCursor<TrieTombstoneMarker> delCursor = mergedDeletions.cursor(Direction.FORWARD))
        {
            TriePathReconstructor dpath = path;
            dpath.resetPathLength(0);
            long dpos = delCursor.getPositionAndAssertFresh();
            byte[] openRangeStart = null;
            TrieTombstoneMarker.Covering openRangeCov = null;

            while (true)
            {
                TrieTombstoneMarker marker = BasicCursor.content(delCursor, dpos);
                if (marker != null)
                {
                    boolean isReturn = Cursor.isOnReturnPath(dpos);
                    TrieTombstoneMarker.Covering rawPoint = marker.pointDeletion();
                    if (rawPoint != null)
                    {
                        TrieTombstoneMarker.Covering point = purgeCovering(rawPoint, purger);
                        if (cellOrColumnDeletionOf(marker, isReturn) != null)
                        {
                            if (!taken.get(cellOrColumnIndex++) && point != null)
                            {
                                applyCellPointWithParents(out.deletionMutator(), Arrays.copyOf(dpath.keyBytes, dpath.keyPos), point);
                                keepsCellDeletions = true;
                            }
                        }
                        else if (!isReturn && point != null)
                        {
                            byte[] ptPath = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                            ByteComparable bkey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, ptPath);
                            out.deletionMutator().apply(RangeTrie.point(bkey,
                                                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                 true,
                                                                 TrieTombstoneMarker.point(point, point.deletionKind())));
                        }
                    }

                    if (!isReturn && rawPoint == null && marker.rightDeletion() != null
                        && !Objects.equals(marker.leftDeletion(), marker.rightDeletion()))
                    {
                        TrieTombstoneMarker.Covering rawRight = marker.rightDeletion();
                        TrieTombstoneMarker.Kind rk = rawRight.deletionKind();
                        if (dpath.keyPos == 0 && rk == TrieTombstoneMarker.Kind.PARTITION)
                        {
                            TrieTombstoneMarker.Covering keptRight = purgeCovering(rawRight, purger);
                            if (keptRight != null)
                            {
                                out.deletionMutator().apply(RangeTrie.branch(ByteComparable.EMPTY,
                                                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                      keptRight));
                            }
                        }
                        else if (rk == TrieTombstoneMarker.Kind.ROW
                                 && !marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                        {
                            TrieTombstoneMarker.Covering keptRight = purgeCovering(rawRight, purger);
                            if (keptRight != null)
                            {
                                byte[] rowBytes = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                ByteComparable rowKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, rowBytes);
                                out.deletionMutator().apply(RangeTrie.branch(rowKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, keptRight));
                                TrieSchemaNormalizer.applyLevelMarkerBothSides(out.deletionMutator(), rowBytes, TrieTombstoneMarker.LevelMarker.ROW);
                            }
                        }
                        else if (rk == TrieTombstoneMarker.Kind.COLUMN)
                        {
                            TrieTombstoneMarker.Covering keptRight = taken.get(cellOrColumnIndex++) ? null : purgeCovering(rawRight, purger);
                            if (keptRight != null)
                            {
                                byte[] colBytes = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                ByteComparable colKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, colBytes);
                                out.deletionMutator().apply(RangeTrie.branch(colKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, keptRight));
                                int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(colBytes, colBytes.length, metadata);
                                if (rowEnd > 0 && rowEnd < colBytes.length)
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(out.deletionMutator(), Arrays.copyOf(colBytes, rowEnd), TrieTombstoneMarker.LevelMarker.ROW);
                            }
                        }
                    }

                    if (isTrueRangeBoundary(marker, dpath.keyPos))
                    {
                        if (openRangeStart != null)
                        {
                            TrieTombstoneMarker.Covering keptRange = purgeCovering(openRangeCov, purger);
                            if (keptRange != null)
                            {
                                ByteComparable startKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, openRangeStart);
                                ByteComparable endKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                  Arrays.copyOf(dpath.keyBytes, dpath.keyPos));
                                out.deletionMutator().apply(RangeTrie.range(startKey, true, endKey, false,
                                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                     keptRange));
                            }
                            openRangeStart = null;
                            openRangeCov = null;
                        }
                        if (marker.rightDeletion() != null && marker.rightDeletion().deletionKind() == TrieTombstoneMarker.Kind.RANGE)
                        {
                            openRangeStart = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                            openRangeCov = marker.rightDeletion();
                        }
                    }
                }
                long next = delCursor.advanceMultiple(dpath);
                if (Cursor.isExhausted(next))
                    break;
                advancePath(dpath, dpos, next);
                dpos = next;
            }
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }

        return keepsCellDeletions;
    }

    private void applyCellPointWithParents(InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> delMutator,
                                           byte[] cellPath,
                                           TrieTombstoneMarker.Covering pointCovering)
    throws TrieSpaceExhaustedException
    {
        ByteComparable cellKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cellPath);
        delMutator.apply(RangeTrie.point(cellKey,
                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                         true,
                                         TrieTombstoneMarker.point(pointCovering, TrieTombstoneMarker.Kind.CELL)));

        int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(cellPath, cellPath.length, metadata);
        if (rowEnd > 0 && rowEnd < cellPath.length)
        {
            TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator,
                                                           Arrays.copyOf(cellPath, rowEnd),
                                                           TrieTombstoneMarker.LevelMarker.ROW);
            int[] colEnd = new int[1];
            TrieSchemaNormalizer.decodeColumnIndexAndEnd(cellPath, rowEnd, cellPath.length, colEnd);
            if (colEnd[0] > rowEnd && colEnd[0] < cellPath.length)
            {
                TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator,
                                                               Arrays.copyOf(cellPath, colEnd[0]),
                                                               TrieTombstoneMarker.LevelMarker.COLUMN);
            }
        }
    }

    private final class LazyPurger
    {
        private final DecoratedKey key;
        private final boolean ignoreGcGrace;
        private LongPredicate evaluator;

        LazyPurger(DecoratedKey key, boolean ignoreGcGrace)
        {
            this.key = key;
            this.ignoreGcGrace = ignoreGcGrace;
        }

        boolean isPurgeable(DeletionTime deletion)
        {
            return shouldPurge(deletion.markedForDeleteAt(), deletion.localDeletionTime());
        }

        boolean shouldPurge(long timestamp, long localDeletionTime)
        {
            if (onlyPurgeRepairedTombstones && localDeletionTime >= oldestUnrepairedTombstone)
                return false;
            if (localDeletionTime >= gcBefore && !ignoreGcGrace)
                return false;
            if (evaluator == null)
                evaluator = controller.getPurgeEvaluator(key);
            return evaluator.test(timestamp);
        }
    }

    @Nullable
    private static TrieTombstoneMarker.Covering purgeCovering(@Nullable TrieTombstoneMarker.Covering c, LazyPurger purger)
    {
        if (c == null)
            return null;
        return purger.shouldPurge(c.markedForDeleteAt(), c.localDeletionTime()) ? null : c;
    }

    private static Object mergeContentPair(Object existing, Object update)
    {
        if (update instanceof CellData && existing instanceof CellData)
            return Cells.<CellData>reconcile((CellData<?, ?>) existing, (CellData<?, ?>) update);
        if (update instanceof LivenessInfo && existing instanceof LivenessInfo)
            return LivenessInfo.merge((LivenessInfo) existing, (LivenessInfo) update);
        if (PackedCellsMerge.isPacked(existing) || PackedCellsMerge.isPacked(update))
            return PackedCellsMerge.of(existing, update);
        if (update == TrieBackedRow.COMPLEX_COLUMN_MARKER || existing == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            return TrieBackedRow.COMPLEX_COLUMN_MARKER;
        if (TrieBackedPartition.isPartitionBoundary(update) || TrieBackedPartition.isPartitionBoundary(existing))
            return TrieBackedPartition.PARTITION_MARKER;
        throw new AssertionError("Unexpected content during TrieTable compaction: existing=" + existing + ", update=" + update);
    }

    @Nullable
    private static Object applyDeletionToContent(@Nullable TrieTombstoneMarker marker, @Nullable Object content)
    {
        if (content == null || marker == null)
            return content;
        TrieTombstoneMarker.Covering del = marker.applicableToPointForward();
        if (del == null)
            return content;
        if (content instanceof CellData)
            return del.deletes((CellData<?, ?>) content) ? null : content;
        if (content instanceof LivenessInfo)
        {
            LivenessInfo info = (LivenessInfo) content;
            return (!info.isEmpty() && del.deletes(info)) ? LivenessInfo.EMPTY : info;
        }
        if (PackedCellsMerge.isPacked(content))
            return PackedCellsMerge.deletedBy(content, del);
        return content;
    }

    private static boolean isTrueRangeBoundary(TrieTombstoneMarker marker, int pathLen)
    {
        if (pathLen <= 0 || marker.pointDeletion() != null)
            return false;
        if (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW)
            || marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
            return false;
        TrieTombstoneMarker.Covering left = marker.leftDeletion();
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        if (isRowOrColumn(left) || isRowOrColumn(right))
            return false;
        return isRange(left) || isRange(right);
    }

    private static boolean isRowOrColumn(@Nullable TrieTombstoneMarker.Covering c)
    {
        if (c == null)
            return false;
        TrieTombstoneMarker.Kind k = c.deletionKind();
        return k == TrieTombstoneMarker.Kind.ROW || k == TrieTombstoneMarker.Kind.COLUMN;
    }

    private static boolean isColumn(@Nullable TrieTombstoneMarker.Covering c)
    {
        return c != null && c.deletionKind() == TrieTombstoneMarker.Kind.COLUMN;
    }

    private static boolean isRange(@Nullable TrieTombstoneMarker.Covering c)
    {
        return c != null && c.deletionKind() == TrieTombstoneMarker.Kind.RANGE;
    }

    private static boolean startsRowOrAboveDeletion(TrieTombstoneMarker marker, boolean isRoot)
    {
        TrieTombstoneMarker.Covering r = marker.rightDeletion();
        if (r != null && !r.equals(marker.leftDeletion())
            // after a range the partition deletion goes on
            && (r.deletionKind() == TrieTombstoneMarker.Kind.PARTITION && isRoot
                || r.deletionKind() == TrieTombstoneMarker.Kind.RANGE
                || r.deletionKind() == TrieTombstoneMarker.Kind.ROW))
            return true;
        TrieTombstoneMarker.Covering pt = marker.pointDeletion();
        return pt != null && pt.deletionKind() == TrieTombstoneMarker.Kind.ROW;
    }

    private static boolean isPartitionOrStatic(TrieTombstoneMarker marker, boolean isStatic)
    {
        if (isStatic)
            return true;
        return (marker.leftDeletion() != null && marker.leftDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
               || (marker.rightDeletion() != null && marker.rightDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
               || (marker.pointDeletion() != null && marker.pointDeletion().deletionKind() == TrieTombstoneMarker.Kind.PARTITION);
    }

    private static long maxTimestampOf(TrieTombstoneMarker marker)
    {
        long max = Long.MIN_VALUE;
        if (marker.leftDeletion() != null)
            max = Math.max(max, marker.leftDeletion().markedForDeleteAt());
        if (marker.rightDeletion() != null)
            max = Math.max(max, marker.rightDeletion().markedForDeleteAt());
        if (marker.pointDeletion() != null)
            max = Math.max(max, marker.pointDeletion().markedForDeleteAt());
        return max;
    }

    private static void advancePath(TriePathReconstructor path, long prevPos, long nextPos)
    {
        if (Cursor.ascended(nextPos, prevPos))
        {
            int depth = Cursor.depth(nextPos);
            if (depth > 0)
            {
                path.resetPathLength(depth - 1);
                path.addPathByte(Cursor.incomingTransition(nextPos));
            }
            else
                path.resetPathLength(0);
        }
        else
        {
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
    }

    private void validateDeletionBranch(DecoratedKey key, SourceReader source, TableMetadata target)
    {
        TrieTableReader srcReader = source.sstable;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = srcReader.normalizePartitionTrie(source.partitions.trie(), target).cursor(Direction.FORWARD);
             RangeCursor<TrieTombstoneMarker> delCursor = DeletionAwareCursor.deletionBranchCursor(rootCursor, rootCursor.getPositionAndAssertFresh()))
        {
            if (delCursor == null)
                return;
            for (long pos = delCursor.getPositionAndAssertFresh(); !Cursor.isExhausted(pos); pos = delCursor.advance())
            {
                TrieTombstoneMarker marker = BasicCursor.content(delCursor, pos);
                if (marker != null)
                    validateMarker(key, marker, srcReader);
            }
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw srcReader.corrupt(e);
        }
    }

    private void validateMarker(DecoratedKey key, TrieTombstoneMarker marker, TrieTableReader srcReader)
    {
        TrieTombstoneMarker.Covering left = marker.leftDeletion();
        if (left != null && !left.validate())
            UnfilteredValidation.handleInvalid(metadata, key, srcReader, left.toString());
        TrieTombstoneMarker.Covering right = marker.rightDeletion();
        if (right != null && !right.validate())
            UnfilteredValidation.handleInvalid(metadata, key, srcReader, right.toString());
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        if (point != null && !point.validate())
            UnfilteredValidation.handleInvalid(metadata, key, srcReader, point.toString());
    }

    private TrieTableReader findOffendingReader(List<TrieTableReader> readers,
                                                List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries,
                                                byte[] pathBytes)
    {
        if (readers.size() == 1)
            return readers.get(0);
        ByteComparable bkey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pathBytes);
        for (int i = 0; i < tries.size(); i++)
        {
            try
            {
                Object content = UnpackedCellsTrie.of(tries.get(i), currentColumns).get(bkey);
                if (content instanceof CellData && ((CellData<?, ?>) content).hasInvalidDeletions())
                    return readers.get(i);
                Object packed = tries.get(i).get(bkey);
                if (packed instanceof PackedCells && !((PackedCells) packed).deletion().validate())
                    return readers.get(i);
                if (content instanceof LivenessInfo)
                {
                    LivenessInfo info = (LivenessInfo) content;
                    if (info.isExpiring() && (info.ttl() < 0 || info.localExpirationTime() < 0 || info.localExpirationTime() > CellData.MAX_DELETION_TIME))
                        return readers.get(i);
                }
            }
            catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError ignored)
            {
                return readers.get(i);
            }
        }
        return readers.get(0);
    }

    private CorruptSSTableException identifyCorruptSource(List<TrieTableReader> readers,
                                                                 List<DeletionAwareTrie<Object, TrieTombstoneMarker>> tries,
                                                                 Throwable cause)
    {
        if (cause instanceof CorruptSSTableException && ((CorruptSSTableException) cause).file != null)
        {
            // It has the file it is about, whose data can be invalid without failing another read.
            for (TrieTableReader reader : readers)
            {
                if (reader.getDataFile().equals(((CorruptSSTableException) cause).file))
                    return reader.corrupt(cause);
            }
            // An sstable that is not compacted but overlaps, which is read to find what can be purged.
            return (CorruptSSTableException) cause;
        }
        if (readers.size() == 1)
            return readers.get(0).corrupt(cause);
        for (int i = 0; i < tries.size(); i++)
        {
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cur = UnpackedCellsTrie.of(tries.get(i), currentColumns).cursor(Direction.FORWARD))
            {
                long pos = cur.getPositionAndAssertFresh();
                try (RangeCursor<TrieTombstoneMarker> deletions = DeletionAwareCursor.deletionBranchCursor(cur, pos))
                {
                    if (deletions != null)
                    {
                        for (long delPos = deletions.getPositionAndAssertFresh(); !Cursor.isExhausted(delPos); delPos = deletions.advance())
                            BasicCursor.content(deletions, delPos);
                    }
                }
                while (!Cursor.isExhausted(pos))
                {
                    BasicCursor.content(cur, pos);
                    pos = cur.advance();
                }
            }
            catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError inner)
            {
                return readers.get(i).corrupt(inner);
            }
        }
        return readers.get(0).corrupt(cause);
    }

    private static final class SourceReader implements Comparable<SourceReader>, AutoCloseable
    {
        final TrieTableReader sstable;
        final TrieTableReader.Scan scan;
        @Nullable
        private TrieTablePartitions partitions;
        DecoratedKey currentKey;
        long currentRoot;
        TrieTablePartitionData currentData;
        /// Whether a deletion is newer than all of the current partition.
        final Predicate<RangeState<?>> deletedBy = this::isCurrentDeletedBy;

        SourceReader(TrieTableReader sstable, @Nullable Range<Token> tokenRange)
        {
            this.sstable = sstable;
            this.scan = sstable.openVerifyingScan();
            try
            {
                this.partitions = scan.partitions(tokenRange != null ? Range.makeRowRange(tokenRange) : null);
            }
            catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                close();
                throw sstable.corrupt(e);
            }
            advance();
        }

        void advance()
        {
            try
            {
                boolean hasNext = partitions.advance();
                currentKey = partitions.key();
                currentRoot = partitions.root();
                currentData = partitions.partitionData();
                if (!hasNext)
                    close();
            }
            catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                close();
                throw sstable.corrupt(e);
            }
        }

        private boolean isCurrentDeletedBy(RangeState<?> marker)
        {
            TrieTombstoneMarker.Covering deletion = ((TrieTombstoneMarker) marker).applicableToPointForward();
            if (deletion == null)
                return false;
            long maxTimestamp = currentData.liveSummary != null ? currentData.liveSummary.maxTimestamp : sstable.getMaxTimestamp();
            // The deletion of a column can supersede one with the same timestamp.
            return maxTimestamp < deletion.markedForDeleteAt()
                   || maxTimestamp == deletion.markedForDeleteAt() && !currentData.hasColumnDeletions();
        }

        boolean hasCurrent()
        {
            return currentKey != null;
        }

        @Override
        public void close()
        {
            if (partitions != null)
            {
                partitions.close();
                partitions = null;
            }
            scan.close();
        }

        @Override
        public int compareTo(SourceReader o)
        {
            return currentKey.compareTo(o.currentKey);
        }
    }
}
