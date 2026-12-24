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

import com.google.common.base.Predicates;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.PurgeFunction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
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
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableWriter;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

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
    private final LiveRowCopy rowCopy = new LiveRowCopy();
    /// The last sstable written to, and whether rows can be copied to it as they are encoded.
    private TrieTableWriter currentWriter;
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
            return compactLargePartitionFallback(key, inputReaders, inputs, mergedView, writer, target);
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
                                                  DeletionAwareTrie<Object, TrieTombstoneMarker> mergedView,
                                                  CompactionAwareWriter writer,
                                                  TableMetadata target)
    {
        try
        {
            TrieBackedPartition partition = TrieBackedPartition.create(key,
                                                                       target.regularAndStaticColumns(),
                                                                       EncodingStats.NO_STATS,
                                                                       0,
                                                                       0,
                                                                       mergedView,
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

        void emit(byte[] path, int length, Object content)
        {
            start();
            writer.addCompactedContent(path, length, content);
        }

        void emitRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells)
        {
            start();
            writer.addCompactedRow(path, length, liveness, cells);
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
            if (bytes.length < path.keyPos)
                bytes = new byte[Math.max(path.keyPos, bytes.length * 2)];
            System.arraycopy(path.keyBytes, 0, bytes, 0, path.keyPos);
            length = path.keyPos;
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
            return isSet() && length < path.keyPos && Arrays.equals(bytes, 0, length, path.keyBytes, 0, length);
        }

        byte[] copy()
        {
            return Arrays.copyOf(bytes, length);
        }
    }

    /// The deletions that are kept of a partition, with the trie they are collected in made when there is one.
    private static final class KeptDeletions
    {
        private InMemoryRangeTrie<TrieTombstoneMarker> trie;
        private InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator;

        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator()
        {
            if (mutator == null)
            {
                trie = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                mutator = trie.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
            }
            return mutator;
        }

        boolean isEmpty()
        {
            return trie == null;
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

    /// Goes through the deletions of single cells among the merged deletions of a partition, in the order of their paths.
    private static final class CellDeletions implements AutoCloseable
    {
        final TriePathReconstructor path = new TriePathReconstructor();
        private RangeCursor<TrieTombstoneMarker> cursor;
        private long position;
        /// The current one, or null if there are no more.
        @Nullable
        TrieTombstoneMarker.Covering current;
        /// The number of the ones before it.
        int index = -1;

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
                current = cellDeletionOf(BasicCursor.content(cursor, position), Cursor.isOnReturnPath(position));
            }
            while (current == null);
            ++index;
        }

        @Override
        public void close()
        {
            if (cursor != null)
                cursor.close();
        }
    }

    /// The deletion of a single cell that `marker` starts, or null if it does not.
    @Nullable
    private static TrieTombstoneMarker.Covering cellDeletionOf(@Nullable TrieTombstoneMarker marker, boolean isReturn)
    {
        if (marker == null || isReturn)
            return null;
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        return point != null && point.deletionKind() == TrieTombstoneMarker.Kind.CELL ? point : null;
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

        PartitionEmitter out = new PartitionEmitter(writer, key, encodingStats);
        KeptDeletions kept = new KeptDeletions();

        boolean hasOnDiskCellMarkers = false;
        int flags = 0;
        boolean hasMaxDelTs = false;
        long maxDelTs = Long.MIN_VALUE;

        // One cursor walks the partition: its deletion branch first, which hangs off the root, and then its live content.
        // Step 1: Look for what the merge and purge change in the deletions. If nothing, they are written as they are merged.
        DeletionSummary deletions = new DeletionSummary();
        RangeTrie<TrieTombstoneMarker> mergedDeletions = null;
        int cellDeletionCount = 0;
        // The numbers of the deletions of cells that have newer live content.
        BitSet supersededCellDeletions = new BitSet(0);
        boolean changesDeletions = false;

        int liveRows = 0;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = mergedView.cursor(Direction.FORWARD);
             CellDeletions cellDeletions = new CellDeletions())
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
                            if (cellDeletionOf(marker, isReturn) != null)
                                ++cellDeletionCount;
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
            if (cellDeletionCount > 0)
                cellDeletions.open(mergedDeletions);

            // Step 2: Walk merged live entries lazily, purge/convert expired & dead cells, and emit surviving live rows.
            path.resetPathLength(0);
            rowPath.clear();
            complexColumnPath.clear();
            long pos = rootPos;
            boolean curRowIsStatic = false;
            LivenessInfo curRowLiveness = LivenessInfo.EMPTY;
            boolean curRowEmitted = false;
            boolean complexColumnEmitted = false;
            // Whether the deletions kept have the markers of the current row and complex column.
            boolean isRowMarked = false;
            boolean isComplexColumnMarked = false;

            while (true)
            {
                boolean isCopied = false;
                Object content = BasicCursor.content(rootCursor, pos);
                if (content != null && !Cursor.isOnReturnPath(pos))
                {
                    if (content instanceof LivenessInfo)
                    {
                        rowPath.set(path);
                        isRowMarked = false;
                        curRowIsStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos);
                        complexColumnPath.clear();
                        complexColumnEmitted = false;
                        curRowEmitted = false;

                        LivenessInfo info = (LivenessInfo) content;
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
                        curRowLiveness = info;
                        if (!info.isEmpty())
                        {
                            isCopied = canCopyRows && !isExpired && !curRowIsStatic && rowCopy.moveOverRow(rootCursor, info);
                            if (isCopied)
                                out.emitRow(path.keyBytes, path.keyPos, info, rowCopy);
                            else
                                out.emit(path.keyBytes, path.keyPos, info);
                            curRowEmitted = true;
                            ++liveRows;
                            if (info.isExpiring())
                            {
                                flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                                if (curRowIsStatic)
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                                if (!hasMaxDelTs || info.timestamp() > maxDelTs)
                                {
                                    maxDelTs = info.timestamp();
                                    hasMaxDelTs = true;
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                                }
                            }
                        }
                    }
                    else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
                    {
                        complexColumnPath.set(path);
                        complexColumnEmitted = false;
                        isComplexColumnMarked = false;
                    }
                    else if (content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        if (validateDeletions && cell.hasInvalidDeletions())
                        {
                            TrieTableReader offending = findOffendingReader(inputReaders, inputs, Arrays.copyOf(path.keyBytes, path.keyPos));
                            UnfilteredValidation.handleInvalid(metadata, key, offending, cell.toString());
                        }

                        boolean isTombstone = cell.isTombstone();
                        boolean isExpired = !isTombstone && cell.isExpiring() && cell.localDeletionTime() <= nowInSec;
                        boolean isInComplexColumn = complexColumnPath.isProperPrefixOf(path);
                        if (isTombstone || isExpired)
                        {
                            long ts = cell.timestamp();
                            long ldt = cell.localDeletionTime();
                            boolean keepAsTombstone = false;
                            if (!purger.shouldPurge(ts, ldt))
                            {
                                if (isExpired)
                                {
                                    // Match AbstractBufferCellData.purge: convert expired cell to tombstone at write time
                                    // (localDeletionTime - ttl) and re-check purgeability.
                                    ldt = ldt - cell.ttl();
                                    keepAsTombstone = !purger.shouldPurge(ts, ldt);
                                }
                                else
                                {
                                    keepAsTombstone = true;
                                }
                            }

                            if (keepAsTombstone)
                            {
                                // Move unpurgeable dead/expired cell into the on-disk deletion branch as Kind.CELL
                                // with range-aware reconciliation and structural ROW/COLUMN parent markers.
                                TrieTombstoneMarker.Covering cov = TrieTombstoneMarker.covering(ts, ldt, TrieTombstoneMarker.Kind.CELL);
                                ByteComparable cellKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                   Arrays.copyOf(path.keyBytes, path.keyPos));
                                kept.mutator().apply(RangeTrie.point(cellKey,
                                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                     true,
                                                                     TrieTombstoneMarker.point(cov, TrieTombstoneMarker.Kind.CELL)));
                                if (rowPath.isSet() && !isRowMarked)
                                {
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(kept.mutator(), rowPath.copy(), TrieTombstoneMarker.LevelMarker.ROW);
                                    isRowMarked = true;
                                }
                                if (isInComplexColumn && !isComplexColumnMarked)
                                {
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(kept.mutator(), complexColumnPath.copy(), TrieTombstoneMarker.LevelMarker.COLUMN);
                                    isComplexColumnMarked = true;
                                }
                                hasOnDiskCellMarkers = true;
                            }
                        }
                        else
                        {
                            // both are in the order of the paths
                            while (cellDeletions.current != null)
                            {
                                int comparison = Arrays.compareUnsigned(cellDeletions.path.keyBytes, 0, cellDeletions.path.keyPos,
                                                                        path.keyBytes, 0, path.keyPos);
                                if (comparison > 0)
                                    break;
                                if (comparison == 0 && cell.timestamp() > cellDeletions.current.markedForDeleteAt())
                                    supersededCellDeletions.set(cellDeletions.index);
                                cellDeletions.advance();
                            }
                            if (!curRowEmitted && rowPath.isSet())
                            {
                                out.emit(rowPath.bytes, rowPath.length, curRowLiveness);
                                curRowEmitted = true;
                                ++liveRows;
                            }
                            if (isInComplexColumn && !complexColumnEmitted)
                            {
                                out.emit(complexColumnPath.bytes, complexColumnPath.length, TrieBackedRow.COMPLEX_COLUMN_MARKER);
                                complexColumnEmitted = true;
                            }
                            out.emit(path.keyBytes, path.keyPos, cell);
                            if (cell.isExpiring())
                            {
                                flags |= TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING;
                                if (curRowIsStatic)
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                                if (!hasMaxDelTs || cell.timestamp() > maxDelTs)
                                {
                                    maxDelTs = cell.timestamp();
                                    hasMaxDelTs = true;
                                    flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                                }
                            }
                        }
                    }
                }

                long next = isCopied ? rootCursor.followBranchSource() : rootCursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                advancePath(path, pos, next);
                pos = next;
            }
        }
        catch (UncheckedIOException | CorruptSSTableException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }

        changesDeletions |= !supersededCellDeletions.isEmpty();
        RangeTrie<TrieTombstoneMarker> deletionBranch = null;
        if (!deletions.isEmpty() && !changesDeletions && kept.isEmpty())
        {
            deletionBranch = mergedDeletions;
            hasOnDiskCellMarkers = cellDeletionCount > 0;
        }
        else
        {
            if (!deletions.isEmpty())
                hasOnDiskCellMarkers |= purgeDeletions(mergedDeletions, purger, supersededCellDeletions, kept, inputReaders, inputs);
            deletions = new DeletionSummary();
            if (!kept.isEmpty())
            {
                deletionBranch = kept.trie;
                deletions.addAll(kept.trie, path);
            }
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
        out.start();
        writer.finishCompactedPartition(pd, deletionBranch, hasOnDiskCellMarkers);
        return true;
    }

    /// Adds the merged deletions that are not purged to `kept`. The merge leaves out the ones shadowed by a newer deletion
    /// that covers them. A range or partition deletion is added over its whole span, so that purging the newer deletion of a
    /// row or column in it does not punch a hole in it. The deletions of cells whose numbers are in `supersededCellDeletions`
    /// are left out. Returns whether any deletion of a cell is kept.
    private boolean purgeDeletions(RangeTrie<TrieTombstoneMarker> mergedDeletions,
                                   LazyPurger purger,
                                   BitSet supersededCellDeletions,
                                   KeptDeletions kept,
                                   List<TrieTableReader> inputReaders,
                                   List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs)
    throws TrieSpaceExhaustedException
    {
        boolean keepsCellDeletions = false;
        int cellDeletionIndex = 0;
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
                        if (cellDeletionOf(marker, isReturn) != null)
                        {
                            if (!supersededCellDeletions.get(cellDeletionIndex++) && point != null)
                            {
                                applyCellPointWithParents(kept.mutator(), Arrays.copyOf(dpath.keyBytes, dpath.keyPos), point);
                                keepsCellDeletions = true;
                            }
                        }
                        else if (!isReturn && point != null)
                        {
                            byte[] ptPath = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                            ByteComparable bkey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, ptPath);
                            kept.mutator().apply(RangeTrie.point(bkey,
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
                                kept.mutator().apply(RangeTrie.branch(ByteComparable.EMPTY,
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
                                kept.mutator().apply(RangeTrie.branch(rowKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, keptRight));
                                TrieSchemaNormalizer.applyLevelMarkerBothSides(kept.mutator(), rowBytes, TrieTombstoneMarker.LevelMarker.ROW);
                            }
                        }
                        else if (rk == TrieTombstoneMarker.Kind.COLUMN)
                        {
                            TrieTombstoneMarker.Covering keptRight = purgeCovering(rawRight, purger);
                            if (keptRight != null)
                            {
                                byte[] colBytes = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                ByteComparable colKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, colBytes);
                                kept.mutator().apply(RangeTrie.branch(colKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, keptRight));
                                int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(colBytes, colBytes.length, metadata);
                                if (rowEnd > 0 && rowEnd < colBytes.length)
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(kept.mutator(), Arrays.copyOf(colBytes, rowEnd), TrieTombstoneMarker.LevelMarker.ROW);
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
                                kept.mutator().apply(RangeTrie.range(startKey, true, endKey, false,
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
                Object content = tries.get(i).get(bkey);
                if (content instanceof CellData && ((CellData<?, ?>) content).hasInvalidDeletions())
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

    private static CorruptSSTableException identifyCorruptSource(List<TrieTableReader> readers,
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
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cur = tries.get(i).cursor(Direction.FORWARD))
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
            return maxTimestamp <= deletion.markedForDeleteAt();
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
