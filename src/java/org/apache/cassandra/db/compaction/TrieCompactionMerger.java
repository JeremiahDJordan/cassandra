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
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.function.LongPredicate;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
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
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionData;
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
    private long partitionsRead;
    private long partitionsWritten;
    private long estimatedBytesRead;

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
        this.sources = new ArrayList<>(sstables.size());
        this.heap = new PriorityQueue<>(Math.max(1, sstables.size()));
        try
        {
            for (SSTableReader reader : sstables)
            {
                TrieTableReader trieReader = (TrieTableReader) reader;
                uncompressed += trieReader.uncompressedLength();
                compressed += trieReader.onDiskLength();
                SourceReader src = new SourceReader(trieReader, tokenRange, metadata);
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

        SourceReader first = heap.poll();
        DecoratedKey key = first.currentKey;
        byte[] pkPath = first.currentPkPath;
        Object firstContent = first.currentContent;
        DeletionAwareTrie<Object, TrieTombstoneMarker> firstTail = first.currentTailTrie;

        List<TrieTableReader> inputReaders = new ArrayList<>(2);
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs = new ArrayList<>(2);
        inputReaders.add(first.sstable);
        inputs.add(first.currentNormalizedTrie(target));
        advanceAndReheap(first);
        ++partitionsRead;

        while (!heap.isEmpty() && heap.peek().currentKey.equals(key))
        {
            SourceReader same = heap.poll();
            inputReaders.add(same.sstable);
            inputs.add(same.currentNormalizedTrie(target));
            advanceAndReheap(same);
            ++partitionsRead;
        }

        // Update progress estimate monotonically.
        long totalEstKeys = 0L;
        for (SourceReader s : sources)
            totalEstKeys += Math.max(1L, s.sstable.estimatedKeys());
        if (totalEstKeys > 0)
            estimatedBytesRead = Math.min(totalUncompressedBytes,
                                          (long) (((double) totalUncompressedBytes * partitionsRead) / Math.max(totalEstKeys, partitionsRead)));

        if (inputs.size() == 1 && copyAsIs(key, pkPath, inputReaders.get(0), firstContent, firstTail, trieWriter))
        {
            ++partitionsWritten;
            return true;
        }

        DeletionAwareTrie<Object, TrieTombstoneMarker> mergedView =
            inputs.size() == 1 ? inputs.get(0) : DeletionAwareTrie.merge(inputs, MERGE_RESOLVER);

        boolean written;
        try
        {
            written = mergeAndPurge(key, pkPath, inputReaders, inputs, mergedView, trieWriter);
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
        ++partitionsWritten;
        return true;
    }

    /// Copies the partition of a single input as it is when it has nothing that compaction could change: no
    /// deletions, no tombstone or expiring cells, and the same encoding as the output.
    private static boolean copyAsIs(DecoratedKey key,
                                    byte[] pkPath,
                                    TrieTableReader source,
                                    Object rootContent,
                                    DeletionAwareTrie<Object, TrieTombstoneMarker> partition,
                                    TrieTableWriter writer)
    {
        if (!(rootContent instanceof TrieTablePartitionData))
            return false;
        TrieTablePartitionData partitionData = (TrieTablePartitionData) rootContent;
        if (partitionData.hasDeletionBranch() || partitionData.hasCellOrExpiring() || !writer.canCopyPartitionsOf(source))
            return false;
        Long root = source.indexTrie().get(key);
        if (root == null)
            return false;
        writer.copyPartition(key, pkPath, source, root, partition, partitionData);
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
                if (writer.append(purged) != null)
                {
                    ++partitionsWritten;
                    return true;
                }
                return false;
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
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
        final byte[] keyPath;
        boolean started;

        PartitionEmitter(TrieTableWriter writer, DecoratedKey key, byte[] keyPath)
        {
            this.writer = writer;
            this.key = key;
            this.keyPath = keyPath;
        }

        void emit(byte[] path, Object content)
        {
            start();
            writer.addCompactedContent(path, path.length, content);
        }

        void start()
        {
            if (!started)
            {
                writer.startCompactedPartition(key, keyPath);
                started = true;
            }
        }
    }

    private static final class SurvivingPoint
    {
        final byte[] path;
        final TrieTombstoneMarker.Covering covering;

        SurvivingPoint(byte[] path, TrieTombstoneMarker.Covering covering)
        {
            this.path = path;
            this.covering = covering;
        }
    }

    /// Merges and purges the partition `key`, streaming its live content to `writer`. Returns false if nothing is left
    /// of it, in which case nothing is written.
    private boolean mergeAndPurge(DecoratedKey key,
                                  byte[] pkPath,
                                  List<TrieTableReader> inputReaders,
                                  List<DeletionAwareTrie<Object, TrieTombstoneMarker>> inputs,
                                  DeletionAwareTrie<Object, TrieTombstoneMarker> mergedView,
                                  TrieTableWriter writer)
    throws TrieSpaceExhaustedException
    {
        boolean ignoreGcGrace = controller.realm.shouldIgnoreGcGraceForKey(key);
        boolean validateDeletions = DatabaseDescriptor.getCorruptedTombstoneStrategy() != Config.CorruptedTombstoneStrategy.disabled;
        LazyPurger purger = new LazyPurger(key, ignoreGcGrace);

        PartitionEmitter out = new PartitionEmitter(writer, key, pkPath);
        InMemoryRangeTrie<TrieTombstoneMarker> purgedDelBranch = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> delMutator =
            purgedDelBranch.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());

        boolean hasAnyDeletion = false;
        boolean hasOnDiskCellMarkers = false;
        int flags = 0;
        boolean hasMaxDelTs = false;
        long maxDelTs = Long.MIN_VALUE;

        if (validateDeletions)
        {
            for (int i = 0; i < inputs.size(); i++)
                validateDeletionBranch(key, inputs.get(i), inputReaders.get(i));
        }

        // Step 1: Purge the merged deletions, which leave out the ones shadowed by a newer deletion that covers them. A
        // range or partition deletion is added over its whole span, so that purging the newer deletion of a row or column
        // in it does not punch a hole in it.
        List<byte[]> survivingColumnPaths = new ArrayList<>();
        List<SurvivingPoint> survivingCellPoints = new ArrayList<>();

        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = mergedView.cursor(Direction.FORWARD))
        {
            long rootPos = rootCursor.getPositionAndAssertFresh();
            try (RangeCursor<TrieTombstoneMarker> delCursor = DeletionAwareCursor.deletionBranchCursor(rootCursor, rootPos))
            {
                if (delCursor != null)
                {
                    TriePathReconstructor dpath = new TriePathReconstructor();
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
                                if (point != null && point.deletionKind() == TrieTombstoneMarker.Kind.CELL)
                                {
                                    if (!isReturn)
                                    {
                                        Object liveAtPath = mergedView.get(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                                     dpath.keyBytes, 0, dpath.keyPos));
                                        if (liveAtPath instanceof CellData)
                                        {
                                            CellData<?, ?> liveCell = (CellData<?, ?>) liveAtPath;
                                            boolean isLiveCell = !liveCell.isTombstone()
                                                                 && (!liveCell.isExpiring() || liveCell.localDeletionTime() > nowInSec);
                                            if (isLiveCell && liveCell.timestamp() > point.markedForDeleteAt())
                                                point = null;
                                        }
                                        if (point != null)
                                            survivingCellPoints.add(new SurvivingPoint(Arrays.copyOf(dpath.keyBytes, dpath.keyPos), point));
                                    }
                                }
                                else if (!isReturn && point != null)
                                {
                                    byte[] ptPath = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                    ByteComparable bkey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, ptPath);
                                    delMutator.apply(RangeTrie.point(bkey,
                                                                     TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                     true,
                                                                     TrieTombstoneMarker.point(point, point.deletionKind())));
                                    hasAnyDeletion = true;
                                }
                            }

                            if (!isReturn && rawPoint == null && marker.rightDeletion() != null
                                && !Objects.equals(marker.leftDeletion(), marker.rightDeletion()))
                            {
                                TrieTombstoneMarker.Covering rawRight = marker.rightDeletion();
                                TrieTombstoneMarker.Kind rk = rawRight.deletionKind();
                                if (dpath.keyPos == 0 && rk == TrieTombstoneMarker.Kind.PARTITION)
                                {
                                    TrieTombstoneMarker.Covering kept = purgeCovering(rawRight, purger);
                                    if (kept != null)
                                    {
                                        delMutator.apply(RangeTrie.branch(ByteComparable.EMPTY,
                                                                          TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                          kept));
                                        hasAnyDeletion = true;
                                    }
                                }
                                else if (rk == TrieTombstoneMarker.Kind.ROW
                                         && !marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                                {
                                    TrieTombstoneMarker.Covering kept = purgeCovering(rawRight, purger);
                                    if (kept != null)
                                    {
                                        byte[] rowBytes = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                        ByteComparable rowKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, rowBytes);
                                        delMutator.apply(RangeTrie.branch(rowKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, kept));
                                        TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator, rowBytes, TrieTombstoneMarker.LevelMarker.ROW);
                                        hasAnyDeletion = true;
                                    }
                                }
                                else if (rk == TrieTombstoneMarker.Kind.COLUMN)
                                {
                                    TrieTombstoneMarker.Covering kept = purgeCovering(rawRight, purger);
                                    if (kept != null)
                                    {
                                        byte[] colBytes = Arrays.copyOf(dpath.keyBytes, dpath.keyPos);
                                        ByteComparable colKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, colBytes);
                                        delMutator.apply(RangeTrie.branch(colKey, TrieBackedPartition.BYTE_COMPARABLE_VERSION, kept));
                                        survivingColumnPaths.add(colBytes);
                                        hasAnyDeletion = true;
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
                                        delMutator.apply(RangeTrie.range(startKey, true, endKey, false,
                                                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                         keptRange));
                                        hasAnyDeletion = true;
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
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }

        // Reconstruct structural ROW markers for surviving column-level deletions.
        for (byte[] colPath : survivingColumnPaths)
        {
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(colPath, colPath.length, metadata);
            if (rowEnd > 0 && rowEnd < colPath.length)
            {
                TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator,
                                                               Arrays.copyOf(colPath, rowEnd),
                                                               TrieTombstoneMarker.LevelMarker.ROW);
                hasAnyDeletion = true;
            }
        }

        // Apply surviving pre-existing Kind.CELL point markers with full range reconciliation and parent ROW/COLUMN markers.
        for (SurvivingPoint sp : survivingCellPoints)
        {
            applyCellPointWithParents(delMutator, sp.path, sp.covering);
            hasAnyDeletion = true;
            hasOnDiskCellMarkers = true;
        }

        // Step 2: Walk merged live entries lazily, purge/convert expired & dead cells, and emit surviving live rows.
        int liveRows = 0;
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> c = mergedView.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = c.getPositionAndAssertFresh();

            byte[] curRowPath = null;
            boolean curRowIsStatic = false;
            LivenessInfo curRowLiveness = null;
            boolean curRowEmitted = false;
            byte[] pendingComplexColPath = null;
            boolean pendingComplexColEmitted = false;

            while (true)
            {
                Object content = BasicCursor.content(c, pos);
                if (content != null && !Cursor.isOnReturnPath(pos))
                {
                    if (content instanceof LivenessInfo)
                    {
                        curRowPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                        curRowIsStatic = TrieBackedPartition.isExactStaticClusteringPath(path.keyBytes, 0, path.keyPos);
                        pendingComplexColPath = null;
                        pendingComplexColEmitted = false;
                        curRowEmitted = false;

                        LivenessInfo info = (LivenessInfo) content;
                        if (validateDeletions && info.isExpiring()
                            && (info.ttl() < 0 || info.localExpirationTime() < 0 || info.localExpirationTime() > CellData.MAX_DELETION_TIME))
                        {
                            TrieTableReader offending = findOffendingReader(inputReaders, inputs, curRowPath);
                            UnfilteredValidation.handleInvalid(metadata, key, offending, info.toString());
                        }
                        if (info.isExpiring() && info.localExpirationTime() <= nowInSec)
                        {
                            if (purger.shouldPurge(info.timestamp(), info.localExpirationTime()))
                                info = LivenessInfo.EMPTY;
                        }
                        curRowLiveness = info;
                        if (!info.isEmpty())
                        {
                            out.emit(curRowPath, info);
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
                        pendingComplexColPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                        pendingComplexColEmitted = false;
                    }
                    else if (content instanceof CellData)
                    {
                        CellData<?, ?> cell = (CellData<?, ?>) content;
                        byte[] cellPathBytes = Arrays.copyOf(path.keyBytes, path.keyPos);
                        if (validateDeletions && cell.hasInvalidDeletions())
                        {
                            TrieTableReader offending = findOffendingReader(inputReaders, inputs, cellPathBytes);
                            UnfilteredValidation.handleInvalid(metadata, key, offending, cell.toString());
                        }

                        boolean isTombstone = cell.isTombstone();
                        boolean isExpired = !isTombstone && cell.isExpiring() && cell.localDeletionTime() <= nowInSec;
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
                                ByteComparable cellKey = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cellPathBytes);
                                delMutator.apply(RangeTrie.point(cellKey,
                                                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                 true,
                                                                 TrieTombstoneMarker.point(cov, TrieTombstoneMarker.Kind.CELL)));
                                if (curRowPath != null)
                                {
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator, curRowPath, TrieTombstoneMarker.LevelMarker.ROW);
                                }
                                if (pendingComplexColPath != null && isPrefix(pendingComplexColPath, cellPathBytes))
                                {
                                    TrieSchemaNormalizer.applyLevelMarkerBothSides(delMutator, pendingComplexColPath, TrieTombstoneMarker.LevelMarker.COLUMN);
                                }
                                hasAnyDeletion = true;
                                hasOnDiskCellMarkers = true;
                            }
                        }
                        else
                        {
                            if (!curRowEmitted && curRowPath != null)
                            {
                                out.emit(curRowPath, curRowLiveness != null ? curRowLiveness : LivenessInfo.EMPTY);
                                curRowEmitted = true;
                                ++liveRows;
                            }
                            if (pendingComplexColPath != null && !pendingComplexColEmitted
                                && isPrefix(pendingComplexColPath, cellPathBytes))
                            {
                                out.emit(pendingComplexColPath, TrieBackedRow.COMPLEX_COLUMN_MARKER);
                                pendingComplexColEmitted = true;
                            }
                            out.emit(cellPathBytes, cell);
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

                long next = c.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                advancePath(path, pos, next);
                pos = next;
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw identifyCorruptSource(inputReaders, inputs, e);
        }

        if (liveRows == 0 && !hasAnyDeletion)
            return false;

        int delBranchMarkers = 0;
        int tombstoneCount = 0;
        if (hasAnyDeletion)
        {
            flags |= TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH;
            try (RangeCursor<TrieTombstoneMarker> rc = purgedDelBranch.cursor(Direction.FORWARD))
            {
                TriePathReconstructor rpath = new TriePathReconstructor();
                long rpos = rc.getPositionAndAssertFresh();
                while (true)
                {
                    TrieTombstoneMarker m = BasicCursor.content(rc, rpos);
                    if (m != null)
                    {
                        if (m.isBoundary())
                            ++delBranchMarkers;
                        if (!Cursor.isOnReturnPath(rpos) && startsRowOrAboveDeletion(m))
                            ++tombstoneCount;
                        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(rpath.keyBytes, 0, rpath.keyPos);
                        if (isPartitionOrStatic(m, isStatic))
                            flags |= TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION;
                        long ts = maxTimestampOf(m);
                        if (ts != Long.MIN_VALUE && (!hasMaxDelTs || ts > maxDelTs))
                        {
                            maxDelTs = ts;
                            hasMaxDelTs = true;
                            flags |= TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS;
                        }
                    }
                    long next = rc.advanceMultiple(rpath);
                    if (Cursor.isExhausted(next))
                        break;
                    advancePath(rpath, rpos, next);
                    rpos = next;
                }
            }
        }

        TrieTablePartitionData pd = new TrieTablePartitionData(flags, liveRows, tombstoneCount, delBranchMarkers, maxDelTs);
        out.start();
        writer.finishCompactedPartition(pd, hasAnyDeletion ? purgedDelBranch : null, hasOnDiskCellMarkers);
        return true;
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

    private static boolean isRange(@Nullable TrieTombstoneMarker.Covering c)
    {
        return c != null && c.deletionKind() == TrieTombstoneMarker.Kind.RANGE;
    }

    private static boolean startsRowOrAboveDeletion(TrieTombstoneMarker marker)
    {
        TrieTombstoneMarker.Covering r = marker.rightDeletion();
        if (r != null && (r.deletionKind() == TrieTombstoneMarker.Kind.PARTITION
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

    private static boolean isPrefix(byte[] prefix, byte[] full)
    {
        if (prefix.length >= full.length)
            return false;
        for (int i = 0; i < prefix.length; i++)
            if (prefix[i] != full[i])
                return false;
        return true;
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

    private void validateDeletionBranch(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> partition, TrieTableReader srcReader)
    {
        try (DeletionAwareCursor<Object, TrieTombstoneMarker> rootCursor = partition.cursor(Direction.FORWARD);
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
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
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
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError ignored)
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
        if (readers.size() == 1)
            return readers.get(0).corrupt(cause);
        for (int i = 0; i < tries.size(); i++)
        {
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cur = tries.get(i).cursor(Direction.FORWARD))
            {
                long pos = cur.getPositionAndAssertFresh();
                while (!Cursor.isExhausted(pos))
                {
                    BasicCursor.content(cur, pos);
                    pos = cur.advance();
                }
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError inner)
            {
                return readers.get(i).corrupt(inner);
            }
        }
        return readers.get(0).corrupt(cause);
    }

    private static final class SourceReader implements Comparable<SourceReader>, AutoCloseable
    {
        final TrieTableReader sstable;
        final TableMetadata metadata;
        @Nullable
        private TrieTailsIterator<Object, PartitionEntry, ?> iter;
        DecoratedKey currentKey;
        byte[] currentPkPath;
        Object currentContent;
        DeletionAwareTrie<Object, TrieTombstoneMarker> currentTailTrie;

        SourceReader(TrieTableReader sstable, @Nullable Range<Token> tokenRange, TableMetadata metadata)
        {
            this.sstable = sstable;
            this.metadata = metadata;
            try
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> raw = sstable.scanRawTrie();
                if (raw != null)
                {
                    DeletionAwareTrie<Object, TrieTombstoneMarker> sub = raw;
                    if (tokenRange != null)
                    {
                        Range<PartitionPosition> pr = Range.makeRowRange(tokenRange);
                        PartitionPosition leftPos = pr.left;
                        boolean includeLeft = false;
                        if (sstable.filterFirst() && sstable.getFirst() != null
                            && (leftPos.isMinimum() || leftPos.compareTo(sstable.getFirst()) < 0))
                        {
                            leftPos = sstable.getFirst();
                            includeLeft = true;
                        }
                        PartitionPosition rightPos = pr.right;
                        if (!rightPos.isMinimum() && !leftPos.isMinimum()
                            && (leftPos.compareTo(rightPos) > 0 || (leftPos.compareTo(rightPos) == 0 && !includeLeft)))
                        {
                            sub = null;
                        }
                        else
                        {
                            ByteComparable left = leftPos.isMinimum() ? null : leftPos.asComparableBound(includeLeft);
                            ByteComparable right = rightPos.isMinimum() ? null : rightPos.asComparableBound(false);
                            sub = raw.subtrie(left, right);
                        }
                    }
                    else if (sstable.filterFirst() && sstable.getFirst() != null)
                    {
                        sub = raw.subtrie(sstable.getFirst().asComparableBound(true), null);
                    }
                    if (sub != null)
                        this.iter = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<>(sub, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY)
                    {
                        @Override
                        protected PartitionEntry mapContent(Object content,
                                                            DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                                            byte[] bytes,
                                                            int byteLength)
                        {
                            byte[] pkCopy = Arrays.copyOf(bytes, byteLength);
                            DecoratedKey dk = BufferDecoratedKey.fromByteComparable(
                                ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkCopy),
                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                metadata.partitioner);
                            return new PartitionEntry(dk, pkCopy, content, tailTrie);
                        }
                    };
                }
                advance();
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                close();
                throw sstable.corrupt(e);
            }
        }

        void advance()
        {
            try
            {
                if (iter != null && iter.hasNext())
                {
                    PartitionEntry e = iter.next();
                    currentKey = e.key;
                    currentPkPath = e.pkPath;
                    currentContent = e.content;
                    currentTailTrie = e.tailTrie;
                }
                else
                {
                    currentKey = null;
                    currentPkPath = null;
                    currentContent = null;
                    currentTailTrie = null;
                    close();
                }
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                close();
                throw sstable.corrupt(e);
            }
        }

        boolean hasCurrent()
        {
            return currentKey != null;
        }

        DeletionAwareTrie<Object, TrieTombstoneMarker> currentNormalizedTrie(TableMetadata target)
        {
            return sstable.normalizePartitionTrie(currentTailTrie, target);
        }

        @Override
        public void close()
        {
            if (iter != null)
            {
                iter.close();
                iter = null;
            }
        }

        @Override
        public int compareTo(SourceReader o)
        {
            return currentKey.compareTo(o.currentKey);
        }
    }

    private static final class PartitionEntry
    {
        final DecoratedKey key;
        final byte[] pkPath;
        final Object content;
        final DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie;

        PartitionEntry(DecoratedKey key, byte[] pkPath, Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie)
        {
            this.key = key;
            this.pkPath = pkPath;
            this.content = content;
            this.tailTrie = tailTrie;
        }
    }
}
