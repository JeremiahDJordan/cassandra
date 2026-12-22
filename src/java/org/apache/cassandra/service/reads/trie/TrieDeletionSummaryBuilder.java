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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Builds the [TrieReadResponse.DeletionSummary] for a local trie read, starting in `EXACT` mode and switching
/// losslessly to `SUMMARIZED` spans when hard entry or byte budgets are exceeded.
final class TrieDeletionSummaryBuilder implements AutoCloseable
{
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] MAX_SUFFIX_BYTE = new byte[]{ (byte) 0xFF };
    private static final int ESTIMATED_MARKER_WIRE_BYTES = 32;

    private final TableMetadata currentMeta;
    private final boolean singlePartition;
    private final long purgeBefore;
    private final Columns fetchedStatics;
    private final boolean[] fetchedStaticIdx;
    private final boolean[] fetchedRegularIdx;
    private final int exactMaxEntries;
    private final int exactMaxBytes;
    private final TrieReadLimitTracker limitTracker;

    private boolean exactMode = true;
    private int exactEntryCount;
    private int exactEstimatedBytes;
    @Nullable
    private InMemoryRangeTrie<TrieTombstoneMarker> exactDelTrie;
    private final List<TrieReadResponse.OmittedLiveEntry> exactOmittedEntries = new ArrayList<>();
    private final List<TrieReadResponse.PotentiallyDeletedSpan> summarizedSpans = new ArrayList<>();
    private int summarizedSpanBytes;

    TrieDeletionSummaryBuilder(TableMetadata currentMeta,
                               boolean singlePartition,
                               long purgeBefore,
                               Columns fetchedStatics,
                               boolean[] fetchedStaticIdx,
                               boolean[] fetchedRegularIdx,
                               TrieReadLimitTracker limitTracker)
    {
        this.currentMeta = currentMeta;
        this.singlePartition = singlePartition;
        this.purgeBefore = purgeBefore;
        this.fetchedStatics = fetchedStatics;
        this.fetchedStaticIdx = fetchedStaticIdx;
        this.fetchedRegularIdx = fetchedRegularIdx;
        this.exactMaxEntries = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        this.exactMaxBytes = DatabaseDescriptor.getTrieReadExactDeletionByteBudget();
        this.limitTracker = limitTracker;
    }

    void recordOmittedCell(byte[] fullCellPath, CellData<?, ?> cell)
    {
        limitTracker.countVisitedTombstone();
        long ldt = cell.localDeletionTime();
        if (ldt < purgeBefore)
            return;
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

    void recordOmittedLiveness(byte[] rowFullPrefix, LivenessInfo liveness)
    {
        limitTracker.countVisitedTombstone();
        if (liveness.localExpirationTime() < purgeBefore)
            return;
        recordOmittedEntry(new TrieReadResponse.OmittedLiveEntry(
            rowFullPrefix,
            TrieReadResponse.OMITTED_EXPIRED_LIVENESS,
            liveness.timestamp(),
            liveness.localExpirationTime(),
            liveness.ttl(),
            null));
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

    void recordPartitionDeletions(byte[] pkPrefix, Slices slices, List<TrieSourceCollector.PartitionSource> sources)
    {
        // Read volatile PartitionData deletion metadata AFTER live walk (acquire fence).
        boolean anyHasDel = false;
        long maxDelTs = Long.MIN_VALUE;
        int unionFlags = 0;
        long totalEstBranchMarkers = 0L;

        for (int i = 0; i < sources.size(); i++)
        {
            TrieSourceCollector.PartitionSource ps = sources.get(i);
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

        if (totalEstBranchMarkers > exactMaxEntries || exactEntryCount + totalEstBranchMarkers > exactMaxEntries)
        {
            switchToSummarized();
            return;
        }

        RangeTrie<TrieTombstoneMarker> combinedDel = mergePartitionDeletionBranches(sources);
        if (combinedDel == null)
            return;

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
            limitTracker.countVisitedTombstone();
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
    private static RangeTrie<TrieTombstoneMarker> mergePartitionDeletionBranches(List<TrieSourceCollector.PartitionSource> sources)
    {
        List<RangeTrie<TrieTombstoneMarker>> delBranches = null;
        for (int i = 0; i < sources.size(); i++)
        {
            TrieSourceCollector.PartitionSource ps = sources.get(i);
            if (!ps.trie.hasDeletionBranchAtRoot())
                continue;
            RangeTrie<TrieTombstoneMarker> del = ps.trie.deletionBranchAtRoot();
            if (del != null)
            {
                if (delBranches == null)
                    delBranches = new ArrayList<>(sources.size());
                delBranches.add(del);
            }
        }
        if (delBranches == null || delBranches.isEmpty())
            return null;
        return delBranches.size() == 1
               ? delBranches.get(0)
               : RangeTrie.merge(delBranches, TrieTombstoneMarker::merge);
    }

    @Nullable
    private ByteComparable[] buildDeletionSliceBounds(Slices slices)
    {
        if (slices.isEmpty() && fetchedStatics.isEmpty())
            return new ByteComparable[0];
        if (!fetchedStatics.isEmpty() && !slices.hasLowerBound() && !slices.hasUpperBound() && slices.size() == 1)
            return null;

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

                    TrieTombstoneMarker.Covering pt = marker.pointDeletion();
                    if (pt != null && !isReturn)
                    {
                        boolean fetchedTarget = pt.deletionKind() != TrieTombstoneMarker.Kind.CELL || isColumnPathFetched(relPath);
                        if (fetchedTarget)
                        {
                            limitTracker.countVisitedTombstone();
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

                    TrieTombstoneMarker.Covering rawRight = marker.rightDeletion();
                    TrieTombstoneMarker.Covering rawLeft = marker.leftDeletion();
                    TrieTombstoneMarker.Covering right = purgeCovering(rawRight);
                    TrieTombstoneMarker.Covering left = purgeCovering(rawLeft);

                    if (!isReturn && rawRight != null)
                    {
                        TrieTombstoneMarker.Kind rk = rawRight.deletionKind();
                        if (rk == TrieTombstoneMarker.Kind.PARTITION && path.keyPos == 0)
                        {
                            limitTracker.countVisitedTombstone();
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
                            limitTracker.countVisitedTombstone();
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
                                limitTracker.countVisitedTombstone();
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
                            limitTracker.countVisitedTombstone();
                        }
                    }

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
        if (exactDelTrie != null)
        {
            exactDelTrie.discardBuffers();
            exactDelTrie = null;
        }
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

    TrieReadResponse.DeletionSummary build()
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

    @Override
    public void close()
    {
        if (exactDelTrie != null)
        {
            exactDelTrie.discardBuffers();
            exactDelTrie = null;
        }
    }
}
