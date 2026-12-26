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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.base.Suppliers;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.TrieSet;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Builds the [TrieReadResponse.DeletionSummary] for a local trie read, starting in `EXACT` mode and switching
/// losslessly to `SUMMARIZED` spans when hard entry or byte budgets are exceeded.
final class TrieDeletionSummaryBuilder
{
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] MAX_SUFFIX_BYTE = new byte[]{ (byte) 0xFF };
    private static final byte[] STATIC_ROW_START = TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.STATIC_CLUSTERING_PATH);
    static final byte[] STATIC_ROW_END = TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.BOTTOM_PATH);
    private static final int ESTIMATED_MARKER_WIRE_BYTES = 32;
    private static final int ESTIMATED_ENTRY_WIRE_BYTES = 24;
    /// Listing more markers than this costs more than it saves when the sources of a partition are merged.
    private static final int MAX_LISTED_MARKERS = 256;

    private final TableMetadata currentMeta;
    private final boolean singlePartition;
    private final long purgeBefore;
    private final Columns fetchedStatics;
    /// Whether a deletion of the column or cell at a path in a partition is listed.
    private final Predicate<byte[]> isPathListed;
    private final int exactMaxEntries;
    private final int exactMaxBytes;
    private final TrieReadLimitTracker limitTracker;
    /// False if nobody uses the summary. Tombstones are only counted then.
    private final boolean describesDeletions;

    private boolean exactMode = true;
    private int exactEntryCount;
    private int exactEstimatedBytes;
    /// The timestamp before which deletions do not matter to the read of the current partition.
    private Supplier<Long> irrelevantBefore;
    private final List<TrieReadResponse.ExactDeletion> exactDeletions = new ArrayList<>();
    private final List<TrieReadResponse.OmittedLiveEntry> exactOmittedEntries = new ArrayList<>();
    private final List<TrieReadResponse.PotentiallyDeletedSpan> summarizedSpans = new ArrayList<>();
    private int summarizedSpanBytes;

    TrieDeletionSummaryBuilder(TableMetadata currentMeta,
                               boolean singlePartition,
                               long purgeBefore,
                               Columns fetchedStatics,
                               Predicate<byte[]> isPathListed,
                               TrieReadLimitTracker limitTracker,
                               boolean describesDeletions)
    {
        this.currentMeta = currentMeta;
        this.singlePartition = singlePartition;
        this.purgeBefore = purgeBefore;
        this.fetchedStatics = fetchedStatics;
        this.isPathListed = isPathListed;
        this.exactMaxEntries = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        this.exactMaxBytes = DatabaseDescriptor.getTrieReadExactDeletionByteBudget();
        this.limitTracker = limitTracker;
        this.describesDeletions = describesDeletions;
    }

    /// Counts a deleted or expired cell. Returns whether it is to be given to [#addOmittedCell], which can still leave it out.
    boolean countOmittedCell(long localDeletionTime, boolean isListed)
    {
        limitTracker.countVisitedTombstone();
        return localDeletionTime >= purgeBefore && describesDeletions && isListed && exactMode;
    }

    /// Adds a deleted or expired cell whose key is `prefix || path[0, pathLength)`.
    void addOmittedCell(byte[] prefix, byte[] path, int pathLength, CellData<?, ?> cell)
    {
        boolean isTombstone = cell.isTombstone();
        if (!consumeExactBudget(ESTIMATED_ENTRY_WIRE_BYTES + prefix.length + pathLength + (isTombstone ? 0L : cell.valueSize())))
            return;
        exactOmittedEntries.add(new TrieReadResponse.OmittedLiveEntry(
            TrieReadMergeResolver.concat(prefix, path, pathLength),
            isTombstone ? TrieReadResponse.OMITTED_CELL_TOMBSTONE : TrieReadResponse.OMITTED_EXPIRED_CELL,
            cell.timestamp(),
            cell.localDeletionTime(),
            isTombstone ? CellData.NO_TTL : cell.ttl(),
            isTombstone ? null : ByteBufferUtil.clone(cell.buffer())));
    }

    /// Counts the expired liveness of the row with the key `prefix || path[0, pathLength)`, and adds it.
    void recordOmittedLiveness(byte[] prefix, byte[] path, int pathLength, LivenessInfo liveness)
    {
        if (!countOmittedCell(liveness.localExpirationTime(), true) || !consumeExactBudget(ESTIMATED_ENTRY_WIRE_BYTES + prefix.length + pathLength))
            return;
        exactOmittedEntries.add(new TrieReadResponse.OmittedLiveEntry(
            TrieReadMergeResolver.concat(prefix, path, pathLength),
            TrieReadResponse.OMITTED_EXPIRED_LIVENESS,
            liveness.timestamp(),
            liveness.localExpirationTime(),
            liveness.ttl(),
            null));
    }

    /// Records the deletion of a cell in the deletion branch. Compacted sstables have it there, others and memtables as a cell, so
    /// it must not show in the summary where it is from.
    private void recordCellDeletion(byte[] pkPrefix, byte[] path, TrieTombstoneMarker.Covering deletion)
    {
        byte[] prefix = singlePartition ? EMPTY_BYTES : pkPrefix;
        if (!countOmittedCell(deletion.localDeletionTime(), true) || !consumeExactBudget(ESTIMATED_ENTRY_WIRE_BYTES + prefix.length + path.length))
            return;
        exactOmittedEntries.add(new TrieReadResponse.OmittedLiveEntry(
            TrieReadMergeResolver.concat(prefix, path),
            TrieReadResponse.OMITTED_CELL_TOMBSTONE,
            deletion.markedForDeleteAt(),
            deletion.localDeletionTime(),
            CellData.NO_TTL,
            null));
    }

    /// Whether the partition with the given sources has few enough deletion markers to list them all. A deletion has up to
    /// two markers in each source, and may be replaced by one in another source. The limit leaves room for that, so that it
    /// is the number of deletions that decides whether they fit into the summary, and not how they are spread over sources.
    boolean admitsListOfDeletions(List<TrieSourceCollector.PartitionSource> sources)
    {
        return estimatedDeletionMarkers(sources) <= Math.min(4L * exactMaxEntries, MAX_LISTED_MARKERS);
    }

    private static long estimatedDeletionMarkers(List<TrieSourceCollector.PartitionSource> sources)
    {
        long markers = 0L;
        for (int i = 0; i < sources.size(); i++)
            markers += sources.get(i).estimatedDeletionBranchMarkers();
        return markers;
    }

    /// The deletions in the given slices of a partition, which are those of requested rows.
    PartitionDeletions readDeletionsOfRows(List<TrieSourceCollector.PartitionSource> sources, Slices slices)
    {
        return readDeletions(sources, bounds(slices), true);
    }

    /// The deletions in the given bounds of a partition whose deletions were not listed, or null if there are too many.
    @Nullable
    private PartitionDeletions readDeletions(List<TrieSourceCollector.PartitionSource> sources, byte[][] bounds, boolean areRowsRequested)
    {
        if (!areRowsRequested && (describesDeletions ? estimatedDeletionMarkers(sources) > exactMaxEntries : !admitsListOfDeletions(sources)))
            return null;
        ByteComparable[] boundaries = new ByteComparable[bounds.length];
        for (int i = 0; i < bounds.length; i++)
            boundaries[i] = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bounds[i]);
        TrieSet requested = TrieSet.ranges(TrieBackedPartition.BYTE_COMPARABLE_VERSION, boundaries);
        List<PartitionDeletions> deletions = new ArrayList<>(sources.size() + 1);
        for (int i = 0; i < sources.size(); i++)
        {
            RangeCursor<TrieTombstoneMarker> cursor = sources.get(i).openDeletions(requested);
            if (cursor == null)
                continue;
            deletions.add(PartitionDeletions.read(cursor));
            TrieTombstoneMarker.Covering partitionDeletion = TrieTombstoneMarker.applicableDeletionAtRoot(sources.get(i).trie);
            if (partitionDeletion != null)
                deletions.add(PartitionDeletions.ofPartition(partitionDeletion));
        }
        return PartitionDeletions.merge(deletions);
    }

    /// Records the deletions in the given slices of a partition. `deletions` has the ones of all its sources, which are read
    /// up to the end of the slices, or is null if they are not listed.
    ///
    /// If rows were read by their clusterings, `requestedRows` is given. Deletions that are too old to matter to them are left
    /// out, as they can be in sstables that some replicas have and others did not need to read.
    void recordPartitionDeletions(byte[] pkPrefix,
                                  Slices slices,
                                  List<TrieSourceCollector.PartitionSource> sources,
                                  @Nullable PartitionDeletions deletions,
                                  @Nullable RequestedRows requestedRows)
    {
        if (describesDeletions)
        {
            recordPartitionSpan(pkPrefix, sources);
            if (!exactMode)
                return;
        }
        byte[][] bounds = bounds(slices);
        if (deletions == null)
            deletions = readDeletions(sources, bounds, requestedRows != null);
        if (deletions == null && describesDeletions)
            switchToSummarized();
        if (deletions == null)
            return;
        deletions.readTo(bounds.length == 0 ? EMPTY_BYTES : bounds[bounds.length - 1]);
        if (deletions.size() == 0)
            return;

        irrelevantBefore = requestedRows != null ? Suppliers.memoize(() -> requestedRows.completeSince(sources)) : () -> Long.MIN_VALUE;

        TrieTombstoneMarker.Covering partitionDeletion = deletions.partitionDeletion();
        if (partitionDeletion != null
            && !recordExactDeletion(TrieTombstoneMarker.covering(partitionDeletion, TrieTombstoneMarker.Kind.PARTITION), pkPrefix))
            return;
        recordMarkers(pkPrefix, deletions, bounds);
    }

    private void recordPartitionSpan(byte[] pkPrefix, List<TrieSourceCollector.PartitionSource> sources)
    {
        // Read volatile PartitionData deletion metadata AFTER live walk (acquire fence).
        boolean anyHasDel = false;
        long maxDelTs = Long.MIN_VALUE;
        int unionFlags = 0;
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
        }
        if (!anyHasDel)
            return;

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

    /// The starts and ends of the parts of the partition whose deletions are to be recorded.
    private byte[][] bounds(Slices slices)
    {
        int extra = fetchedStatics.isEmpty() ? 0 : 2;
        byte[][] bounds = new byte[extra + slices.size() * 2][];
        int idx = 0;
        if (!fetchedStatics.isEmpty())
        {
            bounds[idx++] = STATIC_ROW_START;
            bounds[idx++] = STATIC_ROW_END;
        }
        for (int i = 0; i < slices.size(); i++)
        {
            bounds[idx++] = TrieReadMergeResolver.toOss50Bytes(currentMeta.comparator.asByteComparable(slices.get(i).start()));
            bounds[idx++] = TrieReadMergeResolver.toOss50Bytes(currentMeta.comparator.asByteComparable(slices.get(i).end()));
        }
        return bounds;
    }

    private static boolean isInBounds(byte[] path, byte[][] bounds)
    {
        for (int i = 0; i < bounds.length; i += 2)
        {
            if (Arrays.compareUnsigned(bounds[i], path) <= 0 && Arrays.compareUnsigned(path, bounds[i + 1]) < 0)
                return true;
        }
        return false;
    }

    /// Records the deletions below the level of the partition.
    private void recordMarkers(byte[] pkPrefix, PartitionDeletions deletions, byte[][] bounds)
    {
        TrieTombstoneMarker.Covering activeRange = null;
        byte[] activeRangeStart = null;
        for (int i = 0; i < deletions.size(); i++)
        {
            TrieTombstoneMarker marker = deletions.marker(i);
            byte[] path = deletions.path(i);
            if (marker == null || path.length == 0)
                continue;

            TrieTombstoneMarker.Covering right = marker.rightDeletion();
            if (!TrieReadMergeResolver.isTrueRangeBoundary(marker, path.length))
            {
                if (!deletions.isOnReturnPath(i) && isInBounds(path, bounds) && !recordRowOrCellDeletion(pkPrefix, path, marker))
                    return;
                continue;
            }

            TrieTombstoneMarker.Covering range = right != null && right.deletionKind() == TrieTombstoneMarker.Kind.RANGE ? right : null;
            if (Objects.equals(activeRange, range))
                continue;
            if (activeRange != null && !recordRange(pkPrefix, activeRange, activeRangeStart, path, bounds))
                return;
            activeRange = range;
            activeRangeStart = path;
        }
        if (activeRange != null)
        {
            byte[] top = TrieReadMergeResolver.toOss50Bytes(currentMeta.comparator.asByteComparable(ClusteringBound.TOP));
            recordRange(pkPrefix, activeRange, activeRangeStart, top, bounds);
        }
    }

    /// Records the deletion that the marker at `path` starts, if it is one of a row or of something in it.
    private boolean recordRowOrCellDeletion(byte[] pkPrefix, byte[] path, TrieTombstoneMarker marker)
    {
        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        if (point != null && point.deletionKind() == TrieTombstoneMarker.Kind.CELL)
        {
            if (isPathListed.test(path) && !isIrrelevant(point))
                recordCellDeletion(pkPrefix, path, point);
            return exactMode;
        }

        TrieTombstoneMarker.Covering deletion = point != null ? point : marker.rightDeletion();
        if (deletion == null || (point == null && Objects.equals(marker.leftDeletion(), deletion)))
            return true;
        switch (deletion.deletionKind())
        {
            case ROW:
                if (point == null && marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                    return true;
                break;
            case COLUMN:
                if (!isPathListed.test(path))
                    return true;
                break;
            default:
                return true;
        }
        return recordExactDeletion(deletion, fullPath(pkPrefix, path));
    }

    /// Records the parts of a range deletion that are inside the bounds.
    private boolean recordRange(byte[] pkPrefix, TrieTombstoneMarker.Covering deletion, byte[] start, byte[] end, byte[][] bounds)
    {
        for (int i = 0; i < bounds.length; i += 2)
        {
            byte[] from = Arrays.compareUnsigned(start, bounds[i]) > 0 ? start : bounds[i];
            byte[] to = Arrays.compareUnsigned(end, bounds[i + 1]) < 0 ? end : bounds[i + 1];
            if (Arrays.compareUnsigned(from, to) >= 0)
                continue;
            limitTracker.countVisitedTombstone();
            if (isLeftOut(deletion))
                continue;
            if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + from.length + to.length))
                return false;
            exactDeletions.add(new TrieReadResponse.ExactDeletion(deletion, fullPath(pkPrefix, from), fullPath(pkPrefix, to)));
        }
        return true;
    }

    private boolean isLeftOut(TrieTombstoneMarker.Covering deletion)
    {
        return !describesDeletions || deletion.localDeletionTime() < purgeBefore || isIrrelevant(deletion);
    }

    /// A deletion of a column always matters, because the column is only known to be complete since then.
    private boolean isIrrelevant(TrieTombstoneMarker.Covering deletion)
    {
        return describesDeletions
               && deletion.deletionKind() != TrieTombstoneMarker.Kind.COLUMN
               && deletion.markedForDeleteAt() < irrelevantBefore.get();
    }

    private byte[] fullPath(byte[] pkPrefix, byte[] path)
    {
        return singlePartition ? path : TrieReadMergeResolver.concat(pkPrefix, path);
    }

    /// Counts a deletion, and adds it to the summary if it cannot be purged. Returns false if there is no room for it.
    private boolean recordExactDeletion(TrieTombstoneMarker.Covering deletion, byte[] path)
    {
        limitTracker.countVisitedTombstone();
        if (isLeftOut(deletion))
            return true;
        if (!consumeExactBudget(ESTIMATED_MARKER_WIRE_BYTES + path.length))
            return false;
        exactDeletions.add(new TrieReadResponse.ExactDeletion(deletion, path, null));
        return true;
    }

    private boolean consumeExactBudget(long estBytes)
    {
        if (!exactMode)
            return false;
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
        exactDeletions.clear();
        exactOmittedEntries.clear();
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

    TrieReadResponse.DeletionSummary build()
    {
        if (!exactMode)
            return TrieReadResponse.DeletionSummary.summarized(summarizedSpans);
        exactOmittedEntries.sort((a, b) -> Arrays.compareUnsigned(a.keyPath, b.keyPath));
        return TrieReadResponse.DeletionSummary.exact(exactDeletions, exactOmittedEntries);
    }
}
