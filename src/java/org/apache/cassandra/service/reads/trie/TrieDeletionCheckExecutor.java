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
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.OpOrder;

/// Replica executor for `TRIE_DELETION_CHECK_REQ`.
///
/// Validates schema, view-generation, and memtable write-epoch tokens before and after probing local trie sources
/// for each coordinator candidate key. Detects concurrent mutations (`VIEW_OR_CONCURRENT_WRITE_RETRY`), applies
/// `gcBefore` purging, and returns only sparse covering deletions or expired/tombstone live entries with
/// `ts >= minTimestampOfInterest`.
public final class TrieDeletionCheckExecutor
{
    private static final int MAX_RANGE_BOUND_STEPS = 128;

    private TrieDeletionCheckExecutor()
    {
    }

    public static TrieDeletionCheckResponse execute(TrieDeletionCheckRequest request)
    {
        ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(request.tableId);
        if (cfs == null)
            return TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY);
        return execute(request, cfs);
    }

    public static TrieDeletionCheckResponse execute(TrieDeletionCheckRequest request, ColumnFamilyStore cfs)
    {
        TableMetadata currentMeta = cfs.metadata();
        if (!TrieReadMergeResolver.tableSchemaVersion(currentMeta).equals(request.expectedSchemaVersion))
            return TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY);

        if (request.expectedViewGeneration == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
            || cfs.getTrieTruncateGeneration() != request.expectedTruncateGeneration)
        {
            return TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
        }

        if (request.candidates.isEmpty())
            return TrieDeletionCheckResponse.ok(new ArrayList<>(0));

        Int2IntHashMap staticMap = TrieReadMergeResolver.buildColumnIndexRemap(
            request.staticColumnNames, request.staticColumnIndexes, currentMeta.regularAndStaticColumns().statics);
        Int2IntHashMap regularMap = TrieReadMergeResolver.buildColumnIndexRemap(
            request.regularColumnNames, request.regularColumnIndexes, currentMeta.regularAndStaticColumns().regulars);

        List<TrieDeletionCheckResponse.Result> results = new ArrayList<>();
        long gcBefore = cfs.gcBefore(request.nowInSec);
        boolean includeRepair = request.includeRepairData();

        try (OpOrder.Group ignored = cfs.readOrdering.start())
        {
            if (request.isSinglePartition())
            {
                DecoratedKey dk = currentMeta.partitioner.decorateKey(request.singlePartitionKey);
                List<PartitionCandidate> group = new ArrayList<>(request.candidates.size());
                for (int i = 0; i < request.candidates.size(); i++)
                {
                    TrieDeletionCheckRequest.Candidate c = request.candidates.get(i);
                    group.add(new PartitionCandidate(i, c.keyPath, c.entryKind, c.minTimestampOfInterest));
                }
                TrieDeletionCheckResponse.Status status = checkPartitionGroup(
                    cfs, currentMeta, dk, true, request.expectedViewGeneration, group, request.nowInSec, gcBefore, includeRepair, staticMap, regularMap, results);
                if (status != TrieDeletionCheckResponse.Status.OK)
                    return TrieDeletionCheckResponse.retry(status);
            }
            else
            {
                DecoratedKey activeKey = null;
                List<PartitionCandidate> group = new ArrayList<>();
                for (int i = 0; i < request.candidates.size(); i++)
                {
                    TrieDeletionCheckRequest.Candidate c = request.candidates.get(i);
                    TrieReadMergeResolver.SplitKey split = TrieReadMergeResolver.splitPartitionKey(currentMeta, c.keyPath);
                    if (activeKey != null && !activeKey.equals(split.key))
                    {
                        TrieDeletionCheckResponse.Status status = checkPartitionGroup(
                            cfs, currentMeta, activeKey, false, request.expectedViewGeneration, group, request.nowInSec, gcBefore, includeRepair, staticMap, regularMap, results);
                        if (status != TrieDeletionCheckResponse.Status.OK)
                            return TrieDeletionCheckResponse.retry(status);
                        group.clear();
                    }
                    activeKey = split.key;
                    group.add(new PartitionCandidate(i, split.suffix, c.entryKind, c.minTimestampOfInterest));
                }
                if (activeKey != null && !group.isEmpty())
                {
                    TrieDeletionCheckResponse.Status status = checkPartitionGroup(
                        cfs, currentMeta, activeKey, false, request.expectedViewGeneration, group, request.nowInSec, gcBefore, includeRepair, staticMap, regularMap, results);
                    if (status != TrieDeletionCheckResponse.Status.OK)
                        return TrieDeletionCheckResponse.retry(status);
                }
            }
        }

        // Post-read truncate and schema stability re-check.
        if (!TrieReadMergeResolver.tableSchemaVersion(cfs.metadata()).equals(request.expectedSchemaVersion))
            return TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY);
        if (request.expectedViewGeneration == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN
            || cfs.getTrieTruncateGeneration() != request.expectedTruncateGeneration)
        {
            return TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
        }

        return TrieDeletionCheckResponse.ok(results);
    }

    private static TrieDeletionCheckResponse.Status checkPartitionGroup(ColumnFamilyStore cfs,
                                                                        TableMetadata currentMeta,
                                                                        DecoratedKey dk,
                                                                        boolean isSinglePartition,
                                                                        long expectedViewToken,
                                                                        List<PartitionCandidate> candidates,
                                                                        long nowInSec,
                                                                        long gcBefore,
                                                                        boolean includeRepair,
                                                                        @Nullable Int2IntHashMap staticMap,
                                                                        @Nullable Int2IntHashMap regularMap,
                                                                        List<TrieDeletionCheckResponse.Result> results)
    {
        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.select(SSTableSet.LIVE, dk)))
        {
            try
            {
                return checkPartitionGroup(cfs, view, currentMeta, dk, isSinglePartition, expectedViewToken, candidates,
                                           nowInSec, gcBefore, includeRepair, staticMap, regularMap, results);
            }
            catch (Throwable t)
            {
                TrieSourceCollector.throwIfDamaged(dk, view, t);
                throw t;
            }
        }
    }

    private static TrieDeletionCheckResponse.Status checkPartitionGroup(ColumnFamilyStore cfs,
                                                                        ColumnFamilyStore.ViewFragment view,
                                                                        TableMetadata currentMeta,
                                                                        DecoratedKey dk,
                                                                        boolean isSinglePartition,
                                                                        long expectedViewToken,
                                                                        List<PartitionCandidate> candidates,
                                                                        long nowInSec,
                                                                        long gcBefore,
                                                                        boolean includeRepair,
                                                                        @Nullable Int2IntHashMap staticMap,
                                                                        @Nullable Int2IntHashMap regularMap,
                                                                        List<TrieDeletionCheckResponse.Result> results)
    {
        DecoratedKey tokenKey = isSinglePartition ? dk : null;
        long tokenBefore = TrieReadMergeResolver.computeViewToken(cfs, view, tokenKey);
        if (tokenBefore == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN || tokenBefore != expectedViewToken)
            return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;

        long purgeBefore = computePurgeBefore(cfs, gcBefore, view);
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> sources = collectSources(dk, view, currentMeta, candidates);
        if (sources.isEmpty())
        {
            long tokenAfter = TrieReadMergeResolver.computeViewToken(cfs, view, tokenKey);
            if (tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN || tokenAfter != expectedViewToken)
                return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
            return TrieDeletionCheckResponse.Status.OK;
        }

        List<RangeTrie<TrieTombstoneMarker>> delBranches = new ArrayList<>(sources.size());
        for (int i = 0; i < sources.size(); i++)
        {
            RangeTrie<TrieTombstoneMarker> branch = TrieReadMergeResolver.partitionDeletionBranch(sources.get(i));
            if (branch != null)
                delBranches.add(branch);
        }

        for (int i = 0; i < candidates.size(); i++)
        {
            PartitionCandidate cand = candidates.get(i);
            byte[] remappedPath = cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL
                                  ? TrieReadMergeResolver.remapCellPath(cand.relPath, currentMeta, staticMap, regularMap)
                                  : cand.relPath;
            if (remappedPath == null)
                return TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY;

            ByteComparable keyBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, remappedPath);

            // 1. Find winning live/tombstone/expired entry at remappedPath across all sources.
            CellData<?, ?> bestCell = null;
            LivenessInfo bestLiveness = null;
            for (int s = 0; s < sources.size(); s++)
            {
                Object obj = sources.get(s).get(keyBc);
                if (obj == null)
                    continue;
                if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL && obj instanceof CellData)
                {
                    CellData<?, ?> cell = (CellData<?, ?>) obj;
                    bestCell = bestCell == null ? cell : Cells.<CellData>reconcile(bestCell, cell);
                }
                else if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS && obj instanceof LivenessInfo)
                {
                    LivenessInfo info = (LivenessInfo) obj;
                    if (!info.isEmpty())
                        bestLiveness = bestLiveness == null ? info : LivenessInfo.merge(bestLiveness, info);
                }
            }

            // 2. Find winning covering deletion (or on-disk Kind.CELL point) across all deletion branches.
            TrieTombstoneMarker.Covering bestCovering = null;
            RangeTrie<TrieTombstoneMarker> bestCoveringBranch = null;
            for (int b = 0; b < delBranches.size(); b++)
            {
                RangeTrie<TrieTombstoneMarker> branch = delBranches.get(b);
                TrieTombstoneMarker state = branch.applicableRange(keyBc);
                TrieTombstoneMarker.Covering cov = state != null ? state.applicableToPointForward() : null;
                if (cov != null && (bestCovering == null || cov.supersedes(bestCovering)))
                {
                    bestCovering = cov;
                    bestCoveringBranch = branch;
                }
            }

            // 3. Apply covering deletion to live entry and detect concurrent live writes between Step 1 and Step 2.
            if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL && bestCell != null)
            {
                if (bestCovering != null && bestCovering.deletes(bestCell))
                    bestCell = null;
                else if (bestCell.isLive(nowInSec) && bestCell.timestamp() >= cand.minTimestampOfInterest)
                    return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
            }
            else if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS && bestLiveness != null)
            {
                if (bestCovering != null && bestCovering.deletes(bestLiveness))
                    bestLiveness = null;
                else if (bestLiveness.isLive(nowInSec) && bestLiveness.timestamp() >= cand.minTimestampOfInterest)
                    return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
            }

            // 4. Filter by purgeBefore and minTimestampOfInterest, then pick the winning sparse result.
            TrieTombstoneMarker.Covering reportableCov =
                (bestCovering != null
                 && bestCovering.localDeletionTime() >= purgeBefore
                 && bestCovering.markedForDeleteAt() >= cand.minTimestampOfInterest)
                ? bestCovering
                : null;

            TrieDeletionCheckResponse.Result liveOmittedResult = null;
            if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL && bestCell != null && !bestCell.isLive(nowInSec))
            {
                long ldt = bestCell.localDeletionTime();
                if (ldt >= purgeBefore && bestCell.timestamp() >= cand.minTimestampOfInterest)
                {
                    if (bestCell.isTombstone())
                    {
                        liveOmittedResult = new TrieDeletionCheckResponse.Result(
                            cand.candidateIndex,
                            TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE,
                            bestCell.timestamp(),
                            ldt,
                            CellData.NO_TTL,
                            null,
                            null,
                            null);
                    }
                    else
                    {
                        liveOmittedResult = new TrieDeletionCheckResponse.Result(
                            cand.candidateIndex,
                            TrieDeletionCheckResponse.KIND_EXPIRED_CELL,
                            bestCell.timestamp(),
                            ldt,
                            bestCell.ttl(),
                            includeRepair ? ByteBufferUtil.clone(bestCell.buffer()) : null,
                            null,
                            null);
                    }
                }
            }
            else if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS && bestLiveness != null && !bestLiveness.isLive(nowInSec))
            {
                long ldt = bestLiveness.localExpirationTime();
                if (ldt >= purgeBefore && bestLiveness.timestamp() >= cand.minTimestampOfInterest)
                {
                    liveOmittedResult = new TrieDeletionCheckResponse.Result(
                        cand.candidateIndex,
                        TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS,
                        bestLiveness.timestamp(),
                        ldt,
                        bestLiveness.ttl(),
                        null,
                        null,
                        null);
                }
            }

            if (reportableCov != null
                && (liveOmittedResult == null || reportableCov.markedForDeleteAt() >= liveOmittedResult.timestamp))
            {
                byte kind = mapCoveringKind(reportableCov.deletionKind());
                byte[] rangeStart = null;
                byte[] rangeEnd = null;
                if (includeRepair && kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION && bestCoveringBranch != null)
                {
                    byte[][] bounds = findRangeBounds(bestCoveringBranch, remappedPath, reportableCov);
                    rangeStart = bounds[0];
                    rangeEnd = bounds[1];
                }
                results.add(new TrieDeletionCheckResponse.Result(
                    cand.candidateIndex,
                    kind,
                    reportableCov.markedForDeleteAt(),
                    reportableCov.localDeletionTime(),
                    CellData.NO_TTL,
                    null,
                    rangeStart,
                    rangeEnd));
            }
            else if (liveOmittedResult != null)
            {
                results.add(liveOmittedResult);
            }
        }
        // Post-probe view-and-write stability check inside the same view snapshot.
        long tokenAfter = TrieReadMergeResolver.computeViewToken(cfs, view, tokenKey);
        if (tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN || tokenAfter != expectedViewToken)
            return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
        return TrieDeletionCheckResponse.Status.OK;
    }

    private static byte mapCoveringKind(TrieTombstoneMarker.Kind kind)
    {
        switch (kind)
        {
            case PARTITION:
                return TrieDeletionCheckResponse.KIND_PARTITION_DELETION;
            case RANGE:
                return TrieDeletionCheckResponse.KIND_RANGE_DELETION;
            case ROW:
                return TrieDeletionCheckResponse.KIND_ROW_DELETION;
            case COLUMN:
                return TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION;
            case CELL:
                return TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE;
            default:
                throw new AssertionError("Unsupported covering deletion kind: " + kind);
        }
    }

    /// Finds the enclosing `(startBound, endBound)` for a `Kind.RANGE` covering deletion around `keyBytes` without
    /// scanning the full deletion branch. Returns `{null, null}` if either true clustering-level boundary cannot be
    /// unambiguously resolved within the step bound so the caller safely falls back to point row-deletion repair.
    static byte[][] findRangeBounds(RangeTrie<TrieTombstoneMarker> branch,
                                    byte[] keyBytes,
                                    TrieTombstoneMarker.Covering target)
    {
        ByteComparable keyBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, keyBytes);
        byte[] startBound = null;
        byte[] endBound = null;

        // Walk backward from keyBytes to find the opening true range boundary where leftDeletion != target.
        RangeTrie<TrieTombstoneMarker> before = branch.subtrie(null, keyBc);
        try (RangeCursor<TrieTombstoneMarker> rev = before.cursor(Direction.REVERSE))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = rev.getPositionAndAssertFresh();
            int steps = 0;
            while (steps++ < MAX_RANGE_BOUND_STEPS)
            {
                TrieTombstoneMarker m = BasicCursor.content(rev, pos);
                if (m != null && TrieReadMergeResolver.isTrueRangeBoundary(m, path.keyPos))
                {
                    if (!Objects.equals(m.leftDeletion(), target) && Objects.equals(m.rightDeletion(), target))
                    {
                        startBound = Arrays.copyOf(path.keyBytes, path.keyPos);
                        break;
                    }
                }
                long next = rev.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }

        if (startBound == null)
            return new byte[][]{ null, null };

        // Walk forward from keyBytes to find the closing true range boundary where rightDeletion != target.
        RangeTrie<TrieTombstoneMarker> after = branch.subtrie(keyBc, null);
        try (RangeCursor<TrieTombstoneMarker> fwd = after.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = fwd.getPositionAndAssertFresh();
            int steps = 0;
            while (steps++ < MAX_RANGE_BOUND_STEPS)
            {
                TrieTombstoneMarker m = BasicCursor.content(fwd, pos);
                if (m != null && TrieReadMergeResolver.isTrueRangeBoundary(m, path.keyPos))
                {
                    if (Objects.equals(m.leftDeletion(), target) && !Objects.equals(m.rightDeletion(), target))
                    {
                        endBound = Arrays.copyOf(path.keyBytes, path.keyPos);
                        break;
                    }
                }
                long next = fwd.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }

        if (endBound == null)
            return new byte[][]{ null, null };
        return new byte[][]{ startBound, endBound };
    }

    private static long computePurgeBefore(ColumnFamilyStore cfs, long gcBefore, ColumnFamilyStore.ViewFragment view)
    {
        if (!cfs.onlyPurgeRepairedTombstones())
            return gcBefore;
        long oldest = Long.MAX_VALUE;
        for (Memtable m : view.memtables)
            oldest = Math.min(oldest, m.getMinLocalDeletionTime());
        for (SSTableReader s : view.sstables)
        {
            if (!s.isRepaired())
                oldest = Math.min(oldest, s.getMinLocalDeletionTime());
        }
        return Math.min(gcBefore, oldest);
    }

    private static List<DeletionAwareTrie<Object, TrieTombstoneMarker>> collectSources(DecoratedKey dk,
                                                                                       ColumnFamilyStore.ViewFragment view,
                                                                                       TableMetadata currentMeta,
                                                                                       List<PartitionCandidate> candidates)
    {
        List<DeletionAwareTrie<Object, TrieTombstoneMarker>> sources = new ArrayList<>();
        ColumnFilter allCols = ColumnFilter.all(currentMeta);
        Slices legacySlices = null;

        for (Memtable memtable : view.memtables)
        {
            if (memtable instanceof TrieMemtable)
            {
                TrieMemtable tm = (TrieMemtable) memtable;
                DeletionAwareTrie<Object, TrieTombstoneMarker> raw = tm.partitionTrie(dk);
                if (raw == null)
                    continue;
                sources.add(tm.remapping(currentMeta).apply(raw));
            }
            else
            {
                if (legacySlices == null)
                    legacySlices = buildCandidateSlices(currentMeta, candidates);
                UnfilteredRowIterator it = memtable.rowIterator(dk, legacySlices, allCols, false, SSTableReadsListener.NOOP_LISTENER);
                LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(it, currentMeta);
                if (conv != null)
                    sources.add(conv.trie);
            }
        }

        for (SSTableReader sstable : view.sstables)
        {
            if (sstable instanceof TrieTableReader)
            {
                TrieTableReader ttr = (TrieTableReader) sstable;
                if (!ttr.mayContain(dk))
                    continue;
                DeletionAwareTrie<Object, TrieTombstoneMarker> norm = ttr.normalizedPartitionTrie(dk, currentMeta);
                if (norm != null)
                    sources.add(norm);
            }
            else
            {
                if (legacySlices == null)
                    legacySlices = buildCandidateSlices(currentMeta, candidates);
                UnfilteredRowIterator it = sstable.rowIterator(dk, legacySlices, allCols, false, SSTableReadsListener.NOOP_LISTENER);
                LegacySourceToTrieAdapter.ConvertedPartition conv = LegacySourceToTrieAdapter.convertSinglePartition(it, currentMeta);
                if (conv != null)
                    sources.add(conv.trie);
            }
        }

        return sources;
    }

    private static Slices buildCandidateSlices(TableMetadata metadata, List<PartitionCandidate> candidates)
    {
        if (metadata.clusteringColumns().isEmpty())
            return Slices.ALL;
        TreeSet<Clustering<?>> unique = new TreeSet<>(metadata.comparator);
        for (int i = 0; i < candidates.size(); i++)
        {
            byte[] rel = candidates.get(i).relPath;
            if (TrieBackedPartition.isStaticClusteringPath(rel, 0, rel.length))
                continue;
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(rel, rel.length, metadata);
            if (rowEnd <= 0)
                return Slices.ALL;
            Clustering<?> ck = metadata.comparator.clusteringFromByteComparable(
                ByteBufferAccessor.instance,
                v -> ByteSource.preencoded(rel, 0, rowEnd),
                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            unique.add(ck);
        }
        if (unique.isEmpty())
            return Slices.NONE;
        Slices.Builder sb = new Slices.Builder(metadata.comparator, unique.size());
        for (Clustering<?> ck : unique)
            sb.add(Slice.make(ck, ck));
        return sb.build();
    }

    private static final class PartitionCandidate
    {
        final int candidateIndex;
        final byte[] relPath;
        final byte entryKind;
        final long minTimestampOfInterest;

        PartitionCandidate(int candidateIndex, byte[] relPath, byte entryKind, long minTimestampOfInterest)
        {
            this.candidateIndex = candidateIndex;
            this.relPath = relPath;
            this.entryKind = entryKind;
            this.minTimestampOfInterest = minTimestampOfInterest;
        }
    }
}
