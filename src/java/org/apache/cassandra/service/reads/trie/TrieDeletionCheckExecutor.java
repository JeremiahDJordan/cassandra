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
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadExecutionController;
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
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Throwables;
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
    private static final Comparator<PartitionCandidate> BY_PATH = (a, b) -> Arrays.compareUnsigned(a.path, b.path);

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

        Int2IntHashMap staticMap = request.isSchemaMatched() ? null : TrieReadMergeResolver.buildColumnIndexRemap(
            request.staticColumnNames, request.staticColumnIndexes, currentMeta.regularAndStaticColumns().statics);
        Int2IntHashMap regularMap = request.isSchemaMatched() ? null : TrieReadMergeResolver.buildColumnIndexRemap(
            request.regularColumnNames, request.regularColumnIndexes, currentMeta.regularAndStaticColumns().regulars);

        List<TrieDeletionCheckResponse.Result> results = new ArrayList<>();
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
                    cfs, currentMeta, dk, true, request.expectedViewGeneration, group, request.nowInSec, includeRepair, staticMap, regularMap, results);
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
                            cfs, currentMeta, activeKey, false, request.expectedViewGeneration, group, request.nowInSec, includeRepair, staticMap, regularMap, results);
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
                        cfs, currentMeta, activeKey, false, request.expectedViewGeneration, group, request.nowInSec, includeRepair, staticMap, regularMap, results);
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
                                           nowInSec, includeRepair, staticMap, regularMap, results);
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
                                                                        boolean includeRepair,
                                                                        @Nullable Int2IntHashMap staticMap,
                                                                        @Nullable Int2IntHashMap regularMap,
                                                                        List<TrieDeletionCheckResponse.Result> results)
    {
        DecoratedKey tokenKey = isSinglePartition ? dk : null;
        long tokenBefore = TrieReadMergeResolver.computeViewToken(cfs, view, tokenKey);
        if (tokenBefore == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN || tokenBefore != expectedViewToken)
            return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;

        boolean hasUnknownColumn = false;
        for (int i = 0; i < candidates.size(); i++)
        {
            PartitionCandidate cand = candidates.get(i);
            if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL)
                cand.path = TrieReadMergeResolver.remapCellPath(cand.path, currentMeta, staticMap, regularMap);
            hasUnknownColumn |= cand.path == null;
        }
        // They are in this order already, unless the columns have others here.
        if (!hasUnknownColumn)
            candidates.sort(BY_PATH);

        long purgeBefore = ReadExecutionController.purgeBefore(cfs, view, nowInSec);
        Slices slices = hasUnknownColumn || hasOnlyTries(view) ? Slices.ALL : buildCandidateSlices(currentMeta, candidates);
        List<TrieSourceCollector.PartitionSource> sources = TrieSourceCollector.collectPartitionSources(
            dk, slices, ColumnFilter.all(currentMeta), null, null, view, currentMeta, true, false);
        List<Lookup> lookups = new ArrayList<>(sources.size());
        try (PartitionDeletions.Walk deletions = PartitionDeletions.walk(TrieLocalReadExecutor.openDeletions(sources, null)))
        {
            if (hasUnknownColumn && !sources.isEmpty())
                return TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY;
            for (int i = 0; i < sources.size(); i++)
                lookups.add(new Lookup(sources.get(i)));
            if (!sources.isEmpty() && !checkCandidates(sources, lookups, deletions, candidates, nowInSec, purgeBefore, includeRepair, results))
                return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
        }
        finally
        {
            Throwable failure = Throwables.close(null, lookups);
            failure = Throwables.perform(failure, () -> TrieSourceCollector.closeSources(sources));
            Throwables.maybeFail(failure);
        }
        // Post-probe view-and-write stability check inside the same view snapshot.
        long tokenAfter = TrieReadMergeResolver.computeViewToken(cfs, view, tokenKey);
        if (tokenAfter == TrieReadMergeResolver.UNSTABLE_VIEW_TOKEN || tokenAfter != expectedViewToken)
            return TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY;
        return TrieDeletionCheckResponse.Status.OK;
    }

    /// Adds what is deleted of the candidates, which are in the order of their paths. Returns false if one of them has something
    /// live, which was written since the response that the check is for.
    private static boolean checkCandidates(List<TrieSourceCollector.PartitionSource> sources,
                                           List<Lookup> lookups,
                                           PartitionDeletions.Walk deletions,
                                           List<PartitionCandidate> candidates,
                                           long nowInSec,
                                           long purgeBefore,
                                           boolean includeRepair,
                                           List<TrieDeletionCheckResponse.Result> results)
    {
        byte[] lastPath = null;
        for (int i = 0; i < candidates.size(); i++)
        {
            PartitionCandidate cand = candidates.get(i);
            byte[] path = cand.path;

            // 1. Find winning live/tombstone/expired entry at the path across all sources.
            CellData<?, ?> bestCell = null;
            LivenessInfo bestLiveness = null;
            for (int s = 0; s < lookups.size(); s++)
            {
                Object obj = lookups.get(s).contentAt(path);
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
            int commonLength = lastPath == null ? 0 : Arrays.mismatch(lastPath, path);
            TrieTombstoneMarker state = deletions.stateAt(path, path.length, commonLength < 0 ? path.length : commonLength);
            TrieTombstoneMarker.Covering bestCovering = state != null ? state.applicableToPointForward() : null;
            lastPath = path;

            // 3. Apply covering deletion to live entry and detect concurrent live writes between Step 1 and Step 2.
            if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_CELL && bestCell != null)
            {
                if (bestCovering != null && bestCovering.deletes(bestCell))
                    bestCell = null;
                else if (bestCell.isLive(nowInSec) && bestCell.timestamp() >= cand.minTimestampOfInterest)
                    return false;
            }
            else if (cand.entryKind == TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS && bestLiveness != null)
            {
                if (bestCovering != null && bestCovering.deletes(bestLiveness))
                    bestLiveness = null;
                else if (bestLiveness.isLive(nowInSec) && bestLiveness.timestamp() >= cand.minTimestampOfInterest)
                    return false;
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
                if (includeRepair && kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION)
                {
                    byte[][] bounds = findRangeBounds(sources, path, reportableCov);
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
        return true;
    }

    /// Finds the bounds of `target` around `path` in the source that has it.
    private static byte[][] findRangeBounds(List<TrieSourceCollector.PartitionSource> sources, byte[] path, TrieTombstoneMarker.Covering target)
    {
        ByteComparable key = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, path);
        for (int i = 0; i < sources.size(); i++)
        {
            if (!sources.get(i).mayHaveDeletionBranch())
                continue;
            RangeTrie<TrieTombstoneMarker> branch = sources.get(i).trie.deletionBranchAtRoot();
            TrieTombstoneMarker state = branch.applicableRange(key);
            if (state != null && target.equals(state.applicableToPointForward()))
                return findRangeBounds(branch, path, target);
        }
        return new byte[][]{ null, null };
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

    private static boolean hasOnlyTries(ColumnFamilyStore.ViewFragment view)
    {
        for (Memtable memtable : view.memtables)
        {
            if (!(memtable instanceof TrieMemtable))
                return false;
        }
        for (SSTableReader sstable : view.sstables)
        {
            if (!(sstable instanceof TrieTableReader))
                return false;
        }
        return true;
    }

    /// Looks up the content of a source at ascending paths in one walk.
    private static final class Lookup implements AutoCloseable
    {
        private final Cursor<Object> cursor;
        private final TriePathReconstructor path = new TriePathReconstructor();
        private boolean isExhausted;

        Lookup(TrieSourceCollector.PartitionSource source)
        {
            Cursor<Object> claimed = source.claimForwardCursor();
            this.cursor = claimed != null ? claimed : source.trie.cursor(Direction.FORWARD);
        }

        /// The content at a path that is not before that of the last call, valid until the next call, or null if there is none.
        @Nullable
        Object contentAt(byte[] target)
        {
            int common = Arrays.mismatch(path.keyBytes, 0, path.keyPos, target, 0, target.length);
            // The cursor went past the end of a path that the source doesn't have to a later one.
            if (isExhausted || common == target.length || (common >= 0 && common < path.keyPos && Byte.compareUnsigned(path.keyBytes[common], target[common]) > 0))
                return null;
            for (int depth = common < 0 ? target.length : common; depth < target.length; depth++)
            {
                long wanted = Cursor.encode(depth + 1, target[depth] & 0xFF, Direction.FORWARD);
                long found = cursor.skipTo(wanted);
                isExhausted = Cursor.isExhausted(found);
                if (isExhausted)
                    return null;
                path.resetPathLength(Cursor.depth(found) - 1);
                path.addPathByte(Cursor.incomingTransition(found));
                if (Cursor.compare(found, wanted) != 0)
                    return null;
            }
            return cursor.content();
        }

        @Override
        public void close()
        {
            cursor.close();
        }
    }

    private static Slices buildCandidateSlices(TableMetadata metadata, List<PartitionCandidate> candidates)
    {
        if (metadata.clusteringColumns().isEmpty())
            return Slices.ALL;
        TreeSet<Clustering<?>> unique = new TreeSet<>(metadata.comparator);
        for (int i = 0; i < candidates.size(); i++)
        {
            byte[] rel = candidates.get(i).path;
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
        /// The path in the partition, with the index of its column in the schema of this node once that is known.
        byte[] path;
        final byte entryKind;
        final long minTimestampOfInterest;

        PartitionCandidate(int candidateIndex, byte[] path, byte entryKind, long minTimestampOfInterest)
        {
            this.candidateIndex = candidateIndex;
            this.path = path;
            this.entryKind = entryKind;
            this.minTimestampOfInterest = minTimestampOfInterest;
        }
    }
}
