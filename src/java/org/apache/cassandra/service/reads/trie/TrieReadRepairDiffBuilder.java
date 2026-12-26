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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieDataResolver.CellMerge;
import org.apache.cassandra.service.reads.trie.TrieDataResolver.DeletionRecord;
import org.apache.cassandra.service.reads.trie.TrieDataResolver.ReplicaChunk;
import org.apache.cassandra.service.reads.trie.TrieDataResolver.ReplicaState;
import org.apache.cassandra.service.reads.trie.TrieDataResolver.RowMerge;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

import static org.apache.cassandra.service.reads.trie.TrieDataResolver.EMPTY_BYTES;
import static org.apache.cassandra.service.reads.trie.TrieDataResolver.compareUnsigned;

/// Collects the blocking read repairs of a resolved trie read within its safe window: the winning row markers and
/// cells for the replicas that returned other or no values, the deletions that shadow what a replica returned, and the
/// deletions of exact summaries for the replicas whose own exact summaries don't cover them.
final class TrieReadRepairDiffBuilder
{
    private final ReadCommand command;
    private final TableMetadata metadata;
    private final TrieDataResolver.CoordinatorColumns columns;
    private final List<ReplicaState> replicaStates;
    private final TrieDataResolver.SafeWindow window;
    private final boolean singlePartition;
    private final TrieBlockingReadRepair repair;

    TrieReadRepairDiffBuilder(ReadCommand command,
                              TableMetadata metadata,
                              Dispatcher.RequestTime requestTime,
                              TrieDataResolver.CoordinatorColumns columns,
                              List<ReplicaState> replicaStates,
                              TrieDataResolver.SafeWindow window,
                              boolean singlePartition)
    {
        this.command = command;
        this.metadata = metadata;
        this.columns = columns;
        this.replicaStates = replicaStates;
        this.window = window;
        this.singlePartition = singlePartition;
        Set<InetAddressAndPort> sources = new HashSet<>();
        for (ReplicaState state : replicaStates)
            sources.add(state.replica.endpoint());
        this.repair = new TrieBlockingReadRepair(command, requestTime, sources);
    }

    /// Adds the exact deletion repairs and returns the repair.
    TrieBlockingReadRepair build()
    {
        for (int srcIdx = 0; srcIdx < replicaStates.size(); srcIdx++)
        {
            List<ReplicaChunk> chunks = replicaStates.get(srcIdx).chunks;
            for (int c = 0; c < chunks.size(); c++)
            {
                ReplicaChunk chunk = chunks.get(c);
                if (!chunk.isExact())
                    continue;
                if (chunk.exactDelTrie != null)
                    repairExactDeletionTrieMarkers(srcIdx, chunk);
                for (int i = 0; i < chunk.exactOmitted.size(); i++)
                    repairExactOmittedEntry(srcIdx, chunk, chunk.exactOmitted.get(i));
            }
        }
        return repair;
    }

    /// Adds the repairs of a merged row within the safe window.
    void collectRowRepairs(DecoratedKey dk, RowMerge rm)
    {
        if (rm.isLivenessDeleted())
        {
            for (int r = 0; r < replicaStates.size(); r++)
            {
                if (rm.livenessReturnedBy(r) != null)
                    applyDeletionToBuilderClipped(repair.builderFor(replicaStates.get(r).replica, dk), dk, rm.clusteringPath, null, null, rm.maxLivenessDel);
            }
        }
        else if (!rm.winningLiveness.isEmpty())
        {
            for (int r = 0; r < replicaStates.size(); r++)
            {
                LivenessInfo rInfo = rm.livenessReturnedBy(r);
                if (rInfo == null || !rInfo.equals(rm.winningLiveness))
                    repair.builderFor(replicaStates.get(r).replica, dk).addLivenessInfo(rm.clusteringPath, rm.winningLiveness);
            }
        }

        // Covering deletions are always repaired, live values only for queried cells.
        for (int i = 0; i < rm.cells.size(); i++)
        {
            CellMerge cm = rm.cells.get(i);
            byte[] fullCellPath = null;
            byte[] fullComplexColPath = null;
            if (cm.isDeleted())
            {
                if (!cm.queried
                    && (cm.maxDeletion.kind == TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE
                        || cm.maxDeletion.kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                        || cm.maxDeletion.kind == TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION))
                {
                    continue;
                }
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    if (cm.returnedBy(r) != null)
                    {
                        if (fullCellPath == null)
                        {
                            fullCellPath = cellPath(rm, cm);
                            fullComplexColPath = complexColumnPath(rm, cm);
                        }
                        applyDeletionToBuilderClipped(repair.builderFor(replicaStates.get(r).replica, dk),
                                                      dk, rm.clusteringPath, fullCellPath, fullComplexColPath, cm.maxDeletion);
                    }
                }
            }
            else if (cm.queried)
            {
                CellData<?, ?> winner = cm.winningCell;
                CellData<?, ?> copy = null;
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    CellData<?, ?> rCell = cm.returnedBy(r);
                    if (rCell == winner)
                        continue;
                    if (rCell == null
                        || rCell.timestamp() != winner.timestamp()
                        || rCell.ttl() != winner.ttl()
                        || rCell.localDeletionTime() != winner.localDeletionTime()
                        || !rCell.buffer().equals(winner.buffer()))
                    {
                        // The merged cell's value is a slice of a response buffer, released before the repair is sent.
                        if (copy == null)
                        {
                            copy = new BufferCellData(ByteBufferUtil.clone(winner.buffer()), winner.timestamp(), winner.localDeletionTime(), winner.ttl(), winner.isCounterCell());
                            fullCellPath = cellPath(rm, cm);
                            fullComplexColPath = complexColumnPath(rm, cm);
                        }
                        repair.builderFor(replicaStates.get(r).replica, dk)
                              .addCellData(rm.clusteringPath, fullCellPath, fullComplexColPath, copy);
                    }
                }
            }
        }
    }

    private static byte[] cellPath(RowMerge row, CellMerge cell)
    {
        return TrieReadMergeResolver.concat(row.clusteringPath, cell.relCellPath);
    }

    @Nullable
    private static byte[] complexColumnPath(RowMerge row, CellMerge cell)
    {
        return cell.complexColPath != null ? TrieReadMergeResolver.concat(row.clusteringPath, cell.complexColPath) : null;
    }

    private void repairExactDeletionTrieMarkers(int srcIdx, ReplicaChunk chunk)
    {
        DecoratedKey singleDk = chunk.singleKey;

        TrieTombstoneMarker.Covering activeRange = null;
        DecoratedKey activeRangeDk = null;
        byte[] activeRangeStartRel = null;

        try (RangeCursor<TrieTombstoneMarker> cursor = chunk.exactDelTrie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                TrieTombstoneMarker marker = BasicCursor.content(cursor, pos);
                if (marker != null)
                {
                    boolean isReturn = Cursor.isOnReturnPath(pos);
                    byte[] rawKey = Arrays.copyOf(path.keyBytes, path.keyPos);
                    DecoratedKey dk;
                    byte[] relPath;
                    if (singleDk != null)
                    {
                        dk = singleDk;
                        relPath = rawKey;
                    }
                    else if (rawKey.length == 0)
                    {
                        dk = null;
                        relPath = EMPTY_BYTES;
                    }
                    else
                    {
                        TrieReadMergeResolver.SplitKey split = TrieReadMergeResolver.splitPartitionKey(metadata, rawKey);
                        dk = split.key;
                        relPath = split.suffix;
                    }

                    if (dk != null)
                    {
                        TrieTombstoneMarker.Covering pt = marker.pointDeletion();
                        if (pt != null && !isReturn && pt.deletionKind() == TrieTombstoneMarker.Kind.CELL)
                        {
                            byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, chunk.staticMap, chunk.regularMap);
                            if (normRel != null)
                            {
                                int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
                                if (rowEnd > 0 && rowEnd < normRel.length && isCellPathQueried(normRel, rowEnd))
                                {
                                    byte[] ckPath = Arrays.copyOf(normRel, rowEnd);
                                    if (window.contains(dk, ckPath))
                                    {
                                        DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE,
                                                                                pt.markedForDeleteAt(), pt.localDeletionTime(),
                                                                                CellData.NO_TTL, null, null, null);
                                        propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, normRel, complexPrefixForCell(normRel, rowEnd), del);
                                    }
                                }
                            }
                        }

                        TrieTombstoneMarker.Covering right = marker.rightDeletion();
                        TrieTombstoneMarker.Covering left = marker.leftDeletion();

                        if (!isReturn && right != null && pt == null)
                        {
                            TrieTombstoneMarker.Kind rk = right.deletionKind();
                            if (rk == TrieTombstoneMarker.Kind.PARTITION && relPath.length == 0)
                            {
                                if (window.global == null || dk.compareTo(window.global.pk) <= 0)
                                {
                                    DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_PARTITION_DELETION,
                                                                            right.markedForDeleteAt(), right.localDeletionTime(),
                                                                            CellData.NO_TTL, null, null, null);
                                    propagateExactDeletionToMissingReplicas(srcIdx, dk, EMPTY_BYTES, null, null, del);
                                }
                            }
                            else if (rk == TrieTombstoneMarker.Kind.ROW
                                     && !Objects.equals(left, right)
                                     && !marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                            {
                                if (window.contains(dk, relPath))
                                {
                                    DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_ROW_DELETION,
                                                                            right.markedForDeleteAt(), right.localDeletionTime(),
                                                                            CellData.NO_TTL, null, null, null);
                                    propagateExactDeletionToMissingReplicas(srcIdx, dk, relPath, null, null, del);
                                }
                            }
                            else if (rk == TrieTombstoneMarker.Kind.COLUMN && !Objects.equals(left, right))
                            {
                                byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, chunk.staticMap, chunk.regularMap);
                                if (normRel != null)
                                {
                                    int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
                                    if (rowEnd > 0 && rowEnd < normRel.length && isColumnPathQueried(normRel, rowEnd))
                                    {
                                        byte[] ckPath = Arrays.copyOf(normRel, rowEnd);
                                        if (window.contains(dk, ckPath))
                                        {
                                            DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION,
                                                                                    right.markedForDeleteAt(), right.localDeletionTime(),
                                                                                    CellData.NO_TTL, null, null, null);
                                            propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, null, normRel, del);
                                        }
                                    }
                                }
                            }
                        }

                        if (TrieReadMergeResolver.isTrueRangeBoundary(marker, relPath.length))
                        {
                            TrieTombstoneMarker.Covering rangeAfter = (right != null && right.deletionKind() == TrieTombstoneMarker.Kind.RANGE) ? right : null;
                            if (activeRange != null && (!dk.equals(activeRangeDk) || !Objects.equals(activeRange, rangeAfter)))
                            {
                                if (activeRangeDk != null && activeRangeStartRel != null && dk.equals(activeRangeDk))
                                {
                                    List<byte[][]> clipped = clipRangeToSafeWindow(activeRangeDk, activeRangeStartRel, relPath);
                                    for (int ci = 0; ci < clipped.size(); ci++)
                                    {
                                        byte[][] bounds = clipped.get(ci);
                                        DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_RANGE_DELETION,
                                                                                activeRange.markedForDeleteAt(), activeRange.localDeletionTime(),
                                                                                CellData.NO_TTL, null, bounds[0], bounds[1]);
                                        propagateExactDeletionToMissingReplicas(srcIdx, activeRangeDk, bounds[0], null, null, del);
                                    }
                                }
                                activeRange = null;
                                activeRangeDk = null;
                                activeRangeStartRel = null;
                            }
                            if (rangeAfter != null && activeRange == null)
                            {
                                activeRange = rangeAfter;
                                activeRangeDk = dk;
                                activeRangeStartRel = relPath;
                            }
                        }
                    }
                }

                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }
    }

    private void repairExactOmittedEntry(int srcIdx, ReplicaChunk chunk, TrieReadResponse.OmittedLiveEntry e)
    {
        DecoratedKey dk;
        byte[] relPath;
        if (chunk.singleKey != null)
        {
            dk = chunk.singleKey;
            relPath = e.keyPath;
        }
        else
        {
            TrieReadMergeResolver.SplitKey split = TrieReadMergeResolver.splitPartitionKey(metadata, e.keyPath);
            dk = split.key;
            relPath = split.suffix;
        }

        if (e.kind == TrieReadResponse.OMITTED_EXPIRED_LIVENESS)
        {
            if (!window.contains(dk, relPath))
                return;
            DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS,
                                                    e.timestamp, e.localDeletionTime, e.ttl, null, null, null);
            propagateExactDeletionToMissingReplicas(srcIdx, dk, relPath, null, null, del);
            return;
        }

        byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, chunk.staticMap, chunk.regularMap);
        if (normRel == null)
            return;
        int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
        if (rowEnd <= 0 || rowEnd >= normRel.length || !isCellPathQueried(normRel, rowEnd))
            return;
        byte[] ckPath = Arrays.copyOf(normRel, rowEnd);
        if (!window.contains(dk, ckPath))
            return;
        byte kind = e.kind == TrieReadResponse.OMITTED_EXPIRED_CELL
                    ? TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                    : TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE;
        DeletionRecord del = new DeletionRecord(kind, e.timestamp, e.localDeletionTime, e.ttl, e.valueBytes, null, null);
        propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, normRel, complexPrefixForCell(normRel, rowEnd), del);
    }

    @Nullable
    private ColumnMetadata columnOf(byte[] normRel, int rowEnd, int[] colEnd)
    {
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
        int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(normRel, rowEnd, normRel.length, colEnd);
        ColumnMetadata[] cols = columns.byIdx(isStatic);
        return colIdx >= 0 && colIdx < cols.length ? cols[colIdx] : null;
    }

    private boolean isColumnPathQueried(byte[] normRel, int rowEnd)
    {
        ColumnMetadata col = columnOf(normRel, rowEnd, new int[1]);
        return col != null && command.columnFilter().fetchedColumnIsQueried(col);
    }

    private boolean isCellPathQueried(byte[] normRel, int rowEnd)
    {
        int[] colEnd = new int[1];
        ColumnMetadata col = columnOf(normRel, rowEnd, colEnd);
        if (col == null || !command.columnFilter().fetchedColumnIsQueried(col))
            return false;
        if (col.isComplex() && colEnd[0] < normRel.length)
        {
            CellPath cellPath = TrieBackedRow.cellPath(
                col,
                ByteSource.peekable(ByteSource.preencoded(normRel, colEnd[0], normRel.length - colEnd[0])));
            return command.columnFilter().fetchedCellIsQueried(col, cellPath);
        }
        return true;
    }

    @Nullable
    private byte[] complexPrefixForCell(byte[] normRel, int rowEnd)
    {
        int[] colEnd = new int[1];
        ColumnMetadata col = columnOf(normRel, rowEnd, colEnd);
        return col != null && col.isComplex() ? Arrays.copyOf(normRel, colEnd[0]) : null;
    }

    private void propagateExactDeletionToMissingReplicas(int srcIdx,
                                                         DecoratedKey dk,
                                                         byte[] clusteringPath,
                                                         @Nullable byte[] fullCellPath,
                                                         @Nullable byte[] fullComplexColPath,
                                                         DeletionRecord del)
    {
        byte[] pkOss50 = singlePartition ? EMPTY_BYTES : TrieReadMergeResolver.toOss50Bytes(dk);
        byte[] probeRel = fullCellPath != null
                          ? fullCellPath
                          : (fullComplexColPath != null ? fullComplexColPath : clusteringPath);

        for (int dstIdx = 0; dstIdx < replicaStates.size(); dstIdx++)
        {
            if (dstIdx == srcIdx)
                continue;
            ReplicaState dst = replicaStates.get(dstIdx);
            if (!dst.hasOnlyExactSummaries())
                continue;
            if (replicaExactAlreadyCovers(dst, dk, pkOss50, probeRel, del))
                continue;
            applyDeletionToBuilder(repair.builderFor(dst.replica, dk), clusteringPath, fullCellPath, fullComplexColPath, del);
        }
    }

    private boolean replicaExactAlreadyCovers(ReplicaState dst, DecoratedKey dk, byte[] pkOss50, byte[] probeRel, DeletionRecord del)
    {
        for (int c = 0; c < dst.chunks.size(); c++)
        {
            ReplicaChunk chunk = dst.chunks.get(c);
            if (!chunk.covers(dk))
                continue;

            if (del.kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION
                && del.rangeStartBound != null && del.rangeEndBound != null)
            {
                if (chunk.exactDelTrie != null
                    && exactRangeFullyCovers(chunk.exactDelTrie, chunk.pkPrefix(pkOss50), del.rangeStartBound, del.rangeEndBound, del.timestamp))
                {
                    return true;
                }
                continue;
            }

            byte[] remappedRel = probeRel;
            if (del.kind == TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION
                || del.kind == TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE
                || del.kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL)
            {
                remappedRel = remapCoordPathToReplica(chunk, probeRel);
                if (remappedRel == null)
                    continue;
            }

            byte[] probeKey = chunk.isSinglePartition()
                              ? remappedRel
                              : (remappedRel.length == 0 ? pkOss50 : TrieReadMergeResolver.concat(pkOss50, remappedRel));

            if (chunk.exactDelTrie != null)
            {
                TrieTombstoneMarker state = chunk.exactDelTrie.applicableRange(
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, probeKey));
                TrieTombstoneMarker.Covering cov = state != null ? state.applicableToPointForward() : null;
                if (cov != null && cov.markedForDeleteAt() >= del.timestamp)
                    return true;
            }

            if ((del.kind == TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE
                 || del.kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                 || del.kind == TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS)
                && chunk.hasOmittedEntryAtLeast(probeKey, del.timestamp))
            {
                return true;
            }
        }
        return false;
    }

    private static boolean exactRangeFullyCovers(RangeTrie<TrieTombstoneMarker> exactDelTrie,
                                                 byte[] pkPrefix,
                                                 byte[] startRel,
                                                 byte[] endRel,
                                                 long minTimestamp)
    {
        byte[] startFull = pkPrefix.length == 0 ? startRel : TrieReadMergeResolver.concat(pkPrefix, startRel);
        byte[] endFull = pkPrefix.length == 0 ? endRel : TrieReadMergeResolver.concat(pkPrefix, endRel);
        ByteComparable startBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, startFull);
        ByteComparable endBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, endFull);

        TrieTombstoneMarker startState = exactDelTrie.applicableRange(startBc);
        TrieTombstoneMarker.Covering startCov = startState != null ? startState.applicableToPointForward() : null;
        if (startCov == null || startCov.markedForDeleteAt() < minTimestamp)
            return false;

        RangeTrie<TrieTombstoneMarker> sub = exactDelTrie.subtrie(startBc, endBc);
        try (RangeCursor<TrieTombstoneMarker> cursor = sub.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            while (true)
            {
                TrieTombstoneMarker m = BasicCursor.content(cursor, pos);
                if (m != null)
                {
                    byte[] cur = Arrays.copyOf(path.keyBytes, path.keyPos);
                    if (compareUnsigned(cur, endFull) < 0)
                    {
                        TrieTombstoneMarker.Covering right = m.rightDeletion();
                        if (right == null || right.markedForDeleteAt() < minTimestamp)
                            return false;
                    }
                }
                long next = cursor.advanceMultiple(path);
                if (Cursor.isExhausted(next))
                    break;
                TrieReadMergeResolver.advancePath(path, pos, next);
                pos = next;
            }
        }
        return true;
    }

    @Nullable
    private byte[] remapCoordPathToReplica(ReplicaChunk chunk, byte[] coordRelPath)
    {
        boolean isStatic = TrieBackedPartition.isStaticClusteringPath(coordRelPath, 0, coordRelPath.length);
        Int2IntHashMap map = isStatic ? chunk.staticMap : chunk.regularMap;
        if (map == null)
            return coordRelPath;
        int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(coordRelPath, coordRelPath.length, metadata);
        if (rowEnd <= 0 || rowEnd >= coordRelPath.length)
            return coordRelPath;
        int[] colEnd = new int[1];
        int coordColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(coordRelPath, rowEnd, coordRelPath.length, colEnd);
        int srcIdx = TrieDataResolver.sourceColumnIndex(chunk, map, isStatic, coordColIdx);
        if (srcIdx < 0)
            return null;
        byte[] srcColBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(srcIdx));
        int tailLen = coordRelPath.length - colEnd[0];
        byte[] out = new byte[rowEnd + srcColBytes.length + tailLen];
        System.arraycopy(coordRelPath, 0, out, 0, rowEnd);
        System.arraycopy(srcColBytes, 0, out, rowEnd, srcColBytes.length);
        System.arraycopy(coordRelPath, colEnd[0], out, rowEnd + srcColBytes.length, tailLen);
        return out;
    }

    private List<byte[][]> clipRangeToSafeWindow(DecoratedKey dk, byte[] startBound, byte[] endBound)
    {
        if (compareUnsigned(startBound, endBound) >= 0)
            return Collections.emptyList();
        if (window.isAfterGlobalPartition(dk))
            return Collections.emptyList();

        byte[] frontierCk = window.perPartition.get(dk);
        if (frontierCk != null && TrieBackedPartition.isStaticClusteringPath(frontierCk, 0, frontierCk.length))
            frontierCk = null;
        if (window.global != null && dk.equals(window.global.pk))
        {
            byte[] globalCk = window.global.clustering;
            if (!TrieBackedPartition.isStaticClusteringPath(globalCk, 0, globalCk.length)
                && (frontierCk == null || window.compareClustering(globalCk, frontierCk) < 0))
            {
                frontierCk = globalCk;
            }
        }

        ClusteringIndexFilter filter = command instanceof SinglePartitionReadCommand
                                       ? ((SinglePartitionReadCommand) command).clusteringIndexFilter()
                                       : ((PartitionRangeReadCommand) command).dataRange().clusteringIndexFilter(dk);
        Slices allowedSlices = filter.getSlices(metadata);
        if (frontierCk != null && metadata.comparator.size() > 0)
        {
            Clustering<?> frontierClustering = TrieDataResolver.decodeClustering(metadata, frontierCk);
            allowedSlices = allowedSlices.forPaging(metadata.comparator, frontierClustering, true, !window.reversed);
        }

        if (allowedSlices.isEmpty())
            return Collections.emptyList();

        List<byte[][]> clipped = new ArrayList<>(allowedSlices.size());
        for (int i = 0; i < allowedSlices.size(); i++)
        {
            Slice s = allowedSlices.get(i);
            byte[] sliceStart = TrieReadMergeResolver.toOss50Bytes(metadata.comparator.asByteComparable(s.start()));
            byte[] sliceEnd = TrieReadMergeResolver.toOss50Bytes(metadata.comparator.asByteComparable(s.end()));
            byte[] effStart = compareUnsigned(startBound, sliceStart) >= 0 ? startBound : sliceStart;
            byte[] effEnd = compareUnsigned(endBound, sliceEnd) <= 0 ? endBound : sliceEnd;
            if (compareUnsigned(effStart, effEnd) < 0)
                clipped.add(new byte[][]{ effStart, effEnd });
        }
        return clipped;
    }

    private void applyDeletionToBuilderClipped(TriePartitionUpdate.Builder builder,
                                               DecoratedKey dk,
                                               byte[] clusteringPath,
                                               @Nullable byte[] fullCellPath,
                                               @Nullable byte[] fullComplexColPath,
                                               DeletionRecord del)
    {
        if (del.kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION
            && del.rangeStartBound != null && del.rangeEndBound != null)
        {
            List<byte[][]> clipped = clipRangeToSafeWindow(dk, del.rangeStartBound, del.rangeEndBound);
            for (int i = 0; i < clipped.size(); i++)
            {
                byte[][] bounds = clipped.get(i);
                builder.addRangeDeletion(bounds[0], bounds[1], DeletionTime.build(del.timestamp, del.localDeletionTime));
            }
            return;
        }
        applyDeletionToBuilder(builder, clusteringPath, fullCellPath, fullComplexColPath, del);
    }

    private static void applyDeletionToBuilder(TriePartitionUpdate.Builder builder,
                                               byte[] clusteringPath,
                                               @Nullable byte[] fullCellPath,
                                               @Nullable byte[] fullComplexColPath,
                                               DeletionRecord del)
    {
        switch (del.kind)
        {
            case TrieDeletionCheckResponse.KIND_PARTITION_DELETION:
                builder.addPartitionDeletion(DeletionTime.build(del.timestamp, del.localDeletionTime));
                break;
            case TrieDeletionCheckResponse.KIND_RANGE_DELETION:
                if (del.rangeStartBound != null && del.rangeEndBound != null)
                    builder.addRangeDeletion(del.rangeStartBound, del.rangeEndBound, DeletionTime.build(del.timestamp, del.localDeletionTime));
                else
                    builder.addRowDeletion(clusteringPath, DeletionTime.build(del.timestamp, del.localDeletionTime));
                break;
            case TrieDeletionCheckResponse.KIND_ROW_DELETION:
                builder.addRowDeletion(clusteringPath, DeletionTime.build(del.timestamp, del.localDeletionTime));
                break;
            case TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION:
                if (fullComplexColPath != null)
                    builder.addComplexDeletion(clusteringPath, fullComplexColPath, DeletionTime.build(del.timestamp, del.localDeletionTime));
                break;
            case TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE:
                if (fullCellPath != null)
                {
                    builder.addCellData(clusteringPath, fullCellPath, fullComplexColPath,
                                        new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, del.timestamp, del.localDeletionTime, CellData.NO_TTL, false));
                }
                break;
            case TrieDeletionCheckResponse.KIND_EXPIRED_CELL:
                if (fullCellPath != null)
                {
                    ByteBuffer val = del.valueBytes != null ? del.valueBytes : ByteBufferUtil.EMPTY_BYTE_BUFFER;
                    builder.addCellData(clusteringPath, fullCellPath, fullComplexColPath,
                                        new BufferCellData(val, del.timestamp, del.localDeletionTime, del.ttl, false));
                }
                break;
            case TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS:
                builder.addLivenessInfo(clusteringPath, LivenessInfo.withExpirationTime(del.timestamp, del.ttl, del.localDeletionTime));
                break;
            default:
                break;
        }
    }
}
