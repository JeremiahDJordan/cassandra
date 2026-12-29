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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Coordinator multi-replica trie resolver.
///
/// Walks the live tries of all replica responses in lockstep, one row at a time in query order, normalizing replica
/// column numbering to the coordinator schema. Each row is reconciled with the exact deletion summaries and bounded
/// follow-up deletion checks, and the winning rows stream into the merged response in key order. Short reads are
/// extended within the safe coverage window, and blocking trie read repairs are collected for the replicas that miss
/// the winning state.
///
/// The initial responses belong to the caller; the follow-up responses fetched here are released before returning.
public final class TrieDataResolver
{
    private static final Logger logger = LoggerFactory.getLogger(TrieDataResolver.class);
    static final byte[] EMPTY_BYTES = new byte[0];
    private static final ByteBuffer[] NO_NAMES = new ByteBuffer[0];
    private static final int[] NO_INDEXES = new int[0];
    static final byte[] STATIC_CLUSTERING_BYTES = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };

    private static final Comparator<CellMerge> BY_CELL_PATH = (a, b) -> compareUnsigned(a.relCellPath, b.relCellPath);

    private TrieDataResolver()
    {
    }

    static final class TrieReadRetryException extends RuntimeException
    {
        final TrieDeletionCheckResponse.Status status;

        TrieReadRetryException(TrieDeletionCheckResponse.Status status)
        {
            super("Trie read requires Step 1 retry: " + status);
            this.status = status;
        }
    }

    public static final class ReplicaResponse
    {
        public final Replica replica;
        public final TrieReadResponse.TrieDataResponse response;

        public ReplicaResponse(Replica replica, TrieReadResponse.TrieDataResponse response)
        {
            this.replica = replica;
            this.response = response;
        }
    }

    /// Sends reads of more rows to single replicas.
    @FunctionalInterface
    public interface FollowUpFetcher
    {
        FollowUpRead start(Replica replica, ReadCommand followUpCommand, long remainingNanos);
    }

    @FunctionalInterface
    public interface FollowUpRead
    {
        TrieReadResponse.TrieDataResponse await();

        /// To be used instead of [#await] if the response is not needed.
        default void cancel()
        {
        }
    }

    /// A follow-up read of a replica, for the rows of one partition after the given clustering if `partition` is not null.
    private static final class FollowUp
    {
        final ReplicaState state;
        final ReadCommand command;
        @Nullable
        final DecoratedKey partition;
        @Nullable
        final byte[] after;
        @Nullable
        FollowUpRead read;

        FollowUp(ReplicaState state, ReadCommand command, @Nullable DecoratedKey partition, @Nullable byte[] after)
        {
            this.state = state;
            this.command = command;
            this.partition = partition;
            this.after = after;
        }
    }

    public static final class ResolvedRead
    {
        public final TrieReadResponse.TrieDataResponse response;
        @Nullable
        public final TrieBlockingReadRepair pendingRepair;

        public ResolvedRead(TrieReadResponse.TrieDataResponse response, @Nullable TrieBlockingReadRepair pendingRepair)
        {
            this.response = response;
            this.pendingRepair = pendingRepair;
        }
    }

    public static ResolvedRead resolveWithDeferredRepair(ReadCommand command,
                                                         TableMetadata metadata,
                                                         ConsistencyLevel consistencyLevel,
                                                         Dispatcher.RequestTime requestTime,
                                                         List<ReplicaResponse> initialResponses,
                                                         FollowUpFetcher followUpFetcher)
    {
        ResolverState state = new ResolverState(command, metadata, consistencyLevel, requestTime, initialResponses, followUpFetcher, true);
        return state.run();
    }

    public static TrieReadResponse.TrieDataResponse resolveWithoutReadRepair(ReadCommand command,
                                                                             TableMetadata metadata,
                                                                             ConsistencyLevel consistencyLevel,
                                                                             Dispatcher.RequestTime requestTime,
                                                                             List<ReplicaResponse> initialResponses,
                                                                             FollowUpFetcher followUpFetcher)
    {
        ResolverState state = new ResolverState(command, metadata, consistencyLevel, requestTime, initialResponses, followUpFetcher, false);
        return state.run().response;
    }

    static final class ByteArrayKey
    {
        final byte[] bytes;
        private final int hash;

        ByteArrayKey(byte[] bytes)
        {
            this.bytes = bytes;
            this.hash = Arrays.hashCode(bytes);
        }

        @Override
        public boolean equals(Object obj)
        {
            return this == obj || (obj instanceof ByteArrayKey && Arrays.equals(this.bytes, ((ByteArrayKey) obj).bytes));
        }

        @Override
        public int hashCode()
        {
            return hash;
        }
    }

    static int compareUnsigned(byte[] a, byte[] b)
    {
        int min = Math.min(a.length, b.length);
        for (int i = 0; i < min; i++)
        {
            int diff = (a[i] & 0xFF) - (b[i] & 0xFF);
            if (diff != 0)
                return diff;
        }
        return Integer.compare(a.length, b.length);
    }

    static byte[] concat(byte[] a, byte[] b, byte[] c)
    {
        byte[] out = new byte[a.length + b.length + c.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        System.arraycopy(c, 0, out, a.length + b.length, c.length);
        return out;
    }

    /// The column index of a response that maps to the coordinator column `dstColIdx`, or -1.
    static int sourceColumnIndex(ReplicaChunk chunk, Int2IntHashMap map, boolean isStatic, int dstColIdx)
    {
        int[] srcIndexes = chunk.response.columnIndexes(isStatic);
        for (int i = 0; i < srcIndexes.length; i++)
        {
            if (map.get(srcIndexes[i]) == dstColIdx)
                return srcIndexes[i];
        }
        return -1;
    }

    static Clustering<?> decodeClustering(TableMetadata metadata, byte[] ckBytes)
    {
        return metadata.comparator.clusteringFromByteComparable(
            ByteBufferAccessor.instance,
            v -> ByteSource.preencoded(ckBytes, 0, ckBytes.length),
            TrieBackedPartition.BYTE_COMPARABLE_VERSION);
    }

    /// The coordinator's columns by index, with the byte-comparable encoding of each index.
    static final class CoordinatorColumns
    {
        final ColumnMetadata[] staticByIdx;
        final ColumnMetadata[] regularByIdx;
        final byte[][] staticColumnBytes;
        final byte[][] regularColumnBytes;

        CoordinatorColumns(TableMetadata metadata)
        {
            staticByIdx = toArray(metadata.regularAndStaticColumns().statics);
            regularByIdx = toArray(metadata.regularAndStaticColumns().regulars);
            staticColumnBytes = encodeIndexes(staticByIdx.length);
            regularColumnBytes = encodeIndexes(regularByIdx.length);
        }

        ColumnMetadata[] byIdx(boolean isStatic)
        {
            return isStatic ? staticByIdx : regularByIdx;
        }

        ByteBuffer[] names(boolean isStatic)
        {
            ColumnMetadata[] byIdx = byIdx(isStatic);
            ByteBuffer[] names = new ByteBuffer[byIdx.length];
            for (int i = 0; i < names.length; i++)
                names[i] = byIdx[i].name.bytes;
            return names;
        }

        int[] indexes(boolean isStatic)
        {
            int[] indexes = new int[byIdx(isStatic).length];
            for (int i = 0; i < indexes.length; i++)
                indexes[i] = i;
            return indexes;
        }

        private static ColumnMetadata[] toArray(Columns cols)
        {
            ColumnMetadata[] arr = new ColumnMetadata[cols.size()];
            int i = 0;
            for (ColumnMetadata c : cols)
                arr[i++] = c;
            return arr;
        }

        private static byte[][] encodeIndexes(int count)
        {
            byte[][] out = new byte[count][];
            for (int i = 0; i < count; i++)
                out[i] = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(i));
            return out;
        }
    }

    static final class Frontier implements Comparable<Frontier>
    {
        final DecoratedKey pk;
        final byte[] clustering;
        final boolean reversed;

        Frontier(DecoratedKey pk, byte[] clustering, boolean reversed)
        {
            this.pk = pk;
            this.clustering = clustering;
            this.reversed = reversed;
        }

        @Override
        public int compareTo(Frontier o)
        {
            int pkCmp = this.pk.compareTo(o.pk);
            if (pkCmp != 0)
                return pkCmp;
            boolean thisStatic = TrieBackedPartition.isStaticClusteringPath(this.clustering, 0, this.clustering.length);
            boolean otherStatic = TrieBackedPartition.isStaticClusteringPath(o.clustering, 0, o.clustering.length);
            if (thisStatic || otherStatic)
            {
                if (thisStatic && otherStatic)
                    return 0;
                // Static-only partition end occurs after all regular rows of that partition have been exhausted.
                return thisStatic ? 1 : -1;
            }
            int ckCmp = compareUnsigned(this.clustering, o.clustering);
            return reversed ? -ckCmp : ckCmp;
        }
    }

    /// The part of the merged data that every replica has covered: up to the global frontier, if any replica stopped
    /// short of the end of the read, and within each partition up to its frontier, if a replica truncated it.
    static final class SafeWindow
    {
        @Nullable
        final Frontier global;
        final Map<DecoratedKey, byte[]> perPartition;
        final boolean reversed;

        SafeWindow(@Nullable Frontier global, Map<DecoratedKey, byte[]> perPartition, boolean reversed)
        {
            this.global = global;
            this.perPartition = perPartition;
            this.reversed = reversed;
        }

        int compareClustering(byte[] a, byte[] b)
        {
            int cmp = compareUnsigned(a, b);
            return reversed ? -cmp : cmp;
        }

        boolean isAfterGlobalPartition(DecoratedKey dk)
        {
            return global != null && dk.compareTo(global.pk) > 0;
        }

        boolean contains(DecoratedKey dk, byte[] clusteringPath)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(clusteringPath, 0, clusteringPath.length);
            if (global != null)
            {
                if (isStatic)
                {
                    if (dk.compareTo(global.pk) > 0)
                        return false;
                }
                else if (new Frontier(dk, clusteringPath, reversed).compareTo(global) > 0)
                {
                    return false;
                }
            }
            byte[] partLimit = perPartition.get(dk);
            return partLimit == null || isStatic || compareClustering(clusteringPath, partLimit) <= 0;
        }
    }

    static final class DeletionRecord
    {
        final byte kind;
        final long timestamp;
        final long localDeletionTime;
        final int ttl;
        @Nullable
        final ByteBuffer valueBytes;
        @Nullable
        final byte[] rangeStartBound;
        @Nullable
        final byte[] rangeEndBound;

        DeletionRecord(byte kind,
                       long timestamp,
                       long localDeletionTime,
                       int ttl,
                       @Nullable ByteBuffer valueBytes,
                       @Nullable byte[] rangeStartBound,
                       @Nullable byte[] rangeEndBound)
        {
            this.kind = kind;
            this.timestamp = timestamp;
            this.localDeletionTime = localDeletionTime;
            this.ttl = ttl;
            this.valueBytes = valueBytes;
            this.rangeStartBound = rangeStartBound;
            this.rangeEndBound = rangeEndBound;
        }

        boolean isExpiredEntry()
        {
            return kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                   || kind == TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS;
        }

        boolean supersedes(@Nullable DeletionRecord other)
        {
            if (other == null)
                return true;
            if (this.timestamp != other.timestamp)
                return this.timestamp > other.timestamp;
            if (this.isExpiredEntry() != other.isExpiredEntry())
                return !this.isExpiredEntry();
            if (this.localDeletionTime != other.localDeletionTime)
                return this.localDeletionTime > other.localDeletionTime;
            return this.rangeStartBound != null && other.rangeStartBound == null;
        }
    }

    /// One cell of a merged row: what each replica returned for it and the strongest deletion known to shadow it.
    static final class CellMerge
    {
        /// Coordinator column index and cell path, relative to the row.
        final byte[] relCellPath;
        final int dstColIdx;
        @Nullable
        final byte[] complexColPath;
        final boolean isStatic;
        boolean queried;
        /// Index of the replica that returned `cell`.
        final int replica;
        final CellData<?, ?> cell;
        /// The same cell as returned by another replica, or in another response of this one.
        @Nullable
        private CellMerge next;
        CellData<?, ?> winningCell;
        @Nullable
        DeletionRecord maxDeletion;

        CellMerge(byte[] relCellPath, int dstColIdx, @Nullable byte[] complexColPath, boolean isStatic, int replica, CellData<?, ?> cell)
        {
            this.relCellPath = relCellPath;
            this.dstColIdx = dstColIdx;
            this.complexColPath = complexColPath;
            this.isStatic = isStatic;
            this.replica = replica;
            this.cell = cell;
            this.winningCell = cell;
        }

        /// Adds the same cell from another response.
        void absorb(CellMerge other)
        {
            assert other.next == null;
            other.next = next;
            next = other;
            winningCell = Cells.<CellData>reconcile(winningCell, other.cell);
        }

        boolean hasCellPath()
        {
            return complexColPath != null && relCellPath.length > complexColPath.length;
        }

        /// The path of a cell that has one.
        CellPath cellPath(CoordinatorColumns columns)
        {
            int start = complexColPath.length;
            return TrieBackedRow.cellPath(columns.byIdx(isStatic)[dstColIdx],
                                          ByteSource.peekable(ByteSource.preencoded(relCellPath, start, relCellPath.length - start)));
        }

        /// The cell as returned by the given replica, or null if it didn't return it.
        @Nullable
        CellData<?, ?> returnedBy(int replicaIdx)
        {
            CellData<?, ?> found = null;
            for (CellMerge cm = this; cm != null; cm = cm.next)
            {
                if (cm.replica == replicaIdx)
                    found = found == null ? cm.cell : Cells.<CellData>reconcile(found, cm.cell);
            }
            return found;
        }

        boolean isDeleted()
        {
            if (maxDeletion == null)
                return false;
            if (maxDeletion.kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL)
            {
                if (maxDeletion.timestamp != winningCell.timestamp())
                    return maxDeletion.timestamp > winningCell.timestamp();
                ByteBuffer val = maxDeletion.valueBytes != null ? maxDeletion.valueBytes : ByteBufferUtil.EMPTY_BYTE_BUFFER;
                BufferCellData expCell = new BufferCellData(val, maxDeletion.timestamp, maxDeletion.localDeletionTime, maxDeletion.ttl, false);
                CellData<?, ?> winner = Cells.<CellData>reconcile(winningCell, expCell);
                return winner == expCell;
            }
            return maxDeletion.timestamp >= winningCell.timestamp();
        }

        boolean isAlive()
        {
            return !isDeleted();
        }

        void applyDeletion(DeletionRecord del)
        {
            if (del.supersedes(maxDeletion))
                maxDeletion = del;
        }
    }

    /// One row of the merged data, reconciled across the replicas that returned it.
    static final class RowMerge
    {
        final byte[] clusteringPath;
        final boolean isStatic;
        LivenessInfo winningLiveness = LivenessInfo.EMPTY;
        /// The non-empty liveness of the row in each response that has one.
        @Nullable
        private ReturnedLiveness returnedLiveness;
        @Nullable
        DeletionRecord maxLivenessDel;
        /// Sorted by [CellMerge#relCellPath].
        final ArrayList<CellMerge> cells = new ArrayList<>();

        RowMerge(byte[] clusteringPath, boolean isStatic)
        {
            this.clusteringPath = clusteringPath;
            this.isStatic = isStatic;
        }

        void mergeLivenessFromReplica(int replicaIdx, LivenessInfo info)
        {
            if (info.isEmpty())
                return;
            returnedLiveness = new ReturnedLiveness(replicaIdx, info, returnedLiveness);
            winningLiveness = winningLiveness.isEmpty()
                              ? info
                              : LivenessInfo.merge(winningLiveness, info);
        }

        /// The non-empty liveness of the row returned by the given replica, or null if it didn't return one.
        @Nullable
        LivenessInfo livenessReturnedBy(int replicaIdx)
        {
            LivenessInfo found = null;
            for (ReturnedLiveness l = returnedLiveness; l != null; l = l.next)
            {
                if (l.replica == replicaIdx)
                    found = found == null ? l.info : LivenessInfo.merge(found, l.info);
            }
            return found;
        }

        /// Adds the row the cursor is on, as returned by replica `replicaIdx`.
        void add(int replicaIdx, TrieReplicaCursor source, CoordinatorColumns columns, boolean reversed)
        {
            if (source.liveness != null)
                mergeLivenessFromReplica(replicaIdx, source.liveness);
            ColumnMetadata[] byIdx = columns.byIdx(isStatic);
            byte[][] columnBytes = isStatic ? columns.staticColumnBytes : columns.regularColumnBytes;
            // Adding in ascending order keeps the cells of each replica a sorted run.
            for (int n = 0; n < source.cellCount; n++)
            {
                int i = reversed ? source.cellCount - 1 - n : n;
                int col = source.cellColumns[i];
                cells.add(new CellMerge(source.cellPaths[i], col, byIdx[col].isComplex() ? columnBytes[col] : null, isStatic, replicaIdx, source.cells[i]));
            }
        }

        /// Sorts the cells added from all replicas and merges those with the same path.
        void sortCells()
        {
            cells.sort(BY_CELL_PATH);
            int out = 0;
            for (int i = 0; i < cells.size(); i++)
            {
                CellMerge cm = cells.get(i);
                if (out > 0 && Arrays.equals(cells.get(out - 1).relCellPath, cm.relCellPath))
                    cells.get(out - 1).absorb(cm);
                else
                    cells.set(out++, cm);
            }
            for (int i = cells.size() - 1; i >= out; i--)
                cells.remove(i);
        }

        boolean isLivenessDeleted()
        {
            if (winningLiveness.isEmpty() || maxLivenessDel == null)
                return false;
            if (maxLivenessDel.kind == TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS)
            {
                if (maxLivenessDel.timestamp != winningLiveness.timestamp())
                    return maxLivenessDel.timestamp > winningLiveness.timestamp();
                LivenessInfo exp = LivenessInfo.withExpirationTime(maxLivenessDel.timestamp, maxLivenessDel.ttl, maxLivenessDel.localDeletionTime);
                LivenessInfo winner = LivenessInfo.merge(winningLiveness, exp);
                return winner.equals(exp) && !winner.equals(winningLiveness);
            }
            return maxLivenessDel.timestamp >= winningLiveness.timestamp();
        }

        boolean hasSurvivingLiveness()
        {
            return !winningLiveness.isEmpty() && !isLivenessDeleted();
        }

        void applyLivenessDeletion(DeletionRecord del)
        {
            if (del.supersedes(maxLivenessDel))
                maxLivenessDel = del;
        }

        boolean isRowLive()
        {
            if (hasSurvivingLiveness())
                return true;
            for (int i = 0; i < cells.size(); i++)
            {
                if (cells.get(i).isAlive())
                    return true;
            }
            return false;
        }

        /// The data size of the live row, which is no more than `Row#liveDataSize` of the row it is returned as.
        long liveDataSize(TableMetadata metadata, CoordinatorColumns columns)
        {
            long bytes = isStatic ? 0 : decodeClustering(metadata, clusteringPath).dataSize();
            if (hasSurvivingLiveness())
                bytes += winningLiveness.dataSize();
            for (int i = 0; i < cells.size(); i++)
            {
                CellMerge cm = cells.get(i);
                if (!cm.isAlive())
                    continue;
                bytes += cm.winningCell.dataSizeWithoutPath();
                if (cm.hasCellPath())
                    bytes += cm.cellPath(columns).dataSize();
            }
            return bytes;
        }

        /// Like [#liveDataSize], but with the lengths of the encoded clustering and cell paths, which can be longer.
        long liveEncodedSize()
        {
            long bytes = clusteringPath.length;
            if (hasSurvivingLiveness())
                bytes += winningLiveness.dataSize();
            for (int i = 0; i < cells.size(); i++)
            {
                CellMerge cm = cells.get(i);
                if (cm.isAlive())
                    bytes += cm.winningCell.dataSizeWithoutPath()
                             + (cm.complexColPath != null ? (cm.relCellPath.length - cm.complexColPath.length) : 0);
            }
            return bytes;
        }
    }

    private static final class ReturnedLiveness
    {
        final int replica;
        final LivenessInfo info;
        @Nullable
        final ReturnedLiveness next;

        ReturnedLiveness(int replica, LivenessInfo info, @Nullable ReturnedLiveness next)
        {
            this.replica = replica;
            this.info = info;
            this.next = next;
        }
    }

    /// One response of a replica, with what the merge needs to read its live trie and deletion summary.
    static final class ReplicaChunk
    {
        final ReplicaState owner;
        final TrieReadResponse.TrieDataResponse response;
        /// Fetched by the resolver, which releases it.
        final boolean followUp;
        @Nullable
        final Int2IntHashMap staticMap;
        @Nullable
        final Int2IntHashMap regularMap;
        @Nullable
        final DecoratedKey singleKey;
        @Nullable
        final byte[] singlePkOss50;
        @Nullable
        final RangeTrie<TrieTombstoneMarker> exactDelTrie;
        final List<TrieReadResponse.OmittedLiveEntry> exactOmitted;
        /// Exact omitted entries by partition key and coordinator clustering, column and cell path.
        final Map<ByteArrayKey, List<DeletionRecord>> omittedLiveness = new HashMap<>();
        final Map<ByteArrayKey, List<DeletionRecord>> omittedCells = new HashMap<>();
        /// Deletion check results by probe key; a key checked without a deletion maps to null.
        final Map<ByteArrayKey, DeletionRecord> checkedKeys = new HashMap<>();
        /// Newest timestamp of the exact omitted entries by their key in the response.
        @Nullable
        private Map<ByteArrayKey, Long> omittedTimestamps;

        ReplicaChunk(ReplicaState owner,
                     TrieReadResponse.TrieDataResponse response,
                     boolean followUp,
                     TableMetadata metadata,
                     CoordinatorColumns columns)
        {
            this.owner = owner;
            this.response = response;
            this.followUp = followUp;
            this.staticMap = response.columnIndexRemap(metadata, true);
            this.regularMap = response.columnIndexRemap(metadata, false);
            if (response.isSinglePartition())
            {
                singleKey = metadata.partitioner.decorateKey(response.singlePartitionKey());
                singlePkOss50 = TrieReadMergeResolver.toOss50Bytes(singleKey);
            }
            else
            {
                singleKey = null;
                singlePkOss50 = null;
            }

            this.exactDelTrie = TrieReadResponse.ExactDeletion.toTrie(response.deletionSummary.exactDeletions);
            this.exactOmitted = response.deletionSummary.exactOmittedEntries;
            for (int i = 0; i < exactOmitted.size(); i++)
                indexOmitted(exactOmitted.get(i), metadata, columns);
        }

        boolean isExact()
        {
            return response.summaryMode() == TrieSummaryMode.EXACT;
        }

        boolean hasExactDeletions()
        {
            return isExact() && (exactDelTrie != null || !omittedLiveness.isEmpty() || !omittedCells.isEmpty());
        }

        boolean isSinglePartition()
        {
            return singleKey != null;
        }

        boolean hasLiveTrie()
        {
            return response.liveTrieLength() > 0 && response.liveTrieRootPos > 0;
        }

        boolean covers(DecoratedKey dk)
        {
            return singleKey == null || singleKey.equals(dk);
        }

        /// The prefix of the keys of this response for the partition with the given key.
        byte[] pkPrefix(byte[] pkOss50)
        {
            return singleKey != null ? EMPTY_BYTES : pkOss50;
        }

        private void indexOmitted(TrieReadResponse.OmittedLiveEntry e, TableMetadata metadata, CoordinatorColumns columns)
        {
            byte[] pkOss50;
            byte[] relPath;
            if (singleKey != null)
            {
                pkOss50 = singlePkOss50;
                relPath = e.keyPath;
            }
            else
            {
                TrieReadMergeResolver.SplitKey split = TrieReadMergeResolver.splitPartitionKey(metadata, e.keyPath);
                pkOss50 = split.pkOss50;
                relPath = split.suffix;
            }

            if (e.kind == TrieReadResponse.OMITTED_EXPIRED_LIVENESS)
            {
                boolean isStatic = TrieBackedPartition.isStaticClusteringPath(relPath, 0, relPath.length);
                byte[] ckPath = isStatic ? STATIC_CLUSTERING_BYTES : relPath;
                DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS, e.timestamp, e.localDeletionTime, e.ttl, null, null, null);
                omittedLiveness.computeIfAbsent(new ByteArrayKey(TrieReadMergeResolver.concat(pkOss50, ckPath)), k -> new ArrayList<>(1)).add(del);
                return;
            }

            byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, staticMap, regularMap);
            if (normRel == null)
                return;
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
            if (rowEnd <= 0 || rowEnd >= normRel.length)
                return;
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(normRel, rowEnd, normRel.length, new int[1]);
            ColumnMetadata[] cols = columns.byIdx(isStatic);
            if (colIdx >= 0 && colIdx < cols.length)
            {
                DroppedColumn dropped = metadata.droppedColumns.get(cols[colIdx].name.bytes);
                if (dropped != null && e.timestamp <= dropped.droppedTime)
                    return;
            }
            byte[] ckPath = isStatic ? STATIC_CLUSTERING_BYTES : Arrays.copyOf(normRel, rowEnd);
            byte[] cellRel = Arrays.copyOfRange(normRel, rowEnd, normRel.length);
            byte kind = e.kind == TrieReadResponse.OMITTED_EXPIRED_CELL
                        ? TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                        : TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE;
            DeletionRecord del = new DeletionRecord(kind, e.timestamp, e.localDeletionTime, e.ttl, e.valueBytes, null, null);
            omittedCells.computeIfAbsent(new ByteArrayKey(concat(pkOss50, ckPath, cellRel)), k -> new ArrayList<>(1)).add(del);
        }

        void applyOmitted(byte[] pkOss50, RowMerge row)
        {
            if (!omittedLiveness.isEmpty())
            {
                List<DeletionRecord> dels = omittedLiveness.get(new ByteArrayKey(TrieReadMergeResolver.concat(pkOss50, row.clusteringPath)));
                for (int i = 0; dels != null && i < dels.size(); i++)
                    row.applyLivenessDeletion(dels.get(i));
            }
            if (!omittedCells.isEmpty())
            {
                for (int c = 0; c < row.cells.size(); c++)
                {
                    CellMerge cm = row.cells.get(c);
                    List<DeletionRecord> dels = omittedCells.get(new ByteArrayKey(concat(pkOss50, row.clusteringPath, cm.relCellPath)));
                    for (int i = 0; dels != null && i < dels.size(); i++)
                        cm.applyDeletion(dels.get(i));
                }
            }
        }

        void applyCheckResults(byte[] pkOss50, RowMerge row)
        {
            byte[] prefix = pkPrefix(pkOss50);
            DeletionRecord del = checkedKeys.get(new ByteArrayKey(TrieReadMergeResolver.concat(prefix, row.clusteringPath)));
            if (del != null)
                row.applyLivenessDeletion(del);
            for (int c = 0; c < row.cells.size(); c++)
            {
                CellMerge cm = row.cells.get(c);
                del = checkedKeys.get(new ByteArrayKey(concat(prefix, row.clusteringPath, cm.relCellPath)));
                if (del != null)
                    cm.applyDeletion(del);
            }
        }

        /// Whether an exact omitted entry at `probeKey` of this response is at least as new as `timestamp`.
        boolean hasOmittedEntryAtLeast(byte[] probeKey, long timestamp)
        {
            if (exactOmitted.isEmpty())
                return false;
            if (omittedTimestamps == null)
            {
                omittedTimestamps = new HashMap<>();
                for (int i = 0; i < exactOmitted.size(); i++)
                {
                    TrieReadResponse.OmittedLiveEntry e = exactOmitted.get(i);
                    omittedTimestamps.merge(new ByteArrayKey(e.keyPath), e.timestamp, Math::max);
                }
            }
            Long newest = omittedTimestamps.get(new ByteArrayKey(probeKey));
            return newest != null && newest >= timestamp;
        }
    }

    static final class ReplicaState
    {
        final int index;
        final Replica replica;
        final List<ReplicaChunk> chunks = new ArrayList<>();
        boolean globalHasMoreData;
        @Nullable
        Frontier globalEffectiveEnd;
        final Map<DecoratedKey, byte[]> truncatedPartitions = new HashMap<>();

        ReplicaState(int index, Replica replica)
        {
            this.index = index;
            this.replica = replica;
        }

        boolean hasOnlyExactSummaries()
        {
            if (chunks.isEmpty())
                return false;
            for (int c = 0; c < chunks.size(); c++)
            {
                if (!chunks.get(c).isExact())
                    return false;
            }
            return true;
        }
    }

    /// Receives the merged rows of a walk; returning false from any method stops the walk.
    private interface RowVisitor
    {
        boolean beginPartition(DecoratedKey dk, byte[] pkOss50);

        boolean row(RowMerge row);

        void endPartition();
    }

    private static final class Step2Target
    {
        final byte[] fullKey;
        final byte entryKind;
        final long minTs;

        Step2Target(byte[] fullKey, byte entryKind, long minTs)
        {
            this.fullKey = fullKey;
            this.entryKind = entryKind;
            this.minTs = minTs;
        }
    }

    private static final class Step2BatchDispatch
    {
        final ReplicaChunk chunk;
        final List<Step2Target> targets;
        volatile TrieDeletionCheckResponse response;

        Step2BatchDispatch(ReplicaChunk chunk, List<Step2Target> targets)
        {
            this.chunk = chunk;
            this.targets = targets;
        }
    }

    private static final class ResolverState
    {
        final ReadCommand command;
        final TableMetadata metadata;
        final ConsistencyLevel consistencyLevel;
        final Dispatcher.RequestTime requestTime;
        final FollowUpFetcher followUpFetcher;
        final boolean singlePartition;
        final boolean reversed;
        final long deadlineNanos;
        final int rowLimit;
        final int bytesLimit;
        final boolean readRepairEnabled;
        final CoordinatorColumns columns;

        final List<ReplicaState> replicaStates;
        /// The responses that list what is deleted, and those that only tell where deletions may be.
        final List<ReplicaChunk> chunksWithExactDeletions = new ArrayList<>();
        final List<ReplicaChunk> summarizedChunks = new ArrayList<>();

        ResolverState(ReadCommand command,
                      TableMetadata metadata,
                      ConsistencyLevel consistencyLevel,
                      Dispatcher.RequestTime requestTime,
                      List<ReplicaResponse> initialResponses,
                      FollowUpFetcher followUpFetcher,
                      boolean allowReadRepair)
        {
            this.command = command;
            this.metadata = metadata;
            this.consistencyLevel = consistencyLevel;
            this.requestTime = requestTime;
            this.followUpFetcher = followUpFetcher;
            this.singlePartition = command.isSinglePartitionRead();
            this.reversed = command.isReversed();
            this.deadlineNanos = requestTime.computeDeadline(command.getTimeout(NANOSECONDS));
            this.rowLimit = command.limits().count();
            this.bytesLimit = command.limits().bytes();
            this.readRepairEnabled = allowReadRepair && metadata.params.readRepair != ReadRepairStrategy.NONE;
            this.columns = new CoordinatorColumns(metadata);

            this.replicaStates = new ArrayList<>(initialResponses.size());
            for (int i = 0; i < initialResponses.size(); i++)
                replicaStates.add(new ReplicaState(i, initialResponses.get(i).replica));
            for (int i = 0; i < initialResponses.size(); i++)
                ingestResponse(replicaStates.get(i), initialResponses.get(i).response, false, true, null);
        }

        ResolvedRead run()
        {
            try
            {
                while (true)
                {
                    if (Clock.Global.nanoTime() >= deadlineNanos)
                        throw new ReadTimeoutException(consistencyLevel, replicaStates.size(), replicaStates.size(), true);

                    SafeWindow window = new SafeWindow(computeGlobalSafeFrontier(), computePerPartitionSafeFrontiers(), reversed);
                    runStep2Checks(window);

                    MergePass pass = new MergePass(window);
                    try
                    {
                        walk(pass);
                        if (pass.limitSatisfied)
                            return pass.finish(pass.hasMoreAfterWindow || window.global != null || !window.perPartition.isEmpty());
                        if (tryExtendTruncatedPartitions(pass, window) || tryExtendGlobalFrontier(window.global))
                        {
                            pass.discard();
                            continue;
                        }
                        return pass.finish(false);
                    }
                    catch (Throwable t)
                    {
                        pass.discard();
                        throw t;
                    }
                }
            }
            finally
            {
                releaseFollowUps();
            }
        }

        private void releaseFollowUps()
        {
            for (int r = 0; r < replicaStates.size(); r++)
            {
                List<ReplicaChunk> chunks = replicaStates.get(r).chunks;
                for (int c = 0; c < chunks.size(); c++)
                {
                    if (chunks.get(c).followUp)
                        chunks.get(c).response.release();
                }
            }
        }

        private void ingestResponse(ReplicaState rs,
                                    TrieReadResponse.TrieDataResponse rsp,
                                    boolean followUp,
                                    boolean updatesGlobalFrontier,
                                    @Nullable DecoratedKey perPartitionFollowUpKey)
        {
            ReplicaChunk chunk;
            try
            {
                chunk = new ReplicaChunk(rs, rsp, followUp, metadata, columns);
            }
            catch (Throwable t)
            {
                if (followUp)
                    rsp.release();
                throw t;
            }
            rs.chunks.add(chunk);
            if (!chunk.isExact())
                summarizedChunks.add(chunk);
            else if (chunk.hasExactDeletions())
                chunksWithExactDeletions.add(chunk);

            if (updatesGlobalFrontier)
            {
                if (rsp.hasMoreData() && rsp.rowCount > 0 && rsp.lastClusteringPath != null)
                {
                    DecoratedKey lastPk = rsp.isSinglePartition()
                                          ? metadata.partitioner.decorateKey(rsp.singlePartitionKey())
                                          : metadata.partitioner.decorateKey(rsp.lastPartitionKey);
                    rs.globalHasMoreData = true;
                    rs.globalEffectiveEnd = new Frontier(lastPk, rsp.lastClusteringPath, reversed);
                }
                else
                {
                    rs.globalHasMoreData = false;
                    rs.globalEffectiveEnd = null;
                }
                for (int i = 0; i < rsp.truncatedPartitions.size(); i++)
                {
                    TrieReadResponse.TruncatedPartition tp = rsp.truncatedPartitions.get(i);
                    DecoratedKey tdk = metadata.partitioner.decorateKey(tp.partitionKey);
                    rs.truncatedPartitions.put(tdk, tp.lastClusteringPath);
                }
            }
            else if (perPartitionFollowUpKey != null)
            {
                if (rsp.hasMoreData() && rsp.rowCount > 0 && rsp.lastClusteringPath != null)
                    rs.truncatedPartitions.put(perPartitionFollowUpKey, rsp.lastClusteringPath);
                else
                    rs.truncatedPartitions.remove(perPartitionFollowUpKey);
            }
        }

        /// Walks the live tries of all responses in lockstep, handing each merged row, reconciled with every deletion
        /// known so far, to `visitor`.
        private void walk(RowVisitor visitor)
        {
            List<TrieReplicaCursor> cursors = new ArrayList<>();
            PriorityQueue<TrieReplicaCursor> queue = new PriorityQueue<>(this::compareItems);
            try
            {
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    List<ReplicaChunk> chunks = replicaStates.get(r).chunks;
                    for (int c = 0; c < chunks.size(); c++)
                    {
                        TrieReplicaCursor cursor = new TrieReplicaCursor(chunks.get(c), metadata, columns, reversed);
                        cursors.add(cursor);
                        if (!cursor.isExhausted())
                            queue.add(cursor);
                    }
                }

                List<TrieReplicaCursor> matches = new ArrayList<>();
                DecoratedKey partitionKey = null;
                byte[] pkOss50 = null;
                while (!queue.isEmpty())
                {
                    TrieReplicaCursor min = queue.poll();
                    matches.clear();
                    matches.add(min);
                    while (!queue.isEmpty() && compareItems(queue.peek(), min) == 0)
                        matches.add(queue.poll());

                    if (pkOss50 == null || !Arrays.equals(pkOss50, min.pkOss50))
                    {
                        if (pkOss50 != null)
                            visitor.endPartition();
                        partitionKey = min.partitionKey;
                        pkOss50 = min.pkOss50;
                        if (!visitor.beginPartition(partitionKey, pkOss50))
                            return;
                    }

                    RowMerge row = null;
                    if (min.rowKey != null)
                    {
                        row = new RowMerge(min.rowKey, min.isStatic);
                        for (int i = 0; i < matches.size(); i++)
                            row.add(matches.get(i).chunk.owner.index, matches.get(i), columns, reversed);
                        row.sortCells();
                        for (int i = 0; i < row.cells.size(); i++)
                            row.cells.get(i).queried = isQueried(row.cells.get(i));
                        applyDeletions(partitionKey, pkOss50, row);
                    }
                    for (int i = 0; i < matches.size(); i++)
                    {
                        if (matches.get(i).advance())
                            queue.add(matches.get(i));
                    }

                    if (row != null && !visitor.row(row))
                    {
                        visitor.endPartition();
                        return;
                    }
                }
                if (pkOss50 != null)
                    visitor.endPartition();
            }
            finally
            {
                for (int i = 0; i < cursors.size(); i++)
                    cursors.get(i).close();
            }
        }

        /// Orders cursor positions by partition, then the start of the partition, then rows in query order.
        private int compareItems(TrieReplicaCursor a, TrieReplicaCursor b)
        {
            int cmp = compareUnsigned(a.pkOss50, b.pkOss50);
            if (cmp != 0)
                return cmp;
            if (a.rowKey == null || b.rowKey == null)
                return a.rowKey == null ? (b.rowKey == null ? 0 : -1) : 1;
            cmp = compareUnsigned(a.rowKey, b.rowKey);
            return reversed ? -cmp : cmp;
        }

        private boolean isQueried(CellMerge cm)
        {
            ColumnMetadata col = columns.byIdx(cm.isStatic)[cm.dstColIdx];
            if (!command.columnFilter().fetchedColumnIsQueried(col))
                return false;
            return !cm.hasCellPath() || command.columnFilter().fetchedCellIsQueried(col, cm.cellPath(columns));
        }

        private void applyDeletions(DecoratedKey dk, byte[] pkOss50, RowMerge row)
        {
            for (int i = 0; i < chunksWithExactDeletions.size(); i++)
            {
                ReplicaChunk chunk = chunksWithExactDeletions.get(i);
                if (!chunk.covers(dk))
                    continue;
                if (chunk.exactDelTrie != null)
                    applyExactDelTrieToRow(chunk, chunk.pkPrefix(pkOss50), row);
                chunk.applyOmitted(pkOss50, row);
            }
            for (int i = 0; i < summarizedChunks.size(); i++)
            {
                ReplicaChunk chunk = summarizedChunks.get(i);
                if (!chunk.checkedKeys.isEmpty() && chunk.covers(dk))
                    chunk.applyCheckResults(pkOss50, row);
            }
        }

        private void applyExactDelTrieToRow(ReplicaChunk chunk, byte[] pkPrefix, RowMerge rm)
        {
            byte[] rowKey = pkPrefix.length == 0 ? rm.clusteringPath : TrieReadMergeResolver.concat(pkPrefix, rm.clusteringPath);
            if (!rm.winningLiveness.isEmpty())
            {
                TrieTombstoneMarker.Covering cov = exactCovering(chunk.exactDelTrie, rowKey);
                if (cov != null)
                {
                    byte[][] bounds = resolveExactRangeBounds(chunk.exactDelTrie, pkPrefix, rowKey, cov);
                    rm.applyLivenessDeletion(new DeletionRecord(
                        mapCoveringKind(cov.deletionKind()), cov.markedForDeleteAt(), cov.localDeletionTime(),
                        CellData.NO_TTL, null, bounds[0], bounds[1]));
                }
            }
            for (int i = 0; i < rm.cells.size(); i++)
            {
                CellMerge cm = rm.cells.get(i);
                // The deletion trie of the response uses the replica's column numbering.
                byte[] probeRel = remapCoordCellToReplica(chunk, rm.clusteringPath, cm);
                if (probeRel == null)
                    continue;
                byte[] probeKey = pkPrefix.length == 0 ? probeRel : TrieReadMergeResolver.concat(pkPrefix, probeRel);
                TrieTombstoneMarker.Covering cov = exactCovering(chunk.exactDelTrie, probeKey);
                if (cov != null)
                {
                    byte[][] bounds = resolveExactRangeBounds(chunk.exactDelTrie, pkPrefix, probeKey, cov);
                    cm.applyDeletion(new DeletionRecord(
                        mapCoveringKind(cov.deletionKind()), cov.markedForDeleteAt(), cov.localDeletionTime(),
                        CellData.NO_TTL, null, bounds[0], bounds[1]));
                }
            }
        }

        @Nullable
        private static TrieTombstoneMarker.Covering exactCovering(RangeTrie<TrieTombstoneMarker> exactDelTrie, byte[] key)
        {
            TrieTombstoneMarker state = exactDelTrie.applicableRange(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, key));
            return state != null ? state.applicableToPointForward() : null;
        }

        private byte[][] resolveExactRangeBounds(RangeTrie<TrieTombstoneMarker> exactDelTrie,
                                                 byte[] pkPrefix,
                                                 byte[] probeKey,
                                                 TrieTombstoneMarker.Covering cov)
        {
            if (!readRepairEnabled || cov.deletionKind() != TrieTombstoneMarker.Kind.RANGE)
                return new byte[][]{ null, null };
            byte[][] raw = TrieDeletionCheckExecutor.findRangeBounds(exactDelTrie, probeKey, cov);
            if (raw[0] == null || raw[1] == null)
                return new byte[][]{ null, null };
            if (pkPrefix.length == 0)
                return raw;
            if (!startsWith(raw[0], pkPrefix) || !startsWith(raw[1], pkPrefix)
                || raw[0].length <= pkPrefix.length || raw[1].length <= pkPrefix.length)
            {
                return new byte[][]{ null, null };
            }
            return new byte[][]{
                Arrays.copyOfRange(raw[0], pkPrefix.length, raw[0].length),
                Arrays.copyOfRange(raw[1], pkPrefix.length, raw[1].length)
            };
        }

        private static boolean startsWith(byte[] arr, byte[] prefix)
        {
            if (arr.length < prefix.length)
                return false;
            for (int i = 0; i < prefix.length; i++)
            {
                if (arr[i] != prefix[i])
                    return false;
            }
            return true;
        }

        @Nullable
        private static byte[] remapCoordCellToReplica(ReplicaChunk chunk, byte[] ckPath, CellMerge cm)
        {
            Int2IntHashMap map = cm.isStatic ? chunk.staticMap : chunk.regularMap;
            if (map == null)
                return TrieReadMergeResolver.concat(ckPath, cm.relCellPath);
            int srcIdx = sourceColumnIndex(chunk, map, cm.isStatic, cm.dstColIdx);
            if (srcIdx < 0)
                return null;
            int[] colEnd = new int[1];
            TrieSchemaNormalizer.decodeColumnIndexAndEnd(cm.relCellPath, 0, cm.relCellPath.length, colEnd);
            byte[] srcColBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(srcIdx));
            int tailLen = cm.relCellPath.length - colEnd[0];
            byte[] out = new byte[ckPath.length + srcColBytes.length + tailLen];
            System.arraycopy(ckPath, 0, out, 0, ckPath.length);
            System.arraycopy(srcColBytes, 0, out, ckPath.length, srcColBytes.length);
            System.arraycopy(cm.relCellPath, colEnd[0], out, ckPath.length + srcColBytes.length, tailLen);
            return out;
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
                    throw new AssertionError("Unsupported covering kind: " + kind);
            }
        }

        @Nullable
        private Frontier computeGlobalSafeFrontier()
        {
            Frontier min = null;
            for (int i = 0; i < replicaStates.size(); i++)
            {
                ReplicaState rs = replicaStates.get(i);
                if (rs.globalHasMoreData && rs.globalEffectiveEnd != null)
                {
                    if (min == null || rs.globalEffectiveEnd.compareTo(min) < 0)
                        min = rs.globalEffectiveEnd;
                }
            }
            return min;
        }

        private Map<DecoratedKey, byte[]> computePerPartitionSafeFrontiers()
        {
            Map<DecoratedKey, byte[]> result = new HashMap<>();
            for (int i = 0; i < replicaStates.size(); i++)
            {
                ReplicaState rs = replicaStates.get(i);
                for (Map.Entry<DecoratedKey, byte[]> entry : rs.truncatedPartitions.entrySet())
                {
                    DecoratedKey dk = entry.getKey();
                    byte[] ck = entry.getValue();
                    byte[] existing = result.get(dk);
                    if (existing == null || compareClusteringInQueryOrder(ck, existing) < 0)
                        result.put(dk, ck);
                }
            }
            return result;
        }

        private int compareClusteringInQueryOrder(byte[] a, byte[] b)
        {
            int cmp = compareUnsigned(a, b);
            return reversed ? -cmp : cmp;
        }

        private boolean mayNeedDeletionChecks()
        {
            for (int i = 0; i < summarizedChunks.size(); i++)
            {
                if (!summarizedChunks.get(i).response.deletionSummary.spans.isEmpty())
                    return true;
            }
            return false;
        }

        /// Sends deletion checks for the live entries within `window` that a replica with a summarized deletion
        /// summary didn't return and may have deleted, and records their results in the checked responses.
        private void runStep2Checks(SafeWindow window)
        {
            if (!mayNeedDeletionChecks())
                return;

            Map<ReplicaChunk, List<Step2Target>> pendingByChunk = new HashMap<>();
            walk(new RowVisitor()
            {
                DecoratedKey partitionKey;
                byte[] pkOss50;

                @Override
                public boolean beginPartition(DecoratedKey dk, byte[] pk)
                {
                    partitionKey = dk;
                    pkOss50 = pk;
                    return !window.isAfterGlobalPartition(dk);
                }

                @Override
                public boolean row(RowMerge row)
                {
                    if (window.contains(partitionKey, row.clusteringPath))
                        collectStep2ForRow(partitionKey, pkOss50, row, pendingByChunk);
                    return true;
                }

                @Override
                public void endPartition()
                {
                }
            });

            if (pendingByChunk.isEmpty())
                return;

            int maxBatchEntries = Math.max(1, DatabaseDescriptor.getTrieReadExactTombstoneBudget() * 8);
            int maxBatchBytes = Math.max(1024, DatabaseDescriptor.getTrieReadExactDeletionByteBudget());

            // Refresh peer eligibility before sending Step 2 requests so mid-read downgrades fall back cleanly.
            for (ReplicaChunk chunk : pendingByChunk.keySet())
            {
                if (!TrieReadEligibility.isReplicaEligible(chunk.owner.replica))
                    throw new TrieReadRetryException(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
            }

            List<Step2BatchDispatch> dispatches = new ArrayList<>();
            for (Map.Entry<ReplicaChunk, List<Step2Target>> entry : pendingByChunk.entrySet())
            {
                List<Step2Target> targets = entry.getValue();
                // Sort ascending by fullKey so replica can walk forward monotonically.
                targets.sort((a, b) -> compareUnsigned(a.fullKey, b.fullKey));

                int start = 0;
                while (start < targets.size())
                {
                    int end = start;
                    int estBytes = 0;
                    while (end < targets.size() && (end - start) < maxBatchEntries)
                    {
                        int entryBytes = 16 + targets.get(end).fullKey.length;
                        if (end > start && estBytes + entryBytes > maxBatchBytes)
                            break;
                        estBytes += entryBytes;
                        end++;
                    }
                    dispatches.add(new Step2BatchDispatch(entry.getKey(), targets.subList(start, end)));
                    start = end;
                }
            }

            CountDownLatch latch = CountDownLatch.newCountDownLatch(dispatches.size());
            AtomicReference<TrieDeletionCheckResponse.Status> retryStatus = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicInteger succeeded = new AtomicInteger();

            for (int i = 0; i < dispatches.size(); i++)
            {
                Step2BatchDispatch dispatch = dispatches.get(i);
                Replica replica = dispatch.chunk.owner.replica;
                if (replica.isSelf())
                    continue;
                Message<TrieDeletionCheckRequest> msg = Message.outWithFlag(Verb.TRIE_DELETION_CHECK_REQ, createDeletionCheck(dispatch), MessageFlag.CALL_BACK_ON_FAILURE);
                MessagingService.instance().sendWithCallback(msg, replica.endpoint(), new RequestCallback<TrieDeletionCheckResponse>()
                {
                    @Override
                    public void onResponse(Message<TrieDeletionCheckResponse> response)
                    {
                        dispatch.response = response.payload;
                        if (dispatch.response.status != TrieDeletionCheckResponse.Status.OK)
                            retryStatus.compareAndSet(null, dispatch.response.status);
                        else
                            succeeded.incrementAndGet();
                        latch.decrement();
                    }

                    @Override
                    public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
                    {
                        failure.compareAndSet(null, new ReadFailureException(
                            consistencyLevel, succeeded.get(), dispatches.size(), false,
                            Collections.singletonMap(from, failureReason)));
                        latch.decrement();
                    }

                    @Override
                    public boolean invokeOnFailure()
                    {
                        return true;
                    }
                });
            }
            // This runs on the current thread, while the other replicas do theirs.
            for (int i = 0; i < dispatches.size(); i++)
            {
                Step2BatchDispatch dispatch = dispatches.get(i);
                if (!dispatch.chunk.owner.replica.isSelf())
                    continue;
                try
                {
                    ColumnFamilyStore cfs = Schema.instance.getColumnFamilyStoreInstance(metadata.id);
                    if (cfs != null && !cfs.isReadyToServeData() && !SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
                    {
                        logger.error("Cannot service trie deletion checks while bootstrapping!");
                        failure.compareAndSet(null, new ReadFailureException(
                            consistencyLevel, succeeded.get(), dispatches.size(), false,
                            Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.UNKNOWN)));
                    }
                    else
                    {
                        dispatch.response = cfs == null
                                            ? TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY)
                                            : TrieDeletionCheckExecutor.execute(createDeletionCheck(dispatch), cfs);
                        if (dispatch.response.status != TrieDeletionCheckResponse.Status.OK)
                            retryStatus.compareAndSet(null, dispatch.response.status);
                        else
                            succeeded.incrementAndGet();
                    }
                }
                catch (Throwable t)
                {
                    failure.compareAndSet(null, t);
                }
                finally
                {
                    latch.decrement();
                }
            }

            long remainingNanos = Math.max(1L, deadlineNanos - Clock.Global.nanoTime());
            try
            {
                if (!latch.await(remainingNanos, TimeUnit.NANOSECONDS))
                    throw new ReadTimeoutException(consistencyLevel, succeeded.get(), dispatches.size(), false);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                throw new ReadTimeoutException(consistencyLevel, succeeded.get(), dispatches.size(), false);
            }

            if (retryStatus.get() != null)
                throw new TrieReadRetryException(retryStatus.get());

            if (failure.get() != null)
            {
                Throwable t = failure.get();
                if (t instanceof RuntimeException)
                    throw (RuntimeException) t;
                throw new RuntimeException(t);
            }

            for (int i = 0; i < dispatches.size(); i++)
            {
                Step2BatchDispatch dispatch = dispatches.get(i);
                Map<ByteArrayKey, DeletionRecord> checked = dispatch.chunk.checkedKeys;
                for (int j = 0; j < dispatch.targets.size(); j++)
                    checked.putIfAbsent(new ByteArrayKey(dispatch.targets.get(j).fullKey), null);

                TrieDeletionCheckResponse rsp = dispatch.response;
                if (rsp == null)
                    continue;
                for (int j = 0; j < rsp.results.size(); j++)
                {
                    TrieDeletionCheckResponse.Result res = rsp.results.get(j);
                    ByteArrayKey key = new ByteArrayKey(dispatch.targets.get(res.candidateIndex).fullKey);
                    DeletionRecord del = new DeletionRecord(res.resultKind, res.timestamp, res.localDeletionTime, res.ttl,
                                                            res.valueBytes, res.rangeStartBound, res.rangeEndBound);
                    if (del.supersedes(checked.get(key)))
                        checked.put(key, del);
                }
            }
        }

        private TrieDeletionCheckRequest createDeletionCheck(Step2BatchDispatch dispatch)
        {
            TrieReadResponse.TrieDataResponse rsp = dispatch.chunk.response;
            long remMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - Clock.Global.nanoTime()));
            List<TrieDeletionCheckRequest.Candidate> cands = new ArrayList<>(dispatch.targets.size());
            for (int j = 0; j < dispatch.targets.size(); j++)
            {
                Step2Target t = dispatch.targets.get(j);
                cands.add(new TrieDeletionCheckRequest.Candidate(t.fullKey, t.entryKind, t.minTs));
            }

            int reqFlags = 0;
            if (rsp.isSinglePartition())
                reqFlags |= TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION;
            if (readRepairEnabled)
                reqFlags |= TrieDeletionCheckRequest.FLAG_INCLUDE_REPAIR_DATA;
            boolean describesColumns = !rsp.hasSchemaOf(metadata);
            if (!describesColumns)
                reqFlags |= TrieDeletionCheckRequest.FLAG_SCHEMA_MATCHED;

            return new TrieDeletionCheckRequest(metadata.id,
                                                rsp.tableSchemaVersion(),
                                                rsp.viewGeneration,
                                                rsp.truncateGeneration,
                                                command.nowInSec(),
                                                (int) Math.min(Integer.MAX_VALUE, remMs),
                                                reqFlags,
                                                rsp.singlePartitionKey(),
                                                describesColumns ? columns.names(true) : NO_NAMES,
                                                describesColumns ? columns.indexes(true) : NO_INDEXES,
                                                describesColumns ? columns.names(false) : NO_NAMES,
                                                describesColumns ? columns.indexes(false) : NO_INDEXES,
                                                cands);
        }

        private void collectStep2ForRow(DecoratedKey dk, byte[] pkOss50, RowMerge rm, Map<ReplicaChunk, List<Step2Target>> pendingByChunk)
        {
            if (rm.hasSurvivingLiveness())
            {
                for (int c = 0; c < summarizedChunks.size(); c++)
                {
                    ReplicaChunk chunk = summarizedChunks.get(c);
                    // Narrow Self-Consistency Pruning: skip replica ONLY if it returned a real non-empty live LivenessInfo at this exact row!
                    if (rm.livenessReturnedBy(chunk.owner.index) != null)
                        continue;
                    maybeQueueStep2(chunk, dk, pkOss50, rm.clusteringPath, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS,
                                    rm.winningLiveness.timestamp(), rm.isStatic, pendingByChunk);
                }
            }

            for (int i = 0; i < rm.cells.size(); i++)
            {
                CellMerge cm = rm.cells.get(i);
                if (!cm.isAlive())
                    continue;
                byte[] relCellPath = TrieReadMergeResolver.concat(rm.clusteringPath, cm.relCellPath);
                for (int c = 0; c < summarizedChunks.size(); c++)
                {
                    ReplicaChunk chunk = summarizedChunks.get(c);
                    // Narrow Self-Consistency Pruning: skip replica ONLY if it returned a real live CellData at this exact normalized cell path!
                    if (cm.returnedBy(chunk.owner.index) != null)
                        continue;
                    maybeQueueStep2(chunk, dk, pkOss50, relCellPath, TrieDeletionCheckRequest.ENTRY_KIND_CELL,
                                    cm.winningCell.timestamp(), rm.isStatic, pendingByChunk);
                }
            }
        }

        private void maybeQueueStep2(ReplicaChunk chunk,
                                     DecoratedKey dk,
                                     byte[] pkOss50,
                                     byte[] relKey,
                                     byte entryKind,
                                     long minTs,
                                     boolean isStatic,
                                     Map<ReplicaChunk, List<Step2Target>> pendingByChunk)
        {
            if (!chunk.covers(dk))
                return;

            byte[] probeKey = chunk.isSinglePartition() ? relKey : TrieReadMergeResolver.concat(pkOss50, relKey);
            if (chunk.checkedKeys.containsKey(new ByteArrayKey(probeKey)))
                return;

            if (spansMayDelete(chunk.response.deletionSummary.spans, probeKey, isStatic, minTs))
                pendingByChunk.computeIfAbsent(chunk, k -> new ArrayList<>()).add(new Step2Target(probeKey, entryKind, minTs));
        }

        private static boolean spansMayDelete(List<TrieReadResponse.PotentiallyDeletedSpan> spans,
                                              byte[] probeKey,
                                              boolean isStatic,
                                              long minTs)
        {
            for (int i = 0; i < spans.size(); i++)
            {
                TrieReadResponse.PotentiallyDeletedSpan s = spans.get(i);
                if (s.maxDeletionOrExpiringTs < minTs)
                    continue;
                if (compareUnsigned(probeKey, s.startKey) >= 0 && compareUnsigned(probeKey, s.endKey) <= 0)
                {
                    if (!isStatic || (s.spanFlags & (TrieReadResponse.SPAN_FLAG_STATIC_OR_PARTITION | TrieReadResponse.SPAN_FLAG_HAS_CELL_OR_EXPIRING)) != 0)
                        return true;
                }
            }
            return false;
        }

        /// Reads more rows of the partitions that a replica truncated and that are short of their allowance, of as many of them
        /// as it may take to reach the limit of the read.
        private boolean tryExtendTruncatedPartitions(MergePass pass, SafeWindow window)
        {
            List<DecoratedKey> orderedKeys = new ArrayList<>(window.perPartition.keySet());
            Collections.sort(orderedKeys);

            List<FollowUp> followUps = new ArrayList<>();
            int maxPartitions = RangeCommands.maxConcurrencyFactor(orderedKeys.size());
            int extended = 0;
            // The rows that the read has if all the partitions so far have as many as they are allowed to.
            long expectedRows = pass.totalRows;
            for (int k = 0; k < orderedKeys.size() && extended < maxPartitions && (extended == 0 || expectedRows < rowLimit); k++)
            {
                DecoratedKey dk = orderedKeys.get(k);
                byte[] safePartCk = window.perPartition.get(dk);
                if (window.global != null && new Frontier(dk, safePartCk, reversed).compareTo(window.global) > 0)
                    continue;
                int have = pass.perPartitionCounts.getOrDefault(dk, 0);
                int allowed = command.limits().perPartitionRemainingFor(dk);
                if (have >= allowed)
                    continue;

                int toFetch = Math.max(1, Math.min(Math.max(1, rowLimit - pass.totalRows), allowed - have));
                Clustering<?> lastCk = decodeClustering(metadata, safePartCk);
                ClusteringIndexFilter baseFilter = command instanceof SinglePartitionReadCommand
                                                   ? ((SinglePartitionReadCommand) command).clusteringIndexFilter()
                                                   : ((PartitionRangeReadCommand) command).dataRange().clusteringIndexFilter(dk);
                ReadCommand followUp = SinglePartitionReadCommand.create(
                    metadata,
                    command.nowInSec(),
                    command.columnFilter(),
                    command.rowFilter(),
                    command.limits().forShortReadRetry(toFetch),
                    dk,
                    baseFilter.forPaging(metadata.comparator, lastCk, false));
                if (command.isTrackingWarnings())
                    followUp.trackWarnings();

                int before = followUps.size();
                for (int i = 0; i < replicaStates.size(); i++)
                {
                    ReplicaState rs = replicaStates.get(i);
                    if (Arrays.equals(rs.truncatedPartitions.get(dk), safePartCk))
                        followUps.add(new FollowUp(rs, followUp, dk, safePartCk));
                }
                if (followUps.size() == before)
                    continue;
                ++extended;
                expectedRows += toFetch;
            }
            fetch(followUps);
            return !followUps.isEmpty();
        }

        /// Sends the given reads and waits for all of them, to add their responses to those of their replicas.
        private void fetch(List<FollowUp> followUps)
        {
            int ingested = 0;
            try
            {
                // The one of this node can run on the current thread, so it starts after the others.
                for (int pass = 0; pass < 2; pass++)
                {
                    for (int i = 0; i < followUps.size(); i++)
                    {
                        FollowUp followUp = followUps.get(i);
                        Replica replica = followUp.state.replica;
                        if (replica.isSelf() != (pass == 1))
                            continue;
                        if (!TrieReadEligibility.isReplicaEligible(replica))
                            throw new TrieReadRetryException(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
                        followUp.read = followUpFetcher.start(replica, followUp.command, remainingNanos());
                    }
                }
                while (ingested < followUps.size())
                {
                    FollowUp followUp = followUps.get(ingested);
                    remainingNanos();
                    TrieReadResponse.TrieDataResponse rsp = followUp.read.await();
                    ++ingested;
                    if (followUp.partition == null)
                        addGlobalFollowUp(followUp.state, rsp);
                    else
                        addPartitionFollowUp(followUp, rsp);
                }
            }
            catch (Throwable t)
            {
                for (int i = ingested; i < followUps.size(); i++)
                {
                    if (followUps.get(i).read != null)
                        followUps.get(i).read.cancel();
                }
                throw t;
            }
        }

        private long remainingNanos()
        {
            long remaining = deadlineNanos - Clock.Global.nanoTime();
            if (remaining <= 0)
                throw new ReadTimeoutException(consistencyLevel, replicaStates.size(), replicaStates.size(), true);
            return remaining;
        }

        private void addPartitionFollowUp(FollowUp followUp, TrieReadResponse.TrieDataResponse rsp)
        {
            ReplicaState rs = followUp.state;
            ingestResponse(rs, rsp, true, false, followUp.partition);
            byte[] newCk = rs.truncatedPartitions.get(followUp.partition);
            if (newCk != null && compareClusteringInQueryOrder(newCk, followUp.after) <= 0)
                rs.truncatedPartitions.remove(followUp.partition);
        }

        private void addGlobalFollowUp(ReplicaState rs, TrieReadResponse.TrieDataResponse rsp)
        {
            Frontier prevEnd = rs.globalEffectiveEnd;
            ingestResponse(rs, rsp, true, true, null);
            if (rs.globalHasMoreData && rs.globalEffectiveEnd != null && rs.globalEffectiveEnd.compareTo(prevEnd) <= 0)
            {
                rs.globalHasMoreData = false;
                rs.globalEffectiveEnd = null;
            }
        }

        private boolean tryExtendGlobalFrontier(@Nullable Frontier globalSafeFrontier)
        {
            if (globalSafeFrontier == null)
                return false;

            boolean extendedAny = false;
            List<FollowUp> followUps = new ArrayList<>(replicaStates.size());
            Clustering<?> lastCk = TrieBackedPartition.isStaticClusteringPath(globalSafeFrontier.clustering, 0, globalSafeFrontier.clustering.length)
                                   ? null
                                   : decodeClustering(metadata, globalSafeFrontier.clustering);

            for (int i = 0; i < replicaStates.size(); i++)
            {
                ReplicaState rs = replicaStates.get(i);
                if (!rs.globalHasMoreData || rs.globalEffectiveEnd == null || rs.globalEffectiveEnd.compareTo(globalSafeFrontier) != 0)
                    continue;

                ReadCommand followUp;
                if (singlePartition)
                {
                    SinglePartitionReadCommand sp = (SinglePartitionReadCommand) command;
                    ClusteringIndexFilter nextFilter = lastCk == null
                                                       ? sp.clusteringIndexFilter()
                                                       : sp.clusteringIndexFilter().forPaging(metadata.comparator, lastCk, false);
                    followUp = SinglePartitionReadCommand.create(
                        metadata,
                        command.nowInSec(),
                        command.columnFilter(),
                        command.rowFilter(),
                        command.limits().forShortReadRetry(Math.max(1, rowLimit)),
                        sp.partitionKey(),
                        nextFilter);
                }
                else
                {
                    PartitionRangeReadCommand pr = (PartitionRangeReadCommand) command;
                    DataRange nextRange;
                    if (lastCk != null)
                    {
                        AbstractBounds<PartitionPosition> fromFrontierPk = inclusiveFromPartition(pr.dataRange().keyRange(), globalSafeFrontier.pk);
                        if (fromFrontierPk == null)
                        {
                            rs.globalHasMoreData = false;
                            rs.globalEffectiveEnd = null;
                            extendedAny = true;
                            continue;
                        }
                        nextRange = pr.dataRange().forPaging(fromFrontierPk, metadata.comparator, lastCk, false);
                    }
                    else
                    {
                        AbstractBounds<PartitionPosition> afterPk = strictlyAfterPartition(pr.dataRange().keyRange(), globalSafeFrontier.pk);
                        if (afterPk == null)
                        {
                            rs.globalHasMoreData = false;
                            rs.globalEffectiveEnd = null;
                            extendedAny = true;
                            continue;
                        }
                        nextRange = pr.dataRange().forSubRange(afterPk);
                    }
                    followUp = pr.withUpdatedLimitsAndDataRange(command.limits().forShortReadRetry(Math.max(1, rowLimit)), nextRange);
                }
                if (command.isTrackingWarnings())
                    followUp.trackWarnings();
                followUps.add(new FollowUp(rs, followUp, null, null));
            }
            fetch(followUps);
            return extendedAny || !followUps.isEmpty();
        }

        @Nullable
        private static AbstractBounds<PartitionPosition> inclusiveFromPartition(AbstractBounds<PartitionPosition> orig, DecoratedKey pk)
        {
            PartitionPosition right = orig.right;
            boolean incRight = orig instanceof Bounds || orig instanceof Range;
            if (!right.isMinimum())
            {
                int cmp = pk.compareTo(right);
                if (incRight ? cmp > 0 : cmp >= 0)
                    return null;
            }
            return incRight ? new Bounds<>(pk, right) : new IncludingExcludingBounds<>(pk, right);
        }

        @Nullable
        private static AbstractBounds<PartitionPosition> strictlyAfterPartition(AbstractBounds<PartitionPosition> orig, DecoratedKey lastPk)
        {
            PartitionPosition right = orig.right;
            if (!right.isMinimum() && lastPk.compareTo(right) >= 0)
                return null;
            boolean incRight = orig instanceof Bounds || orig instanceof Range;
            if (incRight)
                return new Range<>(lastPk, right);
            return new ExcludingBounds<>(lastPk, right);
        }

        /// The lowest timestamp, local deletion time and TTL of the live data of all non-empty responses, which the
        /// merged data is encoded against.
        private EncodingStats inputStats()
        {
            EncodingStats.Collector collector = new EncodingStats.Collector();
            for (int r = 0; r < replicaStates.size(); r++)
            {
                List<ReplicaChunk> chunks = replicaStates.get(r).chunks;
                for (int c = 0; c < chunks.size(); c++)
                {
                    ReplicaChunk chunk = chunks.get(c);
                    if (!chunk.hasLiveTrie())
                        continue;
                    EncodingStats stats = chunk.response.liveEncodingStats;
                    if (stats.minTimestamp != EncodingStats.NO_STATS.minTimestamp)
                        collector.updateTimestamp(stats.minTimestamp);
                    if (stats.minLocalDeletionTime != EncodingStats.NO_STATS.minLocalDeletionTime)
                        collector.updateLocalDeletionTime(stats.minLocalDeletionTime);
                    if (stats.minTTL != EncodingStats.NO_STATS.minTTL)
                        collector.updateTTL(stats.minTTL);
                }
            }
            return collector.get();
        }

        /// Counts the rows of the merged data within the safe window against the limits of the read, writes those
        /// it keeps to the merged live trie, and collects the read repairs of every row within the window.
        private final class MergePass implements RowVisitor
        {
            final SafeWindow window;
            @Nullable
            final TrieReadRepairDiffBuilder repair;
            final boolean selectsFullPartition = command.selectsFullPartition();

            int totalRows;
            long totalBytes;
            boolean limitSatisfied;
            boolean hasMoreAfterWindow;
            @Nullable
            DecoratedKey lastPk;
            @Nullable
            byte[] lastClustering;
            final List<TrieReadResponse.TruncatedPartition> truncatedPartitions = new ArrayList<>();
            final Map<DecoratedKey, Integer> perPartitionCounts = new HashMap<>();
            /// No further rows are counted once the limits are reached or a partition has to be extended first.
            boolean windowClosed;

            DecoratedKey partitionKey;
            byte[] outputPrefix;
            int perPartitionLimit;
            boolean isContinuation;
            boolean partitionDone;
            @Nullable
            RowMerge staticRow;
            int kept;
            @Nullable
            byte[] lastKept;
            boolean headerWritten;
            /// The rows kept in a reversed read, written in key order when the partition ends.
            final List<RowMerge> keptReversed = new ArrayList<>();

            @Nullable
            private TrieLiveSink.StreamingSink sink;
            private boolean hasStaticRow;
            private byte[] keyBuffer = new byte[64];

            MergePass(SafeWindow window)
            {
                this.window = window;
                this.repair = readRepairEnabled
                              ? new TrieReadRepairDiffBuilder(command, metadata, requestTime, columns, replicaStates, window, singlePartition)
                              : null;
            }

            /// A limit in bytes has to be reached by the data size of the rows, or the pager takes them for the last ones.
            private long sizeOf(RowMerge row)
            {
                return bytesLimit != DataLimits.NO_LIMIT ? row.liveDataSize(metadata, columns) : row.liveEncodedSize();
            }

            private boolean atLimit()
            {
                return totalRows >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && totalBytes >= bytesLimit);
            }

            @Override
            public boolean beginPartition(DecoratedKey dk, byte[] pkOss50)
            {
                if (window.isAfterGlobalPartition(dk))
                    return false;
                partitionKey = dk;
                outputPrefix = singlePartition ? EMPTY_BYTES : pkOss50;
                staticRow = null;
                kept = 0;
                lastKept = null;
                headerWritten = false;
                partitionDone = false;
                keptReversed.clear();
                perPartitionLimit = command.limits().perPartitionRemainingFor(dk);
                isContinuation = command.limits().isContinuationPartition(dk);
                return !limitSatisfied || repair != null;
            }

            @Override
            public boolean row(RowMerge row)
            {
                if (!window.contains(partitionKey, row.clusteringPath))
                    return true;
                if (repair != null)
                    repair.collectRowRepairs(partitionKey, row);
                if (windowClosed)
                {
                    // It tells whether this partition has to be extended too.
                    if (!row.isStatic && kept < perPartitionLimit && row.isRowLive())
                        ++kept;
                    return true;
                }
                if (row.isStatic)
                {
                    if (row.isRowLive())
                        staticRow = row;
                    return true;
                }
                if (partitionDone || perPartitionLimit <= 0 || !row.isRowLive())
                    return true;

                // A reversed read has yet to see the static row, which comes last.
                if (atLimit())
                {
                    limitSatisfied = true;
                    hasMoreAfterWindow = true;
                    partitionDone = true;
                    return repair != null || reversed;
                }
                if (kept >= perPartitionLimit)
                {
                    truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(partitionKey.getKey(), lastKept));
                    partitionDone = true;
                    if (singlePartition)
                    {
                        limitSatisfied = true;
                        hasMoreAfterWindow = true;
                    }
                    // Continue walking multi-partition range reads; single-partition forward reads without
                    // repair can stop immediately.
                    return !singlePartition || repair != null || reversed;
                }

                ++kept;
                ++totalRows;
                totalBytes += sizeOf(row);
                lastPk = partitionKey;
                lastClustering = row.clusteringPath;
                lastKept = row.clusteringPath;
                if (reversed)
                {
                    keptReversed.add(row);
                }
                else
                {
                    writeHeader();
                    writeRow(row);
                }
                return true;
            }

            @Override
            public void endPartition()
            {
                if (windowClosed)
                {
                    perPartitionCounts.put(partitionKey, kept);
                    return;
                }
                if (atLimit() || (singlePartition && kept >= perPartitionLimit))
                {
                    writeKeptReversed();
                    perPartitionCounts.put(partitionKey, kept);
                    limitSatisfied = true;
                    windowClosed = true;
                    return;
                }
                // A partition truncated by PER PARTITION LIMIT that is still short of its allowance is extended before
                // any later partition is counted.
                if (window.perPartition.containsKey(partitionKey) && kept < perPartitionLimit)
                {
                    writeKeptReversed();
                    perPartitionCounts.put(partitionKey, kept);
                    windowClosed = true;
                    return;
                }

                if (kept > 0)
                {
                    writeKeptReversed();
                    perPartitionCounts.put(partitionKey, kept);
                }
                else if (staticRow != null && selectsFullPartition && !isContinuation && perPartitionLimit > 0)
                {
                    // Do not finalize a static-only partition while any replica still has unchecked regular rows in it.
                    Frontier global = window.global;
                    boolean partitionExhausted =
                        !window.perPartition.containsKey(partitionKey)
                        && (global == null
                            || partitionKey.compareTo(global.pk) < 0
                            || (partitionKey.equals(global.pk)
                                && TrieBackedPartition.isStaticClusteringPath(global.clustering, 0, global.clustering.length)));
                    if (!partitionExhausted)
                    {
                        perPartitionCounts.put(partitionKey, 0);
                        windowClosed = true;
                        return;
                    }
                    writeHeader();
                    ++totalRows;
                    totalBytes += sizeOf(staticRow);
                    lastPk = partitionKey;
                    lastClustering = STATIC_CLUSTERING_BYTES;
                    perPartitionCounts.put(partitionKey, 1);
                }
                else
                {
                    perPartitionCounts.put(partitionKey, 0);
                }

                if (atLimit() || (singlePartition && kept >= perPartitionLimit))
                {
                    limitSatisfied = true;
                    windowClosed = true;
                }
            }

            private void writeKeptReversed()
            {
                if (keptReversed.isEmpty())
                    return;
                writeHeader();
                for (int i = keptReversed.size() - 1; i >= 0; i--)
                    writeRow(keptReversed.get(i));
            }

            private void writeHeader()
            {
                if (headerWritten)
                    return;
                headerWritten = true;
                add(setKey(outputPrefix, EMPTY_BYTES), TrieBackedPartition.PARTITION_MARKER);
                if (staticRow != null)
                {
                    writeRow(staticRow);
                    hasStaticRow = true;
                }
            }

            private void writeRow(RowMerge row)
            {
                int rowLength = setKey(outputPrefix, row.clusteringPath);
                add(rowLength, row.hasSurvivingLiveness() ? row.winningLiveness : LivenessInfo.EMPTY);
                byte[] lastComplex = null;
                for (int i = 0; i < row.cells.size(); i++)
                {
                    CellMerge cm = row.cells.get(i);
                    if (!cm.isAlive())
                        continue;
                    if (cm.complexColPath != null && cm.complexColPath != lastComplex)
                    {
                        add(appendKey(rowLength, cm.complexColPath), TrieBackedRow.COMPLEX_COLUMN_MARKER);
                        lastComplex = cm.complexColPath;
                    }
                    add(appendKey(rowLength, cm.relCellPath), cm.winningCell);
                }
            }

            private int setKey(byte[] prefix, byte[] suffix)
            {
                ensureKeyCapacity(prefix.length + suffix.length);
                System.arraycopy(prefix, 0, keyBuffer, 0, prefix.length);
                System.arraycopy(suffix, 0, keyBuffer, prefix.length, suffix.length);
                return prefix.length + suffix.length;
            }

            private int appendKey(int length, byte[] suffix)
            {
                ensureKeyCapacity(length + suffix.length);
                System.arraycopy(suffix, 0, keyBuffer, length, suffix.length);
                return length + suffix.length;
            }

            private void ensureKeyCapacity(int length)
            {
                if (keyBuffer.length < length)
                    keyBuffer = Arrays.copyOf(keyBuffer, Math.max(length, keyBuffer.length * 2));
            }

            private void add(int keyLength, Object content)
            {
                if (sink == null)
                    sink = TrieLiveSink.streaming(metadata, inputStats());
                sink.put(null, keyBuffer, keyLength, content, content instanceof CellData);
            }

            ResolvedRead finish(boolean hasMore)
            {
                TrieBlockingReadRepair pendingRepair = null;
                RefCountedTrieBuffer liveTrieBuf = RefCountedTrieBuffer.EMPTY;
                try
                {
                    if (repair != null)
                        pendingRepair = repair.build();

                    long liveRoot = 0L;
                    EncodingStats liveStats = EncodingStats.NO_STATS;
                    if (sink != null)
                    {
                        TrieLiveSink.FinishedTrie finished = sink.finishData();
                        sink.close();
                        sink = null;
                        liveTrieBuf = finished.buffer;
                        liveRoot = finished.rootPos;
                        liveStats = finished.encodingStats;
                    }

                    int flags = TrieReadResponse.FLAG_SCHEMA_MATCHED;
                    if (hasStaticRow)
                        flags |= TrieReadResponse.FLAG_HAS_STATIC_ROW;
                    if (singlePartition)
                        flags |= TrieReadResponse.FLAG_SINGLE_PARTITION;
                    if (reversed)
                        flags |= TrieReadResponse.FLAG_REVERSED;
                    if (hasMore)
                        flags |= TrieReadResponse.FLAG_HAS_MORE_DATA;

                    ByteBuffer singlePk = singlePartition ? ((SinglePartitionReadCommand) command).partitionKey().getKey() : null;
                    TrieReadResponse.TrieDataResponse response =
                        TrieReadResponse.TrieDataResponse.builder()
                                                         .flags(flags)
                                                         .tableSchemaVersion(TrieReadMergeResolver.tableSchemaVersion(metadata))
                                                         .generations(0L, 0L)
                                                         .rowCount(totalRows)
                                                         .logicalLiveDataSize(totalBytes)
                                                         .singlePartitionKey(singlePk)
                                                         .lastRow(!singlePartition && lastPk != null ? lastPk.getKey() : null, lastClustering)
                                                         .truncatedPartitions(truncatedPartitions)
                                                         .liveEncodingStats(liveStats)
                                                         .liveTrie(liveTrieBuf, liveRoot)
                                                         .deletionSummary(TrieReadResponse.DeletionSummary.summarized(Collections.emptyList()))
                                                         .metadata(metadata)
                                                         .build();
                    return new ResolvedRead(response, pendingRepair);
                }
                catch (Throwable t)
                {
                    liveTrieBuf.release();
                    throw t;
                }
                finally
                {
                    discard();
                }
            }

            void discard()
            {
                if (sink != null)
                {
                    sink.close();
                    sink = null;
                }
            }
        }
    }
}
