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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.OnDiskRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.memory.BufferPools;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Coordinator multi-replica trie resolver.
///
/// Normalizes replica column numbering to the coordinator schema, reconciles live tries with exact deletion
/// summaries and bounded follow-up deletion checks, extends short reads within the safe coverage window, and
/// dispatches blocking trie read repairs before returning the merged response.
public final class TrieDataResolver
{
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] STATIC_CLUSTERING_BYTES = new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE };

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

    @FunctionalInterface
    public interface FollowUpFetcher
    {
        TrieReadResponse.TrieDataResponse fetch(Replica replica, ReadCommand followUpCommand, long remainingNanos);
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

    public static TrieReadResponse.TrieDataResponse resolve(ReadCommand command,
                                                            TableMetadata metadata,
                                                            ConsistencyLevel consistencyLevel,
                                                            Dispatcher.RequestTime requestTime,
                                                            List<ReplicaResponse> initialResponses,
                                                            FollowUpFetcher followUpFetcher)
    {
        ResolvedRead resolved = resolveWithDeferredRepair(command, metadata, consistencyLevel, requestTime, initialResponses, followUpFetcher);
        if (resolved.pendingRepair != null)
        {
            try
            {
                resolved.pendingRepair.sendAndAwaitWrites();
            }
            catch (Throwable t)
            {
                resolved.response.release();
                throw t;
            }
        }
        return resolved.response;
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

    private static final class ByteArrayKey implements Comparable<ByteArrayKey>
    {
        final byte[] bytes;
        private final int hash;

        ByteArrayKey(byte[] bytes)
        {
            this.bytes = bytes;
            this.hash = Arrays.hashCode(bytes);
        }

        @Override
        public int compareTo(ByteArrayKey o)
        {
            return compareUnsigned(this.bytes, o.bytes);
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

    private static int compareUnsigned(byte[] a, byte[] b)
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

    private static final class Frontier implements Comparable<Frontier>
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

    private static final class DeletionRecord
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

    private static final class CellMerge
    {
        final byte[] relCellPath;
        final int dstColIdx;
        @Nullable
        final byte[] complexColPath;
        final boolean isStatic;
        final boolean queried;
        @Nullable
        CellData<?, ?> winningCell;
        final boolean[] replicaHasRealLive;
        final CellData<?, ?>[] replicaCell;
        @Nullable
        DeletionRecord maxDeletion;

        CellMerge(byte[] relCellPath, int dstColIdx, @Nullable byte[] complexColPath, boolean isStatic, boolean queried, int replicaCount)
        {
            this.relCellPath = relCellPath;
            this.dstColIdx = dstColIdx;
            this.complexColPath = complexColPath;
            this.isStatic = isStatic;
            this.queried = queried;
            this.replicaHasRealLive = new boolean[replicaCount];
            this.replicaCell = new CellData<?, ?>[replicaCount];
        }

        void mergeFromReplica(int replicaIdx, CellData<?, ?> cell)
        {
            replicaHasRealLive[replicaIdx] = true;
            replicaCell[replicaIdx] = replicaCell[replicaIdx] == null
                                      ? cell
                                      : Cells.<CellData>reconcile(replicaCell[replicaIdx], cell);
            winningCell = winningCell == null
                          ? cell
                          : Cells.<CellData>reconcile(winningCell, cell);
        }

        boolean isDeleted()
        {
            if (winningCell == null || maxDeletion == null)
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
            return winningCell != null && !isDeleted();
        }

        void applyDeletion(DeletionRecord del)
        {
            if (del.supersedes(maxDeletion))
                maxDeletion = del;
        }
    }

    private static final class RowMerge
    {
        final byte[] clusteringPath;
        final boolean isStatic;
        LivenessInfo winningLiveness = LivenessInfo.EMPTY;
        final boolean[] replicaHasRealLiveness;
        final LivenessInfo[] replicaLiveness;
        @Nullable
        DeletionRecord maxLivenessDel;
        final TreeMap<ByteArrayKey, CellMerge> cells = new TreeMap<>();

        RowMerge(byte[] clusteringPath, boolean isStatic, int replicaCount)
        {
            this.clusteringPath = clusteringPath;
            this.isStatic = isStatic;
            this.replicaHasRealLiveness = new boolean[replicaCount];
            this.replicaLiveness = new LivenessInfo[replicaCount];
        }

        void mergeLivenessFromReplica(int replicaIdx, LivenessInfo info)
        {
            if (info.isEmpty())
                return;
            replicaHasRealLiveness[replicaIdx] = true;
            replicaLiveness[replicaIdx] = replicaLiveness[replicaIdx] == null
                                          ? info
                                          : LivenessInfo.merge(replicaLiveness[replicaIdx], info);
            winningLiveness = winningLiveness.isEmpty()
                              ? info
                              : LivenessInfo.merge(winningLiveness, info);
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
            for (CellMerge cm : cells.values())
            {
                if (cm.isAlive())
                    return true;
            }
            return false;
        }

        long liveLogicalBytes()
        {
            long bytes = clusteringPath.length;
            if (hasSurvivingLiveness())
                bytes += winningLiveness.dataSize();
            for (CellMerge cm : cells.values())
            {
                if (cm.isAlive())
                    bytes += cm.winningCell.dataSizeWithoutPath()
                             + (cm.complexColPath != null ? (cm.relCellPath.length - cm.complexColPath.length) : 0);
            }
            return bytes;
        }
    }

    private static final class PartitionMerge
    {
        final DecoratedKey key;
        final byte[] pkOss50;
        @Nullable
        RowMerge staticRow;
        final TreeMap<ByteArrayKey, RowMerge> regularRows;

        PartitionMerge(DecoratedKey key, byte[] pkOss50, boolean reversed)
        {
            this.key = key;
            this.pkOss50 = pkOss50;
            this.regularRows = new TreeMap<>(reversed ? Comparator.<ByteArrayKey>reverseOrder() : Comparator.<ByteArrayKey>naturalOrder());
        }
    }

    private static final class ReplicaChunk
    {
        final TrieReadResponse.TrieDataResponse response;
        @Nullable
        final Int2IntHashMap staticMap;
        @Nullable
        final Int2IntHashMap regularMap;
        @Nullable
        final RangeTrie<TrieTombstoneMarker> exactDelTrie;
        final List<TrieReadResponse.OmittedLiveEntry> exactOmitted;
        final Set<ByteArrayKey> checkedStep2Keys = new HashSet<>();

        ReplicaChunk(TrieReadResponse.TrieDataResponse response,
                     @Nullable Int2IntHashMap staticMap,
                     @Nullable Int2IntHashMap regularMap,
                     @Nullable RangeTrie<TrieTombstoneMarker> exactDelTrie,
                     List<TrieReadResponse.OmittedLiveEntry> exactOmitted)
        {
            this.response = response;
            this.staticMap = staticMap;
            this.regularMap = regularMap;
            this.exactDelTrie = exactDelTrie;
            this.exactOmitted = exactOmitted;
        }
    }

    private static final class ReplicaState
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
    }

    private static final class Step2Target
    {
        final byte[] fullKey;
        final byte entryKind;
        final long minTs;
        final RowMerge row;
        @Nullable
        final CellMerge cell;

        Step2Target(byte[] fullKey, byte entryKind, long minTs, RowMerge row, @Nullable CellMerge cell)
        {
            this.fullKey = fullKey;
            this.entryKind = entryKind;
            this.minTs = minTs;
            this.row = row;
            this.cell = cell;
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

        final ColumnMetadata[] staticByIdx;
        final ColumnMetadata[] regularByIdx;
        final ByteBuffer[] coordStaticNames;
        final int[] coordStaticIndexes;
        final ByteBuffer[] coordRegularNames;
        final int[] coordRegularIndexes;

        final List<ReplicaState> replicaStates;
        final TreeMap<DecoratedKey, PartitionMerge> partitions = new TreeMap<>();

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

            this.staticByIdx = toArray(metadata.regularAndStaticColumns().statics);
            this.regularByIdx = toArray(metadata.regularAndStaticColumns().regulars);
            this.coordStaticNames = new ByteBuffer[staticByIdx.length];
            this.coordStaticIndexes = new int[staticByIdx.length];
            for (int i = 0; i < staticByIdx.length; i++)
            {
                coordStaticNames[i] = staticByIdx[i].name.bytes;
                coordStaticIndexes[i] = i;
            }
            this.coordRegularNames = new ByteBuffer[regularByIdx.length];
            this.coordRegularIndexes = new int[regularByIdx.length];
            for (int i = 0; i < regularByIdx.length; i++)
            {
                coordRegularNames[i] = regularByIdx[i].name.bytes;
                coordRegularIndexes[i] = i;
            }

            this.replicaStates = new ArrayList<>(initialResponses.size());
            for (int i = 0; i < initialResponses.size(); i++)
                replicaStates.add(new ReplicaState(i, initialResponses.get(i).replica));
            try
            {
                for (int i = 0; i < initialResponses.size(); i++)
                    ingestResponse(replicaStates.get(i), initialResponses.get(i).response, true, null);
            }
            finally
            {
                for (int i = 0; i < initialResponses.size(); i++)
                    initialResponses.get(i).response.release();
            }
        }

        private static ColumnMetadata[] toArray(Columns cols)
        {
            ColumnMetadata[] arr = new ColumnMetadata[cols.size()];
            int i = 0;
            for (ColumnMetadata c : cols)
                arr[i++] = c;
            return arr;
        }

        ResolvedRead run()
        {
            while (true)
            {
                if (Clock.Global.nanoTime() >= deadlineNanos)
                    throw new ReadTimeoutException(consistencyLevel, replicaStates.size(), replicaStates.size(), true);

                // 1. Apply all EXACT deletions & EXACT omitted entries across all ingested chunks to all merged live entries.
                applyAllExactDeletions();

                // 2. Compute global and per-partition safe coverage frontiers.
                Frontier globalSafeFrontier = computeGlobalSafeFrontier();
                Map<DecoratedKey, byte[]> perPartSafeFrontiers = computePerPartitionSafeFrontiers();

                // 3. Run Narrow Self-Consistency Pruning + Step 2 deletion checks for surviving live entries inside the safe window.
                runStep2Checks(globalSafeFrontier, perPartSafeFrontiers);

                // 4. Count finalized rows strictly within the safe coverage window.
                FinalizedWindow window = computeFinalizedWindow(globalSafeFrontier, perPartSafeFrontiers);
                if (window.limitSatisfied)
                {
                    TrieBlockingReadRepair repair = buildBlockingReadRepair(globalSafeFrontier, perPartSafeFrontiers);
                    return new ResolvedRead(buildMergedResponse(window, hasAnyRemainingData(window, globalSafeFrontier, perPartSafeFrontiers)), repair);
                }

                // 5. Coverage-Window SRP: check independent per-partition truncation first, then global truncation.
                if (tryExtendTruncatedPartition(window, globalSafeFrontier, perPartSafeFrontiers))
                    continue;
                if (tryExtendGlobalFrontier(globalSafeFrontier))
                    continue;

                // No replica has more data: finalize everything we have.
                TrieBlockingReadRepair repair = buildBlockingReadRepair(globalSafeFrontier, perPartSafeFrontiers);
                return new ResolvedRead(buildMergedResponse(window, false), repair);
            }
        }

        private void ingestResponse(ReplicaState rs,
                                    TrieReadResponse.TrieDataResponse rsp,
                                    boolean updatesGlobalFrontier,
                                    @Nullable DecoratedKey perPartitionFollowUpKey)
        {
            try
            {
                Int2IntHashMap staticMap = TrieReadMergeResolver.buildColumnIndexRemap(
                    rsp.staticColumnNames, rsp.staticColumnIndexes, metadata.regularAndStaticColumns().statics);
                Int2IntHashMap regularMap = TrieReadMergeResolver.buildColumnIndexRemap(
                    rsp.regularColumnNames, rsp.regularColumnIndexes, metadata.regularAndStaticColumns().regulars);

                RangeTrie<TrieTombstoneMarker> exactDelTrie = null;
                List<TrieReadResponse.OmittedLiveEntry> exactOmitted = new ArrayList<>();
                if (rsp.summaryMode() == TrieSummaryMode.EXACT)
                {
                    TrieReadResponse.DeletionSummary sum = rsp.deletionSummary;
                    if (sum.exactDeletionTrieBytes.length > 0 && sum.exactDeletionRootPos > 0)
                    {
                        SerializationHeader delHeader = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), sum.deletionEncodingStats);
                        exactDelTrie = OnDiskRangeTrie.open(ByteBuffer.wrap(sum.exactDeletionTrieBytes),
                                                            new TrieTableSerDe.MarkerSerDe(delHeader),
                                                            TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                            sum.exactDeletionRootPos);
                    }
                    if (sum.exactOmittedLiveEntriesBytes.length > 0)
                    {
                        try
                        {
                            exactOmitted = TrieReadResponse.OmittedLiveEntry.decodeAll(sum.exactOmittedLiveEntriesBytes, sum.deletionEncodingStats);
                        }
                        catch (IOException e)
                        {
                            throw new IllegalStateException("Failed decoding exact omitted entries", e);
                        }
                    }
                }

                ReplicaChunk chunk = new ReplicaChunk(rsp, staticMap, regularMap, exactDelTrie, exactOmitted);
                rs.chunks.add(chunk);

                // Update frontier tracking.
                if (updatesGlobalFrontier)
                {
                    if (rsp.hasMoreData() && rsp.rowCount > 0 && rsp.lastClusteringPath != null)
                    {
                        DecoratedKey lastPk = rsp.isSinglePartition()
                                              ? metadata.partitioner.decorateKey(rsp.singlePartitionKey)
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

                // Decode and merge live trie entries into coordinator partitions map, then release any pooled live buffer.
                if (rsp.liveTrieLength() == 0 || rsp.liveTrieRootPos <= 0)
                    return;

                SerializationHeader liveHeader = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), rsp.liveEncodingStats);
                DeserializationHelper desHelper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
                Trie<Object> liveTrie = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                                        new TrieTableSerDe.ContentSerDe(liveHeader, desHelper, false),
                                                        TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                        false,
                                                        rsp.liveTrieRootPos);

                if (rsp.isSinglePartition())
                {
                    DecoratedKey dk = metadata.partitioner.decorateKey(rsp.singlePartitionKey);
                    ingestSinglePartitionLiveTrie(rs.index, dk, liveTrie, staticMap, regularMap);
                }
                else
                {
                    List<byte[]> pkPrefixes = new ArrayList<>();
                    try (Cursor<Object> cursor = liveTrie.cursor(Direction.FORWARD))
                    {
                        TriePathReconstructor path = new TriePathReconstructor();
                        long pos = cursor.getPositionAndAssertFresh();
                        while (true)
                        {
                            Object content = BasicCursor.content(cursor, pos);
                            if (TrieBackedPartition.isPartitionBoundary(content))
                            {
                                pkPrefixes.add(Arrays.copyOf(path.keyBytes, path.keyPos));
                                long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                                if (Cursor.isExhausted(next))
                                    break;
                                TrieReadMergeResolver.advancePath(path, pos, next);
                                pos = next;
                                continue;
                            }
                            long next = cursor.advanceMultiple(path);
                            if (Cursor.isExhausted(next))
                                break;
                            TrieReadMergeResolver.advancePath(path, pos, next);
                            pos = next;
                        }
                    }
                    for (int i = 0; i < pkPrefixes.size(); i++)
                    {
                        byte[] pkPrefix = pkPrefixes.get(i);
                        ByteComparable pkBc = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkPrefix);
                        DecoratedKey dk = BufferDecoratedKey.fromByteComparable(pkBc, TrieBackedPartition.BYTE_COMPARABLE_VERSION, metadata.partitioner);
                        Trie<Object> tail = liveTrie.tailTrie(pkBc);
                        if (tail != null)
                            ingestSinglePartitionLiveTrie(rs.index, dk, tail, staticMap, regularMap);
                    }
                }
            }
            finally
            {
                rsp.release();
            }
        }

        private void ingestSinglePartitionLiveTrie(int replicaIdx,
                                                   DecoratedKey dk,
                                                   Trie<Object> partTrie,
                                                   @Nullable Int2IntHashMap staticMap,
                                                   @Nullable Int2IntHashMap regularMap)
        {
            PartitionMerge pm = partitions.computeIfAbsent(dk, k -> new PartitionMerge(k, TrieReadMergeResolver.toOss50Bytes(k), reversed));

            try (Cursor<Object> cursor = partTrie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                while (true)
                {
                    Object content = BasicCursor.content(cursor, pos);
                    if (path.keyPos > 0)
                    {
                        if (content instanceof LivenessInfo)
                        {
                            byte[] ckBytes = Arrays.copyOf(path.keyBytes, path.keyPos);
                            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(ckBytes, 0, ckBytes.length);
                            RowMerge rm = getOrCreateRow(pm, ckBytes, isStatic);
                            rm.mergeLivenessFromReplica(replicaIdx, (LivenessInfo) content);
                        }
                        else if (content instanceof CellData)
                        {
                            byte[] relPath = Arrays.copyOf(path.keyBytes, path.keyPos);
                            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(relPath, 0, relPath.length);
                            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(relPath, relPath.length, metadata);
                            if (rowEnd > 0 && rowEnd < relPath.length)
                            {
                                byte[] ckBytes = Arrays.copyOf(relPath, rowEnd);
                                int[] colEnd = new int[1];
                                int srcColIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(relPath, rowEnd, relPath.length, colEnd);
                                Int2IntHashMap colMap = isStatic ? staticMap : regularMap;
                                int dstColIdx = colMap == null ? srcColIdx : colMap.get(srcColIdx);
                                ColumnMetadata[] cols = isStatic ? staticByIdx : regularByIdx;
                                if (dstColIdx >= 0 && dstColIdx < cols.length)
                                {
                                    ColumnMetadata col = cols[dstColIdx];
                                    CellData<?, ?> cell = (CellData<?, ?>) content;
                                    DroppedColumn dropped = metadata.droppedColumns.get(col.name.bytes);
                                    if (dropped != null && cell.timestamp() <= dropped.droppedTime)
                                    {
                                        // Suppress pre-drop data from a lagging replica under coordinator's schema.
                                    }
                                    else
                                    {
                                        byte[] dstColBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(dstColIdx));
                                        int tailLen = relPath.length - colEnd[0];
                                        byte[] normRelCellPath = new byte[dstColBytes.length + tailLen];
                                        System.arraycopy(dstColBytes, 0, normRelCellPath, 0, dstColBytes.length);
                                        if (tailLen > 0)
                                            System.arraycopy(relPath, colEnd[0], normRelCellPath, dstColBytes.length, tailLen);

                                        boolean queried = command.columnFilter().fetchedColumnIsQueried(col);
                                        if (queried && col.isComplex() && tailLen > 0)
                                        {
                                            CellPath cellPath = TrieBackedRow.cellPath(
                                                col,
                                                ByteSource.peekable(ByteSource.preencoded(relPath, colEnd[0], tailLen)));
                                            queried = command.columnFilter().fetchedCellIsQueried(col, cellPath);
                                        }

                                        final boolean cellQueried = queried;
                                        RowMerge rm = getOrCreateRow(pm, ckBytes, isStatic);
                                        byte[] complexColPath = col.isComplex() ? dstColBytes : null;
                                        CellMerge cm = rm.cells.computeIfAbsent(
                                            new ByteArrayKey(normRelCellPath),
                                            k -> new CellMerge(normRelCellPath, dstColIdx, complexColPath, isStatic, cellQueried, replicaStates.size()));
                                        cm.mergeFromReplica(replicaIdx, cell);
                                    }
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

        private RowMerge getOrCreateRow(PartitionMerge pm, byte[] ckBytes, boolean isStatic)
        {
            if (isStatic)
            {
                if (pm.staticRow == null)
                    pm.staticRow = new RowMerge(STATIC_CLUSTERING_BYTES, true, replicaStates.size());
                return pm.staticRow;
            }
            return pm.regularRows.computeIfAbsent(new ByteArrayKey(ckBytes), k -> new RowMerge(ckBytes, false, replicaStates.size()));
        }

        private void applyAllExactDeletions()
        {
            for (int r = 0; r < replicaStates.size(); r++)
            {
                ReplicaState rs = replicaStates.get(r);
                for (int c = 0; c < rs.chunks.size(); c++)
                {
                    ReplicaChunk chunk = rs.chunks.get(c);
                    if (chunk.response.summaryMode() != TrieSummaryMode.EXACT)
                        continue;

                    // 1. Apply exact deletion trie to every live entry in partitions.
                    if (chunk.exactDelTrie != null)
                    {
                        for (PartitionMerge pm : partitions.values())
                        {
                            if (chunk.response.isSinglePartition() && !pm.key.getKey().equals(chunk.response.singlePartitionKey))
                                continue;
                            byte[] pkPrefix = chunk.response.isSinglePartition() ? EMPTY_BYTES : pm.pkOss50;
                            if (pm.staticRow != null)
                                applyExactDelTrieToRow(chunk, pkPrefix, pm.staticRow);
                            for (RowMerge rm : pm.regularRows.values())
                                applyExactDelTrieToRow(chunk, pkPrefix, rm);
                        }
                    }

                    // 2. Apply exact omitted live entries (cell tombstones, expired cells, expired liveness).
                    for (int i = 0; i < chunk.exactOmitted.size(); i++)
                    {
                        TrieReadResponse.OmittedLiveEntry e = chunk.exactOmitted.get(i);
                        applyExactOmittedEntry(chunk, e);
                    }
                }
            }
        }

        private void applyExactDelTrieToRow(ReplicaChunk chunk, byte[] pkPrefix, RowMerge rm)
        {
            byte[] rowKey = pkPrefix.length == 0 ? rm.clusteringPath : TrieReadMergeResolver.concat(pkPrefix, rm.clusteringPath);
            if (!rm.winningLiveness.isEmpty())
            {
                TrieTombstoneMarker state = chunk.exactDelTrie.applicableRange(
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, rowKey));
                TrieTombstoneMarker.Covering cov = state != null ? state.applicableToPointForward() : null;
                if (cov != null)
                {
                    byte[][] bounds = resolveExactRangeBounds(chunk.exactDelTrie, pkPrefix, rowKey, cov);
                    rm.applyLivenessDeletion(new DeletionRecord(
                        mapCoveringKind(cov.deletionKind()), cov.markedForDeleteAt(), cov.localDeletionTime(),
                        CellData.NO_TTL, null, bounds[0], bounds[1]));
                }
            }
            for (CellMerge cm : rm.cells.values())
            {
                if (cm.winningCell == null)
                    continue;
                // Map coordinator column index back to replica's column numbering if needed before probing replica's exactDelTrie.
                byte[] probeRel = remapCoordCellToReplica(chunk, rm.clusteringPath, cm);
                if (probeRel == null)
                    continue;
                byte[] probeKey = pkPrefix.length == 0 ? probeRel : TrieReadMergeResolver.concat(pkPrefix, probeRel);
                TrieTombstoneMarker state = chunk.exactDelTrie.applicableRange(
                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, probeKey));
                TrieTombstoneMarker.Covering cov = state != null ? state.applicableToPointForward() : null;
                if (cov != null)
                {
                    byte[][] bounds = resolveExactRangeBounds(chunk.exactDelTrie, pkPrefix, probeKey, cov);
                    cm.applyDeletion(new DeletionRecord(
                        mapCoveringKind(cov.deletionKind()), cov.markedForDeleteAt(), cov.localDeletionTime(),
                        CellData.NO_TTL, null, bounds[0], bounds[1]));
                }
            }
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
        private byte[] remapCoordCellToReplica(ReplicaChunk chunk, byte[] ckPath, CellMerge cm)
        {
            Int2IntHashMap map = cm.isStatic ? chunk.staticMap : chunk.regularMap;
            if (map == null)
                return TrieReadMergeResolver.concat(ckPath, cm.relCellPath);
            // Reverse lookup: find source index that maps to cm.dstColIdx.
            int srcIdx = -1;
            int[] srcIndexes = cm.isStatic ? chunk.response.staticColumnIndexes : chunk.response.regularColumnIndexes;
            for (int i = 0; i < srcIndexes.length; i++)
            {
                if (map.get(srcIndexes[i]) == cm.dstColIdx)
                {
                    srcIdx = srcIndexes[i];
                    break;
                }
            }
            if (srcIdx < 0)
                return null;
            int[] colEnd = new int[1];
            TrieSchemaNormalizer.decodeColumnIndexAndEnd(cm.relCellPath, 0, cm.relCellPath.length, colEnd);
            byte[] srcColBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(srcIdx));
            int tailLen = cm.relCellPath.length - colEnd[0];
            byte[] out = new byte[ckPath.length + srcColBytes.length + tailLen];
            System.arraycopy(ckPath, 0, out, 0, ckPath.length);
            System.arraycopy(srcColBytes, 0, out, ckPath.length, srcColBytes.length);
            if (tailLen > 0)
                System.arraycopy(cm.relCellPath, colEnd[0], out, ckPath.length + srcColBytes.length, tailLen);
            return out;
        }

        private void applyExactOmittedEntry(ReplicaChunk chunk, TrieReadResponse.OmittedLiveEntry e)
        {
            DecoratedKey dk;
            byte[] relPath;
            if (chunk.response.isSinglePartition())
            {
                dk = metadata.partitioner.decorateKey(chunk.response.singlePartitionKey);
                relPath = e.keyPath;
            }
            else
            {
                TrieReadMergeResolver.SplitKey split = TrieReadMergeResolver.splitPartitionKey(metadata, e.keyPath);
                dk = split.key;
                relPath = split.suffix;
            }
            PartitionMerge pm = partitions.get(dk);
            if (pm == null)
                return;

            if (e.kind == TrieReadResponse.OMITTED_EXPIRED_LIVENESS)
            {
                boolean isStatic = TrieBackedPartition.isStaticClusteringPath(relPath, 0, relPath.length);
                RowMerge rm = isStatic ? pm.staticRow : pm.regularRows.get(new ByteArrayKey(relPath));
                if (rm != null)
                {
                    rm.applyLivenessDeletion(new DeletionRecord(
                        TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS, e.timestamp, e.localDeletionTime, e.ttl, null, null, null));
                }
                return;
            }

            byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, chunk.staticMap, chunk.regularMap);
            if (normRel == null)
                return;
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
            if (rowEnd <= 0 || rowEnd >= normRel.length)
                return;
            byte[] ckPath = Arrays.copyOf(normRel, rowEnd);
            byte[] cellRel = Arrays.copyOfRange(normRel, rowEnd, normRel.length);
            RowMerge rm = isStatic ? pm.staticRow : pm.regularRows.get(new ByteArrayKey(ckPath));
            if (rm == null)
                return;
            CellMerge cm = rm.cells.get(new ByteArrayKey(cellRel));
            if (cm != null)
            {
                ColumnMetadata[] cols = isStatic ? staticByIdx : regularByIdx;
                if (cm.dstColIdx >= 0 && cm.dstColIdx < cols.length)
                {
                    DroppedColumn dropped = metadata.droppedColumns.get(cols[cm.dstColIdx].name.bytes);
                    if (dropped != null && e.timestamp <= dropped.droppedTime)
                        return;
                }
                byte kind = e.kind == TrieReadResponse.OMITTED_EXPIRED_CELL
                            ? TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                            : TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE;
                cm.applyDeletion(new DeletionRecord(kind, e.timestamp, e.localDeletionTime, e.ttl, e.valueBytes, null, null));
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

        private boolean isWithinSafeWindow(DecoratedKey dk,
                                           byte[] clusteringPath,
                                           @Nullable Frontier globalSafeFrontier,
                                           Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(clusteringPath, 0, clusteringPath.length);
            if (globalSafeFrontier != null)
            {
                if (isStatic)
                {
                    if (dk.compareTo(globalSafeFrontier.pk) > 0)
                        return false;
                }
                else
                {
                    Frontier rowFrontier = new Frontier(dk, clusteringPath, reversed);
                    if (rowFrontier.compareTo(globalSafeFrontier) > 0)
                        return false;
                }
            }
            byte[] partLimit = perPartSafeFrontiers.get(dk);
            if (partLimit != null && !isStatic)
            {
                if (compareClusteringInQueryOrder(clusteringPath, partLimit) > 0)
                    return false;
            }
            return true;
        }

        private void runStep2Checks(@Nullable Frontier globalSafeFrontier,
                                    Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            // Collect per-(replica, chunk) candidate lists using Narrow Self-Consistency Pruning.
            Map<ReplicaChunk, List<Step2Target>> pendingByChunk = new HashMap<>();
            Map<ReplicaChunk, ReplicaState> ownerByChunk = new HashMap<>();

            for (PartitionMerge pm : partitions.values())
            {
                if (pm.staticRow != null && isWithinSafeWindow(pm.key, STATIC_CLUSTERING_BYTES, globalSafeFrontier, perPartSafeFrontiers))
                    collectStep2ForRow(pm, pm.staticRow, pendingByChunk, ownerByChunk);

                for (RowMerge rm : pm.regularRows.values())
                {
                    if (!isWithinSafeWindow(pm.key, rm.clusteringPath, globalSafeFrontier, perPartSafeFrontiers))
                        continue;
                    collectStep2ForRow(pm, rm, pendingByChunk, ownerByChunk);
                }
            }

            if (pendingByChunk.isEmpty())
                return;

            int maxBatchEntries = Math.max(1, DatabaseDescriptor.getTrieReadExactTombstoneBudget() * 8);
            int maxBatchBytes = Math.max(1024, DatabaseDescriptor.getTrieReadExactDeletionByteBudget());

            // Refresh peer eligibility before sending Step 2 requests so mid-read downgrades fall back cleanly.
            for (ReplicaState rs : ownerByChunk.values())
            {
                if (!TrieReadEligibility.isReplicaEligible(rs.replica))
                    throw new TrieReadRetryException(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
            }

            // Dispatch all Step 2 batches in parallel.
            List<Step2BatchDispatch> dispatches = new ArrayList<>();
            for (Map.Entry<ReplicaChunk, List<Step2Target>> entry : pendingByChunk.entrySet())
            {
                ReplicaChunk chunk = entry.getKey();
                ReplicaState rs = ownerByChunk.get(chunk);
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
                    dispatches.add(new Step2BatchDispatch(rs, chunk, targets.subList(start, end)));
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
                long remMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - Clock.Global.nanoTime()));
                List<TrieDeletionCheckRequest.Candidate> cands = new ArrayList<>(dispatch.targets.size());
                for (int j = 0; j < dispatch.targets.size(); j++)
                {
                    Step2Target t = dispatch.targets.get(j);
                    cands.add(new TrieDeletionCheckRequest.Candidate(t.fullKey, t.entryKind, t.minTs));
                }

                int reqFlags = 0;
                if (dispatch.chunk.response.isSinglePartition())
                    reqFlags |= TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION;
                if (readRepairEnabled)
                    reqFlags |= TrieDeletionCheckRequest.FLAG_INCLUDE_REPAIR_DATA;

                TrieDeletionCheckRequest req = new TrieDeletionCheckRequest(
                    metadata.id,
                    dispatch.chunk.response.tableSchemaVersion,
                    dispatch.chunk.response.viewGeneration,
                    dispatch.chunk.response.truncateGeneration,
                    command.nowInSec(),
                    (int) Math.min(Integer.MAX_VALUE, remMs),
                    reqFlags,
                    dispatch.chunk.response.singlePartitionKey,
                    coordStaticNames,
                    coordStaticIndexes,
                    coordRegularNames,
                    coordRegularIndexes,
                    cands);

                if (dispatch.replicaState.replica.isSelf())
                {
                    try
                    {
                        dispatch.response = TrieDeletionCheckExecutor.execute(req);
                        if (dispatch.response.status != TrieDeletionCheckResponse.Status.OK)
                            retryStatus.compareAndSet(null, dispatch.response.status);
                        else
                            succeeded.incrementAndGet();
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
                else
                {
                    Message<TrieDeletionCheckRequest> msg = Message.outWithFlag(Verb.TRIE_DELETION_CHECK_REQ, req, MessageFlag.CALL_BACK_ON_FAILURE);
                    MessagingService.instance().sendWithCallback(msg, dispatch.replicaState.replica.endpoint(), new RequestCallback<TrieDeletionCheckResponse>()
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

            // Apply every sparse Step 2 deletion result to the targeted rows/cells.
            for (int i = 0; i < dispatches.size(); i++)
            {
                Step2BatchDispatch dispatch = dispatches.get(i);
                for (int j = 0; j < dispatch.targets.size(); j++)
                    dispatch.chunk.checkedStep2Keys.add(new ByteArrayKey(dispatch.targets.get(j).fullKey));

                TrieDeletionCheckResponse rsp = dispatch.response;
                if (rsp == null)
                    continue;
                for (int j = 0; j < rsp.results.size(); j++)
                {
                    TrieDeletionCheckResponse.Result res = rsp.results.get(j);
                    Step2Target target = dispatch.targets.get(res.candidateIndex);
                    DeletionRecord del = new DeletionRecord(
                        res.resultKind, res.timestamp, res.localDeletionTime, res.ttl,
                        res.valueBytes, res.rangeStartBound, res.rangeEndBound);
                    if (target.cell != null)
                        target.cell.applyDeletion(del);
                    else
                        target.row.applyLivenessDeletion(del);
                }
            }
        }

        private void collectStep2ForRow(PartitionMerge pm,
                                        RowMerge rm,
                                        Map<ReplicaChunk, List<Step2Target>> pendingByChunk,
                                        Map<ReplicaChunk, ReplicaState> ownerByChunk)
        {
            if (rm.hasSurvivingLiveness())
            {
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    // Narrow Self-Consistency Pruning: skip replica ONLY if it returned a real non-empty live LivenessInfo at this exact row!
                    if (rm.replicaHasRealLiveness[r])
                        continue;
                    ReplicaState rs = replicaStates.get(r);
                    maybeQueueStep2(rs, pm, rm.clusteringPath, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS,
                                    rm.winningLiveness.timestamp(), rm, null, pendingByChunk, ownerByChunk);
                }
            }

            for (CellMerge cm : rm.cells.values())
            {
                if (!cm.isAlive())
                    continue;
                byte[] relCellPath = TrieReadMergeResolver.concat(rm.clusteringPath, cm.relCellPath);
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    // Narrow Self-Consistency Pruning: skip replica ONLY if it returned a real live CellData at this exact normalized cell path!
                    if (cm.replicaHasRealLive[r])
                        continue;
                    ReplicaState rs = replicaStates.get(r);
                    maybeQueueStep2(rs, pm, relCellPath, TrieDeletionCheckRequest.ENTRY_KIND_CELL,
                                    cm.winningCell.timestamp(), rm, cm, pendingByChunk, ownerByChunk);
                }
            }
        }

        private void maybeQueueStep2(ReplicaState rs,
                                     PartitionMerge pm,
                                     byte[] relKey,
                                     byte entryKind,
                                     long minTs,
                                     RowMerge rm,
                                     @Nullable CellMerge cm,
                                     Map<ReplicaChunk, List<Step2Target>> pendingByChunk,
                                     Map<ReplicaChunk, ReplicaState> ownerByChunk)
        {
            for (int c = 0; c < rs.chunks.size(); c++)
            {
                ReplicaChunk chunk = rs.chunks.get(c);
                if (chunk.response.summaryMode() != TrieSummaryMode.SUMMARIZED)
                    continue;
                if (chunk.response.isSinglePartition() && !pm.key.getKey().equals(chunk.response.singlePartitionKey))
                    continue;

                byte[] probeKey = chunk.response.isSinglePartition()
                                  ? relKey
                                  : TrieReadMergeResolver.concat(pm.pkOss50, relKey);
                if (chunk.checkedStep2Keys.contains(new ByteArrayKey(probeKey)))
                    continue;

                if (spansMayDelete(chunk.response.deletionSummary.spans, probeKey, rm.isStatic, minTs))
                {
                    pendingByChunk.computeIfAbsent(chunk, k -> new ArrayList<>())
                                  .add(new Step2Target(probeKey, entryKind, minTs, rm, cm));
                    ownerByChunk.put(chunk, rs);
                }
            }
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

        private FinalizedWindow computeFinalizedWindow(@Nullable Frontier globalSafeFrontier,
                                                       Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            FinalizedWindow window = new FinalizedWindow();
            boolean selectsFullPartition = command.selectsFullPartition();

            for (PartitionMerge pm : partitions.values())
            {
                if (globalSafeFrontier != null && pm.key.compareTo(globalSafeFrontier.pk) > 0)
                    break;

                int perPartLimit = command.limits().perPartitionRemainingFor(pm.key);
                boolean isContinuation = command.limits().isContinuationPartition(pm.key);
                boolean hasLiveStatic = pm.staticRow != null
                                        && isWithinSafeWindow(pm.key, STATIC_CLUSTERING_BYTES, globalSafeFrontier, perPartSafeFrontiers)
                                        && pm.staticRow.isRowLive();

                List<RowMerge> keptRows = new ArrayList<>();
                if (perPartLimit > 0)
                {
                    for (RowMerge rm : pm.regularRows.values())
                    {
                        if (!isWithinSafeWindow(pm.key, rm.clusteringPath, globalSafeFrontier, perPartSafeFrontiers))
                            continue;
                        if (!rm.isRowLive())
                            continue;

                        if (window.totalRows >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && window.totalBytes >= bytesLimit))
                        {
                            window.limitSatisfied = true;
                            window.hasMoreAfterWindow = true;
                            break;
                        }
                        if (keptRows.size() >= perPartLimit)
                        {
                            window.truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(pm.key.getKey(), keptRows.get(keptRows.size() - 1).clusteringPath));
                            break;
                        }

                        long rowBytes = rm.liveLogicalBytes();
                        keptRows.add(rm);
                        window.totalRows++;
                        window.totalBytes += rowBytes;
                        window.lastPk = pm.key;
                        window.lastClustering = rm.clusteringPath;
                    }
                }

                // Check whether global row/byte limit is already satisfied before waiting on a truncated partition.
                if (window.totalRows >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && window.totalBytes >= bytesLimit))
                {
                    if (!keptRows.isEmpty())
                        window.partitions.add(new FinalizedPartition(pm, hasLiveStatic ? pm.staticRow : null, keptRows));
                    window.perPartitionCounts.put(pm.key, keptRows.size());
                    window.limitSatisfied = true;
                    break;
                }

                // If an earlier partition was truncated by PER PARTITION LIMIT and is still short of its per-partition
                // allowance, stop advancing the window so we extend that partition before counting later partitions.
                if (perPartSafeFrontiers.containsKey(pm.key) && keptRows.size() < perPartLimit)
                {
                    if (!keptRows.isEmpty())
                        window.partitions.add(new FinalizedPartition(pm, hasLiveStatic ? pm.staticRow : null, keptRows));
                    window.perPartitionCounts.put(pm.key, keptRows.size());
                    break;
                }

                if (!keptRows.isEmpty())
                {
                    window.partitions.add(new FinalizedPartition(pm, hasLiveStatic ? pm.staticRow : null, keptRows));
                    window.perPartitionCounts.put(pm.key, keptRows.size());
                }
                else if (hasLiveStatic && selectsFullPartition && !isContinuation && perPartLimit > 0)
                {
                    // Do not finalize a static-only partition while any replica still has unchecked regular rows in it.
                    boolean partitionExhausted =
                        !perPartSafeFrontiers.containsKey(pm.key)
                        && (globalSafeFrontier == null
                            || pm.key.compareTo(globalSafeFrontier.pk) < 0
                            || (pm.key.equals(globalSafeFrontier.pk)
                                && TrieBackedPartition.isStaticClusteringPath(globalSafeFrontier.clustering, 0, globalSafeFrontier.clustering.length)));
                    if (!partitionExhausted)
                    {
                        window.perPartitionCounts.put(pm.key, 0);
                        break;
                    }

                    if (window.totalRows >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && window.totalBytes >= bytesLimit))
                    {
                        window.limitSatisfied = true;
                        window.hasMoreAfterWindow = true;
                    }
                    else
                    {
                        window.partitions.add(new FinalizedPartition(pm, pm.staticRow, keptRows));
                        window.totalRows++;
                        window.totalBytes += pm.staticRow.liveLogicalBytes();
                        window.lastPk = pm.key;
                        window.lastClustering = STATIC_CLUSTERING_BYTES;
                        window.perPartitionCounts.put(pm.key, 1);
                    }
                }
                else
                {
                    window.perPartitionCounts.put(pm.key, 0);
                }

                if (window.totalRows >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && window.totalBytes >= bytesLimit))
                {
                    window.limitSatisfied = true;
                    break;
                }
            }
            return window;
        }

        private boolean tryExtendTruncatedPartition(FinalizedWindow window,
                                                    @Nullable Frontier globalSafeFrontier,
                                                    Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            List<DecoratedKey> orderedKeys = new ArrayList<>(perPartSafeFrontiers.keySet());
            Collections.sort(orderedKeys);

            for (int k = 0; k < orderedKeys.size(); k++)
            {
                DecoratedKey dk = orderedKeys.get(k);
                byte[] safePartCk = perPartSafeFrontiers.get(dk);
                if (globalSafeFrontier != null && new Frontier(dk, safePartCk, reversed).compareTo(globalSafeFrontier) > 0)
                    continue;
                int have = window.perPartitionCounts.getOrDefault(dk, 0);
                int allowed = command.limits().perPartitionRemainingFor(dk);
                if (have >= allowed)
                    continue;

                int toFetch = Math.max(1, Math.min(Math.max(1, rowLimit - window.totalRows), allowed - have));
                Clustering<?> lastCk = decodeClustering(safePartCk);
                ClusteringIndexFilter baseFilter = command instanceof SinglePartitionReadCommand
                                                   ? ((SinglePartitionReadCommand) command).clusteringIndexFilter()
                                                   : ((PartitionRangeReadCommand) command).dataRange().clusteringIndexFilter(dk);
                ClusteringIndexFilter nextFilter = baseFilter.forPaging(metadata.comparator, lastCk, false);
                ReadCommand followUp = SinglePartitionReadCommand.create(
                    metadata,
                    command.nowInSec(),
                    command.columnFilter(),
                    command.rowFilter(),
                    command.limits().forShortReadRetry(toFetch),
                    dk,
                    nextFilter);
                if (command.isTrackingWarnings())
                    followUp.trackWarnings();

                boolean extendedAny = false;
                for (int i = 0; i < replicaStates.size(); i++)
                {
                    ReplicaState rs = replicaStates.get(i);
                    byte[] rCk = rs.truncatedPartitions.get(dk);
                    if (rCk != null && Arrays.equals(rCk, safePartCk))
                    {
                        if (!TrieReadEligibility.isReplicaEligible(rs.replica))
                            throw new TrieReadRetryException(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
                        long remNanos = deadlineNanos - Clock.Global.nanoTime();
                        if (remNanos <= 0)
                            throw new ReadTimeoutException(consistencyLevel, replicaStates.size(), replicaStates.size(), true);
                        TrieReadResponse.TrieDataResponse rsp = followUpFetcher.fetch(rs.replica, followUp, remNanos);
                        ingestResponse(rs, rsp, false, dk);
                        byte[] newCk = rs.truncatedPartitions.get(dk);
                        if (newCk != null && compareClusteringInQueryOrder(newCk, safePartCk) <= 0)
                            rs.truncatedPartitions.remove(dk);
                        extendedAny = true;
                    }
                }
                if (extendedAny)
                    return true;
            }
            return false;
        }

        private boolean tryExtendGlobalFrontier(@Nullable Frontier globalSafeFrontier)
        {
            if (globalSafeFrontier == null)
                return false;

            boolean extendedAny = false;
            Clustering<?> lastCk = TrieBackedPartition.isStaticClusteringPath(globalSafeFrontier.clustering, 0, globalSafeFrontier.clustering.length)
                                   ? null
                                   : decodeClustering(globalSafeFrontier.clustering);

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

                if (!TrieReadEligibility.isReplicaEligible(rs.replica))
                    throw new TrieReadRetryException(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
                long remNanos = deadlineNanos - Clock.Global.nanoTime();
                if (remNanos <= 0)
                    throw new ReadTimeoutException(consistencyLevel, replicaStates.size(), replicaStates.size(), true);

                Frontier prevEnd = rs.globalEffectiveEnd;
                TrieReadResponse.TrieDataResponse rsp = followUpFetcher.fetch(rs.replica, followUp, remNanos);
                ingestResponse(rs, rsp, true, null);
                if (rs.globalHasMoreData && rs.globalEffectiveEnd != null && rs.globalEffectiveEnd.compareTo(prevEnd) <= 0)
                {
                    rs.globalHasMoreData = false;
                    rs.globalEffectiveEnd = null;
                }
                extendedAny = true;
            }
            return extendedAny;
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

        private Clustering<?> decodeClustering(byte[] ckBytes)
        {
            return metadata.comparator.clusteringFromByteComparable(
                ByteBufferAccessor.instance,
                v -> ByteSource.preencoded(ckBytes, 0, ckBytes.length),
                TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        }

        private boolean hasAnyRemainingData(FinalizedWindow window,
                                            @Nullable Frontier globalSafeFrontier,
                                            Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            if (window.hasMoreAfterWindow || globalSafeFrontier != null || !perPartSafeFrontiers.isEmpty())
                return true;
            return false;
        }

        @Nullable
        private TrieBlockingReadRepair buildBlockingReadRepair(@Nullable Frontier globalSafeFrontier,
                                                               Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            if (!readRepairEnabled)
                return null;

            TrieBlockingReadRepair repair = new TrieBlockingReadRepair(metadata, consistencyLevel, requestTime);
            for (PartitionMerge pm : partitions.values())
            {
                if (pm.staticRow != null
                    && isWithinSafeWindow(pm.key, STATIC_CLUSTERING_BYTES, globalSafeFrontier, perPartSafeFrontiers))
                {
                    collectRowRepairs(pm.key, pm.staticRow, repair, globalSafeFrontier, perPartSafeFrontiers);
                }
                for (RowMerge rm : pm.regularRows.values())
                {
                    if (isWithinSafeWindow(pm.key, rm.clusteringPath, globalSafeFrontier, perPartSafeFrontiers))
                        collectRowRepairs(pm.key, rm, repair, globalSafeFrontier, perPartSafeFrontiers);
                }
            }
            collectExactDeletionRepairs(repair, globalSafeFrontier, perPartSafeFrontiers);
            return repair;
        }

        private void collectRowRepairs(DecoratedKey dk,
                                       RowMerge rm,
                                       TrieBlockingReadRepair repair,
                                       @Nullable Frontier globalSafeFrontier,
                                       Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            // 1. Liveness info repairs (live or deletion).
            if (rm.isLivenessDeleted())
            {
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    if (rm.replicaHasRealLiveness[r])
                    {
                        applyDeletionToBuilderClipped(repair.builderFor(replicaStates.get(r).replica, dk),
                                                      dk, rm.clusteringPath, null, null, rm.maxLivenessDel,
                                                      globalSafeFrontier, perPartSafeFrontiers);
                    }
                }
            }
            else if (!rm.winningLiveness.isEmpty())
            {
                for (int r = 0; r < replicaStates.size(); r++)
                {
                    LivenessInfo rInfo = rm.replicaLiveness[r];
                    if (rInfo == null || !rInfo.equals(rm.winningLiveness))
                        repair.builderFor(replicaStates.get(r).replica, dk).addLivenessInfo(rm.clusteringPath, rm.winningLiveness);
                }
            }

            // 2. Cell repairs (always repair covering/tombstone deletions; only repair live values for queried cells).
            for (CellMerge cm : rm.cells.values())
            {
                byte[] fullCellPath = TrieReadMergeResolver.concat(rm.clusteringPath, cm.relCellPath);
                byte[] fullComplexColPath = cm.complexColPath != null ? TrieReadMergeResolver.concat(rm.clusteringPath, cm.complexColPath) : null;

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
                        if (cm.replicaHasRealLive[r])
                        {
                            applyDeletionToBuilderClipped(repair.builderFor(replicaStates.get(r).replica, dk),
                                                          dk, rm.clusteringPath, fullCellPath, fullComplexColPath, cm.maxDeletion,
                                                          globalSafeFrontier, perPartSafeFrontiers);
                        }
                    }
                }
                else if (cm.queried && cm.winningCell != null)
                {
                    for (int r = 0; r < replicaStates.size(); r++)
                    {
                        CellData<?, ?> rCell = cm.replicaCell[r];
                        if (rCell == null
                            || rCell.timestamp() != cm.winningCell.timestamp()
                            || rCell.ttl() != cm.winningCell.ttl()
                            || rCell.localDeletionTime() != cm.winningCell.localDeletionTime()
                            || !rCell.buffer().equals(cm.winningCell.buffer()))
                        {
                            repair.builderFor(replicaStates.get(r).replica, dk)
                                  .addCellData(rm.clusteringPath, fullCellPath, fullComplexColPath, cm.winningCell);
                        }
                    }
                }
            }
        }

        private void collectExactDeletionRepairs(TrieBlockingReadRepair repair,
                                                 @Nullable Frontier globalSafeFrontier,
                                                 Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            for (int srcIdx = 0; srcIdx < replicaStates.size(); srcIdx++)
            {
                ReplicaState srcState = replicaStates.get(srcIdx);
                for (int c = 0; c < srcState.chunks.size(); c++)
                {
                    ReplicaChunk chunk = srcState.chunks.get(c);
                    if (chunk.response.summaryMode() != TrieSummaryMode.EXACT)
                        continue;

                    if (chunk.exactDelTrie != null)
                        repairExactDeletionTrieMarkers(srcIdx, chunk, repair, globalSafeFrontier, perPartSafeFrontiers);

                    for (int i = 0; i < chunk.exactOmitted.size(); i++)
                        repairExactOmittedEntry(srcIdx, chunk, chunk.exactOmitted.get(i), repair, globalSafeFrontier, perPartSafeFrontiers);
                }
            }
        }

        private void repairExactDeletionTrieMarkers(int srcIdx,
                                                    ReplicaChunk chunk,
                                                    TrieBlockingReadRepair repair,
                                                    @Nullable Frontier globalSafeFrontier,
                                                    Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            boolean isSingle = chunk.response.isSinglePartition();
            DecoratedKey singleDk = isSingle ? metadata.partitioner.decorateKey(chunk.response.singlePartitionKey) : null;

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
                        if (isSingle)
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
                                        if (isWithinSafeWindow(dk, ckPath, globalSafeFrontier, perPartSafeFrontiers))
                                        {
                                            byte[] complexColPath = complexPrefixForCell(normRel, rowEnd);
                                            DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE,
                                                                                    pt.markedForDeleteAt(), pt.localDeletionTime(),
                                                                                    CellData.NO_TTL, null, null, null);
                                            propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, normRel, complexColPath, del, repair);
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
                                    if (globalSafeFrontier == null || dk.compareTo(globalSafeFrontier.pk) <= 0)
                                    {
                                        DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_PARTITION_DELETION,
                                                                                right.markedForDeleteAt(), right.localDeletionTime(),
                                                                                CellData.NO_TTL, null, null, null);
                                        propagateExactDeletionToMissingReplicas(srcIdx, dk, EMPTY_BYTES, null, null, del, repair);
                                    }
                                }
                                else if (rk == TrieTombstoneMarker.Kind.ROW
                                         && !Objects.equals(left, right)
                                         && !marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN))
                                {
                                    if (isWithinSafeWindow(dk, relPath, globalSafeFrontier, perPartSafeFrontiers))
                                    {
                                        DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_ROW_DELETION,
                                                                                right.markedForDeleteAt(), right.localDeletionTime(),
                                                                                CellData.NO_TTL, null, null, null);
                                        propagateExactDeletionToMissingReplicas(srcIdx, dk, relPath, null, null, del, repair);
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
                                            if (isWithinSafeWindow(dk, ckPath, globalSafeFrontier, perPartSafeFrontiers))
                                            {
                                                DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_COMPLEX_COLUMN_DELETION,
                                                                                        right.markedForDeleteAt(), right.localDeletionTime(),
                                                                                        CellData.NO_TTL, null, null, null);
                                                propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, null, normRel, del, repair);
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
                                        List<byte[][]> clipped = clipRangeToSafeWindow(activeRangeDk,
                                                                                       activeRangeStartRel,
                                                                                       relPath,
                                                                                       globalSafeFrontier,
                                                                                       perPartSafeFrontiers);
                                        for (int ci = 0; ci < clipped.size(); ci++)
                                        {
                                            byte[][] bounds = clipped.get(ci);
                                            DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_RANGE_DELETION,
                                                                                    activeRange.markedForDeleteAt(), activeRange.localDeletionTime(),
                                                                                    CellData.NO_TTL, null, bounds[0], bounds[1]);
                                            propagateExactDeletionToMissingReplicas(srcIdx, activeRangeDk, bounds[0], null, null, del, repair);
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

        private void repairExactOmittedEntry(int srcIdx,
                                             ReplicaChunk chunk,
                                             TrieReadResponse.OmittedLiveEntry e,
                                             TrieBlockingReadRepair repair,
                                             @Nullable Frontier globalSafeFrontier,
                                             Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            DecoratedKey dk;
            byte[] relPath;
            if (chunk.response.isSinglePartition())
            {
                dk = metadata.partitioner.decorateKey(chunk.response.singlePartitionKey);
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
                if (!isWithinSafeWindow(dk, relPath, globalSafeFrontier, perPartSafeFrontiers))
                    return;
                DeletionRecord del = new DeletionRecord(TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS,
                                                        e.timestamp, e.localDeletionTime, e.ttl, null, null, null);
                propagateExactDeletionToMissingReplicas(srcIdx, dk, relPath, null, null, del, repair);
                return;
            }

            byte[] normRel = TrieReadMergeResolver.remapCellPath(relPath, metadata, chunk.staticMap, chunk.regularMap);
            if (normRel == null)
                return;
            int rowEnd = TrieSchemaNormalizer.findClusteringPrefixEnd(normRel, normRel.length, metadata);
            if (rowEnd <= 0 || rowEnd >= normRel.length || !isCellPathQueried(normRel, rowEnd))
                return;
            byte[] ckPath = Arrays.copyOf(normRel, rowEnd);
            if (!isWithinSafeWindow(dk, ckPath, globalSafeFrontier, perPartSafeFrontiers))
                return;
            byte[] complexColPath = complexPrefixForCell(normRel, rowEnd);
            byte kind = e.kind == TrieReadResponse.OMITTED_EXPIRED_CELL
                        ? TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                        : TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE;
            DeletionRecord del = new DeletionRecord(kind, e.timestamp, e.localDeletionTime, e.ttl, e.valueBytes, null, null);
            propagateExactDeletionToMissingReplicas(srcIdx, dk, ckPath, normRel, complexColPath, del, repair);
        }

        private boolean isColumnPathQueried(byte[] normRel, int rowEnd)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
            int[] colEnd = new int[1];
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(normRel, rowEnd, normRel.length, colEnd);
            ColumnMetadata[] cols = isStatic ? staticByIdx : regularByIdx;
            if (colIdx < 0 || colIdx >= cols.length)
                return false;
            return command.columnFilter().fetchedColumnIsQueried(cols[colIdx]);
        }

        private boolean isCellPathQueried(byte[] normRel, int rowEnd)
        {
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
            int[] colEnd = new int[1];
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(normRel, rowEnd, normRel.length, colEnd);
            ColumnMetadata[] cols = isStatic ? staticByIdx : regularByIdx;
            if (colIdx < 0 || colIdx >= cols.length)
                return false;
            ColumnMetadata col = cols[colIdx];
            if (!command.columnFilter().fetchedColumnIsQueried(col))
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
            boolean isStatic = TrieBackedPartition.isStaticClusteringPath(normRel, 0, normRel.length);
            int[] colEnd = new int[1];
            int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(normRel, rowEnd, normRel.length, colEnd);
            ColumnMetadata[] cols = isStatic ? staticByIdx : regularByIdx;
            if (colIdx >= 0 && colIdx < cols.length && cols[colIdx].isComplex())
                return Arrays.copyOf(normRel, colEnd[0]);
            return null;
        }

        private void propagateExactDeletionToMissingReplicas(int srcIdx,
                                                             DecoratedKey dk,
                                                             byte[] clusteringPath,
                                                             @Nullable byte[] fullCellPath,
                                                             @Nullable byte[] fullComplexColPath,
                                                             DeletionRecord del,
                                                             TrieBlockingReadRepair repair)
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
                if (!replicaHasOnlyExactSummaries(dst))
                    continue;
                if (replicaExactAlreadyCovers(dst, dk, pkOss50, probeRel, del))
                    continue;
                applyDeletionToBuilder(repair.builderFor(dst.replica, dk), clusteringPath, fullCellPath, fullComplexColPath, del);
            }
        }

        private static boolean replicaHasOnlyExactSummaries(ReplicaState rs)
        {
            if (rs.chunks.isEmpty())
                return false;
            for (int c = 0; c < rs.chunks.size(); c++)
            {
                if (rs.chunks.get(c).response.summaryMode() != TrieSummaryMode.EXACT)
                    return false;
            }
            return true;
        }

        private boolean replicaExactAlreadyCovers(ReplicaState dst,
                                                  DecoratedKey dk,
                                                  byte[] pkOss50,
                                                  byte[] probeRel,
                                                  DeletionRecord del)
        {
            for (int c = 0; c < dst.chunks.size(); c++)
            {
                ReplicaChunk chunk = dst.chunks.get(c);
                if (chunk.response.isSinglePartition() && !dk.getKey().equals(chunk.response.singlePartitionKey))
                    continue;

                if (del.kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION
                    && del.rangeStartBound != null && del.rangeEndBound != null)
                {
                    if (chunk.exactDelTrie != null
                        && exactRangeFullyCovers(chunk.exactDelTrie,
                                                 chunk.response.isSinglePartition() ? EMPTY_BYTES : pkOss50,
                                                 del.rangeStartBound,
                                                 del.rangeEndBound,
                                                 del.timestamp))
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

                byte[] probeKey = chunk.response.isSinglePartition()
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

                if (del.kind == TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE
                    || del.kind == TrieDeletionCheckResponse.KIND_EXPIRED_CELL
                    || del.kind == TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS)
                {
                    for (int i = 0; i < chunk.exactOmitted.size(); i++)
                    {
                        TrieReadResponse.OmittedLiveEntry e = chunk.exactOmitted.get(i);
                        if (e.timestamp >= del.timestamp && Arrays.equals(e.keyPath, probeKey))
                            return true;
                    }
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
            int[] srcIndexes = isStatic ? chunk.response.staticColumnIndexes : chunk.response.regularColumnIndexes;
            int srcIdx = -1;
            for (int i = 0; i < srcIndexes.length; i++)
            {
                if (map.get(srcIndexes[i]) == coordColIdx)
                {
                    srcIdx = srcIndexes[i];
                    break;
                }
            }
            if (srcIdx < 0)
                return null;
            byte[] srcColBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(srcIdx));
            int tailLen = coordRelPath.length - colEnd[0];
            byte[] out = new byte[rowEnd + srcColBytes.length + tailLen];
            System.arraycopy(coordRelPath, 0, out, 0, rowEnd);
            System.arraycopy(srcColBytes, 0, out, rowEnd, srcColBytes.length);
            if (tailLen > 0)
                System.arraycopy(coordRelPath, colEnd[0], out, rowEnd + srcColBytes.length, tailLen);
            return out;
        }

        private List<byte[][]> clipRangeToSafeWindow(DecoratedKey dk,
                                                     byte[] startBound,
                                                     byte[] endBound,
                                                     @Nullable Frontier globalSafeFrontier,
                                                     Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            if (compareUnsigned(startBound, endBound) >= 0)
                return Collections.emptyList();
            if (globalSafeFrontier != null && dk.compareTo(globalSafeFrontier.pk) > 0)
                return Collections.emptyList();

            byte[] frontierCk = perPartSafeFrontiers.get(dk);
            if (frontierCk != null && TrieBackedPartition.isStaticClusteringPath(frontierCk, 0, frontierCk.length))
                frontierCk = null;
            if (globalSafeFrontier != null && dk.equals(globalSafeFrontier.pk))
            {
                byte[] globalCk = globalSafeFrontier.clustering;
                if (!TrieBackedPartition.isStaticClusteringPath(globalCk, 0, globalCk.length)
                    && (frontierCk == null || compareClusteringInQueryOrder(globalCk, frontierCk) < 0))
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
                Clustering<?> frontierClustering = decodeClustering(frontierCk);
                allowedSlices = allowedSlices.forPaging(metadata.comparator, frontierClustering, true, !reversed);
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
                                                   DeletionRecord del,
                                                   @Nullable Frontier globalSafeFrontier,
                                                   Map<DecoratedKey, byte[]> perPartSafeFrontiers)
        {
            if (del.kind == TrieDeletionCheckResponse.KIND_RANGE_DELETION
                && del.rangeStartBound != null && del.rangeEndBound != null)
            {
                List<byte[][]> clipped = clipRangeToSafeWindow(dk, del.rangeStartBound, del.rangeEndBound, globalSafeFrontier, perPartSafeFrontiers);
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

        private TrieReadResponse.TrieDataResponse buildMergedResponse(FinalizedWindow window, boolean hasMore)
        {
            InMemoryTrie<Object> outTrie = InMemoryTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION, BufferType.ON_HEAP);
            EncodingStats.Collector statsCollector = new EncodingStats.Collector();
            boolean hasAny = false;
            ByteBuffer liveBuffer = ByteBufferUtil.EMPTY_BYTE_BUFFER;
            boolean ownsPooled = false;
            long liveRoot = 0L;
            EncodingStats liveStats;

            try
            {
                try
                {
                    for (int i = 0; i < window.partitions.size(); i++)
                    {
                        FinalizedPartition fp = window.partitions.get(i);
                        byte[] pkPrefix = singlePartition ? EMPTY_BYTES : fp.pm.pkOss50;
                        outTrie.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkPrefix),
                                             TrieBackedPartition.PARTITION_MARKER,
                                             (a, b) -> b);
                        hasAny = true;

                        if (fp.staticRow != null)
                            emitRowToTrie(outTrie, statsCollector, pkPrefix, fp.staticRow);
                        for (int r = 0; r < fp.rows.size(); r++)
                            emitRowToTrie(outTrie, statsCollector, pkPrefix, fp.rows.get(r));
                    }
                }
                catch (TrieSpaceExhaustedException e)
                {
                    throw new IllegalStateException("Merged coordinator live trie exceeded capacity", e);
                }

                liveStats = hasAny ? statsCollector.get() : EncodingStats.NO_STATS;
                if (hasAny)
                {
                    SerializationHeader header = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), liveStats);
                    DeserializationHelper des = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
                    try (PooledDirectDataOutputBuffer out = new PooledDirectDataOutputBuffer(4096))
                    {
                        liveRoot = OnDiskTrieWriter.write(outTrie, false, new TrieTableSerDe.ContentSerDe(header, des, false), out);
                        if (out.getLength() > 0)
                        {
                            liveBuffer = out.detach();
                            ownsPooled = true;
                        }
                    }
                    catch (IOException e)
                    {
                        throw new IllegalStateException("Failed to serialize merged live trie", e);
                    }
                }
            }
            finally
            {
                outTrie.discardBuffers();
            }

            try
            {
                int flags = 0;
                if (singlePartition)
                    flags |= TrieReadResponse.FLAG_SINGLE_PARTITION;
                if (reversed)
                    flags |= TrieReadResponse.FLAG_REVERSED;
                if (hasMore)
                    flags |= TrieReadResponse.FLAG_HAS_MORE_DATA;

                ByteBuffer singlePk = singlePartition ? ((SinglePartitionReadCommand) command).partitionKey().getKey() : null;
                return new TrieReadResponse.TrieDataResponse(
                    flags,
                    TrieReadMergeResolver.tableSchemaVersion(metadata),
                    0L,
                    0L,
                    window.totalRows,
                    window.totalBytes,
                    singlePk,
                    !singlePartition && window.lastPk != null ? window.lastPk.getKey() : null,
                    window.lastClustering,
                    window.truncatedPartitions,
                    liveStats,
                    coordStaticNames,
                    coordStaticIndexes,
                    coordRegularNames,
                    coordRegularIndexes,
                    liveBuffer,
                    ownsPooled,
                    liveRoot,
                    TrieReadResponse.DeletionSummary.summarized(Collections.emptyList()));
            }
            catch (Throwable t)
            {
                if (ownsPooled)
                    BufferPools.forNetworking().put(liveBuffer);
                throw t;
            }
        }

        private static void emitRowToTrie(InMemoryTrie<Object> outTrie,
                                          EncodingStats.Collector statsCollector,
                                          byte[] pkPrefix,
                                          RowMerge rm) throws TrieSpaceExhaustedException
        {
            byte[] rowPrefix = pkPrefix.length == 0 ? rm.clusteringPath : TrieReadMergeResolver.concat(pkPrefix, rm.clusteringPath);
            LivenessInfo liveness = rm.hasSurvivingLiveness() ? rm.winningLiveness : LivenessInfo.EMPTY;
            outTrie.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, rowPrefix),
                                 liveness,
                                 (a, b) -> b);
            if (!liveness.isEmpty())
                statsCollector.update(liveness);

            byte[] lastComplex = null;
            for (CellMerge cm : rm.cells.values())
            {
                if (!cm.isAlive())
                    continue;
                if (cm.complexColPath != null && !Arrays.equals(lastComplex, cm.complexColPath))
                {
                    byte[] colFull = TrieReadMergeResolver.concat(rowPrefix, cm.complexColPath);
                    outTrie.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, colFull),
                                         TrieBackedRow.COMPLEX_COLUMN_MARKER,
                                         (a, b) -> b);
                    lastComplex = cm.complexColPath;
                }
                byte[] cellFull = TrieReadMergeResolver.concat(rowPrefix, cm.relCellPath);
                outTrie.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, cellFull),
                                     cm.winningCell,
                                     (a, b) -> b);
                statsCollector.update(cm.winningCell);
            }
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
    }

    private static final class Step2BatchDispatch
    {
        final ReplicaState replicaState;
        final ReplicaChunk chunk;
        final List<Step2Target> targets;
        volatile TrieDeletionCheckResponse response;

        Step2BatchDispatch(ReplicaState replicaState, ReplicaChunk chunk, List<Step2Target> targets)
        {
            this.replicaState = replicaState;
            this.chunk = chunk;
            this.targets = targets;
        }
    }

    private static final class FinalizedPartition
    {
        final PartitionMerge pm;
        @Nullable
        final RowMerge staticRow;
        final List<RowMerge> rows;

        FinalizedPartition(PartitionMerge pm, @Nullable RowMerge staticRow, List<RowMerge> rows)
        {
            this.pm = pm;
            this.staticRow = staticRow;
            this.rows = rows;
        }
    }

    private static final class FinalizedWindow
    {
        final List<FinalizedPartition> partitions = new ArrayList<>();
        final Map<DecoratedKey, Integer> perPartitionCounts = new HashMap<>();
        final List<TrieReadResponse.TruncatedPartition> truncatedPartitions = new ArrayList<>();
        int totalRows;
        long totalBytes;
        boolean limitSatisfied;
        boolean hasMoreAfterWindow;
        @Nullable
        DecoratedKey lastPk;
        @Nullable
        byte[] lastClustering;
    }
}
