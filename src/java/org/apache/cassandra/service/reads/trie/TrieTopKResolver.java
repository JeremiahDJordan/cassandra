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
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.memory.BufferPools;

/// Coordinator selection of the global top-k rows of an SAI `ORDER BY` read from the trie responses of its replicas.
///
/// When only one replica returned data, its response is passed on untouched with a row order computed from its
/// scores or sort column values. Otherwise the responses are reconciled by [TrieDataResolver] and the best `LIMIT`
/// rows are copied into a new response. Either way the result carries a [TrieReadResult#rowOrder()], so the rows are
/// never sorted again by `TopKProcessor`.
public final class TrieTopKResolver
{
    private static final Comparator<byte[]> UNSIGNED = (a, b) -> FastByteOperations.compareUnsigned(a, 0, a.length, b, 0, b.length);
    private static final byte[] EMPTY_BYTES = new byte[0];

    private final ReadCommand command;
    private final TableMetadata metadata;
    private final ColumnMetadata sortColumn;
    private final boolean scored;
    private final boolean descending;
    private final TrieCellByteComparator valueComparator;
    private final int limit;

    private TrieTopKResolver(ReadCommand command, Orderer orderer)
    {
        this.command = command;
        this.metadata = command.metadata();
        this.sortColumn = orderer.context.getDefinition();
        this.scored = orderer.isANN() || orderer.isBM25();
        this.descending = !orderer.isAscending();
        this.valueComparator = new TrieCellByteComparator(orderer.context.getValidator());
        this.limit = command.limits().count();
    }

    /// Thrown when the responses cannot be resolved on the trie path, so the read falls back to the legacy path.
    static final class FallbackException extends RuntimeException
    {
        FallbackException(String message)
        {
            super(message, null, false, false);
        }
    }

    /// Resolves the top-k rows of `responses`, or returns null if the read has to run on the legacy path instead.
    @Nullable
    public static TrieReadResult resolve(ReadCommand command,
                                         ConsistencyLevel consistencyLevel,
                                         Dispatcher.RequestTime requestTime,
                                         List<TrieDataResolver.ReplicaResponse> responses)
    {
        Orderer orderer = orderer(command);
        if (orderer == null)
        {
            releaseAll(responses, null);
            return null;
        }
        try
        {
            return new TrieTopKResolver(command, orderer).resolve(consistencyLevel, requestTime, responses);
        }
        catch (FallbackException e)
        {
            releaseAll(responses, null);
            return null;
        }
        catch (Throwable t)
        {
            releaseAll(responses, null);
            throw t;
        }
    }

    private static void releaseAll(List<TrieDataResolver.ReplicaResponse> responses,
                                   @Nullable TrieReadResponse.TrieDataResponse keep)
    {
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
            if (rsp != keep)
                rsp.release();
        }
    }

    @Nullable
    private static Orderer orderer(ReadCommand command)
    {
        if (!(command.indexQueryPlan() instanceof StorageAttachedIndexQueryPlan))
            return null;
        return ((StorageAttachedIndexQueryPlan) command.indexQueryPlan()).orderer();
    }

    private TrieReadResult resolve(ConsistencyLevel consistencyLevel,
                                   Dispatcher.RequestTime requestTime,
                                   List<TrieDataResolver.ReplicaResponse> responses)
    {
        TrieReadResponse.TrieDataResponse only = singleContributor(responses);
        if (only != null)
        {
            TrieReadResult result = orderSingle(only);
            releaseAll(responses, only);
            return result;
        }
        return mergeAndSelect(consistencyLevel, requestTime, responses);
    }

    /// Returns the only response that carries rows or deletions, or null if several do.
    @Nullable
    private static TrieReadResponse.TrieDataResponse singleContributor(List<TrieDataResolver.ReplicaResponse> responses)
    {
        TrieReadResponse.TrieDataResponse found = null;
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
            if (rsp.rowCount == 0 && hasNoDeletions(rsp.deletionSummary))
                continue;
            if (found != null)
                return null;
            found = rsp;
        }
        return found != null ? found : responses.get(0).response;
    }

    private static boolean hasNoDeletions(TrieReadResponse.DeletionSummary summary)
    {
        if (summary.mode == TrieSummaryMode.EXACT)
            return summary.exactDeletionTrieBytes.length == 0 && summary.exactOmittedLiveEntriesBytes.length == 0;
        return summary.spans.isEmpty();
    }

    /// Orders the rows of a single response without copying it.
    private TrieReadResult orderSingle(TrieReadResponse.TrieDataResponse rsp)
    {
        if (rsp.rowCount == 0)
            return new TrieReadResult(command, metadata, Collections.singletonList(rsp), new int[0]);

        if (scored)
        {
            if (!rsp.hasRowScores() || rsp.rowScores.length != rsp.rowCount)
                throw new FallbackException("Response to an ANN or BM25 read has no row scores");
            Integer[] order = new Integer[rsp.rowCount];
            for (int i = 0; i < rsp.rowCount; i++)
                order[i] = i;
            Arrays.sort(order, (a, b) -> {
                int c = Float.compare(rsp.rowScores[b], rsp.rowScores[a]);
                return c != 0 ? c : Integer.compare(a, b);
            });
            int[] rowOrder = new int[rsp.rowCount];
            for (int i = 0; i < rsp.rowCount; i++)
                rowOrder[i] = order[i];
            return new TrieReadResult(command, metadata, Collections.singletonList(rsp), rowOrder);
        }

        int sortIdx = columnIndexIn(rsp, sortColumn);
        if (sortIdx < 0)
            throw new FallbackException("Response is missing sort column " + sortColumn.name);
        List<ResultRow> rows = readRows(rsp, sortIdx);
        if (rows.size() != rsp.rowCount)
            throw new FallbackException("Response has " + rsp.rowCount + " rows but " + rows.size() + " were found");
        List<ResultRow> sorted = new ArrayList<>(rows);
        sorted.sort(rankComparator());
        int[] rowOrder = new int[sorted.size()];
        for (int i = 0; i < sorted.size(); i++)
            rowOrder[i] = sorted.get(i).index;
        return new TrieReadResult(command, metadata, Collections.singletonList(rsp), rowOrder);
    }

    private TrieReadResult mergeAndSelect(ConsistencyLevel consistencyLevel,
                                          Dispatcher.RequestTime requestTime,
                                          List<TrieDataResolver.ReplicaResponse> responses)
    {
        // Exact deletion summaries let the merge reconcile every row without asking the replicas again.
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
            if (rsp.summaryMode() != TrieSummaryMode.EXACT || rsp.hasMoreData())
                throw new FallbackException("Top-k responses need exact deletion summaries");
        }

        // The score of a merged row comes from the replica whose sort cell won reconciliation.
        TreeMap<byte[], long[]> scores = new TreeMap<>(UNSIGNED);
        if (scored)
        {
            for (int i = 0; i < responses.size(); i++)
            {
                TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
                if (rsp.rowCount == 0)
                    continue;
                if (!rsp.hasRowScores())
                    throw new FallbackException("Response to an ANN or BM25 read has no row scores");
                List<ResultRow> rows = readRows(rsp, -1);
                if (rows.size() != rsp.rowCount)
                    throw new FallbackException("Response has " + rsp.rowCount + " rows but " + rows.size() + " were found");
                for (int r = 0; r < rows.size(); r++)
                {
                    long[] candidate = { rsp.rowScoreTimestamps[r], Float.floatToRawIntBits(rsp.rowScores[r]) };
                    long[] existing = scores.get(rows.get(r).path);
                    if (existing == null || candidate[0] > existing[0])
                        scores.put(rows.get(r).path, candidate);
                    else if (candidate[0] == existing[0] && candidate[1] != existing[1])
                        throw new FallbackException("Conflicting scores at identical timestamp for top-k row");
                }
            }
        }

        ReadCommand unlimited = command.withUpdatedLimit(DataLimits.NONE);
        TrieReadResponse.TrieDataResponse merged = TrieDataResolver.resolveWithoutReadRepair(
            unlimited, metadata, consistencyLevel, requestTime, responses,
            (replica, followUp, remainingNanos) -> {
                throw new FallbackException("Top-k merge needs a follow-up read");
            });

        try
        {
            int sortIdx = columnIndexIn(merged, sortColumn);
            if (sortIdx < 0 && merged.rowCount > 0)
                throw new FallbackException("Merged response is missing sort column " + sortColumn.name);
            List<ResultRow> rows = readRows(merged, sortIdx);
            List<ResultRow> candidates = new ArrayList<>(rows.size());
            for (int i = 0; i < rows.size(); i++)
            {
                ResultRow row = rows.get(i);
                if (!row.hasValue())
                {
                    // The sort column was deleted, so the row no longer matches the ordering.
                    continue;
                }
                if (scored)
                {
                    long[] score = scores.get(row.path);
                    if (score == null)
                        continue;
                    if (row.sortTimestamp != score[0])
                        throw new FallbackException("Reconciled sort cell timestamp does not match scored replica timestamp");
                    row.setScore(Float.intBitsToFloat((int) score[1]), score[0]);
                }
                candidates.add(row);
            }
            candidates.sort(rankComparator());
            List<ResultRow> selected = candidates.size() > limit ? candidates.subList(0, limit) : candidates;
            return compact(merged, rows, selected);
        }
        finally
        {
            merged.release();
        }
    }

    private Comparator<ResultRow> rankComparator()
    {
        Comparator<ResultRow> byRank;
        if (scored)
        {
            byRank = (a, b) -> Float.compare(b.score, a.score);
        }
        else
        {
            byRank = (a, b) -> {
                if (!a.hasValue() || !b.hasValue())
                    return Boolean.compare(!a.hasValue(), !b.hasValue());
                int c = valueComparator.compare(a.valueBytes, a.valueOffset, a.valueLength, b.valueBytes, b.valueOffset, b.valueLength);
                return descending ? -c : c;
            };
        }
        return byRank.thenComparingInt(r -> r.index);
    }

    /// Copies the `selected` rows of `merged`, with their partitions' static rows, into a new response whose row
    /// order lists them by rank.
    private TrieReadResult compact(TrieReadResponse.TrieDataResponse merged, List<ResultRow> allRows, List<ResultRow> selected)
    {
        TreeSet<byte[]> selectedRows = new TreeSet<>(UNSIGNED);
        TreeSet<byte[]> selectedPartitions = new TreeSet<>(UNSIGNED);
        for (int i = 0; i < selected.size(); i++)
        {
            selectedRows.add(selected.get(i).path);
            selectedPartitions.add(selected.get(i).partitionPrefix);
        }

        InMemoryTrie<Object> out = InMemoryTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        TrieTableSerDe.ContentSerDe serDe = contentSerDe(merged.liveEncodingStats);
        if (!selected.isEmpty())
        {
            Trie<Object> trie = openLive(merged, serDe);
            try (Cursor<Object> cursor = trie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                int partitionDepth = merged.isSinglePartition() ? 0 : -1;
                boolean inSelectedPartition = merged.isSinglePartition();
                int rowDepth = -1;
                boolean inSelectedRow = false;
                while (true)
                {
                    int depth = path.keyPos;
                    if (rowDepth >= 0 && depth <= rowDepth)
                        rowDepth = -1;
                    Object content = BasicCursor.content(cursor, pos);
                    if (content != null)
                    {
                        if (TrieBackedPartition.isPartitionBoundary(content))
                        {
                            partitionDepth = depth;
                            inSelectedPartition = selectedPartitions.contains(Arrays.copyOf(path.keyBytes, depth));
                            if (inSelectedPartition)
                                put(out, path, content);
                        }
                        else if (content instanceof LivenessInfo && rowDepth < 0 && depth > partitionDepth)
                        {
                            rowDepth = depth;
                            inSelectedRow = TrieBackedPartition.isStaticClusteringPath(path.keyBytes, partitionDepth, depth - partitionDepth)
                                            ? inSelectedPartition
                                            : selectedRows.contains(Arrays.copyOf(path.keyBytes, depth));
                            if (inSelectedRow)
                                put(out, path, content);
                        }
                        else if (rowDepth >= 0 && inSelectedRow)
                        {
                            put(out, path, content);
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

        ByteBuffer liveTrieBuffer = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        boolean ownsPooled = false;
        long liveTrieRoot = 0L;
        if (!selected.isEmpty())
        {
            try (PooledDirectDataOutputBuffer buffer = new PooledDirectDataOutputBuffer(4096))
            {
                liveTrieRoot = OnDiskTrieWriter.write(out, false, serDe, buffer);
                if (buffer.getLength() > 0)
                {
                    liveTrieBuffer = buffer.detach();
                    ownsPooled = true;
                }
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize top-k trie response", e);
            }
        }

        try
        {
            // The compact response holds the selected rows in key order; rowOrder lists them by rank.
            List<ResultRow> inKeyOrder = new ArrayList<>(selected);
            inKeyOrder.sort(Comparator.comparingInt(r -> r.index));
            int[] compactIndex = new int[allRows.size()];
            for (int i = 0; i < inKeyOrder.size(); i++)
                compactIndex[inKeyOrder.get(i).index] = i;
            int[] rowOrder = new int[selected.size()];
            for (int i = 0; i < selected.size(); i++)
                rowOrder[i] = compactIndex[selected.get(i).index];

            ByteBuffer lastPartitionKey = null;
            byte[] lastClusteringPath = null;
            if (!inKeyOrder.isEmpty())
            {
                ResultRow last = inKeyOrder.get(inKeyOrder.size() - 1);
                lastClusteringPath = Arrays.copyOfRange(last.path, last.partitionPrefix.length, last.path.length);
                if (!merged.isSinglePartition())
                {
                    ByteComparable pk = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, last.partitionPrefix);
                    lastPartitionKey = BufferDecoratedKey.fromByteComparable(pk, TrieBackedPartition.BYTE_COMPARABLE_VERSION, metadata.partitioner).getKey();
                }
            }

            long logicalSize = allRows.isEmpty() ? 0L : merged.logicalLiveDataSize * selected.size() / allRows.size();
            int flags = TrieReadResponse.FLAG_SUMMARY_IS_EXACT | (merged.flags & TrieReadResponse.FLAG_SINGLE_PARTITION);
            TrieReadResponse.TrieDataResponse compact = new TrieReadResponse.TrieDataResponse(
                flags,
                merged.tableSchemaVersion,
                merged.viewGeneration,
                merged.truncateGeneration,
                selected.size(),
                logicalSize,
                merged.singlePartitionKey,
                lastPartitionKey,
                lastClusteringPath,
                Collections.emptyList(),
                merged.liveEncodingStats,
                merged.staticColumnNames,
                merged.staticColumnIndexes,
                merged.regularColumnNames,
                merged.regularColumnIndexes,
                liveTrieBuffer,
                ownsPooled,
                liveTrieRoot,
                TrieReadResponse.DeletionSummary.exact(EncodingStats.NO_STATS, EMPTY_BYTES, 0L, EMPTY_BYTES));
            return new TrieReadResult(command, metadata, Collections.singletonList(compact), rowOrder);
        }
        catch (Throwable t)
        {
            if (ownsPooled)
                BufferPools.forNetworking().put(liveTrieBuffer);
            throw t;
        }
    }

    private static void put(InMemoryTrie<Object> out, TriePathReconstructor path, Object content)
    {
        byte[] key = Arrays.copyOf(path.keyBytes, path.keyPos);
        try
        {
            out.putSingleton(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, key), content, (a, b) -> b);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("Top-k trie response exceeded in-memory trie capacity", e);
        }
    }

    private TrieTableSerDe.ContentSerDe contentSerDe(EncodingStats stats)
    {
        SerializationHeader header = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), stats);
        DeserializationHelper helper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
        return new TrieTableSerDe.ContentSerDe(header, helper, false);
    }

    private static Trie<Object> openLive(TrieReadResponse.TrieDataResponse rsp, TrieTableSerDe.ContentSerDe serDe)
    {
        return OnDiskTrie.open(rsp.liveTrieBuffer(), serDe, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, rsp.liveTrieRootPos);
    }

    /// Returns the trie column index of `column` in `rsp`, or -1 if the response does not carry it.
    private static int columnIndexIn(TrieReadResponse.TrieDataResponse rsp, ColumnMetadata column)
    {
        ByteBuffer[] names = column.isStatic() ? rsp.staticColumnNames : rsp.regularColumnNames;
        int[] indexes = column.isStatic() ? rsp.staticColumnIndexes : rsp.regularColumnIndexes;
        for (int i = 0; i < names.length; i++)
        {
            if (names[i].equals(column.name.bytes))
                return indexes[i];
        }
        return -1;
    }

    /// Lists the CQL rows of `rsp` in key order, with raw slice offsets and timestamp of regular column `sortIdx`
    /// when `sortIdx >= 0`, without copying cell payloads.
    private List<ResultRow> readRows(TrieReadResponse.TrieDataResponse rsp, int sortIdx)
    {
        List<ResultRow> rows = new ArrayList<>(rsp.rowCount);
        if (rsp.liveTrieLength() == 0 || rsp.liveTrieRootPos <= 0)
            return rows;
        ByteBuffer liveBuf = rsp.liveTrieBuffer();
        byte[] heapBacking = liveBuf.hasArray() ? liveBuf.array() : null;
        int heapBaseOffset = heapBacking != null ? liveBuf.arrayOffset() + liveBuf.position() : 0;
        int directBasePos = liveBuf.position();
        boolean selectsFullPartition = command.selectsFullPartition();
        SerializationHeader liveHeader = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), rsp.liveEncodingStats);
        OnDiskCursor.DataDeserializer<RawPayload> rawSerDe = (in, len) -> {
            long start = OnDiskCursor.position(in);
            int tag = in.readUnsignedByte();
            if (tag == TrieTableSerDe.TYPE_CELL)
            {
                int flags = in.readUnsignedByte();
                boolean isDeleted = (flags & TrieTableSerDe.CELL_IS_DELETED) != 0;
                boolean isExpiring = (flags & TrieTableSerDe.CELL_IS_EXPIRING) != 0;
                long ts = liveHeader.readTimestamp(in);
                if (isDeleted || isExpiring)
                    liveHeader.readLocalDeletionTime(in, MessagingService.VERSION_DS_21);
                if (isExpiring)
                    liveHeader.readTTL(in);
                int valOff = (int) OnDiskCursor.position(in);
                int valLen = (int) ((start + len) - valOff);
                return new RawPayload(tag, ts, valOff, Math.max(0, valLen));
            }
            return new RawPayload(tag, 0L, 0, 0);
        };
        Trie<RawPayload> trie = OnDiskTrie.open(liveBuf.duplicate(),
                                                rawSerDe,
                                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                false,
                                                rsp.liveTrieRootPos);
        int[] colEnd = new int[1];
        try (Cursor<RawPayload> cursor = trie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            int partitionDepth = rsp.isSinglePartition() ? 0 : -1;
            byte[] partitionPrefix = EMPTY_BYTES;
            boolean partitionHasRows = false;
            boolean partitionHasStatic = false;
            int rowDepth = -1;
            boolean rowIsStatic = false;
            ResultRow row = null;
            while (true)
            {
                int depth = path.keyPos;
                if (rowDepth >= 0 && depth <= rowDepth)
                {
                    if (row != null && row.live)
                    {
                        rows.add(row);
                        partitionHasRows = true;
                    }
                    row = null;
                    rowDepth = -1;
                }
                RawPayload content = BasicCursor.content(cursor, pos);
                if (content != null)
                {
                    if (content.tag == TrieTableSerDe.TYPE_PARTITION_MARKER || content.tag == TrieTableSerDe.TYPE_PARTITION_DATA)
                    {
                        if (partitionDepth >= 0 && !partitionHasRows && partitionHasStatic && selectsFullPartition)
                            rows.add(new ResultRow(rows.size(), staticPath(partitionPrefix), partitionPrefix));
                        partitionDepth = depth;
                        partitionPrefix = Arrays.copyOf(path.keyBytes, depth);
                        partitionHasRows = false;
                        partitionHasStatic = false;
                    }
                    else if ((content.tag == TrieTableSerDe.TYPE_LIVENESS || content.tag == TrieTableSerDe.TYPE_EMPTY_LIVENESS)
                             && rowDepth < 0 && depth > partitionDepth)
                    {
                        rowDepth = depth;
                        rowIsStatic = TrieBackedPartition.isStaticClusteringPath(path.keyBytes, partitionDepth, depth - partitionDepth);
                        if (!rowIsStatic)
                        {
                            row = new ResultRow(rows.size(), Arrays.copyOf(path.keyBytes, depth), partitionPrefix);
                            row.live = content.tag == TrieTableSerDe.TYPE_LIVENESS;
                        }
                    }
                    else if (content.tag == TrieTableSerDe.TYPE_CELL && rowDepth >= 0)
                    {
                        if (rowIsStatic)
                        {
                            partitionHasStatic = true;
                        }
                        else if (row != null)
                        {
                            row.live = true;
                            if (sortIdx >= 0)
                            {
                                int colIdx = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowDepth, depth, colEnd);
                                if (colIdx == sortIdx && colEnd[0] == depth)
                                {
                                    if (scored)
                                    {
                                        row.setSortPresence(content.timestamp);
                                    }
                                    else if (heapBacking != null)
                                    {
                                        row.setRawValue(heapBacking, heapBaseOffset + content.valOffset, content.valLength, content.timestamp);
                                    }
                                    else
                                    {
                                        byte[] copy = new byte[content.valLength];
                                        ByteBuffer dup = liveBuf.duplicate();
                                        dup.position(directBasePos + content.valOffset);
                                        dup.get(copy);
                                        row.setRawValue(copy, 0, copy.length, content.timestamp);
                                    }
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
            if (row != null && row.live)
            {
                rows.add(row);
                partitionHasRows = true;
            }
            if (partitionDepth >= 0 && !partitionHasRows && partitionHasStatic && selectsFullPartition)
                rows.add(new ResultRow(rows.size(), staticPath(partitionPrefix), partitionPrefix));
        }
        return rows;
    }

    private static final class RawPayload
    {
        final int tag;
        final long timestamp;
        final int valOffset;
        final int valLength;

        RawPayload(int tag, long timestamp, int valOffset, int valLength)
        {
            this.tag = tag;
            this.timestamp = timestamp;
            this.valOffset = valOffset;
            this.valLength = valLength;
        }
    }

    private static byte[] staticPath(byte[] partitionPrefix)
    {
        byte[] path = Arrays.copyOf(partitionPrefix, partitionPrefix.length + 1);
        path[partitionPrefix.length] = (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE;
        return path;
    }

    private static final class ResultRow
    {
        /// Position of the row in the key order of its response.
        final int index;
        final byte[] path;
        final byte[] partitionPrefix;
        boolean live;
        boolean hasSortValue;
        @Nullable
        byte[] valueBytes;
        int valueOffset;
        int valueLength;
        long sortTimestamp;
        float score;
        long scoreTimestamp;

        ResultRow(int index, byte[] path, byte[] partitionPrefix)
        {
            this.index = index;
            this.path = path;
            this.partitionPrefix = partitionPrefix;
        }

        boolean hasValue()
        {
            return hasSortValue;
        }

        void setSortPresence(long timestamp)
        {
            this.hasSortValue = true;
            this.sortTimestamp = timestamp;
        }

        void setRawValue(byte[] bytes, int offset, int length, long timestamp)
        {
            this.hasSortValue = true;
            this.valueBytes = bytes;
            this.valueOffset = offset;
            this.valueLength = length;
            this.sortTimestamp = timestamp;
        }

        void setScore(float score, long scoreTimestamp)
        {
            this.score = score;
            this.scoreTimestamp = scoreTimestamp;
        }
    }
}
