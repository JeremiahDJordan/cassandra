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
import java.util.PriorityQueue;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.PooledDirectDataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FastByteOperations;

/// Coordinator selection of the global top-k rows of an SAI `ORDER BY` read from the trie responses of its replicas.
///
/// When only one replica returned data, its response is passed on untouched with a row order computed from its
/// scores or sort column values. Otherwise the responses are reconciled by [TrieDataResolver] and the best `LIMIT`
/// rows are copied into a new response. Either way the result carries a [TrieReadResult#rowOrder()], so the rows are
/// never sorted again by `TopKProcessor`.
///
/// Each replica returns up to `LIMIT` rows, so with many of them most rows have no chance. The responses are then first
/// reduced to all versions of the rows that rank first in any of them. That is enough if after the reconciliation the
/// first `LIMIT` rows still rank before every version that was left out.
public final class TrieTopKResolver
{
    private static final Comparator<byte[]> UNSIGNED = (a, b) -> FastByteOperations.compareUnsigned(a, 0, a.length, b, 0, b.length);

    private final ReadCommand command;
    private final TableMetadata metadata;
    private final IndexContext sortContext;
    private final ColumnMetadata sortColumn;
    private final boolean scored;
    private final ColumnMetadata scoreColumn;
    private final boolean descending;
    private final TrieCellByteComparator valueComparator;
    private final int limit;

    private TrieTopKResolver(ReadCommand command, Orderer orderer)
    {
        this.command = command;
        this.metadata = command.metadata();
        this.sortContext = orderer.context;
        this.sortColumn = sortContext.getDefinition();
        this.scored = orderer.isANN() || orderer.isBM25();
        this.scoreColumn = ColumnMetadata.syntheticScoreColumn(sortColumn, FloatType.instance);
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
        TrieReadResponse.TrieDataResponse keep = null;
        try
        {
            TrieReadResponse.TrieDataResponse only = singleContributor(responses);
            if (only != null)
            {
                TrieReadResult result = new TrieTopKResolver(command, orderer).orderSingle(only);
                keep = only;
                return result;
            }
            return new TrieTopKResolver(command, orderer).mergeAndSelect(consistencyLevel, requestTime, responses);
        }
        catch (FallbackException e)
        {
            return null;
        }
        finally
        {
            releaseAll(responses, keep);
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

    /// Returns the only response that carries rows or deletions, or null if several do.
    @Nullable
    private static TrieReadResponse.TrieDataResponse singleContributor(List<TrieDataResolver.ReplicaResponse> responses)
    {
        TrieReadResponse.TrieDataResponse found = null;
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
            if (rsp.rowCount == 0 && rsp.deletionSummary.isEmpty())
                continue;
            if (found != null)
                return null;
            found = rsp;
        }
        return found != null ? found : responses.get(0).response;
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
            return new TrieReadResult(command, metadata, Collections.singletonList(rsp), rowOrder,
                                      scoreColumn, rsp.rowScores);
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
        int rowCount = 0;
        for (int i = 0; i < responses.size(); i++)
        {
            TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
            if (rsp.summaryMode() != TrieSummaryMode.EXACT || rsp.hasMoreData())
                throw new FallbackException("Top-k responses need exact deletion summaries");
            if (scored && rsp.rowCount > 0 && !rsp.hasRowScores())
                throw new FallbackException("Response to an ANN or BM25 read has no row scores");
            rowCount += rsp.rowCount;
        }

        // Every replica of a row can return it.
        int replicas = Keyspace.open(metadata.keyspace).getReplicationStrategy().getReplicationFactor().allReplicas;
        for (long count = (long) limit * replicas; count <= rowCount / 2; count *= 4)
        {
            TrieReadResult result = mergeFirstRows(consistencyLevel, requestTime, responses, (int) count);
            if (result != null)
                return result;
        }
        return merge(consistencyLevel, requestTime, responses, null);
    }

    /// Merges the `count` rows that rank first in the responses. Returns null if others could be in the result.
    @Nullable
    private TrieReadResult mergeFirstRows(ConsistencyLevel consistencyLevel,
                                          Dispatcher.RequestTime requestTime,
                                          List<TrieDataResolver.ReplicaResponse> responses,
                                          int count)
    {
        PriorityQueue<ResultRow> first = new PriorityQueue<>(count, rankComparator().reversed());
        for (int i = 0; i < responses.size(); i++)
            addFirstRows(responses.get(i).response, count, first);
        ResultRow last = first.peek();
        if (last == null)
            return null;
        TreeSet<byte[]> paths = new TreeSet<>(UNSIGNED);
        for (ResultRow row : first)
            paths.add(row.path);
        byte[][] sortedPaths = paths.toArray(new byte[0][]);

        List<TrieDataResolver.ReplicaResponse> reduced = new ArrayList<>(responses.size());
        try
        {
            for (int i = 0; i < responses.size(); i++)
            {
                TrieReadResponse.TrieDataResponse rsp = copyRows(responses.get(i).response, sortedPaths, responses.get(i).response.deletionSummary);
                if (rsp.rowCount > 0 || rsp.liveTrieLength() > 0 || !rsp.deletionSummary.isEmpty())
                    reduced.add(new TrieDataResolver.ReplicaResponse(responses.get(i).replica, rsp));
            }
            return merge(consistencyLevel, requestTime, reduced, last);
        }
        finally
        {
            releaseAll(reduced, null);
        }
    }

    /// Adds the rows of `rsp` that are among the first `count` of those in `first`, which has the last of them at its head.
    private void addFirstRows(TrieReadResponse.TrieDataResponse rsp, int count, PriorityQueue<ResultRow> first)
    {
        if (rsp.rowCount == 0)
            return;
        int end = rsp.rowCount;
        while (scored && first.size() == count && end > 0 && rsp.rowScores[end - 1] < first.peek().score)
            --end;
        Comparator<ResultRow> comparator = rankComparator();
        int sortIdx = scored ? -1 : columnIndexIn(rsp, sortColumn);
        try (RowWalk walk = new RowWalk(rsp))
        {
            int index = -1;
            while (index < end - 1 && walk.next())
            {
                if (!walk.isRow())
                {
                    if (scored && hasOneRowPerPartition() && first.size() == count && rsp.rowScores[index + 1] < first.peek().score)
                    {
                        ++index;
                        walk.skipPartition();
                    }
                    continue;
                }
                ++index;
                ByteBuffer value = scored ? null : walk.readValue(sortIdx);
                if (!scored && value == null)
                    continue;
                if (!scored)
                    value = sortContext.sortKey(value);
                ResultRow last = first.size() < count ? null : first.peek();
                if (last != null && compareRank(scored ? rsp.rowScores[index] : 0, value, last.score, last.valueSlice) > 0)
                    continue;
                ResultRow row = new ResultRow(index, walk.copyRowPath());
                if (scored)
                    row.setScore(rsp.rowScores[index], rsp.rowScoreTimestamps[index]);
                else
                    row.setSortValue(value, 0);
                if (last != null)
                {
                    if (comparator.compare(row, last) > 0)
                        continue;
                    first.poll();
                }
                first.add(row);
            }
        }
    }

    private boolean hasOneRowPerPartition()
    {
        return metadata.comparator.size() == 0;
    }

    /// Reconciles the responses and selects the first `limit` rows. Returns null if there are fewer up to `last`, unless
    /// that is null.
    @Nullable
    private TrieReadResult merge(ConsistencyLevel consistencyLevel,
                                 Dispatcher.RequestTime requestTime,
                                 List<TrieDataResolver.ReplicaResponse> responses,
                                 @Nullable ResultRow last)
    {
        // The score of a merged row comes from the replica whose sort cell won reconciliation.
        TreeMap<byte[], long[]> scores = new TreeMap<>(UNSIGNED);
        if (scored)
        {
            for (int i = 0; i < responses.size(); i++)
            {
                TrieReadResponse.TrieDataResponse rsp = responses.get(i).response;
                if (rsp.rowCount == 0)
                    continue;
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
            if (last != null && (candidates.size() < limit || rankComparator().compare(candidates.get(limit - 1), last) > 0))
                return null;
            List<ResultRow> selected = candidates.size() > limit ? candidates.subList(0, limit) : candidates;

            byte[][] paths = new byte[selected.size()][];
            for (int i = 0; i < paths.length; i++)
                paths[i] = selected.get(i).path;
            Arrays.sort(paths, UNSIGNED);
            int[] rowOrder = new int[paths.length];
            float[] rowScores = new float[paths.length];
            for (int i = 0; i < paths.length; i++)
            {
                ResultRow row = selected.get(i);
                int index = Arrays.binarySearch(paths, row.path, UNSIGNED);
                rowOrder[i] = index;
                rowScores[index] = row.score;
            }
            return new TrieReadResult(command, metadata, Collections.singletonList(copyRows(merged, paths, TrieReadResponse.DeletionSummary.NONE)), rowOrder,
                                      scoreColumn, scored ? rowScores : null);
        }
        finally
        {
            merged.release();
        }
    }

    /// Orders rows by their score or value, and then by their key.
    private Comparator<ResultRow> rankComparator()
    {
        return (a, b) -> {
            int c = scored || (a.hasValue() && b.hasValue())
                    ? compareRank(a.score, a.valueSlice, b.score, b.valueSlice)
                    : Boolean.compare(!a.hasValue(), !b.hasValue());
            return c != 0 ? c : UNSIGNED.compare(a.path, b.path);
        };
    }

    private int compareRank(float scoreA, @Nullable ByteBuffer valueA, float scoreB, @Nullable ByteBuffer valueB)
    {
        if (scored)
            return Float.compare(scoreB, scoreA);
        int c = valueComparator.compare(valueA, valueB);
        return descending ? -c : c;
    }

    /// Copies those rows of `rsp` whose path is in `paths`, which are in key order, into a new response, with their scores
    /// and the static rows of the partitions that `paths` has rows of.
    private TrieReadResponse.TrieDataResponse copyRows(TrieReadResponse.TrieDataResponse rsp,
                                                       byte[][] paths,
                                                       TrieReadResponse.DeletionSummary deletionSummary)
    {
        RefCountedTrieBuffer liveTrie = RefCountedTrieBuffer.EMPTY;
        long root = 0;
        int rowCount = 0;
        float[] scores = rsp.hasRowScores() ? new float[paths.length] : null;
        long[] scoreTimestamps = rsp.hasRowScores() ? new long[paths.length] : null;
        if (paths.length > 0 && rsp.rowCount > 0)
        {
            int size = (int) Math.min(rsp.liveTrieLength(), 256 + 2L * rsp.liveTrieLength() * paths.length / rsp.rowCount);
            try (PooledDirectDataOutputBuffer buffer = new PooledDirectDataOutputBuffer(Math.max(256, size));
                 ForwardOnDiskTrieWriter<ByteBuffer> writer = new ForwardOnDiskTrieWriter<>(buffer, OnDiskTrieWriter.DataSerializer.compact((out, v) -> out.write(v)));
                 RowWalk walk = new RowWalk(rsp))
            {
                int next = 0;
                int index = -1;
                while (walk.next())
                {
                    int c = -1;
                    while (next < paths.length && (c = walk.comparePath(paths[next])) > 0)
                        ++next;
                    if (next == paths.length)
                        break;
                    if (walk.isRow())
                    {
                        ++index;
                        if (c != 0)
                            continue;
                        if (scores != null)
                        {
                            if (index >= rsp.rowCount)
                                throw new FallbackException("Response has more than " + rsp.rowCount + " rows");
                            scores[rowCount] = rsp.rowScores[index];
                            scoreTimestamps[rowCount] = rsp.rowScoreTimestamps[index];
                        }
                        ++rowCount;
                        walk.copyRow(writer);
                    }
                    else if (walk.isInPartitionOf(paths[next]))
                    {
                        if (walk.isPartition())
                        {
                            ByteBuffer content = walk.partitionContent();
                            writer.addRaw(walk.path.keyBytes, walk.path.keyPos, content, content.position(), content.remaining());
                        }
                        else
                        {
                            walk.copyRow(writer);
                        }
                    }
                    else if (walk.isPartition() && (scores == null || hasOneRowPerPartition()))
                    {
                        ++index;
                        walk.skipPartition();
                    }
                }
                root = writer.finish();
                if (buffer.getLength() > 0)
                    liveTrie = RefCountedTrieBuffer.wrapPooled(buffer.detach());
            }
            catch (IOException e)
            {
                throw new IllegalStateException("Failed to serialize top-k trie response", e);
            }
        }
        return TrieReadResponse.TrieDataResponse.builder()
                                                .flags(rsp.flags)
                                                .tableSchemaVersion(rsp.tableSchemaVersion)
                                                .generations(rsp.viewGeneration, rsp.truncateGeneration)
                                                .rowCount(rowCount)
                                                .logicalLiveDataSize(rsp.rowCount == 0 ? 0 : rsp.logicalLiveDataSize * rowCount / rsp.rowCount)
                                                .singlePartitionKey(rsp.singlePartitionKey)
                                                .liveEncodingStats(rsp.liveEncodingStats)
                                                .staticColumns(rsp.staticColumnNames, rsp.staticColumnIndexes)
                                                .regularColumns(rsp.regularColumnNames, rsp.regularColumnIndexes)
                                                .liveTrie(liveTrie, root)
                                                .deletionSummary(deletionSummary)
                                                .rowScores(scores == null ? null : Arrays.copyOf(scores, rowCount),
                                                           scoreTimestamps == null ? null : Arrays.copyOf(scoreTimestamps, rowCount))
                                                .build();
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

    /// Lists the CQL rows of `rsp` in key order, with the sort key and timestamp of regular column
    /// `sortIdx` when `sortIdx >= 0`.
    private List<ResultRow> readRows(TrieReadResponse.TrieDataResponse rsp, int sortIdx)
    {
        List<ResultRow> rows = new ArrayList<>(rsp.rowCount);
        if (rsp.liveTrieLength() == 0 || rsp.liveTrieRootPos <= 0)
            return rows;
        boolean selectsFullPartition = command.selectsFullPartition();
        TrieCellCodec.ReusableDecoder decoder = new TrieCellCodec.ReusableDecoder(rsp.liveEncodingStats);
        Trie<TrieCellCodec.ReusableDecoder> trie = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                                                   decoder,
                                                                   TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                   false,
                                                                   rsp.liveTrieRootPos);
        int[] colEnd = new int[1];
        try (Cursor<TrieCellCodec.ReusableDecoder> cursor = trie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            long pos = cursor.getPositionAndAssertFresh();
            int partitionDepth = rsp.isSinglePartition() ? 0 : -1;
            byte[] partitionPrefix = ByteArrayUtil.EMPTY_BYTE_ARRAY;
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
                if (BasicCursor.content(cursor, pos) != null)
                {
                    int tag = decoder.type;
                    if (tag == TrieCellCodec.TYPE_PARTITION_MARKER || tag == TrieCellCodec.TYPE_PARTITION_DATA)
                    {
                        if (partitionDepth >= 0 && !partitionHasRows && partitionHasStatic && selectsFullPartition)
                            rows.add(new ResultRow(rows.size(), staticPath(partitionPrefix)));
                        partitionDepth = depth;
                        partitionPrefix = Arrays.copyOf(path.keyBytes, depth);
                        partitionHasRows = false;
                        partitionHasStatic = false;
                    }
                    else if ((tag == TrieCellCodec.TYPE_LIVENESS || tag == TrieCellCodec.TYPE_EMPTY_LIVENESS)
                             && rowDepth < 0 && depth > partitionDepth)
                    {
                        rowDepth = depth;
                        rowIsStatic = TrieBackedPartition.isStaticClusteringPath(path.keyBytes, partitionDepth, depth - partitionDepth);
                        if (!rowIsStatic)
                        {
                            row = new ResultRow(rows.size(), Arrays.copyOf(path.keyBytes, depth));
                            row.live = tag == TrieCellCodec.TYPE_LIVENESS;
                        }
                    }
                    else if ((tag == TrieCellCodec.TYPE_CELL || tag == TrieCellCodec.TYPE_PACKED_CELLS) && rowDepth >= 0)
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
                                        row.setSortPresence(decoder.timestamp);
                                    else
                                        row.setSortValue(sortContext.sortKey(decoder.valueSlice), decoder.timestamp);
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
                rows.add(new ResultRow(rows.size(), staticPath(partitionPrefix)));
        }
        return rows;
    }

    /// Goes through the partitions and rows of a response in key order. As the content of the trie, this has the type and
    /// place of the payload of the node that the cursor went to last.
    private static final class RowWalk implements OnDiskCursor.DataDeserializer<RowWalk>, ForwardOnDiskTrieWriter.BranchWriter, AutoCloseable
    {
        private final OnDiskCursor<RowWalk> cursor;
        private final int[] columnEnd = new int[1];
        private long position;
        private int payloadType;
        private long payloadStart;
        /// If the payload is a cell, where its value starts.
        private long valueStart;
        private long payloadEnd;

        private boolean isStarted;
        private boolean isPartition;
        /// The position of the current partition or row, and whether to go on after its branch.
        private long branchPosition;
        private boolean skipsBranch;

        /// The path to the current partition or row. After [#readValue] it goes on into the row.
        final TriePathReconstructor path = new TriePathReconstructor();
        int partitionLength;
        private int rowLength;

        RowWalk(TrieReadResponse.TrieDataResponse rsp)
        {
            cursor = (OnDiskCursor<RowWalk>) OnDiskTrie.open(rsp.liveTrieBuffer(), this, TrieBackedPartition.BYTE_COMPARABLE_VERSION, false, rsp.liveTrieRootPos)
                                                       .cursor(Direction.FORWARD);
        }

        @Override
        public boolean isCompact()
        {
            return true;
        }

        @Override
        public RowWalk deserialize(DataInputPlus in, int length) throws IOException
        {
            payloadStart = OnDiskCursor.position(in);
            payloadEnd = payloadStart + length;
            return readHeader(in.readUnsignedByte(), in);
        }

        @Override
        public RowWalk deserialize(int first, DataInputPlus in, int length) throws IOException
        {
            payloadEnd = OnDiskCursor.position(in) + length;
            return readHeader(first, in);
        }

        private RowWalk readHeader(int header, DataInputPlus in) throws IOException
        {
            payloadType = TrieCellCodec.type(header);
            if (payloadType == TrieCellCodec.TYPE_CELL)
            {
                TrieCellCodec.skipTimes(header, in);
                valueStart = OnDiskCursor.position(in);
            }
            return this;
        }

        /// Goes to the next partition or row, or returns false if there are no more.
        boolean next()
        {
            if (!isStarted)
                position = cursor.getPositionAndAssertFresh();
            else if (skipsBranch)
                moveTo(cursor.skipTo(Cursor.positionForSkippingBranch(branchPosition)));
            else if (isPartition)
                moveTo(cursor.advanceMultiple(path));
            isStarted = true;
            for (; !Cursor.isExhausted(position); moveTo(cursor.advanceMultiple(path)))
            {
                if (BasicCursor.content(cursor, position) == null)
                    continue;
                boolean isRow = payloadType == TrieCellCodec.TYPE_LIVENESS || payloadType == TrieCellCodec.TYPE_EMPTY_LIVENESS;
                isPartition = payloadType == TrieCellCodec.TYPE_PARTITION_MARKER || payloadType == TrieCellCodec.TYPE_PARTITION_DATA;
                if (!isRow && !isPartition)
                    continue;
                branchPosition = position;
                skipsBranch = isRow;
                if (isRow)
                    rowLength = path.keyPos;
                else
                    partitionLength = path.keyPos;
                return true;
            }
            return false;
        }

        /// Makes [#next] go on after the current partition.
        void skipPartition()
        {
            skipsBranch = true;
        }

        private void moveTo(long next)
        {
            if (!Cursor.isExhausted(next))
                TrieReadMergeResolver.advancePath(path, position, next);
            position = next;
        }

        boolean isPartition()
        {
            return isPartition;
        }

        /// Whether this is at a row that is not the static one.
        boolean isRow()
        {
            return !isPartition && !TrieBackedPartition.isStaticClusteringPath(path.keyBytes, partitionLength, rowLength - partitionLength);
        }

        int comparePath(byte[] other)
        {
            return FastByteOperations.compareUnsigned(path.keyBytes, 0, path.keyPos, other, 0, other.length);
        }

        boolean isInPartitionOf(byte[] other)
        {
            return other.length >= partitionLength
                   && FastByteOperations.compareUnsigned(path.keyBytes, 0, partitionLength, other, 0, partitionLength) == 0;
        }

        byte[] copyRowPath()
        {
            return Arrays.copyOf(path.keyBytes, rowLength);
        }

        /// The content of the current partition.
        ByteBuffer partitionContent()
        {
            return cursor.dataAt(payloadStart, payloadEnd);
        }

        /// Reads the value of a simple column of the current row, or null if it has none.
        @Nullable
        ByteBuffer readValue(int columnIndex)
        {
            while (true)
            {
                moveTo(cursor.advanceMultiple(path));
                if (Cursor.isExhausted(position) || Cursor.depth(position) <= Cursor.depth(branchPosition))
                {
                    skipsBranch = false;
                    return null;
                }
                if (BasicCursor.content(cursor, position) == null || payloadType != TrieCellCodec.TYPE_CELL)
                    continue;
                int index = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowLength, path.keyPos, columnEnd);
                if (index >= columnIndex)
                    return index == columnIndex ? cursor.dataAt(valueStart, payloadEnd) : null;
            }
        }

        /// Copies the current row to `writer`.
        void copyRow(ForwardOnDiskTrieWriter<ByteBuffer> writer) throws IOException
        {
            if (cursor.isAtLeafWithPath())
            {
                // a row without cells
                ByteBuffer content = cursor.dataAt(payloadStart, payloadEnd);
                writer.addRaw(path.keyBytes, path.keyPos, content, content.position(), content.remaining());
            }
            else
            {
                writer.addBranch(path.keyBytes, path.keyPos, this);
            }
        }

        @Override
        public void writeTo(DataOutputPlus out) throws IOException
        {
            long end = cursor.currentNodePosition();
            for (long start = cursor.currentBranchStart(); start < end; )
            {
                ByteBuffer data = cursor.dataAt(start, end);
                start += data.remaining();
                out.write(data);
            }
        }

        @Override
        public void close()
        {
            cursor.close();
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
        boolean live;
        boolean hasSortValue;
        @Nullable
        ByteBuffer valueSlice;
        long sortTimestamp;
        float score;
        long scoreTimestamp;

        ResultRow(int index, byte[] path)
        {
            this.index = index;
            this.path = path;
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

        void setSortValue(ByteBuffer valueSlice, long timestamp)
        {
            this.hasSortValue = true;
            this.valueSlice = valueSlice;
            this.sortTimestamp = timestamp;
        }

        void setScore(float score, long scoreTimestamp)
        {
            this.score = score;
            this.scoreTimestamp = scoreTimestamp;
        }
    }
}
