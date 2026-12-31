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

package org.apache.cassandra.index.sai.memory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.db.memtable.TrieDecodedForm;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.vector.AbstractMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeConcatIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeLazyIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemoryIndex.PkWithFrequency;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * Compact integer-row-ID memtable index for {@code index_analyzer} text SAI columns without positions.
 * <p>
 * Reuses {@link MemoryText} for varint postings and incremental radix-sorted term runs, tracks exact
 * document lengths for BM25 scoring, and maps live row IDs once per row on flush.
 */
public final class CompactTextMemtableIndex extends AbstractMemtableIndex
{
    private final ShardBoundaries boundaries;
    private final CompactTextShard[] parts;
    private final AbstractType<?> validator;
    private final boolean tableHasClustering;
    private final boolean canProbePrimaryKeys;
    private final boolean hasExactKeys;
    private final LongAdder writeCount = new LongAdder();
    private final LongAdder estimatedOnHeapMemoryUsed = new LongAdder();
    private final AtomicBoolean isFlushRequested = new AtomicBoolean();
    private final Context sensorContext;
    private final RequestTracker requestTracker;

    public static boolean isEligible(IndexContext indexContext, Version version)
    {
        return version.onOrAfter(Version.JA)
               && V10OnDiskFormat.supportsBM25(indexContext)
               && indexContext.getDefinition().isRegular()
               && !indexContext.hasPositions()
               && version.onDiskFormat().indexFeatureSet().isRowAware()
               && TypeUtil.isUTF8OrAscii(indexContext.getValidator())
               && indexContext.getIndexMetadata() != null
               && indexContext.getIndexMetadata().options.containsKey(LuceneAnalyzer.INDEX_ANALYZER);
    }

    public CompactTextMemtableIndex(IndexContext indexContext, Memtable memtable, Version version)
    {
        this(indexContext, memtable, AbstractShardedMemtable.getDefaultShardCount(), -1, version);
    }

    @VisibleForTesting
    public CompactTextMemtableIndex(IndexContext indexContext, Memtable memtable, int partCount, Version version)
    {
        this(indexContext, memtable, Math.max(partCount, AbstractShardedMemtable.getDefaultShardCount()), partCount, version);
    }

    private CompactTextMemtableIndex(IndexContext indexContext, Memtable memtable, int shardCount, int requestedPartCount, Version version)
    {
        super(indexContext, memtable, version);
        this.validator = indexContext.getValidator();
        TableMetadata tableMetadata = indexContext.columnFamilyStore().metadata();
        this.tableHasClustering = !tableMetadata.clusteringColumns().isEmpty();
        this.hasExactKeys = hasExactKeys(tableMetadata);
        this.canProbePrimaryKeys = hasExactKeys || memtable instanceof TrieMemtable;
        this.sensorContext = Context.from(indexContext);
        this.requestTracker = RequestTracker.instance;
        this.boundaries = indexContext.columnFamilyStore().localRangeSplits(shardCount);

        int totalShards = boundaries.shardCount();
        int partCount = requestedPartCount > 0 ? Math.min(totalShards, requestedPartCount) : MemoryText.partCount(totalShards);
        this.parts = new CompactTextShard[partCount];
        for (int p = 0; p < partCount; p++)
        {
            int firstShard = firstShardOfPart(p, totalShards, partCount);
            int lastShard = firstShardOfPart(p + 1, totalShards, partCount) - 1;
            AbstractBounds<PartitionPosition> firstBounds = boundaries.getBounds(firstShard);
            AbstractBounds<PartitionPosition> lastBounds = boundaries.getBounds(lastShard);
            PartitionPosition left = p == 0
                                     ? indexContext.columnFamilyStore().getPartitioner().getMinimumToken().minKeyBound()
                                     : firstBounds.left;
            boolean inclLeft = p == 0 || firstBounds.inclusiveLeft();
            AbstractBounds<PartitionPosition> bounds = AbstractBounds.bounds(left, inclLeft,
                                                                             lastBounds.right, lastBounds.inclusiveRight());
            this.parts[p] = new CompactTextShard(indexContext, version, keyFactory, bounds);
        }
    }

    /**
     * @return whether equal keys have the same bytes, whatever source they come from
     */
    private static boolean hasExactKeys(TableMetadata metadata)
    {
        for (ColumnMetadata col : metadata.clusteringColumns())
        {
            if (!TrieDecodedForm.decodesExactly(col.type))
                return false;
        }
        return true;
    }

    private static int partForShard(int shard, int totalShards, int partCount)
    {
        return (int) ((long) shard * partCount / totalShards);
    }

    private static int firstShardOfPart(int part, int totalShards, int partCount)
    {
        return (int) (((long) part * totalShards + partCount - 1) / partCount);
    }

    private int partForKey(DecoratedKey key)
    {
        return partForShard(boundaries.getShardForKey(key), boundaries.shardCount(), parts.length);
    }

    private int partForToken(Token token)
    {
        return partForShard(boundaries.getShardForToken(token), boundaries.shardCount(), parts.length);
    }

    private int endPartForBounds(AbstractBounds<PartitionPosition> keyRange)
    {
        return keyRange.right.isMinimum() ? parts.length - 1 : partForToken(keyRange.right.getToken());
    }

    @Override
    public Memtable getMemtable()
    {
        return memtable;
    }

    @Override
    public long writeCount()
    {
        return writeCount.sum();
    }

    @Override
    public long estimatedOnHeapMemoryUsed()
    {
        return estimatedOnHeapMemoryUsed.sum();
    }

    @Override
    public long estimatedOffHeapMemoryUsed()
    {
        return 0L;
    }

    @Override
    public boolean isEmpty()
    {
        return getRowCount() == 0;
    }

    public boolean hasFailedWrite()
    {
        for (int i = 0; i < parts.length; i++)
        {
            if (parts[i].hasFailedWrite())
                return true;
        }
        return false;
    }

    public boolean hasSkippedTerms()
    {
        for (int i = 0; i < parts.length; i++)
        {
            if (parts[i].hasSkippedTerms())
                return true;
        }
        return false;
    }

    @Override
    public int getRowCount()
    {
        int count = 0;
        for (int i = 0; i < parts.length; i++)
            count += parts[i].liveRowCount();
        return count;
    }

    @Override
    public long getApproximateTermCount()
    {
        long count = 0L;
        for (int i = 0; i < parts.length; i++)
            count += parts[i].totalTermCount();
        return count;
    }

    @Override
    @Nullable
    public ByteBuffer getMinTerm()
    {
        return null;
    }

    @Override
    @Nullable
    public ByteBuffer getMaxTerm()
    {
        return null;
    }

    private void trackOnHeap(long allocatedBytes, Memtable memtable, OpOrder.Group opGroup, @Nullable RequestSensors sensors)
    {
        if (allocatedBytes <= 0L)
            return;
        memtable.markExtraOnHeapUsed(allocatedBytes, opGroup);
        estimatedOnHeapMemoryUsed.add(allocatedBytes);
        if (sensors != null)
            sensors.incrementSensor(sensorContext, Type.INDEX_WRITE_BYTES, allocatedBytes);
    }

    private void maybeRequestFlush(CompactTextShard shard)
    {
        if (shard.isNearlyFull() && isFlushRequested.compareAndSet(false, true))
            memtable.signalFlushRequired(ColumnFamilyStore.FlushReason.INDEX_MEMTABLE_LIMIT, true);
    }

    @Override
    public void index(DecoratedKey key, Clustering clustering, ByteBuffer value, Memtable memtable, OpOrder.Group opGroup)
    {
        index(key, clustering, value, memtable, opGroup, null);
    }

    @Override
    public void index(DecoratedKey key, Clustering clustering, ByteBuffer value, Memtable memtable, OpOrder.Group opGroup, @Nullable Row row)
    {
        if (value == null)
            return;

        RequestSensors sensors = requestTracker.get();
        CompactTextShard shard = parts[partForKey(key)];
        shard.addOrUpdate(key, clustering, value, bytes -> trackOnHeap(bytes, memtable, opGroup, sensors), row);
        writeCount.increment();
        maybeRequestFlush(shard);
        onIndexUpdated();
    }

    @Override
    public void update(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, ByteBuffer newValue, Memtable memtable, OpOrder.Group opGroup)
    {
        update(key, clustering, oldValue, newValue, memtable, opGroup, null, true);
    }

    @Override
    public void update(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, ByteBuffer newValue, Memtable memtable, OpOrder.Group opGroup, @Nullable Row newRow)
    {
        update(key, clustering, oldValue, newValue, memtable, opGroup, newRow, true);
    }

    @Override
    public void remove(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, Memtable memtable, OpOrder.Group opGroup)
    {
        update(key, clustering, oldValue, null, memtable, opGroup, null, false);
    }

    private void update(DecoratedKey key,
                        Clustering<?> clustering,
                        @Nullable ByteBuffer oldValue,
                        @Nullable ByteBuffer newValue,
                        Memtable memtable,
                        OpOrder.Group opGroup,
                        @Nullable Row newRow,
                        boolean countWrite)
    {
        boolean indexesOld = oldValue != null;
        boolean indexesNew = newValue != null;
        if (!indexesOld && !indexesNew)
            return;

        if (indexesOld && indexesNew && oldValue.remaining() == newValue.remaining() && validator.compare(oldValue, newValue) == 0)
            return;

        RequestSensors sensors = requestTracker.get();
        CompactTextShard shard = parts[partForKey(key)];
        if (indexesNew)
            shard.addOrUpdate(key, clustering, newValue, bytes -> trackOnHeap(bytes, memtable, opGroup, sensors), newRow);
        else
            shard.remove(key, clustering, bytes -> trackOnHeap(bytes, memtable, opGroup, sensors));

        if (countWrite)
            writeCount.increment();
        maybeRequestFlush(shard);
        onIndexUpdated();
    }

    @Override
    public void update(DecoratedKey key, Clustering clustering, Iterator<ByteBuffer> oldValues, Iterator<ByteBuffer> newValues, Memtable memtable, OpOrder.Group opGroup)
    {
        throw new UnsupportedOperationException("CompactTextMemtableIndex does not support collection columns");
    }

    @Override
    public void update(DecoratedKey key, Clustering clustering, Iterator<ByteBuffer> oldValues, Iterator<ByteBuffer> newValues, Memtable memtable, OpOrder.Group opGroup, @Nullable Row newRow)
    {
        throw new UnsupportedOperationException("CompactTextMemtableIndex does not support collection columns");
    }

    @Override
    public KeyRangeIterator search(QueryContext queryContext, Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        Expression.Op op = expression.getOp();
        if (op == Expression.Op.MATCH || op == Expression.Op.EQ)
        {
            byte[] termBytes = expression.lower == null ? ByteArrayUtil.EMPTY_BYTE_ARRAY
                                                        : ByteBufferUtil.getArray(expression.lower.value.encoded);
            return searchExact(queryContext, termBytes, keyRange, -1);
        }

        int startPart = partForToken(keyRange.left.getToken());
        int endPart = endPartForBounds(keyRange);

        KeyRangeConcatIterator.Builder builder = KeyRangeConcatIterator.builder(endPart - startPart + 1);
        for (int p = startPart; p <= endPart; p++)
        {
            CompactTextShard shard = parts[p];
            long liveRows = shard.liveRowCount();
            if (liveRows == 0L)
                continue;
            AbstractBounds<PartitionPosition> shardRange = shard.keyBounds();
            PrimaryKey minKey = keyFactory.createTokenOnly(shardRange.left.getToken());
            PrimaryKey maxKey = keyFactory.createTokenOnly(shardRange.right.getToken());
            builder.add(new KeyRangeLazyIterator(() -> searchShardWords(shard, queryContext, expression, keyRange), minKey, maxKey, liveRows));
        }
        return builder.build();
    }

    @VisibleForTesting
    public KeyRangeIterator searchExact(@Nullable QueryContext queryContext,
                                        byte[] termBytes,
                                        AbstractBounds<PartitionPosition> keyRange,
                                        int maxVisitedOverride)
    {
        int startPart = partForToken(keyRange.left.getToken());
        int endPart = endPartForBounds(keyRange);

        int firstNonEmpty = -1;
        int lastNonEmpty = -1;
        long totalExpected = 0L;
        for (int p = startPart; p <= endPart; p++)
        {
            long partCount = parts[p].rawPostingCount(termBytes);
            if (partCount > 0L)
            {
                if (firstNonEmpty < 0)
                    firstNonEmpty = p;
                lastNonEmpty = p;
                totalExpected += partCount;
            }
        }
        if (firstNonEmpty < 0)
            return KeyRangeIterator.empty();

        PrimaryKey minKey = keyFactory.createTokenOnly(parts[firstNonEmpty].keyBounds().left.getToken());
        PrimaryKey maxKey = keyFactory.createTokenOnly(parts[lastNonEmpty].keyBounds().right.getToken());
        return new CompactTextExactIterator(queryContext, termBytes, keyRange, firstNonEmpty, lastNonEmpty, minKey, maxKey, totalExpected, maxVisitedOverride);
    }

    private KeyRangeIterator searchShardWords(CompactTextShard shard,
                                              @Nullable QueryContext queryContext,
                                              Expression expression,
                                              AbstractBounds<PartitionPosition> keyRange)
    {
        switch (expression.getOp())
        {
            case PREFIX:
                byte[] prefix = ByteBufferUtil.getArray(expression.lower.value.encoded);
                return shard.searchWords(queryContext, prefix, AutomatonQueries.prefixUpperBound(prefix), null, keyRange);

            case AUTOMATON:
                CompiledAutomaton automaton = expression.getAutomaton();
                if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
                    return KeyRangeIterator.empty();
                byte[] commonPrefix = expression.getAutomatonCommonPrefix();
                byte[] upper = commonPrefix.length == 0 ? null : AutomatonQueries.prefixUpperBound(commonPrefix);
                return shard.searchWords(queryContext, commonPrefix, upper, automaton, keyRange);

            default:
                throw new IllegalArgumentException("Unsupported expression: " + expression);
        }
    }

    private final class CompactTextExactIterator extends KeyRangeIterator
    {
        @Nullable
        private final QueryContext queryContext;
        private final byte[] termBytes;
        private final AbstractBounds<PartitionPosition> keyRange;
        private final int startPart;
        private final int endPart;
        private final int maxVisitedOverride;

        private int curPart;
        private KeyRangeIterator curIter;

        private CompactTextExactIterator(@Nullable QueryContext queryContext,
                                         byte[] termBytes,
                                         AbstractBounds<PartitionPosition> keyRange,
                                         int startPart,
                                         int endPart,
                                         PrimaryKey minKey,
                                         PrimaryKey maxKey,
                                         long expectedCount,
                                         int maxVisitedOverride)
        {
            super(minKey, maxKey, expectedCount);
            this.queryContext = queryContext;
            this.termBytes = termBytes;
            this.keyRange = keyRange;
            this.startPart = startPart;
            this.curPart = startPart;
            this.endPart = endPart;
            this.maxVisitedOverride = maxVisitedOverride;
        }

        @Override
        public boolean supportsContains()
        {
            return canProbePrimaryKeys;
        }

        @Override
        public boolean canProbeKey(PrimaryKey key)
        {
            return canProbePrimaryKeys && !key.isTokenOnly() && (!tableHasClustering || key.hasClustering());
        }

        @Override
        public void containsKeys(PrimaryKey[] keys, int count, boolean[] matches)
        {
            Arrays.fill(matches, 0, count, false);
            int i = 0;
            while (i < count)
            {
                int part = partForKey(keys[i].partitionKey());
                int runEnd = i + 1;
                while (runEnd < count && partForKey(keys[runEnd].partitionKey()) == part)
                    runEnd++;
                if (part >= startPart && part <= endPart)
                    parts[part].containsExactBatch(queryContext, termBytes, keyRange, keys, i, runEnd, matches);
                i = runEnd;
            }
        }

        @Override
        protected PrimaryKey computeNext()
        {
            while (true)
            {
                if (curIter != null && curIter.hasNext())
                    return curIter.next();
                if (curIter != null)
                {
                    FileUtils.closeQuietly(curIter);
                    curIter = null;
                    curPart++;
                }
                while (curPart <= endPart && parts[curPart].rawPostingCount(termBytes) == 0L)
                    curPart++;
                if (curPart > endPart)
                    return endOfData();
                curIter = parts[curPart].searchExact(queryContext, memtable, termBytes, keyRange, canProbePrimaryKeys, maxVisitedOverride, parts.length);
            }
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            if (curPart > endPart)
                return;
            int targetPart = partForToken(nextKey.token());
            if (targetPart < curPart)
                return;
            if (targetPart > endPart)
            {
                if (curIter != null)
                {
                    FileUtils.closeQuietly(curIter);
                    curIter = null;
                }
                curPart = endPart + 1;
                return;
            }
            if (targetPart > curPart)
            {
                if (curIter != null)
                {
                    FileUtils.closeQuietly(curIter);
                    curIter = null;
                }
                curPart = targetPart;
            }
            if (curIter == null)
            {
                while (curPart <= endPart && parts[curPart].rawPostingCount(termBytes) == 0L)
                    curPart++;
                if (curPart > endPart)
                    return;
                curIter = parts[curPart].searchExact(queryContext, memtable, termBytes, keyRange, canProbePrimaryKeys, maxVisitedOverride, parts.length);
            }
            curIter.skipTo(nextKey);
        }

        @Override
        public void close() throws IOException
        {
            if (curIter != null)
            {
                FileUtils.closeQuietly(curIter);
                curIter = null;
            }
        }
    }

    @Override
    public long estimateMatchingRowsCount(Expression expression)
    {
        switch (expression.getOp())
        {
            case MATCH:
            case EQ:
                return estimateExact(expression);
            case NOT_EQ:
                if (!IndexContext.canSubtractMatches(expression))
                    return Memtable.estimateRowCount(memtable);
                return Math.max(0L, Memtable.estimateRowCount(memtable) - estimateExact(expression));
            case PREFIX:
                byte[] prefix = ByteBufferUtil.getArray(expression.lower.value.encoded);
                return estimatePrefixAcrossShards(prefix, AutomatonQueries.prefixUpperBound(prefix));
            case AUTOMATON:
                if (expression.getAutomaton().type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
                    return 0L;
                byte[] commonPrefix = expression.getAutomatonCommonPrefix();
                if (commonPrefix.length == 0)
                    return getRowCount();
                return estimatePrefixAcrossShards(commonPrefix, AutomatonQueries.prefixUpperBound(commonPrefix));
            default:
                throw new IllegalArgumentException("Unsupported expression: " + expression);
        }
    }

    private long estimateExact(Expression expression)
    {
        byte[] termBytes = expression.lower == null ? ByteArrayUtil.EMPTY_BYTE_ARRAY
                                                    : ByteBufferUtil.getArray(expression.lower.value.encoded);
        long total = 0L;
        for (int i = 0; i < parts.length; i++)
            total += parts[i].estimateExact(termBytes);
        return total;
    }

    private long estimatePrefixAcrossShards(byte[] lower, @Nullable byte[] upper)
    {
        long total = 0L;
        for (int i = 0; i < parts.length; i++)
            total += parts[i].estimatePrefix(lower, upper);
        return total;
    }

    @Override
    public List<CloseableIterator<PrimaryKeyWithSortKey>> orderBy(QueryContext queryContext,
                                                                  Orderer orderer,
                                                                  Expression slice,
                                                                  AbstractBounds<PartitionPosition> keyRange,
                                                                  int limit)
    {
        if (!orderer.isBM25())
            throw new UnsupportedOperationException("CompactTextMemtableIndex supports only BM25 ordering");

        if (hasSkippedTerms())
            return List.of(orderByBm25WithSkippedTerms(queryContext, orderer, keyRange));

        int startPart = partForToken(keyRange.left.getToken());
        int endPart = endPartForBounds(keyRange);
        return List.of(scoreBm25(queryContext, orderer, startPart, endPart, keyRange, null));
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(QueryContext queryContext,
                                                                   List<PrimaryKey> keys,
                                                                   Orderer orderer,
                                                                   int limit)
    {
        if (!orderer.isBM25())
            throw new UnsupportedOperationException("CompactTextMemtableIndex supports only BM25 ordering");

        if (keys.isEmpty())
            return CloseableIterator.emptyIterator();

        if (hasSkippedTerms())
            return orderByBm25FromCells(queryContext, keys.iterator(), orderer);

        List<PrimaryKey> sortedKeys = ensureSorted(keys);
        int startPart = partForToken(sortedKeys.get(0).token());
        int endPart = partForToken(sortedKeys.get(sortedKeys.size() - 1).token());
        long postingsCost = estimateBm25PostingsCost(orderer, startPart, endPart);
        if (keys.size() < postingsCost)
            return orderByBm25FromCells(queryContext, keys.iterator(), orderer);

        return scoreBm25(queryContext, orderer, startPart, endPart, null, sortedKeys);
    }

    private static List<PrimaryKey> ensureSorted(List<PrimaryKey> keys)
    {
        for (int i = 1; i < keys.size(); i++)
        {
            if (keys.get(i - 1).compareTo(keys.get(i)) > 0)
            {
                List<PrimaryKey> copy = new ArrayList<>(keys);
                Collections.sort(copy);
                return copy;
            }
        }
        return keys;
    }

    private long estimateBm25PostingsCost(Orderer orderer, int startPart, int endPart)
    {
        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        if (queryTerms.isEmpty())
            return 0L;
        boolean isConjunction = !orderer.isDisjunctiveBM25();
        long cost = isConjunction ? Long.MAX_VALUE : 0L;
        for (int i = 0; i < queryTerms.size(); i++)
        {
            byte[] termBytes = ByteBufferUtil.getArray(queryTerms.get(i));
            long termRows = 0L;
            for (int p = startPart; p <= endPart; p++)
                termRows += parts[p].rawPostingCount(termBytes);
            cost = isConjunction ? Math.min(cost, termRows) : cost + termRows;
        }
        return cost;
    }

    private CloseableIterator<PrimaryKeyWithSortKey> orderByBm25WithSkippedTerms(QueryContext queryContext,
                                                                                 Orderer orderer,
                                                                                 AbstractBounds<PartitionPosition> keyRange)
    {
        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        List<KeyRangeIterator> termIterators = new ArrayList<>(queryTerms.size());
        for (int i = 0; i < queryTerms.size(); i++)
        {
            Expression expr = new Expression(indexContext).add(Operator.ANALYZER_MATCHES, queryTerms.get(i));
            termIterators.add(search(queryContext, expr, keyRange));
        }
        KeyRangeIterator candidates = orderer.isDisjunctiveBM25()
                                      ? KeyRangeUnionIterator.build(termIterators)
                                      : KeyRangeIntersectionIterator.builder(termIterators).withTimeoutChecks(queryContext).build();
        try
        {
            return orderByBm25FromCells(queryContext, candidates, orderer);
        }
        finally
        {
            FileUtils.closeQuietly(candidates);
        }
    }

    private CloseableIterator<PrimaryKeyWithSortKey> orderByBm25FromCells(QueryContext queryContext,
                                                                          Iterator<? extends PrimaryKey> keyIt,
                                                                          Orderer orderer)
    {
        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        AbstractAnalyzer analyzer = indexContext.getAnalyzerFactory().create();
        Iterator<BM25Utils.DocTF> it = new AbstractIterator<BM25Utils.DocTF>()
        {
            @Override
            protected BM25Utils.DocTF computeNext()
            {
                while (keyIt.hasNext())
                {
                    PrimaryKey pk = keyIt.next();
                    queryContext.checkpoint();
                    Cell<?> cell = memtable.getCellForKey(pk.partitionKey(), pk.clustering(), indexContext.getDefinition());
                    BM25Utils.DocTF doc = BM25Utils.EagerDocTF.createFromDocument(pk, cell, analyzer, orderer);
                    if (doc != null)
                        return doc;
                }
                return endOfData();
            }
        };
        return BM25Utils.computeScores(queryContext,
                                       it,
                                       queryTerms,
                                       orderer.bm25stats,
                                       indexContext,
                                       memtable,
                                       orderer.bm25stats.hasOldFormatIndex(),
                                       version.onOrAfter(Version.JA));
    }

    private CloseableIterator<PrimaryKeyWithSortKey> scoreBm25(QueryContext queryContext,
                                                               Orderer orderer,
                                                               int startPart,
                                                               int endPart,
                                                               @Nullable AbstractBounds<PartitionPosition> keyRange,
                                                               @Nullable List<PrimaryKey> sortedAllowedKeys)
    {
        List<ByteBuffer> queryTerms = orderer.getQueryTerms();
        if (queryTerms.isEmpty())
            return CloseableIterator.emptyIterator();

        byte[][] queryTermBytes = new byte[queryTerms.size()][];
        for (int i = 0; i < queryTerms.size(); i++)
            queryTermBytes[i] = ByteBufferUtil.getArray(queryTerms.get(i));

        boolean isDisjunctive = orderer.isDisjunctiveBM25();
        List<BM25Utils.DocTF> docs = new ArrayList<>();
        for (int p = startPart; p <= endPart; p++)
        {
            forEachPartRowMatch(p, partVisibleRows(p), queryContext, queryTermBytes, orderer.minimumTerms(), keyRange, sortedAllowedKeys, (pk, tfs, docLength) -> {
                BM25Utils.DocTF document = new IndexedDocTF(pk, docLength, queryTerms, tfs);
                if (!isDisjunctive || orderer.matches(document))
                    docs.add(document);
            });
        }

        return BM25Utils.computeScores(queryContext,
                                       docs.iterator(),
                                       queryTerms,
                                       orderer.bm25stats,
                                       indexContext,
                                       memtable,
                                       orderer.bm25stats.hasOldFormatIndex(),
                                       version.onOrAfter(Version.JA));
    }

    /**
     * Consumer for direct multi-column BM25 scoring over compact text memtable postings.
     */
    public interface TermMatchConsumer
    {
        void accept(PrimaryKey primaryKey, int termFrequency, int docLength);
    }

    /**
     * Consumer of the rows that match several terms, with the frequency of each term in the order of the terms.
     */
    public interface RowMatchConsumer
    {
        void accept(PrimaryKey primaryKey, int[] termFrequencies, int docLength);
    }

    public int partCount()
    {
        return parts.length;
    }

    public int[] partRange(AbstractBounds<PartitionPosition> keyRange)
    {
        return new int[]{ partForToken(keyRange.left.getToken()), endPartForBounds(keyRange) };
    }

    public AbstractBounds<PartitionPosition> partKeyBounds(int part)
    {
        return parts[part].keyBounds();
    }

    public int partVisibleRows(int part)
    {
        return parts[part].visibleRows();
    }

    public boolean partIsLive(int part, int row, int visibleRows)
    {
        return parts[part].isLive(row, visibleRows);
    }

    @Nullable
    public PrimaryKey partPrimaryKeyOrNull(int part, int row)
    {
        return parts[part].primaryKeyOrNull(row);
    }

    public void addWordLists(List<Words> out, @Nullable QueryContext queryContext)
    {
        for (int i = 0; i < parts.length; i++)
        {
            Words words = parts[i].wordList(queryContext);
            if (words != null)
                out.add(words);
        }
    }

    public long estimatePartTermCount(int part, byte[] termBytes)
    {
        return parts[part].rawPostingCount(termBytes);
    }

    public void forEachPartTermMatch(int part,
                                     int visibleRows,
                                     QueryContext queryContext,
                                     byte[] termBytes,
                                     @Nullable AbstractBounds<PartitionPosition> keyRange,
                                     @Nullable List<PrimaryKey> sortedAllowedKeys,
                                     TermMatchConsumer consumer)
    {
        parts[part].forEachTermMatch(visibleRows, queryContext, termBytes, keyRange, sortedAllowedKeys, consumer);
    }

    public void forEachPartRowMatch(int part,
                                    int visibleRows,
                                    QueryContext queryContext,
                                    byte[][] termBytes,
                                    int minimumTerms,
                                    @Nullable AbstractBounds<PartitionPosition> keyRange,
                                    @Nullable List<PrimaryKey> sortedAllowedKeys,
                                    RowMatchConsumer consumer)
    {
        parts[part].forEachRowMatch(visibleRows, queryContext, termBytes, minimumTerms, keyRange, sortedAllowedKeys, hasExactKeys, consumer);
    }

    @Override
    public Iterator<Pair<ByteComparable.Preencoded, List<PkWithFrequency>>> iterator(DecoratedKey min, DecoratedKey max)
    {
        throw new UnsupportedOperationException("CompactTextMemtableIndex flushes via prepareFlush");
    }

    /**
     * Maps every live row ID in overlapping parts to its SSTable row ID once, populating {@code presentRows}
     * and {@code docLengths}, and returns a streaming iterator of sorted terms and remapped postings.
     */
    public CompactTermsIterator prepareFlush(RowMapping rowMapping,
                                             @Nullable BitSet presentRows,
                                             @Nullable Int2IntHashMap docLengths,
                                             ByteComparable.Version encodingVersion)
    {
        int minPart = partForKey(rowMapping.minKey.partitionKey());
        int maxPart = partForKey(rowMapping.maxKey.partitionKey());

        List<MemoryText.SortedWords> activeWords = new ArrayList<>(maxPart - minPart + 1);
        List<int[]> activeRowMaps = new ArrayList<>(maxPart - minPart + 1);

        for (int p = minPart; p <= maxPart; p++)
        {
            CompactTextShard shard = parts[p];
            int[] rowMap = shard.buildFlushRowMap(rowMapping, presentRows, docLengths);
            if (rowMap != null)
            {
                activeWords.add(shard.text().words(0, ByteArrayUtil.EMPTY_BYTE_ARRAY, rowMap.length));
                activeRowMaps.add(rowMap);
            }
        }

        return new CompactTermsIterator(activeWords, activeRowMaps, encodingVersion);
    }

    public static final class CompactTermsIterator implements TermsIterator
    {
        private final MemoryText.SortedWords[] cursors;
        private final int[][] rowMaps;
        private final BytesRef[] heads;
        private final ByteComparable.Version encodingVersion;

        private byte[] termBytes;
        private int termOffset;
        private int termLen;
        // Each entry packs (sstableRowId << 32) | (frequency & 0xFFFFFFFFL).
        private long[] postings = new long[128];
        private int postingCount;
        private boolean hasBuffered;

        private byte[] firstTerm;
        private byte[] lastTermBlock;
        private int lastTermOffset;
        private int lastTermLen;
        private int minSSTableRowId = Integer.MAX_VALUE;
        private int maxSSTableRowId = -1;

        private final ReusablePostingList postingList = new ReusablePostingList();

        private CompactTermsIterator(List<MemoryText.SortedWords> activeWords,
                                     List<int[]> activeRowMaps,
                                     ByteComparable.Version encodingVersion)
        {
            this.encodingVersion = encodingVersion;
            int count = activeWords.size();
            this.cursors = new MemoryText.SortedWords[count];
            this.rowMaps = new int[count][];
            this.heads = new BytesRef[count];
            for (int i = 0; i < count; i++)
            {
                this.cursors[i] = activeWords.get(i);
                this.rowMaps[i] = activeRowMaps.get(i);
                this.heads[i] = this.cursors[i].next();
            }
        }

        private boolean advance()
        {
            if (hasBuffered)
                return true;

            int count = cursors.length;
            while (true)
            {
                int minIdx = -1;
                for (int i = 0; i < count; i++)
                {
                    if (heads[i] == null)
                        continue;
                    if (minIdx < 0 || compareBytesRef(heads[i], heads[minIdx]) < 0)
                        minIdx = i;
                }
                if (minIdx < 0)
                    return false;

                BytesRef chosen = heads[minIdx];
                // MemoryText stores words in immutable blocks, so these slice coordinates remain valid for the flush.
                termBytes = chosen.bytes;
                termOffset = chosen.offset;
                termLen = chosen.length;

                postingCount = 0;
                boolean needsFullSort = false;
                for (int i = 0; i < count; i++)
                {
                    if (heads[i] == null)
                        continue;
                    if (i == minIdx || compareBytesRef(heads[i], termBytes, termOffset, termLen) == 0)
                    {
                        int shardStart = postingCount;
                        int[] map = rowMaps[i];
                        MemoryText.Rows rows = cursors[i].rows();
                        for (int memRow = rows.next(); memRow != RowIterator.END; memRow = rows.next())
                        {
                            int sstableRowId = map[memRow];
                            if (sstableRowId < 0)
                                continue;
                            if (postingCount == postings.length)
                                postings = Arrays.copyOf(postings, postings.length * 2);
                            postings[postingCount++] = ((long) sstableRowId << 32) | (rows.frequency() & 0xFFFFFFFFL);
                        }
                        if (postingCount - shardStart > 1)
                            Arrays.sort(postings, shardStart, postingCount);
                        if (shardStart > 0 && postingCount > shardStart && postings[shardStart] < postings[shardStart - 1])
                            needsFullSort = true;
                        heads[i] = cursors[i].next();
                    }
                }

                if (postingCount == 0)
                    continue;

                if (needsFullSort)
                    Arrays.sort(postings, 0, postingCount);

                int firstRow = (int) (postings[0] >>> 32);
                int lastRow = (int) (postings[postingCount - 1] >>> 32);
                if (firstRow < minSSTableRowId)
                    minSSTableRowId = firstRow;
                if (lastRow > maxSSTableRowId)
                    maxSSTableRowId = lastRow;

                if (firstTerm == null)
                    firstTerm = Arrays.copyOfRange(termBytes, termOffset, termOffset + termLen);
                lastTermBlock = termBytes;
                lastTermOffset = termOffset;
                lastTermLen = termLen;

                hasBuffered = true;
                return true;
            }
        }

        @Override
        public boolean hasNext()
        {
            return advance();
        }

        @Override
        public ByteComparable next()
        {
            if (!advance())
                throw new NoSuchElementException();
            hasBuffered = false;
            return ByteComparable.preencoded(encodingVersion, termBytes, termOffset, termLen);
        }

        @Override
        public PostingList postings()
        {
            postingList.reset(postingCount);
            return postingList;
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            return firstTerm != null ? ByteBuffer.wrap(firstTerm) : null;
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            return lastTermBlock != null
                   ? ByteBuffer.wrap(Arrays.copyOfRange(lastTermBlock, lastTermOffset, lastTermOffset + lastTermLen))
                   : null;
        }

        public long getMinSSTableRowId()
        {
            return minSSTableRowId;
        }

        public long getMaxSSTableRowId()
        {
            return maxSSTableRowId;
        }

        @Override
        public void close()
        {
        }

        private final class ReusablePostingList implements PostingList
        {
            private int size;
            private int index;
            private int currentFrequency;

            private void reset(int count)
            {
                this.size = count;
                this.index = 0;
                this.currentFrequency = 0;
            }

            @Override
            public int nextPosting()
            {
                if (index >= size)
                    return END_OF_STREAM;
                long entry = postings[index++];
                currentFrequency = (int) entry;
                return (int) (entry >>> 32);
            }

            @Override
            public int size()
            {
                return size;
            }

            @Override
            public int frequency()
            {
                return currentFrequency;
            }

            @Override
            public int advance(int targetRowID)
            {
                throw new UnsupportedOperationException();
            }
        }
    }

    static final class IndexedDocTF implements BM25Utils.DocTF
    {
        private final PrimaryKey pk;
        private final int docLength;
        private final List<ByteBuffer> queryTerms;
        private final int[] tfs;

        IndexedDocTF(PrimaryKey pk, int docLength, List<ByteBuffer> queryTerms, int[] tfs)
        {
            this.pk = pk;
            this.docLength = docLength;
            this.queryTerms = queryTerms;
            this.tfs = tfs;
        }

        @Override
        public int getTermFrequency(ByteBuffer term)
        {
            for (int i = 0; i < queryTerms.size(); i++)
            {
                ByteBuffer q = queryTerms.get(i);
                if (q == term || q.equals(term))
                    return tfs[i];
            }
            return 0;
        }

        @Override
        public int termCount()
        {
            return docLength;
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score)
        {
            return new PrimaryKeyWithScore(context, source, pk, score);
        }

        @Override
        public PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score)
        {
            return new PrimaryKeyWithScore(context, source, pk, score, false);
        }
    }

    @VisibleForTesting
    public static final class BucketedKeyRangeIterator extends KeyRangeIterator
    {
        private static final int BUCKET_BITS = 7;
        private static final int BUCKETS = 1 << BUCKET_BITS;
        private static final int BUCKET_THRESHOLD = BUCKETS * 2;
        private static final int CHECKPOINT_SORT_THRESHOLD = 4096;

        @Nullable
        private final QueryContext queryContext;
        private final PrimaryKey[] keys;
        @Nullable
        private final int[] bucketStarts;
        private final int size;
        private final long minU;
        private final long maxU;
        private final int shift;
        private long sortedLo;
        private long sortedHi;
        private int curBucket;
        private int curIdx;
        private int checkpoints;

        public static KeyRangeIterator create(@Nullable QueryContext queryContext, PrimaryKey[] keys, int count)
        {
            if (count == 0)
                return KeyRangeIterator.empty();
            if (count <= BUCKET_THRESHOLD || !(keys[0].token() instanceof LongToken))
                return sorted(queryContext, keys, count);

            PrimaryKey minKey = keys[0];
            PrimaryKey maxKey = keys[0];
            long minU = toUnsigned(minKey);
            long maxU = minU;
            for (int i = 1; i < count; i++)
            {
                if (queryContext != null)
                    queryContext.checkpointPeriodically(i);
                PrimaryKey pk = keys[i];
                long u = toUnsigned(pk);
                int cmpMin = Long.compareUnsigned(u, minU);
                if (cmpMin < 0 || (cmpMin == 0 && pk.compareTo(minKey) < 0))
                {
                    minU = u;
                    minKey = pk;
                }
                int cmpMax = Long.compareUnsigned(u, maxU);
                if (cmpMax > 0 || (cmpMax == 0 && pk.compareTo(maxKey) > 0))
                {
                    maxU = u;
                    maxKey = pk;
                }
            }

            long span = maxU - minU;
            if (span == 0L)
                return sorted(queryContext, keys, count);

            int shift = Math.max(0, (Long.SIZE - BUCKET_BITS) - Long.numberOfLeadingZeros(span));
            int[] starts = new int[BUCKETS + 1];
            for (int i = 0; i < count; i++)
            {
                if (queryContext != null)
                    queryContext.checkpointPeriodically(i);
                int b = (int) ((toUnsigned(keys[i]) - minU) >>> shift);
                starts[b + 1]++;
            }
            for (int b = 1; b <= BUCKETS; b++)
                starts[b] += starts[b - 1];

            int[] writePos = Arrays.copyOf(starts, BUCKETS);
            PrimaryKey[] bucketed = new PrimaryKey[count];
            for (int i = 0; i < count; i++)
            {
                if (queryContext != null)
                    queryContext.checkpointPeriodically(i);
                PrimaryKey pk = keys[i];
                int b = (int) ((toUnsigned(pk) - minU) >>> shift);
                bucketed[writePos[b]++] = pk;
            }
            return new BucketedKeyRangeIterator(queryContext, bucketed, starts, count, minKey, maxKey, minU, maxU, shift);
        }

        private static BucketedKeyRangeIterator sorted(@Nullable QueryContext queryContext, PrimaryKey[] keys, int count)
        {
            sortSlice(queryContext, keys, 0, count);
            return new BucketedKeyRangeIterator(queryContext, keys, null, count, keys[0], keys[count - 1], 0L, 0L, 0);
        }

        private BucketedKeyRangeIterator(@Nullable QueryContext queryContext,
                                         PrimaryKey[] keys,
                                         @Nullable int[] bucketStarts,
                                         int count,
                                         PrimaryKey minKey,
                                         PrimaryKey maxKey,
                                         long minU,
                                         long maxU,
                                         int shift)
        {
            super(minKey, maxKey, count);
            this.queryContext = queryContext;
            this.keys = keys;
            this.bucketStarts = bucketStarts;
            this.size = count;
            this.minU = minU;
            this.maxU = maxU;
            this.shift = shift;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(checkpoints++);
            if (bucketStarts == null)
            {
                if (curIdx >= size)
                    return endOfData();
                return keys[curIdx++];
            }
            advanceToNonEmptyBucket();
            if (curBucket >= BUCKETS)
                return endOfData();
            ensureBucketSorted(curBucket);
            return keys[curIdx++];
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            if (bucketStarts == null)
            {
                curIdx = binarySearch(keys, curIdx, size, nextKey);
                return;
            }
            advanceToNonEmptyBucket();
            if (curBucket >= BUCKETS)
                return;

            long targetU = toUnsigned(nextKey);
            if (Long.compareUnsigned(targetU, maxU) > 0)
            {
                curBucket = BUCKETS;
                curIdx = size;
                return;
            }
            if (Long.compareUnsigned(targetU, minU) < 0)
                return;

            int targetBucket = Math.min(BUCKETS - 1, (int) ((targetU - minU) >>> shift));
            if (targetBucket < curBucket)
                return;
            if (targetBucket > curBucket)
            {
                curBucket = targetBucket;
                curIdx = bucketStarts[curBucket];
                advanceToNonEmptyBucket();
                if (curBucket >= BUCKETS || curBucket > targetBucket)
                    return;
            }
            ensureBucketSorted(curBucket);
            curIdx = binarySearch(keys, curIdx, bucketStarts[curBucket + 1], nextKey);
            advanceToNonEmptyBucket();
        }

        private void advanceToNonEmptyBucket()
        {
            while (curBucket < BUCKETS && curIdx >= bucketStarts[curBucket + 1])
            {
                curBucket++;
                if (queryContext != null)
                    queryContext.checkpointPeriodically(checkpoints++);
            }
        }

        private void ensureBucketSorted(int bucket)
        {
            long bit = 1L << (bucket & 63);
            if (bucket < 64)
            {
                if ((sortedLo & bit) != 0L)
                    return;
                sortedLo |= bit;
            }
            else
            {
                if ((sortedHi & bit) != 0L)
                    return;
                sortedHi |= bit;
            }
            int start = bucketStarts[bucket];
            int end = bucketStarts[bucket + 1];
            sortSlice(queryContext, keys, start, end);
        }

        private static void sortSlice(@Nullable QueryContext queryContext, PrimaryKey[] keys, int fromIndex, int toIndex)
        {
            int len = toIndex - fromIndex;
            if (len <= 1)
                return;
            if (queryContext != null && len > CHECKPOINT_SORT_THRESHOLD)
            {
                int[] comparisons = new int[1];
                Arrays.sort(keys, fromIndex, toIndex, (a, b) -> {
                    queryContext.checkpointPeriodically(comparisons[0]++);
                    return a.compareTo(b);
                });
            }
            else
            {
                Arrays.sort(keys, fromIndex, toIndex);
            }
        }

        private static int binarySearch(PrimaryKey[] keys, int lo, int hi, PrimaryKey target)
        {
            if (lo < hi && keys[lo].compareTo(target) >= 0)
                return lo;
            while (lo < hi)
            {
                int mid = (lo + hi) >>> 1;
                if (keys[mid].compareTo(target) < 0)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            return lo;
        }

        private static long toUnsigned(PrimaryKey pk)
        {
            return ((LongToken) pk.token()).getLongValue() ^ Long.MIN_VALUE;
        }

        @Override
        public void close() throws IOException
        {
        }
    }

    private static int compareBytesRef(BytesRef a, BytesRef b)
    {
        return Arrays.compareUnsigned(a.bytes, a.offset, a.offset + a.length,
                                      b.bytes, b.offset, b.offset + b.length);
    }

    private static int compareBytesRef(BytesRef a, byte[] b, int bOffset, int bLen)
    {
        return Arrays.compareUnsigned(a.bytes, a.offset, a.offset + a.length, b, bOffset, bOffset + bLen);
    }
}
