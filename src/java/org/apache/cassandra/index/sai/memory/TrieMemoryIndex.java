/*
 * All changes to the original code are Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.memory;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.LongConsumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.concurrent.FastThreadLocal;
import org.agrona.collections.IntArrayList;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.disk.v6.TermsDistribution;
import org.apache.cassandra.index.sai.geo.GeoBoxes;
import org.apache.cassandra.index.sai.geo.GeoCover;
import org.apache.cassandra.index.sai.geo.GeoKeyRanges;
import org.apache.cassandra.index.sai.geo.GeoNearest;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithDistance;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeys;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.AbstractGuavaIterator;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.BinaryHeap;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.automaton.CompiledAutomaton;

public class TrieMemoryIndex extends MemoryIndex
{
    private static final Logger logger = LoggerFactory.getLogger(TrieMemoryIndex.class);
    private static final int MINIMUM_QUEUE_SIZE = 128;
    // key ranges of places up to this size are read instead of divided
    private static final int MAX_KEYS_OF_SMALL_RANGE = 128;
    private static final int INTEGER_CACHE_LOW = -128;
    private static final int INTEGER_CACHE_HIGH = 127;
    private static final long BOXED_INTEGER_SIZE = ObjectSizes.measure(Integer.valueOf(INTEGER_CACHE_HIGH + 1));
    private static final long DOC_LENGTHS_ENTRY_OVERHEAD = measureDocLengthsEntryOverhead();
    private static final long DOC_LENGTHS_NODE_SIZE = measureDocLengthsNodeSize();
    private static final ClassValue<AtomicLong> SHALLOW_SIZES = new ClassValue<AtomicLong>()
    {
        @Override
        protected AtomicLong computeValue(Class<?> type)
        {
            return new AtomicLong(-1L);
        }
    };

    private final InMemoryTrie<PrimaryKeys> data;
    private final LongAdder primaryKeysHeapAllocations;
    private final PrimaryKeysAccumulator primaryKeysAccumulator;
    private final PrimaryKeysRemover primaryKeysRemover;
    private final SeenPrimaryKeys seenPrimaryKeys = new SeenPrimaryKeys();
    private final Map<PrimaryKey, Integer> docLengths = new HashMap<>();
    private int maxDocLengthsSize;
    private DecoratedKey lastPartitionKey;
    private volatile int indexedRows = 0;
    private volatile long totalTermCount = 0;
    private volatile boolean hasSkippedTerms = false;
    private volatile boolean hasSkippedRemovals = false;
    private final int literalPrefixBytes;
    @Nullable
    private volatile ConcurrentSkipListMap<PrimaryKey, Integer> truncatedKeys;

    private final Memtable memtable;
    private AbstractBounds<PartitionPosition> keyBounds;

    /**
     * The maximum number of terms whose rows are counted when estimating a range
     * (see {@link #estimateNumRowsInTermRange}).
     */
    private static final int MAX_COUNTED_TERMS = 256;
    /**
     * The maximum number of rows counted when estimating a range (see {@link #estimateNumRowsInTermRange}): the keys
     * of a term are a skip list whose size is linear to compute, so counting stops after this many keys.
     */
    private static final int MAX_COUNTED_ROWS = 4096;

    private ByteBuffer minTerm;
    private ByteBuffer maxTerm;
    private final Version version;
    private final PrimaryKey.Factory keyFactory;

    private static final FastThreadLocal<Integer> lastQueueSize = new FastThreadLocal<Integer>()
    {
        protected Integer initialValue()
        {
            return MINIMUM_QUEUE_SIZE;
        }
    };

    @VisibleForTesting
    public TrieMemoryIndex(IndexContext indexContext)
    {
        this(indexContext, null, AbstractBounds.unbounded(indexContext.getPartitioner()), indexContext.version(), indexContext.keyFactory());
    }

    /**
     * @param keyFactory the primary key factory of {@code version}, which the caller shares
     */
    TrieMemoryIndex(IndexContext indexContext, Memtable memtable, AbstractBounds<PartitionPosition> keyBounds,
                    Version version, PrimaryKey.Factory keyFactory)
    {
        super(indexContext);
        this.version = version;
        this.keyFactory = keyFactory;
        this.keyBounds = keyBounds;
        this.primaryKeysHeapAllocations = new LongAdder();
        this.primaryKeysAccumulator = new PrimaryKeysAccumulator(primaryKeysHeapAllocations);
        this.primaryKeysRemover = new PrimaryKeysRemover(primaryKeysHeapAllocations);
        this.data = InMemoryTrie.longLivedOrdered(TypeUtil.byteComparableVersionForTermsData(version), TrieMemtable.BUFFER_TYPE, indexContext.columnFamilyStore().readOrdering());
        this.memtable = memtable;
        this.literalPrefixBytes = indexContext.usesLiteralPrefix(version) ? IndexContext.literalPrefixBytes() : 0;
    }

    public synchronized Map<PrimaryKey, Integer> getDocLengths()
    {
        return Maps.transformValues(docLengths, TrieMemoryIndex::decodeTokenCount);
    }

    public boolean hasSkippedTerms()
    {
        return hasSkippedTerms;
    }

    public boolean hasSkippedRemovals()
    {
        return hasSkippedRemovals;
    }

    public int literalPrefixBytes()
    {
        return literalPrefixBytes;
    }

    public boolean hasTruncatedTerms()
    {
        ConcurrentSkipListMap<PrimaryKey, Integer> keys = truncatedKeys;
        return keys != null && !keys.isEmpty();
    }

    @Nullable
    public NavigableSet<PrimaryKey> truncatedKeys()
    {
        ConcurrentSkipListMap<PrimaryKey, Integer> keys = truncatedKeys;
        return keys == null ? null : keys.navigableKeySet();
    }

    private void recordTruncatedKey(PrimaryKey primaryKey, boolean increment, LongConsumer onHeapAllocationsTracker)
    {
        ConcurrentSkipListMap<PrimaryKey, Integer> keys = truncatedKeys;
        if (keys == null)
        {
            keys = new ConcurrentSkipListMap<>(PrimaryKey.STATIC_BEFORE_ROWS);
            truncatedKeys = keys;
            onHeapAllocationsTracker.accept(PrimaryKeys.mapBaseSize());
        }
        Integer prev = keys.get(primaryKey);
        if (prev == null)
        {
            keys.put(primaryKey, Integer.valueOf(1));
            onHeapAllocationsTracker.accept(PrimaryKeys.mapEntryOverhead());
        }
        else if (increment)
        {
            int next = prev.intValue() + 1;
            keys.put(primaryKey, Integer.valueOf(next));
            long delta = boxedIntegerHeapSize(next) - boxedIntegerHeapSize(prev.intValue());
            if (delta != 0L)
                onHeapAllocationsTracker.accept(delta);
        }
    }

    private void releaseTruncatedKey(PrimaryKey primaryKey, boolean decrement, LongConsumer onHeapAllocationsTracker)
    {
        ConcurrentSkipListMap<PrimaryKey, Integer> keys = truncatedKeys;
        if (keys == null)
            return;
        Integer prev = keys.get(primaryKey);
        if (prev == null)
            return;
        int next = decrement ? prev.intValue() - 1 : 0;
        if (next <= 0)
        {
            keys.remove(primaryKey);
            onHeapAllocationsTracker.accept(-(PrimaryKeys.mapEntryOverhead() + boxedIntegerHeapSize(prev.intValue())));
        }
        else
        {
            keys.put(primaryKey, Integer.valueOf(next));
            long delta = boxedIntegerHeapSize(next) - boxedIntegerHeapSize(prev.intValue());
            if (delta != 0L)
                onHeapAllocationsTracker.accept(delta);
        }
    }

    @Override
    public int indexedRows()
    {
        return indexedRows;
    }

    /**
     * The count of terms for indexed rows is maintained during insertions and updates.
     * Deletes are not accounted for. Thus, the count is approximated.
     *
     * @return the total number of terms in the indexed rows
     */
    public long approximateTotalTermCount()
    {
        return totalTermCount;
    }

    @Override
    public synchronized void add(DecoratedKey key,
                                 Clustering clustering,
                                 ByteBuffer value,
                                 LongConsumer onHeapAllocationsTracker,
                                 LongConsumer offHeapAllocationsTracker,
                                 @Nullable Row row)
    {
        final PrimaryKey primaryKey = keyFactory.create(key, clustering);
        int tokenCount = decodeTokenCountFromApply(applyTransformer(primaryKey, value, onHeapAllocationsTracker, offHeapAllocationsTracker,
                                                                    primaryKeysAccumulator, row, indexContext.isCollection(), false));
        recordAddedDocLength(primaryKey, tokenCount, onHeapAllocationsTracker);
    }

    public synchronized void update(DecoratedKey key,
                                    Clustering clustering,
                                    ByteBuffer oldValue,
                                    ByteBuffer newValue,
                                    LongConsumer onHeapAllocationsTracker,
                                    LongConsumer offHeapAllocationsTracker,
                                    @Nullable Row newRow)
    {
        final PrimaryKey primaryKey = keyFactory.create(key, clustering);

        // A row has one value here: add the terms of the new value, resetting the frequency of each the first time it
        // is seen, then remove the row from the old value's terms that the new value doesn't hold. Add before removing
        // so the row is never missing from the index.
        primaryKeysAccumulator.seenPrimaryKeys = seenPrimaryKeys;
        primaryKeysRemover.seenPrimaryKeys = seenPrimaryKeys;
        try
        {
            boolean indexesNewValue = TypeUtil.indexesValue(newValue, indexContext.getValidator());
            long addResult = indexesNewValue
                             ? applyTransformer(primaryKey, newValue, onHeapAllocationsTracker, offHeapAllocationsTracker,
                                                primaryKeysAccumulator, newRow, false, false)
                             : 0L;
            int newTokenCount = decodeTokenCountFromApply(addResult);
            boolean newTruncated = addResult < 0L;
            if (TypeUtil.indexesValue(oldValue, indexContext.getValidator()))
                applyTransformer(primaryKey, oldValue, onHeapAllocationsTracker, offHeapAllocationsTracker,
                                 primaryKeysRemover, null, false, false);
            if (!newTruncated)
                releaseTruncatedKey(primaryKey, false, onHeapAllocationsTracker);

            // The document length is that of the new value, or none if the update indexes no new value
            if (indexesNewValue)
                recordUpdatedDocLength(primaryKey, newTokenCount, onHeapAllocationsTracker);
            else
                forgetDocLength(primaryKey, onHeapAllocationsTracker);
        }
        finally
        {
            primaryKeysAccumulator.seenPrimaryKeys = null;
            primaryKeysRemover.seenPrimaryKeys = null;
            seenPrimaryKeys.clear();
        }
    }

    public synchronized void update(DecoratedKey key,
                                    Clustering clustering,
                                    Iterator<ByteBuffer> oldValues,
                                    Iterator<ByteBuffer> newValues,
                                    LongConsumer onHeapAllocationsTracker,
                                    LongConsumer offHeapAllocationsTracker,
                                    @Nullable Row newRow)
    {
        final PrimaryKey primaryKey = keyFactory.create(key, clustering);

        // Add before removing so the row is never missing. Each term counts the occurrences of the row, so removing an
        // old element releases only its own occurrence. The counts are exact because the memtable index sees each
        // update once, in memtable order (see Index.Indexer#requiresAtomicUpdates).
        while (newValues != null && newValues.hasNext())
        {
            ByteBuffer newValue = newValues.next();
            if (TypeUtil.indexesValue(newValue, indexContext.getValidator()))
            {
                int tokenCount = decodeTokenCountFromApply(applyTransformer(primaryKey, newValue, onHeapAllocationsTracker, offHeapAllocationsTracker,
                                                                            primaryKeysAccumulator, newRow, true, false));
                recordAddedDocLength(primaryKey, tokenCount, onHeapAllocationsTracker);
            }
        }

        while (oldValues != null && oldValues.hasNext())
        {
            ByteBuffer oldValue = oldValues.next();
            if (TypeUtil.indexesValue(oldValue, indexContext.getValidator()))
            {
                int tokenCount = decodeTokenCountFromApply(applyTransformer(primaryKey, oldValue, onHeapAllocationsTracker, offHeapAllocationsTracker,
                                                                            primaryKeysRemover, null, false, true));
                if (docLengths.containsKey(primaryKey))
                    totalTermCount -= tokenCount;
            }
        }
    }

    private static int decodeTokenCountFromApply(long encoded)
    {
        return (int) (encoded & ~Long.MIN_VALUE);
    }

    // Adds or removes the terms of a value of the row with the transformer, returning the token count packed with
    // the sign bit set when a truncated term was indexed. An added value that isn't (fully) indexed warns the client
    // if it's live in the given row it comes from.
    private long applyTransformer(PrimaryKey primaryKey,
                                  ByteBuffer value,
                                  LongConsumer onHeapAllocationsTracker,
                                  LongConsumer offHeapAllocationsTracker,
                                  InMemoryTrie.UpsertTransformer<PrimaryKeys, PrimaryKey> transformer,
                                  @Nullable Row row,
                                  boolean incrementTruncated,
                                  boolean releaseTruncatedAfterRemove)
    {
        ByteBuffer rowValue = value;
        // The terms the sstable writers produce (see SegmentBuilder#analyzeAndAdd), so a value is indexed the same way
        // in memtables and sstables.
        value = indexContext.asIndexTerm(value, version);
        boolean isAdd = transformer == primaryKeysAccumulator;
        Map<ByteBuffer, IntArrayList> positions = indexContext.hasPositions() && isAdd ? new HashMap<>() : null;
        List<ByteBuffer> terms = TypeUtil.isLineOrPolygon(indexContext.getValidator())
                                 ? GeoBoxes.split(value)
                                 : ByteLimitedMaterializer.materializeTokens(indexContext.getAnalyzerFactory().create(), value, indexContext, primaryKey, positions, version);
        boolean warn = row != null && isAdd;
        if (warn && terms == ByteLimitedMaterializer.NOT_INDEXED && indexContext.isLiveValue(row, rowValue))
            indexContext.warnNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING);
        final long initialSizeOnHeap = data.usedSizeOnHeap();
        final long initialSizeOffHeap = data.usedSizeOffHeap();
        final long initialPrimaryKeysHeapAllocations = primaryKeysHeapAllocations.longValue();

        int tokenCount = 0;
        boolean termNotIndexed = false;
        boolean indexedTruncated = false;
        for (ByteBuffer term : terms)
        {
            boolean termTruncated = false;
            if (literalPrefixBytes > 0 && term.remaining() > literalPrefixBytes)
            {
                term = IndexContext.truncateUtf8Prefix(term, literalPrefixBytes);
                termTruncated = true;
            }
            if (!indexContext.validateMaxTermSize(primaryKey.partitionKey(), term, version))
            {
                termNotIndexed = true;
                continue;
            }

            tokenCount++;
            IntArrayList occurrences = null;
            if (positions != null)
            {
                occurrences = positions.remove(term);
                if (occurrences == null)
                    continue;
            }

            // Publish truncated-key membership before inserting the truncated term into `data` so lock-free readers
            // observing the term in `data` are guaranteed to observe the key in `truncatedKeys`.
            if (isAdd && termTruncated)
            {
                recordTruncatedKey(primaryKey, incrementTruncated, onHeapAllocationsTracker);
                indexedTruncated = true;
            }

            // Note that this term is already encoded once by the TypeUtil.encode call above.
            if (isAdd)
                setMinMaxTerm(term.duplicate());

            final ByteComparable encodedTerm = asByteComparable(term.duplicate());

            try
            {
                if (occurrences != null)
                    primaryKeysAccumulator.positions = occurrences.toIntArray();
                data.putSingleton(encodedTerm, primaryKey, transformer);
            }
            catch (TrieSpaceExhaustedException e)
            {
                Throwables.throwAsUncheckedException(e);
            }
            finally
            {
                primaryKeysAccumulator.positions = null;
            }

            // Release truncated-key membership after removing the old term from `data`.
            if (!isAdd && termTruncated && releaseTruncatedAfterRemove)
                releaseTruncatedKey(primaryKey, true, onHeapAllocationsTracker);
        }

        if (terms == ByteLimitedMaterializer.NOT_INDEXED || termNotIndexed)
        {
            hasSkippedTerms = true;
            if (!isAdd)
                hasSkippedRemovals = true;
        }

        if (warn && termNotIndexed && indexContext.isLiveValue(row, rowValue))
            indexContext.warnNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING);

        // memory used by the trie
        onHeapAllocationsTracker.accept((data.usedSizeOnHeap() - initialSizeOnHeap) +
                                        (primaryKeysHeapAllocations.longValue() - initialPrimaryKeysHeapAllocations));
        offHeapAllocationsTracker.accept(data.usedSizeOffHeap() - initialSizeOffHeap);
        return indexedTruncated ? ((long) tokenCount | Long.MIN_VALUE) : (long) tokenCount;
    }

    // A row with several values (collection elements) has the document length of the last; only BM25 uses it
    private void recordAddedDocLength(PrimaryKey primaryKey, int tokenCount, LongConsumer onHeapAllocationsTracker)
    {
        Integer previous = docLengths.get(primaryKey);
        totalTermCount += tokenCount;
        if (previous == null)
        {
            boolean chargePk = primaryKey.partitionKey() != lastPartitionKey;
            if (chargePk)
                lastPartitionKey = primaryKey.partitionKey();
            int encoded = encodeTokenCount(tokenCount, chargePk);
            docLengths.put(primaryKey, encoded);
            indexedRows++;
            onHeapAllocationsTracker.accept(newDocLengthEntryOverhead()
                                            + primaryKeyHeapSize(primaryKey, chargePk)
                                            + boxedIntegerHeapSize(encoded));
        }
        else
        {
            int prevEncoded = previous.intValue();
            int encoded = encodeTokenCount(tokenCount, prevEncoded < 0);
            docLengths.put(primaryKey, encoded);
            long boxedDelta = boxedIntegerHeapSize(encoded) - boxedIntegerHeapSize(prevEncoded);
            if (boxedDelta != 0)
                onHeapAllocationsTracker.accept(boxedDelta);
        }
    }

    // Only the new value of an update sets the document length
    private void recordUpdatedDocLength(PrimaryKey primaryKey, int tokenCount, LongConsumer onHeapAllocationsTracker)
    {
        Integer previous = docLengths.get(primaryKey);
        if (previous == null)
        {
            boolean chargePk = primaryKey.partitionKey() != lastPartitionKey;
            if (chargePk)
                lastPartitionKey = primaryKey.partitionKey();
            int encoded = encodeTokenCount(tokenCount, chargePk);
            docLengths.put(primaryKey, encoded);
            indexedRows++;
            totalTermCount += tokenCount;
            onHeapAllocationsTracker.accept(newDocLengthEntryOverhead()
                                            + primaryKeyHeapSize(primaryKey, chargePk)
                                            + boxedIntegerHeapSize(encoded));
        }
        else
        {
            int prevEncoded = previous.intValue();
            int encoded = encodeTokenCount(tokenCount, prevEncoded < 0);
            docLengths.put(primaryKey, encoded);
            totalTermCount += tokenCount - decodeTokenCount(prevEncoded);
            long boxedDelta = boxedIntegerHeapSize(encoded) - boxedIntegerHeapSize(prevEncoded);
            if (boxedDelta != 0)
                onHeapAllocationsTracker.accept(boxedDelta);
        }
    }

    private void forgetDocLength(PrimaryKey primaryKey, LongConsumer onHeapAllocationsTracker)
    {
        Integer previous = docLengths.remove(primaryKey);
        if (previous != null)
        {
            int prevEncoded = previous.intValue();
            indexedRows--;
            totalTermCount -= decodeTokenCount(prevEncoded);
            if (docLengths.isEmpty())
                lastPartitionKey = null;
            onHeapAllocationsTracker.accept(-(DOC_LENGTHS_NODE_SIZE
                                              + primaryKeyHeapSize(primaryKey, prevEncoded < 0)
                                              + boxedIntegerHeapSize(prevEncoded)));
        }
    }

    private long newDocLengthEntryOverhead()
    {
        int size = docLengths.size();
        if (size > maxDocLengthsSize)
        {
            maxDocLengthsSize = size;
            return DOC_LENGTHS_ENTRY_OVERHEAD;
        }
        return DOC_LENGTHS_NODE_SIZE;
    }

    private static int encodeTokenCount(int tokenCount, boolean chargedPk)
    {
        assert tokenCount >= 0;
        return chargedPk ? ~tokenCount : tokenCount;
    }

    private static int decodeTokenCount(int encoded)
    {
        return encoded < 0 ? ~encoded : encoded;
    }

    @Override
    public KeyRangeIterator search(Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        return search(null, expression, keyRange);
    }

    @Override
    public KeyRangeIterator search(@Nullable QueryContext queryContext, Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        if (logger.isTraceEnabled())
            logger.trace("Searching memtable index on expression '{}'...", expression);

        switch (expression.getOp())
        {
            case MATCH:
            case EQ:
            case CONTAINS_KEY:
            case CONTAINS_VALUE:
                return exactMatch(queryContext, expression, keyRange);
            case RANGE:
            case PREFIX:
                return rangeMatch(expression, keyRange);
            case AUTOMATON:
                // the terms starting with the automaton's common prefix, filtered by the automaton
                return automatonMatch(expression.getAutomaton(), getSubtrie(expression), keyRange);
            case GEO:
                return geoMatch(expression.getGeoPredicate(), keyRange);
            default:
                throw new IllegalArgumentException("Unsupported expression: " + expression);
        }
    }

    @Override
    public Iterator<Pair<ByteComparable.Preencoded, List<PkWithFrequency>>> iterator()
    {
        Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> iterator = data.entrySet().iterator();
        return new AbstractGuavaIterator<>()
        {
            @Override
            public Pair<ByteComparable.Preencoded, List<PkWithFrequency>> computeNext()
            {
                while (iterator.hasNext())
                {
                    Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry = iterator.next();
                    PrimaryKeys primaryKeys = entry.getValue();
                    Iterator<PkWithFrequency> pkIterator = primaryKeys.iterator();
                    if (!pkIterator.hasNext())
                        continue;

                    PkWithFrequency first = pkIterator.next();
                    if (!pkIterator.hasNext())
                        return Pair.create(entry.getKey(), Collections.singletonList(first));

                    List<PkWithFrequency> pairs = new ArrayList<>();
                    pairs.add(first);
                    Iterators.addAll(pairs, pkIterator);
                    return Pair.create(entry.getKey(), pairs);
                }
                return endOfData();
            }
        };
    }

    private static long boxedIntegerHeapSize(int value)
    {
        return value < INTEGER_CACHE_LOW || value > INTEGER_CACHE_HIGH ? BOXED_INTEGER_SIZE : 0;
    }

    private static long measureDocLengthsEntryOverhead()
    {
        int entries = 12;
        HashMap<Integer, Integer> map = new HashMap<>(16);
        Integer value = Integer.valueOf(1);
        long intSize = ObjectSizes.measure(value);
        for (int i = 0; i < entries; i++)
            map.put(Integer.valueOf(1000 + i), value);
        long deep = ObjectSizes.measureDeep(map);
        long empty = ObjectSizes.measureDeep(new HashMap<>(0));
        return Math.round((deep - empty - (entries + 1L) * intSize) / (double) entries);
    }

    private static long measureDocLengthsNodeSize()
    {
        Integer value = Integer.valueOf(1);
        Integer secondKey = Integer.valueOf(2);
        HashMap<Integer, Integer> map = new HashMap<>(16);
        map.put(value, value);
        long oneEntry = ObjectSizes.measureDeep(map);
        map.put(secondKey, value);
        long twoEntries = ObjectSizes.measureDeep(map);
        return twoEntries - oneEntry - ObjectSizes.measure(secondKey);
    }

    private static long shallowSize(Object o)
    {
        AtomicLong cached = SHALLOW_SIZES.get(o.getClass());
        long size = cached.get();
        if (size < 0)
        {
            size = ObjectSizes.measure(o);
            cached.set(size);
        }
        return size;
    }

    static long primaryKeyHeapSize(PrimaryKey primaryKey, boolean includePartitionKey)
    {
        long size = shallowSize(primaryKey);
        if (includePartitionKey)
        {
            DecoratedKey partitionKey = primaryKey.partitionKey();
            size += shallowSize(partitionKey) + partitionKey.getToken().getHeapSize();
            ByteBuffer key = partitionKey.getKey();
            if (key.isDirect())
                size += ObjectSizes.DIRECT_BUFFER_SHALLOW_SIZE;
            else if (key.hasArray() && !key.isReadOnly())
                size += ObjectSizes.sizeOnHeapOf(key);
            else
                size += ObjectSizes.HEAP_BUFFER_SHALLOW_SIZE + key.remaining();
        }
        Clustering<?> clustering = primaryKey.clustering();
        if (clustering != null)
            size += clustering.unsharedHeapSize();
        return size;
    }

    @VisibleForTesting
    long estimatedTrieValuesMemoryUsed()
    {
        return primaryKeysHeapAllocations.longValue();
    }

    @VisibleForTesting
    long unusedReservedOnHeapMemory()
    {
        return data.unusedReservedOnHeapMemory();
    }

    /**
     * The rows by their distance.
     *
     * @param slice what the places have to match too, or null
     */
    public CloseableIterator<PrimaryKeyWithSortKey> nearest(GeoOrder order, @Nullable GeoPredicate slice, QueryContext context)
    {
        return new NearestIterator(order, slice, context);
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, @Nullable Expression filter)
    {
        if (data.isEmpty())
            return CloseableIterator.emptyIterator();

        Trie<PrimaryKeys> subtrie = getSubtrie(filter, false);
        if (orderer.resumeValue != null)
        {
            ByteComparable start = asByteComparable(orderer.resumeValue);
            subtrie = orderer.isAscending() ? subtrie.slice(start, true, null, true) : subtrie.slice(null, true, start, true);
        }
        Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> iter = subtrie.entrySet(orderer.isAscending() ? Direction.FORWARD : Direction.REVERSE).iterator();
        if (filter != null && filter.getOp() == Expression.Op.AUTOMATON)
            iter = acceptedEntries(iter, filter.getAutomaton());
        return new AllTermsIterator(iter, orderer);
    }

    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer,
                                                            @Nullable Expression filter,
                                                            @Nullable AbstractBounds<PartitionPosition> keyRange,
                                                            QueryContext queryContext,
                                                            int limit,
                                                            Function<PrimaryKey, ByteBuffer> fullValueReader)
    {
        if (data.isEmpty())
            return CloseableIterator.emptyIterator();
        if (!hasTruncatedTerms())
            return orderBy(orderer, filter);

        int groupPrefixLen = Math.max(1, literalPrefixBytes - 3);
        CompiledAutomaton automaton = filter != null && filter.getOp() == Expression.Op.AUTOMATON
                                      ? filter.getAutomaton()
                                      : null;
        Trie<PrimaryKeys> subtrie = getSubtrieForTruncatedOrderBy(filter, groupPrefixLen, orderer);
        return new LazyTruncatedOrderByIterator(subtrie, groupPrefixLen, orderer, filter, automaton,
                                                keyRange, queryContext, limit, fullValueReader);
    }

    private Trie<PrimaryKeys> getSubtrieForTruncatedOrderBy(@Nullable Expression expression,
                                                            int groupPrefixLen,
                                                            Orderer orderer)
    {
        ByteComparable lower = null;
        boolean lowerInc = true;
        ByteComparable upper = null;
        boolean upperInc = true;

        if (expression != null)
        {
            if (expression.getOp() == Expression.Op.PREFIX)
            {
                byte[] prefix = ByteBufferUtil.getArray(expression.lower.value.encoded);
                if (prefix.length >= groupPrefixLen)
                    prefix = Arrays.copyOf(prefix, groupPrefixLen);
                lower = prefix.length == 0 ? null : asByteComparable(ByteBuffer.wrap(prefix));
                byte[] prefixUpper = AutomatonQueries.prefixUpperBound(prefix);
                upper = prefixUpper == null ? null : asByteComparable(ByteBuffer.wrap(prefixUpper));
                upperInc = false;
            }
            else if (expression.getOp() == Expression.Op.AUTOMATON)
            {
                byte[] prefix = expression.getAutomatonCommonPrefix();
                if (prefix.length >= groupPrefixLen)
                    prefix = Arrays.copyOf(prefix, groupPrefixLen);
                lower = prefix.length == 0 ? null : asByteComparable(ByteBuffer.wrap(prefix));
                byte[] prefixUpper = AutomatonQueries.prefixUpperBound(prefix);
                upper = prefixUpper == null ? null : asByteComparable(ByteBuffer.wrap(prefixUpper));
                upperInc = false;
            }
            else if (expression.isLiteralTermRange())
            {
                lower = expression.lower == null ? null : expression.getEncodedLowerBoundByteComparable(version);
                lowerInc = expression.lower == null || expression.lower.inclusive;
                upper = expression.upper == null ? null : expression.getEncodedUpperBoundByteComparable(version);
                upperInc = expression.upper == null || expression.upper.inclusive;
                if (isEmptyRange(lower, lowerInc, upper, upperInc))
                    return Trie.empty(data.byteComparableVersion());
                if (expression.lower != null && expression.lower.value.encoded.remaining() >= groupPrefixLen)
                {
                    byte[] rawLower = ByteBufferUtil.getArray(expression.lower.value.encoded);
                    lower = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawLower, groupPrefixLen)));
                    lowerInc = true;
                }
                if (expression.upper != null && expression.upper.value.encoded.remaining() > literalPrefixBytes)
                {
                    byte[] rawUpper = ByteBufferUtil.getArray(expression.upper.value.encoded);
                    upper = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawUpper, literalPrefixBytes)));
                    upperInc = true;
                }
            }
        }

        if (orderer.resumeTerm != null)
        {
            if (orderer.resumeTerm.length < groupPrefixLen)
            {
                ByteComparable resume = asByteComparable(orderer.resumeValue);
                if (orderer.isAscending())
                {
                    if (lower == null || ByteComparable.compare(resume, lower, data.byteComparableVersion()) > 0)
                    {
                        lower = resume;
                        lowerInc = true;
                    }
                }
                else
                {
                    if (upper == null || ByteComparable.compare(resume, upper, data.byteComparableVersion()) < 0)
                    {
                        upper = resume;
                        upperInc = true;
                    }
                }
            }
            else
            {
                byte[] resumeGroup = Arrays.copyOf(orderer.resumeTerm, groupPrefixLen);
                if (orderer.isAscending())
                {
                    ByteComparable resumeStart = asByteComparable(ByteBuffer.wrap(resumeGroup));
                    if (lower == null || ByteComparable.compare(resumeStart, lower, data.byteComparableVersion()) > 0)
                    {
                        lower = resumeStart;
                        lowerInc = true;
                    }
                }
                else
                {
                    byte[] groupUpper = AutomatonQueries.prefixUpperBound(resumeGroup);
                    if (groupUpper != null)
                    {
                        ByteComparable resumeEnd = asByteComparable(ByteBuffer.wrap(groupUpper));
                        if (upper == null || ByteComparable.compare(resumeEnd, upper, data.byteComparableVersion()) <= 0)
                        {
                            upper = resumeEnd;
                            upperInc = false;
                        }
                    }
                }
            }
        }

        if (isEmptyRange(lower, lowerInc, upper, upperInc))
            return Trie.empty(data.byteComparableVersion());
        return data.slice(lower, lowerInc, upper, upperInc);
    }

    /**
     * Filters trie entries by an automaton. Only valid for non-composite literal types, whose trie keys are the
     * raw term bytes.
     */
    private static Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> acceptedEntries(Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> entries,
                                                                                               CompiledAutomaton automaton)
    {
        return Iterators.filter(entries, entry -> LikePatterns.accepts(automaton, ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes())));
    }

    private ByteComparable asByteComparable(ByteBuffer input)
    {
        return version.onDiskFormat().encodeForTrie(input, indexContext.getValidator());
    }

    public KeyRangeIterator exactMatch(Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        return exactMatch(null, expression, keyRange);
    }

    private KeyRangeIterator exactMatch(@Nullable QueryContext queryContext, Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        PhraseQuery phrase = expression.phrase();
        if (phrase != null)
            return phraseCandidates(queryContext, phrase, keyRange);

        final ByteComparable prefix;
        if (expression.lower == null)
        {
            prefix = ByteComparable.EMPTY;
        }
        else
        {
            ByteBuffer encoded = expression.lower.value.encoded;
            if (hasTruncatedTerms() && encoded.remaining() > literalPrefixBytes)
                encoded = IndexContext.truncateUtf8Prefix(encoded, literalPrefixBytes);
            prefix = asByteComparable(encoded);
        }
        SortedSetKeyRangeIterator keys = keysOf(prefix);
        return keys == null ? KeyRangeIterator.empty() : new FilteringKeyRangeIterator(keys, keyRange);
    }

    /**
     * Returns the keys holding all the terms of the phrase. An update replaces the positions of a row term by term, so
     * a concurrent search could combine those of two values; the filter on the rows checks the phrase.
     */
    private KeyRangeIterator phraseCandidates(@Nullable QueryContext queryContext, PhraseQuery phrase, AbstractBounds<PartitionPosition> keyRange)
    {
        KeyRangeIntersectionIterator.Builder builder = KeyRangeIntersectionIterator.builder(phrase.terms().size());
        if (queryContext != null)
            builder.withTimeoutChecks(queryContext);
        for (ByteBuffer term : phrase.terms())
        {
            SortedSetKeyRangeIterator keys = keysOf(asByteComparable(term));
            if (keys == null)
                return KeyRangeIterator.empty();
            builder.add(keys);
        }
        return new FilteringKeyRangeIterator(builder.build(), keyRange);
    }

    private @Nullable SortedSetKeyRangeIterator keysOf(ByteComparable term)
    {
        PrimaryKeys primaryKeys = data.get(term);
        return primaryKeys == null ? null : SortedSetKeyRangeIterator.create(primaryKeys, mayHaveStaticKeys(), keyFactory);
    }

    // Only an index on a static or partition key column of a table with static columns holds static row keys; checked
    // when a search starts, as a static column can be added during the lifetime of the memtable
    private boolean mayHaveStaticKeys()
    {
        ColumnMetadata column = indexContext.getDefinition();
        return (column.isStatic() || column.isPartitionKey()) && indexContext.columnFamilyStore().metadata().hasStaticColumns();
    }

    /**
     * Accumulator that adds an occurrence of a primary key to the primary keys set; its frequency counts them.
     */
    static class PrimaryKeysAccumulator implements InMemoryTrie.UpsertTransformer<PrimaryKeys, PrimaryKey>
    {
        private final LongAdder heapAllocations;
        private int[] positions;
        // the terms of the new single value seen so far during an update (under the lock of the TrieMemoryIndex)
        private SeenPrimaryKeys seenPrimaryKeys;

        PrimaryKeysAccumulator(LongAdder heapAllocations)
        {
            this.heapAllocations = heapAllocations;
        }

        @Override
        public PrimaryKeys apply(PrimaryKeys existing, PrimaryKey neww)
        {
            if (existing == null)
            {
                existing = new PrimaryKeys();
                heapAllocations.add(PrimaryKeys.unsharedHeapSize());
            }

            boolean reset = seenPrimaryKeys != null && seenPrimaryKeys.add(existing);
            if (positions != null)
                heapAllocations.add(existing.putPositions(neww, positions));
            else
                heapAllocations.add(reset ? existing.addAndResetFrequency(neww) : existing.addAndIncrementFrequency(neww));
            return existing;
        }
    }

    /**
     * Transformer that removes an occurrence of a primary key, or the key from the terms a new single value lacks.
     */
    static class PrimaryKeysRemover implements InMemoryTrie.UpsertTransformer<PrimaryKeys, PrimaryKey>
    {
        private final LongAdder heapAllocations;
        // the terms of the new single value, which keep the key, during an update (under the TrieMemoryIndex lock)
        private SeenPrimaryKeys seenPrimaryKeys;

        PrimaryKeysRemover(LongAdder heapAllocations)
        {
            this.heapAllocations = heapAllocations;
        }

        @Override
        public PrimaryKeys apply(PrimaryKeys existing, PrimaryKey neww)
        {
            if (existing == null)
                return null;

            if (seenPrimaryKeys != null)
            {
                if (!seenPrimaryKeys.contains(existing))
                    heapAllocations.add(existing.remove(neww));
                return existing;
            }
            heapAllocations.add(existing.decrementFrequency(neww));
            return existing;
        }
    }

    /**
     * The primary keys of the terms of the new value seen during a single value update, by identity. A value has one
     * term unless the index is analyzed, so only the terms after the first take a set.
     */
    static class SeenPrimaryKeys
    {
        private PrimaryKeys first;
        private Set<PrimaryKeys> others;

        /** Adds the primary keys of a term, and returns whether they weren't seen yet. */
        boolean add(PrimaryKeys primaryKeys)
        {
            if (first == null)
            {
                first = primaryKeys;
                return true;
            }
            if (first == primaryKeys)
                return false;
            if (others == null)
                others = new HashSet<>();
            return others.add(primaryKeys);
        }

        boolean contains(PrimaryKeys primaryKeys)
        {
            return first == primaryKeys || (others != null && others.contains(primaryKeys));
        }

        void clear()
        {
            first = null;
            others = null;
        }
    }

    /**
     * A sorting iterator over items that can either be singleton PrimaryKey or a SortedSetKeyRangeIterator.
     */
    static class SortingSingletonOrSetIterator extends BinaryHeap
    {
        public SortingSingletonOrSetIterator(Collection<Object> data)
        {
            super(data.toArray());
            heapify();
        }

        @Override
        protected boolean greaterThan(Object a, Object b)
        {
            if (a == null || b == null)
                return b != null;

            return peek(a).compareTo(peek(b)) > 0;
        }

        public PrimaryKey nextOrNull()
        {
            Object key = top();
            if (key == null)
                return null;
            PrimaryKey result = peek(key);
            assert result != null;
            replaceTop(advanceItem(key));
            return result;
        }

        public void skipTo(PrimaryKey target)
        {
            advanceTo(target);
        }

        /**
         * Advance the given keys object to the next key.
         * If the keys object contains a single key, null is returned.
         * If the keys object contains more than one key, the first key is dropped and the iterator to the
         * remaining keys is returned.
         */
        @Override
        protected @Nullable Object advanceItem(Object keys)
        {
            if (keys instanceof PrimaryKey)
                return null;

            SortedSetKeyRangeIterator iterator = (SortedSetKeyRangeIterator) keys;
            assert iterator.hasNext();
            iterator.next();
            return iterator.hasNext() ? iterator : null;
        }

        /**
         * Advance the given keys object to the first element that is greater than or equal to the target key.
         * This is only called when the given item is known to be before the target key.
         * If the keys object contains a single key, null is returned.
         * If the keys object contains more than one key, it is skipped to the given target and the iterator to the
         * remaining keys is returned.
         */
        @Override
        protected @Nullable Object advanceItemTo(Object keys, Object target)
        {
            if (keys instanceof PrimaryKey)
                return null;

            SortedSetKeyRangeIterator iterator = (SortedSetKeyRangeIterator) keys;
            iterator.skipTo((PrimaryKey) target);
            return iterator.hasNext() ? iterator : null;
        }

        /**
         * Resolve a keys object to either its singleton value or the current element in the iterator.
         */
        static PrimaryKey peek(Object keys)
        {
            if (keys instanceof PrimaryKey)
                return (PrimaryKey) keys;
            if (keys instanceof SortedSetKeyRangeIterator)
                return ((SortedSetKeyRangeIterator) keys).peek();

            throw new AssertionError("Unreachable");
        }
    }

    static class MergingKeyRangeIterator extends KeyRangeIterator
    {
        // A sorting iterator of items that can be either singletons or SortedSetKeyRangeIterator
        SortingSingletonOrSetIterator keySets;  // class invariant: each object placed in this queue contains at least one key

        MergingKeyRangeIterator(Collection<Object> keySets,
                                PrimaryKey minKey,
                                PrimaryKey maxKey,
                                long count)
        {
            super(minKey, maxKey, count);

            this.keySets = new SortingSingletonOrSetIterator(keySets);
        }

        static Builder builder(AbstractBounds<PartitionPosition> keyRange, PrimaryKey.Factory factory, int capacity, boolean mayHaveStaticKeys)
        {
            return new Builder(keyRange, factory, capacity, mayHaveStaticKeys);
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            keySets.skipTo(nextKey);
        }

        @Override
        protected PrimaryKey computeNext()
        {
            PrimaryKey result = keySets.nextOrNull();
            if (result == null)
                return endOfData();
            else
                return result;
        }

        @Override
        public void close() throws IOException
        {
        }

        static class Builder
        {
            final List<Object> keySets;

            private final PrimaryKey min;
            private final PrimaryKey max;
            private final PrimaryKey.Factory factory;
            private final boolean mayHaveStaticKeys;
            private long count;


            Builder(AbstractBounds<PartitionPosition> keyRange, PrimaryKey.Factory factory, int capacity, boolean mayHaveStaticKeys)
            {
                this.min = factory.createTokenOnly(keyRange.left.getToken());
                this.max = factory.createTokenOnly(keyRange.right.getToken());
                this.factory = factory;
                this.mayHaveStaticKeys = mayHaveStaticKeys;
                this.keySets = new ArrayList<>(capacity);
            }

            public void add(PrimaryKeys primaryKeys)
            {
                SortedSet<PrimaryKey> keys = primaryKeys.keys();
                Iterator<PrimaryKey> iterator = keys.iterator();
                if (!iterator.hasNext())
                    return;

                PrimaryKey first = iterator.next();
                if (!iterator.hasNext())
                {
                    keySets.add(first);
                    count++;
                    return;
                }

                long size = Math.max(2, keys.size());
                keySets.add(new SortedSetKeyRangeIterator(keys, iterator, first, min, max, size, mayHaveStaticKeys, factory));
                count += size;
            }

            public int size()
            {
                return keySets.size();
            }

            public boolean isEmpty()
            {
                return keySets.isEmpty();
            }

            public MergingKeyRangeIterator build()
            {
                return new MergingKeyRangeIterator(keySets, min, max, count);
            }
        }
    }

    static class SortedSetKeyRangeIterator extends KeyRangeIterator
    {
        // whether the bounds were read from the set, which can gain keys outside them
        private final boolean boundedBySet;
        // whether the set can hold keys of static rows, see mayHaveStaticKeys()
        private final boolean mayHaveStaticKeys;
        private final PrimaryKey.Factory keyFactory;
        private SortedSet<PrimaryKey> primaryKeySet;
        private Iterator<PrimaryKey> iterator;
        private PrimaryKey lastComputedKey;
        // the target of the last skip, which is the lower bound of primaryKeySet
        private PrimaryKey skippedTo;
        // whether keys are checked against the minimum: until the iterator returns its first key
        private boolean checkMinimum;

        /**
         * Returns an iterator over the keys of the set, bounded by its first and last keys, or null if it is empty.
         */
        static @Nullable SortedSetKeyRangeIterator create(PrimaryKeys keys, boolean mayHaveStaticKeys, PrimaryKey.Factory keyFactory)
        {
            return create(keys.keys(), mayHaveStaticKeys, keyFactory);
        }

        static @Nullable SortedSetKeyRangeIterator create(SortedSet<PrimaryKey> set, boolean mayHaveStaticKeys, PrimaryKey.Factory keyFactory)
        {
            if (set.isEmpty())
                return null;

            // a key present across both reads is between them: there is none if they are absent or inverted
            PrimaryKey min;
            PrimaryKey max;
            try
            {
                min = set.first();
                max = set.last();
            }
            catch (NoSuchElementException e)
            {
                return null;
            }
            Comparator<? super PrimaryKey> comparator = set.comparator();
            if (comparator != null ? comparator.compare(min, max) > 0 : min.compareTo(max) > 0)
                return null;

            // the size can be 0 while keys are moved
            return new SortedSetKeyRangeIterator(set, min, max, Math.max(1, set.size()), true, mayHaveStaticKeys, keyFactory);
        }

        private SortedSetKeyRangeIterator(SortedSet<PrimaryKey> source,
                                          PrimaryKey min,
                                          PrimaryKey max,
                                          long count,
                                          boolean boundedBySet,
                                          boolean mayHaveStaticKeys,
                                          PrimaryKey.Factory keyFactory)
        {
            super(min, max, count);
            this.primaryKeySet = source;
            this.boundedBySet = boundedBySet;
            this.mayHaveStaticKeys = mayHaveStaticKeys;
            this.keyFactory = keyFactory;
        }

        // continues the iterator that read the first key, which the queue of the range search peeks at
        private SortedSetKeyRangeIterator(SortedSet<PrimaryKey> source,
                                          Iterator<PrimaryKey> iterator,
                                          PrimaryKey first,
                                          PrimaryKey min,
                                          PrimaryKey max,
                                          long count,
                                          boolean mayHaveStaticKeys,
                                          PrimaryKey.Factory keyFactory)
        {
            this(source, min, max, count, false, mayHaveStaticKeys, keyFactory);
            this.iterator = iterator;
            this.lastComputedKey = first;
            this.next = first;
            this.state = State.READY;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            // Skip can be called multiple times in a row, so defer iterator creation until needed
            if (iterator == null)
            {
                iterator = primaryKeySet.iterator();
                checkMinimum = boundedBySet;
            }
            while (iterator.hasNext())
            {
                PrimaryKey key = iterator.next();
                if (boundedBySet)
                {
                    // a key added after the bounds were read can be outside them; the set's order refines compareTo
                    if (comparator().compare(key, getMaximum()) > 0)
                        break;
                    if (checkMinimum && comparator().compare(key, getMinimum()) < 0)
                        continue;
                    // later keys of this iterator sort higher
                    checkMinimum = false;
                }
                lastComputedKey = key;
                return key;
            }
            lastComputedKey = null;
            return endOfData();
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            // Avoid going backwards. This uses the order of the set, in which the STATIC key of a partition sorts
            // before its WIDE keys, so that after returning the STATIC key we can still skip within its partition.
            if (lastComputedKey != null && comparator().compare(nextKey, lastComputedKey) <= 0)
                return;

            if (mayHaveStaticKeys)
                nextKey = maybeSkipToStaticKey(nextKey);

            // A skip can follow another one with no key computed in between: an intersection with an index on a static
            // column skips to the static key of a partition after skipping to one of its rows. tailSet throws for a key
            // below the lower bound of a previous tailSet, and returns the keys before it for a less specific equal key,
            // such as its token.
            if (skippedTo != null && (comparator().compare(nextKey, skippedTo) < 0 || !isPastSkipTarget(nextKey, skippedTo)))
                return;

            skippedTo = nextKey;
            primaryKeySet = primaryKeySet.tailSet(nextKey);
            iterator = null;
        }

        /**
         * tailSet(nextKey) would skip past the STATIC key of the target partition, which matches the whole partition:
         * skip to it if the set holds it and we haven't returned it. Not when the set has no STATIC key for that
         * partition: an index on a partition key holds STATIC and WIDE keys.
         */
        private PrimaryKey maybeSkipToStaticKey(PrimaryKey nextKey)
        {
            // Check the token first: reading the clustering of the target can load it from disk. Note that contains()
            // is false for a key outside the bounds of a previous tailSet.
            if (nextKey.isTokenOnly() || !primaryKeySet.contains(keyFactory.createTokenOnly(nextKey.token())))
                return nextKey;

            if (nextKey.isStaticRow())
                return nextKey;

            PrimaryKey staticKey = nextKey.forStaticRow();
            if (!primaryKeySet.contains(staticKey))
                return nextKey;

            // don't go back to a STATIC key we have already returned
            if (lastComputedKey != null && comparator().compare(staticKey, lastComputedKey) <= 0)
                return nextKey;

            return staticKey;
        }

        private Comparator<? super PrimaryKey> comparator()
        {
            Comparator<? super PrimaryKey> comparator = primaryKeySet.comparator();
            return comparator == null ? Comparator.naturalOrder() : comparator;
        }

        @Override
        public void close() throws IOException
        {
        }
    }

    private KeyRangeIterator rangeMatch(Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        if (expression.getOp() == Expression.Op.PREFIX && hasTruncatedTerms())
        {
            ByteBuffer encoded = expression.lower.value.encoded;
            if (encoded.remaining() > literalPrefixBytes)
            {
                ByteBuffer trunc = IndexContext.truncateUtf8Prefix(encoded, literalPrefixBytes);
                SortedSetKeyRangeIterator keys = keysOf(asByteComparable(trunc));
                return keys == null ? KeyRangeIterator.empty() : new FilteringKeyRangeIterator(keys, keyRange);
            }
        }
        return iterateSubtrie(getSubtrie(expression, true), expression, keyRange);
    }

    @Nullable
    Words wordList(@Nullable QueryContext queryContext)
    {
        if (data.isEmpty())
            return null;
        if (!TypeUtil.isLiteral(indexContext.getValidator()) || TypeUtil.isComposite(indexContext.getValidator()))
            throw new IllegalStateException("Word list iteration is only supported on non-composite literal indexes");
        return new TrieWordList(queryContext);
    }

    private final class TrieWordList implements Words
    {
        @Nullable
        private final QueryContext queryContext;
        @Nullable
        private Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> iter;
        private StringPattern walkPattern;
        private byte[] currentWord;
        private long currentCount;
        private int steps;

        private TrieWordList(@Nullable QueryContext queryContext)
        {
            this.queryContext = queryContext;
        }

        @Override
        public boolean seek(ByteBuffer from)
        {
            Trie<PrimaryKeys> slice = from.hasRemaining()
                                      ? data.slice(asByteComparable(from.duplicate()), true, null, false)
                                      : data;
            iter = slice.entrySet().iterator();
            return next();
        }

        @Override
        public boolean next()
        {
            return advanceEntry(null, null);
        }

        @Override
        public boolean supportsPatternWalk(StringPattern pattern)
        {
            return pattern.isPrefix();
        }

        @Override
        public boolean startMatching(StringPattern pattern, IntPredicate spendSteps)
        {
            walkPattern = pattern;
            iter = prefixSubtrie(pattern.prefix()).entrySet().iterator();
            return advanceEntry(pattern, spendSteps);
        }

        @Override
        public boolean nextMatch(IntPredicate spendSteps)
        {
            return advanceEntry(walkPattern, spendSteps);
        }

        private boolean advanceEntry(@Nullable StringPattern pattern, @Nullable IntPredicate spendSteps)
        {
            if (iter == null)
                return false;
            while (iter.hasNext())
            {
                if (queryContext != null)
                    queryContext.checkpointPeriodically(++steps);
                if (spendSteps != null && !spendSteps.test(1))
                    return false;
                Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry = iter.next();
                byte[] word = ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes());
                if (pattern != null && !pattern.matches(word))
                    continue;
                int count = entry.getValue().size();
                if (count <= 0)
                    continue;
                currentWord = word;
                currentCount = count;
                return true;
            }
            return false;
        }

        @Override
        public ByteBuffer word()
        {
            return ByteBuffer.wrap(currentWord);
        }

        @Override
        public long documents()
        {
            return currentCount;
        }
    }

    /**
     * The subtrie of the terms starting with the given raw term bytes, {@code [prefix, nextOf(prefix))}, computed on
     * the unterminated byte-comparable (the whole trie for an empty prefix). This is only valid for non-composite
     * literal types, for which encodeForTrie preserves the raw byte order of the terms.
     */
    private Trie<PrimaryKeys> prefixSubtrie(byte[] prefix)
    {
        if (prefix.length == 0)
            return data;
        byte[] upperBytes = AutomatonQueries.prefixUpperBound(prefix);
        ByteComparable upperBound = upperBytes == null ? null : asByteComparable(ByteBuffer.wrap(upperBytes));
        return data.slice(asByteComparable(ByteBuffer.wrap(prefix)), true, upperBound, false);
    }

    /**
     * Returns the primary keys of all terms accepted by the given byte-level automaton (the non-prefix LIKE matching
     * engine, see {@link AutomatonQueries}). The accepted terms all start with the automaton's common prefix, so only
     * the subtrie of the terms starting with it is scanned.
     */
    @VisibleForTesting
    public KeyRangeIterator automatonMatch(CompiledAutomaton automaton, AbstractBounds<PartitionPosition> keyRange)
    {
        return automatonMatch(automaton, prefixSubtrie(AutomatonQueries.commonPrefixBytes(automaton)), keyRange);
    }

    /**
     * Returns the primary keys of the terms of the given subtrie accepted by the automaton. This is only correct for
     * indexes over non-composite literal types, whose terms are stored in the trie as their raw unterminated bytes
     * (see {@code OnDiskFormat#encodeForTrie}), so a byte-level automaton can be run directly over them.
     */
    private KeyRangeIterator automatonMatch(CompiledAutomaton automaton, Trie<PrimaryKeys> subtrie, AbstractBounds<PartitionPosition> keyRange)
    {
        if (!TypeUtil.isLiteral(indexContext.getValidator()) || TypeUtil.isComposite(indexContext.getValidator()))
            throw new IllegalStateException("Automaton matching is only supported on non-composite literal indexes");
        if (automaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE)
            return KeyRangeIterator.empty();

        var capacity = Math.max(MINIMUM_QUEUE_SIZE, lastQueueSize.get());
        var mergingIteratorBuilder = MergingKeyRangeIterator.builder(keyBounds, keyFactory, capacity, mayHaveStaticKeys());
        lastQueueSize.set(mergingIteratorBuilder.size());

        acceptedEntries(subtrie.entrySet().iterator(), automaton).forEachRemaining(entry -> mergingIteratorBuilder.add(entry.getValue()));

        KeyRangeIterator result = mergingIteratorBuilder.isEmpty()
                                  ? KeyRangeIterator.empty()
                                  : new FilteringKeyRangeIterator(mergingIteratorBuilder.build(), keyRange);
        if (!hasTruncatedTerms())
            return result;

        NavigableSet<PrimaryKey> truncated = truncatedKeys();
        SortedSetKeyRangeIterator truncatedIter = truncated == null ? null : SortedSetKeyRangeIterator.create(truncated, mayHaveStaticKeys(), keyFactory);
        if (truncatedIter == null)
            return result;
        KeyRangeIterator filteredTruncated = new FilteringKeyRangeIterator(truncatedIter, keyRange);
        return result.getMaxKeys() == 0 ? filteredTruncated : KeyRangeUnionIterator.build(List.of(result, filteredTruncated));
    }

    private KeyRangeIterator geoMatch(GeoPredicate predicate, AbstractBounds<PartitionPosition> keyRange)
    {
        int capacity = Math.max(MINIMUM_QUEUE_SIZE, lastQueueSize.get());
        MergingKeyRangeIterator.Builder builder = MergingKeyRangeIterator.builder(keyBounds, keyFactory, capacity, mayHaveStaticKeys());
        lastQueueSize.set(builder.size());

        boolean isLineOrPolygon = TypeUtil.isLineOrPolygon(indexContext.getValidator());
        GeoKeyRanges ranges = isLineOrPolygon ? predicate.boxes() : GeoCover.of(predicate, places(null));
        for (int range = 0; range < ranges.size(); range++)
        {
            for (Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry : placesSubtrie(ranges.first(range), ranges.last(range)).entrySet())
            {
                if (isLineOrPolygon || ranges.isInside(range) || predicate.mayMatch(keyOf(entry)))
                    builder.add(entry.getValue());
            }
        }

        return builder.isEmpty() ? KeyRangeIterator.empty() : new FilteringKeyRangeIterator(builder.build(), keyRange)
        {
            private PrimaryKey last;

            // several boxes of a line or polygon can be found
            @Override
            protected PrimaryKey computeNext()
            {
                PrimaryKey next = super.computeNext();
                while (next != null && next.equals(last))
                    next = super.computeNext();
                last = next;
                return next;
            }
        };
    }

    private GeoNearest.Keys<PrimaryKeys> places(@Nullable QueryContext context)
    {
        return new GeoNearest.Keys<>()
        {
            @Override
            public void read(long first, long last, GeoNearest.Visitor<PrimaryKeys> places)
            {
                for (Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry : placesSubtrie(first, last).entrySet())
                    places.visit(keyOf(entry), entry.getValue());
            }

            @Override
            public boolean[] areSmall(long[] first, long[] last)
            {
                boolean[] small = new boolean[first.length];
                for (int i = 0; i < small.length; i++)
                    small[i] = isSmall(first[i], last[i]);
                return small;
            }

            private boolean isSmall(long first, long last)
            {
                int keys = 0;
                for (PrimaryKeys ignored : placesSubtrie(first, last).values())
                {
                    if (++keys > MAX_KEYS_OF_SMALL_RANGE)
                        return false;
                }
                return true;
            }

            @Override
            public void checkpoint()
            {
                // the searches and estimates of a memtable don't have the context of the query, orderings do
                if (context != null)
                    context.checkpoint();
            }
        };
    }

    private static long keyOf(Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry)
    {
        return ByteArrayUtil.getLong(ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes()), 0);
    }

    /**
     * The subtrie of the {@link org.apache.cassandra.index.sai.geo.GeoKeys} in a range, bounds included.
     */
    private Trie<PrimaryKeys> placesSubtrie(long first, long last)
    {
        return data.slice(asByteComparable(ByteBufferUtil.bytes(first)), true, asByteComparable(ByteBufferUtil.bytes(last)), true);
    }

    private long estimateNumRowsMatchingGeo(GeoPredicate predicate)
    {
        if (TypeUtil.isLineOrPolygon(indexContext.getValidator()))
            return estimateNumRowsOfBoxes(predicate.boxes());

        long rows = 0;
        GeoKeyRanges ranges = GeoCover.forEstimate(predicate, places(null));
        for (int range = 0; range < ranges.size(); range++)
        {
            long first = ranges.first(range);
            long last = ranges.last(range);
            rows += ranges.isInside(range) ? estimateNumRowsOfPlaces(first, last) : estimateNumRowsAtEdge(predicate, first, last);
        }
        return rows;
    }

    /**
     * Tests the places of a range at the edge of the area, unless they or their rows are so many that the range is
     * estimated as a whole.
     */
    private long estimateNumRowsAtEdge(GeoPredicate predicate, long first, long last)
    {
        long rows = 0;
        int keys = 0;
        for (Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry : placesSubtrie(first, last).entrySet())
        {
            if (++keys > MAX_KEYS_OF_SMALL_RANGE)
                return estimateNumRowsOfPlaces(first, last);
            if (predicate.mayMatch(keyOf(entry)))
                rows += Iterables.size(Iterables.limit(entry.getValue().keys(), MAX_COUNTED_ROWS));
            if (rows >= MAX_COUNTED_ROWS)
                return estimateNumRowsOfPlaces(first, last);
        }
        return rows;
    }

    private long estimateNumRowsOfBoxes(GeoKeyRanges ranges)
    {
        // each box of a row that is inside the search finds it
        double boxesPerRow = Math.max(1, (double) totalTermCount / Math.max(1, indexedRows));
        double rows = 0;
        for (int range = 0; range < ranges.size(); range++)
        {
            if (ranges.isInside(range))
            {
                rows += estimateNumRowsOfPlaces(ranges.first(range), ranges.last(range)) / boxesPerRow;
                continue;
            }
            PrimaryKeys ofBox = data.get(asByteComparable(ByteBufferUtil.bytes(ranges.first(range))));
            rows += ofBox == null ? 0 : ofBox.size();
        }
        return Math.min(indexedRows, Math.round(rows));
    }

    private long estimateNumRowsOfPlaces(long first, long last)
    {
        return estimateNumRowsInTermRange(asByteComparable(ByteBufferUtil.bytes(first)), false,
                                          asByteComparable(ByteBufferUtil.bytes(last)), false);
    }

    private KeyRangeIterator iterateSubtrie(Trie<PrimaryKeys> subtrie, Expression expression, AbstractBounds<PartitionPosition> keyRange)
    {
        var capacity = Math.max(MINIMUM_QUEUE_SIZE, lastQueueSize.get());
        var mergingIteratorBuilder = MergingKeyRangeIterator.builder(keyBounds, keyFactory, capacity, mayHaveStaticKeys());
        lastQueueSize.set(mergingIteratorBuilder.size());

        if (!version.onOrAfter(Version.DB) && TypeUtil.isComposite(expression.validator))
            subtrie.entrySet().forEach(entry -> {
                // Before version DB, we encoded composite types using a non order-preserving function. In order to
                // perform a range query on a map, we use the bounds to get all entries for a given map key and then
                // only keep the map entries that satisfy the expression.
                assert entry.getKey().encodingVersion() == TypeUtil.BYTE_COMPARABLE_VERSION || version == Version.AA;
                byte[] key = ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes());
                if (expression.isSatisfiedBy(ByteBuffer.wrap(key)))
                    mergingIteratorBuilder.add(entry.getValue());
            });
        else
            subtrie.values().forEach(mergingIteratorBuilder::add);

        return mergingIteratorBuilder.isEmpty()
               ? KeyRangeIterator.empty()
               : new FilteringKeyRangeIterator(mergingIteratorBuilder.build(), keyRange);
    }

    @Override
    public long estimateMatchingRowsCount(Expression expression)
    {
        switch (expression.getOp())
        {
            case MATCH:
            case EQ:
            case CONTAINS_KEY:
            case CONTAINS_VALUE:
                return estimateNumRowsMatchingExact(expression);
            case RANGE:
                return estimateNumRowsMatchingRange(expression);
            case PREFIX:
                return estimateNumRowsMatchingPrefix(expression);
            case AUTOMATON:
                return estimateNumRowsMatchingAutomaton(expression);
            case GEO:
                return estimateNumRowsMatchingGeo(expression.getGeoPredicate());
            default:
                throw new IllegalArgumentException("Unsupported expression: " + expression);
        }
    }


    /**
     * Returns the number of rows holding the term of the given expression, whatever its operator.
     */
    int estimateNumRowsMatchingExact(Expression expression)
    {
        final ByteComparable prefix;
        if (expression.lower == null)
        {
            prefix = ByteComparable.EMPTY;
        }
        else
        {
            ByteBuffer encoded = expression.lower.value.encoded;
            if (hasTruncatedTerms() && encoded.remaining() > literalPrefixBytes)
                encoded = IndexContext.truncateUtf8Prefix(encoded, literalPrefixBytes);
            prefix = asByteComparable(encoded);
        }
        final PrimaryKeys primaryKeys = data.get(prefix);
        return primaryKeys == null ? 0 : primaryKeys.size();
    }

    private long estimateNumRowsMatchingRange(Expression expression)
    {
        ByteComparable queryLower = expression.lower != null ? expression.getEncodedLowerBoundByteComparable(version) : null;
        ByteComparable queryUpper = expression.upper != null ? expression.getEncodedUpperBoundByteComparable(version) : null;
        boolean lowerExclusive = expression.lower != null && !expression.lower.inclusive;
        boolean upperExclusive = expression.upper != null && !expression.upper.inclusive;
        if (hasTruncatedTerms() && expression.isLiteralTermRange())
        {
            if (isEmptyRange(queryLower, !lowerExclusive, queryUpper, !upperExclusive))
                return 0;
            int lowerPrefixLen = Math.max(0, literalPrefixBytes - 3);
            if (expression.lower != null && expression.lower.value.encoded.remaining() >= lowerPrefixLen)
            {
                byte[] rawLower = ByteBufferUtil.getArray(expression.lower.value.encoded);
                queryLower = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawLower, lowerPrefixLen)));
                lowerExclusive = false;
            }
            if (expression.upper != null && expression.upper.value.encoded.remaining() > literalPrefixBytes)
            {
                byte[] rawUpper = ByteBufferUtil.getArray(expression.upper.value.encoded);
                queryUpper = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawUpper, literalPrefixBytes)));
                upperExclusive = false;
            }
        }
        return estimateNumRowsInTermRange(queryLower, lowerExclusive, queryUpper, upperExclusive);
    }

    private long estimateNumRowsMatchingPrefix(Expression expression)
    {
        byte[] prefix = ByteBufferUtil.getArray(expression.lower.value.encoded);
        if (hasTruncatedTerms() && prefix.length > literalPrefixBytes)
        {
            byte[] trunc = IndexContext.truncateUtf8Prefix(prefix, literalPrefixBytes);
            PrimaryKeys primaryKeys = data.get(asByteComparable(ByteBuffer.wrap(trunc)));
            return primaryKeys == null ? 0 : primaryKeys.size();
        }
        return estimateNumRowsMatchingPrefix(prefix);
    }

    /**
     * Estimates the number of rows whose term starts with the given raw term bytes, the rows of the term range
     * {@code [prefix, nextOf(prefix))}.
     */
    private long estimateNumRowsMatchingPrefix(byte[] prefix)
    {
        byte[] upperBytes = AutomatonQueries.prefixUpperBound(prefix);
        ByteComparable lower = prefix.length == 0 ? null : asByteComparable(ByteBuffer.wrap(prefix));
        ByteComparable upper = upperBytes == null ? null : asByteComparable(ByteBuffer.wrap(upperBytes));
        return estimateNumRowsInTermRange(lower, false, upper, true);
    }

    /**
     * Conservatively estimates the number of rows matching an automaton pattern expression: when the automaton
     * has a non-empty common byte prefix, all matching terms live in {@code [prefix, nextOf(prefix))} and the
     * estimate is that of the range, like for a prefix expression; without a common prefix the
     * automaton may match terms anywhere in the dictionary, so the whole index size is returned as a (very)
     * conservative upper bound.
     */
    private long estimateNumRowsMatchingAutomaton(Expression expression)
    {
        byte[] commonPrefix = expression.getAutomatonCommonPrefix();
        if (commonPrefix.length == 0)
            return indexedRows;
        long estimate = estimateNumRowsMatchingPrefix(commonPrefix);
        ConcurrentSkipListMap<PrimaryKey, Integer> truncated = truncatedKeys;
        return truncated == null ? estimate : Math.min(indexedRows, estimate + truncated.size());
    }

    /**
     * Estimates the number of rows of the terms in the given range (a null bound is unbounded).
     * <p>
     * The rows of the first {@link #MAX_COUNTED_TERMS} terms of the range are counted, up to {@link #MAX_COUNTED_ROWS}
     * rows, which gives the exact count when the range doesn't have more terms or rows. Otherwise, the estimate is the
     * greatest of that partial count and of the interpolation over the range
     * (see {@link #interpolateNumRowsInTermRange}): the linear interpolation in the byte space is very coarse for
     * narrow ranges, such as those of long prefixes or of terms that share their first bytes with all the other
     * terms.
     */
    private long estimateNumRowsInTermRange(@Nullable ByteComparable queryLower, boolean lowerExclusive,
                                            @Nullable ByteComparable queryUpper, boolean upperExclusive)
    {
        if (isEmptyRange(queryLower, !lowerExclusive, queryUpper, !upperExclusive))
            return 0;

        // a null bound is unbounded
        Trie<PrimaryKeys> subtrie = data.slice(queryLower, !lowerExclusive, queryUpper, !upperExclusive);
        long countedRows = 0;
        int countedTerms = 0;
        boolean complete = true;
        for (PrimaryKeys primaryKeys : subtrie.values())
        {
            if (++countedTerms > MAX_COUNTED_TERMS || countedRows >= MAX_COUNTED_ROWS)
            {
                complete = false;
                break;
            }
            // PrimaryKeys#size() walks the whole skip list: count at most the remaining row budget
            Iterator<PrimaryKey> keys = primaryKeys.keys().iterator();
            while (keys.hasNext() && countedRows < MAX_COUNTED_ROWS)
            {
                keys.next();
                countedRows++;
            }
            if (keys.hasNext())
            {
                complete = false;
                break;
            }
        }
        if (complete)
            return countedRows;

        return Math.max(countedRows, interpolateNumRowsInTermRange(queryLower, lowerExclusive, queryUpper, upperExclusive));
    }

    /**
     * Estimates the number of rows of the terms in the given range by linear interpolation of the range over the
     * span of the indexed terms, {@code [minTerm, maxTerm]}.
     */
    private long interpolateNumRowsInTermRange(@Nullable ByteComparable queryLower, boolean lowerExclusive,
                                               @Nullable ByteComparable queryUpper, boolean upperExclusive)
    {
        if (minTerm == null || maxTerm == null)
            return 0;

        AbstractType<?> termType = indexContext.getValidator();
        // a line or polygon has several, which the caller takes into account
        long entries = TypeUtil.isLineOrPolygon(termType) ? totalTermCount : indexedRows;
        ByteComparable minTermComparable = version.onDiskFormat().encodeForTrie(minTerm, termType);
        ByteComparable maxTermComparable = version.onDiskFormat().encodeForTrie(maxTerm, termType);
        // The min/max terms are tracked with TypeUtil#compare, which for most types of a reversed (DESC clustering)
        // column is the reverse of the byte order of the trie and of the query bounds: order them.
        BigDecimal minTermValue = toBigDecimal(minTermComparable);
        BigDecimal maxTermValue = toBigDecimal(maxTermComparable);
        BigDecimal indexLowerBound = minTermValue.min(maxTermValue);
        BigDecimal indexUpperBound = minTermValue.max(maxTermValue);

        BigDecimal queryLowerBound = queryLower != null ? toBigDecimal(queryLower) : indexLowerBound;
        // Round the upper bound up, so that a range narrower than the resolution of the conversion, such as that of
        // a long prefix, is not empty.
        BigDecimal queryUpperBound = queryUpper != null ? toBigDecimalRoundingUp(queryUpper) : indexUpperBound;

        // An inverted range (e.g. v > 5 AND v < 3) matches nothing.
        if (queryLowerBound.compareTo(queryUpperBound) > 0)
            return 0;

        if (queryLowerBound.compareTo(indexUpperBound) > 0 || queryUpperBound.compareTo(indexLowerBound) < 0)
            return 0;
        if (queryLowerBound.compareTo(indexUpperBound) == 0 && lowerExclusive)
            return 0;
        if (queryUpperBound.compareTo(indexLowerBound) == 0 && upperExclusive)
            return 0;
        if (queryLowerBound.compareTo(indexLowerBound) <= 0 && queryUpperBound.compareTo(indexUpperBound) >= 0)
            return entries;

        // A contradictory range (lower bound sorting after the upper bound) cannot always be rejected at
        // prepare time because the bounds may be bind markers, and none of the early-outs above fires when both
        // bounds lie inside [minTerm, maxTerm]. Such a range provably matches nothing.
        if (queryLowerBound.compareTo(queryUpperBound) > 0)
            return 0;

        // Clamping into [indexLowerBound, indexUpperBound] is monotonic, so it keeps lower <= upper.
        queryUpperBound = queryUpperBound.min(indexUpperBound).max(indexLowerBound);
        queryLowerBound = queryLowerBound.max(indexLowerBound).min(indexUpperBound);
        assert queryLowerBound.compareTo(queryUpperBound) <= 0
            : "query lower bound (" + queryLowerBound + ") should be less than or equal to query upper bound (" + queryUpperBound + ')';

        MathContext subtraction = TermsDistribution.subtractionContext(indexLowerBound, indexUpperBound, queryLowerBound, queryUpperBound);
        BigDecimal indexRangeSize = TermsDistribution.subtract(indexUpperBound, indexLowerBound, subtraction);
        BigDecimal queryRangeSize = TermsDistribution.subtract(queryUpperBound, queryLowerBound, subtraction);
        double selectivity = indexRangeSize.signum() == 0
                             ? 1.0
                             : TermsDistribution.divide(queryRangeSize, indexRangeSize);
        assert selectivity >= 0.0 && selectivity <= 1.0 : "selectivity (" + selectivity + ") should be between 0.0 and 1.0";
        return Math.round(selectivity * entries);
    }

    /**
     * Converts the term to a BigDecimal in a way that it keeps the sort order
     * (so terms comparing larger yield larger numbers).
     * @see TermsDistribution#toBigDecimal(ByteComparable, AbstractType, Version, ByteComparable.Version)
     */
    private BigDecimal toBigDecimal(ByteComparable term)
    {
        AbstractType<?> type = indexContext.getValidator();
        return TermsDistribution.toBigDecimal(term, type, version, data.byteComparableVersion());
    }

    /**
     * Like {@link #toBigDecimal}, but the result is not smaller than the term.
     * @see TermsDistribution#toBigDecimalRoundingUp(ByteComparable, AbstractType, Version, ByteComparable.Version)
     */
    private BigDecimal toBigDecimalRoundingUp(ByteComparable term)
    {
        AbstractType<?> type = indexContext.getValidator();
        return TermsDistribution.toBigDecimalRoundingUp(term, type, version, data.byteComparableVersion());
    }

    private Trie<PrimaryKeys> getSubtrie(@Nullable Expression expression)
    {
        return getSubtrie(expression, true);
    }

    private Trie<PrimaryKeys> getSubtrie(@Nullable Expression expression, boolean widenForTruncated)
    {
        if (expression == null)
            return data;

        // The bounds of pattern expressions are the pattern itself, not a term range: slice by the range of terms
        // they can match instead. For automaton patterns this is the range of the terms starting with the
        // automaton's common prefix, a superset of the matching terms (filtered by the callers that need to).
        if (expression.getOp() == Expression.Op.PREFIX)
            return prefixSubtrie(ByteBufferUtil.getArray(expression.lower.value.encoded));
        if (expression.getOp() == Expression.Op.AUTOMATON)
            return prefixSubtrie(expression.getAutomatonCommonPrefix());

        ByteComparable lower = expression.lower == null ? null : expression.getEncodedLowerBoundByteComparable(version);
        boolean lowerInclusive = expression.lower != null && expression.lower.inclusive;
        ByteComparable upper = expression.upper == null ? null : expression.getEncodedUpperBoundByteComparable(version);
        boolean upperInclusive = expression.upper != null && expression.upper.inclusive;

        if (isEmptyRange(lower, lowerInclusive, upper, upperInclusive))
            return Trie.empty(data.byteComparableVersion());

        if (widenForTruncated && hasTruncatedTerms() && expression.isLiteralTermRange())
        {
            int lowerPrefixLen = Math.max(0, literalPrefixBytes - 3);
            if (expression.lower != null && expression.lower.value.encoded.remaining() >= lowerPrefixLen)
            {
                byte[] rawLower = ByteBufferUtil.getArray(expression.lower.value.encoded);
                lower = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawLower, lowerPrefixLen)));
                lowerInclusive = true;
            }
            if (expression.upper != null && expression.upper.value.encoded.remaining() > literalPrefixBytes)
            {
                byte[] rawUpper = ByteBufferUtil.getArray(expression.upper.value.encoded);
                upper = asByteComparable(ByteBuffer.wrap(IndexContext.rawPrefix(rawUpper, literalPrefixBytes)));
                upperInclusive = true;
            }
        }

        // A null bound is unbounded: a range without lower bound includes the empty term of an empty string value.
        return data.slice(lower, lowerInclusive, upper, upperInclusive);
    }

    /**
     * Returns whether the given term range can't contain any term because its bounds are inverted
     * (e.g. {@code v > 5 AND v < 3}) or equal with at least one exclusive side. A null upper bound is unbounded, and a
     * null lower bound is the empty term, which sorts before every other term.
     * <p>
     * Trie slices reject out-of-order bounds, so this must be checked before slicing. Equal bounds with one exclusive
     * side would make a valid empty slice, they are also reported here only because they are empty.
     */
    private boolean isEmptyRange(@Nullable ByteComparable lowerBound, boolean lowerInclusive,
                                 @Nullable ByteComparable upperBound, boolean upperInclusive)
    {
        if (upperBound == null)
            return false;
        if (lowerBound == null)
        {
            lowerBound = ByteComparable.EMPTY;
            lowerInclusive = true;
        }

        int cmp = ByteComparable.compare(lowerBound, upperBound, data.byteComparableVersion());
        return cmp > 0 || (cmp == 0 && !(lowerInclusive && upperInclusive));
    }

    @Override
    public ByteBuffer getMinTerm()
    {
        return minTerm;
    }

    @Override
    public ByteBuffer getMaxTerm()
    {
        return maxTerm;
    }

    private void setMinMaxTerm(ByteBuffer term)
    {
        assert term != null;

        // Note that an update to a term could make these inaccurate, but they err in the correct direction.
        // An alternative solution could use the trie to find the min/max term, but the trie has ByteComparable
        // objects, not the ByteBuffer, and we would need to implement a custom decoder to undo the encodeForTrie
        // mapping.
        ByteBuffer newMin = TypeUtil.min(term, minTerm, indexContext.getValidator(), version);
        if (newMin != minTerm)
            minTerm = copyIfOversizedBacking(newMin);
        ByteBuffer newMax = TypeUtil.max(term, maxTerm, indexContext.getValidator(), version);
        if (newMax != maxTerm)
            maxTerm = copyIfOversizedBacking(newMax);
    }

    private static ByteBuffer copyIfOversizedBacking(ByteBuffer buf)
    {
        return (buf != null && buf.hasArray() && buf.array().length > buf.remaining())
               ? ByteBufferUtil.clone(buf)
               : buf;
    }

    /**
     * The rows by their distance, those at the same distance in the order of their primary keys.
     */
    private class NearestIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final GeoOrder order;
        private final GeoNearest<PrimaryKeys> places;
        private Iterator<PrimaryKey> primaryKeys = Collections.emptyIterator();
        private double distance;

        private NearestIterator(GeoOrder order, @Nullable GeoPredicate slice, QueryContext context)
        {
            this.order = order;
            this.places = new GeoNearest<>(order, slice, places(context));
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            while (!primaryKeys.hasNext())
            {
                if (!places.hasNext())
                    return endOfData();
                GeoNearest.Place<PrimaryKeys> place = places.next();
                distance = place.distance;
                List<Iterator<PrimaryKey>> iterators = new ArrayList<>(place.rows.size());
                for (PrimaryKeys keys : place.rows)
                    iterators.add(keys.keys().iterator());
                primaryKeys = iterators.size() == 1 ? iterators.get(0) : Iterators.mergeSorted(iterators, Comparator.naturalOrder());
            }
            return new PrimaryKeyWithDistance(indexContext, memtable, primaryKeys.next(), order, distance);
        }
    }

    /**
     * Iterator that provides ordered access to all indexed terms and their associated primary keys
     * in the TrieMemoryIndex. For each term in the index, yields PrimaryKeyWithSortKey objects that
     * combine a primary key with its associated term.
     * <p>
     * A more verbose name could be KeysMatchingTermsByTermIterator.
     */
    private class AllTermsIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> iterator;
        private final Orderer orderer;
        private Iterator<PrimaryKey> primaryKeysIterator = CloseableIterator.emptyIterator();
        private ByteComparable.Preencoded byteComparableTerm = null;

        public AllTermsIterator(Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> iterator,
                                Orderer orderer)
        {
            this.iterator = iterator;
            this.orderer = orderer;
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            assert memtable != null;
            while (!primaryKeysIterator.hasNext())
            {
                if (!iterator.hasNext())
                    return endOfData();
                Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry = iterator.next();
                NavigableSet<PrimaryKey> keys = entry.getValue().keys();
                if (orderer.isResumeTerm(entry.getKey()))
                    keys = keys.tailSet(orderer.resumeKey, false);
                primaryKeysIterator = keys.iterator();
                byteComparableTerm = entry.getKey();
            }
            return new PrimaryKeyWithByteComparable(indexContext, memtable, primaryKeysIterator.next(), byteComparableTerm);
        }
    }

    private static final long MAX_GROUP_WINDOW_BYTES = 4L * 1024 * 1024;

    private static final class SizedEntry
    {
        final PrimaryKeyWithByteComparable entry;
        final int bytes;

        SizedEntry(PrimaryKeyWithByteComparable entry, int bytes)
        {
            this.entry = entry;
            this.bytes = bytes;
        }
    }

    private static boolean hasPrefix(byte[] term, byte[] prefix)
    {
        return term.length >= prefix.length && Arrays.equals(term, 0, prefix.length, prefix, 0, prefix.length);
    }

    private static boolean hasPrefix(ByteBuffer buf, byte[] prefix)
    {
        if (buf.remaining() < prefix.length)
            return false;
        int pos = buf.position();
        for (int i = 0; i < prefix.length; i++)
        {
            if (buf.get(pos + i) != prefix[i])
                return false;
        }
        return true;
    }

    /**
     * Lazy prefix-grouped ORDER BY iterator for memtable shards containing truncated literal terms.
     * Emits terms shorter than {@code groupPrefixLen} directly with zero cell reads, and sorts each
     * {@code groupPrefixLen}-byte prefix group with a count- and byte-bounded top-K heap + refill.
     */
    private class LazyTruncatedOrderByIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final Trie<PrimaryKeys> subtrie;
        private final Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> walk;
        private final int groupPrefixLen;
        private final Orderer orderer;
        private final Comparator<PrimaryKeyWithByteComparable> groupComparator;
        private final Comparator<SizedEntry> heapComparator;
        @Nullable
        private final Expression slice;
        @Nullable
        private final CompiledAutomaton automaton;
        @Nullable
        private final AbstractBounds<PartitionPosition> keyRange;
        private final QueryContext queryContext;
        private final Function<PrimaryKey, ByteBuffer> fullValueReader;
        private int windowSize;
        private long activeHeapBytes;
        @Nullable
        private PrimaryKeyWithByteComparable overflowCutoff;

        private Iterator<PrimaryKey> shortKeysIter = Collections.emptyIterator();
        private ByteComparable.Preencoded shortTerm;

        @Nullable
        private Map.Entry<ByteComparable.Preencoded, PrimaryKeys> peekedEntry;
        @Nullable
        private byte[] peekedTermBytes;

        @Nullable
        private PrimaryKeyWithByteComparable[] groupBatch;
        private int groupBatchIdx;
        private int groupBatchLen;
        @Nullable
        private byte[] activeGroupPrefix;
        private boolean activeGroupOverflow;
        @Nullable
        private PrimaryKeyWithByteComparable lastEmittedInGroup;

        LazyTruncatedOrderByIterator(Trie<PrimaryKeys> subtrie,
                                     int groupPrefixLen,
                                     Orderer orderer,
                                     @Nullable Expression slice,
                                     @Nullable CompiledAutomaton automaton,
                                     @Nullable AbstractBounds<PartitionPosition> keyRange,
                                     QueryContext queryContext,
                                     int limit,
                                     Function<PrimaryKey, ByteBuffer> fullValueReader)
        {
            this.subtrie = subtrie;
            this.walk = subtrie.entrySet(orderer.isAscending() ? Direction.FORWARD : Direction.REVERSE).iterator();
            this.groupPrefixLen = groupPrefixLen;
            this.orderer = orderer;
            this.groupComparator = (a, b) -> {
                int cmp = orderer.compareTerms(a.term(), b.term());
                if (cmp != 0)
                    return orderer.isAscending() ? cmp : -cmp;
                return PrimaryKey.STATIC_BEFORE_ROWS.compare(a.primaryKey(), b.primaryKey());
            };
            this.heapComparator = (a, b) -> groupComparator.compare(b.entry, a.entry);
            this.slice = slice;
            this.automaton = automaton;
            this.keyRange = keyRange;
            this.queryContext = queryContext;
            this.fullValueReader = fullValueReader;
            this.windowSize = Math.max(64, Math.min(limit <= 0 ? 1024 : limit, 4096));
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            assert memtable != null;
            while (true)
            {
                while (shortKeysIter.hasNext())
                {
                    queryContext.checkpoint();
                    PrimaryKey pk = shortKeysIter.next();
                    if (keyRange != null && !keyRange.contains(pk.partitionKey()))
                        continue;
                    PrimaryKeyWithByteComparable candidate = new PrimaryKeyWithByteComparable(indexContext, memtable, pk, shortTerm);
                    if (!orderer.isAfterCursor(candidate))
                        continue;
                    return candidate;
                }

                if (groupBatch != null && groupBatchIdx < groupBatchLen)
                {
                    PrimaryKeyWithByteComparable next = groupBatch[groupBatchIdx++];
                    lastEmittedInGroup = next;
                    return next;
                }

                if (activeGroupPrefix != null && activeGroupOverflow)
                {
                    refillActiveGroup();
                    if (groupBatch != null && groupBatchIdx < groupBatchLen)
                        continue;
                }

                activeGroupPrefix = null;
                activeGroupOverflow = false;
                lastEmittedInGroup = null;
                groupBatch = null;
                groupBatchIdx = 0;
                groupBatchLen = 0;

                Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry;
                byte[] termBytes;
                if (peekedEntry != null)
                {
                    entry = peekedEntry;
                    termBytes = peekedTermBytes;
                    peekedEntry = null;
                    peekedTermBytes = null;
                }
                else
                {
                    if (!walk.hasNext())
                        return endOfData();
                    entry = walk.next();
                    termBytes = ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes());
                }

                queryContext.checkpoint();

                if (termBytes.length < groupPrefixLen)
                {
                    if (automaton != null && !LikePatterns.accepts(automaton, termBytes))
                        continue;
                    NavigableSet<PrimaryKey> keys = entry.getValue().keys();
                    if (orderer.isResumeTerm(entry.getKey()))
                        keys = keys.tailSet(orderer.resumeKey, false);
                    shortKeysIter = keys.iterator();
                    shortTerm = entry.getKey();
                    continue;
                }

                loadPrefixGroup(entry, termBytes);
            }
        }

        private void loadPrefixGroup(Map.Entry<ByteComparable.Preencoded, PrimaryKeys> firstEntry, byte[] firstTermBytes)
        {
            byte[] groupPrefix = Arrays.copyOf(firstTermBytes, groupPrefixLen);
            PriorityQueue<SizedEntry> heap = new PriorityQueue<>(Math.min(windowSize, 64), heapComparator);
            activeHeapBytes = 0L;
            overflowCutoff = null;
            offerTrieEntry(firstEntry.getKey(), firstTermBytes, firstEntry.getValue(), groupPrefix, null, heap);

            while (walk.hasNext())
            {
                Map.Entry<ByteComparable.Preencoded, PrimaryKeys> next = walk.next();
                byte[] nextTermBytes = ByteSourceInverse.readBytes(next.getKey().getPreencodedBytes());
                if (!hasPrefix(nextTermBytes, groupPrefix))
                {
                    peekedEntry = next;
                    peekedTermBytes = nextTermBytes;
                    break;
                }
                offerTrieEntry(next.getKey(), nextTermBytes, next.getValue(), groupPrefix, null, heap);
            }

            installGroupBatch(heap, groupPrefix, overflowCutoff != null);
        }

        private void refillActiveGroup()
        {
            windowSize = Math.min(windowSize * 2, 4096);
            PriorityQueue<SizedEntry> heap = new PriorityQueue<>(Math.min(windowSize, 64), heapComparator);
            activeHeapBytes = 0L;
            overflowCutoff = null;
            ByteComparable groupStart = asByteComparable(ByteBuffer.wrap(activeGroupPrefix));
            byte[] upperBytes = AutomatonQueries.prefixUpperBound(activeGroupPrefix);
            ByteComparable groupEnd = upperBytes == null ? null : asByteComparable(ByteBuffer.wrap(upperBytes));
            Trie<PrimaryKeys> groupTrie = subtrie.slice(groupStart, true, groupEnd, false);
            Iterator<Map.Entry<ByteComparable.Preencoded, PrimaryKeys>> scoped = groupTrie.entrySet(orderer.isAscending() ? Direction.FORWARD : Direction.REVERSE).iterator();
            while (scoped.hasNext())
            {
                Map.Entry<ByteComparable.Preencoded, PrimaryKeys> entry = scoped.next();
                byte[] termBytes = ByteSourceInverse.readBytes(entry.getKey().getPreencodedBytes());
                offerTrieEntry(entry.getKey(), termBytes, entry.getValue(), activeGroupPrefix, lastEmittedInGroup, heap);
            }
            installGroupBatch(heap, activeGroupPrefix, overflowCutoff != null);
        }

        private void offerTrieEntry(ByteComparable.Preencoded termComparable,
                                    byte[] termBytes,
                                    PrimaryKeys primaryKeys,
                                    byte[] groupPrefix,
                                    @Nullable PrimaryKeyWithByteComparable afterEntry,
                                    PriorityQueue<SizedEntry> heap)
        {
            ConcurrentSkipListMap<PrimaryKey, Integer> truncatedMap = truncatedKeys;
            for (PrimaryKey pk : primaryKeys.keys())
            {
                queryContext.checkpoint();
                if (keyRange != null && !keyRange.contains(pk.partitionKey()))
                    continue;
                boolean isTruncated = truncatedMap != null && truncatedMap.containsKey(pk);
                PrimaryKeyWithByteComparable candidate;
                int candidateBytes;
                if (!isTruncated)
                {
                    if (automaton != null && !LikePatterns.accepts(automaton, termBytes))
                        continue;
                    if (slice != null && automaton == null && !slice.isIndexedLiteralTermSatisfiedBy(termBytes))
                        continue;
                    candidate = new PrimaryKeyWithByteComparable(indexContext, memtable, pk, termComparable);
                    candidateBytes = termBytes.length;
                }
                else
                {
                    ByteBuffer raw = fullValueReader.apply(pk);
                    if (raw == null)
                        continue;
                    if (slice != null && !slice.isSatisfiedBy(raw))
                        continue;
                    ByteBuffer sortKey = indexContext.sortKey(raw);
                    if (sortKey == null || !hasPrefix(sortKey, groupPrefix))
                        continue;
                    candidate = new PrimaryKeyWithByteComparable(indexContext, memtable, pk, asByteComparable(TypeUtil.asIndexBytes(sortKey, indexContext.getValidator())));
                    candidateBytes = sortKey.remaining();
                }

                if (!orderer.isAfterCursor(candidate))
                    continue;
                if (afterEntry != null && groupComparator.compare(candidate, afterEntry) <= 0)
                    continue;
                if (overflowCutoff != null && groupComparator.compare(candidate, overflowCutoff) >= 0)
                    continue;

                if (!heap.isEmpty()
                    && (heap.size() >= windowSize || activeHeapBytes + candidateBytes > MAX_GROUP_WINDOW_BYTES)
                    && groupComparator.compare(candidate, heap.peek().entry) >= 0)
                {
                    updateOverflowCutoff(candidate);
                    continue;
                }
                heap.add(new SizedEntry(candidate, candidateBytes));
                activeHeapBytes += candidateBytes;
                while (heap.size() > 1 && (heap.size() > windowSize || activeHeapBytes > MAX_GROUP_WINDOW_BYTES))
                {
                    SizedEntry evicted = heap.poll();
                    activeHeapBytes -= evicted.bytes;
                    updateOverflowCutoff(evicted.entry);
                }
            }
        }

        private void updateOverflowCutoff(PrimaryKeyWithByteComparable candidate)
        {
            if (overflowCutoff == null || groupComparator.compare(candidate, overflowCutoff) < 0)
                overflowCutoff = candidate;
        }

        private void installGroupBatch(PriorityQueue<SizedEntry> heap, byte[] groupPrefix, boolean overflow)
        {
            int count = heap.size();
            if (count == 0)
            {
                groupBatch = null;
                groupBatchIdx = 0;
                groupBatchLen = 0;
                activeGroupPrefix = null;
                activeGroupOverflow = false;
                return;
            }
            PrimaryKeyWithByteComparable[] sorted = new PrimaryKeyWithByteComparable[count];
            for (int i = count - 1; i >= 0; i--)
                sorted[i] = heap.poll().entry;
            groupBatch = sorted;
            groupBatchIdx = 0;
            groupBatchLen = count;
            activeGroupPrefix = overflow ? groupPrefix : null;
            activeGroupOverflow = overflow;
        }
    }
}
