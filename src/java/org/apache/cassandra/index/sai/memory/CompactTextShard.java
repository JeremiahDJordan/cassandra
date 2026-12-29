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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.util.concurrent.FastThreadLocal;
import org.agrona.collections.Int2IntHashMap;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * Token-bounded shard of a {@link CompactTextMemtableIndex}, backed by a single-path {@link MemoryText}
 * and dense integer row IDs.
 * <p>
 * Writers analyze tokens and pre-probe the word hash table before acquiring the {@link MemoryText} monitor.
 * Readers take no locks and observe a snapshot bounded by {@link MemoryText#rows()}.
 */
final class CompactTextShard
{
    private static final Logger logger = LoggerFactory.getLogger(CompactTextShard.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private static final int PAGE_SHIFT = 8;
    private static final int PAGE_SIZE = 1 << PAGE_SHIFT;
    private static final int PAGE_MASK = PAGE_SIZE - 1;
    private static final long PK_PAGE_BYTES = ObjectSizes.sizeOfReferenceArray(PAGE_SIZE);
    private static final long INT_PAGE_BYTES = ObjectSizes.sizeOfArray(new int[PAGE_SIZE]);
    private static final long INT_ARRAY_HEADER_BYTES = ObjectSizes.sizeOfArray(new int[0]);

    private static final int MAX_KEPT_COLLECTOR_TERMS = 4096;
    private static final int MAX_KEPT_COLLECTOR_BYTES = (int) Math.max(IndexContext.MAX_ON_DISK_TERM_SIZE,
                                                                       IndexContext.MAX_ANALYZED_SIZE);
    private static final int INITIAL_PK_TABLE_SIZE = 64;
    private static final int MAX_COUNTED_TERMS = 256;
    private static final int MAX_COUNTED_ROWS = 4096;

    private static final FastThreadLocal<TermCollector> COLLECTOR = new FastThreadLocal<>();

    private final IndexContext indexContext;
    private final Version version;
    private final PrimaryKey.Factory keyFactory;
    private final AbstractBounds<PartitionPosition> keyBounds;

    private volatile MemoryText text;

    // Indexed by dense memRowId; pages are populated before MemoryText#rows advances.
    private volatile PrimaryKey[][] primaryKeys = new PrimaryKey[4][];
    private volatile int[][] docLengths = new int[4][];

    // Lazily allocated on the first update or delete. Entry value is 0 (live) or the visibility watermark
    // (nextRow + 1) at which the row was superseded or deleted; a snapshot sees the row iff state == 0 || state > visibleRows.
    private volatile int[][] supersededPages;

    // Guarded by MemoryText monitor (accessed inside beforeVisible callbacks).
    // PrimaryKey hashing stays consistent per live row because BTreeRow.mergeWith keeps existing clustering bytes
    // on skip-list memtables and trie memtables decode canonical bytes from the trie path.
    private final Object2IntHashMap<PrimaryKey> pkToRow = new Object2IntHashMap<>(INITIAL_PK_TABLE_SIZE, 0.5f, -1);
    private DecoratedKey lastPartitionKey;
    private volatile int liveRowCount;
    private volatile long totalTermCount;
    private volatile boolean hasSkippedTerms;
    private volatile boolean hasFailedWrite;
    private volatile long fixedBytes;
    private final AtomicLong accountedOnHeapBytes = new AtomicLong();

    CompactTextShard(IndexContext indexContext,
                     Version version,
                     PrimaryKey.Factory keyFactory,
                     AbstractBounds<PartitionPosition> keyBounds)
    {
        this.indexContext = indexContext;
        this.version = version;
        this.keyFactory = keyFactory;
        this.keyBounds = keyBounds;
    }

    AbstractBounds<PartitionPosition> keyBounds()
    {
        return keyBounds;
    }

    int liveRowCount()
    {
        return liveRowCount;
    }

    long totalTermCount()
    {
        return totalTermCount;
    }

    boolean isNearlyFull()
    {
        MemoryText current = text;
        return current != null && current.isNearlyFull();
    }

    boolean hasSkippedTerms()
    {
        return hasSkippedTerms;
    }

    boolean hasFailedWrite()
    {
        return hasFailedWrite;
    }

    @Nullable
    MemoryText text()
    {
        return text;
    }

    PrimaryKey primaryKey(int memRowId)
    {
        return primaryKeys[memRowId >>> PAGE_SHIFT][memRowId & PAGE_MASK];
    }

    @Nullable
    private PrimaryKey primaryKeyOrNull(int memRowId)
    {
        PrimaryKey[][] pages = primaryKeys;
        int page = memRowId >>> PAGE_SHIFT;
        if (page >= pages.length)
            return null;
        PrimaryKey[] entries = pages[page];
        return entries == null ? null : entries[memRowId & PAGE_MASK];
    }

    int docLength(int memRowId)
    {
        return docLengths[memRowId >>> PAGE_SHIFT][memRowId & PAGE_MASK];
    }

    boolean isLive(int memRowId, int visibleRows)
    {
        int[][] pages = supersededPages;
        if (pages == null)
            return true;
        int page = memRowId >>> PAGE_SHIFT;
        if (page >= pages.length)
            return true;
        int[] entries = pages[page];
        if (entries == null)
            return true;
        int state = entries[memRowId & PAGE_MASK];
        return state == 0 || state > visibleRows;
    }

    private MemoryText getOrCreateText()
    {
        MemoryText current = text;
        if (current != null)
            return current;
        synchronized (this)
        {
            current = text;
            if (current == null)
            {
                current = MemoryText.forSinglePath((int) IndexContext.MAX_ON_DISK_TERM_SIZE);
                fixedBytes += pkMapBytes(pkToRow.capacity());
                text = current;
            }
            return current;
        }
    }

    private static long pkMapBytes(int capacity)
    {
        return ObjectSizes.sizeOfReferenceArray(capacity) + INT_ARRAY_HEADER_BYTES + (long) capacity * Integer.BYTES;
    }

    void addOrUpdate(DecoratedKey key,
                     Clustering<?> clustering,
                     ByteBuffer value,
                     LongConsumer onHeapAllocationsTracker,
                     @Nullable Row row)
    {
        PrimaryKey primaryKey = keyFactory.create(key, clustering);
        ByteBuffer rowValue = value;
        ByteBuffer indexValue = indexContext.asIndexTerm(value, version);

        TermCollector collector = takeCollector();
        MemoryText target = null;
        try
        {
            analyzeIntoCollector(key, indexValue, rowValue, row, collector);
            target = getOrCreateText();
            int termCount = collector.size;
            int docLength = collector.docLength;
            byte[] termData = collector.termData;
            int[] offsets = collector.offsets;
            int[] lengths = collector.lengths;
            int[] hashes = collector.hashes;
            int[] frequencies = collector.frequencies;
            int[] scratchNumbers = collector.scratchNumbers(termCount);

            target.addSinglePath(termData, offsets, lengths, hashes, frequencies, termCount, scratchNumbers, newRowId -> {
                int oldCap = pkToRow.capacity();
                int oldRowId = pkToRow.put(primaryKey, newRowId);
                int newCap = pkToRow.capacity();
                if (newCap != oldCap)
                    fixedBytes += pkMapBytes(newCap) - pkMapBytes(oldCap);

                PrimaryKey storedPk = oldRowId >= 0 ? primaryKey(oldRowId) : primaryKey;
                storePrimaryKeyAndDocLength(newRowId, storedPk, docLength);
                if (oldRowId >= 0)
                {
                    setSupersededAt(oldRowId, newRowId + 1);
                    totalTermCount += (long) docLength - docLength(oldRowId);
                }
                else
                {
                    boolean chargePk = storedPk.partitionKey() != lastPartitionKey;
                    if (chargePk)
                        lastPartitionKey = storedPk.partitionKey();
                    fixedBytes += TrieMemoryIndex.primaryKeyHeapSize(storedPk, chargePk);
                    liveRowCount++;
                    totalTermCount += docLength;
                }
            });
        }
        catch (Throwable t)
        {
            hasFailedWrite = true;
            throw t;
        }
        finally
        {
            if (target != null)
                accountMemory(target, onHeapAllocationsTracker);
            returnCollector(collector);
        }
    }

    void remove(DecoratedKey key, Clustering<?> clustering, LongConsumer onHeapAllocationsTracker)
    {
        MemoryText target = text;
        if (target == null)
            return;

        PrimaryKey primaryKey = keyFactory.create(key, clustering);
        try
        {
            // Advance a watermark row so readers that began before this deletion keep a consistent snapshot.
            target.addSinglePath(null, null, null, null, null, 0, null, deleteRowId -> {
                int oldRowId = pkToRow.removeKey(primaryKey);
                if (oldRowId >= 0)
                {
                    setSupersededAt(oldRowId, deleteRowId + 1);
                    liveRowCount--;
                    totalTermCount -= docLength(oldRowId);
                }
            });
        }
        catch (Throwable t)
        {
            hasFailedWrite = true;
            throw t;
        }
        finally
        {
            accountMemory(target, onHeapAllocationsTracker);
        }
    }

    private void analyzeIntoCollector(DecoratedKey key,
                                      ByteBuffer indexValue,
                                      ByteBuffer rowValue,
                                      @Nullable Row row,
                                      TermCollector collector)
    {
        long maxTermSize = indexContext.maxTermSize();
        LuceneAnalyzer analyzer = (LuceneAnalyzer) indexContext.getAnalyzerFactory().create();
        int rawTokenCount = 0;
        long rawBytesCount = 0L;
        boolean exceededMaxAnalyzed = false;
        ByteBuffer firstOversized = null;

        analyzer.reset(indexValue);
        try
        {
            for (BytesRef token = analyzer.nextBytesRef(); token != null; token = analyzer.nextBytesRef())
            {
                int tokenLen = token.length;
                rawTokenCount++;
                rawBytesCount += tokenLen;

                if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(rawTokenCount, rawBytesCount))
                {
                    noSpamLogger.warn(indexContext.logMessage(ByteLimitedMaterializer.ANALYZED_TERM_OVERSIZE_MESSAGE),
                                      indexContext.getColumnName(),
                                      indexContext.keyValidator().getString(key.getKey()),
                                      FBUtilities.prettyPrintMemory(rawBytesCount),
                                      FBUtilities.prettyPrintMemory(IndexContext.MAX_ANALYZED_SIZE));
                    exceededMaxAnalyzed = true;
                    break;
                }

                if (tokenLen > maxTermSize)
                {
                    if (firstOversized == null)
                        firstOversized = ByteBuffer.wrap(Arrays.copyOfRange(token.bytes, token.offset, token.offset + tokenLen));
                    continue;
                }

                collector.add(token.bytes, token.offset, tokenLen);
            }
        }
        finally
        {
            analyzer.end();
        }

        if (exceededMaxAnalyzed)
        {
            collector.clear();
            hasSkippedTerms = true;
            if (row != null && indexContext.isLiveValue(row, rowValue))
                indexContext.warnNotIndexed(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING);
        }
        else if (firstOversized != null)
        {
            indexContext.validateMaxTermSize(key, firstOversized, version);
            hasSkippedTerms = true;
            if (row != null && indexContext.isLiveValue(row, rowValue))
                indexContext.warnNotIndexed(IndexContext.TERM_NOT_INDEXED_WARNING);
        }
    }

    private void storePrimaryKeyAndDocLength(int rowId, PrimaryKey pk, int docLength)
    {
        int page = rowId >>> PAGE_SHIFT;
        int slot = rowId & PAGE_MASK;

        PrimaryKey[][] pkPages = primaryKeys;
        if (page >= pkPages.length)
            pkPages = Arrays.copyOf(pkPages, Math.max(page + 1, 2 * pkPages.length));
        if (pkPages[page] == null)
        {
            pkPages[page] = new PrimaryKey[PAGE_SIZE];
            primaryKeys = pkPages;
            fixedBytes += PK_PAGE_BYTES;
        }
        pkPages[page][slot] = pk;

        int[][] lenPages = docLengths;
        if (page >= lenPages.length)
            lenPages = Arrays.copyOf(lenPages, Math.max(page + 1, 2 * lenPages.length));
        if (lenPages[page] == null)
        {
            lenPages[page] = new int[PAGE_SIZE];
            docLengths = lenPages;
            fixedBytes += INT_PAGE_BYTES;
        }
        lenPages[page][slot] = docLength;
    }

    private void setSupersededAt(int rowId, int watermark)
    {
        int page = rowId >>> PAGE_SHIFT;
        int slot = rowId & PAGE_MASK;
        int[][] pages = supersededPages;
        boolean publishPages = false;
        if (pages == null)
        {
            pages = new int[Math.max(4, page + 1)][];
            publishPages = true;
        }
        else if (page >= pages.length)
        {
            pages = Arrays.copyOf(pages, Math.max(page + 1, 2 * pages.length));
            publishPages = true;
        }
        int[] entries = pages[page];
        if (entries == null)
        {
            entries = new int[PAGE_SIZE];
            entries[slot] = watermark;
            pages[page] = entries;
            fixedBytes += INT_PAGE_BYTES;
        }
        else
        {
            entries[slot] = watermark;
        }
        if (publishPages)
            supersededPages = pages;
    }

    private void accountMemory(MemoryText target, LongConsumer onHeapAllocationsTracker)
    {
        long total = target.usedBytes() + fixedBytes;
        long previous = accountedOnHeapBytes.getAndAccumulate(total, Math::max);
        long delta = total - previous;
        if (delta > 0L)
            onHeapAllocationsTracker.accept(delta);
    }

    KeyRangeIterator searchExact(@Nullable QueryContext queryContext, byte[] termBytes, AbstractBounds<PartitionPosition> keyRange)
    {
        MemoryText current = text;
        if (current == null)
            return KeyRangeIterator.empty();

        int visibleRows = current.rows();
        if (visibleRows == 0)
            return KeyRangeIterator.empty();

        MemoryText.Rows rows = current.rowsOf(0, termBytes, visibleRows);
        if (rows == null)
            return KeyRangeIterator.empty();

        boolean unbounded = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        PrimaryKey[] matched = new PrimaryKey[Math.min(Math.max(1, rows.expectedRows()), visibleRows)];
        int count = 0;
        int iterCount = 0;

        for (int memRow = rows.next(); memRow != RowIterator.END; memRow = rows.next())
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(iterCount++);
            if (!isLive(memRow, visibleRows))
                continue;
            PrimaryKey pk = primaryKey(memRow);
            if (!unbounded && !keyRange.contains(pk.partitionKey()))
                continue;
            if (count == matched.length)
                matched = Arrays.copyOf(matched, matched.length * 2);
            matched[count++] = pk;
        }

        return CompactTextMemtableIndex.BucketedKeyRangeIterator.create(queryContext, matched, count);
    }

    KeyRangeIterator searchWords(@Nullable QueryContext queryContext,
                                 byte[] lower,
                                 @Nullable byte[] upper,
                                 @Nullable CompiledAutomaton automaton,
                                 AbstractBounds<PartitionPosition> keyRange)
    {
        MemoryText current = text;
        if (current == null)
            return KeyRangeIterator.empty();

        int visibleRows = current.rows();
        if (visibleRows == 0)
            return KeyRangeIterator.empty();

        MemoryText.SortedWords words = current.words(0, lower.length == 0 ? ByteArrayUtil.EMPTY_BYTE_ARRAY : lower, visibleRows);
        BitSet rowSet = null;
        int iterCount = 0;

        for (BytesRef term = words.next(); term != null; term = words.next())
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(iterCount++);
            if (upper != null && Arrays.compareUnsigned(term.bytes, term.offset, term.offset + term.length, upper, 0, upper.length) >= 0)
                break;
            if (automaton != null && !LikePatterns.accepts(automaton, term.bytes, term.offset, term.length))
                continue;

            MemoryText.Rows rows = words.rows();
            for (int memRow = rows.next(); memRow != RowIterator.END; memRow = rows.next())
            {
                if (queryContext != null)
                    queryContext.checkpointPeriodically(iterCount++);
                if (!isLive(memRow, visibleRows))
                    continue;
                if (rowSet == null)
                    rowSet = new BitSet(visibleRows);
                rowSet.set(memRow);
            }
        }

        if (rowSet == null)
            return KeyRangeIterator.empty();

        boolean unbounded = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        PrimaryKey[] matched = new PrimaryKey[rowSet.cardinality()];
        int count = 0;
        for (int memRow = rowSet.nextSetBit(0); memRow >= 0; memRow = rowSet.nextSetBit(memRow + 1))
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(iterCount++);
            PrimaryKey pk = primaryKey(memRow);
            if (!unbounded && !keyRange.contains(pk.partitionKey()))
                continue;
            matched[count++] = pk;
        }

        return CompactTextMemtableIndex.BucketedKeyRangeIterator.create(queryContext, matched, count);
    }

    long estimateExact(byte[] termBytes)
    {
        MemoryText current = text;
        if (current == null)
            return 0L;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return 0L;
        MemoryText.Rows rows = current.rowsOf(0, termBytes, visibleRows);
        if (rows == null)
            return 0L;
        if (supersededPages == null)
            return Math.min(rows.expectedRows(), visibleRows);
        long count = 0L;
        for (int memRow = rows.next(); memRow != RowIterator.END; memRow = rows.next())
        {
            if (isLive(memRow, visibleRows))
                count++;
        }
        return count;
    }

    long rawPostingCount(byte[] termBytes)
    {
        MemoryText current = text;
        if (current == null)
            return 0L;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return 0L;
        MemoryText.Rows rows = current.rowsOf(0, termBytes, visibleRows);
        return rows == null ? 0L : rows.expectedRows();
    }

    long estimatePrefix(byte[] lower, @Nullable byte[] upper)
    {
        MemoryText current = text;
        if (current == null)
            return 0L;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return 0L;

        MemoryText.SortedWords words = current.words(0, lower, visibleRows);
        long countedRows = 0L;
        int countedTerms = 0;
        boolean complete = true;

        for (BytesRef term = words.next(); term != null; term = words.next())
        {
            if (upper != null && Arrays.compareUnsigned(term.bytes, term.offset, term.offset + term.length, upper, 0, upper.length) >= 0)
                break;
            if (++countedTerms > MAX_COUNTED_TERMS || countedRows >= MAX_COUNTED_ROWS)
            {
                complete = false;
                break;
            }
            countedRows += Math.min(words.rows().expectedRows(), visibleRows);
        }

        if (complete)
            return countedRows;
        return Math.min(Math.max(countedRows, liveRowCount / 2L), liveRowCount);
    }

    void collectBm25Matches(QueryContext queryContext,
                            List<ByteBuffer> queryTerms,
                            byte[][] queryTermBytes,
                            int minimumShouldMatch,
                            @Nullable AbstractBounds<PartitionPosition> keyRange,
                            @Nullable List<PrimaryKey> sortedAllowedKeys,
                            List<BM25Utils.DocTF> out)
    {
        MemoryText current = text;
        if (current == null || minimumShouldMatch <= 0)
            return;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return;

        int termCount = queryTermBytes.length;
        MemoryText.Rows[] activeLists = new MemoryText.Rows[termCount];
        int[] activeOrigIdx = new int[termCount];
        int activeCount = 0;

        for (int i = 0; i < termCount; i++)
        {
            MemoryText.Rows rows = current.rowsOf(0, queryTermBytes[i], visibleRows);
            if (rows != null)
            {
                activeLists[activeCount] = rows;
                activeOrigIdx[activeCount] = i;
                activeCount++;
            }
        }

        if (activeCount < minimumShouldMatch)
            return;

        // Sort by expected size ascending so rarer lists drive advance jumps.
        for (int i = 1; i < activeCount; i++)
        {
            MemoryText.Rows list = activeLists[i];
            int orig = activeOrigIdx[i];
            int expected = list.expectedRows();
            int j = i - 1;
            while (j >= 0 && activeLists[j].expectedRows() > expected)
            {
                activeLists[j + 1] = activeLists[j];
                activeOrigIdx[j + 1] = activeOrigIdx[j];
                j--;
            }
            activeLists[j + 1] = list;
            activeOrigIdx[j + 1] = orig;
        }

        int[] currentRows = new int[activeCount];
        int[] order = new int[activeCount];
        for (int i = 0; i < activeCount; i++)
        {
            currentRows[i] = activeLists[i].next();
            order[i] = i;
        }

        boolean unbounded = keyRange == null || (keyRange.left.isMinimum() && keyRange.right.isMinimum());
        int iterCount = 0;

        while (true)
        {
            for (int i = 1; i < activeCount; i++)
            {
                int idx = order[i];
                int row = currentRows[idx];
                int j = i - 1;
                while (j >= 0 && currentRows[order[j]] > row)
                {
                    order[j + 1] = order[j];
                    j--;
                }
                order[j + 1] = idx;
            }

            int pivot = currentRows[order[minimumShouldMatch - 1]];
            if (pivot == RowIterator.END)
                break;

            queryContext.checkpointPeriodically(iterCount++);

            if (currentRows[order[0]] < pivot)
            {
                for (int k = 0; k < activeCount && currentRows[order[k]] < pivot; k++)
                {
                    int idx = order[k];
                    currentRows[idx] = activeLists[idx].advance(pivot);
                }
                continue;
            }

            int matchEnd = minimumShouldMatch;
            while (matchEnd < activeCount && currentRows[order[matchEnd]] == pivot)
                matchEnd++;

            if (isLive(pivot, visibleRows))
            {
                PrimaryKey pk = primaryKey(pivot);
                if ((unbounded || keyRange.contains(pk.partitionKey()))
                    && (sortedAllowedKeys == null || Collections.binarySearch(sortedAllowedKeys, pk) >= 0))
                {
                    int[] tfs = new int[termCount];
                    for (int k = 0; k < matchEnd; k++)
                    {
                        int idx = order[k];
                        tfs[activeOrigIdx[idx]] = activeLists[idx].frequency();
                    }
                    out.add(new CompactTextMemtableIndex.IndexedDocTF(pk, docLength(pivot), queryTerms, tfs));
                }
            }

            for (int k = 0; k < matchEnd; k++)
            {
                int idx = order[k];
                currentRows[idx] = activeLists[idx].next();
            }
        }
    }

    @Nullable
    int[] buildFlushRowMap(RowMapping rowMapping,
                           @Nullable BitSet presentRows,
                           @Nullable Int2IntHashMap outDocLengths)
    {
        MemoryText current = text;
        if (current == null)
            return null;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return null;

        int[] map = new int[visibleRows];
        for (int memRow = 0; memRow < visibleRows; memRow++)
        {
            PrimaryKey pk = primaryKeyOrNull(memRow);
            if (pk == null || !isLive(memRow, visibleRows))
            {
                map[memRow] = -1;
                continue;
            }
            int sstableRowId = rowMapping.get(pk);
            map[memRow] = sstableRowId;
            if (sstableRowId >= 0)
            {
                if (presentRows != null)
                    presentRows.set(sstableRowId);
                if (outDocLengths != null)
                    outDocLengths.put(sstableRowId, docLength(memRow));
            }
        }
        return map;
    }

    private static TermCollector takeCollector()
    {
        TermCollector collector = COLLECTOR.get();
        if (collector == null)
            return new TermCollector();
        COLLECTOR.set(null);
        return collector;
    }

    private static void returnCollector(TermCollector collector)
    {
        collector.clear();
        if (collector.offsets.length <= MAX_KEPT_COLLECTOR_TERMS && collector.termData.length <= MAX_KEPT_COLLECTOR_BYTES)
            COLLECTOR.set(collector);
    }

    private static final class TermCollector
    {
        private byte[] termData = new byte[1024];
        private int termDataSize;
        private int[] offsets = new int[32];
        private int[] lengths = new int[32];
        private int[] hashes = new int[32];
        private int[] frequencies = new int[32];
        private int[] table = new int[64];
        private int[] numbers = new int[32];
        private int size;
        private int docLength;

        private void add(byte[] src, int off, int len)
        {
            docLength++;
            int hash = MemoryText.hash(0, src, off, len);
            int mask = table.length - 1;
            int slot = hash & mask;
            while (table[slot] != 0)
            {
                int idx = table[slot] - 1;
                int existingOff = offsets[idx];
                if (hashes[idx] == hash && Arrays.equals(termData, existingOff, existingOff + lengths[idx], src, off, off + len))
                {
                    frequencies[idx]++;
                    return;
                }
                slot = (slot + 1) & mask;
            }
            if (size == offsets.length)
            {
                grow();
                mask = table.length - 1;
                slot = hash & mask;
                while (table[slot] != 0)
                    slot = (slot + 1) & mask;
            }
            int needed = termDataSize + len;
            if (needed > termData.length)
                termData = Arrays.copyOf(termData, Math.max(needed, termData.length << 1));
            System.arraycopy(src, off, termData, termDataSize, len);
            offsets[size] = termDataSize;
            lengths[size] = len;
            termDataSize = needed;
            hashes[size] = hash;
            frequencies[size] = 1;
            table[slot] = ++size;
        }

        private int[] scratchNumbers(int required)
        {
            if (numbers.length < required)
                numbers = new int[required];
            return numbers;
        }

        private void grow()
        {
            int newCap = 2 * size;
            offsets = Arrays.copyOf(offsets, newCap);
            lengths = Arrays.copyOf(lengths, newCap);
            hashes = Arrays.copyOf(hashes, newCap);
            frequencies = Arrays.copyOf(frequencies, newCap);
            table = new int[2 * newCap];
            int mask = table.length - 1;
            for (int i = 0; i < size; i++)
            {
                int slot = hashes[i] & mask;
                while (table[slot] != 0)
                    slot = (slot + 1) & mask;
                table[slot] = i + 1;
            }
        }

        private void clear()
        {
            int mask = table.length - 1;
            for (int i = 0; i < size; i++)
            {
                int slot = hashes[i] & mask;
                while (table[slot] != i + 1)
                    slot = (slot + 1) & mask;
                table[slot] = 0;
            }
            size = 0;
            docLength = 0;
            termDataSize = 0;
        }
    }
}
