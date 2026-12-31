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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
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
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.WordCollector;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.TableMetadata;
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

    private static final int FIRST_PK_TABLE_SIZE = 64;
    private static final int PK_PAGE_SHIFT = 12;
    private static final int PK_PAGE_SIZE = 1 << PK_PAGE_SHIFT;
    private static final int PK_PAGE_MASK = PK_PAGE_SIZE - 1;
    private static final int PK_ROW_BITS = 28;
    private static final int PK_ROW_MASK = (1 << PK_ROW_BITS) - 1;
    private static final int PK_TOMBSTONE = Integer.MIN_VALUE;
    private static final int MAX_COUNTED_TERMS = 256;
    private static final int MAX_COUNTED_ROWS = 4096;
    private static final int MIN_PROBE_POSTINGS = 256;
    private static final int DENSE_WORD_DIVISOR = 16;
    private static final int PROBE_WALK_BATCH_SIZE = 48;
    private static final int MAX_PROBE_VISITED_ROWS = 512;
    private static final ClusteringIndexSliceFilter ALL_CLUSTERINGS = new ClusteringIndexSliceFilter(Slices.ALL, false);
    private static final VarHandle INTS = MethodHandles.arrayElementVarHandle(int[].class);

    private static final FastThreadLocal<WordCollector> COLLECTOR = new FastThreadLocal<>();

    private final IndexContext indexContext;
    private final Version version;
    private final PrimaryKey.Factory keyFactory;
    private final AbstractBounds<PartitionPosition> keyBounds;
    private final ColumnFilter memtableColumns;
    private final ClusteringComparator clusteringComparator;

    private volatile MemoryText text;

    // Indexed by dense memRowId; pages are populated before MemoryText#rows advances.
    private volatile PrimaryKey[][] primaryKeys = new PrimaryKey[4][];
    private volatile int[][] docLengths = new int[4][];

    // Lazily allocated on the first update or delete. Entry value is 0 (live) or the visibility watermark
    // (nextRow + 1) at which the row was superseded or deleted; a snapshot sees the row iff state == 0 || state > visibleRows.
    private volatile int[][] supersededPages;

    // Lock-free readable open-addressing PrimaryKey to memRowId table, mutated only under the MemoryText monitor.
    // Slot encoding is 0 for empty, PK_TOMBSTONE for deleted, or (top 4 hash bits | (rowId + 1)) for live entries.
    // Published tables are never mutated after replacement during rehash, and removals write PK_TOMBSTONE so
    // concurrent probes never terminate early. PrimaryKey hashing stays consistent per live row because
    // BTreeRow.mergeWith keeps existing clustering bytes on skip-list memtables and trie memtables decode canonical
    // bytes from the trie path.
    private volatile int[][] pkTable = { new int[FIRST_PK_TABLE_SIZE] };
    private int pkTableLive;
    private int pkTableOccupied;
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
        TableMetadata metadata = indexContext.columnFamilyStore().metadata();
        this.memtableColumns = ColumnFilter.selectionBuilder()
                                           .addAll(metadata.regularColumns())
                                           .build();
        this.clusteringComparator = metadata.comparator;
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
    PrimaryKey primaryKeyOrNull(int memRowId)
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
                fixedBytes += pkTableBytes(pkTable);
                text = current;
            }
            return current;
        }
    }

    private static int pkTableSize(int[][] places)
    {
        return places.length == 1 ? places[0].length : places.length << PK_PAGE_SHIFT;
    }

    private static long pkTableBytes(int[][] places)
    {
        if (places.length == 1)
            return ObjectSizes.sizeOfReferenceArray(1) + INT_ARRAY_HEADER_BYTES + (long) places[0].length * Integer.BYTES;
        return ObjectSizes.sizeOfReferenceArray(places.length)
               + (long) places.length * (INT_ARRAY_HEADER_BYTES + ((long) PK_PAGE_SIZE * Integer.BYTES));
    }

    private static int mixHash(int hash)
    {
        hash ^= hash >>> 16;
        hash *= 0x85ebca6b;
        hash ^= hash >>> 13;
        return hash;
    }

    /**
     * Lock-free lookup of the newest row ID recorded for {@code key}, or -1 if absent or deleted.
     */
    int findRow(PrimaryKey key)
    {
        int[][] places = pkTable;
        int mask = pkTableSize(places) - 1;
        int hash = mixHash(key.hashCode());
        int topBits = hash & ~PK_ROW_MASK;
        int place = hash & mask;
        for (int probes = 0; probes <= mask; probes++)
        {
            int entry = (int) INTS.getAcquire(places[place >>> PK_PAGE_SHIFT], place & PK_PAGE_MASK);
            if (entry == 0)
                return -1;
            int rowPlusOne = entry & PK_ROW_MASK;
            if (rowPlusOne != 0 && (entry & ~PK_ROW_MASK) == topBits)
            {
                int rowId = rowPlusOne - 1;
                if (primaryKey(rowId).compareTo(key) == 0)
                    return rowId;
            }
            place = (place + 1) & mask;
        }
        return -1;
    }

    // Must be called under the MemoryText monitor. Returns existing slot index or -1 if absent.
    private int findPkSlotForWrite(PrimaryKey key, int hash)
    {
        int[][] places = pkTable;
        int mask = pkTableSize(places) - 1;
        int topBits = hash & ~PK_ROW_MASK;
        int place = hash & mask;
        for (int probes = 0; probes <= mask; probes++)
        {
            int entry = places[place >>> PK_PAGE_SHIFT][place & PK_PAGE_MASK];
            if (entry == 0)
                return -1;
            int rowPlusOne = entry & PK_ROW_MASK;
            if (rowPlusOne != 0 && (entry & ~PK_ROW_MASK) == topBits)
            {
                if (primaryKey(rowPlusOne - 1).compareTo(key) == 0)
                    return place;
            }
            place = (place + 1) & mask;
        }
        return -1;
    }

    // Must be called under the MemoryText monitor after primaryKeys[newRowId] is stored.
    private void writePkSlot(int hash, int existingSlot, int newRowId)
    {
        if (newRowId >= PK_ROW_MASK)
            throw new IllegalStateException("Compact text shard row limit exceeded (" + newRowId + ')');
        int entry = (hash & ~PK_ROW_MASK) | (newRowId + 1);
        if (existingSlot >= 0)
        {
            int[][] places = pkTable;
            INTS.setRelease(places[existingSlot >>> PK_PAGE_SHIFT], existingSlot & PK_PAGE_MASK, entry);
            return;
        }
        if (2 * (pkTableOccupied + 1) >= pkTableSize(pkTable))
            rehashPkTable();
        int[][] places = pkTable;
        int mask = pkTableSize(places) - 1;
        int place = hash & mask;
        while (true)
        {
            int existing = places[place >>> PK_PAGE_SHIFT][place & PK_PAGE_MASK];
            if (existing == 0 || existing == PK_TOMBSTONE)
            {
                INTS.setRelease(places[place >>> PK_PAGE_SHIFT], place & PK_PAGE_MASK, entry);
                pkTableLive++;
                if (existing == 0)
                    pkTableOccupied++;
                return;
            }
            place = (place + 1) & mask;
        }
    }

    // Allocates a fresh table without mutating the previously published table so concurrent readers stay valid.
    private void rehashPkTable()
    {
        int[][] oldPlaces = pkTable;
        int oldSize = pkTableSize(oldPlaces);
        int newSize = 4 * (pkTableLive + 1) >= oldSize ? oldSize * 2 : oldSize;
        int[][] fresh = newSize <= PK_PAGE_SIZE ? new int[1][newSize] : new int[newSize >>> PK_PAGE_SHIFT][PK_PAGE_SIZE];
        int newMask = newSize - 1;
        int copied = 0;

        for (int p = 0; p < oldPlaces.length; p++)
        {
            int[] page = oldPlaces[p];
            for (int i = 0; i < page.length; i++)
            {
                int entry = page[i];
                int rowPlusOne = entry & PK_ROW_MASK;
                if (rowPlusOne == 0)
                    continue;
                int hash = mixHash(primaryKey(rowPlusOne - 1).hashCode());
                int place = hash & newMask;
                while (fresh[place >>> PK_PAGE_SHIFT][place & PK_PAGE_MASK] != 0)
                    place = (place + 1) & newMask;
                fresh[place >>> PK_PAGE_SHIFT][place & PK_PAGE_MASK] = entry;
                copied++;
            }
        }

        fixedBytes += pkTableBytes(fresh) - pkTableBytes(oldPlaces);
        pkTableLive = copied;
        pkTableOccupied = copied;
        pkTable = fresh;
    }

    // Must be called under the MemoryText monitor. Writes PK_TOMBSTONE so concurrent probes keep scanning.
    private int removePkRow(PrimaryKey key)
    {
        int hash = mixHash(key.hashCode());
        int slot = findPkSlotForWrite(key, hash);
        if (slot < 0)
            return -1;
        int[][] places = pkTable;
        int entry = places[slot >>> PK_PAGE_SHIFT][slot & PK_PAGE_MASK];
        int oldRowId = (entry & PK_ROW_MASK) - 1;
        INTS.setRelease(places[slot >>> PK_PAGE_SHIFT], slot & PK_PAGE_MASK, PK_TOMBSTONE);
        pkTableLive--;
        return oldRowId;
    }

    void addOrUpdate(DecoratedKey key,
                     Clustering<?> clustering,
                     ByteBuffer value,
                     LongConsumer onHeapAllocationsTracker,
                     @Nullable Row row)
    {
        PrimaryKey primaryKey = keyFactory.create(key, clustering);
        int pkHash = mixHash(primaryKey.hashCode());
        ByteBuffer rowValue = value;
        ByteBuffer indexValue = indexContext.asIndexTerm(value, version);

        WordCollector collector = takeCollector();
        MemoryText target = null;
        try
        {
            int docLength = analyzeIntoCollector(key, indexValue, rowValue, row, collector);
            target = getOrCreateText();
            target.addSinglePath(collector, newRowId -> {
                int existingSlot = findPkSlotForWrite(primaryKey, pkHash);
                int oldRowId = existingSlot >= 0
                               ? (pkTable[existingSlot >>> PK_PAGE_SHIFT][existingSlot & PK_PAGE_MASK] & PK_ROW_MASK) - 1
                               : -1;
                PrimaryKey storedPk = oldRowId >= 0 ? primaryKey(oldRowId) : primaryKey;
                storePrimaryKeyAndDocLength(newRowId, storedPk, docLength);
                writePkSlot(pkHash, existingSlot, newRowId);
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
            // not after an error, which can leave it with arrays that don't fit together
            returnCollector(collector);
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
            target.addSinglePath(null, deleteRowId -> {
                int oldRowId = removePkRow(primaryKey);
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

    /**
     * @return the number of tokens in the collector, with repeats
     */
    private int analyzeIntoCollector(DecoratedKey key,
                                     ByteBuffer indexValue,
                                     ByteBuffer rowValue,
                                     @Nullable Row row,
                                     WordCollector collector)
    {
        long maxTermSize = indexContext.maxTermSize();
        long maxAnalyzedSize = IndexContext.maxAnalyzedSize(version);
        LuceneAnalyzer analyzer = (LuceneAnalyzer) indexContext.getAnalyzerFactory().create();
        int docLength = 0;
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

                if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(rawTokenCount, rawBytesCount, maxAnalyzedSize))
                {
                    noSpamLogger.warn(indexContext.logMessage(ByteLimitedMaterializer.ANALYZED_TERM_OVERSIZE_MESSAGE),
                                      indexContext.getColumnName(),
                                      indexContext.keyValidator().getString(key.getKey()),
                                      FBUtilities.prettyPrintMemory(rawBytesCount),
                                      FBUtilities.prettyPrintMemory(maxAnalyzedSize));
                    exceededMaxAnalyzed = true;
                    break;
                }

                if (tokenLen > maxTermSize)
                {
                    if (firstOversized == null)
                        firstOversized = ByteBuffer.wrap(Arrays.copyOfRange(token.bytes, token.offset, token.offset + tokenLen));
                    continue;
                }

                collector.add(0, token.bytes, token.offset, tokenLen);
                docLength++;
            }
        }
        finally
        {
            analyzer.end();
        }

        if (exceededMaxAnalyzed)
        {
            collector.clear();
            docLength = 0;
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
        return docLength;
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
            PrimaryKey[] fresh = new PrimaryKey[PAGE_SIZE];
            fresh[slot] = pk;
            pkPages[page] = fresh;
            primaryKeys = pkPages;
            fixedBytes += PK_PAGE_BYTES;
        }
        else
        {
            pkPages[page][slot] = pk;
        }

        int[][] lenPages = docLengths;
        if (page >= lenPages.length)
            lenPages = Arrays.copyOf(lenPages, Math.max(page + 1, 2 * lenPages.length));
        if (lenPages[page] == null)
        {
            int[] fresh = new int[PAGE_SIZE];
            fresh[slot] = docLength;
            lenPages[page] = fresh;
            docLengths = lenPages;
            fixedBytes += INT_PAGE_BYTES;
        }
        else
        {
            lenPages[page][slot] = docLength;
        }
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

    KeyRangeIterator searchExact(@Nullable QueryContext queryContext,
                                 @Nullable Memtable memtable,
                                 byte[] termBytes,
                                 AbstractBounds<PartitionPosition> keyRange,
                                 boolean canProbePrimaryKeys,
                                 int maxVisitedOverride,
                                 int partCount)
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

        int expected = Math.min(rows.expectedRows(), visibleRows);
        long memtableTotalRows = memtable == null ? 0L : Math.max(memtable.partitionCount(), Memtable.estimateRowCount(memtable));
        long shardTotalRows = Math.max(liveRowCount, (memtableTotalRows + partCount - 1L) / Math.max(1, partCount));
        boolean useWalk = canProbePrimaryKeys && memtable != null && memtable.partitionCount() > 0L
                          && (maxVisitedOverride >= 0
                              || (expected >= MIN_PROBE_POSTINGS && (long) expected * DENSE_WORD_DIVISOR >= shardTotalRows));
        if (useWalk)
        {
            AbstractBounds<PartitionPosition> effectiveRange = intersectBounds(keyBounds, keyRange);
            if (effectiveRange == null)
                return KeyRangeIterator.empty();
            int budget = maxVisitedOverride >= 0 ? maxVisitedOverride : Math.min(MAX_PROBE_VISITED_ROWS, Math.max(PROBE_WALK_BATCH_SIZE, expected / 4));
            PrimaryKey minKey = keyFactory.createTokenOnly(effectiveRange.left.getToken());
            PrimaryKey maxKey = keyFactory.createTokenOnly(effectiveRange.right.isMinimum()
                                                           ? keyBounds.right.getToken()
                                                           : effectiveRange.right.getToken());
            return new MemtableProbeKeyRangeIterator(queryContext, memtable, current, termBytes, visibleRows, effectiveRange, minKey, maxKey, expected, budget);
        }

        return searchExactBucketed(queryContext, current, visibleRows, termBytes, keyRange, null, null);
    }

    KeyRangeIterator searchExactBucketed(@Nullable QueryContext queryContext,
                                         MemoryText current,
                                         int visibleRows,
                                         byte[] termBytes,
                                         AbstractBounds<PartitionPosition> keyRange,
                                         @Nullable PrimaryKey exclusiveAfter,
                                         @Nullable PrimaryKey inclusiveFrom)
    {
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
            if (exclusiveAfter != null && pk.compareTo(exclusiveAfter) <= 0)
                continue;
            if (inclusiveFrom != null && pk.compareTo(inclusiveFrom) < 0)
                continue;
            if (count == matched.length)
                matched = Arrays.copyOf(matched, matched.length * 2);
            matched[count++] = pk;
        }

        return CompactTextMemtableIndex.BucketedKeyRangeIterator.create(queryContext, matched, count);
    }

    void containsExactBatch(@Nullable QueryContext queryContext,
                            byte[] termBytes,
                            AbstractBounds<PartitionPosition> keyRange,
                            PrimaryKey[] keys,
                            int from,
                            int to,
                            boolean[] matches)
    {
        MemoryText current = text;
        if (current == null)
            return;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return;
        int len = to - from;
        if (len <= 0)
            return;

        boolean unbounded = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        int[] probeRowIds = new int[len];
        int[] probeKeyIdx = new int[len];
        int probeCount = 0;

        for (int i = from; i < to; i++)
        {
            PrimaryKey pk = keys[i];
            if (!unbounded && !keyRange.contains(pk.partitionKey()))
                continue;
            int rowId = findRow(pk);
            if (rowId < 0)
                continue;
            if (rowId >= visibleRows)
            {
                // Row was updated after this snapshot; include as conservative candidate for live-row verification.
                matches[i] = true;
                continue;
            }
            if (isLive(rowId, visibleRows))
            {
                probeRowIds[probeCount] = rowId;
                probeKeyIdx[probeCount] = i;
                probeCount++;
            }
        }

        if (probeCount == 0)
            return;

        sortRowIdPairs(probeRowIds, probeKeyIdx, probeCount);
        MemoryText.Rows cursor = current.rowsOf(0, termBytes, visibleRows);
        if (cursor == null)
            return;
        for (int i = 0; i < probeCount; i++)
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(i);
            int targetRow = probeRowIds[i];
            if (cursor.advance(targetRow) == targetRow)
                matches[probeKeyIdx[i]] = true;
        }
    }

    private static void sortRowIdPairs(int[] rowIds, int[] keyIdx, int count)
    {
        for (int i = 1; i < count; i++)
        {
            int r = rowIds[i];
            int k = keyIdx[i];
            int j = i - 1;
            while (j >= 0 && rowIds[j] > r)
            {
                rowIds[j + 1] = rowIds[j];
                keyIdx[j + 1] = keyIdx[j];
                j--;
            }
            rowIds[j + 1] = r;
            keyIdx[j + 1] = k;
        }
    }

    @Nullable
    static AbstractBounds<PartitionPosition> intersectBounds(AbstractBounds<PartitionPosition> a,
                                                             AbstractBounds<PartitionPosition> b)
    {
        PartitionPosition left;
        boolean inclLeft;
        int leftCmp = a.left.compareTo(b.left);
        if (leftCmp > 0)
        {
            left = a.left;
            inclLeft = a.inclusiveLeft();
        }
        else if (leftCmp < 0)
        {
            left = b.left;
            inclLeft = b.inclusiveLeft();
        }
        else
        {
            left = a.left;
            inclLeft = a.inclusiveLeft() && b.inclusiveLeft();
        }

        PartitionPosition right;
        boolean inclRight;
        if (a.right.isMinimum())
        {
            right = b.right;
            inclRight = b.inclusiveRight();
        }
        else if (b.right.isMinimum())
        {
            right = a.right;
            inclRight = a.inclusiveRight();
        }
        else
        {
            int rightCmp = a.right.compareTo(b.right);
            if (rightCmp < 0)
            {
                right = a.right;
                inclRight = a.inclusiveRight();
            }
            else if (rightCmp > 0)
            {
                right = b.right;
                inclRight = b.inclusiveRight();
            }
            else
            {
                right = a.right;
                inclRight = a.inclusiveRight() && b.inclusiveRight();
            }
        }

        if (!right.isMinimum())
        {
            int cmp = left.compareTo(right);
            if (cmp > 0 || (cmp == 0 && !(inclLeft && inclRight)))
                return null;
        }
        return AbstractBounds.bounds(left, inclLeft, right, inclRight);
    }

    private final class MemtableProbeKeyRangeIterator extends KeyRangeIterator
    {
        @Nullable
        private final QueryContext queryContext;
        private final Memtable memtable;
        private final MemoryText current;
        private final byte[] termBytes;
        private final int visibleRows;
        private final AbstractBounds<PartitionPosition> effectiveRange;
        private final int maxVisitedRows;

        private final PrimaryKey[] batchKeys = new PrimaryKey[PROBE_WALK_BATCH_SIZE];
        private final boolean[] batchMatched = new boolean[PROBE_WALK_BATCH_SIZE];
        private final int[] probeRowIds = new int[PROBE_WALK_BATCH_SIZE];
        private final int[] probeKeyIdx = new int[PROBE_WALK_BATCH_SIZE];
        private final PrimaryKey[] readyKeys = new PrimaryKey[PROBE_WALK_BATCH_SIZE];
        private int readyPos;
        private int readyLen;

        private UnfilteredPartitionIterator partitionIter;
        private UnfilteredRowIterator currentPartition;
        private DecoratedKey currentPartitionKey;
        private boolean partitionOpened;
        private boolean partitionExhausted;
        private int visitedRows;
        private PrimaryKey lastCheckedKey;
        private PrimaryKey skipTarget;
        private KeyRangeIterator fallback;

        private MemtableProbeKeyRangeIterator(@Nullable QueryContext queryContext,
                                              Memtable memtable,
                                              MemoryText current,
                                              byte[] termBytes,
                                              int visibleRows,
                                              AbstractBounds<PartitionPosition> effectiveRange,
                                              PrimaryKey minKey,
                                              PrimaryKey maxKey,
                                              long expectedCount,
                                              int maxVisitedRows)
        {
            super(minKey, maxKey, expectedCount);
            this.queryContext = queryContext;
            this.memtable = memtable;
            this.current = current;
            this.termBytes = termBytes;
            this.visibleRows = visibleRows;
            this.effectiveRange = effectiveRange;
            this.maxVisitedRows = maxVisitedRows;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            if (fallback != null)
                return fallback.hasNext() ? fallback.next() : endOfData();
            if (readyPos < readyLen)
                return readyKeys[readyPos++];
            fillBatch();
            if (fallback != null)
                return fallback.hasNext() ? fallback.next() : endOfData();
            if (readyPos < readyLen)
                return readyKeys[readyPos++];
            return endOfData();
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            if (fallback != null)
            {
                fallback.skipTo(nextKey);
                return;
            }
            if (lastCheckedKey != null && lastCheckedKey.compareTo(nextKey) >= 0)
            {
                while (readyPos < readyLen && readyKeys[readyPos].compareTo(nextKey) < 0)
                    readyPos++;
                return;
            }
            if (skipTarget != null && !isPastSkipTarget(nextKey, skipTarget))
                return;
            while (readyPos < readyLen && readyKeys[readyPos].compareTo(nextKey) < 0)
                readyPos++;
            if (readyPos < readyLen)
            {
                skipTarget = nextKey;
                return;
            }
            readyPos = 0;
            readyLen = 0;
            skipTarget = nextKey;
            closePartitionIterators();
            partitionOpened = false;
            partitionExhausted = false;
        }

        private void fillBatch()
        {
            while (true)
            {
                if (visitedRows >= maxVisitedRows)
                {
                    switchToFallback();
                    return;
                }
                if (!partitionOpened)
                    openPartitionIterator();
                if (partitionExhausted)
                    return;

                if (queryContext != null)
                    queryContext.checkpoint();
                int remainingBudget = maxVisitedRows - visitedRows;
                int maxBatch = Math.min(PROBE_WALK_BATCH_SIZE, remainingBudget);
                int batchLen = 0;
                int probeCount = 0;
                int visitedInBatch = 0;

                while (visitedInBatch < maxBatch)
                {
                    if (queryContext != null && visitedRows > 0 && (visitedRows & 63) == 0)
                        queryContext.checkpoint();
                    PrimaryKey pk;
                    if (clusteringComparator.size() == 0)
                    {
                        if (partitionIter == null || !partitionIter.hasNext())
                        {
                            partitionExhausted = true;
                            closePartitionIterators();
                            break;
                        }
                        UnfilteredRowIterator partition = partitionIter.next();
                        DecoratedKey dk = partition.partitionKey();
                        FileUtils.closeQuietly(partition);
                        visitedRows++;
                        visitedInBatch++;
                        pk = keyFactory.create(dk, Clustering.EMPTY);
                    }
                    else
                    {
                        if (currentPartition == null || !currentPartition.hasNext())
                        {
                            if (currentPartition != null)
                            {
                                FileUtils.closeQuietly(currentPartition);
                                currentPartition = null;
                                currentPartitionKey = null;
                            }
                            if (partitionIter == null || !partitionIter.hasNext())
                            {
                                partitionExhausted = true;
                                closePartitionIterators();
                                break;
                            }
                            currentPartition = partitionIter.next();
                            currentPartitionKey = currentPartition.partitionKey();
                            if (!currentPartition.hasNext())
                            {
                                // Count empty, tombstone-only, and static-only partitions against the walk budget.
                                FileUtils.closeQuietly(currentPartition);
                                currentPartition = null;
                                currentPartitionKey = null;
                                visitedRows++;
                                visitedInBatch++;
                                continue;
                            }
                        }
                        Unfiltered unfiltered = currentPartition.next();
                        visitedRows++;
                        visitedInBatch++;
                        if (!unfiltered.isRow())
                            continue;
                        pk = keyFactory.create(currentPartitionKey, ((Row) unfiltered).clustering());
                    }

                    if (skipTarget != null && pk.compareTo(skipTarget) < 0)
                        continue;
                    lastCheckedKey = pk;

                    int rowId = findRow(pk);
                    if (rowId < 0)
                        continue;
                    if (rowId >= visibleRows)
                    {
                        // Updated after this snapshot; retain as conservative candidate for live-row check.
                        batchKeys[batchLen] = pk;
                        batchMatched[batchLen] = true;
                        batchLen++;
                    }
                    else if (isLive(rowId, visibleRows))
                    {
                        batchKeys[batchLen] = pk;
                        batchMatched[batchLen] = false;
                        probeRowIds[probeCount] = rowId;
                        probeKeyIdx[probeCount] = batchLen;
                        probeCount++;
                        batchLen++;
                    }
                }

                if (probeCount > 0)
                {
                    sortRowIdPairs(probeRowIds, probeKeyIdx, probeCount);
                    MemoryText.Rows cursor = current.rowsOf(0, termBytes, visibleRows);
                    if (cursor != null)
                    {
                        for (int i = 0; i < probeCount; i++)
                        {
                            int targetRow = probeRowIds[i];
                            if (cursor.advance(targetRow) == targetRow)
                                batchMatched[probeKeyIdx[i]] = true;
                        }
                    }
                }

                readyPos = 0;
                readyLen = 0;
                for (int i = 0; i < batchLen; i++)
                {
                    if (batchMatched[i])
                        readyKeys[readyLen++] = batchKeys[i];
                }
                if (readyLen > 0)
                    return;
                if (partitionExhausted)
                    return;
            }
        }

        private void openPartitionIterator()
        {
            partitionOpened = true;
            AbstractBounds<PartitionPosition> scanBounds = effectiveRange;
            if (skipTarget != null)
            {
                PartitionPosition startPos = skipTarget.isTokenOnly()
                                             ? skipTarget.token().minKeyBound()
                                             : skipTarget.partitionKey();
                if (!effectiveRange.right.isMinimum())
                {
                    int rightCmp = startPos.compareTo(effectiveRange.right);
                    if (rightCmp > 0 || (rightCmp == 0 && !effectiveRange.inclusiveRight()))
                    {
                        partitionExhausted = true;
                        return;
                    }
                }
                int leftCmp = startPos.compareTo(effectiveRange.left);
                if (leftCmp > 0)
                    scanBounds = AbstractBounds.bounds(startPos, true, effectiveRange.right, effectiveRange.inclusiveRight());
            }

            DataRange range = new DataRange(scanBounds, ALL_CLUSTERINGS);
            if (skipTarget != null
                && skipTarget.hasClustering()
                && scanBounds.inclusiveLeft()
                && scanBounds.left instanceof DecoratedKey
                && scanBounds.left.equals(skipTarget.partitionKey()))
            {
                range = range.forPaging(scanBounds, clusteringComparator, skipTarget.clustering(), true);
            }
            partitionIter = memtable.partitionIterator(memtableColumns, range, SSTableReadsListener.NOOP_LISTENER);
        }

        private void switchToFallback()
        {
            closePartitionIterators();
            fallback = searchExactBucketed(queryContext, current, visibleRows, termBytes, effectiveRange, lastCheckedKey, skipTarget);
        }

        private void closePartitionIterators()
        {
            if (currentPartition != null)
            {
                FileUtils.closeQuietly(currentPartition);
                currentPartition = null;
                currentPartitionKey = null;
            }
            if (partitionIter != null)
            {
                FileUtils.closeQuietly(partitionIter);
                partitionIter = null;
            }
        }

        @Override
        public void close() throws IOException
        {
            closePartitionIterators();
            if (fallback != null)
                FileUtils.closeQuietly(fallback);
        }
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

    @Nullable
    Words wordList(@Nullable QueryContext queryContext)
    {
        MemoryText current = text;
        if (current == null)
            return null;
        int visibleRows = current.rows();
        if (visibleRows == 0)
            return null;
        return new ShardWordList(current, visibleRows, queryContext);
    }

    private final class ShardWordList implements Words
    {
        private final MemoryText.SortedWords words;
        private final int visibleRows;
        @Nullable
        private final QueryContext queryContext;
        @Nullable
        private BytesRef currentTerm;
        private int steps;

        private ShardWordList(MemoryText current, int visibleRows, @Nullable QueryContext queryContext)
        {
            this.words = current.words(0, ByteArrayUtil.EMPTY_BYTE_ARRAY, visibleRows);
            this.visibleRows = visibleRows;
            this.queryContext = queryContext;
        }

        @Override
        public boolean seek(ByteBuffer from)
        {
            words.seek(from);
            return next();
        }

        @Override
        public boolean next()
        {
            if (queryContext != null)
                queryContext.checkpointPeriodically(++steps);
            currentTerm = words.next();
            return currentTerm != null;
        }

        @Override
        public ByteBuffer word()
        {
            return ByteBuffer.wrap(currentTerm.bytes, currentTerm.offset, currentTerm.length);
        }

        @Override
        public long documents()
        {
            return Math.min(words.rows().expectedRows(), visibleRows);
        }

        @Override
        public long documentsCounted()
        {
            if (supersededPages == null)
                return documents();
            MemoryText.Rows rows = words.rows();
            long count = 0L;
            for (int memRow = rows.next(); memRow != RowIterator.END; memRow = rows.next())
            {
                if (isLive(memRow, visibleRows))
                    count++;
            }
            return count;
        }
    }

    int visibleRows()
    {
        MemoryText current = text;
        return current == null ? 0 : current.rows();
    }

    void forEachTermMatch(int visibleRows,
                          QueryContext queryContext,
                          byte[] termBytes,
                          @Nullable AbstractBounds<PartitionPosition> keyRange,
                          @Nullable List<PrimaryKey> sortedAllowedKeys,
                          CompactTextMemtableIndex.TermMatchConsumer consumer)
    {
        MemoryText current = text;
        if (current == null || visibleRows <= 0)
            return;
        MemoryText.Rows rows = current.rowsOf(0, termBytes, visibleRows);
        if (rows == null)
            return;
        boolean unbounded = keyRange == null || (keyRange.left.isMinimum() && keyRange.right.isMinimum());
        int iterCount = 0;
        for (int row = rows.next(); row != RowIterator.END; row = rows.next())
        {
            queryContext.checkpointPeriodically(iterCount++);
            if (!isLive(row, visibleRows))
                continue;
            PrimaryKey pk = primaryKeyOrNull(row);
            if (pk == null)
                continue;
            if (!unbounded && !keyRange.contains(pk.partitionKey()))
                continue;
            if (sortedAllowedKeys != null && Collections.binarySearch(sortedAllowedKeys, pk) < 0)
                continue;
            consumer.accept(pk, rows.frequency(), docLength(row));
        }
    }

    /**
     * Calls the consumer for each row with at least {@code minimumShouldMatch} of the terms.
     */
    void forEachRowMatch(int visibleRows,
                         QueryContext queryContext,
                         byte[][] queryTermBytes,
                         int minimumShouldMatch,
                         @Nullable AbstractBounds<PartitionPosition> keyRange,
                         @Nullable List<PrimaryKey> sortedAllowedKeys,
                         boolean hasExactKeys,
                         CompactTextMemtableIndex.RowMatchConsumer consumer)
    {
        MemoryText current = text;
        if (current == null || visibleRows <= 0 || minimumShouldMatch <= 0)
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
        int[] allowedRows = sortedAllowedKeys == null || !hasExactKeys ? null : rowsOf(sortedAllowedKeys, visibleRows);
        int nextAllowed = 0;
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

            if (allowedRows != null)
            {
                while (nextAllowed < allowedRows.length && allowedRows[nextAllowed] < pivot)
                    nextAllowed++;
                if (nextAllowed == allowedRows.length)
                    break;
                pivot = allowedRows[nextAllowed];
            }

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
                    && (sortedAllowedKeys == null || allowedRows != null || Collections.binarySearch(sortedAllowedKeys, pk) >= 0))
                {
                    int[] tfs = new int[termCount];
                    for (int k = 0; k < matchEnd; k++)
                    {
                        int idx = order[k];
                        tfs[activeOrigIdx[idx]] = activeLists[idx].frequency();
                    }
                    consumer.accept(pk, tfs, docLength(pivot));
                }
            }

            for (int k = 0; k < matchEnd; k++)
            {
                int idx = order[k];
                currentRows[idx] = activeLists[idx].next();
            }
        }
    }

    /**
     * @return the rows of those of the keys that are in this shard, in ascending order, or null if one of them was written
     * again after the visible rows
     */
    @Nullable
    private int[] rowsOf(List<PrimaryKey> keys, int visibleRows)
    {
        int[] rows = new int[keys.size()];
        int count = 0;
        for (int i = 0; i < keys.size(); i++)
        {
            PrimaryKey key = keys.get(i);
            if (!keyBounds.contains(key.partitionKey()))
                continue;
            int row = findRow(key);
            if (row >= visibleRows)
                return null;
            if (row >= 0)
                rows[count++] = row;
        }
        rows = Arrays.copyOf(rows, count);
        Arrays.sort(rows);
        return rows;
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

    private static WordCollector takeCollector()
    {
        WordCollector collector = COLLECTOR.get();
        if (collector == null)
            return new WordCollector();
        COLLECTOR.set(null);
        return collector;
    }

    private static void returnCollector(WordCollector collector)
    {
        collector.clear();
        if (collector.isSmall())
            COLLECTOR.set(collector);
    }
}
