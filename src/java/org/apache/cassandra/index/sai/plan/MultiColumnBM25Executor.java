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

package org.apache.cassandra.index.sai.plan;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.SaiSharedRows;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10MultiColumnBm25Scorer;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.json.SharedRows;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes multi-column weighted BM25 queries across participating SAI indexes.
 * <p>
 * Format JA SSTables without TTLs are scored directly via {@link V10MultiColumnBm25Scorer}, sharing
 * {@link SaiSharedRows} ({@link SharedRows} and {@link org.apache.cassandra.index.sai.json.SharedInMemory})
 * with the JSON index to exclude rows present in multiple SSTables or live memtables before they
 * enter the top-K heap. Memtable-only rows are scored directly from their memtable indexes, while
 * divided rows and TTL-bearing SSTables are read in descending upper-bound score order and stop as
 * soon as the ceiling drops below the best ready live score.
 */
public final class MultiColumnBM25Executor
{
    private static final int MIN_RECONCILED_BATCH = 64;
    private static final int MAX_RECONCILED_BATCH = 4096;
    private static final int PARTITION_READ_BATCH = 256;
    private static final int DIVIDED_READ_BATCH = 32;

    private MultiColumnBM25Executor()
    {
    }

    static CloseableIterator<PrimaryKeyWithSortKey> execute(QueryController controller,
                                                            ColumnFamilyStore cfs,
                                                            ReadCommand command,
                                                            Orderer orderer,
                                                            AbstractBounds<PartitionPosition> mergeRange,
                                                            QueryContext queryContext,
                                                            @Nullable ReadExecutionController executionController,
                                                            int softLimit,
                                                            @Nullable List<PrimaryKey> candidates)
    {
        MultiColumnBM25Query query = orderer.getMultiColumnBM25Query();
        int wordCount = query.wordCount();
        int minimumShouldMatch = query.minimumShouldMatch();
        if (wordCount == 0 || minimumShouldMatch > wordCount)
            return CloseableIterator.emptyIterator();

        int fieldCount = query.fieldCount();
        QueryView[] views = new QueryView[fieldCount];
        for (int f = 0; f < fieldCount; f++)
            views[f] = controller.getOrderingQueryView(query.context(f));

        // Aggregate per-field document counts, total token counts, and per-field term document frequencies.
        long[] docCounts = new long[fieldCount];
        long[] totalTermCounts = new long[fieldCount];
        @SuppressWarnings("unchecked")
        Map<ByteBuffer, Long>[] fieldTermDfs = new Map[fieldCount];

        for (int f = 0; f < fieldCount; f++)
        {
            IndexContext ctx = query.context(f);
            QueryView view = views[f];
            Map<ByteBuffer, Expression> exprCache = new HashMap<>();
            Map<ByteBuffer, Long> termDfs = new HashMap<>();
            for (int w = 0; w < wordCount; w++)
            {
                List<ByteBuffer> terms = query.word(w).terms(f);
                for (int t = 0; t < terms.size(); t++)
                {
                    ByteBuffer term = terms.get(t);
                    if (!exprCache.containsKey(term))
                    {
                        exprCache.put(term, new Expression(ctx).add(Operator.ANALYZER_MATCHES, term));
                        termDfs.put(term, Long.valueOf(0L));
                    }
                }
            }

            for (MemtableIndex index : view.memtableIndexes)
            {
                long rows = index.getRowCount();
                docCounts[f] += rows;
                totalTermCounts[f] += index.getApproximateTermCount();
                for (Map.Entry<ByteBuffer, Expression> entry : exprCache.entrySet())
                {
                    long est = Math.min(index.estimateMatchingRowsCount(entry.getValue()), rows);
                    termDfs.put(entry.getKey(), Long.valueOf(termDfs.get(entry.getKey()).longValue() + est));
                }
            }
            for (SSTableIndex index : view.sstableIndexes)
            {
                long rows = index.getRowCount();
                docCounts[f] += rows;
                totalTermCounts[f] += index.getApproximateTermCount();
                for (Map.Entry<ByteBuffer, Expression> entry : exprCache.entrySet())
                {
                    long est = Math.min(index.getMatchingRowsCount(entry.getValue(), mergeRange, queryContext), rows);
                    termDfs.put(entry.getKey(), Long.valueOf(termDfs.get(entry.getKey()).longValue() + est));
                }
            }
            fieldTermDfs[f] = termDfs;
        }

        long totalDocs = 0L;
        for (int f = 0; f < fieldCount; f++)
            totalDocs += docCounts[f];
        if (totalDocs == 0L)
            return CloseableIterator.emptyIterator();

        MultiColumnBM25Query.Prepared prepared = query.prepare(docCounts, totalTermCounts, fieldTermDfs);

        ColumnFamilyStore.ViewFragment consistentView = consistentViewFragment(views);
        if (consistentView != null && softLimit > 0 && softLimit != Integer.MAX_VALUE)
        {
            CloseableIterator<PrimaryKeyWithSortKey> fast = tryExecuteFastPath(controller,
                                                                               cfs,
                                                                               command,
                                                                               views,
                                                                               consistentView,
                                                                               query,
                                                                               prepared,
                                                                               orderer,
                                                                               mergeRange,
                                                                               queryContext,
                                                                               executionController,
                                                                               softLimit,
                                                                               candidates);
            if (fast != null)
                return fast;
        }

        return executeReconciledLive(controller,
                                     cfs,
                                     command,
                                     consistentView,
                                     query,
                                     prepared,
                                     mergeRange,
                                     queryContext,
                                     executionController,
                                     softLimit,
                                     candidates);
    }

    /**
     * Verifies that all participating column views captured the exact same set of live SSTables and
     * memtables by identity, and that every referenced SSTable index belongs to that live set.
     * Returns {@code null} if a concurrent flush or compaction caused view skew between columns.
     */
    @Nullable
    private static ColumnFamilyStore.ViewFragment consistentViewFragment(QueryView[] views)
    {
        ColumnFamilyStore.ViewFragment base = views[0].viewFragment;
        Set<SSTableReader> baseSstables = Collections.newSetFromMap(new IdentityHashMap<>());
        baseSstables.addAll(base.sstables);
        Set<Memtable> baseMemtables = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Memtable m : base.memtables)
            baseMemtables.add(m);

        for (int f = 1; f < views.length; f++)
        {
            ColumnFamilyStore.ViewFragment other = views[f].viewFragment;
            if (other.sstables.size() != baseSstables.size())
                return null;
            for (SSTableReader reader : other.sstables)
            {
                if (!baseSstables.contains(reader))
                    return null;
            }
            int memCount = 0;
            for (Memtable m : other.memtables)
            {
                if (!baseMemtables.contains(m))
                    return null;
                memCount++;
            }
            if (memCount != baseMemtables.size())
                return null;
        }

        for (int f = 0; f < views.length; f++)
        {
            for (SSTableIndex index : views[f].sstableIndexes)
            {
                if (!baseSstables.contains(index.getSSTable()))
                    return null;
            }
        }
        return base;
    }

    /**
     * Attempts to execute via direct Format JA SSTable scoring ({@link V10MultiColumnBm25Scorer}),
     * direct memtable index scoring, and upper-bound ordered reconciliation for divided rows and
     * TTL-bearing SSTables. Returns {@code null} if this view must fall back to full live reconciliation.
     */
    @Nullable
    private static CloseableIterator<PrimaryKeyWithSortKey> tryExecuteFastPath(QueryController controller,
                                                                               ColumnFamilyStore cfs,
                                                                               ReadCommand command,
                                                                               QueryView[] views,
                                                                               ColumnFamilyStore.ViewFragment consistentView,
                                                                               MultiColumnBM25Query query,
                                                                               MultiColumnBM25Query.Prepared prepared,
                                                                               Orderer orderer,
                                                                               AbstractBounds<PartitionPosition> mergeRange,
                                                                               QueryContext queryContext,
                                                                               @Nullable ReadExecutionController executionController,
                                                                               int softLimit,
                                                                               @Nullable List<PrimaryKey> candidates)
    {
        int fieldCount = query.fieldCount();
        @SuppressWarnings("unchecked")
        Map<SSTableReader, SSTableIndex>[] indexBySstable = new Map[fieldCount];
        for (int f = 0; f < fieldCount; f++)
        {
            Map<SSTableReader, SSTableIndex> map = new IdentityHashMap<>();
            for (SSTableIndex index : views[f].sstableIndexes)
                map.put(index.getSSTable(), index);
            indexBySstable[f] = map;
        }

        // Partition SSTables individually so clean non-TTL JA SSTables run V10MultiColumnBm25Scorer directly
        // while TTL-bearing or non-JA SSTables reconcile only their own matching rows in upper-bound score order.
        List<SSTableReader> allSstables = new ArrayList<>(consistentView.sstables);
        List<SSTableReader> jaFastSstables = new ArrayList<>(allSstables.size());
        List<SSTableReader> fallbackSstables = new ArrayList<>();
        for (int i = 0; i < allSstables.size(); i++)
        {
            SSTableReader reader = allSstables.get(i);
            if (isCleanJaFastSstable(reader, indexBySstable))
                jaFastSstables.add(reader);
            else
                fallbackSstables.add(reader);
        }

        // Group dirty memtables and their per-column MemtableIndex instances.
        List<Memtable> dirtyMemtables = new ArrayList<>();
        Map<Memtable, MemtableIndex[]> memtableIndexesByField = new IdentityHashMap<>();
        Map<Memtable, List<MemtableIndex>> memtableIndexesList = new IdentityHashMap<>();
        for (Memtable memtable : consistentView.memtables)
        {
            if (memtable.isClean())
                continue;
            dirtyMemtables.add(memtable);
            memtableIndexesByField.put(memtable, new MemtableIndex[fieldCount]);
            memtableIndexesList.put(memtable, new ArrayList<>(fieldCount));
        }
        for (int f = 0; f < fieldCount; f++)
        {
            for (MemtableIndex idx : views[f].memtableIndexes)
            {
                Memtable m = idx.getMemtable();
                MemtableIndex[] arr = memtableIndexesByField.get(m);
                if (arr != null)
                {
                    arr[f] = idx;
                    memtableIndexesList.get(m).add(idx);
                }
                else if (idx.getRowCount() > 0)
                {
                    // Clean memtable with indexed rows should not happen; fall back conservatively.
                    return null;
                }
            }
        }

        // Check whether every dirty memtable can be scored directly via CompactTextMemtableIndex.
        boolean allMemtablesCompact = true;
        for (int m = 0; m < dirtyMemtables.size(); m++)
        {
            MemtableIndex[] arr = memtableIndexesByField.get(dirtyMemtables.get(m));
            if (!allCompactCompatible(arr))
            {
                allMemtablesCompact = false;
                break;
            }
        }

        // Require at least one fast-path source (JA SSTable or compact memtable) and compact memtables
        // when SSTables are present so SharedInMemory tracks memtable-SSTable overlap incrementally.
        if (jaFastSstables.isEmpty() && (dirtyMemtables.isEmpty() || !allMemtablesCompact))
            return null;
        if (!allSstables.isEmpty() && !dirtyMemtables.isEmpty() && !allMemtablesCompact)
            return null;

        boolean needSharedRows = allSstables.size() >= 2 || (!allSstables.isEmpty() && !dirtyMemtables.isEmpty());
        SaiSharedRows.QuerySnapshot sharedSnapshot = null;
        if (needSharedRows)
        {
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            SaiSharedRows sharedRows = group == null ? null : group.getOrCreateSharedRows();
            if (sharedRows == null || !sharedRows.isUsable())
                return null;
            try
            {
                sharedSnapshot = sharedRows.acquireSnapshot(allSstables, memtableIndexesList, queryContext);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            if (sharedSnapshot == null)
                return null;
        }

        List<CloseableIterator<PrimaryKeyWithSortKey>> cleanIterators = new ArrayList<>();
        boolean handedOff = false;
        try
        {
            List<PrimaryKey> sortedCandidates = candidates == null ? null : sortCopy(candidates);
            Set<PrimaryKey> candidateSet = sortedCandidates == null ? null : new HashSet<>(sortedCandidates);

            int maxDividedCandidates = Math.max(1024, controller.maxFilterThenSortKeys());
            Map<PrimaryKey, float[]> dividedUpperBounds = new HashMap<>();

            // 1. Score clean Format JA SSTables directly via V10MultiColumnBm25Scorer, skipping excluded
            //    rows before heap.offer and skipping live memtable deletions/tombstones on top-K hits.
            for (int i = 0; i < jaFastSstables.size(); i++)
            {
                SSTableReader sstable = jaFastSstables.get(i);
                SSTableIndex[] fieldIndexes = new SSTableIndex[fieldCount];
                for (int f = 0; f < fieldCount; f++)
                    fieldIndexes[f] = indexBySstable[f].get(sstable);

                boolean hasSharedExclusions = sharedSnapshot != null && sharedSnapshot.hasExclusions(sstable);
                scoreV10Sstable(controller,
                                cfs,
                                command,
                                consistentView,
                                sstable,
                                fieldIndexes,
                                sharedSnapshot,
                                hasSharedExclusions,
                                dirtyMemtables,
                                query,
                                prepared,
                                mergeRange,
                                queryContext,
                                executionController,
                                softLimit,
                                sortedCandidates,
                                cleanIterators);

                if (hasSharedExclusions)
                {
                    if (!collectSstableDividedUpperBounds(sstable,
                                                          fieldIndexes,
                                                          sharedSnapshot,
                                                          query,
                                                          prepared,
                                                          mergeRange,
                                                          queryContext,
                                                          candidateSet,
                                                          maxDividedCandidates,
                                                          dividedUpperBounds))
                    {
                        return null;
                    }
                }
            }

            // 2. Collect upper bounds for fallback (TTL-bearing or non-JA) SSTables per SSTable.
            for (int i = 0; i < fallbackSstables.size(); i++)
            {
                SSTableReader sstable = fallbackSstables.get(i);
                SSTableIndex[] fieldIndexes = new SSTableIndex[fieldCount];
                for (int f = 0; f < fieldCount; f++)
                    fieldIndexes[f] = indexBySstable[f].get(sstable);

                if (!collectFallbackSstableUpperBounds(sstable,
                                                       fieldIndexes,
                                                       query,
                                                       prepared,
                                                       mergeRange,
                                                       queryContext,
                                                       candidateSet,
                                                       maxDividedCandidates,
                                                       dividedUpperBounds))
                {
                    return null;
                }
            }

            // 3. Score dirty memtables directly from CompactTextMemtableIndex.
            Set<PrimaryKey> memtableSharedKeys = sharedSnapshot == null
                                                 ? Collections.emptySet()
                                                 : sharedSnapshot.memtableSharedKeys();
            if (!dirtyMemtables.isEmpty())
            {
                for (int m = 0; m < dirtyMemtables.size(); m++)
                {
                    Memtable memtable = dirtyMemtables.get(m);
                    MemtableIndex[] fieldIndexes = memtableIndexesByField.get(memtable);
                    if (!scoreCompactMemtable(controller,
                                              cfs,
                                              command,
                                              memtable,
                                              dirtyMemtables,
                                              fieldIndexes,
                                              sharedSnapshot,
                                              memtableSharedKeys,
                                              query,
                                              prepared,
                                              mergeRange,
                                              queryContext,
                                              softLimit,
                                              sortedCandidates,
                                              maxDividedCandidates,
                                              cleanIterators,
                                              dividedUpperBounds))
                    {
                        return null;
                    }
                }
            }

            // Build upper-bound max-heap for divided/TTL rows that can reach minimumShouldMatch.
            PriorityQueue<DividedCandidate> dividedHeap = buildDividedHeap(dividedUpperBounds, prepared);

            CloseableIterator<PrimaryKeyWithSortKey> cleanMerged;
            if (cleanIterators.isEmpty())
                cleanMerged = CloseableIterator.emptyIterator();
            else if (cleanIterators.size() == 1)
                cleanMerged = cleanIterators.get(0);
            else
                cleanMerged = MergeIterator.getNonReducingCloseable(cleanIterators, orderer.getComparator());

            if (dividedHeap.isEmpty())
            {
                CloseableIterator<PrimaryKeyWithSortKey> result = sharedSnapshot != null
                                                                  ? CloseableIterator.withOnClose(cleanMerged, sharedSnapshot)
                                                                  : cleanMerged;
                handedOff = true;
                return result;
            }

            CloseableIterator<PrimaryKeyWithSortKey> coordinated = new CoordinatedMultiColumnIterator(controller,
                                                                                                      cfs,
                                                                                                      command,
                                                                                                      consistentView,
                                                                                                      cleanMerged,
                                                                                                      dividedHeap,
                                                                                                      sharedSnapshot,
                                                                                                      query,
                                                                                                      prepared,
                                                                                                      orderer.getComparator(),
                                                                                                      queryContext,
                                                                                                      executionController);
            handedOff = true;
            return coordinated;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        finally
        {
            if (!handedOff)
            {
                FileUtils.closeQuietly(cleanIterators);
                FileUtils.closeQuietly(sharedSnapshot);
            }
        }
    }

    private static boolean isCleanJaFastSstable(SSTableReader reader, Map<SSTableReader, SSTableIndex>[] indexBySstable)
    {
        if (reader.openReason != SSTableReader.OpenReason.NORMAL
            || reader.getDataFileSliceDescriptor().exists()
            || reader.getMaxTTL() != Cell.NO_TTL)
            return false;

        boolean hasAnyIndex = false;
        for (int f = 0; f < indexBySstable.length; f++)
        {
            SSTableIndex index = indexBySstable[f].get(reader);
            if (index == null)
                continue;
            hasAnyIndex = true;
            if (!index.getVersion().onOrAfter(Version.JA) || index.hasTruncatedTerms())
                return false;
            List<Segment> segments = index.getSegments();
            for (int s = 0; s < segments.size(); s++)
            {
                Segment seg = segments.get(s);
                if (seg.metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                    || !(seg.indexSearcher() instanceof V10LiteralIndexSearcher)
                    || ((V10LiteralIndexSearcher) seg.indexSearcher()).hasTruncatedTerms())
                    return false;
            }
        }
        return hasAnyIndex;
    }

    private static boolean allCompactCompatible(MemtableIndex[] indexes)
    {
        CompactTextMemtableIndex reference = null;
        for (int f = 0; f < indexes.length; f++)
        {
            MemtableIndex idx = indexes[f];
            if (idx == null)
                continue;
            if (!(idx instanceof CompactTextMemtableIndex))
                return false;
            CompactTextMemtableIndex compact = (CompactTextMemtableIndex) idx;
            if (compact.hasFailedWrite())
                return false;
            if (reference == null)
            {
                reference = compact;
            }
            else
            {
                if (compact.partCount() != reference.partCount())
                    return false;
                for (int p = 0; p < reference.partCount(); p++)
                {
                    if (!compact.partKeyBounds(p).equals(reference.partKeyBounds(p)))
                        return false;
                }
            }
        }
        return true;
    }

    private static List<PrimaryKey> sortCopy(List<PrimaryKey> keys)
    {
        for (int i = 1; i < keys.size(); i++)
        {
            if (keys.get(i - 1).compareTo(keys.get(i)) > 0)
            {
                List<PrimaryKey> sorted = new ArrayList<>(keys);
                Collections.sort(sorted);
                return sorted;
            }
        }
        return keys;
    }

    private static void scoreV10Sstable(QueryController controller,
                                        ColumnFamilyStore cfs,
                                        ReadCommand command,
                                        ColumnFamilyStore.ViewFragment consistentView,
                                        SSTableReader sstable,
                                        SSTableIndex[] fieldIndexes,
                                        @Nullable SaiSharedRows.QuerySnapshot sharedSnapshot,
                                        boolean hasSharedExclusions,
                                        List<Memtable> dirtyMemtables,
                                        MultiColumnBM25Query query,
                                        MultiColumnBM25Query.Prepared prepared,
                                        AbstractBounds<PartitionPosition> mergeRange,
                                        QueryContext queryContext,
                                        @Nullable ReadExecutionController executionController,
                                        int softLimit,
                                        @Nullable List<PrimaryKey> candidates,
                                        List<CloseableIterator<PrimaryKeyWithSortKey>> out) throws IOException
    {
        int fieldCount = fieldIndexes.length;
        @SuppressWarnings("unchecked")
        List<Segment>[] fieldSegments = new List[fieldCount];
        PrimaryKeyMap.Factory pkmFactory = null;
        TreeSet<Long> boundaries = new TreeSet<>();

        for (int f = 0; f < fieldCount; f++)
        {
            SSTableIndex idx = fieldIndexes[f];
            if (idx == null)
            {
                fieldSegments[f] = Collections.emptyList();
                continue;
            }
            List<Segment> segs = idx.getSegments();
            List<Segment> matching = new ArrayList<>(segs.size());
            for (int i = 0; i < segs.size(); i++)
            {
                Segment seg = segs.get(i);
                if (!seg.intersects(mergeRange))
                    continue;
                matching.add(seg);
                if (pkmFactory == null)
                    pkmFactory = seg.sstableContext.primaryKeyMapFactory();
                boundaries.add(Long.valueOf(seg.metadata.minSSTableRowId));
                boundaries.add(Long.valueOf(seg.metadata.maxSSTableRowId + 1L));
            }
            fieldSegments[f] = matching;
        }

        if (pkmFactory == null || boundaries.size() < 2)
            return;

        long[] bounds = new long[boundaries.size()];
        int bi = 0;
        for (Long b : boundaries)
            bounds[bi++] = b.longValue();

        int wordCount = query.wordCount();
        int minimum = prepared.minimumShouldMatch();

        for (int r = 0; r < bounds.length - 1; r++)
        {
            long rangeStart = bounds[r];
            long rangeEnd = bounds[r + 1] - 1L;
            if (rangeEnd < rangeStart)
                continue;

            Segment[] activeSegs = new Segment[fieldCount];
            boolean anySegment = false;
            for (int f = 0; f < fieldCount; f++)
            {
                List<Segment> segs = fieldSegments[f];
                for (int s = 0; s < segs.size(); s++)
                {
                    Segment seg = segs.get(s);
                    if (seg.metadata.minSSTableRowId <= rangeStart && seg.metadata.maxSSTableRowId >= rangeEnd)
                    {
                        activeSegs[f] = seg;
                        anySegment = true;
                        break;
                    }
                }
            }
            if (!anySegment)
                continue;

            long rangeWidth = rangeEnd - rangeStart;
            if (rangeWidth > Integer.MAX_VALUE - 1)
                throw new IllegalStateException("Segment sub-range exceeds int row ID range: " + rangeWidth);
            int rangeMaxRelRow = (int) rangeWidth;

            List<PostingList> openedPostings = new ArrayList<>();
            V10MultiColumnBm25Scorer.FieldPosting[][] wordPostings = new V10MultiColumnBm25Scorer.FieldPosting[wordCount][];
            boolean[] fieldUsed = new boolean[fieldCount];
            DocLengthsReader[] docLengthsReaders = new DocLengthsReader[fieldCount];
            int[] fieldRowShifts = new int[fieldCount];
            PrimaryKeyMap pkm = null;
            V10MultiColumnBm25Scorer.RowExclusion exclusion = null;
            CloseableIterator<PrimaryKeyWithSortKey> scored = null;
            boolean handedOff = false;
            try
            {
                int wordsWithPostings = 0;
                for (int w = 0; w < wordCount; w++)
                {
                    MultiColumnBM25Query.Word word = query.word(w);
                    List<V10MultiColumnBm25Scorer.FieldPosting> opened = new ArrayList<>();
                    for (int f = 0; f < fieldCount; f++)
                    {
                        Segment seg = activeSegs[f];
                        if (seg == null)
                            continue;
                        List<ByteBuffer> terms = word.terms(f);
                        if (terms.isEmpty())
                            continue;
                        V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) seg.indexSearcher();
                        for (int t = 0; t < terms.size(); t++)
                        {
                            queryContext.checkpoint();
                            PostingList pl = searcher.openBM25TermPostings(terms.get(t), queryContext);
                            if (pl == null)
                                continue;
                            boolean empty;
                            try
                            {
                                empty = pl.isEmpty();
                            }
                            catch (Throwable ex)
                            {
                                FileUtils.closeQuietly(pl);
                                throw ex;
                            }
                            if (empty)
                            {
                                FileUtils.closeQuietly(pl);
                                continue;
                            }
                            openedPostings.add(pl);
                            opened.add(new V10MultiColumnBm25Scorer.FieldPosting(f, pl));
                            fieldUsed[f] = true;
                        }
                    }
                    if (!opened.isEmpty())
                    {
                        wordPostings[w] = opened.toArray(new V10MultiColumnBm25Scorer.FieldPosting[0]);
                        wordsWithPostings++;
                    }
                    if (wordsWithPostings + (wordCount - w - 1) < minimum)
                        break;
                }

                if (wordsWithPostings < minimum)
                    continue;

                pkm = pkmFactory.newPerSSTablePrimaryKeyMap();
                SparseFixedBitSet filter = null;
                int effectiveLimit = softLimit;
                if (candidates != null)
                {
                    filter = buildSubRangeFilter(candidates, pkm, rangeStart, rangeEnd, queryContext);
                    if (filter == null)
                        continue;
                    effectiveLimit = Math.min(softLimit, candidates.size());
                }

                for (int f = 0; f < fieldCount; f++)
                {
                    if (!fieldUsed[f])
                        continue;
                    Segment seg = activeSegs[f];
                    long shift = seg.metadata.segmentRowIdOffset - rangeStart;
                    if (shift < Integer.MIN_VALUE || shift > Integer.MAX_VALUE)
                        throw new IllegalStateException("Segment row shift exceeds int range: " + shift);
                    fieldRowShifts[f] = (int) shift;
                    docLengthsReaders[f] = ((V10LiteralIndexSearcher) seg.indexSearcher()).openDocLengthsReader();
                }

                if (hasSharedExclusions || !dirtyMemtables.isEmpty() || sstable.mayHaveTombstones())
                {
                    exclusion = new SstableRowExclusion(controller,
                                                        cfs,
                                                        command,
                                                        consistentView,
                                                        sstable,
                                                        hasSharedExclusions ? sharedSnapshot : null,
                                                        dirtyMemtables,
                                                        query,
                                                        prepared,
                                                        executionController);
                }

                scored = V10MultiColumnBm25Scorer.score(sstable.descriptor.id,
                                                        pkm,
                                                        query.contexts(),
                                                        rangeStart,
                                                        rangeMaxRelRow,
                                                        docLengthsReaders,
                                                        fieldRowShifts,
                                                        wordPostings,
                                                        prepared,
                                                        queryContext,
                                                        effectiveLimit,
                                                        filter,
                                                        exclusion,
                                                        null);
                handedOff = true;
                boolean hasAny;
                try
                {
                    hasAny = scored.hasNext();
                }
                catch (Throwable t)
                {
                    FileUtils.closeQuietly(scored);
                    throw t;
                }
                if (hasAny)
                    out.add(scored);
                else
                    FileUtils.closeQuietly(scored);
            }
            finally
            {
                if (!handedOff)
                {
                    for (int i = 0; i < openedPostings.size(); i++)
                        FileUtils.closeQuietly(openedPostings.get(i));
                    for (int f = 0; f < docLengthsReaders.length; f++)
                        FileUtils.closeQuietly(docLengthsReaders[f]);
                    FileUtils.closeQuietly(exclusion);
                    FileUtils.closeQuietly(pkm);
                }
            }
        }
    }

    /**
     * Intersects one Format JA SSTable's shared/excluded row IDs with query word postings via
     * leapfrog advance to record tight per-word upper-bound parts for divided candidates.
     * Returns {@code false} if the divided-candidate memory cap is exceeded.
     */
    private static boolean collectSstableDividedUpperBounds(SSTableReader sstable,
                                                            SSTableIndex[] fieldIndexes,
                                                            SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                            MultiColumnBM25Query query,
                                                            MultiColumnBM25Query.Prepared prepared,
                                                            AbstractBounds<PartitionPosition> mergeRange,
                                                            QueryContext queryContext,
                                                            @Nullable Set<PrimaryKey> candidateSet,
                                                            int maxDividedCandidates,
                                                            Map<PrimaryKey, float[]> dividedUpperBounds) throws IOException
    {
        int fieldCount = fieldIndexes.length;
        int wordCount = query.wordCount();

        for (int f = 0; f < fieldCount; f++)
        {
            SSTableIndex idx = fieldIndexes[f];
            if (idx == null)
                continue;
            List<Segment> segs = idx.getSegments();
            float[] lfTable = prepared.lengthFactors(f);
            for (int s = 0; s < segs.size(); s++)
            {
                Segment seg = segs.get(s);
                if (!seg.intersects(mergeRange))
                    continue;
                long minRow = seg.metadata.minSSTableRowId;
                long maxRow = seg.metadata.maxSSTableRowId;
                long segOffset = seg.metadata.segmentRowIdOffset;
                if (maxRow >= Integer.MAX_VALUE)
                    return false;

                // Quick probe to skip segments containing zero excluded rows.
                try (SharedRows.RowList probe = sharedSnapshot.openExclusions(sstable))
                {
                    if (probe == null)
                        return true;
                    int firstEx = probe.firstFrom((int) minRow);
                    if (firstEx == DocIdSetIterator.NO_MORE_DOCS || firstEx > maxRow)
                        continue;
                }

                V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) seg.indexSearcher();
                try (PrimaryKeyMap pkm = seg.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                     DocLengthsReader docLengths = searcher.openDocLengthsReader())
                {
                    for (int w = 0; w < wordCount; w++)
                    {
                        List<ByteBuffer> terms = query.word(w).terms(f);
                        if (terms.isEmpty())
                            continue;
                        float weight = prepared.wordWeight(w, f);
                        for (int t = 0; t < terms.size(); t++)
                        {
                            queryContext.checkpoint();
                            try (PostingList pl = searcher.openBM25TermPostings(terms.get(t), queryContext);
                                 SharedRows.RowList ex = sharedSnapshot.openExclusions(sstable))
                            {
                                if (pl == null || ex == null)
                                    continue;
                                int exRow = ex.firstFrom((int) minRow);
                                int localHit = PostingList.END_OF_STREAM;
                                boolean havePl = false;
                                int steps = 0;
                                while (exRow != DocIdSetIterator.NO_MORE_DOCS && exRow <= maxRow)
                                {
                                    queryContext.checkpointPeriodically(++steps);
                                    if (!havePl || localHit + segOffset < exRow)
                                    {
                                        localHit = pl.advance((int) (exRow - segOffset));
                                        if (localHit == PostingList.END_OF_STREAM)
                                            break;
                                        havePl = true;
                                    }
                                    long absHit = localHit + segOffset;
                                    if (absHit > maxRow)
                                        break;
                                    if (absHit == exRow)
                                    {
                                        PrimaryKey pk = pkm.primaryKeyFromRowId(absHit);
                                        if (mergeRange.contains(pk.partitionKey())
                                            && (candidateSet == null || candidateSet.contains(pk)))
                                        {
                                            int tf = pl.frequency();
                                            int docLen = docLengths.get(localHit);
                                            byte norm = V10Bm25Impacts.encodeNorm(docLen);
                                            float part = RankedText.part(weight, tf, lfTable[norm & 0xFF]);
                                            if (!recordDividedPart(dividedUpperBounds, pk, w, part, wordCount, maxDividedCandidates))
                                                return false;
                                        }
                                        havePl = false;
                                        if (exRow >= maxRow)
                                            break;
                                        exRow = ex.firstFrom(exRow + 1);
                                    }
                                    else
                                    {
                                        // pl is already positioned at absHit (> exRow), so advance ex to absHit.
                                        exRow = ex.firstFrom((int) absHit);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        return true;
    }

    /**
     * Collects upper-bound candidates from a single TTL-bearing or non-JA SSTable so all clean
     * non-TTL Format JA SSTables still run on {@link V10MultiColumnBm25Scorer}.
     */
    private static boolean collectFallbackSstableUpperBounds(SSTableReader sstable,
                                                             SSTableIndex[] fieldIndexes,
                                                             MultiColumnBM25Query query,
                                                             MultiColumnBM25Query.Prepared prepared,
                                                             AbstractBounds<PartitionPosition> mergeRange,
                                                             QueryContext queryContext,
                                                             @Nullable Set<PrimaryKey> candidateSet,
                                                             int maxDividedCandidates,
                                                             Map<PrimaryKey, float[]> dividedUpperBounds) throws IOException
    {
        int fieldCount = fieldIndexes.length;
        int wordCount = query.wordCount();

        for (int f = 0; f < fieldCount; f++)
        {
            SSTableIndex idx = fieldIndexes[f];
            if (idx == null)
                continue;
            float[] lfTable = prepared.lengthFactors(f);
            List<Segment> segs = idx.getSegments();
            boolean allV10 = idx.getVersion().onOrAfter(Version.JA) && !idx.hasTruncatedTerms();
            if (allV10)
            {
                for (int s = 0; s < segs.size(); s++)
                {
                    Segment seg = segs.get(s);
                    if (seg.intersects(mergeRange)
                        && (seg.metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                            || !(seg.indexSearcher() instanceof V10LiteralIndexSearcher)
                            || ((V10LiteralIndexSearcher) seg.indexSearcher()).hasTruncatedTerms()))
                    {
                        allV10 = false;
                        break;
                    }
                }
            }
            if (allV10)
            {
                for (int s = 0; s < segs.size(); s++)
                {
                    Segment seg = segs.get(s);
                    if (!seg.intersects(mergeRange))
                        continue;
                    long segOffset = seg.metadata.segmentRowIdOffset;
                    V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) seg.indexSearcher();
                    try (PrimaryKeyMap pkm = seg.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                         DocLengthsReader docLengths = searcher.openDocLengthsReader())
                    {
                        for (int w = 0; w < wordCount; w++)
                        {
                            List<ByteBuffer> terms = query.word(w).terms(f);
                            if (terms.isEmpty())
                                continue;
                            float weight = prepared.wordWeight(w, f);
                            for (int t = 0; t < terms.size(); t++)
                            {
                                queryContext.checkpoint();
                                try (PostingList pl = searcher.openBM25TermPostings(terms.get(t), queryContext))
                                {
                                    if (pl == null)
                                        continue;
                                    int steps = 0;
                                    for (long localHit = pl.nextPosting(); localHit != PostingList.END_OF_STREAM; localHit = pl.nextPosting())
                                    {
                                        queryContext.checkpointPeriodically(++steps);
                                        PrimaryKey pk = pkm.primaryKeyFromRowId(localHit + segOffset);
                                        if (!mergeRange.contains(pk.partitionKey()))
                                            continue;
                                        if (candidateSet != null && !candidateSet.contains(pk))
                                            continue;
                                        int tf = pl.frequency();
                                        int docLen = docLengths.get((int) localHit);
                                        byte norm = V10Bm25Impacts.encodeNorm(docLen);
                                        float part = RankedText.part(weight, tf, lfTable[norm & 0xFF]);
                                        if (!recordDividedPart(dividedUpperBounds, pk, w, part, wordCount, maxDividedCandidates))
                                            return false;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            else
            {
                IndexContext ctx = query.context(f);
                for (int w = 0; w < wordCount; w++)
                {
                    List<ByteBuffer> terms = query.word(w).terms(f);
                    if (terms.isEmpty())
                        continue;
                    // Sound upper bound when per-doc TF/length is not read from postings.
                    float maxPart = RankedText.part(prepared.wordWeight(w, f), Integer.MAX_VALUE / 2, lfTable[1]);
                    for (int t = 0; t < terms.size(); t++)
                    {
                        Expression expr = new Expression(ctx).add(Operator.ANALYZER_MATCHES, terms.get(t));
                        try (KeyRangeIterator it = idx.search(expr, mergeRange, queryContext, false))
                        {
                            int steps = 0;
                            while (it.hasNext())
                            {
                                queryContext.checkpointPeriodically(++steps);
                                PrimaryKey pk = it.next();
                                if (!mergeRange.contains(pk.partitionKey()))
                                    continue;
                                if (candidateSet != null && !candidateSet.contains(pk))
                                    continue;
                                if (!recordDividedPart(dividedUpperBounds, pk, w, maxPart, wordCount, maxDividedCandidates))
                                    return false;
                            }
                        }
                    }
                }
            }
        }
        return true;
    }

    private static boolean recordDividedPart(Map<PrimaryKey, float[]> dividedUpperBounds,
                                             PrimaryKey pk,
                                             int wordIndex,
                                             float part,
                                             int wordCount,
                                             int maxDividedCandidates)
    {
        float[] parts = dividedUpperBounds.get(pk);
        if (parts == null)
        {
            if (dividedUpperBounds.size() >= maxDividedCandidates)
                return false;
            parts = new float[wordCount];
            Arrays.fill(parts, Float.NaN);
            dividedUpperBounds.put(pk, parts);
        }
        if (Float.isNaN(parts[wordIndex]) || part > parts[wordIndex])
            parts[wordIndex] = part;
        return true;
    }

    /**
     * Scores one dirty memtable directly from its {@link CompactTextMemtableIndex} shards. Rows
     * shared with SSTables or other memtables are excluded from clean memtable emission and instead
     * contribute their upper-bound word parts to {@code dividedUpperBounds}.
     */
    private static boolean scoreCompactMemtable(QueryController controller,
                                                ColumnFamilyStore cfs,
                                                ReadCommand command,
                                                Memtable memtable,
                                                List<Memtable> allDirtyMemtables,
                                                MemtableIndex[] fieldIndexes,
                                                @Nullable SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                Set<PrimaryKey> memtableSharedKeys,
                                                MultiColumnBM25Query query,
                                                MultiColumnBM25Query.Prepared prepared,
                                                AbstractBounds<PartitionPosition> mergeRange,
                                                QueryContext queryContext,
                                                int softLimit,
                                                @Nullable List<PrimaryKey> sortedAllowedKeys,
                                                int maxDividedCandidates,
                                                List<CloseableIterator<PrimaryKeyWithSortKey>> cleanOut,
                                                Map<PrimaryKey, float[]> dividedUpperBounds)
    {
        int fieldCount = fieldIndexes.length;
        CompactTextMemtableIndex[] compact = new CompactTextMemtableIndex[fieldCount];
        CompactTextMemtableIndex firstCompact = null;
        int[][] visibleRowsByField = new int[fieldCount][];
        for (int f = 0; f < fieldCount; f++)
        {
            if (fieldIndexes[f] != null)
            {
                compact[f] = (CompactTextMemtableIndex) fieldIndexes[f];
                if (firstCompact == null)
                    firstCompact = compact[f];
                int[] snap = sharedSnapshot == null ? null : sharedSnapshot.visibleRows(compact[f]);
                if (snap == null)
                {
                    int parts = compact[f].partCount();
                    snap = new int[parts];
                    for (int p = 0; p < parts; p++)
                        snap[p] = compact[f].partVisibleRows(p);
                }
                visibleRowsByField[f] = snap;
            }
        }
        if (firstCompact == null)
            return true;

        int[] partBounds = firstCompact.partRange(mergeRange);
        int startPart = partBounds[0];
        int endPart = partBounds[1];
        int wordCount = query.wordCount();
        byte[][][][] allTermBytes = new byte[wordCount][fieldCount][][];
        for (int w = 0; w < wordCount; w++)
        {
            for (int f = 0; f < fieldCount; f++)
            {
                List<ByteBuffer> terms = query.word(w).terms(f);
                byte[][] arr = new byte[terms.size()][];
                for (int t = 0; t < terms.size(); t++)
                    arr[t] = ByteBufferUtil.getArray(terms.get(t));
                allTermBytes[w][f] = arr;
            }
        }

        // Capture a single frozen exclusion set for keys shared with SSTables or other dirty memtables
        // so the divided pass and clean pass partition the exact same key set.
        boolean multiMemtable = allDirtyMemtables.size() > 1;
        Set<PrimaryKey> excludedForClean = memtableSharedKeys;
        Set<PrimaryKey> multiMemtableExcluded = null;
        if (!memtableSharedKeys.isEmpty() || multiMemtable)
        {
            boolean[] overflow = new boolean[]{ false };
            Set<PrimaryKey> localMulti = multiMemtable ? new HashSet<>() : null;
            for (int p = startPart; p <= endPart && !overflow[0]; p++)
            {
                for (int w = 0; w < wordCount && !overflow[0]; w++)
                {
                    final int wordIdx = w;
                    for (int f = 0; f < fieldCount && !overflow[0]; f++)
                    {
                        CompactTextMemtableIndex idx = compact[f];
                        if (idx == null)
                            continue;
                        int vis = visibleRowsByField[f][p];
                        if (vis <= 0)
                            continue;
                        byte[][] terms = allTermBytes[w][f];
                        if (terms.length == 0)
                            continue;
                        float weight = prepared.wordWeight(w, f);
                        float[] lfTable = prepared.lengthFactors(f);
                        for (int t = 0; t < terms.length && !overflow[0]; t++)
                        {
                            idx.forEachPartTermMatch(p, vis, queryContext, terms[t], mergeRange, sortedAllowedKeys, (pk, tf, docLen) -> {
                                if (overflow[0])
                                    return;
                                boolean isShared = memtableSharedKeys.contains(pk);
                                if (!isShared && multiMemtable && existsInOtherMemtable(pk, memtable, allDirtyMemtables))
                                {
                                    isShared = true;
                                    localMulti.add(pk);
                                }
                                if (!isShared)
                                    return;
                                byte norm = V10Bm25Impacts.encodeNorm(docLen);
                                float part = RankedText.part(weight, tf, lfTable[norm & 0xFF]);
                                if (!recordDividedPart(dividedUpperBounds, pk, wordIdx, part, wordCount, maxDividedCandidates))
                                    overflow[0] = true;
                            });
                        }
                    }
                }
            }
            if (overflow[0])
                return false;
            if (localMulti != null && !localMulti.isEmpty())
            {
                if (memtableSharedKeys.isEmpty())
                {
                    excludedForClean = localMulti;
                }
                else
                {
                    multiMemtableExcluded = new HashSet<>(memtableSharedKeys.size() + localMulti.size());
                    multiMemtableExcluded.addAll(memtableSharedKeys);
                    multiMemtableExcluded.addAll(localMulti);
                    excludedForClean = multiMemtableExcluded;
                }
            }
        }

        CompactMemtableIterator iter = new CompactMemtableIterator(controller,
                                                                   cfs,
                                                                   command,
                                                                   memtable,
                                                                   compact,
                                                                   visibleRowsByField,
                                                                   allTermBytes,
                                                                   startPart,
                                                                   endPart,
                                                                   excludedForClean,
                                                                   query,
                                                                   prepared,
                                                                   mergeRange,
                                                                   queryContext,
                                                                   softLimit,
                                                                   sortedAllowedKeys);
        iter.fillInitialBatch();
        if (iter.hasBufferedRows())
            cleanOut.add(iter);
        else
            FileUtils.closeQuietly(iter);
        return true;
    }

    private static boolean existsInOtherMemtable(PrimaryKey pk, Memtable self, List<Memtable> allDirtyMemtables)
    {
        DecoratedKey dk = pk.partitionKey();
        for (int i = 0; i < allDirtyMemtables.size(); i++)
        {
            Memtable other = allDirtyMemtables.get(i);
            if (other != self && other.getPartition(dk) != null)
                return true;
        }
        return false;
    }

    private static PriorityQueue<DividedCandidate> buildDividedHeap(Map<PrimaryKey, float[]> dividedUpperBounds,
                                                                    MultiColumnBM25Query.Prepared prepared)
    {
        PriorityQueue<DividedCandidate> heap = new PriorityQueue<>(Math.max(1, dividedUpperBounds.size()), DividedCandidate.BEST_FIRST);
        int minimum = prepared.minimumShouldMatch();
        for (Map.Entry<PrimaryKey, float[]> entry : dividedUpperBounds.entrySet())
        {
            float[] parts = entry.getValue();
            int matched = 0;
            double upperSum = 0.0;
            for (int w = 0; w < parts.length; w++)
            {
                if (!Float.isNaN(parts[w]))
                {
                    matched++;
                    upperSum += (double) parts[w] * prepared.wordMultiplicity(w);
                }
            }
            if (matched >= minimum)
                heap.offer(new DividedCandidate(entry.getKey(), (float) upperSum));
        }
        return heap;
    }

    @Nullable
    private static SparseFixedBitSet buildSubRangeFilter(List<PrimaryKey> candidates,
                                                         PrimaryKeyMap pkm,
                                                         long rangeStart,
                                                         long rangeEnd,
                                                         QueryContext queryContext)
    {
        SparseFixedBitSet bitSet = null;
        int width = (int) (rangeEnd - rangeStart) + 1;
        for (int i = 0; i < candidates.size(); i++)
        {
            queryContext.checkpointPeriodically(i);
            long rowId = pkm.exactRowIdOrInvertedCeiling(candidates.get(i));
            if (rowId < rangeStart || rowId > rangeEnd)
                continue;
            if (bitSet == null)
                bitSet = new SparseFixedBitSet(width);
            bitSet.set((int) (rowId - rangeStart));
        }
        return bitSet;
    }

    private static ColumnFilter bm25ColumnFilter(MultiColumnBM25Query query)
    {
        RegularAndStaticColumns.Builder colBuilder = RegularAndStaticColumns.builder();
        for (int f = 0; f < query.fieldCount(); f++)
            colBuilder.add(query.context(f).getDefinition());
        return ColumnFilter.selection(colBuilder.build());
    }

    private static float readAndScoreLiveRow(QueryController controller,
                                             ColumnFamilyStore cfs,
                                             @Nullable ColumnFamilyStore.ViewFragment consistentView,
                                             ColumnFilter bm25Columns,
                                             MultiColumnBM25Query.Prepared prepared,
                                             AbstractAnalyzer[] docAnalyzers,
                                             long nowInSec,
                                             boolean enforceStrictLiveness,
                                             @Nullable ReadExecutionController executionController,
                                             PrimaryKey pk)
    {
        SinglePartitionReadCommand readCmd = SinglePartitionReadCommand.create(cfs.metadata(),
                                                                               nowInSec,
                                                                               bm25Columns,
                                                                               RowFilter.REJECT_NONE,
                                                                               DataLimits.NONE,
                                                                               pk.partitionKey(),
                                                                               controller.clusteringIndexFilter(Collections.singletonList(pk)));
        ReadExecutionController execCtrl = executionController != null ? executionController : readCmd.executionController();
        boolean ownsController = executionController == null;
        try (UnfilteredRowIterator partition = consistentView != null
                                               ? readCmd.queryMemtableAndDisk(cfs, consistentView, null, execCtrl)
                                               : readCmd.queryMemtableAndDisk(cfs, execCtrl))
        {
            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (!unfiltered.isRow())
                    continue;
                Row row = (Row) unfiltered;
                if (!row.hasLiveData(nowInSec, enforceStrictLiveness))
                    continue;
                return prepared.scoreRow(pk.partitionKey(), row, nowInSec, docAnalyzers);
            }
            return Float.NaN;
        }
        finally
        {
            if (ownsController)
                execCtrl.close();
        }
    }

    /**
     * Per-SSTable {@link V10MultiColumnBm25Scorer.RowExclusion} backed by {@link SharedRows.RowList}
     * (cross-SSTable + memtable overlap) and an O(1) RAM check against live memtables for deletions
     * and cell tombstones.
     */
    private static final class SstableRowExclusion implements V10MultiColumnBm25Scorer.RowExclusion
    {
        private final QueryController controller;
        private final ColumnFamilyStore cfs;
        private final ColumnFamilyStore.ViewFragment consistentView;
        private final SSTableReader sstable;
        @Nullable
        private final SaiSharedRows.QuerySnapshot snapshot;
        private final List<Memtable> dirtyMemtables;
        private final MultiColumnBM25Query query;
        private final MultiColumnBM25Query.Prepared prepared;
        @Nullable
        private final ReadExecutionController executionController;
        private final long nowInSec;
        private final boolean enforceStrictLiveness;
        private final boolean hasClustering;
        private final long sstableMaxTimestamp;
        private final boolean sstableHasTombstones;

        @Nullable
        private SharedRows.RowList rowList;
        private int nextExcluded = -1;
        @Nullable
        private ColumnFilter bm25Columns;
        @Nullable
        private AbstractAnalyzer[] docAnalyzers;

        SstableRowExclusion(QueryController controller,
                            ColumnFamilyStore cfs,
                            ReadCommand command,
                            ColumnFamilyStore.ViewFragment consistentView,
                            SSTableReader sstable,
                            @Nullable SaiSharedRows.QuerySnapshot snapshot,
                            List<Memtable> dirtyMemtables,
                            MultiColumnBM25Query query,
                            MultiColumnBM25Query.Prepared prepared,
                            @Nullable ReadExecutionController executionController)
        {
            this.controller = controller;
            this.cfs = cfs;
            this.consistentView = consistentView;
            this.sstable = sstable;
            this.snapshot = snapshot;
            this.dirtyMemtables = dirtyMemtables;
            this.query = query;
            this.prepared = prepared;
            this.executionController = executionController;
            this.nowInSec = command.nowInSec();
            this.enforceStrictLiveness = cfs.metadata().enforceStrictLiveness();
            this.hasClustering = cfs.metadata().hasClustering();
            this.sstableMaxTimestamp = sstable.getMaxTimestamp();
            this.sstableHasTombstones = sstable.mayHaveTombstones();
            this.rowList = snapshot == null ? null : snapshot.openExclusions(sstable);
        }

        @Override
        public boolean isRowIdExcluded(long sstableRowId) throws IOException
        {
            if (rowList == null || sstableRowId > Integer.MAX_VALUE)
                return false;
            int target = (int) sstableRowId;
            if (nextExcluded == DocIdSetIterator.NO_MORE_DOCS)
                return false;
            if (nextExcluded < target)
                nextExcluded = rowList.firstFrom(target);
            return nextExcluded == target;
        }

        @Override
        public boolean hasPrimaryKeyCheck()
        {
            return sstableHasTombstones || !dirtyMemtables.isEmpty();
        }

        @Override
        public float adjustScoreForPrimaryKey(PrimaryKey pk, float sstableScore)
        {
            DecoratedKey dk = pk.partitionKey();
            Clustering<?> clustering = hasClustering ? pk.clustering() : Clustering.EMPTY;
            boolean touched = false;
            boolean singleMemtableFullDelete = false;
            int touchingMemtables = 0;

            for (int m = 0; m < dirtyMemtables.size(); m++)
            {
                Partition part = dirtyMemtables.get(m).getPartition(dk);
                if (part == null)
                    continue;
                DeletionTime partDel = part.partitionLevelDeletion();
                boolean hasPartDel = !partDel.isLive();
                Row memRow = part.getRow(clustering);
                if (memRow == null)
                {
                    if (!hasPartDel)
                        continue;
                    touched = true;
                    touchingMemtables++;
                    if (partDel.markedForDeleteAt() >= sstableMaxTimestamp)
                        singleMemtableFullDelete = true;
                    continue;
                }
                boolean rowDeleted = hasPartDel || !memRow.deletion().isLive();
                boolean touchesColumn = false;
                if (!rowDeleted)
                {
                    for (int f = 0; f < query.fieldCount(); f++)
                    {
                        if (memRow.getCell(query.context(f).getDefinition()) != null)
                        {
                            touchesColumn = true;
                            break;
                        }
                    }
                }
                if (rowDeleted || touchesColumn)
                {
                    touched = true;
                    touchingMemtables++;
                    long effectiveDelTs = Long.MIN_VALUE;
                    if (hasPartDel)
                        effectiveDelTs = partDel.markedForDeleteAt();
                    if (!memRow.deletion().isLive() && memRow.deletion().time().markedForDeleteAt() > effectiveDelTs)
                        effectiveDelTs = memRow.deletion().time().markedForDeleteAt();
                    if (rowDeleted && !memRow.hasLiveData(nowInSec, enforceStrictLiveness)
                        && effectiveDelTs >= sstableMaxTimestamp)
                    {
                        singleMemtableFullDelete = true;
                    }
                }
            }

            if (singleMemtableFullDelete && touchingMemtables == 1 && dirtyMemtables.size() == 1)
                return Float.NaN;
            if (!touched && !sstableHasTombstones)
                return sstableScore;

            if (bm25Columns == null)
            {
                bm25Columns = bm25ColumnFilter(query);
                docAnalyzers = prepared.createDocAnalyzers();
            }
            return readAndScoreLiveRow(controller,
                                       cfs,
                                       consistentView,
                                       bm25Columns,
                                       prepared,
                                       docAnalyzers,
                                       nowInSec,
                                       enforceStrictLiveness,
                                       executionController,
                                       pk);
        }

        @Override
        public void reset()
        {
            FileUtils.closeQuietly(rowList);
            rowList = snapshot == null ? null : snapshot.openExclusions(sstable);
            nextExcluded = -1;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(rowList);
            rowList = null;
        }
    }

    /**
     * Direct bounded-memory top-K scorer over {@link CompactTextMemtableIndex} shards for rows that
     * live exclusively in one memtable.
     */
    private static final class CompactMemtableIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private static final class PartAccum
        {
            final float[] bestParts;
            int matchedWords;

            PartAccum(int wordCount)
            {
                this.bestParts = new float[wordCount];
                Arrays.fill(this.bestParts, Float.NaN);
            }

            void addPart(int wordIndex, float part)
            {
                if (Float.isNaN(bestParts[wordIndex]))
                {
                    bestParts[wordIndex] = part;
                    matchedWords++;
                }
                else if (part > bestParts[wordIndex])
                {
                    bestParts[wordIndex] = part;
                }
            }

            float finish(MultiColumnBM25Query.Prepared prepared)
            {
                double total = 0.0;
                for (int w = 0; w < bestParts.length; w++)
                {
                    if (!Float.isNaN(bestParts[w]))
                        total += (double) bestParts[w] * prepared.wordMultiplicity(w);
                }
                return (float) total;
            }
        }

        private final QueryController controller;
        private final ColumnFamilyStore cfs;
        private final Memtable memtable;
        private final CompactTextMemtableIndex[] compact;
        private final int[][] visibleRowsByField;
        private final byte[][][][] allTermBytes;
        private final int startPart;
        private final int endPart;
        private final Set<PrimaryKey> excludedKeys;
        private final MultiColumnBM25Query query;
        private final MultiColumnBM25Query.Prepared prepared;
        private final AbstractBounds<PartitionPosition> mergeRange;
        private final QueryContext queryContext;
        @Nullable
        private final List<PrimaryKey> sortedAllowedKeys;
        private final long nowInSec;
        private final boolean enforceStrictLiveness;
        private final boolean hasClustering;
        private final List<IndexContext> contexts;
        private final IndexContext primaryContext;
        @Nullable
        private AbstractAnalyzer[] docAnalyzers;

        private int currentBatchK;
        private boolean hasCeiling;
        private float ceilingScore;
        private PrimaryKey ceilingKey;
        private boolean exhausted;
        private List<ScoredPrimaryKey> batch = Collections.emptyList();
        private int batchPos;

        CompactMemtableIterator(QueryController controller,
                                ColumnFamilyStore cfs,
                                ReadCommand command,
                                Memtable memtable,
                                CompactTextMemtableIndex[] compact,
                                int[][] visibleRowsByField,
                                byte[][][][] allTermBytes,
                                int startPart,
                                int endPart,
                                Set<PrimaryKey> excludedKeys,
                                MultiColumnBM25Query query,
                                MultiColumnBM25Query.Prepared prepared,
                                AbstractBounds<PartitionPosition> mergeRange,
                                QueryContext queryContext,
                                int softLimit,
                                @Nullable List<PrimaryKey> sortedAllowedKeys)
        {
            this.controller = controller;
            this.cfs = cfs;
            this.memtable = memtable;
            this.compact = compact;
            this.visibleRowsByField = visibleRowsByField;
            this.allTermBytes = allTermBytes;
            this.startPart = startPart;
            this.endPart = endPart;
            this.excludedKeys = excludedKeys;
            this.query = query;
            this.prepared = prepared;
            this.mergeRange = mergeRange;
            this.queryContext = queryContext;
            this.sortedAllowedKeys = sortedAllowedKeys;
            this.nowInSec = command.nowInSec();
            this.enforceStrictLiveness = cfs.metadata().enforceStrictLiveness();
            this.hasClustering = cfs.metadata().hasClustering();
            this.contexts = query.contexts();
            this.primaryContext = contexts.get(0);
            this.currentBatchK = Math.min(Math.max(softLimit, MIN_RECONCILED_BATCH), MAX_RECONCILED_BATCH);
        }

        void fillInitialBatch()
        {
            runBatch(currentBatchK);
        }

        boolean hasBufferedRows()
        {
            return batchPos < batch.size();
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            if (batchPos >= batch.size())
            {
                if (exhausted)
                    return endOfData();
                currentBatchK = (int) Math.min(Math.max((long) currentBatchK * 4L, MIN_RECONCILED_BATCH), MAX_RECONCILED_BATCH);
                runBatch(currentBatchK);
                if (batchPos >= batch.size())
                    return endOfData();
            }
            ScoredPrimaryKey entry = batch.get(batchPos++);
            ceilingScore = entry.score;
            ceilingKey = entry.primaryKey;
            hasCeiling = true;
            return new PrimaryKeyWithMultiColumnScore(primaryContext, contexts, entry.primaryKey, entry.score, prepared);
        }

        private void runBatch(int batchK)
        {
            PriorityQueue<ScoredPrimaryKey> heap = new PriorityQueue<>(Math.min(batchK, 1024), ScoredPrimaryKey.WORST_FIRST);
            boolean truncated = false;
            int wordCount = query.wordCount();
            int fieldCount = compact.length;
            int minimum = prepared.minimumShouldMatch();
            boolean isAnd = minimum == wordCount;
            int[] wordOrder = new int[wordCount];
            long[] wordEst = new long[wordCount];

            for (int p = startPart; p <= endPart; p++)
            {
                queryContext.checkpoint();
                for (int w = 0; w < wordCount; w++)
                {
                    long est = 0L;
                    for (int f = 0; f < fieldCount; f++)
                    {
                        if (compact[f] == null)
                            continue;
                        byte[][] terms = allTermBytes[w][f];
                        for (int t = 0; t < terms.length; t++)
                            est += compact[f].estimatePartTermCount(p, terms[t]);
                    }
                    wordOrder[w] = w;
                    wordEst[w] = est;
                }
                // Sort words by ascending estimated postings so rarer words seed AND maps first.
                for (int i = 1; i < wordCount; i++)
                {
                    int w = wordOrder[i];
                    long e = wordEst[w];
                    int j = i - 1;
                    while (j >= 0 && wordEst[wordOrder[j]] > e)
                    {
                        wordOrder[j + 1] = wordOrder[j];
                        j--;
                    }
                    wordOrder[j + 1] = w;
                }
                if (isAnd && wordEst[wordOrder[0]] == 0L)
                    continue;

                Map<PrimaryKey, PartAccum> partMap = new HashMap<>();
                for (int ord = 0; ord < wordCount; ord++)
                {
                    final int w = wordOrder[ord];
                    boolean createAllowed = !isAnd || ord == 0;
                    if (!createAllowed && partMap.isEmpty())
                        break;
                    for (int f = 0; f < fieldCount; f++)
                    {
                        CompactTextMemtableIndex idx = compact[f];
                        if (idx == null)
                            continue;
                        int vis = visibleRowsByField[f][p];
                        if (vis <= 0)
                            continue;
                        byte[][] terms = allTermBytes[w][f];
                        if (terms.length == 0)
                            continue;
                        float weight = prepared.wordWeight(w, f);
                        float[] lfTable = prepared.lengthFactors(f);
                        final boolean canCreate = createAllowed;
                        for (int t = 0; t < terms.length; t++)
                        {
                            idx.forEachPartTermMatch(p, vis, queryContext, terms[t], mergeRange, sortedAllowedKeys, (pk, tf, docLen) -> {
                                PartAccum acc = partMap.get(pk);
                                if (acc == null)
                                {
                                    if (!canCreate)
                                        return;
                                    if (excludedKeys.contains(pk))
                                        return;
                                    acc = new PartAccum(wordCount);
                                    partMap.put(pk, acc);
                                }
                                byte norm = V10Bm25Impacts.encodeNorm(docLen);
                                float part = RankedText.part(weight, tf, lfTable[norm & 0xFF]);
                                acc.addPart(w, part);
                            });
                        }
                    }
                }

                for (Map.Entry<PrimaryKey, PartAccum> e : partMap.entrySet())
                {
                    PartAccum acc = e.getValue();
                    if (acc.matchedWords < minimum)
                        continue;
                    PrimaryKey pk = e.getKey();
                    if (!controller.selects(pk))
                        continue;
                    float score = acc.finish(prepared);
                    if (heap.size() >= batchK && ScoredPrimaryKey.COMPARATOR.compare(new ScoredPrimaryKey(pk, score), heap.peek()) >= 0)
                    {
                        truncated = true;
                        continue;
                    }
                    // Verify liveness and recompute for deletions or expiring cells before ceiling check.
                    float liveScore = verifyMemtableRowScore(pk, score);
                    if (Float.isNaN(liveScore))
                        continue;
                    score = liveScore;
                    if (hasCeiling && isAlreadyEmitted(score, pk))
                        continue;
                    if (heap.size() >= batchK && ScoredPrimaryKey.COMPARATOR.compare(new ScoredPrimaryKey(pk, score), heap.peek()) >= 0)
                    {
                        truncated = true;
                        continue;
                    }
                    ScoredPrimaryKey entry = new ScoredPrimaryKey(pk, score);
                    if (heap.size() < batchK)
                    {
                        heap.offer(entry);
                    }
                    else
                    {
                        heap.poll();
                        heap.offer(entry);
                        truncated = true;
                    }
                }
            }

            List<ScoredPrimaryKey> drained = new ArrayList<>(heap);
            drained.sort(ScoredPrimaryKey.COMPARATOR);
            batch = drained;
            batchPos = 0;
            exhausted = !truncated;
        }

        private float verifyMemtableRowScore(PrimaryKey pk, float indexScore)
        {
            Partition part = memtable.getPartition(pk.partitionKey());
            if (part == null)
                return Float.NaN;
            Row row = part.getRow(hasClustering ? pk.clustering() : Clustering.EMPTY);
            if (row == null || !row.hasLiveData(nowInSec, enforceStrictLiveness))
                return Float.NaN;
            boolean needsRecompute = !part.partitionLevelDeletion().isLive() || !row.deletion().isLive();
            if (!needsRecompute)
            {
                for (int f = 0; f < contexts.size(); f++)
                {
                    Cell<?> cell = row.getCell(contexts.get(f).getDefinition());
                    if (cell != null && !cell.isLive(nowInSec))
                    {
                        needsRecompute = true;
                        break;
                    }
                }
            }
            if (needsRecompute)
            {
                if (docAnalyzers == null)
                    docAnalyzers = prepared.createDocAnalyzers();
                return prepared.scoreRow(pk.partitionKey(), row, nowInSec, docAnalyzers);
            }
            return indexScore;
        }

        private boolean isAlreadyEmitted(float score, PrimaryKey pk)
        {
            int cmp = Float.compare(score, ceilingScore);
            return cmp > 0 || (cmp == 0 && pk.compareTo(ceilingKey) <= 0);
        }
    }

    private static final class DividedCandidate
    {
        static final Comparator<DividedCandidate> BEST_FIRST = (a, b) -> {
            int cmp = Float.compare(b.upperBound, a.upperBound);
            return cmp != 0 ? cmp : a.primaryKey.compareTo(b.primaryKey);
        };

        final PrimaryKey primaryKey;
        final float upperBound;

        DividedCandidate(PrimaryKey primaryKey, float upperBound)
        {
            this.primaryKey = primaryKey;
            this.upperBound = upperBound;
        }
    }

    /**
     * Merges clean Format JA and memtable-only score streams with divided/TTL candidates evaluated
     * strictly in descending upper-bound score order. Stops reading divided rows as soon as the
     * highest remaining ceiling falls below the best ready live score.
     */
    private static final class CoordinatedMultiColumnIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final QueryController controller;
        private final ColumnFamilyStore cfs;
        private final ColumnFamilyStore.ViewFragment consistentView;
        private final CloseableIterator<PrimaryKeyWithSortKey> cleanIter;
        private final PriorityQueue<DividedCandidate> dividedHeap;
        @Nullable
        private final Closeable onClose;
        private final MultiColumnBM25Query.Prepared prepared;
        private final Comparator<? super PrimaryKeyWithSortKey> comparator;
        private final QueryContext queryContext;
        @Nullable
        private final ReadExecutionController executionController;
        private final ColumnFilter bm25Columns;
        private final AbstractAnalyzer[] docAnalyzers;
        private final long nowInSec;
        private final boolean enforceStrictLiveness;
        private final List<IndexContext> contexts;
        private final IndexContext primaryContext;

        private final PriorityQueue<PrimaryKeyWithMultiColumnScore> reconciledHeap;
        @Nullable
        private PrimaryKeyWithSortKey peekedClean;
        @Nullable
        private PrimaryKey lastEmittedKey;
        private boolean closed;

        CoordinatedMultiColumnIterator(QueryController controller,
                                       ColumnFamilyStore cfs,
                                       ReadCommand command,
                                       ColumnFamilyStore.ViewFragment consistentView,
                                       CloseableIterator<PrimaryKeyWithSortKey> cleanIter,
                                       PriorityQueue<DividedCandidate> dividedHeap,
                                       @Nullable Closeable onClose,
                                       MultiColumnBM25Query query,
                                       MultiColumnBM25Query.Prepared prepared,
                                       Comparator<? super PrimaryKeyWithSortKey> comparator,
                                       QueryContext queryContext,
                                       @Nullable ReadExecutionController executionController)
        {
            this.controller = controller;
            this.cfs = cfs;
            this.consistentView = consistentView;
            this.cleanIter = cleanIter;
            this.dividedHeap = dividedHeap;
            this.onClose = onClose;
            this.prepared = prepared;
            this.comparator = comparator;
            this.queryContext = queryContext;
            this.executionController = executionController;
            this.bm25Columns = bm25ColumnFilter(query);
            this.docAnalyzers = prepared.createDocAnalyzers();
            this.nowInSec = command.nowInSec();
            this.enforceStrictLiveness = cfs.metadata().enforceStrictLiveness();
            this.contexts = query.contexts();
            this.primaryContext = contexts.get(0);
            this.reconciledHeap = new PriorityQueue<>(32, comparator);
        }

        private PrimaryKeyWithSortKey peekClean()
        {
            if (peekedClean == null && cleanIter.hasNext())
                peekedClean = cleanIter.next();
            return peekedClean;
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            while (true)
            {
                queryContext.checkpoint();
                PrimaryKeyWithSortKey clean = peekClean();
                PrimaryKeyWithMultiColumnScore reconciled = reconciledHeap.peek();

                float bestReady = -1.0f;
                if (clean != null)
                    bestReady = Math.max(bestReady, ((PrimaryKeyWithMultiColumnScore) clean).indexScore);
                if (reconciled != null)
                    bestReady = Math.max(bestReady, reconciled.indexScore);

                // Materialize divided candidates only while their upper bound can beat or tie the best ready score.
                while (!dividedHeap.isEmpty() && (bestReady < 0.0f || dividedHeap.peek().upperBound >= bestReady))
                {
                    int popped = 0;
                    while (!dividedHeap.isEmpty() && popped < DIVIDED_READ_BATCH
                           && (bestReady < 0.0f || dividedHeap.peek().upperBound >= bestReady))
                    {
                        DividedCandidate cand = dividedHeap.poll();
                        popped++;
                        queryContext.checkpoint();
                        if (!controller.selects(cand.primaryKey))
                            continue;
                        float liveScore = readAndScoreLiveRow(controller,
                                                              cfs,
                                                              consistentView,
                                                              bm25Columns,
                                                              prepared,
                                                              docAnalyzers,
                                                              nowInSec,
                                                              enforceStrictLiveness,
                                                              executionController,
                                                              cand.primaryKey);
                        if (!Float.isNaN(liveScore))
                        {
                            reconciledHeap.offer(new PrimaryKeyWithMultiColumnScore(primaryContext, contexts, cand.primaryKey, liveScore, prepared));
                            if (liveScore > bestReady)
                                bestReady = liveScore;
                        }
                    }
                    reconciled = reconciledHeap.peek();
                    if (reconciled != null && reconciled.indexScore > bestReady)
                        bestReady = reconciled.indexScore;
                }

                clean = peekClean();
                reconciled = reconciledHeap.peek();
                if (clean == null && reconciled == null)
                    return endOfData();

                PrimaryKeyWithSortKey winner;
                if (clean == null)
                {
                    winner = reconciledHeap.poll();
                }
                else if (reconciled == null)
                {
                    winner = clean;
                    peekedClean = null;
                }
                else if (comparator.compare(clean, reconciled) <= 0)
                {
                    winner = clean;
                    peekedClean = null;
                }
                else
                {
                    winner = reconciledHeap.poll();
                }

                if (lastEmittedKey != null && lastEmittedKey.equals(winner.primaryKey()))
                    continue;
                lastEmittedKey = winner.primaryKey();
                return winner;
            }
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            try
            {
                FileUtils.closeQuietly(cleanIter);
            }
            finally
            {
                FileUtils.closeQuietly(onClose);
            }
        }
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> executeReconciledLive(QueryController controller,
                                                                                  ColumnFamilyStore cfs,
                                                                                  ReadCommand command,
                                                                                  @Nullable ColumnFamilyStore.ViewFragment consistentView,
                                                                                  MultiColumnBM25Query query,
                                                                                  MultiColumnBM25Query.Prepared prepared,
                                                                                  AbstractBounds<PartitionPosition> mergeRange,
                                                                                  QueryContext queryContext,
                                                                                  @Nullable ReadExecutionController executionController,
                                                                                  int softLimit,
                                                                                  @Nullable List<PrimaryKey> candidates)
    {
        ReconciledLiveIterator iterator = new ReconciledLiveIterator(controller,
                                                                     cfs,
                                                                     command,
                                                                     consistentView,
                                                                     query,
                                                                     prepared,
                                                                     mergeRange,
                                                                     queryContext,
                                                                     executionController,
                                                                     softLimit,
                                                                     candidates);
        iterator.fillInitialBatch();
        return iterator.hasBufferedRows() ? iterator : CloseableIterator.emptyIterator();
    }

    /**
     * Base iterator for bounded-memory top-K reconciled scoring with lazy bounded refill batches.
     * Each pass retains at most {@code currentBatchK <= MAX_RECONCILED_BATCH} candidates strictly
     * worse than the last emitted {@code (ceilingScore, ceilingKey)} boundary.
     */
    private abstract static class BoundedTopKIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        protected final QueryController controller;
        protected final ColumnFamilyStore cfs;
        protected final @Nullable ColumnFamilyStore.ViewFragment consistentView;
        protected final MultiColumnBM25Query query;
        protected final MultiColumnBM25Query.Prepared prepared;
        protected final AbstractBounds<PartitionPosition> mergeRange;
        protected final QueryContext queryContext;
        protected final @Nullable ReadExecutionController executionController;
        protected final ColumnFilter bm25Columns;
        protected final AbstractAnalyzer[] docAnalyzers;
        protected final long nowInSec;
        protected final boolean enforceStrictLiveness;
        protected final boolean hasClustering;
        private final List<IndexContext> contexts;
        private final IndexContext primaryContext;

        private int currentBatchK;
        private boolean hasCeiling = false;
        private float ceilingScore;
        private PrimaryKey ceilingKey;
        private boolean exhausted = false;
        private List<ScoredPrimaryKey> batch = Collections.emptyList();
        private int batchPos = 0;

        BoundedTopKIterator(QueryController controller,
                            ColumnFamilyStore cfs,
                            ReadCommand command,
                            @Nullable ColumnFamilyStore.ViewFragment consistentView,
                            MultiColumnBM25Query query,
                            MultiColumnBM25Query.Prepared prepared,
                            AbstractBounds<PartitionPosition> mergeRange,
                            QueryContext queryContext,
                            @Nullable ReadExecutionController executionController,
                            int softLimit)
        {
            this.controller = controller;
            this.cfs = cfs;
            this.consistentView = consistentView;
            this.query = query;
            this.prepared = prepared;
            this.mergeRange = mergeRange;
            this.queryContext = queryContext;
            this.executionController = executionController;
            this.bm25Columns = bm25ColumnFilter(query);
            this.docAnalyzers = prepared.createDocAnalyzers();
            this.nowInSec = command.nowInSec();
            this.enforceStrictLiveness = cfs.metadata().enforceStrictLiveness();
            this.hasClustering = cfs.metadata().hasClustering();
            this.contexts = query.contexts();
            this.primaryContext = contexts.get(0);
            this.currentBatchK = (softLimit <= 0 || softLimit == Integer.MAX_VALUE)
                                 ? MAX_RECONCILED_BATCH
                                 : Math.min(Math.max(softLimit, MIN_RECONCILED_BATCH), MAX_RECONCILED_BATCH);
        }

        void fillInitialBatch()
        {
            runBoundedPass(currentBatchK);
        }

        boolean hasBufferedRows()
        {
            return batchPos < batch.size();
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            if (batchPos >= batch.size())
            {
                if (exhausted)
                    return endOfData();
                long grown = Math.max((long) currentBatchK * 4L, MIN_RECONCILED_BATCH);
                currentBatchK = (int) Math.min(grown, MAX_RECONCILED_BATCH);
                runBoundedPass(currentBatchK);
                if (batchPos >= batch.size())
                    return endOfData();
            }

            ScoredPrimaryKey entry = batch.get(batchPos++);
            ceilingScore = entry.score;
            ceilingKey = entry.primaryKey;
            hasCeiling = true;
            return new PrimaryKeyWithMultiColumnScore(primaryContext, contexts, entry.primaryKey, entry.score, prepared);
        }

        private void runBoundedPass(int batchK)
        {
            PriorityQueue<ScoredPrimaryKey> heap = new PriorityQueue<>(Math.min(batchK, 1024), ScoredPrimaryKey.WORST_FIRST);
            boolean[] truncated = new boolean[]{ false };
            scanPass(heap, batchK, truncated);
            List<ScoredPrimaryKey> drained = new ArrayList<>(heap);
            drained.sort(ScoredPrimaryKey.COMPARATOR);
            batch = drained;
            batchPos = 0;
            exhausted = !truncated[0];
        }

        protected abstract void scanPass(PriorityQueue<ScoredPrimaryKey> heap, int batchK, boolean[] truncated);

        protected void scoreSortedCandidates(List<PrimaryKey> sortedKeys,
                                             PriorityQueue<ScoredPrimaryKey> heap,
                                             int batchK,
                                             boolean[] truncated)
        {
            PrimaryKey lastCandidate = null;
            DecoratedKey currentPartition = null;
            List<PrimaryKey> partitionBatch = new ArrayList<>();
            for (int i = 0; i < sortedKeys.size(); i++)
            {
                queryContext.checkpointPeriodically(i);
                PrimaryKey pk = sortedKeys.get(i);
                if (lastCandidate != null && lastCandidate.equals(pk))
                    continue;
                lastCandidate = pk;
                if (!controller.selects(pk))
                    continue;
                DecoratedKey dk = pk.partitionKey();
                if (currentPartition != null && (!currentPartition.equals(dk) || partitionBatch.size() >= PARTITION_READ_BATCH))
                {
                    scorePartitionRead(currentPartition, controller.clusteringIndexFilter(partitionBatch), false, heap, batchK, truncated);
                    partitionBatch.clear();
                }
                currentPartition = dk;
                partitionBatch.add(pk);
            }
            if (currentPartition != null && !partitionBatch.isEmpty())
                scorePartitionRead(currentPartition, controller.clusteringIndexFilter(partitionBatch), false, heap, batchK, truncated);
        }

        protected void scorePartitionRead(DecoratedKey partitionKey,
                                          ClusteringIndexFilter clusteringFilter,
                                          boolean checkSelects,
                                          PriorityQueue<ScoredPrimaryKey> heap,
                                          int batchK,
                                          boolean[] truncated)
        {
            SinglePartitionReadCommand readCmd = SinglePartitionReadCommand.create(cfs.metadata(),
                                                                                   nowInSec,
                                                                                   bm25Columns,
                                                                                   RowFilter.REJECT_NONE,
                                                                                   DataLimits.NONE,
                                                                                   partitionKey,
                                                                                   clusteringFilter);
            ReadExecutionController execCtrl = executionController != null ? executionController : readCmd.executionController();
            boolean ownsController = executionController == null;
            try (UnfilteredRowIterator partition = consistentView != null
                                                   ? readCmd.queryMemtableAndDisk(cfs, consistentView, null, execCtrl)
                                                   : readCmd.queryMemtableAndDisk(cfs, execCtrl))
            {
                int rows = 0;
                while (partition.hasNext())
                {
                    queryContext.checkpointPeriodically(++rows);
                    Unfiltered unfiltered = partition.next();
                    if (!unfiltered.isRow())
                        continue;
                    Row row = (Row) unfiltered;
                    if (!row.hasLiveData(nowInSec, enforceStrictLiveness))
                        continue;
                    PrimaryKey rowKey = hasClustering
                                        ? controller.primaryKeyFactory().create(partitionKey, row.clustering())
                                        : controller.primaryKeyFactory().createPartitionKeyOnly(partitionKey);
                    if (checkSelects && !controller.selects(rowKey))
                        continue;
                    float score = prepared.scoreRow(partitionKey, row, nowInSec, docAnalyzers);
                    if (Float.isNaN(score))
                        continue;
                    if (hasCeiling && isAlreadyEmitted(score, rowKey))
                        continue;
                    ScoredPrimaryKey entry = new ScoredPrimaryKey(rowKey, score);
                    if (heap.size() < batchK)
                    {
                        heap.offer(entry);
                    }
                    else if (ScoredPrimaryKey.COMPARATOR.compare(entry, heap.peek()) < 0)
                    {
                        heap.poll();
                        heap.offer(entry);
                        truncated[0] = true;
                    }
                    else
                    {
                        truncated[0] = true;
                    }
                }
            }
            finally
            {
                if (ownsController)
                    execCtrl.close();
            }
        }

        private boolean isAlreadyEmitted(float score, PrimaryKey pk)
        {
            int cmp = Float.compare(score, ceilingScore);
            return cmp > 0 || (cmp == 0 && pk.compareTo(ceilingKey) <= 0);
        }
    }

    /**
     * Bounded-memory reconciled live scorer with partition-grouped reads and lazy top-K refill.
     */
    private static final class ReconciledLiveIterator extends BoundedTopKIterator
    {
        private final @Nullable List<PrimaryKey> candidates;

        ReconciledLiveIterator(QueryController controller,
                               ColumnFamilyStore cfs,
                               ReadCommand command,
                               @Nullable ColumnFamilyStore.ViewFragment consistentView,
                               MultiColumnBM25Query query,
                               MultiColumnBM25Query.Prepared prepared,
                               AbstractBounds<PartitionPosition> mergeRange,
                               QueryContext queryContext,
                               @Nullable ReadExecutionController executionController,
                               int softLimit,
                               @Nullable List<PrimaryKey> candidates)
        {
            super(controller, cfs, command, consistentView, query, prepared, mergeRange, queryContext, executionController, softLimit);
            this.candidates = candidates;
        }

        @Override
        protected void scanPass(PriorityQueue<ScoredPrimaryKey> heap, int batchK, boolean[] truncated)
        {
            if (candidates != null)
            {
                scoreSortedCandidates(candidates, heap, batchK, truncated);
                return;
            }

            KeyRangeIterator candidateIterator = buildCandidateIterator(controller, query, prepared.minimumShouldMatch(), queryContext);
            try
            {
                if (!mergeRange.left.isMinimum())
                    candidateIterator.skipTo(controller.primaryKeyFactory().createTokenOnly(mergeRange.left.getToken()));
                PrimaryKey maxToken = controller.primaryKeyFactory().createTokenOnly(mergeRange.right.getToken());
                boolean hasLimitingMax = !maxToken.token().isMinimum()
                                         && candidateIterator.getMaximum() != null
                                         && maxToken.compareTo(candidateIterator.getMaximum()) < 0;

                PrimaryKey lastCandidate = null;
                DecoratedKey currentPartition = null;
                List<PrimaryKey> partitionBatch = new ArrayList<>();
                int scanned = 0;
                while (candidateIterator.hasNext())
                {
                    queryContext.checkpointPeriodically(++scanned);
                    PrimaryKey pk = candidateIterator.next();
                    if (hasLimitingMax && pk.compareTo(maxToken) > 0)
                        break;
                    if (lastCandidate != null && lastCandidate.equals(pk))
                        continue;
                    lastCandidate = pk;
                    if (!controller.selects(pk))
                        continue;
                    DecoratedKey dk = pk.partitionKey();
                    if (currentPartition != null && (!currentPartition.equals(dk) || partitionBatch.size() >= PARTITION_READ_BATCH))
                    {
                        scorePartitionRead(currentPartition, controller.clusteringIndexFilter(partitionBatch), false, heap, batchK, truncated);
                        partitionBatch.clear();
                    }
                    currentPartition = dk;
                    partitionBatch.add(pk);
                }
                if (currentPartition != null && !partitionBatch.isEmpty())
                    scorePartitionRead(currentPartition, controller.clusteringIndexFilter(partitionBatch), false, heap, batchK, truncated);
            }
            finally
            {
                FileUtils.closeQuietly(candidateIterator);
            }
        }
    }

    private static KeyRangeIterator buildCandidateIterator(QueryController controller,
                                                           MultiColumnBM25Query query,
                                                           int minimumShouldMatch,
                                                           QueryContext queryContext)
    {
        int wordCount = query.wordCount();
        int fieldCount = query.fieldCount();
        List<KeyRangeIterator> wordIterators = new ArrayList<>(wordCount);
        boolean ok = false;
        try
        {
            for (int w = 0; w < wordCount; w++)
            {
                MultiColumnBM25Query.Word word = query.word(w);
                List<KeyRangeIterator> termIterators = new ArrayList<>();
                try
                {
                    for (int f = 0; f < fieldCount; f++)
                    {
                        IndexContext ctx = query.context(f);
                        List<ByteBuffer> terms = word.terms(f);
                        for (int t = 0; t < terms.size(); t++)
                        {
                            Expression expr = new Expression(ctx).add(Operator.ANALYZER_MATCHES, terms.get(t));
                            KeyRangeIterator it = controller.buildIterator(expr, Plan.DataScope.ALL);
                            termIterators.add(it);
                            if (!it.hasNext())
                            {
                                termIterators.remove(termIterators.size() - 1);
                                FileUtils.closeQuietly(it);
                            }
                        }
                    }
                    if (termIterators.isEmpty())
                        continue;
                    if (termIterators.size() == 1)
                        wordIterators.add(termIterators.get(0));
                    else
                        wordIterators.add(KeyRangeUnionIterator.builder(termIterators.size()).add(termIterators).build());
                }
                catch (Throwable t)
                {
                    FileUtils.closeQuietly(termIterators);
                    throw t;
                }
            }

            if (wordIterators.size() < minimumShouldMatch)
            {
                FileUtils.closeQuietly(wordIterators);
                ok = true;
                return KeyRangeIterator.empty();
            }

            KeyRangeIterator result;
            if (wordIterators.size() == 1)
                result = wordIterators.get(0);
            else if (minimumShouldMatch == wordIterators.size())
                result = KeyRangeIntersectionIterator.builder(wordIterators).withTimeoutChecks(queryContext).build();
            else if (minimumShouldMatch == 1)
                result = KeyRangeUnionIterator.builder(wordIterators.size()).add(wordIterators).build();
            else
                result = new KeyRangeThresholdIterator(wordIterators, minimumShouldMatch, queryContext);

            ok = true;
            return result;
        }
        finally
        {
            if (!ok)
                FileUtils.closeQuietly(wordIterators);
        }
    }

    private static final class ScoredPrimaryKey
    {
        static final Comparator<ScoredPrimaryKey> COMPARATOR = (a, b) -> {
            int cmp = Float.compare(b.score, a.score);
            return cmp != 0 ? cmp : a.primaryKey.compareTo(b.primaryKey);
        };

        static final Comparator<ScoredPrimaryKey> WORST_FIRST = (a, b) -> COMPARATOR.compare(b, a);

        final PrimaryKey primaryKey;
        final float score;

        ScoredPrimaryKey(PrimaryKey primaryKey, float score)
        {
            this.primaryKey = primaryKey;
            this.score = score;
        }
    }

    /**
     * Streaming K-way merge over sorted {@link KeyRangeIterator}s that emits every {@link PrimaryKey}
     * present in at least {@code minimumMatches} input iterators.
     */
    private static final class KeyRangeThresholdIterator extends KeyRangeIterator
    {
        private final List<KeyRangeIterator> inputs;
        private final PrimaryKey[] current;
        private final int minimumMatches;
        private final QueryContext queryContext;

        KeyRangeThresholdIterator(List<KeyRangeIterator> inputs, int minimumMatches, QueryContext queryContext)
        {
            super(minKey(inputs), maxKey(inputs), maxCount(inputs));
            this.inputs = inputs;
            this.minimumMatches = minimumMatches;
            this.queryContext = queryContext;
            this.current = new PrimaryKey[inputs.size()];
            for (int i = 0; i < inputs.size(); i++)
                this.current[i] = inputs.get(i).hasNext() ? inputs.get(i).next() : null;
        }

        private static PrimaryKey minKey(List<KeyRangeIterator> inputs)
        {
            PrimaryKey min = null;
            for (int i = 0; i < inputs.size(); i++)
            {
                PrimaryKey k = inputs.get(i).getMinimum();
                if (k != null && (min == null || k.compareTo(min) < 0))
                    min = k;
            }
            return min;
        }

        private static PrimaryKey maxKey(List<KeyRangeIterator> inputs)
        {
            PrimaryKey max = null;
            for (int i = 0; i < inputs.size(); i++)
            {
                PrimaryKey k = inputs.get(i).getMaximum();
                if (k != null && (max == null || k.compareTo(max) > 0))
                    max = k;
            }
            return max;
        }

        private static long maxCount(List<KeyRangeIterator> inputs)
        {
            long sum = 0L;
            for (int i = 0; i < inputs.size(); i++)
                sum += Math.max(0L, inputs.get(i).getMaxKeys());
            return sum;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            int steps = 0;
            while (true)
            {
                queryContext.checkpointPeriodically(++steps);
                PrimaryKey min = null;
                for (int i = 0; i < current.length; i++)
                {
                    PrimaryKey k = current[i];
                    if (k != null && (min == null || k.compareTo(min) < 0))
                        min = k;
                }
                if (min == null)
                    return endOfData();

                int matches = 0;
                for (int i = 0; i < current.length; i++)
                {
                    if (current[i] != null && current[i].compareTo(min) == 0)
                    {
                        matches++;
                        current[i] = inputs.get(i).hasNext() ? inputs.get(i).next() : null;
                    }
                }
                if (matches >= minimumMatches)
                    return min;
            }
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            for (int i = 0; i < current.length; i++)
            {
                if (current[i] != null && current[i].compareTo(nextKey) < 0)
                {
                    KeyRangeIterator input = inputs.get(i);
                    input.skipTo(nextKey);
                    current[i] = input.hasNext() ? input.next() : null;
                }
            }
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(inputs);
        }
    }
}
