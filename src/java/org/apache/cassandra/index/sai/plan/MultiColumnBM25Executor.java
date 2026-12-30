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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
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
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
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
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10MultiColumnBm25Scorer;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;

/**
 * Executes multi-column weighted BM25 queries across participating SAI indexes.
 * <p>
 * When all participating views share a consistent set of pairwise disjoint, tombstone-free, TTL-free
 * format JA SSTables, scoring runs directly on format JA segments through {@link V10MultiColumnBm25Scorer}
 * with word-level MaxScore and block-max skipping. If a small dirty memtable sits on top of clean
 * disjoint format JA SSTables, clean SSTable partitions still use {@link V10MultiColumnBm25Scorer}
 * while dirty memtable partitions are reconciled against live rows and merged in score order.
 * Otherwise candidate keys are discovered from participating indexes and scored against reconciled
 * live rows using a bounded top-K heap with lazy refill.
 */
public final class MultiColumnBM25Executor
{
    private static final int MAX_HYBRID_MEMTABLE_PARTITIONS = 4096;
    private static final int MIN_RECONCILED_BATCH = 64;
    private static final int MAX_RECONCILED_BATCH = 4096;
    private static final int PARTITION_READ_BATCH = 256;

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
        if (consistentView != null && areCleanDisjointJaSstables(views, consistentView, softLimit))
        {
            Set<DecoratedKey> dirtyPartitions = collectHybridDirtyPartitions(views, consistentView, cfs, queryContext);
            if (dirtyPartitions != null)
            {
                return executeV10FastPath(controller,
                                          cfs,
                                          command,
                                          views,
                                          consistentView,
                                          dirtyPartitions,
                                          query,
                                          prepared,
                                          orderer,
                                          mergeRange,
                                          queryContext,
                                          executionController,
                                          softLimit,
                                          candidates);
            }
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
     * Checks that all SSTables in the consistent snapshot are non-empty, pairwise disjoint in token
     * order, free of tombstones and TTLs, and backed by format JA segment searchers across every
     * participating column.
     */
    private static boolean areCleanDisjointJaSstables(QueryView[] views,
                                                      ColumnFamilyStore.ViewFragment viewFragment,
                                                      int softLimit)
    {
        if (softLimit <= 0 || softLimit == Integer.MAX_VALUE)
            return false;

        List<SSTableReader> sstables = new ArrayList<>(viewFragment.sstables);
        if (sstables.isEmpty())
            return false;

        if (sstables.size() > 1)
        {
            sstables.sort(Comparator.comparing(s -> s.first));
            for (int i = 1; i < sstables.size(); i++)
            {
                if (sstables.get(i - 1).last.compareTo(sstables.get(i).first) >= 0)
                    return false;
            }
        }

        for (int i = 0; i < sstables.size(); i++)
        {
            SSTableReader reader = sstables.get(i);
            if (reader.openReason != SSTableReader.OpenReason.NORMAL
                || reader.getDataFileSliceDescriptor().exists()
                || reader.mayHaveTombstones()
                || reader.getMaxTTL() != Cell.NO_TTL)
                return false;
        }

        for (int f = 0; f < views.length; f++)
        {
            for (SSTableIndex index : views[f].sstableIndexes)
            {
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
        }
        return true;
    }

    /**
     * Collects the set of dirty memtable partitions for hybrid V10 execution. Returns an empty set when
     * no memtables are dirty, a bounded set of dirty partition keys when a small dirty memtable can be
     * reconciled beside clean disjoint JA SSTables, or {@code null} when the caller must fall back to
     * full live reconciliation.
     */
    @Nullable
    private static Set<DecoratedKey> collectHybridDirtyPartitions(QueryView[] views,
                                                                  ColumnFamilyStore.ViewFragment viewFragment,
                                                                  ColumnFamilyStore cfs,
                                                                  QueryContext queryContext)
    {
        List<Memtable> dirtyMemtables = new ArrayList<>();
        long estimatedPartitions = 0L;
        for (Memtable memtable : viewFragment.memtables)
        {
            if (memtable.isClean())
                continue;
            long count = memtable.partitionCount();
            estimatedPartitions += count;
            if (estimatedPartitions > MAX_HYBRID_MEMTABLE_PARTITIONS)
                return null;
            dirtyMemtables.add(memtable);
        }

        boolean anyMemtableIndexRows = false;
        for (int f = 0; f < views.length; f++)
        {
            for (MemtableIndex index : views[f].memtableIndexes)
            {
                if (index.getRowCount() > 0)
                {
                    anyMemtableIndexRows = true;
                    break;
                }
            }
            if (anyMemtableIndexRows)
                break;
        }

        if (dirtyMemtables.isEmpty())
            return anyMemtableIndexRows ? null : Collections.emptySet();

        Set<DecoratedKey> dirtyPartitions = new HashSet<>();
        DataRange allData = DataRange.allData(cfs.getPartitioner());
        int scanned = 0;
        for (int m = 0; m < dirtyMemtables.size(); m++)
        {
            try (UnfilteredPartitionIterator partitions = dirtyMemtables.get(m).partitionIterator(ColumnFilter.NONE, allData, SSTableReadsListener.NOOP_LISTENER))
            {
                while (partitions.hasNext())
                {
                    queryContext.checkpointPeriodically(++scanned);
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        dirtyPartitions.add(partition.partitionKey());
                        if (dirtyPartitions.size() > MAX_HYBRID_MEMTABLE_PARTITIONS)
                            return null;
                    }
                }
            }
        }
        return dirtyPartitions;
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> executeV10FastPath(QueryController controller,
                                                                               ColumnFamilyStore cfs,
                                                                               ReadCommand command,
                                                                               QueryView[] views,
                                                                               ColumnFamilyStore.ViewFragment consistentView,
                                                                               Set<DecoratedKey> dirtyPartitions,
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
        Set<SSTableReader> sstables = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int f = 0; f < fieldCount; f++)
        {
            Map<SSTableReader, SSTableIndex> map = new IdentityHashMap<>();
            for (SSTableIndex index : views[f].sstableIndexes)
            {
                map.put(index.getSSTable(), index);
                sstables.add(index.getSSTable());
            }
            indexBySstable[f] = map;
        }

        List<PrimaryKey> cleanCandidates = candidates;
        List<PrimaryKey> dirtyCandidates = null;
        if (candidates != null && !dirtyPartitions.isEmpty())
        {
            cleanCandidates = new ArrayList<>(candidates.size());
            dirtyCandidates = new ArrayList<>();
            for (int i = 0; i < candidates.size(); i++)
            {
                PrimaryKey pk = candidates.get(i);
                if (dirtyPartitions.contains(pk.partitionKey()))
                    dirtyCandidates.add(pk);
                else
                    cleanCandidates.add(pk);
            }
        }

        List<CloseableIterator<PrimaryKeyWithSortKey>> iterators = new ArrayList<>();
        try
        {
            if (cleanCandidates == null || !cleanCandidates.isEmpty())
            {
                for (SSTableReader sstable : sstables)
                {
                    SSTableIndex[] fieldIndexes = new SSTableIndex[fieldCount];
                    for (int f = 0; f < fieldCount; f++)
                        fieldIndexes[f] = indexBySstable[f].get(sstable);
                    scoreV10Sstable(sstable,
                                    fieldIndexes,
                                    query,
                                    prepared,
                                    mergeRange,
                                    queryContext,
                                    softLimit,
                                    cleanCandidates,
                                    dirtyPartitions,
                                    iterators);
                }
            }

            if (!dirtyPartitions.isEmpty())
            {
                CloseableIterator<PrimaryKeyWithSortKey> dirtyIter = scoreDirtyPartitions(controller,
                                                                                          cfs,
                                                                                          command,
                                                                                          consistentView,
                                                                                          dirtyPartitions,
                                                                                          dirtyCandidates,
                                                                                          query,
                                                                                          prepared,
                                                                                          mergeRange,
                                                                                          queryContext,
                                                                                          executionController,
                                                                                          softLimit);
                if (dirtyIter.hasNext())
                    iterators.add(dirtyIter);
                else
                    FileUtils.closeQuietly(dirtyIter);
            }

            if (iterators.isEmpty())
                return CloseableIterator.emptyIterator();
            if (iterators.size() == 1)
                return iterators.get(0);
            return MergeIterator.getNonReducingCloseable(iterators, orderer.getComparator());
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(iterators);
            throw Throwables.cleaned(t);
        }
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> scoreDirtyPartitions(QueryController controller,
                                                                                 ColumnFamilyStore cfs,
                                                                                 ReadCommand command,
                                                                                 ColumnFamilyStore.ViewFragment consistentView,
                                                                                 Set<DecoratedKey> dirtyPartitions,
                                                                                 @Nullable List<PrimaryKey> dirtyCandidates,
                                                                                 MultiColumnBM25Query query,
                                                                                 MultiColumnBM25Query.Prepared prepared,
                                                                                 AbstractBounds<PartitionPosition> mergeRange,
                                                                                 QueryContext queryContext,
                                                                                 @Nullable ReadExecutionController executionController,
                                                                                 int softLimit)
    {
        if (dirtyCandidates != null && dirtyCandidates.isEmpty())
            return CloseableIterator.emptyIterator();

        DirtyPartitionsIterator iterator = new DirtyPartitionsIterator(controller,
                                                                       cfs,
                                                                       command,
                                                                       consistentView,
                                                                       dirtyPartitions,
                                                                       dirtyCandidates,
                                                                       query,
                                                                       prepared,
                                                                       mergeRange,
                                                                       queryContext,
                                                                       executionController,
                                                                       softLimit);
        iterator.fillInitialBatch();
        return iterator.hasBufferedRows() ? iterator : CloseableIterator.emptyIterator();
    }

    private static void scoreV10Sstable(SSTableReader sstable,
                                        SSTableIndex[] fieldIndexes,
                                        MultiColumnBM25Query query,
                                        MultiColumnBM25Query.Prepared prepared,
                                        AbstractBounds<PartitionPosition> mergeRange,
                                        QueryContext queryContext,
                                        int softLimit,
                                        @Nullable List<PrimaryKey> candidates,
                                        Set<DecoratedKey> dirtyPartitions,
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
                            // Track immediately before any further method call so finally closes on exception.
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
                                                        dirtyPartitions.isEmpty() ? null : dirtyPartitions,
                                                        null);
                // Ownership of pkm, docLengthsReaders, and non-empty postings now lies with scored.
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
                    FileUtils.closeQuietly(pkm);
                }
            }
        }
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
     * Bounded-memory dirty-memtable reconciler merged beside clean disjoint JA SSTables.
     */
    private static final class DirtyPartitionsIterator extends BoundedTopKIterator
    {
        private final ReadCommand command;
        private final Set<DecoratedKey> dirtyPartitions;
        private final @Nullable List<PrimaryKey> dirtyCandidates;

        DirtyPartitionsIterator(QueryController controller,
                                ColumnFamilyStore cfs,
                                ReadCommand command,
                                ColumnFamilyStore.ViewFragment consistentView,
                                Set<DecoratedKey> dirtyPartitions,
                                @Nullable List<PrimaryKey> dirtyCandidates,
                                MultiColumnBM25Query query,
                                MultiColumnBM25Query.Prepared prepared,
                                AbstractBounds<PartitionPosition> mergeRange,
                                QueryContext queryContext,
                                @Nullable ReadExecutionController executionController,
                                int softLimit)
        {
            super(controller, cfs, command, consistentView, query, prepared, mergeRange, queryContext, executionController, softLimit);
            this.command = command;
            this.dirtyPartitions = dirtyPartitions;
            this.dirtyCandidates = dirtyCandidates;
        }

        @Override
        protected void scanPass(PriorityQueue<ScoredPrimaryKey> heap, int batchK, boolean[] truncated)
        {
            if (dirtyCandidates != null)
            {
                scoreSortedCandidates(dirtyCandidates, heap, batchK, truncated);
                return;
            }
            for (DecoratedKey dk : dirtyPartitions)
            {
                queryContext.checkpoint();
                if (!mergeRange.contains(dk))
                    continue;
                scorePartitionRead(dk, command.clusteringIndexFilter(dk), true, heap, batchK, truncated);
            }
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
                            // Track before calling hasNext() so exceptions never leak open iterators.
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
