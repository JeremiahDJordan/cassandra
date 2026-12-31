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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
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
import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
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
import org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10MultiColumnBm25Scorer;
import org.apache.cassandra.index.sai.disk.v10.V10MultiColumnBm25Scorer.FieldPosting;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.json.SharedRows;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query.Form;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query.PatternExpansions;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query.RowAccumulator;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query.WeightedTerm;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.index.sai.disk.v1.SegmentMetadata.INVALID_TOTAL_TERM_COUNT;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.MAX_WAND_BATCH;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.MIN_REFILL_BATCH;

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
        if (!query.hasAnyMatchableField())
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
            for (ByteBuffer term : query.fieldTerms(f))
            {
                if (!exprCache.containsKey(term))
                {
                    exprCache.put(term, new Expression(ctx).add(Operator.ANALYZER_MATCHES, term));
                    termDfs.put(term, Long.valueOf(0L));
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

        MultiColumnBM25Query.Prepared prepared;
        if (query.hasAnyPattern())
        {
            try
            {
                prepared = prepareWithExpansions(query, views, docCounts, totalTermCounts, fieldTermDfs, queryContext);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        else
        {
            prepared = query.prepare(docCounts, totalTermCounts, fieldTermDfs);
        }

        if (fieldCount == 1 && canScoreDirectly(query.context(0), views[0]))
        {
            try
            {
                return scoreDirectly(controller, cfs, command, views[0], orderer, query, prepared, mergeRange, queryContext, softLimit, candidates);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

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
                                                                               fieldTermDfs,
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
     * @return whether the SSTable indexes of the view have all that the scores of a search of this column alone depend on
     */
    static boolean canScoreDirectly(IndexContext context, QueryView view)
    {
        if (!context.getDefinition().isRegular())
            return false;
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (!hasDirectScores(index))
                return false;
        }
        return true;
    }

    /**
     * Scores each index of a single column by itself. The reader drops a row without a live cell of the column, or with
     * one from another source. A cell that is overwritten in the same memtable after it was scored is from the same source,
     * so {@link PrimaryKeyWithMultiColumnScore} scores the rows of searches with fuzziness or prefix again.
     */
    private static CloseableIterator<PrimaryKeyWithSortKey> scoreDirectly(QueryController controller,
                                                                          ColumnFamilyStore cfs,
                                                                          ReadCommand command,
                                                                          QueryView view,
                                                                          Orderer orderer,
                                                                          MultiColumnBM25Query query,
                                                                          MultiColumnBM25Query.Prepared prepared,
                                                                          AbstractBounds<PartitionPosition> mergeRange,
                                                                          QueryContext queryContext,
                                                                          int softLimit,
                                                                          @Nullable List<PrimaryKey> candidates) throws IOException
    {
        List<PrimaryKey> sortedCandidates = candidates == null ? null : sortCopy(candidates);
        List<CloseableIterator<PrimaryKeyWithSortKey>> iterators = new ArrayList<>();
        try
        {
            for (SSTableIndex index : view.sstableIndexes)
            {
                scoreV10Sstable(controller,
                                cfs,
                                command,
                                view.viewFragment,
                                index.getSSTable(),
                                new SSTableIndex[]{ index },
                                null,
                                false,
                                Collections.emptyList(),
                                query,
                                prepared,
                                mergeRange,
                                queryContext,
                                null,
                                softLimit,
                                sortedCandidates,
                                iterators);
            }
            for (MemtableIndex index : view.memtableIndexes)
            {
                if (index.isEmpty())
                    continue;
                if (!(index instanceof CompactTextMemtableIndex))
                {
                    iterators.add(scoreCells(command, index, query, prepared, mergeRange, queryContext, sortedCandidates));
                    continue;
                }
                DirtyMemtableSource source = prepareDirtyMemtableSource(index.getMemtable(), new MemtableIndex[]{ index }, null, query, prepared, mergeRange);
                addMemtableRows(controller,
                                cfs,
                                command,
                                source,
                                Collections.emptySet(),
                                Collections.emptySet(),
                                query,
                                prepared,
                                mergeRange,
                                queryContext,
                                softLimit,
                                sortedCandidates,
                                iterators);
            }
            return merge(iterators, orderer);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(iterators);
            throw t;
        }
    }

    private static void addMemtableRows(QueryController controller,
                                        ColumnFamilyStore cfs,
                                        ReadCommand command,
                                        DirtyMemtableSource source,
                                        Set<PrimaryKey> sharedKeys,
                                        Set<PrimaryKey> multiMemtableExcluded,
                                        MultiColumnBM25Query query,
                                        MultiColumnBM25Query.Prepared prepared,
                                        AbstractBounds<PartitionPosition> mergeRange,
                                        QueryContext queryContext,
                                        int softLimit,
                                        @Nullable List<PrimaryKey> sortedCandidates,
                                        List<CloseableIterator<PrimaryKeyWithSortKey>> out)
    {
        CompactMemtableIterator iterator = new CompactMemtableIterator(controller,
                                                                       cfs,
                                                                       command,
                                                                       source.memtable,
                                                                       source.compact,
                                                                       source.visibleRowsByField,
                                                                       source.wordTerms,
                                                                       source.startPart,
                                                                       source.endPart,
                                                                       sharedKeys,
                                                                       multiMemtableExcluded,
                                                                       query,
                                                                       prepared,
                                                                       mergeRange,
                                                                       queryContext,
                                                                       softLimit,
                                                                       sortedCandidates);
        iterator.fillInitialBatch();
        if (iterator.hasBufferedRows())
            out.add(iterator);
        else
            FileUtils.closeQuietly(iterator);
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> merge(List<CloseableIterator<PrimaryKeyWithSortKey>> iterators, Orderer orderer)
    {
        if (iterators.isEmpty())
            return CloseableIterator.emptyIterator();
        return iterators.size() == 1 ? iterators.get(0) : MergeIterator.getNonReducingCloseable(iterators, orderer.getComparator());
    }

    /**
     * Scores the matches in a memtable index without frequencies, or the given rows, by their cells.
     */
    private static CloseableIterator<PrimaryKeyWithSortKey> scoreCells(ReadCommand command,
                                                                       MemtableIndex index,
                                                                       MultiColumnBM25Query query,
                                                                       MultiColumnBM25Query.Prepared prepared,
                                                                       AbstractBounds<PartitionPosition> mergeRange,
                                                                       QueryContext queryContext,
                                                                       @Nullable List<PrimaryKey> candidates)
    {
        KeyRangeIterator matches = null;
        if (candidates == null)
        {
            List<KeyRangeIterator> ofTerms = new ArrayList<>();
            for (int w = 0; w < prepared.fieldWordCount(0); w++)
            {
                for (WeightedTerm term : prepared.wordTerms(0, w))
                    ofTerms.add(index.search(queryContext, new Expression(query.context(0)).add(Operator.ANALYZER_MATCHES, term.term), mergeRange));
            }
            matches = KeyRangeUnionIterator.build(ofTerms);
        }
        try
        {
            Memtable memtable = index.getMemtable();
            AbstractAnalyzer[] docAnalyzers = prepared.createDocAnalyzers();
            List<PrimaryKeyWithSortKey> scored = new ArrayList<>();
            Iterator<? extends PrimaryKey> keys = matches == null ? candidates.iterator() : matches;
            while (keys.hasNext())
            {
                queryContext.checkpoint();
                PrimaryKey pk = keys.next();
                Partition partition = memtable.getPartition(pk.partitionKey());
                Row row = partition == null ? null : partition.getRow(pk.clustering());
                float score = row == null ? Float.NaN : prepared.scoreRow(pk.partitionKey(), row, command.nowInSec(), docAnalyzers);
                if (!Float.isNaN(score))
                    scored.add(new PrimaryKeyWithMultiColumnScore(query.context(0), query.contexts(), memtable, pk, score, prepared));
            }
            Collections.sort(scored);
            return CloseableIterator.wrap(scored.iterator());
        }
        finally
        {
            FileUtils.closeQuietly(matches);
        }
    }

    private static MultiColumnBM25Query.Prepared prepareWithExpansions(MultiColumnBM25Query query,
                                                                       QueryView[] views,
                                                                       long[] docCounts,
                                                                       long[] totalTermCounts,
                                                                       Map<ByteBuffer, Long>[] fieldTermDfs,
                                                                       QueryContext queryContext) throws IOException
    {
        Map<Form, PatternExpansions> expansions = new HashMap<>();
        for (Form form : query.patternForms())
            expansions.put(form, collectPatternExpansions(form, query, views, fieldTermDfs, queryContext));
        return query.prepare(docCounts, totalTermCounts, fieldTermDfs, expansions);
    }

    private static PatternExpansions collectPatternExpansions(Form form,
                                                              MultiColumnBM25Query query,
                                                              QueryView[] views,
                                                              Map<ByteBuffer, Long>[] fieldTermDfs,
                                                              QueryContext queryContext) throws IOException
    {
        StringPattern pattern = form.pattern();
        if (pattern.isOneString())
            return PatternExpansions.EMPTY;

        long fieldMask = form.fieldMask();
        int limit = query.maxExpansions(form.kind());
        int fieldCount = query.fieldCount();
        List<Words> sources = new ArrayList<>();
        List<V10DictionaryReader.CloseableWords> toClose = new ArrayList<>();
        List<Expansion> found;
        try
        {
            for (int f = 0; f < fieldCount; f++)
            {
                if ((fieldMask & (1L << f)) == 0L)
                    continue;
                QueryView view = views[f];
                for (MemtableIndex idx : view.memtableIndexes)
                {
                    if (idx instanceof CompactTextMemtableIndex)
                        ((CompactTextMemtableIndex) idx).addWordLists(sources, queryContext);
                    else if (idx instanceof TrieMemtableIndex)
                        ((TrieMemtableIndex) idx).addWordLists(sources, queryContext);
                }
                for (SSTableIndex idx : view.sstableIndexes)
                {
                    List<Segment> segments = idx.getSegments();
                    for (int s = 0; s < segments.size(); s++)
                    {
                        V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) segments.get(s).indexSearcher();
                        V10DictionaryReader.CloseableWords words = searcher.wordList(queryContext);
                        toClose.add(words);
                        sources.add(words);
                    }
                }
            }
            if (sources.isEmpty())
                return PatternExpansions.EMPTY;
            found = Expansions.best(pattern, sources, limit + 1);
        }
        finally
        {
            FileUtils.closeQuietly(toClose);
        }

        if (found.isEmpty())
            return PatternExpansions.EMPTY;

        boolean isCut = found.size() > limit;
        List<Expansion> chosen = isCut ? found.subList(0, limit) : found;

        if (Long.bitCount(fieldMask) == 1)
        {
            int onlyField = Long.numberOfTrailingZeros(fieldMask);
            Map<ByteBuffer, Long> dfs = fieldTermDfs[onlyField];
            for (int i = 0; i < chosen.size(); i++)
            {
                Expansion exp = chosen.get(i);
                dfs.putIfAbsent(ByteBuffer.wrap(exp.word), Long.valueOf(exp.documents));
            }
        }
        else
        {
            for (int f = 0; f < fieldCount; f++)
            {
                if ((fieldMask & (1L << f)) == 0L)
                    continue;
                Map<ByteBuffer, Long> dfs = fieldTermDfs[f];
                List<ByteBuffer> missing = null;
                for (int i = 0; i < chosen.size(); i++)
                {
                    ByteBuffer termBuf = ByteBuffer.wrap(chosen.get(i).word);
                    if (!dfs.containsKey(termBuf))
                    {
                        if (missing == null)
                            missing = new ArrayList<>(chosen.size());
                        missing.add(termBuf);
                    }
                }
                if (missing != null)
                    addFieldTermDfs(query.context(f), views[f], missing, dfs, queryContext);
            }
        }

        return new PatternExpansions(chosen, isCut);
    }

    private static void addFieldTermDfs(IndexContext context,
                                        QueryView view,
                                        List<ByteBuffer> terms,
                                        Map<ByteBuffer, Long> termDfs,
                                        QueryContext queryContext) throws IOException
    {
        int count = terms.size();
        List<Expression> expressions = new ArrayList<>(count);
        long[] totals = new long[count];
        for (int i = 0; i < count; i++)
            expressions.add(new Expression(context).add(Operator.ANALYZER_MATCHES, terms.get(i)));

        for (MemtableIndex index : view.memtableIndexes)
        {
            long rows = index.getRowCount();
            if (rows == 0L)
                continue;
            for (int i = 0; i < count; i++)
            {
                queryContext.checkpointPeriodically(i);
                totals[i] += Math.min(index.estimateMatchingRowsCount(expressions.get(i)), rows);
            }
        }

        for (SSTableIndex index : view.sstableIndexes)
        {
            long rows = index.getRowCount();
            if (rows == 0L)
                continue;
            List<Segment> segments = index.getSegments();
            long[] perSstable = new long[count];
            for (int s = 0; s < segments.size(); s++)
            {
                V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) segments.get(s).indexSearcher();
                long[] segCounts = searcher.countBatch(expressions, queryContext);
                for (int i = 0; i < count; i++)
                    perSstable[i] += segCounts[i];
            }
            for (int i = 0; i < count; i++)
                totals[i] += Math.min(perSstable[i], rows);
        }

        for (int i = 0; i < count; i++)
            termDfs.put(terms.get(i), Long.valueOf(totals[i]));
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
                                                                               Map<ByteBuffer, Long>[] fieldTermDfs,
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

        boolean needSharedRows = fieldCount > 1
                                 && (allSstables.size() >= 2 || (!allSstables.isEmpty() && !dirtyMemtables.isEmpty()));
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
            Map<PrimaryKey, RowAccumulator> dividedUpperBounds = new HashMap<>();
            List<ExcludedJaSstable> excludedJaSstables = new ArrayList<>();

            // 1. Score clean Format JA SSTables directly via V10MultiColumnBm25Scorer, skipping excluded
            //    rows before heap.offer and checking live memtable/shadowed-row rescore on top-K hits.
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
                    ExcludedJaSstable excluded = prepareExcludedJaSstable(sstable, fieldIndexes, sharedSnapshot, prepared, mergeRange);
                    if (excluded.hasAnySegment())
                        excludedJaSstables.add(excluded);
                }
            }

            // 2. Prepare fallback (TTL-bearing or non-JA) SSTables and dirty compact memtable sources.
            List<FallbackSstable> fallbackSources = new ArrayList<>(fallbackSstables.size());
            for (int i = 0; i < fallbackSstables.size(); i++)
            {
                SSTableReader sstable = fallbackSstables.get(i);
                SSTableIndex[] fieldIndexes = new SSTableIndex[fieldCount];
                for (int f = 0; f < fieldCount; f++)
                    fieldIndexes[f] = indexBySstable[f].get(sstable);
                fallbackSources.add(prepareFallbackSstable(fieldIndexes, prepared, mergeRange));
            }

            Set<PrimaryKey> memtableSharedKeys = sharedSnapshot == null
                                                 ? Collections.emptySet()
                                                 : sharedSnapshot.memtableSharedKeys();
            List<DirtyMemtableSource> memtableSources = new ArrayList<>(dirtyMemtables.size());
            for (int m = 0; m < dirtyMemtables.size(); m++)
            {
                Memtable memtable = dirtyMemtables.get(m);
                DirtyMemtableSource source = prepareDirtyMemtableSource(memtable,
                                                                        memtableIndexesByField.get(memtable),
                                                                        sharedSnapshot,
                                                                        query,
                                                                        prepared,
                                                                        mergeRange);
                if (source != null)
                    memtableSources.add(source);
            }

            // 3. Collect divided upper bounds word-outer, rarest-first, gating creation to pigeonhole seed words.
            MemtableOverlap memtableOverlap = dirtyMemtables.size() > 1
                                              ? new MemtableOverlap(dirtyMemtables, cfs.metadata().hasClustering(), maxDividedCandidates)
                                              : null;
            if (!collectDividedCandidates(excludedJaSstables,
                                          fallbackSources,
                                          memtableSources,
                                          memtableOverlap,
                                          sharedSnapshot,
                                          memtableSharedKeys,
                                          query,
                                          prepared,
                                          fieldTermDfs,
                                          mergeRange,
                                          queryContext,
                                          sortedCandidates,
                                          candidateSet,
                                          maxDividedCandidates,
                                          dividedUpperBounds))
            {
                return null;
            }

            // 4. Score clean rows of each dirty memtable directly from CompactTextMemtableIndex. A clean match has
            //    a seed word, so step 3 has classified it.
            Set<PrimaryKey> multiMemtableExcluded = memtableOverlap == null ? Collections.emptySet() : memtableOverlap.excluded;
            for (int m = 0; m < memtableSources.size(); m++)
            {
                addMemtableRows(controller,
                                cfs,
                                command,
                                memtableSources.get(m),
                                memtableSharedKeys,
                                multiMemtableExcluded,
                                query,
                                prepared,
                                mergeRange,
                                queryContext,
                                softLimit,
                                sortedCandidates,
                                cleanIterators);
            }

            // Build upper-bound max-heap for divided/TTL rows that can reach minimumShouldMatch.
            PriorityQueue<DividedCandidate> dividedHeap = buildDividedHeap(dividedUpperBounds);

            CloseableIterator<PrimaryKeyWithSortKey> cleanMerged = merge(cleanIterators, orderer);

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
            if (!hasDirectScores(index))
                return false;
        }
        return hasAnyIndex;
    }

    private static boolean hasDirectScores(SSTableIndex index)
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
        return true;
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

        boolean perFieldMode = prepared.isPerFieldMode();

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
            FieldPosting[][] wordPostings = null;
            FieldPosting[][][] fieldWordPostings = null;
            boolean[] fieldUsed = new boolean[fieldCount];
            DocLengthsReader[] docLengthsReaders = new DocLengthsReader[fieldCount];
            int[] fieldRowShifts = new int[fieldCount];
            PrimaryKeyMap pkm = null;
            V10MultiColumnBm25Scorer.RowExclusion exclusion = null;
            CloseableIterator<PrimaryKeyWithSortKey> scored = null;
            boolean handedOff = false;
            try
            {
                if (perFieldMode)
                {
                    fieldWordPostings = new FieldPosting[fieldCount][][];
                    for (int f = 0; f < fieldCount; f++)
                    {
                        if (activeSegs[f] == null || !prepared.isFieldMatchable(f))
                            continue;
                        fieldWordPostings[f] = openWordPostings(prepared, activeSegs, f, f + 1, prepared.fieldMinimumShouldMatch(f), openedPostings, queryContext);
                        fieldUsed[f] = fieldWordPostings[f] != null;
                    }
                }
                else
                {
                    wordPostings = openWordPostings(prepared, activeSegs, 0, fieldCount, prepared.minimumShouldMatch(), openedPostings, queryContext);
                    for (int w = 0; wordPostings != null && w < wordPostings.length; w++)
                    {
                        for (int i = 0; wordPostings[w] != null && i < wordPostings[w].length; i++)
                            fieldUsed[wordPostings[w][i].fieldIndex] = true;
                    }
                }
                if (openedPostings.isEmpty())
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

                boolean sstableNeedsTombstoneRescore = fieldCount > 1
                                                       && sstable.mayHaveTombstones()
                                                       && (cfs.metadata().enforceStrictLiveness()
                                                           || anyFieldSegmentMayHaveShadowedRows(activeSegs));
                if (hasSharedExclusions || !dirtyMemtables.isEmpty() || sstableNeedsTombstoneRescore)
                {
                    exclusion = new SstableRowExclusion(controller,
                                                        cfs,
                                                        command,
                                                        consistentView,
                                                        sstable,
                                                        hasSharedExclusions ? sharedSnapshot : null,
                                                        dirtyMemtables,
                                                        sstableNeedsTombstoneRescore,
                                                        query,
                                                        prepared,
                                                        executionController);
                }

                scored = perFieldMode
                         ? V10MultiColumnBm25Scorer.scorePerField(sstable.descriptor.id,
                                                                  pkm,
                                                                  query.contexts(),
                                                                  rangeStart,
                                                                  rangeMaxRelRow,
                                                                  docLengthsReaders,
                                                                  fieldRowShifts,
                                                                  fieldWordPostings,
                                                                  prepared,
                                                                  queryContext,
                                                                  effectiveLimit,
                                                                  filter,
                                                                  exclusion,
                                                                  null)
                         : V10MultiColumnBm25Scorer.score(sstable.descriptor.id,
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
                    FileUtils.closeQuietly(openedPostings);
                    for (int f = 0; f < docLengthsReaders.length; f++)
                        FileUtils.closeQuietly(docLengthsReaders[f]);
                    FileUtils.closeQuietly(exclusion);
                    FileUtils.closeQuietly(pkm);
                }
            }
        }
    }

    /**
     * Opens the postings of the words in the fields from {@code fromField} to before {@code toField}.
     *
     * @param opened gets all postings that are left open
     * @return by word, {@code null} for one without postings, or {@code null} if fewer than {@code minimum} have some
     */
    @Nullable
    private static FieldPosting[][] openWordPostings(MultiColumnBM25Query.Prepared prepared,
                                                     Segment[] segments,
                                                     int fromField,
                                                     int toField,
                                                     int minimum,
                                                     List<PostingList> opened,
                                                     QueryContext queryContext) throws IOException
    {
        int alreadyOpened = opened.size();
        int wordCount = prepared.fieldWordCount(fromField);
        FieldPosting[][] wordPostings = new FieldPosting[wordCount][];
        // Words that can still match, as often as they are in the query
        int possibleWords = prepared.typedWordCount(fromField);
        for (int w = 0; w < wordCount && possibleWords >= minimum; w++)
        {
            List<FieldPosting> ofWord = new ArrayList<>();
            for (int f = fromField; f < toField; f++)
            {
                if (segments[f] == null)
                    continue;
                V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) segments[f].indexSearcher();
                WeightedTerm[] terms = prepared.wordTerms(f, w);
                for (int t = 0; t < terms.length; t++)
                {
                    queryContext.checkpoint();
                    WeightedTerm wt = terms[t];
                    PostingList postings = searcher.openBM25TermPostings(wt.term, queryContext);
                    if (postings == null)
                        continue;
                    opened.add(postings);
                    if (postings.isEmpty())
                        FileUtils.closeQuietly(opened.remove(opened.size() - 1));
                    else
                        ofWord.add(new FieldPosting(f, postings, wt.weight));
                }
            }
            if (ofWord.isEmpty())
                possibleWords -= prepared.wordMultiplicity(w, fromField);
            else
                wordPostings[w] = ofWord.toArray(new FieldPosting[0]);
        }
        if (possibleWords >= minimum)
            return wordPostings;

        List<PostingList> unused = opened.subList(alreadyOpened, opened.size());
        FileUtils.closeQuietly(unused);
        unused.clear();
        return null;
    }

    private static boolean anyFieldSegmentMayHaveShadowedRows(Segment[] activeSegs)
    {
        for (int f = 0; f < activeSegs.length; f++)
        {
            Segment seg = activeSegs[f];
            if (seg != null && !((V10LiteralIndexSearcher) seg.indexSearcher()).hasNoShadowedRows())
                return true;
        }
        return false;
    }

    private static final class ExcludedJaSstable
    {
        final SSTableReader sstable;
        final List<Segment>[] fieldSegments;

        ExcludedJaSstable(SSTableReader sstable, List<Segment>[] fieldSegments)
        {
            this.sstable = sstable;
            this.fieldSegments = fieldSegments;
        }

        boolean hasAnySegment()
        {
            for (int f = 0; f < fieldSegments.length; f++)
            {
                if (!fieldSegments[f].isEmpty())
                    return true;
            }
            return false;
        }
    }

    private static final class FallbackSstable
    {
        final SSTableIndex[] fieldIndexes;
        final boolean[] fieldAllV10;
        final List<Segment>[] fieldSegments;

        FallbackSstable(SSTableIndex[] fieldIndexes, boolean[] fieldAllV10, List<Segment>[] fieldSegments)
        {
            this.fieldIndexes = fieldIndexes;
            this.fieldAllV10 = fieldAllV10;
            this.fieldSegments = fieldSegments;
        }
    }

    private static final class DirtyMemtableSource
    {
        final Memtable memtable;
        final CompactTextMemtableIndex[] compact;
        final int[][] visibleRowsByField;
        final WeightedTerm[][][] wordTerms;
        final int startPart;
        final int endPart;

        DirtyMemtableSource(Memtable memtable,
                            CompactTextMemtableIndex[] compact,
                            int[][] visibleRowsByField,
                            WeightedTerm[][][] wordTerms,
                            int startPart,
                            int endPart)
        {
            this.memtable = memtable;
            this.compact = compact;
            this.visibleRowsByField = visibleRowsByField;
            this.wordTerms = wordTerms;
            this.startPart = startPart;
            this.endPart = endPart;
        }
    }

    /**
     * Collects intersecting segments with at least one excluded row ID for one Format JA SSTable.
     */
    @SuppressWarnings("unchecked")
    private static ExcludedJaSstable prepareExcludedJaSstable(SSTableReader sstable,
                                                              SSTableIndex[] fieldIndexes,
                                                              SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                              MultiColumnBM25Query.Prepared prepared,
                                                              AbstractBounds<PartitionPosition> mergeRange) throws IOException
    {
        int fieldCount = fieldIndexes.length;
        List<Segment>[] fieldSegments = new List[fieldCount];
        for (int f = 0; f < fieldCount; f++)
            fieldSegments[f] = Collections.emptyList();

        for (int f = 0; f < fieldCount; f++)
        {
            SSTableIndex idx = fieldIndexes[f];
            if (idx == null || !prepared.isFieldMatchable(f))
                continue;
            List<Segment> segs = idx.getSegments();
            List<Segment> active = null;
            // The cursor only moves forward, and the segments of each field start again from the first rows.
            try (SharedRows.RowList probe = sharedSnapshot.openExclusions(sstable))
            {
                if (probe == null)
                    break;
                for (int s = 0; s < segs.size(); s++)
                {
                    Segment seg = segs.get(s);
                    if (!seg.intersects(mergeRange))
                        continue;
                    int firstEx = probe.firstFrom((int) seg.metadata.minSSTableRowId);
                    if (firstEx == DocIdSetIterator.NO_MORE_DOCS || firstEx > seg.metadata.maxSSTableRowId)
                        continue;
                    if (active == null)
                        active = new ArrayList<>(segs.size());
                    active.add(seg);
                }
            }
            if (active != null)
                fieldSegments[f] = active;
        }
        return new ExcludedJaSstable(sstable, fieldSegments);
    }

    @SuppressWarnings("unchecked")
    private static FallbackSstable prepareFallbackSstable(SSTableIndex[] fieldIndexes,
                                                          MultiColumnBM25Query.Prepared prepared,
                                                          AbstractBounds<PartitionPosition> mergeRange)
    {
        int fieldCount = fieldIndexes.length;
        boolean[] fieldAllV10 = new boolean[fieldCount];
        List<Segment>[] fieldSegments = new List[fieldCount];
        for (int f = 0; f < fieldCount; f++)
        {
            SSTableIndex idx = fieldIndexes[f];
            if (idx == null || !prepared.isFieldMatchable(f))
            {
                fieldSegments[f] = Collections.emptyList();
                continue;
            }
            List<Segment> segs = idx.getSegments();
            boolean allV10 = idx.getVersion().onOrAfter(Version.JA) && !idx.hasTruncatedTerms();
            List<Segment> intersecting = new ArrayList<>(segs.size());
            for (int s = 0; s < segs.size(); s++)
            {
                Segment seg = segs.get(s);
                if (!seg.intersects(mergeRange))
                    continue;
                intersecting.add(seg);
                if (allV10
                    && (seg.metadata.totalTermCount == INVALID_TOTAL_TERM_COUNT
                        || !(seg.indexSearcher() instanceof V10LiteralIndexSearcher)
                        || ((V10LiteralIndexSearcher) seg.indexSearcher()).hasTruncatedTerms()))
                {
                    allV10 = false;
                }
            }
            fieldAllV10[f] = allV10;
            fieldSegments[f] = intersecting;
        }
        return new FallbackSstable(fieldIndexes, fieldAllV10, fieldSegments);
    }

    @Nullable
    private static DirtyMemtableSource prepareDirtyMemtableSource(Memtable memtable,
                                                                  MemtableIndex[] fieldIndexes,
                                                                  @Nullable SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                                  MultiColumnBM25Query query,
                                                                  MultiColumnBM25Query.Prepared prepared,
                                                                  AbstractBounds<PartitionPosition> mergeRange)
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
            return null;

        int[] partBounds = firstCompact.partRange(mergeRange);
        WeightedTerm[][][] wordTerms = new WeightedTerm[fieldCount][][];
        for (int f = 0; f < fieldCount; f++)
        {
            int wordCount = prepared.fieldWordCount(f);
            wordTerms[f] = new WeightedTerm[wordCount][];
            for (int w = 0; w < wordCount; w++)
                wordTerms[f][w] = prepared.wordTerms(f, w);
        }
        return new DirtyMemtableSource(memtable, compact, visibleRowsByField, wordTerms, partBounds[0], partBounds[1]);
    }

    /**
     * Collects upper-bound candidates for divided and fallback rows in rarest-word-first order across
     * all sources. A word only creates new candidates while it and the later ones are enough words. Returns {@code false}
     * if there are more than {@code maxDividedCandidates} candidates or classified memtable rows, or a concurrent write made the classification of a row ambiguous.
     */
    private static boolean collectDividedCandidates(List<ExcludedJaSstable> excludedJaSstables,
                                                    List<FallbackSstable> fallbackSources,
                                                    List<DirtyMemtableSource> memtableSources,
                                                    @Nullable MemtableOverlap memtableOverlap,
                                                    @Nullable SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                    Set<PrimaryKey> memtableSharedKeys,
                                                    MultiColumnBM25Query query,
                                                    MultiColumnBM25Query.Prepared prepared,
                                                    Map<ByteBuffer, Long>[] fieldTermDfs,
                                                    AbstractBounds<PartitionPosition> mergeRange,
                                                    QueryContext queryContext,
                                                    @Nullable List<PrimaryKey> sortedAllowedKeys,
                                                    @Nullable Set<PrimaryKey> candidateSet,
                                                    int maxDividedCandidates,
                                                    Map<PrimaryKey, RowAccumulator> dividedUpperBounds) throws IOException
    {
        boolean hasMemtableDivided = !memtableSources.isEmpty() && (!memtableSharedKeys.isEmpty() || memtableOverlap != null);
        if (excludedJaSstables.isEmpty() && fallbackSources.isEmpty() && !hasMemtableDivided)
            return true;

        List<DirtyMemtableSource> dividedMemtables = hasMemtableDivided ? memtableSources : Collections.emptyList();
        int fieldCount = query.fieldCount();

        if (!prepared.isPerFieldMode())
        {
            int wordCount = query.wordCount();
            int minimum = prepared.minimumShouldMatch();
            long[] wordDfs = new long[wordCount];
            for (int w = 0; w < wordCount; w++)
            {
                long df = 0L;
                for (int f = 0; f < fieldCount; f++)
                {
                    WeightedTerm[] terms = prepared.wordTerms(f, w);
                    Map<ByteBuffer, Long> dfs = fieldTermDfs[f];
                    for (int t = 0; t < terms.length; t++)
                    {
                        Long termDf = dfs.get(terms[t].term);
                        if (termDf != null)
                            df += termDf.longValue();
                    }
                }
                wordDfs[w] = df;
            }
            int[] wordOrder = byAscendingEstimate(wordDfs);
            // The words that are left, as often as they are in the query. A row without a word so far needs enough of them.
            int remainingWords = query.typedWordCount(0);
            for (int ord = 0; ord < wordCount; ord++)
            {
                boolean createAllowed = remainingWords >= minimum;
                if (!createAllowed && dividedUpperBounds.isEmpty())
                    break;
                int w = wordOrder[ord];
                if (!collectDividedWordAcrossSources(w,
                                                     0,
                                                     fieldCount,
                                                     createAllowed,
                                                     excludedJaSstables,
                                                     fallbackSources,
                                                     dividedMemtables,
                                                     memtableOverlap,
                                                     sharedSnapshot,
                                                     memtableSharedKeys,
                                                     query,
                                                     prepared,
                                                     mergeRange,
                                                     queryContext,
                                                     sortedAllowedKeys,
                                                     candidateSet,
                                                     maxDividedCandidates,
                                                     dividedUpperBounds))
                {
                    return false;
                }
                remainingWords -= query.multiplicity(0, w);
                if (!createAllowed && remainingWords > 0 && !dividedUpperBounds.isEmpty())
                {
                    int neededSoFar = minimum - remainingWords;
                    Iterator<Map.Entry<PrimaryKey, RowAccumulator>> it = dividedUpperBounds.entrySet().iterator();
                    while (it.hasNext())
                    {
                        if (it.next().getValue().matchedWordCount() < neededSoFar)
                            it.remove();
                    }
                }
            }
            return true;
        }

        for (int f = 0; f < fieldCount; f++)
        {
            if (!prepared.isFieldMatchable(f))
                continue;
            int wordCount = prepared.fieldWordCount(f);
            int minimum = prepared.fieldMinimumShouldMatch(f);
            long[] wordDfs = new long[wordCount];
            Map<ByteBuffer, Long> dfs = fieldTermDfs[f];
            for (int w = 0; w < wordCount; w++)
            {
                long df = 0L;
                WeightedTerm[] terms = prepared.wordTerms(f, w);
                for (int t = 0; t < terms.length; t++)
                {
                    Long termDf = dfs.get(terms[t].term);
                    if (termDf != null)
                        df += termDf.longValue();
                }
                wordDfs[w] = df;
            }
            int[] wordOrder = byAscendingEstimate(wordDfs);
            int remainingWords = query.typedWordCount(f);
            for (int ord = 0; ord < wordCount; ord++)
            {
                boolean createAllowed = remainingWords >= minimum;
                if (!createAllowed && !anyCandidateCanMatchField(dividedUpperBounds, f, minimum - remainingWords))
                    break;
                int w = wordOrder[ord];
                if (!collectDividedWordAcrossSources(w,
                                                     f,
                                                     f + 1,
                                                     createAllowed,
                                                     excludedJaSstables,
                                                     fallbackSources,
                                                     dividedMemtables,
                                                     memtableOverlap,
                                                     sharedSnapshot,
                                                     memtableSharedKeys,
                                                     query,
                                                     prepared,
                                                     mergeRange,
                                                     queryContext,
                                                     sortedAllowedKeys,
                                                     candidateSet,
                                                     maxDividedCandidates,
                                                     dividedUpperBounds))
                {
                    return false;
                }
                remainingWords -= query.multiplicity(f, w);
                int neededSoFar = minimum - remainingWords;
                if (neededSoFar > 0)
                {
                    Iterator<Map.Entry<PrimaryKey, RowAccumulator>> it = dividedUpperBounds.entrySet().iterator();
                    while (it.hasNext())
                    {
                        RowAccumulator acc = it.next().getValue();
                        if (acc.matchedFieldWordCount(f) < neededSoFar && !acc.hasMatchedFieldBefore(f))
                            it.remove();
                    }
                }
            }
        }
        return true;
    }

    private static boolean anyCandidateCanMatchField(Map<PrimaryKey, RowAccumulator> dividedUpperBounds,
                                                     int fieldIndex,
                                                     int neededSoFar)
    {
        if (dividedUpperBounds.isEmpty())
            return false;
        if (neededSoFar <= 0)
            return true;
        for (RowAccumulator acc : dividedUpperBounds.values())
        {
            if (acc.matchedFieldWordCount(fieldIndex) >= neededSoFar)
                return true;
        }
        return false;
    }

    private static boolean collectDividedWordAcrossSources(int wordIndex,
                                                           int fromField,
                                                           int toField,
                                                           boolean createAllowed,
                                                           List<ExcludedJaSstable> excludedJaSstables,
                                                           List<FallbackSstable> fallbackSources,
                                                           List<DirtyMemtableSource> dividedMemtables,
                                                           @Nullable MemtableOverlap memtableOverlap,
                                                           @Nullable SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                           Set<PrimaryKey> memtableSharedKeys,
                                                           MultiColumnBM25Query query,
                                                           MultiColumnBM25Query.Prepared prepared,
                                                           AbstractBounds<PartitionPosition> mergeRange,
                                                           QueryContext queryContext,
                                                           @Nullable List<PrimaryKey> sortedAllowedKeys,
                                                           @Nullable Set<PrimaryKey> candidateSet,
                                                           int maxDividedCandidates,
                                                           Map<PrimaryKey, RowAccumulator> dividedUpperBounds) throws IOException
    {
        boolean[] overflow = new boolean[]{ false };

        for (int i = 0; i < excludedJaSstables.size(); i++)
        {
            if (!collectSstableDividedWord(excludedJaSstables.get(i),
                                           wordIndex,
                                           fromField,
                                           toField,
                                           createAllowed,
                                           sharedSnapshot,
                                           query,
                                           prepared,
                                           mergeRange,
                                           queryContext,
                                           candidateSet,
                                           maxDividedCandidates,
                                           dividedUpperBounds,
                                           overflow))
            {
                return false;
            }
        }

        for (int i = 0; i < fallbackSources.size(); i++)
        {
            if (!collectFallbackSstableWord(fallbackSources.get(i),
                                            wordIndex,
                                            fromField,
                                            toField,
                                            createAllowed,
                                            query,
                                            prepared,
                                            mergeRange,
                                            queryContext,
                                            candidateSet,
                                            maxDividedCandidates,
                                            dividedUpperBounds,
                                            overflow))
            {
                return false;
            }
        }

        for (int m = 0; m < dividedMemtables.size(); m++)
        {
            if (!collectMemtableDividedWord(dividedMemtables.get(m),
                                            memtableOverlap,
                                            memtableSharedKeys,
                                            wordIndex,
                                            fromField,
                                            toField,
                                            createAllowed,
                                            prepared,
                                            mergeRange,
                                            queryContext,
                                            sortedAllowedKeys,
                                            maxDividedCandidates,
                                            dividedUpperBounds,
                                            overflow))
            {
                return false;
            }
        }
        return true;
    }

    /**
     * Intersects one Format JA SSTable's excluded row IDs with postings of {@code wordIndex} via
     * leapfrog advance, creating new entries only when {@code createAllowed} is true.
     */
    private static boolean collectSstableDividedWord(ExcludedJaSstable source,
                                                     int wordIndex,
                                                     int fromField,
                                                     int toField,
                                                     boolean createAllowed,
                                                     SaiSharedRows.QuerySnapshot sharedSnapshot,
                                                     MultiColumnBM25Query query,
                                                     MultiColumnBM25Query.Prepared prepared,
                                                     AbstractBounds<PartitionPosition> mergeRange,
                                                     QueryContext queryContext,
                                                     @Nullable Set<PrimaryKey> candidateSet,
                                                     int maxDividedCandidates,
                                                     Map<PrimaryKey, RowAccumulator> dividedUpperBounds,
                                                     boolean[] overflow) throws IOException
    {
        for (int f = fromField; f < toField; f++)
        {
            List<Segment> segs = source.fieldSegments[f];
            if (segs.isEmpty())
                continue;
            WeightedTerm[] terms = prepared.wordTerms(f, wordIndex);
            if (terms.length == 0)
                continue;

            for (int s = 0; s < segs.size(); s++)
            {
                Segment seg = segs.get(s);
                long minRow = seg.metadata.minSSTableRowId;
                long maxRow = seg.metadata.maxSSTableRowId;
                long segOffset = seg.metadata.segmentRowIdOffset;
                V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) seg.indexSearcher();

                for (int t = 0; t < terms.length; t++)
                {
                    queryContext.checkpoint();
                    WeightedTerm wt = terms[t];
                    try (PostingList pl = searcher.openBM25TermPostings(wt.term, queryContext);
                         SharedRows.RowList ex = sharedSnapshot.openExclusions(source.sstable))
                    {
                        if (pl == null || ex == null)
                            continue;
                        int exRow = ex.firstFrom((int) minRow);
                        if (exRow == DocIdSetIterator.NO_MORE_DOCS || exRow > maxRow)
                            continue;

                        try (PrimaryKeyMap pkm = seg.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                             DocLengthsReader docLengths = searcher.openDocLengthsReader())
                        {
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
                                        RowAccumulator accumulator = dividedRow(dividedUpperBounds,
                                                                                pk,
                                                                                prepared,
                                                                                maxDividedCandidates,
                                                                                createAllowed,
                                                                                overflow);
                                        if (overflow[0])
                                            return false;
                                        if (accumulator != null)
                                            accumulator.add(f, wordIndex, wt.weight, pl.frequency(), docLengths.get(localHit));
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
        return true;
    }

    /**
     * Collects upper-bound candidates for {@code wordIndex} from a TTL-bearing or non-JA SSTable.
     */
    private static boolean collectFallbackSstableWord(FallbackSstable source,
                                                      int wordIndex,
                                                      int fromField,
                                                      int toField,
                                                      boolean createAllowed,
                                                      MultiColumnBM25Query query,
                                                      MultiColumnBM25Query.Prepared prepared,
                                                      AbstractBounds<PartitionPosition> mergeRange,
                                                      QueryContext queryContext,
                                                      @Nullable Set<PrimaryKey> candidateSet,
                                                      int maxDividedCandidates,
                                                      Map<PrimaryKey, RowAccumulator> dividedUpperBounds,
                                                      boolean[] overflow) throws IOException
    {
        for (int f = fromField; f < toField; f++)
        {
            SSTableIndex idx = source.fieldIndexes[f];
            if (idx == null || !prepared.isFieldMatchable(f))
                continue;
            WeightedTerm[] terms = prepared.wordTerms(f, wordIndex);
            if (terms.length == 0)
                continue;

            if (source.fieldAllV10[f])
            {
                List<Segment> segs = source.fieldSegments[f];
                for (int s = 0; s < segs.size(); s++)
                {
                    Segment seg = segs.get(s);
                    long segOffset = seg.metadata.segmentRowIdOffset;
                    V10LiteralIndexSearcher searcher = (V10LiteralIndexSearcher) seg.indexSearcher();
                    for (int t = 0; t < terms.length; t++)
                    {
                        queryContext.checkpoint();
                        WeightedTerm wt = terms[t];
                        try (PostingList pl = searcher.openBM25TermPostings(wt.term, queryContext))
                        {
                            if (pl == null)
                                continue;
                            try (PrimaryKeyMap pkm = seg.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
                                 DocLengthsReader docLengths = searcher.openDocLengthsReader())
                            {
                                int steps = 0;
                                for (long localHit = pl.nextPosting(); localHit != PostingList.END_OF_STREAM; localHit = pl.nextPosting())
                                {
                                    queryContext.checkpointPeriodically(++steps);
                                    PrimaryKey pk = pkm.primaryKeyFromRowId(localHit + segOffset);
                                    if (!mergeRange.contains(pk.partitionKey()))
                                        continue;
                                    if (candidateSet != null && !candidateSet.contains(pk))
                                        continue;
                                    RowAccumulator accumulator = dividedRow(dividedUpperBounds,
                                                                            pk,
                                                                            prepared,
                                                                            maxDividedCandidates,
                                                                            createAllowed,
                                                                            overflow);
                                    if (overflow[0])
                                        return false;
                                    if (accumulator != null)
                                        accumulator.add(f, wordIndex, wt.weight, pl.frequency(), docLengths.get((int) localHit));
                                }
                            }
                        }
                    }
                }
            }
            else
            {
                IndexContext ctx = query.context(f);
                for (int t = 0; t < terms.length; t++)
                {
                    Expression expr = new Expression(ctx).add(Operator.ANALYZER_MATCHES, terms[t].term);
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
                            RowAccumulator accumulator = dividedRow(dividedUpperBounds,
                                                                    pk,
                                                                    prepared,
                                                                    maxDividedCandidates,
                                                                    createAllowed,
                                                                    overflow);
                            if (overflow[0])
                                return false;
                            if (accumulator != null)
                                accumulator.addUpperBound(f, wordIndex);
                        }
                    }
                }
            }
        }
        return true;
    }

    private static boolean collectMemtableDividedWord(DirtyMemtableSource source,
                                                      @Nullable MemtableOverlap memtableOverlap,
                                                      Set<PrimaryKey> memtableSharedKeys,
                                                      int wordIndex,
                                                      int fromField,
                                                      int toField,
                                                      boolean createAllowed,
                                                      MultiColumnBM25Query.Prepared prepared,
                                                      AbstractBounds<PartitionPosition> mergeRange,
                                                      QueryContext queryContext,
                                                      @Nullable List<PrimaryKey> sortedAllowedKeys,
                                                      int maxDividedCandidates,
                                                      Map<PrimaryKey, RowAccumulator> dividedUpperBounds,
                                                      boolean[] overflow)
    {
        for (int p = source.startPart; p <= source.endPart && !overflow[0]; p++)
        {
            for (int f = fromField; f < toField && !overflow[0]; f++)
            {
                CompactTextMemtableIndex idx = source.compact[f];
                if (idx == null || !prepared.isFieldMatchable(f))
                    continue;
                int vis = source.visibleRowsByField[f][p];
                if (vis <= 0)
                    continue;
                final int fieldIdx = f;
                WeightedTerm[] terms = source.wordTerms[f][wordIndex];
                for (int t = 0; t < terms.length && !overflow[0]; t++)
                {
                    WeightedTerm wt = terms[t];
                    idx.forEachPartTermMatch(p, vis, queryContext, wt.bytes, mergeRange, sortedAllowedKeys, (pk, tf, docLen) -> {
                        if (overflow[0])
                            return;
                        RowAccumulator accumulator = dividedUpperBounds.get(pk);
                        if (accumulator == null)
                        {
                            if (!createAllowed)
                                return;
                            boolean isShared = memtableSharedKeys.contains(pk)
                                               || (memtableOverlap != null && memtableOverlap.isExcluded(pk, source.memtable, overflow));
                            if (!isShared)
                                return;
                            accumulator = dividedRow(dividedUpperBounds, pk, prepared, maxDividedCandidates, true, overflow);
                            if (accumulator == null)
                                return;
                        }
                        accumulator.add(fieldIdx, wordIndex, wt.weight, tf, docLen);
                    });
                }
            }
        }
        return !overflow[0];
    }

    /**
     * @return the existing accumulator, a newly created one when {@code createAllowed} and under the cap,
     *         or {@code null} when creation is disallowed or the cap is exceeded (setting {@code overflow[0]})
     */
    @Nullable
    private static RowAccumulator dividedRow(Map<PrimaryKey, RowAccumulator> dividedUpperBounds,
                                             PrimaryKey pk,
                                             MultiColumnBM25Query.Prepared prepared,
                                             int maxDividedCandidates,
                                             boolean createAllowed,
                                             boolean[] overflow)
    {
        RowAccumulator accumulator = dividedUpperBounds.get(pk);
        if (accumulator != null)
            return accumulator;
        if (!createAllowed)
            return null;
        if (dividedUpperBounds.size() >= maxDividedCandidates)
        {
            overflow[0] = true;
            return null;
        }
        accumulator = new RowAccumulator(prepared);
        dividedUpperBounds.put(pk, accumulator);
        return accumulator;
    }

    private static int[] byAscendingEstimate(long[] wordEst)
    {
        int[] wordOrder = new int[wordEst.length];
        for (int w = 0; w < wordEst.length; w++)
        {
            int j = w - 1;
            while (j >= 0 && wordEst[wordOrder[j]] > wordEst[w])
            {
                wordOrder[j + 1] = wordOrder[j];
                j--;
            }
            wordOrder[j + 1] = w;
        }
        return wordOrder;
    }

    /**
     * Which rows are in more than one dirty memtable. Each row is looked up once per query, so that a concurrent write
     * can't move it between the divided and the clean rows.
     */
    private static final class MemtableOverlap
    {
        private final List<Memtable> dirtyMemtables;
        private final boolean hasClustering;
        private final int maxRows;
        private final Map<PrimaryKey, Memtable> onlyMemtable = new HashMap<>();
        final Set<PrimaryKey> excluded = new HashSet<>();

        MemtableOverlap(List<Memtable> dirtyMemtables, boolean hasClustering, int maxRows)
        {
            this.dirtyMemtables = dirtyMemtables;
            this.hasClustering = hasClustering;
            this.maxRows = maxRows;
        }

        /**
         * Sets {@code overflow[0]} if there are more than {@code maxRows} rows in only one memtable, or if the row was
         * found in {@code self} only after another memtable was taken as the only one that has it.
         */
        boolean isExcluded(PrimaryKey pk, Memtable self, boolean[] overflow)
        {
            if (excluded.contains(pk))
                return true;
            Memtable only = onlyMemtable.get(pk);
            if (only != null)
            {
                if (only != self)
                    overflow[0] = true;
                return false;
            }
            if (existsInOther(pk, self))
            {
                excluded.add(pk);
                return true;
            }
            if (onlyMemtable.size() >= maxRows)
                overflow[0] = true;
            else
                onlyMemtable.put(pk, self);
            return false;
        }

        private boolean existsInOther(PrimaryKey pk, Memtable self)
        {
            DecoratedKey dk = pk.partitionKey();
            Clustering<?> clustering = hasClustering ? pk.clustering() : Clustering.EMPTY;
            for (int i = 0; i < dirtyMemtables.size(); i++)
            {
                Memtable other = dirtyMemtables.get(i);
                if (other == self)
                    continue;
                Partition part = other.getPartition(dk);
                if (part != null && (!part.partitionLevelDeletion().isLive() || part.getRow(clustering) != null))
                    return true;
            }
            return false;
        }
    }

    private static PriorityQueue<DividedCandidate> buildDividedHeap(Map<PrimaryKey, RowAccumulator> dividedUpperBounds)
    {
        PriorityQueue<DividedCandidate> heap = new PriorityQueue<>(Math.max(1, dividedUpperBounds.size()), DividedCandidate.BEST_FIRST);
        for (Map.Entry<PrimaryKey, RowAccumulator> entry : dividedUpperBounds.entrySet())
        {
            float upper = entry.getValue().score();
            if (!Float.isNaN(upper))
                heap.offer(new DividedCandidate(entry.getKey(), upper));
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
        private final boolean sstableNeedsTombstoneRescore;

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
                            boolean sstableNeedsTombstoneRescore,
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
            this.sstableNeedsTombstoneRescore = sstableNeedsTombstoneRescore;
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
            return sstableNeedsTombstoneRescore || !dirtyMemtables.isEmpty();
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
            if (!touched && !sstableNeedsTombstoneRescore)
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
        private final QueryController controller;
        private final ColumnFamilyStore cfs;
        private final Memtable memtable;
        private final CompactTextMemtableIndex[] compact;
        private final int[][] visibleRowsByField;
        // By field and word
        private final WeightedTerm[][][] wordTerms;
        private final int startPart;
        private final int endPart;
        private final Set<PrimaryKey> excludedKeys;
        private final Set<PrimaryKey> multiMemtableExcluded;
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
        private final boolean scoresRowByRow;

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
                                WeightedTerm[][][] wordTerms,
                                int startPart,
                                int endPart,
                                Set<PrimaryKey> excludedKeys,
                                Set<PrimaryKey> multiMemtableExcluded,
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
            this.wordTerms = wordTerms;
            this.startPart = startPart;
            this.endPart = endPart;
            this.excludedKeys = excludedKeys;
            this.multiMemtableExcluded = multiMemtableExcluded;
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
            this.scoresRowByRow = contexts.size() == 1 && !query.hasAnyPattern();
            this.currentBatchK = Math.min(Math.max(softLimit, MIN_REFILL_BATCH), MAX_WAND_BATCH);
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
                currentBatchK = V10Bm25TopK.nextRefillBatchK(currentBatchK);
                runBatch(currentBatchK);
                if (batchPos >= batch.size())
                    return endOfData();
            }
            ScoredPrimaryKey entry = batch.get(batchPos++);
            ceilingScore = entry.score;
            ceilingKey = entry.primaryKey;
            hasCeiling = true;
            if (contexts.size() == 1)
                return new PrimaryKeyWithMultiColumnScore(primaryContext, contexts, memtable, entry.primaryKey, entry.score, prepared);
            return new PrimaryKeyWithMultiColumnScore(primaryContext, contexts, entry.primaryKey, entry.score, prepared);
        }

        private void runBatch(int batchK)
        {
            PriorityQueue<ScoredPrimaryKey> heap = new PriorityQueue<>(Math.min(batchK, 1024), ScoredPrimaryKey.WORST_FIRST);
            boolean truncated = false;
            for (int p = startPart; p <= endPart; p++)
            {
                queryContext.checkpoint();
                if (scoresRowByRow)
                {
                    truncated |= scoreRows(p, heap, batchK);
                    continue;
                }
                Map<PrimaryKey, RowAccumulator> rows = new HashMap<>();
                if (prepared.isPerFieldMode())
                {
                    for (int f = 0; f < compact.length; f++)
                    {
                        if (prepared.isFieldMatchable(f))
                            collectMatches(p, f, f + 1, prepared.fieldMinimumShouldMatch(f), rows);
                    }
                }
                else
                {
                    collectMatches(p, 0, compact.length, prepared.minimumShouldMatch(), rows);
                }

                for (Map.Entry<PrimaryKey, RowAccumulator> e : rows.entrySet())
                {
                    float score = e.getValue().score();
                    if (!Float.isNaN(score) && offerCandidate(e.getKey(), score, heap, batchK))
                        truncated = true;
                }
            }

            List<ScoredPrimaryKey> drained = new ArrayList<>(heap);
            drained.sort(ScoredPrimaryKey.COMPARATOR);
            batch = drained;
            batchPos = 0;
            exhausted = !truncated;
        }

        /**
         * Scores the matches of a search for whole words of one column.
         *
         * @return whether a row didn't fit in the heap
         */
        private boolean scoreRows(int p, PriorityQueue<ScoredPrimaryKey> heap, int batchK)
        {
            WeightedTerm[][] ofWords = wordTerms[0];
            List<WeightedTerm> terms = new ArrayList<>(ofWords.length);
            List<Integer> words = new ArrayList<>(ofWords.length);
            for (int w = 0; w < ofWords.length; w++)
            {
                for (int t = 0; t < ofWords[w].length; t++)
                {
                    terms.add(ofWords[w][t]);
                    words.add(Integer.valueOf(w));
                }
            }
            byte[][] termBytes = new byte[terms.size()][];
            for (int t = 0; t < termBytes.length; t++)
                termBytes[t] = terms.get(t).bytes;

            boolean[] truncated = new boolean[1];
            compact[0].forEachPartRowMatch(p, visibleRowsByField[0][p], queryContext, termBytes, prepared.fewestWords(0, prepared.minimumShouldMatch()), mergeRange, sortedAllowedKeys, (pk, tfs, docLen) -> {
                if (isExcludedFromClean(pk))
                    return;
                RowAccumulator accumulator = new RowAccumulator(prepared);
                for (int t = 0; t < tfs.length; t++)
                {
                    if (tfs[t] > 0)
                        accumulator.add(0, words.get(t).intValue(), terms.get(t).weight, tfs[t], docLen);
                }
                float score = accumulator.score();
                if (!Float.isNaN(score) && offerCandidate(pk, score, heap, batchK))
                    truncated[0] = true;
            });
            return truncated[0];
        }

        /**
         * Adds the matches of the words in the fields from {@code fromField} to before {@code toField}. If all words are
         * needed, only a match of the rarest one adds a new row.
         */
        private void collectMatches(int p, int fromField, int toField, int minimum, Map<PrimaryKey, RowAccumulator> rows)
        {
            int wordCount = prepared.fieldWordCount(fromField);
            long[] wordEst = new long[wordCount];
            for (int w = 0; w < wordCount; w++)
            {
                for (int f = fromField; f < toField; f++)
                {
                    for (int t = 0; compact[f] != null && t < wordTerms[f][w].length; t++)
                        wordEst[w] += compact[f].estimatePartTermCount(p, wordTerms[f][w][t].bytes);
                }
            }
            int[] wordOrder = byAscendingEstimate(wordEst);
            boolean isAnd = minimum == prepared.typedWordCount(fromField);
            if (isAnd && wordEst[wordOrder[0]] == 0L)
                return;

            for (int ord = 0; ord < wordCount; ord++)
            {
                final int w = wordOrder[ord];
                final boolean canCreate = !isAnd || ord == 0;
                if (!canCreate && rows.isEmpty())
                    return;
                for (int f = fromField; f < toField; f++)
                {
                    if (compact[f] == null || visibleRowsByField[f][p] <= 0)
                        continue;
                    final int fieldIdx = f;
                    WeightedTerm[] terms = wordTerms[f][w];
                    for (int t = 0; t < terms.length; t++)
                    {
                        WeightedTerm wt = terms[t];
                        compact[f].forEachPartTermMatch(p, visibleRowsByField[f][p], queryContext, wt.bytes, mergeRange, sortedAllowedKeys, (pk, tf, docLen) -> {
                            RowAccumulator accumulator = rows.get(pk);
                            if (accumulator == null)
                            {
                                if (!canCreate || isExcludedFromClean(pk))
                                    return;
                                accumulator = new RowAccumulator(prepared);
                                rows.put(pk, accumulator);
                            }
                            accumulator.add(fieldIdx, w, wt.weight, tf, docLen);
                        });
                    }
                }
            }
        }

        private boolean isExcludedFromClean(PrimaryKey pk)
        {
            return excludedKeys.contains(pk) || multiMemtableExcluded.contains(pk);
        }

        private boolean offerCandidate(PrimaryKey pk, float score, PriorityQueue<ScoredPrimaryKey> heap, int batchK)
        {
            if (!controller.selects(pk))
                return false;
            if (heap.size() >= batchK && ScoredPrimaryKey.COMPARATOR.compare(new ScoredPrimaryKey(pk, score), heap.peek()) >= 0)
                return true;
            // Verify liveness and recompute for deletions or expiring cells before ceiling check.
            float liveScore = verifyMemtableRowScore(pk, score);
            if (Float.isNaN(liveScore))
                return false;
            score = liveScore;
            if (hasCeiling && isAlreadyEmitted(score, pk))
                return false;
            if (heap.size() >= batchK && ScoredPrimaryKey.COMPARATOR.compare(new ScoredPrimaryKey(pk, score), heap.peek()) >= 0)
                return true;
            ScoredPrimaryKey entry = new ScoredPrimaryKey(pk, score);
            if (heap.size() < batchK)
            {
                heap.offer(entry);
                return false;
            }
            heap.poll();
            heap.offer(entry);
            return true;
        }

        private float verifyMemtableRowScore(PrimaryKey pk, float indexScore)
        {
            // The reader drops a row whose only cell is gone.
            if (contexts.size() == 1)
                return indexScore;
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
        private PrimaryKey lastReconciledKey;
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
                    DividedCandidate cand = dividedHeap.poll();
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
                else if (comparator.compare(clean, reconciled) < 0)
                {
                    winner = clean;
                    peekedClean = null;
                }
                else
                {
                    winner = reconciledHeap.poll();
                }

                if (lastReconciledKey != null && lastReconciledKey.equals(winner.primaryKey()))
                    continue;
                lastReconciledKey = winner.sourceTable() == null ? winner.primaryKey() : null;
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
     * Each pass retains at most {@code currentBatchK <= MAX_WAND_BATCH} candidates strictly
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
                                 ? MAX_WAND_BATCH
                                 : Math.min(Math.max(softLimit, MIN_REFILL_BATCH), MAX_WAND_BATCH);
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
                currentBatchK = V10Bm25TopK.nextRefillBatchK(currentBatchK);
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

            KeyRangeIterator candidateIterator = buildCandidateIterator(controller, query, prepared, queryContext);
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
                                                           MultiColumnBM25Query.Prepared prepared,
                                                           QueryContext queryContext)
    {
        if (!query.isPerFieldMode())
            return buildWordsIterator(controller, query, prepared, 0, query.fieldCount(), query.minimumShouldMatch(), queryContext);

        List<KeyRangeIterator> fieldIterators = new ArrayList<>(query.fieldCount());
        try
        {
            for (int f = 0; f < query.fieldCount(); f++)
            {
                if (query.isFieldMatchable(f))
                    addNonEmpty(fieldIterators, buildWordsIterator(controller, query, prepared, f, f + 1, query.fieldMinimumShouldMatch(f), queryContext));
            }
            return atLeast(1, fieldIterators, queryContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(fieldIterators);
            throw t;
        }
    }

    /**
     * @return the rows that can have {@code minimum} words in the fields from {@code fromField} to before {@code toField}
     */
    private static KeyRangeIterator buildWordsIterator(QueryController controller,
                                                       MultiColumnBM25Query query,
                                                       MultiColumnBM25Query.Prepared prepared,
                                                       int fromField,
                                                       int toField,
                                                       int minimum,
                                                       QueryContext queryContext)
    {
        List<KeyRangeIterator> wordIterators = new ArrayList<>();
        List<KeyRangeIterator> termIterators = new ArrayList<>();
        try
        {
            for (int w = 0; w < prepared.fieldWordCount(fromField); w++)
            {
                for (int f = fromField; f < toField; f++)
                {
                    WeightedTerm[] terms = prepared.wordTerms(f, w);
                    for (int t = 0; t < terms.length; t++)
                    {
                        Expression expr = new Expression(query.context(f)).add(Operator.ANALYZER_MATCHES, terms[t].term);
                        addNonEmpty(termIterators, controller.buildIterator(expr, Plan.DataScope.ALL));
                    }
                }
                if (termIterators.isEmpty())
                    continue;
                wordIterators.add(atLeast(1, termIterators, queryContext));
                termIterators = new ArrayList<>();
            }
            return atLeast(prepared.fewestWords(fromField, minimum), wordIterators, queryContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(termIterators);
            FileUtils.closeQuietly(wordIterators);
            throw t;
        }
    }

    private static void addNonEmpty(List<KeyRangeIterator> iterators, KeyRangeIterator iterator)
    {
        iterators.add(iterator);
        if (!iterator.hasNext())
            FileUtils.closeQuietly(iterators.remove(iterators.size() - 1));
    }

    /**
     * @return the keys that at least {@code minimum} of the iterators have. It closes the iterators
     */
    private static KeyRangeIterator atLeast(int minimum, List<KeyRangeIterator> iterators, QueryContext queryContext)
    {
        if (iterators.size() < minimum)
        {
            FileUtils.closeQuietly(iterators);
            return KeyRangeIterator.empty();
        }
        if (iterators.size() == 1)
            return iterators.get(0);
        if (minimum == iterators.size())
            return KeyRangeIntersectionIterator.builder(iterators).withTimeoutChecks(queryContext).build();
        if (minimum == 1)
            return KeyRangeUnionIterator.builder(iterators.size()).add(iterators).build();
        return new KeyRangeThresholdIterator(iterators, minimum, queryContext);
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
