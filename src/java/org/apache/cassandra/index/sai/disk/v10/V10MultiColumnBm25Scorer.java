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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.TopKHeap;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.utils.MultiColumnBM25Query;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithMultiColumnScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.MAX_WAND_BATCH;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.isAlreadyEmitted;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.nextRefillBatchK;

/**
 * Multi-column MaxScore and block-max top-K BM25 scorer for SAI format JA segments.
 * <p>
 * Computes exact {@link RankedText}-aligned scores across participating columns for
 * {@code best_fields_per_word}, {@code cross_fields}, {@code best_fields}, and {@code most_fields}
 * (including {@code tie_breaker}) while skipping coarse skip nodes, 128-row posting blocks,
 * non-essential words/fields, and {@link DocLengthsReader} lookups whose Pareto-skyline upper bounds
 * cannot beat the current K-th threshold. Lazy refill emits additional batches in strict
 * {@code (score DESC, rowId ASC)} order if callers drain past the initial top-K batch.
 */
@NotThreadSafe
public final class V10MultiColumnBm25Scorer
{
    /** A posting list opened for one (field, term) pair inside a format JA segment sub-range. */
    public static final class FieldPosting
    {
        public final int fieldIndex;
        public final PostingList postings;
        public final float weight;

        public FieldPosting(int fieldIndex, PostingList postings, float weight)
        {
            this.fieldIndex = fieldIndex;
            this.postings = postings;
            this.weight = weight;
        }
    }

    /**
     * Checks whether a candidate row in a format JA segment sub-range must be skipped (for example
     * when shared with another SSTable or memtable, or deleted in a live memtable) before entering
     * the top-K heap.
     */
    public interface RowExclusion extends Closeable
    {
        /**
         * Fast row-ID exclusion check called with non-decreasing {@code sstableRowId} within a pass.
         */
        boolean isRowIdExcluded(long sstableRowId) throws IOException;

        /**
         * Whether {@link #adjustScoreForPrimaryKey(PrimaryKey, float)} should be invoked on rows
         * that beat the top-K heap threshold.
         */
        boolean hasPrimaryKeyCheck();

        /**
         * Checks live memtable deletions or cell tombstones for a candidate that beat the top-K
         * threshold. Returns {@code sstableScore} if untouched, {@link Float#NaN} to exclude, or a
         * lower exact live score if a cell deletion removed a participating column.
         */
        float adjustScoreForPrimaryKey(PrimaryKey primaryKey, float sstableScore);

        /**
         * Whether the last score of the row came from its live version, so that the SSTable need not have the live cells.
         */
        boolean isScoreOfLiveRow(PrimaryKey primaryKey);

        /** Resets row-ID scan state before a lazy refill pass. */
        void reset() throws IOException;

        @Override
        void close();
    }

    private V10MultiColumnBm25Scorer()
    {
    }

    /**
     * Scores a format JA SSTable row-ID sub-range for per-word modes ({@code best_fields_per_word}
     * and {@code cross_fields}) with word-level MaxScore and block-max pruning. Takes ownership of
     * all opened {@code wordPostings}, {@code docLengthsReaders}, {@code pkm}, and {@code rowExclusion}
     * once returned.
     */
    public static CloseableIterator<PrimaryKeyWithSortKey> score(SSTableId<?> sstableId,
                                                                 PrimaryKeyMap pkm,
                                                                 List<IndexContext> contexts,
                                                                 long rangeBase,
                                                                 int rangeMaxRelRow,
                                                                 DocLengthsReader[] docLengthsReaders,
                                                                 int[] fieldRowShifts,
                                                                 FieldPosting[][] wordPostings,
                                                                 MultiColumnBM25Query.Prepared prepared,
                                                                 QueryContext queryContext,
                                                                 int firstLimit,
                                                                 int limit,
                                                                 @Nullable SparseFixedBitSet filter,
                                                                 @Nullable RowExclusion rowExclusion,
                                                                 @Nullable V10Bm25Scorer.Stats stats) throws IOException
    {
        int boundedLimit = Math.min(Math.max(1, limit), MAX_WAND_BATCH);
        int firstBatch = Math.min(Math.max(1, firstLimit), boundedLimit);
        MultiColumnIterator iterator = new MultiColumnIterator(sstableId,
                                                               pkm,
                                                               contexts,
                                                               rangeBase,
                                                               rangeMaxRelRow,
                                                               docLengthsReaders,
                                                               fieldRowShifts,
                                                               wordPostings,
                                                               prepared,
                                                               queryContext,
                                                               firstBatch,
                                                               boundedLimit,
                                                               filter,
                                                               rowExclusion,
                                                               stats);
        return firstBatchOf(iterator);
    }

    /**
     * Scores a format JA SSTable row-ID sub-range for per-field modes ({@code best_fields} and
     * {@code most_fields}) where each participating column evaluates {@code operator} and
     * {@code minimum_should_match} independently. Takes ownership of all opened
     * {@code fieldWordPostings}, {@code docLengthsReaders}, {@code pkm}, and {@code rowExclusion}
     * once returned.
     */
    public static CloseableIterator<PrimaryKeyWithSortKey> scorePerField(SSTableId<?> sstableId,
                                                                         PrimaryKeyMap pkm,
                                                                         List<IndexContext> contexts,
                                                                         long rangeBase,
                                                                         int rangeMaxRelRow,
                                                                         DocLengthsReader[] docLengthsReaders,
                                                                         int[] fieldRowShifts,
                                                                         FieldPosting[][][] fieldWordPostings,
                                                                         MultiColumnBM25Query.Prepared prepared,
                                                                         QueryContext queryContext,
                                                                         int firstLimit,
                                                                         int limit,
                                                                         @Nullable SparseFixedBitSet filter,
                                                                         @Nullable RowExclusion rowExclusion,
                                                                         @Nullable V10Bm25Scorer.Stats stats) throws IOException
    {
        int boundedLimit = Math.min(Math.max(1, limit), MAX_WAND_BATCH);
        int firstBatch = Math.min(Math.max(1, firstLimit), boundedLimit);
        PerFieldMultiColumnIterator iterator = new PerFieldMultiColumnIterator(sstableId,
                                                                               pkm,
                                                                               contexts,
                                                                               rangeBase,
                                                                               rangeMaxRelRow,
                                                                               docLengthsReaders,
                                                                               fieldRowShifts,
                                                                               fieldGroups(fieldWordPostings, prepared, fieldRowShifts, rangeMaxRelRow, filter != null),
                                                                               prepared,
                                                                               queryContext,
                                                                               firstBatch,
                                                                               boundedLimit,
                                                                               filter,
                                                                               rowExclusion,
                                                                               stats);
        return firstBatchOf(iterator);
    }

    private static CloseableIterator<PrimaryKeyWithSortKey> firstBatchOf(BatchIterator iterator) throws IOException
    {
        iterator.runBatch();
        if (iterator.batchLen > 0)
            return iterator;
        iterator.close();
        return CloseableIterator.emptyIterator();
    }

    /**
     * Emits the rows of a segment sub-range in {@code (score DESC, rowId ASC)} order from top-K batches, and scores the
     * next, larger batch when a caller drains past the current one.
     */
    private abstract static class BatchIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final SSTableId<?> sstableId;
        private final PrimaryKeyMap pkm;
        private final List<IndexContext> contexts;
        protected final MultiColumnBM25Query.Prepared prepared;
        protected final long rangeBase;
        protected final int rangeMaxRelRow;
        private final DocLengthsReader[] docLengthsReaders;
        private final int[] fieldRowShifts;
        // The words of all fields under per-field scoring modes
        protected final WordGroup[] allWords;
        protected final QueryContext queryContext;
        @Nullable
        protected final SparseFixedBitSet filter;
        @Nullable
        protected final RowExclusion rowExclusion;
        @Nullable
        protected final V10Bm25Scorer.Stats stats;
        protected int rangeSteps;

        // Per-field doc-length cache for the current candidate row
        private final int[] cachedNormRow;
        private final byte[] cachedNorm;

        // Current batch ready to emit in (score DESC, relRowId ASC) order
        private int[] batchRowIds;
        private float[] batchScores;
        private int batchPos;
        private int batchLen;

        // Refill state
        private int currentBatchK;
        private final int limit;
        /** The rows of all batches so far. */
        private int given;
        private boolean hasCeiling = false;
        private float ceilingScore;
        private int ceilingRowId;
        private boolean exhausted = false;
        private boolean sourcesClosed = false;
        private boolean closed = false;

        BatchIterator(SSTableId<?> sstableId,
                      PrimaryKeyMap pkm,
                      List<IndexContext> contexts,
                      long rangeBase,
                      int rangeMaxRelRow,
                      DocLengthsReader[] docLengthsReaders,
                      int[] fieldRowShifts,
                      WordGroup[] allWords,
                      MultiColumnBM25Query.Prepared prepared,
                      QueryContext queryContext,
                      int initialLimit,
                      int limit,
                      @Nullable SparseFixedBitSet filter,
                      @Nullable RowExclusion rowExclusion,
                      @Nullable V10Bm25Scorer.Stats stats)
        {
            this.sstableId = sstableId;
            this.pkm = pkm;
            this.contexts = contexts;
            this.rangeBase = rangeBase;
            this.rangeMaxRelRow = rangeMaxRelRow;
            this.docLengthsReaders = docLengthsReaders;
            this.fieldRowShifts = fieldRowShifts;
            this.allWords = allWords;
            this.prepared = prepared;
            this.queryContext = queryContext;
            this.currentBatchK = initialLimit;
            this.limit = limit;
            this.filter = filter;
            this.rowExclusion = rowExclusion;
            this.stats = stats;
            this.cachedNormRow = new int[contexts.size()];
            Arrays.fill(this.cachedNormRow, -1);
            this.cachedNorm = new byte[contexts.size()];
        }

        /**
         * @return the most rows that can match, 0 if too few words have postings
         */
        protected abstract long maxHits();

        /**
         * Offers the rows that can be among the best ones to the heap, without those of earlier batches.
         */
        protected abstract void scoreInto(TopKHeap heap) throws IOException;

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            if (batchPos >= batchLen)
            {
                if (exhausted)
                    return endOfData();
                try
                {
                    refillNextBatch();
                }
                catch (IOException e)
                {
                    close();
                    throw new UncheckedIOException(e);
                }
                catch (RuntimeException | Error e)
                {
                    close();
                    throw e;
                }
                if (batchPos >= batchLen)
                    return endOfData();
            }

            int relRowId = batchRowIds[batchPos];
            float score = batchScores[batchPos];
            batchPos++;
            ceilingScore = score;
            ceilingRowId = relRowId;
            hasCeiling = true;
            PrimaryKey primaryKey = pkm.primaryKeyFromRowId(rangeBase + relRowId);
            if (rowExclusion != null && rowExclusion.isScoreOfLiveRow(primaryKey))
                return new PrimaryKeyWithMultiColumnScore(contexts.get(0), contexts, primaryKey, score, prepared);
            return new PrimaryKeyWithMultiColumnScore(contexts.get(0),
                                                      contexts,
                                                      sstableId,
                                                      primaryKey,
                                                      score,
                                                      prepared);
        }

        private void refillNextBatch() throws IOException
        {
            Arrays.fill(cachedNormRow, -1);
            for (int w = 0; w < allWords.length; w++)
                allWords[w].reset();
            if (rowExclusion != null)
                rowExclusion.reset();
            currentBatchK = given < limit ? limit - given : nextRefillBatchK(given);
            runBatch();
        }

        private void runBatch() throws IOException
        {
            if (stats != null)
                stats.passes++;

            batchPos = 0;
            batchLen = 0;
            long maxHits = maxHits();
            if (maxHits > 0L)
            {
                TopKHeap heap = new TopKHeap((int) Math.min(currentBatchK, maxHits));
                scoreInto(heap);

                if (stats != null)
                    stats.impactsDecoded = impactsDecoded();

                batchLen = heap.size();
                if (batchLen > 0)
                {
                    if (batchRowIds == null || batchRowIds.length < batchLen)
                    {
                        batchRowIds = new int[batchLen];
                        batchScores = new float[batchLen];
                    }
                    heap.drainDescending(batchRowIds, batchScores);
                }
            }

            given += batchLen;
            if (batchLen < currentBatchK)
            {
                exhausted = true;
                closeSources();
            }
            else
            {
                for (int w = 0; w < allWords.length; w++)
                    allWords[w].releaseBuffers();
            }
        }

        /**
         * Skips rows affected by live memtable deletions or cell tombstones and those of earlier batches before they
         * enter the heap.
         *
         * @param thresh the score that a row needs, -1 while the heap isn't full
         * @return whether the row changed the threshold of the heap
         */
        protected final boolean offer(TopKHeap heap, float score, int relRow, float thresh)
        {
            if (score < thresh)
                return false;
            if (rowExclusion != null && rowExclusion.hasPrimaryKeyCheck())
            {
                score = rowExclusion.adjustScoreForPrimaryKey(pkm.primaryKeyFromRowId(rangeBase + relRow), score);
                if (Float.isNaN(score) || score < thresh)
                    return false;
            }
            if (hasCeiling && isAlreadyEmitted(score, relRow, ceilingScore, ceilingRowId))
                return false;
            heap.offer(score, relRow);
            return heap.isFull() && heap.threshold() > thresh;
        }

        private long impactsDecoded()
        {
            long decoded = 0L;
            for (int w = 0; w < allWords.length; w++)
            {
                FieldTermCursor[] cursors = allWords[w].cursors;
                for (int c = 0; c < cursors.length; c++)
                {
                    if (cursors[c].external != null)
                        decoded += cursors[c].external.impactsDecoded();
                }
            }
            return decoded;
        }

        protected final byte getEncodedNorm(int fieldIndex, int relRow) throws IOException
        {
            if (cachedNormRow[fieldIndex] == relRow)
                return cachedNorm[fieldIndex];
            if (stats != null)
                stats.docLenReads++;
            int localRow = relRow - fieldRowShifts[fieldIndex];
            int docLen = docLengthsReaders[fieldIndex].get(localRow);
            byte norm = V10Bm25Impacts.encodeNorm(docLen);
            cachedNormRow[fieldIndex] = relRow;
            cachedNorm[fieldIndex] = norm;
            return norm;
        }

        private void closeSources()
        {
            if (sourcesClosed)
                return;
            sourcesClosed = true;
            for (int w = 0; w < allWords.length; w++)
                allWords[w].closePostings();
            for (int f = 0; f < docLengthsReaders.length; f++)
                FileUtils.closeQuietly(docLengthsReaders[f]);
            FileUtils.closeQuietly(rowExclusion);
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            try
            {
                closeSources();
            }
            finally
            {
                FileUtils.closeQuietly(pkm);
            }
        }
    }

    /**
     * @param wordPostings by word, {@code null} for one without postings
     */
    private static WordGroup[] wordGroups(FieldPosting[][] wordPostings,
                                          MultiColumnBM25Query.Prepared prepared,
                                          int[] fieldRowShifts,
                                          int rangeMaxRelRow,
                                          boolean hasFilter) throws IOException
    {
        // Per-field scoring modes apply tie_breaker to the scores of whole fields instead.
        boolean hasShare = !prepared.isPerFieldMode() && prepared.hasShare();
        boolean hasBest = !hasShare || prepared.hasBestPart();
        boolean usePart27 = prepared.hasShare();
        float tieBreaker = hasShare ? prepared.tieBreaker() : 0.0f;
        List<WordGroup> words = new ArrayList<>(wordPostings.length);
        for (int w = 0; w < wordPostings.length; w++)
        {
            FieldPosting[] postings = wordPostings[w];
            if (postings == null)
                continue;
            FieldTermCursor[] cursors = new FieldTermCursor[postings.length];
            for (int c = 0; c < cursors.length; c++)
            {
                int f = postings[c].fieldIndex;
                float weight = postings[c].weight;
                cursors[c] = new FieldTermCursor(f,
                                                 postings[c].postings,
                                                 fieldRowShifts[f],
                                                 rangeMaxRelRow,
                                                 weight * (1.0f - tieBreaker),
                                                 weight * tieBreaker,
                                                 hasShare,
                                                 hasBest,
                                                 usePart27,
                                                 prepared.lengthFactors(f),
                                                 hasFilter);
            }
            int multiplicity = prepared.wordMultiplicity(w, postings[0].fieldIndex);
            words.add(new WordGroup(w, multiplicity, cursors, hasShare, hasBest, prepared.fieldCount()));
        }
        return words.toArray(new WordGroup[0]);
    }

    private static FieldGroup[] fieldGroups(FieldPosting[][][] fieldWordPostings,
                                            MultiColumnBM25Query.Prepared prepared,
                                            int[] fieldRowShifts,
                                            int rangeMaxRelRow,
                                            boolean hasFilter) throws IOException
    {
        List<FieldGroup> fields = new ArrayList<>(fieldWordPostings.length);
        for (int f = 0; f < fieldWordPostings.length; f++)
        {
            if (fieldWordPostings[f] == null)
                continue;
            WordGroup[] words = wordGroups(fieldWordPostings[f], prepared, fieldRowShifts, rangeMaxRelRow, hasFilter);
            fields.add(new FieldGroup(f, prepared.fieldMinimumShouldMatch(f), words));
        }
        return fields.toArray(new FieldGroup[0]);
    }

    /**
     * @return how many words of the query the first {@code count} ones are, as a repeated one counts each time
     */
    private static int wordsOfQuery(WordGroup[] words, int count)
    {
        int sum = 0;
        for (int i = 0; i < count; i++)
            sum += words[i].multiplicity;
        return sum;
    }

    /**
     * @param counts gets for each index the number of words of the query that come before it
     */
    private static void countPrefixWords(WordGroup[] words, int count, int[] counts)
    {
        for (int i = 0; i < count; i++)
            counts[i + 1] = counts[i] + words[i].multiplicity;
    }

    /**
     * @return the first word that makes {@code minimum} words of the query together with the ones before it
     */
    private static int firstNeeded(WordGroup[] words, int minimum)
    {
        int first = 0;
        for (int sum = words[0].multiplicity; sum < minimum; sum += words[first].multiplicity)
            first++;
        return first;
    }

    /**
     * @return the most rows that can have {@code minimum} words of the query
     */
    private static long maxHitsOf(WordGroup[] words, int minimum)
    {
        long postings = 0L;
        for (int w = 0; w < words.length; w++)
            postings += words[w].initialPostingCount() * words[w].multiplicity;
        return Math.max(1L, postings / minimum);
    }

    private static final class MultiColumnIterator extends BatchIterator
    {
        private final int minimumShouldMatch;
        private final boolean hasShare;
        private final boolean hasBest;
        private final float[] scratchFieldShare;
        private final boolean anyCoarseLevels;

        // Reusable scratch arrays
        private final double[] prefixGlobalUpper;
        private final double[] prefixLocalUpper;
        // How many words of the query the first active ones are
        private final int[] prefixWords;
        private boolean needsAllWords;
        private final WordGroup[] matchedWords;
        private double scratchCoarseUpper;

        MultiColumnIterator(SSTableId<?> sstableId,
                            PrimaryKeyMap pkm,
                            List<IndexContext> contexts,
                            long rangeBase,
                            int rangeMaxRelRow,
                            DocLengthsReader[] docLengthsReaders,
                            int[] fieldRowShifts,
                            FieldPosting[][] wordPostings,
                            MultiColumnBM25Query.Prepared prepared,
                            QueryContext queryContext,
                            int initialLimit,
                            int limit,
                            @Nullable SparseFixedBitSet filter,
                            @Nullable RowExclusion rowExclusion,
                            @Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            super(sstableId,
                  pkm,
                  contexts,
                  rangeBase,
                  rangeMaxRelRow,
                  docLengthsReaders,
                  fieldRowShifts,
                  wordGroups(wordPostings, prepared, fieldRowShifts, rangeMaxRelRow, filter != null),
                  prepared,
                  queryContext,
                  initialLimit,
                  limit,
                  filter,
                  rowExclusion,
                  stats);
            this.minimumShouldMatch = prepared.minimumShouldMatch();
            this.hasShare = prepared.hasShare();
            this.hasBest = prepared.hasBestPart();
            this.scratchFieldShare = hasShare ? new float[contexts.size()] : null;
            boolean hasCoarse = false;
            for (int w = 0; w < allWords.length; w++)
                hasCoarse |= allWords[w].maxCoarseLevels > 0;
            this.anyCoarseLevels = hasCoarse;
            this.prefixGlobalUpper = new double[allWords.length];
            this.prefixLocalUpper = new double[allWords.length];
            this.prefixWords = new int[allWords.length + 1];
            this.matchedWords = new WordGroup[allWords.length];
        }

        @Override
        protected long maxHits()
        {
            return maxHitsOf(allWords, minimumShouldMatch);
        }

        @Override
        protected void scoreInto(TopKHeap heap) throws IOException
        {
            WordGroup[] active = new WordGroup[allWords.length];
            int count = 0;
            for (int w = 0; w < allWords.length; w++)
            {
                WordGroup wg = allWords[w];
                if (wg.init(stats))
                    active[count++] = wg;
            }

            boolean prune = heap.isFull();
            float lastPartitionThresh = prune ? heap.threshold() : -1.0f;
            int firstGlobalEss = partitionGlobal(active, count, lastPartitionThresh, prune);
            if (firstGlobalEss >= count)
                return;

            int target = 0;
            int lastFailedSbEnd = -1;
            rangeSteps = 0;

            while (target <= rangeMaxRelRow)
            {
                queryContext.checkpoint();
                if (filter != null)
                {
                    if (target >= filter.length())
                        return;
                    target = filter.nextSetBit(target);
                    if (target == PostingList.END_OF_STREAM || target > rangeMaxRelRow)
                        return;
                }

                boolean removedAny = false;
                int newCount = 0;
                for (int i = 0; i < count; i++)
                {
                    if (active[i].exhausted)
                        removedAny = true;
                    else
                        active[newCount++] = active[i];
                }
                prune = heap.isFull();
                if (removedAny)
                {
                    count = newCount;
                    lastPartitionThresh = prune ? heap.threshold() : -1.0f;
                    firstGlobalEss = partitionGlobal(active, count, lastPartitionThresh, prune);
                    if (firstGlobalEss >= count)
                        return;
                    lastFailedSbEnd = -1;
                }
                else if (prune && heap.threshold() > lastPartitionThresh)
                {
                    lastPartitionThresh = heap.threshold();
                    firstGlobalEss = partitionGlobal(active, count, lastPartitionThresh, true);
                    if (firstGlobalEss >= count)
                        return;
                    lastFailedSbEnd = -1;
                }

                int minEssBlockEnd = rangeMaxRelRow;
                boolean essRemoved = false;
                for (int i = firstGlobalEss; i < count; )
                {
                    WordGroup wg = active[i];
                    if (!wg.advanceBlockTo(target))
                    {
                        wg.exhausted = true;
                        active[i] = active[--count];
                        essRemoved = true;
                        continue;
                    }
                    int end = wg.minActiveBlockEnd(rangeMaxRelRow);
                    if (end < minEssBlockEnd)
                        minEssBlockEnd = end;
                    i++;
                }
                if (essRemoved)
                {
                    lastPartitionThresh = prune ? heap.threshold() : -1.0f;
                    firstGlobalEss = partitionGlobal(active, count, lastPartitionThresh, prune);
                    if (firstGlobalEss >= count)
                        return;
                    lastFailedSbEnd = -1;
                    continue;
                }

                float thresh = prune ? heap.threshold() : -1.0f;

                if (prune && anyCoarseLevels && target > lastFailedSbEnd)
                {
                    int maxCoarse = 0;
                    for (int i = firstGlobalEss; i < count; i++)
                    {
                        if (active[i].maxCoarseLevels > maxCoarse)
                            maxCoarse = active[i].maxCoarseLevels;
                    }
                    if (maxCoarse > 0)
                    {
                        int sbEnd = coarseLevelEnd(active, firstGlobalEss, count, 0);
                        if (canSkipRange(active, firstGlobalEss, scratchCoarseUpper, target, sbEnd, thresh))
                        {
                            int bestEnd = sbEnd;
                            for (int c = 1; c < maxCoarse; c++)
                            {
                                int widerEnd = coarseLevelEnd(active, firstGlobalEss, count, c);
                                if (widerEnd > bestEnd && canSkipRange(active, firstGlobalEss, scratchCoarseUpper, target, widerEnd, thresh))
                                    bestEnd = widerEnd;
                                else
                                    break;
                            }
                            if (stats != null)
                                stats.superblocksSkipped++;
                            if (bestEnd >= rangeMaxRelRow)
                                return;
                            target = bestEnd + 1;
                            continue;
                        }
                        lastFailedSbEnd = sbEnd;
                    }
                }

                // If all words are needed, skip the window early if any non-essential word has zero postings
                // overlapping [target..minEssBlockEnd].
                int localFirstEss;
                if (!prune)
                {
                    if (needsAllWords && firstGlobalEss > 0)
                    {
                        boolean missingWord = false;
                        for (int i = firstGlobalEss - 1; i >= 0; i--)
                        {
                            double lu = active[i].rangeUpperBound(target, minEssBlockEnd);
                            active[i].localUpper = lu;
                            if (lu == 0.0)
                            {
                                missingWord = true;
                                break;
                            }
                        }
                        if (missingWord)
                        {
                            if (minEssBlockEnd >= rangeMaxRelRow)
                                return;
                            target = minEssBlockEnd + 1;
                            continue;
                        }
                    }
                    localFirstEss = firstGlobalEss;
                    double pref = 0.0;
                    for (int i = 0; i < count; i++)
                    {
                        active[i].localUpper = active[i].globalUpper;
                        pref += active[i].localUpper;
                        prefixLocalUpper[i] = pref;
                    }
                }
                else
                {
                    double essBlockSum = 0.0;
                    for (int i = firstGlobalEss; i < count; i++)
                    {
                        double u = active[i].blockUpperBound(target, minEssBlockEnd);
                        active[i].localUpper = u;
                        essBlockSum += u;
                    }

                    double nonEssGlobal = firstGlobalEss > 0 ? prefixGlobalUpper[firstGlobalEss - 1] : 0.0;
                    if (Math.nextUp((float) (essBlockSum + nonEssGlobal)) <= thresh)
                    {
                        if (minEssBlockEnd >= rangeMaxRelRow)
                            return;
                        target = minEssBlockEnd + 1;
                        continue;
                    }

                    int tightenedFrom = firstGlobalEss;
                    if (firstGlobalEss > 0 && (needsAllWords || Math.nextUp((float) essBlockSum) <= thresh))
                    {
                        double tightened = essBlockSum;
                        boolean skipped = false;
                        for (int i = firstGlobalEss - 1; i >= 0; i--)
                        {
                            if (!needsAllWords && Math.nextUp((float) tightened) > thresh)
                                break;
                            double lu = active[i].rangeUpperBound(target, minEssBlockEnd);
                            active[i].localUpper = lu;
                            tightenedFrom = i;
                            if (needsAllWords && lu == 0.0)
                            {
                                skipped = true;
                                break;
                            }
                            tightened += lu;
                            double remGlobal = i > 0 ? prefixGlobalUpper[i - 1] : 0.0;
                            if (Math.nextUp((float) (tightened + remGlobal)) <= thresh)
                            {
                                skipped = true;
                                break;
                            }
                        }
                        if (skipped)
                        {
                            if (minEssBlockEnd >= rangeMaxRelRow)
                                return;
                            target = minEssBlockEnd + 1;
                            continue;
                        }
                    }
                    for (int i = 0; i < tightenedFrom; i++)
                        active[i].localUpper = active[i].exhausted ? 0.0 : active[i].globalUpper;

                    sortByUpperDensity(active, firstGlobalEss, count, thresh, true);

                    double prefG = firstGlobalEss > 0 ? prefixGlobalUpper[firstGlobalEss - 1] : 0.0;
                    for (int i = firstGlobalEss; i < count; i++)
                    {
                        prefG += active[i].globalUpper;
                        prefixGlobalUpper[i] = prefG;
                    }
                    double prefL = 0.0;
                    for (int i = 0; i < count; i++)
                    {
                        prefL += active[i].localUpper;
                        prefixLocalUpper[i] = prefL;
                    }

                    localFirstEss = firstGlobalEss;
                    while (localFirstEss < count && Math.nextUp((float) prefixLocalUpper[localFirstEss]) <= thresh)
                        localFirstEss++;
                    if (localFirstEss >= count)
                    {
                        if (minEssBlockEnd >= rangeMaxRelRow)
                            return;
                        target = minEssBlockEnd + 1;
                        continue;
                    }
                }

                int nextTarget = scoreRange(active, count, firstGlobalEss, localFirstEss, target, minEssBlockEnd, heap);
                if (nextTarget == PostingList.END_OF_STREAM || nextTarget > rangeMaxRelRow)
                    return;
                target = nextTarget;
            }
        }

        private int coarseLevelEnd(WordGroup[] active, int firstGlobalEss, int count, int level) throws IOException
        {
            int end = rangeMaxRelRow;
            double essUpper = 0.0;
            for (int i = firstGlobalEss; i < count; i++)
            {
                WordGroup wg = active[i];
                int wgEnd = wg.coarseEndAndUpper(level, rangeMaxRelRow);
                essUpper += wg.scratchCoarseUpper;
                if (wgEnd < end)
                    end = wgEnd;
            }
            scratchCoarseUpper = essUpper;
            return end;
        }

        private boolean canSkipRange(WordGroup[] active,
                                     int firstGlobalEss,
                                     double essUpper,
                                     int from,
                                     int to,
                                     float thresh) throws IOException
        {
            double nonEssGlobal = firstGlobalEss > 0 ? prefixGlobalUpper[firstGlobalEss - 1] : 0.0;
            if (Math.nextUp((float) (essUpper + nonEssGlobal)) <= thresh)
                return true;
            if (firstGlobalEss == 0)
                return false;

            double tightened = essUpper;
            for (int i = firstGlobalEss - 1; i >= 0; i--)
            {
                if (Math.nextUp((float) tightened) > thresh)
                    return false;
                tightened += active[i].rangeUpperBound(from, to);
                double remGlobal = i > 0 ? prefixGlobalUpper[i - 1] : 0.0;
                if (Math.nextUp((float) (tightened + remGlobal)) <= thresh)
                    return true;
            }
            return false;
        }

        /**
         * @return the first essential word, or {@code count} if no row can match or beat {@code thresh}
         */
        private int partitionGlobal(WordGroup[] active, int count, float thresh, boolean prune)
        {
            int words = wordsOfQuery(active, count);
            if (words < minimumShouldMatch)
                return count;
            needsAllWords = words == minimumShouldMatch;
            if (!prune)
            {
                // Place largest words first so that the non-essential ones skip the most postings.
                for (int i = 1; i < count; i++)
                {
                    WordGroup cur = active[i];
                    int pos = i;
                    while (pos > 0 && (active[pos - 1].totalPostings < cur.totalPostings
                                       || (active[pos - 1].totalPostings == cur.totalPostings
                                           && active[pos - 1].wordIndex > cur.wordIndex)))
                    {
                        active[pos] = active[pos - 1];
                        pos--;
                    }
                    active[pos] = cur;
                }
                double pref = 0.0;
                for (int i = 0; i < count; i++)
                {
                    pref += active[i].globalUpper;
                    prefixGlobalUpper[i] = pref;
                }
                return firstNeeded(active, minimumShouldMatch);
            }

            sortByUpperDensity(active, 0, count, thresh, false);
            double pref = 0.0;
            for (int i = 0; i < count; i++)
            {
                pref += active[i].globalUpper;
                prefixGlobalUpper[i] = pref;
            }
            int first = 0;
            while (first < count && Math.nextUp((float) prefixGlobalUpper[first]) <= thresh)
                first++;
            if (first >= count)
                return count;
            return Math.max(first, firstNeeded(active, minimumShouldMatch));
        }

        private static void sortByUpperDensity(WordGroup[] active, int from, int to, float thresh, boolean useLocal)
        {
            for (int i = from + 1; i < to; i++)
            {
                WordGroup cur = active[i];
                double curU = useLocal ? cur.localUpper : cur.globalUpper;
                boolean curFits = Math.nextUp((float) curU) <= thresh;
                double curDensity = curU / Math.max(1L, cur.totalPostings);
                int pos = i;
                while (pos > from)
                {
                    WordGroup prev = active[pos - 1];
                    double prevU = useLocal ? prev.localUpper : prev.globalUpper;
                    boolean prevFits = Math.nextUp((float) prevU) <= thresh;
                    boolean curBefore;
                    if (curFits != prevFits)
                    {
                        curBefore = curFits;
                    }
                    else
                    {
                        double prevDensity = prevU / Math.max(1L, prev.totalPostings);
                        int cmp = Double.compare(curDensity, prevDensity);
                        if (cmp != 0)
                            curBefore = cmp < 0;
                        else if (curU != prevU)
                            curBefore = curU < prevU;
                        else if (cur.totalPostings != prev.totalPostings)
                            curBefore = cur.totalPostings > prev.totalPostings;
                        else
                            curBefore = cur.wordIndex < prev.wordIndex;
                    }
                    if (!curBefore)
                        break;
                    active[pos] = prev;
                    pos--;
                }
                active[pos] = cur;
            }
        }

        private int scoreRange(WordGroup[] active,
                               int count,
                               int firstGlobalEss,
                               int localFirstEss,
                               int target,
                               int rangeEnd,
                               TopKHeap heap) throws IOException
        {
            boolean prune = heap.isFull();
            float thresh = prune ? heap.threshold() : -1.0f;
            countPrefixWords(active, count, prefixWords);

            for (int i = localFirstEss; i < count; i++)
                active[i].advanceRowInBlock(target, rangeEnd, stats);

            while (true)
            {
                queryContext.checkpointPeriodically(++rangeSteps);

                int minRow = PostingList.END_OF_STREAM;
                for (int i = localFirstEss; i < count; i++)
                {
                    int r = active[i].minRow;
                    if (r >= 0 && (minRow == PostingList.END_OF_STREAM || r < minRow))
                        minRow = r;
                }
                if (minRow == PostingList.END_OF_STREAM || minRow > rangeEnd)
                    return rangeEnd + 1;

                if (filter != null)
                {
                    if (minRow >= filter.length())
                        return PostingList.END_OF_STREAM;
                    if (!filter.get(minRow))
                    {
                        int nextValid = filter.nextSetBit(minRow);
                        if (nextValid == PostingList.END_OF_STREAM || nextValid > rangeEnd)
                            return nextValid;
                        for (int i = localFirstEss; i < count; i++)
                            active[i].advanceRowInBlock(nextValid, rangeEnd, stats);
                        continue;
                    }
                }

                // Collect essential words matching minRow and compute their per-doc upper bounds without docLen reads.
                int matchedCount = 0;
                int matchedOfQuery = 0;
                double essUpperSum = 0.0;
                for (int i = localFirstEss; i < count; i++)
                {
                    WordGroup wg = active[i];
                    if (wg.minRow == minRow)
                    {
                        double upper = wg.collectMatchesAt(minRow);
                        matchedWords[matchedCount] = wg;
                        essUpperSum += upper;
                        matchedCount++;
                        matchedOfQuery += wg.multiplicity;
                    }
                }

                if (matchedOfQuery + prefixWords[localFirstEss] < minimumShouldMatch)
                    continue;

                if (rowExclusion != null && rowExclusion.isRowIdExcluded(rangeBase + minRow))
                    continue;

                double nonEssRem = localFirstEss > 0 ? prefixLocalUpper[localFirstEss - 1] : 0.0;
                if (prune && Math.nextUp((float) (essUpperSum + nonEssRem)) <= thresh)
                {
                    if (matchedOfQuery >= minimumShouldMatch && stats != null)
                        stats.docLenReadsAvoided++;
                    continue;
                }

                // Lazily resolve exact scores of essential words if we already have enough words or after probing.
                boolean resolvedExact = false;
                double exactSum = 0.0;
                if (matchedOfQuery >= minimumShouldMatch)
                {
                    exactSum = computeExactSum(matchedWords, matchedCount, minRow);
                    resolvedExact = true;
                    if (prune && Math.nextUp((float) (exactSum + nonEssRem)) <= thresh)
                        continue;
                }

                boolean dead = false;
                for (int i = localFirstEss - 1; i >= 0; i--)
                {
                    if (matchedOfQuery + prefixWords[i + 1] < minimumShouldMatch)
                    {
                        dead = true;
                        break;
                    }
                    double boundSoFar = resolvedExact ? exactSum : essUpperSum;
                    if (prune && Math.nextUp((float) (boundSoFar + prefixLocalUpper[i])) <= thresh)
                    {
                        dead = true;
                        break;
                    }

                    WordGroup wg = active[i];
                    if (wg.exhausted)
                        continue;

                    double remAfterI = i > 0 ? prefixLocalUpper[i - 1] : 0.0;
                    if (prune && Math.nextUp((float) (boundSoFar + remAfterI)) <= thresh
                        && Math.nextUp((float) (boundSoFar + wg.blockUpperAt(minRow) + remAfterI)) <= thresh)
                    {
                        dead = true;
                        break;
                    }

                    double matchUpper = wg.probeAndCollectAt(minRow, rangeMaxRelRow, stats);
                    if (!Double.isNaN(matchUpper))
                    {
                        matchedWords[matchedCount] = wg;
                        matchedCount++;
                        matchedOfQuery += wg.multiplicity;
                        if (resolvedExact)
                        {
                            exactSum += computeExactWordScore(wg, minRow);
                        }
                        else
                        {
                            essUpperSum += matchUpper;
                            if (matchedOfQuery >= minimumShouldMatch)
                            {
                                if (prune && Math.nextUp((float) (essUpperSum + remAfterI)) <= thresh)
                                {
                                    if (stats != null)
                                        stats.docLenReadsAvoided++;
                                    dead = true;
                                    break;
                                }
                                exactSum = computeExactSum(matchedWords, matchedCount, minRow);
                                resolvedExact = true;
                            }
                        }
                    }
                }

                if (dead || matchedOfQuery < minimumShouldMatch)
                    continue;

                if (!resolvedExact)
                    exactSum = computeExactSum(matchedWords, matchedCount, minRow);

                // Every quantized part is a power-of-two multiple, so double addition is exact in any order.
                float exact = (float) exactSum;
                if (offer(heap, exact, minRow, thresh))
                {
                    if (!prune)
                        return minRow + 1;
                    thresh = heap.threshold();
                    while (localFirstEss < count && Math.nextUp((float) prefixLocalUpper[localFirstEss]) <= thresh)
                        localFirstEss++;
                    if (localFirstEss >= count)
                        return rangeEnd + 1;
                    if (firstGlobalEss < count && Math.nextUp((float) prefixGlobalUpper[firstGlobalEss]) <= thresh)
                        return minRow + 1;
                }
            }
        }

        private double computeExactSum(WordGroup[] words, int count, int relRow) throws IOException
        {
            double sum = 0.0;
            for (int i = 0; i < count; i++)
                sum += computeExactWordScore(words[i], relRow);
            return sum;
        }

        private double computeExactWordScore(WordGroup wg, int relRow) throws IOException
        {
            if (!hasShare)
            {
                float best = 0.0f;
                for (int m = 0; m < wg.matchedCursorCount; m++)
                {
                    FieldTermCursor cur = wg.matchedCursors[m];
                    int tf = wg.matchedTfs[m];
                    byte norm = getEncodedNorm(cur.fieldIndex, relRow);
                    float part = cur.bestPart(tf, cur.lengthFactors[norm & 0xFF]);
                    if (part > best)
                        best = part;
                }
                return (double) best * wg.multiplicity;
            }

            Arrays.fill(scratchFieldShare, 0.0f);
            float maxBest = 0.0f;
            for (int m = 0; m < wg.matchedCursorCount; m++)
            {
                FieldTermCursor cur = wg.matchedCursors[m];
                int tf = wg.matchedTfs[m];
                byte norm = getEncodedNorm(cur.fieldIndex, relRow);
                float lf = cur.lengthFactors[norm & 0xFF];
                if (hasBest)
                {
                    float bp = cur.bestPart(tf, lf);
                    if (bp > maxBest)
                        maxBest = bp;
                }
                float sp = cur.sharePart(tf, lf);
                if (sp > scratchFieldShare[cur.fieldIndex])
                    scratchFieldShare[cur.fieldIndex] = sp;
            }
            double sum = maxBest;
            for (int f = 0; f < scratchFieldShare.length; f++)
                sum += scratchFieldShare[f];
            return sum * wg.multiplicity;
        }
    }

    /**
     * Per-field MaxScore and block-max top-K scorer for {@code best_fields} (with optional
     * {@code tie_breaker}) and {@code most_fields}. Each field evaluates its own words against
     * {@code fieldMinimumShouldMatch} independently before combining matching fields' scores.
     */
    private static final class PerFieldMultiColumnIterator extends BatchIterator
    {
        private final FieldGroup[] allFields;
        private final boolean countsBestFieldOnly;

        // Reusable per-row scratch arrays
        private final double[] rowFieldScores;
        private final double[] scratchCombineUppers;

        PerFieldMultiColumnIterator(SSTableId<?> sstableId,
                                    PrimaryKeyMap pkm,
                                    List<IndexContext> contexts,
                                    long rangeBase,
                                    int rangeMaxRelRow,
                                    DocLengthsReader[] docLengthsReaders,
                                    int[] fieldRowShifts,
                                    FieldGroup[] allFields,
                                    MultiColumnBM25Query.Prepared prepared,
                                    QueryContext queryContext,
                                    int initialLimit,
                                    int limit,
                                    @Nullable SparseFixedBitSet filter,
                                    @Nullable RowExclusion rowExclusion,
                                    @Nullable V10Bm25Scorer.Stats stats)
        {
            super(sstableId,
                  pkm,
                  contexts,
                  rangeBase,
                  rangeMaxRelRow,
                  docLengthsReaders,
                  fieldRowShifts,
                  wordsOf(allFields),
                  prepared,
                  queryContext,
                  initialLimit,
                  limit,
                  filter,
                  rowExclusion,
                  stats);
            this.allFields = allFields;
            this.countsBestFieldOnly = !prepared.hasShare();
            this.rowFieldScores = new double[contexts.size()];
            this.scratchCombineUppers = new double[contexts.size()];
        }

        private static WordGroup[] wordsOf(FieldGroup[] fields)
        {
            List<WordGroup> words = new ArrayList<>();
            for (int f = 0; f < fields.length; f++)
                Collections.addAll(words, fields[f].allWords);
            return words.toArray(new WordGroup[0]);
        }

        @Override
        protected long maxHits()
        {
            long maxHits = 0L;
            for (int f = 0; f < allFields.length; f++)
                maxHits += allFields[f].initialMaxHits();
            return maxHits;
        }

        @Override
        protected void scoreInto(TopKHeap heap) throws IOException
        {
            FieldGroup[] active = new FieldGroup[allFields.length];
            int count = 0;
            for (int f = 0; f < allFields.length; f++)
            {
                FieldGroup fg = allFields[f];
                if (fg.init(stats))
                    active[count++] = fg;
            }
            if (count == 0)
                return;

            boolean prune = heap.isFull();
            float lastPartitionThresh = prune ? heap.threshold() : -1.0f;
            int firstGlobalEss = prune ? partition(active, 0, count, lastPartitionThresh, false) : 0;
            if (firstGlobalEss >= count)
                return;

            int target = 0;
            rangeSteps = 0;

            while (count > 0 && target <= rangeMaxRelRow)
            {
                queryContext.checkpoint();
                if (filter != null)
                {
                    if (target >= filter.length())
                        return;
                    target = filter.nextSetBit(target);
                    if (target == PostingList.END_OF_STREAM || target > rangeMaxRelRow)
                        return;
                }

                boolean removedAny = false;
                int newCount = 0;
                for (int i = 0; i < count; i++)
                {
                    if (active[i].exhausted)
                        removedAny = true;
                    else
                        active[newCount++] = active[i];
                }
                prune = heap.isFull();
                if (removedAny)
                {
                    count = newCount;
                    if (count == 0)
                        return;
                    lastPartitionThresh = prune ? heap.threshold() : -1.0f;
                    firstGlobalEss = prune ? partition(active, 0, count, lastPartitionThresh, false) : 0;
                    if (firstGlobalEss >= count)
                        return;
                }
                else if (prune && heap.threshold() > lastPartitionThresh)
                {
                    lastPartitionThresh = heap.threshold();
                    firstGlobalEss = partition(active, 0, count, lastPartitionThresh, false);
                    if (firstGlobalEss >= count)
                        return;
                }

                int minEssBlockEnd = rangeMaxRelRow;
                boolean essRemoved = false;
                for (int i = firstGlobalEss; i < count; )
                {
                    FieldGroup fg = active[i];
                    if (!fg.advanceEssBlocksTo(target))
                    {
                        active[i] = active[--count];
                        essRemoved = true;
                        continue;
                    }
                    int end = fg.minEssBlockEnd(rangeMaxRelRow);
                    if (end < minEssBlockEnd)
                        minEssBlockEnd = end;
                    i++;
                }
                if (essRemoved)
                {
                    if (count == 0)
                        return;
                    lastPartitionThresh = prune ? heap.threshold() : -1.0f;
                    firstGlobalEss = prune ? partition(active, 0, count, lastPartitionThresh, false) : 0;
                    if (firstGlobalEss >= count)
                        return;
                    continue;
                }

                float thresh = prune ? heap.threshold() : -1.0f;

                // Compute exact window upper bounds per field; fields with fewer than minWords
                // overlapping [target..minEssBlockEnd] get windowUpper = 0.0 and are skipped.
                for (int i = 0; i < count; i++)
                {
                    FieldGroup fg = active[i];
                    double u = fg.computeWindowUpper(target, minEssBlockEnd, i >= firstGlobalEss);
                    scratchCombineUppers[i] = u;
                }
                double windowUpper = prepared.combineFieldScores(scratchCombineUppers, count);
                if (windowUpper == 0.0 || (prune && Math.nextUp((float) windowUpper) <= thresh))
                {
                    if (minEssBlockEnd >= rangeMaxRelRow)
                        return;
                    target = minEssBlockEnd + 1;
                    continue;
                }

                int localFirstEss = partition(active, firstGlobalEss, count, thresh, true);
                if (localFirstEss >= count)
                {
                    if (minEssBlockEnd >= rangeMaxRelRow)
                        return;
                    target = minEssBlockEnd + 1;
                    continue;
                }

                int nextTarget = scoreRange(active, count, localFirstEss, target, minEssBlockEnd, heap);
                if (nextTarget == PostingList.END_OF_STREAM || nextTarget > rangeMaxRelRow)
                    return;
                target = nextTarget;
            }
        }

        /**
         * Sorts the fields from {@code first} on by their upper bounds in the window, or global ones. Those before it stay
         * in place, as the window only reaches to the end of a block of the globally essential fields.
         *
         * @return the first essential field, before which all fields together can't beat {@code thresh}
         */
        private int partition(FieldGroup[] active, int first, int count, float thresh, boolean useWindow)
        {
            for (int i = first + 1; i < count; i++)
            {
                FieldGroup cur = active[i];
                double curU = useWindow ? cur.windowUpper : cur.globalUpper;
                int pos = i;
                while (pos > first)
                {
                    FieldGroup prev = active[pos - 1];
                    double prevU = useWindow ? prev.windowUpper : prev.globalUpper;
                    boolean curBefore = prevU > curU || (prevU == curU && prev.fieldIndex > cur.fieldIndex);
                    if (!curBefore)
                        break;
                    active[pos] = prev;
                    pos--;
                }
                active[pos] = cur;
            }

            for (int i = 0; i < count; i++)
                scratchCombineUppers[i] = useWindow ? active[i].windowUpper : active[i].globalUpper;
            while (first < count)
            {
                double combined = prepared.combineFieldScores(scratchCombineUppers, first + 1);
                if (combined > 0.0 && Math.nextUp((float) combined) > thresh)
                    break;
                first++;
            }
            return first;
        }

        private int scoreRange(FieldGroup[] active,
                               int count,
                               int localFirstEss,
                               int target,
                               int rangeEnd,
                               TopKHeap heap) throws IOException
        {
            boolean prune = heap.isFull();
            float thresh = prune ? heap.threshold() : -1.0f;

            for (int i = localFirstEss; i < count; i++)
                active[i].advanceEssRowsInBlock(target, rangeEnd, stats);

            while (true)
            {
                queryContext.checkpointPeriodically(++rangeSteps);

                int minRow = PostingList.END_OF_STREAM;
                for (int i = localFirstEss; i < count; i++)
                {
                    int r = active[i].minRow;
                    if (r >= 0 && (minRow == PostingList.END_OF_STREAM || r < minRow))
                        minRow = r;
                }
                if (minRow == PostingList.END_OF_STREAM || minRow > rangeEnd)
                    return rangeEnd + 1;

                if (filter != null)
                {
                    if (minRow >= filter.length())
                        return PostingList.END_OF_STREAM;
                    if (!filter.get(minRow))
                    {
                        int nextValid = filter.nextSetBit(minRow);
                        if (nextValid == PostingList.END_OF_STREAM || nextValid > rangeEnd)
                            return nextValid;
                        for (int i = localFirstEss; i < count; i++)
                            active[i].advanceEssRowsInBlock(nextValid, rangeEnd, stats);
                        continue;
                    }
                }

                boolean excluded = rowExclusion != null && rowExclusion.isRowIdExcluded(rangeBase + minRow);
                Arrays.fill(rowFieldScores, 0.0);
                boolean anyEssMatched = false;

                for (int i = localFirstEss; i < count; i++)
                {
                    FieldGroup fg = active[i];
                    if (fg.minRow != minRow)
                        continue;
                    if (excluded)
                    {
                        fg.advanceEssMatchesAt(minRow);
                        continue;
                    }
                    double fieldScore = scoreEssentialFieldAt(fg, minRow);
                    if (!Double.isNaN(fieldScore))
                    {
                        rowFieldScores[fg.fieldIndex] = fieldScore;
                        anyEssMatched = true;
                    }
                }

                if (excluded || !anyEssMatched)
                    continue;

                boolean dead = false;
                if (localFirstEss > 0 && !countsBestFieldOnly)
                {
                    for (int i = localFirstEss - 1; i >= 0; i--)
                    {
                        FieldGroup fg = active[i];
                        if (fg.exhausted || fg.windowUpper == 0.0)
                            continue;
                        if (prune)
                        {
                            int uCount = 0;
                            for (int f = 0; f < rowFieldScores.length; f++)
                            {
                                if (rowFieldScores[f] > 0.0)
                                    scratchCombineUppers[uCount++] = rowFieldScores[f];
                            }
                            for (int j = 0; j <= i; j++)
                            {
                                double wu = active[j].windowUpper;
                                if (wu > 0.0)
                                    scratchCombineUppers[uCount++] = wu;
                            }
                            double bound = prepared.combineFieldScores(scratchCombineUppers, uCount);
                            if (Math.nextUp((float) bound) <= thresh)
                            {
                                dead = true;
                                break;
                            }
                        }
                        double fieldScore = probeNonEssentialFieldAt(fg, minRow);
                        if (!Double.isNaN(fieldScore))
                            rowFieldScores[fg.fieldIndex] = fieldScore;
                    }
                }
                if (dead)
                    continue;

                float exact = (float) prepared.combineFieldScores(rowFieldScores, rowFieldScores.length);
                if (offer(heap, exact, minRow, thresh))
                    return minRow + 1;
            }
        }

        private double scoreEssentialFieldAt(FieldGroup fg, int relRow) throws IOException
        {
            int matchedCount = 0;
            int matchedOfQuery = 0;
            int nextMin = PostingList.END_OF_STREAM;
            for (int i = fg.essWordStart; i < fg.activeWordCount; i++)
            {
                WordGroup wg = fg.activeWords[i];
                if (wg.minRow == relRow)
                {
                    wg.collectMatchesAt(relRow);
                    fg.matchedWords[matchedCount++] = wg;
                    matchedOfQuery += wg.multiplicity;
                }
                if (wg.minRow >= 0 && (nextMin == PostingList.END_OF_STREAM || wg.minRow < nextMin))
                    nextMin = wg.minRow;
            }
            fg.minRow = nextMin;

            if (matchedOfQuery + fg.prefixWords[fg.essWordStart] < fg.minWords)
                return Double.NaN;

            for (int i = fg.essWordStart - 1; i >= 0; i--)
            {
                if (matchedOfQuery + fg.prefixWords[i + 1] < fg.minWords)
                    return Double.NaN;
                WordGroup wg = fg.activeWords[i];
                if (wg.exhausted || wg.localUpper == 0.0)
                    continue;
                double u = wg.probeAndCollectAt(relRow, rangeMaxRelRow, stats);
                if (!Double.isNaN(u))
                {
                    fg.matchedWords[matchedCount++] = wg;
                    matchedOfQuery += wg.multiplicity;
                }
            }

            if (matchedOfQuery < fg.minWords)
                return Double.NaN;
            return computeExactFieldScore(fg, matchedCount, relRow);
        }

        private double probeNonEssentialFieldAt(FieldGroup fg, int relRow) throws IOException
        {
            int matchedCount = 0;
            int matchedOfQuery = 0;
            for (int i = fg.activeWordCount - 1; i >= 0; i--)
            {
                if (matchedOfQuery + fg.prefixWords[i + 1] < fg.minWords)
                    return Double.NaN;
                WordGroup wg = fg.activeWords[i];
                if (wg.exhausted || wg.localUpper == 0.0)
                    continue;
                double u = wg.probeAndCollectAt(relRow, rangeMaxRelRow, stats);
                if (!Double.isNaN(u))
                {
                    fg.matchedWords[matchedCount++] = wg;
                    matchedOfQuery += wg.multiplicity;
                }
            }
            if (matchedOfQuery < fg.minWords)
                return Double.NaN;
            return computeExactFieldScore(fg, matchedCount, relRow);
        }

        private double computeExactFieldScore(FieldGroup fg, int matchedCount, int relRow) throws IOException
        {
            byte norm = getEncodedNorm(fg.fieldIndex, relRow);
            double sum = 0.0;
            for (int i = 0; i < matchedCount; i++)
            {
                WordGroup wg = fg.matchedWords[i];
                float best = 0.0f;
                for (int m = 0; m < wg.matchedCursorCount; m++)
                {
                    FieldTermCursor cur = wg.matchedCursors[m];
                    float part = cur.bestPart(wg.matchedTfs[m], cur.lengthFactors[norm & 0xFF]);
                    if (part > best)
                        best = part;
                }
                sum += (double) best * wg.multiplicity;
            }
            return sum;
        }
    }

    /**
     * All {@link WordGroup}s belonging to one participating column under per-field scoring modes.
     */
    private static final class FieldGroup
    {
        final int fieldIndex;
        final int minWords;
        final WordGroup[] allWords;
        final WordGroup[] activeWords;
        final WordGroup[] matchedWords;
        // How many words of the query the first active ones are
        final int[] prefixWords;

        int activeWordCount;
        int essWordStart;
        double globalUpper;
        double windowUpper;
        boolean exhausted;
        int minRow;

        FieldGroup(int fieldIndex, int minWords, WordGroup[] allWords)
        {
            this.fieldIndex = fieldIndex;
            this.minWords = minWords;
            this.allWords = allWords;
            this.activeWords = new WordGroup[allWords.length];
            this.matchedWords = new WordGroup[allWords.length];
            this.prefixWords = new int[allWords.length + 1];
        }

        long initialMaxHits()
        {
            return maxHitsOf(allWords, minWords);
        }

        boolean init(@Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            exhausted = false;
            minRow = PostingList.END_OF_STREAM;
            activeWordCount = 0;
            for (int w = 0; w < allWords.length; w++)
            {
                WordGroup wg = allWords[w];
                if (wg.init(stats))
                    activeWords[activeWordCount++] = wg;
            }
            if (wordsOfQuery(activeWords, activeWordCount) < minWords)
            {
                exhausted = true;
                globalUpper = 0.0;
                return false;
            }
            partitionWords();
            return true;
        }

        private void partitionWords()
        {
            // Place largest words first so that the non-essential ones skip the most postings.
            for (int i = 1; i < activeWordCount; i++)
            {
                WordGroup cur = activeWords[i];
                int pos = i;
                while (pos > 0 && (activeWords[pos - 1].totalPostings < cur.totalPostings
                                   || (activeWords[pos - 1].totalPostings == cur.totalPostings
                                       && activeWords[pos - 1].wordIndex > cur.wordIndex)))
                {
                    activeWords[pos] = activeWords[pos - 1];
                    pos--;
                }
                activeWords[pos] = cur;
            }
            essWordStart = firstNeeded(activeWords, minWords);
            countPrefixWords(activeWords, activeWordCount, prefixWords);
            double sum = 0.0;
            for (int i = 0; i < activeWordCount; i++)
                sum += activeWords[i].globalUpper;
            globalUpper = sum;
        }

        private boolean compactActiveWords()
        {
            int kept = 0;
            for (int i = 0; i < activeWordCount; i++)
            {
                if (!activeWords[i].exhausted)
                    activeWords[kept++] = activeWords[i];
            }
            activeWordCount = kept;
            if (wordsOfQuery(activeWords, activeWordCount) < minWords)
            {
                exhausted = true;
                globalUpper = 0.0;
                windowUpper = 0.0;
                return false;
            }
            partitionWords();
            return true;
        }

        boolean advanceEssBlocksTo(int target) throws IOException
        {
            while (!exhausted)
            {
                boolean anyExhausted = false;
                for (int i = essWordStart; i < activeWordCount; i++)
                {
                    WordGroup wg = activeWords[i];
                    if (!wg.advanceBlockTo(target))
                        anyExhausted = true;
                }
                if (!anyExhausted)
                    return true;
                if (!compactActiveWords())
                    return false;
            }
            return false;
        }

        int minEssBlockEnd(int rangeMaxRelRow)
        {
            int end = rangeMaxRelRow;
            for (int i = essWordStart; i < activeWordCount; i++)
            {
                int wEnd = activeWords[i].minActiveBlockEnd(rangeMaxRelRow);
                if (wEnd < end)
                    end = wEnd;
            }
            return end;
        }

        double computeWindowUpper(int target, int rangeEnd, boolean essAlreadyAtBlock) throws IOException
        {
            if (exhausted)
            {
                windowUpper = 0.0;
                return 0.0;
            }
            int matchingWords = 0;
            double sum = 0.0;
            boolean anyExhausted = false;
            for (int i = 0; i < activeWordCount; i++)
            {
                WordGroup wg = activeWords[i];
                double u = (essAlreadyAtBlock && i >= essWordStart)
                           ? wg.blockUpperBound(target, rangeEnd)
                           : wg.rangeUpperBound(target, rangeEnd);
                wg.localUpper = u;
                if (wg.exhausted)
                    anyExhausted = true;
                if (u > 0.0)
                {
                    matchingWords += wg.multiplicity;
                    sum += u;
                }
            }
            if (anyExhausted && !compactActiveWords())
                return 0.0;
            if (matchingWords < minWords)
            {
                windowUpper = 0.0;
                return 0.0;
            }
            windowUpper = sum;
            return sum;
        }

        void advanceEssRowsInBlock(int target, int rangeEnd, @Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            int best = PostingList.END_OF_STREAM;
            for (int i = essWordStart; i < activeWordCount; i++)
            {
                WordGroup wg = activeWords[i];
                wg.advanceRowInBlock(target, rangeEnd, stats);
                if (wg.minRow >= 0 && (best == PostingList.END_OF_STREAM || wg.minRow < best))
                    best = wg.minRow;
            }
            minRow = best;
        }

        void advanceEssMatchesAt(int relRow) throws IOException
        {
            int nextMin = PostingList.END_OF_STREAM;
            for (int i = essWordStart; i < activeWordCount; i++)
            {
                WordGroup wg = activeWords[i];
                if (wg.minRow == relRow)
                    wg.collectMatchesAt(relRow);
                if (wg.minRow >= 0 && (nextMin == PostingList.END_OF_STREAM || wg.minRow < nextMin))
                    nextMin = wg.minRow;
            }
            minRow = nextMin;
        }
    }

    /**
     * All {@link FieldTermCursor}s belonging to one logical query word.
     */
    private static final class WordGroup
    {
        final int wordIndex;
        final int multiplicity;
        final FieldTermCursor[] cursors;
        final boolean hasShare;
        final boolean hasBest;
        final float[] scratchFieldShare;
        final int maxCoarseLevels;
        final FieldTermCursor[] matchedCursors;
        final int[] matchedTfs;

        long totalPostings;
        double globalUpper;
        double localUpper;
        double scratchCoarseUpper;
        boolean exhausted;
        int minRow;
        int matchedCursorCount;

        WordGroup(int wordIndex, int multiplicity, FieldTermCursor[] cursors, boolean hasShare, boolean hasBest, int fieldCount)
        {
            this.wordIndex = wordIndex;
            this.multiplicity = multiplicity;
            this.cursors = cursors;
            this.hasShare = hasShare;
            this.hasBest = hasBest;
            this.scratchFieldShare = hasShare ? new float[fieldCount] : null;
            this.matchedCursors = new FieldTermCursor[cursors.length];
            this.matchedTfs = new int[cursors.length];
            int maxCoarse = 0;
            for (int i = 0; i < cursors.length; i++)
            {
                if (cursors[i].coarseLevelCount > maxCoarse)
                    maxCoarse = cursors[i].coarseLevelCount;
            }
            this.maxCoarseLevels = maxCoarse;
        }

        private double combineUpper(float maxBest)
        {
            if (!hasShare)
                return (double) maxBest * multiplicity;
            double sum = hasBest ? maxBest : 0.0;
            for (int f = 0; f < scratchFieldShare.length; f++)
                sum += scratchFieldShare[f];
            return sum * multiplicity;
        }

        long initialPostingCount()
        {
            long sum = 0L;
            for (int i = 0; i < cursors.length; i++)
                sum += cursors[i].postingCount;
            return sum;
        }

        boolean init(@Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            exhausted = false;
            minRow = PostingList.END_OF_STREAM;
            long postings = 0L;
            float maxUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            boolean anyActive = false;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (stats != null && c.external != null)
                    stats.totalBlocks += c.blockCount;
                if (c.init())
                {
                    anyActive = true;
                    postings += c.postingCount;
                    float u = c.ensureGlobalUpper();
                    if (u > maxUpper)
                        maxUpper = u;
                    if (hasShare && c.globalShareUpper > scratchFieldShare[c.fieldIndex])
                        scratchFieldShare[c.fieldIndex] = c.globalShareUpper;
                }
            }
            if (!anyActive)
            {
                exhausted = true;
                return false;
            }
            totalPostings = Math.max(1L, postings);
            globalUpper = combineUpper(maxUpper);
            return true;
        }

        boolean advanceBlockTo(int targetRel) throws IOException
        {
            boolean anyActive = false;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.curBlockMaxRelRow < targetRel && !c.advanceBlockTo(targetRel))
                    continue;
                anyActive = true;
            }
            if (!anyActive)
                exhausted = true;
            return anyActive;
        }

        int minActiveBlockEnd(int rangeMaxRelRow)
        {
            int end = rangeMaxRelRow;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (!c.exhausted && c.curBlockMaxRelRow < end)
                    end = c.curBlockMaxRelRow;
            }
            return end;
        }

        int coarseEndAndUpper(int level, int rangeMaxRelRow) throws IOException
        {
            int end = rangeMaxRelRow;
            float maxUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.coarseLevelCount > 0)
                {
                    int lvl = Math.min(level, c.coarseLevelCount - 1);
                    int shift = (lvl + 1) * V10Bm25Impacts.SKIP_FANOUT_SHIFT;
                    int nodeIdx = c.curBlockIdx >>> shift;
                    float u = c.coarseUpperBound(lvl, nodeIdx);
                    if (u > maxUpper)
                        maxUpper = u;
                    if (hasShare && c.coarseNodeShareUpper[lvl] > scratchFieldShare[c.fieldIndex])
                        scratchFieldShare[c.fieldIndex] = c.coarseNodeShareUpper[lvl];
                    int cEnd = c.coarseMaxRelRow[lvl];
                    if (cEnd < end)
                        end = cEnd;
                }
                else
                {
                    float u = c.blockUpperBound();
                    if (u > maxUpper)
                        maxUpper = u;
                    if (hasShare && c.curBlockShareUpper > scratchFieldShare[c.fieldIndex])
                        scratchFieldShare[c.fieldIndex] = c.curBlockShareUpper;
                    if (c.curBlockMaxRelRow < end)
                        end = c.curBlockMaxRelRow;
                }
            }
            scratchCoarseUpper = combineUpper(maxUpper);
            return end;
        }

        double blockUpperBound(int targetRel, int rangeEndRel) throws IOException
        {
            float maxUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.curBlockMinRelRow() > rangeEndRel)
                    continue;
                float u = c.blockUpperBound();
                if (u > maxUpper)
                    maxUpper = u;
                if (hasShare && c.curBlockShareUpper > scratchFieldShare[c.fieldIndex])
                    scratchFieldShare[c.fieldIndex] = c.curBlockShareUpper;
            }
            return combineUpper(maxUpper);
        }

        double blockUpperAt(int relRow) throws IOException
        {
            float maxUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.curBlockMaxRelRow < relRow && !c.advanceBlockTo(relRow))
                    continue;
                if (c.curBlockMinRelRow() > relRow)
                    continue;
                float u = c.blockUpperBound();
                if (u > maxUpper)
                    maxUpper = u;
                if (hasShare && c.curBlockShareUpper > scratchFieldShare[c.fieldIndex])
                    scratchFieldShare[c.fieldIndex] = c.curBlockShareUpper;
            }
            return combineUpper(maxUpper);
        }

        double rangeUpperBound(int fromRel, int toRel) throws IOException
        {
            if (exhausted)
                return 0.0;
            float maxUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            boolean anyLeft = false;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                float u = c.rangeUpperBound(fromRel, toRel);
                if (!c.exhausted)
                    anyLeft = true;
                if (u > maxUpper)
                    maxUpper = u;
                if (hasShare && c.scratchRangeShareUpper > scratchFieldShare[c.fieldIndex])
                    scratchFieldShare[c.fieldIndex] = c.scratchRangeShareUpper;
            }
            if (!anyLeft)
                exhausted = true;
            return combineUpper(maxUpper);
        }

        void advanceRowInBlock(int targetRel, int rangeEndRel, @Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            int best = PostingList.END_OF_STREAM;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.row < targetRel)
                {
                    if (c.curBlockMaxRelRow < targetRel && !c.advanceBlockTo(targetRel))
                        continue;
                    if (c.curBlockMinRelRow() > rangeEndRel)
                        continue;
                    c.row = c.advanceRowInBlock(targetRel, stats);
                }
                if (c.row >= 0 && (best == PostingList.END_OF_STREAM || c.row < best))
                    best = c.row;
            }
            minRow = best;
        }

        /**
         * Collects every field cursor positioned at {@code relRow}, advances those cursors to their
         * next row in block, recomputes {@link #minRow}, and returns the Pareto doc-level upper bound
         * for this word at {@code relRow}.
         */
        double collectMatchesAt(int relRow) throws IOException
        {
            matchedCursorCount = 0;
            float bestUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            int nextMin = PostingList.END_OF_STREAM;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.row == relRow)
                {
                    int tf = c.currentFreq();
                    matchedCursors[matchedCursorCount] = c;
                    matchedTfs[matchedCursorCount] = tf;
                    matchedCursorCount++;
                    float docUpper = c.docUpperBound(tf);
                    if (docUpper > bestUpper)
                        bestUpper = docUpper;
                    if (hasShare && c.scratchDocShareUpper > scratchFieldShare[c.fieldIndex])
                        scratchFieldShare[c.fieldIndex] = c.scratchDocShareUpper;
                    c.row = c.nextRowInBlock();
                }
                if (c.row >= 0 && (nextMin == PostingList.END_OF_STREAM || c.row < nextMin))
                    nextMin = c.row;
            }
            minRow = nextMin;
            return combineUpper(bestUpper);
        }

        /**
         * Lazily probes a non-essential word at {@code relRow}, returning its per-doc upper bound or
         * {@link Double#NaN} if none of its field cursors contain {@code relRow}.
         */
        double probeAndCollectAt(int relRow, int rangeMaxRelRow, @Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            matchedCursorCount = 0;
            float bestUpper = 0.0f;
            if (hasShare)
                Arrays.fill(scratchFieldShare, 0.0f);
            boolean anyActive = false;
            for (int i = 0; i < cursors.length; i++)
            {
                FieldTermCursor c = cursors[i];
                if (c.exhausted)
                    continue;
                if (c.curBlockMaxRelRow < relRow && !c.advanceBlockTo(relRow))
                    continue;
                anyActive = true;
                if (c.curBlockMinRelRow() > relRow)
                    continue;
                if (c.row < relRow)
                    c.row = c.advanceRowInBlock(relRow, stats);
                if (c.row == relRow)
                {
                    int tf = c.currentFreq();
                    matchedCursors[matchedCursorCount] = c;
                    matchedTfs[matchedCursorCount] = tf;
                    matchedCursorCount++;
                    float docUpper = c.docUpperBound(tf);
                    if (docUpper > bestUpper)
                        bestUpper = docUpper;
                    if (hasShare && c.scratchDocShareUpper > scratchFieldShare[c.fieldIndex])
                        scratchFieldShare[c.fieldIndex] = c.scratchDocShareUpper;
                    c.row = c.nextRowInBlock();
                }
            }
            if (!anyActive)
                exhausted = true;
            return matchedCursorCount == 0 ? Double.NaN : combineUpper(bestUpper);
        }

        void reset()
        {
            exhausted = false;
            minRow = PostingList.END_OF_STREAM;
            for (int i = 0; i < cursors.length; i++)
                cursors[i].reset();
        }

        void releaseBuffers()
        {
            for (int i = 0; i < cursors.length; i++)
                cursors[i].releaseBuffers();
        }

        void closePostings()
        {
            for (int i = 0; i < cursors.length; i++)
                FileUtils.closeQuietly(cursors[i].postings);
        }
    }

    /**
     * Posting-list cursor for a single (field, term) pair, operating in sub-range relative row IDs
     * {@code relRow = localRow + rowShift} bounded by {@code [0..rangeMaxRelRow]}.
     */
    private static final class FieldTermCursor
    {
        final int fieldIndex;
        final PostingList postings;
        @Nullable
        final V10PostingList external;
        final boolean hasImpacts;
        final int blockCount;
        final int coarseLevelCount;
        final int postingCount;
        final int rowShift;
        final int rangeMaxRelRow;
        final float bestWeight;
        final float shareWeight;
        final boolean hasShare;
        final boolean hasBest;
        final boolean usePart27;
        final float[] lengthFactors;
        final boolean lazyFreqs;

        // Current block state
        int curBlockIdx;
        int curBlockMinRelRow;
        int curBlockMaxRelRow;
        int decodedBlockIdx;
        int curBlockFreqReads;
        int prevBlockFreqReads;
        int[] blockRows;
        int[] blockFreqs;
        int blockLen;
        int blockPos;
        boolean constFreq;
        int cFreq;
        int row;
        boolean exhausted;

        // Materialized inline postings (filtered to [0..rangeMaxRelRow]) for non-impact lists
        int[] inlineRows;
        int[] inlineFreqs;
        int inlineLen;

        // Pareto impact caches
        final int[] curBlockFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        final byte[] curBlockNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        int curBlockCount;
        int curBlockImpactIdx;
        float curBlockUpper;
        float curBlockShareUpper;

        final int[] rangeImpFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        final byte[] rangeImpNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        final int[] coarseNodeIdx;
        final float[] coarseNodeUpper;
        final float[] coarseNodeShareUpper;
        final int[] coarseMaxRelRow;
        float globalUpper;
        float globalShareUpper;
        boolean globalUpperComputed;
        float scratchRangeShareUpper;
        float scratchDocShareUpper;

        FieldTermCursor(int fieldIndex,
                        PostingList postings,
                        int rowShift,
                        int rangeMaxRelRow,
                        float bestWeight,
                        float shareWeight,
                        boolean hasShare,
                        boolean hasBest,
                        boolean usePart27,
                        float[] lengthFactors,
                        boolean hasFilter) throws IOException
        {
            this.fieldIndex = fieldIndex;
            this.postings = postings;
            this.rowShift = rowShift;
            this.rangeMaxRelRow = rangeMaxRelRow;
            this.bestWeight = bestWeight;
            this.shareWeight = shareWeight;
            this.hasShare = hasShare;
            this.hasBest = hasBest;
            this.usePart27 = usePart27;
            this.lengthFactors = lengthFactors;
            this.postingCount = Math.max(1, postings.size());

            if (postings instanceof V10PostingList && ((V10PostingList) postings).hasBlockImpacts())
            {
                this.external = (V10PostingList) postings;
                this.hasImpacts = true;
                this.lazyFreqs = hasFilter;
                this.blockCount = external.blockCount();
                this.coarseLevelCount = external.coarseLevelCount();
                this.coarseNodeIdx = new int[coarseLevelCount];
                this.coarseNodeUpper = new float[coarseLevelCount];
                this.coarseNodeShareUpper = hasShare ? new float[coarseLevelCount] : null;
                this.coarseMaxRelRow = new int[coarseLevelCount];
            }
            else
            {
                this.external = null;
                this.hasImpacts = false;
                this.lazyFreqs = false;
                this.blockCount = 0;
                this.coarseLevelCount = 0;
                this.coarseNodeIdx = null;
                this.coarseNodeUpper = null;
                this.coarseNodeShareUpper = null;
                this.coarseMaxRelRow = null;
            }
            resetState();
        }

        float bestPart(int tf, float lf)
        {
            return usePart27 ? RankedText.partWithShare(bestWeight, tf, lf) : RankedText.part(bestWeight, tf, lf);
        }

        float sharePart(int tf, float lf)
        {
            return RankedText.partWithShare(shareWeight, tf, lf);
        }

        private void resetState()
        {
            curBlockIdx = -1;
            curBlockMinRelRow = 0;
            curBlockMaxRelRow = -1;
            decodedBlockIdx = -1;
            curBlockFreqReads = 0;
            prevBlockFreqReads = 0;
            blockRows = null;
            blockFreqs = null;
            blockLen = 0;
            blockPos = 0;
            row = -1;
            exhausted = false;
            curBlockImpactIdx = -1;
            if (coarseNodeIdx != null)
                Arrays.fill(coarseNodeIdx, -1);
        }

        void reset()
        {
            resetState();
            if (external != null)
                external.reset();
            else if (postings instanceof V10PostingList.InMemoryView)
                ((V10PostingList.InMemoryView) postings).reset();
        }

        void releaseBuffers()
        {
            if (external != null)
                external.releaseBuffers();
        }

        boolean init() throws IOException
        {
            if (hasImpacts)
            {
                if (blockCount == 0)
                {
                    exhausted = true;
                    return false;
                }
                return advanceBlockTo(0);
            }

            if (inlineRows == null)
            {
                int cap = Math.max(1, postings.size());
                int[] rows = new int[cap];
                int[] freqs = new int[cap];
                int n = 0;
                int localRow;
                while ((localRow = postings.nextPosting()) != PostingList.END_OF_STREAM)
                {
                    long rel = (long) localRow + rowShift;
                    if (rel < 0L)
                        continue;
                    if (rel > rangeMaxRelRow)
                        break;
                    if (n == rows.length)
                    {
                        rows = Arrays.copyOf(rows, n * 2);
                        freqs = Arrays.copyOf(freqs, n * 2);
                    }
                    rows[n] = (int) rel;
                    freqs[n] = postings.frequency();
                    n++;
                }
                inlineRows = rows;
                inlineFreqs = freqs;
                inlineLen = n;
            }

            if (inlineLen == 0)
            {
                exhausted = true;
                return false;
            }
            curBlockIdx = 0;
            decodedBlockIdx = 0;
            blockRows = inlineRows;
            blockFreqs = inlineFreqs;
            blockLen = inlineLen;
            blockPos = 0;
            constFreq = false;
            curBlockMinRelRow = inlineRows[0];
            curBlockMaxRelRow = inlineRows[inlineLen - 1];
            row = -1;
            return true;
        }

        int curBlockMinRelRow()
        {
            return exhausted ? PostingList.END_OF_STREAM : curBlockMinRelRow;
        }

        boolean advanceBlockTo(int targetRel) throws IOException
        {
            if (exhausted)
                return false;
            if (!hasImpacts)
            {
                if (targetRel > curBlockMaxRelRow)
                {
                    exhausted = true;
                    row = PostingList.END_OF_STREAM;
                    return false;
                }
                return true;
            }

            if (curBlockIdx >= 0 && curBlockMaxRelRow >= targetRel)
                return true;

            long targetLocalLong = (long) targetRel - rowShift;
            int targetLocal = targetLocalLong <= 0L ? 0 : (targetLocalLong > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) targetLocalLong);
            int startBlock = curBlockIdx < 0 ? 0 : curBlockIdx + 1;
            int b = external.findBlock(startBlock, targetLocal);
            if (b >= blockCount)
            {
                exhausted = true;
                row = PostingList.END_OF_STREAM;
                return false;
            }
            long minRel = b == 0 ? 0L : (long) external.blockMaxRowId(b - 1) + 1L + rowShift;
            if (minRel > rangeMaxRelRow)
            {
                exhausted = true;
                row = PostingList.END_OF_STREAM;
                return false;
            }
            curBlockIdx = b;
            curBlockMinRelRow = minRel <= 0L ? 0 : (int) minRel;
            long maxRel = (long) external.blockMaxRowId(b) + rowShift;
            curBlockMaxRelRow = maxRel > rangeMaxRelRow ? rangeMaxRelRow : (int) maxRel;
            if (decodedBlockIdx != b)
                row = -1;
            return true;
        }

        float ensureGlobalUpper() throws IOException
        {
            if (globalUpperComputed)
                return globalUpper;
            globalUpperComputed = true;
            if (!hasImpacts)
            {
                int maxTf = 1;
                for (int i = 0; i < inlineLen; i++)
                {
                    if (inlineFreqs[i] > maxTf)
                        maxTf = inlineFreqs[i];
                }
                globalUpper = hasBest ? bestPart(maxTf, lengthFactors[0]) : 0.0f;
                globalShareUpper = hasShare ? sharePart(maxTf, lengthFactors[0]) : 0.0f;
                return globalUpper;
            }

            float maxBest = 0.0f;
            float maxShare = 0.0f;
            if (coarseLevelCount > 0)
            {
                int topLevel = coarseLevelCount - 1;
                int shift = (topLevel + 1) * V10Bm25Impacts.SKIP_FANOUT_SHIFT;
                int nodeCount = (blockCount + (1 << shift) - 1) >>> shift;
                for (int n = 0; n < nodeCount; n++)
                {
                    int cnt = external.loadCoarseImpacts(topLevel, n, rangeImpFreqs, rangeImpNorms);
                    if (hasBest)
                    {
                        float u = paretoBestUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (u > maxBest)
                            maxBest = u;
                    }
                    if (hasShare)
                    {
                        float su = paretoShareUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (su > maxShare)
                            maxShare = su;
                    }
                }
            }
            else
            {
                for (int b = 0; b < blockCount; b++)
                {
                    int cnt = external.loadBlockImpacts(b, rangeImpFreqs, rangeImpNorms);
                    if (hasBest)
                    {
                        float u = paretoBestUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (u > maxBest)
                            maxBest = u;
                    }
                    if (hasShare)
                    {
                        float su = paretoShareUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (su > maxShare)
                            maxShare = su;
                    }
                }
            }
            globalUpper = maxBest;
            globalShareUpper = maxShare;
            return globalUpper;
        }

        float blockUpperBound() throws IOException
        {
            if (!hasImpacts)
            {
                ensureGlobalUpper();
                curBlockShareUpper = globalShareUpper;
                return globalUpper;
            }
            if (curBlockImpactIdx != curBlockIdx)
            {
                curBlockCount = external.loadBlockImpacts(curBlockIdx, curBlockFreqs, curBlockNorms);
                curBlockUpper = hasBest ? paretoBestUpperBound(curBlockFreqs, curBlockNorms, curBlockCount) : 0.0f;
                curBlockShareUpper = hasShare ? paretoShareUpperBound(curBlockFreqs, curBlockNorms, curBlockCount) : 0.0f;
                curBlockImpactIdx = curBlockIdx;
            }
            return curBlockUpper;
        }

        float coarseUpperBound(int level, int nodeIdx) throws IOException
        {
            if (coarseNodeIdx[level] != nodeIdx)
            {
                int cnt = external.loadCoarseImpacts(level, nodeIdx, rangeImpFreqs, rangeImpNorms);
                coarseNodeUpper[level] = hasBest ? paretoBestUpperBound(rangeImpFreqs, rangeImpNorms, cnt) : 0.0f;
                if (hasShare)
                    coarseNodeShareUpper[level] = paretoShareUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                long maxRel = (long) external.coarseMaxRowId(level, nodeIdx) + rowShift;
                coarseMaxRelRow[level] = maxRel > rangeMaxRelRow ? rangeMaxRelRow : (int) maxRel;
                coarseNodeIdx[level] = nodeIdx;
            }
            return coarseNodeUpper[level];
        }

        float rangeUpperBound(int fromRel, int toRel) throws IOException
        {
            scratchRangeShareUpper = 0.0f;
            if (exhausted)
                return 0.0f;
            if (!hasImpacts)
            {
                if (fromRel > curBlockMaxRelRow)
                {
                    exhausted = true;
                    return 0.0f;
                }
                if (toRel < inlineRows[0])
                    return 0.0f;
                float u = ensureGlobalUpper();
                scratchRangeShareUpper = globalShareUpper;
                return u;
            }

            if (curBlockMaxRelRow < fromRel && !advanceBlockTo(fromRel))
                return 0.0f;

            long toLocalLong = (long) toRel - rowShift;
            if (toLocalLong < 0L)
                return 0.0f;
            int toLocal = toLocalLong > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) toLocalLong;

            int b = curBlockIdx;
            if (b > 0 && external.blockMaxRowId(b - 1) >= toLocal)
                return 0.0f;

            float maxBest = 0.0f;
            float maxShare = 0.0f;
            while (b < blockCount)
            {
                if (b > 0 && external.blockMaxRowId(b - 1) >= toLocal)
                    break;
                if (coarseLevelCount > 0 && (b & V10Bm25Impacts.SKIP_FANOUT_MASK) == 0)
                {
                    int usedSpan = 0;
                    for (int lvl = coarseLevelCount - 1; lvl >= 0; lvl--)
                    {
                        int shift = (lvl + 1) * V10Bm25Impacts.SKIP_FANOUT_SHIFT;
                        int span = 1 << shift;
                        if ((b & (span - 1)) != 0)
                            continue;
                        int nodeIdx = b >>> shift;
                        int nodeMax = external.coarseMaxRowId(lvl, nodeIdx);
                        if (nodeMax <= toLocal || b + span >= blockCount)
                        {
                            float u = coarseUpperBound(lvl, nodeIdx);
                            if (u > maxBest)
                                maxBest = u;
                            if (hasShare && coarseNodeShareUpper[lvl] > maxShare)
                                maxShare = coarseNodeShareUpper[lvl];
                            usedSpan = span;
                            break;
                        }
                    }
                    if (usedSpan > 0)
                    {
                        b += Math.min(usedSpan, blockCount - b);
                        continue;
                    }
                }

                if (b == curBlockIdx)
                {
                    float u = blockUpperBound();
                    if (u > maxBest)
                        maxBest = u;
                    if (hasShare && curBlockShareUpper > maxShare)
                        maxShare = curBlockShareUpper;
                }
                else
                {
                    int cnt = external.loadBlockImpacts(b, rangeImpFreqs, rangeImpNorms);
                    if (hasBest)
                    {
                        float u = paretoBestUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (u > maxBest)
                            maxBest = u;
                    }
                    if (hasShare)
                    {
                        float su = paretoShareUpperBound(rangeImpFreqs, rangeImpNorms, cnt);
                        if (su > maxShare)
                            maxShare = su;
                    }
                }
                if (external.blockMaxRowId(b) >= toLocal)
                    break;
                b++;
            }
            scratchRangeShareUpper = maxShare;
            return maxBest;
        }

        float docUpperBound(int tf)
        {
            float lf = (hasImpacts && curBlockImpactIdx == curBlockIdx)
                       ? lengthFactors[V10Bm25Impacts.minUnsignedNormForFreq(curBlockFreqs, curBlockNorms, curBlockCount, tf)]
                       : lengthFactors[0];
            scratchDocShareUpper = hasShare ? sharePart(tf, lf) : 0.0f;
            return hasBest ? bestPart(tf, lf) : 0.0f;
        }

        private float paretoBestUpperBound(int[] freqs, byte[] norms, int count)
        {
            float best = 0.0f;
            for (int i = 0; i < count; i++)
            {
                float p = bestPart(freqs[i], lengthFactors[norms[i] & 0xFF]);
                if (p > best)
                    best = p;
            }
            return best;
        }

        private float paretoShareUpperBound(int[] freqs, byte[] norms, int count)
        {
            float best = 0.0f;
            for (int i = 0; i < count; i++)
            {
                float p = sharePart(freqs[i], lengthFactors[norms[i] & 0xFF]);
                if (p > best)
                    best = p;
            }
            return best;
        }

        int advanceRowInBlock(int targetRel, @Nullable V10Bm25Scorer.Stats stats) throws IOException
        {
            if (exhausted)
                return PostingList.END_OF_STREAM;

            if (hasImpacts)
            {
                if (decodedBlockIdx != curBlockIdx)
                {
                    if (decodedBlockIdx >= 0)
                        prevBlockFreqReads = curBlockFreqReads;
                    curBlockFreqReads = 0;
                    blockLen = external.loadBlock(curBlockIdx);
                    if (stats != null)
                        stats.blocksDecoded++;
                    blockRows = external.currentBlockRows();
                    if (!lazyFreqs)
                    {
                        external.prepareCurrentBlockFrequencies(blockLen);
                        constFreq = external.isCurrentBlockFreqConstant();
                        cFreq = external.currentBlockConstantFreq();
                        blockFreqs = constFreq ? null : external.currentBlockFreqs();
                    }
                    else if (prevBlockFreqReads > V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD)
                    {
                        external.prepareCurrentBlockFrequencies(prevBlockFreqReads);
                    }
                    blockPos = 0;
                    decodedBlockIdx = curBlockIdx;
                }
                long targetLocalLong = (long) targetRel - rowShift;
                int targetLocal = targetLocalLong <= 0L ? 0 : (targetLocalLong > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) targetLocalLong);
                blockPos = V10PostingList.firstFrom(blockRows, blockPos, blockLen, targetLocal);
                if (blockPos == blockLen)
                    return PostingList.END_OF_STREAM;
                long rel = (long) blockRows[blockPos] + rowShift;
                if (rel > rangeMaxRelRow)
                {
                    blockPos = blockLen;
                    return PostingList.END_OF_STREAM;
                }
                return (int) rel;
            }

            // Non-impact inline rows are already stored in relRow coordinates within [0..rangeMaxRelRow].
            blockPos = V10PostingList.firstFrom(blockRows, blockPos, blockLen, targetRel);
            if (blockPos == blockLen)
                return PostingList.END_OF_STREAM;
            return blockRows[blockPos];
        }

        int currentFreq() throws IOException
        {
            if (lazyFreqs)
            {
                curBlockFreqReads++;
                return external.currentBlockFreqAtChecked(blockPos);
            }
            return constFreq ? cFreq : blockFreqs[blockPos];
        }

        int nextRowInBlock()
        {
            blockPos++;
            if (blockPos >= blockLen)
                return PostingList.END_OF_STREAM;
            if (hasImpacts)
            {
                long rel = (long) blockRows[blockPos] + rowShift;
                if (rel > rangeMaxRelRow)
                {
                    blockPos = blockLen;
                    return PostingList.END_OF_STREAM;
                }
                return (int) rel;
            }
            return blockRows[blockPos];
        }
    }
}
