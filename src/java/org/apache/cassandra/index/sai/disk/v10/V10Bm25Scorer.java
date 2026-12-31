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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.FullDrainCollector;
import org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.TopKHeap;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.DocBm25Stats;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.lucene.util.SparseFixedBitSet;

import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.MAX_WAND_REFILL_PASSES;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.isAlreadyEmitted;
import static org.apache.cassandra.index.sai.disk.v10.V10Bm25TopK.nextRefillBatchK;

/**
 * MaxScore / Block-Max AND top-K BM25 scorer for SAI format JA segments.
 * <p>
 * Computes exact {@link BM25Utils#termScore(int, int, double, double)} scores while skipping
 * factor-8 coarse skip nodes, 128-row blocks, non-lead frequency payloads, and {@link DocLengthsReader}
 * lookups whose provable Pareto-skyline upper bound cannot beat the current K-th score. If a caller
 * drains past the initial top-K batch because of tombstones, overwrites, multi-segment merges, or
 * post-filtering, subsequent batches refill lazily in strict {@code (score DESC, rowId ASC)} order
 * until every matching row in the segment has been emitted.
 */
@NotThreadSafe
public final class V10Bm25Scorer
{
    private static final int BYPASS_MIN_TERMS = 4;
    private static final int BYPASS_SMALL_LEAD_MIN = 256;
    private static final int ADAPTIVE_BAILOUT_WINDOWS = 16;
    private static final double K1_ONE_MINUS_B = BM25Utils.K1 * (1 - BM25Utils.B);
    private static final double FLOAT_ROUNDING_GUARD = 1.0 - 1e-6;

    /** Optional per-query execution counters for unit tests. */
    public static final class Stats
    {
        public long totalBlocks;
        public long blocksDecoded;
        public long superblocksSkipped;
        public long docLenReads;
        public long docLenReadsAvoided;
        public long impactsDecoded;
        public int passes;

        public long blocksSkipped()
        {
            return Math.max(0L, totalBlocks - blocksDecoded);
        }
    }

    private V10Bm25Scorer()
    {
    }

    /**
     * Scores a format JA segment with block-max top-K pruning and lazy refill.
     * Takes ownership of {@code postingLists}, {@code docLengthsReader}, and {@code pkm} once returned.
     */
    public static CloseableIterator<PrimaryKeyWithSortKey> score(SSTableId<?> sstableId,
                                                                 PrimaryKeyMap pkm,
                                                                 IndexContext indexContext,
                                                                 long segmentRowIdOffset,
                                                                 DocLengthsReader docLengthsReader,
                                                                 PostingList[] postingLists,
                                                                 List<ByteBuffer> queryTerms,
                                                                 DocBm25Stats docStats,
                                                                 QueryContext queryContext,
                                                                 int limit,
                                                                 @Nullable SparseFixedBitSet filter,
                                                                 @Nullable Stats stats) throws IOException
    {
        int termCount = postingLists.length;
        double avgDocLength = docStats.getAvgDocLength();
        long docCount = docStats.getDocCount();
        Map<ByteBuffer, Long> docFreqs = docStats.getFrequencies();

        double[] origIdfs = new double[termCount];
        for (int i = 0; i < termCount; i++)
        {
            Long df = docFreqs.get(queryTerms.get(i));
            origIdfs[i] = BM25Utils.idf(docCount, df.longValue());
        }

        double[] normLenTerm = buildNormLenTermTable(avgDocLength);
        V10Bm25Iterator iterator = new V10Bm25Iterator(sstableId,
                                                       pkm,
                                                       indexContext,
                                                       segmentRowIdOffset,
                                                       docLengthsReader,
                                                       postingLists,
                                                       origIdfs,
                                                       avgDocLength,
                                                       normLenTerm,
                                                       queryContext,
                                                       Math.max(1, limit),
                                                       filter,
                                                       stats);
        iterator.fillInitialBatch();
        if (!iterator.hasBufferedRows())
        {
            iterator.close();
            return CloseableIterator.emptyIterator();
        }
        return iterator;
    }

    private static double[] buildNormLenTermTable(double avgDocLength)
    {
        double lenScale = ((double) BM25Utils.K1 * BM25Utils.B / avgDocLength) * FLOAT_ROUNDING_GUARD;
        double[] table = new double[256];
        for (int n = 0; n < 256; n++)
            table[n] = lenScale * V10Bm25Impacts.decodeNormUnsigned(n);
        return table;
    }

    private static double paretoUpperBound(int[] freqs,
                                           byte[] norms,
                                           int count,
                                           int sharedMinNorm,
                                           double idf,
                                           double[] normLenTerm)
    {
        double best = 0.0;
        for (int i = 0; i < count; i++)
        {
            int f = freqs[i];
            int n = norms[i] & 0xFF;
            if (sharedMinNorm > n)
                n = sharedMinNorm;
            double score = idf / (1.0 + (K1_ONE_MINUS_B + normLenTerm[n]) / f);
            if (score > best)
                best = score;
        }
        return best;
    }

    // Later rows have higher rowId and lose ties at thresh, so <= thresh can be skipped.
    private static int minCompetitiveFreq(int maxFreq,
                                          double idf,
                                          double lenTerm,
                                          double otherUpper,
                                          float thresh)
    {
        if (maxFreq <= 1 || maxFreq == Integer.MAX_VALUE)
            return 1;
        if (Math.nextUp((float) (idf / (1.0 + lenTerm) + otherUpper)) > thresh)
            return 1;
        if (idf <= 0.0)
            return maxFreq;
        double need = (double) thresh - otherUpper;
        if (need <= 0.0)
            return 1;
        double denom = idf - need;
        int seed;
        if (denom <= 0.0)
        {
            seed = maxFreq;
        }
        else
        {
            double raw = (lenTerm * need) / denom;
            seed = raw >= maxFreq ? maxFreq : Math.max(2, (int) raw);
        }

        if (Math.nextUp((float) (idf / (1.0 + lenTerm / seed) + otherUpper)) > thresh)
        {
            if (seed == 2 || Math.nextUp((float) (idf / (1.0 + lenTerm / (seed - 1)) + otherUpper)) <= thresh)
                return seed;
            if (seed == 3 || Math.nextUp((float) (idf / (1.0 + lenTerm / (seed - 2)) + otherUpper)) <= thresh)
                return seed - 1;
            int lo = 2;
            int hi = seed - 2;
            while (lo < hi)
            {
                int mid = (lo + hi) >>> 1;
                if (Math.nextUp((float) (idf / (1.0 + lenTerm / mid) + otherUpper)) > thresh)
                    hi = mid;
                else
                    lo = mid + 1;
            }
            return lo;
        }
        if (seed == maxFreq)
            return maxFreq;
        if (Math.nextUp((float) (idf / (1.0 + lenTerm / (seed + 1)) + otherUpper)) > thresh)
            return seed + 1;
        if (seed + 1 == maxFreq)
            return maxFreq;
        int lo = seed + 2;
        int hi = maxFreq;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (Math.nextUp((float) (idf / (1.0 + lenTerm / mid) + otherUpper)) > thresh)
                hi = mid;
            else
                lo = mid + 1;
        }
        return lo;
    }

    private static final class V10Bm25Iterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final SSTableId<?> sstableId;
        private final PrimaryKeyMap pkm;
        private final IndexContext indexContext;
        private final long segmentRowIdOffset;
        private final DocLengthsReader docLengthsReader;
        private final PostingList[] postingLists;
        private final double[] sortedIdfs;
        private final int[] origToSorted;
        private final double avgDocLength;
        private final double[] normLenTerm;
        private final QueryContext queryContext;
        private final int initialLimit;
        @Nullable
        private final SparseFixedBitSet filter;
        @Nullable
        private final Stats stats;

        private final TermCursor[] cursors;
        private final boolean singleTerm;
        private final boolean anyCoarseLevels;

        // Reusable scratch arrays
        private final int[] singleImpFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        private final byte[] singleImpNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        private final int[] singleBlockKept;
        private final double[] termWindowUpper;
        private final double[] suffixUpper;
        private final int[] matchedFreqs;

        // Current sorted batch ready to emit in (score DESC, rowId ASC) order
        private int[] batchRowIds;
        private float[] batchScores;
        private int batchPos;
        private int batchLen;

        // Refill state
        private int passCount = 0;
        private int currentBatchK;
        private boolean hasCeiling = false;
        private float ceilingScore;
        private int ceilingRowId;
        private boolean exhausted = false;
        private boolean sourcesClosed = false;
        private boolean closed = false;

        V10Bm25Iterator(SSTableId<?> sstableId,
                        PrimaryKeyMap pkm,
                        IndexContext indexContext,
                        long segmentRowIdOffset,
                        DocLengthsReader docLengthsReader,
                        PostingList[] rawPostings,
                        double[] origIdfs,
                        double avgDocLength,
                        double[] normLenTerm,
                        QueryContext queryContext,
                        int initialLimit,
                        @Nullable SparseFixedBitSet filter,
                        @Nullable Stats stats) throws IOException
        {
            this.sstableId = sstableId;
            this.pkm = pkm;
            this.indexContext = indexContext;
            this.segmentRowIdOffset = segmentRowIdOffset;
            this.docLengthsReader = docLengthsReader;
            this.avgDocLength = avgDocLength;
            this.normLenTerm = normLenTerm;
            this.queryContext = queryContext;
            this.initialLimit = initialLimit;
            this.currentBatchK = initialLimit;
            this.filter = filter;
            this.stats = stats;

            int termCount = rawPostings.length;
            this.singleTerm = termCount == 1;
            this.singleBlockKept = (singleTerm && filter != null) ? new int[Bp128.BLOCK_SIZE] : null;

            // Order query terms by ascending posting list size so the rarest term drives intersection.
            Integer[] order = new Integer[termCount];
            for (int i = 0; i < termCount; i++)
                order[i] = Integer.valueOf(i);
            if (termCount > 1)
            {
                Arrays.sort(order, (a, b) -> {
                    int cmp = Integer.compare(rawPostings[a.intValue()].size(), rawPostings[b.intValue()].size());
                    return cmp != 0 ? cmp : Integer.compare(a.intValue(), b.intValue());
                });
            }

            this.postingLists = new PostingList[termCount];
            this.sortedIdfs = new double[termCount];
            this.origToSorted = new int[termCount];
            this.cursors = new TermCursor[termCount];
            boolean hasCoarse = false;
            for (int s = 0; s < termCount; s++)
            {
                int origIdx = order[s].intValue();
                this.postingLists[s] = rawPostings[origIdx];
                this.sortedIdfs[s] = origIdfs[origIdx];
                this.origToSorted[origIdx] = s;
                if (!singleTerm)
                {
                    TermCursor cursor = new TermCursor(this.postingLists[s]);
                    this.cursors[s] = cursor;
                    if (cursor.coarseLevelCount > 0)
                        hasCoarse = true;
                }
            }
            this.anyCoarseLevels = hasCoarse;
            this.termWindowUpper = singleTerm ? null : new double[termCount];
            this.suffixUpper = singleTerm ? null : new double[termCount];
            this.matchedFreqs = singleTerm ? null : new int[termCount];
        }

        void fillInitialBatch() throws IOException
        {
            runBatch(initialLimit, false);
        }

        boolean hasBufferedRows()
        {
            return batchPos < batchLen;
        }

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

            int rowId = batchRowIds[batchPos];
            float score = batchScores[batchPos];
            batchPos++;
            ceilingScore = score;
            ceilingRowId = rowId;
            hasCeiling = true;
            return new PrimaryKeyWithScore(indexContext, sstableId, pkm.primaryKeyFromRowId(segmentRowIdOffset + rowId), score, false);
        }

        private void refillNextBatch() throws IOException
        {
            resetPostings();
            if (passCount < MAX_WAND_REFILL_PASSES)
            {
                currentBatchK = nextRefillBatchK(currentBatchK);
                runBatch(currentBatchK, false);
            }
            else
            {
                runBatch(Integer.MAX_VALUE, true);
            }
        }

        private void runBatch(int batchK, boolean fullDrainPass) throws IOException
        {
            passCount++;
            if (stats != null)
                stats.passes++;

            TopKHeap heap = fullDrainPass ? null : new TopKHeap(Math.max(1, Math.min(batchK, postingLists[0].size())));
            FullDrainCollector fullDrain = fullDrainPass ? new FullDrainCollector() : null;

            if (singleTerm)
                scoreSingleTerm(heap, fullDrain);
            else
                scoreMultiTerm(heap, fullDrain, batchK);

            if (stats != null)
                stats.impactsDecoded = impactsDecoded();

            if (fullDrainPass)
            {
                fullDrain.sortDescending();
                batchRowIds = fullDrain.rowIds;
                batchScores = fullDrain.scores;
                batchLen = fullDrain.size;
                batchPos = 0;
                exhausted = true;
                closeSources();
            }
            else
            {
                int found = heap.size();
                if (found > 0)
                {
                    if (batchRowIds == null || batchRowIds.length < found)
                    {
                        batchRowIds = new int[found];
                        batchScores = new float[found];
                    }
                    heap.drainDescending(batchRowIds, batchScores);
                }
                batchLen = found;
                batchPos = 0;
                if (found < batchK)
                {
                    exhausted = true;
                    closeSources();
                }
                else
                {
                    releasePostingBuffers();
                }
            }
        }

        private long impactsDecoded()
        {
            long decoded = 0;
            for (PostingList pl : postingLists)
            {
                if (pl instanceof V10PostingList)
                    decoded += ((V10PostingList) pl).impactsDecoded();
            }
            return decoded;
        }

        private void scoreSingleTerm(@Nullable TopKHeap heap, @Nullable FullDrainCollector fullDrain) throws IOException
        {
            PostingList pl = postingLists[0];
            double idf = sortedIdfs[0];
            boolean useCeiling = hasCeiling;

            if (!(pl instanceof V10PostingList) || !((V10PostingList) pl).hasBlockImpacts())
            {
                int step = 0;
                int rowId;
                while ((rowId = pl.nextPosting()) != PostingList.END_OF_STREAM)
                {
                    queryContext.checkpointPeriodically(++step);
                    if (filter != null && (rowId >= filter.length() || !filter.get(rowId)))
                        continue;
                    int tf = pl.frequency();
                    if (stats != null)
                        stats.docLenReads++;
                    int docLen = docLengthsReader.get(rowId);
                    float score = (float) BM25Utils.termScore(tf, docLen, avgDocLength, idf);
                    if (useCeiling && isAlreadyEmitted(score, rowId, ceilingScore, ceilingRowId))
                        continue;
                    if (heap != null)
                        heap.offer(score, rowId);
                    else
                        fullDrain.add(score, rowId);
                }
                return;
            }

            V10PostingList vpl = (V10PostingList) pl;
            int blockCount = vpl.blockCount();
            int coarseLevels = vpl.coarseLevelCount();
            if (stats != null)
                stats.totalBlocks += blockCount;

            int b = 0;
            int steps = 0;
            while (b < blockCount)
            {
                queryContext.checkpointPeriodically(steps++);
                if (filter != null)
                {
                    int first = b == 0 ? 0 : vpl.blockMaxRowId(b - 1) + 1;
                    if (first >= filter.length())
                        break;
                    int target = filter.nextSetBit(first);
                    if (target == PostingList.END_OF_STREAM)
                        break;
                    b = vpl.findBlock(b, target);
                    if (b == blockCount)
                        break;
                }
                if (heap != null && coarseLevels > 0 && (b & V10Bm25Impacts.SKIP_FANOUT_MASK) == 0 && heap.isFull())
                {
                    float thresh = heap.threshold();
                    int skippedSpan = 0;
                    for (int c = coarseLevels - 1; c >= 0; c--)
                    {
                        int shift = (c + 1) * V10Bm25Impacts.SKIP_FANOUT_SHIFT;
                        int span = 1 << shift;
                        if ((b & (span - 1)) != 0)
                            continue;
                        int nodeIdx = b >>> shift;
                        int cnt = vpl.loadCoarseImpacts(c, nodeIdx, singleImpFreqs, singleImpNorms);
                        double ub = paretoUpperBound(singleImpFreqs, singleImpNorms, cnt, 0, idf, normLenTerm);
                        if (Math.nextUp((float) ub) <= thresh)
                        {
                            skippedSpan = span;
                            break;
                        }
                    }
                    if (skippedSpan > 0)
                    {
                        if (stats != null)
                            stats.superblocksSkipped++;
                        b += Math.min(skippedSpan, blockCount - b);
                        continue;
                    }
                }

                int pairCount = vpl.loadBlockImpacts(b, singleImpFreqs, singleImpNorms);
                if (heap != null && heap.isFull())
                {
                    double bMax = paretoUpperBound(singleImpFreqs, singleImpNorms, pairCount, 0, idf, normLenTerm);
                    if (Math.nextUp((float) bMax) <= heap.threshold())
                    {
                        b++;
                        continue;
                    }
                }

                int count = vpl.loadBlock(b);
                if (stats != null)
                    stats.blocksDecoded++;
                int[] blockRows = vpl.currentBlockRows();
                if (filter != null)
                {
                    int kept = 0;
                    int filterLen = filter.length();
                    for (int i = 0; i < count; i++)
                    {
                        int rowId = blockRows[i];
                        if (rowId < filterLen && filter.get(rowId))
                            singleBlockKept[kept++] = i;
                    }
                    if (kept > 0)
                    {
                        vpl.prepareCurrentBlockFrequencies(kept);
                        for (int j = 0; j < kept; j++)
                        {
                            int slot = singleBlockKept[j];
                            scoreSingleTermRow(blockRows[slot], vpl.currentBlockFreqAtChecked(slot),
                                               idf, pairCount, useCeiling, heap, fullDrain);
                        }
                    }
                }
                else
                {
                    vpl.prepareCurrentBlockFrequencies(count);
                    boolean constFreq = vpl.isCurrentBlockFreqConstant();
                    int cFreq = vpl.currentBlockConstantFreq();
                    int[] blockFreqs = constFreq ? null : vpl.currentBlockFreqs();
                    for (int i = 0; i < count; i++)
                    {
                        scoreSingleTermRow(blockRows[i], constFreq ? cFreq : blockFreqs[i],
                                           idf, pairCount, useCeiling, heap, fullDrain);
                    }
                }
                b++;
            }
        }

        private void scoreSingleTermRow(int rowId,
                                        int tf,
                                        double idf,
                                        int pairCount,
                                        boolean useCeiling,
                                        @Nullable TopKHeap heap,
                                        @Nullable FullDrainCollector fullDrain) throws IOException
        {
            if (heap != null && heap.isFull())
            {
                int effNorm = V10Bm25Impacts.minUnsignedNormForFreq(singleImpFreqs, singleImpNorms, pairCount, tf);
                double docUpper = idf / (1.0 + (K1_ONE_MINUS_B + normLenTerm[effNorm]) / tf);
                if (Math.nextUp((float) docUpper) <= heap.threshold())
                {
                    if (stats != null)
                        stats.docLenReadsAvoided++;
                    return;
                }
            }
            if (stats != null)
                stats.docLenReads++;
            int docLen = docLengthsReader.get(rowId);
            float score = (float) BM25Utils.termScore(tf, docLen, avgDocLength, idf);
            if (useCeiling && isAlreadyEmitted(score, rowId, ceilingScore, ceilingRowId))
                return;
            if (heap != null)
                heap.offer(score, rowId);
            else
                fullDrain.add(score, rowId);
        }

        private void scoreMultiTerm(@Nullable TopKHeap heap, @Nullable FullDrainCollector fullDrain, int batchK) throws IOException
        {
            int termCount = cursors.length;
            boolean useCeiling = hasCeiling;

            for (int t = 0; t < termCount; t++)
            {
                if (!cursors[t].init(stats))
                    return;
                if (stats != null && cursors[t].external != null)
                    stats.totalBlocks += cursors[t].external.blockCount();
            }

            // Selective multi-term conjunctions and tiny lead lists gallop faster without decoding Pareto impacts.
            boolean bypassImpacts = filter == null
                                    && (termCount >= BYPASS_MIN_TERMS
                                        || postingLists[0].size() <= Math.max((long) batchK * 4L, BYPASS_SMALL_LEAD_MIN));
            int pruneWindowsChecked = 0;
            int pruneWindowsSkipped = 0;
            boolean bailoutDecided = filter != null || termCount < 3;

            int target = 0;
            int outerSteps = 0;
            int lastFailedSbEnd = -1;
            while (true)
            {
                queryContext.checkpointPeriodically(++outerSteps);
                if (filter != null)
                {
                    if (target >= filter.length())
                        break;
                    target = filter.nextSetBit(target);
                    if (target == PostingList.END_OF_STREAM)
                        break;
                }

                int windowEnd = Integer.MAX_VALUE;
                boolean done = false;
                for (int t = 0; t < termCount; t++)
                {
                    TermCursor c = cursors[t];
                    if (c.curBlockMaxRowId < target && !c.advanceBlockTo(target))
                    {
                        done = true;
                        break;
                    }
                    if (c.curBlockMaxRowId < windowEnd)
                        windowEnd = c.curBlockMaxRowId;
                }
                if (done)
                    break;

                boolean pruneActive = !bypassImpacts && heap != null && heap.isFull();
                int sharedMinNorm = 0;
                if (pruneActive)
                {
                    float thresh = heap.threshold();

                    if (anyCoarseLevels && target > lastFailedSbEnd)
                    {
                        int sbWindowEnd = Integer.MAX_VALUE;
                        int sbSharedMinNorm = 0;
                        for (int t = 0; t < termCount; t++)
                        {
                            TermCursor c = cursors[t];
                            c.ensureSuperblockImpactLoaded();
                            int end = c.coarseLevelCount > 0 ? c.coarseMaxRow[0] : c.curBlockMaxRowId;
                            if (end < sbWindowEnd)
                                sbWindowEnd = end;
                            int minN = c.coarseLevelCount > 0 ? c.curSbMinNorm() : c.curBlockMinNorm();
                            if (minN > sbSharedMinNorm)
                                sbSharedMinNorm = minN;
                        }
                        double sbUpper = 0.0;
                        for (int t = 0; t < termCount; t++)
                        {
                            TermCursor c = cursors[t];
                            if (c.coarseLevelCount > 0)
                                sbUpper += paretoUpperBound(c.curSbFreqs, c.curSbNorms, c.curSbCount, sbSharedMinNorm, sortedIdfs[t], normLenTerm);
                            else
                                sbUpper += paretoUpperBound(c.curBlockFreqs, c.curBlockNorms, c.curBlockCount, sbSharedMinNorm, sortedIdfs[t], normLenTerm);
                        }
                        if (Math.nextUp((float) sbUpper) <= thresh)
                        {
                            pruneWindowsChecked++;
                            pruneWindowsSkipped++;
                            if (stats != null)
                                stats.superblocksSkipped++;
                            if (sbWindowEnd == Integer.MAX_VALUE)
                                break;
                            target = sbWindowEnd + 1;
                            continue;
                        }
                        lastFailedSbEnd = sbWindowEnd;
                    }

                    for (int t = 0; t < termCount; t++)
                    {
                        int minN = cursors[t].ensureBlockImpactLoadedMinNorm();
                        if (minN > sharedMinNorm)
                            sharedMinNorm = minN;
                    }

                    double windowUpper = 0.0;
                    for (int t = 0; t < termCount; t++)
                    {
                        TermCursor c = cursors[t];
                        double tu = paretoUpperBound(c.curBlockFreqs, c.curBlockNorms, c.curBlockCount, sharedMinNorm, sortedIdfs[t], normLenTerm);
                        termWindowUpper[t] = tu;
                        windowUpper += tu;
                    }
                    pruneWindowsChecked++;
                    if (Math.nextUp((float) windowUpper) <= thresh)
                    {
                        pruneWindowsSkipped++;
                        if (windowEnd == Integer.MAX_VALUE)
                            break;
                        target = windowEnd + 1;
                        continue;
                    }
                    if (!bailoutDecided && pruneWindowsChecked >= ADAPTIVE_BAILOUT_WINDOWS)
                    {
                        bailoutDecided = true;
                        bypassImpacts = pruneWindowsSkipped * 10 < pruneWindowsChecked;
                    }

                    double suffix = 0.0;
                    for (int t = termCount - 1; t >= 0; t--)
                    {
                        suffixUpper[t] = suffix;
                        suffix += termWindowUpper[t];
                    }
                }

                int driverIdx = 0;
                int minDriverTf = 1;
                if (pruneActive)
                {
                    float thresh = heap.threshold();
                    double baseLenTerm = K1_ONE_MINUS_B + normLenTerm[sharedMinNorm];
                    TermCursor c0 = cursors[0];
                    if (c0.external != null && c0.hasImpacts && c0.curBlockCount > 0)
                        minDriverTf = minCompetitiveFreq(c0.curBlockFreqs[c0.curBlockCount - 1], sortedIdfs[0], baseLenTerm, suffixUpper[0], thresh);
                    if (minDriverTf == 1 && termCount == 2)
                    {
                        TermCursor c1 = cursors[1];
                        if (c1.external != null && c1.hasImpacts && c1.curBlockCount > 0)
                        {
                            int minOtherTf = minCompetitiveFreq(c1.curBlockFreqs[c1.curBlockCount - 1], sortedIdfs[1], baseLenTerm, termWindowUpper[0], thresh);
                            if (minOtherTf > 1)
                            {
                                driverIdx = 1;
                                minDriverTf = minOtherTf;
                            }
                        }
                    }
                }

                TermCursor driver = cursors[driverIdx];
                if (driver.decodedBlockIdx != driver.curBlockIdx)
                {
                    boolean skippedWindow = false;
                    for (int t = 0; t < termCount; t++)
                    {
                        if (t == driverIdx)
                            continue;
                        TermCursor c = cursors[t];
                        if ((c.inMemory != null || c.decodedBlockIdx == c.curBlockIdx) && c.curBlockMaxRowId > windowEnd)
                        {
                            int r = c.advanceRowInBlock(target, stats);
                            if (r == PostingList.END_OF_STREAM || r > windowEnd)
                            {
                                target = r != PostingList.END_OF_STREAM ? r : windowEnd + 1;
                                skippedWindow = true;
                                break;
                            }
                            if (r > target)
                                target = r;
                        }
                    }
                    if (skippedWindow)
                        continue;
                }

                if (minDriverTf > 1)
                {
                    int cand = driver.advanceRowInBlock(target, stats);
                    if (cand != PostingList.END_OF_STREAM && cand <= windowEnd)
                    {
                        driver.external.prepareCurrentBlockFrequencies(Bp128.BLOCK_SIZE);
                        cand = scoreMultiTermFreqFiltered(driverIdx, driver, minDriverTf, windowEnd, termCount, sharedMinNorm, useCeiling, heap);
                    }
                    if (cand != PostingList.END_OF_STREAM && cand > windowEnd)
                    {
                        target = cand;
                    }
                    else
                    {
                        if (windowEnd == Integer.MAX_VALUE)
                            break;
                        target = windowEnd + 1;
                    }
                    continue;
                }

                TermCursor lead = cursors[0];
                int cand = lead.advanceRowInBlock(target, stats);
                while (cand != PostingList.END_OF_STREAM && cand <= windowEnd)
                {
                    if (filter != null && (cand >= filter.length() || !filter.get(cand)))
                    {
                        cand = lead.nextRowInBlock();
                        continue;
                    }
                    boolean matched = true;
                    int nextCand = cand;
                    for (int t = 1; t < termCount; t++)
                    {
                        int r = cursors[t].advanceRowInBlock(cand, stats);
                        if (r != cand)
                        {
                            matched = false;
                            nextCand = r;
                            break;
                        }
                    }

                    if (!matched)
                    {
                        if (nextCand == PostingList.END_OF_STREAM || nextCand > windowEnd)
                        {
                            cand = nextCand;
                            break;
                        }
                        cand = lead.advanceRowInBlock(nextCand, stats);
                        continue;
                    }

                    boolean pruned = false;
                    if (pruneActive)
                    {
                        float thresh = heap.threshold();
                        double partialUpper = 0.0;
                        int docMinNorm = sharedMinNorm;
                        for (int t = 0; t < termCount; t++)
                        {
                            TermCursor c = cursors[t];
                            int tf = c.currentFreq();
                            matchedFreqs[t] = tf;
                            int termMinNorm = V10Bm25Impacts.minUnsignedNormForFreq(c.curBlockFreqs, c.curBlockNorms, c.curBlockCount, tf);
                            if (termMinNorm > docMinNorm)
                                docMinNorm = termMinNorm;
                            partialUpper += sortedIdfs[t] / (1.0 + (K1_ONE_MINUS_B + normLenTerm[docMinNorm]) / tf);
                            if (Math.nextUp((float) (partialUpper + suffixUpper[t])) <= thresh)
                            {
                                pruned = true;
                                if (stats != null)
                                    stats.docLenReadsAvoided++;
                                break;
                            }
                        }
                    }
                    else
                    {
                        for (int t = 0; t < termCount; t++)
                            matchedFreqs[t] = cursors[t].currentFreq();
                    }

                    if (!pruned)
                    {
                        if (stats != null)
                            stats.docLenReads++;
                        int docLen = docLengthsReader.get(cand);
                        double exactScore = 0.0;
                        for (int orig = 0; orig < termCount; orig++)
                        {
                            int slot = origToSorted[orig];
                            exactScore += BM25Utils.termScore(matchedFreqs[slot], docLen, avgDocLength, sortedIdfs[slot]);
                        }
                        float finalScore = (float) exactScore;
                        if (!useCeiling || !isAlreadyEmitted(finalScore, cand, ceilingScore, ceilingRowId))
                        {
                            if (heap != null)
                            {
                                boolean wasFull = heap.isFull();
                                heap.offer(finalScore, cand);
                                if (!wasFull && heap.isFull() && !bypassImpacts)
                                {
                                    cand = lead.nextRowInBlock();
                                    break;
                                }
                            }
                            else
                            {
                                fullDrain.add(finalScore, cand);
                            }
                        }
                    }

                    cand = lead.nextRowInBlock();
                }

                if (cand != PostingList.END_OF_STREAM && cand > windowEnd)
                {
                    target = cand;
                }
                else if (cand != PostingList.END_OF_STREAM && heap != null && heap.isFull() && !pruneActive && !bypassImpacts)
                {
                    target = cand;
                }
                else
                {
                    if (windowEnd == Integer.MAX_VALUE)
                        break;
                    target = windowEnd + 1;
                }
            }
        }

        private int scoreMultiTermFreqFiltered(int driverIdx,
                                               TermCursor driver,
                                               int minDriverTf,
                                               int windowEnd,
                                               int termCount,
                                               int sharedMinNorm,
                                               boolean useCeiling,
                                               TopKHeap heap) throws IOException
        {
            V10PostingList driverPl = driver.external;
            boolean constDriverFreq = driverPl.isCurrentBlockFreqConstant();
            int[] driverRows = driverPl.currentBlockRows();
            int[] driverFreqs = constDriverFreq ? null : driverPl.currentBlockFreqs();
            int constTf = constDriverFreq ? driverPl.currentBlockConstantFreq() : 0;
            int driverLim = driverPl.currentBlockRowLimit();
            int p = driver.posInBlock;
            int filterLen = filter != null ? filter.length() : 0;
            double driverRemUpper = driverIdx == 0 ? suffixUpper[0] : termWindowUpper[0];

            while (p < driverLim)
            {
                int cand = driverRows[p];
                if (cand > windowEnd)
                {
                    driver.posInBlock = p;
                    return cand;
                }
                int driverTf = constDriverFreq ? constTf : driverFreqs[p];
                if (driverTf < minDriverTf)
                {
                    p++;
                    continue;
                }
                if (filter != null && (cand >= filterLen || !filter.get(cand)))
                {
                    p++;
                    continue;
                }

                boolean matched = true;
                int nextCand = cand;
                for (int t = 0; t < termCount; t++)
                {
                    if (t == driverIdx)
                        continue;
                    int r = cursors[t].advanceRowInBlock(cand, stats);
                    if (r != cand)
                    {
                        matched = false;
                        nextCand = r;
                        break;
                    }
                }

                if (!matched)
                {
                    if (nextCand == PostingList.END_OF_STREAM || nextCand > windowEnd)
                    {
                        driver.posInBlock = p + 1;
                        return nextCand;
                    }
                    p = driverPl.advanceInCurrentBlock(p + 1, nextCand);
                    continue;
                }

                float thresh = heap.threshold();
                boolean pruned = false;
                int docMinNorm = sharedMinNorm;
                matchedFreqs[driverIdx] = driverTf;
                int driverMinNorm = V10Bm25Impacts.minUnsignedNormForFreq(driver.curBlockFreqs, driver.curBlockNorms, driver.curBlockCount, driverTf);
                if (driverMinNorm > docMinNorm)
                    docMinNorm = driverMinNorm;
                double partialUpper = sortedIdfs[driverIdx] / (1.0 + (K1_ONE_MINUS_B + normLenTerm[docMinNorm]) / driverTf);
                if (Math.nextUp((float) (partialUpper + driverRemUpper)) <= thresh)
                {
                    pruned = true;
                    if (stats != null)
                        stats.docLenReadsAvoided++;
                }
                else
                {
                    for (int t = 0; t < termCount; t++)
                    {
                        if (t == driverIdx)
                            continue;
                        TermCursor c = cursors[t];
                        int tf = c.currentFreq();
                        matchedFreqs[t] = tf;
                        int tMinNorm = V10Bm25Impacts.minUnsignedNormForFreq(c.curBlockFreqs, c.curBlockNorms, c.curBlockCount, tf);
                        if (tMinNorm > docMinNorm)
                            docMinNorm = tMinNorm;
                        partialUpper += sortedIdfs[t] / (1.0 + (K1_ONE_MINUS_B + normLenTerm[docMinNorm]) / tf);
                        double rem = driverIdx == 0 ? suffixUpper[t] : 0.0;
                        if (Math.nextUp((float) (partialUpper + rem)) <= thresh)
                        {
                            pruned = true;
                            if (stats != null)
                                stats.docLenReadsAvoided++;
                            break;
                        }
                    }
                }

                if (!pruned)
                {
                    if (stats != null)
                        stats.docLenReads++;
                    int docLen = docLengthsReader.get(cand);
                    double exactScore = 0.0;
                    for (int orig = 0; orig < termCount; orig++)
                    {
                        int slot = origToSorted[orig];
                        exactScore += BM25Utils.termScore(matchedFreqs[slot], docLen, avgDocLength, sortedIdfs[slot]);
                    }
                    float finalScore = (float) exactScore;
                    if (!useCeiling || !isAlreadyEmitted(finalScore, cand, ceilingScore, ceilingRowId))
                        heap.offer(finalScore, cand);
                }

                p++;
            }

            driver.posInBlock = driverLim;
            return PostingList.END_OF_STREAM;
        }

        private void resetPostings()
        {
            for (int i = 0; i < postingLists.length; i++)
            {
                PostingList pl = postingLists[i];
                if (pl instanceof V10PostingList)
                    ((V10PostingList) pl).reset();
                else if (pl instanceof V10PostingList.InMemoryView)
                    ((V10PostingList.InMemoryView) pl).reset();
            }
        }

        private void releasePostingBuffers()
        {
            for (int i = 0; i < postingLists.length; i++)
            {
                if (postingLists[i] instanceof V10PostingList)
                    ((V10PostingList) postingLists[i]).releaseBuffers();
            }
        }

        private void closeSources()
        {
            if (sourcesClosed)
                return;
            sourcesClosed = true;
            for (int i = 0; i < postingLists.length; i++)
                FileUtils.closeQuietly(postingLists[i]);
            FileUtils.closeQuietly(docLengthsReader);
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            closeSources();
            FileUtils.closeQuietly(pkm);
        }
    }

    /** Block-aware cursor unifying external PFOR-128 posting lists and in-memory singleton/inline lists. */
    private static final class TermCursor
    {
        @Nullable
        final V10PostingList external;
        @Nullable
        final V10PostingList.InMemoryView inMemory;
        final boolean hasImpacts;
        final int coarseLevelCount;
        final int blockCount;
        final int inMemoryMaxFreq;

        int curBlockIdx;
        int curBlockMaxRowId;
        final int[] curBlockFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        final byte[] curBlockNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        int curBlockCount;
        boolean curBlockImpactLoaded;

        final int[] curSbFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        final byte[] curSbNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        int curSbCount;

        int decodedBlockIdx;
        int posInBlock;
        int curBlockFreqReads;
        int prevBlockFreqReads;

        @Nullable
        final int[] coarseNodeIdx;
        @Nullable
        final int[] coarseMaxRow;

        TermCursor(PostingList pl) throws IOException
        {
            if (pl instanceof V10PostingList)
            {
                V10PostingList vpl = (V10PostingList) pl;
                this.external = vpl;
                this.inMemory = null;
                this.blockCount = vpl.blockCount();
                this.hasImpacts = vpl.hasBlockImpacts();
                this.coarseLevelCount = this.hasImpacts ? vpl.coarseLevelCount() : 0;
                this.inMemoryMaxFreq = Integer.MAX_VALUE;
            }
            else if (pl instanceof V10PostingList.InMemoryView)
            {
                V10PostingList.InMemoryView view = (V10PostingList.InMemoryView) pl;
                this.external = null;
                this.inMemory = view;
                this.blockCount = view.count() > 0 ? 1 : 0;
                this.hasImpacts = false;
                this.coarseLevelCount = 0;
                int maxF = 1;
                int cnt = view.count();
                for (int i = 0; i < cnt; i++)
                {
                    int f = view.freqAt(i);
                    if (f > maxF)
                        maxF = f;
                }
                this.inMemoryMaxFreq = maxF;
            }
            else
            {
                throw new IllegalArgumentException("Unsupported posting list type for V10Bm25Scorer: " + pl.getClass().getName());
            }

            if (this.coarseLevelCount > 0)
            {
                this.coarseNodeIdx = new int[this.coarseLevelCount];
                Arrays.fill(this.coarseNodeIdx, -1);
                this.coarseMaxRow = new int[this.coarseLevelCount];
            }
            else
            {
                this.coarseNodeIdx = null;
                this.coarseMaxRow = null;
            }
        }

        boolean init(@Nullable Stats stats) throws IOException
        {
            if (blockCount == 0)
                return false;
            curBlockIdx = 0;
            decodedBlockIdx = -1;
            posInBlock = 0;
            curBlockFreqReads = 0;
            prevBlockFreqReads = 0;
            curBlockImpactLoaded = false;
            if (coarseNodeIdx != null)
                Arrays.fill(coarseNodeIdx, -1);

            if (inMemory != null)
            {
                curBlockMaxRowId = inMemory.rowAt(inMemory.count() - 1);
                curBlockFreqs[0] = inMemoryMaxFreq;
                curBlockNorms[0] = 0;
                curBlockCount = 1;
                curBlockImpactLoaded = true;
                return true;
            }

            if (blockCount == 1)
            {
                int count = external.loadBlock(0);
                decodedBlockIdx = 0;
                if (stats != null)
                    stats.blocksDecoded++;
                curBlockMaxRowId = external.currentBlockRows()[count - 1];
                curBlockFreqs[0] = Integer.MAX_VALUE;
                curBlockNorms[0] = 0;
                curBlockCount = 1;
                curBlockImpactLoaded = true;
                return true;
            }

            curBlockMaxRowId = external.blockMaxRowId(0);
            if (!hasImpacts)
            {
                curBlockFreqs[0] = Integer.MAX_VALUE;
                curBlockNorms[0] = 0;
                curBlockCount = 1;
                curBlockImpactLoaded = true;
            }
            return true;
        }

        boolean advanceBlockTo(int targetRowId) throws IOException
        {
            if (curBlockMaxRowId >= targetRowId)
                return true;
            if (inMemory != null || blockCount <= 1)
                return false;

            int nextBlock = external.findBlock(curBlockIdx + 1, targetRowId);
            if (nextBlock >= blockCount)
            {
                curBlockIdx = blockCount;
                return false;
            }
            curBlockIdx = nextBlock;
            curBlockMaxRowId = external.blockMaxRowId(nextBlock);
            curBlockImpactLoaded = !hasImpacts;
            return true;
        }

        int ensureBlockImpactLoadedMinNorm() throws IOException
        {
            if (!curBlockImpactLoaded)
            {
                curBlockCount = external.loadBlockImpacts(curBlockIdx, curBlockFreqs, curBlockNorms);
                curBlockImpactLoaded = true;
            }
            return curBlockCount > 0 ? (curBlockNorms[0] & 0xFF) : 0;
        }

        int curBlockMinNorm()
        {
            return curBlockCount > 0 ? (curBlockNorms[0] & 0xFF) : 0;
        }

        int curSbMinNorm()
        {
            return curSbCount > 0 ? (curSbNorms[0] & 0xFF) : 0;
        }

        void ensureSuperblockImpactLoaded() throws IOException
        {
            if (coarseLevelCount == 0)
            {
                ensureBlockImpactLoadedMinNorm();
                return;
            }
            int sb = curBlockIdx >>> V10Bm25Impacts.SKIP_FANOUT_SHIFT;
            if (sb != coarseNodeIdx[0])
            {
                coarseNodeIdx[0] = sb;
                coarseMaxRow[0] = external.coarseMaxRowId(0, sb);
                curSbCount = external.loadCoarseImpacts(0, sb, curSbFreqs, curSbNorms);
            }
        }

        int advanceRowInBlock(int targetRowId, @Nullable Stats stats) throws IOException
        {
            if (inMemory != null)
            {
                int cnt = inMemory.count();
                int lo = posInBlock;
                int hi = cnt - 1;
                if (lo > hi || inMemory.rowAt(hi) < targetRowId)
                {
                    posInBlock = cnt;
                    return PostingList.END_OF_STREAM;
                }
                if (inMemory.rowAt(lo) >= targetRowId)
                    return inMemory.rowAt(lo);
                while (lo < hi)
                {
                    int mid = (lo + hi) >>> 1;
                    if (inMemory.rowAt(mid) < targetRowId)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                posInBlock = lo;
                return inMemory.rowAt(lo);
            }

            if (decodedBlockIdx != curBlockIdx)
            {
                if (decodedBlockIdx >= 0)
                    prevBlockFreqReads = curBlockFreqReads;
                curBlockFreqReads = 0;
                external.loadBlock(curBlockIdx);
                if (prevBlockFreqReads > V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD)
                    external.prepareCurrentBlockFrequencies(prevBlockFreqReads);
                decodedBlockIdx = curBlockIdx;
                posInBlock = 0;
                if (stats != null)
                    stats.blocksDecoded++;
            }
            int idx = external.advanceInCurrentBlock(posInBlock, targetRowId);
            posInBlock = idx;
            return idx < external.currentBlockRowLimit() ? external.currentBlockRows()[idx] : PostingList.END_OF_STREAM;
        }

        int nextRowInBlock()
        {
            posInBlock++;
            if (inMemory != null)
                return posInBlock < inMemory.count() ? inMemory.rowAt(posInBlock) : PostingList.END_OF_STREAM;
            return posInBlock < external.currentBlockRowLimit() ? external.currentBlockRows()[posInBlock] : PostingList.END_OF_STREAM;
        }

        int currentFreq() throws IOException
        {
            if (inMemory != null)
                return inMemory.freqAt(posInBlock);
            curBlockFreqReads++;
            return external.currentBlockFreqAtChecked(posInBlock);
        }
    }
}
