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

import java.util.Arrays;

/**
 * Shared top-K ordering, batch sizes, heap, and full-drain helpers for format JA single-column and
 * multi-column BM25 searches.
 */
public final class V10Bm25TopK
{
    static final int MAX_WAND_REFILL_PASSES = 3;
    public static final int MIN_REFILL_BATCH = 64;
    public static final int MAX_WAND_BATCH = 4096;

    private V10Bm25TopK()
    {
    }

    public static int nextRefillBatchK(int currentBatchK)
    {
        long grown = Math.max((long) currentBatchK * 4L, MIN_REFILL_BATCH);
        return (int) Math.min(grown, MAX_WAND_BATCH);
    }

    static boolean isAlreadyEmitted(float score, int rowId, float ceilingScore, int ceilingRowId)
    {
        return score > ceilingScore || (score == ceilingScore && rowId <= ceilingRowId);
    }

    static boolean isWorse(float scoreA, int rowA, float scoreB, int rowB)
    {
        return scoreA < scoreB || (scoreA == scoreB && rowA > rowB);
    }

    /** Primitive min-heap keeping the K best {@code (score DESC, rowId ASC)} rows. */
    static final class TopKHeap
    {
        private final float[] scores;
        private final int[] rowIds;
        private int size;

        TopKHeap(int capacity)
        {
            this.scores = new float[capacity];
            this.rowIds = new int[capacity];
        }

        int size()
        {
            return size;
        }

        boolean isFull()
        {
            return size == scores.length;
        }

        float threshold()
        {
            return scores[0];
        }

        void offer(float score, int rowId)
        {
            if (size < scores.length)
            {
                int idx = size++;
                scores[idx] = score;
                rowIds[idx] = rowId;
                siftUp(idx);
            }
            else if (isWorse(scores[0], rowIds[0], score, rowId))
            {
                scores[0] = score;
                rowIds[0] = rowId;
                siftDown(0);
            }
        }

        void drainDescending(int[] outRowIds, float[] outScores)
        {
            int n = size;
            for (int i = n - 1; i >= 0; i--)
            {
                outScores[i] = scores[0];
                outRowIds[i] = rowIds[0];
                size--;
                if (size > 0)
                {
                    scores[0] = scores[size];
                    rowIds[0] = rowIds[size];
                    siftDown(0);
                }
            }
        }

        private void siftUp(int idx)
        {
            float s = scores[idx];
            int r = rowIds[idx];
            while (idx > 0)
            {
                int parent = (idx - 1) >>> 1;
                if (!isWorse(s, r, scores[parent], rowIds[parent]))
                    break;
                scores[idx] = scores[parent];
                rowIds[idx] = rowIds[parent];
                idx = parent;
            }
            scores[idx] = s;
            rowIds[idx] = r;
        }

        private void siftDown(int idx)
        {
            float s = scores[idx];
            int r = rowIds[idx];
            int half = size >>> 1;
            while (idx < half)
            {
                int child = (idx << 1) + 1;
                int right = child + 1;
                if (right < size && isWorse(scores[right], rowIds[right], scores[child], rowIds[child]))
                    child = right;
                if (!isWorse(scores[child], rowIds[child], s, r))
                    break;
                scores[idx] = scores[child];
                rowIds[idx] = rowIds[child];
                idx = child;
            }
            scores[idx] = s;
            rowIds[idx] = r;
        }
    }

    /** Growable primitive collector with in-place heapsort for unbounded final fallback drains. */
    static final class FullDrainCollector
    {
        float[] scores = new float[256];
        int[] rowIds = new int[256];
        int size = 0;

        void add(float score, int rowId)
        {
            if (size == scores.length)
            {
                int next = Math.max(size + 1, size + (size >>> 1));
                scores = Arrays.copyOf(scores, next);
                rowIds = Arrays.copyOf(rowIds, next);
            }
            scores[size] = score;
            rowIds[size] = rowId;
            size++;
        }

        void sortDescending()
        {
            int n = size;
            if (n <= 1)
                return;
            for (int i = (n >>> 1) - 1; i >= 0; i--)
                siftDownMin(i, n);
            for (int end = n - 1; end > 0; end--)
            {
                float tmpS = scores[0];
                int tmpR = rowIds[0];
                scores[0] = scores[end];
                rowIds[0] = rowIds[end];
                scores[end] = tmpS;
                rowIds[end] = tmpR;
                siftDownMin(0, end);
            }
        }

        private void siftDownMin(int idx, int n)
        {
            float s = scores[idx];
            int r = rowIds[idx];
            int half = n >>> 1;
            while (idx < half)
            {
                int child = (idx << 1) + 1;
                int right = child + 1;
                if (right < n && isWorse(scores[right], rowIds[right], scores[child], rowIds[child]))
                    child = right;
                if (!isWorse(scores[child], rowIds[child], s, r))
                    break;
                scores[idx] = scores[child];
                rowIds[idx] = rowIds[child];
                idx = child;
            }
            scores[idx] = s;
            rowIds[idx] = r;
        }
    }
}
