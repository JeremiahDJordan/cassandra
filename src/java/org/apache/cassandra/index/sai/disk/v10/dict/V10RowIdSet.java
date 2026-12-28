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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.IOException;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.lucene.util.LSBRadixSorter;

/**
 * Bounded adaptive sparse/dense row-ID set shared by {@link V10DictionaryWriter}'s numeric auxiliary
 * pyramid accumulators and {@link V10DictionaryReader}'s wide range collector.
 * <p>
 * Stores row IDs in a compact {@code int[]} while sparse and promotes to a 64-aligned {@code long[]}
 * bitset when dense and within budget. Dense expansion grows geometrically in the direction of growth
 * with exact-size fallback at the budget limit.
 */
final class V10RowIdSet
{
    private static final int INITIAL_SPARSE_CAP = 256;
    private static final int MAX_RETAINED_SPARSE_CAP = 4096;
    private static final int AUX_DENSE_MIN_ROWS = 4096;
    private static final int MAX_SPARSE_CAP = Integer.MAX_VALUE / 4;
    private static final long MAX_DENSE_WORDS = Integer.MAX_VALUE / 8L;

    @Nullable
    private int[] rows;
    private int count;
    private boolean sorted = true;
    private boolean deduplicated = true;
    private int minRow = Integer.MAX_VALUE;
    private int maxRow = -1;

    @Nullable
    private long[] bits;
    private int bitBase;
    private int bitWordCount;
    private long memBytes;

    // Optional bounded-range filtering used by RangeCollector after a spill
    private boolean filterActive;
    private int filterMin;
    private int filterMax = Integer.MAX_VALUE;
    private boolean sparseOverflowMode;
    private int nextCompactThreshold;

    @Nullable
    private LSBRadixSorter radixSorter;

    V10RowIdSet(boolean eagerAllocate)
    {
        if (eagerAllocate)
        {
            this.rows = new int[INITIAL_SPARSE_CAP];
            this.memBytes = (long) INITIAL_SPARSE_CAP * Integer.BYTES;
        }
    }

    boolean isEmpty()
    {
        return count == 0;
    }

    int count()
    {
        return count;
    }

    long memoryBytes()
    {
        return memBytes;
    }

    void resetForReuse()
    {
        if (bits != null || rows == null || rows.length > MAX_RETAINED_SPARSE_CAP)
            rows = new int[INITIAL_SPARSE_CAP];
        bits = null;
        bitBase = 0;
        bitWordCount = 0;
        count = 0;
        sorted = true;
        deduplicated = true;
        minRow = Integer.MAX_VALUE;
        maxRow = -1;
        filterActive = false;
        filterMin = 0;
        filterMax = Integer.MAX_VALUE;
        sparseOverflowMode = false;
        nextCompactThreshold = 0;
        memBytes = (long) rows.length * Integer.BYTES;
    }

    /**
     * Adds a row ID under an auxiliary memory budget (used by {@link V10DictionaryWriter}).
     * Returns {@code false} if adding the row would exceed {@code remainingBudget}.
     */
    boolean addBudgeted(int rowId, long remainingBudget)
    {
        if (bits != null)
            return addDenseBudgeted(rowId, remainingBudget);

        if (rows == null)
        {
            long need = (long) INITIAL_SPARSE_CAP * Integer.BYTES;
            if (need > remainingBudget)
                return false;
            rows = new int[INITIAL_SPARSE_CAP];
            memBytes = need;
            remainingBudget -= need;
        }

        if (count == rows.length)
        {
            compactSparse();
            if (count == rows.length)
            {
                if (tryPromoteBudgeted(rowId, remainingBudget))
                    return addDenseBudgeted(rowId, remainingBudget);
                long nextCap = Math.min(MAX_SPARSE_CAP, (long) rows.length * 2L);
                long needBytes = (nextCap - rows.length) * Integer.BYTES;
                if (needBytes > remainingBudget)
                {
                    long maxExtra = remainingBudget / Integer.BYTES;
                    if (maxExtra <= 0L)
                        return false;
                    nextCap = rows.length + maxExtra;
                }
                rows = Arrays.copyOf(rows, (int) nextCap);
                memBytes = (long) rows.length * Integer.BYTES;
            }
        }
        appendSparseUnchecked(rowId);
        return true;
    }

    /**
     * Adds a row ID for range collection, evaluating {@code bounds} lazily only when the sparse
     * array reaches {@code spillThreshold}.
     */
    void addForRange(int rowId,
                     LazyMergePostingList.Rows bounds,
                     int spillThreshold,
                     int maxBitsetBytes)
    {
        if (filterActive && (rowId < filterMin || rowId > filterMax))
            return;

        if (bits != null)
        {
            setBitInBounded(rowId - bitBase);
            return;
        }

        if (!sparseOverflowMode && count >= spillThreshold)
        {
            spillBounded(rowId, bounds, spillThreshold, maxBitsetBytes);
            return;
        }

        if (sparseOverflowMode && count >= nextCompactThreshold)
        {
            compactSparse();
            nextCompactThreshold = Math.max(nextCompactThreshold,
                                            Math.min(Integer.MAX_VALUE / 2, Math.max(spillThreshold, count * 2)));
        }

        if (rows == null)
        {
            rows = new int[INITIAL_SPARSE_CAP];
            memBytes = (long) rows.length * Integer.BYTES;
        }
        else if (count == rows.length)
        {
            rows = Arrays.copyOf(rows, rows.length * 2);
            memBytes = (long) rows.length * Integer.BYTES;
        }
        appendSparseUnchecked(rowId);
    }

    private void appendSparseUnchecked(int rowId)
    {
        if (count > 0)
        {
            int prev = rows[count - 1];
            if (rowId < prev)
            {
                sorted = false;
                deduplicated = false;
            }
            else if (rowId == prev)
            {
                deduplicated = false;
            }
        }
        rows[count++] = rowId;
        if (rowId < minRow)
            minRow = rowId;
        if (rowId > maxRow)
            maxRow = rowId;
    }

    private void spillBounded(int nextRowId,
                              LazyMergePostingList.Rows bounds,
                              int spillThreshold,
                              int maxBitsetBytes)
    {
        filterActive = true;
        filterMin = bounds.firstRow();
        filterMax = bounds.lastRow();
        int kept = 0;
        for (int i = 0; i < count; i++)
        {
            int r = rows[i];
            if (r >= filterMin && r <= filterMax)
                rows[kept++] = r;
        }
        count = kept;
        long span = (long) filterMax - filterMin + 1L;
        if (span <= 0L)
        {
            bits = new long[0];
            bitBase = filterMin;
            bitWordCount = 0;
            count = 0;
            rows = null;
            memBytes = 0L;
            return;
        }

        long words = (span + 63L) >>> 6;
        long bitsetBytes = words << 3;
        if (bitsetBytes <= maxBitsetBytes
            && span <= Math.max(1L << 20, (long) Math.max(count, 1) * 32L))
        {
            bitBase = filterMin;
            bits = new long[(int) Math.max(1L, words)];
            bitWordCount = bits.length;
            int unique = 0;
            for (int i = 0; i < count; i++)
            {
                int rel = rows[i] - bitBase;
                int w = rel >>> 6;
                long mask = 1L << rel;
                if ((bits[w] & mask) == 0L)
                {
                    bits[w] |= mask;
                    unique++;
                }
            }
            rows = null;
            count = unique;
            memBytes = (long) bits.length * Long.BYTES;
            if (nextRowId >= filterMin && nextRowId <= filterMax)
                setBitInBounded(nextRowId - bitBase);
            return;
        }

        sparseOverflowMode = true;
        compactSparse();
        nextCompactThreshold = Math.max(spillThreshold, count * 2);
        if (nextRowId >= filterMin && nextRowId <= filterMax)
        {
            if (count == rows.length)
            {
                rows = Arrays.copyOf(rows, rows.length * 2);
                memBytes = (long) rows.length * Integer.BYTES;
            }
            appendSparseUnchecked(nextRowId);
        }
    }

    private void setBitInBounded(int rel)
    {
        int w = rel >>> 6;
        long mask = 1L << rel;
        if ((bits[w] & mask) == 0L)
        {
            bits[w] |= mask;
            count++;
        }
    }

    private boolean tryPromoteBudgeted(int nextRowId, long remainingBudget)
    {
        if (count < AUX_DENSE_MIN_ROWS)
            return false;
        int lo = Math.min(minRow, nextRowId);
        int hi = Math.max(maxRow, nextRowId);
        int base = lo & ~63;
        long words = ((long) hi - base + 1L + 63L) >>> 6;
        if (words <= 0L || words > MAX_DENSE_WORDS)
            return false;
        long denseBytes = words << 3;
        if (denseBytes > (long) count * Integer.BYTES || denseBytes - memBytes > remainingBudget)
            return false;

        long[] newBits = new long[(int) words];
        int unique = 0;
        for (int i = 0; i < count; i++)
        {
            int rel = rows[i] - base;
            int w = rel >>> 6;
            long mask = 1L << rel;
            if ((newBits[w] & mask) == 0L)
            {
                newBits[w] |= mask;
                unique++;
            }
        }
        bits = newBits;
        bitBase = base;
        bitWordCount = newBits.length;
        count = unique;
        rows = null;
        memBytes = denseBytes;
        return true;
    }

    private boolean growDenseToCover(int targetMin, int targetMax, int targetCount, long remainingBudget)
    {
        int reqBase = Math.min(bitBase, targetMin & ~63);
        int reqMax = Math.max(maxRow, targetMax);
        long reqWords = ((long) reqMax - reqBase + 1L + 63L) >>> 6;
        if (reqWords <= 0L || reqWords > MAX_DENSE_WORDS)
            return false;
        long reqBytes = reqWords << 3;
        long densityCap = Math.max(65_536L, (long) targetCount * Long.BYTES);
        if (reqBytes - memBytes > remainingBudget || reqBytes > densityCap)
            return false;

        // Grow geometrically in the direction of growth, falling back to exact required size at budget/cap.
        int newBase = reqBase;
        long newWords = reqWords;
        if (reqBase == bitBase && reqWords > bits.length)
        {
            long geomWords = Math.min(MAX_DENSE_WORDS, Math.max(reqWords, (long) bits.length * 2L));
            long geomBytes = geomWords << 3;
            if (geomBytes - memBytes <= remainingBudget && geomBytes <= densityCap)
                newWords = geomWords;
        }
        else if (reqBase < bitBase)
        {
            int oldShift = (bitBase - reqBase) >>> 6;
            long extraLow = Math.min((long) (reqBase >>> 6), Math.max(oldShift, (long) bits.length));
            long geomWords = reqWords + extraLow;
            long geomBytes = geomWords << 3;
            if (geomWords <= MAX_DENSE_WORDS && geomBytes - memBytes <= remainingBudget && geomBytes <= densityCap)
            {
                newBase = reqBase - (int) (extraLow << 6);
                newWords = geomWords;
            }
        }

        if (newBase == bitBase && newWords <= bits.length)
            return true;

        long[] expanded = new long[(int) newWords];
        int shift = (bitBase - newBase) >>> 6;
        System.arraycopy(bits, 0, expanded, shift, bitWordCount);
        bits = expanded;
        bitBase = newBase;
        bitWordCount = Math.max(shift + bitWordCount, (int) (((long) reqMax - newBase + 1L + 63L) >>> 6));
        memBytes = (long) expanded.length * Long.BYTES;
        return true;
    }

    private boolean addDenseBudgeted(int rowId, long remainingBudget)
    {
        long windowBits = (long) bits.length << 6;
        if (rowId >= bitBase && (long) rowId - bitBase < windowBits)
        {
            int rel = rowId - bitBase;
            int w = rel >>> 6;
            if (w >= bitWordCount)
                bitWordCount = w + 1;
            long mask = 1L << rel;
            if ((bits[w] & mask) == 0L)
            {
                bits[w] |= mask;
                count++;
            }
            if (rowId < minRow)
                minRow = rowId;
            if (rowId > maxRow)
                maxRow = rowId;
            return true;
        }

        if (growDenseToCover(rowId, rowId, count + 1, remainingBudget))
            return addDenseBudgeted(rowId, remainingBudget);

        // Outlier made the dense window too sparse; extract to compact int[] if budget permits.
        int nextCap = Math.max(INITIAL_SPARSE_CAP, count + 64);
        long sparseBytes = (long) nextCap * Integer.BYTES;
        if (sparseBytes - memBytes > remainingBudget)
            return false;
        int[] extracted = new int[nextCap];
        int pos = 0;
        for (int w = 0; w < bitWordCount; w++)
        {
            long word = bits[w];
            int wordBase = bitBase + (w << 6);
            while (word != 0L)
            {
                extracted[pos++] = wordBase + Long.numberOfTrailingZeros(word);
                word &= word - 1L;
            }
        }
        bits = null;
        bitBase = 0;
        bitWordCount = 0;
        rows = extracted;
        count = pos;
        sorted = true;
        deduplicated = true;
        memBytes = sparseBytes;
        return addBudgeted(rowId, remainingBudget);
    }

    /**
     * Merges a finalized child set into this set under {@code remainingBudget}.
     */
    boolean mergeFromBudgeted(V10RowIdSet child, long remainingBudget)
    {
        if (child.isEmpty())
            return true;
        long budget = remainingBudget;
        if (child.bits == null)
        {
            child.compactSparse();
            for (int i = 0; i < child.count; i++)
            {
                long before = memBytes;
                if (!addBudgeted(child.rows[i], budget))
                    return false;
                budget -= memBytes - before;
            }
            return true;
        }

        if (this.bits != null && growDenseToCover(child.bitBase, child.maxRow, this.count + child.count, budget))
        {
            int childShift = (child.bitBase - this.bitBase) >>> 6;
            int childEnd = childShift + child.bitWordCount;
            if (childEnd > this.bitWordCount)
                this.bitWordCount = childEnd;
            for (int w = 0; w < child.bitWordCount; w++)
            {
                long cw = child.bits[w];
                if (cw != 0L)
                {
                    long prev = this.bits[childShift + w];
                    long merged = prev | cw;
                    if (merged != prev)
                    {
                        this.bits[childShift + w] = merged;
                        this.count += Long.bitCount(merged) - Long.bitCount(prev);
                    }
                }
            }
            if (child.minRow < this.minRow)
                this.minRow = child.minRow;
            if (child.maxRow > this.maxRow)
                this.maxRow = child.maxRow;
            return true;
        }

        for (int w = 0; w < child.bitWordCount; w++)
        {
            long word = child.bits[w];
            int wordBase = child.bitBase + (w << 6);
            while (word != 0L)
            {
                long before = memBytes;
                if (!addBudgeted(wordBase + Long.numberOfTrailingZeros(word), budget))
                    return false;
                budget -= memBytes - before;
                word &= word - 1L;
            }
        }
        return true;
    }

    /**
     * Sorts and deduplicates sparse storage once; subsequent calls are no-ops until mutated.
     */
    void compactSparse()
    {
        if (bits != null || deduplicated)
            return;
        if (count <= 1)
        {
            sorted = true;
            deduplicated = true;
            return;
        }
        if (!sorted)
        {
            if (count <= 64)
            {
                Arrays.sort(rows, 0, count);
            }
            else
            {
                int max = maxRow > 0 ? maxRow : 1;
                int numBits = 32 - Integer.numberOfLeadingZeros(max);
                if (radixSorter == null)
                    radixSorter = new LSBRadixSorter();
                radixSorter.sort(numBits, rows, count);
            }
            sorted = true;
        }
        int unique = 1;
        int prev = rows[0];
        for (int i = 1; i < count; i++)
        {
            int v = rows[i];
            if (v != prev)
            {
                rows[unique++] = v;
                prev = v;
            }
        }
        count = unique;
        deduplicated = true;
    }

    /**
     * Writes all row IDs in strictly ascending order to {@code writer}. Returns {@code true} if non-empty.
     */
    boolean writeTo(V10PostingsWriter writer) throws IOException
    {
        if (count == 0)
            return false;
        if (bits == null)
        {
            compactSparse();
            return writer.write(rows, null, count);
        }
        writer.startList();
        for (int w = 0; w < bitWordCount; w++)
        {
            long word = bits[w];
            int wordBase = bitBase + (w << 6);
            while (word != 0L)
            {
                writer.addRow(wordBase + Long.numberOfTrailingZeros(word), 1);
                word &= word - 1L;
            }
        }
        return writer.finishList();
    }

    /**
     * Opens an independent {@link PostingList} over the finalized rows (safe to call multiple times on refill).
     */
    PostingList openPostingList()
    {
        if (count == 0)
            return PostingList.EMPTY;
        if (bits != null)
            return V10PostingList.ofBitset(bits, bitWordCount, bitBase, count);
        compactSparse();
        return count == 1
               ? V10PostingList.singleton(rows[0], null)
               : V10PostingList.ofArray(rows, count);
    }
}
