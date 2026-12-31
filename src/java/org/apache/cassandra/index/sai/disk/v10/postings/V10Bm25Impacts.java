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

package org.apache.cassandra.index.sai.disk.v10.postings;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.SmallFloat;

/**
 * Compact Pareto-skyline {@code (freq, 1-byte SmallFloat norm)} BM25 impacts and factor-8 multi-level
 * skip tree helpers for SAI format JA.
 * <p>
 * Document lengths are floor-quantized via {@link SmallFloat#intToByte4(int)} so
 * {@code 0 <= SmallFloat.byte4ToInt(norm) <= docLen} for every non-negative 32-bit document length.
 * Within each 128-row block (and each factor-8 coarse skip node covering {@code 8^L} blocks), only
 * the minimal non-dominated Pareto skyline is stored: strictly ascending {@code freq} paired with
 * strictly ascending unsigned {@code norm}, capped at {@link #MAX_PARETO_PAIRS} pairs via a sound
 * merge that always dominates both merged pairs.
 * <p>
 * Binary encoding of one Pareto list:
 * <ul>
 *   <li>Single pair with {@code 1 <= freq <= 127}: 2 bytes {@code [(byte) freq, norm]} (high bit 0).</li>
 *   <li>Multi-pair or {@code freq >= 128}: 1 header byte {@code 0x80 | count} followed by {@code count}
 *       pairs of {@code VInt(deltaFreq)} ({@code freq[0] - 1}, then {@code freq[i] - freq[i-1] - 1})
 *       and 1-byte {@code norm}.</li>
 * </ul>
 */
public final class V10Bm25Impacts
{
    public static final int SKIP_FANOUT_SHIFT = 3;
    public static final int SKIP_FANOUT = 1 << SKIP_FANOUT_SHIFT;
    public static final int SKIP_FANOUT_MASK = SKIP_FANOUT - 1;
    public static final int MIN_BLOCKS_FOR_MULTI_LEVEL = 2 * SKIP_FANOUT;
    public static final int MAX_COARSE_LEVELS = 4;
    public static final int MAX_PARETO_PAIRS = 3;
    /** The header byte, and a VInt of up to 5 bytes and a norm for each pair. */
    public static final int MAX_ENCODED_BYTES = 1 + MAX_PARETO_PAIRS * 6;

    private static final int MULTI_PAIR_FLAG = 0x80;
    private static final int MULTI_PAIR_COUNT_MASK = 0x7F;

    private static final int[] NORM_TO_DOC_LEN = new int[256];

    static
    {
        for (int i = 0; i < 256; i++)
            NORM_TO_DOC_LEN[i] = SmallFloat.byte4ToInt((byte) i);
    }

    private V10Bm25Impacts()
    {
    }

    /**
     * Floor-quantizes a document length to a 1-byte unsigned {@link SmallFloat} norm such that
     * {@code 0 <= decodeNorm(encodeNorm(docLen)) <= Math.max(0, docLen)}.
     */
    public static byte encodeNorm(int docLen)
    {
        return docLen <= 0 ? 0 : SmallFloat.intToByte4(docLen);
    }

    /**
     * Decodes a 1-byte {@link SmallFloat} norm code to its quantized document length.
     */
    public static int decodeNorm(byte norm)
    {
        return NORM_TO_DOC_LEN[norm & 0xFF];
    }

    /**
     * Decodes an unsigned {@code 0..255} {@link SmallFloat} norm code to its lower-bound document length.
     */
    public static int decodeNormUnsigned(int unsignedNorm)
    {
        return NORM_TO_DOC_LEN[unsignedNorm & 0xFF];
    }

    /**
     * Quantizes a document length through the 1-byte {@link SmallFloat} norm codec.
     */
    public static int quantizeDocLength(int docLen)
    {
        return NORM_TO_DOC_LEN[encodeNorm(docLen) & 0xFF];
    }

    /**
     * Returns the number of coarse skip levels ({@code 0..MAX_COARSE_LEVELS}) above Level 0 for
     * {@code blockCount} 128-row blocks. Level {@code c} ({@code 1..coarseLevels}) aggregates
     * {@code 8^c} blocks per node.
     */
    public static int coarseLevelCount(int blockCount)
    {
        if (blockCount < MIN_BLOCKS_FOR_MULTI_LEVEL)
            return 0;
        int levels = 0;
        int nodes = blockCount;
        while (levels < MAX_COARSE_LEVELS)
        {
            nodes = (nodes + SKIP_FANOUT - 1) >>> SKIP_FANOUT_SHIFT;
            levels++;
            if (nodes <= 1)
                break;
        }
        return levels;
    }

    /**
     * Returns the number of nodes at skip level {@code level} ({@code 0} = 128-row blocks,
     * {@code 1} = 8-block superblocks, etc.).
     */
    public static int levelNodeCount(int blockCount, int level)
    {
        int shift = level * SKIP_FANOUT_SHIFT;
        int span = 1 << shift;
        return (blockCount + span - 1) >>> shift;
    }

    /**
     * Reusable zero-allocation Pareto skyline builder for a single 128-row block or coarse skip node.
     */
    public static final class ParetoBuilder
    {
        private final int[] freqs = new int[MAX_PARETO_PAIRS + 1];
        private final int[] norms = new int[MAX_PARETO_PAIRS + 1];
        private int count = 0;

        public void reset()
        {
            count = 0;
        }

        public void add(int freq, byte norm)
        {
            addUnsigned(freq, norm & 0xFF);
        }

        public void addUnsigned(int freq, int uNorm)
        {
            int f = Math.max(1, freq);
            int n = uNorm & 0xFF;

            // Fast path: empty skyline or repeated freq==1 postings (most common case in text blocks).
            if (count == 0)
            {
                freqs[0] = f;
                norms[0] = n;
                count = 1;
                return;
            }
            if (f == 1 && freqs[0] == 1)
            {
                if (n < norms[0])
                    norms[0] = n;
                return;
            }

            // Locate insertion point in strictly ascending freqs[0..count).
            int pos = 0;
            while (pos < count && freqs[pos] < f)
                pos++;

            // Dominated if an existing pair at pos..count-1 already has freq >= f and norm <= n.
            if (pos < count && norms[pos] <= n)
                return;

            // If exact freq match exists (with norms[pos] > n), update its norm in place.
            if (pos < count && freqs[pos] == f)
            {
                norms[pos] = n;
            }
            else
            {
                // Insert (f, n) at pos.
                for (int i = count; i > pos; i--)
                {
                    freqs[i] = freqs[i - 1];
                    norms[i] = norms[i - 1];
                }
                freqs[pos] = f;
                norms[pos] = n;
                count++;
            }

            // Remove any earlier pairs (freq < f) whose norm >= n because (f, n) dominates them.
            int rmStart = pos;
            while (rmStart > 0 && norms[rmStart - 1] >= n)
                rmStart--;
            if (rmStart < pos)
            {
                int shift = pos - rmStart;
                for (int i = pos; i < count; i++)
                {
                    freqs[i - shift] = freqs[i];
                    norms[i - shift] = norms[i];
                }
                count -= shift;
            }

            if (count > MAX_PARETO_PAIRS)
                mergeTightestAdjacentPair();
        }

        public void addAll(ParetoBuilder other)
        {
            for (int i = 0; i < other.count; i++)
                addUnsigned(other.freqs[i], other.norms[i]);
        }

        public void addAll(int[] otherFreqs, byte[] otherNorms, int otherCount)
        {
            for (int i = 0; i < otherCount; i++)
                addUnsigned(otherFreqs[i], otherNorms[i] & 0xFF);
        }

        /**
         * Soundly merges the adjacent pair {@code (i, i+1)} with the smallest norm gap into
         * {@code (freqs[i+1], norms[i])}, which strictly dominates both merged pairs while
         * preserving strictly ascending {@code freqs} and {@code norms}.
         */
        private void mergeTightestAdjacentPair()
        {
            int bestIdx = 0;
            int bestGap = Integer.MAX_VALUE;
            for (int i = 0; i < count - 1; i++)
            {
                int gap = norms[i + 1] - norms[i];
                if (gap < bestGap)
                {
                    bestGap = gap;
                    bestIdx = i;
                }
            }
            freqs[bestIdx] = freqs[bestIdx + 1];
            // norms[bestIdx] stays the smaller of the two norms.
            for (int i = bestIdx + 1; i < count - 1; i++)
            {
                freqs[i] = freqs[i + 1];
                norms[i] = norms[i + 1];
            }
            count--;
        }

        /**
         * Encodes this skyline into {@code out}. Empty skylines emit a safe fallback {@code (1, 0)}.
         */
        public void writeTo(DataOutputBuffer out) throws IOException
        {
            if (count == 0)
            {
                out.writeByte(1);
                out.writeByte(0);
                return;
            }
            if (count == 1 && freqs[0] <= 127)
            {
                out.writeByte(freqs[0]);
                out.writeByte(norms[0]);
                return;
            }
            out.writeByte(MULTI_PAIR_FLAG | count);
            int prevF = 0;
            for (int i = 0; i < count; i++)
            {
                int f = freqs[i];
                VIntCoding.writeUnsignedVInt32(f - prevF - 1, out);
                out.writeByte(norms[i]);
                prevF = f;
            }
        }
    }

    /**
     * Decodes one Pareto impact list from {@code cursor} into {@code outFreqs[0..count)} and
     * {@code outNorms[0..count)}, stopping strictly at {@code endLimit}.
     *
     * @return number of decoded Pareto pairs ({@code 1..MAX_PARETO_PAIRS})
     */
    public static int readFrom(V10PageCursor cursor,
                               long endLimit,
                               int[] outFreqs,
                               byte[] outNorms) throws IOException
    {
        String path = cursor.filePath();
        if (cursor.position() >= endLimit)
            throw new CorruptIndexException("Truncated BM25 impact entry at " + cursor.position(), path);

        int first = cursor.readUnsignedByte();
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid single-pair BM25 impact header " + first, path);
            outFreqs[0] = first;
            outNorms[0] = cursor.readByte();
            return 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid BM25 impact pair count " + count, path);

        int prevF = 0;
        int prevN = -1;
        for (int i = 0; i < count; i++)
        {
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated BM25 impact pair " + i + " of " + count, path);
            int fDelta = cursor.readUnsignedVInt32();
            long nextF = (long) prevF + fDelta + 1L;
            if (nextF > Integer.MAX_VALUE || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid BM25 impact freq at pair " + i, path);
            byte norm = cursor.readByte();
            int uNorm = norm & 0xFF;
            if (uNorm <= prevN)
                throw new CorruptIndexException("Non-monotonic BM25 impact norm at pair " + i, path);
            outFreqs[i] = (int) nextF;
            outNorms[i] = norm;
            prevF = (int) nextF;
            prevN = uNorm;
        }
        return count;
    }

    /**
     * Skips one encoded Pareto impact list on {@code cursor} without populating output arrays.
     */
    public static void skip(V10PageCursor cursor, long endLimit) throws IOException
    {
        String path = cursor.filePath();
        if (cursor.position() >= endLimit)
            throw new CorruptIndexException("Truncated BM25 impact entry at " + cursor.position(), path);

        int first = cursor.readUnsignedByte();
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid single-pair BM25 impact header " + first, path);
            cursor.readByte();
            return;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid BM25 impact pair count " + count, path);

        for (int i = 0; i < count; i++)
        {
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated BM25 impact pair " + i + " of " + count, path);
            cursor.readUnsignedVInt32();
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated BM25 impact norm at pair " + i, path);
            cursor.readByte();
        }
    }

    /**
     * Decodes one Pareto impact list directly from a contiguous {@link ByteBuffer} slice
     * {@code buf[pos..limit)}.
     *
     * @return number of decoded Pareto pairs ({@code 1..MAX_PARETO_PAIRS})
     */
    public static int readFromBuffer(ByteBuffer buf,
                                     int pos,
                                     int limit,
                                     int[] outFreqs,
                                     byte[] outNorms,
                                     String filePath) throws CorruptIndexException
    {
        if (pos < 0 || pos >= limit)
            throw new CorruptIndexException("Truncated BM25 impact entry at offset " + pos, filePath);

        int first = buf.get(pos++) & 0xFF;
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || pos >= limit)
                throw new CorruptIndexException("Invalid single-pair BM25 impact header " + first, filePath);
            outFreqs[0] = first;
            outNorms[0] = buf.get(pos);
            return 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid BM25 impact pair count " + count, filePath);

        int prevF = 0;
        int prevN = -1;
        for (int i = 0; i < count; i++)
        {
            int fDelta = V10PageCursor.readVInt(buf, pos, limit, filePath);
            pos += V10PageCursor.unsignedVIntSize(buf, pos);
            long nextF = (long) prevF + fDelta + 1L;
            if (nextF > Integer.MAX_VALUE || pos >= limit)
                throw new CorruptIndexException("Invalid BM25 impact freq at pair " + i, filePath);
            byte norm = buf.get(pos++);
            int uNorm = norm & 0xFF;
            if (uNorm <= prevN)
                throw new CorruptIndexException("Non-monotonic BM25 impact norm at pair " + i, filePath);
            outFreqs[i] = (int) nextF;
            outNorms[i] = norm;
            prevF = (int) nextF;
            prevN = uNorm;
        }
        return count;
    }

    /**
     * Skips one encoded Pareto impact list of a contiguous {@link ByteBuffer} slice {@code buf[pos..limit)}.
     *
     * @return the offset in {@code buf} after it
     */
    public static int skipInBuffer(ByteBuffer buf, int pos, int limit, String filePath) throws CorruptIndexException
    {
        if (pos < 0 || pos >= limit)
            throw new CorruptIndexException("Truncated BM25 impact entry at offset " + pos, filePath);

        int first = buf.get(pos++) & 0xFF;
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || pos >= limit)
                throw new CorruptIndexException("Invalid single-pair BM25 impact header " + first, filePath);
            return pos + 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid BM25 impact pair count " + count, filePath);
        for (int i = 0; i < count; i++)
        {
            if (pos >= limit)
                throw new CorruptIndexException("Truncated BM25 impact pair " + i + " of " + count, filePath);
            if (buf.get(pos) >= 0)
            {
                pos++;
            }
            else
            {
                V10PageCursor.readVInt(buf, pos, limit, filePath);
                pos += V10PageCursor.unsignedVIntSize(buf, pos);
            }
            if (pos >= limit)
                throw new CorruptIndexException("Truncated BM25 impact pair " + i + " of " + count, filePath);
            pos++;
        }
        return pos;
    }

    /**
     * Given a sorted Pareto skyline {@code (freqs[0..count), norms[0..count))} and an observed
     * document term frequency {@code tf}, returns the tightest sound lower bound on the document's
     * unsigned {@link SmallFloat} norm ({@code 0..255}).
     */
    public static int minUnsignedNormForFreq(int[] freqs, byte[] norms, int count, int tf)
    {
        for (int i = 0; i < count; i++)
        {
            if (freqs[i] >= tf)
                return norms[i] & 0xFF;
        }
        return count > 0 ? (norms[count - 1] & 0xFF) : 0;
    }
}
