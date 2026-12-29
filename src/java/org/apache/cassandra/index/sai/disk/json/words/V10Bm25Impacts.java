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

package org.apache.cassandra.index.sai.disk.json.words;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Pareto-skyline {@code (frequency, encodedLength)} bounds and factor-8 multi-level skip tree helpers.
 * <p>
 * Within each 128-row block and each coarse skip node covering {@code 8^L} blocks, only non-dominated pairs
 * are stored (strictly ascending frequency and unsigned encoded length), capped at {@link #MAX_PARETO_PAIRS}
 * via a merge that dominates both merged pairs.
 */
public final class V10Bm25Impacts
{
    public static final int SKIP_FANOUT_SHIFT = 3;
    public static final int SKIP_FANOUT = 1 << SKIP_FANOUT_SHIFT;
    public static final int SKIP_FANOUT_MASK = SKIP_FANOUT - 1;
    public static final int MIN_BLOCKS_FOR_MULTI_LEVEL = 2 * SKIP_FANOUT;
    public static final int MAX_COARSE_LEVELS = 4;
    public static final int MAX_PARETO_PAIRS = 3;
    public static final int MAX_ENCODED_BYTES = 1 + MAX_PARETO_PAIRS * 6;

    private static final int MULTI_PAIR_FLAG = 0x80;
    private static final int MULTI_PAIR_COUNT_MASK = 0x7F;

    private V10Bm25Impacts()
    {
    }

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

    public static int levelNodeCount(int blockCount, int level)
    {
        int shift = level * SKIP_FANOUT_SHIFT;
        int span = 1 << shift;
        return (blockCount + span - 1) >>> shift;
    }

    public static final class ParetoBuilder
    {
        private final int[] freqs = new int[MAX_PARETO_PAIRS + 1];
        private final int[] lengths = new int[MAX_PARETO_PAIRS + 1];
        private int count;

        public void reset()
        {
            count = 0;
        }

        public void add(int freq, byte encodedLength)
        {
            addUnsigned(freq, encodedLength & 0xFF);
        }

        public void addUnsigned(int freq, int unsignedLength)
        {
            int f = Math.max(1, freq);
            int n = unsignedLength & 0xFF;

            if (count == 0)
            {
                freqs[0] = f;
                lengths[0] = n;
                count = 1;
                return;
            }
            if (f == 1 && freqs[0] == 1)
            {
                if (n < lengths[0])
                    lengths[0] = n;
                return;
            }

            int pos = 0;
            while (pos < count && freqs[pos] < f)
                pos++;

            if (pos < count && lengths[pos] <= n)
                return;

            if (pos < count && freqs[pos] == f)
            {
                lengths[pos] = n;
            }
            else
            {
                for (int i = count; i > pos; i--)
                {
                    freqs[i] = freqs[i - 1];
                    lengths[i] = lengths[i - 1];
                }
                freqs[pos] = f;
                lengths[pos] = n;
                count++;
            }

            int rmStart = pos;
            while (rmStart > 0 && lengths[rmStart - 1] >= n)
                rmStart--;
            if (rmStart < pos)
            {
                int shift = pos - rmStart;
                for (int i = pos; i < count; i++)
                {
                    freqs[i - shift] = freqs[i];
                    lengths[i - shift] = lengths[i];
                }
                count -= shift;
            }

            if (count > MAX_PARETO_PAIRS)
                mergeTightestAdjacentPair();
        }

        public void addAll(ParetoBuilder other)
        {
            for (int i = 0; i < other.count; i++)
                addUnsigned(other.freqs[i], other.lengths[i]);
        }

        private void mergeTightestAdjacentPair()
        {
            int bestIdx = 0;
            int bestGap = Integer.MAX_VALUE;
            for (int i = 0; i < count - 1; i++)
            {
                int gap = lengths[i + 1] - lengths[i];
                if (gap < bestGap)
                {
                    bestGap = gap;
                    bestIdx = i;
                }
            }
            freqs[bestIdx] = freqs[bestIdx + 1];
            for (int i = bestIdx + 1; i < count - 1; i++)
            {
                freqs[i] = freqs[i + 1];
                lengths[i] = lengths[i + 1];
            }
            count--;
        }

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
                out.writeByte(lengths[0]);
                return;
            }
            out.writeByte(MULTI_PAIR_FLAG | count);
            int prevF = 0;
            for (int i = 0; i < count; i++)
            {
                int f = freqs[i];
                VIntCoding.writeUnsignedVInt32(f - prevF - 1, out);
                out.writeByte(lengths[i]);
                prevF = f;
            }
        }
    }

    public static int readFrom(V10PageCursor cursor,
                               long endLimit,
                               int[] outFreqs,
                               byte[] outLengths) throws IOException
    {
        String path = cursor.filePath();
        if (cursor.position() >= endLimit)
            throw new CorruptIndexException("Truncated impact entry at " + cursor.position(), path);

        int first = cursor.readUnsignedByte();
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid single-pair impact header " + first, path);
            outFreqs[0] = first;
            outLengths[0] = cursor.readByte();
            return 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid impact pair count " + count, path);

        int prevF = 0;
        int prevN = -1;
        for (int i = 0; i < count; i++)
        {
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated impact pair " + i + " of " + count, path);
            int fDelta = cursor.readUnsignedVInt32();
            long nextF = (long) prevF + fDelta + 1L;
            if (nextF > Integer.MAX_VALUE || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid impact frequency at pair " + i, path);
            byte len = cursor.readByte();
            int uLen = len & 0xFF;
            if (uLen <= prevN)
                throw new CorruptIndexException("Non-monotonic impact length at pair " + i, path);
            outFreqs[i] = (int) nextF;
            outLengths[i] = len;
            prevF = (int) nextF;
            prevN = uLen;
        }
        return count;
    }

    public static void skip(V10PageCursor cursor, long endLimit) throws IOException
    {
        String path = cursor.filePath();
        if (cursor.position() >= endLimit)
            throw new CorruptIndexException("Truncated impact entry at " + cursor.position(), path);

        int first = cursor.readUnsignedByte();
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || cursor.position() >= endLimit)
                throw new CorruptIndexException("Invalid single-pair impact header " + first, path);
            cursor.readByte();
            return;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid impact pair count " + count, path);

        for (int i = 0; i < count; i++)
        {
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated impact pair " + i + " of " + count, path);
            cursor.readUnsignedVInt32();
            if (cursor.position() >= endLimit)
                throw new CorruptIndexException("Truncated impact length at pair " + i, path);
            cursor.readByte();
        }
    }

    public static int readFromBuffer(ByteBuffer buf,
                                     int pos,
                                     int limit,
                                     int[] outFreqs,
                                     byte[] outLengths,
                                     String filePath) throws CorruptIndexException
    {
        if (pos < 0 || pos >= limit)
            throw new CorruptIndexException("Truncated impact entry at offset " + pos, filePath);

        int first = buf.get(pos++) & 0xFF;
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || pos >= limit)
                throw new CorruptIndexException("Invalid single-pair impact header " + first, filePath);
            outFreqs[0] = first;
            outLengths[0] = buf.get(pos);
            return 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid impact pair count " + count, filePath);

        int prevF = 0;
        int prevN = -1;
        for (int i = 0; i < count; i++)
        {
            int fDelta = V10PageCursor.readVInt(buf, pos, limit, filePath);
            pos += V10PageCursor.unsignedVIntSize(buf, pos);
            long nextF = (long) prevF + fDelta + 1L;
            if (nextF > Integer.MAX_VALUE || pos >= limit)
                throw new CorruptIndexException("Invalid impact frequency at pair " + i, filePath);
            byte len = buf.get(pos++);
            int uLen = len & 0xFF;
            if (uLen <= prevN)
                throw new CorruptIndexException("Non-monotonic impact length at pair " + i, filePath);
            outFreqs[i] = (int) nextF;
            outLengths[i] = len;
            prevF = (int) nextF;
            prevN = uLen;
        }
        return count;
    }

    public static int skipInBuffer(ByteBuffer buf, int pos, int limit, String filePath) throws CorruptIndexException
    {
        if (pos < 0 || pos >= limit)
            throw new CorruptIndexException("Truncated impact entry at offset " + pos, filePath);

        int first = buf.get(pos++) & 0xFF;
        if ((first & MULTI_PAIR_FLAG) == 0)
        {
            if (first == 0 || pos >= limit)
                throw new CorruptIndexException("Invalid single-pair impact header " + first, filePath);
            return pos + 1;
        }

        int count = first & MULTI_PAIR_COUNT_MASK;
        if (count < 1 || count > MAX_PARETO_PAIRS)
            throw new CorruptIndexException("Invalid impact pair count " + count, filePath);

        for (int i = 0; i < count; i++)
        {
            if (pos >= limit)
                throw new CorruptIndexException("Truncated impact pair " + i + " of " + count, filePath);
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
                throw new CorruptIndexException("Truncated impact length at pair " + i, filePath);
            pos++;
        }
        return pos;
    }
}
