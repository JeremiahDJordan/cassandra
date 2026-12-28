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
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadataBuilder;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.geo.GeoBoxes;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteArrayUtil;

/**
 * Compact primitive numeric segment builder for SAI format JA compaction and rebuilds.
 * Buffers unsigned big-endian {@code (comparableKey, segmentRowId)} pairs in flat primitive arrays,
 * runs stable 8-bit LSD radix sort, compacts duplicate row IDs in place into the consumed prefix of
 * the sorted arrays, updates {@link SegmentMetadataBuilder} histograms, and streams directly into
 * {@link V10NumericIndexWriter}.
 */
@NotThreadSafe
public final class V10NumericSegmentBuilder extends SegmentBuilder
{
    private static final int INITIAL_CAPACITY = 1024;
    private static final int MAX_BUFFER_POINTS = Integer.MAX_VALUE / 4;

    private final int fixedLen;
    private final int maxBufferPoints;
    private final int maxTermsPerRow;
    private final IndexWriterConfig writerConfig;
    private final boolean isFlush;
    private final V10IndexOutputs.Provider v10OutputsProvider;
    private final long maxAuxMemoryBytes;
    private final byte[] scratchKey;

    private int[] keys32;
    private long[] keys64;
    private byte[] keysFixed;
    private int[] rowIds;
    private int count = 0;

    public V10NumericSegmentBuilder(IndexComponents.ForWrite components,
                                    long rowIdOffset,
                                    NamedMemoryLimiter limiter,
                                    IndexWriterConfig writerConfig,
                                    boolean isFlush,
                                    V10IndexOutputs.Provider v10OutputsProvider)
    {
        super(components, rowIdOffset, limiter);
        this.fixedLen = TypeUtil.fixedSizeOf(components.context().getValidator());
        this.maxBufferPoints = Math.min(MAX_BUFFER_POINTS, (Integer.MAX_VALUE - 8) / fixedLen);
        this.maxTermsPerRow = TypeUtil.isLineOrPolygon(components.context().getValidator()) ? GeoBoxes.MAX_BOXES_OF_SHAPE : 1;
        this.writerConfig = writerConfig;
        this.isFlush = isFlush;
        this.v10OutputsProvider = v10OutputsProvider;
        this.maxAuxMemoryBytes = Math.min(V10DictionaryWriter.DEFAULT_MAX_AUX_MEMORY_BYTES,
                                          Math.max(256L * 1024L, limiter.limitBytes() / 8L));
        this.scratchKey = new byte[fixedLen];

        this.rowIds = new int[INITIAL_CAPACITY];
        if (fixedLen == Integer.BYTES)
            this.keys32 = new int[INITIAL_CAPACITY];
        else if (fixedLen == Long.BYTES)
            this.keys64 = new long[INITIAL_CAPACITY];
        else
            this.keysFixed = new byte[INITIAL_CAPACITY * fixedLen];

        initMemoryTracking(currentArrayBytes());
    }

    private long currentArrayBytes()
    {
        if (keys32 != null)
            return 2L * ((long) rowIds.length * Integer.BYTES + (long) keys32.length * Integer.BYTES);
        if (keys64 != null)
            return 2L * ((long) rowIds.length * Integer.BYTES + (long) keys64.length * Long.BYTES);
        return (long) keysFixed.length + 3L * (long) rowIds.length * Integer.BYTES;
    }

    @Override
    public boolean isEmpty()
    {
        return count == 0;
    }

    @Override
    public boolean requiresFlush()
    {
        return count > maxBufferPoints - maxTermsPerRow;
    }

    @Override
    protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
    {
        long before = currentArrayBytes();
        for (ByteBuffer term : terms)
            add(term, segmentRowId);
        return currentArrayBytes() - before;
    }

    private void add(ByteBuffer term, int segmentRowId)
    {
        if (count == rowIds.length)
            grow();

        TypeUtil.toComparableBytes(term, components.context().getValidator(), scratchKey);
        if (keys32 != null)
            keys32[count] = ByteArrayUtil.getInt(scratchKey, 0);
        else if (keys64 != null)
            keys64[count] = ByteArrayUtil.getLong(scratchKey, 0);
        else
            System.arraycopy(scratchKey, 0, keysFixed, count * fixedLen, fixedLen);
        rowIds[count] = segmentRowId;
        count++;
    }

    private void grow()
    {
        int next = rowIds.length >= maxBufferPoints / 2 ? maxBufferPoints : rowIds.length * 2;
        if (next <= rowIds.length)
            throw new IllegalStateException("V10NumericSegmentBuilder capacity exceeded: " + maxBufferPoints);
        rowIds = Arrays.copyOf(rowIds, next);
        if (keys32 != null)
            keys32 = Arrays.copyOf(keys32, next);
        else if (keys64 != null)
            keys64 = Arrays.copyOf(keys64, next);
        else
            keysFixed = Arrays.copyOf(keysFixed, next * fixedLen);
    }

    @Override
    protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        IndexContext ctx = components.context();
        CompressionParams compression = writerConfig.compressionFor(ctx.getKeyspace(), isFlush);
        int minLeaves = writerConfig.getBkdPostingsMinLeaves();

        int[] order = null;
        int distinctAtMost;
        if (keys32 != null)
        {
            radixSortInt4();
            distinctAtMost = countDistinctInt4UpTo(minLeaves);
        }
        else if (keys64 != null)
        {
            radixSortInt8();
            distinctAtMost = countDistinctInt8UpTo(minLeaves);
        }
        else
        {
            order = radixSortFixedBytes();
            distinctAtMost = countDistinctFixedUpTo(order, minLeaves);
        }

        V10IndexOutputs outputs = v10OutputsProvider.get();
        try (V10NumericIndexWriter writer = new V10NumericIndexWriter(outputs, fixedLen, writerConfig, compression, distinctAtMost, maxAuxMemoryBytes))
        {
            writer.setPresentRows(presentRows);
            if (keys32 != null)
                writeSortedInt4(writer, metadataBuilder);
            else if (keys64 != null)
                writeSortedInt8(writer, metadataBuilder);
            else
                writeSortedFixedBytes(order, writer, metadataBuilder);
            metadataBuilder.setComponentsMetadata(writer.complete());
        }
    }

    private int countDistinctInt4UpTo(int limit)
    {
        if (count == 0)
            return 0;
        int distinct = 1;
        int prev = keys32[0];
        for (int i = 1; i < count && distinct < limit; i++)
        {
            int cur = keys32[i];
            if (cur != prev)
            {
                distinct++;
                prev = cur;
            }
        }
        return distinct;
    }

    private int countDistinctInt8UpTo(int limit)
    {
        if (count == 0)
            return 0;
        int distinct = 1;
        long prev = keys64[0];
        for (int i = 1; i < count && distinct < limit; i++)
        {
            long cur = keys64[i];
            if (cur != prev)
            {
                distinct++;
                prev = cur;
            }
        }
        return distinct;
    }

    private int countDistinctFixedUpTo(int[] order, int limit)
    {
        if (count == 0)
            return 0;
        int distinct = 1;
        int prevOff = order[0] * fixedLen;
        for (int i = 1; i < count && distinct < limit; i++)
        {
            int curOff = order[i] * fixedLen;
            if (!Arrays.equals(keysFixed, prevOff, prevOff + fixedLen, keysFixed, curOff, curOff + fixedLen))
            {
                distinct++;
                prevOff = curOff;
            }
        }
        return distinct;
    }

    private void writeSortedInt4(V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        int i = 0;
        while (i < count)
        {
            int k = keys32[i];
            int n = 0;
            int prevRow = -1;
            while (i < count && keys32[i] == k)
            {
                int r = rowIds[i++];
                if (r != prevRow)
                {
                    rowIds[n++] = r;
                    prevRow = r;
                }
            }
            ByteArrayUtil.putInt(scratchKey, 0, k);
            metadataBuilder.addFixedTerm(scratchKey, Integer.BYTES, n, i == count);
            writer.addSortedInt4(k, rowIds, n);
        }
    }

    private void writeSortedInt8(V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        int i = 0;
        while (i < count)
        {
            long k = keys64[i];
            int n = 0;
            int prevRow = -1;
            while (i < count && keys64[i] == k)
            {
                int r = rowIds[i++];
                if (r != prevRow)
                {
                    rowIds[n++] = r;
                    prevRow = r;
                }
            }
            ByteArrayUtil.putLong(scratchKey, 0, k);
            metadataBuilder.addFixedTerm(scratchKey, Long.BYTES, n, i == count);
            writer.addSortedInt8(k, rowIds, n);
        }
    }

    private void writeSortedFixedBytes(int[] order, V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        int i = 0;
        while (i < count)
        {
            int firstOff = order[i] * fixedLen;
            System.arraycopy(keysFixed, firstOff, scratchKey, 0, fixedLen);
            int n = 0;
            int prevRow = -1;
            while (i < count)
            {
                int off = order[i] * fixedLen;
                if (!Arrays.equals(keysFixed, off, off + fixedLen, scratchKey, 0, fixedLen))
                    break;
                int r = rowIds[order[i++]];
                if (r != prevRow)
                {
                    // Reuse consumed prefix of order[] so rowIds[] remains intact for unvisited indices.
                    order[n++] = r;
                    prevRow = r;
                }
            }
            metadataBuilder.addFixedTerm(scratchKey, fixedLen, n, i == count);
            writer.addSortedValue(scratchKey, order, n);
        }
    }

    private static boolean prefixSumOrSkip(int[] counts, int total)
    {
        for (int b = 0; b < 256; b++)
        {
            if (counts[b] == total)
                return true;
        }
        int sum = 0;
        for (int b = 0; b < 256; b++)
        {
            int c = counts[b];
            counts[b] = sum;
            sum += c;
        }
        return false;
    }

    private int[] radixSortFixedBytes()
    {
        int[] src = new int[count];
        for (int i = 0; i < count; i++)
            src[i] = i;
        if (count <= 1)
            return src;

        int[] dst = new int[count];
        int[] counts = new int[256];
        for (int byteIdx = fixedLen - 1; byteIdx >= 0; byteIdx--)
        {
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[keysFixed[src[i] * fixedLen + byteIdx] & 0xFF]++;
            if (prefixSumOrSkip(counts, count))
                continue;
            for (int i = 0; i < count; i++)
            {
                int idx = src[i];
                dst[counts[keysFixed[idx * fixedLen + byteIdx] & 0xFF]++] = idx;
            }
            int[] swap = src;
            src = dst;
            dst = swap;
        }
        return src;
    }

    private void radixSortInt4()
    {
        if (count <= 1)
            return;
        int[] srcK = keys32;
        int[] srcR = rowIds;
        int[] dstK = new int[count];
        int[] dstR = new int[count];
        int[] counts = new int[256];

        for (int pass = 0; pass < 4; pass++)
        {
            int shift = pass << 3;
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[(srcK[i] >>> shift) & 0xFF]++;
            if (prefixSumOrSkip(counts, count))
                continue;
            for (int i = 0; i < count; i++)
            {
                int k = srcK[i];
                int pos = counts[(k >>> shift) & 0xFF]++;
                dstK[pos] = k;
                dstR[pos] = srcR[i];
            }
            int[] tmpK = srcK;
            srcK = dstK;
            dstK = tmpK;
            int[] tmpR = srcR;
            srcR = dstR;
            dstR = tmpR;
        }
        if (srcK != keys32)
        {
            System.arraycopy(srcK, 0, keys32, 0, count);
            System.arraycopy(srcR, 0, rowIds, 0, count);
        }
    }

    private void radixSortInt8()
    {
        if (count <= 1)
            return;
        long[] srcK = keys64;
        int[] srcR = rowIds;
        long[] dstK = new long[count];
        int[] dstR = new int[count];
        int[] counts = new int[256];

        for (int pass = 0; pass < 8; pass++)
        {
            int shift = pass << 3;
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[(int) ((srcK[i] >>> shift) & 0xFFL)]++;
            if (prefixSumOrSkip(counts, count))
                continue;
            for (int i = 0; i < count; i++)
            {
                long k = srcK[i];
                int pos = counts[(int) ((k >>> shift) & 0xFFL)]++;
                dstK[pos] = k;
                dstR[pos] = srcR[i];
            }
            long[] tmpK = srcK;
            srcK = dstK;
            dstK = tmpK;
            int[] tmpR = srcR;
            srcR = dstR;
            dstR = tmpR;
        }
        if (srcK != keys64)
        {
            System.arraycopy(srcK, 0, keys64, 0, count);
            System.arraycopy(srcR, 0, rowIds, 0, count);
        }
    }
}
