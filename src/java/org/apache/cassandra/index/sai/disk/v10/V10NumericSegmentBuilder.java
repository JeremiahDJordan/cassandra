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
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadataBuilder;
import org.apache.cassandra.index.sai.disk.v10.dict.V10NumericLeafBlock;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentFooter;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Compact primitive numeric segment builder for SAI format JA compaction and rebuilds.
 * Buffers {@code (comparableKey, segmentRowId)} pairs in flat primitive arrays, sorts by key
 * (8-bit LSD radix sort for 4B/8B keys, indexed sort for other fixed widths), deduplicates
 * equal {@code (key, rowId)} pairs, updates {@link SegmentMetadataBuilder} histograms, and
 * streams straight into {@link V10NumericIndexWriter}.
 */
@NotThreadSafe
public final class V10NumericSegmentBuilder extends SegmentBuilder
{
    private static final int INITIAL_CAPACITY = 1024;
    private static final int MAX_BUFFER_POINTS = Integer.MAX_VALUE / 4;

    private final int fixedLen;
    private final int maxBufferPoints;
    private final int numericKind;
    private final IndexWriterConfig writerConfig;
    private final ByteComparable.Version encodingVersion;
    private final byte[] scratchKey;

    private int[] keys32;
    private long[] keys64;
    private byte[] keysFixed;
    private int[] rowIds;
    private int count = 0;

    public V10NumericSegmentBuilder(IndexComponents.ForWrite components,
                                    long rowIdOffset,
                                    NamedMemoryLimiter limiter,
                                    IndexWriterConfig writerConfig)
    {
        super(components, rowIdOffset, limiter);
        this.fixedLen = TypeUtil.fixedSizeOf(components.context().getValidator());
        this.maxBufferPoints = Math.min(MAX_BUFFER_POINTS, (Integer.MAX_VALUE - 8) / fixedLen);
        this.numericKind = V10SegmentFooter.numericKindFor(fixedLen);
        this.writerConfig = writerConfig;
        this.encodingVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.scratchKey = new byte[fixedLen];

        this.rowIds = new int[INITIAL_CAPACITY];
        if (numericKind == V10SegmentFooter.NUMERIC_KIND_INT4)
            this.keys32 = new int[INITIAL_CAPACITY];
        else if (numericKind == V10SegmentFooter.NUMERIC_KIND_INT8)
            this.keys64 = new long[INITIAL_CAPACITY];
        else
            this.keysFixed = new byte[INITIAL_CAPACITY * fixedLen];

        initMemoryTracking(currentArrayBytes());
    }

    private long currentArrayBytes()
    {
        // Include peak radix-sort scratch and groupRows headroom so NamedMemoryLimiter bounds flush memory too.
        if (keys32 != null)
            return 2L * ((long) rowIds.length * Integer.BYTES + (long) keys32.length * Integer.BYTES);
        if (keys64 != null)
            return 2L * ((long) rowIds.length * Integer.BYTES + (long) keys64.length * Long.BYTES);
        return (long) keysFixed.length + 4L * (long) rowIds.length * Integer.BYTES;
    }

    @Override
    public boolean isEmpty()
    {
        return count == 0;
    }

    @Override
    public boolean requiresFlush()
    {
        return count >= maxBufferPoints;
    }

    @Override
    protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
    {
        assert terms.size() == 1;
        long before = currentArrayBytes();
        if (count == rowIds.length)
            grow();

        TypeUtil.toComparableBytes(terms.get(0), components.context().getValidator(), scratchKey);
        if (keys32 != null)
            keys32[count] = V10NumericLeafBlock.bytesToOrderedInt(scratchKey, 0);
        else if (keys64 != null)
            keys64[count] = V10NumericLeafBlock.bytesToOrderedLong(scratchKey, 0);
        else
            System.arraycopy(scratchKey, 0, keysFixed, count * fixedLen, fixedLen);
        rowIds[count] = segmentRowId;
        count++;

        return currentArrayBytes() - before;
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
        CompressionParams compression = writerConfig.compressionFor(ctx.getKeyspace(), false);

        try (V10NumericIndexWriter writer = new V10NumericIndexWriter(components, fixedLen, writerConfig, compression, count))
        {
            if (keys32 != null)
                sortAndWriteInt4(writer, metadataBuilder);
            else if (keys64 != null)
                sortAndWriteInt8(writer, metadataBuilder);
            else
                sortAndWriteFixedBytes(writer, metadataBuilder);

            SegmentMetadata.ComponentMetadataMap metadataMap = writer.complete();
            metadataBuilder.setComponentsMetadata(metadataMap);
        }
    }

    private void sortAndWriteInt4(V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        radixSortInt4();

        byte[] keyBytes = new byte[4];
        int[] groupRows = new int[256];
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
                    if (n == groupRows.length)
                        groupRows = Arrays.copyOf(groupRows, groupRows.length * 2);
                    groupRows[n++] = r;
                    prevRow = r;
                }
            }
            V10NumericLeafBlock.orderedIntToBytes(k, keyBytes, 0);
            metadataBuilder.add(ByteComparable.preencoded(encodingVersion, Arrays.copyOf(keyBytes, 4)), n);
            writer.addSortedValue(keyBytes, groupRows, n);
        }
    }

    private void sortAndWriteInt8(V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        radixSortInt8();

        byte[] keyBytes = new byte[8];
        int[] groupRows = new int[256];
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
                    if (n == groupRows.length)
                        groupRows = Arrays.copyOf(groupRows, groupRows.length * 2);
                    groupRows[n++] = r;
                    prevRow = r;
                }
            }
            V10NumericLeafBlock.orderedLongToBytes(k, keyBytes, 0);
            metadataBuilder.add(ByteComparable.preencoded(encodingVersion, Arrays.copyOf(keyBytes, 8)), n);
            writer.addSortedValue(keyBytes, groupRows, n);
        }
    }

    private void sortAndWriteFixedBytes(V10NumericIndexWriter writer, SegmentMetadataBuilder metadataBuilder) throws IOException
    {
        // Stable LSD radix sort over index permutation keeps equal keys in ascending rowId order
        // because rows are added in non-decreasing segmentRowId order.
        int[] order = new int[count];
        for (int i = 0; i < count; i++)
            order[i] = i;

        int[] tmp = new int[count];
        int[] counts = new int[256];
        int[] src = order;
        int[] dst = tmp;

        for (int byteIdx = fixedLen - 1; byteIdx >= 0; byteIdx--)
        {
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[keysFixed[src[i] * fixedLen + byteIdx] & 0xFF]++;

            boolean single = false;
            for (int b = 0; b < 256; b++)
            {
                if (counts[b] == count)
                {
                    single = true;
                    break;
                }
            }
            if (single)
                continue;

            int sum = 0;
            for (int b = 0; b < 256; b++)
            {
                int c = counts[b];
                counts[b] = sum;
                sum += c;
            }
            for (int i = 0; i < count; i++)
            {
                int idx = src[i];
                int bucket = keysFixed[idx * fixedLen + byteIdx] & 0xFF;
                dst[counts[bucket]++] = idx;
            }
            int[] swap = src;
            src = dst;
            dst = swap;
        }

        byte[] keyBytes = new byte[fixedLen];
        int[] groupRows = new int[256];
        int i = 0;
        while (i < count)
        {
            int firstIdx = src[i];
            int firstOff = firstIdx * fixedLen;
            System.arraycopy(keysFixed, firstOff, keyBytes, 0, fixedLen);
            int n = 0;
            int prevRow = -1;
            while (i < count && equalFixed(keysFixed, src[i] * fixedLen, keyBytes, fixedLen))
            {
                int r = rowIds[src[i++]];
                if (r != prevRow)
                {
                    if (n == groupRows.length)
                        groupRows = Arrays.copyOf(groupRows, groupRows.length * 2);
                    groupRows[n++] = r;
                    prevRow = r;
                }
            }
            metadataBuilder.add(ByteComparable.preencoded(encodingVersion, Arrays.copyOf(keyBytes, fixedLen)), n);
            writer.addSortedValue(keyBytes, groupRows, n);
        }
    }

    /**
     * Stable 4-pass 8-bit LSD radix sort on signed {@code keys32[0..count)} preserving ascending {@code rowIds}.
     */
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
            int xor = pass == 3 ? 0x80 : 0;
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[((srcK[i] >>> shift) & 0xFF) ^ xor]++;

            boolean single = false;
            for (int b = 0; b < 256; b++)
            {
                if (counts[b] == count)
                {
                    single = true;
                    break;
                }
            }
            if (single)
                continue;

            int sum = 0;
            for (int b = 0; b < 256; b++)
            {
                int c = counts[b];
                counts[b] = sum;
                sum += c;
            }
            for (int i = 0; i < count; i++)
            {
                int k = srcK[i];
                int bucket = ((k >>> shift) & 0xFF) ^ xor;
                int pos = counts[bucket]++;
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

    /**
     * Stable 8-pass 8-bit LSD radix sort on signed {@code keys64[0..count)} preserving ascending {@code rowIds}.
     */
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
            int xor = pass == 7 ? 0x80 : 0;
            Arrays.fill(counts, 0);
            for (int i = 0; i < count; i++)
                counts[(int) (((srcK[i] >>> shift) & 0xFFL) ^ xor)]++;

            boolean single = false;
            for (int b = 0; b < 256; b++)
            {
                if (counts[b] == count)
                {
                    single = true;
                    break;
                }
            }
            if (single)
                continue;

            int sum = 0;
            for (int b = 0; b < 256; b++)
            {
                int c = counts[b];
                counts[b] = sum;
                sum += c;
            }
            for (int i = 0; i < count; i++)
            {
                long k = srcK[i];
                int bucket = (int) (((k >>> shift) & 0xFFL) ^ xor);
                int pos = counts[bucket]++;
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

    private static boolean equalFixed(byte[] a, int aOff, byte[] b, int len)
    {
        for (int i = 0; i < len; i++)
        {
            if (a[aOff + i] != b[i])
                return false;
        }
        return true;
    }
}
