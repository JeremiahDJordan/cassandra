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

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.simd.ScalarV10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10BlockKernels;
import org.apache.cassandra.index.sai.disk.v10.simd.V10KernelProvider;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.service.StorageService;
import org.apache.lucene.index.CorruptIndexException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;

public class V10PostingsTest extends SaiRandomizedTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void testBp128AllBitWidthsDirectAndHeap()
    {
        V10BlockKernels kernels = V10KernelProvider.scalar();
        Random rng = new Random(42L);
        int[] input = new int[128];
        int[] outHeap = new int[128];
        int[] outDirect = new int[128];
        byte[] packed = new byte[128 * 4 + 16];
        ByteBuffer direct = ByteBuffer.allocateDirect(packed.length).order(ByteOrder.LITTLE_ENDIAN);

        for (int bw = 0; bw <= 32; bw++)
        {
            long mask = bw == 32 ? 0xFFFFFFFFL : ((1L << bw) - 1L);
            for (int i = 0; i < 128; i++)
                input[i] = (int) (rng.nextLong() & mask);
            if (bw > 0)
            {
                input[0] = 0;
                input[127] = (int) mask;
            }

            int off = bw % 7;
            ScalarV10BlockKernels.packBp128(input, bw, packed, off);
            direct.clear();
            direct.put(packed);

            int baseVal = 7;
            kernels.unpackBp128(packed, off, bw, baseVal, outHeap);
            kernels.unpackBp128Direct(direct, off, bw, baseVal, outDirect);

            for (int i = 0; i < 128; i++)
            {
                assertEquals("heap mismatch bw=" + bw + " i=" + i, input[i] + baseVal, outHeap[i]);
                assertEquals("direct mismatch bw=" + bw + " i=" + i, input[i] + baseVal, outDirect[i]);
            }
        }

        // bitWidth == 0 must accept null src without NPE.
        kernels.unpackBp128(null, 0, 0, 11, outHeap);
        for (int i = 0; i < 128; i++)
            assertEquals(11, outHeap[i]);
        kernels.unpackBp128Delta(null, 0, 0, 100, 3, outHeap);
        for (int i = 0; i < 128; i++)
            assertEquals(100 + i * 3, outHeap[i]);
    }

    @Test
    public void testCorruptPostingBlockFieldsThrowCorruptIndexException() throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("v10_corrupt_postings", UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        int[] consecutive = new int[128];
        for (int i = 0; i < consecutive.length; i++)
            consecutive[i] = 10 + i;

        long offConsec;
        try (V10PostingsWriter writer = new V10PostingsWriter(writeComponents, false))
        {
            offConsec = writer.write(consecutive, null, consecutive.length);
            writer.complete();
        }
        writeComponents.markComplete();

        File postingsFile = writeComponents.get(IndexComponentType.POSTING_LISTS).file().toJavaIOFile();
        // Header for 128-row single-block list: vInt(128)=2B, vInt(1)=1B, flags=1B, blockType=1B, firstRowId=4B, baseDelta=1B, bitWidth=1B -> offset + 10
        try (RandomAccessFile raf = new RandomAccessFile(postingsFile, "rw"))
        {
            raf.seek(offConsec + 10);
            raf.writeByte(33);
        }

        try (FileHandle handle = writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle();
             V10PostingList ignored = V10PostingList.openExternal(handle, offConsec, false, null))
        {
            fail("Expected CorruptIndexException for invalid BP128 bitWidth 33");
        }
        catch (CorruptIndexException expected)
        {
            // expected
        }

        // Corrupt inline list count (> MAX_INLINE_BYTES) throws CorruptIndexException before allocation.
        byte[] badInline = new byte[]{ (byte) 0x80, (byte) 0x80, (byte) 0x04 };
        try (V10PostingList ignored = V10PostingList.decodeInlineList(badInline, 0, badInline.length, false, false))
        {
            fail("Expected CorruptIndexException for excessive inline count");
        }
        catch (CorruptIndexException expected)
        {
            // expected
        }
    }

    @Test
    public void testInlineAndExternalHybridPostingsRoundtripAndAdvance() throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("v10_postings", UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        int[] consecutive = new int[512];
        int[] consecutiveFreqs = new int[512];
        for (int i = 0; i < consecutive.length; i++)
        {
            consecutive[i] = 100 + i;
            consecutiveFreqs[i] = 1;
        }

        // Mixed sparse + dense aligned 1024-bit window + tail + diverse BM25 frequencies (including >255 overflow)
        int[] hybrid = buildHybridRows();
        int[] hybridFreqs = new int[hybrid.length];
        for (int i = 0; i < hybrid.length; i++)
        {
            if (i < 128)
                hybridFreqs[i] = 1 + (i % 5); // BP128 freq mode (bw=3)
            else if (i % 97 == 0)
                hybridFreqs[i] = 300 + i; // overflow > 255
            else
                hybridFreqs[i] = 1 + (i % 200); // raw byte
        }

        int[] tailOnly = new int[]{ 5, 42, 1000, 1_000_000 };
        int[] tailFreqs = new int[]{ 3, 3, 3, 3 }; // constant non-1 freq

        long offConsec;
        long offHybrid;
        long offTail;
        try (V10PostingsWriter writer = new V10PostingsWriter(writeComponents, true))
        {
            offConsec = writer.write(consecutive, consecutiveFreqs, consecutive.length);
            offHybrid = writer.write(hybrid, hybridFreqs, hybrid.length);
            offTail = writer.write(tailOnly, tailFreqs, tailOnly.length);
            writer.complete();
        }
        writeComponents.markComplete();

        try (FileHandle handle = writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle())
        {
            verifyList(handle, offConsec, consecutive, consecutiveFreqs, true);
            verifyList(handle, offConsec, consecutive, null, false);
            verifyList(handle, offHybrid, hybrid, hybridFreqs, true);
            verifyList(handle, offHybrid, hybrid, null, false);
            verifyList(handle, offTail, tailOnly, tailFreqs, true);
        }

        // Verify inline encoding roundtrips and binary-search advance()
        try (DataOutputBuffer buf = new DataOutputBuffer())
        {
            V10PostingsWriter.encodeInlineList(buf, tailOnly, tailFreqs, tailOnly.length, true);
            byte[] encoded = buf.toByteArray();
            try (V10PostingList list = V10PostingList.decodeInlineList(encoded, 0, encoded.length, true, true))
            {
                assertEquals(tailOnly.length, list.size());
                for (int i = 0; i < tailOnly.length; i++)
                {
                    assertEquals(tailOnly[i], list.nextPosting());
                    assertEquals(tailFreqs[i], list.frequency());
                }
                assertEquals(PostingList.END_OF_STREAM, list.nextPosting());
            }
            try (V10PostingList list = V10PostingList.decodeInlineList(encoded, 0, encoded.length, true, true))
            {
                assertEquals(42, list.advance(40));
                assertEquals(3, list.frequency());
                assertEquals(1_000_000, list.advance(1_000_000));
                assertEquals(PostingList.END_OF_STREAM, list.advance(1_000_001));
            }
        }

        // Verify inline bitset PostingList roundtrip and advance()
        long[] bits = new long[4];
        int baseRow = 1000;
        int[] bitRows = new int[]{ 1003, 1064, 1127, 1190, 1255 };
        for (int r : bitRows)
        {
            int rel = r - baseRow;
            bits[rel >>> 6] |= 1L << rel;
        }
        try (V10PostingList bitList = V10PostingList.ofBitset(bits, bits.length, baseRow, bitRows.length))
        {
            assertEquals(bitRows.length, bitList.size());
            for (int r : bitRows)
                assertEquals(r, bitList.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, bitList.nextPosting());
        }
        try (V10PostingList bitList = V10PostingList.ofBitset(bits, bits.length, baseRow, bitRows.length))
        {
            assertEquals(1003, bitList.advance(500));
            assertEquals(1127, bitList.advance(1100));
            assertEquals(1255, bitList.advance(1255));
            assertEquals(PostingList.END_OF_STREAM, bitList.advance(1256));
        }

        assertFalse(V10KernelProvider.tryLoadNative(false, "").isNative());
    }

    private static int[] buildHybridRows()
    {
        int[] temp = new int[2000];
        int n = 0;
        // 150 sparse rows across 0..50000
        for (int i = 0; i < 150; i++)
            temp[n++] = i * 331;
        // Dense non-consecutive window in [65536, 66560): 400 rows (every 2nd, with a gap)
        for (int i = 0; i < 800; i += 2)
            temp[n++] = 65536 + i;
        // Another sparse window + tail
        for (int i = 0; i < 173; i++)
            temp[n++] = 200_000 + i * 19;
        return Arrays.copyOf(temp, n);
    }

    private static void verifyList(FileHandle handle, long offset, int[] expectedRows, int[] expectedFreqs, boolean readFreqs) throws IOException
    {
        // Full sequential scan
        try (V10PostingList list = V10PostingList.openExternal(handle, offset, readFreqs, null))
        {
            assertEquals(expectedRows.length, list.size());
            for (int i = 0; i < expectedRows.length; i++)
            {
                assertEquals("seq row mismatch at " + i, expectedRows[i], list.nextPosting());
                if (readFreqs && expectedFreqs != null)
                    assertEquals("seq freq mismatch at " + i, expectedFreqs[i], list.frequency());
                else
                    assertEquals(1, list.frequency());
            }
            assertEquals(PostingList.END_OF_STREAM, list.nextPosting());
        }

        // Random advance() steps
        Random rng = new Random(1337L + offset);
        try (V10PostingList list = V10PostingList.openExternal(handle, offset, readFreqs, null))
        {
            int idx = 0;
            while (idx < expectedRows.length)
            {
                int jump = rng.nextInt(Math.min(75, expectedRows.length - idx));
                int targetIdx = idx + jump;
                int target = expectedRows[targetIdx] - rng.nextInt(2);
                int got = list.advance(target);
                while (idx < expectedRows.length && expectedRows[idx] < target)
                    idx++;
                assertEquals("advance mismatch for target=" + target, expectedRows[idx], got);
                if (readFreqs && expectedFreqs != null)
                    assertEquals("advance freq mismatch at idx=" + idx, expectedFreqs[idx], list.frequency());
                idx++;
            }
            assertEquals(PostingList.END_OF_STREAM, list.advance(expectedRows[expectedRows.length - 1] + 1));
        }
    }
}
