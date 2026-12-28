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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.Random;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Direct round-trip tests for {@link Bp128} across all bit widths, narrow and wide exceptions, page-crossing reads,
 * and multi-level coarse skip directories beyond 512 blocks.
 */
public class Bp128Test
{
    private static ChunkCache cache;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
        cache = new ChunkCache(BufferPools.forChunkCache(), 32, ChunkCacheMetrics::create);
    }

    @AfterClass
    public static void tearDownClass()
    {
        cache.close();
    }

    @Test
    public void testAllWidthsAndExceptionsRoundTrip() throws IOException
    {
        Random random = new Random(42);
        int[] hist = new int[32];
        int[] low = new int[Bp128.BLOCK_SIZE];
        int[] wordScratch = new int[Bp128.BLOCK_SIZE];
        byte[] packed = new byte[Bp128.BLOCK_SIZE * Integer.BYTES + 256];
        byte[] unpackScratch = new byte[Bp128.BLOCK_SIZE * Integer.BYTES];

        // Exact bit widths 0..31 without exceptions (both ByteBuffer and cross-page V10PageCursor paths)
        for (int bw = 0; bw <= Bp128.MAX_BIT_WIDTH; bw++)
        {
            int[] deltas = new int[Bp128.BLOCK_SIZE];
            int mask = bw == 0 ? 0 : (bw == 31 ? Integer.MAX_VALUE : (1 << bw) - 1);
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                deltas[i] = bw == 0 ? 0 : (i == 0 ? mask : random.nextInt() & mask);
            int written = Bp128.packPfor(deltas, hist, low, packed, 0);
            assertRoundTripPfor(deltas, packed, written, unpackScratch, wordScratch, "bw=" + bw);
        }

        // Narrow exceptions (high bits <= 255) and wide exceptions (high bits > 255), up to MAX_PFOR_EXCEPTIONS
        for (boolean wide : new boolean[]{ false, true })
        {
            for (int baseBw : new int[]{ 0, 1, 4, 8, 12, 16, 20 })
            {
                for (int excCount : new int[]{ 1, 2, 7, 15, Bp128.MAX_PFOR_EXCEPTIONS })
                {
                    int[] vals = new int[Bp128.BLOCK_SIZE];
                    int baseMask = baseBw == 0 ? 0 : (1 << baseBw) - 1;
                    for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                        vals[i] = baseBw == 0 ? 0 : random.nextInt() & baseMask;
                    for (int e = 0; e < excCount; e++)
                    {
                        int idx = (e * 4) % Bp128.BLOCK_SIZE;
                        int highBits = wide ? (0x101 + e) : (1 + (e & 0x7F));
                        int shifted = (highBits << baseBw) & Integer.MAX_VALUE;
                        if (shifted == 0)
                            shifted = 1 << Math.min(30, baseBw + (wide ? 9 : 1));
                        vals[idx] = shifted | (vals[idx] & baseMask);
                    }
                    int written = Bp128.packPfor(vals, hist, low, packed, 0);
                    assertRoundTripPfor(vals, packed, written, unpackScratch, wordScratch,
                                        "wide=" + wide + ",baseBw=" + baseBw + ",exc=" + excCount);
                }
            }
        }

        // Delta-encoded row IDs (including minDelta=1 and minDelta>1) via ByteBuffer and cross-page V10PageCursor
        for (int minDelta : new int[]{ 1, 7 })
        {
            for (boolean wide : new boolean[]{ false, true })
            {
                int[] deltas = new int[Bp128.BLOCK_SIZE];
                for (int i = 1; i < Bp128.BLOCK_SIZE; i++)
                    deltas[i] = random.nextInt(16);
                deltas[13] = wide ? 100_000 : 500;
                deltas[99] = wide ? 250_000 : 900;
                int written = Bp128.packPfor(deltas, hist, low, packed, 0);
                int firstRow = 1000;
                int[] expected = new int[Bp128.BLOCK_SIZE];
                expected[0] = firstRow;
                for (int i = 1; i < Bp128.BLOCK_SIZE; i++)
                    expected[i] = expected[i - 1] + minDelta + deltas[i];

                // Direct ByteBuffer path
                int hdr = packed[0] & 0xFF;
                int bw = hdr & Bp128.PFOR_BW_MASK;
                boolean hasExc = (hdr & Bp128.PFOR_FLAG_HAS_EXCEPTIONS) != 0;
                boolean wideExc = (hdr & Bp128.PFOR_FLAG_WIDE_EXCEPTIONS) != 0;
                int excCount = hasExc ? (packed[1] & 0xFF) : 0;
                int payloadOff = hasExc ? 2 : 1;
                int[] decodedBuf = new int[Bp128.BLOCK_SIZE];
                ByteBuffer bb = ByteBuffer.wrap(packed, 0, written).order(ByteOrder.BIG_ENDIAN);
                int endOff = Bp128.unpackPforDeltaFromBuffer(bb, payloadOff, bw, excCount, wideExc, firstRow, minDelta, decodedBuf, wordScratch, "buf");
                assertThat(endOff).isEqualTo(written);
                assertThat(decodedBuf).isEqualTo(expected);

                // Cross-page V10PageCursor path spanning a 4 KiB page boundary
                int pad = PageAware.PAGE_SIZE - Math.min(written / 2, 17);
                byte[] fileBytes = new byte[pad + written + 16];
                System.arraycopy(packed, 0, fileBytes, pad, written);
                File tmp = new File(folder.newFile());
                Files.write(tmp.toPath(), fileBytes);
                try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(tmp).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete()))
                {
                    V10PageCursor cursor = new V10PageCursor(input.clone());
                    cursor.seek(pad);
                    int readHdr = cursor.readUnsignedByte();
                    int[] decodedCursor = new int[Bp128.BLOCK_SIZE];
                    Bp128.unpackPforDeltaWithHeader(readHdr, cursor, firstRow, minDelta, decodedCursor, unpackScratch, wordScratch);
                    assertThat(decodedCursor).isEqualTo(expected);
                    assertThat(cursor.position()).isEqualTo(pad + written);
                }
            }
        }
    }

    private void assertRoundTripPfor(int[] vals, byte[] packed, int written, byte[] unpackScratch, int[] wordScratch, String label) throws IOException
    {
        int pad = PageAware.PAGE_SIZE - Math.min(written / 2, 13);
        byte[] fileBytes = new byte[pad + written + 8];
        System.arraycopy(packed, 0, fileBytes, pad, written);
        File tmp = new File(folder.newFile());
        Files.write(tmp.toPath(), fileBytes);
        try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(tmp).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete()))
        {
            V10PageCursor cursor = new V10PageCursor(input.clone());
            cursor.seek(pad);
            int[] out = new int[Bp128.BLOCK_SIZE];
            Bp128.unpackPfor(cursor, 0, out, unpackScratch, wordScratch);
            assertThat(out).as(label).isEqualTo(vals);
            assertThat(cursor.position()).as(label).isEqualTo(pad + written);
        }
    }

    /**
     * Posting list exceeding 512 blocks (66,560 rows) produces 5 skip/impact levels (level 0 blocks + 4 coarse levels)
     * and satisfies Pareto bounds, last-node {@link RowIterator#END}, and cursor accuracy on mapped and cached reads.
     */
    @Test
    public void testFourLevelCoarseSkipDirectory() throws IOException
    {
        int totalBlocks = 520;
        int count = totalBlocks * Bp128.BLOCK_SIZE;
        int[] expectedRows = new int[count];
        int[] expectedFreqs = new int[count];
        byte[] encodedLengths = new byte[count * 2];
        Random random = new Random(99);
        int curRow = 0;
        for (int i = 0; i < count; i++)
        {
            curRow += (i == 0 ? 0 : 1 + (i % 2));
            expectedRows[i] = curRow;
            expectedFreqs[i] = 1 + (i % 7);
            encodedLengths[curRow] = (byte) (1 + random.nextInt(60));
        }

        java.nio.file.Path dir = folder.newFolder().toPath();
        V10SectionB.Entry entry;
        try (MMapDirectory luceneDir = new MMapDirectory(dir);
             IndexOutput out = luceneDir.createOutput(TextFiles.ROWS, IOContext.DEFAULT);
             V10PostingsWriter writer = new V10PostingsWriter(out))
        {
            writer.setEncodedLengths(encodedLengths);
            writer.startList();
            for (int i = 0; i < count; i++)
                writer.addRow(expectedRows[i], expectedFreqs[i]);
            writer.finishList();
            entry = V10SectionB.Entry.external(writer.lastRowCount(), writer.lastBlocksStart(), writer.lastFooterOffset(), writer.lastListEnd());
        }

        File rowsFile = new File(dir.resolve(TextFiles.ROWS));
        int[] impactFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        byte[] impactLengths = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        for (boolean mapped : new boolean[]{ true, false })
        {
            cache.invalidateFile(rowsFile);
            try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(rowsFile).mmapped(mapped).withChunkCache(mapped ? null : cache).bufferSize(PageAware.PAGE_SIZE).complete());
                 TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                V10PostingList list = V10PostingList.open(entry, input, true);
                int upTo0 = list.advanceShallow(0);
                assertThat(list.impactLevelCount()).as("mapped=" + mapped).isEqualTo(5);
                assertThat(upTo0).isEqualTo(expectedRows[Bp128.BLOCK_SIZE - 1]);

                // Sample blocks across all 5 levels (blocks + 4 coarse levels), including the final block
                int[] sampleBlocks = { 0, 7, 8, 63, 64, 511, 512, totalBlocks - 1 };
                for (int blk : sampleBlocks)
                {
                    int target = expectedRows[blk * Bp128.BLOCK_SIZE];
                    int blkEnd = list.advanceShallow(target);
                    assertThat(list.impactLevelCount()).isEqualTo(5);
                    assertThat(blkEnd).isEqualTo(expectedRows[(blk + 1) * Bp128.BLOCK_SIZE - 1]);
                    int prevUpTo = -1;
                    for (int level = 0; level < 5; level++)
                    {
                        int upTo = list.impactDocIdUpTo(level);
                        assertThat(upTo).isGreaterThanOrEqualTo(prevUpTo);
                        prevUpTo = upTo;
                        if (blk == totalBlocks - 1 && level > 0)
                            assertThat(upTo).isEqualTo(RowIterator.END);
                        int pairCount = list.loadImpacts(level, impactFreqs, impactLengths);
                        assertThat(pairCount).isPositive();
                        // Verify all entries in this block are bounded by every level's Pareto pairs
                        int startIdx = blk * Bp128.BLOCK_SIZE;
                        int endIdx = startIdx + Bp128.BLOCK_SIZE;
                        for (int idx = startIdx; idx < endIdx; idx++)
                        {
                            int freq = expectedFreqs[idx];
                            int len = encodedLengths[expectedRows[idx]] & 0xFF;
                            boolean bounded = false;
                            for (int p = 0; p < pairCount; p++)
                            {
                                if (impactFreqs[p] >= freq && (impactLengths[p] & 0xFF) <= len)
                                {
                                    bounded = true;
                                    break;
                                }
                            }
                            assertThat(bounded).as("mapped=%s blk=%d level=%d idx=%d", mapped, blk, level, idx).isTrue();
                        }
                    }
                }

                // Past the last row returns 0 impacts
                assertThat(list.advanceShallow(expectedRows[count - 1] + 1)).isEqualTo(RowIterator.END);
                assertThat(list.impactLevelCount()).isEqualTo(1);
                assertThat(list.loadImpacts(0, impactFreqs, impactLengths)).isZero();

                // Verify cursor advance + frequency across the full 520-block list
                V10PostingList cursor = V10PostingList.open(entry, input, true);
                int idx = 0;
                while (idx < count)
                {
                    int r = cursor.advance(expectedRows[idx]);
                    assertThat(r).isEqualTo(expectedRows[idx]);
                    assertThat(cursor.frequency()).isEqualTo(expectedFreqs[idx]);
                    idx += 1 + random.nextInt(400);
                }
                assertThat(cursor.advance(expectedRows[count - 1] + 1)).isEqualTo(RowIterator.END);
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }
}
