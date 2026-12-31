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
import java.util.Arrays;
import java.util.Random;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.FixedBitSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
             V10PostingsWriter writer = V10PostingsWriter.forOutputs(out, null, true))
        {
            writer.setEncodedDocLengths(encodedLengths);
            writer.startList();
            for (int i = 0; i < count; i++)
                writer.addRow(expectedRows[i], expectedFreqs[i]);
            writer.finishList();
            entry = V10SectionB.Entry.external(writer.lastRowCount(), writer.lastBlocksStart(), writer.lastFooterOffset(), writer.lastDirLen(), true, false);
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

                // Verify block-level accessors and frequency bounds checks
                V10PostingList withFreqs = V10PostingList.open(entry, input, true);
                assertThat(withFreqs.advance(expectedRows[Bp128.BLOCK_SIZE])).isEqualTo(expectedRows[Bp128.BLOCK_SIZE]);
                assertThat(withFreqs.currentBlockRowLimit()).isEqualTo(Bp128.BLOCK_SIZE);
                int[] blockRows = withFreqs.currentBlockRows();
                int targetInBlock = expectedRows[Bp128.BLOCK_SIZE + 50];
                int posInBlock = withFreqs.advanceInCurrentBlock(targetInBlock);
                assertThat(posInBlock).isEqualTo(50);
                assertThat(withFreqs.advanceInCurrentBlock(0, targetInBlock)).isEqualTo(50);
                assertThat(blockRows[posInBlock]).isEqualTo(targetInBlock);
                assertThat(withFreqs.currentBlockFreqAtChecked(posInBlock)).isEqualTo(expectedFreqs[Bp128.BLOCK_SIZE + 50]);
                assertThat(withFreqs.advanceInCurrentBlock(targetInBlock + 1_000_000)).isEqualTo(Bp128.BLOCK_SIZE);
                assertThatThrownBy(() -> withFreqs.currentBlockFreqAtChecked(-1)).isInstanceOf(CorruptIndexException.class);
                assertThatThrownBy(() -> withFreqs.currentBlockFreqAtChecked(Bp128.BLOCK_SIZE)).isInstanceOf(CorruptIndexException.class);

                // Lists opened without frequencies return 1 from both frequency() and currentBlockFreqAt()
                V10PostingList noFreqs = V10PostingList.open(entry, input, false);
                assertThat(noFreqs.advance(expectedRows[Bp128.BLOCK_SIZE])).isEqualTo(expectedRows[Bp128.BLOCK_SIZE]);
                assertThat(noFreqs.frequency()).isEqualTo(1);
                assertThat(noFreqs.currentBlockFreqAtChecked(50)).isEqualTo(1);
                assertThat(noFreqs.currentBlockFreqAtChecked(-1)).isEqualTo(1);

                // Unpositioned frequency-bearing list throws CorruptIndexException from frequencyChecked()
                V10PostingList unpositioned = V10PostingList.open(entry, input, true);
                assertThatThrownBy(unpositioned::frequencyChecked).isInstanceOf(CorruptIndexException.class);
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * To skip an entry refuses the same frequencies as to read it.
     */
    @Test
    public void testSkippedImpactWithTooLargeFrequency() throws IOException
    {
        // one pair, whose frequency is a vint of 5 bytes
        byte[] largest = { (byte) 0x81, (byte) 0xF0, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFE, 9 };
        byte[] tooLarge = { (byte) 0x81, (byte) 0xF0, (byte) 0x80, 0, 0, 0, 9 };
        assertThat(V10Bm25Impacts.skipInBuffer(ByteBuffer.wrap(largest), 0, largest.length, "buf")).isEqualTo(largest.length);
        assertThatThrownBy(() -> V10Bm25Impacts.skipInBuffer(ByteBuffer.wrap(tooLarge), 0, tooLarge.length, "buf")).isInstanceOf(CorruptIndexException.class);

        for (byte[] entry : new byte[][]{ largest, tooLarge })
        {
            File tmp = new File(folder.newFile());
            Files.write(tmp.toPath(), entry);
            try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(tmp).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete()))
            {
                V10PageCursor cursor = new V10PageCursor(input.clone());
                if (entry == tooLarge)
                {
                    assertThatThrownBy(() -> V10Bm25Impacts.skip(cursor, entry.length)).isInstanceOf(CorruptIndexException.class);
                    continue;
                }
                V10Bm25Impacts.skip(cursor, entry.length);
                assertThat(cursor.position()).isEqualTo(entry.length);
            }
        }
    }

    /**
     * The length of a skip directory takes up to 31 bits, in blocks with one width for all slots and with one for each kind of them.
     */
    @Test
    public void testSectionBExternalDirLenEncoding() throws IOException
    {
        int largeDirLen = Integer.MAX_VALUE;
        for (boolean splitSlots : new boolean[]{ false, true })
        {
            V10SectionB.Builder builder = new V10SectionB.Builder(true);
            // slots of 3 bytes for the rows, which the external lists don't need
            int singletons = splitSlots ? 16 : 0;
            for (int i = 0; i < singletons; i++)
                builder.addSingleton(100_000 + i * 5, 1);
            builder.addExternalList(16L, 200L, 64, false, 0);
            builder.addExternalList(256L, 4096L, 300, false, 512);
            builder.addExternalList(8192L, 16384L, 500_000, false, largeDirLen);

            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                int flags = builder.writeTo(out);
                assertThat((flags & V10BlockCodec.FLAG_SPLIT_SLOTS) != 0).isEqualTo(splitSlots);
                byte[] written = out.toByteArray();
                for (int i = 0; i < singletons; i++)
                    assertThat(V10SectionB.readEntry(ByteBuffer.wrap(written), 0, written.length, builder.count(), flags, i, "secB").singletonRow).isEqualTo(100_000 + i * 5);
                assertExternalEntry(written, builder.count(), flags, singletons, 16L, 200L, 200L, 64);
                assertExternalEntry(written, builder.count(), flags, singletons + 1, 256L, 4096L, 4096L + 512L, 300);
                assertExternalEntry(written, builder.count(), flags, singletons + 2, 8192L, 16384L, 16384L + largeDirLen, 500_000);

                // an end of the list after the largest long
                int footerOfFirst = written.length - 3 * V10SectionB.EXT_ENTRY_BYTES + Long.BYTES;
                ByteBuffer corrupt = ByteBuffer.wrap(written);
                corrupt.putLong(footerOfFirst, Long.MAX_VALUE - 4L);
                corrupt.putInt(footerOfFirst + Long.BYTES + Integer.BYTES, 16);
                assertThatThrownBy(() -> V10SectionB.readEntry(corrupt, 0, written.length, builder.count(), flags, singletons, "secB"))
                    .isInstanceOf(CorruptIndexException.class);
            }
        }

        V10SectionB.Builder invalid = new V10SectionB.Builder(true);
        assertThatIllegalArgumentException().isThrownBy(() -> invalid.addExternalList(16L, 200L, 10, false, -1));
    }

    private static void assertExternalEntry(byte[] sectionB, int entryCount, int flags, int entryIdx,
                                            long blocksStart, long footerOffset, long listEnd, int docFreq) throws IOException
    {
        ByteBuffer buf = ByteBuffer.wrap(sectionB);
        V10SectionB.Entry entry = V10SectionB.readEntry(buf, 0, sectionB.length, entryCount, flags, entryIdx, "secB");
        assertThat(entry.blocksStart).isEqualTo(blocksStart);
        assertThat(entry.footerOffset).isEqualTo(footerOffset);
        assertThat(entry.listEnd).isEqualTo(listEnd);
        assertThat(entry.hasSkipTable()).isEqualTo(listEnd > footerOffset);
        assertThat(entry.docFreq).isEqualTo(docFreq);
        assertThat(V10SectionB.readDocFreq(buf, 0, sectionB.length, entryCount, flags, entryIdx, "secB")).isEqualTo(docFreq);
    }

    @Test
    public void testDecodeOneAndDecodeOnePfor() throws IOException
    {
        Random random = new Random(1337);
        int[] hist = new int[32];
        int[] low = new int[Bp128.BLOCK_SIZE];
        int[] wordScratch = new int[Bp128.BLOCK_SIZE];
        byte[] packed = new byte[Bp128.BLOCK_SIZE * Integer.BYTES + 256];
        byte[] unpackScratch = new byte[Bp128.BLOCK_SIZE * Integer.BYTES];

        // All bit widths 0..31 without exceptions, checking first, last, and middle slots
        for (int bw = 0; bw <= Bp128.MAX_BIT_WIDTH; bw++)
        {
            int[] vals = new int[Bp128.BLOCK_SIZE];
            int mask = bw == 0 ? 0 : (bw == 31 ? Integer.MAX_VALUE : (1 << bw) - 1);
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                vals[i] = bw == 0 ? 0 : (i == 0 || i == Bp128.BLOCK_SIZE - 1 ? mask : (random.nextInt() & mask));
            int written = Bp128.packPfor(vals, hist, low, packed, 0);
            ByteBuffer pfor = ByteBuffer.wrap(packed, 0, written).order(ByteOrder.BIG_ENDIAN);
            for (int idx = 0; idx < Bp128.BLOCK_SIZE; idx++)
                assertThat(Bp128.decodeOnePfor(pfor, 0, written, 1, idx, "buf")).as("bw=%d idx=%d", bw, idx).isEqualTo(vals[idx] + 1);
        }

        // Exceptions at exact slots (0, 64, 127) and beside them (1, 63, 65, 126), narrow and wide
        for (boolean wide : new boolean[]{ false, true })
        {
            int[] vals = new int[Bp128.BLOCK_SIZE];
            Arrays.fill(vals, 3);
            int spike = wide ? 100_000 : 120;
            vals[0] = spike;
            vals[64] = spike + 7;
            vals[127] = spike + 13;
            int written = Bp128.packPfor(vals, hist, low, packed, 0);
            ByteBuffer bb = ByteBuffer.wrap(packed, 0, written).order(ByteOrder.BIG_ENDIAN);
            for (int idx : new int[]{ 0, 1, 63, 64, 65, 126, 127 })
                assertThat(Bp128.decodeOnePfor(bb, 0, written, 5, idx, "buf")).isEqualTo(vals[idx] + 5);
        }

        // Randomized comparison against full unpackPfor
        for (int trial = 0; trial < 80; trial++)
        {
            int[] vals = new int[Bp128.BLOCK_SIZE];
            int baseBw = random.nextInt(10);
            int mask = baseBw == 0 ? 0 : (1 << baseBw) - 1;
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                vals[i] = baseBw == 0 ? 0 : (random.nextInt() & mask);
            int exc = random.nextInt(12);
            for (int e = 0; e < exc; e++)
                vals[random.nextInt(Bp128.BLOCK_SIZE)] = random.nextBoolean() ? (1 << (baseBw + 1)) + random.nextInt(200) : random.nextInt(1 << 24);
            int written = Bp128.packPfor(vals, hist, low, packed, 0);
            int baseVal = 1 + random.nextInt(9);
            File tmp = new File(folder.newFile());
            Files.write(tmp.toPath(), Arrays.copyOf(packed, written));
            int[] full = new int[Bp128.BLOCK_SIZE];
            try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(tmp).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete()))
            {
                Bp128.unpackPfor(new V10PageCursor(input.clone()), baseVal, full, unpackScratch, wordScratch);
            }
            ByteBuffer bb = ByteBuffer.wrap(packed, 0, written).order(ByteOrder.BIG_ENDIAN);
            for (int idx = 0; idx < Bp128.BLOCK_SIZE; idx++)
                assertThat(Bp128.decodeOnePfor(bb, 0, written, baseVal, idx, "buf")).as("trial=%d idx=%d", trial, idx).isEqualTo(full[idx]);
        }

        // Damaged PFOR payloads
        ByteBuffer small = ByteBuffer.wrap(new byte[8]).order(ByteOrder.BIG_ENDIAN);
        assertThatThrownBy(() -> Bp128.decodeOnePfor(small, 0, 0, 1, 0, "buf")).isInstanceOf(CorruptIndexException.class);
        assertThatThrownBy(() -> Bp128.decodeOnePfor(small, 0, 8, 1, -1, "buf")).isInstanceOf(CorruptIndexException.class);
        assertThatThrownBy(() -> Bp128.decodeOnePfor(ByteBuffer.wrap(new byte[]{ (byte) (Bp128.PFOR_FLAG_HAS_EXCEPTIONS | 1), 0 }), 0, 2, 1, 0, "buf"))
            .isInstanceOf(CorruptIndexException.class);
        assertThatThrownBy(() -> Bp128.decodeOnePfor(ByteBuffer.wrap(new byte[]{ (byte) (Bp128.PFOR_FLAG_HAS_EXCEPTIONS | 1), 32 }), 0, 2, 1, 0, "buf"))
            .isInstanceOf(CorruptIndexException.class);
        assertThatThrownBy(() -> Bp128.decodeOnePfor(ByteBuffer.wrap(new byte[]{ 4, 0, 0 }), 0, 3, 1, 0, "buf"))
            .isInstanceOf(CorruptIndexException.class);
        // Out-of-range exception index must fail even when decoding another slot
        byte[] badExcIdx = new byte[]{ (byte) Bp128.PFOR_FLAG_HAS_EXCEPTIONS, 2, 0, 5, (byte) 128, 3 };
        assertThatThrownBy(() -> Bp128.decodeOnePfor(ByteBuffer.wrap(badExcIdx), 0, badExcIdx.length, 1, 0, "buf"))
            .isInstanceOf(CorruptIndexException.class);
    }

    @Test
    public void testSingleSlotFrequencyReadsAndFallbacks() throws IOException
    {
        // Four full blocks (MIN1 PFOR, PFOR with minFreq > 1, CONSTANT, MIN1 PFOR) and a VINT tail
        int tail = 37;
        int total = 4 * Bp128.BLOCK_SIZE + tail;
        int[] rows = new int[total];
        int[] freqs = new int[total];
        byte[] lengths = new byte[total * 2];
        for (int i = 0; i < total; i++)
        {
            rows[i] = i * 2;
            lengths[rows[i]] = 10;
        }
        Arrays.fill(freqs, 0, 128, 1);
        for (int i = 0; i < 128; i += 3)
            freqs[i] = 2 + (i % 4);
        freqs[0] = 500;
        freqs[64] = 900;
        freqs[127] = 1500;
        Arrays.fill(freqs, 128, 256, 5);
        freqs[128] = 6;
        freqs[128 + 33] = 50_000;
        freqs[255] = 8;
        Arrays.fill(freqs, 256, 384, 7);
        for (int i = 384; i < 512; i++)
            freqs[i] = 1 + (i % 19);
        for (int i = 512; i < total; i++)
            freqs[i] = 1 + ((i - 512) % 11);

        java.nio.file.Path dir = folder.newFolder().toPath();
        V10SectionB.Entry entry;
        V10SectionB.Entry crossPageEntry;
        try (MMapDirectory luceneDir = new MMapDirectory(dir);
             IndexOutput out = luceneDir.createOutput(TextFiles.ROWS, IOContext.DEFAULT);
             V10PostingsWriter writer = V10PostingsWriter.forOutputs(out, null, true))
        {
            writer.setEncodedDocLengths(lengths);
            writer.startList();
            for (int i = 0; i < total; i++)
                writer.addRow(rows[i], freqs[i]);
            writer.finishList();
            entry = V10SectionB.Entry.external(writer.lastRowCount(), writer.lastBlocksStart(), writer.lastFooterOffset(), writer.lastDirLen(), true, false);

            // Pad so the single-block frequency payload crosses a 4 KiB page boundary
            long cur = out.getFilePointer();
            int pad = PageAware.PAGE_SIZE - (int) (cur & (PageAware.PAGE_SIZE - 1)) - 20;
            if (pad < 0)
                pad += PageAware.PAGE_SIZE;
            out.writeBytes(new byte[pad], pad);
            writer.startList();
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                writer.addRow(rows[i], freqs[i]);
            writer.finishList();
            crossPageEntry = V10SectionB.Entry.external(writer.lastRowCount(), writer.lastBlocksStart(), writer.lastFooterOffset(), writer.lastDirLen(), true, false);
        }

        File rowsFile = new File(dir.resolve(TextFiles.ROWS));
        cache.invalidateFile(rowsFile);
        try (TextInput input = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(rowsFile).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete());
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            // First SINGLE_FREQ_UNPACK_THRESHOLD reads stay single-slot, and the next unpacks the block
            V10PageCursor cursor = new V10PageCursor(input.clone());
            V10PostingList list = V10PostingList.open(entry, cursor, true);
            for (int blk : new int[]{ 0, 1 })
            {
                int base = blk * Bp128.BLOCK_SIZE;
                assertThat(list.advance(rows[base])).isEqualTo(rows[base]);
                long freqPos = cursor.position();
                int[] probes = { 0, 1, 64, 127 };
                assertThat(probes).hasSize(V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD);
                for (int slot : probes)
                {
                    assertThat(list.currentBlockFreqAtChecked(slot)).isEqualTo(freqs[base + slot]);
                    assertThat(cursor.position()).as("blk=%d slot=%d", blk, slot).isEqualTo(freqPos);
                }
                assertThat(list.currentBlockFreqAtChecked(65)).isEqualTo(freqs[base + 65]);
                assertThat(cursor.position()).isGreaterThan(freqPos);
                for (int slot = 0; slot < Bp128.BLOCK_SIZE; slot++)
                    assertThat(list.currentBlockFreqAtChecked(slot)).isEqualTo(freqs[base + slot]);
            }

            // Full scan covers PFOR, constant, and VINT tail blocks via frequency()
            V10PostingList scan = V10PostingList.open(entry, input, true);
            for (int i = 0; i < total; i++)
            {
                assertThat(scan.nextPosting()).isEqualTo(rows[i]);
                assertThat(scan.frequency()).as("row=%d", i).isEqualTo(freqs[i]);
            }
            assertThat(scan.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);

            // Cross-page frequency payload falls back to full decode on the first read
            V10PageCursor crossCursor = new V10PageCursor(input.clone());
            V10PostingList cross = V10PostingList.open(crossPageEntry, crossCursor, true);
            assertThat(cross.nextPosting()).isEqualTo(rows[0]);
            long crossFreqPos = crossCursor.position();
            assertThat(cross.frequency()).isEqualTo(freqs[0]);
            assertThat(crossCursor.position()).isGreaterThan(crossFreqPos);
            assertThat(crossFreqPos / PageAware.PAGE_SIZE).isNotEqualTo((crossCursor.position() - 1) / PageAware.PAGE_SIZE);
            assertThat(cross.currentBlockFreqAtChecked(Bp128.BLOCK_SIZE - 1)).isEqualTo(freqs[Bp128.BLOCK_SIZE - 1]);

            // Damaged frequency blocks fail on single-slot reads just like on full-block decode
            byte[] fileBytes = Files.readAllBytes(rowsFile.toPath());
            V10PageCursor probeCursor = new V10PageCursor(input.clone());
            V10PostingList probe = V10PostingList.open(entry, probeCursor, true);
            assertThat(probe.nextPosting()).isEqualTo(rows[0]);
            int blk0FreqStart = (int) probeCursor.position();
            assertThat(probe.advance(rows[256])).isEqualTo(rows[256]);
            int blk2FreqStart = (int) probeCursor.position();

            byte[] badMode = fileBytes.clone();
            badMode[blk0FreqStart] = 99;
            assertCorruptFreqRejected(badMode, entry, rows[0]);

            byte[] badExc = fileBytes.clone();
            int hdr = badExc[blk0FreqStart + 1] & 0xFF;
            int bw = hdr & Bp128.PFOR_BW_MASK;
            assertThat(hdr & Bp128.PFOR_FLAG_HAS_EXCEPTIONS).isNotZero();
            badExc[blk0FreqStart + 3 + (bw << 4)] = (byte) 128;
            assertCorruptFreqRejected(badExc, entry, rows[0]);

            byte[] badCrossExc = fileBytes.clone();
            int crossStart = (int) crossFreqPos;
            int crossHdr = badCrossExc[crossStart + 1] & 0xFF;
            badCrossExc[crossStart + 3 + ((crossHdr & Bp128.PFOR_BW_MASK) << 4)] = (byte) 128;
            assertCorruptFreqRejected(badCrossExc, crossPageEntry, rows[0]);

            // Shortened frequency payload lengths fail on single-slot, cross-page PFOR, and constant blocks
            byte[] shortPfor = fileBytes.clone();
            assertThat(shortPfor[blk0FreqStart - 1] & 0xFF).isGreaterThan(10).isLessThan(128);
            shortPfor[blk0FreqStart - 1]--;
            assertCorruptFreqRejected(shortPfor, entry, rows[0]);

            byte[] shortCrossPfor = fileBytes.clone();
            int crossLen = shortCrossPfor[crossStart - 1] & 0xFF;
            assertThat(crossLen).isGreaterThan(20).isLessThan(128);
            shortCrossPfor[crossStart - 1] = (byte) (crossLen - 1);
            assertThat((crossStart + crossLen - 2) / PageAware.PAGE_SIZE).isNotEqualTo(crossStart / PageAware.PAGE_SIZE);
            assertCorruptFreqRejected(shortCrossPfor, crossPageEntry, rows[0]);

            byte[] shortConst = fileBytes.clone();
            assertThat(shortConst[blk2FreqStart - 1]).isEqualTo((byte) 2);
            shortConst[blk2FreqStart - 1] = 1;
            assertCorruptFreqRejected(shortConst, entry, rows[256]);
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    @Test
    public void testRowsOfAnEntryAmongMarkedOnes() throws IOException
    {
        FixedBitSet marked = new FixedBitSet(1000);
        marked.set(0);
        marked.set(700);
        marked.set(999);
        assertThat(V10SectionB.Entry.external(200, 0, 100, 0, true, false).mayMatch(marked, "rows")).isTrue();
        assertThat(V10SectionB.Entry.singleton(999, true).mayMatch(marked, "rows")).isTrue();
        assertThat(V10SectionB.Entry.singleton(998, true).mayMatch(marked, "rows")).isFalse();
        assertThat(V10SectionB.Entry.singleton(1000, true).mayMatch(marked, "rows")).isFalse();
        // the frequencies aren't read as rows
        assertThat(inline(new int[]{ 0 }, new int[]{ 5 }).mayMatch(marked, "rows")).isTrue();
        assertThat(inline(new int[]{ 1 }, new int[]{ 698 }).mayMatch(marked, "rows")).isFalse();
        assertThat(inline(new int[]{ 3, 200, 700 }, new int[]{ 1, 2, 1 }).mayMatch(marked, "rows")).isTrue();
        assertThat(inline(new int[]{ 3, 200, 701 }, new int[]{ 1, 1, 1 }).mayMatch(marked, "rows")).isFalse();
        assertThat(inline(new int[]{ 998, 1000, 5000 }, new int[]{ 1, 1, 1 }).mayMatch(marked, "rows")).isFalse();

        assertThatThrownBy(() -> V10SectionB.Entry.singleton(-1, true).mayMatch(marked, "rows")).isInstanceOf(CorruptIndexException.class).hasMessageContaining("rows");
        byte[] cut = Arrays.copyOf(inline(new int[]{ 3, 200, 900 }, new int[]{ 1, 1, 1 }).inlineBytes, 2);
        assertThatThrownBy(() -> V10SectionB.Entry.inline(3, cut, true).mayMatch(marked, "rows")).isInstanceOf(CorruptIndexException.class).hasMessageContaining("rows");
    }

    private static V10SectionB.Entry inline(int[] rows, int[] freqs) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertThat(V10PostingsWriter.tryEncodeInlineList(out, rows, freqs, rows.length, true, 1000)).isTrue();
            return V10SectionB.Entry.inline(rows.length, out.toByteArray(), true);
        }
    }

    private void assertCorruptFreqRejected(byte[] corruptBytes, V10SectionB.Entry entry, int targetRow) throws IOException
    {
        File corruptFile = new File(folder.newFile());
        Files.write(corruptFile.toPath(), corruptBytes);
        try (TextInput in = TextInput.open(TextFiles.ROWS, new FileHandle.Builder(corruptFile).mmapped(false).withChunkCache(cache).bufferSize(PageAware.PAGE_SIZE).complete()))
        {
            V10PostingList list = V10PostingList.open(entry, in, true);
            assertThat(list.advance(targetRow)).isEqualTo(targetRow);
            assertThatThrownBy(list::frequencyChecked).isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> list.currentBlockFreqAtChecked(10)).isInstanceOf(CorruptIndexException.class);
        }
    }
}
