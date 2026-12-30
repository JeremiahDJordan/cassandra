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
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PositionsCodec;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableId;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/**
 * Unit tests for {@link Bp128} (BP128 and PFOR-128), {@link V10PostingsWriter}, {@link V10PostingList},
 * and {@link PageChecksums}.
 */
public class V10PostingsTest
{
    @Rule
    public final TemporaryFolder tempFolder = new TemporaryFolder();

    private static Config.DiskAccessMode savedDiskMode;

    @BeforeClass
    public static void initDD()
    {
        DatabaseDescriptor.daemonInitialization();
        savedDiskMode = DatabaseDescriptor.getDiskAccessMode();
    }

    @After
    public void resetDefaults()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setDiskAccessMode(savedDiskMode);
    }

    @Test
    public void testPforAllBitWidthsAndExceptions() throws IOException
    {
        Random rng = new Random(2026L);
        int[] out = new int[Bp128.BLOCK_SIZE];
        byte[] packed = new byte[Bp128.BLOCK_SIZE * Integer.BYTES + 128];

        // Every bit width, and narrow and wide exceptions (including large gaps and outlier frequencies)
        int[] hist = new int[32];
        int[] low = new int[Bp128.BLOCK_SIZE];
        List<int[]> pforCases = new ArrayList<>();
        for (int bw = 0; bw <= Bp128.MAX_BIT_WIDTH; bw++)
        {
            int max = (int) ((1L << bw) - 1L);
            int[] vals = new int[Bp128.BLOCK_SIZE];
            // mostly values of all bits, so that fewer bits with exceptions aren't smaller
            for (int i = 0; i < vals.length; i++)
                vals[i] = i % 4 == 0 ? rng.nextInt() & max : max;
            pforCases.add(vals);
        }
        pforCases.add(buildSkewed(rng, 2, 3, 200));
        pforCases.add(buildSkewed(rng, 4, 7, 50_000));
        pforCases.add(buildSkewed(rng, 0, 5, 1_000_000));
        pforCases.add(buildSkewed(rng, 9, Bp128.MAX_PFOR_EXCEPTIONS, 1_000_000));
        File f = new File(tempFolder.newFile("pfor_test.db"));
        File crcFile = new File(tempFolder.newFile("pfor_test_crc.db"));
        List<byte[]> packedCases = new ArrayList<>(pforCases.size());
        try (SequentialWriter sw = new SequentialWriter(f, SequentialWriterOption.DEFAULT);
             PageChecksums.Output pw = new PageChecksums.Output(sw, () -> new File(tempFolder.newFile("pfor_spill.tmp"))))
        {
            for (int[] vals : pforCases)
            {
                int len = Bp128.packPfor(vals, hist, low, packed, 0);
                pw.write(packed, 0, len);
                byte[] copy = new byte[len];
                System.arraycopy(packed, 0, copy, 0, len);
                packedCases.add(copy);
            }
            pw.padToPageBoundary();
            pw.finishData();
            try (SequentialWriter crcSw = new SequentialWriter(crcFile, SequentialWriterOption.DEFAULT))
            {
                PageChecksums.Writer cw = new PageChecksums.Writer(crcSw);
                pw.copyChecksumsTo(cw);
                cw.finish();
                crcSw.finish();
            }
        }
        try (FileHandle fh = openChecked(f, crcFile, 0L, false, 4096, null);
             V10RebuffererPageSource source = new V10RebuffererPageSource(fh))
        {
            V10PageCursor cursor = new V10PageCursor(source);
            byte[] scratch = new byte[Bp128.BLOCK_SIZE * Integer.BYTES];
            int[] wordScratch = new int[Bp128.BLOCK_SIZE];
            for (int c = 0; c < pforCases.size(); c++)
            {
                int[] expected = pforCases.get(c);
                Bp128.unpackPfor(cursor, 0, out, scratch, wordScratch);
                assertThat(out).containsExactly(expected);

                byte[] bytes = packedCases.get(c);
                ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
                for (int slot = 0; slot < Bp128.BLOCK_SIZE; slot++)
                    assertThat(Bp128.decodeOnePfor(bb, 0, bytes.length, 0, slot, "pfor")).isEqualTo(expected[slot]);
            }
        }
    }

    @Test
    public void testInlineAndExternalPforPostingsRoundtripAdvanceAndFrequencies() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("post_idx", UTF8Type.instance);
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);

        // Inline tests: singleton + multi with frequencies
        int[] inlineRows = new int[]{ 5, 17, 42, 1000, 1001, 50_000 };
        int[] inlineFreqs = new int[]{ 1, 3, 1, 260, 2, 1 };
        try (DataOutputBuffer buf = new DataOutputBuffer(256))
        {
            assertThat(V10PostingsWriter.tryEncodeInlineList(buf, inlineRows, inlineFreqs, inlineRows.length, true, V10PostingsWriter.MAX_INLINE_BYTES)).isTrue();
            ByteBuffer bb = ByteBuffer.wrap(buf.getData(), 0, buf.getLength()).order(ByteOrder.BIG_ENDIAN);
            try (PostingList pl = V10PostingList.decodeInlineList(bb, 0, buf.getLength(), true, true, null, "inline"))
            {
                assertThat(pl.size()).isEqualTo(inlineRows.length);
                for (int i = 0; i < inlineRows.length; i++)
                {
                    assertThat(pl.nextPosting()).isEqualTo(inlineRows[i]);
                    assertThat(pl.frequency()).isEqualTo(inlineFreqs[i]);
                }
                assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
            }
        }

        // Lists that are in memory report their advances, too
        try (DataOutputBuffer buf = new DataOutputBuffer(256))
        {
            assertThat(V10PostingsWriter.tryEncodeInlineList(buf, inlineRows, null, inlineRows.length, false, V10PostingsWriter.MAX_INLINE_BYTES)).isTrue();
            ByteBuffer bb = ByteBuffer.wrap(buf.getData(), 0, buf.getLength()).order(ByteOrder.BIG_ENDIAN);
            CountingListener listener = new CountingListener();
            try (PostingList inline = V10PostingList.decodeInlineList(bb, 0, buf.getLength(), false, false, listener, "inline");
                 PostingList singleton = V10PostingList.singleton(5, listener))
            {
                assertThat(inline.advance(18)).isEqualTo(42);
                assertThat(inline.advance(50_001)).isEqualTo(PostingList.END_OF_STREAM);
                assertThat(listener.advances).isEqualTo(2);
                assertThat(singleton.advance(4)).isEqualTo(5);
                assertThat(listener.advances).isEqualTo(3);
            }
        }

        // External lists: (a) single-block <= 128 rows (no directory), (b) multi-block skewed + outliers
        int[] smallRows = new int[90];
        int[] smallFreqs = new int[90];
        for (int i = 0; i < smallRows.length; i++)
        {
            smallRows[i] = i * 500 + 7;
            smallFreqs[i] = (i % 7) + 1;
        }

        int bigN = 6_000;
        int[] bigRows = new int[bigN];
        int[] bigFreqs = new int[bigN];
        Random rng = new Random(77);
        int cur = 3;
        for (int i = 0; i < bigN; i++)
        {
            cur += (i % 97 == 0) ? (500 + rng.nextInt(3000)) : (1 + rng.nextInt(4));
            bigRows[i] = cur;
            bigFreqs[i] = (i % 64 == 5) ? (20 + rng.nextInt(300)) : (1 + (i % 3));
        }

        long smallStart, smallFooter, bigStart, bigFooter;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), true))
        {
            assertThat(writer.write(smallRows, smallFreqs, smallRows.length)).isTrue();
            smallStart = writer.lastBlocksStart();
            smallFooter = writer.lastFooterOffset();

            assertThat(writer.write(bigRows, bigFreqs, bigRows.length)).isTrue();
            bigStart = writer.lastBlocksStart();
            bigFooter = writer.lastFooterOffset();
            writer.complete();
            outputs.finish();
        }
        File postFile = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();

        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (FileHandle fh = openChecked(postFile, crcFile, 0L, mmapped, 4096, null))
            {
                // Single-block full drain
                try (V10PostingList pl = V10PostingList.openExternal(fh, smallStart, smallFooter, smallRows.length, true, true, null))
                {
                    assertThat(pl.size()).isEqualTo(smallRows.length);
                    for (int i = 0; i < smallRows.length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(smallRows[i]);
                        assertThat(pl.frequency()).isEqualTo(smallFreqs[i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }

                // Single-block lists have no skip directory
                try (V10PostingList pl = V10PostingList.openExternal(fh, smallStart, smallFooter, smallRows.length, true, true, null))
                {
                    int last = smallRows[smallRows.length - 1];
                    assertThat(pl.findBlock(0, last)).isEqualTo(0);
                    assertThat(pl.findBlock(0, last + 1)).isEqualTo(pl.blockCount());
                    assertThat(pl.blockMaxRowId(0)).isEqualTo(last);
                    assertThat(pl.advance(smallRows[40])).isEqualTo(smallRows[40]);
                }

                // Multi-block sequential drain + idempotent double close
                try (V10PostingList pl = V10PostingList.openExternal(fh, bigStart, bigFooter, bigRows.length, true, true, QueryEventListener.PostingListEventListener.NO_OP))
                {
                    for (int i = 0; i < bigRows.length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(bigRows[i]);
                        assertThat(pl.frequency()).isEqualTo(bigFreqs[i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                    pl.close(); // idempotent double close
                }

                // The listener gets each advance, and the decoded postings once the list is closed
                CountingListener listener = new CountingListener();
                try (V10PostingList pl = V10PostingList.openExternal(fh, bigStart, bigFooter, bigRows.length, true, true, listener))
                {
                    pl.advance(bigRows[3_500]);
                    pl.advance(bigRows[5_900]);
                }
                assertThat(listener.advances).isEqualTo(2);
                assertThat(listener.decoded).isBetween(1L, 1_000L);
                listener.decoded = 0;
                verifyDrain(V10PostingList.openExternal(fh, bigStart, bigFooter, bigRows.length, true, true, listener), bigRows);
                assertThat(listener.decoded).isEqualTo(bigRows.length);

                // Initial advance() skipping far past block 0 directly via skip directory
                try (V10PostingList pl = V10PostingList.openExternal(fh, bigStart, bigFooter, bigRows.length, true, true, null))
                {
                    int idx = 3_500;
                    assertThat(pl.advance(bigRows[idx] - 1)).isEqualTo(bigRows[idx]);
                    assertThat(pl.frequency()).isEqualTo(bigFreqs[idx]);
                    idx = 5_900;
                    assertThat(pl.advance(bigRows[idx])).isEqualTo(bigRows[idx]);
                    assertThat(pl.frequency()).isEqualTo(bigFreqs[idx]);
                    assertThat(pl.advance(bigRows[bigN - 1] + 1)).isEqualTo(PostingList.END_OF_STREAM);
                }
            }
        }
    }

    @Test
    public void testPositionDeltasAndBlockJumps() throws IOException
    {
        int[][] inline = { { 4 }, { 5, 200, 4000 }, { 10 } };
        try (DataOutputBuffer buf = new DataOutputBuffer(256);
             DataOutputBuffer posBuf = new DataOutputBuffer(256))
        {
            // Freq-1 inline singleton with inline position
            try (V10PostingList sing = V10PostingList.singletonWithPosition(1, 4, null, "inline"))
            {
                assertThat(sing.positionBlockRange(new long[2])).isFalse();
                assertThat(sing.nextPosting()).isEqualTo(1);
                assertThat(sing.positions()).containsExactly(4);
                assertThat(sing.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
            }

            // Multi-row inline list with external position pointer
            assertThat(V10PostingsWriter.tryEncodeInlineList(buf, new int[]{ 1, 3, 5 }, new int[]{ 1, 3, 1 },
                                                             3, true, V10PostingsWriter.MAX_INLINE_BYTES)).isTrue();
            posBuf.clear();
            for (int i = 0; i < 3; i++)
                V10PositionsCodec.encodePositions(inline[i], 0, inline[i].length, posBuf);
            File inlinePosFile = new File(tempFolder.newFile("inline_pos.db"));
            java.nio.file.Files.write(inlinePosFile.toPath(), java.util.Arrays.copyOf(posBuf.getData(), posBuf.getLength()));
            ByteBuffer data = ByteBuffer.wrap(buf.getData(), 0, buf.getLength());
            try (FileHandle posHandle = new FileHandle.Builder(inlinePosFile).complete();
                 V10PostingList list = V10PostingList.decodeInlineListWithExternalPositions(data, 0, buf.getLength(), true,
                                                                                            posHandle, inlinePosFile.path(),
                                                                                            0L, posBuf.getLength(), false, null, "inline"))
            {
                long[] range = new long[2];
                assertThat(list.positionBlockRange(range)).isTrue();
                assertThat(range[0]).isZero();
                assertThat(range[1]).isEqualTo(posBuf.getLength());
                for (int i = 0; i < 3; i++)
                {
                    assertThat(list.nextPosting()).isEqualTo(i * 2 + 1);
                    assertThat(list.positions()).containsExactly(inline[i]);
                }
            }

            // a single row read for its frequency only
            for (int[] occurrences : inline)
            {
                assertThat(V10PostingsWriter.tryEncodeInlineList(buf, new int[]{ 7 }, new int[]{ occurrences.length }, 1, true,
                                                                 V10PostingsWriter.MAX_INLINE_BYTES)).isTrue();
                ByteBuffer singleData = ByteBuffer.wrap(buf.getData(), 0, buf.getLength());
                try (PostingList list = V10PostingList.decodeInlineList(singleData, 0, buf.getLength(), true, true, null, "inline"))
                {
                    assertThat(list.nextPosting()).isEqualTo(7);
                    assertThat(list.frequency()).isEqualTo(occurrences.length);
                    assertThat(list.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }

            // two deltas whose sum overflows signed 32-bit int
            assertThat(V10PostingsWriter.tryEncodeInlineList(buf, new int[]{ 7 }, new int[]{ 2 }, 1, true, V10PostingsWriter.MAX_INLINE_BYTES)).isTrue();
            posBuf.clear();
            V10PositionsCodec.writeLeb128(Integer.MAX_VALUE, posBuf);
            V10PositionsCodec.writeLeb128(1, posBuf);
            File overflowPosFile = new File(tempFolder.newFile("overflow_pos.db"));
            java.nio.file.Files.write(overflowPosFile.toPath(), java.util.Arrays.copyOf(posBuf.getData(), posBuf.getLength()));
            ByteBuffer overflow = ByteBuffer.wrap(buf.getData(), 0, buf.getLength());
            try (FileHandle posHandle = new FileHandle.Builder(overflowPosFile).complete();
                 V10PostingList list = V10PostingList.decodeInlineListWithExternalPositions(overflow, 0, overflow.limit(), true,
                                                                                            posHandle, overflowPosFile.path(),
                                                                                            0L, posBuf.getLength(), false, null, "inline"))
            {
                assertThat(list.nextPosting()).isEqualTo(7);
                assertThatThrownBy(list::positions).isInstanceOf(CorruptIndexException.class);
            }
        }

        IndexContext ctx = SAITester.createIndexContext("pos_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        int[][] positions = new int[2401][];
        long start, footer, postingsPages;
        int dirLen;
        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            for (int i = 0; i < positions.length; i++)
            {
                if (i < 128)
                    positions[i] = new int[]{ i }; // block 0: ALL_ONE freq mode
                else if (i < 256)
                    positions[i] = new int[]{ i, i + 3 }; // block 1: CONSTANT freq mode
                else if (i < 384)
                    positions[i] = (i % 2 == 0) ? new int[]{ i } : new int[]{ i, i + 2, i + 10 }; // block 2: PFOR128_MIN1
                else if (i < 512)
                    positions[i] = (i % 3 == 0) ? new int[]{ i, i + 5 } : new int[]{ i, i + 2, i + 8, i + 15 }; // block 3: PFOR128
                else
                    positions[i] = i % 3 == 0 ? new int[]{ i } : new int[]{ i, i + 2, i + 8000 };
                writer.addRow(i * 2, positions[i].length, positions[i]);
            }
            writer.finishList();
            start = writer.lastBlocksStart();
            footer = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
            outputs.finish();
            postingsPages = outputs.postingsLength() >>> PageChecksums.PAGE_SHIFT;
        }
        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File posFile = components.get(IndexComponentType.POSTING_POSITIONS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();
        for (boolean mmap : new boolean[]{ false, true })
        {
            try (FileHandle handle = openChecked(file, crcFile, 0L, mmap, 4096, null);
                 FileHandle posHandle = openChecked(posFile, crcFile, postingsPages, mmap, 4096, null);
                 PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, positions.length, dirLen, true, true, true, null))
            {
                for (int i : new int[]{ 0, 120, 127, 128, 134, 255, 256, 300, 384, 410, 512, 1271, 2300, 2400 })
                {
                    assertThat(list.advance(i * 2)).isEqualTo(i * 2);
                    assertThat(list.frequency()).isEqualTo(positions[i].length);
                    assertThat(list.positions()).containsExactly(positions[i]);
                }
                assertThat(list.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
            }
        }
    }

    @Test
    public void testPositionPagesAreCheckedOnlyWhenRead() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("pos_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        int[] positions = new int[3 * PageChecksums.PAGE_BYTES];
        for (int i = 0; i < positions.length; i++)
            positions[i] = i + 1;
        long start, footer, postingsPages;
        int dirLen;
        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            writer.addRow(7, positions.length, positions);
            writer.finishList();
            start = writer.lastBlocksStart();
            footer = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
            outputs.finish();
            postingsPages = outputs.postingsLength() >>> PageChecksums.PAGE_SHIFT;
        }

        // Corrupt a page in POSTING_POSITIONS; reading rows/freqs from POSTING_LISTS never touches it.
        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File posFile = components.get(IndexComponentType.POSTING_POSITIONS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();
        byte[] bytes = java.nio.file.Files.readAllBytes(posFile.toPath());
        bytes[PageChecksums.PAGE_BYTES + 1] ^= 1;
        Path damaged = tempFolder.newFile("positions.db").toPath();
        java.nio.file.Files.write(damaged, bytes);
        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null);
             FileHandle posHandle = openChecked(new File(damaged), crcFile, postingsPages, false, 4096, null);
             PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 1, dirLen, true, true, true, null))
        {
            assertThat(list.nextPosting()).isEqualTo(7);
            assertThat(list.frequency()).isEqualTo(positions.length);
            assertThatThrownBy(list::positions).isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testPositionCountMismatchThrowsIllegalArgumentException() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("pos_inv_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true);
             DataOutputBuffer posBuf = new DataOutputBuffer(32))
        {
            writer.startList(true);
            assertThatThrownBy(() -> writer.addRow(1, 2, new int[]{ 5 })).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRow(1, 1, new int[]{ 5, 6 })).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRow(1, 1, null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRow(1, 0, new int[0])).isInstanceOf(IllegalArgumentException.class);

            V10PositionsCodec.encodePositions(new int[]{ 1, 5, 9 }, 0, 3, posBuf);
            byte[] threePos = java.util.Arrays.copyOf(posBuf.getData(), posBuf.getLength());
            assertThatThrownBy(() -> writer.addRowsWithPositions(new int[]{ 1 }, new int[]{ 2 }, 0, 1,
                                                                 threePos, new int[]{ 0 }, new int[]{ threePos.length }))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRowsWithPositions(new int[]{ 1 }, new int[]{ 4 }, 0, 1,
                                                                 threePos, new int[]{ 0 }, new int[]{ threePos.length }))
                .isInstanceOf(IllegalArgumentException.class);

            byte[] truncatedLeb = new byte[]{ (byte) 0x80 };
            assertThatThrownBy(() -> writer.addRowsWithPositions(new int[]{ 1 }, new int[]{ 1 }, 0, 1,
                                                                 truncatedLeb, new int[]{ 0 }, new int[]{ 1 }))
                .isInstanceOf(IllegalArgumentException.class);

            // Reject >5-byte and 31-bit-overflowing LEB128 varints while accepting Integer.MAX_VALUE.
            byte[] sixByteVarint = new byte[]{ (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01 };
            assertThatThrownBy(() -> V10PositionsCodec.validateSlice(sixByteVarint, 0, sixByteVarint.length, 1))
                .isInstanceOf(IllegalArgumentException.class);
            byte[] overflow31Bit = new byte[]{ (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x08 };
            assertThatThrownBy(() -> V10PositionsCodec.validateSlice(overflow31Bit, 0, overflow31Bit.length, 1))
                .isInstanceOf(IllegalArgumentException.class);
            byte[] maxInt31Bit = new byte[]{ (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07 };
            V10PositionsCodec.validateSlice(maxInt31Bit, 0, maxInt31Bit.length, 1);

            // Streaming row finish mismatch latches failed state and refuses subsequent calls.
            writer.startRow(1, 2);
            writer.writeRowPositions(threePos, 0, 1);
            assertThatThrownBy(writer::finishRow).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.startRow(2, 1)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::finishList).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::complete).isInstanceOf(IllegalStateException.class);
        }

        // Streaming writeRowPositions overflow latches failed state on a fresh writer.
        Descriptor sstable2 = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(2));
        IndexComponents.ForWrite components2 = IndexDescriptor.empty(sstable2, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components2);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true);
             DataOutputBuffer posBuf = new DataOutputBuffer(32))
        {
            V10PositionsCodec.encodePositions(new int[]{ 1, 5, 9 }, 0, 3, posBuf);
            byte[] threePos = java.util.Arrays.copyOf(posBuf.getData(), posBuf.getLength());
            writer.startList(true);
            writer.startRow(2, 1);
            assertThatThrownBy(() -> writer.writeRowPositions(threePos, 0, threePos.length))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(writer::finishRow).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> writer.startList(true)).isInstanceOf(IllegalStateException.class);
        }

        // Out-of-order position after scratch flush (>4 KiB) latches failed state on addRow().
        Descriptor sstable3 = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(3));
        IndexComponents.ForWrite components3 = IndexDescriptor.empty(sstable3, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components3);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            int[] badHuge = new int[5000];
            for (int i = 0; i < badHuge.length - 1; i++)
                badHuge[i] = i * 2;
            badHuge[badHuge.length - 1] = 1; // out of order after >4 KiB scratch flush
            writer.startList(true);
            assertThatThrownBy(() -> writer.addRow(1, badHuge.length, badHuge))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRow(2, 1, new int[]{ 0 }))
                .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::finishList).isInstanceOf(IllegalStateException.class);
        }

        // Negative position also rejects with IllegalArgumentException and latches failed state.
        Descriptor sstable4 = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(4));
        IndexComponents.ForWrite components4 = IndexDescriptor.empty(sstable4, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components4);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            assertThatThrownBy(() -> writer.addRow(1, 1, new int[]{ -1 }))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addRow(2, 1, new int[]{ 0 }))
                .isInstanceOf(IllegalStateException.class);
        }

        // Streaming writeRowPositions rejects >5-byte and >31-bit varints split across chunks and latches failed state.
        Descriptor sstable5 = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(5));
        IndexComponents.ForWrite components5 = IndexDescriptor.empty(sstable5, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components5);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            writer.startRow(1, 1);
            writer.writeRowPositions(new byte[]{ (byte) 0x80, (byte) 0x80, (byte) 0x80 }, 0, 3);
            assertThatThrownBy(() -> writer.writeRowPositions(new byte[]{ (byte) 0x80, 0x08 }, 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(writer::finishRow).isInstanceOf(IllegalStateException.class);
        }

        Descriptor sstable6 = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(6));
        IndexComponents.ForWrite components6 = IndexDescriptor.empty(sstable6, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(components6);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            writer.startRow(1, 1);
            writer.writeRowPositions(new byte[]{ (byte) 0x80, (byte) 0x80, (byte) 0x80 }, 0, 3);
            assertThatThrownBy(() -> writer.writeRowPositions(new byte[]{ (byte) 0x80, (byte) 0x80, 0x01 }, 0, 3))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(writer::finishList).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    public void testSynonymsAndLargePositionsAcrossChunkedAndStreamingReads() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("pos_syn_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);

        int count = 300;
        int[][] expected = new int[count][];
        for (int i = 0; i < count; i++)
        {
            if (i % 5 == 0)
                expected[i] = new int[]{ 0, 0, 0, 12, 12, 30_000_000, 30_000_000, Integer.MAX_VALUE - 5, Integer.MAX_VALUE };
            else if (i % 3 == 0)
                expected[i] = new int[]{ 35_000_000 + i };
            else
                expected[i] = new int[]{ i, i, i + 128, i + 16384 };
        }

        long start, footer, postingsPages;
        int dirLen;
        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            for (int i = 0; i < count; i++)
                writer.addRow(i * 3, expected[i].length, expected[i]);
            writer.finishList();
            start = writer.lastBlocksStart();
            footer = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
            outputs.finish();
            postingsPages = outputs.postingsLength() >>> PageChecksums.PAGE_SHIFT;
        }

        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File posFile = components.get(IndexComponentType.POSTING_POSITIONS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();

        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null);
             FileHandle posHandle = openChecked(posFile, crcFile, postingsPages, false, 4096, null);
             V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, count, dirLen, true, true, true, null))
        {
            DataOutputBuffer once = new DataOutputBuffer();
            list.nextPosting();
            list.copyPositions(once);
            list.reset();
            list.nextPosting();
            DataOutputBuffer again = new DataOutputBuffer();
            list.copyPositions(again);
            assertThat(again.toByteArray()).isEqualTo(once.toByteArray());
            list.reset();
            list.nextPosting();
            list.positions();
            assertThatThrownBy(() -> list.copyPositions(again)).isInstanceOf(IllegalStateException.class);
            list.reset();

            int[] reusable = new int[16];
            for (int i = 0; i < count; i++)
            {
                assertThat(list.nextPosting()).isEqualTo(i * 3);
                if (i % 4 == 3)
                {
                    DataOutputBuffer encoded = new DataOutputBuffer();
                    V10PositionsCodec.encodePositions(expected[i], 0, expected[i].length, encoded);
                    DataOutputBuffer copied = new DataOutputBuffer();
                    list.copyPositions(copied);
                    assertThat(copied.toByteArray()).isEqualTo(encoded.toByteArray());
                    assertThatThrownBy(() -> list.copyPositions(copied)).isInstanceOf(IllegalStateException.class);
                }
                else if (i % 3 == 0)
                {
                    int n = list.readPositions(reusable);
                    assertThat(n).isEqualTo(expected[i].length);
                    assertThat(java.util.Arrays.copyOf(reusable, n)).containsExactly(expected[i]);
                }
                else if (i % 3 == 1)
                {
                    // Chunked streaming reads
                    int[] got = new int[expected[i].length];
                    int[] chunk = new int[2];
                    int off = 0;
                    int r;
                    while ((r = list.readPositions(chunk, 0, chunk.length)) > 0)
                    {
                        System.arraycopy(chunk, 0, got, off, r);
                        off += r;
                    }
                    assertThat(off).isEqualTo(expected[i].length);
                    assertThat(got).containsExactly(expected[i]);
                }
                else
                {
                    // Single-position nextPosition() streaming
                    int[] got = new int[expected[i].length];
                    int idx = 0;
                    int p;
                    while ((p = list.nextPosition()) >= 0)
                        got[idx++] = p;
                    assertThat(idx).isEqualTo(expected[i].length);
                    assertThat(got).containsExactly(expected[i]);
                }
            }
            assertThat(list.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
        }
    }

    @Test
    public void testTwoMillionOccurrenceRowStreamingAndMidSkipAbort() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("pos_2m_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);

        int hugeFreq = 2_000_000;
        int[] row1Expected = new int[]{ 10, 200, 5000 };
        long start, footer, postingsPages;
        int dirLen;
        long expectedRow0Bytes = 0L;

        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            writer.startRow(0, hugeFreq);
            // Stream 2M occurrences in 8 KiB LEB128 chunks (positions 0, 1, 2, ... -> delta 0 then delta 1)
            byte[] chunk = new byte[8192];
            int remaining = hugeFreq;
            boolean first = true;
            while (remaining > 0)
            {
                int take = Math.min(remaining, chunk.length);
                java.util.Arrays.fill(chunk, 0, take, (byte) 1);
                if (first)
                {
                    chunk[0] = 0;
                    first = false;
                }
                writer.writeRowPositions(chunk, 0, take);
                expectedRow0Bytes += take;
                remaining -= take;
            }
            writer.finishRow();
            writer.addRow(1, row1Expected.length, row1Expected);
            writer.finishList();
            start = writer.lastBlocksStart();
            footer = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
            outputs.finish();
            postingsPages = outputs.postingsLength() >>> PageChecksums.PAGE_SHIFT;
        }

        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File posFile = components.get(IndexComponentType.POSTING_POSITIONS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();

        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null);
             FileHandle posHandle = openChecked(posFile, crcFile, postingsPages, false, 4096, null))
        {
            // 1. Stream all 2M positions of row 0 in bounded 4096-int chunks, then read row 1.
            try (V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 2, dirLen, true, true, true, null))
            {
                assertThat(list.nextPosting()).isEqualTo(0);
                assertThat(list.frequency()).isEqualTo(hugeFreq);
                int[] buf = new int[4096];
                int seen = 0;
                int n;
                while ((n = list.readPositions(buf, 0, buf.length)) > 0)
                {
                    assertThat(buf[0]).isEqualTo(seen);
                    assertThat(buf[n - 1]).isEqualTo(seen + n - 1);
                    seen += n;
                }
                assertThat(seen).isEqualTo(hugeFreq);
                assertThat(list.nextPosting()).isEqualTo(1);
                assertThat(list.positions()).containsExactly(row1Expected);
            }

            // The same as bytes, a difference of 1 after the first position.
            try (V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 2, dirLen, true, true, true, null))
            {
                assertThat(list.nextPosting()).isEqualTo(0);
                DataOutputBuffer copied = new DataOutputBuffer();
                list.copyPositions(copied);
                assertThat(copied.getLength()).isEqualTo(hugeFreq);
                assertThat(copied.getData()[0]).isZero();
                assertThat(copied.getData()[hugeFreq - 1]).isEqualTo((byte) 1);
                assertThat(list.nextPosting()).isEqualTo(1);
                assertThat(list.positions()).containsExactly(row1Expected);
            }

            // 2. Abort mid-skip via byte budget while skipping row 0 to reach row 1.
            try (V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 2, dirLen, true, true, true, null))
            {
                list.setPositionCheck(null, 32_768L);
                assertThat(list.advance(1)).isEqualTo(1);
                assertThatThrownBy(list::positions).isInstanceOf(AbortedOperationException.class);
                assertThat(list.positionBytesSkipped()).isEqualTo(32_768L);
            }

            // 3. Abort mid-skip via callback (simulating QueryContext cancellation) inside the SWAR loop.
            try (V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 2, dirLen, true, true, true, null))
            {
                AtomicInteger checks = new AtomicInteger();
                list.setPositionCheck(() -> {
                    if (checks.incrementAndGet() >= 5)
                        throw new AbortedOperationException();
                }, Long.MAX_VALUE);
                assertThat(list.advance(1)).isEqualTo(1);
                assertThatThrownBy(list::positions).isInstanceOf(AbortedOperationException.class);
                assertThat(list.positionBytesSkipped()).isGreaterThan(0L).isLessThan(expectedRow0Bytes / 10L);
            }

            // 4. Full SWAR skip over 2M occurrences succeeds and lands cleanly on row 1.
            try (V10PostingList list = V10PostingList.openExternal(handle, posHandle, start, footer, 2, dirLen, true, true, true, null))
            {
                assertThat(list.advance(1)).isEqualTo(1);
                assertThat(list.positions()).containsExactly(row1Expected);
                assertThat(list.positionBytesSkipped()).isEqualTo(expectedRow0Bytes);
            }
        }
    }

    @Test
    public void testPositionBlockRangeDoesNotTouchPositionsFileAndBoundsCorruptionNamesFile() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("pos_range_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);

        int count = 400;
        long start, footer, postingsPages;
        int dirLen;
        try (V10IndexOutputs outputs = new V10IndexOutputs(components);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs::positionsOutput, outputs.version(), true))
        {
            writer.startList(true);
            for (int i = 0; i < count; i++)
                writer.addRow(i, 2, new int[]{ i, i + 10 });
            writer.finishList();
            start = writer.lastBlocksStart();
            footer = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
            outputs.finish();
            postingsPages = outputs.postingsLength() >>> PageChecksums.PAGE_SHIFT;
        }

        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File posFile = components.get(IndexComponentType.POSTING_POSITIONS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();

        // Corrupt the first page of POSTING_POSITIONS; positionBlockRange() must still succeed without reading it.
        byte[] corruptedPos = java.nio.file.Files.readAllBytes(posFile.toPath());
        corruptedPos[100] ^= 0xFF;
        Path badPosPath = tempFolder.newFile("corrupt_positions.db").toPath();
        java.nio.file.Files.write(badPosPath, corruptedPos);

        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null);
             FileHandle badPosHandle = openChecked(new File(badPosPath), crcFile, postingsPages, false, 4096, null);
             V10PostingList list = V10PostingList.openExternal(handle, badPosHandle, start, footer, count, dirLen, true, true, true, null))
        {
            long[] range0 = new long[2];
            assertThat(list.advance(0)).isEqualTo(0);
            assertThat(list.positionBlockRange(range0)).isTrue();
            assertThat(range0[1]).isGreaterThan(range0[0]);

            long[] range2 = new long[2];
            assertThat(list.advance(300)).isEqualTo(300);
            assertThat(list.positionBlockRange(range2)).isTrue();
            assertThat(range2[0]).isGreaterThan(range0[1]);
            assertThat(range2[1]).isGreaterThan(range2[0]);
        }

        // Truncate POSTING_POSITIONS so block ranges extend past EOF -> CorruptIndexException naming the file.
        Path truncPosPath = tempFolder.newFile("truncated_positions.db").toPath();
        java.nio.file.Files.write(truncPosPath, new byte[64]);
        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null);
             FileHandle truncPosHandle = new FileHandle.Builder(new File(truncPosPath)).order(ByteOrder.BIG_ENDIAN).complete();
             V10PostingList list = V10PostingList.openExternal(handle, truncPosHandle, start, footer, count, dirLen, true, true, true, null))
        {
            assertThat(list.advance(0)).isEqualTo(0);
            assertThatThrownBy(list::positions)
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining(truncPosPath.toString());
        }

        // Missing positions handle when external descriptor claims positions must name POSTING_POSITIONS.
        try (FileHandle handle = openChecked(file, crcFile, 0L, false, 4096, null))
        {
            assertThatThrownBy(() -> V10PostingList.openExternal(handle, null, posFile.path(), start, footer, count, dirLen,
                                                                 true, true, true, null))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining(posFile.path());
            // Negative on-disk dirLen must be rejected.
            assertThatThrownBy(() -> V10PostingList.openExternal(handle, null, posFile.path(), start, footer, count, -1,
                                                                 true, false, false, null))
                .isInstanceOf(CorruptIndexException.class);
        }
    }

    @Test
    public void testPresentRowsAcrossPagesAndSegments() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext context = SAITester.createIndexContext("present_idx", UTF8Type.instance);
        Descriptor sstable = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor descriptor = IndexDescriptor.empty(sstable, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite components = descriptor.newPerIndexComponentsForWrite(context);
        BitSet dense = new BitSet();
        dense.set(0, 100);
        BitSet sparse = new BitSet();
        sparse.set(0);
        sparse.set(32735, 32739);
        sparse.set(40000);
        List<SegmentMetadata> segments;
        try (V10IndexOutputs outputs = new V10IndexOutputs(components))
        {
            segments = List.of(writePresence(outputs, 2, dense), writePresence(outputs, 110, sparse));
            outputs.finish();
        }
        File file = components.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = components.get(IndexComponentType.PAGE_CHECKSUMS).file();
        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (FileHandle handle = openChecked(file, crcFile, 0L, mmapped, mmapped ? 4096 : 16384, null);
                 V10PresentRows present = new V10PresentRows(segments, handle.sharedCopy(), true, new QueryContext());
                 V10PresentRows absent = new V10PresentRows(segments, handle.sharedCopy(), false, new QueryContext()))
            {
                assertThat(present.next(0)).isEqualTo(2);
                assertThat(present.next(101)).isEqualTo(101);
                assertThat(present.next(102)).isEqualTo(110);
                assertThat(present.next(111)).isEqualTo(32845);
                assertThat(present.next(32847)).isEqualTo(32847);
                assertThat(present.next(32849)).isEqualTo(40110);
                assertThat(present.next(40111)).isEqualTo(-1);
                assertThat(absent.next(0)).isZero();
                assertThat(absent.next(2)).isEqualTo(102);
                assertThat(absent.next(110)).isEqualTo(111);
                assertThat(absent.next(32845)).isEqualTo(32849);
                assertThat(absent.next(40110)).isEqualTo(40111);
            }
        }
    }

    private SegmentMetadata writePresence(V10IndexOutputs outputs, int base, BitSet rows) throws IOException
    {
        SegmentMetadata.ComponentMetadataMap metadata = new SegmentMetadata.ComponentMetadataMap();
        try (V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), false))
        {
            long start = writer.getFilePointer();
            long root = writer.writePresentRows(rows);
            if (rows.cardinality() == rows.length())
                assertThat(writer.getFilePointer()).isEqualTo(start);
            writer.complete();
            metadata.put(IndexComponentType.POSTING_LISTS, root, start, writer.getFilePointer() - start);
        }
        PrimaryKey key = SAITester.TEST_FACTORY.createTokenOnly(DatabaseDescriptor.getPartitioner().getMinimumToken());
        return new SegmentMetadata(base, rows.cardinality(), base, base + rows.length() - 1, key, key,
                                   ByteBuffer.allocate(0), ByteBuffer.allocate(0), null, metadata, rows.cardinality(), Version.JA);
    }

    @Test
    public void testPageChecksumsMultiSegmentCorruptionRetryAndIoErrors() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("crc_idx", UTF8Type.instance);
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);

        // Write two multi-page segments to the same long-lived POSTING_LISTS writer (verifying 4 KiB alignment)
        Random gapRng = new Random(1234L);
        int[] seg0Rows = new int[5000];
        int[] seg1Rows = new int[5000];
        int r0 = 0;
        int r1 = 0;
        for (int i = 0; i < 5000; i++)
        {
            r0 += 1 + gapRng.nextInt(1000);
            r1 += 1 + gapRng.nextInt(1000);
            seg0Rows[i] = r0;
            seg1Rows[i] = r1;
        }
        long seg0Start, seg0Footer, seg1Start, seg1Footer;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps))
        {
            try (V10PostingsWriter w0 = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), false))
            {
                w0.write(seg0Rows, null, seg0Rows.length);
                seg0Start = w0.lastBlocksStart();
                seg0Footer = w0.lastFooterOffset();
                w0.complete();
            }
            try (V10PostingsWriter w1 = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), false))
            {
                w1.write(seg1Rows, null, seg1Rows.length);
                seg1Start = w1.lastBlocksStart();
                seg1Footer = w1.lastFooterOffset();
                w1.complete();
            }
            outputs.finish();
        }
        File postFile = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        // Segment 1 begins on a 4 KiB boundary
        assertThat(seg1Start & PageChecksums.PAGE_MASK).isEqualTo(0L);

        // 1. Both segments read cleanly under mmap and ChunkCache (4 KiB and 16 KiB)
        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (FileHandle fh = openChecked(postFile, crcFile, 0L, mmapped, mmapped ? 4096 : 16384, null))
            {
                verifyDrain(fh, seg0Start, seg0Footer, seg0Rows);
                verifyDrain(fh, seg1Start, seg1Footer, seg1Rows);
            }
        }

        // 2. Transient corrupt network read is retried once by CheckedChunkReader and succeeds without caching corrupt bytes
        if (ChunkCache.instance != null)
        {
            ChunkCache.instance.clear();
            AtomicBoolean injectedCorrupt = new AtomicBoolean(false);
            try (FileChannel real = FileChannel.open(postFile.toPath(), StandardOpenOption.READ))
            {
                FileChannel spyCh = spy(real);
                doAnswer(inv -> {
                    ByteBuffer dst = inv.getArgument(0);
                    long pos = inv.getArgument(1);
                    int before = dst.position();
                    int n = real.read(dst, pos);
                    if (n > 64 && injectedCorrupt.compareAndSet(false, true))
                        dst.put(before + 32, (byte) (dst.get(before + 32) ^ 0x01));
                    return n;
                }).when(spyCh).read(any(ByteBuffer.class), anyLong());

                try (FileHandle fh = openChecked(postFile, crcFile, 0L, false, 4096, spyCh))
                {
                    verifyDrain(fh, seg0Start, seg0Footer, seg0Rows);
                    assertThat(injectedCorrupt.get()).isTrue();
                }
            }
        }

        // 3. Storage IOException propagates as FSReadError (never misclassified as CorruptSSTableException)
        if (ChunkCache.instance != null)
        {
            ChunkCache.instance.clear();
            try (FileChannel real = FileChannel.open(postFile.toPath(), StandardOpenOption.READ))
            {
                FileChannel failCh = spy(real);
                doAnswer(inv -> {
                    throw new IOException("simulated storage disconnect");
                }).when(failCh).read(any(ByteBuffer.class), anyLong());

                try (FileHandle fh = openChecked(postFile, crcFile, 0L, false, 4096, failCh);
                     V10PostingList pl = V10PostingList.openExternal(fh, seg0Start, seg0Footer, seg0Rows.length, false, false, null))
                {
                    assertThatThrownBy(pl::nextPosting)
                        .isInstanceOf(FSReadError.class)
                        .hasRootCauseMessage("simulated storage disconnect");
                }
            }
        }

        // 4. Persistent 1-bit flip and page swap are caught on both mmap and ChunkCache
        byte[] origBytes = java.nio.file.Files.readAllBytes(postFile.toPath());
        byte[] flipped = origBytes.clone();
        flipped[(int) seg0Start + 10] ^= 0x01;
        Path flippedPath = tempFolder.newFile("flipped.db").toPath();
        java.nio.file.Files.write(flippedPath, flipped);
        for (boolean mmapped : new boolean[]{ true, false })
        {
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.clear();
            try (FileHandle fh = openChecked(new File(flippedPath), crcFile, 0L, mmapped, 4096, null);
                 V10PostingList pl = V10PostingList.openExternal(fh, seg0Start, seg0Footer, seg0Rows.length, false, false, null))
            {
                assertThatThrownBy(pl::nextPosting)
                    .isInstanceOf(CorruptSSTableException.class);
            }
        }

        // Page swap between page 0 and segment 1's first page (valid page payloads, wrong page indices)
        int seg1PageOff = (int) seg1Start;
        byte[] swapped = origBytes.clone();
        System.arraycopy(origBytes, 0, swapped, seg1PageOff, PageChecksums.PAGE_BYTES);
        System.arraycopy(origBytes, seg1PageOff, swapped, 0, PageChecksums.PAGE_BYTES);
        Path swappedPath = tempFolder.newFile("swapped.db").toPath();
        java.nio.file.Files.write(swappedPath, swapped);
        try (FileHandle fh = openChecked(new File(swappedPath), crcFile, 0L, false, 4096, null);
             V10PostingList pl = V10PostingList.openExternal(fh, seg0Start, seg0Footer, seg0Rows.length, false, false, null))
        {
            assertThatThrownBy(pl::nextPosting)
                .isInstanceOf(CorruptSSTableException.class);
        }

        // 5. Direct ByteBuffer writes crossing a 4 KiB page boundary advance position and frame cleanly
        File directFile = new File(tempFolder.newFile("direct_framed.db"));
        File directCrcFile = new File(tempFolder.newFile("direct_framed_crc.db"));
        byte[] directExpected = new byte[5_000];
        new Random(77L).nextBytes(directExpected);
        ByteBuffer directBuf = ByteBuffer.allocateDirect(directExpected.length);
        directBuf.put(directExpected).flip();
        try (SequentialWriter sw = new SequentialWriter(directFile, SequentialWriterOption.DEFAULT);
             PageChecksums.Output pw = new PageChecksums.Output(sw, () -> new File(tempFolder.newFile("direct_spill.tmp"))))
        {
            pw.write(directBuf);
            assertThat(directBuf.position()).isEqualTo(0);
            assertThat(directBuf.remaining()).isEqualTo(directExpected.length);
            pw.padToPageBoundary();
            pw.finishData();
            try (SequentialWriter crcSw = new SequentialWriter(directCrcFile, SequentialWriterOption.DEFAULT))
            {
                PageChecksums.Writer cw = new PageChecksums.Writer(crcSw);
                pw.copyChecksumsTo(cw);
                cw.finish();
                crcSw.finish();
            }
        }
        try (FileHandle fh = openChecked(directFile, directCrcFile, 0L, false, 16384, null);
             V10RebuffererPageSource source = new V10RebuffererPageSource(fh))
        {
            V10PageCursor cursor = new V10PageCursor(source);
            byte[] actual = new byte[directExpected.length];
            cursor.readBytes(actual, 0, actual.length);
            assertThat(actual).isEqualTo(directExpected);
        }
    }

    @Test
    public void testSpillFilesDoNotCollideAcrossIndexesOnSameColumn() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        MapType<String, String> mapType = MapType.getInstance(UTF8Type.instance, UTF8Type.instance, true);
        ColumnMetadata col = ColumnMetadata.regularColumn("ks", "tbl", "m", mapType);
        IndexMetadata keysMeta = IndexMetadata.fromSchemaMetadata("idx_m_keys", IndexMetadata.Kind.CUSTOM,
                                                                  java.util.Map.of(IndexTarget.TARGET_OPTION_NAME, "keys(m)",
                                                                                   IndexTarget.CUSTOM_INDEX_OPTION_NAME, "StorageAttachedIndex"));
        IndexMetadata valuesMeta = IndexMetadata.fromSchemaMetadata("idx_m_values", IndexMetadata.Kind.CUSTOM,
                                                                    java.util.Map.of(IndexTarget.TARGET_OPTION_NAME, "values(m)",
                                                                                     IndexTarget.CUSTOM_INDEX_OPTION_NAME, "StorageAttachedIndex"));
        TableId tableId = TableId.generate();
        IndexContext keysCtx = new IndexContext("ks", "tbl", tableId, Int32Type.instance,
                                                new ClusteringComparator(), col, IndexTarget.Type.KEYS, keysMeta, MockSchema.newCFS("ks"));
        IndexContext valuesCtx = new IndexContext("ks", "tbl", tableId, Int32Type.instance,
                                                  new ClusteringComparator(), col, IndexTarget.Type.VALUES, valuesMeta, MockSchema.newCFS("ks"));

        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite keysComps = desc.newPerIndexComponentsForWrite(keysCtx);
        IndexComponents.ForWrite valuesComps = desc.newPerIndexComponentsForWrite(valuesCtx);

        assertThat(keysComps.tmpFileFor("terms_page_checksums")).isNotEqualTo(valuesComps.tmpFileFor("terms_page_checksums"));

        byte[] keysPayload = new byte[4 * PageChecksums.PAGE_BYTES];
        byte[] valuesPayload = new byte[4 * PageChecksums.PAGE_BYTES];
        new Random(101L).nextBytes(keysPayload);
        new Random(202L).nextBytes(valuesPayload);

        // Open both simultaneously with maxInMemoryChecksums=1 so both spill concurrently on the same column
        try (V10IndexOutputs keysOut = new V10IndexOutputs(keysComps, 1);
             V10IndexOutputs valuesOut = new V10IndexOutputs(valuesComps, 1))
        {
            keysOut.termsOutput().write(keysPayload);
            valuesOut.termsOutput().write(valuesPayload);
            assertThat(keysOut.termsOutput().hasSpilled()).isTrue();
            assertThat(valuesOut.termsOutput().hasSpilled()).isTrue();
            keysOut.finish();
            valuesOut.finish();
        }

        File keysTerms = keysComps.get(IndexComponentType.TERMS_DATA).file();
        File keysCrc = keysComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        File valuesTerms = valuesComps.get(IndexComponentType.TERMS_DATA).file();
        File valuesCrc = valuesComps.get(IndexComponentType.PAGE_CHECKSUMS).file();

        try (FileHandle kh = openChecked(keysTerms, keysCrc, 0L, false, 4096, null);
             V10RebuffererPageSource ks = new V10RebuffererPageSource(kh);
             FileHandle vh = openChecked(valuesTerms, valuesCrc, 0L, false, 4096, null);
             V10RebuffererPageSource vs = new V10RebuffererPageSource(vh))
        {
            byte[] actualKeys = new byte[keysPayload.length];
            new V10PageCursor(ks).readBytes(actualKeys, 0, actualKeys.length);
            assertThat(actualKeys).isEqualTo(keysPayload);

            byte[] actualValues = new byte[valuesPayload.length];
            new V10PageCursor(vs).readBytes(actualValues, 0, actualValues.length);
            assertThat(actualValues).isEqualTo(valuesPayload);
        }
    }

    private static final class CountingListener implements QueryEventListener.PostingListEventListener
    {
        private int advances;
        private long decoded;

        @Override
        public void onAdvance()
        {
            advances++;
        }

        @Override
        public void postingDecoded(long postingsDecoded)
        {
            decoded += postingsDecoded;
        }
    }

    private static void verifyDrain(FileHandle fh, long start, long footer, int[] expected) throws IOException
    {
        verifyDrain(V10PostingList.openExternal(fh, start, footer, expected.length, false, false, null), expected);
    }

    private static void verifyDrain(V10PostingList postings, int[] expected) throws IOException
    {
        try (V10PostingList pl = postings)
        {
            for (int row : expected)
                assertThat(pl.nextPosting()).isEqualTo(row);
            assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
        }
    }

    private static FileHandle openChecked(File file, File crcFile, long firstPage, boolean mmapped, int chunkSize, FileChannel customChannel)
    {
        FileHandle.Builder crcBuilder = new FileHandle.Builder(crcFile)
                                        .order(ByteOrder.LITTLE_ENDIAN)
                                        .mmapped(mmapped)
                                        .comparePages(PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
        if (!mmapped)
        {
            crcBuilder.bufferSize(chunkSize);
            if (ChunkCache.instance != null)
                crcBuilder.withChunkCache(ChunkCache.instance);
        }
        try (FileHandle crcHandle = crcBuilder.complete())
        {
            FileHandle.Builder b = new FileHandle.Builder(file)
                                   .order(ByteOrder.BIG_ENDIAN)
                                   .mmapped(mmapped)
                                   .comparePages(new PageChecksums(file, crcHandle.sharedCopy(), 0L, firstPage, file.length(), null));
            if (!mmapped)
            {
                b.bufferSize(chunkSize);
                if (ChunkCache.instance != null)
                    b.withChunkCache(ChunkCache.instance);
            }
            if (customChannel != null)
                return b.complete(f -> new ChannelProxy(f, customChannel));
            return b.complete();
        }
    }

    private static final class InMemoryPageSource implements V10PageSource
    {
        private final byte[] bytes;
        private final String path;
        private final int pageSize;
        private final AtomicInteger pageLoads;
        private ByteBuffer loaded;
        private long loadedStart = -1L;

        InMemoryPageSource(byte[] bytes, String path, int pageSize, AtomicInteger pageLoads)
        {
            this.bytes = bytes;
            this.path = path;
            this.pageSize = pageSize;
            this.pageLoads = pageLoads;
        }

        @Override
        public int pageSize()
        {
            return pageSize;
        }

        @Override
        public int loadedOffset(long place, int length)
        {
            if (loaded == null || place < loadedStart)
                return -1;
            if (place + length > loadedStart + loaded.limit())
                return -1;
            return (int) (place - loadedStart);
        }

        @Override
        public int contiguousOffset(long place, int length) throws IOException
        {
            if (place < 0L || length < 0 || place + length > bytes.length)
                throw new IOException("Read past EOF at " + place);
            long pageStart = (place / pageSize) * pageSize;
            int pageLen = (int) Math.min(pageSize, bytes.length - pageStart);
            if (loaded == null || loadedStart != pageStart)
            {
                pageLoads.incrementAndGet();
                loaded = ByteBuffer.wrap(bytes, (int) pageStart, pageLen).slice().order(ByteOrder.BIG_ENDIAN);
                loadedStart = pageStart;
            }
            int rel = (int) (place - pageStart);
            return rel + length <= pageLen ? rel : -1;
        }

        @Override
        public ByteBuffer bigEndianPage()
        {
            return loaded;
        }

        @Override
        public int pageRemaining(long place)
        {
            if (loaded == null || place < loadedStart)
                return 0;
            return Math.max(0, loaded.limit() - (int) (place - loadedStart));
        }

        @Override
        public long length()
        {
            return bytes.length;
        }

        @Override
        public String filePath()
        {
            return path;
        }

        @Override
        public void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException
        {
            if (place < 0L || length < 0 || place + length > bytes.length)
                throw new IOException("Read past EOF at " + place);
            long pos = place;
            int rem = length;
            int off = dstOff;
            while (rem > 0)
            {
                int rel = contiguousOffset(pos, 1);
                int take = Math.min(rem, pageRemaining(pos));
                System.arraycopy(bytes, (int) (loadedStart + rel), dst, off, take);
                pos += take;
                off += take;
                rem -= take;
            }
        }

        @Override
        public V10PageSource clone()
        {
            return new InMemoryPageSource(bytes, path, pageSize, pageLoads);
        }

        @Override
        public void release()
        {
            loaded = null;
            loadedStart = -1L;
        }
    }

    @Test
    public void testStandalonePostingsPageSourceWindowsShallowImpactsAndCheckedFreq() throws IOException
    {
        // Write a 130-block (multi-level L1+L2, >128 blocks) posting list with positions via standalone outputs.
        int count = 130 * Bp128.BLOCK_SIZE + 17;
        int[] rows = new int[count];
        int[] freqs = new int[count];
        byte[] norms = new byte[count * 2 + 16];
        for (int i = 0; i < count; i++)
        {
            rows[i] = i * 2 + 1;
            freqs[i] = 1 + ((i * 7 + (i >>> 7)) % 12);
            norms[rows[i]] = V10Bm25Impacts.encodeNorm(8 + (i % 200));
        }

        ByteBuffersDataOutput rowsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput posBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput rowsOut = new ByteBuffersIndexOutput(rowsBuf, "stand.rows", "stand.rows");
        rowsOut.writeLong(0L);
        rowsOut.writeLong(0L);

        long blocksStart;
        long footerOffset;
        int dirLen;
        try (V10PostingsWriter writer = V10PostingsWriter.forOutputs(rowsOut, () -> new ByteBuffersIndexOutput(posBuf, "stand.pos", "stand.pos"), true))
        {
            writer.setEncodedDocLengths(norms);
            writer.startList(true);
            for (int i = 0; i < count; i++)
            {
                int f = freqs[i];
                int[] pos = new int[f];
                for (int p = 0; p < f; p++)
                    pos[p] = p * 5 + (i % 3);
                writer.addRow(rows[i], f, pos);
            }
            assertThat(writer.finishList()).isTrue();
            blocksStart = writer.lastBlocksStart();
            footerOffset = writer.lastFooterOffset();
            dirLen = writer.lastDirLen();
            writer.complete();
        }

        byte[] rowBytes = rowsBuf.toArrayCopy();
        byte[] posBytes = posBuf.toArrayCopy();
        V10SectionB.Entry entry = V10SectionB.Entry.external(count, blocksStart, footerOffset, dirLen, true, true);
        assertThat(entry.hasSkipTable()).isTrue();
        assertThat(V10PostingList.usesSeparateDirCursor(entry, 4096)).isTrue();
        assertThat(V10PostingList.dirWindowBytes(entry, 4096)).isGreaterThanOrEqualTo(0);

        AtomicInteger loads = new AtomicInteger();
        InMemoryPageSource rowsSrc = new InMemoryPageSource(rowBytes, "stand.rows", 4096, loads);
        InMemoryPageSource posSrc = new InMemoryPageSource(posBytes, "stand.pos", 4096, new AtomicInteger());

        // 1. Verify advanceShallow, multi-level impacts soundness, blockStartForRow, and cursor independence.
        int[] impFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        byte[] impNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        try (V10PostingList pl = V10PostingList.open(entry, rowsSrc, posSrc, "stand.pos", true, 128))
        {
            // Calling frequencyChecked before positioning throws CorruptIndexException directly (not UncheckedIOException).
            assertThatThrownBy(pl::frequencyChecked).isInstanceOf(CorruptIndexException.class);

            long blkStart0 = pl.blockStartForRow(rows[0]);
            long blkStartMid = pl.blockStartForRow(rows[65 * Bp128.BLOCK_SIZE]);
            long blkStartPast = pl.blockStartForRow(rows[count - 1] + 100);
            assertThat(blkStart0).isEqualTo(blocksStart);
            assertThat(blkStartMid).isGreaterThan(blocksStart).isLessThan(footerOffset);
            assertThat(blkStartPast).isEqualTo(footerOffset);

            for (int targetBlock : new int[]{ 0, 5, 63, 64, 129, 130 })
            {
                int targetIdx = targetBlock * Bp128.BLOCK_SIZE;
                int upTo0 = pl.advanceShallow(rows[targetIdx]);
                assertThat(upTo0).isGreaterThanOrEqualTo(rows[targetIdx]);
                int levels = pl.impactLevelCount();
                assertThat(levels).isEqualTo(1 + V10Bm25Impacts.coarseLevelCount(131));
                int prevUpTo = -1;
                for (int lvl = 0; lvl < levels; lvl++)
                {
                    int upTo = pl.impactDocIdUpTo(lvl);
                    assertThat(upTo).isGreaterThanOrEqualTo(prevUpTo);
                    prevUpTo = upTo;
                    int pairs = pl.loadImpacts(lvl, impFreqs, impNorms);
                    assertThat(pairs).isBetween(1, V10Bm25Impacts.MAX_PARETO_PAIRS);
                    // Verify Pareto skyline soundly dominates the row at targetIdx.
                    int obsFreq = freqs[targetIdx];
                    int obsNorm = norms[rows[targetIdx]] & 0xFF;
                    boolean dominated = false;
                    for (int p = 0; p < pairs; p++)
                    {
                        if (impFreqs[p] >= obsFreq && (impNorms[p] & 0xFF) <= obsNorm)
                            dominated = true;
                    }
                    assertThat(dominated).isTrue();
                }
            }
            assertThat(pl.advanceShallow(rows[count - 1] + 10)).isEqualTo(PostingList.END_OF_STREAM);
            assertThat(pl.loadImpacts(0, impFreqs, impNorms)).isZero();

            // Main posting cursor was never moved by advanceShallow or blockStartForRow.
            assertThat(pl.nextPosting()).isEqualTo(rows[0]);
            // Read 6 single slots in block 0 (crosses SINGLE_FREQ_UNPACK_THRESHOLD=4 from decodeOnePfor to full unpack).
            for (int slot = 0; slot < 6; slot++)
                assertThat(pl.currentBlockFreqAtChecked(slot)).isEqualTo(freqs[slot]);
            assertThatThrownBy(() -> pl.currentBlockFreqAtChecked(-1)).isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> pl.currentBlockFreqAtChecked(Bp128.BLOCK_SIZE)).isInstanceOf(CorruptIndexException.class);

            // Jump to block 65 and verify positions still decode cleanly even with multi-level coarse skip dir.
            int idx65 = 65 * Bp128.BLOCK_SIZE + 7;
            assertThat(pl.advance(rows[idx65])).isEqualTo(rows[idx65]);
            assertThat(pl.frequencyChecked()).isEqualTo(freqs[idx65]);
            int[] gotPos = pl.positions();
            assertThat(gotPos).hasSize(freqs[idx65]);
            for (int p = 0; p < freqs[idx65]; p++)
                assertThat(gotPos[p]).isEqualTo(p * 5 + (idx65 % 3));
        }

        // 2. Shared reusable cursor opens without cloning and reads cleanly without positionsSource.
        V10PageCursor sharedCursor = new V10PageCursor(rowsSrc.clone());
        try (V10PostingList shared = V10PostingList.open(entry, sharedCursor, true))
        {
            assertThat(shared.advance(rows[1000])).isEqualTo(rows[1000]);
            assertThat(shared.frequencyChecked()).isEqualTo(freqs[1000]);
        }
        sharedCursor.release();

        // 3. Corrupt frequency payload throws CorruptIndexException directly from frequencyChecked().
        ByteBuffersDataOutput badBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput badOut = new ByteBuffersIndexOutput(badBuf, "bad.rows", "bad.rows");
        long bStart;
        long bFooter;
        try (V10PostingsWriter bw = V10PostingsWriter.forOutputs(badOut, null, true))
        {
            bw.startList(false);
            bw.addRow(1, 2);
            bw.addRow(3, 5);
            bw.finishList();
            bStart = bw.lastBlocksStart();
            bFooter = bw.lastFooterOffset();
        }
        byte[] badArr = badBuf.toArrayCopy();
        // Tail block layout ends with [freqPayloadLen=3][mode=FREQ_MODE_VINT][f0=2][f1=5].
        badArr[badArr.length - 3] = 99;
        InMemoryPageSource badSrc = new InMemoryPageSource(badArr, "bad.rows", 4096, new AtomicInteger());
        try (V10PostingList badPl = V10PostingList.openExternal(badSrc, null, null, bStart, bFooter, 2, 0, true, false, true))
        {
            assertThat(badPl.nextPosting()).isEqualTo(1);
            assertThatThrownBy(badPl::frequencyChecked).isInstanceOf(CorruptIndexException.class);
        }

        // 4. V10Bm25Impacts.skipInBuffer rejects a 5-byte VInt exceeding Integer.MAX_VALUE.
        ByteBuffer badImpact = ByteBuffer.wrap(new byte[]{ (byte) 0x81, (byte) 0xF0, (byte) 0x80, 0x00, 0x00, 0x00, 0x01 });
        assertThatThrownBy(() -> V10Bm25Impacts.skipInBuffer(badImpact, 0, badImpact.limit(), "bad.impacts"))
            .isInstanceOf(CorruptIndexException.class);

        // 5. Positions still decode exact frequencies when opened with readFrequencies = false.
        try (V10PostingList posNoFreq = V10PostingList.openExternal(rowsSrc, posSrc, "stand.pos", blocksStart, footerOffset,
                                                                    count, dirLen, true, true, false))
        {
            int targetIdx = 15; // after several multi-freq rows in block 0
            assertThat(posNoFreq.advance(rows[targetIdx])).isEqualTo(rows[targetIdx]);
            int[] got = posNoFreq.positions();
            assertThat(got).hasSize(freqs[targetIdx]);
            for (int p = 0; p < freqs[targetIdx]; p++)
                assertThat(got[p]).isEqualTo(p * 5 + (targetIdx % 3));
        }

        // 6. Multi-block list without norms (!hasImpacts) returns 0 from loadImpacts once past end.
        ByteBuffersDataOutput noNormBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput noNormOut = new ByteBuffersIndexOutput(noNormBuf, "nonorm.rows", "nonorm.rows");
        long nnStart;
        long nnFooter;
        int nnDirLen;
        int nnCount = 3 * Bp128.BLOCK_SIZE;
        try (V10PostingsWriter nw = V10PostingsWriter.forOutputs(noNormOut, null, true))
        {
            nw.startList(false);
            for (int i = 0; i < nnCount; i++)
                nw.addRow(i * 2, 1 + (i % 3));
            nw.finishList();
            nnStart = nw.lastBlocksStart();
            nnFooter = nw.lastFooterOffset();
            nnDirLen = nw.lastDirLen();
            nw.complete();
        }
        InMemoryPageSource nnSrc = new InMemoryPageSource(noNormBuf.toArrayCopy(), "nonorm.rows", 4096, new AtomicInteger());
        try (V10PostingList nnPl = V10PostingList.openExternal(nnSrc, null, null, nnStart, nnFooter, nnCount, nnDirLen, true, false, true))
        {
            assertThat(nnPl.advanceShallow(0)).isGreaterThanOrEqualTo(0);
            assertThat(nnPl.loadImpacts(0, impFreqs, impNorms)).isEqualTo(1);
            assertThat(nnPl.advanceShallow(nnCount * 2 + 10)).isEqualTo(PostingList.END_OF_STREAM);
            assertThat(nnPl.loadImpacts(0, impFreqs, impNorms)).isZero();
        }

        // 7. PFOR-128 overflowed frequency (minFreq + delta wraps <= 0) throws CorruptIndexException on both single-slot and full unpack.
        byte[] patchedOvfBytes = buildOverflowedPforBlock("ovf.rows");
        InMemoryPageSource ovfSrc = new InMemoryPageSource(patchedOvfBytes, "ovf.rows", 4096, new AtomicInteger());
        try (V10PostingList ovfPl = V10PostingList.openExternal(ovfSrc, null, null, 0L, patchedOvfBytes.length,
                                                               Bp128.BLOCK_SIZE, 0, true, false, true))
        {
            assertThat(ovfPl.nextPosting()).isEqualTo(0);
            // Slot 0 has delta 0 -> Integer.MAX_VALUE (valid); slot 1 has delta 2 -> wraps negative (corrupt).
            assertThat(ovfPl.currentBlockFreqAtChecked(0)).isEqualTo(Integer.MAX_VALUE);
            assertThatThrownBy(() -> ovfPl.currentBlockFreqAtChecked(1))
                .isInstanceOf(CorruptIndexException.class);
        }
        // Trigger full-block unpack after SINGLE_FREQ_UNPACK_THRESHOLD valid single-slot reads on slot 0 -> rejects slot 1 <= 0.
        try (V10PostingList ovfPl2 = V10PostingList.openExternal(ovfSrc, null, null, 0L, patchedOvfBytes.length,
                                                                Bp128.BLOCK_SIZE, 0, true, false, true))
        {
            assertThat(ovfPl2.nextPosting()).isEqualTo(0);
            for (int k = 0; k < V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD; k++)
                assertThat(ovfPl2.currentBlockFreqAtChecked(0)).isEqualTo(Integer.MAX_VALUE);
            assertThatThrownBy(() -> ovfPl2.currentBlockFreqAtChecked(0))
                .isInstanceOf(CorruptIndexException.class);
        }

        // 8. Large multi-page skip directory (> COARSE_SEARCH_MIN_GROUPS = 1024 groups) verifies
        //    bounded IntWindow directory loads and deferred coarse-level loading.
        int bigBlocks = 1040 * 8; // 1040 groups (> 1024)
        int bigCount = bigBlocks * Bp128.BLOCK_SIZE;
        byte[] bigNorms = new byte[bigCount];
        for (int i = 0; i < bigCount; i++)
            bigNorms[i] = V10Bm25Impacts.encodeNorm(10 + (i & 31));
        ByteBuffersDataOutput bigBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput bigOut = new ByteBuffersIndexOutput(bigBuf, "big.rows", "big.rows");
        long bigStart;
        long bigFooter;
        int bigDirLen;
        try (V10PostingsWriter bw = V10PostingsWriter.forOutputs(bigOut, null, true))
        {
            bw.setEncodedDocLengths(bigNorms);
            bw.startList(false);
            for (int i = 0; i < bigCount; i++)
                bw.addRow(i, 1 + (i & 3));
            bw.finishList();
            bigStart = bw.lastBlocksStart();
            bigFooter = bw.lastFooterOffset();
            bigDirLen = bw.lastDirLen();
            bw.complete();
        }
        byte[] bigBytes = bigBuf.toArrayCopy();
        V10SectionB.Entry bigEntry = V10SectionB.Entry.external(bigCount, bigStart, bigFooter, bigDirLen, true, false);
        assertThat(bigDirLen).isGreaterThan(4096 * 4);
        assertThat(V10PostingList.dirWindowBytes(bigEntry, 4096)).isGreaterThan(0);

        // Sequential advances across 200 consecutive groups stay tightly bounded in total page loads.
        AtomicInteger bigLoads = new AtomicInteger();
        InMemoryPageSource bigSrc = new InMemoryPageSource(bigBytes, "big.rows", 4096, bigLoads);
        try (V10PostingList bigPl = V10PostingList.open(bigEntry, bigSrc, true))
        {
            for (int g = 0; g < 200; g++)
            {
                int targetRow = (g * 8 + 4) * Bp128.BLOCK_SIZE + 17;
                assertThat(bigPl.advance(targetRow)).isEqualTo(targetRow);
            }
        }
        // 200 posting-block loads plus far fewer than 100 directory page loads via IntWindow caching.
        assertThat(bigLoads.get()).isLessThan(300);

        // On a >COARSE_SEARCH_MIN_GROUPS list, corrupt coarse skip levels fail both deep advance and advanceShallow.
        byte[] badCoarseBytes = bigBytes.clone();
        int numGroups = 1040;
        long p = alignInPageForTest(bigFooter + 1L, Integer.BYTES);
        p += (long) numGroups * Integer.BYTES;
        boolean wide = (badCoarseBytes[(int) bigFooter] & 1) != 0;
        if (wide)
            p = alignInPageForTest(p, Long.BYTES) + (long) (numGroups - 1) * Long.BYTES;
        else
            p += (long) (numGroups - 1) * Integer.BYTES;
        p = alignInPageForTest(p, Integer.BYTES);
        int gDataLen = ByteBuffer.wrap(badCoarseBytes, (int) p, 4).order(ByteOrder.BIG_ENDIAN).getInt();
        long coarseStart = p + Integer.BYTES + (long) numGroups * Integer.BYTES + gDataLen;
        badCoarseBytes[(int) coarseStart] = 99; // invalid coarse level count

        InMemoryPageSource badCoarseSrc = new InMemoryPageSource(badCoarseBytes, "badcoarse.rows", 4096, new AtomicInteger());
        try (V10PostingList badCoarsePl = V10PostingList.open(bigEntry, badCoarseSrc, true))
        {
            assertThatThrownBy(() -> badCoarsePl.advanceShallow(0))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining("Invalid coarse skip level count");
        }

        // On a multi-level list with <= COARSE_SEARCH_MIN_GROUPS (128 groups = 1024 blocks, 2 coarse levels),
        // corrupt coarse skip levels do NOT break sequential advance (deferred coarse load) but fail advanceShallow.
        int medBlocks = 128 * 8;
        int medCount = medBlocks * Bp128.BLOCK_SIZE;
        byte[] medNorms = new byte[medCount];
        for (int i = 0; i < medCount; i++)
            medNorms[i] = V10Bm25Impacts.encodeNorm(10 + (i & 31));
        ByteBuffersDataOutput medBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput medOut = new ByteBuffersIndexOutput(medBuf, "med.rows", "med.rows");
        long medStart;
        long medFooter;
        int medDirLen;
        try (V10PostingsWriter mw = V10PostingsWriter.forOutputs(medOut, null, true))
        {
            mw.setEncodedDocLengths(medNorms);
            mw.startList(false);
            for (int i = 0; i < medCount; i++)
                mw.addRow(i, 1 + (i & 3));
            mw.finishList();
            medStart = mw.lastBlocksStart();
            medFooter = mw.lastFooterOffset();
            medDirLen = mw.lastDirLen();
            mw.complete();
        }
        byte[] medBadCoarse = medBuf.toArrayCopy();
        int medGroups = 128;
        long mp = alignInPageForTest(medFooter + 1L, Integer.BYTES);
        mp += (long) medGroups * Integer.BYTES;
        boolean medWide = (medBadCoarse[(int) medFooter] & 1) != 0;
        if (medWide)
            mp = alignInPageForTest(mp, Long.BYTES) + (long) (medGroups - 1) * Long.BYTES;
        else
            mp += (long) (medGroups - 1) * Integer.BYTES;
        mp = alignInPageForTest(mp, Integer.BYTES);
        int medGDataLen = ByteBuffer.wrap(medBadCoarse, (int) mp, 4).order(ByteOrder.BIG_ENDIAN).getInt();
        long medCoarseStart = mp + Integer.BYTES + (long) medGroups * Integer.BYTES + medGDataLen;
        medBadCoarse[(int) medCoarseStart] = 99;

        V10SectionB.Entry medEntry = V10SectionB.Entry.external(medCount, medStart, medFooter, medDirLen, true, false);
        InMemoryPageSource medBadSrc = new InMemoryPageSource(medBadCoarse, "medbad.rows", 4096, new AtomicInteger());
        try (V10PostingList medPl = V10PostingList.open(medEntry, medBadSrc, true))
        {
            for (int g = 0; g < 40; g++)
            {
                int targetRow = (g * 8) * Bp128.BLOCK_SIZE;
                assertThat(medPl.advance(targetRow)).isEqualTo(targetRow);
            }
            assertThatThrownBy(() -> medPl.advanceShallow(0))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining("Invalid coarse skip level count");
        }
    }

    @Test
    public void testPrepareCurrentBlockFrequenciesAndFastPath() throws IOException
    {
        // 5 blocks exercising ALL_ONE, CONSTANT, PFOR128_MIN1, PFOR128 (minFreq > 1), and VINT tail.
        int fullBlocks = 4;
        int tailCount = 17;
        int total = fullBlocks * Bp128.BLOCK_SIZE + tailCount;
        int[] freqs = new int[total];
        for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            freqs[i] = 1; // block 0 - ALL_ONE
        for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            freqs[Bp128.BLOCK_SIZE + i] = 7; // block 1 - CONSTANT
        for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            freqs[2 * Bp128.BLOCK_SIZE + i] = 1 + (i % 5); // block 2 - PFOR128_MIN1
        for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            freqs[3 * Bp128.BLOCK_SIZE + i] = 10 + (i % 6); // block 3 - PFOR128 (minFreq = 10)
        for (int i = 0; i < tailCount; i++)
            freqs[4 * Bp128.BLOCK_SIZE + i] = 2 + (i % 4); // block 4 - VINT tail

        ByteBuffersDataOutput outBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput out = new ByteBuffersIndexOutput(outBuf, "prep.rows", "prep.rows");
        long blocksStart;
        long footerOffset;
        int dirLen;
        try (V10PostingsWriter w = V10PostingsWriter.forOutputs(out, null, true))
        {
            w.startList(false);
            for (int i = 0; i < total; i++)
                w.addRow(i * 3, freqs[i]);
            w.finishList();
            blocksStart = w.lastBlocksStart();
            footerOffset = w.lastFooterOffset();
            dirLen = w.lastDirLen();
            w.complete();
        }
        InMemoryPageSource src = new InMemoryPageSource(outBuf.toArrayCopy(), "prep.rows", 4096, new AtomicInteger());

        // 1. Exercise ALL_ONE, CONSTANT, PFOR128_MIN1, PFOR128, and VINT tail with sparse/dense hints and fast paths.
        try (V10PostingList pl = V10PostingList.openExternal(src, null, null, blocksStart, footerOffset, total, dirLen, true, false, true))
        {
            // Block 0 (ALL_ONE).
            assertThat(pl.loadBlock(0)).isEqualTo(Bp128.BLOCK_SIZE);
            assertThat(pl.currentBlockFreqAtChecked(0)).isEqualTo(1);
            assertThat(pl.currentBlockFreqAt(5)).isEqualTo(1);
            pl.prepareCurrentBlockFrequencies(128);
            assertThat(pl.currentBlockFreqAtChecked(127)).isEqualTo(1);

            // Block 1 (CONSTANT = 7).
            assertThat(pl.loadBlock(1)).isEqualTo(Bp128.BLOCK_SIZE);
            assertThat(pl.currentBlockFreqAt(0)).isEqualTo(7);
            assertThat(pl.currentBlockFreqAtChecked(100)).isEqualTo(7);

            // Block 2 (PFOR128_MIN1) - sparse hint, single-slot read, then dense hint and idempotent prepare.
            assertThat(pl.loadBlock(2)).isEqualTo(Bp128.BLOCK_SIZE);
            pl.prepareCurrentBlockFrequencies(0);
            pl.prepareCurrentBlockFrequencies(V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD);
            assertThat(pl.currentBlockFreqAtChecked(3)).isEqualTo(freqs[2 * Bp128.BLOCK_SIZE + 3]);
            pl.prepareCurrentBlockFrequencies(V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD);
            pl.prepareCurrentBlockFrequencies(Bp128.BLOCK_SIZE);
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            {
                assertThat(pl.currentBlockFreqAt(i)).isEqualTo(freqs[2 * Bp128.BLOCK_SIZE + i]);
                assertThat(pl.currentBlockFreqAtChecked(i)).isEqualTo(freqs[2 * Bp128.BLOCK_SIZE + i]);
            }
            assertThat(pl.currentBlockFreqAt(-1)).isEqualTo(1);
            assertThat(pl.currentBlockFreqAt(Bp128.BLOCK_SIZE)).isEqualTo(1);
            assertThatThrownBy(() -> pl.currentBlockFreqAtChecked(-1)).isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> pl.currentBlockFreqAtChecked(Bp128.BLOCK_SIZE)).isInstanceOf(CorruptIndexException.class);

            // Block 3 (PFOR128 minFreq=10) - eager unpack directly before any read + frequency()/frequencyChecked().
            int b3FirstRow = 3 * Bp128.BLOCK_SIZE * 3;
            assertThat(pl.advance(b3FirstRow)).isEqualTo(b3FirstRow);
            pl.prepareCurrentBlockFrequencies(Bp128.BLOCK_SIZE);
            assertThat(pl.frequency()).isEqualTo(freqs[3 * Bp128.BLOCK_SIZE]);
            assertThat(pl.frequencyChecked()).isEqualTo(freqs[3 * Bp128.BLOCK_SIZE]);
            for (int i = 1; i < Bp128.BLOCK_SIZE; i++)
            {
                assertThat(pl.nextPosting()).isEqualTo((3 * Bp128.BLOCK_SIZE + i) * 3);
                assertThat(pl.frequency()).isEqualTo(freqs[3 * Bp128.BLOCK_SIZE + i]);
                assertThat(pl.frequencyChecked()).isEqualTo(freqs[3 * Bp128.BLOCK_SIZE + i]);
            }

            // Block 4 (VINT tail).
            assertThat(pl.loadBlock(4)).isEqualTo(tailCount);
            pl.prepareCurrentBlockFrequencies(tailCount);
            for (int i = 0; i < tailCount; i++)
                assertThat(pl.currentBlockFreqAtChecked(i)).isEqualTo(freqs[4 * Bp128.BLOCK_SIZE + i]);
        }

        // 2. readFrequencies = false leaves prepareCurrentBlockFrequencies as a no-op returning 1.
        try (V10PostingList noFreq = V10PostingList.openExternal(src, null, null, blocksStart, footerOffset, total, dirLen, true, false, false))
        {
            assertThat(noFreq.loadBlock(2)).isEqualTo(Bp128.BLOCK_SIZE);
            noFreq.prepareCurrentBlockFrequencies(Bp128.BLOCK_SIZE);
            assertThat(noFreq.currentBlockFreqAt(3)).isEqualTo(1);
            assertThat(noFreq.currentBlockFreqAtChecked(3)).isEqualTo(1);
        }

        // 3. Bp128.unpackPforPositive accepts Integer.MAX_VALUE and rejects wrap to 0, -1, and Integer.MIN_VALUE.
        int[] validOut = new int[Bp128.BLOCK_SIZE];
        byte[] pforScratch = new byte[Bp128.BLOCK_SIZE * 4];
        int[] pforWordScratch = new int[Bp128.BLOCK_SIZE];
        {
            ByteBuffer okBuf = ByteBuffer.allocate(7).order(ByteOrder.BIG_ENDIAN);
            okBuf.put((byte) (Bp128.PFOR_FLAG_HAS_EXCEPTIONS | Bp128.PFOR_FLAG_WIDE_EXCEPTIONS));
            okBuf.put((byte) 1);
            okBuf.put((byte) 7);
            okBuf.putInt(Integer.MAX_VALUE - 1);
            V10PageCursor cur = new V10PageCursor(new InMemoryPageSource(okBuf.array(), "okpfor.rows", 4096, new AtomicInteger()));
            Bp128.unpackPforPositive(cur, 1, validOut, pforScratch, pforWordScratch);
            assertThat(validOut[7]).isEqualTo(Integer.MAX_VALUE);
            assertThat(validOut[0]).isEqualTo(1);
        }
        int[] badCases = new int[]{ -1, -2, Integer.MAX_VALUE };
        for (int badDelta : badCases)
        {
            // Wide exception encoding with bw=0, excCount=1, pos=7, and high=badDelta.
            ByteBuffer pforBuf = ByteBuffer.allocate(7).order(ByteOrder.BIG_ENDIAN);
            pforBuf.put((byte) (Bp128.PFOR_FLAG_HAS_EXCEPTIONS | Bp128.PFOR_FLAG_WIDE_EXCEPTIONS));
            pforBuf.put((byte) 1);
            pforBuf.put((byte) 7);
            pforBuf.putInt(badDelta);
            InMemoryPageSource pforSrc = new InMemoryPageSource(pforBuf.array(), "badpfor.rows", 4096, new AtomicInteger());
            V10PageCursor cur = new V10PageCursor(pforSrc);
            int[] out128 = new int[Bp128.BLOCK_SIZE];
            assertThatThrownBy(() -> Bp128.unpackPforPositive(cur, 1, out128, pforScratch, pforWordScratch))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining("Invalid posting frequency");
        }

        // 4. Observable threshold behavior on an overflowed block (slot 0 valid, slot 1 wraps negative).
        //    A sparse hint keeps single-slot decode active (reading slot 0 succeeds); exceeding the remaining
        //    single-slot budget triggers full-block unpack and rejects the damaged block immediately.
        byte[] patchedBytes = buildOverflowedPforBlock("ovfprep.rows");
        InMemoryPageSource ovfSrc = new InMemoryPageSource(patchedBytes, "ovfprep.rows", 4096, new AtomicInteger());
        try (V10PostingList ovfPl = V10PostingList.openExternal(ovfSrc, null, null, 0L, patchedBytes.length,
                                                               Bp128.BLOCK_SIZE, 0, true, false, true))
        {
            assertThat(ovfPl.loadBlock(0)).isEqualTo(Bp128.BLOCK_SIZE);
            ovfPl.prepareCurrentBlockFrequencies(V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD);
            assertThat(ovfPl.currentBlockFreqAtChecked(0)).isEqualTo(Integer.MAX_VALUE);
            assertThat(ovfPl.currentBlockFreqAtChecked(0)).isEqualTo(Integer.MAX_VALUE);
            // Prior singleFreqReads=2 leaves budget 2 (expectedReads=2 stays lazy); after a third read leaves
            // budget 1, expectedReads=1 stays lazy and expectedReads=2 triggers full unpack.
            ovfPl.prepareCurrentBlockFrequencies(2);
            assertThat(ovfPl.currentBlockFreqAtChecked(0)).isEqualTo(Integer.MAX_VALUE);
            ovfPl.prepareCurrentBlockFrequencies(1);
            assertThatThrownBy(() -> ovfPl.prepareCurrentBlockFrequencies(2))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining("Invalid posting frequency");
        }
        try (V10PostingList ovfPl2 = V10PostingList.openExternal(ovfSrc, null, null, 0L, patchedBytes.length,
                                                                Bp128.BLOCK_SIZE, 0, true, false, true))
        {
            assertThat(ovfPl2.loadBlock(0)).isEqualTo(Bp128.BLOCK_SIZE);
            assertThatThrownBy(() -> ovfPl2.prepareCurrentBlockFrequencies(V10PostingList.SINGLE_FREQ_UNPACK_THRESHOLD + 1))
                .isInstanceOf(CorruptIndexException.class)
                .hasMessageContaining("Invalid posting frequency");
        }
    }

    private static byte[] buildOverflowedPforBlock(String name) throws IOException
    {
        ByteBuffersDataOutput ovfBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput ovfOut = new ByteBuffersIndexOutput(ovfBuf, name, name);
        long ovfFooter;
        try (V10PostingsWriter ow = V10PostingsWriter.forOutputs(ovfOut, null, true))
        {
            ow.startList(false);
            for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
                ow.addRow(i * 2, i == 0 ? 10 : 12); // minFreq = 10 > 1 writes FREQ_MODE_PFOR128
            ow.finishList();
            assertThat(ow.lastBlocksStart()).isZero();
            ovfFooter = ow.lastFooterOffset();
            ow.complete();
        }
        byte[] origOvf = ovfBuf.toArrayCopy();
        int freqPayloadPos = (int) ovfFooter - 2;
        while (freqPayloadPos > 0 && (origOvf[freqPayloadPos] != V10PostingsWriter.FREQ_MODE_PFOR128 || origOvf[freqPayloadPos + 1] != 10))
            freqPayloadPos--;
        assertThat(freqPayloadPos).isGreaterThan(0);
        int lenBytePos = freqPayloadPos - 1;
        ByteBuffersDataOutput patchedOvf = new ByteBuffersDataOutput();
        patchedOvf.writeBytes(origOvf, 0, lenBytePos);
        patchedOvf.writeByte((byte) ((origOvf[lenBytePos] & 0xFF) + 4));
        patchedOvf.writeByte((byte) V10PostingsWriter.FREQ_MODE_PFOR128);
        ByteBuffersIndexOutput vOut = new ByteBuffersIndexOutput(patchedOvf, "v", "v");
        org.apache.cassandra.utils.vint.VIntCoding.writeUnsignedVInt32(Integer.MAX_VALUE, new V10PageCursor.PageAwareOutput(vOut));
        patchedOvf.writeBytes(origOvf, freqPayloadPos + 2, (int) ovfFooter - (freqPayloadPos + 2));
        return patchedOvf.toArrayCopy();
    }

    private static long alignInPageForTest(long pos, int align)
    {
        int offInPage = (int) (pos & (org.apache.cassandra.io.util.PageAware.PAGE_SIZE - 1));
        int pad = (-offInPage) & (align - 1);
        if (offInPage + pad + align > org.apache.cassandra.io.util.PageAware.PAGE_SIZE)
            return org.apache.cassandra.io.util.PageAware.padded(pos);
        return pos + pad;
    }

    private static int[] buildSkewed(Random rng, int baseBw, int excCount, int excVal)
    {
        int[] vals = new int[Bp128.BLOCK_SIZE];
        int mask = baseBw == 0 ? 0 : (1 << baseBw) - 1;
        for (int i = 0; i < Bp128.BLOCK_SIZE; i++)
            vals[i] = baseBw == 0 ? 0 : rng.nextInt(mask + 1);
        for (int e = 0; e < excCount; e++)
            vals[(e * 17 + 3) % Bp128.BLOCK_SIZE] = excVal + e;
        return vals;
    }
}
