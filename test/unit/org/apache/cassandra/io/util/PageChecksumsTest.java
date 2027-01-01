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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(Parameterized.class)
public class PageChecksumsTest
{
    @Rule
    public final TemporaryFolder tempFolder = new TemporaryFolder();

    private final boolean mmapped;
    private final int chunkSize;

    @Parameterized.Parameters(name = "mmapped={0}, chunkSize={1}")
    public static Collection<Object[]> parameters()
    {
        return Arrays.asList(new Object[][]{
            { true, PageChecksums.PAGE_BYTES },
            { false, PageChecksums.PAGE_BYTES },
            { false, 4 * PageChecksums.PAGE_BYTES }
        });
    }

    public PageChecksumsTest(boolean mmapped, int chunkSize)
    {
        this.mmapped = mmapped;
        this.chunkSize = chunkSize;
    }

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void tearDown()
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
        ChunksInUse.assertNone();
    }

    @Test
    public void testWriterBytesFormula()
    {
        assertThat(PageChecksums.Writer.bytes(0L)).isEqualTo(0L);
        assertThat(PageChecksums.Writer.bytes(1L)).isEqualTo(4096L);
        assertThat(PageChecksums.Writer.bytes(1023L)).isEqualTo(4096L);
        assertThat(PageChecksums.Writer.bytes(1024L)).isEqualTo(8192L);
        assertThat(PageChecksums.Writer.bytes(2046L)).isEqualTo(8192L);
        assertThat(PageChecksums.Writer.bytes(2047L)).isEqualTo(12288L);
    }

    @Test
    public void testSliceWithNonZeroStartAndMultiChecksumPages() throws IOException
    {
        int dataPages = PageChecksums.CHECKSUMS_PER_PAGE + 7; // 1030 data pages -> 2 checksum pages
        byte[] dataBytes = new byte[dataPages * PageChecksums.PAGE_BYTES];
        new Random(42L).nextBytes(dataBytes);

        File dataFile = new File(tempFolder.newFile("data_slice.db"));
        File metaFile = new File(tempFolder.newFile("meta_slice.db"));
        long startOffset = PageChecksums.PAGE_BYTES; // non-zero start after a 4 KiB header page
        long expectedSliceLen = PageChecksums.Writer.bytes(dataPages);
        assertThat(expectedSliceLen).isEqualTo(2L * PageChecksums.PAGE_BYTES);

        try (SequentialWriter dataSw = new SequentialWriter(dataFile, SequentialWriterOption.DEFAULT);
             PageChecksums.Output dataOut = new PageChecksums.Output(dataSw, () -> new File(tempFolder.newFile("spill_slice.tmp"))))
        {
            dataOut.write(dataBytes);
            dataOut.finishData();
            assertThat(dataOut.checksumCount()).isEqualTo(dataPages);

            try (SequentialWriter metaSw = new SequentialWriter(metaFile, SequentialWriterOption.DEFAULT))
            {
                // Leading unrelated page before startOffset
                metaSw.write(new byte[PageChecksums.PAGE_BYTES]);
                PageChecksums.Writer checksumWriter = new PageChecksums.Writer(metaSw);
                dataOut.copyChecksumsTo(checksumWriter);
                checksumWriter.finish();
                metaSw.finish();
            }
        }
        assertThat(metaFile.length()).isEqualTo(startOffset + expectedSliceLen);

        // Clean read of every page across both checksum pages
        AtomicReference<CorruptSSTableException> reported = new AtomicReference<>();
        PageCheck selfCheck = PageChecksums.selfCheck(metaFile, startOffset, startOffset + expectedSliceLen, reported::set);
        try (FileHandle metaHandle = openHandle(metaFile, selfCheck);
             FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, metaHandle.sharedCopy(), startOffset, 0L, dataBytes.length, reported::set)))
        {
            byte[] readBack = readAll(dataHandle);
            assertThat(readBack).isEqualTo(dataBytes);
            assertThat(reported.get()).isNull();
        }

        // Corrupt data pages at boundary indices 0, 1022, 1023, 1029
        for (int badPage : new int[]{ 0, PageChecksums.CHECKSUMS_PER_PAGE - 1, PageChecksums.CHECKSUMS_PER_PAGE, dataPages - 1 })
        {
            byte[] damagedData = dataBytes.clone();
            damagedData[badPage * PageChecksums.PAGE_BYTES + 13] ^= 0x01;
            File badDataFile = new File(tempFolder.newFile("bad_data_" + badPage + ".db"));
            Files.write(badDataFile.toPath(), damagedData);

            reported.set(null);
            PageCheck sc = PageChecksums.selfCheck(metaFile, startOffset, startOffset + expectedSliceLen, null);
            try (FileHandle metaHandle = openHandle(metaFile, sc);
                 FileHandle badHandle = openHandle(badDataFile, new PageChecksums(badDataFile, metaHandle.sharedCopy(), startOffset, 0L, damagedData.length, reported::set)))
            {
                assertThatThrownBy(() -> readPage(badHandle, (long) badPage * PageChecksums.PAGE_BYTES))
                    .isInstanceOf(CorruptSSTableException.class);
                assertThat(reported.get()).isNotNull();
            }
        }

        // Corrupt checksum page 0 and checksum page 1 inside the non-zero slice [startOffset, startOffset + 8192)
        byte[] metaOrig = Files.readAllBytes(metaFile.toPath());
        for (int badChecksumPage : new int[]{ 0, 1 })
        {
            byte[] badMeta = metaOrig.clone();
            badMeta[(int) startOffset + badChecksumPage * PageChecksums.PAGE_BYTES + 7] ^= 0x80;
            File badMetaFile = new File(tempFolder.newFile("bad_meta_" + badChecksumPage + ".db"));
            Files.write(badMetaFile.toPath(), badMeta);

            reported.set(null);
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.invalidateFileNow(dataFile);
            PageCheck sc = PageChecksums.selfCheck(badMetaFile, startOffset, startOffset + expectedSliceLen, reported::set);
            try (FileHandle badMetaHandle = openHandle(badMetaFile, sc);
                 FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, badMetaHandle.sharedCopy(), startOffset, 0L, dataBytes.length, null)))
            {
                long probeOffset = badChecksumPage == 0 ? 0L : (long) PageChecksums.CHECKSUMS_PER_PAGE * PageChecksums.PAGE_BYTES;
                assertThatThrownBy(() -> readPage(dataHandle, probeOffset))
                    .isInstanceOf(CorruptSSTableException.class);
                assertThat(reported.get()).isNotNull();
            }
        }
    }

    @Test
    public void testNegativeFirstAndSameChunkChecksumOverride() throws IOException
    {
        // Mimic JSON META layout: 2 leading checksum pages [0, 8192) followed by 4 checked data pages [8192, 24576).
        // With chunkSize = 16384, chunk 0 spans [0, 16384) containing BOTH checksum pages and data pages 2..3.
        int leadingPages = 2;
        int checkedDataPages = 4;
        byte[] dataPages = new byte[checkedDataPages * PageChecksums.PAGE_BYTES];
        new Random(99L).nextBytes(dataPages);

        // Compute data page checksums seeded with file page indices 2..5
        byte[] checksumBlock = new byte[leadingPages * PageChecksums.PAGE_BYTES];
        try (DataOutputBuffer buf = new DataOutputBuffer(PageChecksums.PAGE_BYTES))
        {
            PageChecksums.Writer writer = new PageChecksums.Writer(buf);
            for (int i = 0; i < checkedDataPages; i++)
            {
                int pageIdx = leadingPages + i;
                writer.add(PageChecksums.pageChecksum(dataPages, i * PageChecksums.PAGE_BYTES, PageChecksums.PAGE_BYTES, pageIdx));
            }
            writer.finish();
            System.arraycopy(buf.getData(), 0, checksumBlock, 0, PageChecksums.PAGE_BYTES);
            // Write valid self-CRC for empty second checksum page (index 1)
            ByteBuffer secondPage = ByteBuffer.wrap(checksumBlock, PageChecksums.PAGE_BYTES, PageChecksums.PAGE_BYTES)
                                              .slice()
                                              .order(ByteOrder.LITTLE_ENDIAN);
            secondPage.putInt(PageChecksums.SELF_CHECKSUM_OFFSET, PageChecksums.checksumPageSelfCrc(secondPage, 0, 1L));
        }

        byte[] combined = new byte[checksumBlock.length + dataPages.length];
        System.arraycopy(checksumBlock, 0, combined, 0, checksumBlock.length);
        System.arraycopy(dataPages, 0, combined, checksumBlock.length, dataPages.length);

        File metaFile = new File(tempFolder.newFile("self_contained_meta.db"));
        Files.write(metaFile.toPath(), combined);

        long checksumsEnd = (long) leadingPages * PageChecksums.PAGE_BYTES;
        SelfContainedPageCheck check = new SelfContainedPageCheck(metaFile, 0L, checksumsEnd, -leadingPages, combined.length);
        try (FileHandle handle = openHandle(metaFile, check))
        {
            check.attach(handle.rebuffererFactory());
            byte[] readBack = readAll(handle);
            assertThat(readBack).isEqualTo(combined);
        }

        // Flip a bit in data page 2 (which lives in the same 16 KiB chunk as checksum page 0)
        byte[] badData = combined.clone();
        badData[leadingPages * PageChecksums.PAGE_BYTES + 42] ^= 0x04;
        File badDataFile = new File(tempFolder.newFile("self_contained_bad_data.db"));
        Files.write(badDataFile.toPath(), badData);
        SelfContainedPageCheck badDataCheck = new SelfContainedPageCheck(badDataFile, 0L, checksumsEnd, -leadingPages, badData.length);
        try (FileHandle handle = openHandle(badDataFile, badDataCheck))
        {
            badDataCheck.attach(handle.rebuffererFactory());
            assertThatThrownBy(() -> readPage(handle, (long) leadingPages * PageChecksums.PAGE_BYTES))
                .isInstanceOf(CorruptSSTableException.class);
        }

        // Flip a bit in checksum page 0 (self-CRC check catches it)
        byte[] badCrc = combined.clone();
        badCrc[5] ^= 0x02;
        File badCrcFile = new File(tempFolder.newFile("self_contained_bad_crc.db"));
        Files.write(badCrcFile.toPath(), badCrc);
        SelfContainedPageCheck badCrcCheck = new SelfContainedPageCheck(badCrcFile, 0L, checksumsEnd, -leadingPages, badCrc.length);
        try (FileHandle handle = openHandle(badCrcFile, badCrcCheck))
        {
            badCrcCheck.attach(handle.rebuffererFactory());
            assertThatThrownBy(() -> readPage(handle, 0L))
                .isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testPartialLastPageAndExactTailBitFlip() throws IOException
    {
        int totalLen = PageChecksums.PAGE_BYTES + 777;
        byte[] dataBytes = new byte[totalLen];
        new Random(123L).nextBytes(dataBytes);

        File dataFile = new File(tempFolder.newFile("partial_data.db"));
        File checksumsFile = new File(tempFolder.newFile("partial_crc.db"));
        try (SequentialWriter dataSw = new SequentialWriter(dataFile, SequentialWriterOption.DEFAULT);
             PageChecksums.Output dataOut = new PageChecksums.Output(dataSw, () -> new File(tempFolder.newFile("partial_spill.tmp"))))
        {
            dataOut.write(dataBytes);
            dataOut.finishData();
            assertThat(dataOut.checksumCount()).isEqualTo(2L);

            try (SequentialWriter crcSw = new SequentialWriter(checksumsFile, SequentialWriterOption.DEFAULT))
            {
                PageChecksums.Writer writer = new PageChecksums.Writer(crcSw);
                dataOut.copyChecksumsTo(writer);
                writer.finish();
                crcSw.finish();
            }
        }
        assertThat(dataFile.length()).isEqualTo(totalLen);
        assertThat(checksumsFile.length()).isEqualTo(PageChecksums.PAGE_BYTES);

        PageCheck selfCheck = PageChecksums.selfCheck(checksumsFile, 0L, checksumsFile.length(), null);
        try (FileHandle crcHandle = openHandle(checksumsFile, selfCheck);
             FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, crcHandle.sharedCopy(), 0L, 0L, totalLen, null)))
        {
            assertThat(readAll(dataHandle)).isEqualTo(dataBytes);

            // Direct fits() call with a padded 4 KiB buffer ignores bytes past endOfData
            ByteBuffer paddedTail = ByteBuffer.allocate(PageChecksums.PAGE_BYTES);
            paddedTail.put(dataBytes, PageChecksums.PAGE_BYTES, 777);
            Arrays.fill(paddedTail.array(), 777, PageChecksums.PAGE_BYTES, (byte) 0xAB);
            paddedTail.clear();
            PageChecksums directCheck = new PageChecksums(dataFile, crcHandle.rebuffererFactory(), 0L, 0L, totalLen, null);
            assertThat(directCheck.fits(PageChecksums.PAGE_BYTES, paddedTail)).isTrue();
            paddedTail.put(776, (byte) (paddedTail.get(776) ^ 0x01));
            assertThat(directCheck.fits(PageChecksums.PAGE_BYTES, paddedTail)).isFalse();
        }

        // Flip very last byte of partial last page
        byte[] flipped = dataBytes.clone();
        flipped[totalLen - 1] ^= 0x01;
        File badFile = new File(tempFolder.newFile("partial_bad.db"));
        Files.write(badFile.toPath(), flipped);
        try (FileHandle crcHandle = openHandle(checksumsFile, PageChecksums.selfCheck(checksumsFile, 0L, checksumsFile.length(), null));
             FileHandle badHandle = openHandle(badFile, new PageChecksums(badFile, crcHandle.sharedCopy(), 0L, 0L, totalLen, null)))
        {
            assertThatThrownBy(() -> readPage(badHandle, PageChecksums.PAGE_BYTES))
                .isInstanceOf(CorruptSSTableException.class);
        }
    }

    @Test
    public void testLoadedChecksumsOfSecondFile() throws IOException
    {
        int[] pagesBefore = { 0, 5, PageChecksums.CHECKSUMS_PER_PAGE - 1, PageChecksums.CHECKSUMS_PER_PAGE };
        int[] lengths = { 1, PageChecksums.PAGE_BYTES, PageChecksums.PAGE_BYTES + 1, (PageChecksums.CHECKSUMS_PER_PAGE + 3) * PageChecksums.PAGE_BYTES + 9 };
        for (int first : pagesBefore)
        {
            for (int length : lengths)
            {
                byte[] data = new byte[length];
                new Random(length).nextBytes(data);
                File dataFile = new File(tempFolder.newFile());
                Files.write(dataFile.toPath(), data);
                File checksumsFile = new File(tempFolder.newFile());
                try (SequentialWriter out = new SequentialWriter(checksumsFile, SequentialWriterOption.DEFAULT))
                {
                    PageChecksums.Writer writer = new PageChecksums.Writer(out);
                    for (int i = 0; i < first; i++)
                        writer.add(i);
                    for (int from = 0; from < length; from += PageChecksums.PAGE_BYTES)
                        writer.add(PageChecksums.pageChecksum(data, from, Math.min(PageChecksums.PAGE_BYTES, length - from), from / PageChecksums.PAGE_BYTES));
                    writer.finish();
                    out.finish();
                }

                long pages = PageChecksums.pageCount(length);
                PageChecksums.Loaded loaded;
                try (FileHandle handle = openHandle(checksumsFile, PageChecksums.selfCheck(checksumsFile, 0L, checksumsFile.length(), null)))
                {
                    loaded = PageChecksums.Loaded.load(handle, first, pages);
                }
                try (FileHandle handle = openHandle(dataFile, new PageChecksums(dataFile, loaded, first, length, null)))
                {
                    assertThat(readAll(handle)).isEqualTo(data);
                }

                data[length - 1] ^= 0x01;
                File damaged = new File(tempFolder.newFile());
                Files.write(damaged.toPath(), data);
                try (FileHandle handle = openHandle(damaged, new PageChecksums(damaged, loaded, first, length, null)))
                {
                    assertThatThrownBy(() -> readPage(handle, (pages - 1) * PageChecksums.PAGE_BYTES)).isInstanceOf(CorruptSSTableException.class);
                }
            }
        }
    }

    @Test
    public void testSpillToTempFileAndAbortCleanup() throws IOException
    {
        // Normal spill + copyChecksumsTo + close deletes spill file
        File dataFile = new File(tempFolder.newFile("spill_data.db"));
        File checksumsFile = new File(tempFolder.newFile("spill_crc.db"));
        File spillFile = new File(tempFolder.getRoot(), "explicit_spill_normal.tmp");
        byte[] payload = new byte[10 * PageChecksums.PAGE_BYTES];
        new Random(777L).nextBytes(payload);

        try (SequentialWriter sw = new SequentialWriter(dataFile, SequentialWriterOption.DEFAULT);
             PageChecksums.Output out = new PageChecksums.Output(sw, () -> spillFile, 4))
        {
            out.write(payload);
            assertThat(out.hasSpilled()).isTrue();
            assertThat(spillFile.exists()).isTrue();
            out.finishData();
            try (SequentialWriter crcSw = new SequentialWriter(checksumsFile, SequentialWriterOption.DEFAULT))
            {
                PageChecksums.Writer writer = new PageChecksums.Writer(crcSw);
                out.copyChecksumsTo(writer);
                writer.finish();
                crcSw.finish();
            }
        }
        assertThat(spillFile.exists()).isFalse();

        try (FileHandle crcHandle = openHandle(checksumsFile, PageChecksums.selfCheck(checksumsFile, 0L, checksumsFile.length(), null));
             FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, crcHandle.sharedCopy(), 0L, 0L, payload.length, null)))
        {
            assertThat(readAll(dataHandle)).isEqualTo(payload);
        }

        // Abort after spilling deletes spill file and aborts underlying SequentialWriter
        File abortedData = new File(tempFolder.getRoot(), "spill_aborted.db");
        File abortedSpill = new File(tempFolder.getRoot(), "explicit_spill_abort.tmp");
        SequentialWriter abortSw = new SequentialWriter(abortedData, SequentialWriterOption.DEFAULT);
        PageChecksums.Output abortOut = new PageChecksums.Output(abortSw, () -> abortedSpill, 4);
        abortOut.write(payload);
        assertThat(abortOut.hasSpilled()).isTrue();
        assertThat(abortedSpill.exists()).isTrue();
        abortOut.abort();
        assertThat(abortedSpill.exists()).isFalse();

        // Calling close() directly without finishData() flushes & finishes SequentialWriterOption.DEFAULT
        File closeOnlyData = new File(tempFolder.newFile("close_only_data.db"));
        File closeOnlySpill = new File(tempFolder.getRoot(), "close_only_spill.tmp");
        try (SequentialWriter closeSw = new SequentialWriter(closeOnlyData, SequentialWriterOption.DEFAULT);
             PageChecksums.Output closeOut = new PageChecksums.Output(closeSw, () -> closeOnlySpill, 4))
        {
            closeOut.write(payload);
            assertThat(closeOut.hasSpilled()).isTrue();
            assertThat(closeOnlySpill.exists()).isTrue();
        }
        assertThat(closeOnlySpill.exists()).isFalse();
        assertThat(Files.readAllBytes(closeOnlyData.toPath())).isEqualTo(payload);
    }

    @Test
    public void testCrossPagePrimitiveWritesWhileSpilling() throws IOException
    {
        for (int maxInMem : new int[]{ 0, 1 })
        {
            File dataFile = new File(tempFolder.newFile("cross_prim_" + maxInMem + ".db"));
            File crcFile = new File(tempFolder.newFile("cross_prim_crc_" + maxInMem + ".db"));
            File spillFile = new File(tempFolder.getRoot(), "cross_prim_spill_" + maxInMem + ".tmp");

            byte[] expected;
            try (DataOutputBuffer oracle = new DataOutputBuffer(4 * PageChecksums.PAGE_BYTES);
                 SequentialWriter sw = new SequentialWriter(dataFile, SequentialWriterOption.DEFAULT);
                 PageChecksums.Output out = new PageChecksums.Output(sw, () -> spillFile, maxInMem))
            {
                // Page 0 -> 1 boundary: 4,095 bytes + writeInt(0x11223344) crossing page 0/1
                byte[] pad0 = new byte[PageChecksums.PAGE_BYTES - 1];
                Arrays.fill(pad0, (byte) 0x5A);
                oracle.write(pad0);
                out.write(pad0);
                oracle.writeInt(0x11223344);
                out.writeInt(0x11223344);

                // Page 1 -> 2 boundary: pad to 4,092 bytes into page 1 + writeLong crossing page 1/2
                byte[] pad1 = new byte[PageChecksums.PAGE_BYTES - 7];
                Arrays.fill(pad1, (byte) 0x3C);
                oracle.write(pad1);
                out.write(pad1);
                oracle.writeLong(0x0102030405060708L);
                out.writeLong(0x0102030405060708L);

                // Page 2 -> 3 boundary: pad to 4,095 bytes into page 2 + writeShort crossing page 2/3
                byte[] pad2 = new byte[PageChecksums.PAGE_BYTES - 5];
                Arrays.fill(pad2, (byte) 0xA5);
                oracle.write(pad2);
                out.write(pad2);
                oracle.writeShort(0x6677);
                out.writeShort(0x6677);

                out.finishData();
                expected = Arrays.copyOf(oracle.getData(), oracle.getLength());
                assertThat(out.hasSpilled()).isTrue();

                try (SequentialWriter crcSw = new SequentialWriter(crcFile, SequentialWriterOption.DEFAULT))
                {
                    PageChecksums.Writer cw = new PageChecksums.Writer(crcSw);
                    out.copyChecksumsTo(cw);
                    cw.finish();
                    crcSw.finish();
                }
            }
            assertThat(spillFile.exists()).isFalse();

            try (FileHandle crcHandle = openHandle(crcFile, PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
                 FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, crcHandle.sharedCopy(), 0L, 0L, expected.length, null)))
            {
                assertThat(readAll(dataHandle)).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testWriteByteBufferPreservesCallerPosition() throws IOException
    {
        byte[] payload = new byte[5_000];
        new Random(55L).nextBytes(payload);

        for (boolean direct : new boolean[]{ false, true })
        {
            ByteBuffer buf = direct ? ByteBuffer.allocateDirect(payload.length + 16) : ByteBuffer.allocate(payload.length + 16);
            buf.position(7);
            buf.put(payload);
            buf.limit(7 + payload.length).position(7);

            File dataFile = new File(tempFolder.newFile("bb_preserve_" + direct + ".db"));
            File crcFile = new File(tempFolder.newFile("bb_preserve_crc_" + direct + ".db"));
            try (SequentialWriter sw = new SequentialWriter(dataFile, SequentialWriterOption.DEFAULT);
                 PageChecksums.Output out = new PageChecksums.Output(sw, () -> new File(tempFolder.newFile("bb_spill_" + direct + ".tmp"))))
            {
                out.write(buf);
                assertThat(buf.position()).isEqualTo(7);
                assertThat(buf.limit()).isEqualTo(7 + payload.length);
                out.finishData();
                try (SequentialWriter crcSw = new SequentialWriter(crcFile, SequentialWriterOption.DEFAULT))
                {
                    PageChecksums.Writer cw = new PageChecksums.Writer(crcSw);
                    out.copyChecksumsTo(cw);
                    cw.finish();
                    crcSw.finish();
                }
            }
            try (FileHandle crcHandle = openHandle(crcFile, PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
                 FileHandle dataHandle = openHandle(dataFile, new PageChecksums(dataFile, crcHandle.sharedCopy(), 0L, 0L, payload.length, null)))
            {
                assertThat(readAll(dataHandle)).isEqualTo(payload);
            }
        }
    }

    private FileHandle openHandle(File file, PageCheck pageCheck)
    {
        FileHandle.Builder builder = new FileHandle.Builder(file)
                                     .order(ByteOrder.LITTLE_ENDIAN)
                                     .mmapped(mmapped)
                                     .comparePages(pageCheck);
        if (!mmapped)
        {
            builder.bufferSize(chunkSize);
            if (ChunkCache.instance != null)
                builder.withChunkCache(ChunkCache.instance);
        }
        return builder.complete();
    }

    private static byte[] readAll(FileHandle handle)
    {
        byte[] result = new byte[Math.toIntExact(handle.dataLength())];
        Rebufferer rebufferer = handle.instantiateRebufferer(null, ReadPattern.SEQUENTIAL);
        try
        {
            int pos = 0;
            while (pos < result.length)
            {
                Rebufferer.BufferHolder holder = rebufferer.rebuffer(pos);
                try
                {
                    ByteBuffer buf = holder.buffer();
                    int off = (int) (pos - holder.offset());
                    int take = Math.min(result.length - pos, buf.limit() - off);
                    for (int i = 0; i < take; i++)
                        result[pos + i] = buf.get(off + i);
                    pos += take;
                }
                finally
                {
                    holder.release();
                }
            }
        }
        finally
        {
            rebufferer.closeReader();
        }
        return result;
    }

    private static void readPage(FileHandle handle, long offset)
    {
        Rebufferer rebufferer = handle.instantiateRebufferer(null, ReadPattern.SEQUENTIAL);
        try
        {
            Rebufferer.BufferHolder holder = rebufferer.rebuffer(offset);
            holder.release();
        }
        finally
        {
            rebufferer.closeReader();
        }
    }

    /**
     * Subclass mimicking a single file whose checksum pages reside in leading pages of the same file.
     */
    private static final class SelfContainedPageCheck extends PageChecksums
    {
        private final long checksumsStart;
        private final long checksumsEnd;
        private final long firstIndex;
        private final long dataEnd;

        private SelfContainedPageCheck(File file, long checksumsStart, long checksumsEnd, long firstIndex, long dataEnd)
        {
            super(file, null);
            this.checksumsStart = checksumsStart;
            this.checksumsEnd = checksumsEnd;
            this.firstIndex = firstIndex;
            this.dataEnd = dataEnd;
        }

        private void attach(RebuffererFactory rebuffererFactory)
        {
            init(rebuffererFactory, checksumsStart, firstIndex, dataEnd);
        }

        @Override
        public boolean fits(long position, ByteBuffer pages)
        {
            int savedPos = pages.position();
            int savedLim = pages.limit();
            long checkStart = Math.max(checksumsStart, position);
            long checkEnd = Math.min(checksumsEnd, position + (savedLim - savedPos));
            for (long place = checkStart; place < checkEnd; place += PAGE_BYTES)
            {
                int off = savedPos + (int) (place - position);
                if (off + PAGE_BYTES > savedLim)
                    return false;
                if (!isChecksumPageValid(pages, off, (place - checksumsStart) >>> PAGE_SHIFT))
                    return false;
            }
            return super.fits(position, pages);
        }

        @Override
        protected boolean verifyWithChecksumPage(long position,
                                                 ByteBuffer pages,
                                                 long firstPage,
                                                 long endPage,
                                                 long checksumPageOffset)
        {
            int savedPos = pages.position();
            int bufLen = pages.limit() - savedPos;
            if (checksumPageOffset >= position && checksumPageOffset + PAGE_BYTES <= position + bufLen)
                return verifyPages(position, pages, firstPage, endPage, pages, savedPos + (int) (checksumPageOffset - position));

            int chunkBytes = checksums.chunkSize();
            if (chunkBytes > 0 && (checksumPageOffset & -chunkBytes) == (position & -chunkBytes))
            {
                ByteBuffer page = ByteBuffer.allocate(PAGE_BYTES);
                while (page.hasRemaining() && checksums.channel().read(page, checksumPageOffset + page.position()) > 0)
                {
                }
                page.flip();
                return page.limit() == PAGE_BYTES
                       && isChecksumPageValid(page, 0, (checksumPageOffset - checksumsStart) >>> PAGE_SHIFT)
                       && verifyPages(position, pages, firstPage, endPage, page, 0);
            }
            return super.verifyWithChecksumPage(position, pages, firstPage, endPage, checksumPageOffset);
        }
    }
}
