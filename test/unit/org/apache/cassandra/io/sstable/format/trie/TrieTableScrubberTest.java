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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOError;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.ChecksummedSequentialWriter;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class TrieTableScrubberTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static final int PARTITIONS = 20;

    private static final int SCAN_BUFFER_SIZE = 4096;
    /// The size of the trailers of frames that are not larger than [FrameTrailer#MAX_SHORT_LENGTH].
    private static final int TRAILER_SIZE = FrameTrailer.size(1);

    private static volatile boolean failWrites;
    private static volatile int scanReads;

    static
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
    }

    private SSTableFormat<?, ?> previousFormat;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
    }

    public static boolean failWrites()
    {
        return failWrites;
    }

    public static void countScanRead()
    {
        ++scanReads;
    }

    @Before
    public void selectTrieFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
    }

    @After
    public void restoreFormat()
    {
        failWrites = false;
        if (previousFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Test
    public void testOfflineScrubRecoversAllPartitionsWithDamagedIndex() throws Throwable
    {
        IScrubber.ScrubResult result = scrubOffline(writePartitions(), descriptor -> {
            File partitionsFile = descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
            try (RandomAccessFile file = new RandomAccessFile(partitionsFile.toJavaIOFile(), "rw"))
            {
                file.write(new byte[(int) file.length()]);
            }
        });
        assertEquals(PARTITIONS, result.goodPartitions);
        assertEquals(0, result.badPartitions);
        assertPartitions();
    }

    @Test
    public void testOfflineScrubRecoversAllPartitionsWithoutIndex() throws Throwable
    {
        IScrubber.ScrubResult result = scrubOffline(writePartitions(), descriptor -> {
            assertTrue(descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX).tryDelete());
        });
        assertEquals(PARTITIONS, result.goodPartitions);
        assertEquals(0, result.badPartitions);
        assertPartitions();
    }

    @Test
    public void testOfflineScrubOfTruncatedData() throws Throwable
    {
        testOfflineScrubOfTruncatedData(0, -1);
        // There are checksums of chunks that are missing, and the others are still checked.
        testOfflineScrubOfTruncatedData(3 * 4096, -1);
        testOfflineScrubOfTruncatedData(3 * 4096, 4096 + 2048);
    }

    /// Truncates the data that many bytes before the last root, and damages a byte at `damaged` if that is not negative.
    private void testOfflineScrubOfTruncatedData(int missing, int damaged) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value(pk).repeat(20));
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        long length = rootOf(reader, reader.getLast()) - missing;
        // The checksum of the last chunk is of all of it, so none of the partitions there can be told from damaged ones.
        long lastChunk = length / 4096 * 4096;
        assertTrue(lastChunk > 2 * 4096);
        Set<Integer> lost = new HashSet<>();
        for (int pk = 0; pk < 100; pk++)
        {
            long root = rootOf(reader, getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk)));
            long start = reader.frameStart(root);
            long end = reader.frameEnd(start, root);
            if (end > lastChunk || damaged >= 0 && start < 2 * 4096 && end > 4096)
                lost.add(pk);
        }
        IScrubber.ScrubResult result = scrubOffline(reader, descriptor -> {
            File dataFile = descriptor.fileFor(TrieTableFormat.Components.DATA);
            if (damaged >= 0)
                flipBit(dataFile, damaged);
            try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
            {
                file.setLength(length);
            }
        });
        assertEquals(100 - lost.size(), result.goodPartitions);
        assertTrue(result.badPartitions > 0);
        for (int pk = 0; pk < 100; pk++)
            assertEquals(lost.contains(pk), execute("SELECT v FROM %s WHERE pk = ?", pk).isEmpty());
    }

    @Test
    public void testOfflineScrubWithoutChecksums() throws Throwable
    {
        IScrubber.ScrubResult result = scrubOffline(writePartitions(), descriptor -> {
            assertTrue(descriptor.fileFor(TrieTableFormat.Components.CRC).tryDelete());
        });
        assertEquals(PARTITIONS, result.goodPartitions);
        assertEquals(0, result.badPartitions);
        assertPartitions();
    }

    /// The data cannot be checked if `CRC.db` is missing or has too few checksums.
    @Test
    public void testExtendedVerifyWithoutChecksumsFails() throws Throwable
    {
        for (boolean isMissing : new boolean[]{ true, false })
        {
            TrieTableReader reader = writePartitions();
            Descriptor descriptor = reader.descriptor;
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            dropWithoutDeleting(cfs, reader);
            File crcFile = descriptor.fileFor(TrieTableFormat.Components.CRC);
            if (isMissing)
                assertTrue(crcFile.tryDelete());
            else
                Files.write(crcFile.toPath(), Arrays.copyOf(Files.readAllBytes(crcFile.toPath()), Integer.BYTES));

            SSTableReader opened = SSTableReader.openNoValidation(descriptor, descriptor.discoverComponents(), cfs);
            try
            {
                try (IVerifier verifier = opened.getVerifier(cfs, new OutputHandler.LogOutput(), true, IVerifier.options().build()))
                {
                    verifier.verify();
                }
                try (IVerifier verifier = opened.getVerifier(cfs, new OutputHandler.LogOutput(), true, IVerifier.options().extendedVerification(true).build()))
                {
                    String trace = Throwables.getStackTraceAsString(assertThrows(RuntimeException.class, verifier::verify));
                    assertTrue(trace, trace.contains("no checksums"));
                }
                IllegalStateException refused = assertThrows(IllegalStateException.class, () -> TrieTableStructureVerifier.verifyExternal(opened));
                assertTrue(refused.toString(), refused.getMessage().contains("no checksums"));
            }
            finally
            {
                opened.selfRef().release();
            }
        }
    }

    @Test
    public void testReadsOfSSTableWithDamagedIndexFail() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        Descriptor descriptor = reader.descriptor;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        dropWithoutDeleting(cfs, reader);
        File partitionsFile = descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
        try (RandomAccessFile file = new RandomAccessFile(partitionsFile.toJavaIOFile(), "rw"))
        {
            file.write(new byte[(int) file.length()]);
        }

        SSTableReader opened = SSTableReader.openNoValidation(descriptor, descriptor.discoverComponents(), cfs);
        try
        {
            assertThrows(CorruptSSTableException.class, () -> {
                try (ISSTableScanner scanner = opened.getScanner())
                {
                    scanner.hasNext();
                }
            });
        }
        finally
        {
            opened.selfRef().release();
        }
    }

    @Test
    public void testScrubKeepsPartitionWithValueLikeFrameTrailer() throws Throwable
    {
        // Where a value starts in the frame of the only partition.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        byte[] placeholder = new byte[64];
        for (int i = 0; i < placeholder.length; i++)
            placeholder[i] = (byte) (0xA0 + i);
        execute("INSERT INTO %s (pk, v) VALUES (1, ?) USING TIMESTAMP 100", ByteBuffer.wrap(placeholder));
        flush();
        SSTableReader written = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        int valueStart = indexOf(Files.readAllBytes(written.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath()), placeholder, 0);
        assertTrue(valueStart >= 0);

        // The same partition with a value holding, 16 bytes in, a trailer for the frame up to there.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        ByteBuffer value = ByteBuffer.wrap(placeholder.clone());
        value.position(16);
        value.put(trailer(valueStart + 16)).flip();
        value.limit(value.capacity());
        execute("INSERT INTO %s (pk, v) VALUES (1, ?) USING TIMESTAMP 100", value);
        flush();
        TrieTableReader reader = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        assertEquals(valueStart, indexOf(Files.readAllBytes(reader.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath()), value.array(), 0));

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(1, result.goodPartitions);
        assertEquals(0, result.badPartitions);
        assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row(value));
    }

    @Test
    public void testScrubSkipsOnlyPartitionsInDamagedChunk() throws Throwable
    {
        testScrubSkipsOnlyPartitionsInDamagedChunk("{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", 1.0);
        // The damaged data reads without an error if its checksum is not checked.
        testScrubSkipsOnlyPartitionsInDamagedChunk("{'class': 'NoopCompressor', 'chunk_length_in_kb': 4}", 0.0);
        testScrubSkipsOnlyPartitionsInDamagedChunk("{'enabled': false}", 0.0);
    }

    private void testScrubSkipsOnlyPartitionsInDamagedChunk(String compression, double crcCheckChance) throws Throwable
    {
        int chunkLength = 4096;
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND crc_check_chance = " + crcCheckChance +
                    " AND compression = " + compression);
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, String.join("", Collections.nCopies(20, value(pk))));
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertTrue(reader.uncompressedLength() > 3 * chunkLength);

        Set<Integer> damaged = new HashSet<>();
        for (int pk = 0; pk < 100; pk++)
        {
            long root = rootOf(reader, getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk)));
            if (reader.frameStart(root) < 2 * chunkLength && reader.frameEnd(reader.frameStart(root), root) > chunkLength)
                damaged.add(pk);
        }
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        long position = chunkLength + chunkLength / 2;
        if (reader.compression)
        {
            CompressionMetadata.Chunk chunk = reader.getCompressionMetadata().chunkFor(chunkLength);
            position = chunk.offset + chunk.length / 2;
        }
        flipBit(dataFile, position);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(100 - damaged.size(), result.goodPartitions);
        assertTrue(result.badPartitions > 0);
        for (int pk = 0; pk < 100; pk++)
            assertEquals(damaged.contains(pk), execute("SELECT v FROM %s WHERE pk = ?", pk).isEmpty());
    }

    private static void flipBit(File file, long position) throws IOException
    {
        try (RandomAccessFile raw = new RandomAccessFile(file.toJavaIOFile(), "rw"))
        {
            raw.seek(position);
            int value = raw.read();
            raw.seek(position);
            raw.write(value ^ 1);
        }
    }

    @Test
    @BMRule(name = "Count the reads of the scan",
            targetClass = "RandomAccessReader",
            targetMethod = "reBufferAt",
            targetLocation = "AT ENTRY",
            action = "org.apache.cassandra.io.sstable.format.trie.TrieTableScrubberTest.countScanRead()")
    public void testScanOfManyDamagedTrailersIsLinear() throws Throwable
    {
        int frames = 20_000;
        try (DataOutputBuffer data = new DataOutputBuffer())
        {
            for (int i = 0; i < frames; i++)
                data.write(i % 10 < 2 ? frame(i, new byte[100]) : withDamagedTrailer(frame(i, new byte[100])));
            scanReads = 0;
            assertEquals(frames / 5, scan(data.toByteArray(), 1000).size());
            long blocks = data.getLength() / SCAN_BUFFER_SIZE;
            assertTrue(scanReads + " reads for " + blocks + " blocks", scanReads < 10 * blocks);
        }
    }

    @Test
    public void testScanFindsFramesHoldingBytesLikeFrames() throws Throwable
    {
        byte[] first = frame(1, new byte[50]);
        byte[] last = frame(9, new byte[70]);
        byte[] inner = frame(5, new byte[20]);
        byte[] trailer = Arrays.copyOfRange(inner, inner.length - TRAILER_SIZE, inner.length);

        List<byte[]> bodies = List.of(concat(new byte[3], inner, new byte[3]),
                                      concat(inner, inner),
                                      concat(trailer, new byte[100], trailer));
        for (byte[] body : bodies)
        {
            byte[] frame = frame(3, body);
            assertScan(concat(first, frame, last), first, frame, last);
            // Also when the frame follows one that is damaged.
            assertScan(concat(withDamagedTrailer(first), frame, last), frame, last);
        }

        // A valid trailer for the data before it, in a frame that goes on after it.
        byte[] prefix = frame(3, new byte[40]);
        byte[] longer = frame(3, concat(prefix, new byte[40]));
        assertScan(concat(first, longer, last), first, longer, last);
        assertScan(concat(withDamagedTrailer(first), longer, last), longer, last);

        // A trailer that names the start of an earlier frame, or of a damaged one.
        for (byte[] earlier : new byte[][]{ first, withDamagedTrailer(first) })
        {
            byte[] naming = frame(4, trailer(earlier.length + prefix.length));
            if (earlier == first)
                assertScan(concat(earlier, prefix, naming, last), earlier, prefix, naming, last);
            else
                assertScan(concat(earlier, prefix, naming, last), prefix, naming, last);
        }
    }

    @Test
    public void testScanFindsFrameWithMagicInTwoBlocks() throws Throwable
    {
        int emptyLength = frame(1, new byte[0]).length;
        for (int inNextBlock = 0; inNextBlock <= FrameTrailer.MAGIC_SIZE; inNextBlock++)
        {
            byte[] frame = frame(1, new byte[SCAN_BUFFER_SIZE + inNextBlock - emptyLength]);
            assertEquals(SCAN_BUFFER_SIZE + inNextBlock, frame.length);
            for (int rest = 1; rest <= 5; rest++)
                assertScan(concat(frame, new byte[rest]), frame);
        }
    }

    @Test
    public void testScanSkipsFrameWithInvalidKeyLength() throws Throwable
    {
        byte[] first = frame(1, new byte[50]);
        byte[] last = frame(9, new byte[70]);
        byte[] invalid = frame(ByteBuffer.allocate(FBUtilities.MAX_UNSIGNED_SHORT + 1), new byte[20]);
        assertScan(concat(first, invalid, last), first, last);
        // Also when it is found by a search.
        assertScan(concat(first, invalid, new byte[10], last), first, last);
    }

    @Test
    public void testScanFindsLongFrames() throws Throwable
    {
        byte[] first = frame(1, new byte[50]);
        byte[] last = frame(9, new byte[70]);
        int emptyLength = frame(3, new byte[0]).length - TRAILER_SIZE;
        for (int length : new int[]{ FrameTrailer.MAX_SHORT_LENGTH - 1, FrameTrailer.MAX_SHORT_LENGTH, FrameTrailer.MAX_SHORT_LENGTH + 1, 1 << 17 })
        {
            byte[] frame = frame(3, new byte[length - emptyLength]);
            assertEquals(length + FrameTrailer.size(length), frame.length);
            assertScan(concat(first, frame, last), first, frame, last);
            assertScan(concat(frame, new byte[10], last), frame, last);
        }
    }

    @Test
    public void testScanOfFilesShorterThanFrame() throws Throwable
    {
        for (int length : new int[]{ 0, 1, 2, 3, 4, Long.BYTES, TRAILER_SIZE, TRAILER_SIZE + 1 })
            assertScan(new byte[length]);
        assertScan(trailer(1));
    }

    @Test
    public void testScanFindsFrameBetweenDamagedChunks() throws Throwable
    {
        int chunkLength = 4096;
        // The trailer of the second frame is in the second chunk, or partly in the third.
        for (int inNextChunk = 0; inNextChunk < FrameTrailer.END_SIZE; inNextChunk++)
        {
            byte[] first = paddedFrame(1, 1000, new byte[0]);
            byte[] second = paddedFrame(2, 2 * chunkLength + inNextChunk - first.length, new byte[0]);
            byte[] third = paddedFrame(3, 200, new byte[0]);
            // Holds what looks like a frame that starts after something else than a frame.
            byte[] fourth = paddedFrame(4, 2 * chunkLength - inNextChunk - third.length, concat(new byte[20], paddedFrame(5, 30, new byte[0])));
            fourth[20 + 30 - FrameTrailer.MAGIC_SIZE - 1] -= 5;
            byte[] fifth = paddedFrame(6, 300, new byte[0]);
            byte[] data = concat(first, second, third, fourth, fifth);
            assertEquals(4 * chunkLength + fifth.length, data.length);

            assertFrames(data, scanCompressed(data, chunkLength, 1, 3), first, third, fifth);
            assertFrames(data, scanUncompressed(data, chunkLength, 1, 3), first, third, fifth);
        }
    }

    @Test
    public void testScanFindsAllFramesOutsideOfDamagedChunks() throws Throwable
    {
        int chunkLength = 4096;
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int run = 0; run < 100; run++)
        {
            try (DataOutputBuffer data = new DataOutputBuffer())
            {
                List<Long> ends = new ArrayList<>();
                int frames = 1 + random.nextInt(60);
                for (int i = 0; i < frames; i++)
                {
                    byte[] body = new byte[random.nextInt(random.nextInt(10) == 0 ? 3 * chunkLength : 800)];
                    random.nextBytes(body);
                    data.write(frame(i, body));
                    ends.add((long) data.getLength());
                }
                int chunks = (data.getLength() + chunkLength - 1) / chunkLength;
                Set<Integer> damaged = new HashSet<>();
                for (int i = random.nextInt(3); i >= 0; i--)
                    damaged.add(random.nextInt(chunks));

                Set<Long> expected = new HashSet<>();
                long start = 0;
                for (long end : ends)
                {
                    if (!isDamaged(damaged, start, end, chunkLength))
                        expected.add(start);
                    start = end;
                }
                int[] damagedChunks = damaged.stream().mapToInt(i -> i).toArray();
                List<TrieTableFrameScanner.Frame> found = random.nextBoolean() ? scanCompressed(data.toByteArray(), chunkLength, damagedChunks)
                                                                               : scanUncompressed(data.toByteArray(), chunkLength, damagedChunks);
                // The others can only be found by their ends.
                for (TrieTableFrameScanner.Frame frame : found)
                    assertTrue("Seed " + seed + ", run " + run, expected.remove(frame.start) || isDamaged(damaged, frame.start, frame.end, chunkLength));
                assertTrue("Seed " + seed + ", run " + run, expected.isEmpty());
            }
        }
    }

    private static boolean isDamaged(Set<Integer> damagedChunks, long start, long end, int chunkLength)
    {
        return damagedChunks.stream().anyMatch(chunk -> start < (chunk + 1L) * chunkLength && end > (long) chunk * chunkLength);
    }

    /// A frame of the given length, whose body starts with `body`.
    private static byte[] paddedFrame(int key, int length, byte[] body) throws IOException
    {
        byte[] frame = frame(key, Arrays.copyOf(body, length - frame(key, new byte[0]).length));
        assertEquals(length, frame.length);
        return frame;
    }

    /// The frames in a compressed file with the content `data`, whose given chunks are damaged.
    private static List<TrieTableFrameScanner.Frame> scanCompressed(byte[] data, int chunkLength, int... damagedChunks) throws IOException
    {
        File file = FileUtils.createTempFile("frames", ".db");
        File offsets = FileUtils.createTempFile("frames", ".offsets");
        try (CompressedSequentialWriter writer = new CompressedSequentialWriter(file, offsets, null, ChecksumType.CRC32,
                                                                                SequentialWriterOption.DEFAULT,
                                                                                CompressionParams.lz4(chunkLength, chunkLength),
                                                                                new MetadataCollector(new ClusteringComparator())))
        {
            writer.write(data);
            writer.sync();
            try (CompressionMetadata metadata = writer.open(0))
            {
                for (int damaged : damagedChunks)
                {
                    // The checksum of the chunk, so that only a reader that checks it finds the damage.
                    CompressionMetadata.Chunk chunk = metadata.chunkFor((long) damaged * chunkLength);
                    flipBit(file, chunk.offset + chunk.length);
                }
                try (FileHandle handle = new FileHandle.Builder(file).withCompressionMetadata(metadata).withCrcCheckChance(() -> 0.0).complete())
                {
                    return scan(handle, data.length, 2);
                }
            }
        }
        finally
        {
            file.tryDelete();
            offsets.tryDelete();
        }
    }

    /// The frames in an uncompressed file with the content `data`, the given parts of which don't have the right checksum.
    private static List<TrieTableFrameScanner.Frame> scanUncompressed(byte[] data, int chunkLength, int... damagedChunks) throws IOException
    {
        File file = FileUtils.createTempFile("frames", ".db");
        File checksums = FileUtils.createTempFile("frames", ".crc");
        try (ChecksummedSequentialWriter writer = new ChecksummedSequentialWriter(file, checksums, chunkLength, null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT))
        {
            writer.write(data);
            writer.finish();
            for (int damaged : damagedChunks)
                flipBit(checksums, Integer.BYTES * (damaged + 1L));
            try (FileHandle handle = new FileHandle.Builder(file).bufferSize(4 * chunkLength)
                                                                 .withCrcFile(new FileHandle.Builder(checksums))
                                                                 .withCrcCheckChance(() -> 0.0)
                                                                 .complete())
            {
                return scan(handle, data.length, 2);
            }
        }
        finally
        {
            file.tryDelete();
            checksums.tryDelete();
        }
    }

    private static long rootOf(TrieTableReader reader, DecoratedKey key)
    {
        return OnDiskDeletionAwareTrie.rootOfTail(reader.normalizedPartitionTrie(key, reader.metadata()));
    }

    /// A partition frame with a four-byte key and `body` in place of the trie below the root.
    private static byte[] frame(int key, byte[] body) throws IOException
    {
        return frame(ByteBufferUtil.bytes(key), body);
    }

    private static byte[] frame(ByteBuffer key, byte[] body) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.write(body);
            try (DataOutputBuffer content = new DataOutputBuffer();
                 ForwardOnDiskTrieWriter<ByteBuffer> root = new ForwardOnDiskTrieWriter<>(out, OnDiskTrieWriter.DataSerializer.compact((o, v) -> o.write(v))))
            {
                TrieTableSerDe.serializePartitionData(TrieTablePartitionData.of(null), key, EncodingStats.NO_STATS, EncodingStats.NO_STATS, content);
                root.addLeaf(new byte[0], 0, content.asNewBuffer());
                root.finish();
            }
            out.write(trailer(out.getLength()));
            return out.toByteArray();
        }
    }

    private static byte[] withDamagedTrailer(byte[] frame)
    {
        byte[] damaged = frame.clone();
        Arrays.fill(damaged, frame.length - TRAILER_SIZE, frame.length, (byte) 0);
        return damaged;
    }

    private static byte[] trailer(long length) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            FrameTrailer.write(out, length);
            return out.toByteArray();
        }
    }

    private static byte[] concat(byte[]... parts) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            for (byte[] part : parts)
                out.write(part);
            return out.toByteArray();
        }
    }

    /// Checks that scans of `data` find exactly the frames `expected`, whatever the size of their batches is.
    private static void assertScan(byte[] data, byte[]... expected) throws IOException
    {
        for (int batchSize : new int[]{ 1, 2, 3, 1000 })
            assertFrames(data, scan(data, batchSize), expected);
    }

    private static void assertFrames(byte[] data, List<TrieTableFrameScanner.Frame> frames, byte[]... expected)
    {
        assertEquals(expected.length, frames.size());
        for (int i = 0; i < expected.length; i++)
        {
            TrieTableFrameScanner.Frame frame = frames.get(i);
            assertArrayEquals(expected[i], Arrays.copyOfRange(data, (int) frame.start, (int) frame.end));
            assertEquals(FrameTrailer.rootOf(frame.start, frame.end), frame.root);
        }
    }

    /// The valid frames of a file with the content `data`, after checking that the parts found cover all of it.
    private static List<TrieTableFrameScanner.Frame> scan(byte[] data, int batchSize) throws IOException
    {
        File file = FileUtils.createTempFile("frames", ".db");
        Files.write(file.toPath(), data);
        try (FileHandle handle = new FileHandle.Builder(file).bufferSize(SCAN_BUFFER_SIZE).complete())
        {
            return scan(handle, data.length, batchSize);
        }
        finally
        {
            file.tryDelete();
        }
    }

    private static List<TrieTableFrameScanner.Frame> scan(FileHandle handle, long length, int batchSize)
    {
        List<TrieTableFrameScanner.Frame> valid = new ArrayList<>();
        try (TrieTableFrameScanner scanner = new TrieTableFrameScanner(handle, batchSize))
        {
            long end = 0;
            for (TrieTableFrameScanner.Frame frame = scanner.next(); frame != null; frame = scanner.next())
            {
                assertEquals(end, frame.start);
                assertTrue(frame.end > frame.start);
                end = frame.end;
                if (frame.isValid())
                    valid.add(frame);
            }
            assertEquals(length, end);
        }
        return valid;
    }

    @Test
    @BMRule(name = "Fail the writes of the scrub",
            targetClass = "TrieTableWriter",
            targetMethod = "append",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.io.sstable.format.trie.TrieTableScrubberTest.failWrites()",
            action = "throw new java.lang.RuntimeException(\"Injected write failure\")")
    public void testScrubKeepsOriginalWhenWriteFails() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        failWrites = true;
        assertThrows(IOError.class, () -> scrub(reader));
        failWrites = false;

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertSame(reader, cfs.getLiveSSTables().iterator().next());
        assertPartitions();
    }

    @Test
    public void testScrubOfSSTableWithDroppedColumn() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        execute("ALTER TABLE %s DROP dropped");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(hasColumn(reader.header.columns().regulars, "dropped"));

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(PARTITIONS, result.goodPartitions);
        SSTableReader scrubbed = cfs.getLiveSSTables().iterator().next();
        assertTrue(hasColumn(scrubbed.header.columns().regulars, "dropped"));
        assertPartitions();
    }

    private TrieTableReader writePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, dropped int) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < PARTITIONS; pk++)
            execute("INSERT INTO %s (pk, v, dropped) VALUES (?, ?, ?)", pk, value(pk), pk);
        flush();
        return (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
    }

    private static String value(int pk)
    {
        return "value-" + pk + "-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    }

    /// Checks that the table holds the written partitions other than `missing`, which must be in ascending order.
    private void assertPartitions(int... missing) throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            if (Arrays.binarySearch(missing, pk) >= 0)
                assertEmpty(execute("SELECT v FROM %s WHERE pk = ?", pk));
            else
                assertRows(execute("SELECT v FROM %s WHERE pk = ?", pk), row(value(pk)));
        }
    }

    private interface Damage
    {
        void apply(Descriptor descriptor) throws Exception;
    }

    /// Scrubs the sstable as the offline scrubber does: damaged while the table does not use it, and opened without
    /// validation.
    private IScrubber.ScrubResult scrubOffline(TrieTableReader reader, Damage damage) throws Throwable
    {
        Descriptor descriptor = reader.descriptor;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        dropWithoutDeleting(cfs, reader);
        damage.apply(descriptor);

        IScrubber.ScrubResult result;
        SSTableReader opened = SSTableReader.openNoValidation(descriptor, descriptor.discoverComponents(), cfs);
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.SCRUB, opened))
        {
            txn.obsoleteOriginals();
            try (IScrubber scrubber = TrieTableFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), IScrubber.options().skipCorrupted().build()))
            {
                result = scrubber.scrubWithResult();
            }
        }
        LifecycleTransaction.waitForDeletions();
        cfs.loadNewSSTables();
        return result;
    }

    @Test
    public void testQuickOfflineVerifyRejectsCorruptPartitionIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        for (int p = 0; p < 5; p++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'ok')", p);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader original = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        Descriptor descriptor = original.descriptor;
        TrieTableFooter footer = TrieTableFooter.read(original.partitionsFileHandle());
        dropWithoutDeleting(cfs, original);

        // openNoValidation opens an sstable with a footer that cannot be read, which quick offline verify must reject.
        File partitionsFile = descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
        flipBit(partitionsFile, footer.metadataOffset);

        TrieTableReader opened = (TrieTableReader) SSTableReader.openNoValidation(descriptor, descriptor.discoverComponents(), cfs);
        try
        {
            assertTrue(opened.unreadableIndexCause() instanceof CorruptSSTableException);
            IVerifier.Options quickOpts = IVerifier.options().quick(true).build();
            try (IVerifier verifier = opened.getVerifier(null, new OutputHandler.LogOutput(), true, quickOpts))
            {
                assertThrows(RuntimeException.class, verifier::verify);
            }
        }
        finally
        {
            opened.selfRef().release();
        }
    }

    private static void dropWithoutDeleting(ColumnFamilyStore cfs, SSTableReader reader)
    {
        cfs.getTracker().removeUnsafe(Collections.singleton(reader));
        reader.selfRef().release();
        for (Component component : reader.descriptor.discoverComponents())
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.invalidateFileNow(reader.descriptor.fileFor(component));
        }
    }

    private IScrubber.ScrubResult scrub(TrieTableReader reader) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(Collections.singletonList(reader), OperationType.SCRUB);
             IScrubber scrubber = TrieTableFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), IScrubber.options().skipCorrupted().build()))
        {
            return scrubber.scrubWithResult();
        }
    }

    private static boolean hasColumn(Columns columns, String name)
    {
        for (ColumnMetadata column : columns)
        {
            if (column.name.toString().equals(name))
                return true;
        }
        return false;
    }

    private static int indexOf(byte[] data, byte[] pattern, int from)
    {
        for (int i = from; i <= data.length - pattern.length; i++)
        {
            boolean match = true;
            for (int j = 0; j < pattern.length && match; j++)
                match = data[i + j] == pattern[j];
            if (match)
                return i;
        }
        return -1;
    }
}
