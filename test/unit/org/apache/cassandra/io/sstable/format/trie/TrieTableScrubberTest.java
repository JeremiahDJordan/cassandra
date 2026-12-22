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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.zip.CRC32C;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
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
        TrieTableReader reader = writePartitions();
        DecoratedKey last = reader.getLast();
        long lastRoot = rootOf(reader, last);
        IScrubber.ScrubResult result = scrubOffline(reader, descriptor -> {
            try (RandomAccessFile file = new RandomAccessFile(descriptor.fileFor(TrieTableFormat.Components.DATA).toJavaIOFile(), "rw"))
            {
                file.setLength(lastRoot);
            }
        });
        assertEquals(PARTITIONS - 1, result.goodPartitions);
        assertEquals(1, result.badPartitions);
        assertPartitions(Int32Type.instance.compose(last.getKey()));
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
        assertTrue(valueStart > 0);

        // The same partition with a value holding, 16 bytes in, the length of the frame up to there and the end magic.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        ByteBuffer value = ByteBuffer.wrap(placeholder.clone());
        value.putLong(16, valueStart + 16);
        value.putInt(28, TrieTablePartitionIndex.FRAME_END_MAGIC);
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
    public void testScrubSkipsOnlyDamagedFrame() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        int damaged = 7;
        DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(damaged));
        long root = rootOf(reader, key);
        long start = reader.frameStart(root);
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        byte[] data = Files.readAllBytes(dataFile.toPath());
        // A byte of the value of the partition, which reads correctly but fails the checksum of its frame.
        int value = indexOf(data, value(damaged).getBytes(StandardCharsets.UTF_8), (int) start);
        assertTrue(value > start && value < root);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);
        try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
        {
            file.seek(value + 10);
            file.write(data[value + 10] ^ 0x01);
        }

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(PARTITIONS - 1, result.goodPartitions);
        assertEquals(1, result.badPartitions);
        assertPartitions(damaged);
    }

    @Test
    public void testScrubSkipsOnlyFramesWithDamagedTrailers() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        int[] damaged = { 3, 4, 11 };
        try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
        {
            for (int pk : damaged)
            {
                DecoratedKey key = getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk));
                file.seek(rootOf(reader, key));
                file.write(new byte[TrieTablePartitionIndex.FRAME_TRAILER_SIZE]);
            }
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(PARTITIONS - damaged.length, result.goodPartitions);
        assertEquals(damaged.length, result.badPartitions);
        assertPartitions(damaged);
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
                data.write(i % 10 == 0 ? frame(i, new byte[100]) : withDamagedTrailer(frame(i, new byte[100])));
            scanReads = 0;
            assertEquals(frames / 10, scan(data.toByteArray()).size());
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
        byte[] header = Arrays.copyOf(inner, TrieTablePartitionIndex.FRAME_HEADER_SIZE);
        byte[] trailer = Arrays.copyOfRange(inner, inner.length - TrieTablePartitionIndex.FRAME_TRAILER_SIZE, inner.length);
        byte[] damagedBody = frame(2, concat(new byte[30], inner, inner, new byte[30]));
        damagedBody[12] ^= 1;

        List<byte[]> bodies = List.of(concat(new byte[3], inner, new byte[3]),
                                      concat(inner, inner),
                                      concat(header, new byte[100], header),
                                      concat(trailer, new byte[100], trailer, header));
        for (byte[] body : bodies)
        {
            byte[] frame = frame(3, body);
            assertScan(concat(first, frame, last), first, frame, last);
            // Also when the frame follows one that is damaged.
            assertScan(concat(withDamagedTrailer(first), frame, last), frame, last);
            assertScan(concat(damagedBody, frame, last), frame, last);
        }

        // A valid trailer for the data before it, in a frame that goes on after it.
        byte[] prefix = frame(3, new byte[40]);
        byte[] longer = frame(3, concat(Arrays.copyOfRange(prefix, TrieTablePartitionIndex.FRAME_HEADER_SIZE, prefix.length), new byte[40]));
        assertScan(concat(first, longer, last), first, longer, last);
        assertScan(concat(withDamagedTrailer(first), longer, last), longer, last);

        // A trailer that names the header of an earlier, damaged frame.
        byte[] damaged = withDamagedTrailer(first);
        int bodyStart = damaged.length + prefix.length + TrieTablePartitionIndex.FRAME_HEADER_SIZE;
        byte[] naming = frame(4, concat(longs(bodyStart), new byte[4], ints(TrieTablePartitionIndex.FRAME_END_MAGIC), header));
        assertScan(concat(damaged, prefix, naming, last), prefix, naming, last);
    }

    @Test
    public void testScanFindsAllFramesBetweenDamagedOnes() throws Throwable
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int run = 0; run < 200; run++)
        {
            List<byte[]> valid = new ArrayList<>();
            try (DataOutputBuffer data = new DataOutputBuffer())
            {
                int frames = 1 + random.nextInt(30);
                for (int i = 0; i < frames; i++)
                {
                    byte[] body = new byte[random.nextInt(random.nextInt(10) == 0 ? 3 * SCAN_BUFFER_SIZE : 200)];
                    random.nextBytes(body);
                    byte[] frame = frame(i, body);
                    int damage = random.nextInt(6);
                    if (damage == 0)
                        frame = withDamagedTrailer(frame);
                    else if (damage == 1)
                        frame[random.nextInt(frame.length)] ^= 1 << random.nextInt(8);
                    else
                        valid.add(frame);
                    data.write(frame);
                }
                try
                {
                    assertScan(data.toByteArray(), valid.toArray(new byte[0][]));
                }
                catch (AssertionError e)
                {
                    throw new AssertionError("Seed " + seed + ", run " + run, e);
                }
            }
        }
    }

    private static long rootOf(TrieTableReader reader, DecoratedKey key)
    {
        return OnDiskDeletionAwareTrie.rootOfTail(reader.normalizedPartitionTrie(key, reader.metadata()));
    }

    /// A partition frame with a four-byte key and `body` in place of the trie below the root.
    private static byte[] frame(int key, byte[] body) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeInt(TrieTablePartitionIndex.FRAME_MAGIC);
            out.write(body);
            try (DataOutputBuffer content = new DataOutputBuffer();
                 ForwardOnDiskTrieWriter<ByteBuffer> root = new ForwardOnDiskTrieWriter<>(out, (o, v) -> o.write(v)))
            {
                content.write(TrieTableSerDe.rawPartitionRoot(EncodingStats.NO_STATS));
                ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes(key), content);
                root.addLeaf(new byte[0], 0, content.asNewBuffer());
                root.finish();
            }
            CRC32C crc = new CRC32C();
            crc.update(out.getData(), 0, out.getLength());
            out.writeLong(out.getLength());
            out.writeInt((int) crc.getValue());
            out.writeInt(TrieTablePartitionIndex.FRAME_END_MAGIC);
            return out.toByteArray();
        }
    }

    private static byte[] withDamagedTrailer(byte[] frame)
    {
        byte[] damaged = frame.clone();
        Arrays.fill(damaged, frame.length - TrieTablePartitionIndex.FRAME_TRAILER_SIZE, frame.length, (byte) 0);
        return damaged;
    }

    private static byte[] longs(long value)
    {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    private static byte[] ints(int value)
    {
        return ByteBuffer.allocate(4).putInt(value).array();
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

    /// Checks that a scan of `data` finds exactly the frames `expected`.
    private static void assertScan(byte[] data, byte[]... expected) throws IOException
    {
        List<TrieTableFrameScanner.Frame> frames = scan(data);
        assertEquals(expected.length, frames.size());
        for (int i = 0; i < expected.length; i++)
        {
            TrieTableFrameScanner.Frame frame = frames.get(i);
            assertArrayEquals(expected[i], Arrays.copyOfRange(data, (int) frame.start, (int) frame.end));
            assertEquals(frame.end - TrieTablePartitionIndex.FRAME_TRAILER_SIZE, frame.root);
        }
    }

    /// The valid frames of a file with the content `data`, after checking that the parts found cover all of it.
    private static List<TrieTableFrameScanner.Frame> scan(byte[] data) throws IOException
    {
        File file = FileUtils.createTempFile("frames", ".db");
        Files.write(file.toPath(), data);
        List<TrieTableFrameScanner.Frame> valid = new ArrayList<>();
        try (FileHandle handle = new FileHandle.Builder(file).bufferSize(SCAN_BUFFER_SIZE).complete();
             TrieTableFrameScanner scanner = new TrieTableFrameScanner(handle))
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
            assertEquals(data.length, end);
        }
        finally
        {
            file.tryDelete();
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
        assertTrue(footer.samplesLength > 0);
        dropWithoutDeleting(cfs, original);

        // Corrupt the samples region while leaving the footer itself intact so openNoValidation records
        // unreadableIndexCause() and quick offline verify must reject it rather than passing on the valid footer.
        File partitionsFile = descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
        try (RandomAccessFile raf = new RandomAccessFile(partitionsFile.toJavaIOFile(), "rw"))
        {
            raf.seek(footer.samplesOffset);
            int b = raf.read();
            raf.seek(footer.samplesOffset);
            raf.write(b ^ 0xFF);
        }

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
