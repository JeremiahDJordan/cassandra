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
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;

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
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class TrieTableScrubberTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static final int PARTITIONS = 20;

    private static volatile boolean failWrites;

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
        assertPartitions(-1);
    }

    @Test
    public void testOfflineScrubRecoversAllPartitionsWithoutIndex() throws Throwable
    {
        IScrubber.ScrubResult result = scrubOffline(writePartitions(), descriptor -> {
            assertTrue(descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX).tryDelete());
        });
        assertEquals(PARTITIONS, result.goodPartitions);
        assertEquals(0, result.badPartitions);
        assertPartitions(-1);
    }

    @Test
    public void testOfflineScrubOfTruncatedData() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        DecoratedKey last = reader.getLast();
        long lastRoot = reader.indexTrie().get(last);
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
        long root = reader.indexTrie().get(key);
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
        assertPartitions(-1);
    }

    @Test
    public void testScrubWritesHeaderOfCurrentSchema() throws Throwable
    {
        TrieTableReader reader = writePartitions();
        execute("ALTER TABLE %s DROP dropped");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(hasColumn(reader.header.columns().regulars, "dropped"));

        IScrubber.ScrubResult result = scrub(reader);
        assertEquals(PARTITIONS, result.goodPartitions);
        SSTableReader scrubbed = cfs.getLiveSSTables().iterator().next();
        assertEquals(cfs.metadata().regularAndStaticColumns(), scrubbed.header.columns());
        assertFalse(hasColumn(scrubbed.header.columns().regulars, "dropped"));
        assertPartitions(-1);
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

    /// Checks that the table holds the written partitions other than `missing`.
    private void assertPartitions(int missing) throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            if (pk == missing)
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
