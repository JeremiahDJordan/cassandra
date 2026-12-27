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

package org.apache.cassandra.io.sstable;

import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.Mockito;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionManager.AllSSTableOpStatus;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.Encryptor;
import org.apache.cassandra.io.compress.EncryptorTest;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.NoopCompressor;
import org.apache.cassandra.io.compress.SnappyCompressor;
import org.apache.cassandra.io.compress.ZstdCompressor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

@RunWith(Parameterized.class)
public class AdaptiveChunkLengthTest extends CQLTester
{
    private static final int UNCOMPRESSED = 0;
    private static final int TABLE_CHUNK_LENGTH = 32 << 10;
    private static final String[] WORDS = { "chunk", "partition", "memtable", "compaction", "row", "token", "replica", "index" };

    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    @Parameterized.Parameter
    public String formatName;

    private final Random random = new Random(42);
    private final Map<Integer, ByteBuffer> written = new HashMap<>();
    private SSTableFormat<?, ?> previousFormat;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> formats()
    {
        return Arrays.asList(new Object[]{ BigFormat.NAME }, new Object[]{ BtiFormat.NAME }, new Object[]{ TrieTableFormat.NAME });
    }

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Before
    public void selectFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(formatName));
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(true);
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Test
    public void testDisabled() throws Throwable
    {
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        createTableWith("LZ4Compressor");
        writeText(0, 200, 100);
        writeRandom(200, 50, 4000);
        writeText(250, 10, 40000);
        assertChunkLength(TABLE_CHUNK_LENGTH);
        compact();
        assertChunkLength(TABLE_CHUNK_LENGTH);
        assertReadable();
    }

    @Test
    public void testIncompressibleRows() throws Throwable
    {
        testChoice(UNCOMPRESSED, (first, count) -> writeRandom(first, count, 4000));
    }

    @Test
    public void testSmallRows() throws Throwable
    {
        testChoice(4 << 10, (first, count) -> writeText(first, count, 100));
    }

    @Test
    public void testLargeRows() throws Throwable
    {
        testChoice(16 << 10, (first, count) -> writeText(first, count, 40000));
    }

    @Test
    public void testSmallRowsOfWidePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH compression = {'class': 'LZ4Compressor'}");
        disableCompaction();
        for (int i = 0; i < 2; i++)
        {
            for (int ck = 0; ck < 2000; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", i, ck, text(100));
            flush();
        }
        assertChunkLength(4 << 10);
        compact();
        assertChunkLength(4 << 10);
        assertRowCount(execute("SELECT * FROM %s"), 4000);
    }

    @Test
    public void testVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 768>) WITH compression = {'class': 'LZ4Compressor'}");
        disableCompaction();
        Float[][] vectors = new Float[60][768];
        for (int pk = 0; pk < vectors.length; pk++)
        {
            for (int i = 0; i < 768; i++)
                vectors[pk][i] = (float) random.nextGaussian();
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(vectors[pk]));
            if (pk % 30 == 29)
                flush();
        }
        assertChunkLength(UNCOMPRESSED);
        compact();
        assertChunkLength(UNCOMPRESSED);
        for (int pk = 0; pk < vectors.length; pk++)
            assertRows(execute("SELECT v FROM %s WHERE pk = ?", pk), row(vector(vectors[pk])));
    }

    @Test
    public void testCompactionOfMostlyIncompressibleSSTables() throws Throwable
    {
        testCompactionOfMixedSSTables(1500, UNCOMPRESSED);
    }

    @Test
    public void testCompactionOfMostlyCompressibleSSTables() throws Throwable
    {
        testCompactionOfMixedSSTables(5, 4 << 10);
    }

    /** Compacts compressed and uncompressed sstables, with partitions in one of them only and in several. */
    private void testCompactionOfMixedSSTables(int incompressibleRows, int expectedChunkLength) throws Throwable
    {
        createTableWith("LZ4Compressor");
        writeRandom(0, incompressibleRows, 4000);
        writeText(1000, 1000, 100);
        writeText(1500, 1000, 100);
        execute("DELETE FROM %s WHERE pk = 1000");
        written.remove(1000);
        flush();
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        writeText(2500, 10, 1000);
        assertEquals(Set.of(UNCOMPRESSED, 4 << 10, TABLE_CHUNK_LENGTH), chunkLengths());
        assertReadable();

        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(true);
        compact();
        assertChunkLength(expectedChunkLength);
        assertReadable();
        assertScrubs();
        assertChunkLength(expectedChunkLength);

        // back to the chunk length of the table
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        compact();
        assertChunkLength(TABLE_CHUNK_LENGTH);
        assertReadable();
    }

    @Test
    public void testFlushCompression() throws Throwable
    {
        createTableWith("ZstdCompressor");
        writeText(0, 1000, 100);
        writeText(1000, 1000, 100);
        assertCompressor(LZ4Compressor.class);
        assertChunkLength(4 << 10);
        compact();
        assertCompressor(ZstdCompressor.class);
        assertChunkLength(4 << 10);
        assertReadable();
    }

    @Test
    public void testMinCompressRatio() throws Throwable
    {
        assumeFirstFormat();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) " +
                    "WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 32, 'min_compress_ratio': 2}");
        disableCompaction();
        writeText(0, 1000, 100);
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            CompressionParams params = sstable.getCompressionMetadata().parameters;
            assertEquals(4 << 10, params.chunkLength());
            assertEquals(2 << 10, params.maxCompressedLength());
        }
        assertReadable();
    }

    @Test
    public void testTableWithoutCompression() throws Throwable
    {
        assumeFirstFormat();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH compression = {'enabled': false}");
        disableCompaction();
        writeText(0, 1000, 100);
        assertChunkLength(UNCOMPRESSED);
        compact();
        assertChunkLength(UNCOMPRESSED);
    }

    @Test
    public void testTableWithNoopCompressor() throws Throwable
    {
        assumeFirstFormat();
        createTableWith("NoopCompressor");
        writeRandom(0, 50, 4000);
        assertCompressor(NoopCompressor.class);
        compact();
        assertCompressor(NoopCompressor.class);
        assertChunkLength(TABLE_CHUNK_LENGTH);
    }

    @Test
    public void testDisabledForTable() throws Throwable
    {
        assumeFirstFormat();
        createTableWith("LZ4Compressor");
        alterTable("ALTER TABLE %s WITH extensions = {'adaptive_sstable_chunk_length_enabled': 0x00}");
        writeText(0, 1000, 100);
        assertChunkLength(TABLE_CHUNK_LENGTH);
        compact();
        assertChunkLength(TABLE_CHUNK_LENGTH);

        alterTable("ALTER TABLE %s WITH extensions = {}");
        compact();
        assertChunkLength(4 << 10);
        assertReadable();
    }

    @Test
    public void testEnabledForTable() throws Throwable
    {
        assumeFirstFormat();
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        createTableWith("LZ4Compressor");
        alterTable("ALTER TABLE %s WITH extensions = {'adaptive_sstable_chunk_length_enabled': 0x01}");
        writeText(0, 1000, 100);
        assertChunkLength(4 << 10);
        compact();
        assertChunkLength(4 << 10);
        assertReadable();
    }

    @Test
    public void testInvalidTableExtension() throws Throwable
    {
        assumeFirstFormat();
        createTableWith("LZ4Compressor");
        assertInvalidThrowMessage("adaptive_sstable_chunk_length_enabled must be 0x01 (true) or 0x00 (false) (got 0x02)",
                                  ConfigurationException.class,
                                  "ALTER TABLE %s WITH extensions = {'adaptive_sstable_chunk_length_enabled': 0x02}");
    }

    @Test
    public void testRewriteIfCompressionDiffers() throws Throwable
    {
        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(false);
        createTableWith("LZ4Compressor");
        writeText(0, 1000, 100);
        writeRandom(1000, 50, 4000);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> flushed = cfs.getLiveSSTables();
        assertEquals(AllSSTableOpStatus.SUCCESSFUL, cfs.sstablesRewrite(false, Long.MAX_VALUE, true, 1));
        assertEquals(flushed, cfs.getLiveSSTables());

        DatabaseDescriptor.setAdaptiveSSTableChunkLengthEnabled(true);
        assertEquals(AllSSTableOpStatus.SUCCESSFUL, cfs.sstablesRewrite(false, Long.MAX_VALUE, true, 1));
        assertEquals(Set.of(UNCOMPRESSED, 4 << 10), chunkLengths());
        assertReadable();

        Set<SSTableReader> rewritten = cfs.getLiveSSTables();
        assertEquals(AllSSTableOpStatus.SUCCESSFUL, cfs.sstablesRewrite(false, Long.MAX_VALUE, true, 1));
        assertEquals(rewritten, cfs.getLiveSSTables());
    }

    @Test
    public void testScrubDamagedChunk() throws Throwable
    {
        createTableWith("LZ4Compressor");
        // small enough that the damaged chunk is in the sample that the scrub takes
        writeText(0, 800, 100);
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertTrue(sstable.uncompressedLength() < 128 << 10);
        try (RandomAccessFile file = new RandomAccessFile(sstable.descriptor.fileFor(Components.DATA).toJavaIOFile(), "rw"))
        {
            file.seek(file.length() / 2);
            file.write(new byte[100]);
        }
        assertEquals(AllSSTableOpStatus.SUCCESSFUL,
                     CompactionManager.instance.performScrub(getCurrentColumnFamilyStore(), IScrubber.options().skipCorrupted().build(), 1));
        assertChunkLength(4 << 10);
        int rows = execute("SELECT * FROM %s").size();
        assertTrue("Scrub kept " + rows + " rows", rows > 600 && rows < 800);
    }

    @Test
    public void testFlushOfShardedMemtables() throws Throwable
    {
        for (String memtable : List.of("skiplist_sharded", "skiplist_sharded_locking"))
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            for (int pk = 0; pk < 10; pk++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, ?)", pk, text(100));
            flush();
            assertRowCount(execute("SELECT * FROM %s"), 10);

            for (int pk = 10; pk < 12; pk++)
                for (int ck = 0; ck < 1000; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, text(100));
            flush();
            assertRowCount(execute("SELECT * FROM %s"), 2010);

            for (int pk = 0; pk < 12; pk++)
                execute("DELETE FROM %s WHERE pk = ?", pk);
            flush();
            assertEmpty(execute("SELECT * FROM %s"));
        }
    }

    @Test
    public void testSingleLargeRow() throws Throwable
    {
        createTableWith("LZ4Compressor");
        writeText(0, 1, 40000);
        assertChunkLength(16 << 10);
        compact();
        assertChunkLength(16 << 10);
        assertReadable();
    }

    @Test
    public void testRowLargerThanSample() throws Throwable
    {
        createTableWith("LZ4Compressor");
        for (int pk = 0; pk < 20; pk++)
            write(pk, text(100).getBytes());
        writeText(20, 1, 1 << 20);
        assertChunkLength(16 << 10);
        assertReadable();
    }

    @Test
    public void testRangeTombstonesAreNotRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH compression = {'class': 'LZ4Compressor'}");
        disableCompaction();
        for (int i = 0; i < 200; i++)
            execute("DELETE FROM %s WHERE pk = 0 AND ck >= ? AND ck < ?", -10 * i - 5, -10 * i);
        for (int ck = 1; ck <= 10; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, text(10000));
        flush();
        assertChunkLength(16 << 10);
        compact();
        assertChunkLength(16 << 10);
        assertRowCount(execute("SELECT * FROM %s"), 10);
    }

    @Test
    public void testDeletionsOnly() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH compression = {'class': 'LZ4Compressor'}");
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
        {
            execute("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = ?", pk);
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = ? AND ck > 0", pk);
            if (pk % 50 == 49)
                flush();
        }
        compact();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        for (int pk = 0; pk < 100; pk++)
        {
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, 'v') USING TIMESTAMP 10", pk);
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'v') USING TIMESTAMP 20", pk);
        }
        assertEmpty(execute("SELECT * FROM %s"));
        flush();
        compact();
        assertEmpty(execute("SELECT * FROM %s"));
    }

    @Test
    public void testStaticRowsAndDroppedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, d text, PRIMARY KEY (pk, ck)) WITH compression = {'class': 'LZ4Compressor'}");
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
        {
            execute("INSERT INTO %s (pk, ck, s, v, d) VALUES (?, 0, ?, ?, ?)", pk, "static" + pk, "value" + pk, text(100));
            if (pk == 49)
                flush();
        }
        alterTable("ALTER TABLE %s DROP d");
        flush();
        compact();
        assertChunkLength(4 << 10);
        for (int pk = 0; pk < 100; pk++)
            assertRows(execute("SELECT * FROM %s WHERE pk = ?", pk), row(pk, 0, "static" + pk, "value" + pk));
    }

    @Test
    public void testEncryptedTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH compression = {'class': 'Encryptor', " +
                    "'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': 128, " +
                    "'key_provider': '" + EncryptorTest.KeyProviderFactoryStub.class.getName() + "', 'chunk_length_in_kb': 32}");
        disableCompaction();
        writeRandom(0, 50, 4000);
        writeText(50, 1000, 100);
        assertCompressor(Encryptor.class);
        assertChunkLength(TABLE_CHUNK_LENGTH);
        compact();
        assertCompressor(Encryptor.class);
        assertChunkLength(TABLE_CHUNK_LENGTH);
        assertReadable();
    }

    @Test
    public void testCompressionSelector() throws Throwable
    {
        assumeFirstFormat();
        Field selectorField = CompressionParams.class.getDeclaredField("SELECTOR");
        selectorField.setAccessible(true);
        CompressionParams.Selector original = (CompressionParams.Selector) selectorField.get(null);
        try
        {
            CompressionParams.Selector selector = Mockito.mock(CompressionParams.Selector.class);
            Mockito.when(selector.newTableCompression(Mockito.any())).thenReturn(CompressionParams.lz4());
            Mockito.when(selector.flushCompression(Mockito.any(), Mockito.any())).thenReturn(CompressionParams.snappy(8 << 10));
            Mockito.when(selector.compactionCompression(Mockito.any(), Mockito.any())).thenReturn(CompressionParams.deflate(8 << 10));
            selectorField.set(null, selector);

            createTableWith("LZ4Compressor");
            writeText(0, 1000, 100);
            assertCompressor(SnappyCompressor.class);
            assertChunkLength(4 << 10);
            compact();
            assertCompressor(DeflateCompressor.class);
            assertChunkLength(4 << 10);
            assertReadable();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            Set<SSTableReader> compacted = cfs.getLiveSSTables();
            assertEquals(AllSSTableOpStatus.SUCCESSFUL, cfs.sstablesRewrite(false, Long.MAX_VALUE, true, 1));
            assertEquals(compacted, cfs.getLiveSSTables());
        }
        finally
        {
            selectorField.set(null, original);
        }
    }

    /** Versions that don't know the extension accept any value for it. */
    @Test
    public void testInvalidExtensionInSchema() throws Throwable
    {
        assumeFirstFormat();
        createTableWith("LZ4Compressor");
        SchemaTestUtil.announceTableUpdate(currentTableMetadata().unbuild()
                                                                 .extensions(Map.of("adaptive_sstable_chunk_length_enabled", ByteBufferUtil.bytes("yes")))
                                                                 .build());
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = true");
        alterTable("ALTER TABLE %s WITH comment = 'altered'");
        writeText(0, 1000, 100);
        assertChunkLength(4 << 10);
        assertReadable();
    }

    /** Runs what does not depend on the sstable format only once. */
    private void assumeFirstFormat()
    {
        assumeTrue(formatName.equals(BigFormat.NAME));
    }

    private interface Writer
    {
        void write(int first, int count) throws Throwable;
    }

    private void testChoice(int expectedChunkLength, Writer writer) throws Throwable
    {
        createTableWith("LZ4Compressor");
        writer.write(0, 50);
        writer.write(25, 50);
        assertChunkLength(expectedChunkLength);
        assertReadable();
        compact();
        assertChunkLength(expectedChunkLength);
        assertReadable();
        assertScrubs();
        assertChunkLength(expectedChunkLength);
    }

    private void createTableWith(String compressor)
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) " +
                    "WITH compression = {'class': '" + compressor + "', 'chunk_length_in_kb': " + (TABLE_CHUNK_LENGTH >> 10) + '}');
        disableCompaction();
    }

    private String text(int length)
    {
        StringBuilder text = new StringBuilder();
        while (text.length() < length)
            text.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
        return text.substring(0, length);
    }

    private void writeText(int first, int count, int length) throws Throwable
    {
        for (int pk = first; pk < first + count; pk++)
            write(pk, text(length).getBytes());
        flush();
    }

    private void writeRandom(int first, int count, int length) throws Throwable
    {
        for (int pk = first; pk < first + count; pk++)
        {
            byte[] value = new byte[length];
            random.nextBytes(value);
            write(pk, value);
        }
        flush();
    }

    private void write(int pk, byte[] value) throws Throwable
    {
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, ByteBuffer.wrap(value));
        written.put(pk, ByteBuffer.wrap(value));
    }

    private Set<Integer> chunkLengths()
    {
        Set<Integer> chunkLengths = new HashSet<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            assertEquals(formatName, sstable.descriptor.getFormat().name());
            assertEquals(sstable.compression, sstable.components().contains(Components.COMPRESSION_INFO));
            assertEquals(!sstable.compression, sstable.components().contains(Components.CRC));
            chunkLengths.add(sstable.compression ? sstable.getCompressionMetadata().chunkLength() : UNCOMPRESSED);
        }
        return chunkLengths;
    }

    private void assertChunkLength(int expected)
    {
        assertEquals(Set.of(expected), chunkLengths());
    }

    private void assertCompressor(Class<?> expected)
    {
        Set<SSTableReader> sstables = getCurrentColumnFamilyStore().getLiveSSTables();
        assertFalse(sstables.isEmpty());
        for (SSTableReader sstable : sstables)
            assertEquals(expected, sstable.getCompressionMetadata().compressor().getClass());
    }

    private void assertReadable() throws Throwable
    {
        for (Map.Entry<Integer, ByteBuffer> entry : written.entrySet())
            assertRows(execute("SELECT v FROM %s WHERE pk = ?", entry.getKey()), row(entry.getValue()));
        assertRowCount(execute("SELECT * FROM %s"), written.size());
        assertEquals(AllSSTableOpStatus.SUCCESSFUL,
                     getCurrentColumnFamilyStore().verify(IVerifier.options().extendedVerification(true).build()));
    }

    private void assertScrubs() throws Throwable
    {
        Set<SSTableReader> before = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(AllSSTableOpStatus.SUCCESSFUL,
                     CompactionManager.instance.performScrub(getCurrentColumnFamilyStore(), IScrubber.options().build(), 1));
        assertFalse(before.equals(getCurrentColumnFamilyStore().getLiveSSTables()));
        assertReadable();
    }
}
