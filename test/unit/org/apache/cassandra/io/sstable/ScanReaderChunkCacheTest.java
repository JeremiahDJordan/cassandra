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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.RateLimiter;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.compaction.IteratorFromCursor;
import org.apache.cassandra.io.sstable.compaction.SortedStringTableCursor;
import org.apache.cassandra.io.sstable.format.ForwardingSSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.OutputHandler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

/**
 * Compaction, verification, key iteration for a scan, filter rebuilds and index builds read sstables with scan readers,
 * which bypass the chunk cache; range reads and, except for trie sstables, key readers use it. Index files are read
 * through the chunk cache too (standard access mode), and the table has partitions with and without a row index entry.
 */
@RunWith(Parameterized.class)
public class ScanReaderChunkCacheTest extends CQLTester
{
    /** Enough for the partition index of a trie sstable to have several chunks. */
    private static final int PARTITIONS = 3000;

    private static Config.DiskAccessMode savedIndexAccessMode;
    private static SSTableFormat<?, ?> savedSSTableFormat;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object> generateParameters()
    {
        // We need to set up the class here, as the parameterized test runner will not call the @BeforeClass method
        paramaterizedSetUpClass();

        return Lists.newArrayList(DatabaseDescriptor.getSSTableFormats().values());
    }

    public static void paramaterizedSetUpClass()
    {
        CQLTester.setUpClass();
        savedIndexAccessMode = DatabaseDescriptor.getIndexAccessMode();
        savedSSTableFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
    }

    @BeforeClass
    public static void setUpClass() // override CQLTester's setUpClass
    {
        // No-op, as initialization was done in paramaterizedSetUpClass, and we don't want to call CQLTester.setUpClass again
    }

    @AfterClass
    public static void restoreConfiguration()
    {
        DatabaseDescriptor.setIndexAccessMode(savedIndexAccessMode);
        DatabaseDescriptor.setSelectedSSTableFormat(savedSSTableFormat);
    }

    @Parameterized.Parameter
    public SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();

    private ColumnFamilyStore cfs;
    private SSTableReader sstable;

    @Before
    public void createSSTable() throws Throwable
    {
        assertTrue(ChunkCache.instance.isEnabled());
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) " +
                    "WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
        cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int pk = 0; pk < 100; pk++)
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ByteBuffer.wrap(new byte[200]));
        for (int pk = 100; pk < PARTITIONS; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, 0, ByteBuffer.wrap(new byte[200]));
        flush();
        sstable = cfs.getLiveSSTables().iterator().next();
        assertEquals(format, sstable.descriptor.version.format);
        ChunkCache.instance.invalidateFileNow(sstable.getDataFile());
        ChunkCache.instance.invalidateFileNow(indexFile());
    }

    @Test
    public void testCompactionCursorBypassesChunkCache()
    {
        // trie sstables are compacted by TrieCompactionMerger or by iterators
        assumeFalse(format instanceof TrieTableFormat);
        readAll(new IteratorFromCursor(sstable.metadata(), new SortedStringTableCursor(sstable)));
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
    }

    @Test
    public void testScannerBypassesChunkCache()
    {
        readAll(sstable.getScanner());
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
    }

    @Test
    public void testVerifierBypassesChunkCache()
    {
        Token min = sstable.getPartitioner().getMinimumToken();
        IVerifier.Options options = IVerifier.options()
                                             .extendedVerification(true)
                                             .checkOwnsTokens(true)
                                             .tokenLookup(keyspace -> Collections.singletonList(new Range<>(min, min)))
                                             .build();
        try (IVerifier verifier = sstable.getVerifier(cfs, new OutputHandler.LogOutput(), false, options))
        {
            verifier.verify();
        }
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
        assertIndexNotScannedThroughChunkCache();
    }

    @Test
    public void testKeyReaderForScanBypassesChunkCache() throws IOException
    {
        assertEquals(PARTITIONS, readAll(sstable.keyReaderForScan()));
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
        assertEquals(0, ChunkCache.instance.sizeOfFile(indexFile()));
    }

    @Test
    public void testKeyReaderUsesChunkCache() throws IOException
    {
        // the only key reader of trie sstables is the one for scans
        assumeFalse(format instanceof TrieTableFormat);
        assertEquals(PARTITIONS, readAll(sstable.keyReader()));
        if (format instanceof BtiFormat)
            assertTrue(ChunkCache.instance.sizeOfFile(sstable.getDataFile()) > 0);
        assertTrue(ChunkCache.instance.sizeOfFile(indexFile()) > 0);
    }

    @Test
    public void testForwardingReaderDelegatesScanReaders() throws Exception
    {
        ForwardingSSTableReader forwarding = new ForwardingSSTableReader(sstable) {};

        try (RandomAccessReader reader = forwarding.openDataReaderForScan())
        {
            reader.readByte();
        }
        try (RandomAccessReader reader = forwarding.openDataReaderForScan(RateLimiter.create(Double.MAX_VALUE)))
        {
            reader.readByte();
        }
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
    }

    @Test
    public void testFilterRebuildOnLoadBypassesChunkCache()
    {
        sstable.descriptor.fileFor(SSTableFormat.Components.FILTER).delete();
        if (format instanceof BigFormat)
            sstable.descriptor.fileFor(BigFormat.Components.SUMMARY).delete();
        SSTableReader reopened = SSTableReader.open(cfs, sstable.descriptor);
        try
        {
            assertTrue(sstable.descriptor.fileFor(SSTableFormat.Components.FILTER).exists());
            assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
            assertIndexNotScannedThroughChunkCache();
        }
        finally
        {
            reopened.selfRef().release();
        }
    }

    @Test
    public void testIndexBuildBypassesChunkCache()
    {
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        assertEquals(0, ChunkCache.instance.sizeOfFile(sstable.getDataFile()));
        assertEquals(0, ChunkCache.instance.sizeOfFile(indexFile()));
    }

    @Test
    public void testIndexBuildOverExistingComponentsWithStaticColumnBypassesChunkCache()
    {
        // the second build reads the sstable to find how the existing per-SSTable components number empty static rows
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, b blob, PRIMARY KEY (pk, ck)) " +
                    "WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        for (int pk = 0; pk < 400; pk++)
            execute("INSERT INTO %s (pk, ck, s, v, b) VALUES (?, ?, ?, ?, ?)", pk, 0, pk, pk, ByteBuffer.wrap(new byte[200]));
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        SSTableReader reader = table.getLiveSSTables().iterator().next();
        assertEquals(format, reader.descriptor.version.format);
        ChunkCache.instance.invalidateFileNow(reader.getDataFile());
        ChunkCache.instance.invalidateFileNow(indexFile(reader));

        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        assertEquals(0, ChunkCache.instance.sizeOfFile(reader.getDataFile()));
        assertEquals(0, ChunkCache.instance.sizeOfFile(indexFile(reader)));
    }

    @Test
    public void testRangeReadUsesChunkCache()
    {
        readAll(sstable.partitionIterator(ColumnFilter.all(sstable.metadata()),
                                          DataRange.allData(sstable.getPartitioner()),
                                          SSTableReadsListener.NOOP_LISTENER));
        assertTrue(ChunkCache.instance.sizeOfFile(sstable.getDataFile()) > 0);
    }

    /**
     * Verifying a trie sstable reads the footer at the end of its partition index through the chunk cache, and opening
     * one the samples before the footer too. They take a small part of a chunk, but can be on both sides of a chunk
     * boundary.
     */
    private void assertIndexNotScannedThroughChunkCache()
    {
        int maxChunks = 0;
        if (format instanceof TrieTableFormat)
        {
            maxChunks = 2;
            assertThat(indexFile().length()).isGreaterThan((long) maxChunks * RandomAccessReader.DEFAULT_BUFFER_SIZE);
        }
        assertThat(ChunkCache.instance.sizeOfFile(indexFile())).isLessThanOrEqualTo(maxChunks);
    }

    private File indexFile()
    {
        return indexFile(sstable);
    }

    private File indexFile(SSTableReader reader)
    {
        if (format instanceof BigFormat)
            return reader.descriptor.fileFor(BigFormat.Components.PRIMARY_INDEX);
        if (format instanceof BtiFormat)
            return reader.descriptor.fileFor(BtiFormat.Components.ROW_INDEX);
        if (format instanceof TrieTableFormat)
            return reader.descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
        throw new AssertionError("Unknown sstable format " + format);
    }

    private static int readAll(KeyReader reader) throws IOException
    {
        int keys = 0;
        try (reader)
        {
            for (boolean more = !reader.isExhausted(); more; more = reader.advance())
                keys++;
        }
        return keys;
    }

    private static void readAll(UnfilteredPartitionIterator partitions)
    {
        try (partitions)
        {
            Util.consume(partitions);
        }
    }
}
