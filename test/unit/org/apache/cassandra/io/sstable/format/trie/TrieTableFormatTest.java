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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.PackedCellsBuilder;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.utils.CloseableIterator;
import org.junit.AfterClass;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.EstimatedHistogram;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TrieTableFormatTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties()
        .set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE, StorageCompatibilityMode.NONE.name())
        .set(CassandraRelevantProperties.BF_MAX_MEMORY_MB, "16");

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Test
    public void testFormatDiscoveryAndCompatibilityGating()
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME);
        assertNotNull("TrieTableFormat should be registered via ServiceLoader", format);
        assertTrue(format instanceof TrieTableFormat);
        assertEquals("aa", format.getLatestVersion().toString());

        // Allowed only in StorageCompatibilityMode.NONE
        StorageCompatibilityMode.NONE.validateSstableFormat(format);
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (mode != StorageCompatibilityMode.NONE)
                assertThrows("Mode " + mode + " should reject TrieTableFormat",
                             ConfigurationException.class,
                             () -> mode.validateSstableFormat(format));
        }
    }

    @Test
    public void testWriteReadReopenAndBloomRebuildUncompressedAndCompressed() throws Throwable
    {
        runFullLifecycleTest("{'enabled': false}");
        runFullLifecycleTest("{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");
    }

    private void runFullLifecycleTest(String compressionClause) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = " + compressionClause);
        disableCompaction();

        // Populate live rows, static columns, complex collections, TTLs, row/range/partition tombstones
        execute("INSERT INTO %s (pk, ck, s, v, m) VALUES (1, 1, 'static-1', 10, {'a': 1, 'b': 2}) USING TIMESTAMP 100");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 20) USING TIMESTAMP 101 AND TTL 3600");
        execute("DELETE FROM %s USING TIMESTAMP 102 WHERE pk = 1 AND ck = 3");
        execute("DELETE FROM %s USING TIMESTAMP 103 WHERE pk = 1 AND ck >= 10 AND ck <= 20");
        execute("UPDATE %s USING TIMESTAMP 105 SET m = {'c': 3} WHERE pk = 1 AND ck = 1");

        // Partition 2: partition deletion only (deletion-only partition must be in Bloom filter & readable)
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 2");

        // Partition 3: multiple rows for slice & reversed checks
        for (int ck = 0; ck < 15; ck++)
            execute("INSERT INTO %s (pk, ck, s, v) VALUES (3, ?, 'static-3', ?) USING TIMESTAMP ?", ck, ck * 10, 300L + ck);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieMemtable mt = (TrieMemtable) cfs.getTracker().getView().getCurrentMemtable();
        TableMetadata meta = cfs.metadata();

        File dir = new File(Files.createTempDirectory("trietable-test-"));
        try
        {
            Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                             dir,
                                             meta.keyspace,
                                             meta.name,
                                             cfs.newSSTableDescriptor(dir).id);
            SerializationHeader header = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), EncodingStats.NO_STATS);
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                          .builder(desc)
                                                                          .setKeyCount(10)
                                                                          .setTableMetadataRef(cfs.metadata)
                                                                          .setMetadataCollector(new MetadataCollector(meta.comparator))
                                                                          .setSerializationHeader(header)
                                                                          .addDefaultComponents(Collections.emptyList())
                                                                          .build(txn, cfs);
                // Exercise the direct write from TrieMemtable
                assertEquals(3, writePartitions(mt, writer));
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }

            try
            {
                assertEquals(3L, reader.estimatedKeys());
                assertTrue(reader.hasMaxDeletionOrExpiringTimestamp());
                assertEquals(200L, reader.maxDeletionOrExpiringTimestamp());

                // Verify key range, KeyReader, Bloom filter, point lookups (forward & reversed), and full scan
                verifyReaderContents(reader, cfs, meta);

                // Verify SSTableVerifier passes
                try (IVerifier verifier = reader.getVerifier(cfs, new OutputHandler.LogOutput(), true, IVerifier.options().extendedVerification(true).validateAllRows(true).build()))
                {
                    verifier.verify();
                }

                // Close and reopen from disk
                Descriptor openedDesc = reader.descriptor;
                reader.selfRef().release();

                Set<Component> comps = openedDesc.discoverComponents();
                assertTrue(comps.contains(TrieTableFormat.Components.DATA));
                assertTrue(comps.contains(TrieTableFormat.Components.STATS));
                assertTrue(comps.contains(TrieTableFormat.Components.FILTER));

                Pair<DecoratedKey, DecoratedKey> keyRange = TrieTableFormat.getInstance().getReaderFactory().readKeyRange(openedDesc, meta.partitioner);
                assertNotNull(keyRange);

                TrieTableReader reopened = (TrieTableReader) SSTableReader.open(cfs, openedDesc, comps, cfs.metadata);
                try
                {
                    verifyReaderContents(reopened, cfs, meta);
                }
                finally
                {
                    reopened.selfRef().release();
                }

                // Delete Filter.db and verify automatic Bloom filter rebuild on open (including deletion-only pk=2)
                assertTrue(openedDesc.fileFor(TrieTableFormat.Components.FILTER).tryDelete());
                Set<Component> compsNoFilter = openedDesc.discoverComponents();
                assertFalse(compsNoFilter.contains(TrieTableFormat.Components.FILTER));

                TrieTableReader rebuilt = (TrieTableReader) SSTableReader.open(cfs, openedDesc, compsNoFilter, cfs.metadata);
                try
                {
                    assertTrue(openedDesc.fileFor(TrieTableFormat.Components.FILTER).exists());
                    DecoratedKey dk2 = cfs.decorateKey(Int32Type.instance.decompose(2));
                    assertTrue("Rebuilt Bloom filter must include deletion-only partition pk=2",
                               rebuilt.mayContainAssumingKeyIsInRange(dk2));
                    verifyReaderContents(rebuilt, cfs, meta);
                }
                finally
                {
                    rebuilt.selfRef().release();
                }
            }
            finally
            {
                if (reader.selfRef().globalCount() > 0)
                    reader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testDirectTrieWriteRecordsEachPartitionSize() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        String large = "x".repeat(1000);
        for (int ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, large);
        for (int pk = 1; pk <= 20; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, 'small')", pk);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieMemtable mt = (TrieMemtable) cfs.getTracker().getView().getCurrentMemtable();
        TableMetadata meta = cfs.metadata();

        File dir = new File(Files.createTempDirectory("trietable-sizes-"));
        try
        {
            Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                             dir,
                                             meta.keyspace,
                                             meta.name,
                                             cfs.newSSTableDescriptor(dir).id);
            SerializationHeader header = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), EncodingStats.NO_STATS);
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                          .builder(desc)
                                                                          .setKeyCount(21)
                                                                          .setTableMetadataRef(cfs.metadata)
                                                                          .setMetadataCollector(new MetadataCollector(meta.comparator))
                                                                          .setSerializationHeader(header)
                                                                          .addDefaultComponents(Collections.emptyList())
                                                                          .build(txn, cfs);
                writePartitions(mt, writer);
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }

            try
            {
                EstimatedHistogram sizes = reader.getEstimatedPartitionSize();
                assertEquals(21, sizes.count());
                assertTrue("Largest partition size " + sizes.max(), sizes.max() > 100_000);
                assertTrue("Smallest partition size " + sizes.min(), sizes.min() < 1_000);
            }
            finally
            {
                reader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    private void verifyReaderContents(TrieTableReader reader, ColumnFamilyStore cfs, TableMetadata meta) throws Exception
    {
        DecoratedKey dk1 = cfs.decorateKey(Int32Type.instance.decompose(1));
        DecoratedKey dk2 = cfs.decorateKey(Int32Type.instance.decompose(2));
        DecoratedKey dk3 = cfs.decorateKey(Int32Type.instance.decompose(3));
        DecoratedKey dkMissing = cfs.decorateKey(Int32Type.instance.decompose(999));

        // Missing key returns an empty non-null iterator
        try (UnfilteredRowIterator missing = reader.rowIterator(dkMissing, Slices.ALL, ColumnFilter.all(meta), false, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(missing);
            assertTrue(missing.isEmpty());
        }

        // Deletion-only partition pk=2 preserves partition deletion
        try (UnfilteredRowIterator it2 = reader.rowIterator(dk2, Slices.ALL, ColumnFilter.all(meta), false, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(it2);
            assertEquals(200L, it2.partitionLevelDeletion().markedForDeleteAt());
            assertFalse(it2.hasNext());
        }

        // Partition 3 forward & reversed
        List<Integer> forwardCks = new ArrayList<>();
        try (UnfilteredRowIterator it3 = reader.rowIterator(dk3, Slices.ALL, ColumnFilter.all(meta), false, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(it3);
            assertFalse(it3.staticRow().isEmpty());
            while (it3.hasNext())
            {
                Row r = (Row) it3.next();
                forwardCks.add(Int32Type.instance.compose(r.clustering().bufferAt(0)));
            }
        }
        assertEquals(15, forwardCks.size());
        assertEquals(Integer.valueOf(0), forwardCks.get(0));
        assertEquals(Integer.valueOf(14), forwardCks.get(14));

        List<Integer> reversedCks = new ArrayList<>();
        try (UnfilteredRowIterator it3Rev = reader.rowIterator(dk3, Slices.ALL, ColumnFilter.all(meta), true, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(it3Rev);
            while (it3Rev.hasNext())
            {
                Row r = (Row) it3Rev.next();
                reversedCks.add(Int32Type.instance.compose(r.clustering().bufferAt(0)));
            }
        }
        assertEquals(15, reversedCks.size());
        assertEquals(Integer.valueOf(14), reversedCks.get(0));
        assertEquals(Integer.valueOf(0), reversedCks.get(14));

        // Partition 1 has static row + live rows + row deletion + range tombstone
        int seenUnfiltereds = 0;
        try (UnfilteredRowIterator it1 = reader.rowIterator(dk1, Slices.ALL, ColumnFilter.all(meta), false, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(it1);
            assertFalse(it1.staticRow().isEmpty());
            while (it1.hasNext())
            {
                it1.next();
                ++seenUnfiltereds;
            }
        }
        assertTrue("Expected rows + tombstones in pk=1, saw " + seenUnfiltereds, seenUnfiltereds >= 4);

        // Full scanner returns all 3 partitions in token order
        int scannedPartitions = 0;
        try (ISSTableScanner scanner = reader.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator p = scanner.next())
                {
                    ++scannedPartitions;
                }
            }
        }
        assertEquals(3, scannedPartitions);

        // KeyReader enumerates all 3 keys
        int keyCount = 0;
        try (KeyReader kr = reader.keyReader())
        {
            while (!kr.isExhausted())
            {
                assertNotNull(kr.key());
                ++keyCount;
                kr.advance();
            }
        }
        assertEquals(3, keyCount);

        // Full-range getPositionsForRanges returns [0, uncompressedLength]
        Range<Token> fullRange = new Range<>(meta.partitioner.getMinimumToken(), meta.partitioner.getMinimumToken());
        List<SSTableReader.PartitionPositionBounds> bounds = reader.getPositionsForRanges(Collections.singletonList(fullRange));
        assertEquals(1, bounds.size());
        assertEquals(0L, bounds.get(0).lowerPosition);
        assertEquals(reader.uncompressedLength(), bounds.get(0).upperPosition);
    }

    @Test
    public void testAppendForwardAndMarkResetAndFooterCorruption() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < 10; pk++)
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, ck, pk * 100 + ck, 1000L + pk);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable mt = cfs.getTracker().getView().getCurrentMemtable();
        TableMetadata meta = cfs.metadata();

        // Collect sorted partitions from memtable
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 10; pk++)
            keys.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(keys);

        File dir = new File(Files.createTempDirectory("trietable-append-"));
        try
        {
            Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                             dir,
                                             meta.keyspace,
                                             meta.name,
                                             cfs.newSSTableDescriptor(dir).id);
            SerializationHeader header = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), EncodingStats.NO_STATS);
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                          .builder(desc)
                                                                          .setKeyCount(10)
                                                                          .setTableMetadataRef(cfs.metadata)
                                                                          .setMetadataCollector(new MetadataCollector(meta.comparator))
                                                                          .setSerializationHeader(header)
                                                                          .addDefaultComponents(Collections.emptyList())
                                                                          .build(txn, cfs);
                // Write first 5 keys, mark(), write next 3, resetAndTruncate(), then write remaining 5
                for (int i = 0; i < 5; i++)
                {
                    try (UnfilteredRowIterator it = mt.rowIterator(keys.get(i)))
                    {
                        assertNotNull(writer.append(it));
                    }
                }
                writer.mark();
                for (int i = 5; i < 8; i++)
                {
                    try (UnfilteredRowIterator it = mt.rowIterator(keys.get(i)))
                    {
                        assertNotNull(writer.append(it));
                    }
                }
                writer.resetAndTruncate();
                for (int i = 5; i < 10; i++)
                {
                    try (UnfilteredRowIterator it = mt.rowIterator(keys.get(i)))
                    {
                        assertNotNull(writer.append(it));
                    }
                }
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }

            Descriptor openedDesc = reader.descriptor;
            try
            {
                assertEquals(10L, reader.estimatedKeys());
                for (DecoratedKey k : keys)
                {
                    try (UnfilteredRowIterator it = reader.rowIterator(k, Slices.ALL, ColumnFilter.all(meta), false, SSTableReadsListener.NOOP_LISTENER))
                    {
                        assertNotNull("Expected partition " + k, it);
                        int rows = 0;
                        while (it.hasNext())
                        {
                            it.next();
                            ++rows;
                        }
                        assertEquals(3, rows);
                    }
                }
            }
            finally
            {
                reader.selfRef().release();
            }

            // Flip a byte in the footer and verify CorruptSSTableException on reopen
            File dataFile = openedDesc.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
            byte[] all = Files.readAllBytes(dataFile.toPath());
            all[all.length - 12] ^= 0x55;
            Files.write(dataFile.toPath(), all);
            if (ChunkCache.instance != null)
                ChunkCache.instance.invalidateFileNow(dataFile);

            assertThrows(CorruptSSTableException.class,
                         () -> SSTableReader.open(cfs, openedDesc, openedDesc.discoverComponents(), cfs.metadata));
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testSchemaDropAndReAddNormalization() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 1, 10, 20, 30) USING TIMESTAMP 100");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieMemtable mt = (TrieMemtable) cfs.getTracker().getView().getCurrentMemtable();
        TableMetadata oldMeta = cfs.metadata();

        File dir = new File(Files.createTempDirectory("trietable-schema-"));
        try
        {
            Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                             dir,
                                             oldMeta.keyspace,
                                             oldMeta.name,
                                             cfs.newSSTableDescriptor(dir).id);
            SerializationHeader header = new SerializationHeader(false, oldMeta, oldMeta.regularAndStaticColumns(),
                                                                 new EncodingStats(100L, EncodingStats.NO_STATS.minLocalDeletionTime, EncodingStats.NO_STATS.minTTL));
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                          .builder(desc)
                                                                          .setKeyCount(1)
                                                                          .setTableMetadataRef(cfs.metadata)
                                                                          .setMetadataCollector(new MetadataCollector(oldMeta.comparator))
                                                                          .setSerializationHeader(header)
                                                                          .addDefaultComponents(Collections.emptyList())
                                                                          .build(txn, cfs);
                writePartitions(mt, writer);
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }

            try
            {
                // Drop b (at ts > 100), add d, then re-add b at the same column index!
                execute("ALTER TABLE %s DROP b USING TIMESTAMP 200");
                execute("ALTER TABLE %s ADD d int");
                execute("ALTER TABLE %s ADD b int");

                TableMetadata newMeta = cfs.metadata();
                assertTrue("Expected schema normalization to be required after drop+re-add",
                           reader.needsSchemaNormalization(newMeta));

                DecoratedKey dk1 = cfs.decorateKey(Int32Type.instance.decompose(1));
                try (UnfilteredRowIterator it = reader.rowIterator(dk1, Slices.ALL, ColumnFilter.all(newMeta), false, SSTableReadsListener.NOOP_LISTENER))
                {
                    assertNotNull(it);
                    assertTrue(it.hasNext());
                    Row row = (Row) it.next();
                    ColumnMetadata colA = newMeta.getColumn(ByteBuffer.wrap("a".getBytes()));
                    ColumnMetadata colB = newMeta.getColumn(ByteBuffer.wrap("b".getBytes()));
                    ColumnMetadata colC = newMeta.getColumn(ByteBuffer.wrap("c".getBytes()));
                    ColumnMetadata colD = newMeta.getColumn(ByteBuffer.wrap("d".getBytes()));

                    Cell<?> cellA = row.getCell(colA);
                    assertNotNull(cellA);
                    assertEquals(10, Int32Type.instance.compose(cellA.buffer()).intValue());

                    // b was written at ts=100 <= droppedTime=200 and should remain filtered after re-add.
                    assertNull("Dropped-and-re-added column b should not resurrect pre-drop cell", row.getCell(colB));

                    Cell<?> cellC = row.getCell(colC);
                    assertNotNull(cellC);
                    assertEquals(30, Int32Type.instance.compose(cellC.buffer()).intValue());

                    assertNull(row.getCell(colD));
                }
            }
            finally
            {
                reader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testDroppedColumnBoundByStatsMinTimestamp() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 1, 10, 20, 30) USING TIMESTAMP 100");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieMemtable mt = (TrieMemtable) cfs.getTracker().getView().getCurrentMemtable();
        TableMetadata oldMeta = cfs.metadata();

        File dir = new File(Files.createTempDirectory("trietable-schema-"));
        try
        {
            Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                             dir,
                                             oldMeta.keyspace,
                                             oldMeta.name,
                                             cfs.newSSTableDescriptor(dir).id);
            // The encoding base of the header is above the timestamps of the data.
            SerializationHeader header = new SerializationHeader(false, oldMeta, oldMeta.regularAndStaticColumns(),
                                                                 new EncodingStats(300L, EncodingStats.NO_STATS.minLocalDeletionTime, EncodingStats.NO_STATS.minTTL));
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                          .builder(desc)
                                                                          .setKeyCount(1)
                                                                          .setTableMetadataRef(cfs.metadata)
                                                                          .setMetadataCollector(new MetadataCollector(oldMeta.comparator))
                                                                          .setSerializationHeader(header)
                                                                          .addDefaultComponents(Collections.emptyList())
                                                                          .build(txn, cfs);
                writePartitions(mt, writer);
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }

            try
            {
                assertEquals(100L, reader.getMinTimestamp());
                execute("ALTER TABLE %s DROP b USING TIMESTAMP 200");
                execute("ALTER TABLE %s ADD b int");

                TableMetadata newMeta = cfs.metadata();
                assertTrue(reader.needsSchemaNormalization(newMeta));
                DecoratedKey dk1 = cfs.decorateKey(Int32Type.instance.decompose(1));
                List<Integer> values = new ArrayList<>();
                for (Object content : reader.normalizedPartitionTrie(dk1, newMeta).values())
                {
                    if (content instanceof CellData)
                        values.add(Int32Type.instance.compose(((CellData<?, ?>) content).buffer()));
                }
                assertEquals(Arrays.asList(10, 30), values);
            }
            finally
            {
                reader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testVerifierQuickOwnershipCheckAndSimpleIterator() throws Throwable
    {
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();

            execute("INSERT INTO %s (pk, ck, s, v) VALUES (1, 1, 'st', 10) USING TIMESTAMP 100");
            execute("DELETE v FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 2");
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

            // Verify simpleIterator works for both full and tombstoneOnly modes (used by CompactionController).
            DecoratedKey dk1 = cfs.decorateKey(Int32Type.instance.decompose(1));
            try (UnfilteredRowIterator full = reader.simpleIterator(null, dk1, 0L, false);
                 UnfilteredRowIterator tombs = reader.simpleIterator(null, dk1, 0L, true))
            {
                assertNotNull(full);
                assertFalse(full.isEmpty());
                assertNotNull(tombs);
                assertTrue(tombs.hasNext());
                Row tombRow = (Row) tombs.next();
                assertEquals(2, Int32Type.instance.compose(tombRow.clustering().bufferAt(0)).intValue());
                assertFalse("tombstoneOnly simpleIterator should not emit live-only rows", tombs.hasNext());
            }

            // Empty owned ranges should be exempted cleanly (matching SortedTableVerifier).
            IVerifier.Options emptyOwnedOpts = IVerifier.options()
                                                        .quick(true)
                                                        .checkOwnsTokens(true)
                                                        .tokenLookup(ks -> Collections.emptyList())
                                                        .build();
            try (IVerifier emptyVerifier = reader.getVerifier(cfs, new OutputHandler.LogOutput(), false, emptyOwnedOpts))
            {
                emptyVerifier.verify();
            }

            // Quick verification with checkOwnsTokens must fail when the key's token is outside owned ranges.
            Token t1 = dk1.getToken();
            Token after = t1.nextValidToken();
            Token after2 = after.nextValidToken();
            Range<Token> disjoint = new Range<>(after, after2);
            IVerifier.Options disjointOpts = IVerifier.options()
                                                      .quick(true)
                                                      .checkOwnsTokens(true)
                                                      .tokenLookup(ks -> Collections.singletonList(disjoint))
                                                      .build();
            try (IVerifier v2 = reader.getVerifier(cfs, new OutputHandler.LogOutput(), false, disjointOpts))
            {
                assertThrows(RuntimeException.class, v2::verify);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    @Test
    public void testEmptyPartitionKeyFooterRoundTrip() throws Throwable
    {
        File dir = new File(Files.createTempDirectory("trietable-footer-empty-key"));
        try
        {
            // Verify 0-length keys round-trip as empty ByteBuffers distinct from null.
            File emptyKeyFile = writeFooter(new File(dir, "empty-key-Partitions.db"),
                                            16,
                                            TrieTableFooter.builder()
                                                           .rootPosition(16)
                                                           .columnIndexes(new int[0], new int[]{ 0 })
                                                           .partitionCount(1)
                                                           .keys(ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.EMPTY_BYTE_BUFFER));
            try (FileHandle fh = new FileHandle.Builder(emptyKeyFile).complete())
            {
                TrieTableFooter footer = TrieTableFooter.read(fh);
                assertNotNull("Empty partition key should not deserialize as null", footer.firstKey);
                assertNotNull("Empty partition key should not deserialize as null", footer.lastKey);
                assertEquals(0, footer.firstKey.remaining());
                assertEquals(0, footer.lastKey.remaining());
                assertEquals(16L, footer.rootPosition);
                assertEquals(1L, footer.partitionCount);
            }

            // Verify null keys still round-trip as null.
            File nullKeyFile = writeFooter(new File(dir, "null-key-Partitions.db"), 0, TrieTableFooter.builder());
            try (FileHandle fh = new FileHandle.Builder(nullKeyFile).complete())
            {
                TrieTableFooter footer = TrieTableFooter.read(fh);
                assertNull(footer.firstKey);
                assertNull(footer.lastKey);
                assertEquals(0L, footer.rootPosition);
                assertEquals(0L, footer.partitionCount);
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testFooterRejectsUnknownVersionAndInvalidLengths() throws Throwable
    {
        File dir = new File(Files.createTempDirectory("trietable-footer-invalid"));
        try
        {
            File futureVersion = writeFooter(new File(dir, "version-Partitions.db"), 0,
                                             TrieTableFooter.builder().formatVersion(TrieTableFooter.FORMAT_VERSION + 1));
            assertFooterRejected(futureVersion, "Unsupported TrieTable footer version");

            File rootOutsideIndex = writeFooter(new File(dir, "root-Partitions.db"), 16,
                                                TrieTableFooter.builder()
                                                               .rootPosition(17)
                                                               .partitionCount(1)
                                                               .keys(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(1)));
            assertFooterRejected(rootOutsideIndex, "Invalid TrieTable index position");

            // A metadata length beyond the file is refused before the metadata is read.
            File bogusLength = writeFooter(new File(dir, "length-Partitions.db"), 0, TrieTableFooter.builder());
            byte[] bytes = Files.readAllBytes(bogusLength.toPath());
            ByteBuffer.wrap(bytes).putInt(bytes.length - TrieTableFooter.TRAILER_SIZE + 16, Integer.MAX_VALUE);
            Files.write(bogusLength.toPath(), bytes);
            assertFooterRejected(bogusLength, "Invalid TrieTable footer offsets");
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    private static File writeFooter(File file, int indexBytes, TrieTableFooter.Builder footer) throws IOException
    {
        try (SequentialWriter writer = new SequentialWriter(file, SequentialWriterOption.DEFAULT))
        {
            writer.write(new byte[indexBytes]);
            footer.write(writer);
            writer.finish();
        }
        return file;
    }

    private static void assertFooterRejected(File file, String message)
    {
        try (FileHandle fh = new FileHandle.Builder(file).complete())
        {
            TrieTableFooter.read(fh);
            fail("Expected " + file + " to be rejected");
        }
        catch (CorruptSSTableException e)
        {
            assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains(message));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// Reads that don't take the trie read path return the same from an sstable as from the memtable.
    @Test
    public void testReadsOfAllKindsOfColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c1 int, c2 text, s text static, sm map<int, text> static, a text, l list<int>, m map<text, int>, f frozen<set<int>>, "
                    + "PRIMARY KEY (pk, c1, c2)) WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 1; pk <= 2; pk++)
        {
            execute("INSERT INTO %s (pk, s, sm) VALUES (?, 's', {1: 'one', 2: 'two'})", pk);
            for (int c1 = 0; c1 < 5; c1++)
                execute("INSERT INTO %s (pk, c1, c2, a, l, m, f) VALUES (?, ?, 'a', ?, [1, 2], {'x': 1, 'y': 2}, {3, 4})", pk, c1, "a" + c1);
            execute("INSERT INTO %s (pk, c1, c2) VALUES (?, 1, 'ab')", pk);
            execute("UPDATE %s SET a = 'only a cell', m['z'] = 3 WHERE pk = ? AND c1 = 1 AND c2 = 'b'", pk);
            execute("UPDATE %s SET a = null WHERE pk = ? AND c1 = 3 AND c2 = 'a'", pk);
        }
        execute("DELETE m, l[0] FROM %s WHERE pk = 2 AND c1 = 0 AND c2 = 'a'");
        execute("DELETE FROM %s WHERE pk = 2 AND c1 = 1 AND c2 = 'a'");
        execute("DELETE FROM %s WHERE pk = 2 AND c1 > 3");
        execute("INSERT INTO %s (pk, s) VALUES (3, 'only a static row')");

        List<String> queries = new ArrayList<>(List.of("SELECT * FROM %s", "SELECT a FROM %s LIMIT 7", "SELECT DISTINCT pk, s FROM %s"));
        for (String selection : List.of("*", "a", "m", "s, l", "c1", "m['x'], f"))
            for (String restriction : List.of("", " AND c1 >= 1", " AND c1 = 1", " AND c1 = 1 AND c2 = 'a'", " AND c1 = 1 AND c2 = 'b'", " AND c1 = 1 AND c2 = 'c'",
                                              " AND c1 IN (0, 3)", " LIMIT 3", " ORDER BY c1 DESC", " AND c1 < 3 ORDER BY c1 DESC"))
                for (int pk = 1; pk <= 3; pk++)
                    queries.add("SELECT " + selection + " FROM %s WHERE pk = " + pk + restriction);
        List<Object[][]> expected = new ArrayList<>();
        for (String query : queries)
            expected.add(getRows(execute(query)));
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            flush();
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
        for (int i = 0; i < queries.size(); i++)
            assertRows(execute(queries.get(i)), expected.get(i));
    }

    /// Elements can have times below the ones that their partition is encoded against.
    @Test
    public void testPackedCellsBelowTheStatsOfTheirPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<int, int>)");
        EncodingStats stats = new EncodingStats(1_000_000L, 1_700_000_000L, 5000);
        PackedCellsBuilder cells = new PackedCellsBuilder();
        cells.add(ByteBufferUtil.bytes(1), new BufferCellData(ByteBufferUtil.bytes(10), 1000L, 1_600_000_000L, 100, false));
        cells.add(ByteBufferUtil.bytes(2), new BufferCellData(ByteBufferUtil.bytes(20), 2_000_000L, 1_700_000_100L, 6000, false));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieCellCodec.serializePackedCells(cells, null, stats, out);
            PackedCells.Reader reader = new PackedCells(out.asNewBuffer(), stats, null, null).reader();
            for (int i = 0; i < cells.count(); i++)
            {
                assertTrue(reader.next());
                assertEquals(cells.cell(i).toString(), reader.cell().toString());
                assertEquals(cells.path(i), reader.path());
            }
            assertFalse(reader.next());
        }
    }

    /// Collections of every size are read the same from an sstable as from the memtable, whole and by element, also after
    /// others were dropped and added again.
    @Test
    public void testReadsOfCollectionsOfAllSizes() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk int, ck int, gone map<text, text>, m map<text, text>, s set<int>, l list<text>, u " + udt + ", z int, sm map<int, text> static, "
                    + "PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        int[] sizes = { 1, 2, 60, 130, 700 };
        for (int ck = 0; ck < sizes.length; ck++)
        {
            Map<String, String> m = new TreeMap<>();
            Set<Integer> s = new TreeSet<>();
            List<String> l = new ArrayList<>();
            for (int i = 0; i < sizes[ck]; i++)
            {
                m.put(i == 0 ? "" : "key" + i, i == 1 ? "" : "value" + i);
                s.add(i - 1);
                l.add("element" + i);
            }
            execute("INSERT INTO %s (pk, ck, gone, m, s, l, u, z) VALUES (1, ?, ?, ?, ?, ?, {a: 1, b: null}, 1) USING TIMESTAMP 10", ck, m, m, s, l);
            execute("UPDATE %s USING TIMESTAMP 20 SET m['key1'] = 'newer', s = s + {77} WHERE pk = 1 AND ck = ?", ck);
            execute("UPDATE %s USING TIMESTAMP 20 AND TTL 100000 SET m['key3'] = 'expiring' WHERE pk = 1 AND ck = ?", ck);
            execute("DELETE m['key2'], s[0] FROM %s USING TIMESTAMP 30 WHERE pk = 1 AND ck = ?", ck);
        }
        execute("UPDATE %s SET sm = {1: 'one', 2: 'two'} WHERE pk = 1");
        execute("ALTER TABLE %s DROP gone");
        execute("ALTER TABLE %s ADD gone map<text, text>");
        execute("UPDATE %s SET gone = gone + {'back': 'again'} WHERE pk = 1 AND ck = 2");

        List<String> queries = new ArrayList<>();
        for (String selection : List.of("*", "m", "gone", "m['key1'], m['key2'], m['key3']", "m['']", "m['key55']", "m['key1'..'key3']", "s[77], s[0]", "s[-1..5]", "u, l", "u.a, z", "sm[2]", "sm"))
            for (String restriction : List.of("", " AND ck = 2", " AND ck >= 1", " AND ck IN (0, 4)", " ORDER BY ck DESC"))
                queries.add("SELECT " + selection + " FROM %s WHERE pk = 1" + restriction);
        List<Object[][]> expected = new ArrayList<>();
        for (String query : queries)
            expected.add(getRows(execute(query)));
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            flush();
            for (int i = 0; i < queries.size(); i++)
                assertRows(execute(queries.get(i)), expected.get(i));
            compact();
            for (int i = 0; i < queries.size(); i++)
                assertRows(execute(queries.get(i)), expected.get(i));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    @Test
    public void testOverlappingComplexSliceFilter() throws Throwable
    {
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<int, int>) WITH memtable = 'trie'");
            execute("INSERT INTO %s (pk, m) VALUES (1, {0: 0, 1: 1, 2: 2, 3: 3, 4: 4})");
            assertRows(execute("SELECT m[..3], m[3..4] FROM %s WHERE pk = 1"),
                       row(map(0, 0, 1, 1, 2, 2, 3, 3), map(3, 3, 4, 4)));
            flush();
            assertRows(execute("SELECT m[..3], m[3..4] FROM %s WHERE pk = 1"),
                       row(map(0, 0, 1, 1, 2, 2, 3, 3), map(3, 3, 4, 4)));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    @Test
    public void testScannerAndReaderRangePositionsAndLifecycle() throws Throwable
    {
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND bloom_filter_fp_chance = 1.0");
            disableCompaction();
            for (int i = 0; i < 5; i++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", i, i * 10);
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

            // Disjoint range must report empty positions and zero scanner length.
            Token afterLast = reader.getLast().getToken().nextValidToken();
            Range<Token> disjoint = new Range<>(afterLast, afterLast.nextValidToken());
            assertTrue(reader.getPositionsForRanges(Collections.singletonList(disjoint)).isEmpty());
            try (ISSTableScanner emptyScanner = reader.getScanner(Collections.singletonList(disjoint)))
            {
                assertEquals(0L, emptyScanner.getLengthInBytes());
                assertFalse(emptyScanner.hasNext());
                assertEquals(0L, emptyScanner.getCurrentPosition());
            }

            // Exhausted full scanner must reach getCurrentPosition() == getLengthInBytes(),
            // and using a simple scanner's row iterator after close must throw IllegalStateException.
            try (ISSTableScanner scanner = reader.getScanner())
            {
                UnfilteredRowIterator firstIt = scanner.next();
                firstIt.close();
                assertThrows(IllegalStateException.class, firstIt::hasNext);
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator it = scanner.next())
                    {
                        while (it.hasNext())
                            it.next();
                    }
                }
                assertEquals(scanner.getLengthInBytes(), scanner.getCurrentPosition());
            }

            // Advancing partitionIterator must allow uninitialized row iterators (closing them implicitly),
            // while rejecting advancing past an initialized, unconsumed row iterator.
            try (UnfilteredPartitionIterator piter = reader.partitionIterator(ColumnFilter.all(cfs.metadata()),
                                                                              DataRange.allData(cfs.metadata().partitioner),
                                                                              SSTableReadsListener.NOOP_LISTENER))
            {
                UnfilteredRowIterator uninitialized = piter.next();
                assertNotNull(uninitialized.partitionKey());
                assertTrue(piter.hasNext());
                assertThrows(IllegalStateException.class, uninitialized::hasNext);
                try (UnfilteredRowIterator initialized = piter.next())
                {
                    assertTrue(initialized.hasNext());
                    assertThrows(IllegalStateException.class, piter::hasNext);
                }
            }

            // Wrap-around DataRange (left > right) must unwrap cleanly and return matching keys in ascending token order.
            List<DecoratedKey> allKeys = new ArrayList<>();
            try (ISSTableScanner s = reader.getScanner())
            {
                while (s.hasNext())
                {
                    try (UnfilteredRowIterator it = s.next())
                    {
                        allKeys.add(it.partitionKey());
                    }
                }
            }
            assertEquals(5, allKeys.size());
            Range<Token> wrapRange = new Range<>(allKeys.get(2).getToken(), allKeys.get(1).getToken());
            DataRange wrapDataRange = DataRange.forTokenRange(wrapRange);
            List<DecoratedKey> wrapKeys = new ArrayList<>();
            try (UnfilteredPartitionIterator wrapIter = reader.partitionIterator(ColumnFilter.all(cfs.metadata()),
                                                                                 wrapDataRange,
                                                                                 SSTableReadsListener.NOOP_LISTENER))
            {
                while (wrapIter.hasNext())
                {
                    try (UnfilteredRowIterator it = wrapIter.next())
                    {
                        wrapKeys.add(it.partitionKey());
                    }
                }
            }
            assertEquals(4, wrapKeys.size());
            for (int i = 1; i < wrapKeys.size(); i++)
                assertTrue("Wrap-around keys must be strictly ascending: " + wrapKeys,
                           wrapKeys.get(i - 1).compareTo(wrapKeys.get(i)) < 0);

            // Missing-key EQ lookup without a Bloom filter must report INDEX_ENTRY_NOT_FOUND skip reason.
            DecoratedKey missingKey = cfs.decorateKey(Int32Type.instance.decompose(9999));
            AtomicReference<SSTableReadsListener.SkippingReason> skipReason = new AtomicReference<>();
            AbstractRowIndexEntry entry = reader.getRowIndexEntry(missingKey,
                                                                  SSTableReader.Operator.EQ,
                                                                  false,
                                                                  new SSTableReadsListener()
                                                                  {
                                                                      @Override
                                                                      public void onSSTableSkipped(SSTableReader sstable, SkippingReason reason)
                                                                      {
                                                                          skipReason.set(reason);
                                                                      }
                                                                  });
            assertNull(entry);
            assertEquals(SSTableReadsListener.SkippingReason.INDEX_ENTRY_NOT_FOUND, skipReason.get());
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    @Test
    public void testVerifierIllegalArgsAndScrubberNoTtl() throws Throwable
    {
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND bloom_filter_fp_chance = 1.0");
            disableCompaction();
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 42) USING TTL 3600");
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

            // Verifier with null cfs and mutateRepairStatus=true must throw IllegalArgumentException.
            IVerifier.Options mutateOpts = IVerifier.options().mutateRepairStatus(true).build();
            assertThrows(IllegalArgumentException.class,
                         () -> reader.getVerifier(null, new OutputHandler.LogOutput(), true, mutateOpts));

            // Scrubber with NO_TTL must strip TTL cleanly and preserve the row permanently.
            IScrubber.Options noTtlOpts = IScrubber.options()
                                                   .overwriteTTLMode(IScrubber.OverwriteTTLMode.NO_TTL)
                                                   .build();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(Collections.singletonList(reader), OperationType.SCRUB);
                 IScrubber scrubber = TrieTableFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), noTtlOpts))
            {
                IScrubber.ScrubResult result = scrubber.scrubWithResult();
                assertEquals(1L, result.goodPartitions);
                assertEquals(0L, result.badPartitions);
                assertEquals(1L, result.noTTLOverwrittenRows);
            }
            catch (Throwable t)
            {
                throw Throwables.unchecked(t);
            }

            assertRows(execute("SELECT pk, ck, v, ttl(v) FROM %s WHERE pk = 1"), row(1, 1, 42, null));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    /// Writes the partitions of the memtable from its trie, and returns how many there are.
    private static int writePartitions(TrieMemtable memtable, TrieTableWriter writer)
    {
        int count = 0;
        try (CloseableIterator<TrieBackedPartition> partitions = TrieMemtable.partitionsForFlush(memtable.mergedSubtrie(null, null), memtable.actualMetadata()))
        {
            for (; partitions.hasNext(); ++count)
                writer.appendTrie(partitions.next());
        }
        return count;
    }

    @Test
    public void testDeletionMarkersRoundTrip() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        TableMetadata metadata = currentTableMetadata();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), new EncodingStats(1000L, 1_500_000_000L, 0));
        ByteComparable.Version version = TrieBackedPartition.BYTE_COMPARABLE_VERSION;
        for (EncodingStats partitionStats : new EncodingStats[]{ EncodingStats.NO_STATS, header.stats(), new EncodingStats(1_000_000L, 1_600_000_000L, 0) })
        {
            TrieTableSerDe.MarkerSerDe serDe = new TrieTableSerDe.MarkerSerDe(header).forBranchOf(new TrieTablePartitionData(null, 0, 0, 0, 0, Long.MIN_VALUE, null, partitionStats));
            for (long timestamp : new long[]{ Long.MIN_VALUE + 1, -1L, 1000L, 999_999L, 1_000_000L, Long.MAX_VALUE })
            {
                InMemoryRangeTrie<TrieTombstoneMarker> deletions = InMemoryRangeTrie.shortLived(version);
                InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator = deletions.mutator(TrieBackedPartition.mergeTombstoneRanges(), x -> false);
                for (TrieTombstoneMarker.Kind kind : TrieTombstoneMarker.Kind.values())
                {
                    // sstables have the deletions of columns at the nodes of these
                    if (kind == TrieTombstoneMarker.Kind.COLUMN)
                        continue;
                    byte[] path = { 0x40, (byte) kind.ordinal() };
                    mutator.apply(RangeTrie.branch(ByteComparable.preencoded(version, path), version, TrieTombstoneMarker.covering(timestamp, 1_700_000_000L, kind)));
                    path[0] = 0x41;
                    mutator.apply(RangeTrie.point(ByteComparable.preencoded(version, path), version, true, TrieTombstoneMarker.point(timestamp, 1_700_000_000L, kind)));
                }
                TrieSchemaNormalizer.applyLevelMarkerBothSides(mutator, new byte[]{ 0x40, 0x02 }, TrieTombstoneMarker.LevelMarker.ROW);
                TrieSchemaNormalizer.applyLevelMarkerBothSides(mutator, new byte[]{ 0x42 }, TrieTombstoneMarker.LevelMarker.ROW);
                // Points inside a wider deletion.
                mutator.apply(RangeTrie.branch(ByteComparable.preencoded(version, new byte[]{ 0x41 }), version, TrieTombstoneMarker.covering(Long.MIN_VALUE + 1, 1_600_000_000L, TrieTombstoneMarker.Kind.ROW)));

                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    long root = OnDiskTrieWriter.write(deletions, serDe, out);
                    // Without the types of the in-memory nodes, which the trie adds to its own dump.
                    RangeTrie<TrieTombstoneMarker> expected = deletions::cursor;
                    assertEquals(expected.dump(), OnDiskRangeTrie.open(out.asNewBuffer(), serDe, version, root).dump());
                }
            }
        }
    }

    @Test
    public void testAppendTotalRowsNegativeMinLdtSerDeFlushBfLimitAndResilientScrub() throws Throwable
    {
        SSTableFormat<?, ?> prev = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            // 1. Append path (skiplist memtable -> TrieTableWriter.append) must populate getTotalRows(),
            //    and flush must honor BF_IGNORE_MEMORY_LIMIT_ON_FLUSH.
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'skiplist' AND compression = {'enabled': false}");
            disableCompaction();
            for (int i = 0; i < 100; i++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", i, "value_" + i + "_padding_0123456789");

            long bfSpace = BloomFilter.memoryLimiter.maxMemory - BloomFilter.memoryLimiter.memoryAllocated() - 100;
            boolean prevIgnore = CassandraRelevantProperties.BF_IGNORE_MEMORY_LIMIT_ON_FLUSH.getBoolean();
            try
            {
                CassandraRelevantProperties.BF_IGNORE_MEMORY_LIMIT_ON_FLUSH.setBoolean(true);
                BloomFilter.memoryLimiter.increment(bfSpace, true);
                flush();
            }
            finally
            {
                BloomFilter.memoryLimiter.decrement(bfSpace);
                CassandraRelevantProperties.BF_IGNORE_MEMORY_LIMIT_ON_FLUSH.setBoolean(prevIgnore);
            }

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
            assertEquals(100L, reader.getTotalRows());
            assertTrue("Flush with BF_IGNORE_MEMORY_LIMIT_ON_FLUSH must write Filter.db",
                       reader.descriptor.fileFor(TrieTableFormat.Components.FILTER).exists());

            // 2. TrieTableSerDe must unsigned-decode liveness, cell, and covering deletion times when the 32-bit
            //    delta against minLocalDeletionTime exceeds Integer.MAX_VALUE (post-2038 local deletion time).
            EncodingStats post2038Stats = new EncodingStats(1_000_000L, 1_500_000_000L, 100);
            SerializationHeader post2038Header = new SerializationHeader(true, cfs.metadata(), cfs.metadata().regularAndStaticColumns(), post2038Stats);
            DeserializationHelper desHelper = new DeserializationHelper(cfs.metadata(), MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
            TrieTableSerDe.ContentSerDe contentSerDe = new TrieTableSerDe.ContentSerDe(post2038Header, desHelper, false);
            TrieTableSerDe.MarkerSerDe markerSerDe = new TrieTableSerDe.MarkerSerDe(post2038Header);

            long expectedPost2038Ldt = 3_800_000_000L;
            LivenessInfo expectedLiveness = LivenessInfo.withExpirationTime(1_000_005L, 600, expectedPost2038Ldt);
            DeletionTime expectedDel = DeletionTime.build(1_000_002L, expectedPost2038Ldt);
            ColumnMetadata valCol = cfs.metadata().regularColumns().iterator().next();
            Clustering<?> ck = Clustering.make(Int32Type.instance.decompose(7));
            Row.Builder rowBuilder = BTreeRow.unsortedBuilder();
            rowBuilder.newRow(ck);
            rowBuilder.addPrimaryKeyLivenessInfo(expectedLiveness);
            rowBuilder.addRowDeletion(Row.Deletion.regular(expectedDel));
            rowBuilder.addCell(new BufferCell(valCol, 1_000_006L, 600, expectedPost2038Ldt, Int32Type.instance.decompose(42), null));
            TrieBackedPartition.ContentBuilder contentBuilder = new TrieBackedPartition.ContentBuilder(cfs.metadata(), DeletionTime.LIVE, false, false);
            contentBuilder.addRow(rowBuilder.build());
            contentBuilder.complete();
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                long root = OnDiskDeletionAwareTrieWriter.write(contentBuilder.trie(), contentSerDe, markerSerDe, out);
                OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> onDisk =
                    OnDiskDeletionAwareTrie.open(out.asNewBuffer(), contentSerDe, markerSerDe, TrieBackedPartition.BYTE_COMPARABLE_VERSION, root);
                ByteComparable rowKey = cfs.metadata().comparator.asByteComparable(ck);
                LivenessInfo decodedLiveness = (LivenessInfo) onDisk.get(rowKey);
                assertNotNull(decodedLiveness);
                assertEquals(expectedPost2038Ldt, decodedLiveness.localExpirationTime());
                assertEquals(600, decodedLiveness.ttl());
                int cellCount = 0;
                for (Object val : onDisk.values())
                {
                    if (val instanceof CellData)
                    {
                        CellData<?, ?> decodedCell = (CellData<?, ?>) val;
                        assertEquals(expectedPost2038Ldt, decodedCell.localDeletionTime());
                        assertEquals(600, decodedCell.ttl());
                        cellCount++;
                    }
                }
                assertEquals(1, cellCount);
                TrieTombstoneMarker decodedMarker = onDisk.deletionBranchAtRoot().get(rowKey);
                assertNotNull(decodedMarker);
                assertEquals(expectedPost2038Ldt, decodedMarker.rightDeletion().localDeletionTime());
            }

            // 3. Page-aware direct flush with unequal partition sizes (>4 KiB and small): getPositionsForRanges must
            //    never return empty sections for individual interior token ranges even when page packing inverts offsets.
            String bigPayload = new String(new char[8192]).replace('\0', 'x');
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            for (int pk = 0; pk < 30; pk++)
            {
                String val = (pk % 3 == 0) ? bigPayload : "s";
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, ?)", pk, val);
            }
            flush();
            ColumnFamilyStore bigCfs = getCurrentColumnFamilyStore();
            TrieTableReader bigReader = (TrieTableReader) bigCfs.getLiveSSTables().iterator().next();
            List<DecoratedKey> allKeys = new ArrayList<>();
            try (ISSTableScanner sc = bigReader.getScanner())
            {
                while (sc.hasNext())
                {
                    try (UnfilteredRowIterator it = sc.next())
                    {
                        allKeys.add(it.partitionKey());
                    }
                }
            }
            assertEquals(30, allKeys.size());
            for (int i = 1; i < allKeys.size() - 1; i++)
            {
                Token prevTok = allKeys.get(i - 1).getToken();
                Token curTok = allKeys.get(i).getToken();
                List<SSTableReader.PartitionPositionBounds> sections =
                    bigReader.getPositionsForRanges(Collections.singletonList(new Range<>(prevTok, curTok)));
                assertFalse("Interior token range for key " + i + " must not return empty sections", sections.isEmpty());
                assertTrue(sections.get(0).lowerPosition < sections.get(0).upperPosition);
            }

            // 4. Corrupting an early partition in Data.db: resilient scrub with skipCorrupted must recover later intact
            //    partitions instead of throwing on scanner construction.
            long p0 = OnDiskDeletionAwareTrie.rootOfTail(reader.normalizedPartitionTrie(reader.getFirst(), reader.metadata()));
            assertTrue(p0 > 16);
            // The root node of the first partition and the nodes before it.
            byte[] garbage = new byte[16];
            Arrays.fill(garbage, (byte) 0xFF);
            try (FileChannel ch = FileChannel.open(reader.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath(), StandardOpenOption.WRITE))
            {
                ch.position(p0 - 16);
                ch.write(ByteBuffer.wrap(garbage));
            }
            if (ChunkCache.instance != null)
                ChunkCache.instance.invalidateFileNow(reader.getDataFile());

            IScrubber.Options skipOpts = IScrubber.options().checkData().skipCorrupted().build();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(Collections.singletonList(reader), OperationType.SCRUB);
                 IScrubber scrubber = TrieTableFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), skipOpts))
            {
                IScrubber.ScrubResult result = scrubber.scrubWithResult();
                assertTrue("Expected at least one bad partition", result.badPartitions >= 1);
                assertTrue("Expected intact partitions after the corrupt one to be recovered", result.goodPartitions >= 3);
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prev);
        }
    }

    @Test
    public void testMultiChunkCompressedTrieReadWithChunkCacheDisabledAndCompactionClose() throws Throwable
    {
        SSTableFormat<?, ?> prevFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        boolean prevCacheEnabled = ChunkCache.instance != null && ChunkCache.instance.isEnabled();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        if (ChunkCache.instance != null)
            ChunkCache.instance.enable(false);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");
            disableCompaction();
            StringBuilder pad = new StringBuilder(512);
            for (int i = 0; i < 64; i++)
                pad.append("01234567");
            String payload = pad.toString();
            for (int pk = 0; pk < 80; pk++)
            {
                for (int ck = 0; ck < 4; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, payload + "_" + pk + "_" + ck);
            }
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
            assertTrue("Expected multi-chunk compressed TrieTable Data.db",
                       reader.uncompressedLength() > 4 * 4096L);

            // Repeated lookups exercise the derived index-chunk cache while ChunkCache is disabled.
            for (int pass = 0; pass < 2; pass++)
            {
                for (int pk : new int[]{ 0, 17, 42, 79 })
                {
                    assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = ?", pk),
                               row(pk, 0, payload + "_" + pk + "_0"),
                               row(pk, 1, payload + "_" + pk + "_1"),
                               row(pk, 2, payload + "_" + pk + "_2"),
                               row(pk, 3, payload + "_" + pk + "_3"));
                }
            }

            // Write an update and compact so the first SSTable reader is closed and its cached index chunks evicted.
            execute("INSERT INTO %s (pk, ck, v) VALUES (42, 0, 'updated_42_0')", new Object[0]);
            flush();
            compact();

            assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 42"),
                       row(42, 0, "updated_42_0"),
                       row(42, 1, payload + "_42_1"),
                       row(42, 2, payload + "_42_2"),
                       row(42, 3, payload + "_42_3"));
        }
        finally
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.enable(prevCacheEnabled);
            DatabaseDescriptor.setSelectedSSTableFormat(prevFormat);
        }
    }

    @Test
    public void testPartitionsRootPageCacheSmallMultiPageAndReopen() throws Throwable
    {
        SSTableFormat<?, ?> prevFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            // Small Partitions.db (< 4 KB) where the entire partition index fits in the cached root page.
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            for (int pk = 0; pk < 5; pk++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, ?)", pk, "small_" + pk);
            flush();

            ColumnFamilyStore smallCfs = getCurrentColumnFamilyStore();
            TrieTableReader smallReader = (TrieTableReader) smallCfs.getLiveSSTables().iterator().next();
            assertTrue("Expected small Partitions.db rootPosition < 4096, got " + smallReader.footer().rootPosition,
                       smallReader.footer().rootPosition > 0 && smallReader.footer().rootPosition < 4096);
            verifyPointAndRangeAndReopen(smallCfs, smallReader, 5, "small_");

            // Multi-page Partitions.db (> 4 KB) where the root page is cached and deeper nodes read from file.
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            int multiCount = 1500;
            for (int pk = 0; pk < multiCount; pk++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, ?)", pk, "multi_" + pk);
            flush();

            ColumnFamilyStore multiCfs = getCurrentColumnFamilyStore();
            TrieTableReader multiReader = (TrieTableReader) multiCfs.getLiveSSTables().iterator().next();
            assertTrue("Expected multi-page Partitions.db rootPosition > 4096, got " + multiReader.footer().rootPosition,
                       multiReader.footer().rootPosition > 4096);
            verifyPointAndRangeAndReopen(multiCfs, multiReader, multiCount, "multi_");
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prevFormat);
        }
    }

    @Test
    public void testVerifyReadsRootPageFromDisk() throws Throwable
    {
        SSTableFormat<?, ?> prevFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            // An index within a page, and one of several pages.
            for (int partitions : new int[]{ 5, 1500 })
            {
                createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie'");
                disableCompaction();
                for (int pk = 0; pk < partitions; pk++)
                    execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
                flush();

                TrieTableReader reader = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
                long root = reader.footer().rootPosition;
                assertEquals(partitions > 5, root > PageAware.PAGE_SIZE);
                TrieTableStructureVerifier.verifyExternal(reader);

                byte[] garbage = new byte[16];
                Arrays.fill(garbage, (byte) 0xFF);
                try (FileChannel ch = FileChannel.open(reader.descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX).toPath(), StandardOpenOption.WRITE))
                {
                    ch.write(ByteBuffer.wrap(garbage), root - garbage.length);
                }
                assertThrows(IllegalStateException.class, () -> TrieTableStructureVerifier.verifyExternal(reader));
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(prevFormat);
        }
    }

    private void verifyPointAndRangeAndReopen(ColumnFamilyStore cfs, TrieTableReader reader, int count, String prefix) throws Throwable
    {
        int[] probeKeys = count <= 10 ? new int[]{ 0, 2, count - 1 } : new int[]{ 0, 1, count / 3, count / 2, count - 2, count - 1 };
        for (int pk : probeKeys)
            assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = ?", pk), row(pk, 0, prefix + pk));
        assertEmpty(execute("SELECT pk, ck, v FROM %s WHERE pk = ?", count + 100));

        // Verify cloned reader (moved start + restored start) and fresh disk reopen both read every partition.
        DecoratedKey midKey = cfs.decorateKey(Int32Type.instance.decompose(count / 2));
        SSTableReader moved = reader.cloneWithNewStart(midKey);
        try
        {
            SSTableReader restored = moved.cloneWithRestoredStart(reader.getFirst());
            try
            {
                assertRowCount(restored, count);
            }
            finally
            {
                restored.selfRef().release();
            }
        }
        finally
        {
            if (moved != reader)
                moved.selfRef().release();
        }

        SSTableReader reopened = SSTableReader.open(cfs, reader.descriptor, cfs.metadata);
        try
        {
            assertRowCount(reopened, count);
            for (int pk : probeKeys)
            {
                DecoratedKey dk = cfs.decorateKey(Int32Type.instance.decompose(pk));
                try (UnfilteredRowIterator it = reopened.rowIterator(dk, Slices.ALL, ColumnFilter.all(cfs.metadata()), false, SSTableReadsListener.NOOP_LISTENER))
                {
                    assertTrue("Expected row for pk=" + pk, it.hasNext());
                    it.next();
                    assertFalse(it.hasNext());
                }
            }
            DecoratedKey absent = cfs.decorateKey(Int32Type.instance.decompose(count + 100));
            try (UnfilteredRowIterator it = reopened.rowIterator(absent, Slices.ALL, ColumnFilter.all(cfs.metadata()), false, SSTableReadsListener.NOOP_LISTENER))
            {
                assertFalse(it.hasNext());
            }
        }
        finally
        {
            reopened.selfRef().release();
        }
    }

    private static void assertRowCount(SSTableReader reader, int expectedPartitions)
    {
        int seen = 0;
        try (ISSTableScanner scanner = reader.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator it = scanner.next())
                {
                    while (it.hasNext())
                        it.next();
                    seen++;
                }
            }
        }
        assertEquals(expectedPartitions, seen);
    }
}
