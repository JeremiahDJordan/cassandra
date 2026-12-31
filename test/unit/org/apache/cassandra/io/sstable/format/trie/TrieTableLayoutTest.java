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
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Predicate;

import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionTasks;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieCellCodec;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.DseStreamTestUtil;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.EncryptorTest;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.CellReader;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.CompressedChunkReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.memory.BufferPools;
import org.junit.function.ThrowingRunnable;

import static org.apache.cassandra.config.CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING;
import static org.apache.cassandra.config.CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING_THRESHOLD;
import static org.apache.cassandra.config.CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING_WINDOW;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieTableLayoutTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());
    private static final String ENCRYPTION = "{'class': 'Encryptor', 'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': 128, "
                                             + "'key_provider': '" + EncryptorTest.KeyProviderFactoryStub.class.getName() + "'}";

    private SSTableFormat<?, ?> previousFormat;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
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
        if (previousFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Test
    public void testCellReaderMatchesRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck1 int, ck2 text, s text static, a text, b int, m map<text, int>, PRIMARY KEY (pk, ck1, ck2))");
        disableCompaction();
        long timestamp = 0;
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, 's') USING TIMESTAMP ?", pk, ++timestamp);
            for (int ck1 = 0; ck1 < 4; ck1++)
                for (int ck2 = 0; ck2 < 3; ck2++)
                    execute("INSERT INTO %s (pk, ck1, ck2, a, b, m) VALUES (?, ?, ?, ?, ?, {'k': 1}) USING TIMESTAMP ? AND TTL ?",
                            pk, ck1, "c" + ck2, "a" + timestamp, pk, ++timestamp, pk % 5 == 0 ? 100000 : 0);
        }
        flush();
        for (int pk = 0; pk < 20; pk += 2)
        {
            execute("DELETE a FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck1 = 0 AND ck2 = 'c0'", ++timestamp, pk);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck1 = 1 AND ck2 = 'c1'", ++timestamp, pk);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck1 = 2", ++timestamp, pk);
            execute("INSERT INTO %s (pk, ck1, ck2, b) VALUES (?, 2, 'c1', 7) USING TIMESTAMP ?", pk, ++timestamp);
        }
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 3", ++timestamp);
        flush();
        assertCellReadersMatchRows();
        compact();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        assertCellReadersMatchRows();
        // The cells of a dropped column with the same name must not be found.
        alterTable("ALTER TABLE %s DROP a USING TIMESTAMP " + ++timestamp);
        alterTable("ALTER TABLE %s ADD a text");
        assertCellReadersMatchRows();
    }

    private void assertCellReadersMatchRows()
    {
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        int found = 0;
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (String name : new String[]{ "a", "b" })
            {
                ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes(name));
                try (CellReader cells = sstable.cellReader(column))
                {
                    // Some of the partitions, clusterings and rows do not exist.
                    for (int pk = 21; pk >= 0; pk--)
                        for (int ck1 = 0; ck1 < 5; ck1++)
                            for (int ck2 = 0; ck2 < 4; ck2++)
                            {
                                DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(pk));
                                Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(ck1), ByteBufferUtil.bytes("c" + ck2));
                                Cell<?> expected = null;
                                try (UnfilteredRowIterator rows = sstable.rowIterator(key, Slices.with(metadata.comparator, Slice.make(clustering)),
                                                                                      ColumnFilter.all(metadata), false, SSTableReadsListener.NOOP_LISTENER))
                                {
                                    while (rows.hasNext())
                                    {
                                        Unfiltered unfiltered = rows.next();
                                        if (unfiltered.isRow())
                                            expected = ((Row) unfiltered).getCell(column);
                                    }
                                }
                                Cell<?> actual = cells.read(key, clustering);
                                assertEquals(expected, actual);
                                if (actual != null)
                                    found++;
                            }
                }
            }
        }
        assertTrue(found > 0);
    }

    @Test
    public void testWriterKeepsColumnNumberingWhenColumnAdded() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, b text, d text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata before = cfs.metadata();
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 2; pk++)
            keys.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(keys);

        File dir = new File(Files.createTempDirectory("trietable-alter-"));
        try
        {
            TrieTableReader reader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                writer.append(partition(before, keys.get(0)));
                // The added column sorts before the existing ones.
                execute("ALTER TABLE %s ADD a text");
                writer.append(partition(before, keys.get(1)));
                reader = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }
            try
            {
                TableMetadata after = cfs.metadata();
                for (DecoratedKey key : keys)
                {
                    int pk = Int32Type.instance.compose(key.getKey());
                    int rows = 0;
                    try (UnfilteredRowIterator it = reader.rowIterator(key, Slices.ALL,
                                                                        ColumnFilter.all(after), false, SSTableReadsListener.NOOP_LISTENER))
                    {
                        while (it.hasNext())
                        {
                            Row row = (Row) it.next();
                            int ck = Int32Type.instance.compose(row.clustering().bufferAt(0));
                            assertNull(row.getCell(after.getColumn(ByteBufferUtil.bytes("a"))));
                            assertEquals("b" + pk + ck, value(row.getCell(after.getColumn(ByteBufferUtil.bytes("b")))));
                            assertEquals("d" + pk + ck, value(row.getCell(after.getColumn(ByteBufferUtil.bytes("d")))));
                            ++rows;
                        }
                    }
                    assertEquals(3, rows);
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

    /// A partition of another node, which has a column that was added after the writer was made.
    @Test
    public void testFrameWithOtherColumnNumbers() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, b text, d text) WITH compression = {'enabled': false}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File dir = new File(Files.createTempDirectory("trietable-frame-"));
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            TrieTableWriter writer = newWriter(cfs, dir, txn);
            // The added column sorts before the existing ones.
            execute("ALTER TABLE %s ADD a text");
            execute("INSERT INTO %s (pk, b, d) VALUES (1, 'b', 'd')");
            flush();
            TrieTableReader source = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
            long root;
            try (TrieTablePartitions partitions = source.partitions(null, false))
            {
                assertTrue(partitions.advance());
                root = partitions.root();
            }
            ByteBuffer data = ByteBuffer.wrap(Files.readAllBytes(source.getDataFile().toPath()), 0, (int) root);
            TableMetadata after = cfs.metadata();
            writer.appendFrame(new TrieTablePartitionFrame.Reader(after, source.header, source.descriptor.version,
                                                                  source.footer().staticIndexes, source.footer().regularIndexes).read(data));
            SSTableReader reader = writer.finish(true, null);
            txn.finish();
            try (UnfilteredRowIterator it = reader.rowIterator(source.getFirst(), Slices.ALL, ColumnFilter.all(after), false, SSTableReadsListener.NOOP_LISTENER))
            {
                Row row = (Row) it.next();
                assertNull(row.getCell(after.getColumn(ByteBufferUtil.bytes("a"))));
                assertEquals("b", value(row.getCell(after.getColumn(ByteBufferUtil.bytes("b")))));
                assertEquals("d", value(row.getCell(after.getColumn(ByteBufferUtil.bytes("d")))));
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

    private static UnfilteredRowIterator partition(TableMetadata metadata, DecoratedKey key)
    {
        int pk = Int32Type.instance.compose(key.getKey());
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key).timestamp(100);
        for (int ck = 0; ck < 3; ck++)
            builder.row(ck).add("b", "b" + pk + ck).add("d", "d" + pk + ck);
        return builder.build().unfilteredIterator();
    }

    private static String value(Cell<?> cell)
    {
        assertNotNull(cell);
        return UTF8Type.instance.compose(cell.buffer());
    }

    private static TrieTableWriter newWriter(ColumnFamilyStore cfs, File dir, LifecycleTransaction txn)
    {
        TableMetadata metadata = cfs.metadata();
        Descriptor desc = new Descriptor(TrieTableFormat.getInstance().getLatestVersion(),
                                         dir,
                                         metadata.keyspace,
                                         metadata.name,
                                         cfs.newSSTableDescriptor(dir).id);
        SerializationHeader header = new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS);
        return (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                .builder(desc)
                                                .setKeyCount(10)
                                                .setTableMetadataRef(cfs.metadata)
                                                .setMetadataCollector(new MetadataCollector(metadata.comparator))
                                                .setSerializationHeader(header)
                                                .addDefaultComponents(Collections.emptyList())
                                                .build(txn, cfs);
    }

    @Test
    public void testCompactionCopiesPartitionsWithNothingToPurge() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 50; pk++)
            for (int ck = 0; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 1000", pk, ck, "v" + pk + ck);
        flush();

        SSTableReader flushed = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        byte[] flushedData = Files.readAllBytes(flushed.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath());

        compact();
        Set<SSTableReader> live = getCurrentColumnFamilyStore().getLiveSSTables();
        assertEquals(1, live.size());
        SSTableReader compacted = live.iterator().next();
        assertTrue(compacted != flushed);
        assertArrayEquals(flushedData, Files.readAllBytes(compacted.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath()));
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 7"),
                   row(0, "v70"), row(1, "v71"), row(2, "v72"), row(3, "v73"), row(4, "v74"));
    }

    @Test
    public void testCellsTakeTheTimesOfTheirRow() throws Throwable
    {
        String insert = "INSERT INTO %s (pk, ck, a, b, c, d) VALUES (1, ?, 1, 2, 3, 4) USING TIMESTAMP ? AND TTL ?";
        String insertNulls = "INSERT INTO %s (pk, ck, a, b, c, d) VALUES (1, ?, null, null, null, null) USING TIMESTAMP ? AND TTL ?";
        String update = "UPDATE %s USING TIMESTAMP ? AND TTL ? SET a = 1, b = 2, c = 3, d = 4 WHERE pk = 1 AND ck = ?";
        // At most 4 bytes for a timestamp, and 3 each for a TTL and an expiration time.
        checkCellsTakeTheTimesOfTheirRow(insert, 0, 4);
        checkCellsTakeTheTimesOfTheirRow(insert, 100000, 10);
        checkCellsTakeTheTimesOfTheirRow(update, 0, 4);
        checkCellsTakeTheTimesOfTheirRow(update, 100000, 10);
        // Each cell tombstone has its own local deletion time.
        checkCellsTakeTheTimesOfTheirRow(insertNulls, 0, 4 + 4);
    }

    /// Writing a whole collection deletes the one before it. That and the deletions of elements are with the cells of small
    /// collections, so that a partition only has a deletion branch for other deletions.
    @Test
    public void testDeletionsOfSmallCollectionsNeedNoBranch() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, text>, s set<text>, sm map<int, int> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, m, s, sm) VALUES (1, 1, {1: 'a', 2: 'b'}, {'c'}, {1: 1})");
        execute("INSERT INTO %s (pk, ck, m, s) VALUES (1, 2, {1: 'a', 2: 'b'}, {})");
        execute("DELETE m[1] FROM %s WHERE pk = 1 AND ck = 2");
        execute("INSERT INTO %s (pk, ck, m) VALUES (2, 1, {1: 'a'})");
        execute("DELETE FROM %s WHERE pk = 2 AND ck = 2");
        flush();
        checkDeletionBranches();
        execute("UPDATE %s SET m = {3: 'd'} WHERE pk = 1 AND ck = 1");
        execute("DELETE m[2] FROM %s WHERE pk = 1 AND ck = 2");
        flush();
        compact();
        checkDeletionBranches();
        assertRows(execute("SELECT ck, m, s, sm FROM %s WHERE pk = 1"),
                   row(1, map(3, "d"), set("c"), map(1, 1)),
                   row(2, null, null, map(1, 1)));
    }

    /// Collections of all sizes around the limit keep their deletion when they are merged, and when they are copied then.
    @Test
    public void testCollectionsAtTheSizeLimitKeepTheirDeletions() throws Throwable
    {
        try (WithProperties packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 4096))
        {
            checkCollectionsAtTheSizeLimitKeepTheirDeletions();
        }
    }

    private void checkCollectionsAtTheSizeLimitKeepTheirDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>, v int) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();
        int partitions = 200;
        for (int pk = 0; pk < partitions; pk++)
        {
            Map<String, String> m = new TreeMap<>();
            for (int i = 0; i < 10; i++)
                m.put("a" + i, "v".repeat(190));
            m.put("b", "v".repeat(pk));
            execute("INSERT INTO %s (pk, m, v) VALUES (?, ?, 1) USING TIMESTAMP 1000", pk, m);
        }
        flush();
        for (int pk = 0; pk < partitions; pk++)
        {
            Map<String, String> m = new TreeMap<>();
            for (int i = 0; i < 10; i++)
                m.put("c" + i, "v".repeat(195));
            execute("UPDATE %s USING TIMESTAMP 1000 SET m = m + ? WHERE pk = ?", m, pk);
        }
        flush();
        compact();
        checkDeletionsOfCollections(partitions);

        for (int pk = 0; pk < partitions; pk++)
            execute("UPDATE %s USING TIMESTAMP 2000 SET v = 2 WHERE pk = ?", pk);
        flush();
        compact();
        checkDeletionsOfCollections(partitions);
    }

    private void checkDeletionsOfCollections(int partitions)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ColumnMetadata column = cfs.metadata().getColumn(ByteBufferUtil.bytes("m"));
        for (int pk = 0; pk < partitions; pk++)
        {
            ComplexColumnData cells = Util.getOnlyRowUnfiltered(Util.cmd(cfs, pk).build()).getComplexColumnData(column);
            assertEquals("partition " + pk, 999, cells.complexDeletion().markedForDeleteAt());
            assertEquals("partition " + pk, 21, cells.cellsCount());
        }
    }

    /// Whether a collection is packed only depends on its elements, and not on whether a flush, a compaction or a rewrite writes
    /// it. The keys of some are longer in a trie than serialized, and those of others are shorter.
    @Test
    public void testSameCollectionsArePackedByAllWriters() throws Throwable
    {
        try (WithProperties packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 4096))
        {
            checkSameCollectionsArePackedByAllWriters();
        }
    }

    private void checkSameCollectionsArePackedByAllWriters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>, s set<bigint>) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int half = 0; half < 2; half++)
        {
            for (int pk = 0; pk < 150; pk++)
            {
                Map<String, String> m = new TreeMap<>();
                Set<Long> s = new TreeSet<>();
                for (int i = half; i < 300 + 2 * pk; i += 2)
                {
                    m.put("k" + i, "value");
                    s.add((long) i);
                }
                execute("UPDATE %s USING TIMESTAMP 1000 SET m = m + ?, s = s + ? WHERE pk = ?", m, s, pk);
            }
            flush();
        }
        compact();
        long merged = Iterables.getOnlyElement(cfs.getLiveSSTables()).uncompressedLength();

        for (int pk = 0; pk < 150; pk++)
        {
            Map<String, String> m = new TreeMap<>();
            Set<Long> s = new TreeSet<>();
            for (int i = 0; i < 300 + 2 * pk; i++)
            {
                m.put("k" + i, "value");
                s.add((long) i);
            }
            execute("UPDATE %s USING TIMESTAMP 1000 SET m = m + ?, s = s + ? WHERE pk = ?", m, s, pk);
        }
        Set<SSTableReader> before = Set.copyOf(cfs.getLiveSSTables());
        flush();
        SSTableReader flushed = Iterables.getOnlyElement(Sets.difference(cfs.getLiveSSTables(), before));
        assertEquals(merged, flushed.uncompressedLength());
    }

    /// Rows of which only collections are deleted are not in the live trie, so that a read for a few live rows doesn't come across
    /// them. Neither are those with deleted elements once they are compacted.
    @Test
    public void testRowsOfDeletedCollectionsAreNotInTheLiveTrie() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, s set<int>, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();
        int deletedRows = 3000;
        for (int ck = 0; ck < deletedRows; ck++)
        {
            if (ck % 3 > 0)
                execute("DELETE m FROM %s USING TIMESTAMP 2000 WHERE pk = 1 AND ck = ?", ck);
            if (ck % 3 < 2)
                execute("DELETE s[1] FROM %s USING TIMESTAMP 2000 WHERE pk = 1 AND ck = ?", ck);
        }
        execute("INSERT INTO %s (pk, ck, m, v) VALUES (1, ?, {1: 1}, 1) USING TIMESTAMP 2000", deletedRows);
        execute("UPDATE %s USING TIMESTAMP 2000 SET m = {2: 2} WHERE pk = 1 AND ck = ?", deletedRows + 1);
        flush();
        assertEquals(2 + deletedRows / 3 * 2, countInLiveTries(content -> content instanceof LivenessInfo));

        // older data that is deleted in one of three rows, and an update of a row
        for (int ck = 0; ck < deletedRows; ck += 100)
            execute("UPDATE %s USING TIMESTAMP 1000 SET m = m + {1: 1}, s = s + {1} WHERE pk = 1 AND ck = ?", ck);
        flush();
        execute("UPDATE %s USING TIMESTAMP 3000 SET v = 7 WHERE pk = 1 AND ck = 1");
        flush();
        List<String> rows = rowsWithDeletions(1);
        assertEquals(deletedRows + 2, rows.size());
        // the second one has a single sstable as its input
        for (int compaction = 0; compaction < 2; compaction++)
        {
            compact();
            assertEquals(2 + 20 + 1, countInLiveTries(content -> content instanceof LivenessInfo));
            assertEquals(rows, rowsWithDeletions(1));
            assertRows(execute("SELECT ck, m, s, v FROM %s WHERE pk = 1 AND ck > 0 LIMIT 1"), row(1, null, null, 7));
            assertRows(execute("SELECT ck, m, s, v FROM %s WHERE pk = 1 AND ck > 2900 LIMIT 1"), row(deletedRows, map(1, 1), null, 1));
        }
    }

    /// The deleted elements of a large collection are not next to its live ones.
    @Test
    public void testDeletedElementsOfLargeCollectionsAreNotInTheLiveTrie() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<int, text>) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();
        int elements = 5000;
        int live = 10;
        Map<Integer, String> written = new TreeMap<>();
        Set<Integer> deleted = new TreeSet<>();
        for (int i = 0; i < elements; i++)
        {
            written.put(i, "value " + i);
            if (i >= live)
                deleted.add(i);
        }
        execute("UPDATE %s USING TIMESTAMP 1000 SET m = ? WHERE pk = 1", written);
        execute("UPDATE %s USING TIMESTAMP 1000 SET m = {1: 'a', 2: 'b'} WHERE pk = 2");
        flush();
        execute("UPDATE %s USING TIMESTAMP 2000 SET m = m - ? WHERE pk = 1", deleted);
        execute("DELETE m[2] FROM %s USING TIMESTAMP 2000 WHERE pk = 2");
        flush();
        List<String> rows = rowsWithDeletions(1);
        compact();
        checkDeletedElements(rows, live, elements - live);

        // older elements and one that is written again
        execute("UPDATE %s USING TIMESTAMP 1500 SET m = m + ? WHERE pk = 1", written);
        flush();
        execute("UPDATE %s USING TIMESTAMP 3000 SET m = m + {4000: 'again'} WHERE pk = 1");
        flush();
        rows = rowsWithDeletions(1);
        compact();
        checkDeletedElements(rows, live + 1, elements - live - 1);
        compact();
        checkDeletedElements(rows, live + 1, elements - live - 1);
        assertRows(execute("SELECT m[4000], m[4001], m[1] FROM %s WHERE pk = 1"), row("again", null, "value 1"));
    }

    /// The null and the empty component of a tuple are read as the same, but are different elements in a trie.
    @Test
    public void testElementsWithNullAndEmptyComponents() throws Throwable
    {
        for (int others : new int[]{ 0, 3000 })
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<frozen<tuple<int, int>>, text>) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
            disableCompaction();
            for (int i = 0; i < others; i++)
                execute("UPDATE %s USING TIMESTAMP 1000 SET m[(2, ?)] = 'other' WHERE pk = 1", i);
            execute("UPDATE %s USING TIMESTAMP 1000 SET m[(1, null)] = 'null', m[(1, blobAsInt(0x))] = 'empty' WHERE pk = 1");
            flush();
            assertEquals(others + 2, countInLiveTries(content -> content instanceof CellData));

            // of one of the two, whose older versions are in another sstable
            execute("UPDATE %s USING TIMESTAMP 2000 SET m[(1, null)] = 'new', m[(3, null)] = 'new' WHERE pk = 1");
            flush();
            execute("DELETE m[(1, blobAsInt(0x))] FROM %s USING TIMESTAMP 2000 WHERE pk = 1");
            flush();
            for (int compaction = 0; compaction < 2; compaction++)
            {
                compact();
                assertEquals(others + 2, countInLiveTries(content -> content instanceof CellData));
                assertEquals(2, countInLiveTries(content -> content instanceof CellData && ((CellData<?, ?>) content).timestamp() == 2000));
                assertEquals(1, countInDeletionBranches(marker -> marker.pointDeletion() != null));
            }
        }
    }

    private void checkDeletedElements(List<String> rows, int live, int deleted) throws Throwable
    {
        assertEquals(rows, rowsWithDeletions(1));
        assertEquals(live, countInLiveTries(content -> content instanceof CellData));
        assertEquals(deleted, countInDeletionBranches(marker -> marker.pointDeletion() != null));
        assertEquals(live, execute("SELECT m FROM %s WHERE pk = 1").one().getMap("m", Int32Type.instance, UTF8Type.instance).size());
        // a small collection has them in its payload
        assertEquals(1, countInLiveTries(content -> content instanceof PackedCells && ((PackedCells) content).count() == 2));
    }

    private int countInLiveTries(Predicate<Object> predicate)
    {
        AtomicInteger count = new AtomicInteger();
        forEachPartition(trie -> trie.contentOnlyTrie().forEachValue(content -> {
            if (predicate.test(content))
                count.incrementAndGet();
        }));
        return count.get();
    }

    private int countInDeletionBranches(Predicate<TrieTombstoneMarker> predicate)
    {
        AtomicInteger count = new AtomicInteger();
        forEachPartition(trie -> {
            if (!trie.hasDeletionBranchAtRoot())
                return;
            trie.deletionBranchAtRoot().forEachValue(marker -> {
                if (predicate.test(marker))
                    count.incrementAndGet();
            });
        });
        return count.get();
    }

    private void forEachPartition(Consumer<DeletionAwareTrie<Object, TrieTombstoneMarker>> consumer)
    {
        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            while (partitions.advance())
                consumer.accept(partitions.trie());
        }
    }

    private List<String> rowsWithDeletions(int pk)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<String> rows = new ArrayList<>();
        try (UnfilteredRowIterator partition = Util.getOnlyPartitionUnfiltered(Util.cmd(cfs, pk).build()).unfilteredIterator())
        {
            while (partition.hasNext())
                rows.add(partition.next().toString(cfs.metadata(), true));
        }
        return rows;
    }

    private void checkDeletionBranches()
    {
        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            while (partitions.advance())
            {
                int pk = Int32Type.instance.compose(partitions.key().getKey());
                assertTrue(partitions.partitionData().hasColumnDeletions());
                assertEquals(pk == 2, partitions.partitionData().hasDeletionBranch());
                assertEquals(pk == 2, partitions.trie().hasDeletionBranchAtRoot());
            }
        }
    }

    /// Rows that are written at different times are longer than rows written at the same time by at most `bytesPerRow`.
    private void checkCellsTakeTheTimesOfTheirRow(String write, int ttl, int bytesPerRow) throws Throwable
    {
        int rows = 100;
        long[] lengths = new long[2];
        for (int differ = 0; differ < 2; differ++)
        {
            createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, d int, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compression = {'enabled': false}");
            disableCompaction();
            for (int ck = 0; ck < rows; ck++)
            {
                long timestamp = 1000 + (long) differ * ck * 1000000;
                int rowTTL = ttl == 0 ? 0 : ttl + differ * ck * 1000;
                if (write.startsWith("INSERT"))
                    execute(write, ck, timestamp, rowTTL);
                else
                    execute(write, timestamp, rowTTL, ck);
            }
            flush();
            lengths[differ] = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()).uncompressedLength();
            // Compaction moves cell tombstones to the deletions of the partition.
            if (write.contains("null"))
                continue;
            compact();
            assertEquals(write, lengths[differ], Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()).uncompressedLength());
        }
        assertTrue(write + ": " + lengths[1] + " and " + lengths[0], lengths[1] - lengths[0] <= rows * bytesPerRow + 50);
    }

    @Test
    public void testCompactionCopiesPartitionsToOtherCompression() throws Throwable
    {
        String[] compressions = { "{'enabled': false}", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}" };
        for (int from = 0; from < 2; from++)
        {
            createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compression = " + compressions[from]);
            disableCompaction();
            insertPartitions(0);
            insertPartitions(1);
            flush();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader flushed = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
            long flushedLength = flushed.uncompressedLength();
            List<String> flushedContents = contents(flushed);
            Object[][] rows = getRows(execute("SELECT * FROM %s"));

            alterTable("ALTER TABLE %s WITH compression = " + compressions[1 - from]);
            compact();
            TrieTableReader compacted = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
            assertEquals(from == 0, compacted.compression);
            assertEquals(flushedLength, compacted.uncompressedLength());
            assertEquals(flushedContents, contents(compacted));
            assertRows(execute("SELECT * FROM %s"), rows);
            try (IVerifier verifier = compacted.getVerifier(cfs, new OutputHandler.LogOutput(), true, IVerifier.options().extendedVerification(true).build()))
            {
                verifier.verify();
            }
        }
    }

    @Test
    public void testCopyOfLivePartitionIsSameForCompressedData() throws Throwable
    {
        List<List<ByteBuffer>> copies = new ArrayList<>();
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compression = " + compression);
            disableCompaction();
            insertPartitions(0);
            insertPartitions(1);
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (100, ?, ?) USING TIMESTAMP 1", ck, "v".repeat(300) + ck);
            flush();
            TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
            List<ByteBuffer> copied = new ArrayList<>();
            for (int pk : new int[]{ 0, 7, 39, 100 })
            {
                DecoratedKey key = reader.decorateKey(Int32Type.instance.decompose(pk));
                reader.copyLivePartition(reader.normalizedPartitionTrie(key, reader.metadata()), null, copy -> {
                    try (DataOutputBuffer out = new DataOutputBuffer())
                    {
                        copy.writeTo(out);
                        assertEquals(copy.length(), out.getLength());
                        copied.add(out.asNewBuffer());
                    }
                });
            }
            copies.add(copied);
        }
        assertEquals(copies.get(0), copies.get(1));
    }

    @Test
    public void testCompactionCopiesPartitionsOfSeveralSstables() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int half = 0; half < 2; half++)
        {
            insertPartitions(half);
            flush();
        }
        Object[][] rows = getRows(execute("SELECT * FROM %s"));
        compact();
        TrieTableReader compacted = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertRows(execute("SELECT * FROM %s"), rows);
        try (IVerifier verifier = compacted.getVerifier(cfs, new OutputHandler.LogOutput(), true, IVerifier.options().extendedVerification(true).build()))
        {
            verifier.verify();
        }
        StatsMetadata compactedStats = compacted.getSSTableMetadata();
        List<String> compactedContents = contents(compacted);
        long compactedLength = compacted.uncompressedLength();

        cfs.truncateBlocking();
        insertPartitions(0);
        insertPartitions(1);
        flush();
        TrieTableReader flushedTogether = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertEquals(contents(flushedTogether), compactedContents);
        assertSameStats(flushedTogether.getSSTableMetadata(), compactedStats);
        assertEquals(flushedTogether.uncompressedLength(), compactedLength);
    }

    @Test
    public void testCompactionCopiesExpiringPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND default_time_to_live = 100000 AND compression = {'enabled': false}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int half = 0; half < 2; half++)
        {
            for (int pk = half; pk < 20; pk += 2)
                for (int ck = 0; ck < 3; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TTL ?", pk, ck, "v" + pk + ck, 100000 + pk);
            flush();
        }
        long flushedLength = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
            flushedLength += sstable.uncompressedLength();
        Object[][] rows = getRows(execute("SELECT pk, ck, v, writetime(v) FROM %s"));
        compact();
        SSTableReader compacted = Iterables.getOnlyElement(cfs.getLiveSSTables());
        // Only the roots differ, whose stats are encoded against those of the sstable.
        assertEquals(flushedLength, compacted.uncompressedLength(), 20 * 2 * Long.BYTES);
        assertRows(execute("SELECT pk, ck, v, writetime(v) FROM %s"), rows);
        assertEquals(100000, compacted.getSSTableMetadata().minTTL);
        assertEquals(100019, compacted.getSSTableMetadata().maxTTL);
    }

    /// The statistics of a copied partition have the times of the elements of its collections.
    @Test
    public void testCompactionCopiesPartitionsWithExpiringCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int pk = 0; pk < 20; pk++)
        {
            execute("UPDATE %s USING TIMESTAMP ? AND TTL ? SET m = m + {1: 1, 2: 2} WHERE pk = ? AND ck = 0", 1000L + pk, 100000 + pk, pk);
            if (pk % 10 == 9)
                flush();
        }
        compact();
        StatsMetadata stats = Iterables.getOnlyElement(cfs.getLiveSSTables()).getSSTableMetadata();
        assertEquals(1000, stats.minTimestamp);
        assertEquals(1019, stats.maxTimestamp);
        assertEquals(100000, stats.minTTL);
        assertEquals(100019, stats.maxTTL);
        assertEquals(20, stats.estimatedCellPerPartitionCount.count());
        assertEquals(20, stats.totalColumnsSet);
    }

    private void insertPartitions(int half) throws Throwable
    {
        for (int pk = half; pk < 40; pk += 2)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP ?", pk, "s" + pk, 1000L * pk);
            for (int ck = 0; ck <= pk % 5; ck++)
            {
                // Without the deletion that setting all of a map has.
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, ck - pk, "v" + pk + ck, 1000L * pk + 10 + ck);
                execute("UPDATE %s USING TIMESTAMP ? SET m = m + {'a': 1, 'b': 2} WHERE pk = ? AND ck = ?", 1000L * pk + 20 + ck, pk, ck - pk);
            }
        }
    }

    @Test
    public void testWidePartitionWithDeletionsThroughAppendAndCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        String large = "x".repeat(200);
        for (int ck = 0; ck < 5000; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?) USING TIMESTAMP 10", ck, large + ck);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck >= 100 AND ck < 200");
        for (int ck = 1000; ck < 1100; ck++)
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = ?", ck);
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 150, 'new') USING TIMESTAMP 30");
        flush();

        compact();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        TrieTableReader compacted = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        assertEquals(1, compacted.estimatedKeys());
        assertEquals(4801L, execute("SELECT count(*) FROM %s WHERE pk = 0").one().getLong("count"));
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 0 AND ck >= 99 AND ck <= 150 AND ck != 99 ALLOW FILTERING"),
                   row(150, "new"));

        // Rewrite the compacted partition through append, as scrub and the iterator compaction do.
        File dir = new File(Files.createTempDirectory("trietable-wide-"));
        try
        {
            TrieTableReader appended;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                try (var scanner = compacted.getScanner())
                {
                    while (scanner.hasNext())
                    {
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            writer.append(partition);
                        }
                    }
                }
                appended = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }
            try
            {
                assertEquals(contents(compacted), contents(appended));
            }
            finally
            {
                appended.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    private static List<String> contents(SSTableReader reader)
    {
        List<String> contents = new ArrayList<>();
        try (var scanner = reader.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    contents.add(partition.partitionKey() + " " + partition.partitionLevelDeletion() + " " + partition.staticRow().toString(reader.metadata(), true));
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        contents.add(unfiltered.toString(reader.metadata(), true));
                    }
                }
            }
        }
        return contents;
    }

    @Test
    public void testNoPaddingBetweenPartitions() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}",
                                                "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}",
                                                "{'class': 'ZstdCompressor', 'chunk_length_in_kb': 64}" })
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH memtable = 'trie' AND compression = " + compression);
            disableCompaction();
            // Rows of large values, each a partition of its own.
            int partitions = 200;
            int valueSize = 6000;
            for (int pk = 0; pk < partitions; pk++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, ByteBuffer.allocate(valueSize));
            flush();

            TrieTableReader reader = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            long dataLength = reader.uncompressedLength();
            assertTrue(compression + ": Data.db of " + dataLength + " bytes for " + partitions * valueSize + " bytes of values",
                       dataLength < partitions * (valueSize + 100L));
            StatsMetadata stats = reader.getSSTableMetadata();
            assertEquals(partitions, stats.estimatedPartitionSize.count());
            // The histogram buckets are about 20% apart; a frame padded to a page boundary would land two buckets up.
            assertTrue(compression + ": " + stats.estimatedPartitionSize.max(), stats.estimatedPartitionSize.max() < valueSize + valueSize / 4);

            // The frames are contiguous.
            try (IVerifier verifier = reader.getVerifier(getCurrentColumnFamilyStore(), new OutputHandler.LogOutput(), true,
                                                         IVerifier.options().extendedVerification(true).build()))
            {
                verifier.verify();
            }
        }
    }

    @Test
    public void testPositions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie'");
        disableCompaction();
        int partitions = 2000;
        for (int pk = 0; pk < partitions; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

        // The keys in order with the positions of their frames, which grow with the keys.
        List<DecoratedKey> keys = new ArrayList<>();
        List<Long> positions = new ArrayList<>();
        try (KeyReader keyReader = reader.keyReader())
        {
            while (!keyReader.isExhausted())
            {
                keys.add(cfs.decorateKey(keyReader.key()));
                long position = keyReader.dataPosition();
                if (!positions.isEmpty())
                    assertTrue(position > positions.get(positions.size() - 1));
                positions.add(position);
                keyReader.advance();
            }
        }
        assertEquals(partitions, keys.size());
        assertEquals(0L, (long) positions.get(0));

        for (int i : new int[]{ 0, 1, 17, 500, 1000, 1500, 1999 })
        {
            DecoratedKey key = keys.get(i);
            assertEquals((long) positions.get(i), reader.getPosition(key, SSTableReader.Operator.EQ));
        }

        for (int[] bounds : new int[][]{ { 10, 990 }, { 0, 1999 }, { 1500, 1520 }, { 700, 701 } })
        {
            Token left = keys.get(bounds[0]).getToken();
            Token right = keys.get(bounds[1]).getToken();
            Range<Token> range = new Range<>(left, right);
            int expected = bounds[1] - bounds[0];
            long estimated = reader.estimatedKeysForRanges(Collections.singleton(range));
            assertTrue("estimated " + estimated + " for " + expected, Math.abs(estimated - expected) <= 16);

            // Exact positions: from the frame of the first key after `left` to the frame of the first key after `right`.
            List<SSTableReader.PartitionPositionBounds> exact = reader.getPositionsForRanges(Collections.singleton(range));
            assertEquals(1, exact.size());
            assertEquals((long) positions.get(bounds[0] + 1), exact.get(0).lowerPosition);
            long expectedUpper = bounds[1] + 1 < partitions ? positions.get(bounds[1] + 1) : reader.uncompressedLength();
            assertEquals(expectedUpper, exact.get(0).upperPosition);

            // Approximate positions cover the exact ones.
            SSTableReader.PartitionPositionBounds approximate = reader.getApproximatePositionsForBounds(Range.makeRowRange(range));
            assertTrue(approximate.lowerPosition <= exact.get(0).lowerPosition);
            assertTrue(approximate.upperPosition >= exact.get(0).upperPosition);
        }
    }

    @Test
    public void testFilterRebuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader reader = cfs.getLiveSSTables().iterator().next();
        Descriptor desc = reader.descriptor;
        cfs.clearUnsafe();
        assertTrue(desc.fileFor(TrieTableFormat.Components.FILTER).tryDelete());

        Set<Component> components = desc.discoverComponents();
        SSTableReader reopened = SSTableReader.open(cfs, desc, components, cfs.metadata);
        try
        {
            assertTrue(desc.fileFor(TrieTableFormat.Components.FILTER).exists());
            for (int pk = 0; pk < 100; pk++)
                assertTrue(reopened.mayContainAssumingKeyIsInRange(cfs.decorateKey(Int32Type.instance.decompose(pk))));
        }
        finally
        {
            reopened.selfRef().release();
        }
    }

    @Test
    public void testVerifierDetectsCorruptFrame() throws Throwable
    {
        testVerifierDetectsCorruptFrame("compression = {'enabled': false} AND crc_check_chance = 0", "CorruptBlockException");
        testVerifierDetectsCorruptFrame("compression = {'class': 'NoopCompressor'} AND crc_check_chance = 0", "CorruptBlockException");
    }

    private void testVerifierDetectsCorruptFrame(String options, String expected) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND " + options);
        disableCompaction();
        for (int pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "value-" + pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        // A byte of a value in the middle of the first frame.
        DecoratedKey first;
        try (KeyReader keyReader = reader.keyReader())
        {
            first = cfs.decorateKey(keyReader.key());
        }
        long firstRoot = OnDiskDeletionAwareTrie.rootOfTail(reader.normalizedPartitionTrie(first, reader.metadata()));
        assertEquals(0L, reader.verifyFrame(firstRoot));
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);
        try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
        {
            long position = firstRoot / 2;
            file.seek(position);
            int b = file.read();
            file.seek(position);
            file.write(b ^ 0x40);
        }
        assertThrows(CorruptSSTableException.class, () -> reader.verifyFrame(firstRoot));
        cfs.clearUnsafe();
        // Without the digest of the whole file, the verifier checks the frames.
        for (Component component : reader.descriptor.discoverComponents())
        {
            if (component.type == SSTableFormat.Components.Types.DIGEST || component.type == SSTableFormat.Components.Types.DIGEST_CRC32C
                || component.type == SSTableFormat.Components.Types.DIGEST_CRC64NVME)
                assertTrue(reader.descriptor.fileFor(component).tryDelete());
        }
        // A memory-mapped index has no buffers that a cursor left open would hold.
        Config.DiskAccessMode indexAccessMode = DatabaseDescriptor.getIndexAccessMode();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
        SSTableReader reopened;
        try
        {
            reopened = SSTableReader.open(cfs, reader.descriptor, reader.descriptor.discoverComponents(), cfs.metadata);
        }
        finally
        {
            DatabaseDescriptor.setIndexAccessMode(indexAccessMode);
        }
        try (IVerifier verifier = reopened.getVerifier(cfs, new OutputHandler.LogOutput(), true,
                                                       IVerifier.options().extendedVerification(true).build()))
        {
            long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
            RuntimeException e = assertThrows(RuntimeException.class, verifier::verify);
            assertTrue(Throwables.getStackTraceAsString(e), Throwables.getStackTraceAsString(e).contains(expected));
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
        }
        finally
        {
            reopened.selfRef().release();
        }
    }

    @Test
    public void testOfflineVerifierWithoutTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "value-" + pk);
        flush();

        SSTableReader reader = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        try (IVerifier verifier = reader.getVerifier(null, new OutputHandler.LogOutput(), true,
                                                     IVerifier.options().extendedVerification(true).validateAllRows(true).build()))
        {
            verifier.verify();
            assertEquals(reader.metadata(), verifier.getVerifyInfo().getProgress().metadata());
        }
    }

    @Test
    public void testVerifierDetectsFilterOfOtherKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "value-" + pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader reader = cfs.getLiveSSTables().iterator().next();
        cfs.clearUnsafe();
        File filterFile = reader.descriptor.fileFor(TrieTableFormat.Components.FILTER);
        assertTrue(filterFile.tryDelete());
        try (IFilter filter = FilterFactory.getFilter(20, 0.0001))
        {
            for (int pk = 100; pk < 120; pk++)
                filter.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
            FilterComponent.save(filter, reader.descriptor, false);
        }
        SSTableReader reopened = SSTableReader.open(cfs, reader.descriptor, reader.descriptor.discoverComponents(), cfs.metadata);
        try (IVerifier verifier = reopened.getVerifier(cfs, new OutputHandler.LogOutput(), true,
                                                       IVerifier.options().extendedVerification(true).build()))
        {
            RuntimeException e = assertThrows(RuntimeException.class, verifier::verify);
            assertTrue(Throwables.getStackTraceAsString(e), Throwables.getStackTraceAsString(e).contains("is not in the Bloom filter"));
        }
        finally
        {
            reopened.selfRef().release();
        }
    }

    @Test
    public void testOpenEarly() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 200; pk++)
            keys.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(keys);

        File dir = new File(Files.createTempDirectory("trietable-early-"));
        try
        {
            AtomicReference<SSTableReader> early = new AtomicReference<>();
            SSTableReader finalReader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                for (int i = 0; i < keys.size(); i++)
                {
                    PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, keys.get(i)).timestamp(100);
                    for (int ck = 0; ck < 10; ck++)
                        builder.row(ck).add("v", ByteBuffer.allocate(1000));
                    writer.append(builder.build().unfilteredIterator());
                    if (i == 100)
                        writer.openEarly(early::set);
                }
                SSTableReader opened = early.get();
                assertNotNull("The early open should have completed once the data was flushed", opened);
                try
                {
                    assertEquals(SSTableReader.OpenReason.EARLY, opened.openReason);
                    assertEquals(keys.get(0), opened.getFirst());
                    assertEquals(keys.get(100), opened.getLast());
                    assertEquals(101, opened.estimatedKeys());
                    for (int i = 0; i <= 100; i++)
                    {
                        try (UnfilteredRowIterator it = opened.rowIterator(keys.get(i), Slices.ALL, ColumnFilter.all(metadata), false, SSTableReadsListener.NOOP_LISTENER))
                        {
                            int rows = 0;
                            while (it.hasNext())
                            {
                                it.next();
                                ++rows;
                            }
                            assertEquals(10, rows);
                        }
                    }
                    try (KeyReader keyReader = opened.keyReader())
                    {
                        int count = 0;
                        while (!keyReader.isExhausted())
                        {
                            assertEquals(keys.get(count++), cfs.decorateKey(keyReader.key()));
                            keyReader.advance();
                        }
                        assertEquals(101, count);
                    }
                }
                finally
                {
                    opened.selfRef().release();
                }
                finalReader = writer.finish(true, null);
                txn.finish();
            }
            try
            {
                assertEquals(keys.size(), finalReader.estimatedKeys());
                assertEquals(keys.get(keys.size() - 1), finalReader.getLast());
            }
            finally
            {
                finalReader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testFinalReaderAfterEarlyReaderReadsIncompressibleChunk() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) " +
                    "WITH compression = {'class': 'LZ4Compressor', 'min_compress_ratio': '1.1'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        List<DecoratedKey> keys = sortedKeys(cfs, 200);
        Random random = new Random(1);

        File dir = new File(Files.createTempDirectory("trietable-early-"));
        try
        {
            AtomicReference<SSTableReader> early = new AtomicReference<>();
            SSTableReader finalReader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                for (int i = 0; i < keys.size(); i++)
                {
                    writer.append(randomPartition(metadata, keys.get(i), 10, random));
                    if (i == 100)
                        writer.openEarly(early::set);
                }
                finalReader = writer.finish(true, null);
                txn.finish();
            }
            SSTableReader opened = early.get();
            assertNotNull(opened);
            try
            {
                // The early reader reads the chunk its last partition ends in once the final reader is open.
                assertEquals(10, rowCount(opened, opened.getLast()));
                for (DecoratedKey key : keys)
                    assertEquals(10, rowCount(finalReader, key));
            }
            finally
            {
                opened.selfRef().release();
                finalReader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testReadersAfterTruncationBelowFlushedData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH compression = {'enabled': false}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        List<DecoratedKey> keys = sortedKeys(cfs, 200);

        File dir = new File(Files.createTempDirectory("trietable-early-"));
        try
        {
            AtomicReference<SSTableReader> early = new AtomicReference<>();
            AtomicReference<SSTableReader> earlyAfterTruncation = new AtomicReference<>();
            SSTableReader finalReader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                for (int i = 0; i <= 100; i++)
                    writer.append(filledPartition(metadata, keys.get(i), 10, (byte) 1));
                writer.openEarly(early::set);
                writer.mark();
                // A partition larger than the write buffer, so that it is flushed before it is truncated.
                writer.append(filledPartition(metadata, keys.get(101), 100, (byte) 1));
                assertNotNull(early.get());
                try
                {
                    assertEquals(10, rowCount(early.get(), keys.get(100)));
                    writer.resetAndTruncate();
                    writer.append(filledPartition(metadata, keys.get(101), 10, (byte) 2));
                    // Opens once the partition written again is flushed.
                    writer.openEarly(earlyAfterTruncation::set);
                    for (int i = 102; i < keys.size() && earlyAfterTruncation.get() == null; i++)
                        writer.append(filledPartition(metadata, keys.get(i), 10, (byte) 1));
                    assertNotNull(earlyAfterTruncation.get());
                    try
                    {
                        assertRewrittenPartition(earlyAfterTruncation.get(), keys.get(101));
                    }
                    finally
                    {
                        earlyAfterTruncation.get().selfRef().release();
                    }
                    finalReader = writer.finish(true, null);
                    txn.finish();
                }
                finally
                {
                    early.get().selfRef().release();
                }
            }
            try
            {
                assertRewrittenPartition(finalReader, keys.get(101));
            }
            finally
            {
                finalReader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    @Test
    public void testCompressedEarlyOpenDeferredAcrossAbortedPartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) "
                    + "WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        List<DecoratedKey> keys = sortedKeys(cfs, 80);

        File dir = new File(Files.createTempDirectory("trietable-comp-early-"));
        try
        {
            AtomicReference<SSTableReader> early = new AtomicReference<>();
            SSTableReader finalReader;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                for (int i = 0; i < 10; i++)
                    writer.append(filledPartition(metadata, keys.get(i), 5, (byte) 1));
                writer.openEarly(early::set);

                // Start a compacted partition and flush multiple compressed chunks while activeKey != null.
                DecoratedKey abortedKey = keys.get(10);
                writer.startCompactedPartition(abortedKey);
                byte[] payload = filledValue((byte) 9);
                for (int r = 0; r < 60; r++)
                {
                    Clustering<?> c = Clustering.make(ByteBufferUtil.bytes(r));
                    byte[] cPath = ByteSourceInverse.readBytes(metadata.comparator.asByteComparable(c)
                                                                                   .asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
                    writer.startCompactedRow(cPath, cPath.length, LivenessInfo.create(1000L, 1000));
                    byte[] cellPath = Arrays.copyOf(cPath, cPath.length + 1);
                    cellPath[cPath.length] = 0;
                    writer.addCompactedCell(cellPath, cellPath.length,
                                            new BufferCellData(ByteBuffer.wrap(payload), 1000L, Cell.NO_DELETION_TIME, Cell.NO_TTL, false));
                }
                // Early open must stay deferred while the partition is in progress so abortCompactedPartition()
                // cannot truncate a compressed chunk already exposed to a live early reader.
                assertNull(early.get());

                writer.abortCompactedPartition();
                // Rewrite key 10 cleanly and continue so the deferred early open completes safely.
                writer.append(filledPartition(metadata, abortedKey, 10, (byte) 2));
                for (int i = 11; i < keys.size(); i++)
                    writer.append(filledPartition(metadata, keys.get(i), 5, (byte) 1));

                finalReader = writer.finish(true, null);
                txn.finish();
            }
            try
            {
                assertNotNull(early.get());
                for (int i = 0; i < 10; i++)
                    assertEquals(5, rowCount(early.get(), keys.get(i)));
                assertRewrittenPartition(finalReader, keys.get(10));
            }
            finally
            {
                if (early.get() != null)
                    early.get().selfRef().release();
                finalReader.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }
    }

    private static void assertRewrittenPartition(SSTableReader reader, DecoratedKey key)
    {
        TableMetadata metadata = reader.metadata();
        try (UnfilteredRowIterator it = reader.rowIterator(key, Slices.ALL, ColumnFilter.all(metadata), false, SSTableReadsListener.NOOP_LISTENER))
        {
            int rows = 0;
            while (it.hasNext())
            {
                Row row = (Row) it.next();
                assertEquals(ByteBuffer.wrap(filledValue((byte) 2)), row.getCell(metadata.getColumn(ByteBufferUtil.bytes("v"))).buffer());
                ++rows;
            }
            assertEquals(10, rows);
        }
    }

    private static List<DecoratedKey> sortedKeys(ColumnFamilyStore cfs, int count)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < count; pk++)
            keys.add(cfs.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(keys);
        return keys;
    }

    private static UnfilteredRowIterator randomPartition(TableMetadata metadata, DecoratedKey key, int rows, Random random)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key).timestamp(100);
        for (int ck = 0; ck < rows; ck++)
        {
            byte[] value = new byte[1000];
            random.nextBytes(value);
            builder.row(ck).add("v", ByteBuffer.wrap(value));
        }
        return builder.build().unfilteredIterator();
    }

    private static UnfilteredRowIterator filledPartition(TableMetadata metadata, DecoratedKey key, int rows, byte fill)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key).timestamp(100);
        for (int ck = 0; ck < rows; ck++)
            builder.row(ck).add("v", ByteBuffer.wrap(filledValue(fill)));
        return builder.build().unfilteredIterator();
    }

    private static byte[] filledValue(byte fill)
    {
        byte[] value = new byte[1000];
        Arrays.fill(value, fill);
        return value;
    }

    private static int rowCount(SSTableReader reader, DecoratedKey key)
    {
        try (UnfilteredRowIterator it = reader.rowIterator(key, Slices.ALL, ColumnFilter.all(reader.metadata()), false, SSTableReadsListener.NOOP_LISTENER))
        {
            int rows = 0;
            while (it.hasNext())
            {
                it.next();
                ++rows;
            }
            return rows;
        }
    }

    @Test
    public void testCompactionRefusesToCopyDamagedFrame() throws Throwable
    {
        // With 50 rows, a partition takes several chunks.
        for (int rows : new int[]{ 1, 50 })
        {
            testCompactionRefusesToCopyDamagedFrame("compression = {'enabled': false}", rows, "CorruptBlockException");
            testCompactionRefusesToCopyDamagedFrame("compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}", rows, "CorruptBlockException");
            testCompactionRefusesToCopyDamagedFrame("compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4} AND crc_check_chance = 0", rows, "CorruptBlockException");
        }
    }

    private void testCompactionRefusesToCopyDamagedFrame(String options, int rows, String expected) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND " + options);
        disableCompaction();
        for (int pk = 0; pk < 20; pk++)
        {
            for (int ck = 0; ck < rows; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 1000", pk, ck, "value-" + pk + '-' + ck + '-' + "x".repeat(200));
        }
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        damageValue(reader, "value-7-" + rows / 2 + "-xxxxxxxxxx");

        Throwable failure = assertThrows(Throwable.class, cfs::forceMajorCompaction);
        String trace = Throwables.getStackTraceAsString(failure);
        assertTrue(trace, Iterables.any(Throwables.getCausalChain(failure), t -> t instanceof CorruptSSTableException));
        assertTrue(trace, trace.contains(expected));
        assertTrue(reader.isMarkedSuspect());
        reader.unmarkSuspect();
        assertEquals(Collections.singleton(reader), cfs.getLiveSSTables());
    }

    @Test
    public void testInvalidCellHeader() throws Throwable
    {
        testInvalidCellHeader("{'enabled': false}", 0x10, "Invalid trie cell flags");
        // with its own times and those of its row
        testInvalidCellHeader("{'enabled': false}", 0x08, "Invalid combination of trie cell flags");
        testInvalidCellHeader("{'class': 'NoopCompressor'}", 0x10, "Invalid trie cell flags");
    }

    /// Without checksums, reads check the headers of cells.
    private void testInvalidCellHeader(String compression, int flag, String expected) throws Throwable
    {
        TrieTableReader reader = writeInvalidCellHeader(compression, flag);
        assertReadFails("CorruptBlockException");
        alterTable("ALTER TABLE %s WITH crc_check_chance = 0");
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(reader.descriptor.fileFor(TrieTableFormat.Components.DATA));
        assertReadFails(expected);
    }

    /// The TTL of a cell is stored as the difference to the first one of the partition.
    @Test
    public void testExpiringCellWithoutTTL() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND compression = {'enabled': false} AND crc_check_chance = 0");
        disableCompaction();
        execute("INSERT INTO %s (pk) VALUES (0) USING TTL 60");
        execute("UPDATE %s USING TTL 61 SET v = 'the value' WHERE pk = 0");
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        byte[] data = Files.readAllBytes(dataFile.toPath());
        int ttl = new String(data, StandardCharsets.ISO_8859_1).indexOf("the value") - 1;
        assertEquals(2 * 1, data[ttl]);
        data[ttl] = 2 * 60 - 1; // -60
        Files.write(dataFile.toPath(), data);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);
        assertReadFails("Invalid TTL: 0");
    }

    /// A partition that cannot be checked with checksums is read and not only copied.
    @Test
    public void testCompactionWithoutChecksums() throws Throwable
    {
        for (int flag : new int[]{ 0, 0x10 })
        {
            SSTableReader reader = writeWithoutChecksums(flag);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            if (flag == 0)
            {
                compact();
                assertRows(execute("SELECT v FROM %s"), row("the value"));
                continue;
            }
            Throwable failure = assertThrows(Throwable.class, cfs::forceMajorCompaction);
            assertTrue(Throwables.getStackTraceAsString(failure), Throwables.getStackTraceAsString(failure).contains("Invalid trie cell flags"));
            assertTrue(reader.isMarkedSuspect());
        }
    }

    /// As above, for streams of a part of the sstable.
    @Test
    public void testStreamWithoutChecksums() throws Throwable
    {
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(false);
        try
        {
            for (int flag : new int[]{ 0, 0x10 })
            {
                SSTableReader reader = writeWithoutChecksums(flag);
                ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
                if (flag == 0)
                {
                    Ref<SSTableReader> ref = reader.ref();
                    try
                    {
                        cfs.getTracker().unloadSSTables();
                        DseStreamTestUtil.streamToThisNode(cfs, reader, false);
                    }
                    finally
                    {
                        ref.release();
                    }
                    assertRows(execute("SELECT v FROM %s"), row("the value"));
                    continue;
                }
                Throwable failure = assertThrows(Throwable.class, () -> DseStreamTestUtil.streamToThisNode(cfs, reader, false));
                assertTrue(Throwables.getStackTraceAsString(failure), Throwables.getStackTraceAsString(failure).contains("Invalid trie cell flags"));
            }
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }

    /// As [#writeInvalidCellHeader], of an sstable without `CRC.db`.
    private SSTableReader writeWithoutChecksums(int flag) throws Throwable
    {
        TrieTableReader written = writeInvalidCellHeader("{'enabled': false}", flag);
        assertTrue(written.descriptor.fileFor(TrieTableFormat.Components.CRC).tryDelete());
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.getTracker().unloadSSTables();
        SSTableReader reader = SSTableReader.open(cfs, written.descriptor, written.descriptor.discoverComponents(), cfs.metadata);
        cfs.getTracker().addInitialSSTables(Collections.singleton(reader));
        return reader;
    }

    private void assertReadFails(String expected)
    {
        Throwable failure = assertThrows(Throwable.class, () -> execute("SELECT v FROM %s WHERE pk = 0"));
        String trace = Throwables.getStackTraceAsString(failure);
        assertTrue(trace, Iterables.any(Throwables.getCausalChain(failure), t -> t instanceof CorruptSSTableException));
        assertTrue(trace, trace.contains(expected));
    }

    /// A wrong root position from the index, which has no checksums, can be the end of a cell in data whose checksum is right.
    @Test
    public void testCellInsteadOfPartitionRoot() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        execute("INSERT INTO %s (pk, v) VALUES (0, 'the value')");
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        String data = new String(Files.readAllBytes(reader.descriptor.fileFor(TrieTableFormat.Components.DATA).toPath()), StandardCharsets.ISO_8859_1);
        // after the value, its length, the index of the column and the code of the node
        int root = data.indexOf("the value") + "the value".length() + 3;
        UncheckedIOException e = assertThrows(UncheckedIOException.class,
                                              () -> TrieTableReader.openPartitionTrie(reader.dataFileHandle().rebuffererFactory(), root, reader.header, reader.metadata(), reader.descriptor)
                                                                   .get(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, new byte[]{ 0 })));
        assertTrue(e.toString(), e.getMessage().contains("in a row without any"));
    }

    /// The numbers of columns from 128 on take two bytes, so that adding a column changes the length of the paths of some.
    @Test
    public void testRenumberedColumnsOfTwoBytes() throws Throwable
    {
        int columns = 140;
        StringBuilder definitions = new StringBuilder();
        for (int i = 0; i < columns; i++)
            definitions.append(String.format("c%03d int, ", i));
        createTable("CREATE TABLE %s (pk int, ck int, " + definitions + "m map<int, int>, s int static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        for (int ck = 0; ck < 20; ck++)
        {
            for (int c : new int[]{ 0, 50, 126, 127, 128, 139 })
                execute(String.format("INSERT INTO %%s (pk, ck, c%03d) VALUES (0, ?, ?) USING TIMESTAMP 100", c), ck, 1000 * ck + c);
            // Only has the column that is dropped.
            execute("UPDATE %s USING TIMESTAMP 100 SET c126 = 1 WHERE pk = 0 AND ck = ?", 100 + ck);
            execute("UPDATE %s USING TIMESTAMP 100 SET m = {1: 2, 3: 4} WHERE pk = 0 AND ck = ?", ck);
        }
        execute("INSERT INTO %s (pk, s) VALUES (0, 5) USING TIMESTAMP 100");
        execute("DELETE c128 FROM %s USING TIMESTAMP 101 WHERE pk = 0 AND ck = 3");
        execute("DELETE FROM %s USING TIMESTAMP 101 WHERE pk = 0 AND ck > 5 AND ck < 8");
        flush();
        execute("ALTER TABLE %s ADD a int");
        execute("ALTER TABLE %s ADD b int");
        execute("ALTER TABLE %s DROP c126");

        for (int round = 0; round < 2; round++)
        {
            List<Object[]> expected = new ArrayList<>();
            for (int ck = 0; ck < 20; ck++)
            {
                if (ck <= 5 || ck >= 8)
                    expected.add(row(ck, 5, null, 1000 * ck, 1000 * ck + 127, ck == 3 ? null : 1000 * ck + 128, 1000 * ck + 139, map(1, 2, 3, 4)));
            }
            String select = "SELECT ck, s, a, c000, c127, c128, c139, m FROM %s WHERE pk = 0";
            assertRows(execute(select), expected.toArray(new Object[0][]));
            assertRows(execute(select + " AND ck = 3"), expected.get(3));
            assertRows(execute(select + " AND ck >= 4 AND ck < 9"), expected.get(4), expected.get(5), expected.get(6));
            Collections.reverse(expected);
            assertRows(execute(select + " ORDER BY ck DESC"), expected.toArray(new Object[0][]));
            compact();
        }
    }

    /// The times of the first content of a partition are what the rest is encoded against, whether it is older or newer.
    @Test
    public void testContentBeforeAndAfterTimesOfFirstRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, l list<int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        long time = 1_700_000_000_000_000L;
        long[] offsets = { 0, -1, 1, -5_000_000_000L, 5_000_000_000L, 1 - time, -2 * time, Long.MAX_VALUE - time };
        int[] ttls = { 100_000, 0, 50_000, 200_000, 0, 100_000, 1_000_000, 90_000 };
        for (int ck = 0; ck < offsets.length; ck++)
        {
            String times = " USING TIMESTAMP " + (time + offsets[ck]) + (ttls[ck] > 0 ? " AND TTL " + ttls[ck] : "");
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)" + times, ck, ck);
            execute("UPDATE %s" + times + " SET l = [1, 2] WHERE pk = 1 AND ck = ?", ck);
        }
        String[] queries = { "SELECT pk, ck, v, writetime(v) FROM %s", "SELECT ck, l FROM %s WHERE pk = 1" };
        List<Object[][]> expected = new ArrayList<>();
        for (String query : queries)
            expected.add(getRows(execute(query)));
        flush();
        for (int i = 0; i < queries.length; i++)
            assertRows(execute(queries[i]), expected.get(i));

        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        try (IVerifier verifier = reader.getVerifier(getCurrentColumnFamilyStore(), new OutputHandler.LogOutput(), true,
                                                     IVerifier.options().extendedVerification(true).validateAllRows(true).build()))
        {
            verifier.verify();
        }
        compact();
        for (int i = 0; i < queries.length; i++)
            assertRows(execute(queries[i]), expected.get(i));
    }

    /// A column whose index takes more bytes than that of the complex column before it is not in that.
    @Test
    public void testSummaryOfSimpleColumnAfterElements()
    {
        LiveSummary.Collector collector = new LiveSummary.Collector();
        CellData<?, ?> cell = new BufferCellData(ByteBufferUtil.bytes("value"), 1000, Cell.NO_DELETION_TIME, Cell.NO_TTL, false);
        byte[] simple = { 1, (byte) 0x80, (byte) 0x85 };
        LiveSummary[] summaries = new LiveSummary[2];
        for (int i = 0; i < 2; i++)
        {
            collector.start();
            collector.addWritten(new byte[]{ 1 }, 1, LivenessInfo.create(1000, 1000));
            collector.addWritten(new byte[]{ 1, 5 }, 2, TrieBackedRow.COMPLEX_COLUMN_MARKER);
            collector.addWritten(new byte[]{ 1, 5, 7, 8 }, 4, cell);
            if (i == 0)
                collector.addWritten(simple, 3, cell);
            else
                collector.addWritten(new byte[]{ 1, 6 }, 2, cell);
            summaries[i] = collector.finish();
        }
        assertEquals(2, summaries[0].columnCount);
        assertEquals(summaries[1], summaries[0]);
    }

    /// max_value_size can be lowered after values were written, so checksums do not make up for the check of the size.
    @Test
    public void testValuesAboveMaxValueSizeInCheckedChunks() throws Throwable
    {
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, m map<int, text>) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        String value = "x".repeat((2 << 20) + 1);
        execute("INSERT INTO %s (pk, v) VALUES (0, ?)", value);
        execute("INSERT INTO %s (pk, m) VALUES (1, ?)", map(1, "a", 2, value));
        try (WithProperties packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 4 << 20))
        {
            flush();
            DatabaseDescriptor.setMaxValueSize(2 << 20);
            for (int pk = 0; pk < 2; pk++)
            {
                int key = pk;
                Throwable failure = assertThrows(Throwable.class, () -> execute("SELECT v, m FROM %s WHERE pk = ?", key));
                String trace = Throwables.getStackTraceAsString(failure);
                assertTrue(trace, trace.contains("exceeds max_value_size"));
            }
            DatabaseDescriptor.setMaxValueSize(3 << 20);
            assertRows(execute("SELECT v, m FROM %s WHERE pk = 0"), row(value, null));
            assertRows(execute("SELECT v, m FROM %s WHERE pk = 1"), row(null, map(1, "a", 2, value)));
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(maxValueSize);
        }
    }

    /// Sets a flag in the header of the only cell of a partition, which has another timestamp than its row.
    private TrieTableReader writeInvalidCellHeader(String compression, int flag) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND compression = " + compression);
        disableCompaction();
        execute("INSERT INTO %s (pk) VALUES (0) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP 1010 SET v = 'the value' WHERE pk = 0");
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        byte[] data = Files.readAllBytes(dataFile.toPath());
        // the header, the timestamp and the value
        int header = new String(data, StandardCharsets.ISO_8859_1).indexOf("the value") - 2;
        assertEquals(TrieCellCodec.TYPE_CELL | 0x04, data[header]);
        data[header] |= flag;
        Files.write(dataFile.toPath(), data);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);
        return reader;
    }

    /// Changes a byte of the value that starts with `valueStart`, which reads correctly but fails a checksum.
    private static void damageValue(SSTableReader reader, String valueStart) throws Throwable
    {
        File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
        byte[] data = Files.readAllBytes(dataFile.toPath());
        byte[] value = valueStart.getBytes(StandardCharsets.UTF_8);
        int position = -1;
        for (int i = 0; i <= data.length - value.length && position < 0; i++)
        {
            if (Arrays.equals(data, i, i + value.length, value, 0, value.length))
                position = i + 10;
        }
        assertTrue(position > 0);
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(dataFile);
        try (RandomAccessFile file = new RandomAccessFile(dataFile.toJavaIOFile(), "rw"))
        {
            file.seek(position);
            file.write(data[position] ^ 0x01);
        }
    }

    @Test
    public void testCompactionMarksOnlyDamagedSourceOfPartition() throws Throwable
    {
        for (int damaged = 0; damaged < 2; damaged++)
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' " +
                        "AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4} AND crc_check_chance = 0");
            disableCompaction();
            List<SSTableReader> sstables = flushTwoSourcesOfPartition();
            damageValue(sstables.get(damaged), "value-" + (100 + damaged) + "-xxxxxxxxxx");
            assertCompactionMarksOnly(sstables, damaged, "CorruptBlockException");
        }
    }

    @Test
    public void testReadsAndIteratorCompactionMarkOnlyDamagedSSTable() throws Throwable
    {
        for (int damaged = 0; damaged < 2; damaged++)
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, i int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' " +
                        "AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}");
            // Tables with indexes are compacted by iterators.
            createIndex("CREATE INDEX ON %s (i) USING 'legacy_local_table'");
            disableCompaction();
            List<SSTableReader> sstables = flushTwoSourcesOfPartition();
            damageValue(sstables.get(damaged), "value-" + (100 + damaged) + "-xxxxxxxxxx");

            assertMarksOnly(() -> execute("SELECT * FROM %s WHERE pk = 1"), sstables, damaged, "CorruptBlockException");
            assertMarksOnly(() -> execute("SELECT * FROM %s"), sstables, damaged, "CorruptBlockException");
            assertCompactionMarksOnly(sstables, damaged, "CorruptBlockException");
        }
    }

    @Test
    public void testScansMarkSSTableWithDamagedFirstRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, i int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' " +
                    "AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}");
        createIndex("CREATE INDEX ON %s (i) USING 'legacy_local_table'");
        disableCompaction();
        // The value starts in another chunk than the root of the partition, which reads correctly.
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, ?)", "value-" + "x".repeat(10000));
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        damageValue(reader, "value-xxxxxxxxxx");

        List<SSTableReader> sstables = Collections.singletonList(reader);
        assertMarksOnly(() -> {
            try (ISSTableScanner scanner = reader.getScanner();
                 UnfilteredRowIterator partition = scanner.next())
            {
                partition.isEmpty();
            }
        }, sstables, 0, "CorruptBlockException");
        assertCompactionMarksOnly(sstables, 0, "CorruptBlockException");
    }

    @Test
    public void testSearchForKeyMarksSSTableWithDamagedRoot() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text) WITH memtable = 'trie' AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}");
        disableCompaction();
        execute("INSERT INTO %s (pk, v) VALUES (1, 'value-xxxxxxxxxx')");
        flush();
        TrieTableReader reader = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        PartitionPosition start = reader.getPartitioner().getMinimumToken().minKeyBound();
        assertEquals(reader.getFirst(), reader.firstKeyBeyond(start));

        damageValue(reader, "value-xxxxxxxxxx");
        assertMarksOnly(() -> reader.firstKeyBeyond(start), Collections.singletonList(reader), 0, "CorruptBlockException");
    }

    @Test
    public void testIndexBuildMarksOnlyItsDamagedSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' " +
                    "AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}");
        disableCompaction();
        TrieTableReader reader = (TrieTableReader) flushTwoSourcesOfPartition().get(0);

        CorruptSSTableException otherFile = new CorruptSSTableException(new IOException(), new File("other"));
        assertSame(otherFile, assertThrows(CorruptSSTableException.class, () -> readForIndexBuild(reader, row -> { throw otherFile; })));
        assertFalse(reader.isMarkedSuspect());

        damageValue(reader, "value-100-xxxxxxxxxx");
        assertMarksOnly(() -> readForIndexBuild(reader, row -> row.cells().forEach(Cell::buffer)), Collections.singletonList(reader), 0, "CorruptBlockException");
    }

    private static void readForIndexBuild(TrieTableReader reader, Consumer<Row> rows)
    {
        reader.scanRowsForIndexBuild(reader.metadata(), new TrieTableReader.IndexBuildConsumer()
        {
            @Override
            public void startPartition(DecoratedKey key, long position)
            {
            }

            @Override
            public void row(Row row)
            {
                rows.accept(row);
            }
        });
    }

    @Test
    public void testCompactionMarksOnlySourceWithInvalidExpirationTime() throws Throwable
    {
        Config.CorruptedTombstoneStrategy strategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        try
        {
            // The order in which compaction reads the sstables depends on their identifiers, which are random.
            for (int run = 0; run < 12; run++)
            {
                int invalid = run % 2;
                createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                disableCompaction();
                List<SSTableReader> sstables = flushTwoSourcesOfPartition(half -> {
                    if (half != invalid)
                        return;
                    TableMetadata metadata = currentTableMetadata();
                    Row.Builder row = BTreeRow.unsortedBuilder();
                    row.newRow(Clustering.make(Int32Type.instance.decompose(1000)));
                    // It cannot expire before its TTL.
                    row.addPrimaryKeyLivenessInfo(LivenessInfo.withExpirationTime(1000, 100, 50));
                    row.addCell(BufferCell.live(metadata.getColumn(UTF8Type.instance.decompose("v")), 1000, UTF8Type.instance.decompose("invalid")));
                    new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(1)), row.build())).apply();
                });
                assertCompactionMarksOnly(sstables, invalid, "MarshalException");
            }
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        }
    }

    @Test
    public void testCompactionMarksOnlyDamagedOverlappingSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' " +
                    "AND gc_grace_seconds = 0 AND compression = {'class': 'NoopCompressor', 'chunk_length_in_kb': 4}");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1000, 'overlapping-xxxxxxxxxx') USING TIMESTAMP 1000");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader overlapping;
        // Until its Bloom filter is loaded, the data of an overlapping sstable is read to find whether it has a partition.
        try (WithProperties properties = new WithProperties().set(BLOOM_FILTER_LAZY_LOADING, true)
                                                             .set(BLOOM_FILTER_LAZY_LOADING_WINDOW, 0)
                                                             .set(BLOOM_FILTER_LAZY_LOADING_THRESHOLD, 1000))
        {
            cfs.clearUnsafe();
            cfs.loadNewSSTables();
            overlapping = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
        }
        assertTrue(overlapping.isLazyBloomFilter());

        List<SSTableReader> sources = flushTwoSourcesOfPartition();
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 1 AND ck = 0");
        flush();
        List<SSTableReader> sstables = new ArrayList<>(Sets.difference(cfs.getLiveSSTables(), Collections.singleton(overlapping)));
        assertEquals(sources.size() + 1, sstables.size());
        damageValue(overlapping, "overlapping-xxxxxxxxxx");

        try (CompactionTasks tasks = cfs.getCompactionStrategy().getUserDefinedTasks(sstables, FBUtilities.nowInSeconds() + 1000))
        {
            AbstractCompactionTask task = Iterables.getOnlyElement(tasks);
            sstables.add(overlapping);
            assertMarksOnly(task::execute, sstables, sstables.size() - 1, "CorruptBlockException");
        }
    }

    private List<SSTableReader> flushTwoSourcesOfPartition() throws Throwable
    {
        return flushTwoSourcesOfPartition(half -> {});
    }

    /// Writes a partition of several chunks with the rows of each parity in an sstable of their own.
    private List<SSTableReader> flushTwoSourcesOfPartition(IntConsumer beforeFlush) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>();
        for (int half = 0; half < 2; half++)
        {
            for (int ck = half; ck < 200; ck += 2)
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?) USING TIMESTAMP 1000", ck, "value-" + ck + '-' + "x".repeat(200));
            beforeFlush.accept(half);
            Set<SSTableReader> before = cfs.getLiveSSTables();
            flush();
            sstables.add(Iterables.getOnlyElement(Sets.difference(cfs.getLiveSSTables(), before)));
        }
        return sstables;
    }

    private void assertCompactionMarksOnly(List<SSTableReader> sstables, int marked, String expected)
    {
        assertMarksOnly(getCurrentColumnFamilyStore()::forceMajorCompaction, sstables, marked, expected);
    }

    private static void assertMarksOnly(ThrowingRunnable operation, List<SSTableReader> sstables, int marked, String expected)
    {
        Throwable failure = assertThrows(Throwable.class, operation);
        String trace = Throwables.getStackTraceAsString(failure);
        assertTrue(trace, Iterables.any(Throwables.getCausalChain(failure), t -> t instanceof CorruptSSTableException));
        assertTrue(trace, trace.contains(expected));
        for (int i = 0; i < sstables.size(); i++)
            assertEquals(i == marked, sstables.get(i).isMarkedSuspect());
        sstables.get(marked).unmarkSuspect();
    }

    @Test
    public void testExtendedVerifyOfLongestPartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk blob PRIMARY KEY, v int) WITH memtable = 'trie'");
        disableCompaction();
        byte[] key = new byte[FBUtilities.MAX_UNSIGNED_SHORT];
        Arrays.fill(key, (byte) 'k');
        execute("INSERT INTO %s (pk, v) VALUES (?, 1)", ByteBuffer.wrap(key));
        execute("INSERT INTO %s (pk, v) VALUES (?, 2)", ByteBuffer.wrap(new byte[]{ 'a' }));
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader reader = cfs.getLiveSSTables().iterator().next();
        try (IVerifier verifier = reader.getVerifier(cfs, new OutputHandler.LogOutput(), false,
                                                     IVerifier.options().extendedVerification(true).build()))
        {
            verifier.verify();
        }
    }

    @Test
    public void testFlushAppendAndCompactionAgree() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, l list<int>, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP 10", pk, "s" + pk);
            for (int ck = 0; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, v, l, m) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP 10", pk, ck, ck, list(ck, ck + 1), map("k" + ck, ck));
            execute("UPDATE %s USING TTL 100000 AND TIMESTAMP 11 SET v = 7 WHERE pk = ? AND ck = 1", pk);
            execute("DELETE FROM %s USING TIMESTAMP 12 WHERE pk = ? AND ck = 2", pk);
            execute("DELETE m['k3'] FROM %s USING TIMESTAMP 12 WHERE pk = ? AND ck = 3", pk);
            execute("DELETE l FROM %s USING TIMESTAMP 12 WHERE pk = ? AND ck = 4", pk);
            execute("DELETE FROM %s USING TIMESTAMP 12 WHERE pk = ? AND ck > 10 AND ck < 20", pk);
        }
        execute("DELETE FROM %s USING TIMESTAMP 13 WHERE pk = 0");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader flushed = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        List<String> flushedContents = contents(flushed);
        List<String> flushedRows = indexedRows(flushed);

        File dir = new File(Files.createTempDirectory("trietable-parity-"));
        try
        {
            TrieTableReader appended;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                try (var scanner = flushed.getScanner())
                {
                    while (scanner.hasNext())
                    {
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            writer.append(partition);
                        }
                    }
                }
                appended = (TrieTableReader) writer.finish(true, null);
                txn.finish();
            }
            try
            {
                assertEquals(flushedContents, contents(appended));
                assertEquals(flushedRows, indexedRows(appended));
                assertSameStats(flushed, appended);
            }
            finally
            {
                appended.selfRef().release();
            }
        }
        finally
        {
            dir.deleteRecursive();
        }

        // The partitions have deletions, so the compaction does not copy them.
        execute("INSERT INTO %s (pk, ck, v) VALUES (100, 0, 0) USING TIMESTAMP 10");
        flush();
        compact();
        TrieTableReader compacted = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        String added = cfs.decorateKey(Int32Type.instance.decompose(100)).toString();
        assertEquals(flushedContents, withoutPartition(contents(compacted), added));
        assertEquals(flushedRows, withoutPartition(indexedRows(compacted), added));
    }

    /// The lines of `lines` other than the ones of the partition `key`, which start with the line of the key.
    private static List<String> withoutPartition(List<String> lines, String key)
    {
        List<String> result = new ArrayList<>();
        boolean skipping = false;
        for (String line : lines)
        {
            if (line.startsWith("DecoratedKey("))
                skipping = line.startsWith(key);
            if (!skipping)
                result.add(line);
        }
        return result;
    }

    /// The partitions and rows an index build is given, in order.
    private static List<String> indexedRows(TrieTableReader reader)
    {
        List<String> rows = new ArrayList<>();
        reader.scanRowsForIndexBuild(reader.metadata(), new TrieTableReader.IndexBuildConsumer()
        {
            @Override
            public void startPartition(DecoratedKey key, long position)
            {
                rows.add(key.toString());
            }

            @Override
            public void row(Row row)
            {
                rows.add(row.clustering().toString(reader.metadata()));
            }
        });
        return rows;
    }

    private static void assertSameStats(SSTableReader expected, SSTableReader actual)
    {
        assertSameStats(expected.getSSTableMetadata(), actual.getSSTableMetadata());
    }

    private static void assertSameStats(StatsMetadata e, StatsMetadata a)
    {
        assertEquals(e.minTimestamp, a.minTimestamp);
        assertEquals(e.maxTimestamp, a.maxTimestamp);
        assertEquals(e.minLocalDeletionTime, a.minLocalDeletionTime);
        assertEquals(e.maxLocalDeletionTime, a.maxLocalDeletionTime);
        assertEquals(e.minTTL, a.minTTL);
        assertEquals(e.maxTTL, a.maxTTL);
        assertEquals(e.totalRows, a.totalRows);
        assertEquals(e.totalColumnsSet, a.totalColumnsSet);
        assertEquals(e.estimatedCellPerPartitionCount, a.estimatedCellPerPartitionCount);
        assertEquals(e.coveredClustering, a.coveredClustering);
        assertEquals(e.hasPartitionLevelDeletions, a.hasPartitionLevelDeletions);
        assertEquals(e.estimatedPartitionSize.count(), a.estimatedPartitionSize.count());
    }

    @Test
    public void testReadAfterColumnsRenumberedAndDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, b int, c text, d int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        int rows = 3000;
        execute("UPDATE %s USING TIMESTAMP 100 SET s = 1 WHERE pk = 1");
        for (int ck = 0; ck < rows; ck++)
            execute("INSERT INTO %s (pk, ck, b, c, d, m) VALUES (1, ?, ?, ?, ?, ?) USING TIMESTAMP 100", ck, ck, "c" + ck, ck, map(ck, ck));
        // A row that only has a cell of the column dropped below.
        execute("UPDATE %s USING TIMESTAMP 100 SET c = 'only' WHERE pk = 1 AND ck = ?", rows);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

        // The added columns sort before the existing ones of their kind, and c is dropped and added again.
        execute("ALTER TABLE %s ADD a int");
        execute("ALTER TABLE %s ADD r int static");
        execute("ALTER TABLE %s DROP c");
        execute("ALTER TABLE %s ADD c text");
        execute("UPDATE %s SET c = 'new' WHERE pk = 1 AND ck = 7");

        TableMetadata metadata = cfs.metadata();
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(1));
        assertTrue(reader.needsSchemaNormalization(metadata));

        Object[][] expected = new Object[rows][];
        for (int ck = 0; ck < rows; ck++)
            expected[ck] = row(ck, null, 1, null, ck, ck == 7 ? "new" : null, ck, map(ck, ck));
        boolean trieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        try
        {
            for (boolean enabled : new boolean[]{ false, true })
            {
                DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                assertRows(execute("SELECT ck, r, s, a, b, c, d, m FROM %s WHERE pk = 1"), expected);
                assertRows(execute("SELECT ck, b, c, m FROM %s WHERE pk = 1 AND ck >= 5 AND ck < 9 ORDER BY ck DESC"),
                           row(8, 8, null, map(8, 8)),
                           row(7, 7, "new", map(7, 7)),
                           row(6, 6, null, map(6, 6)),
                           row(5, 5, null, map(5, 5)));
                assertEmpty(execute("SELECT ck, a, b, c, d FROM %s WHERE pk = 1 AND ck = ?", rows));
            }
        }
        finally
        {
            DatabaseDescriptor.setTrieReadPathEnabled(trieReadPath);
        }
    }

    @Test
    public void testRawReadRefusesPayloadLongerThanMaxValueSize() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, ?)", ByteBuffer.allocate(3 << 19));
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(1));
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        DatabaseDescriptor.setMaxValueSize(1 << 20);
        try (TrieTableReader.OpenedPartition partition = reader.openPartitionForRead(key, cfs.metadata(), true, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(partition);
            try (Cursor<ByteBuffer> cursor = partition.claimRawForwardCursor())
            {
                assertNotNull(cursor);
                assertThrows(UncheckedIOException.class, () -> {
                    while (cursor.advanceToContent(null) != null)
                    {
                        // read every payload
                    }
                });
            }
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(maxValueSize);
        }
    }

    @Test
    public void testKeyBoundsOfEmptyRange() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();
        TrieTableReader reader = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        PartitionPosition afterLast = reader.getLast().getToken().maxKeyBound();
        assertNull(reader.firstKeyBeyond(afterLast));
        assertEquals(reader.getFirst(), reader.firstKeyBeyond(reader.getPartitioner().getMinimumToken().minKeyBound()));
    }

    @Test
    public void testWideCompressedReadRetainsChunksAndReleasesAll() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) "
                    + "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String payload = "x".repeat(250);

        if (ChunkCache.instance != null)
        {
            boolean wasEnabled = ChunkCache.instance.isEnabled();
            try
            {
                ChunkCache.instance.enable(true);
                for (int ck = 0; ck < 200; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, payload + ck);
                flush();

                TrieTableReader cachedReader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
                // Span well over 4 chunks so MRU retention and chunk eviction are both exercised.
                assertTrue("Expected > 4 compressed chunks, got " + cachedReader.uncompressedLength(),
                           cachedReader.uncompressedLength() > 4 * 4096);
                DecoratedKey key1 = cfs.decorateKey(Int32Type.instance.decompose(1));
                File dataFile = cachedReader.descriptor.fileFor(TrieTableFormat.Components.DATA);

                // Warm once, then walk the entire partition with one cursor to verify parent/child chunks stay pinned.
                assertEquals(400, walkRawPartitionPayloads(cachedReader, key1, cfs.metadata()));
                long reqsBefore = ChunkCache.instance.metrics.snapshot().requestCount();
                assertEquals(400, walkRawPartitionPayloads(cachedReader, key1, cfs.metadata()));
                long reqsDelta = ChunkCache.instance.metrics.snapshot().requestCount() - reqsBefore;
                assertTrue("Expected retained chunks to avoid per-row ChunkCache lookups, saw " + reqsDelta, reqsDelta <= 30);
                assertEquals(0, ChunkCache.instance.chunksInUse(dataFile));
                assertEquals(200, rowCount(cachedReader, key1));

                ChunkCache.instance.enable(false);
                for (int ck = 0; ck < 200; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (2, ?, ?)", ck, payload + ck);
                flush();

                DecoratedKey key2 = cfs.decorateKey(Int32Type.instance.decompose(2));
                TrieTableReader uncachedReader = null;
                for (SSTableReader r : cfs.getLiveSSTables())
                {
                    if (!r.descriptor.equals(cachedReader.descriptor))
                        uncachedReader = (TrieTableReader) r;
                }
                assertNotNull(uncachedReader);
                assertTrue("Expected > 4 compressed chunks, got " + uncachedReader.uncompressedLength(),
                           uncachedReader.uncompressedLength() > 4 * 4096);
                long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
                assertEquals(400, walkRawPartitionPayloads(uncachedReader, key2, cfs.metadata()));
                assertEquals(200, rowCount(uncachedReader, key2));
                assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
            }
            finally
            {
                ChunkCache.instance.enable(wasEnabled);
            }
        }
        else
        {
            for (int ck = 0; ck < 200; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, payload + ck);
            flush();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
            assertTrue("Expected > 4 compressed chunks, got " + reader.uncompressedLength(),
                       reader.uncompressedLength() > 4 * 4096);
            DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(1));
            long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
            assertEquals(400, walkRawPartitionPayloads(reader, key, cfs.metadata()));
            assertEquals(200, rowCount(reader, key));
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
        }
    }

    /// Without the chunk cache, the cursors of a point read share the chunks they read.
    @Test
    public void testUncachedPointReadReadsChunkOnce() throws Throwable
    {
        boolean wasEnabled = ChunkCache.instance != null && ChunkCache.instance.isEnabled();
        if (ChunkCache.instance != null)
            ChunkCache.instance.enable(false);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, s int static, v text, m map<int, int>, PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
            disableCompaction();
            for (int pk = 0; pk < 3; pk++)
            {
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
                for (int ck = 0; ck < 10; ck++)
                    execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)", pk, ck, "v" + ck, map(1, ck, 2, ck));
                execute("DELETE FROM %s WHERE pk = ? AND ck = 20", pk);
                execute("DELETE m[3] FROM %s WHERE pk = ? AND ck = 1", pk);
            }
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader reader = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
            assertTrue("Expected a single chunk, got " + reader.uncompressedLength(), reader.uncompressedLength() <= 16384);
            DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(1));

            Injections.Counter chunkReads = countChunkReadsOfThisThread();
            Injections.inject(chunkReads);
            assertPointReadsReadOneChunk(reader, key, chunkReads);

            // reads through a remapping of the columns
            execute("ALTER TABLE %s DROP v");
            assertPointReadsReadOneChunk(reader, key, chunkReads);
        }
        finally
        {
            Injections.deleteAll();
            if (ChunkCache.instance != null)
                ChunkCache.instance.enable(wasEnabled);
        }
    }

    private static Injections.Counter countChunkReadsOfThisThread()
    {
        Injections.Counter.CounterBuilder counter = Injections.newCounter("chunk_reads")
                                                              .add(InvokePointBuilder.newInvokePoint().onClass(CompressedChunkReader.class.getName() + "$Standard").onMethod("readChunk"))
                                                              .add(InvokePointBuilder.newInvokePoint().onClass(CompressedChunkReader.class.getName() + "$Mmap").onMethod("readChunk"));
        counter.lastActionBuilder().conditions().when(Expression.expr("Thread.currentThread().getId() == " + Thread.currentThread().getId()));
        return counter.build();
    }

    private void assertPointReadsReadOneChunk(TrieTableReader reader, DecoratedKey key, Injections.Counter chunkReads)
    {
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        chunkReads.reset();
        assertEquals(11, rowCount(reader, key));
        assertEquals(1, chunkReads.get());

        chunkReads.reset();
        try (TrieTableReader.OpenedPartition partition = reader.openPartitionForRead(key, currentTableMetadata(), true, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(partition);
            try (RangeCursor<TrieTombstoneMarker> deletions = partition.deletions())
            {
                assertNotNull(deletions.advanceToContent(null));
            }
            Cursor<Object> claimed = partition.claimForwardCursor();
            try (Cursor<Object> cursor = claimed != null ? claimed : partition.trie.cursor(Direction.FORWARD))
            {
                assertNotNull(cursor.advanceToContent(null));
            }
        }
        assertEquals(1, chunkReads.get());
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    private static int walkRawPartitionPayloads(TrieTableReader reader, DecoratedKey key, TableMetadata metadata)
    {
        int count = 0;
        try (TrieTableReader.OpenedPartition partition = reader.openPartitionForRead(key, metadata, true, SSTableReadsListener.NOOP_LISTENER))
        {
            assertNotNull(partition);
            try (Cursor<ByteBuffer> cursor = partition.claimRawForwardCursor())
            {
                assertNotNull(cursor);
                while (cursor.advanceToContent(null) != null)
                    count++;
            }
        }
        return count;
    }

    @Test
    public void testScanAndCompactionBypassChunkCache() throws Throwable
    {
        if (ChunkCache.instance == null)
            return;
        boolean wasEnabled = ChunkCache.instance.isEnabled();
        try
        {
            ChunkCache.instance.enable(true);
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");
            disableCompaction();
            String payload = "v".repeat(250);
            for (int ck = 0; ck < 150; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, payload + ck);
            // Disjoint partition present only in the first SSTable to exercise verbatim copyPartition() during compaction.
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (2, ?, ?)", ck, payload + ck);
            flush();
            for (int ck = 100; ck < 250; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, payload + ck);
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            List<TrieTableReader> readers = new ArrayList<>();
            for (SSTableReader r : cfs.getLiveSSTables())
                readers.add((TrieTableReader) r);
            assertEquals(2, readers.size());

            for (TrieTableReader reader : readers)
            {
                File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
                File partitionsFile = reader.descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX);
                ChunkCache.instance.invalidateFileNow(dataFile);
                ChunkCache.instance.invalidateFileNow(partitionsFile);
                int rows = 0;
                int partitions = 0;
                try (ISSTableScanner scanner = reader.getScanner())
                {
                    while (scanner.hasNext())
                    {
                        partitions++;
                        try (UnfilteredRowIterator it = scanner.next())
                        {
                            while (it.hasNext())
                            {
                                it.next();
                                rows++;
                            }
                        }
                    }
                }
                int expectedRows = partitions == 2 ? 200 : 150;
                assertEquals(expectedRows, rows);
                assertEquals("Scanner must bypass ChunkCache", 0, ChunkCache.instance.sizeOfFile(dataFile));
                assertEquals("Scanner must bypass ChunkCache for Partitions.db", 0, ChunkCache.instance.sizeOfFile(partitionsFile));

                // Point reads on flushed SSTables must cache Data.db when ChunkCache is enabled.
                assertEquals(ChunkCache.instance, new TrieTableWriter.Builder(reader.descriptor).getChunkCache());
                assertEquals(150, rowCount(reader, cfs.decorateKey(Int32Type.instance.decompose(1))));
                assertTrue("Point read must cache Data.db", ChunkCache.instance.sizeOfFile(dataFile) > 0);
                ChunkCache.instance.invalidateFileNow(dataFile);
                ChunkCache.instance.invalidateFileNow(partitionsFile);
            }

            // Hold refs across compact() so input readers stay live and ChunkCache file IDs are not invalidated before checking.
            List<Ref<SSTableReader>> heldRefs = new ArrayList<>();
            List<File> oldDataFiles = new ArrayList<>();
            try
            {
                for (TrieTableReader reader : readers)
                {
                    Ref<SSTableReader> ref = reader.tryRef();
                    assertNotNull(ref);
                    heldRefs.add(ref);
                    File dataFile = reader.descriptor.fileFor(TrieTableFormat.Components.DATA);
                    ChunkCache.instance.invalidateFileNow(dataFile);
                    oldDataFiles.add(dataFile);
                }
                compact();
                for (File oldDataFile : oldDataFiles)
                    assertEquals("Compaction must bypass ChunkCache", 0, ChunkCache.instance.sizeOfFile(oldDataFile));
            }
            finally
            {
                for (Ref<SSTableReader> ref : heldRefs)
                    ref.release();
            }
            assertEquals(250, execute("SELECT ck FROM %s WHERE pk = 1").size());
            assertEquals(50, execute("SELECT ck FROM %s WHERE pk = 2").size());
        }
        finally
        {
            ChunkCache.instance.enable(wasEnabled);
        }
    }

    @Test
    public void testReadsCachePartitionIndex() throws Throwable
    {
        Assume.assumeTrue(ChunkCache.instance != null);
        boolean wasEnabled = ChunkCache.instance.isEnabled();
        Config.DiskAccessMode indexAccessMode = DatabaseDescriptor.getIndexAccessMode();
        try
        {
            ChunkCache.instance.enable(true);
            // A small index fits in the cached root page and avoids ChunkCache.
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie' AND compression = " + ENCRYPTION);
            execute("INSERT INTO %s (pk, v) VALUES (1, 1)");
            flush();
            assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row(1));
            TrieTableReader small = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            assertTrue(small.footer().rootPosition <= PageAware.PAGE_SIZE);
            assertEquals(0, ChunkCache.instance.sizeOfFile(small.descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX)));

            // The pages of a larger index before the cached root page are in ChunkCache, unless the index is mapped. An
            // encrypted one never is.
            testReadsCachePartitionIndexOfManyPages(ENCRYPTION);
            DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
            testReadsCachePartitionIndexOfManyPages("{'enabled': false}");
        }
        finally
        {
            DatabaseDescriptor.setIndexAccessMode(indexAccessMode);
            ChunkCache.instance.enable(wasEnabled);
        }
    }

    private void testReadsCachePartitionIndexOfManyPages(String compression) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'trie' AND compression = " + compression);
        disableCompaction();
        for (int pk = 0; pk < 1000; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();
        TrieTableReader reader = (TrieTableReader) getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        assertTrue(reader.footer().rootPosition > PageAware.PAGE_SIZE);
        for (int pk = 0; pk < 20; pk++)
            assertRows(execute("SELECT v FROM %s WHERE pk = ?", pk), row(pk));
        assertTrue(ChunkCache.instance.sizeOfFile(reader.descriptor.fileFor(TrieTableFormat.Components.PARTITION_INDEX)) > 0);
    }

    @Test
    public void testEncryptedTable() throws Throwable
    {
        // Enough keys for an index of many pages, which each hold less than 4 KiB of it.
        int partitions = 2000;
        createTable("CREATE TABLE %s (pk text, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = " + ENCRYPTION);
        disableCompaction();
        for (int pk = 0; pk < partitions; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", secretKey(pk), "v" + pk);
        flush();
        for (int pk = 0; pk < partitions; pk += 2)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 2, ?)", secretKey(pk), "w" + pk);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(2, cfs.getLiveSSTables().size());
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertEncryptedAndReadable(cfs, sstable);
        assertEncryptedTableContent(partitions);

        compact();
        assertEncryptedAndReadable(cfs, Iterables.getOnlyElement(cfs.getLiveSSTables()));
        assertEncryptedTableContent(partitions);

        cfs.scrub(true, IScrubber.options().checkData().build(), 1);
        assertEncryptedAndReadable(cfs, Iterables.getOnlyElement(cfs.getLiveSSTables()));
        assertEncryptedTableContent(partitions);
    }

    @Test
    public void testOpenEarlyOfEncryptedTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck int, v blob, PRIMARY KEY (pk, ck)) WITH compression = " + ENCRYPTION);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 1000; pk++)
            keys.add(cfs.decorateKey(UTF8Type.instance.decompose(secretKey(pk))));
        Collections.sort(keys);

        File dir = new File(Files.createTempDirectory("trietable-early-"));
        List<SSTableReader> readers = new ArrayList<>();
        try
        {
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                TrieTableWriter writer = newWriter(cfs, dir, txn);
                for (int i = 0; i < keys.size(); i++)
                {
                    if (i == 450)
                    {
                        // Drops a part of the index that takes more than a page.
                        writer.mark();
                        for (int j = i; j < i + 300; j++)
                            writer.append(filledPartition(metadata, keys.get(j), 1, (byte) 2));
                        writer.resetAndTruncate();
                    }
                    writer.append(filledPartition(metadata, keys.get(i), 1, (byte) 1));
                    if (i % 100 == 99)
                        writer.openEarly(readers::add);
                }
                readers.add(writer.finish(true, null));
                txn.finish();
            }
            assertTrue(readers.size() + " readers", readers.size() > 5);
            // The readers opened earlier are read after the later ones, which share their chunks in the cache.
            for (SSTableReader reader : Lists.reverse(readers))
            {
                int count = keys.indexOf(reader.getLast()) + 1;
                assertEquals(count, reader.estimatedKeys());
                for (DecoratedKey key : keys.subList(0, count))
                    assertEquals(1, rowCount(reader, key));
                try (KeyReader keyReader = reader.keyReader())
                {
                    for (DecoratedKey key : keys.subList(0, count))
                    {
                        assertEquals(key, cfs.decorateKey(keyReader.key()));
                        keyReader.advance();
                    }
                    assertTrue(keyReader.isExhausted());
                }
            }
        }
        finally
        {
            for (SSTableReader reader : readers)
                reader.selfRef().release();
            dir.deleteRecursive();
        }
    }

    private static String secretKey(int pk)
    {
        return "secret-" + pk + "-xxxxxxxxxxxxxxxxxxxx";
    }

    private void assertEncryptedTableContent(int partitions) throws Throwable
    {
        for (int pk = 0; pk < partitions; pk++)
        {
            if (pk % 2 == 0)
                assertRows(execute("SELECT ck, v FROM %s WHERE pk = ?", secretKey(pk)), row(1, "v" + pk), row(2, "w" + pk));
            else
                assertRows(execute("SELECT ck, v FROM %s WHERE pk = ?", secretKey(pk)), row(1, "v" + pk));
        }
        assertEquals(partitions * 3 / 2, execute("SELECT * FROM %s").size());
    }

    /// Checks that no file of the sstable holds a key in the clear, and that the sstable can be opened from its files.
    private static void assertEncryptedAndReadable(ColumnFamilyStore cfs, SSTableReader sstable) throws Throwable
    {
        assertTrue(sstable instanceof TrieTableReader);
        Descriptor descriptor = sstable.descriptor;
        for (Component component : descriptor.discoverComponents())
        {
            String content = new String(Files.readAllBytes(descriptor.fileFor(component).toPath()), StandardCharsets.ISO_8859_1);
            assertFalse(component + " holds a partition key", content.contains("secret-"));
        }

        SSTableReader opened = SSTableReader.openNoValidation(descriptor, descriptor.discoverComponents(), cfs);
        try (IVerifier verifier = opened.getVerifier(cfs, new OutputHandler.LogOutput(), true,
                                                     IVerifier.options().extendedVerification(true).build()))
        {
            verifier.verify();
            assertEquals(contents(sstable), contents(opened));
        }
        finally
        {
            opened.selfRef().release();
        }
    }
}
