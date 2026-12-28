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
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.compaction.writers.MaxSSTableSizeWriter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieTableSaiTest extends SAITester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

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
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testFlushWithScalarAndVectorIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4'}");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(val) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

        for (int pk = 0; pk < 40; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk % 3);
            for (int ck = 0; ck < 2; ck++)
            {
                int i = pk * 2 + ck;
                execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", pk, ck, i, vector((float) i, (float) i));
            }
        }
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 0");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertTrue(sstable instanceof TrieTableReader);

        assertRows(execute("SELECT pk, ck FROM %s WHERE val = 7"), row(3, 1));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE val >= 1 AND val <= 4"), row(0, 1), row(1, 1), row(2, 0));
        assertEquals(25, execute("SELECT pk, ck FROM %s WHERE s = 1").size());

        assertRows(execute("SELECT pk, ck FROM %s ORDER BY vec ANN OF [0.1, 0.1] LIMIT 3"), row(0, 0), row(0, 1), row(1, 1));
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY vec ANN OF [40.2, 40.2] LIMIT 2"), row(20, 0), row(20, 1));

        assertRows(execute("SELECT val FROM %s ORDER BY val ASC LIMIT 3"), row(0), row(1), row(3));
        assertRows(execute("SELECT val FROM %s ORDER BY val DESC LIMIT 2"), row(79), row(78));
    }

    /// The memtable trie is written directly with scalar indexes in format JA, whose segments record the rows with a value.
    @Test
    public void testDirectFlushWithFormatJA() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck int, val int, body text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(val) USING 'sai'");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, ck, val) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (pk, ck, body) VALUES (1, 2, 'red')");
        execute("INSERT INTO %s (pk, ck, val, body) VALUES (1, 3, 3, 'blue')");

        Injections.Counter directWrites = Injections.newCounter("DirectTrieWrites")
                                                    .add(InvokePointBuilder.newInvokePoint()
                                                                           .onClass(TrieTableWriter.class)
                                                                           .onMethod("appendTrie"))
                                                    .build();
        Injections.inject(directWrites);
        try
        {
            flush();
            assertTrue(directWrites.get() > 0);
        }
        finally
        {
            directWrites.disable();
        }

        assertRows(execute("SELECT ck FROM %s WHERE val IS NULL"), row(2));
        assertRows(execute("SELECT ck FROM %s WHERE val IS NOT NULL"), row(1), row(3));
        assertRows(execute("SELECT ck FROM %s WHERE body IS NULL"), row(1));
        assertRows(execute("SELECT ck FROM %s WHERE body IS NOT NULL"), row(2), row(3));
    }

    /// Rows of which only collections or elements are deleted are in the deletion branch, and the index counts them like others.
    @Test
    public void testRowsOfDeletedCollectionsAmongIndexedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(val) USING 'sai'");
        createIndex("CREATE INDEX ON %s(m) USING 'sai'");
        for (int round = 0; round < 2; round++)
        {
            for (int ck = 0; ck < 60; ck++)
            {
                switch ((ck + round) % 4)
                {
                    case 0:
                        execute("DELETE m FROM %s WHERE pk = 0 AND ck = ?", ck);
                        break;
                    case 1:
                        execute("DELETE m[1], m[2] FROM %s WHERE pk = 0 AND ck = ?", ck);
                        break;
                    case 2:
                        execute("UPDATE %s SET m[1] = null, val = ? WHERE pk = 0 AND ck = ?", ck, ck);
                        break;
                    default:
                        execute("UPDATE %s SET m[2] = ? WHERE pk = 0 AND ck = ?", ck, ck);
                }
            }
            boolean hasBothRounds = round == 1;
            beforeAndAfterFlush(() -> checkRowsOfDeletedCollections(hasBothRounds));
        }
        compact();
        checkRowsOfDeletedCollections(true);
    }

    private void checkRowsOfDeletedCollections(boolean hasBothRounds) throws Throwable
    {
        for (int ck = 0; ck < 60; ck++)
        {
            boolean hasValue = ck % 4 == 2 || hasBothRounds && ck % 4 == 1;
            // the second round deletes the elements of the first one
            boolean hasElement = hasBothRounds ? ck % 4 == 2 : ck % 4 == 3;
            assertRows(execute("SELECT ck FROM %s WHERE val = ?", ck), hasValue ? new Object[][]{ row(ck) } : new Object[0][]);
            assertRows(execute("SELECT ck FROM %s WHERE m CONTAINS ?", ck), hasElement ? new Object[][]{ row(ck) } : new Object[0][]);
        }
    }

    @Test
    public void testIndexBuildOnFlushedSSTableAfterDeletionsAndDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, c int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        writeRowsOfEveryKind();
        flush();
        assertTrue(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next() instanceof TrieTableReader);

        execute("ALTER TABLE %s DROP c");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");

        assertRowsOfEveryKind();
    }

    @Test
    public void testCompactionAndIndexBuildOnCompactedSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, c int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        for (int pk = 0; pk < 16; pk++)
            execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, 8, -1, -1)", pk);
        flush();
        writeRowsOfEveryKind();
        for (int pk = 0; pk < 16; pk++)
            execute("DELETE FROM %s WHERE pk = ? AND ck = 8", pk);
        flush();

        compact();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertTrue(cfs.getLiveSSTables().iterator().next() instanceof TrieTableReader);
        assertEmpty(execute("SELECT pk, ck FROM %s WHERE a = -1"));

        execute("ALTER TABLE %s DROP c");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");

        assertRowsOfEveryKind();
        assertEmpty(execute("SELECT pk, ck FROM %s WHERE b = -1"));
    }

    @Test
    public void testCompactionOfLargePartition() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor'}" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, v text, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'} AND compression = " + compression);
            disableCompaction();
            createIndex("CREATE INDEX ON %s(a) USING 'sai'");
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(entries(m)) USING 'sai'");

            // The first partitions are larger than what the writer holds, and the last is not.
            String text = "x".repeat(2000);
            int rows = 2 * TrieTableWriter.MAX_HELD_ROWS_BYTES / text.length();
            for (int pk = 0; pk < 3; pk++)
            {
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
                for (int ck = 0; ck < (pk == 2 ? 10 : rows); ck++)
                    execute("INSERT INTO %s (pk, ck, a, v, m) VALUES (?, ?, ?, ?, ?)", pk, ck, pk * 100_000 + ck, text + ck, map(1, pk * 100_000 + ck));
            }
            flush();
            // These take row ids when they are not covered by anything and none when they are range tombstones.
            for (int pk = 0; pk < 3; pk++)
            {
                execute("DELETE FROM %s WHERE pk = ? AND ck = 3", pk);
                execute("DELETE FROM %s WHERE pk = ? AND ck >= 5 AND ck < 8", pk);
                execute("DELETE a FROM %s WHERE pk = ? AND ck = 8", pk);
            }
            flush();
            compact();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            assertEquals(1, cfs.getLiveSSTables().size());
            verify(cfs, cfs.getLiveSSTables().iterator().next());
            for (int pk = 0; pk < 3; pk++)
            {
                for (int ck = 0; ck < (pk == 2 ? 10 : rows); ck += ck < 10 ? 1 : 7)
                {
                    boolean deleted = ck == 3 || (ck >= 5 && ck < 8);
                    Object[][] expected = deleted ? new Object[0][] : new Object[][]{ row(pk, ck, text + ck) };
                    assertRows(execute("SELECT pk, ck, v FROM %s WHERE m[1] = ?", pk * 100_000 + ck), expected);
                    assertRows(execute("SELECT pk, ck, v FROM %s WHERE a = ?", pk * 100_000 + ck), ck == 8 ? new Object[0][] : expected);
                }
            }
            assertEquals(rows - 4, execute("SELECT ck FROM %s WHERE s = 1").size());
            assertEquals(6, execute("SELECT ck FROM %s WHERE s = 2").size());
        }
    }

    /// What the indexes of a compacted sstable give must be what a scan of the table does.
    @Test
    public void testRandomCompactions() throws Throwable
    {
        long seed = System.nanoTime();
        for (int i = 0; i < 8; i++)
        {
            try
            {
                compactRandomRows(new Random(seed + i));
            }
            catch (Throwable t)
            {
                throw new AssertionError("failed with seed " + (seed + i), t);
            }
        }
    }

    private void compactRandomRows(Random random) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'} AND gc_grace_seconds = " + (random.nextBoolean() ? 0 : 864000));
        disableCompaction();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX ON %s(entries(m)) USING 'sai'");

        int partitions = 1 + random.nextInt(60);
        int rows = 1 + random.nextInt(30);
        int values = 1 + random.nextInt(50);
        int sstables = 1 + random.nextInt(4);
        for (int i = 0; i < sstables; i++)
        {
            for (int j = random.nextInt(400); j >= 0; j--)
            {
                int pk = random.nextInt(partitions);
                int ck = random.nextInt(rows);
                int value = random.nextInt(values);
                switch (random.nextInt(12))
                {
                    case 0: execute("DELETE FROM %s WHERE pk = ?", pk); break;
                    case 1: execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck); break;
                    case 2: execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", pk, ck, ck + 1 + random.nextInt(5)); break;
                    case 3: execute("DELETE a FROM %s WHERE pk = ? AND ck = ?", pk, ck); break;
                    case 4: execute("DELETE s FROM %s WHERE pk = ?", pk); break;
                    case 5: execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, value); break;
                    case 6: execute("UPDATE %s SET m = m + ? WHERE pk = ? AND ck = ?", map(random.nextInt(3), value), pk, ck); break;
                    case 7: execute("INSERT INTO %s (pk, ck, m) VALUES (?, ?, ?)", pk, ck, map(random.nextInt(3), value)); break;
                    case 8: execute("UPDATE %s SET b = ? WHERE pk = ? AND ck = ?", value, pk, ck); break;
                    default: execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)", pk, ck, value, value); break;
                }
            }
            flush();
        }
        compact();
        assertIndexesMatchScan(values);
        // copies partitions
        compact();
        assertIndexesMatchScan(values);
    }

    private void assertIndexesMatchScan() throws Throwable
    {
        assertIndexesMatchScan(50);
    }

    /// Compares the results for all values below `values`, which all of the written ones are, and one that is not written.
    private void assertIndexesMatchScan(int values) throws Throwable
    {
        Map<Integer, List<Object[]>> byA = new HashMap<>();
        Map<Integer, List<Object[]>> byS = new HashMap<>();
        Map<List<Integer>, List<Object[]>> byM = new HashMap<>();
        for (UntypedResultSet.Row row : execute("SELECT pk, ck, s, a, m FROM %s"))
        {
            Object[] key = row(row.getInt("pk"), row.has("ck") ? row.getInt("ck") : null);
            if (row.has("a"))
                byA.computeIfAbsent(row.getInt("a"), a -> new ArrayList<>()).add(key);
            if (row.has("s"))
                byS.computeIfAbsent(row.getInt("s"), s -> new ArrayList<>()).add(key);
            if (row.has("m"))
                for (Map.Entry<Integer, Integer> entry : row.getMap("m", Int32Type.instance, Int32Type.instance).entrySet())
                    byM.computeIfAbsent(List.of(entry.getKey(), entry.getValue()), m -> new ArrayList<>()).add(key);
        }
        for (int value = 0; value <= values; value++)
        {
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE a = ?", value), byA.getOrDefault(value, List.of()).toArray(new Object[0][]));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s = ?", value), byS.getOrDefault(value, List.of()).toArray(new Object[0][]));
            for (int key = 0; key < 3; key++)
                assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE m[" + key + "] = ?", value), byM.getOrDefault(List.of(key, value), List.of()).toArray(new Object[0][]));
        }
    }

    @Test
    public void testIndexesDecideHowToCompact() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor'} AND crc_check_chance = 0.0");
        disableCompaction();
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, 0, ?, ?)", i, i, i);
            if (i == 50)
                flush();
        }
        flush();
        assertTrue(compactionChecksEveryChunk());
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        assertTrue(compactionChecksEveryChunk());
        String other = createIndex("CREATE INDEX ON %s(b) USING 'legacy_local_table'");
        assertFalse(compactionChecksEveryChunk());

        flush();
        compact();
        assertRows(execute("SELECT pk FROM %s WHERE a = 40"), row(40));
        assertRows(execute("SELECT pk FROM %s WHERE b = 60"), row(60));
        dropIndex("DROP INDEX %s." + other);
        assertTrue(compactionChecksEveryChunk());
    }

    /// Whether compacting the table fails when a chunk has a wrong checksum but valid data. Only merging the tries does, as
    /// the table's crc_check_chance is 0.
    private boolean compactionChecksEveryChunk() throws IOException
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        invertLastByte(sstable);
        try
        {
            cfs.forceMajorCompaction();
            return false;
        }
        catch (Throwable t)
        {
            assertTrue(sstable.isMarkedSuspect());
            sstable.unmarkSuspect();
            invertLastByte(sstable);
            return true;
        }
    }

    private static void invertLastByte(SSTableReader sstable) throws IOException
    {
        try (RandomAccessFile file = new RandomAccessFile(sstable.getFilename(), "rw"))
        {
            file.seek(file.length() - 1);
            int last = file.read();
            file.seek(file.length() - 1);
            file.write(~last);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(sstable.getDataFile());
    }

    /// The rows of small partitions are given to the index writers some at a time, and the rest when an sstable is complete.
    @Test
    public void testCompactionToSeveralSSTables() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor'}" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, v blob, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compression = " + compression);
            disableCompaction();
            String index = createIndex("CREATE INDEX ON %s(a) USING 'sai'");
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(entries(m)) USING 'sai'");
            Random random = new Random(1);
            byte[] value = new byte[4000];
            int partitions = 5 * TrieTableWriter.MAX_HELD_ROWS_BYTES / value.length;
            for (int i = 0; i < 2 * partitions; i++)
            {
                random.nextBytes(value);
                execute("INSERT INTO %s (pk, ck, s, a, v, m) VALUES (?, ?, ?, ?, ?, ?)",
                        i % partitions, i / partitions, i % 50, i % 50, ByteBuffer.wrap(value), map(i % 3, i % 50));
                if (i % 7 == 0)
                    execute("DELETE FROM %s WHERE pk = ? AND ck = 0", random.nextInt(partitions));
                if (i == partitions)
                    flush();
            }
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
            new CompactionTask(cfs, txn, 0, false, null)
            {
                @Override
                public CompactionAwareWriter getCompactionAwareWriter(CompactionRealm realm, Directories directories, Set<SSTableReader> nonExpiredSSTables)
                {
                    return new MaxSSTableSizeWriter(realm, directories, transaction, nonExpiredSSTables, 3 * TrieTableWriter.MAX_HELD_ROWS_BYTES, 0);
                }
            }.execute();
            assertTrue(cfs.getLiveSSTables().size() > 1);
            assertIndexesMatchScan();

            dropIndex("DROP INDEX %s." + index);
            createIndex("CREATE INDEX ON %s(a) USING 'sai'");
            assertIndexesMatchScan();
        }
    }

    @Test
    public void testFailureToIndexCompactedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX ON %s(entries(m)) USING 'sai'");
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (pk, ck, s, a, m) VALUES (?, 0, ?, ?, ?)", i, i % 50, i % 50, map(i % 3, i % 50));
            if (i == 50)
                flush();
        }
        flush();

        Injection failure = Injections.newCustom("fail_to_index_row_" + System.nanoTime())
                                      .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("nextUnfilteredCluster").atEntry())
                                      .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, "\"Injected failure\""))
                                      .build();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        try
        {
            Injections.inject(failure);
            assertThrows(Throwable.class, cfs::forceMajorCompaction);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertEquals(sstables, cfs.getLiveSSTables());
        assertIndexesMatchScan();
        compact();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertIndexesMatchScan();
    }

    @Test
    public void testAppendDoesNotHoldRowsOfLargePartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'enabled': false}");
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        int valueSize = 1 << 16;
        int rows = 8 * TrieTableWriter.MAX_HELD_ROWS_BYTES / valueSize;
        List<WeakReference<byte[]>> values = new ArrayList<>();
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.COMPACTION, cfs.metadata);
             SSTableWriter writer = TrieTableFormat.getInstance().getWriterFactory()
                                                   .builder(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables()))
                                                   .setKeyCount(1)
                                                   .setTableMetadataRef(cfs.metadata)
                                                   .setMetadataCollector(new MetadataCollector(metadata.comparator))
                                                   .setSerializationHeader(new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS))
                                                   .addDefaultComponents(cfs.indexManager.listIndexGroups())
                                                   .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups())
                                                   .build(txn, cfs))
        {
            writer.append(new AbstractUnfilteredRowIterator(metadata,
                                                            cfs.decorateKey(Int32Type.instance.decompose(1)),
                                                            DeletionTime.LIVE,
                                                            metadata.regularAndStaticColumns(),
                                                            Rows.EMPTY_STATIC_ROW,
                                                            false,
                                                            EncodingStats.NO_STATS)
            {
                private int ck;

                @Override
                protected Unfiltered computeNext()
                {
                    if (ck == rows)
                    {
                        System.gc();
                        assertNull("The first row is held until the end of the partition", values.get(0).get());
                        return endOfData();
                    }
                    byte[] value = new byte[valueSize];
                    values.add(new WeakReference<>(value));
                    Row.Builder builder = BTreeRow.unsortedBuilder();
                    builder.newRow(metadata.comparator.make(ck));
                    builder.addCell(BufferCell.live(metadata.getColumn(ByteBufferUtil.bytes("a")), 100, Int32Type.instance.decompose(ck++)));
                    builder.addCell(BufferCell.live(metadata.getColumn(ByteBufferUtil.bytes("v")), 100, ByteBuffer.wrap(value)));
                    return builder.build();
                }
            });
        }
    }

    @Test
    public void testScrubAndVerify() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, c int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        String indexA = createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");
        writeRowsOfEveryKind();
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader flushed = cfs.getLiveSSTables().iterator().next();
        verify(cfs, flushed);

        cfs.scrub(true, IScrubber.options().checkData().build(), 1);
        SSTableReader scrubbed = cfs.getLiveSSTables().iterator().next();
        assertFalse(scrubbed.descriptor.equals(flushed.descriptor));
        assertTrue(scrubbed instanceof TrieTableReader);
        assertRowsOfEveryKind();
        verify(cfs, scrubbed);

        corruptIndexComponent(IndexComponentType.META, getIndexContext(indexA), CorruptionType.TRUNCATED_HEADER);
        assertThrows(CorruptSSTableException.class, () -> verify(cfs, scrubbed));
    }

    @Test
    public void testRejectsIndexVersionAA() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        SAIUtil.setCurrentVersion(Version.AA);
        assertInvalidMessage("Storage-attached index version aa does not support the trie SSTable format",
                             "CREATE INDEX ON %s(v) USING 'sai'");

        // Also reject flushing a trie SSTable if an existing index is switched to version AA.
        SAIUtil.resetCurrentVersion();
        String indexName = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10)");
        SAIUtil.setCurrentVersion(Version.AA);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThrows(RuntimeException.class, this::flush);
        assertTrue("Rejected version AA flush must not write a trie SSTable", cfs.getLiveSSTables().isEmpty());
        assertTrue("Rejected version AA flush must leave the index queryable",
                   cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(indexName)));
    }

    /** A table with a vector index writes a version that supports vectors when {@code aa} is selected. */
    @Test
    public void testVectorIndexWhenIndexVersionAAIsSelected() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, vec vector<float, 2>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        SAIUtil.setCurrentVersion(Version.AA);
        createIndex("CREATE INDEX ON %s(vec) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, v, vec) VALUES (1, 1, 10, [1, 0])");
        execute("INSERT INTO %s (pk, ck, v, vec) VALUES (1, 2, 20, [0, 1])");
        flush();

        assertTrue(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next() instanceof TrieTableReader);
        assertRows(execute("SELECT ck FROM %s ORDER BY vec ANN OF [0, 1] LIMIT 1"), row(2));
        assertRows(execute("SELECT ck FROM %s WHERE v = 10"), row(1));
    }

    /**
     * Writes partitions with a static row only, with deleted-only rows, complex-deletion-only rows, rows that only
     * hold column c, and range tombstones, followed by rows with values of a and b.
     */
    private void writeRowsOfEveryKind()
    {
        for (int pk = 0; pk < 16; pk++)
        {
            if (pk % 4 == 0)
            {
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
                continue;
            }
            if (pk % 4 == 1)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck = 0", pk);
            execute("DELETE m FROM %s WHERE pk = ? AND ck = 1", pk);
            execute("UPDATE %s SET c = ? WHERE pk = ? AND ck = 2", pk, pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck >= 3 AND ck <= 4", pk);
            for (int ck = 5; ck < 8; ck++)
                execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)", pk, ck, value(pk, ck), value(pk, ck));
            if (pk % 4 == 3)
                execute("UPDATE %s SET c = ? WHERE pk = ? AND ck = 6", pk, pk);
        }
    }

    private void assertRowsOfEveryKind()
    {
        for (int pk = 0; pk < 16; pk++)
        {
            for (int ck = 5; ck < 8; ck++)
            {
                if (pk % 4 == 0)
                {
                    assertEmpty(execute("SELECT pk, ck FROM %s WHERE b = ?", value(pk, ck)));
                }
                else
                {
                    assertRows(execute("SELECT pk, ck, a FROM %s WHERE b = ?", value(pk, ck)), row(pk, ck, value(pk, ck)));
                    assertRows(execute("SELECT pk, ck, b FROM %s WHERE a = ?", value(pk, ck)), row(pk, ck, value(pk, ck)));
                }
            }
        }
        assertEquals(36, execute("SELECT pk, ck FROM %s WHERE b >= 0").size());
    }

    private static int value(int pk, int ck)
    {
        return pk * 10 + ck;
    }

    private static void verify(ColumnFamilyStore cfs, SSTableReader sstable)
    {
        try (IVerifier verifier = sstable.getVerifier(cfs, new OutputHandler.LogOutput(), false, IVerifier.options().invokeDiskFailurePolicy(true).build()))
        {
            verifier.verify();
        }
    }

    @Test
    public void testTopKOfFilteredRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, cat int, score int, body text, other text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(score) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
        for (int i = 0; i < 200; i++)
            execute("INSERT INTO %s (pk, ck, cat, score, body, other) VALUES (?, ?, ?, ?, ?, 'x')",
                    i % 40, i, i % 10, i * 37 % 200, "apple".repeat(i % 3 == 0 ? 1 : 0) + " pear plum" + " fig".repeat(i % 17));
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 3");
        execute("DELETE body, score FROM %s WHERE pk = 13 AND ck = 33");
        String bm25 = "SELECT pk, ck FROM %s WHERE cat = 3 ORDER BY body BM25 OF 'apple' LIMIT 5";
        String numeric = "SELECT pk, ck, score FROM %s WHERE cat = 3 ORDER BY score DESC LIMIT 15";
        Object[][] expectedBm25 = getRows(execute(bm25));
        Object[][] expectedNumeric = getRows(execute(numeric));
        assertEquals(5, expectedBm25.length);
        assertEquals(15, expectedNumeric.length);

        flush();
        assertRows(execute(bm25), expectedBm25);
        assertRows(execute(numeric), expectedNumeric);
        execute("DELETE body, score FROM %s WHERE pk = 23 AND ck = 63");
        expectedNumeric = getRows(execute(numeric));
        flush();
        compact();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        assertRows(execute(numeric), expectedNumeric);
        for (Object[] row : getRows(execute(bm25)))
            assertNotEquals(63, row[1]);
    }
}
