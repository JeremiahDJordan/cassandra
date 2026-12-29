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

package org.apache.cassandra.index.sai.cql;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class FormatJACompactMapsTest extends SAITester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    private static final ByteBuffer PK0 = ByteBuffer.wrap(new byte[]{ 0x00, 0x00, 0x01 });
    private static final ByteBuffer PK1 = ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00 });
    private static final ByteBuffer PK2 = ByteBuffer.wrap(new byte[]{ 0x00, 0x02, 0x00 });
    private static final ByteBuffer PK_TOMB = ByteBuffer.wrap(new byte[]{ 0x00, 0x03, 0x00 });

    private SSTableFormat<?, ?> previousFormat;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Before
    public void saveSettings()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void restoreSettings()
    {
        SAIUtil.resetCurrentVersion();
        if (previousFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    protected SSTableFormat<?, ?>[] sstableFormats()
    {
        return new SSTableFormat<?, ?>[]{ previousFormat, TrieTableFormat.getInstance() };
    }

    @Test
    public void testSkinnyTableWithZeroByteKeysAndTombstoneOnlySSTable() throws Throwable
    {
        for (SSTableFormat<?, ?> format : sstableFormats())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (pk blob PRIMARY KEY, v int, label text) WITH memtable = 'trie'");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(label) USING 'sai'");

            // First SSTable has partition deletions only (0 rows)
            execute("DELETE FROM %s WHERE pk = ?", ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00 }));
            execute("DELETE FROM %s WHERE pk = ?", ByteBuffer.wrap(new byte[]{ 0x00, 0x02, 0x00 }));
            flush();

            // Second SSTable has embedded 0x00 bytes in partition keys plus a deleted partition
            ByteBuffer pk1 = ByteBuffer.wrap(new byte[]{ 0x00, 0x00, 0x01 });
            ByteBuffer pk2 = ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00, 0x00 });
            ByteBuffer pk3 = ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00, 0x01 });
            ByteBuffer pkDeleted = ByteBuffer.wrap(new byte[]{ 0x00, 0x09, 0x00 });
            execute("INSERT INTO %s (pk, v, label) VALUES (?, 10, 'zero')", pk1);
            execute("INSERT INTO %s (pk, v, label) VALUES (?, 20, 'mid')", pk2);
            execute("INSERT INTO %s (pk, v, label) VALUES (?, 30, 'hi')", pk3);
            execute("DELETE FROM %s WHERE pk = ?", pkDeleted);
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                IndexComponents.ForRead perSSTable = group.descriptorFor(sstable).perSSTableComponents();
                assertEquals(Version.JA, perSSTable.version());
                assertFalse(perSSTable.has(IndexComponentType.ROW_TO_PARTITION));
                assertFalse(perSSTable.has(IndexComponentType.PARTITION_TO_SIZE));
                assertTrue(perSSTable.has(IndexComponentType.ROW_TO_TOKEN));
            }

            assertRows(execute("SELECT pk, v FROM %s WHERE v = 20"), row(pk2, 20));
            assertRowsIgnoringOrder(execute("SELECT pk, v FROM %s WHERE v >= 10 AND v <= 30"),
                                    row(pk1, 10), row(pk2, 20), row(pk3, 30));
            assertRows(execute("SELECT pk FROM %s WHERE label = 'zero'"), row(pk1));

            compact();
            assertRows(execute("SELECT pk, v FROM %s WHERE v = 20"), row(pk2, 20));
            assertRowsIgnoringOrder(execute("SELECT pk, v FROM %s WHERE v >= 10 AND v <= 30"),
                                    row(pk1, 10), row(pk2, 20), row(pk3, 30));
        }
    }

    @Test
    public void testWideTableFlushVsIndexBuild() throws Throwable
    {
        for (SSTableFormat<?, ?> format : sstableFormats())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);

            // Indexes exist before flush (direct flush path)
            createTable("CREATE TABLE %s (pk blob, ck1 int, ck2 text, s int static, v int, label text, " +
                        "PRIMARY KEY (pk, ck1, ck2)) " +
                        "WITH CLUSTERING ORDER BY (ck1 DESC, ck2 ASC) AND memtable = 'trie'");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(label) USING 'sai'");
            populateWideDataset();
            flush();

            ColumnFamilyStore flushedCfs = getCurrentColumnFamilyStore();
            if (format == TrieTableFormat.getInstance())
                assertTrue(flushedCfs.getLiveSSTables().iterator().next() instanceof TrieTableReader);

            List<PrimaryKey> flushedKeys = readAllPrimaryKeys(flushedCfs);
            assertExpectedWideDatasetQueries();

            // Identical data flushed without indexes, then index build from existing SSTable
            createTable("CREATE TABLE %s (pk blob, ck1 int, ck2 text, s int static, v int, label text, " +
                        "PRIMARY KEY (pk, ck1, ck2)) " +
                        "WITH CLUSTERING ORDER BY (ck1 DESC, ck2 ASC) AND memtable = 'trie'");
            disableCompaction();
            populateWideDataset();
            flush();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(label) USING 'sai'");

            ColumnFamilyStore builtCfs = getCurrentColumnFamilyStore();
            List<PrimaryKey> builtKeys = readAllPrimaryKeys(builtCfs);

            // PrimaryKeyMap row numbering and keys from index build must match flush identically
            assertEquals(flushedKeys.size(), builtKeys.size());
            for (int i = 0; i < flushedKeys.size(); i++)
            {
                assertEquals(flushedKeys.get(i).partitionKey(), builtKeys.get(i).partitionKey());
                assertEquals(flushedKeys.get(i).clustering(), builtKeys.get(i).clustering());
            }

            assertExpectedWideDatasetQueries();

            StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(builtCfs);
            for (SSTableReader sstable : builtCfs.getLiveSSTables())
            {
                IndexComponents.ForRead perSSTable = group.descriptorFor(sstable).perSSTableComponents();
                assertEquals(Version.JA, perSSTable.version());
                assertTrue(perSSTable.has(IndexComponentType.PARTITION_TO_TOKEN));
                assertTrue(perSSTable.has(IndexComponentType.PARTITION_TO_START_ROW));
                assertTrue(perSSTable.has(IndexComponentType.ROW_TO_PARTITION));
                assertFalse(perSSTable.has(IndexComponentType.ROW_TO_TOKEN));
                assertFalse(perSSTable.has(IndexComponentType.PARTITION_TO_SIZE));
            }
        }
    }

    @Test
    public void testMixedGAAndJAQueries() throws Throwable
    {
        // Wide table with GA SSTable and JA SSTable
        createTable("CREATE TABLE %s (pk blob, ck1 int, ck2 text, s int static, v int, label text, " +
                    "PRIMARY KEY (pk, ck1, ck2)) " +
                    "WITH CLUSTERING ORDER BY (ck1 DESC, ck2 ASC) AND memtable = 'trie'");
        disableCompaction();
        SAIUtil.setCurrentVersion(Version.GA);
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(label) USING 'sai'");

        ByteBuffer pkA = ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00 });
        ByteBuffer pkB = ByteBuffer.wrap(new byte[]{ 0x00, 0x02, 0x00 });
        execute("INSERT INTO %s (pk, s) VALUES (?, 100)", pkA);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 10, '', 10, 'ga')", pkA);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 5, 'b', 20, 'both')", pkA);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 20, 'c', 30, 'ga')", pkB);
        flush();

        // Second SSTable in JA overlaps pkA, adds pkC, includes range deletion and partition deletion
        SAIUtil.setCurrentVersion(Version.JA);
        ByteBuffer pkC = ByteBuffer.wrap(new byte[]{ 0x00, 0x03, 0x00 });
        ByteBuffer pkTomb = ByteBuffer.wrap(new byte[]{ 0x00, 0x04, 0x00 });
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 1, 'z', 25, 'both')", pkA);
        execute("DELETE FROM %s WHERE pk = ? AND ck1 >= 15 AND ck1 <= 25", pkB);
        execute("INSERT INTO %s (pk, s) VALUES (?, 100)", pkC);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 8, '', 40, 'ja')", pkC);
        execute("DELETE FROM %s WHERE pk = ?", pkTomb);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        assertEquals(2, sstables.size());
        boolean sawGA = false;
        boolean sawJA = false;
        for (SSTableReader sstable : sstables)
        {
            Version v = group.descriptorFor(sstable).perSSTableComponents().version();
            if (v == Version.GA)
                sawGA = true;
            else if (v == Version.JA)
                sawJA = true;
        }
        assertTrue("Expected GA SSTable", sawGA);
        assertTrue("Expected JA SSTable", sawJA);

        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2, v FROM %s WHERE label = 'both'"),
                                row(pkA, 5, "b", 20),
                                row(pkA, 1, "z", 25));
        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2, v FROM %s WHERE v >= 10 AND v <= 40"),
                                row(pkA, 10, "", 10),
                                row(pkA, 5, "b", 20),
                                row(pkA, 1, "z", 25),
                                row(pkC, 8, "", 40));
        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2 FROM %s WHERE s = 100"),
                                row(pkA, 10, ""),
                                row(pkA, 5, "b"),
                                row(pkA, 1, "z"),
                                row(pkC, 8, ""));
        assertEmpty(execute("SELECT pk FROM %s WHERE v = 30"));

        // Skinny table mixed GA and JA
        createTable("CREATE TABLE %s (pk blob PRIMARY KEY, v int) WITH memtable = 'trie'");
        disableCompaction();
        SAIUtil.setCurrentVersion(Version.GA);
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (pk, v) VALUES (?, 1)", pkA);
        execute("INSERT INTO %s (pk, v) VALUES (?, 2)", pkB);
        flush();

        SAIUtil.setCurrentVersion(Version.JA);
        execute("INSERT INTO %s (pk, v) VALUES (?, 3)", pkC);
        execute("DELETE FROM %s WHERE pk = ?", pkB);
        flush();

        assertRowsIgnoringOrder(execute("SELECT pk, v FROM %s WHERE v >= 1 AND v <= 3"),
                                row(pkA, 1),
                                row(pkC, 3));
    }

    private void populateWideDataset() throws Throwable
    {
        // Static-only partition
        execute("INSERT INTO %s (pk, s) VALUES (?, 7)", PK0);

        // Static, reversed clusterings, empty string clustering, and range deletion covering ck1 = 20
        execute("INSERT INTO %s (pk, s) VALUES (?, 7)", PK1);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 30, '', 10, 'empty-ck')", PK1);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 20, 'a', 20, 'live')", PK1);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 10, 'b', 30, 'live')", PK1);
        execute("DELETE FROM %s WHERE pk = ? AND ck1 >= 15 AND ck1 <= 25", PK1);

        // Regular rows and row deletion
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 5, '', 40, 'empty-ck')", PK2);
        execute("INSERT INTO %s (pk, ck1, ck2, v, label) VALUES (?, 1, 'z', 50, 'live')", PK2);
        execute("DELETE FROM %s WHERE pk = ? AND ck1 = 2 AND ck2 = 'del'", PK2);

        // Tombstone-only partition (0 rows)
        execute("DELETE FROM %s WHERE pk = ?", PK_TOMB);
    }

    private void assertExpectedWideDatasetQueries() throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2, s, v FROM %s WHERE v >= 10 AND v <= 50"),
                                row(PK1, 30, "", 7, 10),
                                row(PK1, 10, "b", 7, 30),
                                row(PK2, 5, "", null, 40),
                                row(PK2, 1, "z", null, 50));
        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2, s, v FROM %s WHERE s = 7"),
                                row(PK0, null, null, 7, null),
                                row(PK1, 30, "", 7, 10),
                                row(PK1, 10, "b", 7, 30));
        assertRowsIgnoringOrder(execute("SELECT pk, ck1, ck2, v FROM %s WHERE label = 'empty-ck'"),
                                row(PK1, 30, "", 10),
                                row(PK2, 5, "", 40));
        assertEmpty(execute("SELECT pk, ck1 FROM %s WHERE v = 20"));
    }

    private static List<PrimaryKey> readAllPrimaryKeys(ColumnFamilyStore cfs) throws Throwable
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertEquals(1, cfs.getLiveSSTables().size());
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        IndexDescriptor descriptor = group.descriptorFor(sstable);
        IndexComponents.ForRead perSSTable = descriptor.perSSTableComponents();
        PrimaryKey.Factory pkFactory = perSSTable.onDiskFormat().newPrimaryKeyFactory(cfs.metadata().comparator);
        List<PrimaryKey> keys = new ArrayList<>();
        try (PrimaryKeyMap.Factory mapFactory = perSSTable.onDiskFormat().newPrimaryKeyMapFactory(perSSTable, pkFactory, sstable);
             PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
        {
            for (long rowId = 0; rowId < map.count(); rowId++)
                keys.add(map.primaryKeyFromRowId(rowId).loadDeferred());
        }
        return keys;
    }
}
