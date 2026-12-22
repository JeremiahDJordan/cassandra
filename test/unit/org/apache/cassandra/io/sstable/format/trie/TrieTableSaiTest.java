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

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieTableSaiTest extends SAITester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();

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
}
