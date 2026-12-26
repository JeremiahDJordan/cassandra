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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.codahale.metrics.Timer;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.assertj.core.api.Assertions;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TrieCoordinatorReadTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static SSTableFormat<?, ?> savedFormat;
    private static boolean savedTrieReadEnabled;
    private static int savedBudget;

    @BeforeClass
    public static void setupClass()
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        savedTrieReadEnabled = DatabaseDescriptor.isTrieReadPathEnabled();
        savedBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
        requireNetwork();
    }

    /// The sizes of the collections here are on both sides of this limit.
    private static final int PACKED_SIZE = 4096;
    private WithProperties packedSize;

    @Before
    public void setPackedSize()
    {
        packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, PACKED_SIZE);
    }

    @After
    public void restorePackedSize()
    {
        packedSize.close();
    }

    @After
    public void resetFlags()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadEnabled);
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(savedBudget);
    }

    @AfterClass
    public static void restoreClass()
    {
        DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadEnabled);
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(savedBudget);
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
    }

    @Test
    public void testPointSliceReverseStaticComplexAndFallbackParity() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck))");

        Map<String, Integer> map1 = new HashMap<>();
        map1.put("a", 1);
        map1.put("b", 2);
        Map<String, Integer> map2 = new HashMap<>();
        map2.put("x", 10);

        execute("INSERT INTO %s (pk, s) VALUES (1, 's1')");
        execute("INSERT INTO %s (pk, ck, v, m) VALUES (1, 1, 'v1', ?)", map1);
        execute("INSERT INTO %s (pk, ck, v, m) VALUES (1, 2, 'v2', ?)", map2);
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 'v3')");
        execute("INSERT INTO %s (pk, s) VALUES (2, 's2-only')");
        flush();
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 2");

        for (boolean enabled : new boolean[]{ false, true })
        {
            DatabaseDescriptor.setTrieReadPathEnabled(enabled);

            // Full partition forward.
            assertRowsNet(executeNet("SELECT pk, ck, s, v, m FROM %s WHERE pk = 1"),
                          row(1, 1, "s1", "v1", map1),
                          row(1, 3, "s1", "v3", null));

            // Reversed with LIMIT 1.
            assertRowsNet(executeNet("SELECT pk, ck, s, v FROM %s WHERE pk = 1 ORDER BY ck DESC LIMIT 1"),
                          row(1, 3, "s1", "v3"));

            // Static-only partition: returned on full-partition query, omitted on clustering slice that misses rows.
            assertRowsNet(executeNet("SELECT pk, s FROM %s WHERE pk = 2"),
                          row(2, "s2-only"));
            assertRowsNet(executeNet("SELECT pk, ck, s, v FROM %s WHERE pk = 2 AND ck >= 1"));

            // Multi-partition IN query.
            assertRowsNet(executeNet("SELECT pk, ck, s, v FROM %s WHERE pk IN (1, 2)"),
                          row(1, 1, "s1", "v1"),
                          row(1, 3, "s1", "v3"),
                          row(2, null, "s2-only", null));

            // Full table range scan with PER PARTITION LIMIT 1.
            assertRowsNet(executeNet("SELECT pk, ck, s, v FROM %s PER PARTITION LIMIT 1"),
                          row(1, 1, "s1", "v1"),
                          row(2, null, "s2-only", null));

            // ALLOW FILTERING falls back cleanly to legacy path.
            assertRowsNet(executeNet("SELECT pk, ck, v FROM %s WHERE v = 'v3' ALLOW FILTERING"),
                          row(1, 3, "v3"));
        }
    }

    @Test
    public void testReadsWithoutValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (pk, ck) VALUES (1, 2)");
        execute("UPDATE %s SET b = 3 WHERE pk = 1 AND ck = 3");
        execute("UPDATE %s SET a = 4 WHERE pk = 1 AND ck = 4");
        execute("DELETE a FROM %s WHERE pk = 1 AND ck = 4");
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");

        for (boolean enabled : new boolean[]{ false, true })
        {
            DatabaseDescriptor.setTrieReadPathEnabled(enabled);
            beforeAndAfterFlush(() -> {
                assertRowsNet(executeNet("SELECT ck FROM %s WHERE pk = 1"), row(1), row(2), row(3));
                assertRowsNet(executeNet("SELECT pk, ck FROM %s"), row(1, 1), row(1, 2), row(1, 3), row(2, null));
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(3L));
                assertRowsNet(executeNet("SELECT pk, count(*) FROM %s GROUP BY pk"), row(1, 3L), row(2, 1L));
                assertRowsNet(executeNet("SELECT DISTINCT pk FROM %s"), row(1), row(2));
            });
        }
    }

    @Test
    public void testReadsOfTableWithCachedRowsUseRowCache() throws Throwable
    {
        long capacity = CacheService.instance.rowCache.getCapacity();
        CacheService.instance.setRowCacheCapacityInMB(1);
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}");
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1)");
            flush();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TableMetadata preparedMetadata = cfs.metadata();
            PreparedStatement prepared = sessionNet().prepare(formatQuery("SELECT ck, v FROM %s WHERE pk = 1"));
            assertRowsNet(executeNet(prepared.bind()), row(1, 1));
            assertTrue(TrieReadEligibility.isTableEligible(preparedMetadata));

            alterTable("ALTER TABLE %s WITH caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}");
            assertFalse(TrieReadEligibility.isTableEligible(preparedMetadata));
            // Only a statement prepared since then adds the partition to the cache.
            assertRowsNet(executeNet("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 1));
            long hits = cfs.metric.rowCacheHit.getCount();
            assertRowsNet(executeNet(prepared.bind()), row(1, 1));
            assertEquals(hits + 1, cfs.metric.rowCacheHit.getCount());

            alterTable("ALTER TABLE %s WITH caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}");
            assertTrue(TrieReadEligibility.isTableEligible(preparedMetadata));
            assertRowsNet(executeNet(prepared.bind()), row(1, 1));
            assertEquals(hits + 1, cfs.metric.rowCacheHit.getCount());
        }
        finally
        {
            CacheService.instance.rowCache.setCapacity(capacity);
        }
    }

    @Test
    public void testCountInSubPages() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String value = String.join("", Collections.nCopies(100, "v"));
        for (int ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, value);
        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");

        PageSize subPageSize = DatabaseDescriptor.getAggregationSubPageSize();
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        try
        {
            Timer requests = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).readMetrics.executionTimeMetrics.latency;
            beforeAndAfterFlush(() -> {
                for (PageSize size : new PageSize[]{ PageSize.inBytes(1024), PageSize.inBytes(4096), subPageSize })
                {
                    DatabaseDescriptor.setAggregationSubPageSize(size);
                    long requestsBefore = requests.getCount();
                    assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(100L));
                    assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1 AND ck >= 50"), row(50L));
                    assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 2"), row(1L));
                    assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 3"), row(0L));
                    assertEquals(4, requests.getCount() - requestsBefore);
                }
            });

            // The sstable has the number of rows of a partition that is all live.
            long reads = cfs.metric.readRequests.getCount();
            assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(100L));
            assertEquals(1, cfs.metric.readRequests.getCount() - reads);

            for (int ck = 0; ck < 100; ck += 10)
                execute("DELETE FROM %s WHERE pk = 1 AND ck = ?", ck);
            execute("UPDATE %s SET v = 'new' WHERE pk = 1 AND ck = 200");
            beforeAndAfterFlush(() -> {
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(91L));
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1 AND ck >= 50"), row(46L));
            });
        }
        finally
        {
            DatabaseDescriptor.setAggregationSubPageSize(subPageSize);
        }
    }

    @Test
    public void testScannedTombstonesAreCounted() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, m map<text, int>, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v, m) VALUES (1, 100, 'live', {'a': 1, 'b': 2})");
        flush();
        for (int ck = 0; ck < 10; ck++)
            execute("DELETE FROM %s WHERE pk = 1 AND ck = ?", ck);
        flush();
        for (int ck = 10; ck < 20; ck++)
            execute("DELETE v FROM %s WHERE pk = 1 AND ck = ?", ck);
        execute("DELETE m['a'] FROM %s WHERE pk = 1 AND ck = 100");

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        for (String query : new String[]{ "SELECT ck, v, m FROM %s WHERE pk = 1", "SELECT ck, v, m FROM %s" })
        {
            assertRowsNet(executeNet(query), row(100, "live", map("b", 2)));
            assertTrue(getCurrentColumnFamilyStore().metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax() >= 21L);
        }
    }

    @Test
    public void testReadsOverManyTombstonesInMemtableAndTrieTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");

        // Write 2,000 row tombstones plus 3 live rows.
        for (int ck = 0; ck < 2000; ck++)
            execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 1 AND ck = ?", ck);
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 500, 'live-500') USING TIMESTAMP 200");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1500, 'live-1500') USING TIMESTAMP 200");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2500, 'live-2500') USING TIMESTAMP 200");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // Legacy path scans all 2,000 row tombstones via StorageProxy.
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        assertRowsNet(executeNet("SELECT pk, ck, v FROM %s WHERE pk = 1"),
                      row(1, 500, "live-500"),
                      row(1, 1500, "live-1500"),
                      row(1, 2500, "live-2500"));
        assertTrue("Legacy path should scan all 2,000 row tombstones",
                   cfs.metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax() >= 2000L);

        // Trie read path in SUMMARIZED mode skips the 2,000 row tombstones (0 tombstones scanned).
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(16);
        long countBefore = cfs.metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram().getCount();

        // Read from TrieMemtable through StorageProxy.
        assertRowsNet(executeNet("SELECT pk, ck, v FROM %s WHERE pk = 1"),
                      row(1, 500, "live-500"),
                      row(1, 1500, "live-1500"),
                      row(1, 2500, "live-2500"));
        assertEquals(countBefore + 1, cfs.metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram().getCount());
        assertEquals("Trie read path in SUMMARIZED mode must skip the 2,000 row tombstones",
                     0L, cfs.metric.tombstoneScannedHistogram.tableOrKeyspaceHistogram().getSnapshot().getMin());

        // Flush to TrieTable and read again (forward, reversed, and range scan).
        flush();
        assertRowsNet(executeNet("SELECT pk, ck, v FROM %s WHERE pk = 1"),
                      row(1, 500, "live-500"),
                      row(1, 1500, "live-1500"),
                      row(1, 2500, "live-2500"));
        assertRowsNet(executeNet("SELECT pk, ck, v FROM %s WHERE pk = 1 ORDER BY ck DESC LIMIT 2"),
                      row(1, 2500, "live-2500"),
                      row(1, 1500, "live-1500"));
        assertRowsNet(executeNet("SELECT pk, ck, v FROM %s"),
                      row(1, 500, "live-500"),
                      row(1, 1500, "live-1500"),
                      row(1, 2500, "live-2500"));
    }

    @Test
    public void testSchemaEvolutionAddDropReAddAndCountersFallback() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, b text, c text, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, b, c) VALUES (1, 1, 'b1', 'c1') USING TIMESTAMP 100");
        flush();

        // Add 'a' which sorts before 'b', shifting existing column indexes!
        alterTable("ALTER TABLE %s ADD a text");
        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 2, 'a2', 'b2', 'c2') USING TIMESTAMP 200");
        alterTable("ALTER TABLE %s DROP c");
        alterTable("ALTER TABLE %s ADD c text");
        // Write c at current timestamp (> droppedTime) so it survives dropped-column filtering, while row 1's pre-drop c1 stays filtered.
        execute("INSERT INTO %s (pk, ck, c) VALUES (1, 2, 'c2-new')");

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        assertRowsNet(executeNet("SELECT pk, ck, a, b, c FROM %s WHERE pk = 1"),
                      row(1, 1, null, "b1", null),
                      row(1, 2, "a2", "b2", "c2-new"));

        // Counter table falls back cleanly to legacy path even with trie_read_path_enabled=true.
        String counterTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cnt counter)");
        execute("UPDATE " + KEYSPACE + "." + counterTable + " SET cnt = cnt + 5 WHERE pk = 1");
        assertRowsNet(executeNet("SELECT pk, cnt FROM " + KEYSPACE + "." + counterTable + " WHERE pk = 1"),
                      row(1, 5L));

        // Verify list collection round-trip.
        String listTable = createTable("CREATE TABLE %s (pk int, ck int, l list<text>, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO " + KEYSPACE + "." + listTable + " (pk, ck, l) VALUES (1, 1, ?)", Arrays.asList("one", "two"));
        flush();
        assertRowsNet(executeNet("SELECT pk, ck, l FROM " + KEYSPACE + "." + listTable + " WHERE pk = 1"),
                      row(1, 1, Arrays.asList("one", "two")));
    }

    @Test
    public void testPartitionDeleteFlushedAndUpdateOnlyProjectionViaCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, b text, m map<text, int>, PRIMARY KEY (pk, ck))");

        // Flushed partition delete at ts=200 must suppress older memtable insert at ts=100.
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1");
        flush();
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 1, 'stale') USING TIMESTAMP 100");

        // UPDATE-only row (no PK liveness) with unqueried column 'a' and map element m['k2'].
        execute("UPDATE %s SET a = 'a1', m['k2'] = 2 WHERE pk = 2 AND ck = 1");

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        assertRowsNet(executeNet("SELECT pk, ck, a FROM %s WHERE pk = 1"));
        assertRowsNet(executeNet("SELECT pk, ck, b FROM %s WHERE pk = 2"),
                      row(2, 1, null));
        assertRowsNet(executeNet("SELECT pk, ck, m['k1'] FROM %s WHERE pk = 2"),
                      row(2, 1, null));
    }

    /// The first cell of a row that was only updated tells that the row exists, also if it is in packed cells.
    @Test
    public void testCountOfUpdatedRowWithCollectionInLargePartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, m map<int, text>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int ck = 1; ck <= 2; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, ByteBuffer.allocate(600 << 10));
        execute("UPDATE %s SET m[1] = 'x' WHERE pk = 1 AND ck = 3");
        flush();

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        boolean readThresholdsEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        // Reads that track their size do not skip anything.
        DatabaseDescriptor.setReadThresholdsEnabled(false);
        // Partitions with more data than this are not counted as a whole.
        DatabaseDescriptor.setMaxValueSize(1 << 20);
        try
        {
            assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(3L));
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(maxValueSize);
            DatabaseDescriptor.setReadThresholdsEnabled(readThresholdsEnabled);
        }
    }

    @Test
    public void testRowDeletionAfterReplacedCell() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int ck = 1; ck <= 3; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, 1) USING TIMESTAMP 10", ck);
        // Newer than the deletion of the row, so that it does not cover all of the sstable.
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 4, 1) USING TIMESTAMP 100");
        flush();
        execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE pk = 1 AND ck = 1");
        flush();
        compact();
        execute("UPDATE %s USING TIMESTAMP 30 SET v = 3 WHERE pk = 1 AND ck = 1");
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE pk = 1 AND ck = 3");

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        beforeAndAfterFlush(() -> assertRowsNet(executeNet("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 3), row(2, 1), row(4, 1)));
    }

    /// Memtables have the deletions of collections in their deletion branches, unlike sstables. Reads rebuild these if a column was
    /// dropped and added again after the timestamps in the memtable, or while a memtable from before a change is flushed.
    @Test
    public void testCollectionsDeletedInMemtableAroundSchemaChange() throws Throwable
    {
        for (String alteration : List.of("ADD a int", "DROP b", "DROP b;ADD b int", "ADD z int"))
        {
            for (boolean isDeletedFirst : new boolean[]{ true, false })
            {
                createTable("CREATE TABLE %s (pk int, ck int, b int, m map<text, int>, sm map<text, int> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                disableCompaction();
                execute("INSERT INTO %s (pk, ck, m, sm) VALUES (1, 1, {'a': 1}, {'s': 1}) USING TIMESTAMP 1000");
                execute("INSERT INTO %s (pk, ck, m) VALUES (1, 2, {'b': 2}) USING TIMESTAMP 1000");
                flush();
                if (isDeletedFirst)
                    deleteCollections();
                for (String change : alteration.split(";"))
                    execute("ALTER TABLE %s " + change);
                if (!isDeletedFirst)
                    deleteCollections();
                beforeAndAfterFlush(() -> {
                    for (boolean enabled : new boolean[]{ false, true })
                    {
                        DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                        assertRowsNet(executeNet("SELECT ck, m, sm FROM %s WHERE pk = 1"), row(1, null, null), row(2, map("c", 3), null));
                        assertRowsNet(executeNet("SELECT ck, m, sm FROM %s WHERE pk = 1 ORDER BY ck DESC"), row(2, map("c", 3), null), row(1, null, null));
                    }
                });
            }
        }
    }

    private void deleteCollections() throws Throwable
    {
        execute("DELETE m, sm FROM %s USING TIMESTAMP 2000 WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 2000 SET m = {'c': 3} WHERE pk = 1 AND ck = 2");
    }

    /// Collections on both sides of the size up to which trie sstables pack them, merged across sstables, in rows that are live,
    /// expire or have no liveness, with elements that do and don't. The deletions are read from the memtable, also after a column was
    /// added before the others, from an sstable that was flushed after that, and from a compacted one.
    @Test
    public void testCollectionsMergedAcrossSSTablesParity() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text, c blob)");
        List<List<List<Object>>> expected = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (pk int, ck int, gone map<text, text>, m map<text, text>, s set<text>, l list<text>, u " + type
                        + ", v text, sm map<text, text> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            writeCollections(0, false);
            flush();
            execute("ALTER TABLE %s DROP gone");
            execute("ALTER TABLE %s ADD gone map<text, text>");
            writeCollections(1, true);
            execute("UPDATE %s SET gone = gone + {'back' : 'again'} WHERE pk = 1 AND ck IN (3, 47)");
            flush();
            deleteFromCollections();
            for (int stage = 0; stage < 4; stage++)
            {
                if (stage == 1)
                    execute("ALTER TABLE %s ADD a int");
                else if (stage == 2)
                    flush();
                else if (stage == 3)
                    compact();
                for (boolean enabled : new boolean[]{ false, true })
                {
                    DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                    List<List<Object>> actual = readCollections();
                    if (stage == expected.size())
                        expected.add(actual);
                    for (int i = 0; i < actual.size(); i++)
                        assertEquals(format.name() + " stage=" + stage + " trie reads=" + enabled, expected.get(stage).get(i), actual.get(i));
                }
            }
        }
    }

    /// NaNs with the sign bit are before all numbers in a trie, and after them for the type of the keys.
    @Test
    public void testMergedCollectionsWithNaNs() throws Throwable
    {
        createTableWithNaNs();
        flush();
        execute("UPDATE %s SET m = m + {0.5: 'half', 2.0: 'two'}, t = t + {(0.5, 1): 'half', (2.0, 1): 'two'} WHERE pk = 1");
        flush();
        compact();
        // with cells of the last merge
        execute("UPDATE %s SET m = m + {0.5: 'half', 1.0: 'new'}, t = t + {(0.5, 1): 'half', (1.0, 1): 'new'} WHERE pk = 1");
        flush();
        for (int compaction = 0; compaction < 2; compaction++)
        {
            for (boolean enabled : new boolean[]{ false, true })
            {
                DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                Row row = executeNet("SELECT m, t FROM %s WHERE pk = 1").one();
                assertEquals(map(Float.NaN, "nan", 0.5f, "half", 1.0f, "new", 2.0f, "two"), row.getMap("m", Float.class, String.class));
                List<String> values = new ArrayList<>(((Map<?, String>) row.getObject("t")).values());
                Collections.sort(values);
                assertEquals(List.of("half", "nan", "new", "two"), values);
            }
            compact();
        }
    }

    private void createTableWithNaNs() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<float, text>, t map<frozen<tuple<double, int>>, text>) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (pk, m, t) VALUES (1, {1.0: 'one'}, {(1.0, 1): 'one'})");
        // as a literal these are the other NaN
        execute("UPDATE %s SET m[?] = 'nan', t[?] = 'nan' WHERE pk = 1",
                ByteBufferUtil.hexToBytes("ffc00000"), ByteBufferUtil.hexToBytes("00000008fff80000000000000000000400000001"));
    }

    @Test
    public void testElementsOfCollectionsWithNaNs() throws Throwable
    {
        createTableWithNaNs();
        beforeAndAfterFlush(() -> {
            for (boolean enabled : new boolean[]{ false, true })
            {
                DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                assertRowsNet(executeNet("SELECT m[1.0], t[(1.0, 1)] FROM %s WHERE pk = 1"), row("one", "one"));
                assertRowsNet(executeNet("SELECT m[0.5..2.0] FROM %s"), row(map(1.0f, "one")));
            }
        });
    }

    /// The iterators of the default read path give the same cells for a digest, whatever the format of the sstables.
    @Test
    public void testDigestsOfReadsOfElementsDoNotDependOnFormat() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b text, c blob)");
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, gone map<text, text>, m map<text, text>, s set<text>, l list<text>, u " + type
                        + ", v text, sm map<text, text> static, PRIMARY KEY (pk, ck))");
            disableCompaction();
            writeCollections(0, false);
            flush();
            execute("ALTER TABLE %s DROP gone");
            execute("ALTER TABLE %s ADD gone map<text, text>");
            writeCollections(1, true);
            flush();
            deleteFromCollections();
            flush();

            List<ReadCommand> commands = new ArrayList<>();
            for (String selection : List.of("m['key1'], m['key250']", "m['key1'..'key2'], v", "v", "s['element 3'], sm['key1']", "m[..'key3']", "*"))
                for (String restriction : List.of(" WHERE pk = 1", " WHERE pk = 1 AND ck IN (3, 9, 36, 47, 50, 51)", " WHERE pk = 1 ORDER BY ck DESC", " WHERE pk = 0", ""))
                    commands.add(parseReadCommand("SELECT " + selection + " FROM %s" + restriction));
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            List<ByteBuffer> expected = digests(commands);
            DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
            assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, cfs.sstablesRewrite(false, Long.MAX_VALUE, false, 1));
            for (SSTableReader sstable : cfs.getLiveSSTables())
                assertEquals(TrieTableFormat.NAME, sstable.descriptor.getFormat().name());
            assertEquals(3, cfs.getLiveSSTables().size());
            assertEquals(expected, digests(commands));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        }
    }

    /// Negative NaNs are before all numbers in a trie, although all NaNs are equal and after the numbers for the types.
    /// They are merged and selected as they are with other formats.
    @Test
    public void testCollectionsWithNaNs() throws Throwable
    {
        List<ByteBuffer> floats = List.of(ByteBufferUtil.bytes(0xffc00000), ByteBufferUtil.bytes(0xffc00001),
                                          ByteBufferUtil.bytes(0x7fc00000), ByteBufferUtil.bytes(0x7fc00001));
        List<ByteBuffer> doubles = List.of(ByteBufferUtil.bytes(0xfff8000000000000L), ByteBufferUtil.bytes(0xfff8000000000001L),
                                           ByteBufferUtil.bytes(0x7ff8000000000000L), ByteBufferUtil.bytes(0x7ff8000000000001L));
        // The values decide between the two newest. Set elements have none, so each of those has a timestamp of its own.
        long[] timestamps = { 201, 203, 203, 202 };
        assertReadsDoNotDependOnFormat(
            "m map<float, text>, s set<double>, t map<frozen<tuple<int, float>>, text>",
            (pk, ck, size) ->
            {
                for (int i = 0; i < size; i++)
                    execute("UPDATE %s USING TIMESTAMP 200 SET m[?] = ?, s = s + ?, t[?] = ? WHERE pk = ? AND ck = ?",
                            (float) i, "value " + i, set((double) i), tuple(1, (float) i), "value " + i, pk, ck);
                for (int i = 0; i < timestamps.length; i++)
                {
                    execute("UPDATE %s USING TIMESTAMP ? SET m[?] = ?, t[?] = ? WHERE pk = ? AND ck = ?",
                            timestamps[i], floats.get(i), "NaN " + i, TupleType.buildValue(ByteBufferUtil.bytes(1), floats.get(i)), "NaN " + i, pk, ck);
                    execute("UPDATE %s USING TIMESTAMP ? SET s = s + ? WHERE pk = ? AND ck = ?",
                            210L - i, CollectionSerializer.pack(List.of(doubles.get(i)), 1), pk, ck);
                }
            },
            List.of("m[1.0]", "m[NaN]", "m[0.5..]", "m[..1.0], v", "s[1.0]", "s[NaN]", "t[(1, 1.0)]", "t[(1, NaN)], m"),
            "m[1.0], m[NaN], s[1.0], s[NaN], t[(1, 1.0)], t[(1, NaN)]",
            row("value 1", "NaN 2", 1.0, Double.NaN, "value 1", "NaN 2"));
    }

    /// A null and an empty last component of a tuple have different paths in a trie, but are both read as null.
    @Test
    public void testCollectionsWithEmptyTupleComponents() throws Throwable
    {
        ByteBuffer one = ByteBufferUtil.bytes(1);
        ByteBuffer withNull = TupleType.buildValue(one, null);
        ByteBuffer withEmpty = TupleType.buildValue(one, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        assertReadsDoNotDependOnFormat(
            "m map<frozen<tuple<int, int>>, text>, n map<frozen<tuple<frozen<tuple<int, int>>, int>>, text>",
            (pk, ck, size) ->
            {
                for (int i = 0; i < size; i++)
                    execute("UPDATE %s USING TIMESTAMP 200 SET m[?] = ?, n[?] = ? WHERE pk = ? AND ck = ?",
                            tuple(1, i), "value " + i, tuple(tuple(1, i), 1), "value " + i, pk, ck);
                execute("UPDATE %s USING TIMESTAMP 202 SET m[?] = 'null', n[?] = 'null, 2' WHERE pk = ? AND ck = ?",
                        withNull, TupleType.buildValue(withNull, ByteBufferUtil.bytes(2)), pk, ck);
                // This is after the one above in a trie, and before it once both are read.
                execute("UPDATE %s USING TIMESTAMP 201 SET m[?] = 'empty', n[?] = 'empty, 1' WHERE pk = ? AND ck = ?",
                        withEmpty, TupleType.buildValue(withEmpty, one), pk, ck);
            },
            List.of("m", "m[(1, null)]", "m[(1, 1)]", "n[((1, null), 1)]", "n[((1, null), 2)]", "n[((1, 1), 1)], v"),
            "m[(1, null)], m[(1, 1)], n[((1, null), 1)], n[((1, null), 2)], n[((1, 1), 1)]",
            row("null", "value 1", "empty, 1", "null, 2", "value 1"));
    }

    private interface RowWriter
    {
        void write(int pk, int ck, int size) throws Throwable;
    }

    /// Writes four rows to a table with BTI and one with trie sstables, and checks that the default read path gives the same
    /// for both, before and after a flush.
    ///
    /// @param writer      writes the collections in `columns` of a row, with `size` elements and some more. In one of the rows of
    ///                    each partition that is more than collections with other types of elements can have if they are packed.
    /// @param selections  what digests are compared for, besides whole rows
    /// @param elements    a selection that gives `expectedRow` for each row
    private void assertReadsDoNotDependOnFormat(String columns, RowWriter writer, List<String> selections, String elements, Object[] expectedRow) throws Throwable
    {
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        List<ByteBuffer> expected = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (pk int, ck int, " + columns + ", v int, sm map<float, text> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            for (int pk = 1; pk <= 2; pk++)
            {
                for (int ck = 0; ck < 2; ck++)
                {
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 1) USING TIMESTAMP 100", pk, ck);
                    writer.write(pk, ck, ck == 0 ? 3 : PACKED_SIZE / Double.BYTES);
                }
                execute("UPDATE %s USING TIMESTAMP 200 SET sm[?] = 'NaN', sm[?] = 'number' WHERE pk = ?", ByteBufferUtil.bytes(0xffc00000), 1.0f, pk);
            }
            // Rows of partitions with deletions are built in another way.
            execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 2 AND ck = 5");

            List<String> allSelections = new ArrayList<>(selections);
            allSelections.addAll(List.of("*", "v", "sm[1.0]"));
            List<ReadCommand> commands = new ArrayList<>();
            for (String selection : allSelections)
                for (String restriction : List.of("", " WHERE pk = 1", " WHERE pk = 2", " WHERE pk = 1 AND ck = 1", " WHERE pk = 1 ORDER BY ck DESC", " WHERE pk = 2 ORDER BY ck DESC"))
                    commands.add(parseReadCommand("SELECT " + selection + " FROM %s" + restriction));

            for (boolean isFlushed : new boolean[]{ false, true })
            {
                if (isFlushed)
                    flush();
                List<ByteBuffer> digests = digests(commands);
                if (expected.isEmpty())
                    expected.addAll(digests);
                for (int i = 0; i < digests.size(); i++)
                    assertEquals(format.name() + " flushed=" + isFlushed + ' ' + commands.get(i), expected.get(i), digests.get(i));
                for (int pk = 1; pk <= 2; pk++)
                {
                    assertRows(execute("SELECT sm[1.0], sm[NaN] FROM %s WHERE pk = ? LIMIT 1", pk), row("number", "NaN"));
                    for (String order : List.of("ASC", "DESC"))
                        assertRows(execute("SELECT " + elements + " FROM %s WHERE pk = ? ORDER BY ck " + order, pk), expectedRow, expectedRow);
                }
            }
        }
    }

    /// Values above max_value_size only fail the reads that select them.
    @Test
    public void testReadsNextToValuesAboveMaxValueSize() throws Throwable
    {
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        createTable("CREATE TABLE %s (pk int, ck int, a blob, m map<int, blob>, z text, PRIMARY KEY (pk, ck))");
        int maxValueSize = 1 << 20;
        ByteBuffer small = ByteBufferUtil.bytes(1);
        ByteBuffer large = ByteBuffer.allocate(maxValueSize + 1);
        execute("INSERT INTO %s (pk, ck, a, m, z) VALUES (1, 1, ?, ?, 'z1')", large, map(1, small, 2, small));
        execute("INSERT INTO %s (pk, ck, a, m, z) VALUES (1, 2, ?, ?, 'z2')", small, map(1, large, 2, small));
        flush();

        int savedMaxValueSize = DatabaseDescriptor.getMaxValueSize();
        DatabaseDescriptor.setMaxValueSize(maxValueSize);
        try
        {
            for (String restriction : List.of("", " WHERE pk = 1", " WHERE pk = 1 AND ck IN (1, 2)"))
            {
                assertRows(execute("SELECT ck, m[2], z FROM %s" + restriction), row(1, small, "z1"), row(2, small, "z2"));
                assertRows(execute("SELECT z FROM %s" + restriction), row("z1"), row("z2"));
                for (String selection : List.of("a", "m[1]", "*"))
                {
                    Assertions.assertThatThrownBy(() -> execute("SELECT " + selection + " FROM %s" + restriction))
                              .as(selection + restriction)
                              .isInstanceOf(CorruptSSTableException.class)
                              .hasStackTraceContaining("exceeds max_value_size");
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(savedMaxValueSize);
        }
    }

    private static List<ByteBuffer> digests(List<ReadCommand> commands)
    {
        List<ByteBuffer> digests = new ArrayList<>();
        for (ReadCommand command : commands)
        {
            try (ReadExecutionController controller = command.executionController();
                 UnfilteredPartitionIterator partitions = command.executeLocally(controller))
            {
                digests.add(command.createResponse(partitions, controller.getRepairedDataInfo()).digest(command));
            }
        }
        return digests;
    }

    /// Writes 48 rows with every combination of one of three kinds of liveness and four sizes in two sstables.
    private void writeCollections(int sstable, boolean isAdded) throws Throwable
    {
        int[] sizes = { 0, 2, 36, 400 };
        long timestamp = 1000 * (sstable + 1);
        for (int ck = 0; ck < 48; ck++)
        {
            int size = sizes[(sstable == 0 ? ck / 3 : ck / 12) % 4];
            Map<String, String> m = new HashMap<>();
            Set<String> s = new HashSet<>();
            List<String> l = new ArrayList<>();
            for (int i = 0; i < size; i++)
            {
                // empty keys and values, a value longer than a chunk, and keys of both sstables
                int key = sstable * size / 2 + i;
                m.put(key == 0 ? "" : "key" + key, key % 7 == 1 ? "" : key == 250 ? "value".repeat(8000) : "value " + key + " of " + sstable);
                s.add(key == 1 ? "" : "element " + key);
                l.add(i == 1 ? "" : sstable + " item " + i);
            }
            // expiring elements in live rows, and the other way round
            boolean isExpiring = ck % 3 == (sstable == 0 ? 1 : 0);
            String using = " USING TIMESTAMP " + timestamp + (isExpiring ? " AND TTL " + (100000 + ck) : "") + " ";
            if (isAdded && ck % 2 == 0)
                execute("UPDATE %s" + using + "SET m = m + ?, s = s + ?, l = l + ?, u.a = ?, u.b = ? WHERE pk = 1 AND ck = ?", m, s, l, ck, null, ck);
            else if (ck % 3 == 2)
                execute("UPDATE %s" + using + "SET m = ?, s = ?, l = ?, u = {a: ?, b: '', c: null}, v = ? WHERE pk = 1 AND ck = ?", m, s, l, ck, size == 2 ? null : "v", ck);
            else
                execute("INSERT INTO %s (pk, ck, m, s, l, u, v) VALUES (1, ?, ?, ?, ?, {a: null, b: ?, c: 0x01}, ?)" + using, ck, m, s, l, "b" + ck, null);
            if (sstable == 0)
                execute("UPDATE %s USING TIMESTAMP ? SET gone = ? WHERE pk = 1 AND ck = ?", timestamp, m, ck);
            if (ck < 16)
                execute("UPDATE %s USING TIMESTAMP ? SET sm = sm + ? WHERE pk = ?", timestamp, m, ck % 4);
        }
    }

    private void deleteFromCollections() throws Throwable
    {
        for (int ck = 0; ck < 48; ck++)
        {
            switch (ck % 5)
            {
                case 0:
                    execute("DELETE m['key1'], m[''], s['element 3'], s[''], u.b FROM %s USING TIMESTAMP 3000 WHERE pk = 1 AND ck = ?", ck);
                    break;
                case 1:
                    // older than the second sstable
                    execute("DELETE m['key1'], m['key300'], s FROM %s USING TIMESTAMP 1500 WHERE pk = 1 AND ck = ?", ck);
                    break;
                case 2:
                    execute("UPDATE %s USING TIMESTAMP 3000 SET m = {}, s = null, l = [], u = null WHERE pk = 1 AND ck = ?", ck);
                    break;
                case 3:
                    execute("DELETE FROM %s USING TIMESTAMP 1500 WHERE pk = 1 AND ck = ?", ck);
                    break;
                default:
                    break;
            }
        }
        execute("DELETE FROM %s USING TIMESTAMP 1999 WHERE pk = 1 AND ck > 20 AND ck < 24");
        // rows that only exist because of one element
        execute("UPDATE %s USING TIMESTAMP 1000 SET m['key1'] = null, m['key2'] = 'alive' WHERE pk = 1 AND ck = 50");
        execute("UPDATE %s USING TIMESTAMP 1000 SET s = s + {'alive'}, v = null WHERE pk = 1 AND ck = 51");
        execute("UPDATE %s USING TIMESTAMP 1000 SET m['key1'] = null WHERE pk = 1 AND ck = 52");
        execute("DELETE sm['key1'] FROM %s USING TIMESTAMP 3000 WHERE pk = 0");
        execute("DELETE sm FROM %s USING TIMESTAMP 3000 WHERE pk = 1");
        execute("DELETE m, l FROM %s USING TIMESTAMP 3000 WHERE pk = 1 AND ck = 100");
    }

    private List<List<Object>> readCollections() throws Throwable
    {
        List<List<Object>> read = new ArrayList<>();
        for (String selection : List.of("*", "ck, m", "ck, gone, v", "ck, m['key1'], m[''], m['key250']", "ck, m['key1'..'key2']", "ck, s['element 1'], s['']",
                                        "ck, l, u", "ck, u.b, u.c", "ck, sm['key1']", "sm", "ck, v", "v, m['key3'..'key5'], u.a",
                                        "ck, m[..'key2'], m['key38'..]", "ck, m['none'], gone['key3']", "ck, s['element 3'..'element 39'], sm['key2'..]",
                                        "ck, m['key2'], writetime(m['key2'])", "ck"))
        {
            for (String restriction : List.of("pk = 1", "pk = 1 AND ck = 47", "pk = 1 AND ck >= 13 AND ck < 40 ORDER BY ck DESC", "pk IN (0, 2, 3)",
                                              "pk = 1 ORDER BY ck DESC LIMIT 7", "pk = 1 AND ck IN (0, 9, 36, 45, 50, 51, 52, 100)"))
            {
                List<Object> rows = new ArrayList<>();
                rows.add(selection + " WHERE " + restriction);
                for (Row row : executeNet("SELECT " + selection + " FROM %s WHERE " + restriction))
                {
                    List<Object> values = new ArrayList<>();
                    for (int i = 0; i < row.getColumnDefinitions().size(); i++)
                        values.add(row.getColumnDefinitions().getName(i) + '=' + row.getObject(i));
                    Collections.sort(values, Comparator.comparing(Object::toString));
                    rows.add(values);
                }
                read.add(rows);
            }
        }
        return read;
    }
}
