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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import com.datastax.driver.core.PreparedStatement;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.CacheService;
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

    @After
    public void resetFlags()
    {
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
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");

        PageSize subPageSize = DatabaseDescriptor.getAggregationSubPageSize();
        DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1024));
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        try
        {
            beforeAndAfterFlush(() -> {
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1"), row(100L));
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 1 AND ck >= 50"), row(50L));
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 2"), row(1L));
                assertRowsNet(executeNet("SELECT count(*) FROM %s WHERE pk = 3"), row(0L));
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
}
