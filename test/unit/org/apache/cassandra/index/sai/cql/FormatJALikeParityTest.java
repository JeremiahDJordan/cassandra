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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Differential CQL parity tests comparing SAI {@code LIKE} queries across format JA (uncompressed,
 * LZ4, Zstd), format GA, mixed GA+JA SSTables with live memtable mutations, and unindexed tables
 * evaluated with {@code ALLOW FILTERING}. {@link FormatJALikeParityNetworkStorageTest} runs them without mapped files.
 */
public class FormatJALikeParityTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void saveDefaults()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void restoreDefaults()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
        ChunksInUse.assertNone();
    }

    @Test
    public void testDifferentialLikeParityAcrossGAJAMixedAndMemtable() throws Throwable
    {
        List<RowData> batch1 = buildBatch1();
        List<RowData> batch2 = buildBatch2();
        List<RowData> memtableMutations = buildMemtableMutations();

        String unindexed = createTable("CREATE TABLE %s (pk int, ck text, v text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        populateUnindexed(unindexed, batch1, batch2, memtableMutations);

        String gaTable = createAndPopulateTable(Version.GA, null, batch1, batch2, memtableMutations, false);
        String jaUncomp = createAndPopulateTable(Version.JA, null, batch1, batch2, memtableMutations, false);
        String jaLz4 = createAndPopulateTable(Version.JA, "{\"class\": \"LZ4Compressor\"}", batch1, batch2, memtableMutations, false);
        String jaZstd = createAndPopulateTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}", batch1, batch2, memtableMutations, false);
        String mixedGaJa = createAndPopulateTable(Version.GA, null, batch1, batch2, memtableMutations, true);

        // Verify mixed table actually has both GA and JA SSTable index components alongside memtable data.
        ColumnFamilyStore mixedCfs = getCurrentColumnFamilyStore();
        String vIdxName = mixedCfs.indexManager.listIndexes().stream()
                                               .map(i -> i.getIndexMetadata().name)
                                               .filter(n -> n.contains("_v_"))
                                               .findFirst()
                                               .orElseThrow(AssertionError::new);
        int gaSSTables = 0;
        int jaSSTables = 0;
        for (SSTableReader sstable : mixedCfs.getLiveSSTables())
        {
            ComponentsBuildId build = SSTableIndexComponentsState.of(sstable).perIndexBuild(vIdxName);
            assertThat(build).isNotNull();
            if (build.version().equals(Version.GA))
                gaSSTables++;
            else if (build.version().equals(Version.JA))
                jaSSTables++;
        }
        assertThat(gaSSTables).isGreaterThan(0);
        assertThat(jaSSTables).isGreaterThan(0);

        String[] unorderedHits = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v LIKE 'https://tenant-01.example.com/%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%item-0042'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%proj-02%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'a_b%%c_d'",
            "SELECT pk, ck FROM %s WHERE v LIKE '_'",
            "SELECT pk, ck FROM %s WHERE v LIKE '__'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%_%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'exact-shared-term'",
            "SELECT pk, ck FROM %s WHERE v LIKE '日_本'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%😀%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'caf_'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'esc!_%%' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%!%%%%' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'esc!!_' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%a.b*c+d?%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%[x](y)%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'mem_updated_%%'",
            "SELECT pk, ck FROM %s WHERE ck LIKE '%%_003_'",
            "SELECT pk, ck FROM %s WHERE ck LIKE 'ck_02%%'",
            "SELECT pk, ck FROM %s WHERE ck LIKE '%%_015%%'"
        };

        String[] orderedHits = new String[]
        {
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'https://tenant-02.example.com/%%' ORDER BY v ASC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'https://tenant-02.example.com/%%' ORDER BY v DESC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%proj-01%%' ORDER BY v ASC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%proj-01%%' ORDER BY v DESC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%item-005_' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%item-005_' ORDER BY v DESC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'a_b%%c_d' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'a_b%%c_d' ORDER BY v DESC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '_' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '_' ORDER BY v DESC LIMIT 10"
        };

        String[] misses = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v LIKE '%%definitely-missing%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'zzz_absent_%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'deleted-only-marker%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%overwritten-old-marker%%'"
        };

        String[] indexedTables = new String[]{ gaTable, jaUncomp, jaLz4, jaZstd, mixedGaJa };
        assertUnorderedParityAgainstUnindexed(unindexed, indexedTables, unorderedHits, misses);
        assertOrderedParityAgainstGA(gaTable, new String[]{ jaUncomp, jaLz4, jaZstd, mixedGaJa }, orderedHits);

        // Compact mixed GA+JA+memtable to JA and re-verify full parity.
        SAIUtil.setCurrentVersion(Version.JA);
        FormatJAParityTest.compactWithMode(this, savedMode);
        assertUnorderedParityAgainstUnindexed(unindexed, new String[]{ mixedGaJa }, unorderedHits, misses);
        assertOrderedParityAgainstGA(gaTable, new String[]{ mixedGaJa }, orderedHits);
    }

    @Test
    public void testLargeExplodingEmptyAndDeepPrefixPatternsOnJA() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String jaUncomp = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String jaZstd = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");

        String[] tables = new String[]{ unindexed, jaUncomp, jaZstd };
        Random rng = new Random(4242L);
        String[] alpha = new String[]{ "a", "b", "c", "é", "日" };
        for (int pk = 0; pk < 600; pk++)
        {
            StringBuilder sb = new StringBuilder();
            int len = 10 + rng.nextInt(10);
            for (int i = 0; i < len; i++)
                sb.append(alpha[rng.nextInt(alpha.length)]);
            String val = sb.toString();
            for (String t : tables)
                execute("INSERT INTO " + KEYSPACE + '.' + t + " (pk, v) VALUES (?, ?)", pk, val);
        }

        // Deep shared prefix (>4 KiB) across multiple leaf blocks exercises iterative upper-trie traversal.
        String longPrefix = "p".repeat(4200);
        for (int i = 0; i < 60; i++)
        {
            int pk = 1000 + i;
            String val = longPrefix + String.format("_%03d_%s", i, (i % 5 == 0) ? "deephit" : "deepmiss");
            for (String t : tables)
                execute("INSERT INTO " + KEYSPACE + '.' + t + " (pk, v) VALUES (?, ?)", pk, val);
        }

        flush(KEYSPACE, jaUncomp);
        flush(KEYSPACE, jaZstd);

        // Large ~80k-state DFA exceeds DfaLiveTable cache cap and uses sequential fallback safely.
        String largePattern = "%a" + "_".repeat(10) + "b%";
        Object[][] expectedLarge = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", largePattern));
        assertThat(expectedLarge).isNotEmpty();
        for (String ja : new String[]{ jaUncomp, jaZstd })
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", largePattern), expectedLarge);

        // Deep-prefix suffix and infix patterns must match ALLOW FILTERING without stack overflow.
        for (String pat : new String[]{ "%deephit", "%_025_deephit", "p%030_deephit" })
        {
            Object[][] expectedDeep = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", pat));
            assertThat(expectedDeep).as(pat).isNotEmpty();
            for (String ja : new String[]{ jaUncomp, jaZstd })
                assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", pat), expectedDeep);
        }

        // Exploding automaton and empty patterns are rejected cleanly at the coordinator.
        String exploding = "%a" + "_".repeat(12) + "b%";
        for (String ja : new String[]{ jaUncomp, jaZstd })
        {
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", exploding))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageStartingWith("Invalid pattern for LIKE '<term>' restriction on column v: ");
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE '%%'"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("LIKE value can't be empty");
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ''"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("LIKE value can't be empty");
        }
    }

    @Test
    public void testLikeOverManyPages() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);

        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String jaUncomp = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String jaZstd = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");

        // Write enough distinct terms across many 4 KiB pages so uncompressed blocks straddle page boundaries.
        for (int i = 0; i < 1500; i++)
        {
            String val = String.format("blk_%02d/seg_%02d/term_%04d_%s", i % 17, (i / 17) % 11, i, (i % 9 == 0) ? "tail" : "body");
            execute("INSERT INTO " + KEYSPACE + '.' + unindexed + " (pk, v) VALUES (?, ?)", i, val);
            execute("INSERT INTO " + KEYSPACE + '.' + jaUncomp + " (pk, v) VALUES (?, ?)", i, val);
            execute("INSERT INTO " + KEYSPACE + '.' + jaZstd + " (pk, v) VALUES (?, ?)", i, val);
        }
        flush(KEYSPACE, jaUncomp);
        flush(KEYSPACE, jaZstd);
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();

        String[] patterns = new String[]
        {
            "blk_05/%",
            "%_tail",
            "%/seg_03/%",
            "blk_0_/seg_0_/term_01__%_tail"
        };
        for (String pat : patterns)
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", pat));
            assertThat(expected).as(pat).isNotEmpty();
            for (String ja : new String[]{ jaUncomp, jaZstd })
            {
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", pat), expected);
            }
        }

        for (String order : new String[]{ "ASC", "DESC" })
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            Object[][] expected = getRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + jaUncomp + " WHERE v LIKE '%%_tail' ORDER BY v " + order + " LIMIT 25"));
            assertThat(expected).hasDimensions(25, 2);
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            assertRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + jaZstd + " WHERE v LIKE '%%_tail' ORDER BY v " + order + " LIMIT 25"), expected);
        }
    }

    private void assertUnorderedParityAgainstUnindexed(String unindexed,
                                                       String[] indexedTables,
                                                       String[] hits,
                                                       String[] misses) throws Throwable
    {
        for (String q : hits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + unindexed) + " ALLOW FILTERING"));
            assertThat(expected.length).as("Expected non-empty ALLOW FILTERING hit for: %s", q).isGreaterThan(0);
            for (String tbl : indexedTables)
                assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + tbl)), expected);
        }
        for (String q : misses)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + unindexed) + " ALLOW FILTERING"));
            assertThat(expected).as("Expected empty ALLOW FILTERING miss for: %s", q).isEmpty();
            for (String tbl : indexedTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + tbl)));
        }
    }

    private void assertOrderedParityAgainstGA(String gaTable, String[] jaTables, String[] orderedHits) throws Throwable
    {
        for (String q : orderedHits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Expected non-empty ordered hit for: %s", q).isGreaterThan(0);
            for (String tbl : jaTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + tbl)), expected);
        }
    }

    private String createAndPopulateTable(Version initialVersion,
                                          String compressionJson,
                                          List<RowData> batch1,
                                          List<RowData> batch2,
                                          List<RowData> memtableMutations,
                                          boolean switchToJAAfterBatch1) throws Throwable
    {
        SAIUtil.setCurrentVersion(initialVersion);
        String table = createTable("CREATE TABLE %s (pk int, ck text, v text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        String opts = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + opts);
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'" + opts);

        applyRows(table, batch1);
        flush();

        if (switchToJAAfterBatch1)
            SAIUtil.setCurrentVersion(Version.JA);

        applyRows(table, batch2);
        flush();

        applyRows(table, memtableMutations);
        return table;
    }

    private void populateUnindexed(String table, List<RowData> batch1, List<RowData> batch2, List<RowData> memtableMutations)
    {
        applyRows(table, batch1);
        applyRows(table, batch2);
        applyRows(table, memtableMutations);
    }

    private void applyRows(String table, List<RowData> rows)
    {
        for (RowData r : rows)
        {
            if (r.delete)
                execute("DELETE FROM " + KEYSPACE + '.' + table + " WHERE pk = ? AND ck = ?", r.pk, r.ck);
            else
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (pk, ck, v) VALUES (?, ?, ?)", r.pk, r.ck, r.v);
        }
    }

    private static List<RowData> buildBatch1()
    {
        List<RowData> rows = new ArrayList<>();
        for (int i = 0; i < 160; i++)
        {
            String url = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i % 5, (i / 5) % 4, i);
            rows.add(RowData.insert(i % 20, String.format("ck_%04d", i), url));
        }
        // Single-char, empty string, multi-byte UTF-8, escape literals, regex metachars, wildcard patterns.
        rows.add(RowData.insert(50, "ck_s0", ""));
        rows.add(RowData.insert(50, "ck_s1", "x"));
        rows.add(RowData.insert(50, "ck_s2", "é"));
        rows.add(RowData.insert(50, "ck_s3", "😀"));
        rows.add(RowData.insert(50, "ck_s4", "ab"));
        rows.add(RowData.insert(50, "ck_s5", "日_本"));
        rows.add(RowData.insert(50, "ck_s6", "日x本"));
        rows.add(RowData.insert(50, "ck_s7", "café"));
        rows.add(RowData.insert(50, "ck_s8", "hello😀world"));
        rows.add(RowData.insert(50, "ck_s9", "a1b_mid_c2d"));
        rows.add(RowData.insert(50, "ck_s10", "a😀bc日d"));
        rows.add(RowData.insert(50, "ck_s11", "esc_prefix_1"));
        rows.add(RowData.insert(50, "ck_s12", "has_%_percent"));
        rows.add(RowData.insert(50, "ck_s13", "esc!q"));
        rows.add(RowData.insert(50, "ck_s14", "pre_a.b*c+d?_post"));
        rows.add(RowData.insert(50, "ck_s15", "meta_[x](y)_end"));
        // Rows to be overwritten or deleted in batch2 / memtable.
        rows.add(RowData.insert(60, "ck_del1", "deleted-only-marker-1"));
        rows.add(RowData.insert(60, "ck_ovr1", "overwritten-old-marker-1"));
        return rows;
    }

    private static List<RowData> buildBatch2()
    {
        List<RowData> rows = new ArrayList<>();
        for (int i = 160; i < 320; i++)
        {
            String url = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i % 5, (i / 5) % 4, i);
            rows.add(RowData.insert(i % 20, String.format("ck_%04d", i), url));
        }
        // Force external posting list (> MAX_INLINE_ROWS) for a shared term.
        for (int i = 0; i < V10PostingsWriter.MAX_INLINE_ROWS + 25; i++)
            rows.add(RowData.insert(100 + (i / 10), String.format("ck_ext_%04d", i), "exact-shared-term"));
        rows.add(RowData.insert(51, "ck_s16", "aXb---cYd"));
        rows.add(RowData.insert(51, "ck_s17", "日😀本"));
        rows.add(RowData.insert(51, "ck_s18", "cafe"));
        rows.add(RowData.insert(51, "ck_s19", "esc_prefix_2"));
        rows.add(RowData.insert(60, "ck_del2", "deleted-only-marker-2"));
        rows.add(RowData.insert(60, "ck_ovr2", "overwritten-old-marker-2"));
        return rows;
    }

    private static List<RowData> buildMemtableMutations()
    {
        List<RowData> rows = new ArrayList<>();
        rows.add(RowData.delete(60, "ck_del1"));
        rows.add(RowData.delete(60, "ck_del2"));
        rows.add(RowData.insert(60, "ck_ovr1", "mem_updated_1"));
        rows.add(RowData.insert(60, "ck_ovr2", "mem_updated_2"));
        rows.add(RowData.insert(61, "ck_mem1", "a9b_mem_c8d"));
        rows.add(RowData.insert(61, "ck_mem2", "mem_😀_tail"));
        rows.add(RowData.insert(61, "ck_mem3", "z"));
        rows.add(RowData.insert(61, "ck_mem4", ""));
        return rows;
    }

    private static final class RowData
    {
        final int pk;
        final String ck;
        final String v;
        final boolean delete;

        private RowData(int pk, String ck, String v, boolean delete)
        {
            this.pk = pk;
            this.ck = ck;
            this.v = v;
            this.delete = delete;
        }

        static RowData insert(int pk, String ck, String v)
        {
            return new RowData(pk, ck, v, false);
        }

        static RowData delete(int pk, String ck)
        {
            return new RowData(pk, ck, null, true);
        }
    }
}
