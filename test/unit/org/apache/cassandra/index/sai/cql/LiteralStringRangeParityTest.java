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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Differential CQL parity tests for SAI literal string range queries comparing indexed tables
 * (memtable, GA SSTables, JA SSTables, mixed GA+JA SSTables, and JA block compression) against
 * an unindexed {@code ALLOW FILTERING} table across inserts, updates, deletes, and {@code ORDER BY}.
 */
public class LiteralStringRangeParityTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    @Test
    public void testMixedGAAndJAMemtableRangeParityWithUpdatesAndDeletes() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);

        String indexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, a ascii)");
        disableCompaction();
        String textIdx = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, a ascii)");

        // Initial dataset covering empty strings, prefix chains, zero bytes, ASCII case, and multi-byte UTF-8.
        Object[][] initialRows = new Object[][]
        {
            { 1, "", "" },
            { 2, "\0", "A" },
            { 3, "A", "AA" },
            { 4, "Z", "AB" },
            { 5, "a", "a" },
            { 6, "a\0", "aa" },
            { 7, "a\0\0", "ab" },
            { 8, "aa", "abc" },
            { 9, "ab", "b" },
            { 10, "abc", "c" },
            { 11, "b", "d" },
            { 12, "ba", "f" },
            { 13, "c", "g" },
            { 14, "f", "m" },
            { 15, "m", "ma" },
            { 16, "ma", "z" },
            { 17, "z", "zz" },
            { 18, "É", "M" },
            { 19, "é", "N" },
            { 20, "ß", "O" },
            { 21, "日本", "P" },
            { 22, "😀", "Z" },
            { 23, "d", "e" },
            { 24, "e", "h" },
            { 25, "k", "k" }
        };
        for (Object[] r : initialRows)
            applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", r[0], r[1], r[2]);

        // Phase 1: memtable-only with in-memtable updates and deletes.
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "h", "i", 23);
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "", "a", 24);
        applyBoth(indexed, unindexed, "DELETE FROM %s WHERE pk = ?", 25);
        assertRangeParity(indexed, unindexed);

        // Phase 2: flush GA SSTable, switch to JA, and shadow GA rows from memtable.
        flush(KEYSPACE, indexed, unindexed);
        assertSSTableVersions(indexed, textIdx, 1, 0);

        SAIUtil.setCurrentVersion(Version.JA);
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "x", "x", 13);   // move 'c' out of ('b', 'm']
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "g", "j", 17);   // move 'z' into ('b', 'm']
        applyBoth(indexed, unindexed, "UPDATE %s SET v = null WHERE pk = ?", 14);                 // null cell in GA row
        applyBoth(indexed, unindexed, "DELETE FROM %s WHERE pk = ?", 10);                         // delete GA row ('abc')
        applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", 26, "ab", "ab");
        applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", 27, "j", "l");
        applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", 28, "日本語", "Q");
        assertRangeParity(indexed, unindexed);

        // Phase 3: flush JA SSTable so both GA and JA SSTables coexist in the same table.
        flush(KEYSPACE, indexed, unindexed);
        assertSSTableVersions(indexed, textIdx, 1, 1);
        assertRangeParity(indexed, unindexed);

        // Phase 4: live memtable updates and deletes shadowing both GA and JA SSTables simultaneously.
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "l", "m", 4);    // shadow GA row ('Z' -> 'l')
        applyBoth(indexed, unindexed, "UPDATE %s SET v = ?, a = ? WHERE pk = ?", "a", "a", 27);   // shadow JA row ('j' -> 'a')
        applyBoth(indexed, unindexed, "DELETE FROM %s WHERE pk = ?", 9);                          // delete GA row ('ab')
        applyBoth(indexed, unindexed, "DELETE FROM %s WHERE pk = ?", 26);                         // delete JA row ('ab')
        applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", 29, "ab", "ab");
        applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v, a) VALUES (?, ?, ?)", 30, "", "");
        assertSSTableVersions(indexed, textIdx, 1, 1);
        assertRangeParity(indexed, unindexed);

        // Phase 5: compact mixed GA + JA + memtable into a single JA SSTable.
        getColumnFamilyStore(KEYSPACE, indexed).enableAutoCompaction();
        flush(KEYSPACE, indexed, unindexed);
        compactTable(indexed);
        assertSSTableVersions(indexed, textIdx, 0, 1);
        assertRangeParity(indexed, unindexed);
    }

    @Test
    public void testMultiBlockJACompressedAndUncompressedParity() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);

        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String jaUncomp = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String uncompIdx = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String jaLz4 = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String lz4Idx = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                                    "WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}");
        String jaZstd = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String zstdIdx = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                                     "WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");

        String[] allTables = new String[]{ unindexed, jaUncomp, jaLz4, jaZstd };
        String[] jaTables = new String[]{ jaUncomp, jaLz4, jaZstd };
        String[] jaIndexes = new String[]{ uncompIdx, lz4Idx, zstdIdx };

        // Populate >400 distinct strings with long prefixes, empty string, prefix boundaries, and UTF-8
        // so JA leaf blocks split across multiple blocks.
        String longPrefix = "https://service-prefix.example.internal/segment-";
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 0, "");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "a");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "aa");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "ab");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "abc");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 5, "b");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 6, "m");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 7, "é");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 8, "日本");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 9, "😀");

        for (int i = 10; i < 460; i++)
        {
            String value = (i % 4 == 0)
                           ? longPrefix + String.format("%04d/payload-%04d", i, i)
                           : String.format("%c_%04d_val", (char) ('a' + (i % 26)), i);
            applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", i, value);
        }
        flush(KEYSPACE, unindexed, jaUncomp, jaLz4, jaZstd);

        // Apply updates and deletes across a second flush and in live memtable.
        for (int i = 20; i < 60; i += 4)
            applyAll(allTables, "UPDATE %s SET v = ? WHERE pk = ?", String.format("g_updated_%04d", i), i);
        for (int i = 100; i < 140; i += 5)
            applyAll(allTables, "DELETE FROM %s WHERE pk = ?", i);
        flush(KEYSPACE, unindexed, jaUncomp, jaLz4, jaZstd);

        for (int i = 0; i < jaTables.length; i++)
            compactTable(jaTables[i]);

        for (int i = 0; i < jaTables.length; i++)
            assertMultiBlockJA(jaTables[i], jaIndexes[i]);

        // Add live memtable mutations on top of compacted multi-block JA SSTables.
        applyAll(allTables, "UPDATE %s SET v = ? WHERE pk = ?", "bb_mem", 5);
        applyAll(allTables, "DELETE FROM %s WHERE pk = ?", 3);
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 500, "ab");
        applyAll(allTables, "INSERT INTO %s (pk, v) VALUES (?, ?)", 501, "m_mem");

        String[] nonEmptyRanges = new String[]
        {
            "v < 'ab'",
            "v <= 'ab'",
            "v > 'b' AND v <= 'm'",
            "v >= 'a' AND v <= 'ab'",
            "v > 'a' AND v < 'abc'",
            "v >= '' AND v < 'b'",
            "v > '' AND v <= 'aa'",
            "v <= ''",
            "v >= '" + longPrefix + "0080' AND v < '" + longPrefix + "0320'",
            "v > '" + longPrefix + "0200'",
            "v > 'z'",
            "v >= 'é' AND v <= '😀'",
            "v > 'é' AND v < '😀'"
        };

        for (String where : nonEmptyRanges)
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING"));
            assertThat(expected.length).as("Expected non-empty parity rows for %s", where).isGreaterThan(0);
            for (String jaTable : jaTables)
                assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE " + where), expected);
        }

        // Empty and inverted ranges.
        for (String where : new String[]{ "v < ''", "v > '😀'", "v > 'm' AND v < 'b'", "v > 'ab' AND v < 'ab'" })
        {
            assertRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING"));
            for (String jaTable : jaTables)
                assertRows(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE " + where));
        }

        // ORDER BY ASC and DESC with bounded and open-ended ranges across multi-block JA + memtable.
        String[] orderedRanges = new String[]
        {
            "v > 'b' AND v <= 'm'",
            "v >= 'a' AND v <= 'ab'",
            "v >= '" + longPrefix + "0100' AND v <= '" + longPrefix + "0300'",
            "v >= 'é'"
        };
        for (String where : orderedRanges)
        {
            for (boolean asc : new boolean[]{ true, false })
            {
                String dir = asc ? "ASC" : "DESC";
                List<String> expectedVals = sortedValues(unindexed, where, asc, 15);
                assertThat(expectedVals).as("Expected non-empty ordered values for %s %s", where, dir).isNotEmpty();
                for (String jaTable : jaTables)
                {
                    List<String> actualVals = collectValues(execute("SELECT v FROM " + KEYSPACE + '.' + jaTable
                                                                    + " WHERE " + where + " ORDER BY v " + dir + " LIMIT 15"));
                    assertThat(actualVals).as("Ordered parity for %s (%s %s)", jaTable, where, dir)
                                          .isEqualTo(expectedVals);
                }
            }
        }
    }

    @Test
    public void testAnalyzedAndCaseInsensitiveIndexesRejectRangePushdown() throws Throwable
    {
        String[] analyzerOptions = new String[]
        {
            "{ 'case_sensitive' : 'false' }",
            "{ 'normalize' : 'true' }",
            "{ 'ascii' : 'true' }",
            "{ 'index_analyzer' : 'standard' }"
        };

        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            for (String options : analyzerOptions)
            {
                String indexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
                createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " + options);
                String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");

                Object[][] rows = new Object[][]
                {
                    { 1, "Alpha beta" },
                    { 2, "alpha beta" },
                    { 3, "Beta alpha" },
                    { 4, "Paris" },
                    { 5, "paris" },
                    { 6, "éclair" },
                    { 7, "eclair" },
                    { 8, "rome" },
                    { 9, "" }
                };
                for (Object[] r : rows)
                    applyBoth(indexed, unindexed, "INSERT INTO %s (pk, v) VALUES (?, ?)", r[0], r[1]);

                applyBoth(indexed, unindexed, "UPDATE %s SET v = ? WHERE pk = ?", "milan", 8);
                applyBoth(indexed, unindexed, "DELETE FROM %s WHERE pk = ?", 3);

                for (int pass = 0; pass < 2; pass++)
                {
                    for (String where : new String[]{ "v > 'b'", "v >= 'a' AND v <= 'm'", "v < 'p'", "v <= 'paris'" })
                    {
                        assertInvalidMessage("has an index but does not support the operators specified in the query",
                                             "SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE " + where);

                        Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING"));
                        assertThat(expected.length).as("Expected non-empty ALLOW FILTERING rows for %s (%s, %s)", where, version, options)
                                                   .isGreaterThan(0);
                        assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE " + where + " ALLOW FILTERING"),
                                                expected);
                    }
                    flush(KEYSPACE, indexed, unindexed);
                }
            }

            // Coexistence: plain index + case-insensitive index on the same column serves ranges via the plain index.
            String dual = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive' : 'true' }");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = { 'case_sensitive' : 'false', 'equals_behaviour_when_analyzed' : 'unsupported' }");
            String raw = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");

            applyBoth(dual, raw, "INSERT INTO %s (pk, v) VALUES (?, ?)", 1, "Paris");
            applyBoth(dual, raw, "INSERT INTO %s (pk, v) VALUES (?, ?)", 2, "paris");
            applyBoth(dual, raw, "INSERT INTO %s (pk, v) VALUES (?, ?)", 3, "Rome");
            applyBoth(dual, raw, "INSERT INTO %s (pk, v) VALUES (?, ?)", 4, "milan");

            for (int pass = 0; pass < 2; pass++)
            {
                for (String where : new String[]{ "v > 'b' AND v <= 'p'", "v >= 'p'", "v < 'a'" })
                {
                    Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + raw + " WHERE " + where + " ALLOW FILTERING"));
                    assertThat(expected.length).as("Expected non-empty rows for %s (%s)", where, version).isGreaterThan(0);
                    assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + dual + " WHERE " + where), expected);
                }
                flush(KEYSPACE, dual, raw);
            }
        }
    }

    private void assertRangeParity(String indexed, String unindexed) throws Throwable
    {
        String[] nonEmptyWhere = new String[]
        {
            "v < 'ab'",
            "v <= 'ab'",
            "v > 'ab'",
            "v >= 'ab'",
            "v > 'b' AND v <= 'm'",
            "v >= 'b' AND v < 'm'",
            "v >= 'a' AND v <= 'ab'",
            "v > 'a' AND v < 'ab'",
            "v >= 'aa' AND v <= 'ab'",
            "v >= 'ab' AND v <= 'ab'",
            "v >= ''",
            "v > ''",
            "v <= ''",
            "v >= 'A' AND v < 'a'",
            "v > 'z'",
            "v >= 'É' AND v <= '😀'",
            "v > 'é' AND v < '😀'",
            "a > 'b' AND a <= 'm'",
            "a >= 'a' AND a <= 'ab'",
            "a < 'a'",
            "a <= ''"
        };

        for (String where : nonEmptyWhere)
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING"));
            assertThat(expected.length).as("Expected non-empty parity rows for WHERE %s", where).isGreaterThan(0);
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE " + where), expected);
        }

        // Bound with embedded NUL byte around prefix edge cases.
        Object[][] expectedAfterNull = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v > ? AND v < ? ALLOW FILTERING", "a", "aa"));
        assertThat(expectedAfterNull.length).isGreaterThan(0);
        assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE v > ? AND v < ?", "a", "aa"), expectedAfterNull);

        Object[][] expectedUpToNull = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v <= ? ALLOW FILTERING", "a\0"));
        assertThat(expectedUpToNull.length).isGreaterThan(0);
        assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE v <= ?", "a\0"), expectedUpToNull);

        // Empty and inverted ranges.
        for (String where : new String[]{ "v < ''", "v > '😀'", "v > 'm' AND v < 'b'", "a < ''" })
        {
            assertRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING"));
            assertRows(execute("SELECT pk FROM " + KEYSPACE + '.' + indexed + " WHERE " + where));
        }

        // ORDER BY v ASC and DESC with bounded and open-ended ranges.
        for (String where : new String[]{ "v > 'b' AND v <= 'm'", "v >= 'a' AND v <= 'ab'", "v >= ''", "v > 'z'" })
        {
            for (boolean asc : new boolean[]{ true, false })
            {
                String dir = asc ? "ASC" : "DESC";
                List<String> expectedVals = sortedValues(unindexed, where, asc, 10);
                assertThat(expectedVals).as("Expected non-empty ordered values for %s %s", where, dir).isNotEmpty();
                List<String> actualVals = collectValues(execute("SELECT v FROM " + KEYSPACE + '.' + indexed
                                                                + " WHERE " + where + " ORDER BY v " + dir + " LIMIT 10"));
                assertThat(actualVals).as("Ordered parity for WHERE %s ORDER BY v %s", where, dir)
                                      .isEqualTo(expectedVals);
            }
        }
    }

    private void applyBoth(String t1, String t2, String template, Object... args) throws Throwable
    {
        execute(template.replace("%s", KEYSPACE + '.' + t1), args);
        execute(template.replace("%s", KEYSPACE + '.' + t2), args);
    }

    private void applyAll(String[] tables, String template, Object... args) throws Throwable
    {
        for (String table : tables)
            execute(template.replace("%s", KEYSPACE + '.' + table), args);
    }

    private List<String> sortedValues(String unindexedTable, String where, boolean asc, int limit) throws Throwable
    {
        List<String> values = collectValues(execute("SELECT v FROM " + KEYSPACE + '.' + unindexedTable + " WHERE " + where + " ALLOW FILTERING"));
        Comparator<String> cmp = (left, right) -> ByteBufferUtil.compareUnsigned(UTF8Type.instance.decompose(left),
                                                                                 UTF8Type.instance.decompose(right));
        values.sort(asc ? cmp : cmp.reversed());
        return values.size() <= limit ? values : values.subList(0, limit);
    }

    private static List<String> collectValues(UntypedResultSet rows)
    {
        List<String> values = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            values.add(row.getString("v"));
        return values;
    }

    private void compactTable(String table)
    {
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        try
        {
            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, table);
            cfs.forceMajorCompaction();
            waitForCompactions();
        }
        catch (Throwable t)
        {
            throw new RuntimeException(t);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    private void assertSSTableVersions(String table, String indexName, int expectedGA, int expectedJA)
    {
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, table);
        int gaCount = 0;
        int jaCount = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            ComponentsBuildId build = SSTableIndexComponentsState.of(sstable).perIndexBuild(indexName);
            assertThat(build).isNotNull();
            if (build.version().equals(Version.GA))
                gaCount++;
            else if (build.version().equals(Version.JA))
                jaCount++;
        }
        assertThat(gaCount).as("GA SSTable count for %s", table).isEqualTo(expectedGA);
        assertThat(jaCount).as("JA SSTable count for %s", table).isEqualTo(expectedJA);
    }

    private void assertMultiBlockJA(String table, String indexName) throws Exception
    {
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, table);
        StorageAttachedIndex index = (StorageAttachedIndex) cfs.indexManager.getIndexByName(indexName);
        IndexContext ctx = index.getIndexContext();
        int totalBlocks = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexDescriptor desc = IndexDescriptor.load(sstable, Collections.singleton(ctx));
            MetadataSource source = MetadataSource.loadMetadata(desc.perIndexComponents(ctx));
            List<SegmentMetadata> segments = SegmentMetadata.loadWithoutFullResolutionBounds(source, ctx);
            for (SegmentMetadata seg : segments)
            {
                SegmentMetadata.ComponentMetadata termsMeta = seg.componentMetadatas.get(IndexComponentType.TERMS_DATA);
                long len = desc.perIndexComponents(ctx).get(IndexComponentType.TERMS_DATA).file().length();
                V10SegmentMeta parsed = V10SegmentMeta.fromComponentMetadata(termsMeta, KEYSPACE, table, len, "terms");
                totalBlocks += parsed.numBlocks;
            }
        }
        assertThat(totalBlocks).as("Expected multi-block JA dictionary for %s", table).isGreaterThan(1);
    }
}
