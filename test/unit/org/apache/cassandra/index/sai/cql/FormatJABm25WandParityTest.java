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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end CQL differential parity tests comparing SAI format JA Block-Max WAND BM25 queries
 * against format GA across single-term, multi-term, skewed document lengths and term frequencies,
 * tombstone/overwrite/post-filter refill exhaustion, multi-segment merges, and compression.
 * {@link FormatJABm25WandParityNetworkStorageTest} runs them without mapped files.
 */
public class FormatJABm25WandParityTest extends SAITester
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
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    @Test
    public void testSingleAndMultiTermBm25ParityAgainstGA() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202601L);

        String gaTable = createAndPopulateBm25Table(Version.GA, null, bodies, -1L);
        String jaUncomp = createAndPopulateBm25Table(Version.JA, null, bodies, -1L);
        String jaLz4 = createAndPopulateBm25Table(Version.JA, "{\"class\": \"LZ4Compressor\"}", bodies, -1L);
        String jaZstd = createAndPopulateBm25Table(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}", bodies, -1L);

        String[] queries = new String[]
        {
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 1",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 5",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 50",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 1",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 50",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha gamma' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta gamma delta epsilon' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta gamma delta epsilon' LIMIT 50",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha rareterm' LIMIT 10"
        };

        for (String q : queries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Non-empty hit for %s", q).isGreaterThan(0);
            for (String jaTable : new String[]{ jaUncomp, jaLz4, jaZstd })
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
    }

    @Test
    public void testTombstoneOverwriteAndPostFilterRefillAgainstGA() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202602L);

        String gaTable = createAndPopulateRefillTable(Version.GA, null, bodies);
        String jaUncomp = createAndPopulateRefillTable(Version.JA, null, bodies);
        String jaLz4 = createAndPopulateRefillTable(Version.JA, "{\"class\": \"LZ4Compressor\"}", bodies);

        // Identify top-60 rows from GA before mutations so mutations force WAND to drain far past softLimit=10
        Object[][] topAlpha = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " ORDER BY body BM25 OF 'alpha' LIMIT 60"));
        Object[][] topAlphaBeta = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " ORDER BY body BM25 OF 'alpha beta' LIMIT 60"));

        Set<Integer> toDelete = new HashSet<>();
        Set<Integer> toOverwriteSstable = new HashSet<>();
        Set<Integer> toOverwriteMemtable = new HashSet<>();
        for (int i = 0; i < Math.min(25, topAlpha.length); i++)
            toDelete.add((Integer) topAlpha[i][0]);
        for (int i = 25; i < Math.min(45, topAlpha.length); i++)
            toOverwriteSstable.add((Integer) topAlpha[i][0]);
        for (int i = 45; i < Math.min(55, topAlpha.length); i++)
            toOverwriteMemtable.add((Integer) topAlpha[i][0]);
        for (int i = 0; i < Math.min(30, topAlphaBeta.length); i++)
        {
            int pk = (Integer) topAlphaBeta[i][0];
            if (!toOverwriteSstable.contains(pk) && !toOverwriteMemtable.contains(pk))
                toDelete.add(pk);
        }

        String[] allTables = new String[]{ gaTable, jaUncomp, jaLz4 };
        for (String table : allTables)
        {
            Version version = table.equals(gaTable) ? Version.GA : Version.JA;
            SAIUtil.setCurrentVersion(version);
            String fq = KEYSPACE + '.' + table;
            for (int pk : toDelete)
                execute("DELETE FROM " + fq + " WHERE pk = ?", pk);
            for (int pk : toOverwriteSstable)
                execute("UPDATE " + fq + " SET body = 'unrelated filler words only' WHERE pk = ?", pk);
            flush(KEYSPACE, table);
            assertIndexVersion(table, version);
            for (int pk : toOverwriteMemtable)
                execute("UPDATE " + fq + " SET body = 'memtable replacement without target' WHERE pk = ?", pk);
        }

        String[] refillQueries = new String[]
        {
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 25",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 25",
            "SELECT pk FROM %s WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk FROM %s WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha beta' LIMIT 10"
        };

        for (String q : refillQueries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Non-empty refill hit for %s", q).isGreaterThan(0);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)), expected);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaLz4)), expected);
        }

        // Compact and re-verify parity after tombstones/overwrites are purged
        for (String table : allTables)
        {
            Version version = table.equals(gaTable) ? Version.GA : Version.JA;
            SAIUtil.setCurrentVersion(version);
            flush(KEYSPACE, table);
            compactTableWithMode(table, savedMode);
            assertIndexVersion(table, version);
        }
        for (String q : refillQueries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).isGreaterThan(0);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)), expected);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaLz4)), expected);
        }
    }

    @Test
    public void testFilteredBm25AcrossSegmentsAndUpdates() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (bucket int, pk int, category text, price int, body text, PRIMARY KEY (bucket, pk))");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(category) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(price) USING 'StorageAttachedIndex'");

            // Equal term frequencies put the shorter documents first. The rare category selects 1% of the rows.
            for (int pk = 0; pk < 1000; pk++)
            {
                String category = pk >= 510 && pk < 520 ? "rare" : "common";
                int padding = pk < 500 ? 100 : Math.min(pk - 500, 100);
                execute("INSERT INTO %s (bucket, pk, category, price, body) VALUES (0, ?, ?, ?, ?)",
                        pk, category, pk, "alpha beta" + " filler".repeat(padding));
                if (pk == 499)
                    flush();
            }
            flush();
            SegmentBuilder.updateLastValidSegmentRowId(250L);
            FormatJAParityTest.compactWithMode(this, savedMode);
            SegmentBuilder.updateLastValidSegmentRowId(-1L);

            String rare = "category = 'rare'";
            assertFilteredBm25(rare, "alpha", row(510), row(511), row(512));
            assertFilteredBm25("price >= 505 AND price <= 507", "alpha beta", row(505), row(506), row(507));
            assertFilteredBm25(rare + " AND price >= 517 AND price <= 525", "alpha beta", row(517), row(518), row(519));
            assertFilteredBm25("category = 'absent'", "alpha");

            // The matching category and the body are in different SSTables.
            execute("UPDATE %s SET category = 'rare' WHERE bucket = 0 AND pk = 502");
            execute("UPDATE %s SET category = 'common' WHERE bucket = 0 AND pk = 513");
            for (int pk = 510; pk <= 512; pk++)
                execute("DELETE FROM %s WHERE bucket = 0 AND pk = ?", pk);
            flush();
            assertFilteredBm25(rare, "alpha", row(502), row(514), row(515));

            // Refill past stale matches in the body index while the newest changes are in memory.
            execute("UPDATE %s SET category = 'rare' WHERE bucket = 0 AND pk = 501");
            execute("UPDATE %s SET body = 'unrelated' WHERE bucket = 0 AND pk = 517");
            for (int pk = 514; pk <= 516; pk++)
                execute("DELETE FROM %s WHERE bucket = 0 AND pk = ?", pk);
            assertFilteredBm25(rare, "alpha beta", row(501), row(502), row(518));
            execute("UPDATE %s SET body = 'alpha beta' WHERE bucket = 0 AND pk = 519");
            assertFilteredBm25(rare, "alpha beta", row(519), row(501), row(502));

            // The newest body index has a single posting for each query term.
            flush();
            assertFilteredBm25(rare, "alpha", row(519), row(501), row(502));
            assertFilteredBm25(rare, "alpha beta", row(519), row(501), row(502));
        }
    }

    private void assertFilteredBm25(String predicate, String terms, Object[]... expected) throws Throwable
    {
        String query = "SELECT pk FROM %s WHERE " + predicate + " ORDER BY body BM25 OF '" + terms + "' LIMIT 3";
        assertRows(execute(query), expected);
        assertRows(execute(query + FILTER_THEN_SORT), expected);
        assertRows(execute(query + SORT_THEN_FILTER), expected);
    }

    @Test
    public void testMultiSegmentMergeRefillParityAgainstGA() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202603L);

        // Force ~6 segments per SSTable so proportionalAnnLimit shrinks per-segment limit below LIMIT 20
        String gaTable = createAndPopulateBm25Table(Version.GA, null, bodies, 400L);
        String jaTable = createAndPopulateBm25Table(Version.JA, null, bodies, 400L);

        String[] queries = new String[]
        {
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 20",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 20",
            "SELECT pk FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 20"
        };
        for (String q : queries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).isEqualTo(20);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
    }

    /**
     * Generates documents with distinct score profiles across skewed term frequencies and document lengths
     * (1-word hits up to 2,500-word docs) while keeping top-100 scores unique for unambiguous GA vs JA ordering.
     */
    private static String[] generateSkewedCorpus(int numRows, long seed)
    {
        Random rng = new Random(seed);
        String[] bodies = new String[numRows];
        String[] fillers = new String[]{ "foo", "bar", "baz", "qux", "quux", "corge", "grault", "garply", "waldo", "fred" };

        // Make top 120 rows have strictly unique descending lengths / high tf so top-K ordering has no ties
        Map<Integer, Integer> eliteRank = new HashMap<>();
        for (int r = 0; r < 120; r++)
            eliteRank.put((r * 19 + 11) % numRows, r);

        for (int i = 0; i < numRows; i++)
        {
            StringBuilder sb = new StringBuilder();
            Integer rank = eliteRank.get(i);
            if (rank != null)
            {
                if (rank == 0)
                {
                    // Single-word hit for extreme doc-length skew (1 word vs 10,000-word docs below)
                    appendWord(sb, "alpha");
                }
                else
                {
                    int alphaTf = Math.max(2, 14 - (rank / 10));
                    int betaTf = Math.max(1, 9 - (rank / 15));
                    for (int k = 0; k < alphaTf; k++)
                        appendWord(sb, "alpha");
                    for (int k = 0; k < betaTf; k++)
                        appendWord(sb, "beta");
                    appendWord(sb, "gamma");
                    appendWord(sb, "delta");
                    appendWord(sb, "epsilon");
                    if (rank < 30)
                        appendWord(sb, "rareterm");
                    int pad = rank * 3;
                    for (int p = 0; p < pad; p++)
                        appendWord(sb, fillers[p % fillers.length]);
                }
            }
            else
            {
                // Regular corpus: mix of frequent/medium terms and wide doc lengths (20 to 10,000 words)
                boolean hasAlpha = rng.nextInt(100) < 70;
                boolean hasBeta = rng.nextInt(100) < 60;
                boolean hasGamma = rng.nextInt(100) < 45;
                boolean hasDelta = rng.nextInt(100) < 35;
                boolean hasEpsilon = rng.nextInt(100) < 30;

                if (hasAlpha)
                    appendWord(sb, "alpha");
                if (hasBeta)
                    appendWord(sb, "beta");
                if (hasGamma)
                    appendWord(sb, "gamma");
                if (hasDelta)
                    appendWord(sb, "delta");
                if (hasEpsilon)
                    appendWord(sb, "epsilon");
                if (i % 50 == 0)
                    appendWord(sb, "rareterm");

                int extraLen;
                if (i % 200 == 1)
                    extraLen = 9_500 + (i % 500);
                else if (i % 97 == 0)
                    extraLen = 1_500 + (i % 1_000);
                else
                    extraLen = 20 + (i % 180) + rng.nextInt(40);
                for (int p = 0; p < extraLen; p++)
                    appendWord(sb, fillers[(i + p) % fillers.length]);
            }
            bodies[i] = sb.toString();
        }
        return bodies;
    }

    private static void appendWord(StringBuilder sb, String word)
    {
        if (sb.length() > 0)
            sb.append(' ');
        sb.append(word);
    }

    private String createAndPopulateBm25Table(Version version, String compressionJson, String[] bodies, long segLimit) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        String opts = compressionJson == null
                      ? "{'index_analyzer': 'standard'}"
                      : "{'index_analyzer': 'standard', 'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = " + opts);

        for (int i = 0; i < bodies.length; i++)
        {
            execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, bodies[i]);
            if (i == bodies.length / 2 - 1)
                flush();
        }
        flush();

        if (segLimit > 0)
            SegmentBuilder.updateLastValidSegmentRowId(segLimit);
        FormatJAParityTest.compactWithMode(this, savedMode);
        if (segLimit > 0)
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
        assertIndexVersion(table, version);
        return table;
    }

    private static void assertIndexVersion(String table, Version version)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        assertThat(cfs.getLiveSSTables()).isNotEmpty();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            for (Index index : cfs.indexManager.listIndexes())
                assertThat(SSTableIndexComponentsState.of(sstable).perIndexBuild(index.getIndexMetadata().name).version()).isEqualTo(version);
        }
    }

    private void compactTableWithMode(String table, StorageCompatibilityMode mode)
    {
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        try
        {
            compact(KEYSPACE, table);
            waitForCompactions();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    private String createAndPopulateRefillTable(Version version, String compressionJson, String[] bodies) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cat text, body text)");
        disableCompaction();
        String opts = compressionJson == null
                      ? "{'index_analyzer': 'standard'}"
                      : "{'index_analyzer': 'standard', 'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = " + opts);
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");

        for (int i = 0; i < bodies.length; i++)
        {
            String cat = (i % 10 == 0) ? "rare" : "common";
            execute("INSERT INTO %s (pk, cat, body) VALUES (?, ?, ?)", i, cat, bodies[i]);
        }
        flush();
        return table;
    }
}
