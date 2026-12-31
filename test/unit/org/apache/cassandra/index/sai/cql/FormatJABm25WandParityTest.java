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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.lucene.codecs.CodecUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end CQL differential parity tests comparing SAI format JA Block-Max WAND BM25 queries
 * against format JA memtable scoring across single-term, multi-term, skewed document lengths and
 * term frequencies, tombstone/overwrite/post-filter refill exhaustion, multi-segment merges,
 * cell-read fallback, mixed EC/JA segments, and compression.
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
    public void testSingleAndMultiTermBm25ParityAgainstMemtable() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202601L);

        String jaMemtable = createAndPopulateMemtableBm25Table(Version.JA, bodies);
        String jaUncomp = createAndPopulateBm25Table(Version.JA, null, bodies, -1L);
        String jaLz4 = createAndPopulateBm25Table(Version.JA, "{\"class\": \"LZ4Compressor\"}", bodies, -1L);
        String jaZstd = createAndPopulateBm25Table(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}", bodies, -1L);

        String[] queries = new String[]
        {
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 1",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 5",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 50",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 1",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 50",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha gamma' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma delta epsilon' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma delta epsilon' LIMIT 50",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha rareterm' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha rareterm' LIMIT 10 WITH bm25_options = {'operator': 'OR'}",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 50 WITH bm25_options = {'operator': 'OR'}",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma delta epsilon' LIMIT 50 WITH bm25_options = {'minimum_should_match': '2'}",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta missing rareterm' LIMIT 1000 WITH bm25_options = {'operator': 'OR'}"
        };

        for (String q : queries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + jaMemtable)));
            assertThat(expected.length).as("Non-empty hit for %s", q).isGreaterThan(0);
            for (String jaTable : new String[]{ jaUncomp, jaLz4, jaZstd })
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
    }

    @Test
    public void testMemtableVsFlushedSmallFloatScoreParityAndDocLengthsSize() throws Throwable
    {
        // Cover empty/zero-length, small (1..8), medium (20..200), and large (1,000..7,500) token lengths
        // using 1-byte filler tokens so all rows stay within the default 8 KiB MAX_ANALYZED_SIZE limit.
        int[] lengths = new int[]{
            0, 1, 2, 3, 4, 5, 6, 7, 8,
            20, 25, 37, 50, 73, 100, 135, 175, 200,
            1_000, 2_500, 5_000, 7_500
        };
        String[] bodies = new String[lengths.length + 200];
        for (int i = 0; i < lengths.length; i++)
        {
            int target = lengths[i];
            if (target == 0)
            {
                bodies[i] = "";
            }
            else if (target == 1)
            {
                bodies[i] = "alpha";
            }
            else
            {
                StringBuilder sb = new StringBuilder(target * 2 + 16);
                sb.append("alpha beta");
                for (int w = 2; w < target; w++)
                    sb.append(" x");
                bodies[i] = sb.toString();
            }
        }
        for (int i = lengths.length; i < bodies.length; i++)
            bodies[i] = "alpha beta" + " x".repeat(15 + (i % 80));

        SAIUtil.setCurrentVersion(Version.GA);
        String gaTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        String gaIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < bodies.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + gaTable + " (pk, body) VALUES (?, ?)", i, bodies[i]);
        flush(KEYSPACE, gaTable);

        SAIUtil.setCurrentVersion(Version.JA);
        String jaTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        String jaIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < bodies.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + jaTable + " (pk, body) VALUES (?, ?)", i, bodies[i]);

        String qSingle = "SELECT pk, score() FROM " + KEYSPACE + '.' + jaTable + " ORDER BY body BM25 OF 'alpha' LIMIT " + bodies.length;
        String qMulti = "SELECT pk, score() FROM " + KEYSPACE + '.' + jaTable + " ORDER BY body BM25 OF 'alpha beta' LIMIT " + bodies.length;
        String qTop10 = "SELECT pk, score() FROM " + KEYSPACE + '.' + jaTable + " ORDER BY body BM25 OF 'alpha beta' LIMIT 10";

        Object[][] memSingle = getRows(execute(qSingle));
        Object[][] memMulti = getRows(execute(qMulti));
        Object[][] memTop10 = getRows(execute(qTop10));
        assertThat(memSingle.length).isEqualTo(bodies.length - 1);
        assertThat(memMulti.length).isEqualTo(bodies.length - 2);

        // Flush to a single JA SSTable and verify bit-identical scores for every row and exact top-10 order
        flush(KEYSPACE, jaTable);
        assertIndexVersion(jaTable, Version.JA);
        assertRowsIgnoringOrder(execute(qSingle), memSingle);
        assertRowsIgnoringOrder(execute(qMulti), memMulti);
        assertRows(execute(qTop10), memTop10);

        // Verify DOC_LENGTHS payload is 4x smaller on Format JA than Format GA
        long gaPayload = docLengthsPayloadBytes(gaTable, gaIdx);
        long jaPayload = docLengthsPayloadBytes(jaTable, jaIdx);
        assertThat(gaPayload).isGreaterThan(0L);
        assertThat(jaPayload * 4L).isEqualTo(gaPayload);

        // Compact into multiple segments and re-verify bit-identical scores across segments
        SegmentBuilder.updateLastValidSegmentRowId(40L);
        compactTableWithMode(jaTable, savedMode);
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        assertRowsIgnoringOrder(execute(qSingle), memSingle);
        assertRowsIgnoringOrder(execute(qMulti), memMulti);
        assertRows(execute(qTop10), memTop10);
    }

    @Test
    public void testCellReadFallbackAndMixedECWithJAFallbackConsistency() throws Throwable
    {
        // Lengths 56 and 59 share the same 1-byte SmallFloat bucket (56), while 73 (72) and 135 (128) differ.
        int[] docLens = new int[]{ 56, 59, 73, 135 };
        String[] docs = new String[docLens.length];
        for (int i = 0; i < docLens.length; i++)
            docs[i] = "alpha" + " x".repeat(docLens[i] - 1);

        // 1. Pre-JA (Version.GA) cell-read fallback keeps exact 4-byte lengths (56 scores strictly higher than 59)
        SAIUtil.setCurrentVersion(Version.GA);
        String gaTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cat text, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        for (int i = 0; i < docs.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + gaTable + " (pk, cat, body) VALUES (?, 'rare', ?)", i, docs[i]);
        flush(KEYSPACE, gaTable);
        Object[][] gaCellRead = getRows(execute("SELECT pk, score() FROM " + KEYSPACE + '.' + gaTable
                                                + " WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha' LIMIT 10" + FILTER_THEN_SORT));
        assertThat(gaCellRead).hasDimensions(4, 2);
        assertThat((Integer) gaCellRead[0][0]).isEqualTo(0);
        assertThat((Integer) gaCellRead[1][0]).isEqualTo(1);
        assertThat((Float) gaCellRead[0][1]).isGreaterThan((Float) gaCellRead[1][1]);

        // 2. Format JA mixed with a Version.EC SSTable triggers isOldFormat=true across memtable,
        // flushed JA postings, and InvertedIndexSearcher.orderResultsByBM25 cell-read fallback.
        SAIUtil.setCurrentVersion(Version.EC);
        String mixedTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cat text, body text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        execute("INSERT INTO " + KEYSPACE + '.' + mixedTable + " (pk, cat, body) VALUES (100, 'ec', ?)", docs[2]);
        flush(KEYSPACE, mixedTable);

        SAIUtil.setCurrentVersion(Version.JA);
        for (int i = 0; i < docs.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + mixedTable + " (pk, cat, body) VALUES (?, 'ja', ?)", i, docs[i]);

        String qFiltered = "SELECT pk, score() FROM " + KEYSPACE + '.' + mixedTable
                           + " WHERE cat = 'ja' ORDER BY body BM25 OF 'alpha' LIMIT 10";
        Object[][] memFiltered = getRows(execute(qFiltered + FILTER_THEN_SORT));
        assertThat(memFiltered).hasDimensions(4, 2);
        // On JA, lengths 56 and 59 quantize to the same SmallFloat bucket and must produce bit-identical scores
        Map<Integer, Float> memScoresByPk = new HashMap<>();
        for (Object[] r : memFiltered)
            memScoresByPk.put((Integer) r[0], (Float) r[1]);
        assertThat(memScoresByPk.get(0)).isEqualTo(memScoresByPk.get(1));

        flush(KEYSPACE, mixedTable);
        // Cell-read fallback (FILTER_THEN_SORT -> InvertedIndexSearcher.orderResultsByBM25 with isOldFormat=true)
        // and postings fallback (SORT_THEN_FILTER -> InvertedIndexSearcher.orderByBM25 via DocLengthsReader)
        // must both match the memtable scores bit-for-bit.
        assertRowsIgnoringOrder(execute(qFiltered + FILTER_THEN_SORT), memFiltered);
        assertRowsIgnoringOrder(execute(qFiltered + SORT_THEN_FILTER), memFiltered);

        // 3. Pure Format JA cell-read fallback (orderResultsBy with limit=Integer.MAX_VALUE) matches WAND and memtable
        SAIUtil.setCurrentVersion(Version.JA);
        String jaTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cat text, body text)");
        String jaBodyIdx = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        for (int i = 0; i < docs.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + jaTable + " (pk, cat, body) VALUES (?, 'rare', ?)", i, docs[i]);
        Object[][] jaMem = getRows(execute("SELECT pk, score() FROM " + KEYSPACE + '.' + jaTable
                                           + " WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha' LIMIT 10" + FILTER_THEN_SORT));
        flush(KEYSPACE, jaTable);
        assertRowsIgnoringOrder(execute("SELECT pk, score() FROM " + KEYSPACE + '.' + jaTable
                                        + " WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha' LIMIT 10" + FILTER_THEN_SORT),
                                jaMem);

        IndexContext jaCtx = getIndexContext(KEYSPACE, jaTable, jaBodyIdx);
        SSTableIndex jaSstIndex = jaCtx.getView().getIndexes().iterator().next();
        ByteBuffer alpha = UTF8Type.instance.decompose("alpha");
        Orderer orderer = new Orderer(jaCtx, Operator.BM25, alpha, null, BM25Options.NONE);
        Expression termExpr = new Expression(jaCtx).add(Operator.ANALYZER_MATCHES, alpha);
        QueryContext qc = new QueryContext();
        orderer.bm25stats.add(jaSstIndex.getRowCount(),
                              jaSstIndex.getApproximateTermCount(),
                              Collections.singletonList(Pair.create(alpha, termExpr)),
                              e -> jaSstIndex.getMatchingRowsCount(e, AbstractBounds.unbounded(jaCtx.getPartitioner()), qc));
        List<PrimaryKey> allKeys = new ArrayList<>(docs.length);
        for (int i = 0; i < docs.length; i++)
            allKeys.add(jaCtx.keyFactory().create(jaCtx.getPartitioner().decorateKey(Int32Type.instance.decompose(i)), Clustering.EMPTY));
        Map<Integer, Integer> expectedBits = new HashMap<>(jaMem.length * 2);
        for (Object[] r : jaMem)
            assertThat(expectedBits.put((Integer) r[0], Float.floatToRawIntBits((Float) r[1]))).isNull();
        Set<Integer> seen = new HashSet<>();
        for (Segment seg : jaSstIndex.getSegments())
        {
            try (CloseableIterator<PrimaryKeyWithSortKey> it = seg.orderResultsBy(new QueryContext(), allKeys, orderer, Integer.MAX_VALUE))
            {
                while (it.hasNext())
                {
                    PrimaryKeyWithScore scored = (PrimaryKeyWithScore) it.next();
                    int pk = Int32Type.instance.compose(scored.primaryKey().partitionKey().getKey());
                    assertThat(seen.add(pk)).isTrue();
                    assertThat(Float.floatToRawIntBits(scored.indexScore)).isEqualTo(expectedBits.get(pk));
                }
            }
        }
        assertThat(seen).hasSize(docs.length);
    }

    private long docLengthsPayloadBytes(String table, String indexName)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        IndexContext ctx = getIndexContext(KEYSPACE, table, indexName);
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        long fileLen = loadDescriptor(sstable, cfs).perIndexComponents(ctx).get(IndexComponentType.DOC_LENGTHS).file().length();
        return fileLen - SAICodecUtils.headerSize() - CodecUtil.footerLength();
    }

    @Test
    public void testTombstoneOverwriteAndPostFilterRefillAgainstMemtable() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202602L);

        String jaMemtable = createAndPopulateRefillTable(Version.JA, null, bodies, false);
        String jaUncomp = createAndPopulateRefillTable(Version.JA, null, bodies, true);
        String jaLz4 = createAndPopulateRefillTable(Version.JA, "{\"class\": \"LZ4Compressor\"}", bodies, true);

        // Identify top-60 rows before mutations so mutations force WAND to drain far past softLimit=10
        Object[][] topAlpha = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + jaMemtable + " ORDER BY body BM25 OF 'alpha' LIMIT 60"));
        Object[][] topAlphaBeta = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + jaMemtable + " ORDER BY body BM25 OF 'alpha beta' LIMIT 60"));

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

        SAIUtil.setCurrentVersion(Version.JA);
        String[] allTables = new String[]{ jaMemtable, jaUncomp, jaLz4 };
        for (String table : allTables)
        {
            String fq = KEYSPACE + '.' + table;
            for (int pk : toDelete)
                execute("DELETE FROM " + fq + " WHERE pk = ?", pk);
            for (int pk : toOverwriteSstable)
                execute("UPDATE " + fq + " SET body = 'unrelated filler words only' WHERE pk = ?", pk);
            if (!table.equals(jaMemtable))
            {
                flush(KEYSPACE, table);
                assertIndexVersion(table, Version.JA);
            }
            for (int pk : toOverwriteMemtable)
                execute("UPDATE " + fq + " SET body = 'memtable replacement without target' WHERE pk = ?", pk);
        }

        // Before compaction, flushed SSTables retain tombstoned/overwritten entries in segment df/avgdl,
        // which can reorder docs with different (tf, dl) ratios relative to the live-only memtable.
        // Verify refill excludes all deleted/overwritten rows, matches non-WAND / wider-limit evaluation
        // on the same uncompacted stats, and yields bit-identical scores across SSTables.
        String[] refillScoreQueries = new String[]
        {
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 25",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 25",
            "SELECT pk, score() FROM %s WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha' LIMIT 10",
            "SELECT pk, score() FROM %s WHERE cat = 'rare' ORDER BY body BM25 OF 'alpha beta' LIMIT 10"
        };

        for (String qScore : refillScoreQueries)
        {
            Object[][] memScores = getRows(execute(qScore.replace("%s", KEYSPACE + '.' + jaMemtable)));
            assertThat(memScores.length).as("Non-empty refill hit for %s", qScore).isGreaterThan(0);

            Object[][] uncompScores = getRows(execute(qScore.replace("%s", KEYSPACE + '.' + jaUncomp)));
            assertThat(uncompScores.length).isEqualTo(memScores.length);
            assertRows(execute(qScore.replace("%s", KEYSPACE + '.' + jaLz4)), uncompScores);

            float prevScore = Float.POSITIVE_INFINITY;
            for (Object[] row : uncompScores)
            {
                int pk = (Integer) row[0];
                float score = (Float) row[1];
                assertThat(toDelete).doesNotContain(pk);
                assertThat(toOverwriteSstable).doesNotContain(pk);
                assertThat(toOverwriteMemtable).doesNotContain(pk);
                assertThat(score).isLessThanOrEqualTo(prevScore);
                prevScore = score;
            }

            String qWide = qScore.replaceAll("LIMIT \\d+$", "LIMIT 200");
            if (qScore.contains("WHERE cat = 'rare'"))
            {
                Object[][] filterThenSort = getRows(execute((qWide + FILTER_THEN_SORT).replace("%s", KEYSPACE + '.' + jaUncomp)));
                assertBm25TopKParity(uncompScores, filterThenSort, uncompScores.length);
            }
            else
            {
                Object[][] wideScores = getRows(execute(qWide.replace("%s", KEYSPACE + '.' + jaUncomp)));
                assertBm25TopKParity(uncompScores, wideScores, uncompScores.length);
            }
        }

        // Compact and verify bit-identical scores against the memtable once tombstones/overwrites are purged.
        // Ties with identical BM25 scores across the LIMIT boundary may break differently between memtable shards
        // and SSTable row order, so verify bit-identical score vectors, exact PK sets above the cutoff, and
        // valid tie-group membership at the cutoff while checking bit-identical rows across SSTables.
        for (String table : new String[]{ jaUncomp, jaLz4 })
        {
            flush(KEYSPACE, table);
            compactTableWithMode(table, savedMode);
            assertIndexVersion(table, Version.JA);
        }
        for (String q : refillScoreQueries)
        {
            Object[][] memExpected = getRows(execute(q.replace("%s", KEYSPACE + '.' + jaMemtable)));
            assertThat(memExpected.length).isGreaterThan(0);
            String qWide = q.replaceAll("LIMIT \\d+$", "LIMIT 200");
            Object[][] memWide = getRows(execute(qWide.replace("%s", KEYSPACE + '.' + jaMemtable)));
            Object[][] uncompScores = getRows(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)));
            Object[][] lz4Scores = getRows(execute(q.replace("%s", KEYSPACE + '.' + jaLz4)));
            assertBm25TopKParity(uncompScores, memWide, memExpected.length);
            assertBm25TopKParity(lz4Scores, memWide, memExpected.length);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaLz4)), uncompScores);
        }
    }

    /**
     * Verifies that {@code actual} has {@code expectedCount} distinct rows whose BM25 scores match the first
     * {@code expectedCount} entries of {@code referenceFull} bit-for-bit, with identical PK sets for every
     * score strictly above the cutoff score and valid tie-group membership at the cutoff score.
     */
    private static void assertBm25TopKParity(Object[][] actual, Object[][] referenceFull, int expectedCount)
    {
        assertThat(actual.length).isEqualTo(expectedCount);
        assertThat(referenceFull.length).isGreaterThanOrEqualTo(expectedCount);
        if (expectedCount == 0)
            return;

        int cutoffBits = Float.floatToRawIntBits((Float) referenceFull[expectedCount - 1][1]);
        Map<Integer, Set<Integer>> expectedByScore = new HashMap<>();
        for (Object[] row : referenceFull)
        {
            int pk = (Integer) row[0];
            int scoreBits = Float.floatToRawIntBits((Float) row[1]);
            expectedByScore.computeIfAbsent(scoreBits, ignored -> new HashSet<>()).add(pk);
        }

        Set<Integer> seenPks = new HashSet<>(expectedCount * 2);
        Map<Integer, Set<Integer>> actualByScore = new HashMap<>();
        for (int i = 0; i < expectedCount; i++)
        {
            int pk = (Integer) actual[i][0];
            int actualBits = Float.floatToRawIntBits((Float) actual[i][1]);
            int refBits = Float.floatToRawIntBits((Float) referenceFull[i][1]);
            assertThat(actualBits).as("Bit-identical BM25 score at rank %d", i).isEqualTo(refBits);
            assertThat(seenPks.add(pk)).as("Duplicate PK %d at rank %d", pk, i).isTrue();
            actualByScore.computeIfAbsent(actualBits, ignored -> new HashSet<>()).add(pk);
        }

        for (Map.Entry<Integer, Set<Integer>> entry : actualByScore.entrySet())
        {
            int scoreBits = entry.getKey();
            Set<Integer> actualPks = entry.getValue();
            Set<Integer> refPks = expectedByScore.get(scoreBits);
            assertThat(refPks).isNotNull();
            if (scoreBits == cutoffBits)
                assertThat(refPks).containsAll(actualPks);
            else
                assertThat(actualPks).isEqualTo(refPks);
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
    public void testMultiSegmentMergeRefillParityAgainstMemtable() throws Throwable
    {
        int numRows = 2_400;
        String[] bodies = generateSkewedCorpus(numRows, 202603L);

        // Force ~6 segments per SSTable so proportionalAnnLimit shrinks per-segment limit below LIMIT 20
        String jaMemtable = createAndPopulateMemtableBm25Table(Version.JA, bodies);
        String jaTable = createAndPopulateBm25Table(Version.JA, null, bodies, 400L);

        String[] queries = new String[]
        {
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 20",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 20",
            "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 20"
        };
        for (String q : queries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + jaMemtable)));
            assertThat(expected.length).isEqualTo(20);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
    }

    /**
     * Generates documents with distinct score profiles across skewed term frequencies and document lengths
     * (1-word hits up to 10,000-word docs) while keeping top-60 scores unique for unambiguous ordering.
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
                    int wordCount = 0;
                    for (int k = 0; k < alphaTf; k++)
                    {
                        appendWord(sb, "alpha");
                        wordCount++;
                    }
                    for (int k = 0; k < betaTf; k++)
                    {
                        appendWord(sb, "beta");
                        wordCount++;
                    }
                    appendWord(sb, "gamma");
                    appendWord(sb, "delta");
                    appendWord(sb, "epsilon");
                    wordCount += 3;
                    if (rank < 30)
                    {
                        appendWord(sb, "rareterm");
                        wordCount++;
                    }
                    // Assign strictly increasing SmallFloat buckets across elite ranks so top-K scores have no ties
                    int targetLen = rank <= 70
                                    ? V10Bm25Impacts.decodeNorm((byte) (28 + rank))
                                    : 2_500 + rank * 64;
                    int pad = Math.max(0, targetLen - wordCount);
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

    private String createAndPopulateMemtableBm25Table(Version version, String[] bodies) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < bodies.length; i++)
            execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, bodies[i]);
        return table;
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

    private String createAndPopulateRefillTable(Version version, String compressionJson, String[] bodies, boolean flush) throws Throwable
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
        if (flush)
            flush();
        return table;
    }
}
