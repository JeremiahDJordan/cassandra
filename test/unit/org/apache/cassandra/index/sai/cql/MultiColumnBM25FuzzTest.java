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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Future;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextScorer;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SaiSharedRows;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic randomized parity tests for multi-column weighted BM25 over multi-segment,
 * multi-SSTable Format JA indexes with multi-block posting lists and coarse skip pyramids.
 */
public class MultiColumnBM25FuzzTest extends SAITester
{
    private static final long SEED = 0x5A1B25F022L;
    private static final int NUM_DOCS = 6000;
    private static final int SEGMENT_ROW_LIMIT = 2500;
    private static final int NUM_QUERIES = 48;
    private static final String[] COLUMNS = { "title", "body", "tags" };
    private static final int VOCAB_SIZE = 30;
    private static final String[] VOCAB = buildVocab();
    /** Words that are rare in one column, common in another and in most rows of the third one. */
    private static final String[] SKEWED = { "skew0", "skew1", "skew2" };
    private static final double[] SKEWED_DENSITIES = { 0.02, 0.15, 0.6 };
    private static final TextPaths PATHS = Texts.paths("standard", COLUMNS);

    private StorageCompatibilityMode savedMode;

    private static String[] buildVocab()
    {
        String[] v = new String[VOCAB_SIZE];
        for (int i = 0; i < VOCAB_SIZE; i++)
            v[i] = "tok" + i;
        return v;
    }

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void tearDown()
    {
        SegmentBuilder.updateLastValidSegmentRowId(SegmentBuilder.LAST_VALID_SEGMENT_ROW_ID);
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private static final class Doc
    {
        final int key;
        final DecoratedKey decoratedKey;
        final int bucket;
        // Per column (0=title, 1=body, 2=tags), null when omitted.
        final String[] text = new String[3];
        final int[] length = new int[3];
        @SuppressWarnings("unchecked")
        final Map<String, Integer>[] tf = new Map[3];

        Doc(int key, int bucket)
        {
            this.key = key;
            this.decoratedKey = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(key));
            this.bucket = bucket;
        }

        TextDocument toTextDocument()
        {
            List<String> members = new ArrayList<>(3);
            for (int f = 0; f < 3; f++)
            {
                if (text[f] != null)
                    members.add('"' + COLUMNS[f] + "\": \"" + text[f] + '"');
            }
            return Texts.document(PATHS, '{' + String.join(", ", members) + '}');
        }
    }

    private static final class ScoredDoc
    {
        final int key;
        final DecoratedKey decoratedKey;
        final float score;

        ScoredDoc(int key, DecoratedKey decoratedKey, float score)
        {
            this.key = key;
            this.decoratedKey = decoratedKey;
            this.score = score;
        }

        static final Comparator<ScoredDoc> COMPARATOR = (a, b) -> {
            int cmp = Float.compare(b.score, a.score);
            return cmp != 0 ? cmp : a.decoratedKey.compareTo(b.decoratedKey);
        };
    }

    @Test
    public void testRandomizedMultiSegmentAndSkipPyramidParity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, bucket int, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(bucket) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Split 6,000 rows into 2 token-disjoint SSTables of 3,000 rows each with a 2,500-row segment cap.
        // Each primary segment has 2,500 rows so common terms (>80% DF) exceed 2,048 postings (>= 16 blocks),
        // exercising multi-block PFOR, factor-8 coarse skip pyramids, and cross-segment MaxScore skipping.
        SegmentBuilder.updateLastValidSegmentRowId(SEGMENT_ROW_LIMIT);

        Random rng = new Random(SEED);
        List<Doc> docs = new ArrayList<>(NUM_DOCS);
        for (int k = 0; k < NUM_DOCS; k++)
            docs.add(new Doc(k, k % 5));

        // Sort by partitioner token so flushing halves produces strictly disjoint token ranges.
        docs.sort(Comparator.comparing(d -> d.decoratedKey));

        long[] fieldDocCounts = new long[3];
        long[] fieldTotalTerms = new long[3];
        @SuppressWarnings("unchecked")
        Map<String, Long>[] fieldDfs = new Map[3];
        for (int f = 0; f < 3; f++)
            fieldDfs[f] = new HashMap<>();
        List<TextDocument> indexed = new ArrayList<>(NUM_DOCS);

        int half = NUM_DOCS / 2;
        for (int idx = 0; idx < NUM_DOCS; idx++)
        {
            Doc doc = docs.get(idx);
            // Force periodic exact-tie clusters to exercise deterministic PrimaryKey tie-breaking.
            boolean tieCluster = (idx % 97) < 4;
            populateField(doc, 0, rng, tieCluster, 0.90, 4, 18);
            populateField(doc, 1, rng, tieCluster, 1.00, 12, 75);
            populateField(doc, 2, rng, tieCluster, 0.85, 3, 12);

            addDocStats(doc, fieldDocCounts, fieldTotalTerms, fieldDfs);
            indexed.add(doc.toTextDocument());

            // Omit absent columns instead of binding null so SSTables stay tombstone-free for the V10 fast path.
            insertWithoutTombstones(doc);

            if (idx == half - 1 || idx == NUM_DOCS - 1)
                flush();
        }

        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(sstables).hasSize(2);
        for (SSTableReader reader : sstables)
            assertThat(reader.mayHaveTombstones()).isFalse();
        sstables.sort(Comparator.comparing(r -> r.getFirst()));
        assertThat(sstables.get(0).getLast().compareTo(sstables.get(1).getFirst())).isLessThan(0);

        for (int q = 0; q < NUM_QUERIES; q++)
        {
            int colCount = rng.nextBoolean() ? 3 : 2;
            List<Integer> colOrder = new ArrayList<>(List.of(0, 1, 2));
            Collections.shuffle(colOrder, rng);
            int[] cols = new int[colCount];
            float[] weights = new float[colCount];
            for (int c = 0; c < colCount; c++)
            {
                cols[c] = colOrder.get(c);
                weights[c] = pickWeight(rng);
            }

            int wordCount = 1 + rng.nextInt(8);
            List<String> queryWords = new ArrayList<>(wordCount);
            for (int w = 0; w < wordCount; w++)
            {
                int tier = rng.nextInt(10);
                if (tier == 0)
                    queryWords.add(SKEWED[rng.nextInt(SKEWED.length)]);
                else if (tier < 3)
                    queryWords.add(VOCAB[rng.nextInt(4)]);            // very common (coarse skip pyramid)
                else if (tier < 7)
                    queryWords.add(VOCAB[4 + rng.nextInt(10)]);       // medium
                else if (tier < 9)
                    queryWords.add(VOCAB[14 + rng.nextInt(12)]);      // rare
                else
                    queryWords.add(rng.nextBoolean() ? VOCAB[26 + rng.nextInt(4)] : "absentword");
            }
            // A minimum counts repeated words each time.
            for (int r = rng.nextInt(3); r > 0; r--)
                queryWords.set(rng.nextInt(wordCount), queryWords.get(0));

            String queryText = String.join(" ", queryWords);
            LinkedHashMap<String, Integer> distinctWords = new LinkedHashMap<>();
            for (String w : queryWords)
                distinctWords.merge(w, 1, Integer::sum);

            BM25Options.Type[] types = BM25Options.Type.values();
            BM25Options.Type type = types[q % types.length];
            float tieBreaker = pickTieBreaker(rng, type);
            int mode = q / types.length % 6;
            boolean useOr = mode == 1;
            int explicitMsm = -1;
            String percentMsm = null;
            int effectiveMsm;
            if (mode == 0)
            {
                // Default AND
                effectiveMsm = wordCount;
            }
            else if (mode == 1)
            {
                // OR (minimum_should_match = 1)
                effectiveMsm = 1;
            }
            else if (mode == 2 || mode == 3)
            {
                // Explicit integer minimum_should_match in [2, wordCount - 1]
                explicitMsm = Math.min(wordCount, 2 + rng.nextInt(Math.max(1, wordCount - 1)));
                effectiveMsm = explicitMsm;
            }
            else if (mode == 4)
            {
                int pct = 25 + rng.nextInt(60); // 25%..84%
                percentMsm = pct + "%";
                effectiveMsm = Math.max(1, (int) ((long) wordCount * pct / 100));
            }
            else
            {
                // Negative / high threshold including impossible > wordCount
                explicitMsm = wordCount + 1;
                effectiveMsm = explicitMsm;
            }

            int[] limitChoices = { 1, 3, 7, 15, 40, 120, 300 };
            // The rows that match only by a repeated word are among the last ones.
            boolean isRepeated = distinctWords.size() < wordCount;
            int limit = isRepeated ? 1000 : limitChoices[rng.nextInt(limitChoices.length)];
            int filterBucket = (q % 5 == 0) ? rng.nextInt(5) : -1;

            String cql = buildCql(cols, weights, queryText, limit, type, tieBreaker, useOr, explicitMsm, percentMsm, filterBucket);
            List<ScoredDoc> expected = expectedTopK(docs,
                                                    indexed,
                                                    indexed,
                                                    fieldDocCounts,
                                                    fieldTotalTerms,
                                                    fieldDfs,
                                                    cols,
                                                    weights,
                                                    queryText,
                                                    distinctWords,
                                                    type,
                                                    tieBreaker,
                                                    mode == 0,
                                                    effectiveMsm,
                                                    filterBucket,
                                                    limit);

            UntypedResultSet actual = execute(cql);
            assertThat(actual.size()).as("query #" + q + " " + cql).isEqualTo(expected.size());
            int rank = 0;
            for (UntypedResultSet.Row row : actual)
            {
                ScoredDoc exp = expected.get(rank++);
                assertThat(row.getInt("k"))
                    .as("query #%d rank %d (%s)", q, rank, cql)
                    .isEqualTo(exp.key);
                assertThat(Float.floatToIntBits(row.getFloat("score()")))
                    .as("query #%d rank %d key %d (%s)", q, rank, exp.key, cql)
                    .isEqualTo(Float.floatToIntBits(exp.score));
            }
        }
    }

    /**
     * Writes of all kinds, flushes and compactions, with searches that are compared with those that read all matching rows.
     */
    @Test
    public void testRandomWritesAgainstReadingAllRows() throws Throwable
    {
        for (boolean hasPositions : new boolean[]{ false, true })
        {
            Random random = new Random(SEED + (hasPositions ? 1 : 0));
            createTable("CREATE TABLE %s (p int, c int, title text, body text, cat int, PRIMARY KEY (p, c)) WITH allow_multi_column_bm25 = true");
            disableCompaction();
            for (String column : new String[]{ "title", "body" })
                createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': '" + hasPositions + "'}");
            createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
            for (int round = 0; round < 40; round++)
            {
                if (round % 10 == 9)
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
                    compact();
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                }
                // each row with a TTL has its SSTable searched in another way
                boolean hasTtl = round % 10 >= 6;
                // the searches compared with read all rows only if there are two SSTables
                for (int flushes = round % 10 == 9 || round == 0 ? 2 : random.nextInt(2); flushes > 0; flushes--)
                {
                    for (int i = 0; i < 40; i++)
                        writeAnything(random, hasTtl);
                    flush();
                }
                boolean expires = round % 13 == 5;
                for (int i = random.nextInt(60); i > 0; i--)
                    writeAnything(random, hasTtl);
                if (expires)
                {
                    for (int i = 0; i < 10; i++)
                        execute("INSERT INTO %s (p, c, title, body, cat) VALUES (?, ?, ?, ?, 1) USING TTL 1", random.nextInt(100), random.nextInt(6), words(random), words(random));
                    Thread.sleep(2100);
                }
                if (round % 4 != 3)
                {
                    assertSameAsReadingAllRows(random, hasPositions + ", round " + round);
                    continue;
                }
                // a memtable that is being flushed, and a new one
                Future<?> flush;
                try (OpOrder.Group write = Keyspace.writeOrder.start())
                {
                    flush = getCurrentColumnFamilyStore().forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                    for (int i = 0; i < 20; i++)
                        writeAnything(random, hasTtl);
                    assertSameAsReadingAllRows(random, hasPositions + ", flushing in round " + round);
                }
                FBUtilities.waitOnFuture(flush);
            }
        }
    }

    private static String words(Random random)
    {
        StringBuilder words = new StringBuilder();
        for (int i = 1 + random.nextInt(8); i > 0; i--)
            words.append(VOCAB[random.nextInt(12)]).append(' ');
        return words.toString();
    }

    private void writeAnything(Random random, boolean hasTtl) throws Throwable
    {
        int p = random.nextInt(100);
        int c = random.nextInt(6);
        switch (random.nextInt(12))
        {
            case 0:
                execute("DELETE FROM %s WHERE p = ?", p);
                break;
            case 1:
                execute("DELETE FROM %s WHERE p = ? AND c = ?", p, c);
                break;
            case 2:
                execute("DELETE FROM %s WHERE p = ? AND c > ? AND c < ?", p, c, c + 3);
                break;
            case 3:
                execute("DELETE " + COLUMNS[random.nextInt(2)] + " FROM %s WHERE p = ? AND c = ?", p, c);
                break;
            case 4:
            case 5:
            case 6:
                execute("UPDATE %s SET " + COLUMNS[random.nextInt(2)] + " = ? WHERE p = ? AND c = ?", words(random), p, c);
                break;
            case 7:
                execute("INSERT INTO %s (p, c, title, body, cat) VALUES (?, ?, ?, ?, ?)" + (hasTtl ? " USING TTL 100000" : ""), p, c, words(random), words(random), random.nextInt(3));
                break;
            default:
                execute("INSERT INTO %s (p, c, title, body, cat) VALUES (?, ?, ?, ?, ?)", p, c, words(random), words(random), random.nextInt(3));
                break;
        }
    }

    private void assertSameAsReadingAllRows(Random random, String message) throws Throwable
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore());
        List<String> queries = new ArrayList<>();
        List<UntypedResultSet> results = new ArrayList<>();
        group.getOrCreateSharedRows().awaitBackgroundCompare();
        for (BM25Options.Type type : BM25Options.Type.values())
        {
            for (String filter : new String[]{ "", "WHERE cat = 1 " })
            {
                String query = String.format("SELECT p, c, score() FROM %%s %sORDER BY (title ^ 2, body) BM25 OF '%s' LIMIT %d WITH bm25_options = {'type': '%s', 'operator': '%s'}%s",
                                             filter, words(random), 1 + random.nextInt(random.nextBoolean() ? 5 : 100), type.name().toLowerCase(Locale.ROOT), random.nextBoolean() ? "OR" : "AND",
                                             filter.isEmpty() ? "" : " AND optimizer_options = {'hybrid_sort_order': '" + (random.nextBoolean() ? "filter_then_sort" : "sort_then_filter") + "'}");
                queries.add(query);
                results.add(execute(query));
            }
        }
        // without these the searches read all rows that match
        group.getOrCreateSharedRows().close();
        try
        {
            for (int i = 0; i < queries.size(); i++)
                assertRows(results.get(i), message + ", " + queries.get(i), execute(queries.get(i)));
        }
        finally
        {
            group.reloadSharedRowsForTesting();
        }
    }

    private static void assertRows(UntypedResultSet actual, String message, UntypedResultSet expected)
    {
        assertThat(asText(actual)).as(message).isEqualTo(asText(expected));
    }

    private static List<String> asText(UntypedResultSet rows)
    {
        List<String> text = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            text.add(row.getInt("p") + ", " + row.getInt("c") + ": " + row.getFloat("score()"));
        return text;
    }

    /**
     * Randomized parity across 4 overlapping Format JA SSTables with split-column updates, overwrites,
     * partition and cell deletions, and a live memtable of more than 1,000 rows against a brute-force
     * reference scorer over the live reconciled table state.
     */
    @Test
    public void testRandomizedOverlappingSstablesDeletionsAndMemtableParity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, bucket int, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(bucket) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        Random rng = new Random(SEED ^ 0x9E3779B97F4A7C15L);
        int baseKeys = 2400;
        int memtableOnlyKeys = 1200;
        int totalKeys = baseKeys + memtableOnlyKeys;

        Map<Integer, Doc> liveDocs = new HashMap<>(totalKeys);
        // Track per-SSTable/memtable index statistics matching what SAI indexes hold before compaction.
        long[] fieldDocCounts = new long[3];
        long[] fieldTotalTerms = new long[3];
        @SuppressWarnings("unchecked")
        Map<String, Long>[] fieldDfs = new Map[3];
        for (int f = 0; f < 3; f++)
            fieldDfs[f] = new HashMap<>();
        List<TextDocument> indexed = new ArrayList<>();

        // Flush 4 overlapping SSTables of 600 base keys each (interleaved keys guarantee token overlap).
        for (int s = 0; s < 4; s++)
        {
            // Track rows written in this SSTable batch so per-SSTable index stats stay exact.
            Map<Integer, Doc> batchIndexed = new HashMap<>();
            for (int i = 0; i < 600; i++)
            {
                int k = i * 4 + s;
                Doc doc = new Doc(k, k % 5);
                boolean tieCluster = (i % 61) < 3;
                populateField(doc, 0, rng, tieCluster, 0.90, 4, 14);
                populateField(doc, 1, rng, tieCluster, 0.95, 10, 50);
                populateField(doc, 2, rng, tieCluster, 0.85, 3, 10);
                insertWithoutTombstones(doc);
                liveDocs.put(k, doc);
                batchIndexed.put(k, doc);
            }

            if (s > 0)
            {
                // Apply overwrites, split-column updates, cell deletes, and partition deletes to earlier SSTables.
                for (int u = 0; u < 60; u++)
                {
                    int targetKey = rng.nextInt(600) * 4 + rng.nextInt(s);
                    Doc existing = liveDocs.get(targetKey);
                    if (existing == null || batchIndexed.containsKey(targetKey))
                        continue;

                    int action = rng.nextInt(4);
                    if (action == 0)
                    {
                        // Full partition delete
                        execute("DELETE FROM %s WHERE k = ?", targetKey);
                        liveDocs.remove(targetKey);
                    }
                    else if (action == 1)
                    {
                        // Single-column cell delete
                        int col = rng.nextInt(3);
                        execute("DELETE " + COLUMNS[col] + " FROM %s WHERE k = ?", targetKey);
                        existing.text[col] = null;
                        existing.length[col] = 0;
                        existing.tf[col] = null;
                    }
                    else if (action == 2)
                    {
                        // Split-column update (only one column written in this SSTable)
                        int col = rng.nextInt(3);
                        Doc delta = new Doc(targetKey, existing.bucket);
                        populateField(delta, col, rng, false, 1.0, 4, 24);
                        execute("INSERT INTO %s (k, " + COLUMNS[col] + ") VALUES (?, ?)", targetKey, delta.text[col]);
                        existing.text[col] = delta.text[col];
                        existing.length[col] = delta.length[col];
                        existing.tf[col] = delta.tf[col];
                        batchIndexed.put(targetKey, delta);
                    }
                    else
                    {
                        // Full row overwrite across all three columns
                        Doc updated = new Doc(targetKey, existing.bucket);
                        populateField(updated, 0, rng, false, 1.0, 4, 14);
                        populateField(updated, 1, rng, false, 1.0, 10, 50);
                        populateField(updated, 2, rng, false, 1.0, 3, 10);
                        insertWithoutTombstones(updated);
                        liveDocs.put(targetKey, updated);
                        batchIndexed.put(targetKey, updated);
                    }
                }
            }

            flush();
            for (Doc doc : batchIndexed.values())
            {
                addDocStats(doc, fieldDocCounts, fieldTotalTerms, fieldDfs);
                indexed.add(doc.toTextDocument());
            }
        }

        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(4);
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore());
        SaiSharedRows sharedRows = group == null ? null : group.getOrCreateSharedRows();
        assertThat(sharedRows).isNotNull();
        sharedRows.awaitBackgroundCompare();

        // Leave a live memtable with 1,200 brand-new keys plus overwrites, split-column updates, and deletes.
        Map<Integer, Doc> memIndexed = new HashMap<>();
        for (int k = baseKeys; k < totalKeys; k++)
        {
            Doc doc = new Doc(k, k % 5);
            boolean tieCluster = (k % 71) < 3;
            populateField(doc, 0, rng, tieCluster, 0.90, 4, 14);
            populateField(doc, 1, rng, tieCluster, 0.95, 10, 50);
            populateField(doc, 2, rng, tieCluster, 0.85, 3, 10);
            insertWithoutTombstones(doc);
            liveDocs.put(k, doc);
            memIndexed.put(k, doc);
        }
        for (int u = 0; u < 120; u++)
        {
            int targetKey = rng.nextInt(baseKeys);
            Doc existing = liveDocs.get(targetKey);
            if (existing == null || memIndexed.containsKey(targetKey))
                continue;
            int action = rng.nextInt(4);
            if (action == 0)
            {
                execute("DELETE FROM %s WHERE k = ?", targetKey);
                liveDocs.remove(targetKey);
            }
            else if (action == 1)
            {
                int col = rng.nextInt(3);
                execute("DELETE " + COLUMNS[col] + " FROM %s WHERE k = ?", targetKey);
                existing.text[col] = null;
                existing.length[col] = 0;
                existing.tf[col] = null;
            }
            else if (action == 2)
            {
                int col = rng.nextInt(3);
                Doc delta = new Doc(targetKey, existing.bucket);
                populateField(delta, col, rng, false, 1.0, 4, 24);
                execute("INSERT INTO %s (k, " + COLUMNS[col] + ") VALUES (?, ?)", targetKey, delta.text[col]);
                existing.text[col] = delta.text[col];
                existing.length[col] = delta.length[col];
                existing.tf[col] = delta.tf[col];
                memIndexed.put(targetKey, delta);
            }
            else
            {
                Doc updated = new Doc(targetKey, existing.bucket);
                populateField(updated, 0, rng, false, 1.0, 4, 14);
                populateField(updated, 1, rng, false, 1.0, 10, 50);
                populateField(updated, 2, rng, false, 1.0, 3, 10);
                insertWithoutTombstones(updated);
                liveDocs.put(targetKey, updated);
                memIndexed.put(targetKey, updated);
            }
        }
        for (Doc doc : memIndexed.values())
        {
            addDocStats(doc, fieldDocCounts, fieldTotalTerms, fieldDfs);
            indexed.add(doc.toTextDocument());
        }

        List<Doc> liveList = new ArrayList<>(liveDocs.values());
        List<TextDocument> liveTexts = new ArrayList<>(liveList.size());
        for (Doc doc : liveList)
            liveTexts.add(doc.toTextDocument());
        for (int q = 0; q < 32; q++)
        {
            int colCount = rng.nextBoolean() ? 3 : 2;
            List<Integer> colOrder = new ArrayList<>(List.of(0, 1, 2));
            Collections.shuffle(colOrder, rng);
            int[] cols = new int[colCount];
            float[] weights = new float[colCount];
            for (int c = 0; c < colCount; c++)
            {
                cols[c] = colOrder.get(c);
                weights[c] = pickWeight(rng);
            }

            int wordCount = 1 + rng.nextInt(7);
            List<String> queryWords = new ArrayList<>(wordCount);
            for (int w = 0; w < wordCount; w++)
                queryWords.add(rng.nextInt(4) == 0 ? SKEWED[rng.nextInt(SKEWED.length)] : VOCAB[rng.nextInt(VOCAB_SIZE)]);
            String queryText = String.join(" ", queryWords);
            LinkedHashMap<String, Integer> distinctWords = new LinkedHashMap<>();
            for (String w : queryWords)
                distinctWords.merge(w, 1, Integer::sum);

            BM25Options.Type[] types = BM25Options.Type.values();
            BM25Options.Type type = types[q % types.length];
            float tieBreaker = pickTieBreaker(rng, type);
            int mode = q / types.length % 4;
            boolean useOr = mode == 1;
            int explicitMsm = mode == 2 ? Math.min(wordCount, 2) : -1;
            int effectiveMsm = mode == 0 ? wordCount : (mode == 1 ? 1 : (mode == 2 ? explicitMsm : Math.max(1, wordCount / 2)));
            String percentMsm = mode == 3 ? "50%" : null;
            int[] limitChoices = { 1, 5, 15, 50, 120 };
            // The rows that match only by a repeated word are among the last ones.
            boolean isRepeated = distinctWords.size() < wordCount;
            int limit = isRepeated ? 1000 : limitChoices[rng.nextInt(limitChoices.length)];
            int filterBucket = (q % 5 == 0) ? rng.nextInt(5) : -1;

            String cql = buildCql(cols, weights, queryText, limit, type, tieBreaker, useOr, explicitMsm, percentMsm, filterBucket);
            List<ScoredDoc> expected = expectedTopK(liveList,
                                                    liveTexts,
                                                    indexed,
                                                    fieldDocCounts,
                                                    fieldTotalTerms,
                                                    fieldDfs,
                                                    cols,
                                                    weights,
                                                    queryText,
                                                    distinctWords,
                                                    type,
                                                    tieBreaker,
                                                    mode == 0,
                                                    effectiveMsm,
                                                    filterBucket,
                                                    limit);

            UntypedResultSet actual = execute(cql);
            assertThat(actual.size()).as("overlap query #" + q + " " + cql).isEqualTo(expected.size());
            int rank = 0;
            for (UntypedResultSet.Row row : actual)
            {
                ScoredDoc exp = expected.get(rank++);
                assertThat(row.getInt("k"))
                    .as("overlap query #%d rank %d (%s)", q, rank, cql)
                    .isEqualTo(exp.key);
                assertThat(Float.floatToIntBits(row.getFloat("score()")))
                    .as("overlap query #%d rank %d key %d (%s)", q, rank, exp.key, cql)
                    .isEqualTo(Float.floatToIntBits(exp.score));
            }
        }
    }

    /**
     * Randomized bit-for-bit {@link TextScorer} parity for fuzzy and prefix BM25 options
     * ({@code fuzziness}, {@code prefix_length}, {@code max_expansions}, {@code prefix}) across
     * single-column and multi-column queries over multiple Format JA SSTables and a live memtable.
     */
    @Test
    public void testRandomizedFuzzyAndPrefixParity() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, bucket int, title text, body text, tags text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(bucket) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String[] patternVocab = {
            "cat", "cats", "cart", "car", "cta", "caterpillar", "catalog", "cast", "coat",
            "dog", "dogs", "dig", "dot", "dodge", "doggy",
            "search", "searching", "searcher", "serch", "sarch", "searc",
            "alpha", "alpa", "alpb", "alpine", "alphabets", "beta", "bata", "betta", "gamma", "gama",
            "red", "read", "ready", "reed", "blue", "blur", "bluer", "run", "running", "runner", "ran"
        };
        String[] queryPool = {
            "cat", "catt", "cta", "car", "dog", "dgo", "search", "serch", "sear",
            "alpha", "alpa", "alph", "beta", "bta", "red", "blu", "run", "runn", "absent"
        };

        Random rng = new Random(SEED ^ 0xF0221E55L);
        int sstableDocs = 400;
        int memDocs = 120;
        int totalDocs = sstableDocs + memDocs;
        Map<Integer, Doc> liveDocs = new HashMap<>(totalDocs);
        long[] fieldDocCounts = new long[3];
        long[] fieldTotalTerms = new long[3];
        List<TextDocument> indexed = new ArrayList<>();

        for (int s = 0; s < 2; s++)
        {
            Map<Integer, Doc> batch = new HashMap<>();
            for (int i = 0; i < sstableDocs / 2; i++)
            {
                int k = s * (sstableDocs / 2) + i;
                Doc doc = new Doc(k, k % 4);
                for (int f = 0; f < 3; f++)
                {
                    if (rng.nextDouble() < 0.90)
                    {
                        int len = 3 + rng.nextInt(10);
                        String[] toks = new String[len];
                        for (int j = 0; j < len; j++)
                            toks[j] = patternVocab[rng.nextInt(patternVocab.length)];
                        setFieldTokens(doc, f, toks);
                    }
                }
                insertWithoutTombstones(doc);
                liveDocs.put(k, doc);
                batch.put(k, doc);
            }
            if (s == 1)
            {
                // Apply overwrites and deletes across SSTables to exercise divided rows and isCut scoreRow parity.
                for (int u = 0; u < 25; u++)
                {
                    int target = rng.nextInt(sstableDocs / 2);
                    Doc existing = liveDocs.get(target);
                    if (existing == null || batch.containsKey(target))
                        continue;
                    if (rng.nextBoolean())
                    {
                        execute("DELETE FROM %s WHERE k = ?", target);
                        liveDocs.remove(target);
                    }
                    else
                    {
                        int col = rng.nextInt(3);
                        Doc delta = new Doc(target, existing.bucket);
                        String[] toks = { patternVocab[rng.nextInt(patternVocab.length)], patternVocab[rng.nextInt(patternVocab.length)], patternVocab[rng.nextInt(patternVocab.length)] };
                        setFieldTokens(delta, col, toks);
                        execute("INSERT INTO %s (k, " + COLUMNS[col] + ") VALUES (?, ?)", target, delta.text[col]);
                        existing.text[col] = delta.text[col];
                        existing.length[col] = delta.length[col];
                        existing.tf[col] = delta.tf[col];
                        batch.put(target, delta);
                    }
                }
            }
            flush();
            for (Doc doc : batch.values())
            {
                for (int f = 0; f < 3; f++)
                {
                    if (doc.text[f] != null)
                    {
                        fieldDocCounts[f]++;
                        fieldTotalTerms[f] += doc.length[f];
                    }
                }
                indexed.add(doc.toTextDocument());
            }
        }

        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore());
        SaiSharedRows sharedRows = group == null ? null : group.getOrCreateSharedRows();
        assertThat(sharedRows).isNotNull();
        sharedRows.awaitBackgroundCompare();

        for (int k = sstableDocs; k < totalDocs; k++)
        {
            Doc doc = new Doc(k, k % 4);
            for (int f = 0; f < 3; f++)
            {
                if (rng.nextDouble() < 0.90)
                {
                    int len = 3 + rng.nextInt(10);
                    String[] toks = new String[len];
                    for (int j = 0; j < len; j++)
                        toks[j] = patternVocab[rng.nextInt(patternVocab.length)];
                    setFieldTokens(doc, f, toks);
                }
            }
            insertWithoutTombstones(doc);
            liveDocs.put(k, doc);
            for (int f = 0; f < 3; f++)
            {
                if (doc.text[f] != null)
                {
                    fieldDocCounts[f]++;
                    fieldTotalTerms[f] += doc.length[f];
                }
            }
            indexed.add(doc.toTextDocument());
        }

        List<Doc> liveList = new ArrayList<>(liveDocs.values());
        List<TextDocument> liveTexts = new ArrayList<>(liveList.size());
        for (Doc doc : liveList)
            liveTexts.add(doc.toTextDocument());

        Texts.CountedWords counted = new Texts.CountedWords(indexed)
        {
            @Override
            public void addPath(TextStatistics statistics, int i, int path)
            {
                statistics.addPath(i, fieldDocCounts[path], fieldTotalTerms[path]);
            }
        };

        for (int q = 0; q < 40; q++)
        {
            int colCount = (q % 3 == 0) ? 1 : (rng.nextBoolean() ? 2 : 3);
            List<Integer> colOrder = new ArrayList<>(List.of(0, 1, 2));
            Collections.shuffle(colOrder, rng);
            int[] cols = new int[colCount];
            float[] weights = new float[colCount];
            for (int c = 0; c < colCount; c++)
            {
                cols[c] = colOrder.get(c);
                weights[c] = colCount == 1 ? 1.0f : pickWeight(rng);
            }

            int wordCount = 1 + rng.nextInt(3);
            List<String> pool = new ArrayList<>(List.of(queryPool));
            Collections.shuffle(pool, rng);
            String queryText = String.join(" ", pool.subList(0, wordCount));
            if (rng.nextBoolean())
                queryText = pool.get(0) + ' ' + queryText;

            int patternMode = q % 4;
            int maxEdits = 0;
            boolean areEditsExact = false;
            String fuzzStr = null;
            if (patternMode == 0 || patternMode == 2 || patternMode == 3)
            {
                int fuzzChoice = rng.nextInt(3);
                if (fuzzChoice == 0)
                {
                    fuzzStr = "AUTO";
                    maxEdits = 2;
                    areEditsExact = false;
                }
                else
                {
                    fuzzStr = Integer.toString(fuzzChoice);
                    maxEdits = fuzzChoice;
                    areEditsExact = true;
                }
            }
            int prefixLength = maxEdits > 0 ? rng.nextInt(3) : 0;
            boolean hasPrefix = patternMode == 1 || patternMode == 2 || patternMode == 3;
            Integer maxExpansions = null;
            int meChoice = rng.nextInt(4);
            if (meChoice == 1)
                maxExpansions = 2;
            else if (meChoice == 2)
                maxExpansions = 5;
            else if (meChoice == 3)
                maxExpansions = 20;

            BM25Options.Type type = BM25Options.Type.BEST_FIELDS_PER_WORD;
            float tieBreaker = 0.0f;
            boolean isCrossFields = false;
            boolean isOfOnePath = false;
            float shareOfOtherPaths = 0.0f;
            int minWords = rng.nextInt(3); // AND (0), OR (1) or minimum_should_match
            if (colCount > 1)
            {
                int tChoice = (q / 4) % 4;
                if (tChoice == 0)
                {
                    type = BM25Options.Type.BEST_FIELDS_PER_WORD;
                    tieBreaker = rng.nextBoolean() ? 0.0f : 0.3f;
                    shareOfOtherPaths = tieBreaker;
                }
                else if (tChoice == 1)
                {
                    type = BM25Options.Type.CROSS_FIELDS;
                    isCrossFields = true;
                    tieBreaker = rng.nextBoolean() ? 0.0f : 0.5f;
                    shareOfOtherPaths = tieBreaker;
                }
                else if (tChoice == 2)
                {
                    type = BM25Options.Type.BEST_FIELDS;
                    isOfOnePath = true;
                }
                else
                {
                    type = BM25Options.Type.MOST_FIELDS;
                    minWords = 1;
                    shareOfOtherPaths = 1.0f;
                }
            }

            int limit = new int[]{ 3, 10, 30 }[rng.nextInt(3)];
            int filterBucket = (q % 5 == 0) ? rng.nextInt(4) : -1;

            StringBuilder sb = new StringBuilder("SELECT k, score() FROM %s");
            if (filterBucket >= 0)
                sb.append(" WHERE bucket = ").append(filterBucket);
            sb.append(" ORDER BY ");
            if (colCount == 1)
            {
                sb.append(COLUMNS[cols[0]]);
            }
            else
            {
                sb.append('(');
                for (int i = 0; i < colCount; i++)
                {
                    if (i > 0)
                        sb.append(", ");
                    sb.append(COLUMNS[cols[i]]);
                    if (weights[i] != 1.0f)
                        sb.append(String.format(Locale.ROOT, " ^ %.2f", weights[i]));
                }
                sb.append(')');
            }
            sb.append(" BM25 OF '").append(queryText).append("' LIMIT ").append(limit);

            List<String> optParts = new ArrayList<>();
            if (minWords == 1)
                optParts.add("'operator': 'OR'");
            else if (minWords > 1)
                optParts.add("'minimum_should_match': '" + minWords + '\'');
            if (colCount > 1 && type != BM25Options.Type.BEST_FIELDS_PER_WORD)
                optParts.add("'type': '" + type.cqlName + '\'');
            if (colCount > 1 && tieBreaker > 0.0f)
                optParts.add("'tie_breaker': '" + tieBreaker + '\'');
            if (fuzzStr != null)
            {
                optParts.add("'fuzziness': '" + fuzzStr + '\'');
                if (prefixLength > 0)
                    optParts.add("'prefix_length': '" + prefixLength + '\'');
            }
            if (hasPrefix)
                optParts.add("'prefix': 'true'");
            if (maxExpansions != null)
                optParts.add("'max_expansions': '" + maxExpansions + '\'');
            sb.append(" WITH bm25_options = {").append(String.join(", ", optParts)).append('}');
            String cql = sb.toString();

            Map<String, Float> pathWeights = new LinkedHashMap<>();
            for (int c = 0; c < colCount; c++)
                pathWeights.put(COLUMNS[cols[c]], weights[c]);
            int effectiveMinWords = minWords;
            TextQuery.Options tqOpts = new TextQuery.Options(effectiveMinWords == 0,
                                                             effectiveMinWords == 0 ? null : words -> effectiveMinWords,
                                                             maxEdits, prefixLength, areEditsExact, hasPrefix, maxExpansions,
                                                             isCrossFields, shareOfOtherPaths, isOfOnePath);
            TextQuery tq = PATHS.query(queryText, pathWeights, tqOpts);
            TextStatistics stats = TextStatistics.of(tq, Collections.singletonList(counted), steps -> {});
            TextScorer scorer = new TextScorer(RankedText.of(tq, stats, false));

            List<ScoredDoc> expected = new ArrayList<>();
            for (int i = 0; i < liveList.size(); i++)
            {
                Doc doc = liveList.get(i);
                if (filterBucket >= 0 && doc.bucket != filterBucket)
                    continue;
                float score = scorer.score(liveTexts.get(i));
                if (!Float.isNaN(score))
                    expected.add(new ScoredDoc(doc.key, doc.decoratedKey, score));
            }
            expected.sort(ScoredDoc.COMPARATOR);
            if (expected.size() > limit)
                expected = expected.subList(0, limit);

            UntypedResultSet actual = execute(cql);
            assertThat(actual.size()).as("pattern fuzz #" + q + " " + cql).isEqualTo(expected.size());
            int rank = 0;
            for (UntypedResultSet.Row row : actual)
            {
                ScoredDoc exp = expected.get(rank++);
                assertThat(row.getInt("k"))
                    .as("pattern fuzz #%d rank %d (%s)", q, rank, cql)
                    .isEqualTo(exp.key);
                assertThat(Float.floatToIntBits(row.getFloat("score()")))
                    .as("pattern fuzz #%d rank %d key %d (%s)", q, rank, exp.key, cql)
                    .isEqualTo(Float.floatToIntBits(exp.score));
            }
        }
    }

    private static void addDocStats(Doc doc,
                                    long[] fieldDocCounts,
                                    long[] fieldTotalTerms,
                                    Map<String, Long>[] fieldDfs)
    {
        for (int f = 0; f < 3; f++)
        {
            if (doc.text[f] == null)
                continue;
            fieldDocCounts[f]++;
            fieldTotalTerms[f] += doc.length[f];
            for (String term : doc.tf[f].keySet())
                fieldDfs[f].merge(term, 1L, Long::sum);
        }
    }

    private static float pickWeight(Random rng)
    {
        switch (rng.nextInt(6))
        {
            case 0:
                return 1.0f;
            case 1:
                return 0.05f;
            case 2:
                return 0.5f;
            case 3:
                return 2.5f;
            case 4:
                return 12.0f;
            default:
                return 50.0f;
        }
    }

    private static void populateField(Doc doc,
                                      int field,
                                      Random rng,
                                      boolean tieCluster,
                                      double presentProb,
                                      int minLen,
                                      int maxLen)
    {
        if (!tieCluster && rng.nextDouble() > presentProb)
            return;

        if (tieCluster)
        {
            String fixed = field == 0
                           ? "tok0 tok1 tok4 tok14"
                           : field == 1
                             ? "tok0 tok1 tok2 tok5 tok6 tok15 tok26 pad0 pad1 pad2 pad3 pad4"
                             : "tok0 tok4 tok14 tok27";
            setFieldTokens(doc, field, fixed.split(" "));
            return;
        }

        int len = minLen + rng.nextInt(maxLen - minLen + 1);
        List<String> tokens = new ArrayList<>(len);
        // Give very common words >80% frequency in body (and >72% in title/tags)
        // so posting lists span > 16 blocks (>= 2,048 postings) in a 2,500-row segment.
        for (int c = 0; c < 4; c++)
        {
            double p = field == 1 ? 0.88 - c * 0.02 : 0.72 - c * 0.05;
            if (rng.nextDouble() < p)
            {
                int reps = 1 + (rng.nextInt(10) == 0 ? rng.nextInt(3) : 0);
                for (int r = 0; r < reps && tokens.size() < len; r++)
                    tokens.add(VOCAB[c]);
            }
        }
        while (tokens.size() < len)
        {
            int draw = rng.nextInt(100);
            String tok;
            if (draw < 35)
                tok = VOCAB[4 + rng.nextInt(10)];            // medium (~15-40% DF)
            else if (draw < 55)
                tok = VOCAB[14 + rng.nextInt(12)];           // rare (~2-8% DF)
            else if (draw < 60)
                tok = VOCAB[26 + rng.nextInt(4)];            // very rare
            else
                tok = "pad" + rng.nextInt(40);               // filler tokens for realistic doc lengths
            tokens.add(tok);
        }
        for (int i = 0; i < SKEWED.length; i++)
        {
            if (rng.nextDouble() < SKEWED_DENSITIES[(i + field) % 3])
                tokens.addAll(Collections.nCopies(rng.nextInt(50) == 0 ? 8 : 1, SKEWED[i]));
        }
        setFieldTokens(doc, field, tokens.toArray(new String[0]));
    }

    private static void setFieldTokens(Doc doc, int field, String[] tokens)
    {
        doc.text[field] = String.join(" ", tokens);
        doc.length[field] = tokens.length;
        Map<String, Integer> tf = new HashMap<>();
        for (String tok : tokens)
            tf.merge(tok, 1, Integer::sum);
        doc.tf[field] = tf;
    }

    private void insertWithoutTombstones(Doc doc) throws Throwable
    {
        StringBuilder cols = new StringBuilder("k, bucket");
        StringBuilder vals = new StringBuilder("?, ?");
        List<Object> params = new ArrayList<>(5);
        params.add(doc.key);
        params.add(doc.bucket);
        for (int f = 0; f < 3; f++)
        {
            if (doc.text[f] != null)
            {
                cols.append(", ").append(COLUMNS[f]);
                vals.append(", ?");
                params.add(doc.text[f]);
            }
        }
        execute("INSERT INTO %s (" + cols + ") VALUES (" + vals + ")", params.toArray());
    }

    private static float pickTieBreaker(Random rng, BM25Options.Type type)
    {
        if (type == BM25Options.Type.MOST_FIELDS)
            return 0.0f;
        switch (rng.nextInt(4))
        {
            case 0:
                return 0.0f;
            case 1:
                return 0.25f;
            case 2:
                return 0.5f;
            default:
                return 1.0f;
        }
    }

    private static String buildCql(int[] cols,
                                   float[] weights,
                                   String queryText,
                                   int limit,
                                   BM25Options.Type type,
                                   float tieBreaker,
                                   boolean useOr,
                                   int explicitMsm,
                                   String percentMsm,
                                   int filterBucket)
    {
        StringBuilder sb = new StringBuilder("SELECT k, score() FROM %s");
        if (filterBucket >= 0)
            sb.append(" WHERE bucket = ").append(filterBucket);
        sb.append(" ORDER BY (");
        for (int i = 0; i < cols.length; i++)
        {
            if (i > 0)
                sb.append(", ");
            sb.append(COLUMNS[cols[i]]);
            if (weights[i] != 1.0f)
                sb.append(String.format(Locale.ROOT, " ^ %.2f", weights[i]));
        }
        sb.append(") BM25 OF '").append(queryText).append("' LIMIT ").append(limit);

        List<String> opts = new ArrayList<>();
        if (type != BM25Options.Type.BEST_FIELDS_PER_WORD)
            opts.add("'type': '" + type.cqlName + '\'');
        if (tieBreaker > 0.0f)
            opts.add("'tie_breaker': '" + tieBreaker + '\'');
        if (useOr)
            opts.add("'operator': 'OR'");
        if (explicitMsm > 0)
            opts.add("'minimum_should_match': '" + explicitMsm + '\'');
        if (percentMsm != null)
            opts.add("'minimum_should_match': '" + percentMsm.replace("%", "%%") + '\'');
        if (!opts.isEmpty())
            sb.append(" WITH bm25_options = {").append(String.join(", ", opts)).append('}');
        return sb.toString();
    }

    /**
     * Scores every document with {@link TextScorer}, or with {@link #scorePerColumn} for what it doesn't support.
     *
     * @param texts of the documents
     * @param indexed the texts that the statistics count, with those that later writes replaced
     */
    private static List<ScoredDoc> expectedTopK(List<Doc> docs,
                                                List<TextDocument> texts,
                                                List<TextDocument> indexed,
                                                long[] fieldDocCounts,
                                                long[] fieldTotalTerms,
                                                Map<String, Long>[] fieldDfs,
                                                int[] cols,
                                                float[] weights,
                                                String queryText,
                                                LinkedHashMap<String, Integer> distinctWords,
                                                BM25Options.Type type,
                                                float tieBreaker,
                                                boolean isAnd,
                                                int minimumShouldMatch,
                                                int filterBucket,
                                                int limit) throws Exception
    {
        if (minimumShouldMatch > queryText.split(" ").length)
            return Collections.emptyList();

        boolean isBestFields = type == BM25Options.Type.BEST_FIELDS;
        boolean isMostFields = type == BM25Options.Type.MOST_FIELDS;
        int minWords = isAnd ? 0 : minimumShouldMatch;
        TextScorer scorer = null;
        if (isMostFields)
        {
            if (minWords == 1)
                scorer = textScorer(indexed, fieldDocCounts, fieldTotalTerms, cols, weights, queryText, minWords, false, 1.0f, false);
        }
        else if (!isBestFields)
        {
            boolean isCrossFields = type == BM25Options.Type.CROSS_FIELDS;
            scorer = textScorer(indexed, fieldDocCounts, fieldTotalTerms, cols, weights, queryText, minWords, isCrossFields, tieBreaker, false);
        }
        else if (tieBreaker == 0.0f)
        {
            scorer = textScorer(indexed, fieldDocCounts, fieldTotalTerms, cols, weights, queryText, minWords, false, 0.0f, true);
        }

        int colCount = cols.length;
        float[][] lengthFactors = new float[colCount][];
        float[][] wordWeights = new float[colCount][distinctWords.size()];
        for (int c = 0; c < colCount; c++)
        {
            int f = cols[c];
            lengthFactors[c] = RankedText.lengthFactors(RankedText.averageLength(fieldDocCounts[f], fieldTotalTerms[f]));
            int w = 0;
            for (String word : distinctWords.keySet())
                wordWeights[c][w++] = RankedText.wordWeight(fieldDfs[f].getOrDefault(word, 0L), fieldDocCounts[f], weights[c]);
        }

        List<ScoredDoc> matches = new ArrayList<>();
        for (int i = 0; i < docs.size(); i++)
        {
            Doc doc = docs.get(i);
            if (filterBucket >= 0 && doc.bucket != filterBucket)
                continue;
            float score = scorer != null
                          ? scorer.score(texts.get(i))
                          : scorePerColumn(doc, cols, lengthFactors, wordWeights, distinctWords, isMostFields, tieBreaker, minimumShouldMatch);
            if (!Float.isNaN(score))
                matches.add(new ScoredDoc(doc.key, doc.decoratedKey, score));
        }
        matches.sort(ScoredDoc.COMPARATOR);
        return matches.size() <= limit ? matches : matches.subList(0, limit);
    }

    /**
     * @param minWords 0 for all words
     */
    private static TextScorer textScorer(List<TextDocument> indexed,
                                         long[] fieldDocCounts,
                                         long[] fieldTotalTerms,
                                         int[] cols,
                                         float[] weights,
                                         String queryText,
                                         int minWords,
                                         boolean isCrossFields,
                                         float shareOfOtherPaths,
                                         boolean isOfOnePath) throws Exception
    {
        Map<String, Float> pathWeights = new LinkedHashMap<>();
        for (int c = 0; c < cols.length; c++)
            pathWeights.put(COLUMNS[cols[c]], weights[c]);
        TextQuery.Options options = new TextQuery.Options(minWords == 0, minWords == 0 ? null : words -> minWords, 0, 1, false, false, null,
                                                          isCrossFields, shareOfOtherPaths, isOfOnePath);
        TextQuery query = PATHS.query(queryText, pathWeights, options);
        // The lengths of long texts are rounded in a TextDocument, and exact in the statistics of the index.
        Texts.CountedWords counted = new Texts.CountedWords(indexed)
        {
            @Override
            public void addPath(TextStatistics statistics, int i, int path)
            {
                statistics.addPath(i, fieldDocCounts[path], fieldTotalTerms[path]);
            }
        };
        TextStatistics statistics = TextStatistics.of(query, Collections.singletonList(counted), steps -> {});
        return new TextScorer(RankedText.of(query, statistics, false));
    }

    private static float scorePerColumn(Doc doc,
                                        int[] cols,
                                        float[][] lengthFactors,
                                        float[][] wordWeights,
                                        LinkedHashMap<String, Integer> distinctWords,
                                        boolean isMostFields,
                                        float tieBreaker,
                                        int minimumShouldMatch)
    {
        double best = 0.0;
        double sum = 0.0;
        for (int c = 0; c < cols.length; c++)
        {
            Map<String, Integer> frequencies = doc.tf[cols[c]];
            if (frequencies == null)
                continue;
            float lengthFactor = lengthFactors[c][V10Bm25Impacts.encodeNorm(doc.length[cols[c]]) & 0xFF];
            int found = 0;
            int w = 0;
            double ofColumn = 0.0;
            for (Map.Entry<String, Integer> word : distinctWords.entrySet())
            {
                float weight = wordWeights[c][w++];
                Integer frequency = frequencies.get(word.getKey());
                if (frequency == null)
                    continue;
                found += word.getValue();
                float part = isMostFields || tieBreaker > 0.0f ? RankedText.partWithShare(weight, frequency, lengthFactor) : RankedText.part(weight, frequency, lengthFactor);
                ofColumn += (double) part * word.getValue();
            }
            if (found >= minimumShouldMatch)
            {
                best = Math.max(best, ofColumn);
                sum += ofColumn;
            }
        }
        if (sum == 0.0)
            return Float.NaN;
        return (float) (isMostFields ? sum : best + (double) tieBreaker * (sum - best));
    }
}
