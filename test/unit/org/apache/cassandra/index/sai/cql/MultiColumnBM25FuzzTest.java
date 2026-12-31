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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SaiSharedRows;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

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
    private static final int NUM_QUERIES = 40;
    private static final String[] COLUMNS = { "title", "body", "tags" };
    private static final int VOCAB_SIZE = 30;
    private static final String[] VOCAB = buildVocab();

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

        int half = NUM_DOCS / 2;
        for (int idx = 0; idx < NUM_DOCS; idx++)
        {
            Doc doc = docs.get(idx);
            // Force periodic exact-tie clusters to exercise deterministic PrimaryKey tie-breaking.
            boolean tieCluster = (idx % 97) < 4;
            populateField(doc, 0, rng, tieCluster, 0.90, 4, 18);
            populateField(doc, 1, rng, tieCluster, 1.00, 12, 75);
            populateField(doc, 2, rng, tieCluster, 0.85, 3, 12);

            for (int f = 0; f < 3; f++)
            {
                if (doc.text[f] == null)
                    continue;
                fieldDocCounts[f]++;
                fieldTotalTerms[f] += doc.length[f];
                for (String term : doc.tf[f].keySet())
                    fieldDfs[f].merge(term, 1L, Long::sum);
            }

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

            int wordCount = 4 + rng.nextInt(7); // 4..10 query words
            List<String> queryWords = new ArrayList<>(wordCount);
            for (int w = 0; w < wordCount; w++)
            {
                int tier = rng.nextInt(10);
                if (tier < 3)
                    queryWords.add(VOCAB[rng.nextInt(4)]);            // very common (coarse skip pyramid)
                else if (tier < 7)
                    queryWords.add(VOCAB[4 + rng.nextInt(10)]);       // medium
                else if (tier < 9)
                    queryWords.add(VOCAB[14 + rng.nextInt(12)]);      // rare
                else
                    queryWords.add(rng.nextBoolean() ? VOCAB[26 + rng.nextInt(4)] : "absentword");
            }
            // Occasionally duplicate a word to test multiplicity alignment.
            if (rng.nextInt(4) == 0)
                queryWords.set(wordCount - 1, queryWords.get(0));

            String queryText = String.join(" ", queryWords);
            LinkedHashMap<String, Integer> distinctWords = new LinkedHashMap<>();
            for (String w : queryWords)
                distinctWords.merge(w, 1, Integer::sum);
            int distinctCount = distinctWords.size();

            boolean crossFields = rng.nextBoolean();
            int mode = q % 6;
            boolean useOr = mode == 1;
            int explicitMsm = -1;
            String percentMsm = null;
            int effectiveMsm;
            if (mode == 0)
            {
                // Default AND
                effectiveMsm = distinctCount;
            }
            else if (mode == 1)
            {
                // OR (minimum_should_match = 1)
                effectiveMsm = 1;
            }
            else if (mode == 2 || mode == 3)
            {
                // Explicit integer minimum_should_match in [2, distinctCount - 1]
                explicitMsm = Math.min(distinctCount, 2 + rng.nextInt(Math.max(1, distinctCount - 1)));
                effectiveMsm = explicitMsm;
            }
            else if (mode == 4)
            {
                int pct = 25 + rng.nextInt(60); // 25%..84%
                percentMsm = pct + "%";
                effectiveMsm = Math.max(1, (int) ((long) distinctCount * pct / 100));
            }
            else
            {
                // Negative / high threshold including impossible > distinctCount
                explicitMsm = distinctCount + 1;
                effectiveMsm = explicitMsm;
            }

            int[] limitChoices = { 1, 3, 7, 15, 40, 120, 300 };
            int limit = limitChoices[rng.nextInt(limitChoices.length)];
            int filterBucket = (q % 5 == 0) ? rng.nextInt(5) : -1;

            String cql = buildCql(cols, weights, queryText, limit, crossFields, useOr, explicitMsm, percentMsm, filterBucket);
            List<ScoredDoc> expected = bruteForceTopK(docs,
                                                      fieldDocCounts,
                                                      fieldTotalTerms,
                                                      fieldDfs,
                                                      cols,
                                                      weights,
                                                      distinctWords,
                                                      crossFields,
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
            for (Doc indexed : batchIndexed.values())
                addDocStats(indexed, fieldDocCounts, fieldTotalTerms, fieldDfs);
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
        for (Doc indexed : memIndexed.values())
            addDocStats(indexed, fieldDocCounts, fieldTotalTerms, fieldDfs);

        List<Doc> liveList = new ArrayList<>(liveDocs.values());
        for (int q = 0; q < 30; q++)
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

            int wordCount = 3 + rng.nextInt(5);
            List<String> queryWords = new ArrayList<>(wordCount);
            for (int w = 0; w < wordCount; w++)
                queryWords.add(VOCAB[rng.nextInt(VOCAB_SIZE)]);
            String queryText = String.join(" ", queryWords);
            LinkedHashMap<String, Integer> distinctWords = new LinkedHashMap<>();
            for (String w : queryWords)
                distinctWords.merge(w, 1, Integer::sum);
            int distinctCount = distinctWords.size();

            boolean crossFields = rng.nextBoolean();
            int mode = q % 4;
            boolean useOr = mode == 1;
            int explicitMsm = mode == 2 ? Math.min(distinctCount, 2) : -1;
            int effectiveMsm = mode == 0 ? distinctCount : (mode == 1 ? 1 : (mode == 2 ? explicitMsm : Math.max(1, distinctCount / 2)));
            String percentMsm = mode == 3 ? "50%" : null;
            int[] limitChoices = { 1, 5, 15, 50, 120 };
            int limit = limitChoices[rng.nextInt(limitChoices.length)];
            int filterBucket = (q % 5 == 0) ? rng.nextInt(5) : -1;

            String cql = buildCql(cols, weights, queryText, limit, crossFields, useOr, explicitMsm, percentMsm, filterBucket);
            List<ScoredDoc> expected = bruteForceTopK(liveList,
                                                      fieldDocCounts,
                                                      fieldTotalTerms,
                                                      fieldDfs,
                                                      cols,
                                                      weights,
                                                      distinctWords,
                                                      crossFields,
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

    private static String buildCql(int[] cols,
                                   float[] weights,
                                   String queryText,
                                   int limit,
                                   boolean crossFields,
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
        if (crossFields)
            opts.add("'type': 'cross_fields'");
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
     * Brute-force reference scorer that scans every document with zero skipping or pruning.
     */
    private static List<ScoredDoc> bruteForceTopK(List<Doc> docs,
                                                  long[] fieldDocCounts,
                                                  long[] fieldTotalTerms,
                                                  Map<String, Long>[] fieldDfs,
                                                  int[] cols,
                                                  float[] weights,
                                                  LinkedHashMap<String, Integer> distinctWords,
                                                  boolean crossFields,
                                                  int minimumShouldMatch,
                                                  int filterBucket,
                                                  int limit)
    {
        int colCount = cols.length;
        int wordCount = distinctWords.size();
        if (wordCount == 0 || minimumShouldMatch > wordCount)
            return Collections.emptyList();

        float[][] lengthFactors = new float[colCount][];
        long maxDocs = 0L;
        for (int c = 0; c < colCount; c++)
        {
            int f = cols[c];
            float avgLen = RankedText.averageLength(fieldDocCounts[f], fieldTotalTerms[f]);
            lengthFactors[c] = RankedText.lengthFactors(avgLen);
            if (fieldDocCounts[f] > maxDocs)
                maxDocs = fieldDocCounts[f];
        }

        String[] words = new String[wordCount];
        int[] mults = new int[wordCount];
        int wi = 0;
        for (Map.Entry<String, Integer> e : distinctWords.entrySet())
        {
            words[wi] = e.getKey();
            mults[wi] = e.getValue();
            wi++;
        }

        float[][] wordWeights = new float[wordCount][colCount];
        for (int w = 0; w < wordCount; w++)
        {
            long crossDf = 0L;
            long[] perColDf = new long[colCount];
            for (int c = 0; c < colCount; c++)
            {
                long df = fieldDfs[cols[c]].getOrDefault(words[w], 0L);
                perColDf[c] = df;
                if (df > crossDf)
                    crossDf = df;
            }
            for (int c = 0; c < colCount; c++)
            {
                long df = crossFields ? crossDf : perColDf[c];
                long dc = crossFields ? maxDocs : fieldDocCounts[cols[c]];
                wordWeights[w][c] = RankedText.wordWeight(df, dc, weights[c]);
            }
        }

        List<ScoredDoc> matches = new ArrayList<>();
        for (Doc doc : docs)
        {
            if (filterBucket >= 0 && doc.bucket != filterBucket)
                continue;
            double sum = 0.0;
            int matchedWords = 0;
            for (int w = 0; w < wordCount; w++)
            {
                float best = Float.NaN;
                for (int c = 0; c < colCount; c++)
                {
                    int f = cols[c];
                    Map<String, Integer> tfMap = doc.tf[f];
                    if (tfMap == null)
                        continue;
                    Integer tf = tfMap.get(words[w]);
                    if (tf == null || tf <= 0)
                        continue;
                    byte norm = V10Bm25Impacts.encodeNorm(doc.length[f]);
                    float lf = lengthFactors[c][norm & 0xFF];
                    float part = RankedText.part(wordWeights[w][c], tf, lf);
                    if (Float.isNaN(best) || part > best)
                        best = part;
                }
                if (!Float.isNaN(best))
                {
                    matchedWords++;
                    sum += (double) best * mults[w];
                }
            }
            if (matchedWords >= minimumShouldMatch)
                matches.add(new ScoredDoc(doc.key, doc.decoratedKey, (float) sum));
        }

        matches.sort(ScoredDoc.COMPARATOR);
        return matches.size() <= limit ? matches : matches.subList(0, limit);
    }
}
