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

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Differential parity, update/delete, concurrency, guardrail, and flush tests comparing
 * format JA {@link CompactTextMemtableIndex} against format GA {@link TrieMemtableIndex}.
 */
public class CompactTextMemtableIndexTest extends SAITester
{
    private StorageCompatibilityMode savedMode;
    private String savedStringTermWarn;
    private String savedStringTermFail;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        savedStringTermWarn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        savedStringTermFail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        Guardrails.instance.setSaiStringTermSizeThreshold(savedStringTermWarn, savedStringTermFail);
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    @Test
    public void testQueryAndBm25ParityMemtableAndFlushed() throws Throwable
    {
        Random rng = new Random(20261229L);
        String[] vocab = { "alpha", "alpine", "albatross", "beta", "betray", "gamma", "delta", "epsilon",
                           "unicod\u00e9", "caf\u00e9", "rareterm", "zephyr", "the", "and", "of" };
        List<Object[]> rows = new ArrayList<>();
        for (int pk = 0; pk < 100; pk++)
        {
            for (int ck = 0; ck < 3; ck++)
            {
                int cat = (pk + ck) % 5;
                String body;
                if (pk % 25 == 0 && ck == 0)
                    body = "the and of in to";
                else if (pk % 25 == 1 && ck == 0)
                    body = "";
                else if (pk % 25 == 2 && ck == 0)
                    body = null;
                else
                {
                    int len = 1 + rng.nextInt(14);
                    StringBuilder sb = new StringBuilder();
                    for (int w = 0; w < len; w++)
                    {
                        if (w > 0)
                            sb.append(' ');
                        sb.append(vocab[rng.nextInt(vocab.length)]);
                    }
                    body = sb.toString();
                }
                rows.add(new Object[]{ pk, ck, cat, body });
            }
        }

        String trieTable = createAndPopulateParityTable(Version.GA, "english", rows);
        String compactTable = createAndPopulateParityTable(Version.JA, "english", rows);

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        assertAllQueriesMatch(trieTable, compactTable, "memtable");

        SAIUtil.setCurrentVersion(Version.GA);
        flush(KEYSPACE, trieTable);
        SAIUtil.setCurrentVersion(Version.JA);
        flush(KEYSPACE, compactTable);

        assertAllQueriesMatch(trieTable, compactTable, "flushed");
    }

    @Test
    public void testUpdatesDeletesAndTombstones() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        String trieTable = createParityTable("english");
        applyMutationSequence(trieTable);

        SAIUtil.setCurrentVersion(Version.JA);
        String compactTable = createParityTable("english");
        applyMutationSequence(compactTable);

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        assertAllQueriesMatch(trieTable, compactTable, "mutated-memtable");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'phoenix' LIMIT 20",
                              "phoenix-memtable");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha delta' LIMIT 20 WITH bm25_options = {'operator': 'OR'}",
                              "or-memtable");

        SAIUtil.setCurrentVersion(Version.GA);
        flush(KEYSPACE, trieTable);
        SAIUtil.setCurrentVersion(Version.JA);
        flush(KEYSPACE, compactTable);

        assertAllQueriesMatch(trieTable, compactTable, "mutated-flushed");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'phoenix' LIMIT 20",
                              "phoenix-flushed");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha delta' LIMIT 20 WITH bm25_options = {'operator': 'OR'}",
                              "or-flushed");
    }

    private void applyMutationSequence(String table)
    {
        String fq = KEYSPACE + '.' + table;
        for (int pk = 0; pk < 30; pk++)
        {
            for (int ck = 0; ck < 4; ck++)
            {
                String text = "alpha beta gamma token" + pk + " item" + ck;
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, ?, ?, ?)", pk, ck, pk % 3, text);
            }
        }
        execute("UPDATE " + fq + " SET body = 'alpha' WHERE pk = 1 AND ck = 0");
        execute("UPDATE " + fq + " SET body = 'alpha alpha alpha delta epsilon omega' WHERE pk = 2 AND ck = 1");
        execute("UPDATE " + fq + " SET body = 'alpha' WHERE pk = 1 AND ck = 0");
        execute("UPDATE " + fq + " SET body = 'the and of in to' WHERE pk = 3 AND ck = 0");
        execute("UPDATE " + fq + " SET body = '' WHERE pk = 4 AND ck = 0");
        execute("UPDATE " + fq + " SET body = null WHERE pk = 5 AND ck = 0");
        execute("DELETE FROM " + fq + " WHERE pk = 6 AND ck = 2");
        execute("DELETE FROM " + fq + " WHERE pk = 7 AND ck >= 1 AND ck <= 2");
        execute("DELETE FROM " + fq + " WHERE pk = 8");
        execute("DELETE FROM " + fq + " WHERE pk = 9");
        execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (9, 0, 1, 'phoenix reborn alpha')");
        execute("UPDATE " + fq + " SET body = null WHERE pk = 10 AND ck = 0");
        execute("UPDATE " + fq + " SET body = 'delta phoenix' WHERE pk = 10 AND ck = 0");
    }

    @Test
    public void testAllDeletedFlushesCleanly() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        execute("INSERT INTO %s (pk, body) VALUES (1, 'ephemeral word')");
        execute("INSERT INTO %s (pk, body) VALUES (2, 'another word')");
        assertMemtableIndexType(table, "body", CompactTextMemtableIndex.class);

        execute("DELETE FROM %s WHERE pk = 1");
        execute("UPDATE %s SET body = null WHERE pk = 2");

        assertEmpty(execute("SELECT pk FROM %s WHERE body : 'word'"));
        assertEmpty(execute("SELECT pk FROM %s ORDER BY body BM25 OF 'word' LIMIT 10"));

        flush(KEYSPACE, table);

        assertEmpty(execute("SELECT pk FROM %s WHERE body : 'word'"));
        assertEmpty(execute("SELECT pk FROM %s ORDER BY body BM25 OF 'word' LIMIT 10"));
    }

    @Test
    public void testCustomHtmlStripAndEnglishAnalyzer() throws Throwable
    {
        String customAnalyzer = "{\"charFilters\": [{\"name\": \"htmlStrip\"}], " +
                                "\"tokenizer\": {\"name\": \"standard\"}, " +
                                "\"filters\": [{\"name\": \"lowercase\"}, {\"name\": \"englishPossessive\"}, {\"name\": \"porterStem\"}]}";
        String[] docs = {
            "<p>Running Cassandra's distributed indexes quickly</p>",
            "<div>Distributed searching and indexing engines</div>",
            "<b>Quick brown foxes jumping over Cassandra</b>"
        };

        SAIUtil.setCurrentVersion(Version.GA);
        String trieTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + customAnalyzer + "'}");
        for (int i = 0; i < docs.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + trieTable + " (pk, body) VALUES (?, ?)", i, docs[i]);

        SAIUtil.setCurrentVersion(Version.JA);
        String compactTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + customAnalyzer + "'}");
        for (int i = 0; i < docs.length; i++)
            execute("INSERT INTO " + KEYSPACE + '.' + compactTable + " (pk, body) VALUES (?, ?)", i, docs[i]);

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        String bm25Query = "SELECT pk, score() FROM %s ORDER BY body BM25 OF 'running distributed cassandra' LIMIT 10 WITH bm25_options = {'operator': 'OR'}";
        assertBm25ScoresMatch(trieTable, compactTable, bm25Query, "custom-memtable");

        SAIUtil.setCurrentVersion(Version.GA);
        flush(KEYSPACE, trieTable);
        SAIUtil.setCurrentVersion(Version.JA);
        flush(KEYSPACE, compactTable);

        assertBm25ScoresMatch(trieTable, compactTable, bm25Query, "custom-flushed");
    }

    @Test
    public void testOversizedAnalyzedValueAndSingleTermSkipped() throws Throwable
    {
        Guardrails.instance.setSaiStringTermSizeThreshold("512B", "1KiB");
        String whitespaceAnalyzer = "{\"tokenizer\": {\"name\": \"whitespace\", \"args\": {\"maxTokenLen\": \"2048\"}}}";

        StringBuilder huge = new StringBuilder();
        long hugeTokenBytes = 0;
        for (int i = 0; hugeTokenBytes <= IndexContext.maxAnalyzedSize(Version.JA); i++)
        {
            String word = "longword" + i;
            huge.append(word).append(' ');
            hugeTokenBytes += word.length();
        }
        String oversizedDoc = huge.toString();
        String singleOversizedTerm = "alpha " + "z".repeat(1500) + " beta";

        // Internal CQLTester writes bypass client guardrails so oversized terms reach the memtable index.
        String trieTable = null;
        String compactTable = null;
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            String table = createTable("CREATE TABLE %s (pk int, ck int, cat int, body text, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + whitespaceAnalyzer + "'}");
            createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
            if (version == Version.GA)
                trieTable = table;
            else
                compactTable = table;
            String fq = KEYSPACE + '.' + table;
            execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (1, 0, 1, 'normal alpha')");
            execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (2, 0, 1, ?)", oversizedDoc);
            execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (3, 0, 1, ?)", singleOversizedTerm);
        }

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        String filteredBm25 = "SELECT pk, ck, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'alpha' LIMIT 10";
        String unfilteredBm25 = "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10";
        for (String phase : new String[]{ "memtable", "flushed" })
        {
            if (phase.equals("flushed"))
            {
                SAIUtil.setCurrentVersion(Version.GA);
                flush(KEYSPACE, trieTable);
                SAIUtil.setCurrentVersion(Version.JA);
                flush(KEYSPACE, compactTable);
            }
            assertEmpty(execute("SELECT pk, ck FROM " + KEYSPACE + '.' + compactTable + " WHERE body : 'longword0'"));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM " + KEYSPACE + '.' + compactTable + " WHERE body : 'beta'"),
                                    getRows(execute("SELECT pk, ck FROM " + KEYSPACE + '.' + trieTable + " WHERE body : 'beta'")));
            assertBm25ScoresMatch(trieTable, compactTable, filteredBm25, "filtered-oversized-" + phase);
            assertBm25ScoresMatch(trieTable, compactTable, unfilteredBm25, "unfiltered-oversized-" + phase);
        }
    }

    @Test
    public void testDecimalClusteringHybridFilteredBm25() throws Throwable
    {
        // Equal clusterings of the filter and of the memtable have different bytes, for a rare and for a common term.
        String trieTable = null;
        String compactTable = null;
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            String table = createTable("CREATE TABLE %s (pk int, ck decimal, cat int, body text, PRIMARY KEY (pk, ck)) WITH memtable = 'skiplist'");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
            if (version == Version.GA)
                trieTable = table;
            else
                compactTable = table;
            String fq = KEYSPACE + '.' + table;
            for (int i = 0; i < 300; i++)
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, ?, 1, 'initial filler')", i, new BigDecimal("1.10"));
            flush(KEYSPACE, table);

            // Update only body with equivalent decimal scale 1.1 so SSTable cat=1 holds 1.10 while memtable holds 1.1.
            for (int i = 0; i < 300; i++)
                execute("UPDATE " + fq + " SET body = ? WHERE pk = ? AND ck = ?",
                        i == 42 ? "target target alpha" : "target filler word" + i, i, new BigDecimal("1.1"));
        }

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'alpha missing' LIMIT 20"
                              + FILTER_THEN_SORT + " AND bm25_options = {'operator': 'OR'}",
                              "decimal-hybrid-selective");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'target alpha' LIMIT 20"
                              + FILTER_THEN_SORT + " AND bm25_options = {'operator': 'OR'}",
                              "decimal-hybrid-broad");
    }

    @Test
    public void testSameMemtableDecimalClusteringUpdateAndDelete() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);

        for (String memtableType : new String[]{ "skiplist", "trie" })
        {
            String table = createTable("CREATE TABLE %s (pk int, ck decimal, body text, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtableType + '\'');
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, 'alpha one')", new BigDecimal("1.10"));
            assertMemtableIndexType(table, "body", CompactTextMemtableIndex.class);

            execute("UPDATE %s SET body = 'beta two' WHERE pk = 1 AND ck = ?", new BigDecimal("1.1"));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'alpha'"));
            assertEmpty(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 10"));
            assertEquals(1, execute("SELECT pk FROM %s WHERE body : 'beta'").size());
            assertEquals(1, execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'beta' LIMIT 10").size());

            execute("DELETE FROM %s WHERE pk = 1 AND ck = ?", new BigDecimal("1.100"));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'alpha'"));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'beta'"));
            assertEmpty(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'beta' LIMIT 10"));

            flush(KEYSPACE, table);
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'alpha'"));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'beta'"));
            assertEmpty(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'beta' LIMIT 10"));
        }
    }

    @Test
    public void testBucketedKeyRangeIteratorBoundariesAndSkipTo()
    {
        V2RowAwarePrimaryKeyFactory factory = new V2RowAwarePrimaryKeyFactory(new ClusteringComparator(Int32Type.instance));
        List<PrimaryKey> keys = new ArrayList<>();

        // Full signed long span including MIN_VALUE, MAX_VALUE, -1, 0, sparse gaps, and equal-token clustering ties.
        long[] boundaryTokens = new long[]{ Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, 0L, 1L, Long.MAX_VALUE - 1, Long.MAX_VALUE };
        int pkId = 0;
        for (long tok : boundaryTokens)
        {
            for (int ck = 0; ck < 3; ck++)
                keys.add(syntheticKey(factory, tok, pkId, ck));
            pkId++;
        }

        // Populate clusters with empty buckets in between so skipTo crosses both empty and non-empty buckets (> 256 keys).
        Random rng = new Random(0xC0FFEE1234L);
        long[] bandBases = new long[]{ Long.MIN_VALUE + (1L << 57), -1L << 59, 1L << 58, Long.MAX_VALUE - (1L << 57) };
        for (long base : bandBases)
        {
            for (int i = 0; i < 80; i++)
            {
                long tok = base + (rng.nextLong() & ((1L << 54) - 1));
                keys.add(syntheticKey(factory, tok, pkId++, i % 4));
            }
        }

        List<PrimaryKey> expected = new ArrayList<>(keys);
        Collections.sort(expected);

        List<PrimaryKey> shuffled = new ArrayList<>(keys);
        Collections.shuffle(shuffled, new Random(42));
        PrimaryKey[] input = shuffled.toArray(new PrimaryKey[0]);

        // Full ordered drain.
        KeyRangeIterator full = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, input.clone(), input.length);
        assertEquals(expected.get(0), full.getMinimum());
        assertEquals(expected.get(expected.size() - 1), full.getMaximum());
        assertEquals(expected.size(), full.getMaxKeys());
        List<PrimaryKey> drained = new ArrayList<>();
        while (full.hasNext())
            drained.add(full.next());
        assertEquals(expected, drained);

        // skipTo at min token, backwards, exact match, across empty buckets, after partial pops, on ties, and past max.
        KeyRangeIterator iter = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, input.clone(), input.length);
        iter.skipTo(factory.createTokenOnly(new LongToken(Long.MIN_VALUE)));
        assertEquals(expected.get(0), iter.next());
        assertEquals(expected.get(1), iter.next());

        // Backwards skipTo must not move backwards.
        iter.skipTo(expected.get(0));
        assertEquals(expected.get(2), iter.next());

        // Skip across empty buckets to exact target and verify subsequent ordering.
        int jump1 = expected.size() / 3;
        iter.skipTo(expected.get(jump1));
        assertEquals(expected.get(jump1), iter.next());
        assertEquals(expected.get(jump1 + 1), iter.next());

        // Skip into empty bucket 65 between bands and land on the first key after the gap.
        PrimaryKey midGap = factory.createTokenOnly(new LongToken(1L << 57));
        int expectedAfterGap = 0;
        while (expectedAfterGap < expected.size() && expected.get(expectedAfterGap).compareTo(midGap) < 0)
            expectedAfterGap++;
        iter.skipTo(midGap);
        assertEquals(expected.get(expectedAfterGap), iter.next());

        // Skip to token-only at MAX_VALUE (ties with 3 clustering rows), then narrow to second clustering row.
        iter.skipTo(factory.createTokenOnly(new LongToken(Long.MAX_VALUE)));
        PrimaryKey maxLast = expected.get(expected.size() - 1);
        PrimaryKey maxSecond = expected.get(expected.size() - 2);
        iter.skipTo(maxSecond);
        assertEquals(maxSecond, iter.next());
        assertEquals(maxLast, iter.next());
        assertFalse(iter.hasNext());

        // Skip strictly past max key (same MAX_VALUE token, higher partition bytes).
        KeyRangeIterator pastMax = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, input.clone(), input.length);
        pastMax.skipTo(syntheticKey(factory, Long.MAX_VALUE, -1, 99));
        assertFalse(pastMax.hasNext());

        // Shifted-range bucketed case verifying skipTo strictly before minU and strictly after maxU.
        PrimaryKey[] shifted = new PrimaryKey[300];
        for (int i = 0; i < shifted.length; i++)
            shifted[i] = syntheticKey(factory, (i - 150L) * 1000L, i, 0);
        PrimaryKey[] shiftedExpected = shifted.clone();
        Arrays.sort(shiftedExpected);
        KeyRangeIterator shiftedIter = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, shifted.clone(), shifted.length);
        shiftedIter.skipTo(factory.createTokenOnly(new LongToken(Long.MIN_VALUE)));
        assertEquals(shiftedExpected[0], shiftedIter.next());
        shiftedIter.skipTo(factory.createTokenOnly(new LongToken(Long.MAX_VALUE)));
        assertFalse(shiftedIter.hasNext());

        // Single-token (span == 0) with count > 256 and small list (count <= 256) exercise sorted fallback.
        PrimaryKey[] sameToken = new PrimaryKey[300];
        for (int i = 0; i < sameToken.length; i++)
            sameToken[i] = syntheticKey(factory, 12345L, 1, sameToken.length - 1 - i);
        PrimaryKey[] sameExpected = sameToken.clone();
        Arrays.sort(sameExpected);
        KeyRangeIterator single = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, sameToken, sameToken.length);
        single.skipTo(sameExpected[150]);
        for (int i = 150; i < sameExpected.length; i++)
            assertEquals(sameExpected[i], single.next());
        assertFalse(single.hasNext());

        PrimaryKey[] small = Arrays.copyOf(input, 32);
        PrimaryKey[] smallExpected = small.clone();
        Arrays.sort(smallExpected);
        KeyRangeIterator smallIter = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, small, small.length);
        smallIter.skipTo(smallExpected[10]);
        for (int i = 10; i < smallExpected.length; i++)
            assertEquals(smallExpected[i], smallIter.next());
        assertFalse(smallIter.hasNext());
    }

    private static PrimaryKey syntheticKey(V2RowAwarePrimaryKeyFactory factory, long token, int pk, int ck)
    {
        DecoratedKey dk = new BufferDecoratedKey(new LongToken(token), ByteBufferUtil.bytes(pk));
        return factory.create(dk, Clustering.make(ByteBufferUtil.bytes(ck)));
    }

    @Test
    public void testCommonTermLimitAndIntersectionSkipToParity() throws Throwable
    {
        List<Object[]> rows = new ArrayList<>();
        for (int pk = 0; pk < 300; pk++)
        {
            StringBuilder text = new StringBuilder("common");
            if (pk % 2 == 0)
                text.append(" half");
            if (pk % 37 == 0)
                text.append(" rare");
            rows.add(new Object[]{ pk, 0, pk % 5, text.toString() });
        }
        String trieTable = createAndPopulateParityTable(Version.GA, "standard", rows);
        String compactTable = createAndPopulateParityTable(Version.JA, "standard", rows);

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        String[] queries = {
            "SELECT pk FROM %s WHERE body : 'common' LIMIT 10",
            "SELECT pk FROM %s WHERE body : 'common' AND body : 'rare'",
            "SELECT pk FROM %s WHERE body : 'common' AND body : 'half' LIMIT 15",
            "SELECT pk FROM %s WHERE body : 'common' AND cat = 3 LIMIT 10",
            "SELECT pk FROM %s WHERE token(pk) >= token(50) AND token(pk) <= token(200) AND body : 'common' LIMIT 10"
        };
        for (String q : queries)
        {
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + compactTable)),
                       getRows(execute(q.replace("%s", KEYSPACE + '.' + trieTable))));
        }
    }

    @Test
    public void testMultiSstableAndMemtableCombinedQueries() throws Throwable
    {
        String trieTable = null;
        String compactTable = null;

        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            String tbl = createParityTable("standard");
            if (version == Version.GA)
                trieTable = tbl;
            else
                compactTable = tbl;
            String fq = KEYSPACE + '.' + tbl;

            for (int pk = 0; pk < 40; pk++)
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, 0, ?, ?)", pk, pk % 4, "alpha shared batchone row" + pk);
            flush(KEYSPACE, tbl);

            for (int pk = 0; pk < 10; pk++)
                execute("DELETE FROM " + fq + " WHERE pk = ?", pk);
            for (int pk = 10; pk < 20; pk++)
                execute("UPDATE " + fq + " SET body = 'beta beta shared batchtwo' WHERE pk = ? AND ck = 0", pk);
            for (int pk = 40; pk < 60; pk++)
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, 0, ?, ?)", pk, pk % 4, "alpha beta shared batchtwo");
            flush(KEYSPACE, tbl);

            for (int pk = 20; pk < 25; pk++)
                execute("DELETE FROM " + fq + " WHERE pk = ?", pk);
            for (int pk = 25; pk < 30; pk++)
                execute("UPDATE " + fq + " SET body = 'alpha beta gamma live' WHERE pk = ? AND ck = 0", pk);
            for (int pk = 60; pk < 80; pk++)
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, 0, ?, ?)", pk, pk % 4, "alpha gamma live row" + pk);
        }

        assertMemtableIndexType(trieTable, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactTable, "body", CompactTextMemtableIndex.class);

        assertAllQueriesMatch(trieTable, compactTable, "multi-sstable-plus-memtable");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 30 WITH bm25_options = {'minimum_should_match': '2'}",
                              "multi-msm2");
        assertBm25ScoresMatch(trieTable, compactTable,
                              "SELECT pk, ck, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'alpha shared' LIMIT 30 WITH bm25_options = {'operator': 'OR'}",
                              "multi-filtered");
    }

    @Test
    public void testConcurrentWritersAndReaders() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String fq = KEYSPACE + '.' + table;

        int stableCount = 20;
        for (int i = 0; i < stableCount; i++)
            execute("INSERT INTO " + fq + " (pk, ck, body) VALUES (?, 0, 'anchor version0')", i);
        assertMemtableIndexType(table, "body", CompactTextMemtableIndex.class);

        int writers = 4;
        int readers = 4;
        int opsPerWriter = 150;
        CyclicBarrier barrier = new CyclicBarrier(writers + readers);
        AtomicBoolean done = new AtomicBoolean(false);
        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
        List<Future<?>> futures = new ArrayList<>();

        try
        {
            for (int w = 0; w < writers; w++)
            {
                final int writerId = w;
                futures.add(pool.submit(() -> {
                    try
                    {
                        barrier.await(10, TimeUnit.SECONDS);
                        for (int op = 1; op <= opsPerWriter; op++)
                        {
                            int stablePk = (writerId * 5) + (op % 5);
                            execute("UPDATE " + fq + " SET body = ? WHERE pk = ? AND ck = 0",
                                    "anchor version" + op + " writer" + writerId, stablePk);

                            int dynPk = 1000 + writerId * 500 + op;
                            execute("INSERT INTO " + fq + " (pk, ck, body) VALUES (?, 0, ?)",
                                    dynPk, "dynamic shared" + (op % 10) + " writer" + writerId);
                            if (op % 3 == 0)
                                execute("DELETE FROM " + fq + " WHERE pk = ?", dynPk);
                        }
                    }
                    catch (Throwable t)
                    {
                        throw new RuntimeException(t);
                    }
                }));
            }

            for (int r = 0; r < readers; r++)
            {
                futures.add(pool.submit(() -> {
                    try
                    {
                        barrier.await(10, TimeUnit.SECONDS);
                        while (!done.get())
                        {
                            UntypedResultSet anchorRows = execute("SELECT pk FROM " + fq + " WHERE body : 'anchor'");
                            assertEquals(stableCount, anchorRows.size());
                            execute("SELECT pk FROM " + fq + " WHERE body TOKEN_LIKE 'ver%%'");
                            execute("SELECT pk, score() FROM " + fq + " ORDER BY body BM25 OF 'anchor dynamic' LIMIT 15 WITH bm25_options = {'operator': 'OR'}");
                        }
                    }
                    catch (Throwable t)
                    {
                        throw new RuntimeException(t);
                    }
                }));
            }

            for (int i = 0; i < writers; i++)
                futures.get(i).get(60, TimeUnit.SECONDS);
            done.set(true);
            for (int i = writers; i < futures.size(); i++)
                futures.get(i).get(60, TimeUnit.SECONDS);
        }
        finally
        {
            done.set(true);
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }

        String bm25Query = "SELECT pk, ck, score() FROM " + fq + " ORDER BY body BM25 OF 'anchor dynamic' LIMIT 30 WITH bm25_options = {'operator': 'OR'}";
        Object[][] expectedMatch = getRows(execute("SELECT pk, ck FROM " + fq + " WHERE body : 'anchor'"));
        assertEquals(stableCount, expectedMatch.length);
        UntypedResultSet memBm25 = execute(bm25Query);

        flush(KEYSPACE, table);

        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM " + fq + " WHERE body : 'anchor'"), expectedMatch);
        assertBm25ResultSetsMatch(memBm25, execute(bm25Query), "concurrent-memtable-vs-flushed");
    }

    @Test
    public void testMultiPartMemoryAccounting() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (int pk = 0; pk < 400; pk++)
            execute("INSERT INTO %s (pk, ck, body) VALUES (?, 0, ?)", pk, "alpha beta gamma term" + pk + " shared" + (pk % 17));
        for (int pk = 0; pk < 40; pk++)
            execute("UPDATE %s SET body = ? WHERE pk = ? AND ck = 0", "updated delta term" + pk, pk);
        for (int pk = 40; pk < 80; pk++)
            execute("DELETE FROM %s WHERE pk = ?", pk);

        MemtableIndex compactIdx = singleMemtableIndex(table, "body");
        assertTrue(compactIdx instanceof CompactTextMemtableIndex);
        assertTrue(compactIdx.estimatedOnHeapMemoryUsed() > 0L);
        assertEquals(0L, compactIdx.estimatedOffHeapMemoryUsed());
        assertFalse(compactIdx.isEmpty());

        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        IndexContext ctx = indexContextFor(table, "body");
        Memtable mt = cfs.getTracker().getView().getCurrentMemtable();
        CompactTextMemtableIndex multiPart = new CompactTextMemtableIndex(ctx, mt, 4, Version.JA);
        MemoryMeter meter = MemoryMeter.builder()
                                       .withGuessing(Guess.INSTRUMENTATION_AND_SPECIFICATION, Guess.UNSAFE)
                                       .build();
        long deepSizeBefore = meter.measureDeep(multiPart);
        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
        {
            for (int pk = 0; pk < 1000; pk++)
            {
                DecoratedKey dk = cfs.decorateKey(ByteBufferUtil.bytes(pk));
                multiPart.index(dk, Clustering.make(ByteBufferUtil.bytes(0)),
                                ByteBufferUtil.bytes("alpha beta gamma word" + pk + " topic" + (pk % 23)),
                                mt, opGroup);
            }
            for (int pk = 0; pk < 50; pk++)
            {
                DecoratedKey dk = cfs.decorateKey(ByteBufferUtil.bytes(pk));
                multiPart.update(dk, Clustering.make(ByteBufferUtil.bytes(0)),
                                 ByteBufferUtil.bytes("alpha beta gamma word" + pk + " topic" + (pk % 23)),
                                 ByteBufferUtil.bytes("replaced delta word" + pk),
                                 mt, opGroup);
            }
            for (int pk = 50; pk < 100; pk++)
            {
                DecoratedKey dk = cfs.decorateKey(ByteBufferUtil.bytes(pk));
                multiPart.remove(dk, Clustering.make(ByteBufferUtil.bytes(0)),
                                 ByteBufferUtil.bytes("alpha beta gamma word" + pk + " topic" + (pk % 23)),
                                 mt, opGroup);
            }
        }
        long reported = multiPart.estimatedOnHeapMemoryUsed();
        long actual = meter.measureDeep(multiPart) - deepSizeBefore;
        double error = Math.abs((double) reported / actual - 1.0);
        assertTrue(String.format("reported=%d B, actual=%d B (error=%.1f%%)", reported, actual, error * 100.0),
                   error <= 0.25);
    }

    @Test
    public void testNonEligibleColumnsRemainOnExistingMemtableIndexes() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        String gaTable = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, body) VALUES (1, 'pre-ja text')");
        assertMemtableIndexType(gaTable, "body", TrieMemtableIndex.class);

        SAIUtil.setCurrentVersion(Version.JA);
        String mixedTable = createTable("CREATE TABLE %s (pk int, ck int, st text static, plain text, norm text, pos text, num int, tags set<text>, vec vector<float, 2>, eligible_text text, eligible_ascii ascii, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(st) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(plain) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(norm) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true', 'ascii': 'true'}");
        createIndex("CREATE CUSTOM INDEX ON %s(pos) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(eligible_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(eligible_ascii) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, ck, st, plain, norm, pos, num, tags, vec, eligible_text, eligible_ascii) VALUES (1, 1, 'static text', 'raw', 'Caf\u00e9', 'phrase match', 7, {'a'}, [1.0, 2.0], 'ja text', 'ja ascii')");

        assertMemtableIndexType(mixedTable, "st", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "plain", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "norm", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "pos", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "num", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "tags", TrieMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "vec", VectorMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "eligible_text", CompactTextMemtableIndex.class);
        assertMemtableIndexType(mixedTable, "eligible_ascii", CompactTextMemtableIndex.class);
    }

    @Test
    public void testMemtableWalkChangeoverAtEveryBudget() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Multi-row partitions with matching, non-matching, stopword-only, updated, and deleted rows.
        for (int pk = 0; pk < 10; pk++)
        {
            for (int ck = 0; ck < 3; ck++)
            {
                String val;
                if ((pk + ck) % 3 == 0)
                    val = "common alpha row" + pk;
                else if ((pk + ck) % 3 == 1)
                    val = "other beta row" + pk;
                else
                    val = "";
                execute("INSERT INTO %s (pk, ck, body) VALUES (?, ?, ?)", pk, ck, val);
            }
        }
        execute("UPDATE %s SET body = 'common updated' WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s SET body = 'other updated' WHERE pk = 0 AND ck = 0");
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 0");
        execute("DELETE FROM %s WHERE pk = 6");

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] term = "common".getBytes(StandardCharsets.UTF_8);

        List<PrimaryKey> expected = new ArrayList<>();
        try (KeyRangeIterator base = idx.searchExact(null, term, allRange, 0))
        {
            while (base.hasNext())
                expected.add(base.next());
        }
        assertTrue(expected.size() >= 8);

        // Verify exhaustive changeover at every visited-row budget 0..32 (full drain and skipTo).
        for (int budget = 0; budget <= 32; budget++)
        {
            List<PrimaryKey> actual = new ArrayList<>();
            try (KeyRangeIterator iter = idx.searchExact(null, term, allRange, budget))
            {
                while (iter.hasNext())
                    actual.add(iter.next());
            }
            assertEquals("full drain mismatch at budget=" + budget, expected, actual);

            for (int targetIdx : new int[]{ 0, expected.size() / 3, expected.size() / 2, expected.size() - 1 })
            {
                List<PrimaryKey> skipped = new ArrayList<>();
                try (KeyRangeIterator iter = idx.searchExact(null, term, allRange, budget))
                {
                    if (targetIdx > 1)
                    {
                        assertEquals(expected.get(0), iter.next());
                        skipped.add(expected.get(0));
                    }
                    iter.skipTo(expected.get(targetIdx));
                    while (iter.hasNext())
                        skipped.add(iter.next());
                }
                List<PrimaryKey> expectedSkipped = new ArrayList<>();
                if (targetIdx > 1)
                    expectedSkipped.add(expected.get(0));
                expectedSkipped.addAll(expected.subList(targetIdx, expected.size()));
                assertEquals("skipTo mismatch at budget=" + budget + " targetIdx=" + targetIdx, expectedSkipped, skipped);
            }
        }
    }

    @Test
    public void testConcurrentUpdateBeyondVisibleRowsNeverDropsMatch() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String fq = KEYSPACE + '.' + table;

        // Place all 150 rows in one partition so a single shard holds well over one 48-row walk batch.
        int rowCount = 150;
        for (int ck = 0; ck < rowCount; ck++)
            execute("INSERT INTO " + fq + " (pk, ck, body) VALUES (1, ?, 'common initial')", ck);

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] term = "common".getBytes(StandardCharsets.UTF_8);

        // Pop only one row so later batches are still unread when every row moves to rowId >= visibleRows.
        // Hold cfs.readOrdering like ReadExecutionController so TrieMemtable defers recycling updated trie nodes.
        try (OpOrder.Group readGroup = cfs.readOrdering.start();
             KeyRangeIterator iter = idx.searchExact(null, term, allRange, 200))
        {
            assertTrue(iter.hasNext());
            PrimaryKey first = iter.next();

            for (int ck = 0; ck < rowCount; ck++)
                execute("UPDATE " + fq + " SET body = 'common refreshed' WHERE pk = 1 AND ck = ?", ck);

            Set<PrimaryKey> seen = new HashSet<>();
            seen.add(first);
            while (iter.hasNext())
                seen.add(iter.next());
            assertEquals(rowCount, seen.size());
        }

        // Verify containsKeys never drops a matching key while concurrent updates advance rowId past visibleRows.
        PrimaryKey[] allKeys = new PrimaryKey[rowCount];
        try (KeyRangeIterator base = idx.searchExact(null, term, allRange, 0))
        {
            int i = 0;
            while (base.hasNext())
                allKeys[i++] = base.next();
            assertEquals(rowCount, i);
        }

        AtomicBoolean done = new AtomicBoolean(false);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try
        {
            Future<?> writer = pool.submit(() -> {
                for (int round = 0; round < 5; round++)
                {
                    for (int ck = 0; ck < rowCount; ck++)
                        execute("UPDATE " + fq + " SET body = ? WHERE pk = 1 AND ck = ?", "common round" + round, ck);
                }
            });
            Future<?> reader = pool.submit(() -> {
                boolean[] matches = new boolean[rowCount];
                while (!done.get())
                {
                    try (KeyRangeIterator probe = idx.searchExact(null, term, allRange, -1))
                    {
                        assertTrue(probe.supportsContains());
                        probe.containsKeys(allKeys, rowCount, matches);
                        for (int i = 0; i < rowCount; i++)
                            assertTrue("containsKeys dropped updated row at idx=" + i, matches[i]);
                    }
                    catch (Exception e)
                    {
                        throw new RuntimeException(e);
                    }
                }
            });
            writer.get(60, TimeUnit.SECONDS);
            done.set(true);
            reader.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            done.set(true);
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testMemtableWalkCountsNonMatchingRowsAndHonorsTimeout() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, other int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Write deleted partitions, UPDATE-only rows without the indexed column, row tombstones, and range tombstones
        // in front of a matching row so all of them must count against the walk budget and periodic checkpoints.
        for (int pk = 0; pk < 30; pk++)
            execute("DELETE FROM %s WHERE pk = ?", pk);
        for (int ck = 0; ck < 120; ck++)
            execute("UPDATE %s SET other = ? WHERE pk = 100 AND ck = ?", ck, ck);
        for (int ck = 120; ck < 160; ck++)
            execute("DELETE FROM %s WHERE pk = 100 AND ck = ?", ck);
        for (int ck = 160; ck < 200; ck += 2)
            execute("DELETE FROM %s WHERE pk = 100 AND ck >= ? AND ck <= ?", ck, ck + 1);
        execute("INSERT INTO %s (pk, ck, other, body) VALUES (100, 999, 1, 'common target')");

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] term = "common".getBytes(StandardCharsets.UTF_8);

        // Exhausting the visited-row budget switches to fallback and still finds the trailing matching row.
        List<PrimaryKey> found = new ArrayList<>();
        try (KeyRangeIterator iter = idx.searchExact(null, term, allRange, 32))
        {
            while (iter.hasNext())
                found.add(iter.next());
        }
        assertEquals(1, found.size());

        // Reaching checkpoint 6 before returning the trailing match requires counting UPDATE-only rows, tombstones,
        // and firing mid-batch periodic checkpoints across the 200 non-matching entries in partition 100.
        int[] checks = new int[1];
        QueryContext abortingContext = new QueryContext()
        {
            @Override
            public void checkpoint()
            {
                if (++checks[0] >= 6)
                    throw new AbortedOperationException();
            }
        };

        boolean aborted = false;
        int returned = 0;
        try (KeyRangeIterator iter = idx.searchExact(abortingContext, term, allRange, 500))
        {
            while (iter.hasNext())
            {
                iter.next();
                returned++;
            }
        }
        catch (AbortedOperationException expected)
        {
            aborted = true;
        }
        assertTrue("Expected timeout abort while walking non-matching rows", aborted);
        assertEquals("Expected abort before returning the trailing match", 0, returned);
    }

    @Test
    public void testLockFreePkTableDeletesReinsertsAndGrowthUnderConcurrentReaders() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String fq = KEYSPACE + '.' + table;

        int anchorCount = 40;
        for (int pk = 0; pk < anchorCount; pk++)
            execute("INSERT INTO " + fq + " (pk, body) VALUES (?, 'anchor common')", pk);

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] anchorTerm = "anchor".getBytes(StandardCharsets.UTF_8);
        PrimaryKey[] anchorKeys = new PrimaryKey[anchorCount];
        try (KeyRangeIterator base = idx.searchExact(null, anchorTerm, allRange, 0))
        {
            int i = 0;
            while (base.hasNext())
                anchorKeys[i++] = base.next();
            assertEquals(anchorCount, i);
        }

        int writers = 3;
        int readers = 3;
        CyclicBarrier barrier = new CyclicBarrier(writers + readers);
        AtomicBoolean done = new AtomicBoolean(false);
        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
        List<Future<?>> futures = new ArrayList<>();

        try
        {
            for (int w = 0; w < writers; w++)
            {
                final int wid = w;
                futures.add(pool.submit(() -> {
                    try
                    {
                        barrier.await(10, TimeUnit.SECONDS);
                        // Trigger repeated pkTable growths, tombstone deletions, and tombstone-reuse re-inserts.
                        for (int i = 0; i < 600; i++)
                        {
                            int dynPk = 1000 + wid * 2000 + i;
                            execute("INSERT INTO " + fq + " (pk, body) VALUES (?, 'common dynamic')", dynPk);
                            if (i % 2 == 0)
                                execute("DELETE FROM " + fq + " WHERE pk = ?", dynPk);
                            if (i % 4 == 0)
                                execute("INSERT INTO " + fq + " (pk, body) VALUES (?, 'common reinserted')", dynPk);
                        }
                    }
                    catch (Throwable t)
                    {
                        throw new RuntimeException(t);
                    }
                }));
            }

            for (int r = 0; r < readers; r++)
            {
                futures.add(pool.submit(() -> {
                    try
                    {
                        barrier.await(10, TimeUnit.SECONDS);
                        boolean[] matches = new boolean[anchorCount];
                        while (!done.get())
                        {
                            try (KeyRangeIterator probe = idx.searchExact(null, anchorTerm, allRange, -1))
                            {
                                assertTrue(probe.supportsContains());
                                probe.containsKeys(anchorKeys, anchorCount, matches);
                                for (int i = 0; i < anchorCount; i++)
                                    assertTrue("Lost anchor key during concurrent delete/rehash at idx=" + i, matches[i]);
                            }
                            assertEquals(anchorCount, execute("SELECT pk FROM " + fq + " WHERE body : 'anchor'").size());
                        }
                    }
                    catch (Throwable t)
                    {
                        throw new RuntimeException(t);
                    }
                }));
            }

            for (int i = 0; i < writers; i++)
                futures.get(i).get(60, TimeUnit.SECONDS);
            done.set(true);
            for (int i = writers; i < futures.size(); i++)
                futures.get(i).get(60, TimeUnit.SECONDS);
        }
        finally
        {
            done.set(true);
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCommonWordWalkAndSelectiveIntersectionProbeParity() throws Throwable
    {
        int expectedParts = MemoryText.partCount(AbstractShardedMemtable.getDefaultShardCount());
        int skinnyRows = Math.max(800, 480 * expectedParts);

        // Skinny table dense walk, selective AND probe, and mid-stream probe-budget exhaustion.
        String trieSkinny = null;
        String compactSkinny = null;
        for (Version v : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(v);
            String tbl = createTable("CREATE TABLE %s (pk int PRIMARY KEY, cat int, bucket int, body text)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(bucket) USING 'StorageAttachedIndex'");
            if (v == Version.GA)
                trieSkinny = tbl;
            else
                compactSkinny = tbl;
            String fq = KEYSPACE + '.' + tbl;
            for (int pk = 0; pk < skinnyRows; pk++)
            {
                String body = (pk % 4 != 3) ? "common dense word" + pk : "other word" + pk;
                execute("INSERT INTO " + fq + " (pk, cat, bucket, body) VALUES (?, ?, ?, ?)", pk, pk % 40, pk % 4, body);
            }
            for (int pk = 0; pk < 40; pk += 4)
                execute("UPDATE " + fq + " SET body = 'updated other' WHERE pk = ?", pk);
            for (int pk = 40; pk < 80; pk += 4)
                execute("DELETE FROM " + fq + " WHERE pk = ?", pk);
        }

        assertMemtableIndexType(trieSkinny, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactSkinny, "body", CompactTextMemtableIndex.class);

        String[] skinnyQueries = {
            "SELECT pk FROM %s WHERE body : 'common' LIMIT 10",
            "SELECT pk FROM %s WHERE body : 'common' LIMIT 100",
            "SELECT pk FROM %s WHERE body : 'common'",
            "SELECT pk FROM %s WHERE body : 'common' AND cat = 2 LIMIT 10",
            "SELECT pk FROM %s WHERE body : 'common' AND cat = 2",
            "SELECT pk FROM %s WHERE body : 'common' AND bucket = 0",
            "SELECT pk FROM %s WHERE body : 'common' AND cat = 1",
            "SELECT pk FROM %s WHERE token(pk) >= token(100) AND token(pk) <= token(500) AND body : 'common' LIMIT 15"
        };
        for (String q : skinnyQueries)
        {
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + compactSkinny)),
                       getRows(execute(q.replace("%s", KEYSPACE + '.' + trieSkinny))));
        }

        // Clustering table with static column filter and disjunction forcing skipTo handoff across probe exit.
        int widePks = Math.max(100, 60 * expectedParts);
        String trieWide = null;
        String compactWide = null;
        for (Version v : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(v);
            String tbl = createTable("CREATE TABLE %s (pk int, ck int, st int static, cat int, z int, w int, body text, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(st) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(z) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
            if (v == Version.GA)
                trieWide = tbl;
            else
                compactWide = tbl;
            String fq = KEYSPACE + '.' + tbl;
            for (int pk = 0; pk < widePks; pk++)
            {
                for (int ck = 0; ck < 8; ck++)
                {
                    String body = ((pk + ck) % 4 != 3) ? "common wide" : "other wide";
                    int zVal = (ck >= 4) ? 1 : 0;
                    int wVal = (pk % 5 == 0 && ck == 2) ? 2 : 0;
                    execute("INSERT INTO " + fq + " (pk, ck, st, cat, z, w, body) VALUES (?, ?, ?, ?, ?, ?, ?)",
                            pk, ck, pk % 10, (pk + ck) % 20, zVal, wVal, body);
                }
            }
        }

        assertMemtableIndexType(trieWide, "body", TrieMemtableIndex.class);
        assertMemtableIndexType(compactWide, "body", CompactTextMemtableIndex.class);

        String[] wideQueries = {
            "SELECT pk, ck FROM %s WHERE body : 'common' LIMIT 10",
            "SELECT pk, ck FROM %s WHERE body : 'common' AND cat = 2 LIMIT 10",
            "SELECT pk, ck FROM %s WHERE body : 'common' AND st = 3 LIMIT 10",
            "SELECT pk, ck FROM %s WHERE body : 'common' AND st = 3",
            "SELECT pk, ck FROM %s WHERE z = 1 AND ((body : 'common' AND st = 3) OR w = 2)"
        };
        for (String q : wideQueries)
        {
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + compactWide)),
                       getRows(execute(q.replace("%s", KEYSPACE + '.' + trieWide))));
        }

        // Decimal clustering with > 300 postings in one memtable part and no SSTable disables probing on skiplist
        // (non-canonical clustering bytes) while keeping walk and containsKeys enabled on trie memtables.
        for (String memtableType : new String[]{ "skiplist", "trie" })
        {
            String trieDec = null;
            String compactDec = null;
            for (Version v : new Version[]{ Version.GA, Version.JA })
            {
                SAIUtil.setCurrentVersion(v);
                String tbl = createTable("CREATE TABLE %s (pk int, ck decimal, cat int, body text, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtableType + "'");
                createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
                createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
                if (v == Version.GA)
                    trieDec = tbl;
                else
                    compactDec = tbl;
                String fq = KEYSPACE + '.' + tbl;
                for (int i = 0; i < 350; i++)
                    execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (1, ?, ?, 'common decimal')",
                            BigDecimal.valueOf(100 + i, 2), i % 10);
                execute("UPDATE " + fq + " SET body = 'common decimal updated' WHERE pk = 1 AND ck = ?", new BigDecimal("1.1"));
            }

            assertMemtableIndexType(trieDec, "body", TrieMemtableIndex.class);
            assertMemtableIndexType(compactDec, "body", CompactTextMemtableIndex.class);

            CompactTextMemtableIndex decIdx = (CompactTextMemtableIndex) singleMemtableIndex(compactDec, "body");
            ColumnFamilyStore decCfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(compactDec);
            AbstractBounds<PartitionPosition> decAll = Range.makeRowRange(decCfs.getPartitioner().getMinimumToken(),
                                                                          decCfs.getPartitioner().getMinimumToken());
            try (KeyRangeIterator decIter = decIdx.searchExact(null, "common".getBytes(StandardCharsets.UTF_8), decAll, -1))
            {
                assertEquals("trie".equals(memtableType), decIter.supportsContains());
            }

            String[] decQueries = {
                "SELECT pk, ck FROM %s WHERE body : 'common' LIMIT 10",
                "SELECT pk, ck FROM %s WHERE body : 'common' AND cat = 2 LIMIT 10",
                "SELECT pk, ck FROM %s WHERE body : 'common' AND cat = 2"
            };
            for (String q : decQueries)
            {
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + compactDec)),
                           getRows(execute(q.replace("%s", KEYSPACE + '.' + trieDec))));
            }
        }
    }

    @Test
    public void testMultiPagePkTableGrowthDeletesAndReinserts() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Place 2,500 rows in one partition so a single shard's pkTable grows past one 4,096-slot page into 8,192 slots.
        int initialCount = 2500;
        for (int ck = 0; ck < initialCount; ck++)
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, 'common paged')", ck);

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] term = "common".getBytes(StandardCharsets.UTF_8);

        PrimaryKey[] keys = new PrimaryKey[initialCount];
        try (KeyRangeIterator base = idx.searchExact(null, term, allRange, 0))
        {
            int i = 0;
            while (base.hasNext())
                keys[i++] = base.next();
            assertEquals(initialCount, i);
        }

        boolean[] matches = new boolean[initialCount];
        try (KeyRangeIterator probe = idx.searchExact(null, term, allRange, -1))
        {
            assertTrue(probe.supportsContains());
            probe.containsKeys(keys, initialCount, matches);
        }
        for (int i = 0; i < initialCount; i++)
            assertTrue("Expected multi-page match at idx=" + i, matches[i]);

        // Delete half, verify probe reflects tombstones, then re-insert a quarter and add 500 new keys.
        for (int ck = 0; ck < initialCount; ck += 2)
            execute("DELETE FROM %s WHERE pk = 1 AND ck = ?", ck);

        try (KeyRangeIterator probe = idx.searchExact(null, term, allRange, -1))
        {
            probe.containsKeys(keys, initialCount, matches);
        }
        for (int i = 0; i < initialCount; i++)
        {
            int ck = ByteBufferUtil.toInt(keys[i].clustering().bufferAt(0));
            assertEquals("Mismatch after delete for ck=" + ck, ck % 2 != 0, matches[i]);
        }

        for (int ck = 0; ck < initialCount; ck += 4)
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, 'common reinserted')", ck);
        for (int ck = initialCount; ck < initialCount + 500; ck++)
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, 'common extra')", ck);

        int expectedLive = (initialCount / 2) + (initialCount / 4) + 500;
        assertEquals(expectedLive, execute("SELECT ck FROM %s WHERE body : 'common'").size());
        try (KeyRangeIterator probe = idx.searchExact(null, term, allRange, -1))
        {
            probe.containsKeys(keys, initialCount, matches);
        }
        for (int i = 0; i < initialCount; i++)
        {
            int ck = ByteBufferUtil.toInt(keys[i].clustering().bufferAt(0));
            assertEquals("Mismatch after reinsert for ck=" + ck, ck % 2 != 0 || ck % 4 == 0, matches[i]);
        }
    }

    @Test
    public void testProbeBoundsNonMonotonicSkipToAndUnionContains() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String table = createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // 50 partitions * 6 rows = 300 postings (> MIN_PROBE_MAX_KEYS = 256) so intersection probe mode activates.
        for (int pk = 0; pk < 50; pk++)
        {
            for (int ck = 0; ck < 6; ck++)
            {
                String body = (pk % 2 == 0) ? "common terma" : "common termb";
                execute("INSERT INTO %s (pk, ck, body) VALUES (?, ?, ?)", pk, ck, body);
            }
        }

        CompactTextMemtableIndex idx = (CompactTextMemtableIndex) singleMemtableIndex(table, "body");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        AbstractBounds<PartitionPosition> allRange = Range.makeRowRange(cfs.getPartitioner().getMinimumToken(),
                                                                        cfs.getPartitioner().getMinimumToken());
        byte[] commonTerm = "common".getBytes(StandardCharsets.UTF_8);
        byte[] termA = "terma".getBytes(StandardCharsets.UTF_8);
        byte[] termB = "termb".getBytes(StandardCharsets.UTF_8);

        List<PrimaryKey> allKeys = new ArrayList<>();
        try (KeyRangeIterator base = idx.searchExact(null, commonTerm, allRange, 0))
        {
            while (base.hasNext())
                allKeys.add(base.next());
        }
        assertEquals(300, allKeys.size());

        // Partition keys in token order (6 clustering rows per partition).
        DecoratedKey p5 = allKeys.get(5 * 6).partitionKey();
        DecoratedKey p15 = allKeys.get(15 * 6).partitionKey();
        DecoratedKey p20 = allKeys.get(20 * 6).partitionKey();

        // skipTo strictly past inclusive right bound and equal to exclusive right bound must exhaust cleanly.
        AbstractBounds<PartitionPosition> inclBounds = new Bounds<>(p5, p15);
        try (KeyRangeIterator iter = idx.searchExact(null, commonTerm, inclBounds, 200))
        {
            iter.skipTo(allKeys.get(20 * 6));
            assertFalse(iter.hasNext());
        }
        AbstractBounds<PartitionPosition> exclRightBounds = new IncludingExcludingBounds<>(p5, p15);
        try (KeyRangeIterator iter = idx.searchExact(null, commonTerm, exclRightBounds, 200))
        {
            iter.skipTo(allKeys.get(15 * 6));
            assertFalse(iter.hasNext());
        }
        // Exclusive left bound must not return rows from the left boundary partition even when skipTo targets it.
        AbstractBounds<PartitionPosition> exclLeftBounds = new Range<>(p5, p15);
        try (KeyRangeIterator iter = idx.searchExact(null, commonTerm, exclLeftBounds, 200))
        {
            iter.skipTo(allKeys.get(5 * 6 + 3));
            assertTrue(iter.hasNext());
            assertEquals(allKeys.get(6 * 6), iter.next());
        }

        // containsKeys on a bounded iterator must reject keys outside the iterator's bounds.
        PrimaryKey[] probeKeys = new PrimaryKey[]{ allKeys.get(0), allKeys.get(10 * 6), allKeys.get(25 * 6) };
        boolean[] boundMatches = new boolean[probeKeys.length];
        try (KeyRangeIterator bounded = idx.searchExact(null, commonTerm, inclBounds, -1))
        {
            assertTrue(bounded.supportsContains());
            bounded.containsKeys(probeKeys, probeKeys.length, boundMatches);
            assertFalse(boundMatches[0]);
            assertTrue(boundMatches[1]);
            assertFalse(boundMatches[2]);
        }

        // Non-monotonic skipTo from a clustered row back to the static key of the same partition or an earlier part
        // must never move backwards in either MemtableProbeKeyRangeIterator or CompactTextExactIterator.
        PrimaryKey p15Ck4 = allKeys.get(15 * 6 + 4);
        PrimaryKey p15Static = indexContextFor(table, "body").keyFactory().createPartitionKeyOnly(p15);
        try (KeyRangeIterator iter = idx.searchExact(null, commonTerm, allRange, 500))
        {
            iter.skipTo(p15Ck4);
            iter.skipTo(p15Static);
            iter.skipTo(allKeys.get(0));
            assertTrue(iter.hasNext());
            assertEquals(p15Ck4, iter.next());
            iter.skipTo(p15Static);
            assertEquals(allKeys.get(15 * 6 + 5), iter.next());
        }

        // Probe-mode skipTo handoff when exiting probe mode on a non-probeable static key must keep the skip target.
        PrimaryKey[] driverKeys = new PrimaryKey[]{ allKeys.get(0), p15Static, allKeys.get(20 * 6) };
        KeyRangeIterator driver = new KeyRangeIterator(driverKeys[0], driverKeys[driverKeys.length - 1], driverKeys.length)
        {
            private int pos;

            @Override
            protected PrimaryKey computeNext()
            {
                return pos < driverKeys.length ? driverKeys[pos++] : endOfData();
            }

            @Override
            protected void performSkipTo(PrimaryKey nextKey)
            {
                while (pos < driverKeys.length && driverKeys[pos].compareTo(nextKey) < 0)
                    pos++;
            }

            @Override
            public void close()
            {
            }
        };
        try (KeyRangeIterator probed = idx.searchExact(null, commonTerm, allRange, 500);
             KeyRangeIterator inter = KeyRangeIntersectionIterator.builder(2).add(driver).add(probed).build())
        {
            inter.skipTo(p15Ck4);
            assertTrue(inter.hasNext());
            assertEquals(p15Ck4, inter.next());
            assertEquals(allKeys.get(15 * 6 + 5), inter.next());
            assertEquals(allKeys.get(20 * 6), inter.next());
            assertFalse(inter.hasNext());
        }

        // KeyRangeUnionIterator.containsKeys across two probeable iterators ORs their membership cleanly.
        try (KeyRangeIterator iterA = idx.searchExact(null, termA, allRange, -1);
             KeyRangeIterator iterB = idx.searchExact(null, termB, allRange, -1);
             KeyRangeIterator union = KeyRangeUnionIterator.build(Arrays.asList(iterA, iterB)))
        {
            assertTrue(union.supportsContains());
            PrimaryKey missing = indexContextFor(table, "body").keyFactory().create(p20, Clustering.make(ByteBufferUtil.bytes(99)));
            PrimaryKey[] sample = new PrimaryKey[]{ allKeys.get(0), allKeys.get(6), allKeys.get(12), missing };
            boolean[] unionMatches = new boolean[sample.length];
            union.containsKeys(sample, sample.length, unionMatches);
            assertTrue(unionMatches[0]);
            assertTrue(unionMatches[1]);
            assertTrue(unionMatches[2]);
            assertFalse(unionMatches[3]);
        }

        // A union containing a non-probeable iterator must report supportsContains() == false.
        PrimaryKey[] nonProbeableKeys = new PrimaryKey[]{ allKeys.get(0), allKeys.get(6) };
        try (KeyRangeIterator iterA = idx.searchExact(null, termA, allRange, -1);
             KeyRangeIterator nonProbeable = CompactTextMemtableIndex.BucketedKeyRangeIterator.create(null, nonProbeableKeys, nonProbeableKeys.length);
             KeyRangeIterator mixedUnion = KeyRangeUnionIterator.build(Arrays.asList(iterA, nonProbeable)))
        {
            assertFalse(mixedUnion.supportsContains());
        }
    }

    private String createAndPopulateParityTable(Version version, String analyzer, List<Object[]> rows)
    {
        SAIUtil.setCurrentVersion(version);
        String table = createParityTable(analyzer);
        String fq = KEYSPACE + '.' + table;
        for (Object[] r : rows)
        {
            if (r[3] == null)
                execute("INSERT INTO " + fq + " (pk, ck, cat) VALUES (?, ?, ?)", r[0], r[1], r[2]);
            else
                execute("INSERT INTO " + fq + " (pk, ck, cat, body) VALUES (?, ?, ?, ?)", r[0], r[1], r[2], r[3]);
        }
        return table;
    }

    private String createParityTable(String analyzer)
    {
        String table = createTable("CREATE TABLE %s (pk int, ck int, cat int, body text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '" + analyzer + "'}");
        createIndex("CREATE CUSTOM INDEX ON %s(cat) USING 'StorageAttachedIndex'");
        return table;
    }

    private void assertAllQueriesMatch(String trieTable, String compactTable, String label)
    {
        String[] unorderedQueries = {
            "SELECT pk, ck FROM %s WHERE body : 'alpha'",
            "SELECT pk, ck FROM %s WHERE body : 'unicod\u00e9'",
            "SELECT pk, ck FROM %s WHERE body : 'nonexistent'",
            "SELECT pk, ck FROM %s WHERE body : 'alpha' AND body : 'beta'",
            "SELECT pk, ck FROM %s WHERE body : 'alpha' AND cat = 2",
            "SELECT pk, ck FROM %s WHERE body TOKEN_LIKE 'alp%%'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_LIKE '%%pha'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_LIKE '%%lph%%'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_LIKE 'a_p%%'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_REGEX 'alp.*'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_REGEX 'Alp.*'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_RLIKE '.*pha'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_REGEX '.*'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_REGEX ''",
            "SELECT pk, ck FROM %s WHERE body TOKEN_REGEX 'alpha?'",
            "SELECT pk, ck FROM %s WHERE NOT (body TOKEN_REGEX '.*')",
            "SELECT pk, ck FROM %s WHERE body TOKEN_FUZZY 'alpa'",
            "SELECT pk, ck FROM %s WHERE body TOKEN_FUZZY 'alpa'~1",
            "SELECT pk, ck FROM %s WHERE NOT (body TOKEN_FUZZY 'alpa'~1)",
            "SELECT pk, ck FROM %s WHERE token(pk) >= token(10) AND token(pk) <= token(50) AND body : 'alpha'",
            "SELECT pk, ck FROM %s WHERE pk = 10 AND body : 'alpha'",
            "SELECT pk, ck FROM %s WHERE body IS NULL",
            "SELECT pk, ck FROM %s WHERE body IS NOT NULL"
        };

        for (String q : unorderedQueries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + trieTable)));
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + compactTable)), expected);
        }

        String[] bm25Queries = {
            "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha' LIMIT 25",
            "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 25",
            "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha beta' LIMIT 25 WITH bm25_options = {'operator': 'OR'}",
            "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'alpha beta gamma' LIMIT 25 WITH bm25_options = {'minimum_should_match': '2'}",
            "SELECT pk, ck, score() FROM %s WHERE cat = 1 ORDER BY body BM25 OF 'alpha beta' LIMIT 25 WITH bm25_options = {'operator': 'OR'}",
            "SELECT pk, ck, score() FROM %s WHERE token(pk) >= token(10) AND token(pk) <= token(50) ORDER BY body BM25 OF 'alpha' LIMIT 25"
        };

        for (String q : bm25Queries)
            assertBm25ScoresMatch(trieTable, compactTable, q, label);
    }

    private void assertBm25ScoresMatch(String trieTable, String compactTable, String queryTemplate, String label)
    {
        UntypedResultSet expectedRows = execute(queryTemplate.replace("%s", KEYSPACE + '.' + trieTable));
        UntypedResultSet actualRows = execute(queryTemplate.replace("%s", KEYSPACE + '.' + compactTable));
        if (queryTemplate.contains("bm25_options"))
            assertBm25ScoresClose(expectedRows, actualRows, limitOf(queryTemplate), label + ": " + queryTemplate);
        else
            assertBm25ResultSetsMatch(expectedRows, actualRows, label + ": " + queryTemplate);
    }

    /**
     * Searches for some of the terms round the part of each term in format JA, so scores can differ from those of older
     * formats in the last bits, and rows with nearly equal scores can change places.
     */
    private void assertBm25ScoresClose(UntypedResultSet expectedRows, UntypedResultSet actualRows, int limit, String label)
    {
        Map<String, Float> expected = scoresByKey(expectedRows, label);
        Map<String, Float> actual = scoresByKey(actualRows, label);
        assertEquals(label, expected.size(), actual.size());
        List<Float> expectedScores = new ArrayList<>(expected.values());
        List<Float> actualScores = new ArrayList<>(actual.values());
        for (int i = 0; i < expectedScores.size(); i++)
            assertEquals(label + " score " + i, expectedScores.get(i), actualScores.get(i), 1e-6f * expectedScores.get(i));

        for (Map.Entry<String, Float> row : actual.entrySet())
        {
            // rows with the score at the cut can be others
            Float score = expected.get(row.getKey());
            if (score == null && expected.size() == limit)
                score = expectedScores.get(limit - 1);
            assertNotNull(label + " unexpected row " + row.getKey(), score);
            assertEquals(label + " score of " + row.getKey(), score, row.getValue(), 1e-6f * score);
        }
    }

    private static int limitOf(String query)
    {
        Matcher matcher = Pattern.compile(" LIMIT (\\d+)").matcher(query);
        assertTrue(query, matcher.find());
        return Integer.parseInt(matcher.group(1));
    }

    private static Map<String, Float> scoresByKey(UntypedResultSet rows, String label)
    {
        Map<String, Float> scores = new LinkedHashMap<>();
        for (UntypedResultSet.Row r : rows)
            assertNull(label + " row twice " + rowKey(r), scores.put(rowKey(r), r.getFloat("score()")));
        return scores;
    }

    private void assertBm25ResultSetsMatch(UntypedResultSet expectedRows, UntypedResultSet actualRows, String label)
    {
        List<Float> expectedScores = new ArrayList<>();
        Map<String, Integer> expectedBitsByKey = new HashMap<>();
        for (UntypedResultSet.Row r : expectedRows)
        {
            float score = r.getFloat("score()");
            expectedScores.add(score);
            expectedBitsByKey.put(rowKey(r), Float.floatToRawIntBits(score));
        }

        List<Float> actualScores = new ArrayList<>();
        Map<String, Integer> actualBitsByKey = new HashMap<>();
        float prev = Float.POSITIVE_INFINITY;
        for (UntypedResultSet.Row r : actualRows)
        {
            float score = r.getFloat("score()");
            assertThat(score).as(label + " monotonic descending").isLessThanOrEqualTo(prev);
            prev = score;
            actualScores.add(score);
            actualBitsByKey.put(rowKey(r), Float.floatToRawIntBits(score));
        }

        assertThat(actualScores).as(label + " exact score list").isEqualTo(expectedScores);
        if (!expectedScores.isEmpty())
        {
            float cutoffScore = expectedScores.get(expectedScores.size() - 1);
            int cutoffBits = Float.floatToRawIntBits(cutoffScore);
            int cutoffCount = 0;
            for (Float s : expectedScores)
            {
                if (Float.floatToRawIntBits(s) == cutoffBits)
                    cutoffCount++;
            }

            Set<String> checkedExpected = new HashSet<>();
            Set<String> checkedActual = new HashSet<>();
            for (Map.Entry<String, Integer> e : expectedBitsByKey.entrySet())
            {
                if (e.getValue() != cutoffBits || cutoffCount == 1)
                    checkedExpected.add(e.getKey());
            }
            for (Map.Entry<String, Integer> e : actualBitsByKey.entrySet())
            {
                if (e.getValue() != cutoffBits || cutoffCount == 1)
                    checkedActual.add(e.getKey());
            }
            assertThat(checkedActual).as(label + " keys").isEqualTo(checkedExpected);
            for (String key : checkedExpected)
                assertEquals(label + " bit-exact score for " + key, expectedBitsByKey.get(key), actualBitsByKey.get(key));
        }
    }

    private static String rowKey(UntypedResultSet.Row r)
    {
        if (!r.has("ck"))
            return Integer.toString(r.getInt("pk"));
        Object ck = r.getColumns().get(1).type.compose(r.getBlob("ck"));
        return r.getInt("pk") + ":" + (ck instanceof BigDecimal ? ((BigDecimal) ck).stripTrailingZeros() : ck);
    }

    private IndexContext indexContextFor(String tableName, String columnName)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(tableName);
        for (Index idx : cfs.indexManager.listIndexes())
        {
            if (idx instanceof StorageAttachedIndex)
            {
                IndexContext ctx = ((StorageAttachedIndex) idx).getIndexContext();
                if (ctx.getColumnName().equals(columnName))
                    return ctx;
            }
        }
        throw new AssertionError("No SAI index found for " + tableName + '.' + columnName);
    }

    private MemtableIndex singleMemtableIndex(String tableName, String columnName)
    {
        IndexContext ctx = indexContextFor(tableName, columnName);
        assertEquals(1, ctx.getLiveMemtables().size());
        return ctx.getLiveMemtables().values().iterator().next();
    }

    @Test
    public void testFormatJAMaxAnalyzedSizeDefaultAndOverride() throws Throwable
    {
        int expectedDefaultBytes = 1024 * 1024;
        String doc32k = repeatedWords("needle32k", 32 * 1024);
        String doc100k = repeatedWords("needle100k", 100 * 1024);
        // Exceeds WordCollector's 128 KiB per-thread retention cap.
        String doc160k = repeatedWords("needle160k", 160 * 1024);
        // Independent exact token-byte counts just below and at 1 MiB.
        String docJustUnder1m = exactTokenBytes("needleundermib", expectedDefaultBytes - 1);
        String docAt1m = exactTokenBytes("needleatmib", expectedDefaultBytes);

        // Format JA defaults to 1024 KiB on both compact text memtable and position-enabled trie memtable.
        for (boolean withPositions : new boolean[]{ false, true })
        {
            SAIUtil.setCurrentVersion(Version.JA);
            String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
            disableCompaction();
            String opts = withPositions
                          ? "{'index_analyzer': 'standard', 'positions': 'true'}"
                          : "{'index_analyzer': 'standard'}";
            String indexName = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = " + opts);

            execute("INSERT INTO %s (pk, body) VALUES (1, ?)", doc32k);
            execute("INSERT INTO %s (pk, body) VALUES (2, ?)", doc100k);
            execute("INSERT INTO %s (pk, body) VALUES (3, ?)", doc160k);
            execute("INSERT INTO %s (pk, body) VALUES (4, ?)", docJustUnder1m);
            ClientWarn.instance.captureWarnings();
            try
            {
                execute("INSERT INTO %s (pk, body) VALUES (5, ?)", docAt1m);
                assertThat(ClientWarn.instance.getWarnings())
                    .contains(String.format(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, "body", KEYSPACE, indexName));
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }

            assertMemtableIndexType(table, "body", withPositions ? TrieMemtableIndex.class : CompactTextMemtableIndex.class);

            for (String phase : new String[]{ "memtable", "flushed", "compacted" })
            {
                if (phase.equals("flushed"))
                {
                    flush(KEYSPACE, table);
                }
                else if (phase.equals("compacted"))
                {
                    execute("INSERT INTO %s (pk, body) VALUES (6, 'otherword')");
                    flush(KEYSPACE, table);
                    FormatJAParityTest.compactWithMode(this, savedMode);
                }

                assertRows(execute("SELECT pk FROM %s WHERE body : 'needle32k'"), row(1));
                assertRows(execute("SELECT pk FROM %s WHERE body : 'needle100k'"), row(2));
                assertRows(execute("SELECT pk FROM %s WHERE body : 'needle160k'"), row(3));
                assertRows(execute("SELECT pk FROM %s WHERE body : 'needleundermib'"), row(4));
                assertEmpty(execute("SELECT pk FROM %s WHERE body : 'needleatmib'"));
                assertRows(execute("SELECT pk FROM %s ORDER BY body BM25 OF 'needle100k' LIMIT 5"), row(2));
                assertRows(execute("SELECT pk FROM %s ORDER BY body BM25 OF 'needle160k' LIMIT 5"), row(3));
                assertRows(execute("SELECT pk FROM %s ORDER BY body BM25 OF 'needleundermib' LIMIT 5"), row(4));
            }
        }

        // Explicit -Dcassandra.sai.max_analyzed_size_kb overrides the JA default.
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_MAX_ANALYZED_SIZE, 16))
        {
            SAIUtil.setCurrentVersion(Version.JA);
            String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            execute("INSERT INTO %s (pk, body) VALUES (1, ?)", repeatedWords("under16k", 10 * 1024));
            execute("INSERT INTO %s (pk, body) VALUES (2, ?)", repeatedWords("over16k", 20 * 1024));

            assertRows(execute("SELECT pk FROM %s WHERE body : 'under16k'"), row(1));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'over16k'"));
            flush(KEYSPACE, table);
            assertRows(execute("SELECT pk FROM %s WHERE body : 'under16k'"), row(1));
            assertEmpty(execute("SELECT pk FROM %s WHERE body : 'over16k'"));
        }

        // Pre-JA formats keep the 8 KiB default when unset.
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, body) VALUES (1, ?)", repeatedWords("under8k", 4 * 1024));
        execute("INSERT INTO %s (pk, body) VALUES (2, ?)", repeatedWords("over8k", 12 * 1024));
        assertRows(execute("SELECT pk FROM %s WHERE body : 'under8k'"), row(1));
        assertEmpty(execute("SELECT pk FROM %s WHERE body : 'over8k'"));
    }

    private static String exactTokenBytes(String needle, int targetTokenBytes)
    {
        StringBuilder sb = new StringBuilder(targetTokenBytes + targetTokenBytes / 64 + 64);
        sb.append(needle);
        int remaining = targetTokenBytes - needle.length();
        String chunk64 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        while (remaining > 0)
        {
            sb.append(' ');
            int chunk = Math.min(64, remaining);
            if (chunk == 64)
                sb.append(chunk64);
            else
                sb.append(chunk64, 0, chunk);
            remaining -= chunk;
        }
        return sb.toString();
    }

    private static String repeatedWords(String needle, int targetTokenBytes)
    {
        StringBuilder sb = new StringBuilder(targetTokenBytes + targetTokenBytes / 4 + 64);
        sb.append(needle).append(' ');
        int tokenBytes = needle.length();
        for (int i = 0; tokenBytes < targetTokenBytes; i++)
        {
            String word = "w" + i;
            sb.append(word).append(' ');
            tokenBytes += word.length();
        }
        return sb.toString();
    }

    private void assertMemtableIndexType(String tableName, String columnName, Class<? extends MemtableIndex> expectedClass)
    {
        MemtableIndex memtableIndex = singleMemtableIndex(tableName, columnName);
        assertThat(memtableIndex).as(tableName + '.' + columnName).isInstanceOf(expectedClass);
    }
}
