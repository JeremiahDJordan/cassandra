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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.memory.CompactTextMemtableIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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
        for (int i = 0; i < 2000; i++)
            huge.append("longword").append(i).append(' ');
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
        // Exercise comparator-based posting filtering (selective query) and cell-based scoring (broad OR query).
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
            "SELECT pk, ck FROM %s WHERE body FUZZY 'alpa'",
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
        assertBm25ResultSetsMatch(expectedRows, actualRows, label + ": " + queryTemplate);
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

    private void assertMemtableIndexType(String tableName, String columnName, Class<? extends MemtableIndex> expectedClass)
    {
        MemtableIndex memtableIndex = singleMemtableIndex(tableName, columnName);
        assertThat(memtableIndex).as(tableName + '.' + columnName).isInstanceOf(expectedClass);
    }
}
