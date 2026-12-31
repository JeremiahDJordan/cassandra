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

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.codahale.metrics.Histogram;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.ZstdCompressor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.fail;

/**
 * Differential parity tests comparing SAI format JA (uncompressed, LZ4, and Zstd-1) against GA
 * across literals, numerics, collections, DESC clustering columns, ORDER BY, BM25, multi-segment
 * builds, block compression validation, flush compression policy, and corruption detection.
 */
public class FormatJAParityTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void setCompatibilityMode()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void resetDefaults()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    static void compactWithMode(SAITester tester, StorageCompatibilityMode mode)
    {
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        try
        {
            tester.compact();
            tester.waitForCompactions();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    private void assertParity(String gaTable,
                              String[] jaTables,
                              String[] unorderedHits,
                              String[] orderedHits,
                              String[] misses) throws Throwable
    {
        for (String q : unorderedHits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Expected non-empty parity hit for: %s", q).isGreaterThan(0);
            for (String jaTable : jaTables)
                assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
        for (String q : orderedHits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Expected non-empty ordered parity hit for: %s", q).isGreaterThan(0);
            for (String jaTable : jaTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
        for (String q : misses)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected).as("Expected empty miss for: %s", q).isEmpty();
            for (String jaTable : jaTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)));
        }
    }

    @Test
    public void testDifferentialParityAgainstGA() throws Throwable
    {
        String gaTable = createAndPopulateParityTable(Version.GA, null);
        String jaUncompTable = createAndPopulateParityTable(Version.JA, null);
        String jaLz4Table = createAndPopulateParityTable(Version.JA, "{\"class\": \"LZ4Compressor\"}");
        String jaZstdTable = createAndPopulateParityTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");

        // Explicit real equality hits matching generated fixture coordinates:
        // i=75 -> pk=15, ck=75, tenant-02, proj-02; i=1 -> pk=1, ck=1, tenant-00, proj-00; i=120 -> pk=0, ck=120, tenant-04, proj-02.
        String eqHit75 = "SELECT pk, ck FROM %s WHERE v_text = 'https://tenant-02.example.com/v1/proj-02/item-0075'";
        String inHit = "SELECT pk, ck FROM %s WHERE v_text IN ('https://tenant-00.example.com/v1/proj-00/item-0001', 'https://tenant-04.example.com/v1/proj-02/item-0120')";
        assertRows(execute(eqHit75.replace("%s", KEYSPACE + '.' + jaUncompTable)), row(15, 75));
        assertRowsIgnoringOrder(execute(inHit.replace("%s", KEYSPACE + '.' + jaUncompTable)), row(1, 1), row(0, 120));

        String[] unorderedHits = new String[]
        {
            eqHit75,
            inHit,
            "SELECT pk, ck FROM %s WHERE v_text >= 'https://tenant-02.example.com/' AND v_text < 'https://tenant-04.example.com/'",
            "SELECT pk, ck FROM %s WHERE v_text LIKE 'https://tenant-01.example.com/%%'",
            "SELECT pk, ck FROM %s WHERE v_text LIKE '%%proj-02%%'",
            "SELECT pk, ck FROM %s WHERE v_text LIKE '%%item-005_'",
            "SELECT pk, ck FROM %s WHERE v_cat = 'cat-2'",
            "SELECT pk, ck FROM %s WHERE v_cat != 'cat-2'",
            "SELECT pk, ck FROM %s WHERE v_int = 42",
            "SELECT pk, ck FROM %s WHERE v_int >= 30 AND v_int <= 90",
            "SELECT pk, ck FROM %s WHERE v_int > 30 AND v_int < 90",
            "SELECT pk, ck FROM %s WHERE v_bigint >= 100000000 AND v_bigint <= 500000000",
            "SELECT pk, ck FROM %s WHERE v_double > 25.5 AND v_double <= 100.5",
            "SELECT pk, ck FROM %s WHERE v_decimal >= 10.12345678901234567890 AND v_decimal <= 40.99999999999999999999",
            "SELECT pk, ck FROM %s WHERE v_varint >= 50000 AND v_varint <= 150000",
            "SELECT pk, ck FROM %s WHERE v_inet = '10.0.0.17'",
            "SELECT pk, ck FROM %s WHERE v_bool = true",
            "SELECT pk, ck FROM %s WHERE v_bool = false",
            "SELECT pk, ck FROM %s WHERE ck >= 10 AND ck <= 40",
            "SELECT pk, ck FROM %s WHERE v_int >= 20 AND v_int <= 120 AND v_cat = 'cat-1'",
            "SELECT pk, ck FROM %s WHERE v_set CONTAINS 'tag-3'",
            "SELECT pk, ck FROM %s WHERE v_list CONTAINS 7",
            "SELECT pk, ck FROM %s WHERE v_map CONTAINS KEY 'k2'",
            "SELECT pk, ck FROM %s WHERE v_map CONTAINS 20",
            "SELECT pk, ck FROM %s WHERE v_map['k1'] = 10",
            "SELECT pk, ck FROM %s WHERE v_body : 'cassandra' AND v_body : 'index'"
        };

        String[] orderedHits = new String[]
        {
            "SELECT pk, ck FROM %s ORDER BY v_int ASC LIMIT 15",
            "SELECT pk, ck FROM %s ORDER BY v_int DESC LIMIT 15",
            "SELECT pk, ck FROM %s WHERE v_int >= 40 AND v_int <= 80 ORDER BY v_int ASC LIMIT 20",
            "SELECT pk, ck FROM %s WHERE v_int >= 40 AND v_int <= 80 ORDER BY v_int DESC LIMIT 20",
            "SELECT pk, ck FROM %s ORDER BY v_text ASC LIMIT 15",
            "SELECT pk, ck FROM %s ORDER BY v_text DESC LIMIT 15",
            "SELECT pk, ck FROM %s WHERE v_text LIKE 'https://tenant-02.example.com/%%' ORDER BY v_text ASC LIMIT 10",
            "SELECT pk, ck FROM %s WHERE v_text LIKE 'https://tenant-02.example.com/%%' ORDER BY v_text DESC LIMIT 10",
            "SELECT pk, ck FROM %s WHERE pk = 3 ORDER BY ck ASC LIMIT 15",
            "SELECT pk, ck FROM %s WHERE pk = 3 ORDER BY ck DESC LIMIT 15",
            "SELECT pk, ck FROM %s ORDER BY v_body BM25 OF 'cassandra' LIMIT 10",
            "SELECT pk, ck FROM %s ORDER BY v_body BM25 OF 'cassandra index' LIMIT 10"
        };

        String[] misses = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v_text = 'nonexistent-key'",
            "SELECT pk, ck FROM %s WHERE v_int = 999999"
        };

        assertParity(gaTable, new String[]{ jaUncompTable, jaLz4Table, jaZstdTable }, unorderedHits, orderedHits, misses);

        // Verify JA omits DOC_LENGTHS on non-BM25 literal indexes while writing it on BM25 analyzed indexes.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (StorageAttachedIndex idx : group.getIndexes())
        {
            IndexContext ctx = idx.getIndexContext();
            if (!ctx.isLiteral())
                continue;
            IndexDescriptor desc = IndexDescriptor.load(sstable, Collections.singleton(ctx));
            boolean hasDocLengths = desc.perIndexComponents(ctx).has(IndexComponentType.DOC_LENGTHS);
            assertThat(hasDocLengths).as(ctx.getIndexName()).isEqualTo(V10OnDiskFormat.supportsBM25(ctx));
        }
    }

    private String createAndPopulateParityTable(Version version, String compressionJson) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (" +
                                   "pk int, " +
                                   "ck int, " +
                                   "v_text text, " +
                                   "v_cat text, " +
                                   "v_body text, " +
                                   "v_int int, " +
                                   "v_bigint bigint, " +
                                   "v_double double, " +
                                   "v_decimal decimal, " +
                                   "v_varint varint, " +
                                   "v_inet inet, " +
                                   "v_bool boolean, " +
                                   "v_set set<text>, " +
                                   "v_list list<int>, " +
                                   "v_map map<text, int>, " +
                                   "PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");

        String optClause = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        String bm25Opts = compressionJson == null
                          ? " WITH OPTIONS = {'index_analyzer': 'standard'}"
                          : " WITH OPTIONS = {'index_analyzer': 'standard', 'compression': '" + compressionJson + "'}";

        createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_cat) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_body) USING 'StorageAttachedIndex'" + bm25Opts);
        createIndex("CREATE CUSTOM INDEX ON %s(v_int) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_bigint) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_double) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_decimal) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_varint) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_inet) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_bool) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_set) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_list) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(v_map)) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(v_map)) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(v_map)) USING 'StorageAttachedIndex'" + optClause);

        Random rng = new Random(2026L);
        String[] vocab = new String[]{ "cassandra", "index", "trie", "numeric", "storage", "compact", "search", "query" };
        for (int i = 0; i < 240; i++)
        {
            int pk = i % 20;
            int ck = i;
            String url = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i / 30, (i / 10) % 5, i);
            String cat = "cat-" + (i % 5);
            StringBuilder body = new StringBuilder();
            int words = 3 + rng.nextInt(8);
            for (int w = 0; w < words; w++)
            {
                if (w > 0)
                    body.append(' ');
                body.append(vocab[rng.nextInt(vocab.length)]);
            }
            if (i % 4 == 0)
                body.append(" cassandra index");

            Set<String> set = new HashSet<>(Arrays.asList("tag-" + (i % 6), "tag-" + ((i + 2) % 6)));
            List<Integer> list = Arrays.asList(i % 15, i % 15, (i + 3) % 15);
            Map<String, Integer> map = new HashMap<>();
            map.put("k1", (i % 4) * 10);
            map.put("k2", (i % 5) * 10);

            execute("INSERT INTO %s (pk, ck, v_text, v_cat, v_body, v_int, v_bigint, v_double, v_decimal, v_varint, " +
                    "v_inet, v_bool, v_set, v_list, v_map) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    pk, ck, url, cat, body.toString(),
                    i % 150,
                    (long) i * 5_000_000L,
                    i * 0.75,
                    new BigDecimal(String.format("%d.%020d", i / 2, i * 17)),
                    BigInteger.valueOf(i).multiply(BigInteger.valueOf(1000)),
                    InetAddress.getByName("10.0.0." + (i % 32)),
                    (i % 2) == 0,
                    set, list, map);

            if (i == 119)
                flush();
        }
        flush();

        SegmentBuilder.updateLastValidSegmentRowId(70L);
        compactWithMode(this, savedMode);
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        return table;
    }

    @Test
    public void testCompressionOptionValidationAndSizeReduction() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text, v_vec vector<float, 3>)");

        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}"))
            .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': 'not-json'}"))
            .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\", \"chunk_length_in_kb\": 64}'}"))
            .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"Encryptor\"}'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("can't encrypt");
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"NoSuchCompressor\"}'}"))
            .isInstanceOf(ConfigurationException.class);
        assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 999}'}"))
            .isInstanceOf(ConfigurationException.class);
    }

    @Test
    public void testFlushCompressionHonoredOnInitialBuildFlush() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        Config.FlushCompression origFlushComp = DatabaseDescriptor.getFlushCompression();
        DatabaseDescriptor.setFlushCompression(Config.FlushCompression.fast);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text)");
            for (int i = 0; i < 400; i++)
                execute("INSERT INTO %s (pk, v_text) VALUES (?, ?)", i, String.format("https://flush-test.example.com/item-%05d", i));
            createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            assertSegmentCompressor(LZ4Compressor.class);
            compactWithMode(this, savedMode);
            assertSegmentCompressor(ZstdCompressor.class);

            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_int int)");
            for (int i = 0; i < 400; i++)
                execute("INSERT INTO %s (pk, v_int) VALUES (?, ?)", i, i * 3);
            createIndex("CREATE CUSTOM INDEX ON %s(v_int) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
            assertSegmentCompressor(LZ4Compressor.class);
            compactWithMode(this, savedMode);
            assertSegmentCompressor(ZstdCompressor.class);
        }
        finally
        {
            DatabaseDescriptor.setFlushCompression(origFlushComp);
        }
    }

    private void assertSegmentCompressor(Class<?> expectedCompressor) throws Exception
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        StorageAttachedIndex index = group.getIndexes().iterator().next();
        IndexContext ctx = index.getIndexContext();
        int checked = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexDescriptor desc = IndexDescriptor.load(sstable, Collections.singleton(ctx));
            IndexComponent.ForRead termsComp = desc.perIndexComponents(ctx).get(IndexComponentType.TERMS_DATA);
            List<SegmentMetadata> metas = SegmentMetadata.loadForTesting(MetadataSource.loadMetadata(desc.perIndexComponents(ctx)), ctx);
            for (SegmentMetadata seg : metas)
            {
                SegmentMetadata.ComponentMetadata termsMeta = seg.componentMetadatas.get(IndexComponentType.TERMS_DATA);
                V10SegmentMeta v10Meta = V10SegmentMeta.fromComponentMetadata(termsMeta,
                                                                              ctx.getKeyspace(),
                                                                              ctx.getTable(),
                                                                              termsComp.file().length(),
                                                                              termsComp.file().path());
                assertThat(v10Meta.compression).isNotNull();
                assertThat(v10Meta.compression.getSstableCompressor()).isInstanceOf(expectedCompressor);
                checked++;
            }
        }
        assertThat(checked).isGreaterThan(0);
    }

    @Test
    public void testNumericEdgeTypesAndSpecialValuesParityAgainstGA() throws Throwable
    {
        String gaTable = createAndPopulateEdgeNumericTable(Version.GA);
        String jaTable = createAndPopulateEdgeNumericTable(Version.JA);

        String[] unordered = new String[]
        {
            "SELECT pk FROM %s WHERE v_int = -2147483648",
            "SELECT pk FROM %s WHERE v_int = 2147483647",
            "SELECT pk FROM %s WHERE v_int >= -2147483648 AND v_int <= 0",
            "SELECT pk FROM %s WHERE v_bigint = -9223372036854775808",
            "SELECT pk FROM %s WHERE v_bigint = 9223372036854775807",
            "SELECT pk FROM %s WHERE v_bigint >= 0 AND v_bigint <= 9223372036854775807",
            "SELECT pk FROM %s WHERE v_tiny >= -128 AND v_tiny <= 0",
            "SELECT pk FROM %s WHERE v_small >= -32768 AND v_small <= 100",
            "SELECT pk FROM %s WHERE v_float >= -1.0 AND v_float <= 1.0",
            "SELECT pk FROM %s WHERE v_float = 0.0",
            "SELECT pk FROM %s WHERE v_double >= -1.0 AND v_double <= 1.0",
            "SELECT pk FROM %s WHERE v_double = 0.0",
            "SELECT pk FROM %s WHERE v_date >= '2024-01-01' AND v_date <= '2024-06-01'",
            "SELECT pk FROM %s WHERE v_time >= '01:00:00.000000000' AND v_time <= '12:00:00.000000000'"
        };

        String[] ordered = new String[]
        {
            "SELECT pk FROM %s ORDER BY v_int ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_int DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_bigint ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_bigint DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_tiny ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_tiny DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_small ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_small DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_float ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_float DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_double ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_double DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_date ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_date DESC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_time ASC LIMIT 20",
            "SELECT pk FROM %s ORDER BY v_time DESC LIMIT 20"
        };

        assertParity(gaTable, new String[]{ jaTable }, unordered, ordered, new String[0]);

        for (float f : new float[]{ Float.NaN, Float.NEGATIVE_INFINITY, -0.0f, 0.0f, Float.POSITIVE_INFINITY })
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " WHERE v_float = ?", f));
            assertThat(expected.length).isGreaterThan(0);
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE v_float = ?", f), expected);
        }
        for (double d : new double[]{ Double.NaN, Double.NEGATIVE_INFINITY, -0.0d, 0.0d, Double.POSITIVE_INFINITY })
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " WHERE v_double = ?", d));
            assertThat(expected.length).isGreaterThan(0);
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE v_double = ?", d), expected);
        }
    }

    /**
     * The values of these types are shorter than their terms. The queries run in the thread of the test, because the
     * searches of a thread share a buffer.
     */
    @Test
    public void testEqualityOnPaddedTypesAfterWiderType()
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, u uuid, s smallint, t tinyint, d date, tm time)");
        for (String column : new String[]{ "u", "s", "t", "d", "tm" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, u, s, t, d, tm) VALUES (1, a4a70900-24e1-41df-8924-001ff3591711, -300, 7, '2026-01-01', '08:12:54')");
        flush();

        for (String restriction : new String[]{ "s = -300", "t = 7", "d = '2026-01-01'", "tm = '08:12:54'" })
        {
            assertRows(executeInternal("SELECT pk FROM %s WHERE u = a4a70900-24e1-41df-8924-001ff3591711"), row(1));
            assertRows(executeInternal("SELECT pk FROM %s WHERE " + restriction), row(1));
        }
    }

    private String createAndPopulateEdgeNumericTable(Version version) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (" +
                                   "pk int PRIMARY KEY, " +
                                   "v_int int, " +
                                   "v_bigint bigint, " +
                                   "v_tiny tinyint, " +
                                   "v_small smallint, " +
                                   "v_float float, " +
                                   "v_double double, " +
                                   "v_date date, " +
                                   "v_time time)");

        createIndex("CREATE CUSTOM INDEX ON %s(v_int) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_bigint) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_tiny) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_small) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_float) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_double) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_date) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_time) USING 'StorageAttachedIndex'");

        int[] ints = new int[]{ Integer.MIN_VALUE, -1000, -1, 0, 1, 1000, Integer.MAX_VALUE };
        long[] bigints = new long[]{ Long.MIN_VALUE, -1_000_000L, -1L, 0L, 1L, 1_000_000L, Long.MAX_VALUE };
        byte[] tinies = new byte[]{ Byte.MIN_VALUE, -42, -1, 0, 1, 42, Byte.MAX_VALUE };
        short[] smalls = new short[]{ Short.MIN_VALUE, -500, -1, 0, 1, 500, Short.MAX_VALUE };
        float[] floats = new float[]{ Float.NEGATIVE_INFINITY, -10.5f, -0.0f, 0.0f, 10.5f, Float.POSITIVE_INFINITY, Float.NaN };
        double[] doubles = new double[]{ Double.NEGATIVE_INFINITY, -10.5d, -0.0d, 0.0d, 10.5d, Double.POSITIVE_INFINITY, Double.NaN };

        for (int i = 0; i < ints.length; i++)
        {
            execute("INSERT INTO %s (pk, v_int, v_bigint, v_tiny, v_small, v_float, v_double, v_date, v_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, '2024-01-01', '00:00:00.000000000')",
                    i, ints[i], bigints[i], tinies[i], smalls[i], floats[i], doubles[i]);
        }
        for (int i = 0; i < 60; i++)
        {
            int pk = 100 + i;
            String date = String.format("2024-%02d-%02d", 1 + (i % 12), 1 + (i % 28));
            String time = String.format("%02d:%02d:00.000000000", i % 24, i % 60);
            execute("INSERT INTO %s (pk, v_int, v_bigint, v_tiny, v_small, v_float, v_double, v_date, v_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, '" + date + "', '" + time + "')",
                    pk, (i - 30) * 100, (long) (i - 30) * 10_000L, (byte) (i - 30), (short) ((i - 30) * 10),
                    (i - 30) * 0.25f, (i - 30) * 0.25d);
        }
        flush();
        compactWithMode(this, savedMode);
        return table;
    }

    @Test
    public void testMultiBlockSizeAndLazyMergeParityAgainstGA() throws Throwable
    {
        String gaTable = createAndPopulateLargeMultiBlockTable(Version.GA, null);
        long gaUrlBytes = indexBytesForColumn("v_text");
        String jaUncomp = createAndPopulateLargeMultiBlockTable(Version.JA, null);
        long jaUncompUrlBytes = indexBytesForColumn("v_text");
        String jaZstd = createAndPopulateLargeMultiBlockTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");
        long jaZstdUrlBytes = indexBytesForColumn("v_text");

        assertThat(jaUncompUrlBytes).as("JA uncompressed URL index should be smaller than GA").isLessThan(gaUrlBytes);
        assertThat(jaZstdUrlBytes).as("JA Zstd-1 URL index should be smaller than JA uncompressed").isLessThan(jaUncompUrlBytes);

        // Explicit real equality hit for i=2450 -> tenant = 2450/400 = 06, proj = (2450/40)%10 = 01.
        String eqHit2450 = "SELECT pk FROM %s WHERE v_text = 'https://tenant-06.cluster.internal/v2/proj-01/item-002450'";
        assertRows(execute(eqHit2450.replace("%s", KEYSPACE + '.' + jaUncomp)), row(2450));

        String[] unordered = new String[]
        {
            eqHit2450,
            "SELECT pk FROM %s WHERE v_text >= 'https://tenant-02.cluster.internal/' AND v_text < 'https://tenant-06.cluster.internal/'",
            "SELECT pk FROM %s WHERE v_text LIKE 'https://tenant-05.cluster.internal/%%'",
            "SELECT pk FROM %s WHERE v_text LIKE '%%proj-04%%'",
            "SELECT pk FROM %s WHERE v_bucket = 'bucket-2'",
            "SELECT pk FROM %s WHERE v_bucket = 'bucket-2' AND v_int >= 1000 AND v_int <= 3000",
            "SELECT pk FROM %s WHERE v_int = 2345",
            "SELECT pk FROM %s WHERE v_int >= 500 AND v_int <= 3500",
            "SELECT pk FROM %s WHERE v_decimal >= 400.00000000000000000000 AND v_decimal <= 3400.99999999999999999999",
            "SELECT pk FROM %s WHERE v_decimal >= 1000.0 AND v_decimal <= 2500.0"
        };

        String[] ordered = new String[]
        {
            "SELECT pk FROM %s ORDER BY v_text ASC LIMIT 25",
            "SELECT pk FROM %s ORDER BY v_text DESC LIMIT 25",
            "SELECT pk FROM %s ORDER BY v_int ASC LIMIT 25",
            "SELECT pk FROM %s ORDER BY v_int DESC LIMIT 25",
            "SELECT pk FROM %s WHERE v_int >= 1000 AND v_int <= 2500 ORDER BY v_int DESC LIMIT 25"
        };

        String[] misses = new String[]
        {
            "SELECT pk FROM %s WHERE v_text = 'https://tenant-99.cluster.internal/v2/proj-00/item-999999'"
        };

        assertParity(gaTable, new String[]{ jaUncomp, jaZstd }, unordered, ordered, misses);

        int origMaxLazy = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(2);
        try
        {
            String q = "SELECT pk FROM %s WHERE v_text LIKE 'https://tenant-05.cluster.internal/%%'";
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).isEqualTo(1000);
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)), expected);
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaZstd)), expected);
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(origMaxLazy);
        }
    }

    private long indexBytesForColumn(String columnName)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (StorageAttachedIndex idx : group.getIndexes())
        {
            if (idx.getIndexContext().getColumnName().equals(columnName))
                return idx.getIndexContext().diskUsage();
        }
        throw new AssertionError("Missing index on column " + columnName);
    }

    private String createAndPopulateLargeMultiBlockTable(Version version, String compressionJson) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text, v_bucket text, v_int int, v_decimal decimal)");
        String optClause = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        String decOpts = compressionJson == null
                         ? " WITH OPTIONS = {'bkd_postings_min_leaves': '16'}"
                         : " WITH OPTIONS = {'bkd_postings_min_leaves': '16', 'compression': '" + compressionJson + "'}";

        createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_bucket) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_int) USING 'StorageAttachedIndex'" + optClause);
        createIndex("CREATE CUSTOM INDEX ON %s(v_decimal) USING 'StorageAttachedIndex'" + decOpts);

        for (int i = 0; i < 4000; i++)
        {
            String url = String.format("https://tenant-%02d.cluster.internal/v2/proj-%02d/item-%06d", i / 400, (i / 40) % 10, i);
            String bucket = "bucket-" + (i % 6);
            BigDecimal dec = new BigDecimal(String.format("%d.%020d", i, (i * 13) % 1_000_000));
            execute("INSERT INTO %s (pk, v_text, v_bucket, v_int, v_decimal) VALUES (?, ?, ?, ?, ?)", i, url, bucket, i, dec);
        }
        for (int i = 0; i < 600; i++)
        {
            int pk = 4000 + i;
            String url = String.format("https://tenant-05.cluster.internal/shared-%02d", i % 2);
            execute("INSERT INTO %s (pk, v_text, v_bucket, v_int, v_decimal) VALUES (?, ?, ?, ?, ?)",
                    pk, url, "bucket-0", pk, new BigDecimal(pk));
        }
        flush();
        compactWithMode(this, savedMode);
        return table;
    }

    @Test
    public void testCorruptionDetectionOnCompressedJA() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard', 'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
        // Write >8 KiB (>= 3 pages) of POSTING_LISTS so interior page 1 is untouched by open-time header/footer validation
        int numSharedTokens = 60;
        for (int i = 0; i < 900; i++)
        {
            StringBuilder sb = new StringBuilder(320);
            for (int t = 0; t < numSharedTokens; t++)
            {
                if (((i + t) & 1) == 0)
                    sb.append("sharedtok").append(t).append(' ');
            }
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, sb.toString());
        }
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        StorageAttachedIndex index = StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes().iterator().next();
        IndexContext ctx = index.getIndexContext();
        IndexDescriptor desc = IndexDescriptor.load(sstable, Collections.singleton(ctx));
        IndexComponent.ForRead termsComponent = desc.perIndexComponents(ctx).get(IndexComponentType.TERMS_DATA);
        IndexComponent.ForRead postingsComponent = desc.perIndexComponents(ctx).get(IndexComponentType.POSTING_LISTS);

        V10OnDiskFormat.instance.validateIndexComponent(termsComponent, true);
        V10OnDiskFormat.instance.validateIndexComponent(postingsComponent, true);

        // Corrupt interior page 1 of POSTING_LISTS and verify both live query and validation fail with CorruptIndexException
        File postingsFile = postingsComponent.file().toJavaIOFile();
        assertThat(postingsFile.length()).isGreaterThan(8192L);
        try (RandomAccessFile raf = new RandomAccessFile(postingsFile, "rw"))
        {
            raf.seek(4096 + 32);
            int orig = raf.read();
            raf.seek(4096 + 32);
            raf.write(orig ^ 0xFF);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(postingsComponent.file());
        assertThatThrownBy(() -> {
            for (int t = 0; t < numSharedTokens; t++)
                executeInternal("SELECT pk FROM %s WHERE v : ?", "sharedtok" + t);
        }).satisfies(t -> assertThat(Throwables.isCausedBy(t, CorruptSSTableException.class::isInstance)).isTrue());
        assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(postingsComponent, true))
            .isInstanceOf(UncheckedIOException.class);

        // Corrupt interior page 1 of TERMS_DATA on a fresh table and verify both live query and validation fail
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");
        Random rng = new Random(99L);
        for (int i = 0; i < 1200; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i,
                    String.format("https://tenant-%02d.example.com/resource/item-%05d-%016x", i % 10, i, rng.nextLong()));
        flush();

        ColumnFamilyStore termsCfs = getCurrentColumnFamilyStore();
        SSTableReader termsSstable = termsCfs.getLiveSSTables().iterator().next();
        IndexContext termsCtx = StorageAttachedIndexGroup.getIndexGroup(termsCfs).getIndexes().iterator().next().getIndexContext();
        IndexComponent.ForRead freshTerms = IndexDescriptor.load(termsSstable, Collections.singleton(termsCtx))
                                                           .perIndexComponents(termsCtx).get(IndexComponentType.TERMS_DATA);
        File termsFile = freshTerms.file().toJavaIOFile();
        assertThat(termsFile.length()).isGreaterThan(8192L);
        try (RandomAccessFile raf = new RandomAccessFile(termsFile, "rw"))
        {
            raf.seek(4096 + 32);
            int orig = raf.read();
            raf.seek(4096 + 32);
            raf.write(orig ^ 0xFF);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(freshTerms.file());
        assertThatThrownBy(() -> executeInternal("SELECT pk FROM %s WHERE v >= 'https://tenant-00' AND v <= 'https://tenant-99'"))
            .satisfies(t -> assertThat(Throwables.isCausedBy(t, CorruptSSTableException.class::isInstance)).isTrue());
        assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(freshTerms, true))
            .isInstanceOf(UncheckedIOException.class);
    }

    @Test
    public void testCompressionOptionPeerAndCompatibilityGuards() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text)");
        String createCompressed = "CREATE CUSTOM INDEX comp_idx ON %s(v_text) USING 'StorageAttachedIndex' " +
                                  "WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}";

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_4,
                                                                             StorageCompatibilityMode.HCD_1,
                                                                             StorageCompatibilityMode.DSE_6_8,
                                                                             StorageCompatibilityMode.DSE_6_9,
                                                                             StorageCompatibilityMode.DSE_5_1,
                                                                             StorageCompatibilityMode.CASSANDRA_5 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatThrownBy(() -> execute(createCompressed))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(StorageAttachedIndex.COMPRESSION_OPTION_UNSUPPORTED_IN_COMPATIBILITY_MODE_MESSAGE, mode));
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        createIndex(createCompressed);
        dropIndex("DROP INDEX %s.comp_idx");

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        Config.NewFeaturePeerVersionCheck origCheck = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        try (FakePeer peer = new FakePeer("127.0.0.2"))
        {
            assertThatThrownBy(() -> execute(createCompressed))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(StorageAttachedIndex.COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                          "v_text", Collections.singleton(peer.address)));

            for (int version : new int[]{ MessagingService.VERSION_40,
                                          MessagingService.VERSION_50,
                                          MessagingService.VERSION_DS_12,
                                          MessagingService.VERSION_DS_20,
                                          MessagingService.VERSION_DS_22,
                                          MessagingService.VERSION_DS_30,
                                          MessagingService.VERSION_DSE_68 })
            {
                peer.messagingVersion(version).alive(true);
                assertThatThrownBy(() -> execute(createCompressed))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage(String.format(StorageAttachedIndex.COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                              "v_text", Collections.singleton(peer.address)));
            }

            StorageService.instance.setNewFeaturePeerVersionCheck("none");
            createIndex(createCompressed);
            dropIndex("DROP INDEX %s.comp_idx");

            StorageService.instance.setNewFeaturePeerVersionCheck("messaging");
            peer.messagingVersion(MessagingService.VERSION_DS_23).alive(true);
            createIndex(createCompressed);
            dropIndex("DROP INDEX %s.comp_idx");
        }
        finally
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(origCheck);
        }
    }

    @Test
    public void testLimitQueryOverExternalPostingListsRecordsMetrics() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        disableCompaction();

        int numSSTables = 2;
        int termsPerSSTable = 30;
        int rowsPerTerm = V10PostingsWriter.MAX_INLINE_ROWS + 1;
        int pk = 0;
        for (int s = 0; s < numSSTables; s++)
        {
            for (int t = 0; t < termsPerSSTable; t++)
            {
                String term = String.format("term_%04d", s * termsPerSSTable + t);
                for (int r = 0; r < rowsPerTerm; r++)
                    execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk++, term);
            }
            flush();
        }

        StorageAttachedIndex saiIndex = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        ColumnQueryMetrics.TrieIndexMetrics trieMetrics = (ColumnQueryMetrics.TrieIndexMetrics) saiIndex.getIndexContext().getColumnQueryMetrics();
        Histogram opened = trieMetrics.postingListsOpened.get();
        long initialMerges = opened.getCount();

        UntypedResultSet result = execute("SELECT pk FROM %s WHERE v >= 'term_0000' AND v <= 'term_0999' LIMIT 10");
        assertThat(result.size()).isEqualTo(10);
        assertThat(opened.getCount()).isEqualTo(initialMerges + numSSTables);
        assertThat(opened.getSnapshot().getMax()).isGreaterThan(1L);
    }

    /**
     * Searches of inline and external posting lists, and of ranges that merge both.
     */
    @Test
    public void testPostingListMetricsParityAgainstGA() throws Throwable
    {
        List<List<Long>> expected = null;
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text, n int)");
            disableCompaction();
            IndexContext text = getIndexContext(createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'"));
            IndexContext number = getIndexContext(createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'"));
            for (int i = 0; i < 1000; i++)
                execute("INSERT INTO %s (pk, s, n) VALUES (?, ?, ?)", i, i == 999 ? "single" : i % 100 == 0 ? "rare" : "common", i % 100 == 0 ? 1 : 2);
            flush();

            ByteBuffer common = UTF8Type.instance.decompose("common");
            ByteBuffer rare = UTF8Type.instance.decompose("rare");
            ByteBuffer single = UTF8Type.instance.decompose("single");
            ByteBuffer one = Int32Type.instance.decompose(1);
            ByteBuffer two = Int32Type.instance.decompose(2);
            List<List<Long>> actual = List.of(postingsRead(new Expression(text).add(Operator.EQ, common)),
                                              postingsRead(new Expression(text).add(Operator.EQ, rare)),
                                              postingsRead(new Expression(text).add(Operator.EQ, single)),
                                              postingsRead(new Expression(text).add(Operator.EQ, UTF8Type.instance.decompose("absent"))),
                                              postingsRead(new Expression(text).add(Operator.GTE, common).add(Operator.LTE, rare)),
                                              postingsRead(new Expression(number).add(Operator.GTE, one).add(Operator.LTE, two)),
                                              postingsRead(new Expression(number).add(Operator.GTE, Int32Type.instance.decompose(3))),
                                              skips(new Expression(text).add(Operator.EQ, common)),
                                              skips(new Expression(text).add(Operator.EQ, rare)),
                                              skips(new Expression(text).add(Operator.EQ, single)));
            if (expected == null)
                expected = actual;
            assertThat(actual).isEqualTo(expected);
            assertThat(actual.get(0)).isEqualTo(List.of(989L, 0L, 0L, 0L));
        }
    }

    /** @return the number of skips of the literal index, of a search that skips to some of the partitions */
    private static List<Long> skips(Expression expression) throws IOException
    {
        List<Token> tokens = IntStream.range(0, 1000)
                                      .mapToObj(pk -> DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(pk)))
                                      .sorted()
                                      .collect(Collectors.toList());
        QueryContext queryContext = new QueryContext();
        SSTableIndex index = Iterables.getOnlyElement(expression.context.getView().getIndexes());
        try (KeyRangeIterator keys = index.search(expression, DataRange.allData(DatabaseDescriptor.getPartitioner()).keyRange(), queryContext, false))
        {
            int i = 0;
            do
            {
                keys.skipTo(expression.context.keyFactory().createTokenOnly(tokens.get(i)));
                i += 200;
            }
            while (keys.hasNext() && i < tokens.size());
        }
        long skips = queryContext.snapshot().triePostingsSkips;
        assertThat(skips).isPositive();
        return List.of(skips);
    }

    /** @return the numbers of decoded postings of the literal and numeric index, and those of the skips */
    private static List<Long> postingsRead(Expression expression) throws IOException
    {
        QueryContext queryContext = new QueryContext();
        SSTableIndex index = Iterables.getOnlyElement(expression.context.getView().getIndexes());
        try (KeyRangeIterator keys = index.search(expression, DataRange.allData(DatabaseDescriptor.getPartitioner()).keyRange(), queryContext, false))
        {
            while (keys.hasNext())
                keys.next();
        }
        QueryContext.Snapshot read = queryContext.snapshot();
        return List.of(read.triePostingsDecodes, read.bkdPostingsDecodes, read.triePostingsSkips, read.bkdPostingsSkips);
    }

    @Test
    public void testPageChecksumsCorruptionAndTruncationModes() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        Config.DiskAccessMode origAccess = DatabaseDescriptor.getDiskAccessMode();
        try
        {
            for (Config.DiskAccessMode accessMode : new Config.DiskAccessMode[]{ Config.DiskAccessMode.mmap, Config.DiskAccessMode.standard })
            {
                DatabaseDescriptor.setDiskAccessMode(accessMode);
                createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
                createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

                int rows = V10PostingsWriter.MAX_INLINE_ROWS + 300;
                for (int i = 0; i < rows; i++)
                {
                    execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i,
                            "shared_ext_tok unique_" + String.format("%05d", i) + "_padding_value_for_pages");
                }
                flush();

                ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
                SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
                IndexContext ctx = StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes().iterator().next().getIndexContext();
                IndexComponents.ForRead comps = IndexDescriptor.load(sstable, Collections.singleton(ctx)).perIndexComponents(ctx);
                IndexComponent.ForRead termsComp = comps.get(IndexComponentType.TERMS_DATA);
                IndexComponent.ForRead postingsComp = comps.get(IndexComponentType.POSTING_LISTS);
                IndexComponent.ForRead checksumsComp = comps.get(IndexComponentType.PAGE_CHECKSUMS);

                assertThat(termsComp.file().length()).isGreaterThan(4096L);
                assertThat(postingsComp.file().length()).isGreaterThanOrEqualTo(4096L);
                assertThat(checksumsComp.file().length()).isGreaterThanOrEqualTo(4096L);

                // Clean validation succeeds for both checksum=false and checksum=true
                for (IndexComponent.ForRead c : List.of(termsComp, postingsComp, checksumsComp))
                {
                    V10OnDiskFormat.instance.validateIndexComponent(c, false);
                    V10OnDiskFormat.instance.validateIndexComponent(c, true);
                }

                // Interior page corruption in TERMS_DATA: checksum=false skips data scan, checksum=true catches it
                byte[] origTerms = java.nio.file.Files.readAllBytes(termsComp.file().toPath());
                byte[] origPostings = java.nio.file.Files.readAllBytes(postingsComp.file().toPath());
                byte[] origChecksums = java.nio.file.Files.readAllBytes(checksumsComp.file().toPath());

                try
                {
                    // 1. Interior TERMS_DATA corruption
                    byte[] badTerms = origTerms.clone();
                    badTerms[4096 + 64] ^= 0x55;
                    java.nio.file.Files.write(termsComp.file().toPath(), badTerms);
                    if (ChunkCache.instance != null)
                        ChunkCache.instance.invalidateFileNow(termsComp.file());
                    V10OnDiskFormat.instance.validateIndexComponent(termsComp, false);
                    assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(termsComp, true))
                        .isInstanceOf(UncheckedIOException.class);
                    java.nio.file.Files.write(termsComp.file().toPath(), origTerms);

                    // 2. PAGE_CHECKSUMS corruption in both mmap and standard modes (validation + fresh open/read)
                    byte[] badChecksums = origChecksums.clone();
                    badChecksums[16] ^= 0xFF;
                    java.nio.file.Files.write(checksumsComp.file().toPath(), badChecksums);
                    if (ChunkCache.instance != null)
                    {
                        ChunkCache.instance.invalidateFileNow(checksumsComp.file());
                        ChunkCache.instance.invalidateFileNow(termsComp.file());
                    }
                    assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(checksumsComp, true))
                        .isInstanceOf(UncheckedIOException.class);
                    assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(termsComp, true))
                        .isInstanceOf(UncheckedIOException.class);
                    try (org.apache.cassandra.index.sai.disk.v1.PerIndexFiles pif = new org.apache.cassandra.index.sai.disk.v1.PerIndexFiles(comps);
                         org.apache.cassandra.io.util.FileHandle tfh = pif.termsData())
                    {
                        org.apache.cassandra.io.util.Rebufferer rebuf = tfh.instantiateRebufferer(null, org.apache.cassandra.io.util.ReadPattern.RANDOM);
                        try
                        {
                            assertThatThrownBy(() -> rebuf.rebuffer(0L))
                                .isInstanceOf(CorruptSSTableException.class);
                        }
                        finally
                        {
                            rebuf.closeReader();
                        }
                    }
                    java.nio.file.Files.write(checksumsComp.file().toPath(), origChecksums);

                    // 3. Sub-page zero-tail truncation and whole-page truncation on all 3 components
                    for (IndexComponent.ForRead target : List.of(termsComp, postingsComp, checksumsComp))
                    {
                        byte[] orig = target == termsComp ? origTerms : (target == postingsComp ? origPostings : origChecksums);
                        // Sub-page truncation (-17 bytes)
                        java.nio.file.Files.write(target.file().toPath(), Arrays.copyOf(orig, orig.length - 17));
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(target, false))
                            .isInstanceOf(UncheckedIOException.class);
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.openPerIndexFiles(comps, null))
                            .isInstanceOf(UncheckedIOException.class);

                        // Whole-page truncation (-4096 bytes)
                        java.nio.file.Files.write(target.file().toPath(), Arrays.copyOf(orig, orig.length - 4096));
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(target, false))
                            .isInstanceOf(UncheckedIOException.class);
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.openPerIndexFiles(comps, null))
                            .isInstanceOf(UncheckedIOException.class);

                        java.nio.file.Files.write(target.file().toPath(), orig);
                    }

                    // 4. Missing META must fail cleanly with UncheckedIOException (never NPE)
                    IndexComponent.ForRead metaComp = comps.get(IndexComponentType.META);
                    byte[] origMeta = java.nio.file.Files.readAllBytes(metaComp.file().toPath());
                    try
                    {
                        assertThat(metaComp.file().tryDelete()).isTrue();
                        IndexComponents.ForRead missingMetaComps = IndexDescriptor.load(sstable, Collections.singleton(ctx)).perIndexComponents(ctx);
                        assertThat(missingMetaComps.has(IndexComponentType.TERMS_DATA)).isTrue();
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(missingMetaComps.get(IndexComponentType.TERMS_DATA), false))
                            .isInstanceOf(UncheckedIOException.class);
                        assertThatThrownBy(() -> V10OnDiskFormat.instance.openPerIndexFiles(missingMetaComps, null))
                            .isInstanceOf(UncheckedIOException.class);
                    }
                    finally
                    {
                        java.nio.file.Files.write(metaComp.file().toPath(), origMeta);
                    }
                }
                finally
                {
                    java.nio.file.Files.write(termsComp.file().toPath(), origTerms);
                    java.nio.file.Files.write(postingsComp.file().toPath(), origPostings);
                    java.nio.file.Files.write(checksumsComp.file().toPath(), origChecksums);
                    if (ChunkCache.instance != null)
                        ChunkCache.instance.clear();
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setDiskAccessMode(origAccess);
        }
    }

    @Test
    public void testEmptyAndZeroPostingIndexesAndOpenFileCounts() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, empty_col text, singleton_col text, bm25_col text, vec vector<float, 2>)");
        String emptyIdx = createIndex("CREATE CUSTOM INDEX ON %s(empty_col) USING 'StorageAttachedIndex'");
        String singletonIdx = createIndex("CREATE CUSTOM INDEX ON %s(singleton_col) USING 'StorageAttachedIndex'");
        String bm25Idx = createIndex("CREATE CUSTOM INDEX ON %s(bm25_col) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String vecIdx = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");

        // Verify openFilesPerIndex counts: 3 for ordinary JA, 4 for BM25, vector unchanged
        IndexContext emptyCtx = getIndexContext(emptyIdx);
        IndexContext singletonCtx = getIndexContext(singletonIdx);
        IndexContext bm25Ctx = getIndexContext(bm25Idx);
        IndexContext vecCtx = getIndexContext(vecIdx);
        assertThat(V10OnDiskFormat.instance.openFilesPerIndex(emptyCtx)).isEqualTo(3);
        assertThat(V10OnDiskFormat.instance.openFilesPerIndex(singletonCtx)).isEqualTo(3);
        assertThat(V10OnDiskFormat.instance.openFilesPerIndex(bm25Ctx)).isEqualTo(4);
        assertThat(V10OnDiskFormat.instance.perIndexComponentTypes(vecCtx)).doesNotContain(IndexComponentType.PAGE_CHECKSUMS);
        assertThat(V10OnDiskFormat.instance.perIndexComponentTypes(vecCtx.getValidator())).doesNotContain(IndexComponentType.PAGE_CHECKSUMS);

        // Insert rows where empty_col is always null and singleton_col has unique non-null values (0 external postings)
        for (int i = 0; i < 50; i++)
            execute("INSERT INTO %s (pk, singleton_col, bm25_col, vec) VALUES (?, ?, ?, ?)",
                    i, "uniq_" + i, "word_" + i, vector(i + 1.0f, i + 2.0f));
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        IndexDescriptor desc = IndexDescriptor.load(sstable, Set.of(emptyCtx, singletonCtx, bm25Ctx, vecCtx));

        // Empty 0-row index is marker-only with NO PAGE_CHECKSUMS
        IndexComponents.ForRead emptyComps = desc.perIndexComponents(emptyCtx);
        assertThat(emptyComps.isEmpty()).isTrue();
        assertThat(emptyComps.has(IndexComponentType.PAGE_CHECKSUMS)).isFalse();
        assertThat(emptyComps.isValid(true, c -> fail("Unexpected invalid component: " + c))).isTrue();

        // All-singleton dense index has 0-byte POSTING_LISTS and valid PAGE_CHECKSUMS
        IndexComponents.ForRead singletonComps = desc.perIndexComponents(singletonCtx);
        assertThat(singletonComps.has(IndexComponentType.PAGE_CHECKSUMS)).isTrue();
        assertThat(singletonComps.get(IndexComponentType.POSTING_LISTS).file().length()).isEqualTo(0L);
        assertThat(singletonComps.get(IndexComponentType.TERMS_DATA).file().length()).isGreaterThan(0L);
        assertThat(singletonComps.isValid(true, c -> fail("Unexpected invalid component: " + c))).isTrue();
        assertRows(execute("SELECT pk FROM %s WHERE singleton_col = 'uniq_25'"), row(25));
    }
}
