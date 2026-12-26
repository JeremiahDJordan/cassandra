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
import java.io.RandomAccessFile;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.lucene.index.CorruptIndexException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Differential parity tests comparing SAI format JA (uncompressed, LZ4, and Zstd-1) against GA
 * across literals, numerics, collections, DESC clustering columns, ORDER BY, BM25, multi-segment
 * builds, block compression validation, and corruption detection.
 */
public class FormatJAParityTest extends SAITester
{
    private static final long BASE_TS = 1704067200000L;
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

    @Test
    public void testDifferentialParityAgainstGA() throws Throwable
    {
        String gaTable = createAndPopulateParityTable(Version.GA, null);
        String jaUncompTable = createAndPopulateParityTable(Version.JA, null);
        String jaLz4Table = createAndPopulateParityTable(Version.JA, "{\"class\": \"LZ4Compressor\"}");
        String jaZstdTable = createAndPopulateParityTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");

        String[] unorderedQueries = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v_text = 'https://tenant-03.example.com/v1/proj-02/item-0075'",
            "SELECT pk, ck FROM %s WHERE v_text = 'nonexistent-key'",
            "SELECT pk, ck FROM %s WHERE v_text IN ('https://tenant-00.example.com/v1/proj-00/item-0001', 'https://tenant-04.example.com/v1/proj-03/item-0120')",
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

        String[] orderedQueries = new String[]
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
            "SELECT pk, ck FROM %s ORDER BY v_body BM25 OF 'cassandra index' LIMIT 10",
            "SELECT pk, ck FROM %s ORDER BY v_body BM25 OF 'cassandra cassandra' LIMIT 10"
        };

        String[] jaTables = new String[]{ jaUncompTable, jaLz4Table, jaZstdTable };

        for (String q : unorderedQueries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            for (String jaTable : jaTables)
                assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }

        for (String q : orderedQueries)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            for (String jaTable : jaTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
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
                                   "v_ts timestamp, " +
                                   "v_uuid uuid, " +
                                   "v_tuuid timeuuid, " +
                                   "v_blob blob, " +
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
                    "v_inet, v_bool, v_ts, v_uuid, v_tuuid, v_blob, v_set, v_list, v_map) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    pk, ck, url, cat, body.toString(),
                    i % 150,
                    (long) i * 5_000_000L,
                    i * 0.75,
                    new BigDecimal(String.format("%d.%020d", i / 2, i * 17)),
                    BigInteger.valueOf(i).multiply(BigInteger.valueOf(1000)),
                    InetAddress.getByName("10.0.0." + (i % 32)),
                    (i % 2) == 0,
                    new Date(BASE_TS + i * 1000L),
                    new UUID(1234L, i),
                    TimeUUID.Generator.nextTimeUUID(),
                    ByteBuffer.wrap(("blob-" + i).getBytes()),
                    set, list, map);

            if (i == 119)
                flush();
        }
        flush();

        // Force multi-segment compaction rebuild to exercise SSTableIndexWriter + V10NumericSegmentBuilder too.
        SegmentBuilder.updateLastValidSegmentRowId(70L);
        compactWithInitialMode();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        return table;
    }

    private void compactWithInitialMode()
    {
        // Compaction writes system.compaction_history whose schema matches the mode active when the test started.
        StorageCompatibilityMode current = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        try
        {
            compact();
            waitForCompactions();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(current);
        }
    }

    @Test
    public void testCompressionOptionValidationAndSizeReduction() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text, v_vec vector<float, 3>)");

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v_vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}"))
            .isInstanceOf(InvalidRequestException.class);

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': 'not-json'}"))
            .isInstanceOf(InvalidRequestException.class);

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\", \"chunk_length_in_kb\": 64}'}"))
            .isInstanceOf(InvalidRequestException.class);

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"Encryptor\"}'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("encrypting compressor");

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"NoSuchCompressor\"}'}"))
            .isInstanceOf(InvalidRequestException.class);

        // Compare disk size of GA vs JA uncompressed vs JA Zstd-1 on prefix-rich text.
        long gaBytes = buildUrlTableAndMeasureBytes(Version.GA, null);
        long jaUncompBytes = buildUrlTableAndMeasureBytes(Version.JA, null);
        long jaZstdBytes = buildUrlTableAndMeasureBytes(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");

        assertThat(jaUncompBytes).as("JA uncompressed should be smaller than GA").isLessThan(gaBytes);
        assertThat(jaZstdBytes).as("JA Zstd-1 should be smaller than JA uncompressed").isLessThan(jaUncompBytes);
    }

    private long buildUrlTableAndMeasureBytes(Version version, String compressionJson) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, url text)");
        String opts = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(url) USING 'StorageAttachedIndex'" + opts);
        for (int i = 0; i < 4000; i++)
        {
            String url = String.format("https://service-%02d.cluster.internal/api/v2/tenants/%03d/resources/item-%06d?mode=standard",
                                       i % 10, i % 100, i);
            execute("INSERT INTO %s (pk, url) VALUES (?, ?)", i, url);
        }
        flush();
        compactWithInitialMode();
        assertRows(execute("SELECT pk FROM %s WHERE url = 'https://service-05.cluster.internal/api/v2/tenants/025/resources/item-001225?mode=standard'"), row(1225));
        return indexDiskSpaceUse();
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

        for (String q : unordered)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
        for (String q : ordered)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }

        // Verify NaN and +/-Infinity equality and range queries identically to GA via bound parameters.
        for (float f : new float[]{ Float.NaN, Float.NEGATIVE_INFINITY, -0.0f, 0.0f, Float.POSITIVE_INFINITY })
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " WHERE v_float = ?", f));
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE v_float = ?", f), expected);
        }
        for (double d : new double[]{ Double.NaN, Double.NEGATIVE_INFINITY, -0.0d, 0.0d, Double.POSITIVE_INFINITY })
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + gaTable + " WHERE v_double = ?", d));
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + jaTable + " WHERE v_double = ?", d), expected);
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
        compactWithInitialMode();
        return table;
    }

    @Test
    public void testLazyMergeParityWithInlineAndExternalPostings() throws Throwable
    {
        String gaTable = createAndPopulateLazyMergeTable(Version.GA);
        String jaTable = createAndPopulateLazyMergeTable(Version.JA);

        int origMaxLazy = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(2);
        try
        {
            String query = "SELECT pk FROM %s WHERE v LIKE 'p-%%'";
            Object[][] expected = getRows(execute(query.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).isEqualTo(1620);
            assertRowsIgnoringOrder(execute(query.replace("%s", KEYSPACE + '.' + jaTable)), expected);
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(origMaxLazy);
        }
    }

    private String createAndPopulateLazyMergeTable(Version version) throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        // 20 singleton inline terms interleaved with 5 external posting lists (>260 rows each).
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i * 100, String.format("p-inline-%02d", i));
        int pk = 1;
        for (int e = 0; e < 5; e++)
        {
            String term = String.format("p-ext-%02d", e);
            for (int j = 0; j < 320; j++)
            {
                while (pk % 100 == 0 && pk < 2000)
                    pk++;
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk++, term);
            }
        }
        flush();
        compactWithInitialMode();
        return table;
    }

    @Test
    public void testMultiBlockLargeDatasetParityAgainstGA() throws Throwable
    {
        String gaTable = createAndPopulateLargeMultiBlockTable(Version.GA, null);
        String jaUncomp = createAndPopulateLargeMultiBlockTable(Version.JA, null);
        String jaZstd = createAndPopulateLargeMultiBlockTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");

        String[] unordered = new String[]
        {
            "SELECT pk FROM %s WHERE v_text = 'https://tenant-04.cluster.internal/v2/proj-03/item-002450'",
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

        for (String q : unordered)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)), expected);
            assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + jaZstd)), expected);
        }
        for (String q : ordered)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaUncomp)), expected);
            assertRows(execute(q.replace("%s", KEYSPACE + '.' + jaZstd)), expected);
        }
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

        // 4,000 rows produce multi-block string/numeric tries, a dense 1024-bit bitset posting list (~667 rows/bucket),
        // and > 30 numeric decimal blocks so the auxiliary postings pyramid activates on v_decimal.
        for (int i = 0; i < 4000; i++)
        {
            String url = String.format("https://tenant-%02d.cluster.internal/v2/proj-%02d/item-%06d", i / 400, (i / 40) % 10, i);
            String bucket = "bucket-" + (i % 6);
            BigDecimal dec = new BigDecimal(String.format("%d.%020d", i, (i * 13) % 1_000_000));
            execute("INSERT INTO %s (pk, v_text, v_bucket, v_int, v_decimal) VALUES (?, ?, ?, ?, ?)", i, url, bucket, i, dec);
        }
        flush();
        compactWithInitialMode();
        return table;
    }

    @Test
    public void testCorruptionDetectionOnCompressedAndUncompressedJA() throws Throwable
    {
        verifyCorruptionDetected(null);
        verifyCorruptionDetected("{\"class\": \"ZstdCompressor\", \"compression_level\": 1}");
    }

    private void verifyCorruptionDetected(String compressionJson) throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String opts = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + opts);
        for (int i = 0; i < 500; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, String.format("https://tenant-%02d.example.com/resource/item-%05d", i % 10, i));
        // Add an external posting list (>= 260 rows) so POSTING_LISTS carries payload blocks too.
        for (int i = 500; i < 820; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, "https://shared.example.com/external-posting-term");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        StorageAttachedIndex index = group.getIndexes().iterator().next();
        IndexContext ctx = index.getIndexContext();
        IndexDescriptor desc = IndexDescriptor.load(sstable, Collections.singleton(ctx));
        IndexComponent.ForRead termsComponent = desc.perIndexComponents(ctx).get(IndexComponentType.TERMS_DATA);
        IndexComponent.ForRead postingsComponent = desc.perIndexComponents(ctx).get(IndexComponentType.POSTING_LISTS);

        V10OnDiskFormat.instance.validateIndexComponent(termsComponent, true);
        V10OnDiskFormat.instance.validateIndexComponent(postingsComponent, true);

        // 1. Bitflip inside POSTING_LISTS is caught by validateIndexComponent.
        File postingsFile = postingsComponent.file().toJavaIOFile();
        assertTrue(postingsFile.length() > 64);
        try (RandomAccessFile raf = new RandomAccessFile(postingsFile, "rw"))
        {
            raf.seek(32);
            int orig = raf.read();
            raf.seek(32);
            raf.write(orig ^ 0xFF);
        }
        try
        {
            V10OnDiskFormat.instance.validateIndexComponent(postingsComponent, true);
            fail("Expected checksum validation failure on corrupted POSTING_LISTS");
        }
        catch (RuntimeException expected)
        {
            // expected
        }

        // 2. Bitflip inside TERMS_DATA is caught by both a live query (when compressed) and validateIndexComponent.
        File termsFile = termsComponent.file().toJavaIOFile();
        long origTermsLen = termsFile.length();
        assertTrue(origTermsLen > 64);
        try (RandomAccessFile raf = new RandomAccessFile(termsFile, "rw"))
        {
            raf.seek(32);
            int orig = raf.read();
            raf.seek(32);
            raf.write(orig ^ 0xFF);
        }
        if (compressionJson != null)
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.invalidateFileNow(termsComponent.file());
            assertThatThrownBy(() -> executeInternal("SELECT pk FROM %s WHERE v = 'https://tenant-00.example.com/resource/item-00000'"))
                .hasRootCauseInstanceOf(CorruptIndexException.class);
        }
        try
        {
            V10OnDiskFormat.instance.validateIndexComponent(termsComponent, true);
            fail("Expected checksum validation failure on corrupted TERMS_DATA");
        }
        catch (RuntimeException expected)
        {
            // expected
        }

        // 3. Truncated TERMS_DATA file is caught cleanly by validateIndexComponent.
        try (RandomAccessFile raf = new RandomAccessFile(termsFile, "rw"))
        {
            raf.setLength(origTermsLen / 2);
        }
        try
        {
            V10OnDiskFormat.instance.validateIndexComponent(termsComponent, true);
            fail("Expected validation failure on truncated TERMS_DATA");
        }
        catch (RuntimeException expected)
        {
            // expected
        }
    }

    @Test
    public void testDefaultSelectorWritesGA() throws Throwable
    {
        Assume.assumeFalse("Skipping default-selector check when cassandra.sai.latest.version is explicitly overridden",
                           CassandraRelevantProperties.SAI_CURRENT_VERSION.isPresent());
        SAIUtil.resetCurrentVersion();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v_text text, v_int int, v_vec vector<float, 3>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v_text) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_int) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v_vec) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, v_text, v_int, v_vec) VALUES (1, 'alpha', 10, [1.0, 2.0, 3.0])");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex idx : group.getIndexes())
            contexts.add(idx.getIndexContext());
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexDescriptor desc = IndexDescriptor.load(sstable, contexts);
            assertThat(desc.perSSTableComponents().version()).isEqualTo(Version.GA);
            for (IndexContext ctx : contexts)
                assertThat(desc.perIndexComponents(ctx).version()).isEqualTo(Version.GA);
        }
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
            // Unknown version peer is rejected when peer version checks are active.
            assertThatThrownBy(() -> execute(createCompressed))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(StorageAttachedIndex.COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                          "v_text", Collections.singleton(peer.address)));

            for (int version : new int[]{ MessagingService.VERSION_40,
                                          MessagingService.VERSION_50,
                                          MessagingService.VERSION_DS_12,
                                          MessagingService.VERSION_DS_20,
                                          MessagingService.VERSION_DS_22,
                                          MessagingService.VERSION_DSE_68 })
            {
                peer.messagingVersion(version).alive(true);
                assertThatThrownBy(() -> execute(createCompressed))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage(String.format(StorageAttachedIndex.COMPRESSION_OPTION_UNSUPPORTED_BY_NODES_MESSAGE,
                                              "v_text", Collections.singleton(peer.address)));
            }

            // Disabling peer version checks allows creation even with older peers.
            StorageService.instance.setNewFeaturePeerVersionCheck("none");
            createIndex(createCompressed);
            dropIndex("DROP INDEX %s.comp_idx");

            // Restoring peer checks accepts creation once the peer speaks DS 23.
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
}
