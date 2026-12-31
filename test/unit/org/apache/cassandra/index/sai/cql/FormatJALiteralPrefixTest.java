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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests format JA prefix indexing for long non-analyzed and non-tokenizing normalized text, varchar,
 * and ascii literals across memtable, flush, compaction, collections, mixed cut lengths, and paging.
 */
public class FormatJALiteralPrefixTest extends SAITester
{
    private StorageCompatibilityMode savedMode;
    private WithProperties properties;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        properties = new WithProperties().set(CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN, true);
    }

    @After
    public void tearDown()
    {
        if (properties != null)
            properties.close();
        SAIUtil.resetCurrentVersion();
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    @Test
    public void testAllOperatorsOnSharedPrefixLongStrings() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, s text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");

        String p256 = "p".repeat(256);
        String sShort = "a_short";
        String sExact256 = p256;
        String s300a = p256 + "_alpha_" + "a".repeat(37); // 300 bytes
        String s2k = p256 + "_beta_" + "b".repeat(1786) + "_tail2k"; // 2055 bytes
        String s16k = p256 + "_gamma_" + "c".repeat(16114) + "_tail16k"; // 16385 bytes (> 8 KiB)
        String sGreater = "z_greater";
        String sMissingSamePrefix = p256 + "_missing_" + "m".repeat(50);

        execute("INSERT INTO %s (pk, tag, s) VALUES (1, 't', ?)", sShort);
        execute("INSERT INTO %s (pk, tag, s) VALUES (2, 't', ?)", sExact256);
        execute("INSERT INTO %s (pk, tag, s) VALUES (3, 't', ?)", s16k);
        execute("INSERT INTO %s (pk, tag, s) VALUES (4, 't', ?)", s300a);
        execute("INSERT INTO %s (pk, tag, s) VALUES (5, 't', ?)", s2k);
        execute("INSERT INTO %s (pk, tag, s) VALUES (6, 't', ?)", sGreater);
        execute("INSERT INTO %s (pk, tag, s) VALUES (7, 't', null)");

        for (String phase : new String[]{ "memtable", "flushed", "compacted" })
        {
            if (phase.equals("flushed"))
            {
                flush();
            }
            else if (phase.equals("compacted"))
            {
                execute("INSERT INTO %s (pk, tag, s) VALUES (8, 'other', ?)", p256 + "_delta_" + "d".repeat(400));
                flush();
                FormatJAParityTest.compactWithMode(this, savedMode);
            }

            boolean hasRow8 = phase.equals("compacted");

            // Equality (=)
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", sExact256), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s300a), row(4));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s2k), row(5));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s16k), row(3));
            assertEmpty(execute("SELECT pk FROM %s WHERE s = ?", sMissingSamePrefix));

            // IN (including multiple values sharing the same 256-byte prefix)
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s IN (?, ?, ?)", s300a, s16k, sMissingSamePrefix),
                                    row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s IN (?, ?)", sExact256, s2k),
                                    row(2), row(5));

            // Range (<, <=, >, >=, BETWEEN)
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s < ?", s2k), row(1), row(2), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s <= ?", s2k), row(1), row(2), row(4), row(5));
            if (hasRow8)
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ?", sExact256), row(3), row(4), row(5), row(6), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s >= ?", s300a), row(3), row(4), row(5), row(6), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ? AND s < ?", s300a, s16k), row(5), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s BETWEEN ? AND ?", s2k, s16k), row(3), row(5), row(8));
            }
            else
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ?", sExact256), row(3), row(4), row(5), row(6));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s >= ?", s300a), row(3), row(4), row(5), row(6));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ? AND s < ?", s300a, s16k), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s BETWEEN ? AND ?", s2k, s16k), row(3), row(5));
            }
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s <= ?", sExact256), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s < ?", sExact256), row(1));

            // Prefix LIKE (short prefix, 256-byte prefix, and >256-byte prefix)
            if (hasRow8)
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE ?", "ppp%"), row(2), row(3), row(4), row(5), row(8));
            else
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE ?", "ppp%"), row(2), row(3), row(4), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE ?", p256 + "_alpha%"), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE ?", p256 + "_gamma%"), row(3));

            // Suffix and infix LIKE matching beyond byte 256
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE '%%_tail2k'"), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE '%%_tail16k'"), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE '%%_beta_%%'"), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE ?", "ppp%_tail16k"), row(3));

            // REGEX / RLIKE matching suffix beyond byte 256
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s REGEX '.*_tail2k'"), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s RLIKE '.*_tail(2|16)k'"), row(3), row(5));

            // FUZZY ~0 on 300-byte string
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s FUZZY ?~0", s300a), row(4));

            // Negations (!=, NOT LIKE, NOT REGEX, NOT FUZZY)
            if (hasRow8)
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s != ?", s2k), row(1), row(2), row(3), row(4), row(6), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s NOT LIKE '%%_tail2k'"), row(1), row(2), row(3), row(4), row(6), row(7), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s NOT LIKE ?", p256 + "_beta%"), row(1), row(2), row(3), row(4), row(6), row(7), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NOT (s REGEX '.*_tail16k')"), row(1), row(2), row(4), row(5), row(6), row(7), row(8));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NOT (s FUZZY ?~0)", s300a), row(1), row(2), row(3), row(5), row(6), row(7), row(8));
            }
            else
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s != ?", s2k), row(1), row(2), row(3), row(4), row(6));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s NOT LIKE '%%_tail2k'"), row(1), row(2), row(3), row(4), row(6), row(7));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s NOT LIKE ?", p256 + "_beta%"), row(1), row(2), row(3), row(4), row(6), row(7));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NOT (s REGEX '.*_tail16k')"), row(1), row(2), row(4), row(5), row(6), row(7));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NOT (s FUZZY ?~0)", s300a), row(1), row(2), row(3), row(5), row(6), row(7));
            }

            // Unfiltered ORDER BY ASC / DESC (exact full-string order across shared 256-byte prefix)
            if (hasRow8)
            {
                assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 10"),
                           row(1), row(2), row(4), row(5), row(8), row(3), row(6));
                assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 10"),
                           row(6), row(3), row(8), row(5), row(4), row(2), row(1));
                assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 3"), row(1), row(2), row(4));
                assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 3"), row(6), row(3), row(8));
            }
            else
            {
                assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 10"),
                           row(1), row(2), row(4), row(5), row(3), row(6));
                assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 10"),
                           row(6), row(3), row(5), row(4), row(2), row(1));
                assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 3"), row(1), row(2), row(4));
                assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 3"), row(6), row(3), row(5));
            }

            // Filtered ORDER BY ASC / DESC (filter-then-sort cell reads)
            assertRows(execute("SELECT pk FROM %s WHERE tag = 't' ORDER BY s ASC LIMIT 10"),
                       row(1), row(2), row(4), row(5), row(3), row(6));
            assertRows(execute("SELECT pk FROM %s WHERE tag = 't' ORDER BY s DESC LIMIT 10"),
                       row(6), row(3), row(5), row(4), row(2), row(1));

            // COUNT(*) returns exact counts and disables pushdown when truncated
            long pushdownsBefore = countPushdowns();
            assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", s300a), row(1L));
            assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", sExact256), row(1L));
            assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", sMissingSamePrefix), row(0L));
            assertEquals("COUNT(*) pushdown must be disabled on truncated segment in " + phase, pushdownsBefore, countPushdowns());

            // FACET produces distinct exact buckets for long strings sharing the 256-byte prefix
            if (hasRow8)
            {
                assertRowsIgnoringOrder(execute("SELECT FACET(s) FROM %s"),
                                        row("s", sShort, 1L),
                                        row("s", sExact256, 1L),
                                        row("s", s300a, 1L),
                                        row("s", s2k, 1L),
                                        row("s", p256 + "_delta_" + "d".repeat(400), 1L),
                                        row("s", s16k, 1L),
                                        row("s", sGreater, 1L),
                                        row("s", null, 1L));
            }
            else
            {
                assertRowsIgnoringOrder(execute("SELECT FACET(s) FROM %s"),
                                        row("s", sShort, 1L),
                                        row("s", sExact256, 1L),
                                        row("s", s300a, 1L),
                                        row("s", s2k, 1L),
                                        row("s", s16k, 1L),
                                        row("s", sGreater, 1L),
                                        row("s", null, 1L));
            }

            // IS NULL and IS NOT NULL
            assertRows(execute("SELECT pk FROM %s WHERE s IS NULL"), row(7));
            if (hasRow8)
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s IS NOT NULL"), row(1), row(2), row(3), row(4), row(5), row(6), row(8));
            else
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s IS NOT NULL"), row(1), row(2), row(3), row(4), row(5), row(6));
        }
    }

    @Test
    public void testFuzzyAndNotFuzzyWithEditsOnTruncatedStrings() throws Throwable
    {
        // Use a 32-byte cut so 80-byte strings are truncated while staying under Lucene's 255-char FUZZY edit limit.
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 32))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");

            String p32 = "f".repeat(32);
            String s1 = p32 + "_first_long_value_" + "a".repeat(30);
            String s2 = p32 + "_second_long_value_" + "b".repeat(30);
            String s1Typo = s1.substring(0, s1.length() - 1) + 'z';

            execute("INSERT INTO %s (pk, s) VALUES (1, ?)", s1);
            execute("INSERT INTO %s (pk, s) VALUES (2, ?)", s2);
            execute("INSERT INTO %s (pk, s) VALUES (3, 'short')");

            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT pk FROM %s WHERE s FUZZY ?~1", s1Typo), row(1));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NOT (s FUZZY ?~1)", s1Typo), row(2), row(3));
            });
        }
    }

    @Test
    public void testUtf8BoundaryTruncationAndRangeOrder() throws Throwable
    {
        // Unit-check UTF-8 boundary truncation for 2-, 3-, and 4-byte codepoints straddling byte 256.
        String twoByteStraddle = "a".repeat(255) + "\u00e9" + "x"; // é (2 bytes) at 255..256
        String threeByteStraddle254 = "a".repeat(254) + "\u20ac" + "x"; // € (3 bytes) at 254..256
        String threeByteStraddle255 = "a".repeat(255) + "\u20ac" + "x"; // € (3 bytes) at 255..257
        String fourByteStraddle253 = "a".repeat(253) + "\uD83D\uDE00" + "x"; // 😀 (4 bytes) at 253..256
        String fourByteStraddle254 = "a".repeat(254) + "\uD83D\uDE00" + "x"; // 😀 (4 bytes) at 254..257
        String fourByteStraddle255 = "a".repeat(255) + "\uD83D\uDE00" + "x"; // 😀 (4 bytes) at 255..258
        String fourByteExact256 = "a".repeat(252) + "\uD83D\uDE00" + "x"; // 😀 ends at 255, 'x' at 256

        assertValidTruncatedPrefix(twoByteStraddle, 255);
        assertValidTruncatedPrefix(threeByteStraddle254, 254);
        assertValidTruncatedPrefix(threeByteStraddle255, 255);
        assertValidTruncatedPrefix(fourByteStraddle253, 253);
        assertValidTruncatedPrefix(fourByteStraddle254, 254);
        assertValidTruncatedPrefix(fourByteStraddle255, 255);
        assertValidTruncatedPrefix(fourByteExact256, 256);

        // Include the case where ascii 'b' (0x62) < utf8 'é' (0xC3), even though
        // truncate("a"*255 + "bz") = "a"*255+"b" (256B) > truncate("a"*255 + "éx") = "a"*255 (255B).
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");

        String ascii256Plus = "a".repeat(255) + "bz";
        String exact255 = "a".repeat(255);
        execute("INSERT INTO %s (pk, s) VALUES (1, ?)", exact255);
        execute("INSERT INTO %s (pk, s) VALUES (2, ?)", ascii256Plus);
        execute("INSERT INTO %s (pk, s) VALUES (3, ?)", twoByteStraddle);
        execute("INSERT INTO %s (pk, s) VALUES (4, ?)", threeByteStraddle254);
        execute("INSERT INTO %s (pk, s) VALUES (5, ?)", threeByteStraddle255);
        execute("INSERT INTO %s (pk, s) VALUES (6, ?)", fourByteStraddle253);
        execute("INSERT INTO %s (pk, s) VALUES (7, ?)", fourByteStraddle254);
        execute("INSERT INTO %s (pk, s) VALUES (8, ?)", fourByteStraddle255);
        execute("INSERT INTO %s (pk, s) VALUES (9, ?)", fourByteExact256);

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", twoByteStraddle), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", threeByteStraddle254), row(4));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", fourByteStraddle253), row(6));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", fourByteExact256), row(9));

            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s >= ?", ascii256Plus),
                                    row(2), row(3), row(4), row(5), row(6), row(7), row(8), row(9));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ?", exact255),
                                    row(2), row(3), row(4), row(5), row(6), row(7), row(8), row(9));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s <= ?", twoByteStraddle),
                                    row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s < ?", twoByteStraddle),
                                    row(1), row(2));

            assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 10"),
                       row(1), row(2), row(3), row(5), row(8), row(4), row(7), row(6), row(9));
            assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 10"),
                       row(9), row(6), row(7), row(4), row(8), row(5), row(3), row(2), row(1));
        });
    }

    @Test
    public void testCollectionsWithLongSharedPrefixes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, l list<text>, st set<text>, " +
                    "mk map<text, int>, mv map<int, text>, me map<text, text>)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(l) USING 'sai'");
        createIndex("CREATE INDEX ON %s(st) USING 'sai'");
        createIndex("CREATE INDEX ON %s(KEYS(mk)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(VALUES(mv)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ENTRIES(me)) USING 'sai'");

        String p = "c".repeat(256);
        String v1 = p + "_one_" + "1".repeat(60);
        String v2 = p + "_two_" + "2".repeat(12000); // > 8 KiB
        String vMissing = p + "_missing_" + "x".repeat(60);
        String eKey1 = p + "_ek1_" + "k".repeat(40);
        String eKey2 = p + "_ek2_" + "k".repeat(40);
        String eVal1 = p + "_ev1_" + "v".repeat(40);
        String eVal2 = p + "_ev2_" + "v".repeat(40);

        execute("INSERT INTO %s (pk, l, st, mk, mv, me) VALUES (1, ?, ?, ?, ?, ?)",
                list(v1, "short"), set(v1, "short"), map(v1, 10), map(10, v1), map(eKey1, eVal1));
        execute("INSERT INTO %s (pk, l, st, mk, mv, me) VALUES (2, ?, ?, ?, ?, ?)",
                list(v2), set(v2), map(v2, 20), map(20, v2), map(eKey2, eVal2));

        for (String phase : new String[]{ "memtable", "flushed", "compacted" })
        {
            if (phase.equals("flushed"))
            {
                flush();
            }
            else if (phase.equals("compacted"))
            {
                execute("INSERT INTO %s (pk, l, st, mk, mv, me) VALUES (3, ?, ?, ?, ?, ?)",
                        list("other"), set("other"), map("other", 30), map(30, "other"), map("ok", "ov"));
                flush();
                FormatJAParityTest.compactWithMode(this, savedMode);
            }

            assertRows(execute("SELECT pk FROM %s WHERE l CONTAINS ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE l CONTAINS ?", v2), row(2));
            assertEmpty(execute("SELECT pk FROM %s WHERE l CONTAINS ?", vMissing));

            assertRows(execute("SELECT pk FROM %s WHERE st CONTAINS ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE st CONTAINS ?", v2), row(2));
            assertEmpty(execute("SELECT pk FROM %s WHERE st CONTAINS ?", vMissing));

            assertRows(execute("SELECT pk FROM %s WHERE mk CONTAINS KEY ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE mk CONTAINS KEY ?", v2), row(2));
            assertEmpty(execute("SELECT pk FROM %s WHERE mk CONTAINS KEY ?", vMissing));

            assertRows(execute("SELECT pk FROM %s WHERE mv CONTAINS ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE mv CONTAINS ?", v2), row(2));
            assertEmpty(execute("SELECT pk FROM %s WHERE mv CONTAINS ?", vMissing));

            assertRows(execute("SELECT pk FROM %s WHERE me[?] = ?", eKey1, eVal1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE me[?] = ?", eKey2, eVal2), row(2));
            assertEmpty(execute("SELECT pk FROM %s WHERE me[?] = ?", eKey1, eVal2));
        }
    }

    @Test
    public void testNonTokenizingNormalizedTruncation() throws Throwable
    {
        // U+023A (2 bytes UTF-8) lowercases to U+2C65 (3 bytes UTF-8), so 100 chars is 200 raw bytes (<= 256)
        // but 300 normalized bytes (> 256), exercising truncation AFTER normalization.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, ci text, norm text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(norm) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true', 'ascii': 'true'}");

        String expandA = "\u023A".repeat(100) + "_A"; // 202 raw bytes -> 302 normalized bytes
        String expandB = "\u023A".repeat(100) + "_B"; // 202 raw bytes -> 302 normalized bytes, same 255B prefix
        String longUpper = "P".repeat(256) + "_ALPHA_" + "X".repeat(10000); // > 8 KiB
        String longMixed = "p".repeat(128) + "P".repeat(128) + "_beta_" + "y".repeat(400);
        String accentLong = "\u00c9".repeat(200) + "_TAIL"; // 405 raw bytes -> 205 normalized ASCII bytes (<= 256!)
        String accentVeryLong = "\u00c9".repeat(300) + "_ZETA"; // 605 raw bytes -> 305 normalized ASCII bytes (> 256)

        execute("INSERT INTO %s (pk, ci, norm) VALUES (1, ?, ?)", expandB, accentLong);
        execute("INSERT INTO %s (pk, ci, norm) VALUES (2, ?, ?)", expandA, accentVeryLong);
        execute("INSERT INTO %s (pk, ci, norm) VALUES (3, ?, ?)", longUpper, "Short");
        execute("INSERT INTO %s (pk, ci, norm) VALUES (4, ?, ?)", longMixed, "other");

        for (String phase : new String[]{ "memtable", "flushed", "compacted" })
        {
            if (phase.equals("flushed"))
            {
                flush();
            }
            else if (phase.equals("compacted"))
            {
                execute("INSERT INTO %s (pk, ci, norm) VALUES (5, 'aaa', 'aaa')");
                flush();
                FormatJAParityTest.compactWithMode(this, savedMode);
            }

            boolean hasRow5 = phase.equals("compacted");

            // Case-insensitive exact match on expanded Unicode and >8 KiB values
            assertRows(execute("SELECT pk FROM %s WHERE ci = ?", "\u2C65".repeat(100) + "_a"), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE ci = ?", "\u2C65".repeat(100) + "_b"), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE ci = ?", "p".repeat(256) + "_alpha_" + "x".repeat(10000)), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE ci = ?", "P".repeat(256) + "_BETA_" + "Y".repeat(400)), row(4));
            assertEmpty(execute("SELECT pk FROM %s WHERE ci = ?", "\u2C65".repeat(100) + "_c"));

            // ASCII-folded normalized index (contraction 405B -> 205B and truncation 605B -> 305B -> 256B)
            assertRows(execute("SELECT pk FROM %s WHERE norm = ?", "e".repeat(200) + "_tail"), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE norm = ?", "E".repeat(300) + "_zeta"), row(2));

            // NORMALIZED range queries and ORDER BY NORMALIZED
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NORMALIZED(ci) >= ? AND NORMALIZED(ci) <= ?",
                                            "p".repeat(256) + "_a", "p".repeat(256) + "_c"),
                                    row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NORMALIZED(ci) >= ?", "\u2C65".repeat(100) + "_a"),
                                    row(1), row(2));

            if (hasRow5)
            {
                assertRows(execute("SELECT pk FROM %s ORDER BY NORMALIZED(ci) ASC LIMIT 10"),
                           row(5), row(3), row(4), row(2), row(1));
                assertRows(execute("SELECT pk FROM %s ORDER BY NORMALIZED(ci) DESC LIMIT 10"),
                           row(1), row(2), row(4), row(3), row(5));
            }
            else
            {
                assertRows(execute("SELECT pk FROM %s ORDER BY NORMALIZED(ci) ASC LIMIT 10"),
                           row(3), row(4), row(2), row(1));
                assertRows(execute("SELECT pk FROM %s ORDER BY NORMALIZED(ci) DESC LIMIT 10"),
                           row(1), row(2), row(4), row(3));
            }

            // TOKEN_LIKE matching tail beyond 256 bytes on normalized index
            assertRows(execute("SELECT pk FROM %s WHERE ci TOKEN_LIKE '%%_beta_%%'"), row(4));
            assertRows(execute("SELECT pk FROM %s WHERE norm TOKEN_LIKE '%%_zeta'"), row(2));
        }
    }

    @Test
    public void testMixedMemtableAndSSTableDifferentCutLengths() throws Throwable
    {
        String p256 = "m".repeat(256);
        String s400a = p256 + "_400a_" + "a".repeat(138); // 400 bytes, truncated at 256 and untruncated at 512
        String s400b = p256 + "_400b_" + "b".repeat(138); // 400 bytes, untruncated at 512
        String s2ka = p256 + "_2ka_" + "x".repeat(1787) + "_endA"; // 2053 bytes, truncated at 256
        String s2kb = p256 + "_2kb_" + "y".repeat(1787) + "_endB"; // 2053 bytes, truncated at 512

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");

        // SSTable 1 written with default cut = 256
        execute("INSERT INTO %s (pk, s) VALUES (1, ?)", s400a);
        execute("INSERT INTO %s (pk, s) VALUES (2, ?)", s2ka);
        execute("INSERT INTO %s (pk, s) VALUES (3, 'a_first')");
        flush();
        assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", s400a);

        // Raise cut length to 512 for new memtable and SSTable 2 while SSTable 1 stays at cut = 256
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 512))
        {
            execute("INSERT INTO %s (pk, s) VALUES (4, ?)", s400b);
            execute("INSERT INTO %s (pk, s) VALUES (5, ?)", s2kb);
            execute("INSERT INTO %s (pk, s) VALUES (6, 'z_last')");

            for (String phase : new String[]{ "sstable256+memtable512", "sstable256+sstable512", "compacted512" })
            {
                if (phase.equals("sstable256+sstable512"))
                {
                    flush();
                }
                else if (phase.equals("compacted512"))
                {
                    FormatJAParityTest.compactWithMode(this, savedMode);
                    assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", s2kb);
                }

                assertRows(execute("SELECT pk FROM %s WHERE s = ?", s400a), row(1));
                assertRows(execute("SELECT pk FROM %s WHERE s = ?", s2ka), row(2));
                assertRows(execute("SELECT pk FROM %s WHERE s = ?", s400b), row(4));
                assertRows(execute("SELECT pk FROM %s WHERE s = ?", s2kb), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s IN (?, ?, ?)", s400a, s400b, s2kb),
                                        row(1), row(4), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ? AND s < ?", s2ka, s400b), row(1), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s >= ? AND s <= ?", s2ka, s400a), row(1), row(2), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE '%%_endA'"), row(2));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s LIKE '%%_endB'"), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s REGEX '.*_end(A|B)'"), row(2), row(5));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s != ?", s2ka), row(1), row(3), row(4), row(5), row(6));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s NOT LIKE '%%_endB'"), row(1), row(2), row(3), row(4), row(6));

                // Exact byte order has 'a_first'(3) < s2ka(2) < s2kb(5) < s400a(1) < s400b(4) < 'z_last'(6)
                assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 10"),
                           row(3), row(2), row(5), row(1), row(4), row(6));
                assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 10"),
                           row(6), row(4), row(1), row(5), row(2), row(3));

                assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", s400a), row(1L));
                assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", s2kb), row(1L));
                assertRowsIgnoringOrder(execute("SELECT FACET(s) FROM %s"),
                                        row("s", "a_first", 1L),
                                        row("s", s2ka, 1L),
                                        row("s", s2kb, 1L),
                                        row("s", s400a, 1L),
                                        row("s", s400b, 1L),
                                        row("s", "z_last", 1L));
            }
        }
    }

    @Test
    public void testPagingSplitsShared256BytePrefix() throws Throwable
    {
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING, true))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");

            String p = "q".repeat(256);
            String vA = p + "_a_" + "x".repeat(60);
            String vB = p + "_b_" + "y".repeat(400);
            String vC = p + "_c_" + "z".repeat(2000);

            // Two rows with identical 300B string vA, plus exact 256B prefix, vB, and vC.
            execute("INSERT INTO %s (pk, s) VALUES (1, ?)", vC);
            execute("INSERT INTO %s (pk, s) VALUES (2, ?)", vA);
            execute("INSERT INTO %s (pk, s) VALUES (3, ?)", p);
            execute("INSERT INTO %s (pk, s) VALUES (4, ?)", vB);
            execute("INSERT INTO %s (pk, s) VALUES (5, ?)", vA);

            beforeAndAfterFlush(() -> {
                // fetchSize=1 across equality with duplicate 300B values
                List<Integer> eqPages = executePagedPks("SELECT pk FROM %s WHERE s = ?", 1, ByteBufferUtil.bytes(vA));
                assertThat(eqPages).containsExactlyInAnyOrder(2, 5);

                // fetchSize=1 across range spanning shared 256-byte prefix
                List<Integer> rangePages = executePagedPks("SELECT pk FROM %s WHERE s >= ? AND s <= ?", 1,
                                                           ByteBufferUtil.bytes(vA), ByteBufferUtil.bytes(vC));
                assertThat(rangePages).containsExactlyInAnyOrder(1, 2, 4, 5);

                // fetchSize=1 across ORDER BY ASC and DESC splitting between every pair of shared-prefix rows
                List<Integer> ascPages = executePagedPks("SELECT pk FROM %s ORDER BY s ASC", 1);
                assertEquals(5, ascPages.size());
                assertEquals(Integer.valueOf(3), ascPages.get(0));
                assertThat(ascPages.subList(1, 3)).containsExactlyInAnyOrder(2, 5);
                assertEquals(Integer.valueOf(4), ascPages.get(3));
                assertEquals(Integer.valueOf(1), ascPages.get(4));

                List<Integer> descPages = executePagedPks("SELECT pk FROM %s ORDER BY s DESC", 1);
                assertEquals(5, descPages.size());
                assertEquals(Integer.valueOf(1), descPages.get(0));
                assertEquals(Integer.valueOf(4), descPages.get(1));
                assertThat(descPages.subList(2, 4)).containsExactlyInAnyOrder(2, 5);
                assertEquals(Integer.valueOf(3), descPages.get(4));
            });
        }
    }

    @Test
    public void testCustomPrefixBytesAndZeroOverheadWhenUntruncated() throws Throwable
    {
        // All values <= 256 bytes preserve exact count pushdown without truncation fallback.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");

        String s256 = "k".repeat(256);
        execute("INSERT INTO %s (pk, s) VALUES (1, 'short')");
        execute("INSERT INTO %s (pk, s) VALUES (2, ?)", s256);
        flush();

        assertCountPushdown(true, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", s256);
        // Querying a >256-byte string on an untruncated segment returns 0 without false positives.
        assertCountPushdown(true, 0L, "SELECT COUNT(*) FROM %s WHERE s = ?", s256 + "extra");

        // Overwriting a truncated row with a short value before flush leaves the flushed segment untruncated.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        execute("INSERT INTO %s (pk, s) VALUES (1, ?)", "m".repeat(500));
        execute("UPDATE %s SET s = 'small' WHERE pk = 1");
        flush();
        assertCountPushdown(true, 1L, "SELECT COUNT(*) FROM %s WHERE s = 'small'");
        assertRows(execute("SELECT pk FROM %s WHERE s = 'small'"), row(1));
        assertEmpty(execute("SELECT pk FROM %s WHERE s = ?", "m".repeat(500)));

        // Raising -Dcassandra.sai.literal_prefix_bytes to 1024 keeps 600-byte strings untruncated.
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 1024))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");

            String s600 = "q".repeat(600);
            execute("INSERT INTO %s (pk, s) VALUES (1, ?)", s600);
            flush();
            assertCountPushdown(true, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", s600);
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s600), row(1));

            // Inserting a 2 KiB string truncates at 1024 bytes and compacts cleanly with the untruncated SSTable.
            String s2k = "q".repeat(1024) + "_tail_" + "r".repeat(1000);
            execute("INSERT INTO %s (pk, s) VALUES (2, ?)", s2k);
            flush();
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", s2k);
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s600), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", s2k), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE s LIKE '%%_tail_%%'"), row(2));
        }
    }

    @Test
    public void testRandomizedMixedPrefixDifferential() throws Throwable
    {
        try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING, true))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text, ci text, tags set<text>)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
            createIndex("CREATE INDEX ON %s(tags) USING 'sai'");

            Random rng = new Random(20261230L);
            String[] prefixes = {
                "a".repeat(255),
                "a".repeat(256),
                "m".repeat(253) + "\uD83D\uDE00",
                "m".repeat(255) + "\u00e9",
                "z".repeat(256)
            };
            String[] suffixes = { "", "_s0", "_s1_" + "x".repeat(60), "_s2_" + "y".repeat(600), "_s3_" + "z".repeat(9000) };

            Map<Integer, String> sMap = new HashMap<>();
            Map<Integer, String> ciMap = new HashMap<>();
            Map<Integer, Set<String>> tagsMap = new HashMap<>();

            int totalRows = 90;
            for (int pk = 0; pk < totalRows; pk++)
            {
                String s;
                String ci;
                Set<String> tags = new HashSet<>();
                int kind = rng.nextInt(5);
                if (kind == 0)
                {
                    s = "short_" + rng.nextInt(15);
                    ci = "Short_" + rng.nextInt(15);
                }
                else
                {
                    String pref = prefixes[rng.nextInt(prefixes.length)];
                    String suf = suffixes[rng.nextInt(suffixes.length)];
                    s = pref + suf + "_id" + (pk % 17);
                    ci = (pk % 2 == 0 ? pref.toUpperCase(Locale.ROOT) : pref) + suf + "_ID" + (pk % 13);
                }
                tags.add(s);
                tags.add("tag_" + (pk % 7));

                sMap.put(pk, s);
                ciMap.put(pk, ci);
                tagsMap.put(pk, tags);
                execute("INSERT INTO %s (pk, s, ci, tags) VALUES (?, ?, ?, ?)", pk, s, ci, tags);

                if (pk == 29 || pk == 59)
                    flush();
            }

            List<String> distinctS = new ArrayList<>(new HashSet<>(sMap.values()));
            Collections.sort(distinctS, (a, b) -> ByteBufferUtil.compareUnsigned(ByteBufferUtil.bytes(a), ByteBufferUtil.bytes(b)));

            // Point, IN, range, LIKE, REGEX, NOT, collection CONTAINS, normalized, COUNT, FACET, and ORDER BY with paging
            for (int i = 0; i < 12; i++)
            {
                String target = distinctS.get(rng.nextInt(distinctS.size()));
                Set<Integer> expectedEq = new HashSet<>();
                Set<Integer> expectedNeq = new HashSet<>();
                for (Map.Entry<Integer, String> e : sMap.entrySet())
                {
                    if (e.getValue().equals(target))
                        expectedEq.add(e.getKey());
                    else
                        expectedNeq.add(e.getKey());
                }
                assertEquals(expectedEq, pksOf(execute("SELECT pk FROM %s WHERE s = ?", target)));
                assertEquals(expectedNeq, pksOf(execute("SELECT pk FROM %s WHERE s != ?", target)));
                assertRows(execute("SELECT COUNT(*) FROM %s WHERE s = ?", target), row((long) expectedEq.size()));
                assertEquals(expectedEq, pksOf(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", target)));

                String ciTarget = ciMap.get(rng.nextInt(totalRows)).toLowerCase(Locale.ROOT);
                Set<Integer> expectedCi = new HashSet<>();
                for (Map.Entry<Integer, String> e : ciMap.entrySet())
                {
                    if (e.getValue().toLowerCase(Locale.ROOT).equals(ciTarget))
                        expectedCi.add(e.getKey());
                }
                assertEquals(expectedCi, pksOf(execute("SELECT pk FROM %s WHERE ci = ?", ciTarget)));
            }

            for (int i = 0; i < 10; i++)
            {
                int idxA = rng.nextInt(distinctS.size());
                int idxB = rng.nextInt(distinctS.size());
                String lo = distinctS.get(Math.min(idxA, idxB));
                String hi = distinctS.get(Math.max(idxA, idxB));
                Set<Integer> expectedRange = new HashSet<>();
                for (Map.Entry<Integer, String> e : sMap.entrySet())
                {
                    String v = e.getValue();
                    if (compareUtf8(v, lo) >= 0 && compareUtf8(v, hi) <= 0)
                        expectedRange.add(e.getKey());
                }
                assertEquals(expectedRange, pksOf(execute("SELECT pk FROM %s WHERE s >= ? AND s <= ?", lo, hi)));
            }

            // Suffix LIKE and NOT LIKE
            Set<Integer> expectedId5 = new HashSet<>();
            Set<Integer> expectedNotId5 = new HashSet<>();
            for (Map.Entry<Integer, String> e : sMap.entrySet())
            {
                if (e.getValue().endsWith("_id5"))
                    expectedId5.add(e.getKey());
                else
                    expectedNotId5.add(e.getKey());
            }
            assertEquals(expectedId5, pksOf(execute("SELECT pk FROM %s WHERE s LIKE '%%_id5'")));
            assertEquals(expectedNotId5, pksOf(execute("SELECT pk FROM %s WHERE s NOT LIKE '%%_id5'")));
            assertEquals(expectedId5, pksOf(execute("SELECT pk FROM %s WHERE s REGEX '.*_id5'")));
            assertEquals(expectedNotId5, pksOf(execute("SELECT pk FROM %s WHERE NOT (s REGEX '.*_id5')")));

            // Paged ORDER BY ASC and DESC with fetchSize=3 across mixed 2 SSTables + memtable
            List<String> expectedAscVals = new ArrayList<>(sMap.values());
            expectedAscVals.sort(FormatJALiteralPrefixTest::compareUtf8);
            List<Integer> pagedAsc = executePagedPks("SELECT pk FROM %s ORDER BY s ASC", 3);
            assertEquals(totalRows, pagedAsc.size());
            List<String> actualAscVals = new ArrayList<>(totalRows);
            for (Integer pk : pagedAsc)
                actualAscVals.add(sMap.get(pk));
            assertEquals(expectedAscVals, actualAscVals);

            List<String> expectedDescVals = new ArrayList<>(expectedAscVals);
            Collections.reverse(expectedDescVals);
            List<Integer> pagedDesc = executePagedPks("SELECT pk FROM %s ORDER BY s DESC", 3);
            assertEquals(totalRows, pagedDesc.size());
            List<String> actualDescVals = new ArrayList<>(totalRows);
            for (Integer pk : pagedDesc)
                actualDescVals.add(sMap.get(pk));
            assertEquals(expectedDescVals, actualDescVals);
        }
    }

    @Test
    public void testNonTokenizingWithPositionsExcludedFromPrefix() throws Throwable
    {
        try (WithProperties coordCheck = new WithProperties().set(CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, true))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, ci text)");
            createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'case_sensitive': 'false', 'positions': 'true'}");

            String shared = "p".repeat(260);
            String v1 = shared + "AlphaTail";
            String v2 = shared + "BetaTail";
            execute("INSERT INTO %s (pk, ci) VALUES (1, ?)", v1);
            execute("INSERT INTO %s (pk, ci) VALUES (2, ?)", v2);

            // Position-enabled indexes do not prefix-truncate, so a >8 KiB literal still trips the term size guardrail.
            assertThatThrownBy(() -> execute("INSERT INTO %s (pk, ci) VALUES (3, ?)", "z".repeat(10 * 1024)))
                .isInstanceOf(InvalidRequestException.class);

            for (String phase : new String[]{ "memtable", "flushed" })
            {
                if (phase.equals("flushed"))
                    flush();
                assertRows(execute("SELECT pk FROM %s WHERE ci = ?", shared + "alphatail"), row(1));
                assertRows(execute("SELECT pk FROM %s WHERE ci = ?", shared + "betatail"), row(2));
                assertEmpty(execute("SELECT pk FROM %s WHERE ci = ?", shared + "gammatail"));
            }
        }
    }

    @Test
    public void testBM25OnTruncatedNormalizedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, ci text)");
        createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");

        String shared = "b".repeat(260);
        String v1 = shared + "Alpha";
        String v2 = shared + "Beta";
        execute("INSERT INTO %s (pk, ci) VALUES (1, ?)", v1);
        execute("INSERT INTO %s (pk, ci) VALUES (2, ?)", v2);
        execute("INSERT INTO %s (pk, ci) VALUES (3, 'shortterm')");

        for (String phase : new String[]{ "memtable", "flushed" })
        {
            if (phase.equals("flushed"))
                flush();
            assertRows(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 5", shared + "alpha"), row(1));
            assertRows(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 1", shared + "alpha"), row(1));
            assertRows(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 5", shared + "beta"), row(2));
            assertEmpty(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 5", shared + "gamma"));
            assertRows(execute("SELECT pk FROM %s ORDER BY ci BM25 OF 'SHORTTERM' LIMIT 5"), row(3));
        }
    }

    @Test
    public void testMultiColumnBM25WithTruncatedNonTokenizingColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");

        String shared = "m".repeat(260);
        String over8k = "a".repeat(9000) + "_needle";

        // Row 1 collides on the higher-weighted title prefix while matching body exactly.
        execute("INSERT INTO %s (pk, title, body) VALUES (1, ?, ?)", shared + "Beta", shared + "Alpha");
        // Row 2 collides on both prefixes and matches neither full value.
        execute("INSERT INTO %s (pk, title, body) VALUES (2, ?, ?)", shared + "Gamma", shared + "Delta");
        // Row 3 holds a >8 KiB literal value in body.
        execute("INSERT INTO %s (pk, title, body) VALUES (3, 'short', ?)", over8k);

        for (String phase : new String[]{ "memtable", "flushed_single", "flushed_disjoint" })
        {
            if (phase.equals("flushed_single"))
            {
                flush();
            }
            else if (phase.equals("flushed_disjoint"))
            {
                // Flush a second disjoint SSTable containing another colliding row.
                execute("INSERT INTO %s (pk, title, body) VALUES (4, ?, ?)", shared + "Epsilon", shared + "Zeta");
                flush();
            }

            assertRows(execute("SELECT pk FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF ? LIMIT 5", shared + "alpha"), row(1));
            assertRows(execute("SELECT pk FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF ? LIMIT 1", shared + "alpha"), row(1));
            assertRows(execute("SELECT pk FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF ? LIMIT 5", over8k), row(3));
            assertEmpty(execute("SELECT pk FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF ? LIMIT 5", shared + "missing"));
        }
    }

    @Test
    public void testFilteredNormalizedOrderByNonIdempotentFolding() throws Throwable
    {
        // Under case_sensitive=false + ascii=true, U+1D00 (small capital A) folds once to uppercase ASCII 'A'.
        // Re-running the analyzer on the already-normalized term would fold 'A' to lowercase 'a' and miss the prefix.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, ci text)");
        createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false', 'ascii': 'true'}");

        String p254 = "a".repeat(254);
        String truncatedInGroup = p254 + "zzzzzz"; // 260B -> truncated to 256B, forces truncated path in this group
        String foldedExact = p254 + "\u1D00"; // normalizes once to p254 + "A" (255B, untruncated in same 253B group)
        String foldedLong = p254 + "\u1D00" + "tail_extra"; // 265 normalized bytes, truncated in same group
        String lowerControl = p254 + "a"; // normalizes to p254 + "a" (must NOT match prefix p254 + "A")

        execute("INSERT INTO %s (pk, ci) VALUES (1, ?)", truncatedInGroup);
        execute("INSERT INTO %s (pk, ci) VALUES (2, ?)", foldedExact);
        execute("INSERT INTO %s (pk, ci) VALUES (3, ?)", foldedLong);
        execute("INSERT INTO %s (pk, ci) VALUES (4, ?)", lowerControl);

        String pattern = p254 + "\u1D00%";
        for (String phase : new String[]{ "memtable", "flushed" })
        {
            if (phase.equals("flushed"))
                flush();

            assertRows(execute("SELECT pk FROM %s WHERE ci TOKEN_LIKE ? ORDER BY NORMALIZED(ci) ASC LIMIT 10", pattern),
                       row(2), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE ci TOKEN_LIKE ? ORDER BY NORMALIZED(ci) DESC LIMIT 10", pattern),
                       row(3), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE NORMALIZED(ci) >= ? AND NORMALIZED(ci) <= ? ORDER BY NORMALIZED(ci) ASC LIMIT 10",
                               p254 + "\u1D00", p254 + "\u1D00" + "z"),
                       row(2), row(3));
        }
    }

    @Test
    public void testCompositePartitionKeyStaticAndClusteringColumns() throws Throwable
    {
        // Composite partition key with static column exercises static-before-rows ordering in memtable truncation tracking.
        createTable("CREATE TABLE %s (pk1 text, pk2 int, ck text, st text static, v text, PRIMARY KEY ((pk1, pk2), ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(pk1) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(st) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        String sharedPk = "k".repeat(260);
        String pkA = sharedPk + "_a";
        String pkB = sharedPk + "_b";
        String sharedCk = "c".repeat(260);
        String ck1 = sharedCk + "_1";
        String ck2 = sharedCk + "_2";
        String ck3 = sharedCk + "_3";
        String sharedSt = "s".repeat(260);
        String stA = sharedSt + "_alpha";
        String stB = sharedSt + "_beta";
        String sharedV = "v".repeat(260);
        String v1 = sharedV + "_1";
        String v2 = sharedV + "_2";
        String v3 = sharedV + "_3";

        execute("INSERT INTO %s (pk1, pk2, st) VALUES (?, 1, ?)", pkA, stA);
        execute("INSERT INTO %s (pk1, pk2, ck, v) VALUES (?, 1, ?, ?)", pkA, ck1, v1);
        execute("INSERT INTO %s (pk1, pk2, ck, v) VALUES (?, 1, ?, ?)", pkA, ck2, v2);
        execute("INSERT INTO %s (pk1, pk2, ck, st, v) VALUES (?, 2, ?, ?, ?)", pkB, ck3, stB, v3);

        // Delete and reinsert clustered row while static row remains in same composite partition.
        execute("DELETE FROM %s WHERE pk1 = ? AND pk2 = 1 AND ck = ?", pkA, ck2);
        assertRows(execute("SELECT pk2, ck FROM %s WHERE pk1 = ?", pkA), row(1, ck1));
        execute("INSERT INTO %s (pk1, pk2, ck, v) VALUES (?, 1, ?, ?)", pkA, ck2, v2);

        for (String phase : new String[]{ "memtable", "flushed" })
        {
            if (phase.equals("flushed"))
                flush();

            assertRowsIgnoringOrder(execute("SELECT pk2, ck FROM %s WHERE pk1 = ?", pkA), row(1, ck1), row(1, ck2));
            assertRows(execute("SELECT pk2, ck FROM %s WHERE pk1 LIKE '%%_b'"), row(2, ck3));
            assertRows(execute("SELECT pk2, ck FROM %s WHERE ck = ?", ck2), row(1, ck2));
            assertRowsIgnoringOrder(execute("SELECT pk2, ck FROM %s WHERE ck > ?", sharedCk + "_1"), row(1, ck2), row(2, ck3));
            assertRowsIgnoringOrder(execute("SELECT pk2, ck FROM %s WHERE st = ?", stA), row(1, ck1), row(1, ck2));
            assertRows(execute("SELECT pk2, ck FROM %s WHERE st > ?", stA), row(2, ck3));
            assertRows(execute("SELECT pk2, ck FROM %s WHERE st LIKE '%%_beta'"), row(2, ck3));
            assertRows(execute("SELECT pk2, ck FROM %s ORDER BY v ASC LIMIT 10"),
                       row(1, ck1), row(1, ck2), row(2, ck3));
            assertRows(execute("SELECT pk2, ck FROM %s ORDER BY v DESC LIMIT 10"),
                       row(2, ck3), row(1, ck2), row(1, ck1));
            assertRows(execute("SELECT pk2, ck FROM %s WHERE st = ? ORDER BY v DESC LIMIT 10", stA),
                       row(1, ck2), row(1, ck1));
        }
    }

    @Test
    public void testLowerCutLength512To256AndCompact() throws Throwable
    {
        String shared = "d".repeat(260);
        String v1 = shared + "_001";
        String v2 = shared + "_002";
        String v3 = shared + "_003";

        // First create the table and compact two untruncated SSTables at cut = 512 (exercises direct segment copy path).
        try (WithProperties p512 = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 512))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

            execute("INSERT INTO %s (pk, s) VALUES (1, ?)", v1);
            flush();
            execute("INSERT INTO %s (pk, s) VALUES (2, ?)", v2);
            flush();
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertCountPushdown(true, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", v1);
            assertCountPushdown(true, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", v2);
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v2), row(2));
        }

        // Now lower cut length to 256, flush a new SSTable, and compact with the previously untruncated 512B SSTable.
        try (WithProperties p256 = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 256))
        {
            execute("INSERT INTO %s (pk, s) VALUES (3, ?)", v3);
            flush();
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", v1);
            assertRows(execute("SELECT COUNT(*) FROM %s WHERE s >= ?", v1), row(3L));

            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v2), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v3), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE s > ?", v1), row(2), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE s LIKE '%%_002'"), row(2));
            assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 100"), row(1), row(2), row(3));
            assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 100"), row(3), row(2), row(1));
        }
    }

    @Test
    public void testFilteredOrderByAndLargeGroupRefill() throws Throwable
    {
        try (WithProperties deepPaging = new WithProperties().set(CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING, true))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

            String shared = "m".repeat(260);
            Map<Integer, String> all = new HashMap<>();
            // Short terms before the collision group (< 253B, zero cell reads on lazy walk).
            for (int i = 0; i < 10; i++)
            {
                String v = String.format(Locale.ROOT, "aaa_%02d", i);
                all.put(i, v);
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", i, v);
            }
            // Large single collision group (100 rows > initial bounded heap windowSize=64) to exercise refill.
            for (int i = 0; i < 100; i++)
            {
                int pk = 100 + i;
                String v = String.format(Locale.ROOT, "%s_%03d_%s", shared, i, (i % 2 == 0) ? "even" : "odd");
                all.put(pk, v);
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, v);
            }
            // Short terms after the collision group.
            for (int i = 0; i < 10; i++)
            {
                int pk = 300 + i;
                String v = String.format(Locale.ROOT, "zzz_%02d", i);
                all.put(pk, v);
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, v);
            }

            List<Integer> expectedAllAsc = new ArrayList<>(all.keySet());
            expectedAllAsc.sort((a, b) -> compareUtf8(all.get(a), all.get(b)));
            List<Integer> expectedAllDesc = new ArrayList<>(expectedAllAsc);
            Collections.reverse(expectedAllDesc);

            String midBound = String.format(Locale.ROOT, "%s_%03d_even", shared, 50);
            List<Integer> expectedGtMidAsc = new ArrayList<>();
            for (Integer pk : expectedAllAsc)
            {
                if (compareUtf8(all.get(pk), midBound) > 0)
                    expectedGtMidAsc.add(pk);
            }
            List<Integer> expectedGtMidDesc = new ArrayList<>(expectedGtMidAsc);
            Collections.reverse(expectedGtMidDesc);

            List<Integer> expectedEvenAsc = new ArrayList<>();
            for (Integer pk : expectedAllAsc)
            {
                if (all.get(pk).endsWith("_even"))
                    expectedEvenAsc.add(pk);
            }
            List<Integer> expectedEvenDesc = new ArrayList<>(expectedEvenAsc);
            Collections.reverse(expectedEvenDesc);

            for (String phase : new String[]{ "memtable", "flushed" })
            {
                if (phase.equals("flushed"))
                {
                    flush();
                    assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", all.get(0));
                }

                // Top-10 ASC and DESC (no refill needed).
                assertEquals(expectedAllAsc.subList(0, 10), executePagedPks("SELECT pk FROM %s ORDER BY s ASC LIMIT 10", 10));
                assertEquals(expectedAllDesc.subList(0, 10), executePagedPks("SELECT pk FROM %s ORDER BY s DESC LIMIT 10", 10));

                // Full drain + paging across all 120 rows (triggers refill inside the 100-row group).
                assertEquals(expectedAllAsc, executePagedPks("SELECT pk FROM %s ORDER BY s ASC LIMIT 500", 7));
                assertEquals(expectedAllDesc, executePagedPks("SELECT pk FROM %s ORDER BY s DESC LIMIT 500", 7));

                // Filtered ORDER BY with > bound inside the collision group.
                assertEquals(expectedGtMidAsc, executePagedPks("SELECT pk FROM %s WHERE s > ? ORDER BY s ASC LIMIT 500", 11, ByteBufferUtil.bytes(midBound)));
                assertEquals(expectedGtMidDesc, executePagedPks("SELECT pk FROM %s WHERE s > ? ORDER BY s DESC LIMIT 500", 11, ByteBufferUtil.bytes(midBound)));

                // Filtered ORDER BY with suffix LIKE (automaton) and >256B prefix LIKE.
                assertEquals(expectedEvenAsc, executePagedPks("SELECT pk FROM %s WHERE s LIKE '%%_even' ORDER BY s ASC LIMIT 500", 9));
                assertEquals(expectedEvenDesc, executePagedPks("SELECT pk FROM %s WHERE s LIKE '%%_even' ORDER BY s DESC LIMIT 500", 9));
                String longLike = shared + "_04%";
                List<Integer> expectedLongLikeAsc = new ArrayList<>();
                for (Integer pk : expectedAllAsc)
                {
                    if (all.get(pk).startsWith(shared + "_04"))
                        expectedLongLikeAsc.add(pk);
                }
                assertEquals(expectedLongLikeAsc, executePagedPks("SELECT pk FROM %s WHERE s LIKE ? ORDER BY s ASC LIMIT 500", 4, ByteBufferUtil.bytes(longLike)));
            }
        }
    }

    @Test
    public void testCollectionTruncatedKeyCleanupOnRemoval() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>)");
        createIndex("CREATE CUSTOM INDEX ON %s(tags) USING 'StorageAttachedIndex'");

        String shared = "t".repeat(260);
        String e1 = shared + "_e1";
        String e2 = shared + "_e2";
        execute("INSERT INTO %s (pk, tags) VALUES (1, ?)", set(e1, e2));

        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e1), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e2), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e1'"), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e2'"), row(1));

        // Remove one of the two shared-prefix truncated elements; row still matches e2.
        execute("UPDATE %s SET tags = tags - ? WHERE pk = 1", set(e1));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e1));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e1'"));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e2), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e2'"), row(1));

        // Remove the second truncated element and verify neither matches before or after flush.
        execute("UPDATE %s SET tags = tags - ? WHERE pk = 1", set(e2));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e2));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e2'"));

        execute("INSERT INTO %s (pk, tags) VALUES (2, {'short_tag'})");
        flush();
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e1));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS ?", e2));
        assertEmpty(execute("SELECT pk FROM %s WHERE tags CONTAINS LIKE '%%_e2'"));
        assertRows(execute("SELECT pk FROM %s WHERE tags CONTAINS 'short_tag'"), row(2));
    }

    @Test
    public void testGuardrailBoundariesAndMinPrefixValidation() throws Throwable
    {
        // Values below 4 bytes are rejected so a 4-byte UTF-8 codepoint can never truncate to empty.
        for (int invalid : new int[]{ -1, 0, 1, 3 })
        {
            try (WithProperties p = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, invalid))
            {
                assertThatThrownBy(IndexContext::literalPrefixBytes)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("at least 4");
            }
        }

        String savedWarn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        String savedFail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
        try (WithProperties coordCheck = new WithProperties().set(CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, true))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, plain text, body text, m map<text, text>)");
            createIndex("CREATE CUSTOM INDEX ON %s(plain) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': '{\"tokenizer\": {\"name\": \"keyword\"}}'}");
            createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(m)) USING 'StorageAttachedIndex'");

            String big10k = "g".repeat(10 * 1024);

            // Plain format JA text uses 256B prefix -> no guardrail warning or failure at 1KiB/8KiB defaults.
            ClientWarn.instance.captureWarnings();
            try
            {
                execute("INSERT INTO %s (pk, plain) VALUES (1, ?)", big10k);
                assertThat(ClientWarn.instance.getWarnings()).isNullOrEmpty();
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }
            assertRows(execute("SELECT pk FROM %s WHERE plain = ?", big10k), row(1));

            // index_analyzer single oversized token still hits the string term size limit.
            assertThatThrownBy(() -> execute("INSERT INTO %s (pk, body) VALUES (2, ?)", big10k))
                .isInstanceOf(InvalidRequestException.class);

            // Map ENTRIES still hits the string term size limit (not prefix-indexed).
            assertThatThrownBy(() -> execute("INSERT INTO %s (pk, m) VALUES (3, ?)", map("k", big10k)))
                .isInstanceOf(InvalidRequestException.class);

            // Lowering fail threshold below literal_prefix_bytes (128B < 256B) rejects long plain values too.
            Guardrails.instance.setSaiStringTermSizeThreshold("64B", "128B");
            String val300 = "h".repeat(300);
            assertThatThrownBy(() -> execute("INSERT INTO %s (pk, plain) VALUES (4, ?)", val300))
                .isInstanceOf(InvalidRequestException.class);
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(savedWarn, savedFail);
        }
    }

    @Test
    public void testByteBudgetOrderByGroupRefillMixedSizes() throws Throwable
    {
        DataStorageSpec.LongBytesBound savedLocalReadFail = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        DataStorageSpec.LongBytesBound savedCoordReadFail = DatabaseDescriptor.getCoordinatorReadSizeFailThreshold();
        DataStorageSpec.LongBytesBound limit32MiB = new DataStorageSpec.LongBytesBound(32, DataStorageSpec.DataStorageUnit.MEBIBYTES);
        DatabaseDescriptor.setLocalReadSizeFailThreshold(limit32MiB);
        DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(limit32MiB);
        try (WithProperties deepPaging = new WithProperties().set(CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING, true))
        {
            // Single partition with ascending clustering keys ensures deterministic posting arrival order
            // so a large rejected entry is followed immediately by a smaller worse-sort-key entry in both ASC and DESC.
            createTable("CREATE TABLE %s (pk int, ck int, s text, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

            String p256 = "b".repeat(256);
            int largePad = 1536 * 1024;
            // Interleave 1.5 MiB and tiny values sharing the same 256B prefix so total group bytes (~6 MiB)
            // exceed the 4 MiB group window budget and trigger refill without skipping any row.
            Map<Integer, String> expected = new LinkedHashMap<>();
            expected.put(1, p256 + "_01_" + "a".repeat(largePad));
            expected.put(2, p256 + "_03_" + "b".repeat(largePad));
            expected.put(3, p256 + "_05_" + "c".repeat(largePad));
            expected.put(4, p256 + "_06_tiny");
            expected.put(5, p256 + "_02_tiny");
            expected.put(6, p256 + "_07_" + "d".repeat(largePad));
            expected.put(7, p256 + "_08_tiny");
            expected.put(8, p256 + "_04_tiny");
            expected.put(9, p256 + "_00_tiny");
            expected.put(10, "aaa_before");
            expected.put(11, "zzz_after");

            for (Map.Entry<Integer, String> entry : expected.entrySet())
                execute("INSERT INTO %s (pk, ck, s) VALUES (1, ?, ?)", entry.getKey(), entry.getValue());

            List<Integer> ascCks = new ArrayList<>(expected.keySet());
            ascCks.sort((a, b) -> compareUtf8(expected.get(a), expected.get(b)));
            List<Integer> descCks = new ArrayList<>(ascCks);
            Collections.reverse(descCks);

            for (String phase : new String[]{ "memtable", "flushed" })
            {
                if (phase.equals("flushed"))
                    flush();

                assertEquals(ascCks, executePagedColumn("SELECT ck FROM %s ORDER BY s ASC LIMIT 100", "ck", 100));
                assertEquals(descCks, executePagedColumn("SELECT ck FROM %s ORDER BY s DESC LIMIT 100", "ck", 100));
                assertEquals(ascCks, executePagedColumn("SELECT ck FROM %s ORDER BY s ASC LIMIT 100", "ck", 2));
                assertEquals(descCks, executePagedColumn("SELECT ck FROM %s ORDER BY s DESC LIMIT 100", "ck", 2));
            }
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(savedLocalReadFail);
            DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(savedCoordReadFail);
        }
    }

    @Test
    public void testSingleColumnBM25TruncatedRefillAcrossSstablesAndTombstones() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, ci text, tag int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(ci) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");

        String shared = "r".repeat(260);
        String target = shared + "Target";
        // SSTable 1 holds 300 matching truncated rows (> 256 initial BM25 refill batch size) plus colliding rows.
        for (int pk = 1; pk <= 300; pk++)
            execute("INSERT INTO %s (pk, ci, tag) VALUES (?, ?, ?)", pk, target, pk > 290 ? 1 : 0);
        for (int pk = 301; pk <= 320; pk++)
            execute("INSERT INTO %s (pk, ci, tag) VALUES (?, ?, 1)", pk, shared + "Collide" + pk);
        flush();

        // SSTable 2 tombstones 280 of the 300 matching rows in SSTable 1 and adds extra colliding rows so
        // callers must pull past the per-segment soft limit and initial 256-row batch to find surviving matches.
        for (int pk = 1; pk <= 280; pk++)
            execute("DELETE FROM %s WHERE pk = ?", pk);
        for (int pk = 291; pk <= 295; pk++)
            execute("UPDATE %s SET ci = ? WHERE pk = ?", shared + "Overwritten" + pk, pk);
        flush();

        // Only rows 281..290 (tag=0) and 296..300 (tag=1) survive with ci = target.
        Set<Integer> expectedSurvivors = new HashSet<>();
        for (int pk = 281; pk <= 290; pk++)
            expectedSurvivors.add(pk);
        for (int pk = 296; pk <= 300; pk++)
            expectedSurvivors.add(pk);

        Set<Integer> top5 = pksOf(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 5", shared + "target"));
        assertEquals(5, top5.size());
        assertThat(expectedSurvivors).containsAll(top5);

        Set<Integer> allSurvivors = pksOf(execute("SELECT pk FROM %s ORDER BY ci BM25 OF ? LIMIT 20", shared + "target"));
        assertEquals(expectedSurvivors, allSurvivors);

        // Filtered BM25 must pull past all 290 non-matching/deleted rows to return surviving tag=1 rows 296..300.
        Set<Integer> filtered = pksOf(execute("SELECT pk FROM %s WHERE tag = 1 ORDER BY ci BM25 OF ? LIMIT 5", shared + "target"));
        assertEquals(set(296, 297, 298, 299, 300), filtered);
    }

    @Test
    public void testLowerCutLength512To256UntruncatedInputsOnly() throws Throwable
    {
        String shared = "u".repeat(260);
        String v1 = shared + "_001";
        String v2 = shared + "_002";

        // Build two untruncated SSTables at cut = 512 (neither has truncated terms).
        try (WithProperties p512 = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 512))
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, s text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");

            execute("INSERT INTO %s (pk, s) VALUES (1, ?)", v1);
            flush();
            execute("INSERT INTO %s (pk, s) VALUES (2, ?)", v2);
            flush();
        }

        // Lower cut length to 256 and compact the two untruncated 512B SSTables directly without adding a 256B SSTable.
        try (WithProperties p256 = new WithProperties().set(CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES, 256))
        {
            FormatJAParityTest.compactWithMode(this, savedMode);
            assertCountPushdown(false, 1L, "SELECT COUNT(*) FROM %s WHERE s = ?", v1);

            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v1), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE s = ?", v2), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE s > ?", v1), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE s LIKE '%%_002'"), row(2));
            assertRows(execute("SELECT pk FROM %s ORDER BY s ASC LIMIT 10"), row(1), row(2));
            assertRows(execute("SELECT pk FROM %s ORDER BY s DESC LIMIT 10"), row(2), row(1));
        }
    }

    private static int compareUtf8(String a, String b)
    {
        return ByteBufferUtil.compareUnsigned(ByteBufferUtil.bytes(a), ByteBufferUtil.bytes(b));
    }

    private static Set<Integer> pksOf(UntypedResultSet rs)
    {
        Set<Integer> out = new HashSet<>();
        for (UntypedResultSet.Row r : rs)
            out.add(r.getInt("pk"));
        return out;
    }

    private List<Integer> executePagedPks(String query, int fetchSize, ByteBuffer... values)
    {
        return executePagedColumn(query, "pk", fetchSize, values);
    }

    private List<Integer> executePagedColumn(String query, String column, int fetchSize, ByteBuffer... values)
    {
        List<ByteBuffer> bound = new ArrayList<>(values.length);
        Collections.addAll(bound, values);
        List<Integer> actual = new ArrayList<>();
        PagingState state = null;
        int guard = 0;
        do
        {
            assertTrue("Paging loop did not terminate for " + query, ++guard <= 200);
            QueryOptions options = QueryOptions.create(ConsistencyLevel.NODE_LOCAL, bound, false,
                                                       PageSize.inRows(fetchSize), state, null, ProtocolVersion.CURRENT, KEYSPACE);
            ResultMessage.Rows page = (ResultMessage.Rows) parseStatement(query).executeLocally(QueryState.forInternalCalls(), options);
            assertThat(page.result.size()).as(query).isLessThanOrEqualTo(fetchSize);
            UntypedResultSet.create(page.result).forEach(r -> actual.add(r.getInt(column)));
            state = page.result.metadata.getPagingState();
        }
        while (state != null);
        return actual;
    }

    private static void assertValidTruncatedPrefix(String input, int expectedBytes)
    {
        ByteBuffer raw = ByteBufferUtil.bytes(input);
        ByteBuffer truncated = IndexContext.truncateUtf8Prefix(raw, 256);
        assertEquals(expectedBytes, truncated.remaining());
        String decoded = UTF8Type.instance.compose(truncated);
        assertTrue("Truncated prefix must be a prefix of original", input.startsWith(decoded));
        assertEquals(expectedBytes, decoded.getBytes(StandardCharsets.UTF_8).length);
    }

    private void assertCountPushdown(boolean expectedEnabled, long expectedCount, String query, Object... args) throws Throwable
    {
        long before = countPushdowns();
        assertRows(execute(query, args), row(expectedCount));
        long expectedAfter = expectedEnabled ? before + 1 : before;
        assertEquals("Unexpected COUNT(*) pushdown state for " + query, expectedAfter, countPushdowns());
    }

    private long countPushdowns()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return ((TableQueryMetrics.PerTableAll) metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)).totalCountPushdowns.getCount();
    }
}
