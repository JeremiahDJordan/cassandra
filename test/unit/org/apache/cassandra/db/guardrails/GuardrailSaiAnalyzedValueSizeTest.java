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

package org.apache.cassandra.db.guardrails;

import java.util.Collections;

import org.junit.AfterClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_ANALYZED_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Tests the guardrails around the cumulative size of analyzed terms of a value written to an SAI index.
 *
 * @see Guardrails#saiAnalyzedValueSize
 */
public class GuardrailSaiAnalyzedValueSizeTest extends ThresholdTester
{
    private static final int WARN_THRESHOLD = 4096;
    private static final int FAIL_THRESHOLD = 8192;

    public GuardrailSaiAnalyzedValueSizeTest()
    {
        super(WARN_THRESHOLD + "B",
              FAIL_THRESHOLD + "B",
              Guardrails.saiAnalyzedValueSize,
              Guardrails::setSaiAnalyzedValueSizeThreshold,
              Guardrails::getSaiAnalyzedValueSizeWarnThreshold,
              Guardrails::getSaiAnalyzedValueSizeFailThreshold,
              bytes -> new DataStorageSpec.LongBytesBound(bytes, BYTES).toString(),
              size -> new DataStorageSpec.LongBytesBound(size).toBytes());
    }

    @AfterClass
    public static void restoreDefaults()
    {
        Guardrails.instance.setSaiAnalyzedValueSizeThreshold(null, null);
    }

    @Test
    public void testDefaults() throws Throwable
    {
        Config defaults = new Config();
        assertNull(defaults.sai_analyzed_value_size_warn_threshold);
        assertNull(defaults.sai_analyzed_value_size_fail_threshold);

        guardrails().setSaiAnalyzedValueSizeThreshold(null, null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");
        disableCompaction();

        // Under the default 8 KiB cutoff (exclusive), values are accepted without warning and indexed.
        String underLimit = tokensWithExactBytes("small", 8191);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(underLimit))));
        assertAnalyzedRows("small", 1);

        // At and above the default 8 KiB cutoff with guardrail disabled, only the not-indexed warning is emitted.
        String atLimit = tokensWithExactBytes("atlimit", 8192);
        assertNotIndexedOnly("v", index,
                             () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)",
                                           Collections.singletonList(ByteBufferUtil.bytes(atLimit))));
        assertAnalyzedRows("atlimit", 0);

        String overLimit = tokensWithExactBytes("overlimit", 8193);
        assertNotIndexedOnly("v", index,
                             () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                           Collections.singletonList(ByteBufferUtil.bytes(overLimit))));
        assertAnalyzedRows("overlimit", 0);
    }

    @Test
    public void testRegularColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");
        disableCompaction();

        // At the warning threshold, the value is valid and indexed.
        String atWarn = tokensWithExactBytes("atwarn", WARN_THRESHOLD);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(atWarn))));
        assertAnalyzedRows("atwarn", 1);

        // Between the warning and failure thresholds, the guardrail warns and the value is still indexed.
        int warnedSize = WARN_THRESHOLD + 100;
        String warned = tokensWithExactBytes("warned", warnedSize);
        assertWarns(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(warned))),
                    format("Analyzed value of column 'v' has size %d, this exceeds the warning threshold of %d.", warnedSize, WARN_THRESHOLD));
        assertAnalyzedRows("warned", 1);

        // Exact inclusive boundary: both fail - 1 and fail are indexed across memtable, flush, and compaction.
        String belowFail = tokensWithExactBytes("belowfail", FAIL_THRESHOLD - 1);
        assertWarns(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (2, ?)", Collections.singletonList(ByteBufferUtil.bytes(belowFail))),
                    format("Analyzed value of column 'v' has size %d, this exceeds the warning threshold of %d.", FAIL_THRESHOLD - 1, WARN_THRESHOLD));
        assertAnalyzedRows("belowfail", 1);

        String atFail = tokensWithExactBytes("atfail", FAIL_THRESHOLD);
        assertWarns(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (3, ?)", Collections.singletonList(ByteBufferUtil.bytes(atFail))),
                    format("Analyzed value of column 'v' has size %d, this exceeds the warning threshold of %d.", FAIL_THRESHOLD, WARN_THRESHOLD));
        assertAnalyzedRows("atfail", 1);

        // Over the failure threshold (fail + 1), the write is rejected for an ordinary user.
        String failed = tokensWithExactBytes("failed", FAIL_THRESHOLD + 1);
        assertFails(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (4, ?)", Collections.singletonList(ByteBufferUtil.bytes(failed))),
                    "Analyzed value of column 'v' has size ");

        // Superuser and internal writes bypass guardrail failure, but oversized analyzed values are still not indexed.
        assertNotIndexedOnly("v", index,
                             () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (5, ?)", Collections.singletonList(ByteBufferUtil.bytes(failed))));
        assertNotIndexedOnly("v", index,
                             () -> execute(systemClientState, "INSERT INTO %s (k, v) VALUES (6, ?)", Collections.singletonList(ByteBufferUtil.bytes(failed))));
        assertAnalyzedRows("failed", 0);
    }

    @Test
    public void testExactBoundaryWithFailOnlyThreshold() throws Throwable
    {
        guardrails().setSaiAnalyzedValueSizeThreshold(null, FAIL_THRESHOLD + "B");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");
        disableCompaction();

        String belowFail = tokensWithExactBytes("fbminus", FAIL_THRESHOLD - 1);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(belowFail))));
        assertAnalyzedRows("fbminus", 1);

        String atFail = tokensWithExactBytes("fbeq", FAIL_THRESHOLD);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(atFail))));
        assertAnalyzedRows("fbeq", 1);

        String overFail = tokensWithExactBytes("fbplus", FAIL_THRESHOLD + 1);
        assertFails(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (2, ?)", Collections.singletonList(ByteBufferUtil.bytes(overFail))),
                    "Analyzed value of column 'v' has size ");
        assertNotIndexedOnly("v", index,
                             () -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (3, ?)", Collections.singletonList(ByteBufferUtil.bytes(overFail))));
        assertAnalyzedRows("fbplus", 0);
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s text STATIC, r int, PRIMARY KEY(k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s (s) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");

        String atWarn = tokensWithExactBytes("statok", WARN_THRESHOLD);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, s) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(atWarn))));

        int warnedSize = WARN_THRESHOLD + 50;
        String warned = tokensWithExactBytes("statwarn", warnedSize);
        assertWarns(() -> execute(userClientState, "INSERT INTO %s (k, s) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(warned))),
                    format("Analyzed value of column 's' has size %d, this exceeds the warning threshold of %d.", warnedSize, WARN_THRESHOLD));

        String failed = tokensWithExactBytes("statfail", FAIL_THRESHOLD + 50);
        assertFails(() -> execute(userClientState, "INSERT INTO %s (k, s) VALUES (2, ?)", Collections.singletonList(ByteBufferUtil.bytes(failed))),
                    "Analyzed value of column 's' has size ");
    }

    @Test
    public void testFailThresholdDisabledAllowsWarnAndSkip() throws Throwable
    {
        guardrails().setSaiAnalyzedValueSizeThreshold(WARN_THRESHOLD + "B", null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");
        disableCompaction();

        // Below and at the warn threshold are inclusive and indexed without warning.
        String belowWarn = tokensWithExactBytes("belowwarnonly", WARN_THRESHOLD - 1);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(belowWarn))));
        assertAnalyzedRows("belowwarnonly", 1);

        String atWarn = tokensWithExactBytes("atwarnonly", WARN_THRESHOLD);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(atWarn))));
        assertAnalyzedRows("atwarnonly", 1);

        int overSize = WARN_THRESHOLD + 1;
        String over = tokensWithExactBytes("overwarnonly", overSize);
        assertWarnsAndNotIndexed("v", index, overSize, WARN_THRESHOLD,
                                 () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (2, ?)",
                                               Collections.singletonList(ByteBufferUtil.bytes(over))));
        assertAnalyzedRows("overwarnonly", 0);
    }

    @Test
    public void testRaisedLimitAllowsLongAnalyzedText() throws Throwable
    {
        // Raised with fail threshold enabled
        guardrails().setSaiAnalyzedValueSizeThreshold("512KiB", "1MiB");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();

        String longDoc = tokensWithExactBytes("longdoc", 120 * 1024);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
        assertAnalyzedRows("longdoc", 1);

        // Over 1 MiB fails when fail threshold is enabled
        String tooLong = tokensWithExactBytes("toolong", 1100 * 1024);
        assertFails(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(tooLong))),
                    "Analyzed value of column 'v' has size ");

        // Raised via warning threshold only (fail disabled)
        guardrails().setSaiAnalyzedValueSizeThreshold("1MiB", null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String warnOnlyIndex = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        disableCompaction();

        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
        assertAnalyzedRows("longdoc", 1);

        assertWarnsAndNotIndexed("v", warnOnlyIndex, 1100 * 1024, 1024 * 1024,
                                 () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)",
                                               Collections.singletonList(ByteBufferUtil.bytes(tooLong))));
        assertAnalyzedRows("toolong", 0);
    }

    @Test
    public void testLegacyMaxAnalyzedSizePropertyOverridesGuardrail() throws Throwable
    {
        String longDoc = tokensWithExactBytes("prophigh", 120 * 1024);

        // Legacy property raised with guardrail disabled is accepted without warning and indexed.
        guardrails().setSaiAnalyzedValueSizeThreshold(null, null);
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 1024))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            disableCompaction();

            assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
            assertAnalyzedRows("prophigh", 1);
        }

        // Legacy property higher than competing guardrail thresholds (4 KiB / 8 KiB) lets superuser writes of 120 KiB be indexed.
        guardrails().setSaiAnalyzedValueSizeThreshold(WARN_THRESHOLD + "B", FAIL_THRESHOLD + "B");
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 1024))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            disableCompaction();

            assertFails(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))),
                        "Analyzed value of column 'v' has size ");
            assertValid(() -> execute(superClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
            assertAnalyzedRows("prophigh", 1);
        }

        // Legacy property lower than competing guardrail thresholds (2 KiB vs 4 KiB / 8 KiB) skips a 3 KiB write with a warning.
        guardrails().setSaiAnalyzedValueSizeThreshold(WARN_THRESHOLD + "B", FAIL_THRESHOLD + "B");
        try (WithProperties properties = new WithProperties().set(SAI_MAX_ANALYZED_SIZE, 2))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            disableCompaction();

            String mediumDoc = tokensWithExactBytes("proplow", 3072);
            assertNotIndexedOnly("v", index,
                                 () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(mediumDoc))));
            assertAnalyzedRows("proplow", 0);
        }
    }

    @Test
    public void testLegacyCoordinatorValidationWithRaisedAnalyzedLimit() throws Throwable
    {
        guardrails().setSaiAnalyzedValueSizeThreshold("512KiB", "1MiB");
        String longDoc = tokensWithExactBytes("coordok", 120 * 1024);
        String overLimitDoc = tokensWithExactBytes("coordover", 1100 * 1024);

        // With validate_max_term_size_at_coordinator=true, 120 KiB succeeds and > 1 MiB throws InvalidRequestException for every user
        try (WithProperties properties = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, true))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            disableCompaction();

            assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
            assertAnalyzedRows("coordok", 1);

            for (ClientState state : new ClientState[]{ userClientState, superClientState })
            {
                assertThatThrownBy(() -> execute(state, "INSERT INTO %s (k, v) VALUES (1, ?)",
                                                 Collections.singletonList(ByteBufferUtil.bytes(overLimitDoc))))
                .isInstanceOf(InvalidRequestException.class)
                .isNotInstanceOf(GuardrailViolatedException.class)
                .hasMessageContaining("Term's analyzed size for column v exceeds the cumulative limit for index");
            }
        }

        // With validate_max_term_size_at_coordinator=false, 120 KiB is indexed and > 1 MiB is skipped with replica warning
        try (WithProperties properties = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            disableCompaction();

            assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc))));
            assertAnalyzedRows("coordok", 1);

            assertNotIndexedOnly("v", index,
                                 () -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (1, ?)",
                                               Collections.singletonList(ByteBufferUtil.bytes(overLimitDoc))));
            assertAnalyzedRows("coordover", 0);
        }
    }

    @Test
    public void testLiveJmxThresholdChangePreservesMemtableConsistency() throws Throwable
    {
        // Raising the limit via JMX before flush must not let a subsequent collection element removal decrement a live term
        // that was shared with an element skipped on insert.
        guardrails().setSaiAnalyzedValueSizeThreshold("4B", null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, text>)");
        String raiseIndex = createIndex("CREATE CUSTOM INDEX ON %s (VALUES(m)) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");

        assertWarnsAndNotIndexed("m", raiseIndex, 6, 4,
                                 () -> execute(userClientState, "INSERT INTO %s (k, m) VALUES (0, {1: 'red red', 2: 'red'})"));
        assertEquals(1, rows("SELECT k FROM %s WHERE m CONTAINS 'red'"));

        guardrails().setSaiAnalyzedValueSizeThreshold("8B", null);
        execute(userClientState, "DELETE m[1] FROM %s WHERE k = 0");
        assertEquals(1, rows("SELECT k FROM %s WHERE m CONTAINS 'red'"));
        flush();
        assertEquals(1, rows("SELECT k FROM %s WHERE m CONTAINS 'red'"));

        // Lowering the limit via JMX before flush must still remove terms of a previously indexed element from the memtable.
        guardrails().setSaiAnalyzedValueSizeThreshold("8B", null);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, text>)");
        createIndex("CREATE CUSTOM INDEX ON %s (VALUES(m)) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'whitespace'}");

        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, m) VALUES (0, {1: 'blue blue', 2: 'green'})"));
        assertEquals(1, rows("SELECT k FROM %s WHERE m CONTAINS 'blue'"));

        guardrails().setSaiAnalyzedValueSizeThreshold("4B", null);
        execute(userClientState, "DELETE m[1] FROM %s WHERE k = 0");
        long fetchedBefore = totalRowsFetched();
        assertEquals(0, rows("SELECT k FROM %s WHERE m CONTAINS 'blue'"));
        assertEquals(fetchedBefore, totalRowsFetched());
        assertEquals(1, rows("SELECT k FROM %s WHERE m CONTAINS 'green'"));
    }

    @Test
    public void testNonTokenizingAnalyzedColumnNotGuarded() throws Throwable
    {
        // A non-tokenizing index produces a single term, which is bounded by sai_string_term_size rather than sai_analyzed_value_size
        guardrails().setSaiAnalyzedValueSizeThreshold("128B", "256B");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");

        String singleTerm = "a".repeat(512);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(singleTerm))));
        assertEquals(1, rows("SELECT k FROM %s WHERE v = '" + singleTerm + "'"));
    }

    @Test
    public void testAnalyzedMapEntries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>)");
        createIndex("CREATE CUSTOM INDEX ON %s (ENTRIES(m)) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // Each token is indexed with the map key, so 50 tokens with a 100-byte key exceeds 4 KiB warn and 100 tokens exceeds 8 KiB fail
        String key = "k".repeat(100);
        assertValid(() -> execute(userClientState, "INSERT INTO %s (k, m) VALUES (0, {'" + key + "': '" + "a ".repeat(10) + "'})"));
        assertWarns(() -> execute(userClientState, "INSERT INTO %s (k, m) VALUES (1, {'" + key + "': '" + "a ".repeat(50) + "'})"),
                    "Analyzed value of column 'm' has size ");
        assertFails(() -> execute(userClientState, "INSERT INTO %s (k, m) VALUES (2, {'" + key + "': '" + "a ".repeat(100) + "'})"),
                    "Analyzed value of column 'm' has size ");
    }

    @Test
    public void testBuildRespectsMaxAnalyzedSize() throws Throwable
    {
        guardrails().setSaiAnalyzedValueSizeThreshold("512KiB", "1MiB");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");

        String longDoc = tokensWithExactBytes("buildok", 120 * 1024);
        String tooLong = tokensWithExactBytes("buildskip", 1100 * 1024);
        execute(systemClientState, "INSERT INTO %s (k, v) VALUES (0, ?)", Collections.singletonList(ByteBufferUtil.bytes(longDoc)));
        execute(systemClientState, "INSERT INTO %s (k, v) VALUES (1, ?)", Collections.singletonList(ByteBufferUtil.bytes(tooLong)));
        flush();

        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertEquals(1, rows("SELECT k FROM %s WHERE v : 'buildok'"));
        assertEquals(0, rows("SELECT k FROM %s WHERE v : 'buildskip'"));
    }

    @Test
    public void testSelectExcluded() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String query = tokensWithExactBytes("needle", FAIL_THRESHOLD + 200);
        assertValid(() -> execute(userClientState, "SELECT k FROM %s WHERE v : ?", Collections.singletonList(ByteBufferUtil.bytes(query))));
    }

    /**
     * Builds a whitespace-separated string starting with {@code marker} whose tokens add up to exactly
     * {@code totalTokenBytes} UTF-8 bytes, with each token well under the string term size warning threshold.
     */
    static String tokensWithExactBytes(String marker, int totalTokenBytes)
    {
        StringBuilder sb = new StringBuilder(totalTokenBytes + totalTokenBytes / 8);
        sb.append(marker);
        int remaining = totalTokenBytes - marker.length();
        while (remaining > 0)
        {
            sb.append(' ');
            int chunk = Math.min(8, remaining);
            for (int i = 0; i < chunk; i++)
                sb.append('x');
            remaining -= chunk;
        }
        return sb.toString();
    }

    private void assertWarnsAndNotIndexed(String column, String index, int size, int warnThreshold, CheckedFunction write) throws Throwable
    {
        String guardrailMessage = format("Analyzed value of column '%s' has size %d, this exceeds the warning threshold of %d.",
                                         column, size, warnThreshold);
        String clientGuardrailWarning = "Guardrail sai_analyzed_value_size violated: " + guardrailMessage;
        String notIndexedWarning = format(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, column, keyspace(), index);
        ClientWarn.instance.captureWarnings();
        try
        {
            write.apply();
            assertThat(ClientWarn.instance.getWarnings()).containsExactlyInAnyOrder(clientGuardrailWarning, notIndexedWarning);
            listener.assertWarned(guardrailMessage);
            listener.assertNotFailed();
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            listener.clear();
        }
    }

    private void assertNotIndexedOnly(String column, String index, CheckedFunction write) throws Throwable
    {
        String notIndexedWarning = format(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, column, keyspace(), index);
        ClientWarn.instance.captureWarnings();
        try
        {
            write.apply();
            assertThat(ClientWarn.instance.getWarnings()).containsExactly(notIndexedWarning);
            listener.assertNotWarned();
            listener.assertNotFailed();
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            listener.clear();
        }
    }

    private void assertAnalyzedRows(String term, int expected) throws Throwable
    {
        String query = "SELECT k FROM %s WHERE v : '" + term + "'";
        assertEquals(expected, rows(query));
        flush();
        assertEquals(expected, rows(query));
        execute(systemClientState, "INSERT INTO %s (k, v) VALUES (999, 'other')");
        flush();
        compact();
        assertEquals(expected, rows(query));
    }

    private int rows(String query)
    {
        return ((ResultMessage.Rows) execute(systemClientState, query)).result.size();
    }

    private long totalRowsFetched()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics
                                        .get(TableQueryMetrics.QueryKind.ALL)
                                        .totalRowsFetched
                                        .getCount();
    }
}
